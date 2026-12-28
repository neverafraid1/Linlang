//! Preflight all local files before deleting media and publishing catalog changes.
use crate::library_helpers::LibraryRoots;
use crate::runtime::WsMessage;
use crate::{AppError, AppResult, runtime::AppState};
use emby_catalog::{
    access::{policy_allows, require_item_row_access},
    removal::MediaRemoval,
};
use emby_media::strm::{MediaSource, read_strm_file, resolve_strm_target};
use serde_json::{Value, json};
use std::{
    io::ErrorKind,
    path::{Path as FsPath, PathBuf},
};
use uuid::Uuid;
async fn require_content_deletion(state: &AppState, user_id: Uuid) -> AppResult<()> {
    // An unbound API key is administrator-authenticated for most routes, but
    // Emby still requires a real user with content deletion enabled here.
    if user_id.is_nil()
        || !policy_allows(state.catalog_access(), user_id, "EnableContentDeletion").await?
    {
        return Err(AppError::DeletionDenied);
    }
    Ok(())
}

pub struct ContentDeletion(AppState);
impl ContentDeletion {
    pub fn new(state: AppState) -> Self {
        Self(state)
    }
    pub async fn version(
        &self,
        user_id: Uuid,
        item_id: Option<i64>,
        delete_parent: bool,
    ) -> AppResult<()> {
        let state = &self.0;
        require_content_deletion(state, user_id).await?;
        let Some(item_id) = item_id else {
            return Ok(());
        };
        let Some(item) = emby_db::repo::items::get_by_id(&state.db, item_id).await? else {
            return Ok(());
        };
        require_item_row_access(state.catalog_access(), user_id, &item).await?;
        let removal = if delete_parent {
            MediaRemoval::group(&state.db, item).await?
        } else {
            MediaRemoval::tree(&state.db, &item).await?
        };
        apply_removal(state, removal).await
    }
    pub async fn paths(&self, user_id: Uuid, uid: Option<i64>) -> AppResult<Option<Vec<String>>> {
        let state = &self.0;
        require_content_deletion(state, user_id).await?;

        let uid = uid.ok_or_else(|| AppError::ValidationError("Invalid item ID".into()))?;
        let Some(row) = emby_db::repo::items::get_by_id(&state.db, uid).await? else {
            return Ok(None);
        };
        require_item_row_access(state.catalog_access(), user_id, &row).await?;
        Ok(Some(
            MediaRemoval::tree(&state.db, &row)
                .await?
                .paths()
                .into_iter()
                .map(str::to_owned)
                .collect(),
        ))
    }
    pub async fn delete(&self, user_id: Uuid, is_admin: bool, item_id: i64) -> AppResult<()> {
        let state = &self.0;
        if let Some(collection) = emby_db::repo::collections::get_by_id(&state.db, item_id).await? {
            if !is_admin && collection.user_id != Some(user_id) {
                return Err(AppError::Forbidden(
                    "Cannot manage another user's collection".into(),
                ));
            }
            use emby_db::repo::collections::{DeleteCollectionOutcome, delete_if_unmanaged};
            let removed_images = match delete_if_unmanaged(&state.db, item_id).await? {
                DeleteCollectionOutcome::Deleted(paths) => paths,
                DeleteCollectionOutcome::Managed => {
                    return Err(AppError::Conflict(
                    "This collection is managed by Smart Curation; delete its rule in Smart Curation instead".into(),
                ));
                }
                DeleteCollectionOutcome::NotFound => return Ok(()),
            };
            state.media_cache.invalidate_media_resource_kind(item_id);
            state.media_cache.invalidate_media_read_cache().await;
            crate::image_store::remove_unreferenced_image_paths(state, &removed_images).await;
            return Ok(());
        }
        if let Some(playlist) = emby_db::repo::playlists::get_by_id(&state.db, item_id).await? {
            if !is_admin && playlist.user_id != user_id {
                return Err(AppError::Forbidden(
                    "Cannot access another user's playlist".into(),
                ));
            }
            emby_db::repo::playlists::delete(&state.db, item_id).await?;
            state.media_cache.invalidate_media_resource_kind(item_id);
            state.media_cache.invalidate_media_read_cache().await;
            return Ok(());
        }
        self.version(user_id, Some(item_id), false).await
    }
}

/// Resolve the directory, not the final component. Unlinking a symlink
/// removes the wrapper itself, never the file it points at.
async fn prepare_library_item_file_removal(
    roots: &[PathBuf],
    path: &str,
) -> AppResult<Option<PathBuf>> {
    let path = FsPath::new(path);
    if !path.is_absolute() {
        return Ok(None);
    }
    let metadata = match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if metadata.is_dir() {
        return Ok(None);
    }
    let parent = tokio::fs::canonicalize(path.parent().ok_or(AppError::DeletionDenied)?).await?;
    if !roots.iter().any(|root| parent.starts_with(root)) {
        tracing::warn!(path=%path.display(),"Refusing to delete item file outside library roots");
        return Err(AppError::DeletionDenied);
    }
    Ok(Some(
        parent.join(path.file_name().ok_or(AppError::DeletionDenied)?),
    ))
}

async fn remove_prepared_file(path: &FsPath, description: &str) -> AppResult<()> {
    match tokio::fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(AppError::IoError(std::io::Error::new(
            error.kind(),
            format!("Cannot delete {description} {}: {error}", path.display()),
        ))),
    }
}

fn is_strm_file_path(path: &str) -> bool {
    FsPath::new(path)
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| extension.eq_ignore_ascii_case("strm"))
}

async fn prepare_deep_strm_target_file(strm_path: &str) -> AppResult<Option<PathBuf>> {
    let strm_path = PathBuf::from(strm_path);
    if !strm_path.is_absolute() || !is_strm_file_path(strm_path.to_string_lossy().as_ref()) {
        return Ok(None);
    }
    let metadata = match tokio::fs::symlink_metadata(&strm_path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(AppError::IoError(std::io::Error::new(
                error.kind(),
                format!("Cannot inspect STRM file {}: {error}", strm_path.display()),
            )));
        }
    };
    if !metadata.file_type().is_file() {
        tracing::warn!(path = %strm_path.display(), "Skipping deep deletion for a non-regular STRM file");
        return Ok(None);
    }

    let content = read_strm_file(&strm_path).await?;
    let Some(MediaSource::Local { path: target }) = resolve_strm_target(&strm_path, &content)
    else {
        // Remote URLs, including HTTP(S), are never fetched or deleted.
        return Ok(None);
    };
    if !target.is_absolute() {
        tracing::warn!(strm_path = %strm_path.display(), target = %target.display(), "Skipping non-absolute STRM target during deep deletion");
        return Ok(None);
    }
    let target_metadata = match tokio::fs::symlink_metadata(&target).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(AppError::IoError(std::io::Error::new(
                error.kind(),
                format!("Cannot inspect STRM target {}: {error}", target.display()),
            )));
        }
    };
    if !target_metadata.file_type().is_file() {
        tracing::warn!(strm_path = %strm_path.display(), target = %target.display(), "Skipping non-regular STRM target during deep deletion");
        return Ok(None);
    }
    Ok(Some(target))
}

#[cfg(test)]
async fn remove_deep_strm_target_file(strm_path: &str) -> AppResult<()> {
    let Some(target) = prepare_deep_strm_target_file(strm_path).await? else {
        return Ok(());
    };
    remove_prepared_file(&target, "deep STRM target").await
}

struct PendingRemoval<'a> {
    indexing: &'a crate::runtime::IndexingState,
    library_id: i64,
    paths: Vec<PathBuf>,
}
impl PendingRemoval<'_> {
    async fn remove(&mut self, path: &FsPath, kind: &str) -> AppResult<()> {
        self.indexing
            .mark_recently_deleted_path(self.library_id, path);
        self.paths.push(path.to_owned());
        remove_prepared_file(path,kind).await.inspect_err(|error|{
            tracing::error!(library_id=self.library_id,path=%path.display(),%error,"Media deletion stopped before database removal");
        })
    }
}
impl Drop for PendingRemoval<'_> {
    fn drop(&mut self) {
        for path in &self.paths {
            self.indexing
                .unmark_recently_deleted_path(self.library_id, path);
        }
    }
}

async fn apply_removal(state: &AppState, plan: MediaRemoval) -> AppResult<()> {
    let library_id = plan.library_id;
    let paths = plan.paths();
    // Validate every wrapper before deleting a target. This avoids the
    // previously possible partial deletion when a later wrapper was outside
    // its library root or otherwise could not be inspected.
    let (wrapper_files, deep_targets) = prepare_removals(state, library_id, &paths).await?;
    let locks = lock_removals(&state.indexing, &wrapper_files, &deep_targets).await;
    let owner = state.clone();
    tokio::spawn(async move {
        let _locks = locks;
        commit_removal(&owner, plan, wrapper_files, deep_targets).await
    })
    .await
    .map_err(|error| AppError::InternalError(format!("Deletion worker failed: {error}")))?
}

async fn lock_removals(
    indexing: &crate::runtime::IndexingState,
    wrappers: &[PathBuf],
    targets: &[PathBuf],
) -> Vec<tokio::sync::OwnedMutexGuard<()>> {
    // Different STRM wrappers can point to the same file. Acquire once in
    // a stable order across all libraries, including overlapping batches.
    let paths: std::collections::BTreeSet<_> = wrappers.iter().chain(targets).collect();
    let mut locks = Vec::with_capacity(paths.len());
    for path in paths {
        locks.push(
            indexing
                .deletion_locks
                .lock_for(path.clone())
                .lock_owned()
                .await,
        );
    }
    locks
}

async fn commit_removal(
    state: &AppState,
    plan: MediaRemoval,
    wrapper_files: Vec<PathBuf>,
    deep_targets: Vec<PathBuf>,
) -> AppResult<()> {
    let library_id = plan.library_id;
    // Filesystem and PostgreSQL cannot share one transaction. The complete
    // preflight above makes predictable failures happen before any target is
    // removed; unexpected runtime failures rollback suppression markers and are
    // logged with enough context to repair manually.
    let mut pending = PendingRemoval {
        indexing: &state.indexing,
        library_id,
        paths: Vec::new(),
    };
    for path in &deep_targets {
        pending.remove(path, "deep STRM target").await?;
    }
    for path in &wrapper_files {
        pending.remove(path, "item file").await?;
    }
    prune_empty_item_parent_dirs(state, library_id, &wrapper_files).await;

    let deleted_summaries: Vec<emby_core::webhook::DeletedItemSummary> = if state
        .has_deleted_webhook_subscribers()
        && !state.indexing.is_library_import_active(library_id)
    {
        let item_ids: Vec<_> = plan.versions.iter().map(|v| v.0).collect();
        match emby_db::repo::items::get_by_ids(&state.db, &item_ids).await {
            Ok(rows) => rows
                .iter()
                .filter(|row| {
                    matches!(
                        row.r#type.as_str(),
                        "Movie" | "Episode" | "Series" | "Season"
                    )
                })
                .map(emby_db::models::MediaItemRow::to_deleted_webhook_summary)
                .collect(),
            Err(error) => {
                tracing::warn!(%library_id, %error, "Failed to load item snapshots for library.deleted webhook");
                Vec::new()
            }
        }
    } else {
        Vec::new()
    };

    let cleanup =
        emby_db::repo::items::delete_planned_versions(&state.db, library_id, &plan.versions)
            .await?;
    // The catalog has committed. Keep suppressing the resulting watcher events.
    pending.paths.clear();
    for id in &cleanup.version_ids {
        state.media_cache.invalidate_media_resource_kind(*id);
    }
    let config = &state.config;
    emby_media::artifacts::remove_deleted_media_artifacts(
        emby_media::artifacts::ArtifactDirs {
            cache_dir: &config.cache_dir,
            data_dir: &config.data_dir,
        },
        &cleanup.version_ids,
        &cleanup.media_paths,
    )
    .await;
    crate::image_store::remove_unreferenced_image_paths(state, &cleanup.image_paths).await;
    if !cleanup.version_ids.is_empty() {
        emby_db::repo::items::refresh_library_item_counts(&state.db, library_id).await?;
        tracing::info!(library_id = %library_id, version_count = cleanup.version_ids.len(), deep_target_count = deep_targets.len(), "Deleted media versions");
        state.media_cache.invalidate_media_read_cache().await;
        if !deleted_summaries.is_empty() {
            state.emit_webhook(emby_core::webhook::WebhookEvent::LibraryDeleted {
                library_id,
                items: deleted_summaries,
            });
        }
        state.broadcast_ws(WsMessage {
            message_type: "LibraryChanged".into(),
            data: json!({
                "ItemsAdded": [],
                "ItemsRemoved": cleanup.version_ids.iter().map(ToString::to_string).collect::<Vec<_>>(),
                "ItemsUpdated": [],
                "FoldersAddedTo": [],
                "FoldersRemovedFrom": [],
                "IsEmpty": false,
            }),
            message_id: Uuid::new_v4().to_string(),
        });
    }
    Ok(())
}

async fn prune_empty_item_parent_dirs(
    state: &AppState,
    library_id: i64,
    deleted_files: &[PathBuf],
) {
    if deleted_files.is_empty() {
        return;
    }
    let Ok(roots) = LibraryRoots::load(&state.db, library_id).await else {
        return;
    };
    roots.prune_empty_parent_dirs(deleted_files).await;
}

async fn prepare_removals(
    state: &AppState,
    library_id: i64,
    paths: &[&str],
) -> AppResult<(Vec<PathBuf>, Vec<PathBuf>)> {
    // Read roots and destructive policy once for the entire batch. Mixed
    // snapshots could authorize a path using a different library policy.
    let library = emby_db::repo::libraries::get_by_id(&state.db, library_id)
        .await?
        .ok_or(AppError::DeletionDenied)?;
    let deep = deep_delete_setting(&library.options)?;
    let mut roots = Vec::new();
    for raw in library.paths.as_array().ok_or(AppError::DeletionDenied)? {
        let root = raw
            .as_str()
            .filter(|root| FsPath::new(root).is_absolute())
            .ok_or(AppError::DeletionDenied)?;
        match tokio::fs::canonicalize(root).await {
            Ok(root) => roots.push(root),
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        }
    }
    let mut wrapper_files = Vec::new();
    let mut deep_targets = Vec::new();
    for &path in paths {
        if emby_media::strm::is_remote_target(path) {
            continue;
        }
        let Some(wrapper) = prepare_library_item_file_removal(&roots, path).await? else {
            continue;
        };
        if deep
            && is_strm_file_path(path)
            && let Some(target) = prepare_deep_strm_target_file(path).await?
        {
            deep_targets.push(target);
        }
        wrapper_files.push(wrapper);
    }
    wrapper_files.sort_unstable();
    wrapper_files.dedup();
    deep_targets.sort_unstable();
    deep_targets.dedup();

    Ok((wrapper_files, deep_targets))
}

fn deep_delete_setting(options: &Value) -> AppResult<bool> {
    match options
        .as_object()
        .ok_or(AppError::DeletionDenied)?
        .get("LinlangDeepDelete")
    {
        None => Ok(false),
        Some(Value::Bool(value)) => Ok(*value),
        Some(_) => Err(AppError::ValidationError(
            "Invalid LinlangDeepDelete setting".into(),
        )),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deep_delete_requires_a_boolean() {
        assert!(deep_delete_setting(&Value::Null).is_err());
        assert!(deep_delete_setting(&json!([])).is_err());
        assert!(!deep_delete_setting(&json!({})).unwrap());
        assert!(deep_delete_setting(&json!({"LinlangDeepDelete":true})).unwrap());
        assert!(deep_delete_setting(&json!({"LinlangDeepDelete":"true"})).is_err());
    }
    #[tokio::test]
    async fn deletion_rejects_paths_outside_configured_roots() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("library");
        tokio::fs::create_dir(&root).await.unwrap();
        let outside = dir.path().join("outside");
        tokio::fs::write(&outside, b"untouched").await.unwrap();
        let roots = [tokio::fs::canonicalize(root).await.unwrap()];
        assert!(matches!(
            prepare_library_item_file_removal(&roots, outside.to_str().unwrap()).await,
            Err(AppError::DeletionDenied)
        ));
    }
    #[tokio::test]
    async fn overlapping_removals_lock_each_shared_path_once() {
        let state = crate::runtime::tests::test_state();
        let paths = [PathBuf::from("wrapper"), PathBuf::from("target")];
        let locks = lock_removals(&state.indexing, &paths, &paths[1..]).await;
        assert_eq!(locks.len(), 2);
        let target = state.indexing.deletion_locks.lock_for(paths[1].clone());
        assert!(target.try_lock().is_err());
        drop(locks);
        assert!(target.try_lock().is_ok());
    }
    #[tokio::test]
    async fn uncommitted_deletion_releases_only_its_library_markers() {
        let state = crate::runtime::tests::test_state();
        let path = std::env::temp_dir().join(format!("linlang-delete-{}", Uuid::new_v4()));
        state.indexing.mark_recently_deleted_path(2, &path);
        let mut pending = PendingRemoval {
            indexing: &state.indexing,
            library_id: 1,
            paths: Vec::new(),
        };
        pending.remove(&path, "missing").await.unwrap();
        assert!(state.indexing.was_recently_deleted_by_app(1, &path));
        drop(pending);
        assert!(!state.indexing.was_recently_deleted_by_app(1, &path));
        assert!(state.indexing.was_recently_deleted_by_app(2, &path));
    }
    #[tokio::test]
    async fn deep_delete_removes_only_a_regular_local_strm_target() {
        let root = std::env::temp_dir().join(format!("linlang-deep-delete-{}", Uuid::new_v4()));
        tokio::fs::create_dir_all(&root).await.unwrap();
        let target = root.join("movie.mkv");
        let strm = root.join("movie.strm");
        tokio::fs::write(&target, b"media").await.unwrap();
        tokio::fs::write(&strm, [0xff]).await.unwrap();
        assert!(
            prepare_deep_strm_target_file(&strm.to_string_lossy())
                .await
                .is_err()
        );
        assert!(strm.exists() && target.exists());
        tokio::fs::write(&strm, format!("{}\n", target.display()))
            .await
            .unwrap();

        remove_deep_strm_target_file(strm.to_string_lossy().as_ref())
            .await
            .unwrap();

        assert!(!target.exists());
        assert!(strm.exists());
        tokio::fs::remove_dir_all(root).await.unwrap();
    }
}
