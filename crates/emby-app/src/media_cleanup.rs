//! Preflight all local files before deleting media and publishing catalog changes.
use crate::library_helpers::LibraryRoots;
use crate::runtime::{IndexingState, JobRuntime};
use crate::{AppError, AppResult, runtime::ServiceFactory};
use emby_catalog::{
    access::{UserAccessContext, require_item_row_access_with_context},
    removal::MediaRemoval,
};
use emby_core::{
    state::{FsEvent, FsEventKind, MediaResourceKind},
    webhook::{DeletedItemSummary, WebhookEvent},
};
use emby_db::{
    PgPool,
    models::LibraryRow,
    repo::{collections, external_lists, items, playlists, smart_collections},
};
use emby_media::strm::{MediaSource, read_strm_file, resolve_strm_target};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::{
    io::ErrorKind,
    path::{Path as FsPath, PathBuf},
};
use tokio::sync::broadcast;
use uuid::Uuid;

#[derive(Clone, Copy)]
pub enum DeletionAction {
    Item(i64),
    Version {
        id: Option<i64>,
        delete_parent: bool,
    },
    Preview(Option<i64>),
}

enum Plan {
    Collection(i64),
    Playlist(i64),
    Media(MediaRemoval, UserAccessContext),
}

#[derive(Clone)]
pub struct ContentDeletion {
    db: PgPool,
    authorization: emby_catalog::AuthorizationCache,
    media_cache: emby_catalog::MediaReadCache,
    indexing: IndexingState,
    jobs: JobRuntime,
    removals: RemovalEffects,
}

/// Publish a committed catalog change. Only the explicit file-deletion
/// operation owns source files or prunes their parent directories.
#[derive(Clone)]
pub(crate) struct RemovalEffects {
    config: Arc<emby_core::config::AppConfig>,
    pub(crate) events: crate::runtime::LibraryEvents,
    websocket: Arc<broadcast::Sender<String>>,
}

impl ServiceFactory {
    pub fn content_deletion(&self) -> ContentDeletion {
        ContentDeletion {
            db: self.db.clone(),
            authorization: self.authorization.clone(),
            media_cache: self.media_cache.clone(),
            indexing: self.indexing.clone(),
            jobs: self.jobs.clone(),
            removals: self.removal_effects(),
        }
    }

    pub(crate) fn removal_effects(&self) -> RemovalEffects {
        RemovalEffects {
            config: self.config.clone(),
            events: self.library_events(),
            websocket: self.ws_broadcast_tx.clone(),
        }
    }
}
impl ContentDeletion {
    pub async fn delete_items(&self, user_id: Uuid, is_admin: bool, ids: &[i64]) -> AppResult<()> {
        let mut seen = HashSet::with_capacity(ids.len());
        let unique_ids: Vec<i64> = ids.iter().copied().filter(|id| seen.insert(*id)).collect();
        if unique_ids.is_empty() {
            return Ok(());
        }

        // Preflight-authorize and plan every logical target before executing
        // any destructive filesystem or database deletion.
        let epochs = self.authorization.snapshot_epochs();
        let mut plans = Vec::with_capacity(unique_ids.len());
        for id in unique_ids {
            if let Some(plan) = self
                .plan(user_id, is_admin, DeletionAction::Item(id))
                .await?
            {
                plans.push(plan);
            }
        }
        let plans = deduplicate_plans(plans);

        let mut libraries_cache: HashMap<i64, LibraryRow> = HashMap::new();
        for plan in &plans {
            if let Plan::Media(media, _) = plan {
                let library = match libraries_cache.entry(media.library_id) {
                    std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let loaded =
                            emby_db::repo::libraries::get_by_id(&self.db, media.library_id)
                                .await?
                                .ok_or(AppError::DeletionDenied)?;
                        entry.insert(loaded)
                    }
                };
                let paths = media.paths();
                let _ = prepare_removals(library, &paths).await?;
            }
        }
        if self.authorization.snapshot_epochs() != epochs {
            return Err(AppError::Conflict(
                "Media access changed during deletion".into(),
            ));
        }

        for plan in plans {
            let owner = self.clone();
            self.jobs
                .run_owned(async move { owner.commit(plan, epochs).await })
                .await?;
        }
        Ok(())
    }

    pub async fn execute(
        &self,
        user_id: Uuid,
        is_admin: bool,
        action: DeletionAction,
    ) -> AppResult<Option<Vec<String>>> {
        let epochs = self.authorization.snapshot_epochs();
        let Some(plan) = self.plan(user_id, is_admin, action).await? else {
            return Ok(None);
        };
        if let DeletionAction::Preview(_) = action {
            let Plan::Media(media, _) = plan else {
                return Err(AppError::DeletionDenied);
            };
            if self.authorization.snapshot_epochs() != epochs {
                return Err(AppError::Conflict(
                    "Media access changed during deletion preview".into(),
                ));
            }
            return Ok(Some(media.paths().into_iter().map(str::to_owned).collect()));
        }
        let owner = self.clone();
        self.jobs
            .run_owned(async move { owner.commit(plan, epochs).await })
            .await?;
        Ok(None)
    }

    async fn plan(
        &self,
        user_id: Uuid,
        is_admin: bool,
        action: DeletionAction,
    ) -> AppResult<Option<Plan>> {
        let (target_id, group) = match action {
            DeletionAction::Item(id) => (Some(id), false),
            DeletionAction::Version { id, delete_parent } => (id, delete_parent),
            DeletionAction::Preview(id) => (id, false),
        };
        // Authoritative uncached 7-table public ID resolution so ambiguous IDs
        // fail closed with Conflict before any collection/playlist/media dispatch.
        let kind = match target_id {
            Some(id) => emby_db::repo::resource_ids::resolve_resource_kind(&self.db, id).await?,
            None => None,
        };
        if let (DeletionAction::Item(id), Some(resolved)) = (action, kind) {
            if resolved == MediaResourceKind::Collection {
                let Some(row) = collections::get_by_id(&self.db, id).await? else {
                    return Ok(None);
                };
                if !is_admin && row.user_id != Some(user_id) {
                    return Err(AppError::Forbidden(
                        "Cannot manage another user's collection".into(),
                    ));
                }
                if smart_collections::get_by_collection_id(&self.db, id)
                    .await?
                    .is_some()
                    || external_lists::get_by_target_collection_id(&self.db, id)
                        .await?
                        .is_some()
                {
                    return Err(AppError::Conflict(
                        "This collection is managed by Smart Curation; delete its rule in Smart Curation instead".into(),
                    ));
                }
                return Ok(Some(Plan::Collection(id)));
            }
            if resolved == MediaResourceKind::Playlist {
                let Some(row) = playlists::get_by_id(&self.db, id).await? else {
                    return Ok(None);
                };
                if !is_admin && row.user_id != user_id {
                    return Err(AppError::Forbidden(
                        "Cannot access another user's playlist".into(),
                    ));
                }
                return Ok(Some(Plan::Playlist(id)));
            }
        }
        self.plan_media_deletion(user_id, action, target_id, kind, group)
            .await
    }

    async fn plan_media_deletion(
        &self,
        user_id: Uuid,
        action: DeletionAction,
        target_id: Option<i64>,
        kind: Option<MediaResourceKind>,
        group: bool,
    ) -> AppResult<Option<Plan>> {
        if user_id.is_nil() {
            return Err(AppError::DeletionDenied);
        }
        let access = emby_catalog::access::AccessService {
            db: &self.db,
            authorization: &self.authorization,
        };
        let (viewer, permissions) =
            UserAccessContext::load_with_permissions(access, user_id).await?;
        if !permissions.allows("EnableContentDeletion") {
            return Err(AppError::DeletionDenied);
        }
        let Some(id) = target_id else {
            if matches!(action, DeletionAction::Preview(_)) {
                return Err(AppError::ValidationError("Invalid item ID".into()));
            }
            return Ok(None);
        };
        if kind != Some(MediaResourceKind::MediaVersion) {
            return Ok(None);
        }
        let Some(row) =
            items::get_by_id_projected(&self.db, id, emby_db::repo::items::MediaItemFields::ACCESS)
                .await?
        else {
            return Ok(None);
        };
        require_item_row_access_with_context(access, &viewer, &row).await?;
        if matches!(action, DeletionAction::Version { .. }) && !row.is_playable() {
            return Err(AppError::DeletionDenied);
        }
        let media = MediaRemoval::plan(&self.db, row, group).await?;
        // Check the whole plan. Filtering it would authorize a partial deletion.
        if !items::removal_is_visible(
            &self.db,
            media.library_id,
            &media.versions,
            viewer.visibility_policy(),
        )
        .await?
        {
            return Err(AppError::DeletionDenied);
        }
        Ok(Some(Plan::Media(media, viewer)))
    }

    async fn commit(&self, plan: Plan, epochs: (u64, u64)) -> AppResult<()> {
        let (ids, images) = match plan {
            Plan::Collection(id) => {
                use collections::DeleteCollectionOutcome;
                let images = match collections::delete_if_unmanaged(&self.db, id).await? {
                    DeleteCollectionOutcome::Deleted(paths) => paths,
                    DeleteCollectionOutcome::Managed => return Err(AppError::Conflict(
                        "This collection is managed by Smart Curation; delete its rule in Smart Curation instead".into(),
                    )),
                    DeleteCollectionOutcome::NotFound => return Ok(()),
                };
                (vec![id], images)
            }
            Plan::Playlist(id) => {
                playlists::delete(&self.db, id).await?;
                (vec![id], Vec::new())
            }
            Plan::Media(media, viewer) => {
                return commit_removal(self, media, viewer.visibility_policy(), epochs).await;
            }
        };
        invalidate(&self.media_cache, &ids).await;
        self.removals.clean_images(&self.db, &images).await;
        Ok(())
    }
}

async fn invalidate(cache: &emby_catalog::MediaReadCache, ids: &[i64]) {
    for &id in ids {
        cache.invalidate_media_resource_kind(id);
    }
    cache.invalidate_media_read_cache().await;
}

enum PlanIdentity {
    Collection(i64),
    Playlist(i64),
    Media(HashSet<i64>),
}

fn deduplicate_plan_mask(identities: &[PlanIdentity]) -> Vec<bool> {
    let mut seen_collections = HashSet::new();
    let mut seen_playlists = HashSet::new();
    let mut keep = vec![true; identities.len()];
    for (i, identity) in identities.iter().enumerate() {
        match identity {
            PlanIdentity::Collection(id) => {
                if !seen_collections.insert(*id) {
                    keep[i] = false;
                }
            }
            PlanIdentity::Playlist(id) => {
                if !seen_playlists.insert(*id) {
                    keep[i] = false;
                }
            }
            PlanIdentity::Media(set_i) => {
                let subsumed = identities.iter().enumerate().any(|(j, other)| {
                    if j == i {
                        return false;
                    }
                    let PlanIdentity::Media(set_j) = other else {
                        return false;
                    };
                    set_i.is_subset(set_j) && (set_i.len() < set_j.len() || j < i)
                });
                if subsumed {
                    keep[i] = false;
                }
            }
        }
    }
    keep
}

/// Remove duplicate collection/playlist plans and media plans whose target
/// version set is already covered by a broader parent cascade (e.g. Series +
/// Season + Episode in any order).
fn deduplicate_plans(plans: Vec<Plan>) -> Vec<Plan> {
    let identities: Vec<PlanIdentity> = plans
        .iter()
        .map(|plan| match plan {
            Plan::Collection(id) => PlanIdentity::Collection(*id),
            Plan::Playlist(id) => PlanIdentity::Playlist(*id),
            Plan::Media(media, _) => {
                PlanIdentity::Media(media.versions.iter().map(|(id, _)| *id).collect())
            }
        })
        .collect();
    let keep = deduplicate_plan_mask(&identities);
    plans
        .into_iter()
        .zip(keep)
        .filter_map(|(plan, kept)| kept.then_some(plan))
        .collect()
}

impl RemovalEffects {
    async fn clean_images(&self, db: &PgPool, paths: &[String]) {
        if !paths.is_empty()
            && let Err(error) =
                crate::artwork::remove_unreferenced_image_paths(db, &self.config.cache_dir, paths)
                    .await
        {
            tracing::warn!(%error, "Cannot identify unreferenced cached artwork");
        }
    }

    pub(crate) async fn publish(
        &self,
        db: &PgPool,
        cache: &emby_catalog::MediaReadCache,
        library_id: i64,
        cleanup: &items::DeletedMediaCleanup,
        summaries: Vec<DeletedItemSummary>,
    ) {
        cache.invalidate_deleted_media(
            &cleanup.version_ids,
            &cleanup.affected_entity_ids,
            &cleanup.affected_parent_version_ids,
        );
        if cleanup.version_ids.is_empty() {
            return;
        }
        if !summaries.is_empty() {
            self.events.emit_webhook(WebhookEvent::LibraryDeleted {
                library_id,
                items: summaries,
            });
        }
        let removed = crate::indexing::library_changed_item_ids(
            &cleanup.version_ids,
            cleanup.version_ids.len(),
        );
        let folders = if removed.is_empty() {
            vec![library_id.to_string()]
        } else {
            Vec::new()
        };
        crate::runtime::broadcast_library_changed(&self.websocket, &[], &removed, &[], &folders);
        crate::artifacts::remove_deleted_media_artifacts(
            crate::artifacts::ArtifactDirs {
                cache_dir: &self.config.cache_dir,
                data_dir: &self.config.data_dir,
            },
            &cleanup.version_ids,
            &cleanup.media_paths,
        )
        .await;
        self.clean_images(db, &cleanup.image_paths).await;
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
    let parent = tokio::fs::canonicalize(target.parent().ok_or(AppError::DeletionDenied)?).await?;
    Ok(Some(
        parent.join(target.file_name().ok_or(AppError::DeletionDenied)?),
    ))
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

pub(crate) async fn lock_removals(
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

fn enqueue_deleted_wrapper_reconcile(
    indexing: &crate::runtime::IndexingState,
    library_id: i64,
    removed_wrappers: Vec<PathBuf>,
) {
    if removed_wrappers.is_empty() {
        return;
    }
    let mut overflow = false;
    for path in removed_wrappers {
        let event = FsEvent {
            library_id: Some(library_id),
            path: path.clone(),
            kind: FsEventKind::Deleted,
        };
        match indexing.fs_event_tx.try_send(event) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                overflow = true;
                tracing::warn!(
                    %library_id,
                    path = %path.display(),
                    "FS event queue full while reconciling already-unlinked media wrapper"
                );
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                tracing::warn!(
                    %library_id,
                    path = %path.display(),
                    "FS event queue closed while reconciling already-unlinked media wrapper"
                );
                return;
            }
        }
    }
    if overflow {
        let _ = indexing.fs_event_tx.try_send(FsEvent {
            library_id: Some(library_id),
            path: PathBuf::from("/"),
            kind: FsEventKind::ManualRefresh,
        });
    }
}

async fn unlink_prepared_files(
    pending: &mut PendingRemoval<'_>,
    targets: &[PathBuf],
    wrappers: &[PathBuf],
) -> Result<Vec<PathBuf>, (AppError, Vec<PathBuf>)> {
    let mut removed_wrappers = Vec::with_capacity(wrappers.len());
    for path in targets {
        if let Err(error) = pending.remove(path, "deep STRM target").await {
            return Err((error, removed_wrappers));
        }
    }
    for path in wrappers {
        match pending.remove(path, "item file").await {
            Ok(()) => removed_wrappers.push(path.clone()),
            Err(error) => return Err((error, removed_wrappers)),
        }
    }
    Ok(removed_wrappers)
}

async fn commit_removal(
    state: &ContentDeletion,
    plan: MediaRemoval,
    policy: emby_db::repo::VisibilityPolicy<'_>,
    epochs: (u64, u64),
) -> AppResult<()> {
    let library_id = plan.library_id;
    let library = emby_db::repo::libraries::get_by_id(&state.db, library_id)
        .await?
        .ok_or(AppError::DeletionDenied)?;
    let paths = plan.paths();
    let files = prepare_removals(&library, &paths).await?;
    let _locks = lock_removals(&state.indexing, &files.wrappers, &files.targets).await;
    let summaries = if state.removals.events.has_deleted_webhook_subscribers()
        && !state.indexing.is_library_import_active(library_id)
    {
        let ids: Vec<_> = plan.versions.iter().map(|v| v.0).collect();
        items::deletion_summaries(&state.db, &ids).await?
    } else {
        Vec::new()
    };

    // No additional pool checkout while the transaction holds the rows.
    let staged =
        items::stage_planned_versions(&state.db, &library, &plan.versions, plan.scope, policy)
            .await?;
    files.revalidate(&library, &paths).await?;
    if state.authorization.snapshot_epochs() != epochs {
        return Err(AppError::Conflict(
            "Media access changed during deletion".into(),
        ));
    }
    let mut pending = PendingRemoval {
        indexing: &state.indexing,
        library_id,
        paths: Vec::new(),
    };
    let removed_wrappers =
        match unlink_prepared_files(&mut pending, &files.targets, &files.wrappers).await {
            Ok(removed_wrappers) => removed_wrappers,
            Err((error, removed_wrappers)) => {
                // Drop staged DB tx and recently-deleted markers FIRST so synthetic
                // delete events can reconcile already-unlinked wrappers cleanly.
                drop(staged);
                drop(pending);
                enqueue_deleted_wrapper_reconcile(&state.indexing, library_id, removed_wrappers);
                return Err(error);
            }
        };
    let cleanup = match staged.commit().await {
        Ok(cleanup) => cleanup,
        Err(error) => {
            tracing::error!(%library_id, %error, "Catalog commit failed after file removal");
            let had_removed_files = !pending.paths.is_empty();
            drop(pending);
            if had_removed_files {
                // Physical files were already removed on disk and the database
                // commit outcome may be uncertain (e.g. lost acknowledgement).
                // Conservatively invalidate local caches without retrying file deletion.
                state.media_cache.invalidate_media_read_cache().await;
                state.media_cache.clear_media_resource_kinds();
            }
            enqueue_deleted_wrapper_reconcile(&state.indexing, library_id, removed_wrappers);
            return Err(error.into());
        }
    };
    pending.paths.clear();
    state
        .removals
        .publish(
            &state.db,
            &state.media_cache,
            library_id,
            &cleanup,
            summaries,
        )
        .await;
    prune_empty_item_parent_dirs(state, library_id, &files.wrappers).await;
    tracing::info!(%library_id, version_count = cleanup.version_ids.len(), deep_target_count = files.targets.len(), "Deleted media versions");
    Ok(())
}

async fn prune_empty_item_parent_dirs(
    state: &ContentDeletion,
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

#[derive(PartialEq, Eq)]
struct PreparedFiles {
    wrappers: Vec<PathBuf>,
    targets: Vec<PathBuf>,
    identities: Vec<FileIdentity>,
}

#[derive(PartialEq, Eq)]
struct FileIdentity {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    length: u64,
    modified: std::time::SystemTime,
}

impl PreparedFiles {
    async fn revalidate(&self, library: &LibraryRow, paths: &[&str]) -> AppResult<()> {
        if *self != prepare_removals(library, paths).await? {
            return Err(AppError::Conflict("Files changed during deletion".into()));
        }
        Ok(())
    }
}

async fn prepare_removals(library: &LibraryRow, paths: &[&str]) -> AppResult<PreparedFiles> {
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

    let mut identities = Vec::with_capacity(wrapper_files.len() + deep_targets.len());
    for path in wrapper_files.iter().chain(&deep_targets) {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        let metadata = tokio::fs::symlink_metadata(path).await?;
        identities.push(FileIdentity {
            #[cfg(unix)]
            device: metadata.dev(),
            #[cfg(unix)]
            inode: metadata.ino(),
            length: metadata.len(),
            modified: metadata.modified()?,
        });
    }
    Ok(PreparedFiles {
        wrappers: wrapper_files,
        targets: deep_targets,
        identities,
    })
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
    use serde_json::json;
    #[tokio::test]
    async fn deletion_observes_subscription_changes_after_construction() {
        let (sender, _receiver) = tokio::sync::mpsc::channel(1);
        let app = crate::runtime::tests::test_state().with_webhook_sender(sender);
        let service = app.content_deletion();
        let events = app.library_events();
        assert!(!service.removals.events.has_deleted_webhook_subscribers());
        events.set_deleted_webhook_subscribers(true);
        assert!(service.removals.events.has_deleted_webhook_subscribers());
        events.set_deleted_webhook_subscribers(false);
        assert!(!service.removals.events.has_deleted_webhook_subscribers());
    }
    #[tokio::test]
    async fn deletion_owner_outlives_the_request_and_drains_during_shutdown() {
        use std::time::Duration;
        let state = crate::runtime::tests::test_state();
        let service = state.content_deletion();
        let worker = service.clone();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let request = tokio::spawn(async move {
            worker
                .jobs
                .run_owned(async move {
                    entered.send(()).unwrap();
                    released.await.unwrap();
                    Ok::<_, AppError>(())
                })
                .await
        });
        started.await.unwrap();
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        state
            .jobs
            .cancel_all_jobs(emby_core::jobs::CancelReason::ServerShutdown);
        assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
        assert!(matches!(
            service
                .jobs
                .run_owned::<(), AppError>(async { panic!("late deletion") })
                .await,
            Err(AppError::ServiceUnavailable(_))
        ));
        release.send(()).unwrap();
        assert!(
            state
                .jobs
                .wait_for_active_jobs(Duration::from_secs(1))
                .await
        );
    }

    #[tokio::test]
    async fn deep_delete_rejects_a_retargeted_wrapper_after_waiting_for_ownership() {
        let root = tempfile::tempdir().unwrap();
        let wrapper = root.path().join("film.strm");
        let before = root.path().join("before.mkv");
        let after = root.path().join("after.mkv");
        for path in [&before, &after] {
            tokio::fs::write(path, b"media").await.unwrap();
        }
        let library = LibraryRow {
            kind: "physical".into(),
            external_list_id: None,
            id: 2,
            name: "test".into(),
            r#type: "movies".into(),
            paths: json!([root.path()]),
            options: json!({"LinlangDeepDelete":true}),
            created_at: chrono::Utc::now(),
            last_scan_at: None,
        };
        let paths = [wrapper.to_str().unwrap()];
        tokio::fs::write(&wrapper, before.to_str().unwrap())
            .await
            .unwrap();
        let plan = prepare_removals(&library, &paths).await.unwrap();
        tokio::fs::write(&wrapper, after.to_str().unwrap())
            .await
            .unwrap();
        assert!(matches!(
            plan.revalidate(&library, &paths).await,
            Err(AppError::Conflict(_))
        ));
        assert!(before.exists() && after.exists() && wrapper.exists());
    }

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

    #[tokio::test]
    async fn partial_unlink_failure_clears_pending_markers_and_enqueues_synthetic_deletes() {
        let mut state = crate::runtime::tests::test_state();
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        state.indexing.fs_event_tx = tx;

        let dir = tempfile::tempdir().unwrap();
        let wrapper1 = dir.path().join("ep1.mkv");
        let wrapper2_dir = dir.path().join("ep2_cannot_unlink_dir");
        tokio::fs::write(&wrapper1, b"video").await.unwrap();
        tokio::fs::create_dir(&wrapper2_dir).await.unwrap();

        let library_id = 42_i64;
        let mut pending = PendingRemoval {
            indexing: &state.indexing,
            library_id,
            paths: Vec::new(),
        };
        let result =
            unlink_prepared_files(&mut pending, &[], &[wrapper1.clone(), wrapper2_dir.clone()])
                .await;
        let (error, removed_wrappers) = result.unwrap_err();
        assert!(matches!(error, AppError::IoError(_)));
        assert_eq!(removed_wrappers, vec![wrapper1.clone()]);
        assert!(!wrapper1.exists());
        assert!(wrapper2_dir.exists());

        // Drop pending markers BEFORE enqueuing reconciliation events.
        drop(pending);
        assert!(
            !state
                .indexing
                .was_recently_deleted_by_app(library_id, &wrapper1)
        );
        assert!(
            !state
                .indexing
                .was_recently_deleted_by_app(library_id, &wrapper2_dir)
        );

        enqueue_deleted_wrapper_reconcile(&state.indexing, library_id, removed_wrappers);
        let event = rx.try_recv().unwrap();
        assert_eq!(event.library_id, Some(library_id));
        assert_eq!(event.path, wrapper1);
        assert!(matches!(event.kind, FsEventKind::Deleted));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn bulk_deletion_deduplicates_overlapping_parent_child_cascades_in_any_order() {
        let series = PlanIdentity::Media(HashSet::from([10, 20, 30]));
        let season = PlanIdentity::Media(HashSet::from([20, 30]));
        let episode = PlanIdentity::Media(HashSet::from([30]));
        let sibling_movie_a = PlanIdentity::Media(HashSet::from([40]));
        let sibling_movie_b = PlanIdentity::Media(HashSet::from([41]));

        // Child listed before parent: child and intermediate season are subsumed.
        assert_eq!(
            deduplicate_plan_mask(&[
                PlanIdentity::Media(HashSet::from([30])),
                PlanIdentity::Media(HashSet::from([20, 30])),
                PlanIdentity::Media(HashSet::from([10, 20, 30])),
            ]),
            vec![false, false, true]
        );

        // Parent before child + distinct siblings + duplicate collections/playlists.
        assert_eq!(
            deduplicate_plan_mask(&[
                series,
                season,
                episode,
                sibling_movie_a,
                sibling_movie_b,
                PlanIdentity::Media(HashSet::from([40])),
                PlanIdentity::Collection(50),
                PlanIdentity::Collection(50),
                PlanIdentity::Playlist(60),
                PlanIdentity::Playlist(60),
            ]),
            vec![
                true, false, false, true, true, false, true, false, true, false
            ]
        );
    }
}
