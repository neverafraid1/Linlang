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
use emby_media::{
    probe::LocalProbeRootPolicy,
    strm::{MediaSource, read_strm_file, resolve_strm_target},
};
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
    streams: crate::streaming::StreamSlots,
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
            streams: self.session_cache.streams.clone(),
        }
    }
}
impl ContentDeletion {
    pub fn attach_transcode_manager(&self, tm: Arc<emby_media::transcode::TranscodeManager>) {
        self.removals.streams.attach_transcode_manager(tm);
    }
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
                let deep_policy = self
                    .load_deep_delete_policy_if_needed(library, &paths)
                    .await?;
                let _ = prepare_removals(library, &paths, deep_policy.as_ref()).await?;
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
            let preview_paths = self.preview_media_paths(&media).await?;
            if self.authorization.snapshot_epochs() != epochs {
                return Err(AppError::Conflict(
                    "Media access changed during deletion preview".into(),
                ));
            }
            return Ok(Some(preview_paths));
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

    async fn load_deep_delete_policy(
        &self,
        library: &LibraryRow,
    ) -> AppResult<LocalProbeRootPolicy> {
        let mut policy = crate::delivery::load_library_read_policy(
            &self.db,
            library.id,
            true,
            self.indexing.cloud.as_deref(),
            None,
        )
        .await
        .map_err(|error| match error {
            AppError::NotFound(_) => AppError::DeletionDenied,
            other => other,
        })?;
        if policy.excluded_roots.is_empty() {
            append_other_library_excluded_roots(&self.db, library.id, &mut policy.excluded_roots)
                .await?;
        }
        Ok(policy)
    }

    async fn load_deep_delete_policy_if_needed(
        &self,
        library: &LibraryRow,
        paths: &[&str],
    ) -> AppResult<Option<LocalProbeRootPolicy>> {
        if !deep_delete_setting(&library.options)? || !has_local_strm_path(paths) {
            return Ok(None);
        }
        self.load_deep_delete_policy(library).await.map(Some)
    }

    async fn filter_referenced_deep_targets(
        &self,
        versions: &[(i64, Option<String>)],
        files: &mut PreparedFiles,
    ) -> AppResult<()> {
        let db = &self.db;
        retain_unreferenced_deep_targets(files, versions, |exclude_id, path| async move {
            Ok(items::archive::is_path_referenced_elsewhere(db, exclude_id, &path).await?)
        })
        .await
    }

    async fn preview_media_paths(&self, media: &MediaRemoval) -> AppResult<Vec<String>> {
        let paths = media.paths();
        let mut preview: Vec<String> = paths.iter().map(|&path| path.to_owned()).collect();
        let library = emby_db::repo::libraries::get_by_id(&self.db, media.library_id)
            .await?
            .ok_or(AppError::DeletionDenied)?;
        let Some(deep_policy) = self
            .load_deep_delete_policy_if_needed(&library, &paths)
            .await?
        else {
            return Ok(preview);
        };
        let mut files = prepare_removals(&library, &paths, Some(&deep_policy)).await?;
        self.filter_referenced_deep_targets(&media.versions, &mut files)
            .await?;
        append_preview_deep_targets(&mut preview, &files.targets);
        Ok(preview)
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
    pub(crate) fn attach_transcode_manager(
        &self,
        tm: Arc<emby_media::transcode::TranscodeManager>,
    ) {
        self.streams.attach_transcode_manager(tm);
    }

    pub(crate) fn evict_active_items(&self, item_ids: &HashSet<i64>) {
        if item_ids.is_empty() {
            return;
        }
        self.streams.evict_items(item_ids);
        if let Some(tm) = self.streams.transcode_manager() {
            tm.cancel_by_items(item_ids);
        }
    }

    pub(crate) async fn evict_missing_items(&self, db: &PgPool) {
        let mut candidates = self.streams.active_item_ids(tokio::time::Instant::now());
        if let Some(tm) = self.streams.transcode_manager() {
            for entry in tm.active_tasks.iter() {
                if let Ok(id) = entry.value().item_id.trim().parse::<i64>()
                    && id > 0
                {
                    candidates.insert(id);
                }
            }
        }
        if candidates.is_empty() {
            return;
        }
        let query_ids: Vec<i64> = candidates.iter().copied().collect();
        match items::get_by_ids_projected(db, &query_ids, items::MediaItemFields::ACCESS).await {
            Ok(existing) => {
                let existing_ids: HashSet<i64> = existing.into_iter().map(|row| row.id).collect();
                let missing: HashSet<i64> = candidates
                    .into_iter()
                    .filter(|id| !existing_ids.contains(id))
                    .collect();
                self.evict_active_items(&missing);
            }
            Err(error) => {
                tracing::warn!(%error, "Failed to inspect active stream items after library removal");
            }
        }
    }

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
        let deleted_ids: HashSet<i64> = cleanup.version_ids.iter().copied().collect();
        self.evict_active_items(&deleted_ids);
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

fn has_local_strm_path(paths: &[&str]) -> bool {
    paths
        .iter()
        .any(|path| !emby_media::strm::is_remote_target(path) && is_strm_file_path(path))
}

async fn append_other_library_excluded_roots(
    db: &PgPool,
    library_id: i64,
    excluded_roots: &mut Vec<PathBuf>,
) -> AppResult<()> {
    for (other_id, paths) in crate::library_helpers::physical_library_paths(db, None).await? {
        if other_id == library_id {
            continue;
        }
        for raw in paths {
            let candidate = FsPath::new(&raw);
            if !candidate.is_absolute() {
                continue;
            }
            match tokio::fs::canonicalize(candidate).await {
                Ok(canon) => {
                    if !excluded_roots.contains(&canon) {
                        excluded_roots.push(canon);
                    }
                }
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(())
}

fn is_deep_target_authorized(
    own_roots: &[PathBuf],
    policy: &LocalProbeRootPolicy,
    canonical_target: &FsPath,
) -> bool {
    if !policy.allows(canonical_target) {
        return false;
    }
    !policy.excluded_roots.iter().any(|excluded| {
        canonical_target.starts_with(excluded)
            && !own_roots.iter().any(|own| own.starts_with(excluded))
    })
}

async fn is_target_known_outside_deep_policy(
    target: &FsPath,
    own_roots: &[PathBuf],
    policy: &LocalProbeRootPolicy,
) -> bool {
    if let Ok(canon) = tokio::fs::canonicalize(target).await {
        return !is_deep_target_authorized(own_roots, policy, &canon);
    }
    if let Some(parent) = target.parent()
        && let Ok(canon_parent) = tokio::fs::canonicalize(parent).await
    {
        return !is_deep_target_authorized(own_roots, policy, &canon_parent);
    }
    false
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ResolvedDeepTarget {
    canonical: PathBuf,
    raw: PathBuf,
    wrapper: String,
}

async fn prepare_deep_strm_target_file(
    strm_path_str: &str,
    own_roots: &[PathBuf],
    policy: &LocalProbeRootPolicy,
) -> AppResult<Option<ResolvedDeepTarget>> {
    let strm_path = PathBuf::from(strm_path_str);
    if !strm_path.is_absolute() || !is_strm_file_path(strm_path_str) {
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
        tracing::warn!(strm_path = %strm_path.display(), target = %target.display(), "Refusing non-absolute STRM target during deep deletion");
        return Err(AppError::DeletionDenied);
    }
    let target_metadata = match tokio::fs::symlink_metadata(&target).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) if error.kind() == ErrorKind::PermissionDenied => {
            if is_target_known_outside_deep_policy(&target, own_roots, policy).await {
                tracing::warn!(
                    strm_path = %strm_path.display(),
                    target = %target.display(),
                    "Refusing deep STRM deletion outside authorized library roots"
                );
                return Err(AppError::DeletionDenied);
            }
            return Err(AppError::IoError(std::io::Error::new(
                error.kind(),
                format!("Cannot inspect STRM target {}: {error}", target.display()),
            )));
        }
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
    let canonical = parent.join(target.file_name().ok_or(AppError::DeletionDenied)?);
    if !is_deep_target_authorized(own_roots, policy, &canonical) {
        tracing::warn!(
            strm_path = %strm_path.display(),
            target = %target.display(),
            resolved = %canonical.display(),
            "Refusing deep STRM deletion outside authorized library roots"
        );
        return Err(AppError::DeletionDenied);
    }
    Ok(Some(ResolvedDeepTarget {
        canonical,
        raw: target,
        wrapper: strm_path_str.to_owned(),
    }))
}

#[cfg(test)]
async fn remove_deep_strm_target_file(
    strm_path: &str,
    own_roots: &[PathBuf],
    policy: &LocalProbeRootPolicy,
) -> AppResult<()> {
    let Some(target) = prepare_deep_strm_target_file(strm_path, own_roots, policy).await? else {
        return Ok(());
    };
    remove_prepared_file(&target.canonical, "deep STRM target").await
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
    let deep_policy = state
        .load_deep_delete_policy_if_needed(&library, &paths)
        .await?;
    let mut files = prepare_removals(&library, &paths, deep_policy.as_ref()).await?;
    let _locks = lock_removals(&state.indexing, &files.wrappers, &files.targets).await;
    state
        .filter_referenced_deep_targets(&plan.versions, &mut files)
        .await?;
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
    files
        .revalidate(&library, &paths, deep_policy.as_ref())
        .await?;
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
    resolved_targets: Vec<ResolvedDeepTarget>,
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
    async fn revalidate(
        &self,
        library: &LibraryRow,
        paths: &[&str],
        deep_policy: Option<&LocalProbeRootPolicy>,
    ) -> AppResult<()> {
        let fresh = prepare_removals(library, paths, deep_policy).await?;
        if self.wrappers != fresh.wrappers
            || self.resolved_targets != fresh.resolved_targets
            || self.identities != fresh.identities
        {
            return Err(AppError::Conflict("Files changed during deletion".into()));
        }
        Ok(())
    }
}

fn append_preview_deep_targets(preview: &mut Vec<String>, targets: &[PathBuf]) {
    for target in targets {
        let text = target.to_string_lossy();
        if !preview.iter().any(|existing| existing == text.as_ref()) {
            preview.push(text.into_owned());
        }
    }
}

fn collect_target_reference_candidates(
    canonical: &FsPath,
    matching_wrappers: &[&ResolvedDeepTarget],
) -> Option<Vec<String>> {
    let canonical_str = canonical.to_str()?;
    let mut candidates = vec![canonical_str.to_owned()];
    for item in matching_wrappers {
        let raw_str = item.raw.to_str()?;
        if !candidates.iter().any(|existing| existing == raw_str) {
            candidates.push(raw_str.to_owned());
        }
    }
    Some(candidates)
}

async fn retain_unreferenced_deep_targets<F, Fut>(
    files: &mut PreparedFiles,
    versions: &[(i64, Option<String>)],
    mut is_referenced: F,
) -> AppResult<()>
where
    F: FnMut(Option<i64>, String) -> Fut,
    Fut: Future<Output = AppResult<bool>>,
{
    if files.targets.is_empty() {
        return Ok(());
    }
    let mut retained = Vec::with_capacity(files.targets.len());
    for canonical in &files.targets {
        let matching_wrappers: Vec<&ResolvedDeepTarget> = files
            .resolved_targets
            .iter()
            .filter(|item| &item.canonical == canonical)
            .collect();
        let mut referring_ids: Vec<i64> = versions
            .iter()
            .filter_map(|(id, path)| {
                let path = path.as_deref()?;
                matching_wrappers
                    .iter()
                    .any(|item| item.wrapper == path)
                    .then_some(*id)
            })
            .collect();
        referring_ids.sort_unstable();
        referring_ids.dedup();
        let exclude_version_id = match referring_ids.as_slice() {
            [only] => Some(*only),
            _ => None,
        };

        let Some(candidate_paths) =
            collect_target_reference_candidates(canonical, &matching_wrappers)
        else {
            tracing::warn!(
                path = %canonical.display(),
                "Skipping deep STRM target with non-UTF-8 path"
            );
            continue;
        };

        let mut still_referenced = false;
        for candidate in candidate_paths {
            if is_referenced(exclude_version_id, candidate).await? {
                still_referenced = true;
                break;
            }
        }
        if !still_referenced {
            retained.push(canonical.clone());
        } else {
            tracing::info!(
                target = %canonical.display(),
                "Skipping deep STRM target deletion because another media version still references it"
            );
        }
    }
    files.targets = retained;
    Ok(())
}

async fn prepare_removals(
    library: &LibraryRow,
    paths: &[&str],
    deep_policy: Option<&LocalProbeRootPolicy>,
) -> AppResult<PreparedFiles> {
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
    let mut resolved_targets = Vec::new();
    for &path in paths {
        if emby_media::strm::is_remote_target(path) {
            continue;
        }
        let Some(wrapper) = prepare_library_item_file_removal(&roots, path).await? else {
            continue;
        };
        if deep && is_strm_file_path(path) {
            let policy = deep_policy.ok_or(AppError::DeletionDenied)?;
            if let Some(target) = prepare_deep_strm_target_file(path, &roots, policy).await? {
                resolved_targets.push(target);
            }
        }
        wrapper_files.push(wrapper);
    }
    wrapper_files.sort_unstable();
    wrapper_files.dedup();
    resolved_targets.sort_unstable();
    resolved_targets.dedup();
    let mut deep_targets: Vec<PathBuf> = resolved_targets
        .iter()
        .map(|target| target.canonical.clone())
        .collect();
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
        resolved_targets,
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
        let canon_root = tokio::fs::canonicalize(root.path()).await.unwrap();
        let policy = LocalProbeRootPolicy::direct_only(vec![canon_root]);
        tokio::fs::write(&wrapper, before.to_str().unwrap())
            .await
            .unwrap();
        let plan = prepare_removals(&library, &paths, Some(&policy))
            .await
            .unwrap();
        tokio::fs::write(&wrapper, after.to_str().unwrap())
            .await
            .unwrap();
        assert!(matches!(
            plan.revalidate(&library, &paths, Some(&policy)).await,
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
        let canon_root = tokio::fs::canonicalize(&root).await.unwrap();
        let own_roots = [canon_root.clone()];
        let policy = LocalProbeRootPolicy::direct_only(vec![canon_root]);
        let target = root.join("movie.mkv");
        let strm = root.join("movie.strm");
        tokio::fs::write(&target, b"media").await.unwrap();
        tokio::fs::write(&strm, [0xff]).await.unwrap();
        assert!(
            prepare_deep_strm_target_file(&strm.to_string_lossy(), &own_roots, &policy)
                .await
                .is_err()
        );
        assert!(strm.exists() && target.exists());
        tokio::fs::write(&strm, format!("{}\n", target.display()))
            .await
            .unwrap();

        remove_deep_strm_target_file(strm.to_string_lossy().as_ref(), &own_roots, &policy)
            .await
            .unwrap();

        assert!(!target.exists());
        assert!(strm.exists());
        tokio::fs::remove_dir_all(root).await.unwrap();
    }

    #[tokio::test]
    async fn deep_delete_enforces_root_boundaries_cross_library_exclusion_references_and_preview() {
        let dir = tempfile::tempdir().unwrap();
        let lib_b_strm = dir.path().join("strm/libB");
        let shared_cd2 = dir.path().join("mnt/cd2");
        let unassigned = shared_cd2.join("unassigned");
        let lib_a_root = shared_cd2.join("libA_private");
        let outside = dir.path().join("outside");
        for folder in [&lib_b_strm, &unassigned, &lib_a_root, &outside] {
            tokio::fs::create_dir_all(folder).await.unwrap();
        }
        let canon_lib_b = tokio::fs::canonicalize(&lib_b_strm).await.unwrap();
        let canon_shared = tokio::fs::canonicalize(&shared_cd2).await.unwrap();
        let canon_lib_a = tokio::fs::canonicalize(&lib_a_root).await.unwrap();

        let library = LibraryRow {
            kind: "physical".into(),
            external_list_id: None,
            id: 2,
            name: "libB".into(),
            r#type: "movies".into(),
            paths: json!([lib_b_strm]),
            options: json!({"LinlangDeepDelete": true}),
            created_at: chrono::Utc::now(),
            last_scan_at: None,
        };
        let policy = LocalProbeRootPolicy {
            direct_roots: vec![canon_lib_b.clone()],
            shared_roots: vec![canon_shared.clone()],
            excluded_roots: vec![canon_lib_a.clone()],
        };

        // 1. Out-of-roots target must fail closed with DeletionDenied.
        let secret = outside.join("secret.mkv");
        tokio::fs::write(&secret, b"secret").await.unwrap();
        let strm_outside = lib_b_strm.join("escape.strm");
        tokio::fs::write(&strm_outside, secret.to_str().unwrap())
            .await
            .unwrap();
        assert!(matches!(
            prepare_removals(&library, &[strm_outside.to_str().unwrap()], Some(&policy)).await,
            Err(AppError::DeletionDenied)
        ));
        assert!(secret.exists());

        // 2. Target inside another library's excluded root must fail closed even
        //    under shared roots or explicit AllowedLocalStrmRoots in direct_roots.
        let lib_a_movie = lib_a_root.join("private.mkv");
        tokio::fs::write(&lib_a_movie, b"lib-a").await.unwrap();
        let strm_cross = lib_b_strm.join("cross.strm");
        tokio::fs::write(&strm_cross, lib_a_movie.to_str().unwrap())
            .await
            .unwrap();
        assert!(matches!(
            prepare_removals(&library, &[strm_cross.to_str().unwrap()], Some(&policy)).await,
            Err(AppError::DeletionDenied)
        ));
        let explicit_shared_policy = LocalProbeRootPolicy {
            direct_roots: vec![canon_lib_b.clone(), canon_shared.clone()],
            shared_roots: Vec::new(),
            excluded_roots: vec![canon_lib_a],
        };
        assert!(matches!(
            prepare_removals(
                &library,
                &[strm_cross.to_str().unwrap()],
                Some(&explicit_shared_policy)
            )
            .await,
            Err(AppError::DeletionDenied)
        ));
        assert!(lib_a_movie.exists());

        // 3. Legitimate shared-root target passes policy, respects reference check,
        //    keeps revalidate consistent when skipped, and appears in preview when unreferenced.
        let allowed_movie = unassigned.join("ok.mkv");
        let shared_movie = unassigned.join("still_referenced.mkv");
        tokio::fs::write(&allowed_movie, b"ok").await.unwrap();
        tokio::fs::write(&shared_movie, b"referenced")
            .await
            .unwrap();
        let canon_allowed = tokio::fs::canonicalize(&allowed_movie).await.unwrap();
        let canon_shared_movie = tokio::fs::canonicalize(&shared_movie).await.unwrap();

        let strm_ok = lib_b_strm.join("ok.strm");
        let strm_ref = lib_b_strm.join("ref.strm");
        tokio::fs::write(&strm_ok, allowed_movie.to_str().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&strm_ref, shared_movie.to_str().unwrap())
            .await
            .unwrap();

        let ok_str = strm_ok.to_str().unwrap();
        let ref_str = strm_ref.to_str().unwrap();
        let paths = [ok_str, ref_str];
        let versions = vec![
            (10_i64, Some(ok_str.to_owned())),
            (11_i64, Some(ref_str.to_owned())),
        ];
        let mut prepared = prepare_removals(&library, &paths, Some(&policy))
            .await
            .unwrap();
        assert_eq!(prepared.targets.len(), 2);

        let referenced_path = canon_shared_movie.to_string_lossy().into_owned();
        let mut seen_excludes = Vec::new();
        retain_unreferenced_deep_targets(&mut prepared, &versions, |exclude_id, candidate| {
            seen_excludes.push((exclude_id, candidate.clone()));
            let is_ref = candidate == referenced_path;
            async move { Ok(is_ref) }
        })
        .await
        .unwrap();

        assert_eq!(prepared.targets, vec![canon_allowed.clone()]);
        assert!(seen_excludes.contains(&(Some(10), canon_allowed.to_string_lossy().into_owned())));
        assert!(seen_excludes.contains(&(Some(11), referenced_path)));
        // Skipping a referenced target must not falsely fail revalidate().
        prepared
            .revalidate(&library, &paths, Some(&policy))
            .await
            .unwrap();

        // Preview includes wrappers + eligible unreferenced deep targets only.
        let mut preview: Vec<String> = paths.iter().map(|&p| p.to_owned()).collect();
        append_preview_deep_targets(&mut preview, &prepared.targets);
        assert_eq!(
            preview,
            vec![
                ok_str.to_owned(),
                ref_str.to_owned(),
                canon_allowed.to_string_lossy().into_owned(),
            ]
        );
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
