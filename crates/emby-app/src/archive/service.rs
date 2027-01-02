use super::{
    config::*,
    storage::{Location, Storage, relative},
    *,
};
use crate::{
    indexing::IndexingService,
    runtime::{JobRuntime, LibraryEvents, ResourceBudget, RuntimeConfigStore, ServiceFactory},
};
use chrono::{DateTime, Utc};
use emby_core::library_options::physical_library_roots;
use emby_db::{
    PgPool,
    models::LibraryRow,
    repo::{PagedResult, archive as db, libraries},
};
use import_sy::{SymediaImportInput, SymediaImportReport};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
};
use subtle::ConstantTimeEq;
use template::{RenderedPath, TemplateContext};
use tokio::sync::{Notify, Semaphore, mpsc, watch};
use uuid::Uuid;

pub(crate) struct ArchiveRuntime {
    pub(super) changes: Mutex<Option<mpsc::Receiver<emby_clouddrive::CloudFsChange>>>,
    pub(super) reload: Notify,
    pub(super) observe_wake: Notify,
    pub(super) wake: Notify,
    pub(super) deferred_wake: Notify,
    pub(super) retention: Notify,
    pub(super) progress_tx: watch::Sender<u64>,
    transcode_manager: OnceLock<Arc<emby_media::transcode::TranscodeManager>>,
    // Source ownership is a cross-task invariant, including simultaneous creates.
    edits: Semaphore,
}
impl ArchiveRuntime {
    pub(crate) fn new(rx: mpsc::Receiver<emby_clouddrive::CloudFsChange>) -> Self {
        Self {
            changes: Mutex::new(Some(rx)),
            reload: Notify::new(),
            observe_wake: Notify::new(),
            wake: Notify::new(),
            deferred_wake: Notify::new(),
            retention: Notify::new(),
            progress_tx: watch::channel(0_u64).0,
            transcode_manager: OnceLock::new(),
            edits: Semaphore::new(1),
        }
    }

    pub(crate) fn attach_transcode_manager(
        &self,
        tm: Arc<emby_media::transcode::TranscodeManager>,
    ) {
        let _ = self.transcode_manager.set(tm);
    }

    pub(crate) fn transcode_manager(
        &self,
    ) -> Option<&Arc<emby_media::transcode::TranscodeManager>> {
        self.transcode_manager.get()
    }

    pub(super) fn bump_progress(&self) {
        self.progress_tx.send_modify(|n| *n = n.wrapping_add(1));
    }
}

#[derive(Clone)]
pub struct ArchiveService {
    #[cfg(feature = "test-support")]
    fixture: Option<Arc<db::ArchiveWebhookTask>>,
    #[cfg(feature = "test-support")]
    pub(super) test_tmdb: Option<Arc<dyn emby_metadata::provider::WorkProvider>>,
    pub(super) db: PgPool,
    pub(super) runtime: Arc<ArchiveRuntime>,
    pub(super) playback: Arc<emby_playback::PlaybackRuntime>,
    pub(super) streams: crate::streaming::StreamSlots,
    pub(super) index: IndexingService,
    pub(super) budget: ResourceBudget,
    pub(super) jobs: JobRuntime,
    pub(super) events: LibraryEvents,
    pub(super) settings: Arc<RuntimeConfigStore>,
    pub(super) providers: emby_metadata::provider::ProviderResources,
    pub(super) data_dir: PathBuf,
}
impl ServiceFactory {
    pub fn archive(&self) -> ArchiveService {
        ArchiveService {
            #[cfg(feature = "test-support")]
            fixture: None,
            #[cfg(feature = "test-support")]
            test_tmdb: None,
            db: self.db.clone(),
            runtime: self.archive.clone(),
            playback: self.playback.clone(),
            streams: self.session_cache.streams.clone(),
            index: self.indexer(),
            budget: self.budget.clone(),
            jobs: self.jobs.clone(),
            events: self.library_events(),
            settings: self.runtime_config.clone(),
            providers: self.providers.clone(),
            data_dir: self.config.data_dir.clone(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CategoryTarget {
    pub library_id: i64,
    pub dest_root: String,
}
#[derive(Default)]
pub struct JobFilter {
    pub task_id: Option<Uuid>,
    pub status: Option<String>,
}
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResolveAction {
    WashReplace,
    KeepMultiVersion,
    DiscardSource,
    Retry,
    Abandon,
}
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveRequest {
    pub action: ResolveAction,
    pub target_version_id: Option<i64>,
    pub provider_ids: Option<std::collections::HashMap<String, String>>,
    pub media_type: Option<String>,
    pub season_number: Option<i32>,
    pub episode_start: Option<i32>,
    pub episode_end: Option<i32>,
}
impl ResolveRequest {
    pub(super) fn validate(&self) -> AppResult<()> {
        if self
            .media_type
            .as_deref()
            .is_some_and(|m| !matches!(m, "Movie" | "Episode"))
            || self.target_version_id.is_some_and(|v| v <= 0)
            || self
                .provider_ids
                .as_ref()
                .is_some_and(|ids| ids.is_empty() || ids.len() > 3)
            || self.season_number.is_some_and(|s| s < 0)
            || self.episode_start.is_some_and(|s| s < 0)
            || self.episode_end.is_some_and(|end| {
                self.episode_start.is_none_or(|s| {
                    s != end && !emby_core::episode_range::is_valid_episode_span(s, end)
                })
            })
            || self.season_number.is_some() != self.episode_start.is_some()
            || (self.media_type.as_deref() == Some("Movie") && self.season_number.is_some())
        {
            return Err(invalid("Invalid archive resolution"));
        }
        Ok(())
    }
}

pub(super) fn disposal_bins(disposal: &ArchiveDisposalConfig) -> BTreeSet<&Path> {
    let mut dirs = BTreeSet::new();
    if let DisposalPolicy::RecycleDir { path, .. } = &disposal.replaced_old_disposal {
        dirs.insert(Path::new(path));
    }
    for policy in [
        &disposal.lower_quality_source_disposal,
        &disposal.hard_reject_source_disposal,
    ] {
        if let SourceDisposalPolicy::RecycleDir { path, .. } = policy {
            dirs.insert(Path::new(path));
        }
    }
    dirs
}

fn lexical_clean_path(path: &Path) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::Normal(part) => out.push(part),
            Component::ParentDir | Component::Prefix(_) => return None,
        }
    }
    Some(out)
}

fn paths_lexically_overlap(a: &Path, b: &Path) -> bool {
    match (lexical_clean_path(a), lexical_clean_path(b)) {
        (Some(a), Some(b)) => a.starts_with(&b) || b.starts_with(&a),
        _ => false,
    }
}

pub(super) struct Task {
    pub id: Uuid,
    pub enabled: bool,
    pub updated_at: DateTime<Utc>,
    pub source_path: PathBuf,
    pub default_library_id: i64,
    pub default_dest_root: String,
    pub naming_rule_id: Uuid,
    pub movie_profile_id: Option<Uuid>,
    pub tv_profile_id: Option<Uuid>,
    pub targets: BTreeMap<String, CategoryTarget>,
    pub filter: ArchiveFilterConfig,
    pub disposal: ArchiveDisposalConfig,
    pub wash: ArchiveWashConfig,
}
impl Task {
    pub fn from_row(row: &ArchiveTaskRow) -> AppResult<Self> {
        let mut task = Self::decode(row.id, &row.config)?;
        task.updated_at = row.updated_at;
        Ok(task)
    }
    pub fn decode(id: Uuid, config: &ArchiveTaskConfig) -> AppResult<Self> {
        let filter =
            ArchiveFilterConfig::parse_persisted_value(&config.filter_config).map_err(invalid)?;
        if config.name.trim().is_empty()
            || filter.fallback_poll_enabled != config.fallback_poll_enabled
            || i64::from(filter.fallback_poll_interval_secs)
                != i64::from(config.fallback_poll_interval_secs)
            || i64::from(filter.stability_window_secs) != i64::from(config.stability_window_secs)
        {
            return Err(invalid(
                "Invalid task name or inconsistent observation settings",
            ));
        }
        let wash =
            ArchiveWashConfig::parse_persisted_value(&config.wash_config).map_err(invalid)?;
        let disposal = ArchiveDisposalConfig::parse_persisted_value(&config.disposal_config)
            .map_err(invalid)?;
        if !config.category_library_map.as_object().is_some_and(|map| {
            map.iter()
                .all(|(category, value)| !category.trim().is_empty() && value.is_object())
        }) {
            return Err(invalid("Invalid archive category targets"));
        }
        let targets = <BTreeMap<String, CategoryTarget> as Deserialize>::deserialize(
            &config.category_library_map,
        )
        .map_err(invalid)?;
        Ok(Self {
            id,
            enabled: config.enabled,
            updated_at: DateTime::<Utc>::UNIX_EPOCH,
            source_path: PathBuf::from(&config.source_path),
            default_library_id: config.default_library_id,
            default_dest_root: config.default_dest_root.clone(),
            naming_rule_id: config.naming_rule_id,
            movie_profile_id: config.movie_profile_id,
            tv_profile_id: config.tv_profile_id,
            filter,
            disposal,
            wash,
            targets,
        })
    }
    pub fn source(&self) -> &Path {
        &self.source_path
    }
    pub fn default_target(&self) -> CategoryTarget {
        CategoryTarget {
            library_id: self.default_library_id,
            dest_root: self.default_dest_root.clone(),
        }
    }
    pub fn bins(&self) -> BTreeSet<&Path> {
        disposal_bins(&self.disposal)
    }
    pub fn relative<'a>(&self, p: &'a Path) -> AppResult<&'a str> {
        let rel = storage::text(p.strip_prefix(self.source()).map_err(invalid)?)?;
        relative(rel)?;
        Ok(rel)
    }
}

fn hash_secret(raw: &str) -> AppResult<String> {
    if raw.trim().is_empty() || raw.len() > 4096 {
        return Err(invalid("Invalid webhook secret"));
    }
    Ok(hex::encode(Sha256::digest(raw.as_bytes())))
}
fn authorize(hash: Option<&str>, raw: &str, enabled: bool, paths: &[String]) -> AppResult<()> {
    let denied = || AppError::Unauthorized("Invalid archive webhook secret".into());
    let actual = hash_secret(raw).map_err(|_| denied())?;
    if !bool::from(hash.ok_or_else(denied)?.as_bytes().ct_eq(actual.as_bytes())) {
        return Err(denied());
    }
    if !enabled {
        return Err(conflict("Archive task disabled"));
    }
    if paths.is_empty() || paths.len() > 200 {
        return Err(invalid("Expected 1 to 200 relative paths"));
    }
    for p in paths {
        relative(p)?;
    }
    Ok(())
}
fn found<T>(v: Option<T>, id: Uuid) -> AppResult<T> {
    v.ok_or_else(|| AppError::NotFound(id.to_string()))
}
fn validate_name(s: &str) -> AppResult<()> {
    if s.trim().is_empty() {
        return Err(invalid("Missing name"));
    }
    Ok(())
}
fn edit_error(error: emby_db::DbError) -> AppError {
    match error.sqlstate_code().as_deref() {
        Some("23505") => conflict("Archive name or source path already in use"),
        _ => crate::error::reference_error(error),
    }
}

fn ensure_resolvable_decision(decision: Option<&str>, action: ResolveAction) -> AppResult<()> {
    if action != ResolveAction::Abandon && decision == Some("disc_package") {
        return Err(conflict(
            "Disc packages cannot be archived automatically; use Abandon",
        ));
    }
    Ok(())
}

macro_rules! documents {
    ($config:ty,$list:ident,$get:ident,$load:ident,$create:ident,$update:ident,$delete:ident) => {
        pub async fn $list(&self) -> AppResult<Vec<ArchiveConfigRow>> {
            let rows = db::$list(&self.db).await?;
            for row in &rows {
                <$config>::parse_persisted_value(&row.config).map_err(invalid)?;
            }
            Ok(rows)
        }
        pub async fn $get(&self, id: Uuid) -> AppResult<ArchiveConfigRow> {
            let row = found(db::$get(&self.db, id).await?, id)?;
            <$config>::parse_persisted_value(&row.config).map_err(invalid)?;
            Ok(row)
        }
        pub(super) async fn $load(&self, id: Uuid) -> AppResult<$config> {
            let row = found(db::$get(&self.db, id).await?, id)?;
            <$config>::parse_persisted_value(&row.config).map_err(invalid)
        }
        pub async fn $create(&self, name: &str, config: $config) -> AppResult<ArchiveConfigRow> {
            validate_name(name)?;
            config.validate().map_err(invalid)?;
            db::$create(&self.db, name, json(config)?)
                .await
                .map_err(edit_error)
        }
        pub async fn $update(
            &self,
            id: Uuid,
            name: &str,
            config: $config,
        ) -> AppResult<ArchiveConfigRow> {
            validate_name(name)?;
            config.validate().map_err(invalid)?;
            found(
                db::$update(&self.db, id, name, json(config)?)
                    .await
                    .map_err(edit_error)?,
                id,
            )
        }
        pub async fn $delete(&self, id: Uuid) -> AppResult<bool> {
            db::$delete(&self.db, id).await.map_err(edit_error)
        }
    };
}

impl ArchiveService {
    documents!(
        ArchiveQualityProfileConfig,
        list_quality_profiles,
        get_quality_profile,
        load_quality_profile_config,
        create_quality_profile,
        update_quality_profile,
        delete_quality_profile
    );
    documents!(
        ArchiveNamingRuleConfig,
        list_naming_rules,
        get_naming_rule,
        load_naming_rule_config,
        create_naming_rule,
        update_naming_rule,
        delete_naming_rule
    );

    pub fn preview_naming_rule(
        &self,
        config: &ArchiveNamingRuleConfig,
        ctx: &TemplateContext,
    ) -> AppResult<RenderedPath> {
        config.validate().map_err(invalid)?;
        let set = if ctx.episode.is_some() {
            &config.tv_template
        } else {
            &config.movie_template
        };
        template::render_target_path(ctx, set, &[], SameNamePolicy::Disambiguate).map_err(invalid)
    }
    pub fn import_symedia(&self, input: &SymediaImportInput) -> AppResult<SymediaImportReport> {
        import_sy::import_symedia_rules(input).map_err(invalid)
    }
    pub fn attach_transcode_manager(&self, tm: Arc<emby_media::transcode::TranscodeManager>) {
        self.runtime.attach_transcode_manager(tm);
    }

    pub fn notify_observations_changed(&self) {
        self.runtime.observe_wake.notify_one();
    }

    pub fn subscribe_progress(&self) -> watch::Receiver<u64> {
        self.runtime.progress_tx.subscribe()
    }

    /// Daily maintenance coalesces a request. Only the archive writer mutates files.
    pub(crate) fn schedule_retention(&self) {
        self.runtime.retention.notify_one();
    }

    pub(super) fn storage(&self) -> Storage {
        Storage::new(&self.index.indexing)
    }
    /// Use an offline provider with the normal ID verification and archive writer.
    #[cfg(feature = "test-support")]
    pub fn with_test_tmdb(
        mut self,
        provider: impl emby_metadata::provider::WorkProvider + 'static,
    ) -> Self {
        self.test_tmdb = Some(Arc::new(provider));
        self
    }
    pub(super) async fn task(&self, id: Uuid) -> AppResult<Task> {
        let row = found(db::get_task(&self.db, id).await?, id)?;
        Task::from_row(&row)
    }
    pub async fn get_task(&self, id: Uuid) -> AppResult<ArchiveTaskRow> {
        let row = found(db::get_task(&self.db, id).await?, id)?;
        Task::decode(id, &row.config)?;
        Ok(row)
    }
    /// Provide the task lookup for offline HTTP tests. Authorization, task
    /// decoding and filesystem discovery still go through the normal service.
    #[cfg(feature = "test-support")]
    pub fn with_test_task(mut self, task: ArchiveTaskRow, secret: &str) -> AppResult<Self> {
        self.fixture = Some(Arc::new(db::ArchiveWebhookTask {
            task,
            secret_hash: Some(hash_secret(secret)?),
        }));
        Ok(self)
    }

    async fn task_rows(&self) -> AppResult<Vec<ArchiveTaskRow>> {
        #[cfg(feature = "test-support")]
        if let Some(fixture) = &self.fixture {
            return Ok(vec![fixture.task.clone()]);
        }
        Ok(db::list_tasks(&self.db).await?)
    }
    pub async fn list_tasks(&self) -> AppResult<Vec<ArchiveTaskRow>> {
        let rows = self.task_rows().await?;
        for row in &rows {
            Task::decode(row.id, &row.config)?;
        }
        Ok(rows)
    }
    pub async fn create_task(
        &self,
        config: ArchiveTaskConfig,
        webhook_secret: Option<&str>,
    ) -> AppResult<ArchiveTaskRow> {
        let secret = webhook_secret.map(hash_secret).transpose()?;
        let _permit = self.runtime.edits.acquire().await.map_err(internal)?;
        self.validate_edit(Uuid::nil(), &config).await?;
        let row = db::create_task(&self.db, config, secret)
            .await
            .map_err(edit_error)?;
        self.runtime.reload.notify_one();
        if row.config.enabled {
            self.runtime.observe_wake.notify_one();
            self.runtime.wake.notify_one();
            self.runtime.deferred_wake.notify_one();
        }
        self.runtime.bump_progress();
        Ok(row)
    }
    /// None keeps the credential. An explicitly empty value revokes it.
    pub async fn update_task(
        &self,
        id: Uuid,
        config: ArchiveTaskConfig,
        webhook_secret: Option<&str>,
    ) -> AppResult<ArchiveTaskRow> {
        let secret = match webhook_secret {
            None => db::WebhookSecretUpdate::Keep,
            Some("") => db::WebhookSecretUpdate::Clear,
            Some(s) => db::WebhookSecretUpdate::Replace(hash_secret(s)?),
        };
        let _permit = self.runtime.edits.acquire().await.map_err(internal)?;
        self.validate_edit(id, &config).await?;
        let row = found(
            db::update_task(&self.db, id, config, secret)
                .await
                .map_err(edit_error)?,
            id,
        )?;
        self.runtime.reload.notify_one();
        if row.config.enabled {
            self.runtime.observe_wake.notify_one();
            self.runtime.wake.notify_one();
            self.runtime.deferred_wake.notify_one();
        }
        self.runtime.bump_progress();
        Ok(row)
    }
    pub async fn delete_task(&self, id: Uuid) -> AppResult<bool> {
        let deleted = db::delete_task(&self.db, id).await.map_err(edit_error)?;
        self.runtime.reload.notify_one();
        self.runtime.bump_progress();
        Ok(deleted)
    }

    async fn validate_edit(&self, id: Uuid, cfg: &ArchiveTaskConfig) -> AppResult<()> {
        let task = Task::decode(id, cfg)?;
        let rules = self.load_naming_rule_config(cfg.naming_rule_id).await?;
        for key in task.targets.keys() {
            if !rules
                .categories
                .movie
                .iter()
                .chain(&rules.categories.tv)
                .any(|r| r.name == *key)
            {
                return Err(invalid("Unknown archive category"));
            }
        }
        for profile_id in [cfg.movie_profile_id, cfg.tv_profile_id]
            .into_iter()
            .flatten()
        {
            let _ = self.load_quality_profile_config(profile_id).await?;
        }
        let storage = self.storage();
        let (source, validated) = self.validate_task_roots(&task, &storage).await?;
        self.validate_peer_isolation(id, &task, &source, &validated.recycle_bins, &storage)
            .await
    }

    async fn validate_peer_isolation(
        &self,
        id: Uuid,
        task: &Task,
        source: &Location,
        task_bins: &[(PathBuf, Location)],
        storage: &Storage,
    ) -> AppResult<()> {
        let mut peer_locations: HashMap<PathBuf, Location> = HashMap::new();
        for row in self.task_rows().await? {
            if row.id == id {
                continue;
            }
            let other_source = Path::new(&row.config.source_path);
            if paths_lexically_overlap(task.source(), other_source) {
                return Err(invalid("Overlapping staging directories"));
            }
            if task_bins
                .iter()
                .any(|(bin, _)| paths_lexically_overlap(other_source, bin))
            {
                return Err(invalid("Recycle directory overlaps another source"));
            }
            let other_disposal =
                ArchiveDisposalConfig::parse_persisted_value(&row.config.disposal_config)
                    .map_err(invalid)?;
            let other_bins = disposal_bins(&other_disposal);
            if other_bins
                .iter()
                .any(|bin| paths_lexically_overlap(task.source(), bin))
            {
                return Err(invalid("Source overlaps another recycle directory"));
            }
            let root = locate_peer_path(
                storage,
                (task.source(), source),
                task_bins,
                &mut peer_locations,
                other_source,
            )
            .await?;
            if source.overlaps(root) {
                return Err(invalid("Overlapping staging directories"));
            }
            if task_bins.iter().any(|(_, bin)| root.overlaps(bin)) {
                return Err(invalid("Recycle directory overlaps another source"));
            }
            for bin in other_bins {
                let recycle = locate_peer_path(
                    storage,
                    (task.source(), source),
                    task_bins,
                    &mut peer_locations,
                    bin,
                )
                .await?;
                if source.overlaps(recycle) {
                    return Err(invalid("Source overlaps another recycle directory"));
                }
            }
        }
        Ok(())
    }

    pub(super) async fn validate_isolated_roots<'a>(
        &self,
        storage: &Storage,
        source: &Location,
        bins: impl IntoIterator<Item = &'a Path>,
        on_overlap: fn(&'static str) -> AppError,
    ) -> AppResult<ValidatedRoots> {
        let libs = libraries::get_all(&self.db).await?;
        let mut library_roots = Vec::new();
        for library in libs.iter().filter(|l| !l.is_virtual()) {
            for path in physical_library_roots(&library.paths).map_err(invalid)? {
                let location = storage.library_root(&path).await?;
                if location.overlaps(source) {
                    return Err(on_overlap("Staging area overlaps a library"));
                }
                library_roots.push((library.id, path, location));
            }
        }
        let mut seen_bins = BTreeSet::new();
        let mut recycle_bins = Vec::new();
        for bin in bins {
            if !seen_bins.insert(bin) {
                continue;
            }
            let recycle = storage.locate(bin).await?;
            source.same_backend(&recycle)?;
            if recycle.overlaps(source)
                || library_roots.iter().any(|(_, _, r)| r.overlaps(&recycle))
            {
                return Err(on_overlap(
                    "Recycle directory overlaps a library or staging area",
                ));
            }
            recycle_bins.push((bin.to_path_buf(), recycle));
        }
        Ok(ValidatedRoots {
            libraries: libs,
            library_roots,
            recycle_bins,
        })
    }

    async fn validate_task_roots(
        &self,
        task: &Task,
        storage: &Storage,
    ) -> AppResult<(Location, ValidatedRoots)> {
        let source = storage.locate(task.source()).await?;
        if !storage.require(task.source()).await?.dir {
            return Err(invalid("Staging root is not a directory"));
        }
        let validated = self
            .validate_isolated_roots(storage, &source, task.bins(), invalid)
            .await?;
        for target in task
            .targets
            .values()
            .chain(std::iter::once(&task.default_target()))
        {
            let path = Path::new(&target.dest_root);
            let dest = storage.locate(path).await?;
            source.same_backend(&dest)?;
            let owned = validated.library_roots.iter().any(|(id, root, loc)| {
                *id == target.library_id
                    && path.starts_with(root)
                    && dest.backend == loc.backend
                    && dest.path.starts_with(&loc.path)
            });
            let compatible = validated.libraries.iter().any(|l| {
                l.id == target.library_id
                    && matches!(
                        l.r#type.to_ascii_lowercase().as_str(),
                        "movies" | "tvshows" | "mixed"
                    )
            });
            if !owned
                || !compatible
                || dest.overlaps(&source)
                || validated
                    .library_roots
                    .iter()
                    .any(|(id, _, r)| *id != target.library_id && r.overlaps(&dest))
            {
                return Err(invalid(
                    "Destination must belong to exactly one compatible physical library",
                ));
            }
        }
        Ok((source, validated))
    }

    pub(super) async fn validate_paths(
        &self,
        task: &Task,
        storage: &Storage,
    ) -> AppResult<Vec<LibraryRow>> {
        self.validate_task_roots(task, storage)
            .await
            .map(|(_, validated)| validated.libraries)
    }

    async fn webhook_task(&self, id: Uuid) -> AppResult<Option<db::ArchiveWebhookTask>> {
        #[cfg(feature = "test-support")]
        if let Some(fixture) = &self.fixture {
            return Ok((fixture.task.id == id).then(|| (**fixture).clone()));
        }
        Ok(db::get_webhook_task(&self.db, id).await?)
    }

    pub async fn trigger_webhook_paths(
        &self,
        task_id: Uuid,
        raw_secret: &str,
        rel_paths: &[String],
    ) -> AppResult<u64> {
        let _lease = self.jobs.maintenance.admit()?;
        let record = self
            .webhook_task(task_id)
            .await?
            .ok_or_else(|| AppError::Unauthorized("Invalid archive webhook secret".into()))?;
        authorize(
            record.secret_hash.as_deref(),
            raw_secret,
            record.task.config.enabled,
            rel_paths,
        )?;
        let task = Task::from_row(&record.task)?;
        self.discover(
            &task,
            rel_paths,
            super::discovery::DiscoverOptions {
                recursive: true,
                refresh_dirs: false,
                max_visited_entries: Some(super::discovery::WEBHOOK_MAX_VISITED_ENTRIES),
            },
        )
        .await
    }
    pub async fn trigger_manual_run(&self, task_id: Uuid) -> AppResult<u64> {
        let _lease = self.jobs.maintenance.admit()?;
        let task = self.task(task_id).await?;
        if !task.enabled {
            return Err(conflict("Archive task disabled"));
        }
        let count = self
            .discover(
                &task,
                &[],
                super::discovery::DiscoverOptions {
                    recursive: true,
                    refresh_dirs: true,
                    max_visited_entries: None,
                },
            )
            .await?;
        if !db::mark_task_run(&self.db, task_id).await? {
            return Err(conflict("Task no longer exists"));
        }
        Ok(count)
    }
    pub async fn list_jobs(
        &self,
        filter: JobFilter,
        limit: u64,
        offset: u64,
    ) -> AppResult<PagedResult<ArchiveJobRow>> {
        Ok(db::list_jobs_paginated(
            &self.db,
            filter.task_id,
            filter.status.as_deref(),
            offset,
            limit,
        )
        .await?)
    }
    pub async fn clear_terminal_jobs(&self, include_failed: bool) -> AppResult<u64> {
        Ok(db::clear_terminal_jobs(&self.db, include_failed).await?)
    }
    pub async fn resolve_job(&self, id: Uuid, req: ResolveRequest) -> AppResult<()> {
        let _lease = self.jobs.maintenance.admit()?;
        req.validate()?;
        let job = found(db::get_job(&self.db, id).await?, id)?;
        if !matches!(
            job.status.as_str(),
            "needs_confirmation" | "failed_needs_review"
        ) {
            return Err(conflict("Job cannot be resolved from this state"));
        }
        ensure_resolvable_decision(job.decision.as_deref(), req.action)?;
        if req.action == ResolveAction::Abandon {
            // Close the review without changing its evidence or touching storage.
            return self
                .transition(
                    &job,
                    "skipped",
                    db::JobPatch {
                        decision: Some("abandon".into()),
                        ..Default::default()
                    },
                )
                .await;
        }
        if job.committed_content_revision.is_some() {
            return Err(conflict("Cannot replay a committed archive operation"));
        }
        let task = self
            .task(job.task_id.ok_or_else(|| conflict("Missing task"))?)
            .await?;
        if !task.enabled {
            return Err(conflict("Archive task disabled"));
        }
        let path = Path::new(&job.source_path);
        task.relative(path)?;
        self.storage().verify(path, &job.source_fingerprint).await?;
        if req.action == ResolveAction::DiscardSource
            && task.disposal.lower_quality_source_disposal == SourceDisposalPolicy::KeepInPlace
        {
            return Err(conflict("Configure disposal before discarding a source"));
        }
        self.transition(
            &job,
            "queued",
            db::JobPatch {
                operation_plan: Some(json(req)?),
                decision: Some("manual".into()),
                ..Default::default()
            },
        )
        .await?;
        self.runtime.wake.notify_one();
        Ok(())
    }
    pub(super) async fn transition_without_notify(
        &self,
        job: &ArchiveJobRow,
        next: &str,
        patch: db::JobPatch,
    ) -> AppResult<()> {
        let owner = job
            .execution_id
            .ok_or_else(|| conflict("Missing archive execution identity"))?;
        if !db::transition_job_cas(&self.db, job.id, owner, &job.status, next, patch).await? {
            return Err(conflict("Archive state or owner changed"));
        }
        if next == "deferred_in_use" {
            self.runtime.deferred_wake.notify_one();
        }
        Ok(())
    }

    pub(super) async fn transition(
        &self,
        job: &ArchiveJobRow,
        next: &str,
        patch: db::JobPatch,
    ) -> AppResult<()> {
        self.transition_without_notify(job, next, patch).await?;
        self.runtime.bump_progress();
        Ok(())
    }
}

pub(super) struct ValidatedRoots {
    pub libraries: Vec<LibraryRow>,
    pub library_roots: Vec<(i64, PathBuf, Location)>,
    pub recycle_bins: Vec<(PathBuf, Location)>,
}

async fn locate_peer_path<'a>(
    storage: &Storage,
    own_source: (&Path, &'a Location),
    own_bins: &'a [(PathBuf, Location)],
    peer_cache: &'a mut HashMap<PathBuf, Location>,
    path: &Path,
) -> AppResult<&'a Location> {
    if path == own_source.0 {
        return Ok(own_source.1);
    }
    if let Some((_, loc)) = own_bins.iter().find(|(p, _)| p == path) {
        return Ok(loc);
    }
    if !peer_cache.contains_key(path) {
        let loc = storage.locate(path).await?;
        peer_cache.insert(path.to_path_buf(), loc);
    }
    peer_cache
        .get(path)
        .ok_or_else(|| internal("Missing cached archive location"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lexical_overlap_and_disposal_bin_deduplication() {
        assert!(paths_lexically_overlap(
            Path::new("/data/staging"),
            Path::new("/data/staging/sub")
        ));
        assert!(paths_lexically_overlap(
            Path::new("/data/staging/"),
            Path::new("/data/staging")
        ));
        assert!(!paths_lexically_overlap(
            Path::new("/data/staging"),
            Path::new("/data/staging-2")
        ));
        let disposal = ArchiveDisposalConfig::recycle_dir("/data/recycle");
        assert_eq!(disposal_bins(&disposal).len(), 1);
    }
    #[test]
    fn archive_reference_constraints_are_conflicts() {
        for code in ["23503", "23001"] {
            assert!(matches!(
                edit_error(emby_db::DbError::test_sqlstate(code)),
                AppError::Conflict(_)
            ));
        }
        assert!(matches!(
            edit_error(emby_db::DbError::test_sqlstate("23514")),
            AppError::Db(_)
        ));
    }

    #[test]
    fn archive_webhook_auth_and_scope() -> AppResult<()> {
        let hash = hash_secret("secret")?;
        let check = |raw: &str, on, paths: &[String]| authorize(Some(&hash), raw, on, paths);
        let paths = ["a/b.mkv".into()];
        check("secret", true, &paths)?;
        assert!(matches!(
            check("other", true, &paths),
            Err(AppError::Unauthorized(_))
        ));
        assert!(matches!(
            check("secret", false, &paths),
            Err(AppError::Conflict(_))
        ));
        for path in ["../x", "/a", "a/../b", "a\\..\\b", "C:/file", ""] {
            assert!(matches!(
                check("secret", true, &[path.into()]),
                Err(AppError::ValidationError(_))
            ));
        }
        assert!(check("secret", true, &vec!["a".into(); 201]).is_err());
        Ok(())
    }

    #[test]
    fn disc_package_resolution_allows_only_abandon() {
        assert!(ensure_resolvable_decision(Some("disc_package"), ResolveAction::Abandon).is_ok());
        for action in [
            ResolveAction::WashReplace,
            ResolveAction::KeepMultiVersion,
            ResolveAction::DiscardSource,
            ResolveAction::Retry,
        ] {
            assert!(matches!(
                ensure_resolvable_decision(Some("disc_package"), action),
                Err(AppError::Conflict(_))
            ));
            assert!(ensure_resolvable_decision(Some("unidentified"), action).is_ok());
        }
    }
}
