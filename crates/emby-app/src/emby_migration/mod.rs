//! Administrator-driven migration from another Emby server.
//!
//! The preview endpoint exposes selectable libraries and users. The import
//! endpoint creates a persistent background job that streams source Emby items
//! directly into Linlang after verifying physical file presence on disk (no
//! pre-scan), then imports artwork, collections, users, watch state, playlists,
//! and Playback Reporting history.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

use crate::error::{AppError, AppResult};
#[derive(Clone)]
pub struct MigrationService {
    db: emby_db::PgPool,
    server_id: String,
    cache_dir: std::path::PathBuf,
    jobs: crate::runtime::JobRuntime,
    indexing: crate::runtime::IndexingState,
    media_cache: emby_catalog::MediaReadCache,
    authorization: emby_catalog::AuthorizationCache,
    images: crate::image_store::ImageStore,
    admin_ws: Arc<tokio::sync::broadcast::Sender<String>>,
    playback_reporting: Arc<PlaybackReportingState>,
    admission: Arc<MigrationAdmission>,
}
impl crate::runtime::ServiceFactory {
    pub fn migration_service(
        &self,
        playback_reporting: Arc<PlaybackReportingState>,
    ) -> MigrationService {
        MigrationService {
            db: self.db.clone(),
            server_id: self.config.server_id.clone(),
            cache_dir: self.config.cache_dir.clone(),
            jobs: self.jobs.clone(),
            indexing: self.indexing.clone(),
            media_cache: self.media_cache.clone(),
            authorization: self.authorization.clone(),
            images: self.image_store(),
            admin_ws: self.ws_admin_broadcast_tx.clone(),
            playback_reporting,
            admission: self.import_admission.clone(),
        }
    }
}
impl MigrationService {
    pub fn try_begin_emby_migration(&self) -> AppResult<OwnedSemaphorePermit> {
        self.admission
            .permit
            .clone()
            .try_acquire_owned()
            .map_err(|_| AppError::ValidationError("An Emby migration is already running".into()))
    }
    async fn invalidate_all_visible_library_ids(&self) {
        self.media_cache
            .invalidate_library_membership(&self.authorization)
            .await;
    }
    fn broadcast_admin_ws(&self, msg: crate::runtime::WsMessage) {
        if let Ok(json) = serde_json::to_string(&msg) {
            let _ = self.admin_ws.send(json);
        }
    }
}

use emby_core::{jobs::CancelReason, redaction::redact_log_text};
use emby_db::repo::{
    import_jobs,
    items::{self, MediaItemUpdate},
    people::PersonStub,
    scrape_tracking::ObservedScrapeIdentity,
};
use emby_dto::admin::{
    EmbyImportAccepted, EmbyImportAcceptedState, EmbyImportJob, EmbyImportJobLibrary,
    EmbyMigrationPreviewRequest,
};
pub use emby_dto::admin::{
    EmbyImportFailureItem, EmbyMigrationLibrary as SourceLibrary,
    EmbyMigrationModuleSummary as ModuleSummary, EmbyMigrationPathMapping as PathMapping,
    EmbyMigrationPreview as MigrationPreview, EmbyMigrationRequest as MigrationRequest,
    EmbyMigrationTargetUser as TargetUserSummary, EmbyMigrationUser as SourceUser,
    EmbyMigrationUserMapping as UserMapping,
};

use crate::playback_reporting::PlaybackReportingState;

pub const MAX_RECORDED_FAILURES: usize = 500;
const MAX_LABEL_CHARS: usize = 256;
const MAX_DETAIL_CHARS: usize = 500;
const SOURCE_PAGE_SIZE: usize = 250;
const PERSON_BATCH_SIZE: usize = 100;
const PERSON_ITEM_BATCH_SIZE: usize = 50;
const IMPORT_IMAGE_CONCURRENCY: usize = 8;
const ARTWORK_PIPELINE_BUFFER: usize = 32;
const MAX_SOURCE_IMAGE_BYTES: usize = 64 * 1024 * 1024;
const PREVIEW_IMAGE_SIZE: u32 = 96;
#[doc(hidden)]
pub const MAX_PREVIEW_IMAGE_BYTES: usize = 512 * 1024;
const SOURCE_ITEM_FIELDS: &str = "Path,ParentId,SeriesId,SeriesName,SeasonName,ProviderIds,Overview,Taglines,OriginalTitle,SortName,ForcedSortName,DateCreated,PremiereDate,EndDate,ProductionYear,ProductionLocations,CommunityRating,CriticRating,OfficialRating,Status,AirDays,AirTime,RunTimeTicks,IndexNumber,IndexNumberEnd,ParentIndexNumber,People,Genres,Studios,Tags,ExternalUrls,RemoteTrailers,LockedFields,LockData,MediaSources,MediaStreams,Chapters,Width,Height,Size,Container,ImageTags,BackdropImageTags";
const SOURCE_PERSON_FIELDS: &str =
    "ProviderIds,Overview,ExternalUrls,ImageTags,DateCreated,PremiereDate,ProductionLocations";
const SOURCE_COLLECTION_FIELDS: &str =
    "ProviderIds,Overview,LockedFields,LockData,ImageTags,BackdropImageTags";
const SOURCE_COLLECTION_MEMBER_FIELDS: &str =
    "Path,ProviderIds,SeriesId,ParentIndexNumber,IndexNumber,IndexNumberEnd";

mod artwork;
mod client;
mod collections;
mod engine;
mod hierarchy_store;
mod mapping;
mod media_library;
mod people;
mod pipeline;
mod progress;
mod resolver;
mod transitions;
mod user_sync;
mod users;

use artwork::*;
use client::*;
use collections::*;
use engine::*;
use hierarchy_store::*;
use mapping::*;
use media_library::*;
use people::*;
use pipeline::*;
pub(crate) use progress::MigrationAdmission;
use progress::*;
use resolver::*;
use transitions::*;
use user_sync::*;
use users::*;

pub use client::SourceEmby;
pub use mapping::{select_libraries, select_users, validate_selection};

#[cfg(test)]
mod regression_tests;

// Only the HTTP adapter's upstream mock tests cross this boundary.
#[doc(hidden)]
pub mod test_support {
    pub use super::client::classify_source_http_status;
    pub use super::pipeline::spawn_source_page_stream;
}

type ImportCancellation = tokio::sync::watch::Receiver<Option<CancelReason>>;

/// A running job records all six modules. The list DTO also accepts the
/// empty summary stored before the first progress update.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(rename_all = "PascalCase")]
pub struct MigrationSummary {
    pub libraries: ModuleSummary,
    pub collections: ModuleSummary,
    pub users: ModuleSummary,
    pub user_data: ModuleSummary,
    pub playlists: ModuleSummary,
    pub playback_history: ModuleSummary,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<EmbyImportFailureItem>,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub failures_truncated: usize,
}

fn is_zero_usize(value: &usize) -> bool {
    *value == 0
}

/// Remove PostgreSQL-incompatible NULs before matching secrets. Redact the
/// complete input before trimming or truncating any part of a credential.
fn sanitized_display(value: &str, limit: usize) -> String {
    let without_nuls;
    let value = if value.contains('\0') {
        without_nuls = value.replace('\0', "");
        &without_nuls
    } else {
        value
    };
    let redacted = redact_log_text(value);
    let text = redacted.trim();
    let mut chars = text.char_indices();
    if let Some((end, _)) = chars.nth(limit - 1)
        && chars.next().is_some()
    {
        return format!("{}…", &text[..end]);
    }
    text.to_owned()
}

impl MigrationSummary {
    pub fn record_failure(&mut self, failure: EmbyImportFailureItem) {
        self.record_failure_with(|| failure);
    }

    fn record_failure_with(&mut self, build: impl FnOnce() -> EmbyImportFailureItem) {
        if self.failures.len() >= MAX_RECORDED_FAILURES {
            self.failures_truncated = self.failures_truncated.saturating_add(1);
            return;
        }

        let mut failure = build();
        let optional = |value: Option<String>, limit| {
            value
                .map(|s| sanitized_display(&s, limit))
                .filter(|s| !s.is_empty())
        };
        failure.stage = sanitized_display(&failure.stage, MAX_LABEL_CHARS);
        failure.library_name = optional(failure.library_name, MAX_LABEL_CHARS);
        failure.item_name = sanitized_display(&failure.item_name, MAX_LABEL_CHARS);
        if failure.item_name.is_empty() {
            failure.item_name = "未命名项目".into();
        }
        failure.item_type = optional(failure.item_type, MAX_LABEL_CHARS);
        failure.path = optional(failure.path, MAX_DETAIL_CHARS);
        failure.error = sanitized_display(&failure.error, MAX_DETAIL_CHARS);
        if failure.error.is_empty() {
            failure.error = "未知错误".into();
        }
        self.failures.push(failure);
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(rename_all = "PascalCase")]
pub struct MigrationProgress {
    pub phase: String,
    pub current_name: Option<String>,
    pub current_type: Option<String>,
    pub processed: usize,
    pub total: usize,
    pub imported: usize,
    pub skipped: usize,
    pub failed: usize,
    pub message: String,
    pub done: bool,
    #[serde(default)]
    pub cancelled: bool,
    pub error: Option<String>,
    #[serde(default)]
    pub summary: MigrationSummary,
}

impl MigrationProgress {
    /// Records detail only. Callers update the job and module failure counts.
    pub fn record_failure_detail(
        &mut self,
        stage: &str,
        library_name: Option<&str>,
        item_name: impl ToString,
        item_type: Option<&str>,
        path: Option<&str>,
        error: impl ToString,
    ) {
        // Defer formatting as well as allocation until the shared cap check.
        self.summary.record_failure_with(|| EmbyImportFailureItem {
            stage: stage.to_owned(),
            library_name: library_name.map(str::to_owned),
            item_name: item_name.to_string(),
            item_type: item_type.map(str::to_owned),
            path: path.map(str::to_owned),
            error: error.to_string(),
        });
    }

    pub fn enter_phase(
        &mut self,
        phase: &str,
        current_name: Option<&str>,
        current_type: Option<&str>,
        message: impl Into<String>,
    ) {
        self.phase = sanitized_display(phase, MAX_LABEL_CHARS);
        self.current_name = current_name.map(|name| sanitized_display(name, MAX_LABEL_CHARS));
        self.current_type = current_type.map(|kind| sanitized_display(kind, MAX_LABEL_CHARS));
        self.set_message(message.into());
    }

    fn set_message(&mut self, message: String) {
        self.message = sanitized_display(&message, MAX_DETAIL_CHARS);
    }

    pub fn fail(&mut self, message: impl Into<String>) {
        let message = sanitized_display(&message.into(), MAX_DETAIL_CHARS);
        self.phase = "error".into();
        self.current_name = None;
        self.current_type = None;
        self.message = message.clone();
        self.error = Some(message);
        self.cancelled = false;
        self.done = true;
    }

    pub fn cancel(&mut self, reason: CancelReason) {
        self.phase = "cancelled".into();
        self.current_name = None;
        self.current_type = None;
        (self.message, self.error) = match reason {
            CancelReason::UserRequested => ("已手动停止导入任务".into(), None),
            CancelReason::ServerShutdown => (
                "服务关闭导致导入中断".into(),
                Some(format!("{}: Linlang shutting down", reason.code())),
            ),
        };
        self.cancelled = true;
        self.done = true;
    }
}

#[doc(hidden)]
pub fn reject_self_source_server(source_server_id: &str, own_server_id: &str) -> AppResult<()> {
    if source_server_id.eq_ignore_ascii_case(own_server_id) {
        return Err(AppError::ValidationError(
            "不能将当前 Linlang 实例自身作为迁移源，请填写源 Emby 服务器地址".into(),
        ));
    }
    Ok(())
}

#[doc(hidden)]
pub async fn populate_missing_locations(libraries: &mut [SourceLibrary]) {
    for library in libraries {
        library.missing_locations.clear();
        if !library.supported {
            continue;
        }
        let mut seen = HashSet::new();
        for location in &library.locations {
            let trimmed = location.trim();
            if trimmed.is_empty() || !seen.insert(trimmed.to_owned()) {
                continue;
            }
            let is_dir = probe_metadata(Path::new(trimmed))
                .await
                .is_ok_and(|meta: std::fs::Metadata| meta.is_dir());
            if !is_dir {
                library.missing_locations.push(trimmed.to_owned());
            }
        }
    }
}

pub async fn preview_source(
    state: &MigrationService,
    request: EmbyMigrationPreviewRequest,
) -> AppResult<MigrationPreview> {
    let source = SourceEmby::new(&request.server_url, &request.api_key)?;
    let mut preview = source.preview_with_images(&state.server_id).await?;
    populate_missing_locations(&mut preview.libraries).await;
    let existing_users = emby_db::repo::users::list_migration_targets(&state.db)
        .await?
        .into_iter()
        .map(|u| TargetUserSummary {
            id: u.id,
            name: u.name,
            is_administrator: u
                .policy
                .get("IsAdministrator")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            is_disabled: u.is_disabled,
            source_server_id: u.source_server_id,
            source_user_id: u.source_user_id,
        })
        .collect();
    preview.existing_users = existing_users;
    preview.current_playback_retention_days = state.playback_reporting.get_config().retention_days;
    Ok(preview)
}

#[doc(hidden)]
pub fn preview_image_data_url(image: DownloadedImage) -> Option<String> {
    if image.bytes.is_empty() || image.bytes.len() > MAX_PREVIEW_IMAGE_BYTES {
        return None;
    }
    // Decode the raster, then encode only pixels. Neither the source MIME nor
    // trailing data or metadata are trustworthy in an inline response.
    let mut reader = image::ImageReader::new(std::io::Cursor::new(image.bytes))
        .with_guessed_format()
        .ok()?;
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(2048);
    limits.max_image_height = Some(2048);
    limits.max_alloc = Some(32 * 1024 * 1024);
    reader.limits(limits);
    let decoded = reader.decode().ok()?;
    let preview = decoded.thumbnail(PREVIEW_IMAGE_SIZE, PREVIEW_IMAGE_SIZE);
    let mut bytes = std::io::Cursor::new(Vec::new());
    preview.write_to(&mut bytes, image::ImageFormat::Png).ok()?;
    Some(format!(
        "data:image/png;base64,{}",
        STANDARD.encode(bytes.into_inner())
    ))
}

fn import_scope(request: &MigrationRequest) -> AppResult<&'static str> {
    let has_libraries = request.import_all_libraries || !request.library_ids.is_empty();
    let has_users = request.import_all_users || !request.user_ids.is_empty();
    let has_user_modules =
        request.import_user_data || request.import_playlists || request.import_playback_history;
    if !has_libraries && !has_users {
        return Err(AppError::ValidationError(
            "Select at least one library or user".into(),
        ));
    }
    if has_user_modules && !has_users {
        return Err(AppError::ValidationError(
            "Select at least one user when importing user data, playlists, or playback history"
                .into(),
        ));
    }
    if let Some(days) = request.playback_history_days
        && !(0..=3650).contains(&days)
    {
        return Err(AppError::ValidationError(
            "PlaybackHistoryDays must be between 0 and 3650".into(),
        ));
    }
    if let Some(tz) = request.source_tz_offset_minutes
        && !(-720..=840).contains(&tz)
    {
        return Err(AppError::ValidationError(
            "SourceTzOffsetMinutes must be between -720 and 840".into(),
        ));
    }
    Ok(match (has_libraries, has_users, has_user_modules) {
        (true, true, true) => "Full",
        (true, true, false) => "LibrariesAndUsers",
        (true, false, _) => "Libraries",
        (false, true, true) => "UsersAndData",
        (false, true, false) => "Users",
        (false, false, _) => unreachable!("selection was validated above"),
    })
}

async fn validate_user_mappings(
    state: &MigrationService,
    request: &MigrationRequest,
) -> AppResult<()> {
    let selected_user_set: HashSet<&str> = request.user_ids.iter().map(String::as_str).collect();
    let mut seen_source_users = HashSet::new();
    let mut seen_target_users = HashSet::new();
    let mut target_user_ids_to_verify = Vec::new();
    for mapping in &request.user_mappings {
        let src = mapping.source_user_id.trim();
        if src.is_empty() {
            return Err(AppError::ValidationError(
                "UserMappings.SourceUserId must not be empty".into(),
            ));
        }
        if !seen_source_users.insert(src.to_owned()) {
            return Err(AppError::ValidationError(format!(
                "Duplicate UserMappings entry for source user {src}"
            )));
        }
        if !request.import_all_users && !selected_user_set.contains(src) {
            return Err(AppError::ValidationError(format!(
                "UserMappings references unselected source user {src}"
            )));
        }
        if let Some(target_id) = mapping.target_user_id {
            if !seen_target_users.insert(target_id) {
                return Err(AppError::ValidationError(
                    "Multiple source users cannot map to the same Linlang target user".into(),
                ));
            }
            target_user_ids_to_verify.push(target_id);
        }
    }
    if !target_user_ids_to_verify.is_empty() {
        let existing_names =
            emby_db::repo::users::get_names_by_ids(&state.db, &target_user_ids_to_verify).await?;
        let existing_ids: HashSet<Uuid> = existing_names.into_iter().map(|(id, _)| id).collect();
        for target_id in target_user_ids_to_verify {
            if !existing_ids.contains(&target_id) {
                return Err(AppError::ValidationError(format!(
                    "Mapped Linlang target user {target_id} does not exist"
                )));
            }
        }
    }
    if let Some(expected_srv) = request
        .expected_server_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && !request.import_all_users
        && !request.user_ids.is_empty()
    {
        let mapping_by_source: HashMap<String, Option<Uuid>> = request
            .user_mappings
            .iter()
            .map(|m| (m.source_user_id.trim().to_owned(), m.target_user_id))
            .collect();
        validate_effective_user_targets(
            &state.db,
            expected_srv,
            &request.user_ids,
            &mapping_by_source,
        )
        .await?;
    }
    Ok(())
}

async fn validate_effective_user_targets(
    pool: &emby_db::PgPool,
    source_server_id: &str,
    selected_source_user_ids: &[String],
    user_mapping_by_source: &HashMap<String, Option<Uuid>>,
) -> AppResult<()> {
    let mut unmapped_source_ids = Vec::new();
    for src_id in selected_source_user_ids {
        let explicit = user_mapping_by_source.get(src_id).copied().flatten();
        if explicit.is_none() {
            unmapped_source_ids.push(src_id.clone());
        }
    }
    let auto_resumed = emby_db::repo::users::find_ids_by_source_identities(
        pool,
        source_server_id,
        &unmapped_source_ids,
    )
    .await?;

    let mut seen_targets: HashMap<Uuid, String> = HashMap::new();
    for src_id in selected_source_user_ids {
        let effective = user_mapping_by_source
            .get(src_id)
            .copied()
            .flatten()
            .or_else(|| auto_resumed.get(src_id).copied());
        if let Some(target_id) = effective
            && let Some(prev_src) = seen_targets.insert(target_id, src_id.clone())
            && prev_src != *src_id
        {
            return Err(AppError::ValidationError(format!(
                "Multiple source users ({prev_src} and {src_id}) resolve to the same Linlang target user {target_id}"
            )));
        }
    }
    Ok(())
}

/// Acquire the host's exclusive migration permit only after validation. The
/// supervisor holds it and the job guards until all terminal writes finish.
pub async fn start_import_job(
    state: &MigrationService,
    mut request: MigrationRequest,
) -> AppResult<EmbyImportAccepted> {
    let mut seen = HashSet::new();
    for id in &mut request.user_ids {
        *id = id.trim().to_owned();
        if id.is_empty() || !seen.insert(id.clone()) {
            return Err(AppError::ValidationError(
                "Empty or duplicate source user ID".into(),
            ));
        }
    }
    let scope = import_scope(&request)?;
    validate_user_mappings(state, &request).await?;
    let source = SourceEmby::new(&request.server_url, &request.api_key)?;
    let mappings = validate_path_mappings(request.path_mappings.clone())?;
    let permit = state.try_begin_emby_migration()?;
    let job_id = Uuid::new_v4();
    // A disconnected client can stop waiting for the acknowledgement, but
    // the owner of the INSERT must still start and settle the queued job.
    let (created, acknowledgement) = tokio::sync::oneshot::channel();
    let supervisor_state = state.clone();
    state.jobs.spawn_owned(async move {
        let _permit = permit;
        if let Err(error) = supervisor_state.recover_unowned().await {
            let _ = created.send(Err(error));
            return;
        }
        let (cancel_rx, cancel_guard) = supervisor_state
            .jobs
            .register_job_cancellation(format!("import:{job_id}"));
        if let Err(error) =
            emby_db::repo::resource_ids::verify_public_resource_ids_integrity(&supervisor_state.db)
                .await
        {
            let _ = created.send(Err(AppError::from(error)));
            return;
        }
        if let Err(error) =
            create_import_job(&supervisor_state, job_id, scope, source.base_url.as_str()).await
        {
            let _ = created.send(Err(error.into()));
            return;
        }
        let handle = crate::runtime::spawn_job(run_import_job(
            supervisor_state.clone(),
            source,
            request,
            mappings,
            job_id,
            cancel_rx.clone(),
        ));
        let _ = created.send(Ok(()));
        let outcome = match handle.await {
            Ok(outcome) => outcome,
            Err(join_err) => {
                let reason = if join_err.is_panic() {
                    "后台导入任务发生异常中止"
                } else {
                    "后台导入任务被取消"
                };
                tracing::error!(%job_id, %join_err, "Emby import worker terminated abnormally");
                WorkerOutcome::Fatal(reason)
            }
        };
        // Single authoritative supervisor settlement: invalidate caches FIRST,
        // and THEN persist terminal DB state and broadcast WS `Done=true` across
        // normal completion, cancellation, error, and worker panic.
        settle_import_job(
            &supervisor_state,
            job_id,
            outcome,
            (cancel_rx, cancel_guard),
        )
        .await;
    })?;
    acknowledgement.await.map_err(|_| {
        AppError::InternalError(
            "Emby import supervisor stopped before acknowledging the job".into(),
        )
    })??;
    Ok(EmbyImportAccepted {
        id: job_id,
        state: EmbyImportAcceptedState::Queued,
    })
}

pub async fn cancel_import_job(
    state: &MigrationService,
    job_id: Uuid,
) -> AppResult<EmbyImportAccepted> {
    let key = format!("import:{job_id}");
    if state.jobs.cancel_job(&key, CancelReason::UserRequested) {
        return Ok(EmbyImportAccepted {
            id: job_id,
            state: EmbyImportAcceptedState::Cancelling,
        });
    }
    let state = state.clone();
    let jobs = state.jobs.clone();
    jobs.run_owned(async move {
        let _permit = state
            .admission
            .permit
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| AppError::ServiceUnavailable("Migration admission closed".into()))?;
        if state.jobs.cancel_job(&key, CancelReason::UserRequested) {
            return Ok(EmbyImportAccepted {
                id: job_id,
                state: EmbyImportAcceptedState::Cancelling,
            });
        }
        state.recover_unowned().await?;
        let cancelled =
            import_jobs::mark_cancelled(&state.db, job_id, "已手动停止导入任务").await?;
        if !cancelled {
            return Err(AppError::NotFound(
                "Running or queued Emby import job not found".into(),
            ));
        }
        state.broadcast_admin_ws(crate::runtime::WsMessage {
            message_type: "EmbyMigrationProgress".into(),
            data: json!({
                "JobId": job_id,
                "State": "Cancelled",
                "Phase": "cancelled",
                "CurrentName": null,
                "CurrentType": null,
                "Message": "已手动停止导入任务",
                "Done": true,
                "Error": null,
            }),
            message_id: Uuid::new_v4().to_string(),
        });
        Ok(EmbyImportAccepted {
            id: job_id,
            state: EmbyImportAcceptedState::Cancelled,
        })
    })
    .await
}

fn decode_job_field<T: serde::de::DeserializeOwned>(value: Value) -> AppResult<T> {
    serde_json::from_value(value)
        .map_err(|error| AppError::InternalError(format!("Invalid Emby import job data: {error}")))
}

fn job_library(row: import_jobs::EmbyImportJobLibraryRow) -> AppResult<EmbyImportJobLibrary> {
    Ok(EmbyImportJobLibrary {
        job_id: row.job_id,
        source_library_id: row.source_library_id,
        name: row.name,
        collection_type: row.collection_type,
        state: decode_job_field(Value::String(row.state))?,
        error: row.error,
    })
}

fn job_details(
    job: import_jobs::EmbyImportJobRow,
    libraries: Vec<EmbyImportJobLibrary>,
) -> AppResult<EmbyImportJob> {
    Ok(EmbyImportJob {
        id: job.id,
        scope: job.scope,
        source_url: job.source_url,
        state: decode_job_field(Value::String(job.state))?,
        phase: job.phase,
        current_name: job.current_name,
        current_type: job.current_type,
        processed: job.processed,
        total: job.total,
        imported: job.imported,
        skipped: job.skipped,
        failed: job.failed,
        message: job.message,
        error: job.error,
        summary_json: decode_job_field(job.summary_json)?,
        created_at: job.created_at,
        started_at: job.started_at,
        completed_at: job.completed_at,
        libraries,
    })
}

pub async fn list_import_jobs(state: &MigrationService) -> AppResult<Vec<EmbyImportJob>> {
    list_import_jobs_page(state, None, 100).await
}

pub async fn list_import_jobs_page(
    state: &MigrationService,
    cursor: Option<Uuid>,
    limit: u64,
) -> AppResult<Vec<EmbyImportJob>> {
    state.recover_if_idle().await?;
    let jobs = import_jobs::list_page(&state.db, cursor, limit).await?;
    let job_ids: Vec<_> = jobs.iter().map(|job| job.id).collect();
    let mut libraries_by_job = HashMap::<Uuid, Vec<_>>::new();
    for library in import_jobs::list_libraries(&state.db, &job_ids).await? {
        libraries_by_job
            .entry(library.job_id)
            .or_default()
            .push(job_library(library)?);
    }
    jobs.into_iter()
        .map(|job| {
            let libraries = libraries_by_job.remove(&job.id).unwrap_or_default();
            job_details(job, libraries)
        })
        .collect()
}

pub async fn delete_import_job(state: &MigrationService, job_id: Uuid) -> AppResult<()> {
    state.recover_if_idle().await?;
    let deleted = import_jobs::delete_finished(&state.db, job_id).await?;
    if !deleted {
        return Err(AppError::NotFound(
            "Finished Emby import job not found".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::emby_date;
    use emby_dto::admin::EmbyMigrationSummary;

    #[test]
    fn failure_details_keep_the_first_500_in_order_without_changing_counts() {
        let mut progress = MigrationProgress::default();
        for index in 0..505 {
            let name = format!("item-{index}");
            progress.record_failure_detail("library", None, &name, None, None, "missing");
        }

        assert_eq!(progress.failed, 0);
        assert_eq!(progress.summary.libraries.failed, 0);
        assert_eq!(progress.summary.failures.len(), 500);
        assert_eq!(progress.summary.failures_truncated, 5);
        for (index, failure) in progress.summary.failures.iter().enumerate() {
            assert_eq!(failure.item_name, format!("item-{index}"));
        }

        struct Unformattable;
        impl std::fmt::Display for Unformattable {
            fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                panic!("overflow must not format the error")
            }
        }
        progress.summary.failures_truncated = usize::MAX;
        progress.record_failure_detail("library", None, "overflow", None, None, Unformattable);
        assert_eq!(progress.summary.failures_truncated, usize::MAX);
    }

    #[test]
    fn failure_details_trim_fields_and_redact_paths_and_errors() {
        let mut summary = MigrationSummary::default();
        // The redactor needs the '@' beyond the character limit to recognize credentials.
        let password = "pass".repeat(125);
        summary.record_failure(EmbyImportFailureItem {
            stage: "artwork".into(),
            library_name: Some(" Movies ".into()),
            item_name: " Example ".into(),
            item_type: Some(" Movie ".into()),
            path: Some(" https://user:pass@host/video?api_key=path-key ".into()),
            error: format!(" GET https://user:{password}@host/image api_key=error-key "),
        });

        assert_eq!(
            json!(summary.failures),
            json!([{
                "Stage": "artwork", "LibraryName": "Movies", "ItemName": "Example",
                "ItemType": "Movie", "Path": "https://***@host/video?api_key=[REDACTED]",
                "Error": "GET https://***@host/image api_key=[REDACTED]"
            }])
        );
    }

    #[test]
    fn failure_and_progress_fields_strip_nuls_and_redact_before_truncation()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut progress = MigrationProgress::default();
        let text = format!(
            " \0 https://host/item?X-Amz-Signature=signed&to\0ken=private {}",
            "集".repeat(501)
        );
        progress.record_failure_detail(&text, Some(&text), &text, Some(&text), Some(&text), &text);
        progress.enter_phase(&text, Some(&text), Some(&text), &text);
        let failure = &progress.summary.failures[0];
        let label = "https://host/item?X-Amz-Signature=[REDACTED]&token=[REDACTED]";
        for field in [
            &failure.stage,
            failure
                .library_name
                .as_ref()
                .ok_or("missing fixture value")?,
            &failure.item_name,
            failure.item_type.as_ref().ok_or("missing fixture value")?,
            &progress.phase,
            progress
                .current_name
                .as_ref()
                .ok_or("missing fixture value")?,
            progress
                .current_type
                .as_ref()
                .ok_or("missing fixture value")?,
        ] {
            assert!(field.starts_with(label) && field.ends_with('…'));
            assert_eq!(field.chars().count(), 256);
        }
        for field in [
            &failure.error,
            failure.path.as_ref().ok_or("missing fixture value")?,
            &progress.message,
        ] {
            assert!(field.starts_with(label) && field.ends_with('…'));
            assert_eq!(field.chars().count(), 500);
        }
        progress.fail(text);
        assert_eq!(progress.error.as_deref(), Some(progress.message.as_str()));
        assert!(progress.message.starts_with(label));
        assert_eq!(progress.message.chars().count(), 500);
        assert!(!json!(progress).to_string().contains("\\u0000"));
        Ok(())
    }

    #[test]
    fn failure_errors_truncate_only_beyond_500_unicode_characters() {
        let mut progress = MigrationProgress::default();
        let exact = "错".repeat(500);
        progress.record_failure_detail("metadata", None, "a", None, None, &exact);
        progress.record_failure_detail("metadata", None, "b", None, None, format!("{exact}误"));

        assert_eq!(progress.summary.failures[0].error, exact);
        let truncated = &progress.summary.failures[1].error;
        assert_eq!(truncated.chars().count(), 500);
        assert!(truncated.ends_with('…'));
    }

    #[test]
    fn blank_failure_fields_use_fallbacks_and_omit_optional_values() {
        let mut progress = MigrationProgress::default();
        progress.record_failure_detail("user", Some("  "), " \t", Some(""), Some("\n"), " ");
        assert_eq!(
            json!(progress.summary.failures),
            json!([{"Stage": "user", "ItemName": "未命名项目", "Error": "未知错误"}])
        );
    }

    #[test]
    fn migration_summary_matches_the_admin_dto_wire_format() -> serde_json::Result<()> {
        let legacy = json!(MigrationSummary::default());
        assert!(legacy.get("Failures").is_none());
        assert!(legacy.get("FailuresTruncated").is_none());
        let mut progress = MigrationProgress {
            summary: serde_json::from_value(legacy)?,
            ..MigrationProgress::default()
        };
        progress.record_failure_detail("user", None, "Ada", None, None, "Missing user");
        progress.summary.failures_truncated = 2;

        let stored = serde_json::to_value(&progress.summary)?;
        let dto: EmbyMigrationSummary = serde_json::from_value(stored.clone())?;
        assert_eq!(dto.failures, progress.summary.failures);
        assert_eq!(dto.failures_truncated, 2);
        assert_eq!(serde_json::to_value(dto)?, stored);
        Ok(())
    }

    #[test]
    fn source_dates_accept_the_shared_emby_format() -> Result<(), chrono::ParseError> {
        let timestamp = "2026-12-23T01:02:03.1234567Z".parse::<DateTime<Utc>>()?;
        let item = json!({"DateCreated": emby_date(timestamp)});
        assert_eq!(date_field(&item, "DateCreated"), Some(timestamp));
        Ok(())
    }

    #[test]
    fn typed_jobs_preserve_flattened_rows_and_summaries() -> AppResult<()> {
        let id = Uuid::new_v4();
        let mut summary = MigrationSummary::default();
        summary.libraries.imported = 1;
        summary.users.linked = 2;
        for (state, library_state, summary_json) in [
            ("Queued", "Pending", json!({})),
            ("Completed", "Completed", json!(summary)),
            ("Cancelled", "Cancelled", Value::Null),
        ] {
            let created_at = Utc::now();
            let row = import_jobs::EmbyImportJobRow {
                id,
                scope: "Libraries".into(),
                source_url: "http://localhost/".into(),
                state: state.into(),
                phase: "library".into(),
                current_name: None,
                current_type: None,
                processed: 1,
                total: 2,
                imported: 3,
                skipped: 4,
                failed: 5,
                message: "Import".into(),
                error: None,
                summary_json: summary_json.clone(),
                created_at,
                started_at: None,
                completed_at: None,
            };
            let library = import_jobs::EmbyImportJobLibraryRow {
                job_id: id,
                source_library_id: "42".into(),
                name: "Movies".into(),
                collection_type: "movies".into(),
                state: library_state.into(),
                error: None,
            };
            let expected = json!({
                "Id": id,
                "Scope": "Libraries",
                "SourceUrl": "http://localhost/",
                "State": state,
                "Phase": "library",
                "CurrentName": null,
                "CurrentType": null,
                "Processed": 1,
                "Total": 2,
                "Imported": 3,
                "Skipped": 4,
                "Failed": 5,
                "Message": "Import",
                "Error": null,
                "SummaryJson": summary_json,
                "CreatedAt": created_at,
                "StartedAt": null,
                "CompletedAt": null,
                "Libraries": [{
                    "JobId": id,
                    "SourceLibraryId": "42",
                    "Name": "Movies",
                    "CollectionType": "movies",
                    "State": library_state,
                    "Error": null,
                }],
            });
            let job = job_details(row, vec![job_library(library)?])?;
            assert_eq!(json!(job), expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn cancel_fallback_waits_for_exclusive_admission_permit_instead_of_bypassing_settlement()
    -> AppResult<()> {
        let app = crate::runtime::tests::test_state();
        app.db.close().await;
        let state = app.migration_service(Default::default());
        let job_id = Uuid::new_v4();

        // Simulate the brief window right after registration drops while the supervisor
        // still holds `admission.permit`. With a closed DB pool, any unserialized
        // `mark_cancelled` call would immediately resolve with `Err(AppError::Db(_))`.
        let held_permit = state.try_begin_emby_migration()?;
        let cancel_state = state.clone();
        let cancel_fut =
            tokio::spawn(async move { cancel_import_job(&cancel_state, job_id).await });
        tokio::task::yield_now().await;
        assert!(
            !cancel_fut.is_finished(),
            "cancel_import_job must block on admission.permit when live registration is absent"
        );

        // If a new or still-registered job publishes registration before permit release,
        // the post-permit check intercepts without touching the database.
        let (_rx, _guard) = state
            .jobs
            .register_job_cancellation(format!("import:{job_id}"));
        drop(held_permit);
        let accepted = cancel_fut
            .await
            .map_err(|e| AppError::InternalError(e.to_string()))??;
        assert_eq!(accepted.id, job_id);
        assert_eq!(accepted.state, EmbyImportAcceptedState::Cancelling);
        Ok(())
    }
}
