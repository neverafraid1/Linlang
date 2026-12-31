//! Application service for Linlang Media Enhancements ("媒体增强"):
//! atomic multi-repository persistence (`server_settings` + `scheduled_tasks` + `libraries`),
//! runtime concurrency-gate updates, and background maintenance triggers.

use crate::workers::SearchRebuildGuard;

use crate::error::{AppError, AppResult};
#[derive(Clone)]
pub struct Enhancements {
    db: emby_db::PgPool,
    runtime_config: std::sync::Arc<crate::runtime::RuntimeConfigStore>,
    budget: crate::runtime::ResourceBudget,
    indexing: crate::runtime::IndexingState,
    media_cache: emby_catalog::MediaReadCache,
    jobs: crate::runtime::JobRuntime,
    search_index_rebuild_running: std::sync::Arc<std::sync::atomic::AtomicBool>,
}
impl crate::runtime::ServiceFactory {
    pub fn enhancements(&self) -> Enhancements {
        Enhancements {
            db: self.db.clone(),
            runtime_config: self.runtime_config.clone(),
            budget: self.budget.clone(),
            indexing: self.indexing.clone(),
            media_cache: self.media_cache.clone(),
            jobs: self.jobs.clone(),
            search_index_rebuild_running: self.search_index_rebuild_running.clone(),
        }
    }
}

use crate::runtime::ENHANCEMENTS_SETTING_KEY;
use emby_core::{
    library_options::library_option_bool,
    settings::{EnhancementConfig, MediaInfoPersistMode},
};
use emby_db::repo::libraries::{self, LibraryOptionsRow};
use emby_dto::admin::{
    BackgroundTriggerResponse, EnhancementGlobalConfig, EnhancementsPayload,
    LibraryEnhancementEntry, LibraryEnhancementPatch, MediaInfoPersistMode as PersistModeDto,
};
use serde_json::{Value, json};

fn global_to_dto(config: EnhancementConfig) -> EnhancementGlobalConfig {
    EnhancementGlobalConfig {
        media_info_concurrency: config.media_info_concurrency,
        metadata_scrape_concurrency: config.metadata_scrape_concurrency,
        marker_detection_concurrency: config.marker_detection_concurrency,
        extract_remote_strm_media_info: config.extract_remote_strm_media_info,
        remote_strm_probe_interval_ms: config.remote_strm_probe_interval_ms,
        prefer_strm_mediainfo_sidecar: config.prefer_strm_mediainfo_sidecar,
        persist_media_info_mode: match config.persist_media_info_mode {
            MediaInfoPersistMode::Off => PersistModeDto::Off,
            MediaInfoPersistMode::Central => PersistModeDto::Central,
            MediaInfoPersistMode::Alongside => PersistModeDto::Alongside,
        },
        enable_chinese_search: config.enable_chinese_search,
        enable_pinyin_sort: config.enable_pinyin_sort,
        enable_episode_catch_up: config.enable_episode_catch_up,
        episode_catch_up_lookback_days: config.episode_catch_up_lookback_days,
        episode_catch_up_refresh_non_chinese_titles: config
            .episode_catch_up_refresh_non_chinese_titles,
    }
}

/// Virtual folders and Emby imports can both supply a full LibraryOptions object.
/// Only validate fields owned by the enhancements editor.
pub(crate) fn validate_library_enhancements(options: &Value) -> AppResult<()> {
    let opts = options
        .as_object()
        .ok_or_else(|| AppError::ValidationError("LibraryOptions must be an object".into()))?;
    for key in [
        "LinlangExtractMediaInfoDuringLibraryScan",
        "LinlangRefreshMetadataDuringLibraryScan",
        "EnableMarkerDetection",
        "EnableMarkerDetectionDuringLibraryScan",
        "EnableChapterImageExtraction",
        "ExtractChapterImagesDuringLibraryScan",
    ] {
        if opts.get(key).is_some_and(|value| !value.is_boolean()) {
            return Err(AppError::ValidationError(format!(
                "{key} must be a boolean"
            )));
        }
    }
    if let Some(value) = opts.get("ThumbnailImagesIntervalSeconds") {
        validate_thumbnail_interval("ThumbnailImagesIntervalSeconds", value.as_i64())?;
    }
    Ok(())
}

fn validate_thumbnail_interval(key: &str, seconds: Option<i64>) -> AppResult<()> {
    match seconds {
        Some(-1 | 10) => Ok(()),
        _ => Err(AppError::ValidationError(format!("{key} must be -1 or 10"))),
    }
}

fn build_library_entry(lib: &LibraryOptionsRow) -> AppResult<LibraryEnhancementEntry> {
    let opts = &lib.options;
    validate_library_enhancements(opts).map_err(|error| {
        AppError::InternalError(format!(
            "Invalid stored options for library {}: {error}",
            lib.id
        ))
    })?;
    let flag = |key, default| library_option_bool(opts, key, default);
    Ok(LibraryEnhancementEntry {
        id: lib.id.to_string(),
        name: lib.name.clone(),
        collection_type: lib.r#type.clone(),
        extract_media_info: flag("LinlangExtractMediaInfoDuringLibraryScan", false),
        refresh_metadata: flag("LinlangRefreshMetadataDuringLibraryScan", true),
        marker_detection: flag("EnableMarkerDetection", false),
        marker_detection_on_scan: flag("EnableMarkerDetectionDuringLibraryScan", false),
        chapter_image_extraction: flag("EnableChapterImageExtraction", false),
        chapter_image_extraction_on_scan: flag("ExtractChapterImagesDuringLibraryScan", false),
        thumbnail_interval_seconds: opts
            .get("ThumbnailImagesIntervalSeconds")
            .and_then(Value::as_i64)
            .unwrap_or(-1),
    })
}

fn patch_library_options(
    library: &LibraryOptionsRow,
    current: &LibraryEnhancementEntry,
    patch: LibraryEnhancementPatch,
) -> AppResult<Value> {
    // Only write explicitly patched keys and dependent switches. Preserve all
    // inherited defaults and library-owned metadata exactly as stored.
    let mut options = library.options.clone();
    let fields = options.as_object_mut().ok_or_else(|| {
        AppError::InternalError(format!("Invalid stored options for library {}", library.id))
    })?;
    for (key, value) in [
        (
            "LinlangExtractMediaInfoDuringLibraryScan",
            patch.extract_media_info,
        ),
        (
            "LinlangRefreshMetadataDuringLibraryScan",
            patch.refresh_metadata,
        ),
    ] {
        if let Some(on) = value {
            fields.insert(key.into(), Value::Bool(on));
        }
    }
    for (key, during_scan, enabled, change, on_scan) in [
        (
            "EnableMarkerDetection",
            "EnableMarkerDetectionDuringLibraryScan",
            current.marker_detection,
            patch.marker_detection,
            patch.marker_detection_on_scan,
        ),
        (
            "EnableChapterImageExtraction",
            "ExtractChapterImagesDuringLibraryScan",
            current.chapter_image_extraction,
            patch.chapter_image_extraction,
            patch.chapter_image_extraction_on_scan,
        ),
    ] {
        if let Some(value) = change {
            fields.insert(key.into(), Value::Bool(value));
        }
        if change == Some(false) || on_scan.is_some() {
            fields.insert(
                during_scan.into(),
                Value::Bool(change.unwrap_or(enabled) && on_scan == Some(true)),
            );
        }
    }
    if let Some(seconds) = patch.thumbnail_interval_seconds {
        validate_thumbnail_interval("ThumbnailIntervalSeconds", Some(seconds))?;
        fields.insert("ThumbnailImagesIntervalSeconds".into(), json!(seconds));
    }
    Ok(options)
}

fn parse_global(raw: Option<&str>) -> AppResult<EnhancementConfig> {
    EnhancementConfig::parse_persisted(raw).map_err(|_| {
        AppError::InternalError("Malformed persisted enhancements configuration".into())
    })
}

pub async fn load_enhancements_payload(state: &Enhancements) -> AppResult<EnhancementsPayload> {
    let pool = &state.db;
    let raw = emby_db::repo::settings::get(pool, ENHANCEMENTS_SETTING_KEY).await?;
    let global = parse_global(raw.as_deref())?;
    let libraries = libraries::physical_options(pool)
        .await?
        .iter()
        .map(build_library_entry)
        .collect::<AppResult<_>>()?;
    Ok(EnhancementsPayload {
        global: global_to_dto(global),
        libraries,
    })
}

pub fn merge_enhancement_global_patch(
    current: &EnhancementConfig,
    patch: Value,
) -> AppResult<EnhancementConfig> {
    let patch_obj = patch.as_object().ok_or_else(|| {
        AppError::ValidationError("Global enhancements configuration must be a JSON object".into())
    })?;
    let mut merged = serde_json::to_value(current).map_err(|error| {
        AppError::InternalError(format!("Failed to serialize current enhancements: {error}"))
    })?;
    if let Some(base_obj) = merged.as_object_mut() {
        for (patch_key, patch_val) in patch_obj {
            if patch_val.is_null() {
                continue;
            }
            // API patches are case-insensitive and ignore unknown fields.
            // The persisted object itself was already strictly decoded.
            if let Some(existing_key) = base_obj
                .keys()
                .find(|key| key.eq_ignore_ascii_case(patch_key))
                .cloned()
            {
                base_obj.insert(existing_key, patch_val.clone());
            }
        }
    }
    let parsed: EnhancementConfig = serde_json::from_value(merged).map_err(|error| {
        AppError::ValidationError(format!(
            "Invalid Global enhancements configuration: {error}"
        ))
    })?;
    Ok(parsed.sanitized())
}

/// Atomically persist global enhancement settings, episode catch-up default
/// schedule trigger, and per-library enhancement flags inside one database
/// transaction, holding `system_config_update_lock` from initial settings read
/// through post-commit runtime-config synchronization.
pub async fn apply_enhancements_update(
    state: &Enhancements,
    tasks: &crate::tasks::TaskService,
    global_patch: Option<Value>,
    resolved_patches: Vec<(i64, LibraryEnhancementPatch)>,
) -> AppResult<EnhancementsPayload> {
    if global_patch.is_none() && resolved_patches.is_empty() {
        return load_enhancements_payload(state).await;
    }
    let mut patches = std::collections::BTreeMap::new();
    for (id, patch) in resolved_patches {
        if patches.insert(id, patch).is_some() {
            return Err(AppError::ValidationError(format!("Duplicate library {id}")));
        }
    }
    let owner = state.clone();
    let tasks = tasks.clone();
    state
        .jobs
        .run_owned(async move {
            use emby_db::repo::settings;
            let state = &owner;
            let _config_guard = state.runtime_config.lock_updates().await;
            let tx = emby_db::begin_tx(&state.db).await?;
            let raw = if global_patch.is_some() {
                settings::get_locked_tx(&tx, ENHANCEMENTS_SETTING_KEY).await?
            } else {
                settings::get_tx(&tx, ENHANCEMENTS_SETTING_KEY).await?
            };
            let current = parse_global(raw.as_deref())?;
            let global = match global_patch {
                Some(patch) => merge_enhancement_global_patch(&current, patch)?,
                None => current.clone(),
            };
            let global_changed = global != current;
            let schedule_changed =
                global.enable_episode_catch_up != current.enable_episode_catch_up;

            // The response lists all physical libraries. Reuse these exact rows as
            // the precondition for a single batch update and validate before commit.
            let rows =
                libraries::options_for_patch_tx(&tx, patches.keys().copied().collect()).await?;
            let mut entries = Vec::with_capacity(rows.len());
            let mut updates = Vec::with_capacity(patches.len());
            for mut row in rows {
                if row.kind != "physical" {
                    return Err(AppError::ValidationError(
                        "虚拟媒体库不支持媒体增强扫描配置".into(),
                    ));
                }
                let mut entry = build_library_entry(&row)?;
                if let Some(patch) = patches.remove(&row.id) {
                    let options = patch_library_options(&row, &entry, patch)?;
                    let original = std::mem::replace(&mut row.options, options);
                    let updated = build_library_entry(&row)?;
                    if updated != entry {
                        entry = updated;
                        updates.push((row.id, original, row.options));
                    }
                }
                entries.push(entry);
            }
            if let Some((id, _)) = patches.first_key_value() {
                return Err(AppError::NotFound(format!("Library {id} not found")));
            }
            if global_changed {
                let encoded = serde_json::to_string(&global).map_err(|e| {
                    AppError::InternalError(format!("Failed to serialize enhancements: {e}"))
                })?;
                settings::set_tx(&tx, ENHANCEMENTS_SETTING_KEY, &encoded).await?;
            }
            if schedule_changed {
                crate::tasks::sync_catch_up_default_trigger_tx(&tx, global.enable_episode_catch_up)
                    .await?;
            }
            libraries::update_physical_options_if_current_tx(&tx, &updates).await?;
            let commit = tx.commit().await;

            if global_changed && commit.is_ok() {
                state.budget.sync_enhancement_gates(&global);
                state.runtime_config.write().await.enhancements = global.clone();
            }
            if schedule_changed {
                // A missing commit acknowledgement can still leave a new
                // catch-up trigger in storage while the scheduler is idle.
                tasks.notify();
            }
            commit?;
            if !updates.is_empty() {
                state.indexing.library_watchers_notify.notify_one();
            }
            if !updates.is_empty() || global_changed {
                state.media_cache.invalidate_media_read_cache().await;
            }
            Ok(EnhancementsPayload {
                global: global_to_dto(global),
                libraries: entries,
            })
        })
        .await
}

/// Spawns a non-blocking background full rebuild of Chinese search & pinyin
/// sort keys protected by `state.search_index_rebuild_running`.
pub fn trigger_search_index_rebuild(state: &Enhancements) -> AppResult<BackgroundTriggerResponse> {
    let Some(owner) = SearchRebuildGuard::claim(state.search_index_rebuild_running.clone()) else {
        return Ok(BackgroundTriggerResponse {
            started: false,
            reason: Some("AlreadyRunning".into()),
        });
    };
    // The future owns the guard even if admission rejects it before polling.
    state.jobs.spawn_owned(owner.run(
        state.db.clone(),
        state.media_cache.clone(),
        true,
        state.jobs.subscribe_job_shutdown(),
    ))?;

    Ok(BackgroundTriggerResponse {
        started: true,
        reason: None,
    })
}

pub async fn trigger_catch_up_refresh(
    tasks: &crate::tasks::TaskService,
) -> AppResult<BackgroundTriggerResponse> {
    match tasks
        .dispatch_by_id(crate::tasks::REFRESH_RECENT_EPISODES_TASK_ID)
        .await?
    {
        crate::tasks::StartTaskResult::Started => Ok(BackgroundTriggerResponse {
            started: true,
            reason: None,
        }),
        crate::tasks::StartTaskResult::NotIdle => Ok(BackgroundTriggerResponse {
            started: false,
            reason: Some("AlreadyRunning".into()),
        }),
        crate::tasks::StartTaskResult::NotFound => Err(AppError::InternalError(
            "Catch-up scheduled task registration missing".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn startup_and_rejected_manual_rebuild_release_the_same_flag() -> anyhow::Result<()> {
        let state = crate::runtime::tests::test_state().enhancements();
        let flag = &state.search_index_rebuild_running;
        let (_stop, shutdown) = tokio::sync::watch::channel(true);
        let startup = crate::workers::start_search_backfill(
            state.db.clone(),
            state.media_cache.clone(),
            flag.clone(),
            shutdown,
        );
        assert!(!trigger_search_index_rebuild(&state)?.started);
        startup.await?;
        assert!(!flag.load(std::sync::atomic::Ordering::Acquire));
        state
            .jobs
            .cancel_all_jobs(emby_core::jobs::CancelReason::ServerShutdown);
        assert!(trigger_search_index_rebuild(&state).is_err());
        assert!(!flag.load(std::sync::atomic::Ordering::Acquire));
        Ok(())
    }

    #[test]
    fn enhancement_responses_preserve_domain_values_and_protocol_defaults() -> serde_json::Result<()>
    {
        assert_eq!(
            global_to_dto(EnhancementConfig::default()),
            EnhancementGlobalConfig::default()
        );
        for mode in [
            MediaInfoPersistMode::Off,
            MediaInfoPersistMode::Central,
            MediaInfoPersistMode::Alongside,
        ] {
            let config = EnhancementConfig {
                media_info_concurrency: 6,
                metadata_scrape_concurrency: 11,
                marker_detection_concurrency: 4,
                extract_remote_strm_media_info: true,
                remote_strm_probe_interval_ms: 1234,
                prefer_strm_mediainfo_sidecar: false,
                persist_media_info_mode: mode,
                enable_chinese_search: false,
                enable_pinyin_sort: false,
                enable_episode_catch_up: true,
                episode_catch_up_lookback_days: 30,
                episode_catch_up_refresh_non_chinese_titles: false,
            };
            let dto = global_to_dto(config.clone());
            assert_eq!(serde_json::to_value(&config)?, serde_json::to_value(&dto)?);
            assert_eq!(
                EnhancementConfig::parse_persisted(Some(&serde_json::to_string(&dto)?))?,
                config
            );
        }
        Ok(())
    }
}
