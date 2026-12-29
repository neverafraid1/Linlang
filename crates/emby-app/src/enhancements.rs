//! Application service for Linlang Media Enhancements ("媒体增强"):
//! atomic multi-repository persistence (`server_settings` + `scheduled_tasks` + `libraries`),
//! runtime concurrency-gate updates, and background maintenance triggers.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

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
    library_options::effective_library_options,
    settings::{EnhancementConfig, MediaInfoPersistMode},
};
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

fn build_library_entry(lib: &emby_db::models::LibraryRow) -> LibraryEnhancementEntry {
    let opts = effective_library_options(&lib.options, &lib.r#type);
    let get_bool =
        |key: &str, default: bool| opts.get(key).and_then(Value::as_bool).unwrap_or(default);
    let interval = opts
        .get("ThumbnailImagesIntervalSeconds")
        .and_then(Value::as_i64)
        .unwrap_or(10);
    LibraryEnhancementEntry {
        id: lib.id.to_string(),
        name: lib.name.clone(),
        collection_type: lib.r#type.clone(),
        extract_media_info: get_bool("LinlangExtractMediaInfoDuringLibraryScan", false),
        refresh_metadata: get_bool("LinlangRefreshMetadataDuringLibraryScan", true),
        marker_detection: get_bool("EnableMarkerDetection", false),
        marker_detection_on_scan: get_bool("EnableMarkerDetectionDuringLibraryScan", false),
        chapter_image_extraction: get_bool("EnableChapterImageExtraction", false),
        chapter_image_extraction_on_scan: get_bool("ExtractChapterImagesDuringLibraryScan", false),
        thumbnail_interval_seconds: if interval == 10 { 10 } else { -1 },
    }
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
    let libs = emby_db::repo::libraries::get_all(pool).await?;
    let libraries = libs
        .iter()
        .filter(|lib| !lib.is_virtual())
        .map(build_library_entry)
        .collect();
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
    let owner = state.clone();
    let tasks = tasks.clone();
    state
        .jobs
        .run_owned(async move {
            let state = &owner;
            let _config_guard = state.runtime_config.lock_updates().await;
            let tx = emby_db::begin_tx(&state.db).await?;
            let raw = emby_db::repo::settings::get_locked_tx(&tx, ENHANCEMENTS_SETTING_KEY).await?;
            let current_global = parse_global(raw.as_deref())?;
            let global_update = match global_patch {
                Some(patch) => {
                    let sanitized = merge_enhancement_global_patch(&current_global, patch)?;
                    let serialized = serde_json::to_string(&sanitized).map_err(|e| {
                        AppError::InternalError(format!("Failed to serialize enhancements: {e}"))
                    })?;
                    Some((sanitized, serialized))
                }
                None => None,
            };

            if let Some((ref sanitized, ref serialized)) = global_update {
                emby_db::repo::settings::set_tx(&tx, ENHANCEMENTS_SETTING_KEY, serialized).await?;
                crate::tasks::sync_catch_up_default_trigger_tx(
                    &tx,
                    sanitized.enable_episode_catch_up,
                )
                .await?;
            }

            let mut libraries_changed = false;
            for (lib_id, patch) in resolved_patches {
                let updated = emby_db::repo::libraries::update_locked_with_tx(&tx, lib_id, |row| {
                    if row.is_virtual() {
                        return Err(AppError::ValidationError(
                            "虚拟媒体库不支持媒体增强扫描配置".into(),
                        ));
                    }
                    // Read effective defaults only for dependent-flag checks, and write
                    // back ONLY `row.options` + explicitly patched keys so libraries
                    // that inherit global defaults do not get unrelated defaults baked in.
                    let effective = effective_library_options(&row.options, &row.r#type);
                    let mut opts = row.options.clone();
                    let obj = opts.as_object_mut().ok_or_else(|| {
                        AppError::InternalError(format!(
                            "Invalid stored options for library {lib_id}"
                        ))
                    })?;
                    if let Some(v) = patch.extract_media_info {
                        obj.insert("LinlangExtractMediaInfoDuringLibraryScan".into(), json!(v));
                    }
                    if let Some(v) = patch.refresh_metadata {
                        obj.insert("LinlangRefreshMetadataDuringLibraryScan".into(), json!(v));
                    }
                    if let Some(v) = patch.marker_detection {
                        obj.insert("EnableMarkerDetection".into(), json!(v));
                        if !v {
                            obj.insert(
                                "EnableMarkerDetectionDuringLibraryScan".into(),
                                json!(false),
                            );
                        }
                    }
                    if let Some(v) = patch.marker_detection_on_scan {
                        let marker_enabled = obj
                            .get("EnableMarkerDetection")
                            .or_else(|| effective.get("EnableMarkerDetection"))
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        obj.insert(
                            "EnableMarkerDetectionDuringLibraryScan".into(),
                            json!(marker_enabled && v),
                        );
                    }
                    if let Some(v) = patch.chapter_image_extraction {
                        obj.insert("EnableChapterImageExtraction".into(), json!(v));
                        if !v {
                            obj.insert(
                                "ExtractChapterImagesDuringLibraryScan".into(),
                                json!(false),
                            );
                        }
                    }
                    if let Some(v) = patch.chapter_image_extraction_on_scan {
                        let chapter_enabled = obj
                            .get("EnableChapterImageExtraction")
                            .or_else(|| effective.get("EnableChapterImageExtraction"))
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        obj.insert(
                            "ExtractChapterImagesDuringLibraryScan".into(),
                            json!(chapter_enabled && v),
                        );
                    }
                    if let Some(interval) = patch.thumbnail_interval_seconds {
                        let normalized = if interval == 10 { 10 } else { -1 };
                        obj.insert("ThumbnailImagesIntervalSeconds".into(), json!(normalized));
                    }
                    Ok(Some((None, Some(opts))))
                })
                .await?;
                match updated {
                    Some(true) => libraries_changed = true,
                    Some(false) => {}
                    None => {
                        return Err(AppError::NotFound(format!("Library {lib_id} not found")));
                    }
                }
            }
            tx.commit().await?;

            let global_changed = if let Some((sanitized, _)) = global_update {
                state.budget.sync_enhancement_gates(&sanitized);
                state.runtime_config.write().await.enhancements = sanitized;
                tasks.notify();
                true
            } else {
                false
            };

            if libraries_changed {
                state.indexing.library_watchers_notify.notify_one();
            }
            if libraries_changed || global_changed {
                state.media_cache.invalidate_media_read_cache().await;
            }

            load_enhancements_payload(state).await
        })
        .await
}

struct AtomicFlagResetGuard(Arc<AtomicBool>);

impl Drop for AtomicFlagResetGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Spawns a non-blocking background full rebuild of Chinese search & pinyin
/// sort keys protected by `state.search_index_rebuild_running`.
pub fn trigger_search_index_rebuild(state: &Enhancements) -> AppResult<BackgroundTriggerResponse> {
    let running_flag = &state.search_index_rebuild_running;
    if running_flag
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return Ok(BackgroundTriggerResponse {
            started: false,
            reason: Some("AlreadyRunning".into()),
        });
    }

    let flag = Arc::clone(running_flag);
    let db = state.db.clone();
    let cache = state.media_cache.clone();
    let guard = AtomicFlagResetGuard(flag);
    state.jobs.spawn_owned(async move {
        let _guard = guard;
        match emby_db::repo::search_index::backfill_search_indexes(&db, true).await {
            Ok(stats) => {
                if stats.entities_updated > 0
                    || stats.people_updated > 0
                    || stats.collections_updated > 0
                {
                    cache.invalidate_media_read_cache().await;
                }
                tracing::info!(
                    entities = stats.entities_updated,
                    people = stats.people_updated,
                    collections = stats.collections_updated,
                    "Completed manual Chinese search and pinyin sort index rebuild"
                );
            }
            Err(error) => {
                tracing::warn!(%error, "Manual Chinese search index rebuild failed");
            }
        }
    })?;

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
