//! Linlang Media Enhancements ("媒体增强") HTTP route adapter — delegates
//! persistence, transaction boundaries, and background task orchestration to
//! [`emby_app::enhancements`].

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    extract::{Extension, State},
    routing::{get, post},
};
use emby_dto::admin::{BackgroundTriggerResponse, EnhancementsPayload, LibraryEnhancementPatch};
use serde::Deserialize;
use serde_json::Value;

use crate::access::require_admin;
use crate::middleware::auth::AuthenticatedUser;
use emby_app::resource_ids::parse_media_id;
#[derive(Clone)]
pub(crate) struct EnhancementRoutes {
    pub service: emby_app::enhancements::Enhancements,
    pub tasks: Option<emby_app::tasks::TaskService>,
}
impl EnhancementRoutes {
    fn task_service(&self) -> ApiResult<&emby_app::tasks::TaskService> {
        self.tasks.as_ref().ok_or_else(|| {
            ApiError::ServiceUnavailable("Scheduled task service is unavailable".into())
        })
    }
}

pub(crate) fn router() -> Router<EnhancementRoutes> {
    Router::new()
        .route(
            "/Linlang/Enhancements",
            get(get_enhancements).post(update_enhancements),
        )
        .route(
            "/Linlang/Enhancements/RebuildSearchIndex",
            post(rebuild_search_index),
        )
        .route(
            "/Linlang/Enhancements/CatchUpRefresh",
            post(trigger_catch_up_refresh),
        )
}

async fn get_enhancements(
    State(state): State<EnhancementRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<EnhancementsPayload>> {
    require_admin(&auth)?;
    Ok(Json(
        emby_app::enhancements::load_enhancements_payload(&state.service).await?,
    ))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
struct IncomingEnhancementsPatch {
    global: Option<Value>,
    libraries: Option<Vec<LibraryEnhancementPatch>>,
}

async fn update_enhancements(
    State(state): State<EnhancementRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<IncomingEnhancementsPatch>,
) -> ApiResult<Json<EnhancementsPayload>> {
    require_admin(&auth)?;

    let mut resolved_patches: Vec<(i64, LibraryEnhancementPatch)> = Vec::new();
    if let Some(patches) = body.libraries {
        for patch in patches {
            let Some(lib_id) = parse_media_id(&patch.id) else {
                return Err(ApiError::NotFound(format!(
                    "Library {} not found",
                    patch.id
                )));
            };
            resolved_patches.push((lib_id, patch));
        }
    }

    let payload = emby_app::enhancements::apply_enhancements_update(
        &state.service,
        state.task_service()?,
        body.global,
        resolved_patches,
    )
    .await?;
    Ok(Json(payload))
}

async fn rebuild_search_index(
    State(state): State<EnhancementRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<BackgroundTriggerResponse>> {
    require_admin(&auth)?;
    Ok(Json(emby_app::enhancements::trigger_search_index_rebuild(
        &state.service,
    )?))
}

async fn trigger_catch_up_refresh(
    State(state): State<EnhancementRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<BackgroundTriggerResponse>> {
    require_admin(&auth)?;
    Ok(Json(
        emby_app::enhancements::trigger_catch_up_refresh(state.task_service()?).await?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use emby_app::enhancements::merge_enhancement_global_patch;
    use emby_core::settings::EnhancementConfig;
    use serde_json::json;

    #[test]
    fn partial_global_updates_preserve_existing_custom_flags_and_sanitize_on_save()
    -> serde_json::Result<()> {
        let current = EnhancementConfig {
            media_info_concurrency: 2,
            metadata_scrape_concurrency: 9,
            marker_detection_concurrency: 3,
            extract_remote_strm_media_info: true,
            remote_strm_probe_interval_ms: 2500,
            prefer_strm_mediainfo_sidecar: false,
            persist_media_info_mode: emby_core::settings::MediaInfoPersistMode::Central,
            enable_chinese_search: false,
            enable_pinyin_sort: false,
            enable_episode_catch_up: true,
            episode_catch_up_lookback_days: 30,
            episode_catch_up_refresh_non_chinese_titles: false,
        };

        let incoming: IncomingEnhancementsPatch =
            serde_json::from_value(json!({ "Global": { "MediaInfoConcurrency": 4 } }))?;
        let merged = merge_enhancement_global_patch(&current, incoming.global.unwrap()).unwrap();
        assert_eq!(merged.media_info_concurrency, 4);
        assert_eq!(merged.metadata_scrape_concurrency, 9);
        assert_eq!(merged.marker_detection_concurrency, 3);
        assert!(merged.extract_remote_strm_media_info);
        assert_eq!(merged.remote_strm_probe_interval_ms, 2500);
        assert!(!merged.prefer_strm_mediainfo_sidecar);
        assert_eq!(
            merged.persist_media_info_mode,
            emby_core::settings::MediaInfoPersistMode::Central
        );
        assert!(!merged.enable_chinese_search);
        assert!(!merged.enable_pinyin_sort);
        assert!(merged.enable_episode_catch_up);
        assert_eq!(merged.episode_catch_up_lookback_days, 30);
        assert!(!merged.episode_catch_up_refresh_non_chinese_titles);

        for mode in ["off", "central", "alongside"] {
            let partial = json!({
                "PersistMediaInfoMode": mode,
                "MediaInfoConcurrency": 25,
                "EnablePinyinSort": false,
            });
            let update: IncomingEnhancementsPatch =
                serde_json::from_value(json!({"Global": partial}))?;
            let saved = merge_enhancement_global_patch(
                &EnhancementConfig::default(),
                update.global.unwrap(),
            )
            .unwrap();
            assert_eq!(saved.media_info_concurrency, 16);
            assert_eq!(saved.metadata_scrape_concurrency, 3);
            assert!(!saved.enable_pinyin_sort);
            assert_eq!(serde_json::to_value(&saved)?["PersistMediaInfoMode"], mode);
            let raw = serde_json::to_string(&saved)?;
            assert_eq!(EnhancementConfig::parse_persisted(Some(&raw))?, saved);
        }
        assert_eq!(
            EnhancementConfig::parse_persisted(None)?,
            EnhancementConfig::default()
        );
        for raw in ["invalid", "[]", "", r#"{"EnableEpisodeCatchUp":"yes"}"#] {
            assert!(EnhancementConfig::parse_persisted(Some(raw)).is_err());
        }
        Ok(())
    }
}
