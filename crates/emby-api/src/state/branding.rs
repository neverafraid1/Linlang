//! Cached presentation settings for the public branding endpoints.
use crate::{ApiResult, state::ApiState};
use std::{
    collections::HashMap,
    sync::{OnceLock, RwLock as StdRwLock},
    time::{Duration, Instant},
};
const BRANDING_CACHE_TTL: Duration = Duration::from_secs(60);
const BRANDING_CACHE_MAX_SERVERS: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
struct CachedBranding {
    global_epoch: u64,
    catalog_epoch: u64,
    expires_at: Instant,
    login_disclaimer: String,
    custom_css: String,
}

fn branding_cache() -> &'static StdRwLock<HashMap<String, CachedBranding>> {
    static CACHE: OnceLock<StdRwLock<HashMap<String, CachedBranding>>> = OnceLock::new();
    CACHE.get_or_init(|| StdRwLock::new(HashMap::new()))
}

pub(crate) fn invalidate_branding_cache(state: &ApiState) {
    branding_cache()
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&state.config.server_id);
}

fn cached_branding_snapshot(state: &ApiState, now: Instant) -> Option<(String, String)> {
    let global_epoch = state.authorization.global_cache_epoch();
    let catalog_epoch = state.media_cache.catalog_media_cache_epoch();
    let guard = branding_cache()
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let entry = guard.get(&state.config.server_id)?;
    (entry.global_epoch == global_epoch
        && entry.catalog_epoch == catalog_epoch
        && entry.expires_at > now)
        .then(|| (entry.login_disclaimer.clone(), entry.custom_css.clone()))
}

fn store_branding_snapshot(
    state: &ApiState,
    global_epoch: u64,
    catalog_epoch: u64,
    login_disclaimer: String,
    custom_css: String,
    now: Instant,
) {
    if state.authorization.global_cache_epoch() != global_epoch
        || state.media_cache.catalog_media_cache_epoch() != catalog_epoch
    {
        return;
    }
    let mut guard = branding_cache()
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !guard.contains_key(&state.config.server_id) && guard.len() >= BRANDING_CACHE_MAX_SERVERS {
        guard.retain(|_, entry| entry.expires_at > now);
        if guard.len() >= BRANDING_CACHE_MAX_SERVERS {
            guard.clear();
        }
    }
    guard.insert(
        state.config.server_id.clone(),
        CachedBranding {
            global_epoch,
            catalog_epoch,
            expires_at: now + BRANDING_CACHE_TTL,
            login_disclaimer,
            custom_css,
        },
    );
}

pub(crate) async fn load_branding_settings(state: &ApiState) -> ApiResult<(String, String)> {
    let now = Instant::now();
    if let Some(hit) = cached_branding_snapshot(state, now) {
        return Ok(hit);
    }
    let global_epoch = state.authorization.global_cache_epoch();
    let catalog_epoch = state.media_cache.catalog_media_cache_epoch();
    let disclaimer = emby_db::repo::settings::get(&state.db, "login_disclaimer")
        .await?
        .unwrap_or_default();
    let css = emby_db::repo::settings::get(&state.db, "custom_css")
        .await?
        .unwrap_or_default();
    store_branding_snapshot(
        state,
        global_epoch,
        catalog_epoch,
        disclaimer.clone(),
        css.clone(),
        Instant::now(),
    );
    Ok((disclaimer, css))
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn branding_cache_hits_and_invalidates_on_config_update_or_epoch_change() {
        use super::{cached_branding_snapshot, invalidate_branding_cache, store_branding_snapshot};
        use crate::state::ApiState;
        use emby_app::runtime::AppState;
        use emby_core::config::AppConfig;
        use emby_media::transcode::TranscodeManager;
        use std::{
            sync::Arc,
            time::{Duration, Instant},
        };
        use uuid::Uuid;

        let config = AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            redis_url: None,
            redis_key_prefix: "test".into(),
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: "ffmpeg".into(),
            ffprobe_path: "ffprobe".into(),
            transcode_dir: std::env::temp_dir(),
            cache_dir: std::env::temp_dir(),
            config_dir: std::env::temp_dir(),
            data_dir: std::env::temp_dir(),
            server_id: format!("branding-cache-{}", Uuid::new_v4().simple()),
            web_dir: None,
        };
        let pool = emby_db::PgPool::connect_lazy(&config.database_url).unwrap();
        pool.close().await;
        let transcode =
            TranscodeManager::new(config.ffmpeg_path.clone(), config.transcode_dir.clone());
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let (app, _, _) = AppState::new(pool, config, tx, None);
        let state = ApiState::new(app, Arc::new(transcode));

        let now = Instant::now();
        store_branding_snapshot(
            &state,
            state.authorization.global_cache_epoch(),
            state.media_cache.catalog_media_cache_epoch(),
            "Disclaimer".into(),
            "body { color: cyan; }".into(),
            now,
        );
        assert_eq!(
            cached_branding_snapshot(&state, now + Duration::from_secs(5)),
            Some(("Disclaimer".into(), "body { color: cyan; }".into()))
        );

        // Explicit admin config invalidation evicts immediately.
        invalidate_branding_cache(&state);
        assert_eq!(cached_branding_snapshot(&state, now), None);

        // Re-populate and verify catalog/global epoch advancement invalidates automatically.
        store_branding_snapshot(
            &state,
            state.authorization.global_cache_epoch(),
            state.media_cache.catalog_media_cache_epoch(),
            "Disclaimer 2".into(),
            "body {}".into(),
            now,
        );
        state.media_cache.invalidate_media_read_cache().await;
        assert_eq!(cached_branding_snapshot(&state, now), None);
    }
}
