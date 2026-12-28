//! CloudDrive2 Emby-compatible `/CloudDrive/*` routes and Linlang admin
//! configuration/diagnostic endpoints.

use crate::error::ApiResult;
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Extension, RawQuery, State},
    routing::{get, post},
};
use emby_dto::admin::{CloudDriveConfigView, CloudDriveTestResult, UpdateCloudDriveConfigPayload};
use serde_json::Value;

use crate::access::require_admin;
use crate::middleware::auth::AuthenticatedUser;
use emby_app::clouddrive::admin::CloudDriveAdmin;
pub fn router() -> Router<CloudDriveAdmin> {
    Router::new()
        // 8 official Emby-compatible CloudDrive2 plugin endpoints ([Authenticated])
        .route("/CloudDrive/Info", get(get_info))
        .route("/CloudDrive/PathMappings", get(get_path_mappings))
        .route("/CloudDrive/Clouds", get(get_clouds))
        .route("/CloudDrive/Resolve", get(resolve_path))
        .route("/CloudDrive/Status", get(get_status))
        .route("/CloudDrive/PrefetchStatus", get(get_prefetch_status))
        .route(
            "/CloudDrive/NotifyFolderChanged",
            post(notify_folder_changed),
        )
        .route("/CloudDrive/PlaybackDirect", post(playback_direct))
        // Linlang administrator configuration & connection test endpoints
        .route(
            "/Linlang/CloudDrive/Config",
            get(get_config).post(post_config),
        )
        .route("/Linlang/CloudDrive/Test", post(test_connection))
}

/// Case-insensitive Emby query parameter extractor supporting form `+` decoding,
/// duplicate keys (`?Path=/a&path=/a`), and ServiceStack-style comma-doubled paths.
pub(crate) fn extract_query_param(raw_query: Option<&str>, key: &str) -> Option<String> {
    let joined = crate::query::parse_emby_string_query_parameter(raw_query, key)?;
    let normalized = dedup_comma_doubled(&joined);
    (!normalized.is_empty()).then(|| normalized.to_string())
}

fn dedup_comma_doubled(value: &str) -> &str {
    let trimmed = value.trim();
    if trimmed.len() >= 3 && trimmed.len() % 2 == 1 {
        let mid = trimmed.len() / 2;
        if trimmed.as_bytes()[mid] == b',' && trimmed[..mid] == trimmed[mid + 1..] {
            return &trimmed[..mid];
        }
    }
    trimmed
}

pub(crate) fn parse_bool_flag(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" => Some(false),
        _ => None,
    }
}

fn parse_optional_json(body: &Bytes) -> Option<Value> {
    if body.is_empty() {
        return None;
    }
    serde_json::from_slice::<Value>(body).ok()
}

fn json_string_ci(value: &Value, key: &str) -> Option<String> {
    value.as_object()?.iter().find_map(|(k, v)| {
        k.eq_ignore_ascii_case(key)
            .then(|| v.as_str().map(str::to_string))
            .flatten()
    })
}

fn json_bool_ci(value: &Value, key: &str) -> Option<bool> {
    value.as_object()?.iter().find_map(|(k, v)| {
        if !k.eq_ignore_ascii_case(key) {
            return None;
        }
        v.as_bool().or_else(|| v.as_str().and_then(parse_bool_flag))
    })
}

async fn get_info(
    State(state): State<CloudDriveAdmin>,
    Extension(_auth): Extension<AuthenticatedUser>,
) -> Json<impl serde::Serialize> {
    Json(state.info().await)
}

async fn get_path_mappings(
    State(state): State<CloudDriveAdmin>,
    Extension(_auth): Extension<AuthenticatedUser>,
) -> Json<impl serde::Serialize> {
    Json(state.mappings().await)
}

async fn get_clouds(
    State(state): State<CloudDriveAdmin>,
    Extension(_auth): Extension<AuthenticatedUser>,
) -> Json<impl serde::Serialize> {
    Json(state.accounts().await)
}

async fn resolve_path(
    State(state): State<CloudDriveAdmin>,
    Extension(_auth): Extension<AuthenticatedUser>,
    RawQuery(raw_query): RawQuery,
) -> Json<impl serde::Serialize> {
    let path = extract_query_param(raw_query.as_deref(), "path").unwrap_or_default();
    Json(state.resolve(&path).await)
}

async fn get_status(
    State(state): State<CloudDriveAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> Json<impl serde::Serialize> {
    Json(state.monitor(auth.is_admin))
}

async fn get_prefetch_status(
    State(state): State<CloudDriveAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> Json<impl serde::Serialize> {
    Json(state.prefetch(auth.is_admin))
}

async fn notify_folder_changed(
    State(state): State<CloudDriveAdmin>,
    Extension(_auth): Extension<AuthenticatedUser>,
    RawQuery(raw_query): RawQuery,
    body: Bytes,
) -> Json<impl serde::Serialize> {
    let json_body = parse_optional_json(&body);
    let path = extract_query_param(raw_query.as_deref(), "path")
        .or_else(|| json_body.as_ref().and_then(|v| json_string_ci(v, "path")))
        .unwrap_or_default();
    Json(state.notify(&path).await)
}

async fn playback_direct(
    State(state): State<CloudDriveAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    RawQuery(raw_query): RawQuery,
    body: Bytes,
) -> Json<impl serde::Serialize> {
    let json_body = parse_optional_json(&body);
    let path = extract_query_param(raw_query.as_deref(), "path")
        .or_else(|| json_body.as_ref().and_then(|v| json_string_ci(v, "path")))
        .unwrap_or_default();
    let direct = extract_query_param(raw_query.as_deref(), "direct")
        .as_deref()
        .and_then(parse_bool_flag)
        .or_else(|| json_body.as_ref().and_then(|v| json_bool_ci(v, "direct")))
        .unwrap_or(true);
    Json(state.direct(&auth.session_id, &path, direct).await)
}

async fn get_config(
    State(state): State<CloudDriveAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<CloudDriveConfigView>> {
    require_admin(&auth)?;
    Ok(Json(state.config(None).await?))
}

async fn post_config(
    State(state): State<CloudDriveAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(patch): Json<UpdateCloudDriveConfigPayload>,
) -> ApiResult<Json<CloudDriveConfigView>> {
    require_admin(&auth)?;
    Ok(Json(state.config(Some(patch)).await?))
}

async fn test_connection(
    State(state): State<CloudDriveAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    body: Bytes,
) -> ApiResult<Json<CloudDriveTestResult>> {
    require_admin(&auth)?;
    Ok(Json(state.test(&body).await?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::middleware::path_normalizer::canonicalize_emby_path;
    #[test]
    fn extract_query_param_handles_case_duplicates_and_comma_doubling() {
        assert_eq!(
            extract_query_param(Some("Path=%2Fmedia%2Fa.mkv&path=%2Fmedia%2Fa.mkv"), "path"),
            Some("/media/a.mkv".into())
        );
        assert_eq!(
            extract_query_param(Some("path=%2Fmedia%2Fa.mkv,%2Fmedia%2Fa.mkv"), "path"),
            Some("/media/a.mkv".into())
        );
        assert_eq!(
            extract_query_param(Some("Path=%2Fmedia%2FMovie%2C%202024.mkv"), "path"),
            Some("/media/Movie, 2024.mkv".into())
        );
        // Form query encoding: `+` decodes to space while `%2B` preserves literal `+`.
        assert_eq!(
            extract_query_param(Some("path=%2Fmedia%2FThe+Matrix+10%2B.mkv"), "path"),
            Some("/media/The Matrix 10+.mkv".into())
        );
        assert_eq!(
            extract_query_param(Some("direct=false"), "direct"),
            Some("false".into())
        );
        assert_eq!(parse_bool_flag("false"), Some(false));
        assert_eq!(parse_bool_flag("1"), Some(true));
    }

    #[test]
    fn path_normalizer_canonicalizes_clouddrive_routes() {
        assert_eq!(
            canonicalize_emby_path("/clouddrive/info"),
            "/CloudDrive/Info"
        );
        assert_eq!(
            canonicalize_emby_path("/emby/clouddrive/resolve/"),
            "/emby/CloudDrive/Resolve"
        );
        assert_eq!(
            canonicalize_emby_path("/mediabrowser/CloudDrive/NotifyFolderChanged"),
            "/emby/CloudDrive/NotifyFolderChanged"
        );
    }
}
