//! CloudDrive2 Emby-compatible `/CloudDrive/*` routes and Linlang admin
//! configuration/diagnostic endpoints.

use crate::error::{ApiError, ApiResult};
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
use emby_app::clouddrive::admin::{CloudDriveAdmin, NotifyFolderOutcome};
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

fn command_body(body: &Bytes) -> ApiResult<Value> {
    if body.is_empty() {
        return Ok(Value::Null);
    }
    match serde_json::from_slice(body) {
        Ok(object @ Value::Object(_)) => Ok(object),
        _ => Err(ApiError::ValidationError("Expected a JSON object".into())),
    }
}

fn field<'a>(body: &'a Value, key: &str) -> Option<&'a Value> {
    body.as_object()?
        .iter()
        .find_map(|(name, value)| name.eq_ignore_ascii_case(key).then_some(value))
}

fn command_path(raw_query: Option<&str>, body: &Value) -> String {
    extract_query_param(raw_query, "path")
        .or_else(|| field(body, "path")?.as_str().map(str::to_owned))
        .unwrap_or_default()
}

fn direct_flag(raw_query: Option<&str>, body: &Value) -> ApiResult<bool> {
    let invalid = || ApiError::ValidationError("Invalid Direct flag".into());
    if let Some(flag) = extract_query_param(raw_query, "direct") {
        return parse_bool_flag(&flag).ok_or_else(invalid);
    }
    let Some(flag) = field(body, "direct") else {
        return Ok(true);
    };
    flag.as_bool()
        .or_else(|| flag.as_str().and_then(parse_bool_flag))
        .ok_or_else(invalid)
}

async fn get_info(
    State(state): State<CloudDriveAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<impl serde::Serialize>> {
    Ok(Json(state.info_for(&auth).await?))
}

async fn get_path_mappings(
    State(state): State<CloudDriveAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<impl serde::Serialize>> {
    Ok(Json(state.mappings_for(&auth).await?))
}

async fn get_clouds(
    State(state): State<CloudDriveAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<impl serde::Serialize>> {
    Ok(Json(state.accounts_for(&auth).await?))
}

async fn resolve_path(
    State(state): State<CloudDriveAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    RawQuery(raw_query): RawQuery,
) -> ApiResult<Json<impl serde::Serialize>> {
    let path = extract_query_param(raw_query.as_deref(), "path").unwrap_or_default();
    Ok(Json(state.resolve_for(&auth, &path).await?))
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
    Extension(auth): Extension<AuthenticatedUser>,
    RawQuery(raw_query): RawQuery,
    body: Bytes,
) -> ApiResult<Json<impl serde::Serialize>> {
    let path = command_path(raw_query.as_deref(), &command_body(&body)?);
    match state.notify_for(&auth, &path).await? {
        NotifyFolderOutcome::Completed(result) => Ok(Json(result)),
        NotifyFolderOutcome::RateLimited { retry_after_secs } => Err(ApiError::TooManyRequests {
            message: format!(
                "Folder refresh is rate limited. Please try again in {retry_after_secs} seconds."
            ),
            retry_after_secs,
        }),
    }
}

async fn playback_direct(
    State(state): State<CloudDriveAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    RawQuery(raw_query): RawQuery,
    body: Bytes,
) -> ApiResult<Json<impl serde::Serialize>> {
    let body = command_body(&body)?;
    let path = command_path(raw_query.as_deref(), &body);
    let direct = direct_flag(raw_query.as_deref(), &body)?;
    Ok(Json(state.direct(&auth.session_id, &path, direct)))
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
    fn direct_defaults_only_when_omitted() -> ApiResult<()> {
        assert!(direct_flag(None, &Value::Null)?);
        assert!(!direct_flag(None, &serde_json::json!({"Direct":false}))?);
        assert!(!direct_flag(Some("DIRECT=0"), &Value::Null)?);
        assert!(direct_flag(Some("Direct=maybe"), &Value::Null).is_err());
        assert!(direct_flag(None, &serde_json::json!({"Direct":"invalid"})).is_err());
        assert!(command_body(&Bytes::from_static(b"{")).is_err());
        Ok(())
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
