//! Emby-compatible Playback Reporting (`/user_usage_stats/*`) and Linlang
//! admin statistics (`/Linlang/PlaybackStats/*`) REST routes.
//!
//! All routes require administrator privileges (`auth.is_admin`). Standard
//! `/user_usage_stats/*` routes intentionally accept administrator API keys so
//! third-party dashboards (Homepage, monitoring widgets, etc.) work out of the
//! box. All route paths are registered as full static string literals so
//! `build.rs` / `NormalizeEmbyPath` automatically handles `/emby` prefix and
//! case-insensitive matching.

use crate::{
    ApiResult,
    access::{AdminUser, require_admin_layer},
};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    middleware::from_fn,
    response::IntoResponse,
    routing::{delete, get, post},
};
use emby_app::playback_reporting::reports::{
    self, EmbyDayItemsQuery, EmbyFilteredWindowQuery, EmbyPlayActivityQuery, EmbyUserPlaylistQuery,
    Reports,
};
use emby_dto::admin::{
    PlaybackHistoryPage, PlaybackHistoryQuery, PlaybackStatsCleanupRequest,
    PlaybackStatsCleanupResult, PlaybackStatsSettings, PlaybackStatsSummary,
    PlaybackStatsSummaryQuery, UpdatePlaybackStatsSettingsPayload,
};
pub fn router() -> Router<Reports> {
    Router::new()
        // ── Standard Emby PlaybackReporting REST endpoints ──────────
        .route("/user_usage_stats/PlayActivity", get(emby_play_activity))
        .route("/user_usage_stats/HourlyReport", get(emby_hourly_report))
        .route(
            "/user_usage_stats/{breakdown_type}/BreakdownReport",
            get(emby_breakdown_report),
        )
        .route("/user_usage_stats/MoviesReport", get(emby_movies_report))
        .route("/user_usage_stats/TvShowsReport", get(emby_tv_shows_report))
        .route("/user_usage_stats/user_activity", get(emby_user_activity))
        .route("/user_usage_stats/UserPlaylist", get(emby_user_playlist))
        .route(
            "/user_usage_stats/{user_id}/{date}/GetItems",
            get(emby_user_day_items),
        )
        .route("/user_usage_stats/user_list", get(emby_user_list))
        .route(
            "/user_usage_stats/user_manage/{action}/{id}",
            get(emby_user_manage),
        )
        .route(
            "/user_usage_stats/type_filter_list",
            get(emby_type_filter_list),
        )
        .route("/user_usage_stats/session_list", get(emby_session_list))
        // ── Linlang Admin UI Playback Statistics endpoints ──────────
        .route("/Linlang/PlaybackStats/Summary", get(admin_summary))
        .route("/Linlang/PlaybackStats/History", get(admin_history))
        .route(
            "/Linlang/PlaybackStats/History/{id}",
            delete(admin_delete_history_item),
        )
        .route(
            "/Linlang/PlaybackStats/Settings",
            get(admin_get_settings).post(admin_update_settings),
        )
        .route("/Linlang/PlaybackStats/Cleanup", post(admin_cleanup))
        .route_layer(from_fn(require_admin_layer))
}

async fn emby_play_activity(
    State(state): State<Reports>,
    _admin: AdminUser,
    Query(q): Query<EmbyPlayActivityQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(reports::emby_play_activity(&state, q).await?))
}
async fn emby_hourly_report(
    State(state): State<Reports>,
    _admin: AdminUser,
    Query(q): Query<EmbyFilteredWindowQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(reports::emby_hourly_report(&state, q).await?))
}
async fn emby_breakdown_report(
    State(state): State<Reports>,
    _admin: AdminUser,
    Path(breakdown_type): Path<String>,
    Query(q): Query<EmbyFilteredWindowQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        reports::emby_breakdown_report(&state, breakdown_type, q).await?,
    ))
}
async fn emby_movies_report(
    State(state): State<Reports>,
    _admin: AdminUser,
    Query(q): Query<EmbyFilteredWindowQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(reports::emby_top_media_report(&state, q, true).await?))
}
async fn emby_tv_shows_report(
    State(state): State<Reports>,
    _admin: AdminUser,
    Query(q): Query<EmbyFilteredWindowQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        reports::emby_top_media_report(&state, q, false).await?,
    ))
}
async fn emby_user_activity(
    State(state): State<Reports>,
    _admin: AdminUser,
    Query(q): Query<EmbyFilteredWindowQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(reports::emby_user_activity(&state, q).await?))
}
async fn emby_user_playlist(
    State(state): State<Reports>,
    _admin: AdminUser,
    Query(q): Query<EmbyUserPlaylistQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(reports::emby_user_playlist(&state, q).await?))
}
async fn emby_user_day_items(
    State(state): State<Reports>,
    _admin: AdminUser,
    Path((user_id_raw, date_str)): Path<(String, String)>,
    Query(q): Query<EmbyDayItemsQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        reports::emby_user_day_items(&state, (user_id_raw, date_str), q).await?,
    ))
}
async fn emby_user_list(
    State(state): State<Reports>,
    _admin: AdminUser,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(reports::emby_user_list(&state).await?))
}
async fn emby_user_manage(
    State(state): State<Reports>,
    _admin: AdminUser,
    Path((action, id)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(reports::emby_user_manage(&state, (action, id)).await?))
}
async fn emby_type_filter_list(
    State(state): State<Reports>,
    _admin: AdminUser,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(reports::emby_type_filter_list(&state).await?))
}
async fn emby_session_list(
    State(state): State<Reports>,
    _admin: AdminUser,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(reports::emby_session_list(&state).await?))
}
async fn admin_summary(
    State(state): State<Reports>,
    _admin: AdminUser,
    Query(q): Query<PlaybackStatsSummaryQuery>,
) -> ApiResult<Json<PlaybackStatsSummary>> {
    Ok(Json(reports::admin_summary(&state, q).await?))
}
async fn admin_history(
    State(state): State<Reports>,
    _admin: AdminUser,
    Query(q): Query<PlaybackHistoryQuery>,
) -> ApiResult<Json<PlaybackHistoryPage>> {
    Ok(Json(reports::admin_history(&state, q).await?))
}
async fn admin_delete_history_item(
    State(state): State<Reports>,
    _admin: AdminUser,
    Path(id): Path<i64>,
) -> ApiResult<impl IntoResponse> {
    reports::admin_delete_history_item(&state, id).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn admin_get_settings(
    State(state): State<Reports>,
    _admin: AdminUser,
) -> ApiResult<Json<PlaybackStatsSettings>> {
    Ok(Json(reports::admin_get_settings(&state).await?))
}
async fn admin_update_settings(
    State(state): State<Reports>,
    _admin: AdminUser,
    Json(body): Json<UpdatePlaybackStatsSettingsPayload>,
) -> ApiResult<Json<PlaybackStatsSettings>> {
    Ok(Json(reports::admin_update_settings(&state, body).await?))
}
async fn admin_cleanup(
    State(state): State<Reports>,
    _admin: AdminUser,
    Json(body): Json<PlaybackStatsCleanupRequest>,
) -> ApiResult<Json<PlaybackStatsCleanupResult>> {
    Ok(Json(reports::admin_cleanup(&state, body).await?))
}
