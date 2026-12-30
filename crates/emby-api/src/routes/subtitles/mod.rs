//! SubtitleService route handlers.

mod attachments;
mod management;
mod provider;

use attachments::*;
use management::*;
use provider::*;

use crate::error::{ApiError, ApiResult};
use crate::subtitles::{
    SubtitleRequest, match_media_source, serve_resolved_subtitle, subtitle_io_error_response,
};
use axum::{
    Json, Router,
    body::Body,
    extract::{Extension, Path, Query, State},
    http::{Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use emby_app::runtime::non_empty_config_value;
use emby_app::subtitles::{
    ManagedSubtitle, SubtitleState, delete_subtitle_stream, resolve_attachment,
    sanitize_attachment_filename, save_managed_subtitle,
};
use emby_core::timing::{HlsClock, SubtitleWindow};
use serde::Deserialize;
use serde_json::{Value, json};

use uuid::Uuid;

use crate::access::{require_admin, require_item_media_source_access};

use crate::middleware::auth::AuthenticatedUser;
use emby_app::opensubtitles::{OpenSubtitlesClient, OpenSubtitlesConfig, OpenSubtitlesSearch};
use emby_app::resource_ids::parse_media_id;

pub fn router() -> Router<SubtitleState> {
    // build.rs scans literal .route(...) paths to canonicalize case before Axum
    // dispatch. Keep both full templates visible and bind their methods once.
    macro_rules! subtitle_aliases {
        ($($methods:expr => .route($videos:literal).route($items:literal)),+ $(,)?) => {{
            let mut router = Router::new();
            for prefix in ["/Videos", "/Items"] {
                $(
                    let path = if prefix == "/Videos" { $videos } else { $items };
                    router = router.route(path, $methods);
                )+
            }
            router
        }};
    }

    let router = subtitle_aliases! {
        get(get_subtitle_stream).head(get_subtitle_stream) =>
            .route("/Videos/{id}/{media_source_id}/Subtitles/{index}/Stream.{format}")
            .route("/Items/{id}/{media_source_id}/Subtitles/{index}/Stream.{format}"),
        get(get_subtitle_stream_with_offset).head(get_subtitle_stream_with_offset) =>
            .route("/Videos/{id}/{media_source_id}/Subtitles/{index}/{start_ticks}/Stream.{format}")
            .route("/Items/{id}/{media_source_id}/Subtitles/{index}/{start_ticks}/Stream.{format}"),
        post(upload_subtitle) =>
            .route("/Videos/{id}/Subtitles")
            .route("/Items/{id}/Subtitles"),
        delete(delete_subtitle) =>
            .route("/Videos/{id}/MediaSources/{media_source_id}/Subtitles/{index}")
            .route("/Items/{id}/MediaSources/{media_source_id}/Subtitles/{index}"),
        delete(delete_subtitle_by_index) =>
            .route("/Videos/{id}/Subtitles/{index}")
            .route("/Items/{id}/Subtitles/{index}"),
        post(delete_subtitle_by_index) =>
            .route("/Videos/{id}/Subtitles/{index}/Delete")
            .route("/Items/{id}/Subtitles/{index}/Delete"),
    };
    router
        .route(
            "/Videos/{id}/{media_source_id}/Attachments/{index}/Stream",
            get(get_attachment_stream),
        )
        .route(
            "/Items/{id}/RemoteSearch/Subtitles/{subtitle_id}",
            get(search_remote_subtitles).post(download_remote_subtitle),
        )
        .route(
            "/Providers/Subtitles/Subtitles/{subtitle_id}",
            get(download_provider_subtitle),
        )
}

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct SubtitleStreamQuery {
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    start_position_ticks: Option<i64>,
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    start_time_ticks: Option<i64>,
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    end_position_ticks: Option<i64>,
    copy_timestamps: Option<bool>,
    add_vtt_time_map: Option<bool>,
    #[serde(
        alias = "vttTimestampMap",
        alias = "vtttimestampmap",
        deserialize_with = "crate::query::empty_i64_as_none"
    )]
    vtt_timestamp_map: Option<i64>,
}

impl SubtitleStreamQuery {
    fn window(&self, path_start_ticks: Option<i64>) -> SubtitleWindow {
        let start_ticks = self
            .start_position_ticks
            .or(self.start_time_ticks)
            .or(path_start_ticks);
        let vtt_time_map_mpegts = self.add_vtt_time_map.unwrap_or(false).then(|| {
            let start_secs = start_ticks
                .filter(|&ticks| ticks > 0)
                .map(|ticks| ticks as f64 / 10_000_000.0);
            HlsClock::new(start_secs, self.vtt_timestamp_map)
                .mpegts
                .max(0) as u64
        });
        SubtitleWindow {
            start_ticks,
            end_ticks: self.end_position_ticks,
            copy_timestamps: self.copy_timestamps.unwrap_or(false),
            vtt_time_map_mpegts,
        }
    }
}

async fn get_subtitle_stream(
    method: Method,
    State(state): State<crate::state::SubtitleState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, media_source_id, index, format)): Path<(String, String, i32, String)>,
    Query(q): Query<SubtitleStreamQuery>,
) -> Response {
    serve_subtitle(
        &state,
        &auth,
        &id,
        &media_source_id,
        index,
        &format,
        q.window(None),
        method != Method::HEAD,
    )
    .await
}

async fn get_subtitle_stream_with_offset(
    method: Method,
    State(state): State<crate::state::SubtitleState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, media_source_id, index, start_ticks, format)): Path<(
        String,
        String,
        i32,
        i64,
        String,
    )>,
    Query(q): Query<SubtitleStreamQuery>,
) -> Response {
    serve_subtitle(
        &state,
        &auth,
        &id,
        &media_source_id,
        index,
        &format,
        q.window(Some(start_ticks)),
        method != Method::HEAD,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn serve_subtitle(
    state: &crate::state::SubtitleState,
    auth: &AuthenticatedUser,
    id: &str,
    media_source_id: &str,
    index: i32,
    format: &str,
    window: SubtitleWindow,
    include_body: bool,
) -> Response {
    let Some(item_id) = parse_media_id(id) else {
        return (StatusCode::BAD_REQUEST, "Invalid item ID").into_response();
    };

    let row = match subtitle_source(state, auth, item_id, media_source_id).await {
        Ok(row) => row,
        Err(response) => return *response,
    };
    let Some(source) = match_media_source(&row.media_sources, row.id, media_source_id) else {
        return empty_subtitle_response(format);
    };

    let request = SubtitleRequest::Direct {
        format: format.to_owned(),
        window,
    };
    serve_resolved_subtitle(state, &row, source, index, request, include_body).await
}

async fn subtitle_source(
    state: &SubtitleState,
    auth: &AuthenticatedUser,
    item_id: i64,
    media_source_id: &str,
) -> Result<emby_app::delivery::DeliverySource, Box<Response>> {
    let access = state.catalog_access();
    let (row, permissions) = crate::access::require_media_source_with_permissions(
        access,
        auth.user_id,
        item_id,
        Some(media_source_id),
        crate::access::MediaSourceProjection::Tracks,
    )
    .await
    .map_err(|e| ApiError::from(emby_app::AppError::from(e)).into_response())?;
    if let Some(response) = crate::access::media_playback_denial(access, auth, &permissions).await {
        return Err(Box::new(response));
    }
    Ok(row.into())
}

/// Boolean form for callers that only validate a source identifier.
pub fn media_source_id_matches(media_sources: &Value, item_id: i64, requested_id: &str) -> bool {
    match_media_source(media_sources, item_id, requested_id).is_some()
}

fn empty_subtitle_response(format: &str) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, SubtitleRequest::mime(format))
        .header(header::CONTENT_LENGTH, "0")
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

#[cfg(test)]
mod media_source_tests {
    use super::media_source_id_matches;
    use serde_json::json;

    #[test]
    fn subtitle_streams_accept_primary_and_persisted_alternate_sources() {
        let sources = json!([
            { "Id": "legacy-primary" },
            { "Id": "alternate-source" }
        ]);
        assert!(media_source_id_matches(&sources, 42, "mediasource_42"));
        assert!(media_source_id_matches(&sources, 42, "alternate-source"));
        assert!(!media_source_id_matches(&sources, 42, "missing-source"));
    }
}

#[cfg(test)]
mod tests;
