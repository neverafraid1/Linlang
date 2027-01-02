//! DynamicHlsService + VideoService + AudioService route handlers.

mod active_encodings;
mod bif;
mod hls_manifest;
mod hls_playlist;
mod hls_segment;
mod hls_subtitles;
mod params;
mod policy;
mod progressive;
mod resolve;

use active_encodings::*;
use bif::*;
use hls_manifest::*;
use hls_playlist::*;
use hls_segment::*;
use hls_subtitles::*;
use params::*;
use policy::*;
pub(crate) use progressive::*;
use resolve::*;

use std::net::SocketAddr;

use crate::error::{ApiError, ApiResult};
use axum::{
    Router,
    body::Body,
    extract::{ConnectInfo, Extension, OriginalUri, Path, Query, RawQuery, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use emby_app::streaming::{
    BitrateBudget, HlsFallbackTarget, PlaybackOutput, PlaybackPlan, ReusedPlaylist, StreamQuery,
    StreamState, StreamTarget, StreamTiming, TranscodeParams, apply_remote_bitrate_budget,
    bitrate_kbps, build_transcode_params, plan_stream_query_bitrates, resolve_allowed_audio_codec,
    resolve_allowed_progressive_container, resolve_allowed_video_codec, source_bitrate_bps,
    validate_and_normalize_stream_query, validate_source_stream_indices,
    validate_transcode_source_path, write_capped_query_bitrates,
};
use emby_core::timing::HlsClock;

use emby_playback::direct_link::DirectLinkRequestType;
use serde::Deserialize;
use serde_json::Value;
use tokio_util::io::ReaderStream;

use crate::access::{
    MediaPermissions, MediaSourceProjection, media_playback_denial,
    require_media_source_with_permissions,
};
use crate::delivery::{DirectLinkRequest, playback_response, try_direct_link_redirect};
use crate::media_io::container_to_mime;
use crate::middleware::auth::AuthenticatedUser;
use crate::range::RangePlan;
use emby_app::resource_ids::{is_well_formed_media_id, parse_media_id};
impl axum::extract::FromRef<StreamingRoutes> for StreamState {
    fn from_ref(s: &StreamingRoutes) -> Self {
        s.streams.clone()
    }
}
impl axum::extract::FromRef<StreamingRoutes> for emby_app::streaming::HlsSegments {
    fn from_ref(s: &StreamingRoutes) -> Self {
        s.segments.clone()
    }
}
impl axum::extract::FromRef<StreamingRoutes> for crate::state::SubtitleState {
    fn from_ref(s: &StreamingRoutes) -> Self {
        s.subtitles.clone()
    }
}
impl axum::extract::FromRef<StreamingRoutes> for emby_app::bif::PreviewAssets {
    fn from_ref(s: &StreamingRoutes) -> Self {
        s.previews.clone()
    }
}
#[derive(Clone)]
pub(crate) struct StreamingRoutes {
    pub streams: StreamState,
    pub segments: emby_app::streaming::HlsSegments,
    pub subtitles: crate::state::SubtitleState,
    pub previews: emby_app::bif::PreviewAssets,
}
use crate::subtitles::{self, SubtitleRequest};

fn query_token(auth: &AuthenticatedUser) -> String {
    urlencoding::encode(&auth.token).into_owned()
}

pub(crate) fn router() -> Router<StreamingRoutes> {
    Router::new()
        // Video streams (pre-routing NormalizeEmbyPath canonicalizes casing)
        .route("/Videos/{id}/stream", get(video_stream).head(video_stream))
        .route(
            "/Videos/{id}/stream.{container}",
            get(stream_container).head(stream_container),
        )
        .route(
            "/Videos/{id}/{stream_file_name}",
            get(video_stream_file).head(video_stream_file),
        )
        .route("/Videos/{id}/master.m3u8", get(hls_master).head(hls_master))
        .route(
            "/Videos/{id}/main.m3u8",
            get(hls_media_playlist).head(hls_media_playlist),
        )
        .route(
            "/Videos/{id}/live.m3u8",
            get(hls_media_playlist).head(hls_media_playlist),
        )
        .route("/Videos/{id}/subtitles.m3u8", get(hls_subtitles_playlist))
        .route(
            "/Videos/{id}/live_subtitles.m3u8",
            get(hls_subtitles_playlist),
        )
        .route("/Videos/{id}/index.bif", get(video_index_bif))
        .route(
            "/Videos/{id}/{segment_id}/stream.ts",
            get(|m, s, a, p, q| fixed_hls_segment(m, s, a, p, q, ".ts", "video/mp2t")),
        )
        .route(
            "/Videos/{id}/{segment_id}/stream.aac",
            get(|m, s, a, p, q| fixed_hls_segment(m, s, a, p, q, ".aac", "audio/aac")),
        )
        .route(
            "/Videos/{id}/hls1/{playlist_id}/{*segment_file}",
            get(hls_segment_dynamic).head(hls_segment_dynamic),
        )
        .route(
            "/Videos/{id}/hls/{playlist_id}/{*segment_file}",
            get(hls_segment_dynamic).head(hls_segment_dynamic),
        )
        // Audio streams
        .route("/Audio/{id}/stream", get(audio_stream).head(audio_stream))
        .route(
            "/Audio/{id}/stream.{container}",
            get(stream_container).head(stream_container),
        )
        // Active encodings
        .route(
            "/Videos/ActiveEncodings/Delete",
            post(cancel_active_encodings_handler),
        )
        .route(
            "/Videos/ActiveEncodings",
            get(list_active_encodings)
                .head(list_active_encodings)
                .delete(cancel_active_encodings_handler),
        )
}

#[cfg(test)]
mod tests;
