//! FfmpegOptionsService + CodecParameterService + ToneMapOptionsService + EncodingInfoService route handlers.

mod codec_parameters;
mod editor;
mod ffmpeg_options;
mod inventory;
mod subtitle_options;
mod tone_mapping;

use codec_parameters::*;
use editor::*;
use ffmpeg_options::*;
use inventory::*;
use subtitle_options::*;
use tone_mapping::*;

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Extension, Query, State},
    http::StatusCode,
    middleware::from_fn,
    response::IntoResponse,
    routing::get,
};

use emby_playback::encoder::{
    CodecParameterDefinition, MAX_CRF, MAX_ENCODER_THREADS, MIN_CRF, codec_parameter_definition,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::access::{AdminUser, require_admin, require_admin_layer};
use crate::middleware::auth::AuthenticatedUser;
use emby_app::encoder::{EncoderService, editor_object};
use std::sync::Arc;
type CodecState = Arc<EncoderService>;
pub fn router() -> Router<CodecState> {
    let admin = Router::new()
        .route(
            "/Encoding/FfmpegOptions",
            get(get_ffmpeg_options).post(update_ffmpeg_options),
        )
        .route(
            "/Encoding/CodecParameters",
            get(get_codec_parameters).post(update_codec_parameters),
        )
        .route("/Encoding/ToneMapOptions", get(get_tone_map_options))
        .route(
            "/Encoding/FullToneMapOptions",
            get(get_full_tone_map_options).post(update_tone_map_options),
        )
        .route(
            "/Encoding/CodecInformation/Video",
            get(get_video_codec_info),
        )
        .route(
            "/Encoding/CodecConfiguration/Defaults",
            get(get_default_codec_config),
        )
        .route_layer(from_fn(require_admin_layer));

    Router::new()
        .route(
            "/Encoding/PublicToneMapOptions",
            get(get_public_tone_map_options).post(update_tone_map_options),
        )
        .route(
            "/Encoding/SubtitleOptions",
            get(get_subtitle_options).post(update_subtitle_options),
        )
        .merge(admin)
}

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "PascalCase")]
struct CodecParametersQuery {
    codec_id: Option<String>,
    parameter_context: Option<String>,
}

#[cfg(test)]
mod tests;
