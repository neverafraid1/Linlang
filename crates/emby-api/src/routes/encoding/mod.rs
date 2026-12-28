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
    response::IntoResponse,
    routing::get,
};
use emby_media::process::media_command;
use emby_playback::encoder::{
    AVC_PROFILES, CodecParameterDefinition, MAX_CRF, MAX_ENCODER_THREADS, MIN_CRF,
    SoftwareEncoderSettings, X265_PRESETS, codec_parameter_definition,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::access::require_admin;
use crate::middleware::auth::AuthenticatedUser;
use crate::state::ApiState;

pub fn router() -> Router<ApiState> {
    Router::new()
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
            "/Encoding/PublicToneMapOptions",
            get(get_public_tone_map_options).post(update_tone_map_options),
        )
        .route(
            "/Encoding/SubtitleOptions",
            get(get_subtitle_options).post(update_subtitle_options),
        )
        .route(
            "/Encoding/CodecInformation/Video",
            get(get_video_codec_info),
        )
        .route(
            "/Encoding/CodecConfiguration/Defaults",
            get(get_default_codec_config),
        )
}

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "PascalCase")]
struct CodecParametersQuery {
    codec_id: Option<String>,
    parameter_context: Option<String>,
}

fn editor_object(settings: &SoftwareEncoderSettings) -> Value {
    let mut object = json!(settings);
    object["SupportedPresets"] = json!([]);
    object["SupportedProfiles"] = json!([]);
    object["FeatureRequiresPremiere"] = json!(false);
    object["IsNewItem"] = json!(false);
    object
}

#[cfg(test)]
mod tests;
