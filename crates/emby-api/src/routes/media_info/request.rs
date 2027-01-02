use super::*;
use serde::{Deserialize, Deserializer};

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct PlaybackInfoGetQuery {
    pub(super) user_id: Option<String>,
    pub(super) media_source_id: Option<String>,
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    pub(super) start_time_ticks: Option<i64>,
    #[serde(deserialize_with = "crate::query::empty_i32_as_none")]
    pub(super) audio_stream_index: Option<i32>,
    #[serde(deserialize_with = "crate::query::empty_i32_as_none")]
    pub(super) subtitle_stream_index: Option<i32>,
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    pub(super) max_streaming_bitrate: Option<i64>,
    #[serde(deserialize_with = "empty_bool_as_none")]
    pub(super) is_playback: Option<bool>,
}

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct PlaybackInfoPostQuery {
    #[serde(flatten)]
    pub(super) query: PlaybackInfoGetQuery,
    pub(super) enable_direct_play: Option<bool>,
    pub(super) enable_direct_stream: Option<bool>,
    pub(super) enable_transcoding: Option<bool>,
}

fn trim_non_empty(value: Option<String>) -> Option<String> {
    value.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty())
}

impl From<PlaybackInfoGetQuery> for PlaybackInfoQuery {
    fn from(query: PlaybackInfoGetQuery) -> Self {
        Self {
            user_id: trim_non_empty(query.user_id),
            media_source_id: trim_non_empty(query.media_source_id),
            start_time_ticks: query.start_time_ticks,
            audio_stream_index: query.audio_stream_index,
            subtitle_stream_index: query.subtitle_stream_index,
            max_streaming_bitrate: query.max_streaming_bitrate,
            is_playback: query.is_playback,
            ..Default::default()
        }
    }
}

impl From<PlaybackInfoPostQuery> for PlaybackInfoQuery {
    fn from(query: PlaybackInfoPostQuery) -> Self {
        let mut result = Self::from(query.query);
        result.enable_direct_play = query.enable_direct_play;
        result.enable_direct_stream = query.enable_direct_stream;
        result.enable_transcoding = query.enable_transcoding;
        result
    }
}

#[derive(Debug, Default)]
pub(super) struct PlaybackInfoRequestBody {
    pub(super) user_id: Option<String>,
    pub(super) media_source_id: Option<String>,
    pub(super) start_time_ticks: Option<i64>,
    pub(super) audio_stream_index: Option<i32>,
    pub(super) subtitle_stream_index: Option<i32>,
    pub(super) max_streaming_bitrate: Option<i64>,
    pub(super) is_playback: Option<bool>,
    pub(super) enable_direct_play: Option<bool>,
    pub(super) enable_direct_stream: Option<bool>,
    pub(super) enable_transcoding: Option<bool>,
    pub(super) device_profile: Option<PlaybackDeviceProfileInfo>,
}

impl<'de> Deserialize<'de> for PlaybackInfoRequestBody {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        Ok(parse_playback_info_value(&value))
    }
}

fn empty_bool_as_none<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = Option::<String>::deserialize(deserializer)?;
    let Some(value) = raw
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(None);
    };
    if value.eq_ignore_ascii_case("true") {
        Ok(Some(true))
    } else if value.eq_ignore_ascii_case("false") {
        Ok(Some(false))
    } else {
        Ok(None)
    }
}

fn object_field<'a>(map: &'a serde_json::Map<String, Value>, key: &str) -> Option<&'a Value> {
    map.get(key).or_else(|| {
        map.iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v)
    })
}

fn parse_opt_string(value: Option<&Value>) -> Option<String> {
    value?
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn parse_opt_bool(value: Option<&Value>) -> Option<bool> {
    match value? {
        Value::Bool(flag) => Some(*flag),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn finite_f64_to_i64(value: f64) -> Option<i64> {
    if !value.is_finite() {
        return None;
    }
    let truncated = value.trunc();
    // `i64::MAX as f64` rounds up to 2^63 (`9_223_372_036_854_775_808.0`),
    // so require strictly less than 2^63 to avoid saturating overflow.
    const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
    if truncated >= i64::MIN as f64 && truncated < TWO_POW_63 {
        Some(truncated as i64)
    } else {
        None
    }
}

fn parse_opt_i64(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::Number(num) => num
            .as_i64()
            .or_else(|| num.as_u64().and_then(|u| i64::try_from(u).ok()))
            .or_else(|| num.as_f64().and_then(finite_f64_to_i64)),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return None;
            }
            trimmed
                .parse::<i64>()
                .ok()
                .or_else(|| trimmed.parse::<f64>().ok().and_then(finite_f64_to_i64))
        }
        _ => None,
    }
}

fn parse_opt_i32(value: Option<&Value>) -> Option<i32> {
    parse_opt_i64(value).and_then(|n| i32::try_from(n).ok())
}

fn split_csv_field(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::String(raw)) => raw
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect(),
        Some(Value::Array(entries)) => entries
            .iter()
            .filter_map(Value::as_str)
            .flat_map(|s| s.split(','))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect(),
        _ => Vec::new(),
    }
}

fn parse_device_profile(value: Option<&Value>) -> Option<PlaybackDeviceProfileInfo> {
    let map = value?.as_object()?;
    let max_streaming_bitrate = parse_opt_i64(object_field(map, "MaxStreamingBitrate"));
    let direct_play_profiles = object_field(map, "DirectPlayProfiles")
        .and_then(Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .filter_map(Value::as_object)
                .map(|entry| DirectPlayProfile {
                    media_type: parse_opt_string(object_field(entry, "Type")),
                    containers: split_csv_field(object_field(entry, "Container")),
                    video_codecs: split_csv_field(object_field(entry, "VideoCodec")),
                    audio_codecs: split_csv_field(object_field(entry, "AudioCodec")),
                })
                .collect()
        })
        .unwrap_or_default();
    Some(PlaybackDeviceProfileInfo {
        max_streaming_bitrate,
        direct_play_profiles,
    })
}

/// Parse PlaybackInfo POST body field-by-field so one client-quirky field
/// (e.g. a float timestamp or string boolean) never wipes all other fields.
pub(super) fn parse_playback_info_value(value: &Value) -> PlaybackInfoRequestBody {
    let Some(map) = value.as_object() else {
        return PlaybackInfoRequestBody::default();
    };
    PlaybackInfoRequestBody {
        user_id: parse_opt_string(object_field(map, "UserId")),
        media_source_id: parse_opt_string(object_field(map, "MediaSourceId")),
        start_time_ticks: parse_opt_i64(object_field(map, "StartTimeTicks")),
        audio_stream_index: parse_opt_i32(object_field(map, "AudioStreamIndex")),
        subtitle_stream_index: parse_opt_i32(object_field(map, "SubtitleStreamIndex")),
        max_streaming_bitrate: parse_opt_i64(object_field(map, "MaxStreamingBitrate")),
        is_playback: parse_opt_bool(object_field(map, "IsPlayback")),
        enable_direct_play: parse_opt_bool(object_field(map, "EnableDirectPlay")),
        enable_direct_stream: parse_opt_bool(object_field(map, "EnableDirectStream")),
        enable_transcoding: parse_opt_bool(object_field(map, "EnableTranscoding")),
        device_profile: parse_device_profile(object_field(map, "DeviceProfile")),
    }
}

pub(super) fn merge_post_body(query: &mut PlaybackInfoQuery, request: PlaybackInfoRequestBody) {
    if let Some(user_id) = trim_non_empty(request.user_id) {
        query.user_id = Some(user_id);
    }
    if let Some(media_source_id) = trim_non_empty(request.media_source_id) {
        query.media_source_id = Some(media_source_id);
        query.media_source_id_from_body = true;
    }
    if request.start_time_ticks.is_some() {
        query.start_time_ticks = request.start_time_ticks;
    }
    if request.audio_stream_index.is_some() {
        query.audio_stream_index = request.audio_stream_index;
    }
    if request.subtitle_stream_index.is_some() {
        query.subtitle_stream_index = request.subtitle_stream_index;
    }
    let profile_max = request
        .device_profile
        .as_ref()
        .and_then(|profile| profile.max_streaming_bitrate);
    if request.max_streaming_bitrate.is_some() {
        query.max_streaming_bitrate = request.max_streaming_bitrate;
    } else if query.max_streaming_bitrate.is_none() && profile_max.is_some() {
        query.max_streaming_bitrate = profile_max;
    }
    if request.device_profile.is_some() {
        query.device_profile = request.device_profile;
    }
    if request.enable_direct_play.is_some() {
        query.enable_direct_play = request.enable_direct_play;
    }
    if request.enable_direct_stream.is_some() {
        query.enable_direct_stream = request.enable_direct_stream;
    }
    if request.enable_transcoding.is_some() {
        query.enable_transcoding = request.enable_transcoding;
    }
    if request.is_playback.is_some() {
        query.is_playback = request.is_playback;
    }
}

async fn resolve_is_remote_client(
    state: &PlaybackInfo,
    headers: &HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<bool> {
    let peer_ip = connect_info.map(|Extension(ConnectInfo(addr))| addr.ip());
    let (_, is_lan) =
        crate::access::resolve_client_network_checked(state.accounts(), headers, peer_ip).await?;
    Ok(!is_lan)
}

pub(super) async fn get_playback_info(
    State(state): State<PlaybackInfo>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<PlaybackInfoGetQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let item_id =
        parse_media_id(&id).ok_or_else(|| ApiError::ValidationError("Invalid item ID".into()))?;
    let mut query: PlaybackInfoQuery = q.into();
    query.is_remote_client = resolve_is_remote_client(&state, &headers, connect_info).await?;
    Ok(Json(state.build(&auth, &id, item_id, query).await?))
}

pub(super) async fn get_playback_info_post(
    State(state): State<PlaybackInfo>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<PlaybackInfoPostQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    body: Bytes,
) -> ApiResult<impl IntoResponse> {
    let item_id =
        parse_media_id(&id).ok_or_else(|| ApiError::ValidationError("Invalid item ID".into()))?;
    let mut q: PlaybackInfoQuery = q.into();
    let (request, request_body) = parse_playback_info_request(&headers, &body);
    merge_post_body(&mut q, request);
    q.is_remote_client = resolve_is_remote_client(&state, &headers, connect_info).await?;
    tracing::debug!(
        item_id = %id,
        user_id = ?q.user_id,
        media_source_id = ?q.media_source_id,
        playback_request = %redacted_json_for_log(&request_body),
        "PlaybackInfo POST request body"
    );
    Ok(Json(state.build(&auth, &id, item_id, q).await?))
}

pub(super) fn parse_playback_info_request(
    headers: &HeaderMap,
    body: &[u8],
) -> (PlaybackInfoRequestBody, Value) {
    let is_json = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
    if !is_json || body.is_empty() {
        return (PlaybackInfoRequestBody::default(), Value::Null);
    }

    // PlaybackInfo is lenient in Emby: an unusable JSON body behaves exactly
    // like an empty request, while a valid JSON object contributes each valid
    // field independently.
    let body = serde_json::from_slice::<Value>(body).unwrap_or(Value::Null);
    let request = parse_playback_info_value(&body);
    (request, body)
}

fn redacted_json_for_log(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| {
                    let lower = key.to_ascii_lowercase();
                    let redacted = lower.contains("token")
                        || lower.contains("api_key")
                        || lower.contains("apikey")
                        || lower.contains("password")
                        || lower.contains("secret");
                    if redacted {
                        (key.clone(), json!("***"))
                    } else {
                        (key.clone(), redacted_json_for_log(value))
                    }
                })
                .collect(),
        ),
        Value::Array(values) => Value::Array(values.iter().map(redacted_json_for_log).collect()),
        other => other.clone(),
    }
}
