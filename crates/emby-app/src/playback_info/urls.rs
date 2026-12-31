use super::*;

pub(super) fn build_subtitle_delivery_url(
    item_id: &str,
    media_source_id: &str,
    stream_index: i32,
    extension: &str,
    token: &str,
) -> String {
    let base = format!(
        "/Videos/{item_id}/{media_source_id}/Subtitles/{stream_index}/0/Stream.{extension}"
    );
    if token.is_empty() {
        base
    } else {
        format!("{base}?api_key={}", urlencoding::encode(token))
    }
}

pub(super) fn direct_stream_container(source: &MediaSourceInfo) -> &str {
    if let Some(container) = source
        .container
        .as_deref()
        .and_then(|value| value.split(',').next())
        .map(str::trim)
        .filter(|value| !value.is_empty() && !value.eq_ignore_ascii_case("strm"))
    {
        return if container.eq_ignore_ascii_case("matroska") {
            "mkv"
        } else {
            container
        };
    }
    if let Some(ext) = source
        .path
        .as_deref()
        .and_then(|value| value.split('?').next())
        .and_then(|value| std::path::Path::new(value).extension())
        .and_then(|value| value.to_str())
        .filter(|ext| !ext.is_empty() && !ext.eq_ignore_ascii_case("strm"))
    {
        return ext;
    }
    "mkv"
}

pub(super) struct UrlIdentity<'a> {
    pub(super) item_id: &'a str,
    pub(super) device_id: &'a str,
    pub(super) media_source_id: &'a str,
    pub(super) play_session_id: &'a str,
    pub(super) token: &'a str,
}

impl UrlIdentity<'_> {
    fn params(&self) -> Vec<String> {
        let mut params = Vec::with_capacity(11);
        if !self.device_id.is_empty() && self.device_id != "unknown" {
            params.push(format!("DeviceId={}", urlencoding::encode(self.device_id)));
        }
        params.push(format!(
            "MediaSourceId={}",
            urlencoding::encode(self.media_source_id)
        ));
        params.push(format!(
            "PlaySessionId={}",
            urlencoding::encode(self.play_session_id)
        ));
        params
    }

    fn query(&self, mut params: Vec<String>) -> String {
        if !self.token.is_empty() {
            params.push(format!("api_key={}", urlencoding::encode(self.token)));
        }
        params.join("&")
    }
}

pub(super) fn build_direct_stream_url(identity: &UrlIdentity<'_>, container: &str) -> String {
    format!(
        "/videos/{}/original.{container}?{}",
        identity.item_id,
        identity.query(identity.params())
    )
}

pub(super) fn build_transcoding_url(
    identity: &UrlIdentity<'_>,
    q: &PlaybackInfoQuery,
    source_run_time_ticks: Option<i64>,
    resolved_audio_index: Option<i32>,
    resolved_subtitle_index: Option<i32>,
    codecs: (&str, &str),
    bitrates: (Option<u64>, Option<u64>),
) -> String {
    let (video_codec, audio_codec) = codecs;
    let (video_bitrate, audio_bitrate) = bitrates;
    let mut params = identity.params();
    params.push(format!("VideoCodec={video_codec}"));
    params.push(format!("AudioCodec={audio_codec}"));
    if let Some(audio_index) = resolved_audio_index {
        params.push(format!("AudioStreamIndex={audio_index}"));
    }
    if let Some(sub_index) = resolved_subtitle_index.filter(|&index| index >= 0) {
        params.push(format!("SubtitleStreamIndex={sub_index}"));
    }
    if let Some(start_ticks) = q
        .start_time_ticks
        .filter(|&ticks| ticks > 0 && source_run_time_ticks.is_none_or(|rt| rt <= 0 || ticks < rt))
    {
        params.push(format!("StartTimeTicks={start_ticks}"));
    }
    if video_codec != "copy"
        && let Some(br) = video_bitrate.filter(|&br| br > 0)
    {
        params.push(format!("VideoBitRate={br}"));
    }
    if audio_codec != "copy"
        && let Some(br) = audio_bitrate.filter(|&br| br > 0)
    {
        params.push(format!("AudioBitRate={br}"));
    }
    format!(
        "/Videos/{}/master.m3u8?{}",
        identity.item_id,
        identity.query(params)
    )
}
