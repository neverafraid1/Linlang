use super::*;

pub(super) fn needs_embedded_subtitle_check(source: &MediaSourceInfo) -> bool {
    source.media_streams.iter().any(|stream| {
        stream.stream_type == Some(MediaStreamType::Subtitle)
            && !stream.is_external
            && !(stream.is_external_url == Some(true) && stream.delivery_url.is_some())
            && stream
                .codec
                .as_deref()
                .and_then(emby_media::subtitle::embedded_delivery_extension)
                .is_some()
    })
}

pub(super) async fn source_allows_embedded_subtitle_extraction(
    state: &PlaybackInfo,
    library_id: i64,
    source: &MediaSourceInfo,
    ctx: &PlaybackSourceConfigContext<'_>,
) -> bool {
    if !ctx.enable_subtitle_extraction || source.is_remote || !needs_embedded_subtitle_check(source)
    {
        return false;
    }
    let Some(path) = source
        .path
        .as_deref()
        .map(str::trim)
        .filter(|path| !path.is_empty() && !emby_media::strm::is_remote_target(path))
    else {
        return false;
    };
    // A policy failure suppresses only the optional extraction URL. Direct
    // playback and external subtitle delivery remain independently available.
    state
        .delivery
        .check_subtitle_extraction_for_playback_info(library_id, path)
        .await
        .is_ok()
}

pub(super) fn configure_media_source_for_playback(
    source: &mut MediaSourceInfo,
    ctx: &PlaybackSourceConfigContext<'_>,
    allow_embedded_extraction: bool,
    selected: emby_playback::track_selection::SelectedTracks,
) -> profile::SourcePlaybackPlan {
    let source_item_id = source
        .item_id
        .clone()
        .unwrap_or_else(|| ctx.fallback_item_id.to_string());
    source.item_id.get_or_insert_with(|| source_item_id.clone());
    let source_id = source
        .id
        .get_or_insert_with(|| format!("mediasource_{source_item_id}"))
        .clone();
    source.default_audio_stream_index = selected.audio_index;
    source.default_subtitle_stream_index = selected.subtitle_index;
    for stream in &mut source.media_streams {
        if stream.stream_type != Some(MediaStreamType::Subtitle) {
            continue;
        }
        configure_subtitle_delivery(
            stream,
            &source_item_id,
            &source_id,
            ctx.token,
            allow_embedded_extraction,
        );
    }
    let profiles = ctx
        .query
        .device_profile
        .as_ref()
        .map_or(&[][..], |profile| profile.direct_play_profiles.as_slice());
    let mut policy = ctx.policy;
    // The HLS audio/video variant never carries embedded subtitles. Only
    // advertise it for explicit selections that can be served as WebVTT.
    if let Some(index) = ctx.query.subtitle_stream_index.filter(|&i| i >= 0)
        && (selected.subtitle_index != Some(index)
            || !source.media_streams.iter().any(|s| {
                s.index == index
                    && s.stream_type == Some(MediaStreamType::Subtitle)
                    && s.delivery_url.is_some()
                    && s.is_external_url != Some(true)
                    && emby_media::subtitle::supports_hls_subtitle(
                        s.codec.as_deref(),
                        s.path.as_deref(),
                        s.is_external,
                        allow_embedded_extraction,
                    )
            }))
    {
        policy.allow_transcoding = false;
    }
    let plan = profile::plan_source_playback(source, selected.audio_index, profiles, policy);
    source.supports_transcoding = plan.supports_transcoding;
    source.supports_direct_play = plan.supports_direct_play;
    source.supports_direct_stream = plan.supports_direct_stream;

    source.video_type = None;
    source.add_api_key_to_direct_stream_url = Some(false);
    source.read_at_native_framerate = false;
    let identity = UrlIdentity {
        item_id: &source_item_id,
        device_id: ctx.device_id,
        media_source_id: &source_id,
        play_session_id: ctx.play_session_id,
        token: ctx.token,
    };
    source.direct_stream_url = source
        .supports_direct_stream
        .then(|| build_direct_stream_url(&identity, direct_stream_container(source)));
    source.transcoding_url = source.supports_transcoding.then(|| {
        build_transcoding_url(
            &identity,
            ctx.query,
            source.run_time_ticks,
            source.default_audio_stream_index,
            ctx.query
                .subtitle_stream_index
                .and(source.default_subtitle_stream_index),
            (plan.transcode_video_codec, plan.transcode_audio_codec),
            (plan.transcode_video_bitrate, plan.transcode_audio_bitrate),
        )
    });
    source.transcoding_sub_protocol = source.supports_transcoding.then(|| "hls".into());
    source.transcoding_container = source.supports_transcoding.then(|| "ts".into());
    plan
}

pub(super) fn configure_subtitle_delivery(
    stream: &mut MediaStream,
    item_id: &str,
    source_id: &str,
    token: &str,
    allow_embedded_extraction: bool,
) {
    use emby_dto::enums::SubtitleDeliveryMethod;

    if stream.is_external_url == Some(true) && stream.delivery_url.is_some() {
        return;
    }
    if !stream.is_external && !allow_embedded_extraction {
        stream.supports_external_stream = false;
        stream.delivery_url = None;
        stream.is_external_url = Some(false);
        stream.delivery_method = Some(SubtitleDeliveryMethod::Embed);
        return;
    }
    let Some(extension) = emby_media::subtitle::delivery_extension(
        stream.codec.as_deref(),
        stream.path.as_deref(),
        stream.is_external,
    ) else {
        stream.supports_external_stream = false;
        stream.delivery_url = None;
        if stream.delivery_method == Some(SubtitleDeliveryMethod::External) {
            stream.delivery_method = None;
        }
        return;
    };
    stream.supports_external_stream = true;
    stream.is_external_url = Some(false);
    stream.delivery_method = Some(SubtitleDeliveryMethod::External);
    stream.delivery_url = Some(build_subtitle_delivery_url(
        item_id,
        source_id,
        stream.index,
        extension,
        token,
    ));
}
