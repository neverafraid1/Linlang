use super::*;

/// Parse a StrmAssistant `[ { "MediaSourceInfo": ... } ]`, Emby
/// `MediaSources`/`MediaSourceInfo`, or `ffprobe` JSON sidecar into a
/// normalized `ProbeResult`.
pub fn parse_mediainfo_sidecar(raw: &[u8], resolved_target: &str) -> Result<ProbeResult, String> {
    parse_for_content(raw, resolved_target, None)
}

pub(super) fn parse_for_content(
    raw: &[u8],
    resolved_target: &str,
    expected: Option<(i64, i64)>,
) -> Result<ProbeResult, String> {
    let value: Value =
        serde_json::from_slice(raw).map_err(|error| format!("invalid JSON: {error}"))?;

    match value {
        Value::Array(array) => parse_array_sidecar(array, resolved_target, expected),
        Value::Object(object) => parse_object_sidecar(object, resolved_target),
        _ => Err("mediainfo sidecar root must be a JSON object or array".to_string()),
    }
}

fn parse_array_sidecar(
    mut array: Vec<Value>,
    resolved_target: &str,
    expected: Option<(i64, i64)>,
) -> Result<ProbeResult, String> {
    if array.is_empty() {
        return Err("mediainfo sidecar array is empty".to_string());
    }
    let mut first = array.swap_remove(0);
    if let (Some((exp_id, exp_rev)), Some(content)) = (expected, first.get("LinlangContent")) {
        let matches_expected = content.as_array().is_some_and(|pair| {
            pair.len() == 2 && pair[0].as_i64() == Some(exp_id) && pair[1].as_i64() == Some(exp_rev)
        });
        if !matches_expected {
            return Err("sidecar belongs to a previous version of this file".into());
        }
    }
    if let Some(obj) = first.as_object_mut()
        && let Some(inner) = obj.remove("MediaSourceInfo")
    {
        return parse_emby_media_source_sidecar(inner, resolved_target);
    }
    if first.get("MediaStreams").is_some() {
        return parse_emby_media_source_sidecar(first, resolved_target);
    }
    Err("unrecognized mediainfo array entry (expected MediaSourceInfo or MediaStreams)".to_string())
}

fn parse_object_sidecar(
    mut object: serde_json::Map<String, Value>,
    resolved_target: &str,
) -> Result<ProbeResult, String> {
    if let Some(inner) = object.remove("MediaSourceInfo") {
        return parse_emby_media_source_sidecar(inner, resolved_target);
    }
    if let Some(Value::Array(mut sources)) = object
        .get("MediaSources")
        .is_some_and(Value::is_array)
        .then(|| object.remove("MediaSources"))
        .flatten()
    {
        if sources.is_empty() {
            return Err("MediaSources array is empty".to_string());
        }
        return parse_emby_media_source_sidecar(sources.swap_remove(0), resolved_target);
    }
    if object.contains_key("MediaStreams") {
        return parse_emby_media_source_sidecar(Value::Object(object), resolved_target);
    }
    let value = Value::Object(object);
    if value.get("streams").and_then(Value::as_array).is_some() {
        return emby_media::probe::parse_ffprobe(&value)
            .map(|facts| project(facts, resolved_target));
    }

    Err("unrecognized mediainfo sidecar schema (expected MediaSourceInfo, MediaSources, MediaStreams, or ffprobe streams)".to_string())
}

pub(super) fn parse_emby_media_source_sidecar(
    value: Value,
    resolved_target: &str,
) -> Result<ProbeResult, String> {
    let mut source_info: MediaSourceInfo = serde_json::from_value(value)
        .map_err(|error| format!("invalid Emby MediaSourceInfo: {error}"))?;

    // Sidecar JSON is untrusted technical metadata only: drop any externally
    // referenced streams and strip all host-path/URL/delivery fields so a
    // third-party `-mediainfo.json` can never inject arbitrary file reads.
    source_info
        .media_streams
        .retain(|stream| !stream.is_external);
    for stream in &mut source_info.media_streams {
        stream.is_external = false;
        stream.path = None;
        stream.protocol = None;
        stream.delivery_url = None;
        stream.is_external_url = None;
        if stream.stream_type == Some(MediaStreamType::Subtitle)
            && matches!(
                stream.delivery_method,
                Some(SubtitleDeliveryMethod::External)
            )
        {
            stream.delivery_method = Some(SubtitleDeliveryMethod::Embed);
        }
    }
    source_info.encoder_path = None;
    source_info.encoder_protocol = None;
    source_info.probe_path = None;
    source_info.probe_protocol = None;
    source_info.direct_stream_url = None;
    source_info.transcoding_url = None;
    source_info.open_token = None;
    source_info.live_stream_id = None;
    source_info.required_http_headers.clear();

    if !contains_av_stream(&source_info.media_streams) {
        return Err("Emby MediaSourceInfo contains no video or audio streams".to_string());
    }

    source_info.run_time_ticks = source_info.run_time_ticks.filter(|ticks| *ticks > 0);
    Ok(finalize_source(source_info, resolved_target))
}

pub(super) fn finalize_source(mut source_info: MediaSourceInfo, target: &str) -> ProbeResult {
    let protocol = MediaProtocol::for_path(target);
    source_info.id = Some(generate_source_id(target));
    source_info.path = Some(target.to_owned());
    source_info.is_remote = protocol.is_remote();
    source_info.protocol = Some(protocol);
    source_info.source_type = Some(MediaSourceType::Default);
    source_info.supports_transcoding = true;
    source_info.supports_direct_stream = true;
    source_info.supports_direct_play = true;
    source_info.supports_probing = true;
    ProbeResult {
        source_info,
        mirror: None,
    }
}

pub(crate) fn project(facts: MediaFacts, target: &str) -> ProbeResult {
    let MediaFacts {
        container,
        size,
        run_time_ticks,
        bitrate,
        tracks,
    } = facts;
    finalize_source(
        MediaSourceInfo {
            container,
            size,
            run_time_ticks,
            bitrate,
            media_streams: tracks.into_iter().map(project_track).collect(),
            ..Default::default()
        },
        target,
    )
}
fn project_track(track: Track) -> MediaStream {
    let Track {
        kind,
        dynamic_range,
        dv_profile,
        dv_bl_signal_compatibility_id,
        is_atmos,
        index,
        codec,
        is_default,
        is_forced,
        language,
        title,
        display_title,
        width,
        height,
        profile,
        level,
        bit_depth,
        color_transfer,
        color_primaries,
        color_space,
        color_range,
        average_frame_rate,
        real_frame_rate,
        channels,
        sample_rate,
        channel_layout,
        bit_rate,
        video_range,
        video_range_type,
        is_text_subtitle_stream,
        supports_external_stream,
    } = track;
    let delivery_method = (kind == TrackKind::Subtitle).then_some(SubtitleDeliveryMethod::Embed);
    let stream_type = Some(match kind {
        TrackKind::Audio => MediaStreamType::Audio,
        TrackKind::Video => MediaStreamType::Video,
        TrackKind::Subtitle => MediaStreamType::Subtitle,
        TrackKind::Data => MediaStreamType::Data,
        TrackKind::Attachment => MediaStreamType::Attachment,
        TrackKind::Unknown => MediaStreamType::Unknown,
    });
    use emby_dto::enums::ExtendedVideoTypes;
    let extended_video_type = dynamic_range.map(|range| match range {
        DynamicRange::DolbyVision
        | DynamicRange::DolbyVisionWithHdr10
        | DynamicRange::DolbyVisionWithHlg => ExtendedVideoTypes::DolbyVision,
        DynamicRange::Hdr10 => ExtendedVideoTypes::Hdr10,
        DynamicRange::Hdr10Plus => ExtendedVideoTypes::Hdr10Plus,
        DynamicRange::HyperLogGamma => ExtendedVideoTypes::HyperLogGamma,
    });
    MediaStream {
        stream_type,
        delivery_method,
        extended_video_type,
        dv_profile,
        dv_bl_signal_compatibility_id,
        is_atmos: (kind == TrackKind::Audio).then_some(is_atmos).flatten(),
        index,
        codec,
        is_default,
        is_forced,
        language,
        title,
        display_title,
        width,
        height,
        profile,
        level,
        bit_depth,
        color_transfer,
        color_primaries,
        color_space,
        color_range,
        average_frame_rate,
        real_frame_rate,
        channels,
        sample_rate,
        channel_layout,
        bit_rate,
        video_range,
        video_range_type,
        is_text_subtitle_stream,
        supports_external_stream,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use emby_dto::enums::ExtendedVideoTypes;

    #[test]
    fn dovi_streams_serialize_as_dolby_vision_and_preserve_base_layer_details() -> Result<(), String>
    {
        for (profile, id, range, label) in [
            (8, 1, DynamicRange::DolbyVisionWithHdr10, "DOVIWithHDR10"),
            (7, 6, DynamicRange::DolbyVisionWithHdr10, "DOVIWithHDR10"),
            (8, 4, DynamicRange::DolbyVisionWithHlg, "DOVIWithHLG"),
            (5, 0, DynamicRange::DolbyVision, "DOVI"),
        ] {
            let facts = emby_media::probe::parse_ffprobe(&serde_json::json!({"streams":[
                {"codec_type":"video", "profile":"Main 10", "side_data_list":[
                    {"dv_profile":profile, "dv_bl_signal_compatibility_id":id}
                ]}
            ]}))?;
            assert_eq!(facts.tracks[0].dynamic_range, Some(range));
            let result = project(facts, "movie.mkv");
            let dv = &result.source_info.media_streams[0];
            assert_eq!(
                dv.extended_video_type,
                Some(ExtendedVideoTypes::DolbyVision)
            );
            assert_eq!(dv.profile.as_deref(), Some("Main 10"));
            assert_eq!(dv.video_range_type.as_deref(), Some(label));
            assert_eq!(dv.dv_profile, Some(profile));
            assert_eq!(dv.dv_bl_signal_compatibility_id, Some(id));

            let wire = serde_json::to_value(dv).map_err(|error| error.to_string())?;
            assert_eq!(wire["ExtendedVideoType"], "DolbyVision");
            assert_eq!(wire["VideoRangeType"], label);
            assert_eq!(wire["DvProfile"], profile);
            assert_eq!(wire["DvBlSignalCompatibilityId"], id);
        }
        Ok(())
    }

    #[test]
    fn project_track_preserves_hdr10_plus_and_atmos() -> Result<(), String> {
        let facts = emby_media::probe::parse_ffprobe(&serde_json::json!({"streams":[
            {"codec_type":"video", "side_data_list":[{"side_data_type":"HDR10+ Dynamic Metadata (SMPTE 2094-40)"}]},
            {"codec_type":"audio", "codec_name":"eac3", "profile":"E-AC-3 JOC"}
        ]}))?;
        let streams: Vec<_> = facts.tracks.into_iter().map(project_track).collect();
        let [plus, audio] = streams.as_slice() else {
            return Err("expected one video and one audio track".into());
        };
        assert_eq!(plus.video_range_type.as_deref(), Some("HDR10Plus"));
        assert_eq!(
            plus.extended_video_type,
            Some(ExtendedVideoTypes::Hdr10Plus)
        );
        assert_eq!(plus.dv_profile, None);
        assert_eq!(audio.is_atmos, Some(true));
        assert_eq!(audio.profile.as_deref(), Some("DDP Atmos"));
        Ok(())
    }
}
