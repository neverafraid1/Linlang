use super::*;
use serde_json::{Map, Value};
fn disposition_flag(disposition: Option<&Map<String, Value>>, key: &str) -> bool {
    disposition
        .and_then(|flags| flags.get(key))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        != 0
}

fn strict_i32_field(obj: &Map<String, Value>, key: &str) -> Option<i32> {
    i32::try_from(obj.get(key)?.as_i64()?).ok()
}

fn nonempty_str_field<'a>(obj: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    obj.get(key)?.as_str().filter(|s| !s.is_empty())
}

fn stream_bit_rate(obj: &Map<String, Value>) -> Option<i32> {
    obj.get("bit_rate")
        .and_then(json_as_i64)
        .filter(|&bps| bps > 0)
        .or_else(|| {
            let tags = obj.get("tags").and_then(Value::as_object)?;
            tags.iter()
                .find(|(key, _)| key.eq_ignore_ascii_case("BPS"))
                .and_then(|(_, val)| json_as_i64(val))
                .filter(|&bps| bps > 0)
        })
        .map(|bps| i32::try_from(bps).unwrap_or(i32::MAX))
}

fn is_hdr10_plus(entry: &Value) -> bool {
    let Some(name) = entry.get("side_data_type").and_then(Value::as_str) else {
        return false;
    };
    // Packet and frame metadata use different names for SMPTE ST 2094-40.
    let name = name.to_ascii_lowercase();
    name.contains("hdr10+") || name.contains("2094-40") || name == "hdr10plus"
}

fn apply_ffprobe_video_range(ms: &mut Track, obj: &Map<String, Value>) {
    let entries = obj
        .get("side_data_list")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let dovi = entries.iter().find_map(|entry| {
        let entry = entry.as_object()?;
        let field = |key: &str| u8::try_from(entry.get(key)?.as_u64()?).ok();
        let conf = DoviConfInfo {
            dv_profile: field("dv_profile")?,
            bl_compat_id: field("dv_bl_signal_compatibility_id"),
        };
        Some((conf, entry))
    });
    apply_video_range_classification(
        ms,
        dovi.map(|(conf, _)| conf),
        entries.iter().any(is_hdr10_plus),
    );

    // Only a bare dv_profile tag uses the legacy profile-specific label.
    if let Some((conf, entry)) = dovi
        && entry.len() == 1
    {
        ms.video_range_type = Some(format!("DoviProfile{}", conf.dv_profile));
    }
}

pub fn parse_ffprobe(value: &Value) -> Result<MediaFacts, String> {
    let raw_streams = value
        .get("streams")
        .and_then(Value::as_array)
        .ok_or_else(|| "ffprobe sidecar missing streams array".to_string())?;
    let format = value.get("format").and_then(Value::as_object);

    let mut streams = Vec::new();

    for (fallback_idx, entry) in raw_streams.iter().enumerate() {
        let Some(obj) = entry.as_object() else {
            continue;
        };
        let disposition = obj.get("disposition").and_then(Value::as_object);
        if disposition_flag(disposition, "attached_pic") {
            continue;
        }
        let stream_type = match obj.get("codec_type").and_then(Value::as_str) {
            Some("video") => TrackKind::Video,
            Some("audio") => TrackKind::Audio,
            Some("subtitle") => TrackKind::Subtitle,
            _ => continue,
        };
        let mut ms = Track {
            index: strict_i32_field(obj, "index").unwrap_or(fallback_idx as i32),
            kind: stream_type.clone(),
            codec: nonempty_str_field(obj, "codec_name")
                .map(|c| normalize_codec_name(c).to_string()),
            is_default: disposition_flag(disposition, "default"),
            is_forced: disposition_flag(disposition, "forced"),
            ..Default::default()
        };

        if let Some(tags) = obj.get("tags").and_then(Value::as_object) {
            ms.language = nonempty_str_field(tags, "language").map(str::to_string);
            ms.title = nonempty_str_field(tags, "title").map(str::to_string);
        }

        match stream_type {
            TrackKind::Video => {
                ms.width = strict_i32_field(obj, "width");
                ms.height = strict_i32_field(obj, "height");
                ms.profile = nonempty_str_field(obj, "profile").map(str::to_string);
                ms.level = strict_i32_field(obj, "level").and_then(codec_level);
                ms.bit_rate = stream_bit_rate(obj);
                ms.bit_depth = obj
                    .get("bits_per_raw_sample")
                    .and_then(json_as_i32)
                    .filter(|depth| *depth > 0)
                    .or_else(|| {
                        obj.get("pix_fmt")
                            .and_then(Value::as_str)
                            .and_then(pixel_bit_depth)
                    });
                ms.color_transfer = obj
                    .get("color_transfer")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                ms.color_primaries = obj
                    .get("color_primaries")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                ms.color_space = obj
                    .get("color_space")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                ms.color_range = obj
                    .get("color_range")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                ms.average_frame_rate = obj
                    .get("avg_frame_rate")
                    .and_then(Value::as_str)
                    .and_then(parse_ffprobe_rate);
                ms.real_frame_rate = obj
                    .get("r_frame_rate")
                    .and_then(Value::as_str)
                    .and_then(parse_ffprobe_rate);
                apply_ffprobe_video_range(&mut ms, obj);
            }
            TrackKind::Audio => {
                ms.channels = strict_i32_field(obj, "channels");
                ms.sample_rate = obj.get("sample_rate").and_then(json_as_i32);
                ms.channel_layout = nonempty_str_field(obj, "channel_layout")
                    .map(str::to_string)
                    .or_else(|| channel_layout_label(ms.channels));
                let profile = nonempty_str_field(obj, "profile");
                let atmos = ms
                    .codec
                    .as_deref()
                    .zip(profile)
                    .and_then(|(codec, profile)| atmos_profile(codec, profile));
                ms.is_atmos = if atmos.is_some() {
                    Some(true)
                } else {
                    ms.codec
                        .as_deref()
                        .and_then(|codec| profile_rules_out_atmos(codec, profile).then_some(false))
                };
                ms.profile = atmos.or(profile).map(str::to_string);
                ms.bit_rate = stream_bit_rate(obj);
            }
            TrackKind::Subtitle => {
                set_embedded_subtitle_delivery(&mut ms);
            }
            _ => {}
        }

        streams.push(ms);
    }

    if !contains_av_stream(&streams) {
        return Err("ffprobe sidecar contains no video or audio streams".to_string());
    }

    let duration_secs = format
        .and_then(|f| f.get("duration"))
        .and_then(json_as_f64)
        .filter(|secs| secs.is_finite() && *secs > 0.0);
    let run_time_ticks = duration_secs.map(|secs| (secs * 10_000_000.0).round() as i64);
    let size = format
        .and_then(|f| f.get("size"))
        .and_then(json_as_i64)
        .filter(|bytes| *bytes > 0);
    let bitrate = format
        .and_then(|f| f.get("bit_rate"))
        .and_then(json_as_i32)
        .filter(|bps| *bps > 0)
        .or_else(|| {
            let (Some(bytes), Some(secs)) = (size, duration_secs) else {
                return None;
            };
            let estimated = ((bytes as f64) * 8.0 / secs).round();
            (estimated > 0.0 && estimated <= i32::MAX as f64).then_some(estimated as i32)
        });
    let container = format
        .and_then(|f| f.get("format_name"))
        .and_then(Value::as_str)
        .and_then(|name| name.split(',').next())
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    Ok(MediaFacts {
        container,
        size,
        #[cfg(all(test, feature = "native-probe"))]
        bytes_read: 0,
        run_time_ticks,
        bitrate,
        tracks: streams,
    })
}

fn parse_ffprobe_rate(raw: &str) -> Option<f32> {
    if let Some((num, den)) = raw.split_once('/') {
        let num = num.trim().parse::<f64>().ok()?;
        let den = den.trim().parse::<f64>().ok()?;
        if den > 0.0 && num > 0.0 {
            return Some((num / den) as f32);
        }
        return None;
    }
    raw.trim()
        .parse::<f32>()
        .ok()
        .filter(|v| v.is_finite() && *v > 0.0)
}

fn json_as_i64(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
}

fn json_as_i32(value: &Value) -> Option<i32> {
    json_as_i64(value).and_then(|v| i32::try_from(v).ok())
}

fn json_as_f64(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn imports_dovi_and_hdr10_plus_side_data_without_inferring_a_base_layer() -> Result<(), String>
    {
        let facts = parse_ffprobe(&json!({"streams": [
            {"codec_type":"video", "color_transfer":"smpte2084", "side_data_list":[
                {"side_data_type":"HDR10+ Dynamic Metadata (SMPTE 2094-40)"},
                {"side_data_type":"DOVI configuration record", "dv_profile":7, "dv_level":4, "dv_bl_signal_compatibility_id":6}
            ]},
            {"codec_type":"video", "side_data_list":[{"dv_profile":8, "dv_bl_signal_compatibility_id":4}]},
            {"codec_type":"video", "side_data_list":[{"dv_profile":5, "dv_bl_signal_compatibility_id":0}]},
            {"codec_type":"video", "color_transfer":"smpte2084", "side_data_list":[
                {"side_data_type":"HDR Dynamic Metadata SMPTE2094-40 (HDR10+)"}
            ]},
            {"codec_type":"video", "color_transfer":"smpte2084", "side_data_list":[{"side_data_type":"Mastering display metadata"}]},
            {"codec_type":"video", "color_transfer":"arib-std-b67"},
            {"codec_type":"video", "side_data_list":[{"dv_profile":8, "dv_bl_signal_compatibility_id":257}]}
        ]}))?;
        let types: Vec<_> = facts
            .tracks
            .iter()
            .filter_map(|t| t.video_range_type.as_deref())
            .collect();
        assert_eq!(
            types,
            [
                "DOVIWithHDR10",
                "DOVIWithHLG",
                "DOVI",
                "HDR10Plus",
                "HDR10",
                "HLG",
                "DOVI"
            ]
        );
        assert_eq!(facts.tracks[0].dv_profile, Some(7));
        assert_eq!(facts.tracks[0].dv_bl_signal_compatibility_id, Some(6));
        assert_eq!(facts.tracks[3].dynamic_range, Some(DynamicRange::Hdr10Plus));
        assert_eq!(facts.tracks[6].dv_bl_signal_compatibility_id, None);
        Ok(())
    }

    #[test]
    fn typed_dovi_without_compatibility_does_not_borrow_from_other_records() -> Result<(), String> {
        let facts = parse_ffprobe(&json!({"streams": [
            {"codec_type":"video", "color_transfer":"smpte2084", "side_data_list":[
                {"side_data_type":"DOVI configuration record", "dv_profile":8, "dv_level":1},
                {"dv_bl_signal_compatibility_id":4}
            ]},
            {"codec_type":"video", "side_data_list":[{"dv_profile":5}]}
        ]}))?;
        assert_eq!(facts.tracks[0].video_range_type.as_deref(), Some("DOVI"));
        assert_eq!(facts.tracks[0].dv_bl_signal_compatibility_id, None);
        assert_eq!(facts.tracks[1].dv_profile, Some(5));
        assert_eq!(facts.tracks[1].dv_bl_signal_compatibility_id, None);
        assert_eq!(
            facts.tracks[1].video_range_type.as_deref(),
            Some("DoviProfile5")
        );
        Ok(())
    }

    #[test]
    fn untyped_dovi_with_level_is_not_a_legacy_profile_only_record() -> Result<(), String> {
        let facts = parse_ffprobe(&json!({"streams": [
            {"codec_type":"video", "side_data_list":[{"dv_profile":8, "dv_level":4}]}
        ]}))?;
        let track = &facts.tracks[0];
        assert_eq!(track.video_range_type.as_deref(), Some("DOVI"));
        assert_eq!(track.dv_profile, Some(8));
        assert_eq!(track.dv_bl_signal_compatibility_id, None);
        Ok(())
    }

    #[test]
    fn imports_ffmpeg_atmos_and_joc_profiles_and_preserves_plain_audio() -> Result<(), String> {
        let facts = parse_ffprobe(&json!({"streams": [
            {"codec_type":"audio", "codec_name":"truehd", "profile":"Dolby TrueHD + Dolby Atmos"},
            {"codec_type":"audio", "codec_name":"eac3", "profile":"Dolby Digital Plus + Dolby Atmos"},
            {"codec_type":"audio", "codec_name":"eac3", "profile":"E-AC-3 JOC"},
            {"codec_type":"audio", "codec_name":"truehd", "profile":"TrueHD (non-Atmos)"},
            {"codec_type":"audio", "codec_name":"eac3", "profile":"E-AC-3 without JOC"},
            {"codec_type":"audio", "codec_name":"eac3"},
            {"codec_type":"audio", "codec_name":"TrueHD"},
            {"codec_type":"audio", "codec_name":"E-AC-3", "profile":"unknown"},
            {"codec_type":"audio", "codec_name":"aac"},
            {"codec_type":"audio", "codec_name":"aac", "profile":"LC"}
        ]}))?;
        let profiles: Vec<_> = facts
            .tracks
            .iter()
            .map(|t| (t.profile.as_deref(), t.is_atmos))
            .collect();
        assert_eq!(
            profiles,
            [
                (Some("TrueHD Atmos"), Some(true)),
                (Some("DDP Atmos"), Some(true)),
                (Some("DDP Atmos"), Some(true)),
                (Some("TrueHD (non-Atmos)"), Some(false)),
                (Some("E-AC-3 without JOC"), Some(false)),
                (None, None),
                (None, None),
                (Some("unknown"), None),
                (None, Some(false)),
                (Some("LC"), Some(false)),
            ]
        );
        Ok(())
    }

    #[test]
    fn parse_ffprobe_extracts_video_and_audio_bit_rates_and_mkv_bps_fallback() {
        let payload = json!({
            "streams": [
                {
                    "index": 0,
                    "codec_type": "video",
                    "codec_name": "h264",
                    "width": 1920,
                    "height": 1080,
                    "bit_rate": "8500000"
                },
                {
                    "index": 1,
                    "codec_type": "audio",
                    "codec_name": "dts",
                    "channels": 6,
                    "tags": {
                        "BPS": "1536000"
                    }
                },
                {
                    "index": 2,
                    "codec_type": "video",
                    "codec_name": "hevc",
                    "width": 3840,
                    "height": 2160,
                    "tags": {
                        "bps": "18200000"
                    }
                }
            ],
            "format": {
                "format_name": "matroska,webm",
                "duration": "120.0",
                "size": "150000000"
            }
        });
        let facts = parse_ffprobe(&payload).unwrap();
        assert_eq!(facts.tracks.len(), 3);
        assert_eq!(facts.tracks[0].bit_rate, Some(8_500_000));
        assert_eq!(facts.tracks[1].bit_rate, Some(1_536_000));
        assert_eq!(facts.tracks[2].bit_rate, Some(18_200_000));
    }
}
