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
                let mut stream_dovi = None;
                if let Some(side_data) = obj.get("side_data_list").and_then(Value::as_array) {
                    for entry in side_data {
                        if let Some(p) = entry
                            .get("dv_profile")
                            .and_then(Value::as_u64)
                            .and_then(|v| u8::try_from(v).ok())
                        {
                            stream_dovi = Some(p);
                            break;
                        }
                    }
                }
                apply_video_range_classification(&mut ms, stream_dovi);
            }
            TrackKind::Audio => {
                ms.channels = strict_i32_field(obj, "channels");
                ms.sample_rate = obj.get("sample_rate").and_then(json_as_i32);
                ms.channel_layout = nonempty_str_field(obj, "channel_layout")
                    .map(str::to_string)
                    .or_else(|| channel_layout_label(ms.channels));
                ms.profile = nonempty_str_field(obj, "profile").map(str::to_string);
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
