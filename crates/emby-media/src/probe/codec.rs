use super::*;

pub(super) fn normalize_codec_name(name: &str) -> &str {
    match name.to_ascii_lowercase().as_str() {
        "dca" => "dts",
        "pgssub" | "hdmv_pgs_subtitle" => "PGSSUB",
        _ => name,
    }
}

pub(super) fn set_embedded_subtitle_delivery(stream: &mut MediaStream) {
    let codec = stream.codec.as_deref().unwrap_or_default();
    let supported = crate::subtitle::embedded_delivery_extension(codec).is_some();
    stream.delivery_method = Some(SubtitleDeliveryMethod::Embed);
    stream.supports_external_stream = supported;
    stream.is_text_subtitle_stream =
        supported || matches!(codec.to_ascii_lowercase().as_str(), "ttml" | "smi" | "sami");
}

pub(super) fn channel_layout_label(channels: Option<i32>) -> Option<String> {
    match channels? {
        1 => Some("mono".into()),
        2 => Some("stereo".into()),
        6 => Some("5.1".into()),
        8 => Some("7.1".into()),
        _ => None,
    }
}

pub(super) fn codec_level(level: i32) -> Option<f64> {
    (level > 0).then_some(level as f64)
}

pub(super) fn pixel_bit_depth(pixel_format: &str) -> Option<i32> {
    let lower = pixel_format.to_ascii_lowercase();
    if lower.contains("p16") {
        Some(16)
    } else if lower.contains("p14") {
        Some(14)
    } else if lower.contains("p12") {
        Some(12)
    } else if lower.contains("p10") {
        Some(10)
    } else if lower.ends_with('p') || lower.contains("yuv420") || lower.contains("yuvj420") {
        Some(8)
    } else {
        None
    }
}

/// Derive Emby's `VideoRange` (`"HDR"` / `"SDR"`), `VideoRangeType`, and
/// `ExtendedVideoType` from color transfer characteristics and Dolby Vision profile.
pub(super) fn apply_video_range_classification(ms: &mut MediaStream, dovi_profile: Option<u8>) {
    if let Some(p) = dovi_profile {
        ms.video_range = Some("HDR".into());
        ms.video_range_type = Some(format!("DoviProfile{p}"));
        ms.extended_video_type = Some(emby_dto::enums::ExtendedVideoTypes::DolbyVision);
        return;
    }
    let transfer = ms
        .color_transfer
        .as_deref()
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    match transfer.as_str() {
        "smpte2084" | "smpte428" => {
            ms.video_range = Some("HDR".into());
            ms.video_range_type = Some("HDR10".into());
            ms.extended_video_type = Some(emby_dto::enums::ExtendedVideoTypes::Hdr10);
        }
        "arib-std-b67" => {
            ms.video_range = Some("HDR".into());
            ms.video_range_type = Some("HLG".into());
            ms.extended_video_type = Some(emby_dto::enums::ExtendedVideoTypes::HyperLogGamma);
        }
        _ => {
            ms.video_range = Some("SDR".into());
            ms.video_range_type = Some("SDR".into());
        }
    }
}
