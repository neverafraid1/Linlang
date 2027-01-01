use super::*;

pub(super) fn normalize_codec_name(name: &str) -> &str {
    match name.to_ascii_lowercase().as_str() {
        "dca" => "dts",
        "pgssub" | "hdmv_pgs_subtitle" => "PGSSUB",
        _ => name,
    }
}

pub(super) fn set_embedded_subtitle_delivery(stream: &mut Track) {
    let codec = stream.codec.as_deref().unwrap_or_default();
    let supported = crate::subtitle::embedded_delivery_extension(codec).is_some();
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

#[derive(Clone, Copy)]
pub(super) struct DoviConfInfo {
    pub dv_profile: u8,
    pub bl_compat_id: Option<u8>,
}

pub fn dovi_base_layer(id: Option<u8>) -> DynamicRange {
    match id {
        Some(1 | 6) => DynamicRange::DolbyVisionWithHdr10,
        Some(4) => DynamicRange::DolbyVisionWithHlg,
        _ => DynamicRange::DolbyVision,
    }
}

/// Only the compatibility ID identifies a Dolby Vision base layer. PQ alone
/// also occurs on streams without an HDR10-compatible base layer.
pub(super) fn apply_video_range_classification(
    ms: &mut Track,
    dovi: Option<DoviConfInfo>,
    hdr10_plus: bool,
) {
    ms.dv_profile = dovi.map(|conf| conf.dv_profile);
    ms.dv_bl_signal_compatibility_id = dovi.and_then(|conf| conf.bl_compat_id);
    let (range, label) = if let Some(conf) = dovi {
        let range = dovi_base_layer(conf.bl_compat_id);
        let label = match range {
            DynamicRange::DolbyVisionWithHdr10 => "DOVIWithHDR10",
            DynamicRange::DolbyVisionWithHlg => "DOVIWithHLG",
            _ => "DOVI",
        };
        (range, label)
    } else if hdr10_plus {
        (DynamicRange::Hdr10Plus, "HDR10Plus")
    } else {
        match ms
            .color_transfer
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("smpte2084" | "smpte428") => (DynamicRange::Hdr10, "HDR10"),
            Some("arib-std-b67") => (DynamicRange::HyperLogGamma, "HLG"),
            _ => {
                ms.dynamic_range = None;
                ms.video_range = Some("SDR".into());
                ms.video_range_type = Some("SDR".into());
                return;
            }
        }
    };
    ms.dynamic_range = Some(range);
    ms.video_range = Some("HDR".into());
    ms.video_range_type = Some(label.into());
}

pub(super) const TRUEHD_ATMOS: &str = "TrueHD Atmos";
pub(super) const DDP_ATMOS: &str = "DDP Atmos";

/// Sidecars and legacy streams can omit the profile even for Atmos tracks.
pub fn profile_rules_out_atmos(codec: &str, profile: Option<&str>) -> bool {
    let profile = profile.map(str::trim);
    match codec.to_ascii_lowercase().as_str() {
        "truehd" => profile.is_some_and(|p| p.eq_ignore_ascii_case("TrueHD (non-Atmos)")),
        "eac3" | "e-ac-3" | "ddp" => {
            profile.is_some_and(|p| p.eq_ignore_ascii_case("E-AC-3 without JOC"))
        }
        _ => true,
    }
}

pub fn atmos_profile(codec: &str, profile: &str) -> Option<&'static str> {
    let codec = codec.to_ascii_lowercase();
    let profile = profile.trim().to_ascii_lowercase();
    match (codec.as_str(), profile.as_str()) {
        ("truehd", "atmos" | "dolby atmos" | "truehd atmos" | "dolby truehd + dolby atmos") => {
            Some(TRUEHD_ATMOS)
        }
        (
            "eac3" | "e-ac-3" | "ddp",
            "atmos"
            | "dolby atmos"
            | "ddp atmos"
            | "eac3 atmos"
            | "e-ac-3 atmos"
            | "dolby digital plus + dolby atmos"
            | "joc"
            | "eac3 joc"
            | "e-ac-3 joc",
        ) => Some(DDP_ATMOS),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_classification_prioritizes_dovi_then_hdr10_plus_then_transfer() {
        for (id, plus, transfer, expected) in [
            (Some(1), true, "smpte2084", "DOVIWithHDR10"),
            (Some(6), false, "smpte2084", "DOVIWithHDR10"),
            (Some(4), false, "arib-std-b67", "DOVIWithHLG"),
            (Some(0), false, "smpte2084", "DOVI"),
            (Some(255), false, "smpte2084", "DOVI"),
            (None, true, "smpte2084", "HDR10Plus"),
            (None, false, "smpte2084", "HDR10"),
            (None, false, "arib-std-b67", "HLG"),
            (None, false, "bt709", "SDR"),
        ] {
            let mut track = Track {
                color_transfer: Some(transfer.into()),
                ..Default::default()
            };
            let dovi = id.map(|id| DoviConfInfo {
                dv_profile: 8,
                bl_compat_id: Some(id),
            });
            apply_video_range_classification(&mut track, dovi, plus);
            assert_eq!(track.video_range_type.as_deref(), Some(expected));
            assert_eq!(
                track.video_range.as_deref(),
                Some(if expected == "SDR" { "SDR" } else { "HDR" })
            );
        }
    }

    #[test]
    fn atmos_requires_the_matching_codec_and_profile() {
        for profile in ["TrueHD Atmos", "Dolby TrueHD + Dolby Atmos"] {
            assert_eq!(atmos_profile("truehd", profile), Some("TrueHD Atmos"));
        }
        for profile in [
            "DDP Atmos",
            "Dolby Digital Plus + Dolby Atmos",
            "E-AC-3 JOC",
            "EAC3 JOC",
        ] {
            assert_eq!(atmos_profile("eac3", profile), Some("DDP Atmos"));
        }
        assert_eq!(atmos_profile("E-AC-3", " joc "), Some("DDP Atmos"));
    }

    #[test]
    fn atmos_rejects_negated_and_mismatched_profiles() {
        for (codec, profile) in [
            ("truehd", "TrueHD (non-Atmos)"),
            ("eac3", "E-AC-3 without JOC"),
            ("eac3", "DDP Atmos disabled"),
            ("truehd", "TrueHD"),
            ("truehd", "JOC"),
            ("truehd", "DDP Atmos"),
            ("eac3", "TrueHD Atmos"),
            ("eac3", "Dolby Digital Plus"),
            ("aac", "Atmos"),
        ] {
            assert_eq!(atmos_profile(codec, profile), None, "{codec}: {profile}");
        }
    }
}
