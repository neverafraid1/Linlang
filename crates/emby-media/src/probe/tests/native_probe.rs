use super::*;

struct OwnedCodecParameters(*mut ffmpeg_sys_next::AVCodecParameters);

impl OwnedCodecParameters {
    fn new() -> Self {
        // SAFETY: `avcodec_parameters_alloc` returns a zero/default-initialized struct or NULL.
        let ptr = unsafe { ffmpeg_sys_next::avcodec_parameters_alloc() };
        assert!(!ptr.is_null(), "avcodec_parameters_alloc returned null");
        Self(ptr)
    }

    fn as_ptr(&self) -> *const ffmpeg_sys_next::AVCodecParameters {
        self.0
    }

    fn as_mut_ptr(&mut self) -> *mut ffmpeg_sys_next::AVCodecParameters {
        self.0
    }
}

impl Drop for OwnedCodecParameters {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` was allocated by `avcodec_parameters_alloc`.
            unsafe {
                ffmpeg_sys_next::avcodec_parameters_free(&mut self.0);
            }
        }
    }
}

#[test]
fn preserves_aac_lc_profile_and_positive_video_levels() {
    assert_eq!(
        audio_profile_name(
            ffmpeg_sys_next::AVCodecID::AV_CODEC_ID_AAC,
            AV_PROFILE_AAC_LOW
        ),
        Some("LC")
    );
    assert_eq!(
        audio_profile_name(
            ffmpeg_sys_next::AVCodecID::AV_CODEC_ID_DTS,
            AV_PROFILE_DTS_HD_MA_X
        ),
        Some("DTS:X")
    );
    assert_eq!(codec_level(41), Some(41.0));
    assert_eq!(codec_level(0), None);
}

#[tokio::test]
async fn probe_interrupt_callback_aborts_stalled_remote_and_expired_local_probes() {
    // 1. Remote stalled HTTP endpoint: accepts TCP connection, never sends bytes.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stall_server = tokio::spawn(async move {
        if let Ok((_socket, _)) = listener.accept().await {
            std::future::pending::<()>().await;
        }
    });
    let started = std::time::Instant::now();
    let url = format!("http://{addr}/stalled.mkv");
    let err = tokio::task::spawn_blocking(move || {
        probe_sync_with_timeout(&url, true, std::time::Duration::from_millis(200), None)
    })
    .await
    .unwrap()
    .unwrap_err();
    stall_server.abort();
    assert!(
        is_probe_timeout_error(&err),
        "expected probe timeout error, got: {err}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "interrupt callback should abort promptly, elapsed: {:?}",
        started.elapsed()
    );

    // 2. Local file with zero deadline hits `input_with_interrupt` immediately.
    let temp_file = std::env::temp_dir().join(format!(
        "linlang-probe-timeout-{}.bin",
        uuid::Uuid::new_v4()
    ));
    tokio::fs::write(&temp_file, vec![0_u8; 64 * 1024])
        .await
        .unwrap();
    let path_str = temp_file.to_string_lossy().into_owned();
    let local_err = tokio::task::spawn_blocking(move || {
        probe_sync_with_timeout(&path_str, false, std::time::Duration::ZERO, None)
    })
    .await
    .unwrap()
    .unwrap_err();
    let _ = tokio::fs::remove_file(&temp_file).await;
    assert!(
        is_probe_timeout_error(&local_err),
        "expected local probe timeout error, got: {local_err}"
    );
}

#[test]
fn extracts_video_stream_params_directly_from_codecpar() {
    use ffmpeg_sys_next as ffi;

    // 1. 8-bit SDR H.264 High @ L4.1
    let mut h264 = OwnedCodecParameters::new();
    unsafe {
        let p = h264.as_mut_ptr();
        (*p).codec_type = ffi::AVMediaType::AVMEDIA_TYPE_VIDEO;
        (*p).codec_id = ffi::AVCodecID::AV_CODEC_ID_H264;
        (*p).width = 1920;
        (*p).height = 1080;
        (*p).profile = AV_PROFILE_H264_HIGH;
        (*p).level = 41;
        (*p).bit_rate = 12_500_000;
        (*p).format = ffi::AVPixelFormat::AV_PIX_FMT_YUV420P as std::ffi::c_int;
        (*p).color_trc = ffi::AVColorTransferCharacteristic::AVCOL_TRC_BT709;
        (*p).color_primaries = ffi::AVColorPrimaries::AVCOL_PRI_BT709;
        (*p).color_space = ffi::AVColorSpace::AVCOL_SPC_BT709;
        (*p).color_range = ffi::AVColorRange::AVCOL_RANGE_MPEG;
    }
    let mut ms = Track::default();
    unsafe { populate_video_stream_params(&mut ms, h264.as_ptr()) };
    assert_eq!(ms.width, Some(1920));
    assert_eq!(ms.height, Some(1080));
    assert_eq!(ms.profile.as_deref(), Some("High"));
    assert_eq!(ms.level, Some(41.0));
    assert_eq!(ms.bit_rate, Some(12_500_000));
    assert_eq!(ms.bit_depth, Some(8));
    assert_eq!(ms.color_transfer.as_deref(), Some("bt709"));
    assert_eq!(ms.color_primaries.as_deref(), Some("bt709"));
    assert_eq!(ms.color_space.as_deref(), Some("bt709"));
    assert_eq!(ms.color_range.as_deref(), Some("tv"));

    // 2. 10-bit HDR10 HEVC Main 10 @ L5.1
    let mut hevc = OwnedCodecParameters::new();
    unsafe {
        let p = hevc.as_mut_ptr();
        (*p).codec_type = ffi::AVMediaType::AVMEDIA_TYPE_VIDEO;
        (*p).codec_id = ffi::AVCodecID::AV_CODEC_ID_HEVC;
        (*p).width = 3840;
        (*p).height = 2160;
        (*p).profile = AV_PROFILE_HEVC_MAIN_10;
        (*p).level = 153;
        (*p).format = ffi::AVPixelFormat::AV_PIX_FMT_YUV420P10LE as std::ffi::c_int;
        (*p).color_trc = ffi::AVColorTransferCharacteristic::AVCOL_TRC_SMPTE2084;
        (*p).color_primaries = ffi::AVColorPrimaries::AVCOL_PRI_BT2020;
        (*p).color_space = ffi::AVColorSpace::AVCOL_SPC_BT2020_NCL;
        (*p).color_range = ffi::AVColorRange::AVCOL_RANGE_MPEG;
    }
    let mut hdr_ms = Track::default();
    unsafe { populate_video_stream_params(&mut hdr_ms, hevc.as_ptr()) };
    apply_video_range_classification(&mut hdr_ms, None, false);
    assert_eq!(hdr_ms.width, Some(3840));
    assert_eq!(hdr_ms.height, Some(2160));
    assert_eq!(hdr_ms.profile.as_deref(), Some("Main 10"));
    assert_eq!(hdr_ms.level, Some(153.0));
    assert_eq!(hdr_ms.bit_depth, Some(10));
    assert_eq!(hdr_ms.color_transfer.as_deref(), Some("smpte2084"));
    assert_eq!(hdr_ms.color_primaries.as_deref(), Some("bt2020"));
    assert_eq!(hdr_ms.color_space.as_deref(), Some("bt2020nc"));
    assert_eq!(hdr_ms.color_range.as_deref(), Some("tv"));
    assert_eq!(hdr_ms.video_range.as_deref(), Some("HDR"));
    assert_eq!(hdr_ms.video_range_type.as_deref(), Some("HDR10"));
    assert_eq!(hdr_ms.dynamic_range, Some(DynamicRange::Hdr10));

    // 3. Unspecified dimensions/colors, unknown pixel format, and bits_per_raw_sample fallback
    let mut unknown = OwnedCodecParameters::new();
    unsafe {
        let p = unknown.as_mut_ptr();
        (*p).width = 0;
        (*p).height = -1;
        (*p).level = -99;
        (*p).format = 999_999;
        (*p).bits_per_raw_sample = 12;
        (*p).color_trc = ffi::AVColorTransferCharacteristic::AVCOL_TRC_UNSPECIFIED;
        (*p).color_primaries = ffi::AVColorPrimaries::AVCOL_PRI_UNSPECIFIED;
        (*p).color_space = ffi::AVColorSpace::AVCOL_SPC_UNSPECIFIED;
        (*p).color_range = ffi::AVColorRange::AVCOL_RANGE_UNSPECIFIED;
    }
    let mut unknown_ms = Track::default();
    unsafe { populate_video_stream_params(&mut unknown_ms, unknown.as_ptr()) };
    assert_eq!(unknown_ms.width, None);
    assert_eq!(unknown_ms.height, None);
    assert_eq!(unknown_ms.level, None);
    assert_eq!(unknown_ms.bit_rate, None);
    assert_eq!(unknown_ms.bit_depth, Some(12));
    assert_eq!(unknown_ms.color_transfer, None);
    assert_eq!(unknown_ms.color_primaries, None);
    assert_eq!(unknown_ms.color_space, None);
    assert_eq!(unknown_ms.color_range, None);
    assert_eq!(pixel_format_bit_depth(-1), None);
    assert_eq!(pixel_format_bit_depth(999_999), None);
}

#[test]
fn safely_handles_corrupt_vui_discriminants_and_dovi_side_data() {
    use ffmpeg_sys_next as ffi;

    // Corrupt container VUI bytes exceeding Rust enum discriminants
    let mut corrupt_vui = OwnedCodecParameters::new();
    unsafe {
        let p = corrupt_vui.as_mut_ptr();
        std::ptr::addr_of_mut!((*p).codec_id)
            .cast::<std::ffi::c_int>()
            .write(999_999);
        std::ptr::addr_of_mut!((*p).color_trc)
            .cast::<std::ffi::c_int>()
            .write(250);
        std::ptr::addr_of_mut!((*p).color_primaries)
            .cast::<std::ffi::c_int>()
            .write(251);
        std::ptr::addr_of_mut!((*p).color_space)
            .cast::<std::ffi::c_int>()
            .write(252);
        std::ptr::addr_of_mut!((*p).color_range)
            .cast::<std::ffi::c_int>()
            .write(-7);
    }
    let mut corrupt_ms = Track::default();
    unsafe { populate_video_stream_params(&mut corrupt_ms, corrupt_vui.as_ptr()) };
    assert_eq!(corrupt_ms.profile, None);
    assert_eq!(corrupt_ms.color_transfer, None);
    assert_eq!(corrupt_ms.color_primaries, None);
    assert_eq!(corrupt_ms.color_space, None);
    assert_eq!(corrupt_ms.color_range, None);
    assert_eq!(codec_name_for_raw_id(999_999), None);
    assert_eq!(codec_name_for_raw_id(-1), None);

    // 4. Dolby Vision configuration record side data on AVCodecParameters
    let mut dovi_record = [1_u8, 0, 8, 6];
    let mut side_data_entry = ffi::AVPacketSideData {
        data: dovi_record.as_mut_ptr(),
        size: dovi_record.len(),
        type_: ffi::AVPacketSideDataType::AV_PKT_DATA_DOVI_CONF,
    };
    let mut dovi_params = OwnedCodecParameters::new();
    unsafe {
        let p = dovi_params.as_mut_ptr();
        (*p).coded_side_data = &mut side_data_entry;
        (*p).nb_coded_side_data = 1;
        let (dovi, hdr10_plus) = video_side_data_from_codecpar(p);
        (*p).coded_side_data = std::ptr::null_mut();
        (*p).nb_coded_side_data = 0;
        assert_eq!(
            dovi.map(|conf| (conf.dv_profile, conf.bl_compat_id)),
            Some((8, None))
        );
        assert!(!hdr10_plus);
    }
}

#[test]
fn detects_hdr10_plus_on_codec_parameters() {
    use ffmpeg_sys_next as ffi;

    let mut params = OwnedCodecParameters::new();
    let mut data = [1_u8];
    let mut entry = ffi::AVPacketSideData {
        data: data.as_mut_ptr(),
        size: data.len(),
        type_: ffi::AVPacketSideDataType::AV_PKT_DATA_DYNAMIC_HDR10_PLUS,
    };
    // SAFETY: The borrowed side data is detached before the parameters are freed.
    let (dovi, hdr10_plus) = unsafe {
        let p = params.as_mut_ptr();
        (*p).coded_side_data = &mut entry;
        (*p).nb_coded_side_data = 1;
        let detected = video_side_data_from_codecpar(p);
        (*p).coded_side_data = std::ptr::null_mut();
        (*p).nb_coded_side_data = 0;
        detected
    };
    let mut track = Track::default();
    apply_video_range_classification(&mut track, dovi, hdr10_plus);
    assert_eq!(track.dynamic_range, Some(DynamicRange::Hdr10Plus));
}

#[test]
fn native_atmos_profiles_are_codec_specific() {
    use ffmpeg_sys_next::{self as ffi, AVCodecID::*};

    for (codec, profile, label) in [
        (
            AV_CODEC_ID_TRUEHD,
            ffi::AV_PROFILE_TRUEHD_ATMOS,
            Some("TrueHD Atmos"),
        ),
        (
            AV_CODEC_ID_EAC3,
            ffi::AV_PROFILE_EAC3_DDP_ATMOS,
            Some("DDP Atmos"),
        ),
        (AV_CODEC_ID_TRUEHD, -99, None),
        (AV_CODEC_ID_EAC3, -99, None),
        (AV_CODEC_ID_DTS, 30, Some("DTS-ES")),
    ] {
        let mut params = OwnedCodecParameters::new();
        let mut track = Track::default();
        assert_eq!(track.is_atmos, None);
        // SAFETY: This test owns the allocated parameters for the entire call.
        unsafe {
            (*params.as_mut_ptr()).codec_id = codec;
            (*params.as_mut_ptr()).profile = profile;
            populate_audio_stream_params(&mut track, params.as_ptr());
        }
        assert_eq!(track.profile.as_deref(), label);
        assert_eq!(
            track.is_atmos,
            Some(matches!(label, Some("TrueHD Atmos" | "DDP Atmos")))
        );
    }
}

#[test]
fn extracts_audio_stream_params_directly_from_codecpar() {
    use ffmpeg_sys_next as ffi;

    // 1. AAC LC stereo 48 kHz
    let mut aac = OwnedCodecParameters::new();
    unsafe {
        let p = aac.as_mut_ptr();
        (*p).codec_type = ffi::AVMediaType::AVMEDIA_TYPE_AUDIO;
        (*p).codec_id = ffi::AVCodecID::AV_CODEC_ID_AAC;
        (*p).profile = AV_PROFILE_AAC_LOW;
        (*p).ch_layout.nb_channels = 2;
        (*p).sample_rate = 48_000;
        (*p).bit_rate = 192_000;
        (*p).bits_per_raw_sample = 0;
    }
    let mut aac_ms = Track::default();
    unsafe { populate_audio_stream_params(&mut aac_ms, aac.as_ptr()) };
    assert_eq!(aac_ms.channels, Some(2));
    assert_eq!(aac_ms.sample_rate, Some(48_000));
    assert_eq!(aac_ms.channel_layout.as_deref(), Some("stereo"));
    assert_eq!(aac_ms.profile.as_deref(), Some("LC"));
    assert_eq!(aac_ms.bit_rate, Some(192_000));
    assert_eq!(aac_ms.bit_depth, None);

    // 2. DTS-HD MA 5.1 preserves profile-derived 24-bit depth
    let mut dts = OwnedCodecParameters::new();
    unsafe {
        let p = dts.as_mut_ptr();
        (*p).codec_type = ffi::AVMediaType::AVMEDIA_TYPE_AUDIO;
        (*p).codec_id = ffi::AVCodecID::AV_CODEC_ID_DTS;
        (*p).profile = AV_PROFILE_DTS_HD_MA;
        (*p).ch_layout.nb_channels = 6;
        (*p).sample_rate = 48_000;
        (*p).bits_per_raw_sample = 0;
    }
    let mut dts_ms = Track::default();
    unsafe { populate_audio_stream_params(&mut dts_ms, dts.as_ptr()) };
    assert_eq!(dts_ms.channels, Some(6));
    assert_eq!(dts_ms.sample_rate, Some(48_000));
    assert_eq!(dts_ms.channel_layout.as_deref(), Some("5.1"));
    assert_eq!(dts_ms.profile.as_deref(), Some("DTS-HD MA"));
    assert_eq!(dts_ms.bit_depth, Some(24));

    // 3. Lossless FLAC 7.1 96 kHz 24-bit uses bits_per_raw_sample fallback
    let mut flac = OwnedCodecParameters::new();
    unsafe {
        let p = flac.as_mut_ptr();
        (*p).codec_type = ffi::AVMediaType::AVMEDIA_TYPE_AUDIO;
        (*p).codec_id = ffi::AVCodecID::AV_CODEC_ID_FLAC;
        (*p).ch_layout.nb_channels = 8;
        (*p).sample_rate = 96_000;
        (*p).bits_per_raw_sample = 24;
    }
    let mut flac_ms = Track::default();
    unsafe { populate_audio_stream_params(&mut flac_ms, flac.as_ptr()) };
    assert_eq!(flac_ms.channels, Some(8));
    assert_eq!(flac_ms.sample_rate, Some(96_000));
    assert_eq!(flac_ms.channel_layout.as_deref(), Some("7.1"));
    assert_eq!(flac_ms.profile, None);
    assert_eq!(flac_ms.bit_depth, Some(24));

    // 4. Zero/unknown channel count and sample rate yield None
    let empty = OwnedCodecParameters::new();
    let mut empty_ms = Track::default();
    unsafe { populate_audio_stream_params(&mut empty_ms, empty.as_ptr()) };
    assert_eq!(empty_ms.channels, None);
    assert_eq!(empty_ms.sample_rate, None);
    assert_eq!(empty_ms.channel_layout, None);
    assert_eq!(empty_ms.profile, None);
    assert_eq!(empty_ms.bit_rate, None);
    assert_eq!(empty_ms.bit_depth, None);

    assert_eq!(positive_bitrate_i32(0), None);
    assert_eq!(positive_bitrate_i32(-1), None);
    assert_eq!(positive_bitrate_i32(384_000), Some(384_000));
    assert_eq!(
        positive_bitrate_i32(i64::from(i32::MAX) + 1),
        Some(i32::MAX)
    );
}

#[cfg(test)]
fn parse_env_flag(raw: Option<&str>) -> Option<bool> {
    let value = raw?.trim().to_ascii_lowercase();
    Some(!matches!(value.as_str(), "" | "0" | "false" | "no" | "off"))
}

#[cfg(test)]
fn fixtures_required_for_env(explicit: Option<&str>, ci: Option<&str>) -> bool {
    parse_env_flag(explicit)
        .or_else(|| parse_env_flag(ci))
        .unwrap_or(false)
}

#[cfg(test)]
fn require_native_probe_fixtures() -> bool {
    let explicit = std::env::var("LINLANG_REQUIRE_NATIVE_PROBE_FIXTURES").ok();
    let ci = std::env::var("CI").ok();
    fixtures_required_for_env(explicit.as_deref(), ci.as_deref())
}

#[test]
fn native_probe_fixture_requirement_respects_explicit_override_and_ci() {
    assert!(fixtures_required_for_env(Some("1"), None));
    assert!(fixtures_required_for_env(Some(" Yes "), Some("false")));
    for explicit in ["", "0", " FALSE ", "no", "Off"] {
        assert!(!fixtures_required_for_env(Some(explicit), Some("true")));
    }
    assert!(fixtures_required_for_env(None, Some("true")));
    assert!(!fixtures_required_for_env(None, None));
}

#[cfg(test)]
pub(super) fn ensure_ffmpeg_available() -> bool {
    match std::process::Command::new("ffmpeg")
        .arg("-version")
        .output()
    {
        Ok(out) if out.status.success() => true,
        _ if !require_native_probe_fixtures() => false,
        Ok(out) => panic!(
            "required ffmpeg -version failed (status: {}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        ),
        Err(err) => panic!("could not run required ffmpeg -version: {err}"),
    }
}

#[test]
fn probe_sync_extracts_h264_and_aac_metadata_from_real_mp4() {
    if !ensure_ffmpeg_available() {
        return;
    }

    let dir = std::env::temp_dir().join(format!(
        "linlang-probe-codecpar-mp4-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();

    let mp4_path = dir.join("sdr_clip.mp4");
    let mp4_status = std::process::Command::new("ffmpeg")
        .args([
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=blue:s=320x240:r=24:d=1",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000:duration=1",
            "-vf",
            "setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv",
            "-c:v",
            "libx264",
            "-profile:v",
            "high",
            "-level:v",
            "3.1",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-ac",
            "2",
            "-ar",
            "48000",
            "-shortest",
        ])
        .arg(&mp4_path)
        .output()
        .expect("ffmpeg should run");
    if !mp4_status.status.success() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    assert!(
        mp4_status.status.success(),
        "ffmpeg mp4 generation failed (status: {}): {}",
        mp4_status.status,
        String::from_utf8_lossy(&mp4_status.stderr)
    );

    let mp4_probe = probe_sync(&mp4_path.to_string_lossy(), false)
        .expect("probe_sync should succeed on generated mp4");
    assert!(media_info_facts_are_complete(
        false,
        mp4_probe.size.unwrap_or(0),
        contains_av_stream(&mp4_probe.tracks)
    ));
    assert!(mp4_probe.run_time_ticks.unwrap_or(0) > 0);
    assert!(mp4_probe.size.unwrap_or(0) > 0);

    let video = mp4_probe
        .tracks
        .iter()
        .find(|s| s.kind == TrackKind::Video)
        .expect("mp4 should have video stream");
    assert_eq!(video.codec.as_deref(), Some("h264"));
    assert_eq!(video.width, Some(320));
    assert_eq!(video.height, Some(240));
    assert_eq!(video.profile.as_deref(), Some("High"));
    assert_eq!(video.level, Some(31.0));
    assert_eq!(video.bit_depth, Some(8));
    assert_eq!(video.color_transfer.as_deref(), Some("bt709"));
    assert_eq!(video.color_primaries.as_deref(), Some("bt709"));
    assert_eq!(video.color_space.as_deref(), Some("bt709"));
    assert_eq!(video.color_range.as_deref(), Some("tv"));
    assert_eq!(video.video_range.as_deref(), Some("SDR"));
    assert!(
        video
            .average_frame_rate
            .is_some_and(|fps| (fps - 24.0).abs() < 0.5),
        "expected ~24fps, got {:?}",
        video.average_frame_rate
    );

    let audio = mp4_probe
        .tracks
        .iter()
        .find(|s| s.kind == TrackKind::Audio)
        .expect("mp4 should have audio stream");
    assert_eq!(audio.codec.as_deref(), Some("aac"));
    assert_eq!(audio.channels, Some(2));
    assert_eq!(audio.sample_rate, Some(48_000));
    assert_eq!(audio.channel_layout.as_deref(), Some("stereo"));
    assert_eq!(audio.profile.as_deref(), Some("LC"));
    assert_eq!(audio.bit_depth, None);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn probe_sync_extracts_hevc_hdr10_and_flac_metadata_from_real_mkv() {
    if !ensure_ffmpeg_available() {
        return;
    }

    let dir = std::env::temp_dir().join(format!(
        "linlang-probe-codecpar-mkv-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();

    let mkv_path = dir.join("hdr10_clip.mkv");
    let mkv_status = std::process::Command::new("ffmpeg")
        .args([
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=red:s=320x240:r=25:d=0.5",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=channel_layout=5.1:sample_rate=48000",
            "-t",
            "0.5",
            "-vf",
            "setparams=color_primaries=bt2020:color_trc=smpte2084:colorspace=bt2020nc:range=tv",
            "-c:v",
            "libx265",
            "-x265-params",
            "log-level=error",
            "-pix_fmt",
            "yuv420p10le",
            "-c:a",
            "flac",
            "-sample_fmt",
            "s32",
            "-bits_per_raw_sample",
            "24",
        ])
        .arg(&mkv_path)
        .output()
        .expect("ffmpeg should run");
    if !mkv_status.status.success() {
        let stderr = String::from_utf8_lossy(&mkv_status.stderr).into_owned();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            !require_native_probe_fixtures(),
            "ffmpeg HDR10 HEVC+FLAC mkv generation failed (status: {}): {stderr}",
            mkv_status.status
        );
        return;
    }

    let mkv_probe = probe_sync(&mkv_path.to_string_lossy(), false)
        .expect("probe_sync should succeed on generated HDR10 mkv");
    assert_eq!(mkv_probe.container.as_deref(), Some("matroska"));

    let hdr_video = mkv_probe
        .tracks
        .iter()
        .find(|s| s.kind == TrackKind::Video)
        .expect("mkv should have video stream");
    assert_eq!(hdr_video.codec.as_deref(), Some("hevc"));
    assert_eq!(hdr_video.width, Some(320));
    assert_eq!(hdr_video.height, Some(240));
    assert_eq!(hdr_video.profile.as_deref(), Some("Main 10"));
    assert_eq!(hdr_video.bit_depth, Some(10));
    assert_eq!(hdr_video.color_transfer.as_deref(), Some("smpte2084"));
    assert_eq!(hdr_video.color_primaries.as_deref(), Some("bt2020"));
    assert_eq!(hdr_video.color_space.as_deref(), Some("bt2020nc"));
    assert_eq!(hdr_video.color_range.as_deref(), Some("tv"));
    assert_eq!(hdr_video.video_range.as_deref(), Some("HDR"));
    assert_eq!(hdr_video.video_range_type.as_deref(), Some("HDR10"));
    assert_eq!(hdr_video.dynamic_range, Some(DynamicRange::Hdr10));

    let flac_audio = mkv_probe
        .tracks
        .iter()
        .find(|s| s.kind == TrackKind::Audio)
        .expect("mkv should have audio stream");
    assert_eq!(flac_audio.codec.as_deref(), Some("flac"));
    assert_eq!(flac_audio.channels, Some(6));
    assert_eq!(flac_audio.sample_rate, Some(48_000));
    assert_eq!(flac_audio.channel_layout.as_deref(), Some("5.1"));
    assert_eq!(flac_audio.bit_depth, Some(24));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn missing_local_input_preserves_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("vanished.mkv");
    let path = missing.to_str().unwrap();
    assert!(matches!(probe_sync(path, false), Err(MediaError::NotFound(p)) if p == path));
}
