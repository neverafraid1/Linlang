use super::*;

const AV_PROFILE_AAC_MAIN: std::ffi::c_int = 0;
pub(super) const AV_PROFILE_AAC_LOW: std::ffi::c_int = 1;
const AV_PROFILE_AAC_SSR: std::ffi::c_int = 2;
const AV_PROFILE_AAC_LTP: std::ffi::c_int = 3;
const AV_PROFILE_AAC_HE: std::ffi::c_int = 4;
const AV_PROFILE_AAC_LD: std::ffi::c_int = 22;
const AV_PROFILE_AAC_HE_V2: std::ffi::c_int = 28;
const AV_PROFILE_AAC_ELD: std::ffi::c_int = 38;
const AV_PROFILE_MPEG2_AAC_LOW: std::ffi::c_int = 128;
const AV_PROFILE_MPEG2_AAC_HE: std::ffi::c_int = 131;

const AV_PROFILE_DTS: std::ffi::c_int = 20;
const AV_PROFILE_DTS_ES: std::ffi::c_int = 30;
const AV_PROFILE_DTS_96_24: std::ffi::c_int = 40;
const AV_PROFILE_DTS_HD_HRA: std::ffi::c_int = 50;
pub(super) const AV_PROFILE_DTS_HD_MA: std::ffi::c_int = 60;
pub(super) const AV_PROFILE_DTS_HD_MA_X: std::ffi::c_int = 61;
const AV_PROFILE_DTS_HD_MA_IMAX: std::ffi::c_int = 62;
const AV_PROFILE_DTS_EXPRESS: std::ffi::c_int = 70;

const AV_PROFILE_H264_CONSTRAINED: std::ffi::c_int = 1 << 9;
const AV_PROFILE_H264_BASELINE: std::ffi::c_int = 66;
const AV_PROFILE_H264_CONSTRAINED_BASELINE: std::ffi::c_int =
    AV_PROFILE_H264_BASELINE | AV_PROFILE_H264_CONSTRAINED;
const AV_PROFILE_H264_MAIN: std::ffi::c_int = 77;
pub(super) const AV_PROFILE_H264_HIGH: std::ffi::c_int = 100;
const AV_PROFILE_H264_HIGH_10: std::ffi::c_int = 110;
const AV_PROFILE_H264_HIGH_422: std::ffi::c_int = 122;
const AV_PROFILE_H264_HIGH_444: std::ffi::c_int = 144;
const AV_PROFILE_H264_HIGH_444_PREDICTIVE: std::ffi::c_int = 244;

const AV_PROFILE_HEVC_MAIN: std::ffi::c_int = 1;
pub(super) const AV_PROFILE_HEVC_MAIN_10: std::ffi::c_int = 2;

const AAC_CODEC_ID_RAW: std::ffi::c_int =
    ffmpeg_sys_next::AVCodecID::AV_CODEC_ID_AAC as std::ffi::c_int;
const DTS_CODEC_ID_RAW: std::ffi::c_int =
    ffmpeg_sys_next::AVCodecID::AV_CODEC_ID_DTS as std::ffi::c_int;
const TRUEHD_CODEC_ID_RAW: std::ffi::c_int =
    ffmpeg_sys_next::AVCodecID::AV_CODEC_ID_TRUEHD as std::ffi::c_int;
const EAC3_CODEC_ID_RAW: std::ffi::c_int =
    ffmpeg_sys_next::AVCodecID::AV_CODEC_ID_EAC3 as std::ffi::c_int;
const H264_CODEC_ID_RAW: std::ffi::c_int =
    ffmpeg_sys_next::AVCodecID::AV_CODEC_ID_H264 as std::ffi::c_int;
const HEVC_CODEC_ID_RAW: std::ffi::c_int =
    ffmpeg_sys_next::AVCodecID::AV_CODEC_ID_HEVC as std::ffi::c_int;
pub(super) const NONE_CODEC_ID_RAW: std::ffi::c_int =
    ffmpeg_sys_next::AVCodecID::AV_CODEC_ID_NONE as std::ffi::c_int;

#[cfg(test)]
pub(super) fn audio_profile_name(
    codec_id: ffmpeg_sys_next::AVCodecID,
    profile: std::ffi::c_int,
) -> Option<&'static str> {
    audio_profile_name_raw(codec_id as std::ffi::c_int, profile)
}

fn audio_profile_name_raw(
    codec_id: std::ffi::c_int,
    profile: std::ffi::c_int,
) -> Option<&'static str> {
    match codec_id {
        TRUEHD_CODEC_ID_RAW if profile == ffmpeg_sys_next::AV_PROFILE_TRUEHD_ATMOS => {
            Some(TRUEHD_ATMOS)
        }
        EAC3_CODEC_ID_RAW if profile == ffmpeg_sys_next::AV_PROFILE_EAC3_DDP_ATMOS => {
            Some(DDP_ATMOS)
        }
        AAC_CODEC_ID_RAW => match profile {
            AV_PROFILE_AAC_MAIN => Some("Main"),
            AV_PROFILE_AAC_LOW => Some("LC"),
            AV_PROFILE_AAC_SSR => Some("SSR"),
            AV_PROFILE_AAC_LTP => Some("LTP"),
            AV_PROFILE_AAC_HE => Some("HE-AAC"),
            AV_PROFILE_AAC_HE_V2 => Some("HE-AACv2"),
            AV_PROFILE_AAC_LD => Some("LD"),
            AV_PROFILE_AAC_ELD => Some("ELD"),
            AV_PROFILE_MPEG2_AAC_LOW => Some("MPEG-2 LC"),
            AV_PROFILE_MPEG2_AAC_HE => Some("MPEG-2 HE-AAC"),
            _ => None,
        },
        DTS_CODEC_ID_RAW => match profile {
            AV_PROFILE_DTS_HD_MA => Some("DTS-HD MA"),
            AV_PROFILE_DTS_HD_MA_X | AV_PROFILE_DTS_HD_MA_IMAX => Some("DTS:X"),
            AV_PROFILE_DTS_HD_HRA => Some("DTS-HD HRA"),
            AV_PROFILE_DTS_ES => Some("DTS-ES"),
            AV_PROFILE_DTS_96_24 => Some("DTS 96/24"),
            AV_PROFILE_DTS_EXPRESS => Some("DTS Express"),
            AV_PROFILE_DTS => Some("DTS"),
            _ => None,
        },
        _ => None,
    }
}

fn audio_bit_depth_raw(codec_id: std::ffi::c_int, profile: std::ffi::c_int) -> Option<i32> {
    if codec_id == DTS_CODEC_ID_RAW
        && matches!(
            profile,
            AV_PROFILE_DTS_HD_MA | AV_PROFILE_DTS_HD_MA_X | AV_PROFILE_DTS_HD_MA_IMAX
        )
    {
        Some(24)
    } else {
        None
    }
}

fn video_profile_name_raw(
    codec_id: std::ffi::c_int,
    profile: std::ffi::c_int,
) -> Option<&'static str> {
    match codec_id {
        H264_CODEC_ID_RAW => match profile {
            AV_PROFILE_H264_BASELINE => Some("Baseline"),
            AV_PROFILE_H264_CONSTRAINED_BASELINE => Some("Constrained Baseline"),
            AV_PROFILE_H264_MAIN => Some("Main"),
            AV_PROFILE_H264_HIGH => Some("High"),
            AV_PROFILE_H264_HIGH_10 => Some("High 10"),
            AV_PROFILE_H264_HIGH_422 => Some("High 4:2:2"),
            AV_PROFILE_H264_HIGH_444 | AV_PROFILE_H264_HIGH_444_PREDICTIVE => {
                Some("High 4:4:4 Predictive")
            }
            _ => None,
        },
        HEVC_CODEC_ID_RAW => match profile {
            AV_PROFILE_HEVC_MAIN => Some("Main"),
            AV_PROFILE_HEVC_MAIN_10 => Some("Main 10"),
            _ => None,
        },
        _ => None,
    }
}

pub(super) fn pixel_format_bit_depth(pix_fmt: std::ffi::c_int) -> Option<i32> {
    if pix_fmt < 0 {
        return None;
    }
    unsafe extern "C" {
        // `AVCodecParameters::format` stores `enum AVPixelFormat` as a C `int`.
        // Binding the parameter as `c_int` avoids transmuting arbitrary integers
        // into Rust's `AVPixelFormat` enum; `av_pix_fmt_desc_get` bounds-checks
        // and returns NULL for unknown/invalid values.
        #[link_name = "av_pix_fmt_desc_get"]
        fn av_pix_fmt_desc_get_raw(
            pix_fmt: std::ffi::c_int,
        ) -> *const ffmpeg_sys_next::AVPixFmtDescriptor;
    }
    // SAFETY: `av_pix_fmt_desc_get` returns either NULL or a pointer to a
    // static `AVPixFmtDescriptor` whose `name` is a static NUL-terminated string.
    unsafe {
        let desc = av_pix_fmt_desc_get_raw(pix_fmt);
        let name_ptr = desc.as_ref()?.name;
        if name_ptr.is_null() {
            return None;
        }
        std::ffi::CStr::from_ptr(name_ptr)
            .to_str()
            .ok()
            .and_then(pixel_bit_depth)
    }
}

/// Read a C `enum` field through a raw pointer as `c_int` without materializing
/// a Rust `enum` value or `&AVCodecParameters` reference (corrupt container VUI
/// bytes such as H.273 8-bit color codes 0..=255 can exceed `ffmpeg-sys-next`
/// enum variants).
pub(super) unsafe fn read_c_enum_as_int<T>(field_ptr: *const T) -> std::ffi::c_int {
    const {
        assert!(
            std::mem::size_of::<T>() == std::mem::size_of::<std::ffi::c_int>(),
            "FFmpeg C enum size must match c_int"
        );
    }
    // SAFETY: Caller passes the address of a 4-byte C enum field inside a valid
    // FFmpeg struct; reading as `c_int` avoids Rust enum discriminant UB.
    unsafe { field_ptr.cast::<std::ffi::c_int>().read_unaligned() }
}

unsafe fn known_color_label(ptr: *const std::ffi::c_char) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    // SAFETY: Caller passes the result of `av_color_*_name`, which is either NULL
    // or a static NUL-terminated ASCII string.
    let name = unsafe { std::ffi::CStr::from_ptr(ptr) }.to_str().ok()?;
    (!name.is_empty()
        && !name.eq_ignore_ascii_case("unknown")
        && !name.eq_ignore_ascii_case("reserved"))
    .then(|| name.to_string())
}

pub(super) fn positive_bitrate_i32(raw: i64) -> Option<i32> {
    (raw > 0).then(|| i32::try_from(raw).unwrap_or(i32::MAX))
}

pub(super) unsafe fn populate_video_stream_params(
    ms: &mut Track,
    params: *const ffmpeg_sys_next::AVCodecParameters,
) {
    if params.is_null() {
        return;
    }
    unsafe extern "C" {
        #[link_name = "av_color_transfer_name"]
        fn av_color_transfer_name_raw(color_trc: std::ffi::c_int) -> *const std::ffi::c_char;
        #[link_name = "av_color_primaries_name"]
        fn av_color_primaries_name_raw(primaries: std::ffi::c_int) -> *const std::ffi::c_char;
        #[link_name = "av_color_space_name"]
        fn av_color_space_name_raw(space: std::ffi::c_int) -> *const std::ffi::c_char;
        #[link_name = "av_color_range_name"]
        fn av_color_range_name_raw(range: std::ffi::c_int) -> *const std::ffi::c_char;
    }
    // SAFETY: `params` is a valid non-null `AVCodecParameters` pointer. All C enum
    // fields are read as raw `c_int` via `addr_of!` without creating `&AVCodecParameters`,
    // and FFmpeg's `av_color_*_name` functions bounds-check `(unsigned)val < NB`.
    unsafe {
        let width = (*params).width;
        let height = (*params).height;
        let codec_id = read_c_enum_as_int(std::ptr::addr_of!((*params).codec_id));
        let profile = (*params).profile;
        let level = (*params).level;
        let format = (*params).format;
        let bit_rate = (*params).bit_rate;
        let bits_per_raw_sample = (*params).bits_per_raw_sample;
        let color_trc = read_c_enum_as_int(std::ptr::addr_of!((*params).color_trc));
        let color_primaries = read_c_enum_as_int(std::ptr::addr_of!((*params).color_primaries));
        let color_space = read_c_enum_as_int(std::ptr::addr_of!((*params).color_space));
        let color_range = read_c_enum_as_int(std::ptr::addr_of!((*params).color_range));

        ms.width = (width > 0).then_some(width);
        ms.height = (height > 0).then_some(height);
        ms.profile = video_profile_name_raw(codec_id, profile).map(str::to_string);
        ms.level = codec_level(level);
        ms.bit_rate = positive_bitrate_i32(bit_rate);
        ms.bit_depth = pixel_format_bit_depth(format)
            .or_else(|| (bits_per_raw_sample > 0).then_some(bits_per_raw_sample));
        ms.color_transfer = known_color_label(av_color_transfer_name_raw(color_trc));
        ms.color_primaries = known_color_label(av_color_primaries_name_raw(color_primaries));
        ms.color_space = known_color_label(av_color_space_name_raw(color_space));
        ms.color_range = known_color_label(av_color_range_name_raw(color_range));
    }
}

pub(super) unsafe fn populate_audio_stream_params(
    ms: &mut Track,
    params: *const ffmpeg_sys_next::AVCodecParameters,
) {
    if params.is_null() {
        return;
    }
    // SAFETY: `params` is a valid non-null `AVCodecParameters` pointer; `codec_id`
    // is read as raw `c_int` without forming `&AVCodecParameters`.
    unsafe {
        let nb_channels = (*params).ch_layout.nb_channels;
        let sample_rate = (*params).sample_rate;
        let codec_id = read_c_enum_as_int(std::ptr::addr_of!((*params).codec_id));
        let profile = (*params).profile;
        let bit_rate = (*params).bit_rate;
        let bits_per_raw_sample = (*params).bits_per_raw_sample;

        ms.channels = (nb_channels > 0).then_some(nb_channels);
        ms.sample_rate = (sample_rate > 0).then_some(sample_rate);
        ms.channel_layout = channel_layout_label(ms.channels);
        let name = audio_profile_name_raw(codec_id, profile);
        ms.is_atmos = Some(matches!(name, Some(TRUEHD_ATMOS | DDP_ATMOS)));
        ms.profile = name.map(str::to_string);
        ms.bit_rate = positive_bitrate_i32(bit_rate);
        ms.bit_depth = audio_bit_depth_raw(codec_id, profile)
            .or_else(|| (bits_per_raw_sample > 0).then_some(bits_per_raw_sample));
    }
}
