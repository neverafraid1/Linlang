use super::*;

struct AvDictionary {
    ptr: *mut ffmpeg_sys_next::AVDictionary,
}

impl AvDictionary {
    fn new() -> Self {
        Self {
            ptr: std::ptr::null_mut(),
        }
    }

    fn set(&mut self, key: &str, value: &str) {
        let (Ok(c_key), Ok(c_val)) = (std::ffi::CString::new(key), std::ffi::CString::new(value))
        else {
            return;
        };
        // SAFETY: `self.ptr` is null or a valid `AVDictionary`; `av_dict_set` copies both C strings.
        unsafe {
            ffmpeg_sys_next::av_dict_set(&mut self.ptr, c_key.as_ptr(), c_val.as_ptr(), 0);
        }
    }

    fn as_mut_ptr(&mut self) -> *mut *mut ffmpeg_sys_next::AVDictionary {
        &mut self.ptr
    }
}

impl Drop for AvDictionary {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            // SAFETY: `self.ptr` is owned by `Self` and freed once on drop.
            unsafe {
                ffmpeg_sys_next::av_dict_free(&mut self.ptr);
            }
        }
    }
}

unsafe fn dict_get_str<'a>(
    dict: *const ffmpeg_sys_next::AVDictionary,
    key: &std::ffi::CStr,
) -> Option<&'a str> {
    if dict.is_null() {
        return None;
    }
    // SAFETY: `dict` is borrowed from a valid `AVStream` and `key` is NUL-terminated.
    unsafe {
        let entry = ffmpeg_sys_next::av_dict_get(dict, key.as_ptr(), std::ptr::null(), 0);
        if entry.is_null() || (*entry).value.is_null() {
            return None;
        }
        std::ffi::CStr::from_ptr((*entry).value).to_str().ok()
    }
}

struct ProbeInterruptState {
    deadline: std::time::Instant,
    timed_out: std::sync::atomic::AtomicBool,
    caller: Option<tokio::sync::oneshot::Sender<()>>,
}

unsafe extern "C" fn probe_interrupt_callback(opaque: *mut std::ffi::c_void) -> std::ffi::c_int {
    if opaque.is_null() {
        return 0;
    }
    // SAFETY: `opaque` points to a heap-pinned `ProbeInterruptState` that outlives
    // the `AVFormatContext` and is only dropped after `avformat_close_input`.
    let state = unsafe { &*opaque.cast::<ProbeInterruptState>() };
    if state.caller.as_ref().is_some_and(|tx| tx.is_closed()) {
        return 1;
    }
    if std::time::Instant::now() >= state.deadline {
        state
            .timed_out
            .store(true, std::sync::atomic::Ordering::Relaxed);
        1
    } else {
        0
    }
}

struct AvFormatInput {
    ctx: *mut ffmpeg_sys_next::AVFormatContext,
    _interrupt: Box<ProbeInterruptState>,
}

impl AvFormatInput {
    fn open(
        input: &str,
        error_path: &str,
        timeout: std::time::Duration,
        caller: Option<tokio::sync::oneshot::Sender<()>>,
        is_local: bool,
        mut options: Option<AvDictionary>,
    ) -> MediaResult<Self> {
        use std::sync::atomic::{AtomicBool, Ordering};

        let c_input = std::ffi::CString::new(input).map_err(|_| MediaError::MediaProbeError {
            path: error_path.to_string(),
            reason: "Invalid media path: interior NUL byte".into(),
        })?;

        let interrupt = Box::new(ProbeInterruptState {
            deadline: std::time::Instant::now() + timeout,
            timed_out: AtomicBool::new(false),
            caller,
        });

        // SAFETY: `avformat_alloc_context` allocates a fresh context; on `avformat_open_input`
        // failure FFmpeg frees `ctx` and sets it to NULL. `interrupt` remains at a stable heap
        // address inside `Self` until after `avformat_close_input` runs in `Drop`.
        unsafe {
            let mut ctx = ffmpeg_sys_next::avformat_alloc_context();
            if ctx.is_null() {
                return Err(MediaError::MediaProbeError {
                    path: error_path.to_string(),
                    reason: "avformat_alloc_context returned null".into(),
                });
            }
            (*ctx).interrupt_callback.callback = Some(probe_interrupt_callback);
            (*ctx).interrupt_callback.opaque = std::ptr::from_ref(&*interrupt)
                .cast_mut()
                .cast::<std::ffi::c_void>();

            let dict_ptr = options
                .as_mut()
                .map_or(std::ptr::null_mut(), AvDictionary::as_mut_ptr);
            let open_rc = ffmpeg_sys_next::avformat_open_input(
                &mut ctx,
                c_input.as_ptr(),
                std::ptr::null(),
                dict_ptr,
            );
            if open_rc < 0 {
                if !ctx.is_null() {
                    ffmpeg_sys_next::avformat_free_context(ctx);
                }
                // AVERROR(errno) is negative. Report only a missing local
                // input at open time, never an HTTP 404 or a stream-info error.
                if is_local
                    && !interrupt.timed_out.load(Ordering::Relaxed)
                    && open_rc.checked_neg().is_some_and(|code| {
                        std::io::Error::from_raw_os_error(code).kind()
                            == std::io::ErrorKind::NotFound
                    })
                {
                    return Err(MediaError::NotFound(error_path.to_owned()));
                }
                let err_msg = ffmpeg_error_string(open_rc);
                if interrupt.timed_out.load(Ordering::Relaxed) {
                    return Err(MediaError::ProbeTimeout {
                        path: error_path.to_owned(),
                        reason: format!("deadline {timeout:?} ({err_msg})"),
                    });
                }
                return Err(MediaError::MediaProbeError {
                    path: error_path.to_owned(),
                    reason: format!("Cannot open media: {err_msg}"),
                });
            }

            let guard = Self {
                ctx,
                _interrupt: interrupt,
            };
            let info_rc =
                ffmpeg_sys_next::avformat_find_stream_info(guard.ctx, std::ptr::null_mut());
            if info_rc < 0 {
                let err_msg = ffmpeg_error_string(info_rc);
                if guard._interrupt.timed_out.load(Ordering::Relaxed) {
                    return Err(MediaError::ProbeTimeout {
                        path: error_path.to_owned(),
                        reason: format!("deadline {timeout:?} ({err_msg})"),
                    });
                }
                return Err(MediaError::MediaProbeError {
                    path: error_path.to_owned(),
                    reason: format!("Cannot read stream info: {err_msg}"),
                });
            }
            Ok(guard)
        }
    }
}

impl Drop for AvFormatInput {
    fn drop(&mut self) {
        if !self.ctx.is_null() {
            // SAFETY: `self.ctx` was opened by `avformat_open_input` and is closed once here
            // before `self._interrupt` drops.
            unsafe {
                ffmpeg_sys_next::avformat_close_input(&mut self.ctx);
            }
        }
    }
}

fn ffmpeg_error_string(err: std::ffi::c_int) -> String {
    let mut buf = [0 as std::ffi::c_char; 128];
    // SAFETY: `buf` is a 128-byte stack buffer passed with its exact capacity.
    let rc = unsafe { ffmpeg_sys_next::av_strerror(err, buf.as_mut_ptr(), buf.len()) };
    if rc == 0 {
        // SAFETY: `av_strerror` guarantees NUL termination when returning 0.
        unsafe { std::ffi::CStr::from_ptr(buf.as_ptr()) }
            .to_string_lossy()
            .into_owned()
    } else {
        format!("AVERROR({err})")
    }
}

fn ensure_ffmpeg_network_initialized(error_path: &str) -> MediaResult<()> {
    static NETWORK_INIT: OnceLock<Result<(), std::ffi::c_int>> = OnceLock::new();
    let res = *NETWORK_INIT.get_or_init(|| {
        // SAFETY: `avformat_network_init` is thread-safe and initialized once per process.
        let rc = unsafe { ffmpeg_sys_next::avformat_network_init() };
        if rc < 0 { Err(rc) } else { Ok(()) }
    });
    res.map_err(|rc| MediaError::MediaProbeError {
        path: error_path.to_string(),
        reason: format!("ffmpeg network init failed: {}", ffmpeg_error_string(rc)),
    })
}

pub(super) fn codec_name_for_raw_id(codec_id: std::ffi::c_int) -> Option<String> {
    if codec_id == NONE_CODEC_ID_RAW || codec_id < 0 {
        return None;
    }
    unsafe extern "C" {
        #[link_name = "avcodec_get_name"]
        fn avcodec_get_name_raw(id: std::ffi::c_int) -> *const std::ffi::c_char;
    }
    // SAFETY: `avcodec_get_name` performs a static descriptor lookup and returns
    // `"unknown_codec"` for unrecognized integer IDs without opening a decoder.
    let raw = unsafe {
        let ptr = avcodec_get_name_raw(codec_id);
        if ptr.is_null() {
            return None;
        }
        std::ffi::CStr::from_ptr(ptr).to_str().ok()?
    };
    if raw.is_empty() || raw == "none" || raw == "unknown_codec" {
        return None;
    }
    Some(normalize_codec_name(raw).to_string())
}

fn rational_frame_rate(rate: ffmpeg_sys_next::AVRational) -> Option<f32> {
    if rate.den <= 0 || rate.num <= 0 {
        return None;
    }
    Some(rate.num as f32 / rate.den as f32)
}

/// Synchronous probe implementation — runs in a blocking thread.
pub fn probe_sync(input: &str, force_direct_http: bool) -> MediaResult<MediaFacts> {
    probe_sync_with_timeout(input, force_direct_http, MEDIA_PROBE_TIMEOUT, None)
}

/// Keep the permits until FFmpeg actually closes its input, including when
/// dropping the caller signals a remote read to stop via AVIOInterruptCB.
pub async fn probe_with_permits(
    input: String,
    remote: bool,
    permits: impl Send + 'static,
) -> MediaResult<MediaFacts> {
    let (caller, _owner) = remote.then(tokio::sync::oneshot::channel).unzip();
    tokio::task::spawn_blocking(move || {
        let _permits = permits;
        probe_sync_with_timeout(&input, remote, MEDIA_PROBE_TIMEOUT, caller)
    })
    .await
    .map_err(|e| MediaError::InternalError(format!("Probe task panicked: {e}")))?
}

pub(super) fn validate_probe_file(
    path: &std::path::Path,
    file: impl std::io::Read,
) -> MediaResult<()> {
    use std::io::Read;
    let mut header = Vec::new();
    file.take(crate::strm::LOCAL_HEADER_BYTES)
        .read_to_end(&mut header)?;
    crate::strm::validate_local_media(path, &header)
}

// runtime-guard: allow-blocking(native-probe-already-on-blocking-thread-or-isolated-worker)
fn validate_local_probe_input(input: &str) -> MediaResult<()> {
    let file = std::fs::File::open(input).map_err(|error| match error.kind() {
        std::io::ErrorKind::NotFound => MediaError::NotFound(input.to_owned()),
        _ => MediaError::IoError(error),
    })?;
    validate_probe_file(std::path::Path::new(input), file)
}

pub(super) fn probe_sync_with_timeout(
    input: &str,
    force_direct_http: bool,
    timeout: std::time::Duration,
    caller: Option<tokio::sync::oneshot::Sender<()>>,
) -> MediaResult<MediaFacts> {
    use ffmpeg_sys_next::AVMediaType;

    let error_path = if force_direct_http {
        redact_media_url(input)
    } else {
        input.to_string()
    };

    ensure_ffmpeg_network_initialized(&error_path)?;

    // Attach an `AVIOInterruptCB` deadline and explicit `protocol_whitelist` to
    // every probe (local, FUSE, SMB, and remote HTTP/RTSP/RTMP) so untrusted
    // playlists or non-allowlisted URI schemes can never access unintended
    // libavformat protocols and stalled reads abort cleanly.
    let options = if force_direct_http {
        let protocol =
            crate::strm::validate_remote_media_input(input).map_err(MediaError::ValidationError)?;
        let mut dict = AvDictionary::new();
        dict.set("http_proxy", "");
        dict.set(
            "protocol_whitelist",
            crate::strm::remote_protocol_whitelist(protocol),
        );
        // libavformat otherwise permits an infinite network read timeout.
        // A dead STRM origin would permanently occupy both a blocking thread
        // and one of the process-wide probe permits.
        if supports_rw_timeout(input) {
            dict.set("rw_timeout", REMOTE_IO_TIMEOUT_MICROS);
            dict.set("timeout", REMOTE_IO_TIMEOUT_MICROS);
        } else if matches!(protocol, RemoteProtocol::Rtsp) {
            dict.set("timeout", REMOTE_IO_TIMEOUT_MICROS);
        }
        Some(dict)
    } else {
        if crate::strm::is_remote_target(input) {
            return Err(MediaError::ValidationError(
                "Unsupported remote media protocol".into(),
            ));
        }
        validate_local_probe_input(input)?;
        let mut dict = AvDictionary::new();
        dict.set("protocol_whitelist", "file");
        dict.set("format_whitelist", crate::strm::LOCAL_MEDIA_FORMATS);
        Some(dict)
    };

    let format_input = AvFormatInput::open(
        input,
        &error_path,
        timeout,
        caller,
        !force_direct_http,
        options,
    )?;
    let ctx = format_input.ctx;

    let mut streams: Vec<Track> = Vec::new();

    // SAFETY: `ctx` is an open, initialized `AVFormatContext` valid for the lifetime of `format_input`.
    let raw_streams: &[*mut ffmpeg_sys_next::AVStream] = unsafe {
        let nb = (*ctx).nb_streams as usize;
        if nb == 0 || (*ctx).streams.is_null() {
            &[]
        } else {
            std::slice::from_raw_parts((*ctx).streams, nb)
        }
    };

    let attached_pic_flag = ffmpeg_sys_next::AV_DISPOSITION_ATTACHED_PIC as std::ffi::c_int;
    let default_flag = ffmpeg_sys_next::AV_DISPOSITION_DEFAULT as std::ffi::c_int;
    let forced_flag = ffmpeg_sys_next::AV_DISPOSITION_FORCED as std::ffi::c_int;

    for (stream_idx, &stream_ptr) in raw_streams.iter().enumerate() {
        if stream_ptr.is_null() {
            continue;
        }
        // SAFETY: `stream_ptr` is a non-null element of `ctx->streams`.
        let (codecpar_ptr, disposition, metadata_ptr, avg_rate, r_rate) = unsafe {
            (
                (*stream_ptr).codecpar.cast_const(),
                (*stream_ptr).disposition,
                (*stream_ptr).metadata.cast_const(),
                (*stream_ptr).avg_frame_rate,
                (*stream_ptr).r_frame_rate,
            )
        };
        if codecpar_ptr.is_null() {
            continue;
        }
        // SAFETY: `codecpar_ptr` belongs to `stream_ptr`; reading enum fields as
        // raw `c_int` avoids Rust enum validity UB on corrupt container headers.
        let (codec_type_raw, codec_id_raw) = unsafe {
            (
                read_c_enum_as_int(std::ptr::addr_of!((*codecpar_ptr).codec_type)),
                read_c_enum_as_int(std::ptr::addr_of!((*codecpar_ptr).codec_id)),
            )
        };

        const VIDEO_TYPE: std::ffi::c_int = AVMediaType::AVMEDIA_TYPE_VIDEO as std::ffi::c_int;
        const AUDIO_TYPE: std::ffi::c_int = AVMediaType::AVMEDIA_TYPE_AUDIO as std::ffi::c_int;
        const SUBTITLE_TYPE: std::ffi::c_int =
            AVMediaType::AVMEDIA_TYPE_SUBTITLE as std::ffi::c_int;
        const ATTACHMENT_TYPE: std::ffi::c_int =
            AVMediaType::AVMEDIA_TYPE_ATTACHMENT as std::ffi::c_int;
        const DATA_TYPE: std::ffi::c_int = AVMediaType::AVMEDIA_TYPE_DATA as std::ffi::c_int;

        let stream_type = match codec_type_raw {
            VIDEO_TYPE => TrackKind::Video,
            AUDIO_TYPE => TrackKind::Audio,
            SUBTITLE_TYPE => TrackKind::Subtitle,
            ATTACHMENT_TYPE => TrackKind::Attachment,
            DATA_TYPE => TrackKind::Data,
            _ => TrackKind::Unknown,
        };

        if (disposition & attached_pic_flag) != 0
            || matches!(stream_type, TrackKind::Data | TrackKind::Unknown)
        {
            continue;
        }

        let mut ms = Track {
            index: stream_idx as i32,
            kind: stream_type.clone(),
            codec: codec_name_for_raw_id(codec_id_raw),
            is_default: (disposition & default_flag) != 0,
            is_forced: (disposition & forced_flag) != 0,
            ..Default::default()
        };

        match stream_type {
            TrackKind::Video => {
                // SAFETY: `codecpar_ptr` is non-null and owned by `stream_ptr`.
                unsafe { populate_video_stream_params(&mut ms, codecpar_ptr) };
                ms.average_frame_rate = rational_frame_rate(avg_rate);
                ms.real_frame_rate = rational_frame_rate(r_rate);

                // SAFETY: Both pointers belong to the current open stream.
                let (dovi, hdr10_plus) = unsafe { video_side_data_from_codecpar(codecpar_ptr) };
                let dovi = dovi.or_else(|| {
                    // SAFETY: Tag values are parsed while the stream is alive.
                    let tag = |key| {
                        unsafe { dict_get_str(metadata_ptr, key) }?
                            .parse::<u8>()
                            .ok()
                    };
                    Some(DoviConfInfo {
                        dv_profile: tag(c"dv_profile")?,
                        bl_compat_id: tag(c"dv_bl_signal_compatibility_id"),
                    })
                });
                apply_video_range_classification(&mut ms, dovi, hdr10_plus);
            }
            TrackKind::Audio => {
                // SAFETY: `codecpar_ptr` is non-null and owned by `stream_ptr`.
                unsafe { populate_audio_stream_params(&mut ms, codecpar_ptr) };
            }
            TrackKind::Subtitle => {
                set_embedded_subtitle_delivery(&mut ms);
            }
            TrackKind::Attachment => {
                // SAFETY: `metadata_ptr` belongs to `stream_ptr` for this iteration.
                ms.title = unsafe { dict_get_str(metadata_ptr, c"filename") }.map(String::from);
                ms.display_title = ms.title.clone();
            }
            _ => {}
        }

        // SAFETY: `metadata_ptr` belongs to `stream_ptr` for this iteration.
        unsafe {
            if let Some(lang) = dict_get_str(metadata_ptr, c"language") {
                ms.language = Some(lang.to_string());
            }
            if let Some(title) = dict_get_str(metadata_ptr, c"title") {
                ms.title = Some(title.to_string());
            }
            if matches!(stream_type, TrackKind::Video | TrackKind::Audio) && ms.bit_rate.is_none() {
                ms.bit_rate = dict_get_str(metadata_ptr, c"BPS")
                    .and_then(|raw| raw.trim().parse::<i64>().ok())
                    .and_then(positive_bitrate_i32);
            }
        }

        streams.push(ms);
    }

    // Duration: ffmpeg AV_TIME_BASE = 1,000,000 (microseconds)
    // Emby ticks = 100 nanoseconds → multiply by 10
    let (duration_us, raw_bit_rate, container) = unsafe {
        let format_name = if !(*ctx).iformat.is_null() && !(*(*ctx).iformat).name.is_null() {
            std::ffi::CStr::from_ptr((*(*ctx).iformat).name)
                .to_str()
                .unwrap_or("")
        } else {
            ""
        };
        (
            (*ctx).duration,
            (*ctx).bit_rate,
            format_name.split(',').next().unwrap_or("").to_string(),
        )
    };
    let run_time_ticks = (duration_us > 0)
        .then(|| duration_us.checked_mul(10))
        .flatten();

    let size = if force_direct_http {
        // Read byte length directly from the already-opened libavformat
        // AVIOContext so remote STRM probes avoid an extra HTTP HEAD request.
        unsafe {
            let pb = (*ctx).pb;
            if !pb.is_null() {
                let s = ffmpeg_sys_next::avio_size(pb);
                (s > 0).then_some(s)
            } else {
                None
            }
        }
    } else {
        // runtime-guard: allow-blocking(spawn_blocking-media-probe)
        std::fs::metadata(input)
            .ok()
            .and_then(|metadata| i64::try_from(metadata.len()).ok())
    };

    let bitrate = if raw_bit_rate > 0 {
        i32::try_from(raw_bit_rate).ok()
    } else {
        size.zip(run_time_ticks)
            .and_then(|(s, ticks)| estimate_bitrate_from_size_and_ticks(s, ticks))
    };

    Ok(MediaFacts {
        container: Some(container),
        size,
        // SAFETY: the AVIO context is owned by the still-open input. Measure
        // bytes consumed by FFmpeg, excluding any unread socket buffers.
        #[cfg(test)]
        bytes_read: unsafe { (*ctx).pb.as_ref().map_or(0, |io| io.bytes_read) },
        run_time_ticks,
        bitrate,
        tracks: streams,
    })
}

/// `AVDOVIDecoderConfigurationRecord` has no fixed ABI size. Its first eight
/// bytes are version (two bytes), profile, level, RPU/EL/BL flags and BL ID.
fn parse_dovi_conf_bytes(bytes: &[u8]) -> Option<DoviConfInfo> {
    if bytes.len() < 3 {
        return None;
    }
    Some(DoviConfInfo {
        dv_profile: bytes[2],
        bl_compat_id: (bytes.len() >= 8).then(|| bytes[7]),
    })
}

/// HDR10+ can also occur exclusively on decoded frames. This container probe
/// only reports positive evidence from coded side data.
pub(super) unsafe fn video_side_data_from_codecpar(
    codecpar: *const ffmpeg_sys_next::AVCodecParameters,
) -> (Option<DoviConfInfo>, bool) {
    use ffmpeg_sys_next::AVPacketSideDataType::{
        AV_PKT_DATA_DOVI_CONF, AV_PKT_DATA_DYNAMIC_HDR10_PLUS,
    };

    // SAFETY: The caller owns a live non-null codecpar and its side data.
    // FFmpeg selects the requested type without materializing other C enum
    // discriminants in Rust. Only the bounded DV prefix is borrowed.
    unsafe {
        let count = (*codecpar).nb_coded_side_data;
        let side_data = (*codecpar).coded_side_data;
        if count <= 0 || side_data.is_null() {
            return (None, false);
        }
        let get = |kind| {
            ffmpeg_sys_next::av_packet_side_data_get(side_data, count, kind)
                .as_ref()
                .filter(|entry| !entry.data.is_null() && entry.size > 0)
        };
        let dovi = get(AV_PKT_DATA_DOVI_CONF).and_then(|entry| {
            parse_dovi_conf_bytes(std::slice::from_raw_parts(entry.data, entry.size.min(8)))
        });
        (dovi, get(AV_PKT_DATA_DYNAMIC_HDR10_PLUS).is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dovi_conf_uses_base_layer_id_at_offset_seven_not_level() {
        for (profile, id, range) in [
            (8, 1, DynamicRange::DolbyVisionWithHdr10),
            (7, 6, DynamicRange::DolbyVisionWithHdr10),
            (8, 4, DynamicRange::DolbyVisionWithHlg),
            (5, 0, DynamicRange::DolbyVision),
        ] {
            let bytes = [1, 0, profile, 9, 1, 0, 1, id, 0];
            for len in [8, 9] {
                let mut track = Track::default();
                apply_video_range_classification(
                    &mut track,
                    parse_dovi_conf_bytes(&bytes[..len]),
                    false,
                );
                assert_eq!(track.dv_profile, Some(profile));
                assert_eq!(track.dv_bl_signal_compatibility_id, Some(id));
                assert_eq!(track.dynamic_range.as_ref(), Some(&range));
            }
        }
    }

    #[test]
    fn truncated_dovi_conf_keeps_only_available_fields() {
        let bytes = [1, 0, 8, 4, 1, 0, 1];
        for len in 0..3 {
            assert!(parse_dovi_conf_bytes(&bytes[..len]).is_none());
        }
        for len in 3..=7 {
            let mut track = Track::default();
            apply_video_range_classification(
                &mut track,
                parse_dovi_conf_bytes(&bytes[..len]),
                false,
            );
            assert_eq!(track.dv_profile, Some(8));
            assert_eq!(track.dv_bl_signal_compatibility_id, None);
            assert_eq!(track.dynamic_range, Some(DynamicRange::DolbyVision));
        }
    }
}
