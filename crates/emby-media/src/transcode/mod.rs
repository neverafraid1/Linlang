//! Transcode manager — manages FFmpeg subprocess lifecycle.
//!
//! Key design decisions:
//! - `kill_on_drop(true)` on all child processes prevents zombie processes
//! - Direct streams expose child stdout as a byte stream
//! - Active tasks tracked in a DashMap for cancellation support

mod hls;
mod lifecycle;
pub use lifecycle::ShutdownReport;
mod playlist;
pub use playlist::PlaylistOutcome;
mod process;
mod reaper;
mod segment;
mod stream;
pub use stream::TranscodeControl;

use process::*;
use reaper::*;

use std::collections::HashMap;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::Duration;

use crate::error::{MediaError, MediaResult};
use bytes::Bytes;
use dashmap::DashMap;
use emby_core::concurrency::{DynamicGate, DynamicGatePermit, KeyedAsyncLocks};
use futures_util::Stream;
use tokio::io::AsyncReadExt;
use tokio::process::{Child, ChildStderr};
use tokio::sync::{Notify, RwLock, watch};
use tokio_util::io::ReaderStream;
use tracing::{debug, error, warn};
use uuid::Uuid;

use crate::command::{TranscodeParams, build_hls_output_args, build_stream_output_args};
use crate::hardware::{HardwareAccelerationCapabilities, HardwareSelection};
use crate::playback::plan::PlaybackPlan;
use crate::process::media_command;
use crate::strm::{redact_media_url, redact_media_urls_in_text};

/// Authoritative lifecycle outcome of an FFmpeg child process, published
/// atomically by its owner task in `track_child`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessOutcome {
    Running,
    Succeeded,
    Cancelled,
    Failed {
        reason: String,
        hardware_fallback_eligible: bool,
    },
}

impl ProcessOutcome {
    pub fn is_finished(&self) -> bool {
        !matches!(self, Self::Running)
    }

    pub fn failed_reason(&self) -> Option<&str> {
        match self {
            Self::Failed { reason, .. } => Some(reason.as_str()),
            _ => None,
        }
    }

    pub fn hardware_fallback_eligible(&self) -> bool {
        matches!(
            self,
            Self::Failed {
                hardware_fallback_eligible: true,
                ..
            }
        )
    }
}

/// Identifies the exact failed hardware HLS generation so a delayed software
/// fallback can verify under the session lock that it was not superseded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HlsFallbackTarget {
    pub(crate) generation: Uuid,
    pub(crate) storage_id: String,
}

/// Authenticated session and device identity for starting a direct/progressive transcode.
#[derive(Debug, Clone)]
pub struct StreamStartTarget {
    pub session_id: String,
    pub auth_session_id: String,
    pub device_id: String,
    pub item_id: String,
    pub user_id: Option<Uuid>,
}

/// Authenticated session and device identity for starting an HLS transcode.
#[derive(Debug, Clone)]
pub struct HlsStartTarget {
    pub session_id: String,
    pub auth_session_id: String,
    pub device_id: String,
    pub item_id: String,
    pub user_id: String,
}

/// Metadata about an active transcode task.
#[derive(Debug, Clone)]
pub struct TranscodeTaskInfo {
    pub session_id: String,
    pub auth_session_id: String,
    pub user_id: Option<Uuid>,
    pub device_id: String,
    pub item_id: String,
    pub plan: PlaybackPlan,
    generation: Uuid,
}

fn caller_mismatch(
    owner_user_id: Option<Uuid>,
    owner_device_id: &str,
    caller_user_id: Uuid,
    caller_device_id: &str,
) -> bool {
    let device_differs = !owner_device_id.is_empty() && owner_device_id != caller_device_id;
    // A nil API-key identity is a caller in its own right, never a wildcard.
    let user_differs = owner_user_id.unwrap_or_else(Uuid::nil) != caller_user_id;
    device_differs || user_differs
}

struct ProcessControl {
    generation: Uuid,
    cancel_tx: watch::Sender<bool>,
    outcome_rx: watch::Receiver<ProcessOutcome>,
}

#[derive(Debug, Clone)]
struct ProgressiveFallbackReservation {
    generation: Uuid,
    auth_session_id: String,
    user_id: Option<Uuid>,
    device_id: String,
    item_id: String,
}

struct ProgressiveFallbackGuard<'a> {
    manager: &'a TranscodeManager,
    session_id: String,
    generation: Uuid,
}

impl Drop for ProgressiveFallbackGuard<'_> {
    fn drop(&mut self) {
        if self
            .manager
            .progressive_fallbacks
            .remove_if(&self.session_id, |_, r| r.generation == self.generation)
            .is_some()
        {
            self.manager.transcode_ended_notify.notify_waiters();
        }
    }
}

/// The live process and retained HLS directories can belong to different
/// generations of the same play session.
#[derive(Default)]
struct StopTargets {
    active_generation: Option<Uuid>,
    fallback_generation: Option<Uuid>,
    outputs: Vec<HlsOutputTarget>,
}

struct HlsOutputTarget {
    storage_id: String,
    output_dir: PathBuf,
    generation: Uuid,
}

/// Cancels the backing FFmpeg process when Axum drops a direct-transcode body
/// after the client disconnects. This also covers a stalled remote input that
/// would not notice the closed stdout pipe until it produced another packet.
struct CancelOnDropStream<S> {
    inner: S,
    cancel_tx: watch::Sender<bool>,
}

impl<S> Stream for CancelOnDropStream<S>
where
    S: Stream + Unpin,
{
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

impl<S> Drop for CancelOnDropStream<S> {
    fn drop(&mut self) {
        let _ = self.cancel_tx.send(true);
    }
}

pub use emby_core::hls::HlsRequestMetadata;
struct HlsSegmentName<'a> {
    storage_id: &'a str,
    file_name: &'a str,
}

impl<'a> HlsSegmentName<'a> {
    fn parse(file_name: &'a str) -> Option<Self> {
        let (storage_id, _) = file_name.split_once('_')?;
        (storage_id.len() == 32
            && storage_id.bytes().all(|b| b.is_ascii_hexdigit())
            && !file_name.contains(['/', '\\']))
        .then_some(Self {
            storage_id,
            file_name,
        })
    }
}

struct HlsAccessContext {
    auth_session_id: String,
    device_id: String,
    item_id: String,
    user_id: String,
    requested_item_id: String,
    media_source_id: Option<String>,
    catalog_epoch: AtomicU64,
    access_epoch: AtomicU64,
}

impl HlsAccessContext {
    #[cfg(all(test, unix))]
    fn new(
        device_id: String,
        item_id: String,
        user_id: String,
        meta: HlsRequestMetadata,
    ) -> Arc<Self> {
        Self::with_auth_session(String::new(), device_id, item_id, user_id, meta)
    }

    fn with_auth_session(
        auth_session_id: String,
        device_id: String,
        item_id: String,
        user_id: String,
        meta: HlsRequestMetadata,
    ) -> Arc<Self> {
        Arc::new(Self {
            auth_session_id,
            device_id,
            item_id,
            user_id,
            requested_item_id: meta.requested_item_id,
            media_source_id: meta.media_source_id,
            catalog_epoch: AtomicU64::new(meta.catalog_epoch),
            access_epoch: AtomicU64::new(meta.access_epoch),
        })
    }

    fn refresh_epochs(&self, access: u64, catalog: u64) {
        // A slower validation must not roll back a newer one.
        self.access_epoch.fetch_max(access, Ordering::AcqRel);
        self.catalog_epoch.fetch_max(catalog, Ordering::AcqRel);
    }

    fn request_snapshot(&self) -> HlsRequestMetadata {
        HlsRequestMetadata {
            requested_item_id: self.requested_item_id.clone(),
            media_source_id: self.media_source_id.clone(),
            catalog_epoch: self.catalog_epoch.load(Ordering::Acquire),
            access_epoch: self.access_epoch.load(Ordering::Acquire),
        }
    }

    fn matches(&self, meta: &HlsRequestMetadata) -> bool {
        self.requested_item_id == meta.requested_item_id
            && self.media_source_id == meta.media_source_id
            && self.catalog_epoch.load(Ordering::Acquire) == meta.catalog_epoch
            && self.access_epoch.load(Ordering::Acquire) == meta.access_epoch
    }
}

#[derive(Clone)]
struct HlsOutputInfo {
    session_id: String,
    generation: Uuid,
    access: Arc<HlsAccessContext>,
    plan: PlaybackPlan,
    output_dir: PathBuf,
    last_access_unix: Arc<AtomicI64>,
    completed_at_unix: Arc<AtomicI64>,
    completed_successfully: Arc<AtomicBool>,
}

enum DirectStreamState {
    Streaming,
    AwaitingExit(Pin<Box<dyn std::future::Future<Output = ProcessOutcome> + Send>>),
    Finished,
}

async fn wait_for_final_outcome(mut rx: watch::Receiver<ProcessOutcome>) -> ProcessOutcome {
    let waited = tokio::time::timeout(
        Duration::from_secs(2),
        rx.wait_for(ProcessOutcome::is_finished),
    )
    .await
    .map(|res| res.map(|outcome| outcome.clone()));
    match waited {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(_)) => rx.borrow().clone(),
        Err(_) => ProcessOutcome::Failed {
            reason: "Timed out waiting for FFmpeg exit status".into(),
            hardware_fallback_eligible: false,
        },
    }
}

/// Byte stream backed by a direct-transcode FFmpeg child's stdout.
/// Dropping the stream cancels the child. On stdout EOF, the stream checks the
/// process owner's authoritative `ProcessOutcome` and yields an `io::Error` if
/// FFmpeg exited non-zero without cancellation so HTTP chunked transfer aborts
/// cleanly instead of emitting a valid `0\r\n\r\n` terminator.
pub struct DirectTranscodeStream {
    first: Option<std::io::Result<Bytes>>,
    inner: CancelOnDropStream<ReaderStream<tokio::process::ChildStdout>>,
    outcome_rx: watch::Receiver<ProcessOutcome>,
    state: DirectStreamState,
}

impl DirectTranscodeStream {
    /// Wait briefly for the backing FFmpeg process to publish its final
    /// `ProcessOutcome`.
    pub async fn wait_for_outcome(&mut self, timeout: Duration) -> ProcessOutcome {
        let _ = tokio::time::timeout(
            timeout,
            self.outcome_rx.wait_for(ProcessOutcome::is_finished),
        )
        .await;
        self.outcome_rx.borrow().clone()
    }

    /// Wait briefly for the backing FFmpeg process to finish reaping and
    /// return `true` only when it exited non-zero without being cancelled.
    pub async fn wait_for_unexpected_failure(&mut self, timeout: Duration) -> bool {
        self.wait_for_outcome(timeout)
            .await
            .failed_reason()
            .is_some()
    }
}

impl Stream for DirectTranscodeStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(first) = self.first.take() {
            return Poll::Ready(Some(first));
        }
        loop {
            match &mut self.state {
                DirectStreamState::Finished => return Poll::Ready(None),
                DirectStreamState::Streaming => match Pin::new(&mut self.inner).poll_next(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Some(item)) => return Poll::Ready(Some(item)),
                    Poll::Ready(None) => {
                        let outcome = self.outcome_rx.borrow().clone();
                        match outcome {
                            ProcessOutcome::Failed { reason, .. } => {
                                self.state = DirectStreamState::Finished;
                                return Poll::Ready(Some(Err(std::io::Error::other(reason))));
                            }
                            ProcessOutcome::Succeeded | ProcessOutcome::Cancelled => {
                                self.state = DirectStreamState::Finished;
                                return Poll::Ready(None);
                            }
                            ProcessOutcome::Running => {
                                let rx = self.outcome_rx.clone();
                                self.state = DirectStreamState::AwaitingExit(Box::pin(
                                    wait_for_final_outcome(rx),
                                ));
                            }
                        }
                    }
                },
                DirectStreamState::AwaitingExit(fut) => match fut.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(outcome) => {
                        self.state = DirectStreamState::Finished;
                        return match outcome {
                            ProcessOutcome::Failed { reason, .. } => {
                                Poll::Ready(Some(Err(std::io::Error::other(reason))))
                            }
                            ProcessOutcome::Succeeded
                            | ProcessOutcome::Cancelled
                            | ProcessOutcome::Running => Poll::Ready(None),
                        };
                    }
                },
            }
        }
    }
}

/// Owner and generation captured before a catalog or ACL revalidation.
#[derive(Debug, Clone)]
pub struct HlsSegmentOwnerMeta {
    generation: Uuid,
    pub storage_id: String,
    pub session_id: String,
    pub item_id: String,
    pub request_meta: HlsRequestMetadata,
    pub plan: PlaybackPlan,
}

#[derive(Clone)]
struct HlsSessionInfo {
    storage_id: String,
    generation: Uuid,
    access: Arc<HlsAccessContext>,
    params: TranscodeParams,
    /// True when this session was started via runtime HW-to-software fallback.
    /// Subsequent playlist refreshes keep reusing this software session even
    /// while global hardware acceleration remains enabled.
    fell_back_to_software: bool,
    playlist_path: PathBuf,
    outcome_tx: watch::Sender<ProcessOutcome>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HlsParamsMatchMode {
    /// Full equality on all fields (accounting for `fell_back_to_software`).
    Full,
    /// Fast in-memory playlist refresh: skips source-probe-derived fields and
    /// clears candidate hardware selection when the tracked session is `AudioOnly`.
    FastReuse,
    /// Read-only `HEAD` probe: ignores `play_session_id`.
    IgnorePlaySessionId,
}

impl HlsSessionInfo {
    fn handle(&self, plan: &PlaybackPlan) -> HlsSessionHandle {
        HlsSessionHandle {
            plan: plan.clone(),
            generation: self.generation,
            storage_id: self.storage_id.clone(),
            playlist_path: self.playlist_path.clone(),
            outcome_rx: self.outcome_tx.subscribe(),
        }
    }

    fn matches_params(&self, candidate: &TranscodeParams, mode: HlsParamsMatchMode) -> bool {
        let TranscodeParams {
            input,
            logical_input,
            content_revision,
            tracks,
            video_codec,
            audio_codec,
            max_width,
            max_height,
            video_bitrate,
            enforce_video_bitrate_ceiling,
            audio_bitrate,
            audio_channels,
            audio_sample_rate,
            container,
            start_time_secs,
            video_stream_index,
            audio_stream_index,
            hw_accel,
            hw_gpu_scale,
            source_video_codec,
            source_video_bit_depth,
            source_video_profile,
            video_preset,
            video_constant_rate_factor,
            video_use_abr_mode,
            video_thread_count,
            video_profile_limit,
            video_x264_options,
            hls_segment_duration,
            hls_timestamp_map,
            play_session_id,
            copy_timestamps,
        } = &self.params;

        let mut cand_hw = (candidate.hw_accel, candidate.hw_gpu_scale);
        if mode == HlsParamsMatchMode::FastReuse
            && *tracks == crate::playback::plan::TrackInventory::AudioOnly
        {
            cand_hw = (None, None);
        }
        if self.fell_back_to_software {
            cand_hw = (*hw_accel, *hw_gpu_scale);
        }

        let source_matches = mode == HlsParamsMatchMode::FastReuse
            || (input == &candidate.input
                && logical_input == &candidate.logical_input
                && *content_revision == candidate.content_revision
                && *tracks == candidate.tracks
                && source_video_codec == &candidate.source_video_codec
                && *source_video_bit_depth == candidate.source_video_bit_depth
                && source_video_profile == &candidate.source_video_profile);

        let session_matches = mode == HlsParamsMatchMode::IgnorePlaySessionId
            || play_session_id == &candidate.play_session_id;

        source_matches
            && session_matches
            && (*hw_accel, *hw_gpu_scale) == cand_hw
            && video_codec == &candidate.video_codec
            && audio_codec == &candidate.audio_codec
            && *max_width == candidate.max_width
            && *max_height == candidate.max_height
            && *video_bitrate == candidate.video_bitrate
            && *enforce_video_bitrate_ceiling == candidate.enforce_video_bitrate_ceiling
            && *audio_bitrate == candidate.audio_bitrate
            && *audio_channels == candidate.audio_channels
            && *audio_sample_rate == candidate.audio_sample_rate
            && container == &candidate.container
            && *start_time_secs == candidate.start_time_secs
            && *video_stream_index == candidate.video_stream_index
            && *audio_stream_index == candidate.audio_stream_index
            && video_preset == &candidate.video_preset
            && *video_constant_rate_factor == candidate.video_constant_rate_factor
            && *video_use_abr_mode == candidate.video_use_abr_mode
            && *video_thread_count == candidate.video_thread_count
            && video_profile_limit == &candidate.video_profile_limit
            && video_x264_options == &candidate.video_x264_options
            && *hls_segment_duration == candidate.hls_segment_duration
            && *hls_timestamp_map == candidate.hls_timestamp_map
            && *copy_timestamps == candidate.copy_timestamps
    }
}

/// Handle returned when an HLS transcode session starts or is reused.
/// `outcome_rx` transitions away from `ProcessOutcome::Running` as soon as the
/// backing FFmpeg process exits so callers waiting for the playlist fail fast.
#[derive(Debug, Clone)]
pub struct HlsSessionHandle {
    // A refresh may request hardware but reuse a software or audio-only plan.
    pub plan: PlaybackPlan,
    pub(super) generation: Uuid,
    pub(super) storage_id: String,
    pub playlist_path: PathBuf,
    pub outcome_rx: watch::Receiver<ProcessOutcome>,
}

impl HlsSessionHandle {
    pub fn fallback_target(&self) -> HlsFallbackTarget {
        HlsFallbackTarget {
            generation: self.generation,
            storage_id: self.storage_id.clone(),
        }
    }
}

const HLS_IDLE_RETENTION: Duration = Duration::from_secs(30 * 60);
const FAILED_HLS_IDLE_RETENTION: Duration = Duration::from_secs(60);
// An active HLS client requests a segment every few seconds. If no segment or
// matching playlist has been touched for this long, the client has gone away
// or FFmpeg is stuck before producing output. Release the scarce transcode
// slot instead of retaining it forever.
const ACTIVE_HLS_IDLE_TIMEOUT: Duration = Duration::from_secs(2 * 60);
const FFMPEG_STDERR_TAIL_LIMIT: usize = 32 * 1024;

pub(super) fn monotonic_now_secs(base: tokio::time::Instant) -> i64 {
    i64::try_from(
        tokio::time::Instant::now()
            .saturating_duration_since(base)
            .as_secs(),
    )
    .unwrap_or(i64::MAX - 1)
    .saturating_add(1)
}

pub(super) fn parses_to_item_id(raw: &str, expected: i64) -> bool {
    raw.trim().parse::<i64>() == Ok(expected)
}

pub(super) fn matches_item_id_set(raw: &str, ids: &std::collections::HashSet<i64>) -> bool {
    raw.trim().parse::<i64>().is_ok_and(|id| ids.contains(&id))
}

/// Manages active FFmpeg transcode processes.
pub struct TranscodeManager {
    /// Monotonic origin used for virtual-time-safe HLS idle/expiry timestamps.
    pub(super) clock_base: tokio::time::Instant,
    /// Active tasks: play_session_id → task info
    pub active_tasks: Arc<DashMap<String, TranscodeTaskInfo>>,
    /// Cancellation handles for active FFmpeg child processes.
    process_controls: Arc<DashMap<String, ProcessControl>>,
    /// Pending progressive HW -> SW fallback reservations keyed by play session ID.
    progressive_fallbacks: Arc<DashMap<String, ProgressiveFallbackReservation>>,
    /// Opaque HLS storage id -> output ownership and lifecycle metadata.
    hls_outputs: Arc<DashMap<String, HlsOutputInfo>>,
    /// Current HLS output per client play session.  A media playlist is
    /// fetched repeatedly by HLS clients, so this prevents every refresh from
    /// spawning a replacement FFmpeg process.
    hls_sessions: Arc<DashMap<String, HlsSessionInfo>>,
    /// Serializes direct/HLS starts and stops within a play session. Weak
    /// entries expire automatically when cancelled or finished requests drop.
    session_locks: Arc<KeyedAsyncLocks<String>>,
    /// Keep snapshots from observing a partially published generation across
    /// the process and HLS maps. Held only for synchronous registry updates.
    registry_lock: Mutex<()>,
    /// Admission gate closed at the start of `shutdown_all()`. Checked inside
    /// `registry_lock` both when reserving a launch and before publishing a child.
    shutting_down: AtomicBool,
    /// Count of launches that passed admission and have not yet either
    /// published their child or exited/cleaned up.
    in_flight_launches: AtomicUsize,
    /// Wakes `shutdown_all()` once `in_flight_launches` drains to zero.
    launches_drained: Notify,
    /// Starts a single output reaper lazily from the first HLS request.
    hls_reaper_started: Arc<AtomicBool>,
    /// Wakes the HLS reaper whenever a new output directory is tracked or an
    /// active HLS process exits early with failure, so the reaper sleeps until
    /// the exact earliest expiry deadline with zero idle polling.
    hls_reaper_notify: Arc<Notify>,
    #[cfg(test)]
    pub(super) reaper_wakeups: Arc<AtomicUsize>,
    /// Notifies subscribers whenever a new transcode process starts.
    transcode_started_notify: Arc<Notify>,
    /// Notifies subscribers whenever a transcode process exits or is cancelled/detached.
    transcode_ended_notify: Arc<Notify>,
    /// Shared dynamic capacity across direct-stream and HLS FFmpeg processes.
    transcode_slots: Arc<DynamicGate>,
    /// Path to the ffmpeg binary fixed at startup.
    ffmpeg_path: PathBuf,
    /// One backend selected by the startup/runtime self-test. `None` keeps the
    /// complete transcode chain on the CPU.
    hardware_acceleration: Arc<RwLock<Option<HardwareAccelerationCapabilities>>>,
    /// Directory for HLS segment files
    transcode_dir: PathBuf,
}

impl TranscodeManager {
    pub fn new(ffmpeg_path: impl Into<PathBuf>, transcode_dir: impl Into<PathBuf>) -> Self {
        Self::with_max_concurrent(ffmpeg_path, transcode_dir, 5)
    }

    pub fn with_max_concurrent(
        ffmpeg_path: impl Into<PathBuf>,
        transcode_dir: impl Into<PathBuf>,
        max_concurrent_transcodes: usize,
    ) -> Self {
        Self {
            clock_base: tokio::time::Instant::now(),
            active_tasks: Arc::new(DashMap::new()),
            process_controls: Arc::new(DashMap::new()),
            progressive_fallbacks: Arc::new(DashMap::new()),
            hls_outputs: Arc::new(DashMap::new()),
            hls_sessions: Arc::new(DashMap::new()),
            session_locks: Arc::new(KeyedAsyncLocks::default()),
            registry_lock: Mutex::new(()),
            shutting_down: AtomicBool::new(false),
            in_flight_launches: AtomicUsize::new(0),
            launches_drained: Notify::new(),
            hls_reaper_started: Arc::new(AtomicBool::new(false)),
            hls_reaper_notify: Arc::new(Notify::new()),
            #[cfg(test)]
            reaper_wakeups: Arc::new(AtomicUsize::new(0)),
            transcode_started_notify: Arc::new(Notify::new()),
            transcode_ended_notify: Arc::new(Notify::new()),
            transcode_slots: Arc::new(DynamicGate::new(max_concurrent_transcodes)),
            ffmpeg_path: ffmpeg_path.into(),
            hardware_acceleration: Arc::new(RwLock::new(None)),
            transcode_dir: transcode_dir.into(),
        }
    }

    pub(super) fn now_secs(&self) -> i64 {
        monotonic_now_secs(self.clock_base)
    }

    /// Subscribe to notifications emitted whenever a new transcode process starts.
    pub fn subscribe_transcode_started(&self) -> Arc<Notify> {
        Arc::clone(&self.transcode_started_notify)
    }

    /// Subscribe to notifications emitted whenever a transcode process exits or
    /// an HLS transcode session is cancelled/detached.
    pub fn subscribe_transcode_ended(&self) -> Arc<Notify> {
        Arc::clone(&self.transcode_ended_notify)
    }

    /// Returns `true` when `version_id` currently has an active progressive or
    /// HLS FFmpeg process, a pending progressive hardware-to-software fallback,
    /// or a tracked HLS session whose FFmpeg process is still running or whose
    /// output is within the recent active segment-access window.
    pub fn is_version_transcoding(&self, version_id: i64) -> bool {
        if version_id <= 0 {
            return false;
        }
        if self
            .active_tasks
            .iter()
            .any(|entry| parses_to_item_id(&entry.value().item_id, version_id))
        {
            return true;
        }
        if self
            .progressive_fallbacks
            .iter()
            .any(|entry| parses_to_item_id(&entry.value().item_id, version_id))
        {
            return true;
        }
        let now_secs = self.now_secs();
        let active_window_secs = ACTIVE_HLS_IDLE_TIMEOUT.as_secs() as i64;
        self.hls_sessions.iter().any(|entry| {
            let session = entry.value();
            if !parses_to_item_id(&session.access.item_id, version_id)
                && !parses_to_item_id(&session.access.requested_item_id, version_id)
            {
                return false;
            }
            if !session.outcome_tx.borrow().is_finished() {
                return true;
            }
            self.hls_outputs
                .get(&session.storage_id)
                .is_some_and(|output| {
                    let completed_at = output.completed_at_unix.load(Ordering::Acquire);
                    completed_at <= 0
                        || (output.completed_successfully.load(Ordering::Acquire)
                            && now_secs
                                .saturating_sub(output.last_access_unix.load(Ordering::Relaxed))
                                < active_window_secs)
                })
        })
    }

    fn acquire_transcode_slot(&self) -> MediaResult<DynamicGatePermit> {
        self.transcode_slots
            .try_acquire()
            .ok_or_else(transcode_capacity_error)
    }

    fn lock_registry(&self) -> MutexGuard<'_, ()> {
        self.registry_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn try_begin_launch(&self) -> MediaResult<LaunchGuard<'_>> {
        let _reg = self.lock_registry();
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(MediaError::ServiceUnavailable(
                "Server is shutting down; new transcodes are not accepted".into(),
            ));
        }
        self.in_flight_launches.fetch_add(1, Ordering::AcqRel);
        Ok(LaunchGuard { manager: self })
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    /// Return the effective `PlaybackPlan` of a tracked HLS session owned by
    /// `(user_id, device_id)` so fast-path playlist reuse enforces policy using
    /// the exact plan rather than raw query strings.
    pub fn hls_session_plan(
        &self,
        session_id: &str,
        user_id: &str,
        device_id: &str,
    ) -> Option<PlaybackPlan> {
        let session = self.hls_sessions.get(session_id)?;
        if session.access.user_id != user_id {
            return None;
        }
        let output = self.hls_outputs.get(&session.storage_id)?;
        (output.access.device_id == device_id).then(|| output.plan.clone())
    }

    async fn acquire_replacement_transcode_slot(&self) -> MediaResult<DynamicGatePermit> {
        self.transcode_slots
            .acquire_with_timeout(Duration::from_secs(2))
            .await
            .ok_or_else(transcode_capacity_error)
    }

    /// Called under the session lock, after checking ownership and playlist reuse.
    /// Both kinds of replacement must retire any retained VOD playlists and
    /// confirm the previous FFmpeg child actually exited before spawning a replacement.
    async fn begin_generation(
        &self,
        session_id: &str,
        device_id: &str,
        preserve_fallback: Option<Uuid>,
    ) -> MediaResult<DynamicGatePermit> {
        let mut snapshot = self.stop_snapshot(
            lifecycle::StopFilter {
                play_session_id: Some(session_id),
                device_id: Some(device_id),
                ..Default::default()
            },
            false,
        );
        let Some(mut targets) = snapshot.remove(session_id) else {
            return self.acquire_transcode_slot();
        };
        if preserve_fallback.is_some() && targets.fallback_generation == preserve_fallback {
            targets.fallback_generation = None;
        }
        if targets.active_generation.is_none()
            && targets.fallback_generation.is_none()
            && targets.outputs.is_empty()
        {
            return self.acquire_transcode_slot();
        }
        if !self.stop_locked(session_id, targets).await {
            return Err(MediaError::TranscodeError(
                "Previous transcode process did not exit in time".into(),
            ));
        }
        self.acquire_replacement_transcode_slot().await
    }

    /// Hot-updates the maximum concurrent transcode slots without restarting
    /// or interrupting active streams.
    pub fn set_max_concurrent(&self, max_concurrent_transcodes: usize) {
        self.transcode_slots.set_limit(max_concurrent_transcodes);
    }

    pub fn max_concurrent(&self) -> usize {
        self.transcode_slots.limit()
    }

    /// Infers the active playback method (`"DirectStream"` for remux-only copy
    /// sessions, `"Transcode"` otherwise) when an active FFmpeg task or live
    /// HLS VOD output exists for the given play session / device / item.
    pub fn active_play_method(
        &self,
        play_session_id: Option<&str>,
        device_id: &str,
        item_id: Option<&str>,
    ) -> Option<&'static str> {
        let play_session_id = play_session_id.map(str::trim).filter(|s| !s.is_empty());
        let device_id = device_id.trim();
        if play_session_id.is_none() && device_id.is_empty() {
            return None;
        }
        let matches_device_item = |device: &str, item: &str| {
            (device_id.is_empty() || device == device_id) && item_id.is_none_or(|id| item == id)
        };

        if let Some(ps_id) = play_session_id {
            if let Some(task) = self.active_tasks.get(ps_id)
                && matches_device_item(&task.device_id, &task.item_id)
            {
                return Some(task.plan.play_method());
            }
        } else {
            for entry in self.active_tasks.iter() {
                let task = entry.value();
                if matches_device_item(&task.device_id, &task.item_id) {
                    return Some(task.plan.play_method());
                }
            }
        }

        // An explicit PlaySessionId must also match the HLS output, even on the same device.
        for entry in self.hls_outputs.iter() {
            let out = entry.value();
            if play_session_id.is_none_or(|id| out.session_id == id)
                && matches_device_item(&out.access.device_id, &out.access.item_id)
                && (out.completed_at_unix.load(Ordering::Relaxed) == 0
                    || out.completed_successfully.load(Ordering::Relaxed))
            {
                return Some(out.plan.play_method());
            }
        }
        None
    }

    pub async fn refresh_hardware_acceleration(&self, preference: &str) {
        let preference = emby_core::config::normalize_hardware_acceleration(preference);
        let capabilities =
            crate::hardware::detect_hardware_acceleration(&self.ffmpeg_path, preference).await;
        match capabilities {
            Some(ref caps) => tracing::info!(
                backend = caps.backend.as_str(),
                codecs = ?caps.video_codecs,
                supports_gpu_scale = caps.supports_gpu_scale,
                "Hardware transcoding updated"
            ),
            None if preference == "none" => {
                tracing::info!("Hardware transcoding disabled via settings")
            }
            None => tracing::warn!(
                preference,
                "No usable hardware acceleration device found; software transcoding will be used"
            ),
        }
        self.set_hardware_acceleration(capabilities).await;
    }

    pub async fn set_hardware_acceleration(
        &self,
        capabilities: Option<HardwareAccelerationCapabilities>,
    ) {
        *self.hardware_acceleration.write().await = capabilities;
    }

    pub async fn hardware_backend_for_codec(
        &self,
        codec: &str,
    ) -> Option<crate::hardware::HardwareAcceleration> {
        let guard = self.hardware_acceleration.read().await;
        let caps = guard.as_ref()?;
        caps.supports_video_codec(codec).then_some(caps.backend)
    }

    pub async fn hardware_selection_for_codec(&self, codec: &str) -> Option<HardwareSelection> {
        let guard = self.hardware_acceleration.read().await;
        let caps = guard.as_ref()?;
        caps.selection_for_codec(codec)
    }

    pub async fn hardware_acceleration(&self) -> Option<HardwareAccelerationCapabilities> {
        self.hardware_acceleration.read().await.clone()
    }
}

pub(super) struct LaunchGuard<'a> {
    manager: &'a TranscodeManager,
}

impl Drop for LaunchGuard<'_> {
    fn drop(&mut self) {
        if self
            .manager
            .in_flight_launches
            .fetch_sub(1, Ordering::AcqRel)
            == 1
        {
            self.manager.launches_drained.notify_waiters();
        }
    }
}

fn transcode_capacity_error() -> MediaError {
    MediaError::TranscodeCapacity
}

#[cfg(test)]
#[cfg(unix)]
mod tests;
