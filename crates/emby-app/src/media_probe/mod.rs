//! Sidecar compatibility, probe scheduling and persistence projection.
mod manual;
pub(crate) use manual::ManualProbe;
pub use manual::media_source_for_probe;
mod parse;
mod pipeline;
mod sidecar;
use emby_dto::enums::{MediaProtocol, MediaSourceType, MediaStreamType, SubtitleDeliveryMethod};
use emby_dto::media_source::{MediaSourceInfo, MediaStream};
use emby_media::probe::{
    DynamicRange, MediaFacts, Track, TrackKind, estimate_bitrate_from_size_and_ticks,
    media_info_facts_are_complete,
};
use emby_media::{MediaError, MediaResult, strm::MediaSource};
pub use parse::*;
pub use pipeline::*;
use serde_json::Value;
pub use sidecar::*;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, OnceLock},
};
use tokio::sync::{OwnedMutexGuard, Semaphore};
const MAX_MEDIAINFO_SIDECAR_BYTES: u64 = 4 * 1024 * 1024;

static PROBE_ITEM_LOCKS: LazyLock<emby_core::concurrency::KeyedAsyncLocks<i64>> =
    LazyLock::new(emby_core::concurrency::KeyedAsyncLocks::default);

pub(crate) async fn lock_item_probe(item_id: i64) -> OwnedMutexGuard<()> {
    PROBE_ITEM_LOCKS.lock_owned(item_id).await
}
/// Extracted media information from a probe operation.
#[derive(Debug, Clone)]
pub struct ProbeResult {
    pub source_info: MediaSourceInfo,
    // Only live probes publish a mirror, and only after the guarded DB write.
    mirror: Option<(emby_core::settings::MediaInfoPersistMode, PathBuf)>,
}

fn contains_av_stream(streams: &[MediaStream]) -> bool {
    streams.iter().any(|stream| {
        matches!(
            stream.stream_type,
            Some(MediaStreamType::Video | MediaStreamType::Audio)
        )
    })
}

impl ProbeResult {
    pub fn has_av_stream(&self) -> bool {
        contains_av_stream(&self.source_info.media_streams)
    }

    /// True when the probe result has at least one usable video or audio stream
    /// (and, for local files, a positive byte size). Remote STRM origins may
    /// legitimately omit `Content-Length` or container bitrate, so requiring
    /// them would cause an infinite live re-probe loop.
    pub fn is_complete_for_playback(&self) -> bool {
        media_info_facts_are_complete(
            self.source_info.is_remote,
            self.source_info.size.unwrap_or(0),
            self.has_av_stream(),
        )
    }

    pub async fn persist(
        &self,
        pool: &emby_db::PgPool,
        observed: &emby_db::models::MediaItemRow,
    ) -> crate::AppResult<bool> {
        let id = observed.id;
        let fields = self.to_db_fields().map_err(|error| {
            crate::AppError::InternalError(format!(
                "Cannot serialize probe for version {id}: {error}"
            ))
        })?;
        let mirror = match (&self.mirror, observed.path.as_deref()) {
            (Some((mode, data_dir)), Some(path)) if self.has_av_stream() => {
                sidecar::Mirror::prepare(*mode, data_dir, Path::new(path)).await
            }
            _ => Ok(None),
        };
        if !emby_db::repo::items::persist_probed_media(pool, observed, &fields).await? {
            tracing::debug!(id, "Discarding probe of replaced media");
            return Ok(false);
        }
        let written = match mirror {
            Ok(Some(mirror)) => mirror.publish(self, (id, observed.content_revision)).await,
            Ok(None) => return Ok(true),
            Err(error) => Err(error),
        };
        if let Err(error) = written {
            tracing::warn!(id, %error, "Failed to persist mediainfo sidecar after probe");
        }
        Ok(true)
    }

    /// Convert this technical probe result into database-ready column values
    /// shared by scan ingestion, playback probing, and manual refreshes.
    pub fn to_db_fields(&self) -> serde_json::Result<emby_core::media_info::ProbedMediaFields> {
        let source_info = &self.source_info;
        let video_stream = source_info
            .media_streams
            .iter()
            .find(|stream| stream.stream_type == Some(MediaStreamType::Video));
        let video_codec = video_stream.and_then(|stream| stream.codec.clone());
        let audio_codec = source_info
            .media_streams
            .iter()
            .find(|stream| stream.stream_type == Some(MediaStreamType::Audio))
            .and_then(|stream| stream.codec.clone());
        let has_av_stream = self.has_av_stream();
        let source_value = serde_json::to_value(source_info)?;
        let media_streams = source_value
            .get("MediaStreams")
            .cloned()
            .unwrap_or_else(|| Value::Array(Vec::new()));
        let media_sources = Value::Array(vec![source_value]);
        Ok(emby_core::media_info::ProbedMediaFields {
            media_sources,
            media_streams,
            video_codec,
            audio_codec,
            width: video_stream.and_then(|stream| stream.width),
            height: video_stream.and_then(|stream| stream.height),
            frame_rate: video_stream.and_then(|stream| stream.average_frame_rate),
            container: source_info.container.clone(),
            size: source_info.size,
            bitrate: source_info.bitrate,
            run_time_ticks: self.source_info.run_time_ticks,
            has_av_stream,
        })
    }
}

/// Caller intent driving unified sidecar lookup, gating, remote throttling,
/// probing, and optional sidecar persistence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeIntent {
    /// Background library scan (respects remote STRM opt-in, global probe gate,
    /// and shared remote STRM interval pacer).
    Scan,
    /// Local cloud mount. Run only the blocking read in a killable worker.
    IsolatedScan,
    /// Interactive client playback (never delayed by background scan gates or
    /// remote STRM batch pacing).
    Playback,
    /// Administrator manual refresh (reads sidecar if enabled, respects global
    /// probe gate).
    ManualRefresh,
    /// Administrator forced refresh (bypasses sidecar cache and always re-probes
    /// live media, then updates persisted sidecar if configured).
    ForceRefresh,
}

impl ProbeIntent {
    fn is_scan(self) -> bool {
        matches!(self, Self::Scan | Self::IsolatedScan)
    }
}

/// Strategy & resource parameters for [`resolve_media_probe`].
pub struct MediaProbeRequest<'a> {
    pub intent: ProbeIntent,
    pub content: (i64, i64),
    pub source: &'a MediaSource,
    pub media_path: Option<&'a Path>,
    pub data_dir: &'a Path,
    pub prefer_sidecar: bool,
    pub persist_mode: emby_core::settings::MediaInfoPersistMode,
    pub allow_live_probe: bool,
    pub allow_remote_strm_probe: bool,
    pub remote_strm_interval_ms: u64,
    pub probe_semaphore: &'a Arc<Semaphore>,
    pub background_cpu_budget: Option<&'a Arc<Semaphore>>,
    pub background_probe_gate: Option<&'a Arc<emby_core::concurrency::DynamicGate>>,
    pub remote_strm_throttle: Option<&'a Arc<emby_core::concurrency::RemoteStrmThrottle>>,
    /// Optional scanner-discovered sibling sidecar hint:
    /// - `None`: caller did not pre-scan the directory; probe standard sibling paths.
    /// - `Some(None)`: directory scan proved no sibling sidecar exists (avoids redundant FUSE `stat`s).
    /// - `Some(Some(path))`: exact sibling sidecar discovered during directory walk.
    pub known_sibling_sidecar: Option<Option<&'a Path>>,
    /// Whether to check the central `{data_dir}/mediainfo/...` mirror.
    pub check_central_sidecar: bool,
    /// Pre-known local disk file size (when caller already stat'd the file).
    pub known_local_file_size: Option<i64>,
}

/// Generate a deterministic source ID from the input path/URL.
fn generate_source_id(input: &str) -> String {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    input.hash(&mut h);
    format!("{:016x}", h.finish())
}

#[cfg(test)]
mod tests;

mod enrichment;
pub use enrichment::PlaybackProbes;
