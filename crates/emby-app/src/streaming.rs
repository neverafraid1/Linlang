//! Apply live playback policy consistently to HEAD, new and reused media sessions.
mod limits;
pub use limits::StreamPermit;
pub(crate) use limits::StreamSlots;
mod params;
mod segments;
use crate::runtime::RuntimeConfigStore;
use emby_media::{
    MediaError, MediaResult,
    transcode::{
        HlsRequestMetadata, HlsSessionHandle, PlaylistOutcome, StreamStartTarget, TranscodeManager,
    },
};
pub use emby_media::{
    command::TranscodeParams,
    playback::plan::{
        BitrateBudget, BitrateBudgetError, Output as PlaybackOutput, PlaybackPlan,
        SourceBitrateFacts, TrackInventory,
    },
    transcode::{HlsFallbackTarget, HlsStartTarget},
};
pub use params::{
    ReusableHlsSession, ReusedPlaylist, StreamQuery, StreamState, StreamTiming,
    apply_remote_bitrate_budget, bitrate_kbps, build_transcode_params, plan_stream_query_bitrates,
    resolve_allowed_audio_codec, resolve_allowed_progressive_container,
    resolve_allowed_video_codec, source_bitrate_bps, source_bitrate_facts,
    validate_and_normalize_stream_query, validate_explicit_stream_indices,
    validate_source_stream_indices, validate_transcode_source_path, write_capped_query_bitrates,
};
pub use segments::{HlsSegments, SegmentLookup};
use std::sync::Arc;

/// Derive transcode/remux feature enforcement directly from the effective
/// `PlaybackPlan` so audio-only, video-only, and remux sessions agree across
/// HLS playlists, progressive streams, and segment revalidation.
pub fn denied_plan_feature(
    permissions: &emby_catalog::access::MediaPermissions,
    plan: &PlaybackPlan,
) -> Option<(&'static str, &'static str)> {
    denied_transcode_feature(
        permissions,
        plan.requires_video_transcoding(),
        plan.requires_audio_transcoding(),
    )
}
/// The playlist, progressive stream and retained segments must agree on
/// which encoder or remux operation is permitted.
pub fn denied_transcode_feature(
    permissions: &emby_catalog::access::MediaPermissions,
    video: bool,
    audio: bool,
) -> Option<(&'static str, &'static str)> {
    [
        (
            video,
            "EnableVideoPlaybackTranscoding",
            "VideoPlaybackTranscoding",
        ),
        (
            audio,
            "EnableAudioPlaybackTranscoding",
            "AudioPlaybackTranscoding",
        ),
        (
            !video && !audio,
            "EnablePlaybackRemuxing",
            "PlaybackRemuxing",
        ),
    ]
    .into_iter()
    .find_map(|(needed, flag, feature)| {
        (needed && !permissions.allows(flag)).then_some((flag, feature))
    })
}

pub struct StreamTarget {
    pub session_id: String,
    pub auth_session_id: String,
    pub device_id: String,
    pub item_id: i64,
    pub user_id: uuid::Uuid,
}

#[derive(Clone)]
pub struct StreamExecution {
    transcode_manager: Arc<TranscodeManager>,
    runtime_config: Arc<RuntimeConfigStore>,
}
impl StreamExecution {
    pub async fn cancel(
        &self,
        auth: &crate::authentication::AuthenticatedUser,
        session: Option<&str>,
        device: Option<&str>,
    ) -> crate::AppResult<()> {
        let owner_device = auth.stream_owner_device_id();
        let target_device = if !auth.is_admin
            && auth.is_api_key
            && auth.device_id == "unknown"
            && device.map(str::trim) == Some("unknown")
        {
            Some(owner_device)
        } else {
            device
        };
        emby_media::transcode::TranscodeControl::new(self.transcode_manager.clone())
            .cancel(
                auth.user_id,
                owner_device,
                auth.is_admin,
                session,
                target_device,
            )
            .await?;
        Ok(())
    }
    pub fn new(
        transcode_manager: Arc<TranscodeManager>,
        runtime_config: Arc<RuntimeConfigStore>,
    ) -> Self {
        Self {
            transcode_manager,
            runtime_config,
        }
    }
    pub fn has_hls_session(&self, session_id: &str) -> bool {
        self.transcode_manager.has_hls_session(session_id)
    }
    pub fn try_reuse_hls_session(
        &self,
        session_id: &str,
        device_id: &str,
        user_id: &str,
        meta: &HlsRequestMetadata,
        params: &TranscodeParams,
    ) -> Option<HlsSessionHandle> {
        self.transcode_manager
            .try_reuse_hls_session(session_id, device_id, user_id, meta, params)
    }
    pub async fn configured_hardware_selection(
        &self,
        video_codec: &str,
    ) -> Option<emby_media::hardware::HardwareSelection> {
        if !matches!(video_codec, "h264" | "hevc" | "av1") {
            return None;
        }

        self.transcode_manager
            .hardware_selection_for_codec(video_codec)
            .await
    }

    pub async fn cached_global_remote_bitrate_limit(&self) -> Option<u64> {
        self.runtime_config
            .cached_remote_client_bitrate_limit()
            .await
    }

    pub fn check_owner(
        &self,
        session_id: &str,
        user_id: uuid::Uuid,
        device_id: &str,
    ) -> MediaResult<()> {
        if self
            .transcode_manager
            .session_owned_by_other_caller(session_id, user_id, device_id)
        {
            return Err(MediaError::Forbidden(
                "PlaySessionId belongs to another active session".into(),
            ));
        }
        Ok(())
    }
    pub async fn retry_hardware(&self, hardware: bool) -> bool {
        hardware
            && self
                .runtime_config
                .read()
                .await
                .allow_hw_transcode_software_fallback
    }
    pub async fn progressive(
        &self,
        target: StreamTarget,
        params: TranscodeParams,
    ) -> emby_media::MediaResult<emby_media::transcode::DirectTranscodeStream> {
        let retry = self.retry_hardware(params.hw_accel.is_some()).await;
        self.transcode_manager
            .start_progressive_for(
                params,
                StreamStartTarget {
                    session_id: target.session_id,
                    auth_session_id: target.auth_session_id,
                    device_id: target.device_id,
                    item_id: target.item_id.to_string(),
                    user_id: Some(target.user_id),
                },
                retry,
            )
            .await
    }
    pub fn preview(
        &self,
        target: &StreamTarget,
        params: &TranscodeParams,
    ) -> Option<std::path::PathBuf> {
        self.transcode_manager.peek_existing_hls_playlist(
            params,
            &target.session_id,
            &target.device_id,
            &target.item_id.to_string(),
            &target.user_id.to_string(),
        )
    }
    pub async fn playlist(
        &self,
        target: StreamTarget,
        params: TranscodeParams,
        meta: HlsRequestMetadata,
        fallback_target: Option<HlsFallbackTarget>,
    ) -> emby_media::MediaResult<PlaylistOutcome> {
        let hls_target = HlsStartTarget {
            session_id: target.session_id,
            auth_session_id: target.auth_session_id,
            device_id: target.device_id,
            item_id: target.item_id.to_string(),
            user_id: target.user_id.to_string(),
        };
        if let Some(expected) = fallback_target {
            let handle = self
                .transcode_manager
                .start_hls_software_fallback_target(params, hls_target, meta, expected)
                .await?;
            return Ok(handle.playlist(false).await);
        }
        let retry = self.retry_hardware(params.hw_accel.is_some()).await;
        self.transcode_manager
            .start_hls_playlist_for(params, hls_target, meta, retry)
            .await
    }
}
