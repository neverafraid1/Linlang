//! Local fixtures for exercising HTTP services with an offline catalog and synthetic FFmpeg.
use crate::{AppError, AppResult, encoder::EncoderService, runtime::ServiceFactory};
use emby_core::hls::{HlsRequestMetadata, PlaylistOutcome};
use emby_media::{
    command::TranscodeParams,
    transcode::{DirectTranscodeStream, HlsStartTarget, StreamStartTarget, TranscodeManager},
};
use std::{path::Path, sync::Arc};
use uuid::Uuid;

tokio::task_local! {
    /// Optional correlation ID for work spawned by a request. This
    /// carries no request data and exists only in test-support builds.
    pub static JOB_ORIGIN: Uuid;
}

/// Keep nested workers attached to their initiating request. A long-lived
/// queue consumer is independent and must not inherit the producer's ID.
pub(crate) fn spawn_job<F>(work: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match JOB_ORIGIN.try_with(|id| *id) {
        Ok(id) => tokio::spawn(JOB_ORIGIN.scope(id, work)),
        Err(_) => tokio::spawn(work),
    }
}

pub fn unique_violation() -> AppError {
    emby_db::DbError::test_sqlstate("23505").into()
}
impl ServiceFactory {
    pub async fn seed_hls(
        &self,
        tm: &Arc<TranscodeManager>,
        encoders: &EncoderService,
        user_id: Uuid,
        session: &str,
        version: i64,
        source: Option<String>,
    ) -> AppResult<String> {
        let defaults = encoders
            .seed_defaults("V-E-libx264", self.authorization.global_cache_epoch())
            .ok_or_else(|| AppError::InternalError("Missing test encoder".into()))?;
        let mut params = TranscodeParams {
            input: "/media/movie.mkv".into(),
            video_codec: Some("h264".into()),
            audio_codec: Some("aac".into()),
            container: "hls".into(),
            hls_segment_duration: Some(3),
            play_session_id: Some(session.into()),
            hls_timestamp_map: Some(0),
            ..Default::default()
        };
        crate::encoder::apply_to(defaults, &mut params);
        let meta = HlsRequestMetadata {
            requested_item_id: "42".into(),
            media_source_id: source,
            access_epoch: self.authorization.visible_library_ids_epoch(),
            catalog_epoch: self.media_cache.media_read_cache_epoch(),
        };
        let mut handle = tm
            .start_hls_for(
                params,
                HlsStartTarget {
                    session_id: session.into(),
                    auth_session_id: String::new(),
                    device_id: "phone".into(),
                    item_id: version.to_string(),
                    user_id: user_id.to_string(),
                },
                meta,
            )
            .await?;
        let _ = handle
            .outcome_rx
            .wait_for(emby_media::transcode::ProcessOutcome::is_finished)
            .await;
        let dir = handle
            .playlist_path
            .parent()
            .ok_or_else(|| AppError::InternalError("Missing playlist directory".into()))?;
        let storage = dir
            .file_name()
            .ok_or_else(|| AppError::InternalError("Missing session id".into()))?
            .to_string_lossy();
        let name = format!("{storage}_00000.ts");
        tokio::fs::write(
            &handle.playlist_path,
            format!("#EXTM3U\n#EXTINF:3.0,\n{name}\n#EXT-X-ENDLIST\n"),
        )
        .await?;
        tokio::fs::write(dir.join(&name), b"ts-bytes").await?;
        Ok(name)
    }
}
pub struct HardwareStreams(Arc<TranscodeManager>);
impl HardwareStreams {
    pub fn new(ffmpeg: &Path, root: &Path) -> Self {
        Self(Arc::new(TranscodeManager::new(ffmpeg, root)))
    }
    fn params(hls: bool) -> TranscodeParams {
        TranscodeParams {
            input: "/media/movie.mkv".into(),
            video_codec: Some("h264".into()),
            audio_codec: Some("aac".into()),
            container: if hls { "hls" } else { "mp4" }.into(),
            hls_segment_duration: hls.then_some(3),
            hw_accel: Some(emby_media::hardware::HardwareAcceleration::Vaapi),
            ..Default::default()
        }
    }
    pub async fn progressive(&self, retry: bool) -> AppResult<DirectTranscodeStream> {
        Ok(self
            .0
            .start_progressive_for(
                Self::params(false),
                StreamStartTarget {
                    session_id: format!("direct-{retry}"),
                    auth_session_id: String::new(),
                    device_id: "dev".into(),
                    item_id: "1".into(),
                    user_id: None,
                },
                retry,
            )
            .await?)
    }
    pub async fn playlist(&self, user: Uuid, retry: bool) -> AppResult<PlaylistOutcome> {
        Ok(self
            .0
            .start_hls_playlist_for(
                Self::params(true),
                HlsStartTarget {
                    session_id: format!("hls-{retry}"),
                    auth_session_id: String::new(),
                    device_id: "dev".into(),
                    item_id: "1".into(),
                    user_id: user.to_string(),
                },
                HlsRequestMetadata {
                    requested_item_id: "1".into(),
                    ..Default::default()
                },
                retry,
            )
            .await?)
    }
}
