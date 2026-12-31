//! HLS startup and playlist readiness for new and reused sessions.
use super::{
    HlsRequestMetadata, HlsSessionHandle, HlsStartTarget, MediaResult, ProcessOutcome,
    TranscodeManager, TranscodeParams,
};
pub use emby_core::hls::PlaylistOutcome;

fn is_playable_hls_playlist(content: &str) -> bool {
    content.contains("#EXTM3U") && content.contains("#EXTINF:")
}

async fn read_playable_playlist(
    playlist_path: &std::path::Path,
    outcome_rx: &tokio::sync::watch::Receiver<ProcessOutcome>,
) -> Option<std::io::Result<String>> {
    let outcome = outcome_rx.borrow().clone();
    match tokio::fs::read_to_string(playlist_path).await {
        Ok(content) if is_playable_hls_playlist(&content) => match outcome {
            ProcessOutcome::Running | ProcessOutcome::Succeeded => Some(Ok(content)),
            ProcessOutcome::Failed { .. } | ProcessOutcome::Cancelled => Some(Err(
                std::io::Error::other("FFmpeg did not stay healthy while preparing HLS playlist"),
            )),
        },
        Ok(_) if outcome.is_finished() => Some(Err(std::io::Error::other(
            "FFmpeg exited without writing any playable HLS segment (#EXTINF)",
        ))),
        Ok(_) => None,
        Err(err) if outcome.is_finished() => Some(Err(std::io::Error::new(
            err.kind(),
            format!("FFmpeg exited before HLS playlist became ready: {err}"),
        ))),
        Err(_) => None,
    }
}

impl HlsSessionHandle {
    pub async fn playlist(mut self, retry_hw: bool) -> PlaylistOutcome {
        match wait_for_playlist(
            &self.playlist_path,
            &mut self.outcome_rx,
            std::time::Duration::from_secs(12),
        )
        .await
        {
            Ok(content) => PlaylistOutcome::Ready(content),
            Err(error) => {
                tracing::warn!(
                    playlist = %self.playlist_path.display(),
                    %error,
                    "HLS playlist did not become ready"
                );
                match self.outcome_rx.borrow().clone() {
                    ProcessOutcome::Failed {
                        reason,
                        hardware_fallback_eligible,
                    } => {
                        if retry_hw && self.plan.hardware.is_some() && hardware_fallback_eligible {
                            PlaylistOutcome::HardwareFailed
                        } else {
                            PlaylistOutcome::Failed(reason)
                        }
                    }
                    ProcessOutcome::Succeeded => PlaylistOutcome::Failed(
                        "FFmpeg exited without producing an HLS playlist".into(),
                    ),
                    ProcessOutcome::Running | ProcessOutcome::Cancelled => {
                        PlaylistOutcome::NotReady
                    }
                }
            }
        }
    }
}

impl TranscodeManager {
    #[allow(clippy::too_many_arguments)]
    pub async fn start_hls_playlist(
        &self,
        params: TranscodeParams,
        session_id: String,
        device_id: String,
        item_id: String,
        user_id: String,
        request_meta: HlsRequestMetadata,
        allow_hw_fallback: bool,
    ) -> MediaResult<PlaylistOutcome> {
        self.start_hls_playlist_for(
            params,
            HlsStartTarget {
                session_id,
                auth_session_id: String::new(),
                device_id,
                item_id,
                user_id,
            },
            request_meta,
            allow_hw_fallback,
        )
        .await
    }

    pub async fn start_hls_playlist_for(
        &self,
        params: TranscodeParams,
        target: HlsStartTarget,
        request_meta: HlsRequestMetadata,
        allow_hw_fallback: bool,
    ) -> MediaResult<PlaylistOutcome> {
        let retry = allow_hw_fallback && params.hw_accel.is_some();
        if !retry {
            return Ok(self
                .start_hls_for(params, target, request_meta)
                .await?
                .playlist(false)
                .await);
        }
        let handle = self
            .start_hls_for(params.clone(), target.clone(), request_meta.clone())
            .await?;
        let fallback_target = handle.fallback_target();
        match handle.playlist(true).await {
            PlaylistOutcome::HardwareFailed => Ok(self
                .start_hls_software_fallback_target(params, target, request_meta, fallback_target)
                .await?
                .playlist(false)
                .await),
            ready => Ok(ready),
        }
    }
}

async fn wait_for_playlist(
    playlist_path: &std::path::Path,
    outcome_rx: &mut tokio::sync::watch::Receiver<ProcessOutcome>,
    timeout: std::time::Duration,
) -> std::io::Result<String> {
    let deadline = tokio::time::Instant::now() + timeout;

    // Fast path: playlist is already written with a valid segment entry (or
    // FFmpeg has already terminated).
    if let Some(result) = read_playable_playlist(playlist_path, outcome_rx).await {
        return result;
    }

    // Watch the HLS output directory for atomic create/rename/modify events
    // (`-hls_flags ...+temp_file` renames `<storage_id>.m3u8.tmp` into place).
    let fs_notify = std::sync::Arc::new(tokio::sync::Notify::new());
    let watcher = playlist_path.parent().and_then(|parent| {
        use notify::Watcher;
        let notify_tx = std::sync::Arc::clone(&fs_notify);
        let mut watcher = notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
            if res.is_ok() {
                notify_tx.notify_one();
            }
        })
        .ok()?;
        watcher
            .watch(parent, notify::RecursiveMode::NonRecursive)
            .ok()?;
        Some(watcher)
    });

    // Re-check once after attaching the watcher so a write racing with watcher
    // setup cannot cause a lost notification.
    if let Some(result) = read_playable_playlist(playlist_path, outcome_rx).await {
        return result;
    }

    loop {
        if let Some(result) = read_playable_playlist(playlist_path, outcome_rx).await {
            return result;
        }

        if tokio::time::Instant::now() >= deadline {
            return match tokio::fs::read_to_string(playlist_path).await {
                Ok(content)
                    if is_playable_hls_playlist(&content)
                        && matches!(
                            *outcome_rx.borrow(),
                            ProcessOutcome::Running | ProcessOutcome::Succeeded
                        ) =>
                {
                    Ok(content)
                }
                Ok(_) => Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "Timed out waiting for playable HLS playlist (#EXTM3U with #EXTINF)",
                )),
                Err(err) => Err(err),
            };
        }

        let notified = fs_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        if let Some(result) = read_playable_playlist(playlist_path, outcome_rx).await {
            return result;
        }

        // If the OS watcher could not be attached (e.g., inotify limit), fall
        // back to a bounded safety wake while preserving strict deadline/segment checks.
        let wake_at = if watcher.is_some() {
            deadline
        } else {
            (tokio::time::Instant::now() + std::time::Duration::from_millis(100)).min(deadline)
        };

        tokio::select! {
            _ = notified => {}
            changed = outcome_rx.changed() => {
                if let Some(result) = read_playable_playlist(playlist_path, outcome_rx).await {
                    return result;
                }
                if changed.is_err() {
                    return Err(std::io::Error::other(
                        "FFmpeg exited before HLS playlist became ready",
                    ));
                }
            }
            _ = tokio::time::sleep_until(wake_at) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn wait_for_playlist_fails_fast_when_ffmpeg_exits_early() {
        let missing = std::env::temp_dir().join(format!(
            "linlang-missing-playlist-{}.m3u8",
            uuid::Uuid::new_v4()
        ));
        let (tx, mut rx) = tokio::sync::watch::channel(ProcessOutcome::Running);
        tx.send(ProcessOutcome::Failed {
            reason: "exit 1".into(),
            hardware_fallback_eligible: false,
        })
        .unwrap();
        let result = wait_for_playlist(&missing, &mut rx, std::time::Duration::from_secs(12)).await;
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn wait_for_playlist_serves_completed_playlist_after_fast_exit() {
        let playlist = std::env::temp_dir().join(format!(
            "linlang-ready-playlist-{}.m3u8",
            uuid::Uuid::new_v4()
        ));
        let (tx, mut rx) = tokio::sync::watch::channel(ProcessOutcome::Running);
        let playlist_writer = playlist.clone();
        tokio::spawn(async move {
            tokio::fs::write(
                &playlist_writer,
                "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:3.0,\nseg_00000.ts\n#EXT-X-ENDLIST\n",
            )
            .await
            .unwrap();
            let _ = tx.send(ProcessOutcome::Succeeded);
        });

        let content = wait_for_playlist(&playlist, &mut rx, std::time::Duration::from_secs(5))
            .await
            .unwrap();
        assert!(content.contains("#EXTM3U"));
        assert!(content.contains("#EXTINF:"));
        let _ = tokio::fs::remove_file(&playlist).await;
    }

    #[tokio::test]
    async fn zero_segment_header_stub_with_failed_ffmpeg_propagates_failure_or_hw_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let playlist = dir.path().join("stub.m3u8");
        tokio::fs::write(&playlist, "#EXTM3U\n#EXT-X-ENDLIST\n")
            .await
            .unwrap();

        // Hardware-eligible failure with a 0-segment stub must trigger HardwareFailed,
        // never HTTP 200 Ready with an unplayable playlist.
        let (_tx, outcome_rx) = tokio::sync::watch::channel(ProcessOutcome::Failed {
            reason: "FFmpeg HLS exited with status exit status: 1".into(),
            hardware_fallback_eligible: true,
        });
        let hw_handle = HlsSessionHandle {
            plan: crate::playback::plan::PlaybackPlan {
                video: crate::playback::plan::TrackPlan::Encode("h264_vaapi".into()),
                audio: crate::playback::plan::TrackPlan::Copy,
                hardware: Some(crate::hardware::HardwareAcceleration::Vaapi),
                output: crate::playback::plan::Output::Hls,
            },
            generation: uuid::Uuid::new_v4(),
            storage_id: "storage".into(),
            playlist_path: playlist.clone(),
            outcome_rx,
        };
        assert_eq!(
            hw_handle.playlist(true).await,
            PlaylistOutcome::HardwareFailed
        );

        // Non-hardware failure with a 0-segment stub must surface Failed.
        let (_tx2, outcome_rx2) = tokio::sync::watch::channel(ProcessOutcome::Failed {
            reason: "corrupt input".into(),
            hardware_fallback_eligible: false,
        });
        let input_err_handle = HlsSessionHandle {
            plan: crate::playback::plan::PlaybackPlan {
                video: crate::playback::plan::TrackPlan::Encode("h264_vaapi".into()),
                audio: crate::playback::plan::TrackPlan::Copy,
                hardware: Some(crate::hardware::HardwareAcceleration::Vaapi),
                output: crate::playback::plan::Output::Hls,
            },
            generation: uuid::Uuid::new_v4(),
            storage_id: "storage".into(),
            playlist_path: playlist,
            outcome_rx: outcome_rx2,
        };
        assert_eq!(
            input_err_handle.playlist(true).await,
            PlaylistOutcome::Failed("corrupt input".into())
        );
    }

    #[tokio::test]
    async fn cancellation_and_permanent_failure_distinguish_not_ready_failed_and_hw_fallback() {
        for (outcome, retry, hardware, expected) in [
            (
                ProcessOutcome::Cancelled,
                true,
                true,
                PlaylistOutcome::NotReady,
            ),
            (
                ProcessOutcome::Failed {
                    reason: "bad input".into(),
                    hardware_fallback_eligible: false,
                },
                false,
                true,
                PlaylistOutcome::Failed("bad input".into()),
            ),
            (
                ProcessOutcome::Failed {
                    reason: "bad input".into(),
                    hardware_fallback_eligible: false,
                },
                true,
                true,
                PlaylistOutcome::Failed("bad input".into()),
            ),
            (
                ProcessOutcome::Failed {
                    reason: "nvenc error".into(),
                    hardware_fallback_eligible: true,
                },
                true,
                false,
                PlaylistOutcome::Failed("nvenc error".into()),
            ),
            (
                ProcessOutcome::Failed {
                    reason: "nvenc error".into(),
                    hardware_fallback_eligible: true,
                },
                true,
                true,
                PlaylistOutcome::HardwareFailed,
            ),
        ] {
            let (_tx, outcome_rx) = tokio::sync::watch::channel(outcome);
            let dir = tempfile::tempdir().unwrap();
            let handle = HlsSessionHandle {
                plan: crate::playback::plan::PlaybackPlan {
                    video: crate::playback::plan::TrackPlan::Encode("h264".into()),
                    audio: crate::playback::plan::TrackPlan::Copy,
                    hardware: hardware.then_some(crate::hardware::HardwareAcceleration::Vaapi),
                    output: crate::playback::plan::Output::Hls,
                },
                generation: uuid::Uuid::new_v4(),
                storage_id: "storage".into(),
                playlist_path: dir.path().join("missing.m3u8"),
                outcome_rx,
            };
            assert_eq!(handle.playlist(retry).await, expected);
        }
    }
}
