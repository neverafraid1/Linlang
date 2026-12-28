//! HLS startup and playlist readiness for new and reused sessions.
use super::{HlsRequestMetadata, HlsSessionHandle, MediaResult, TranscodeManager, TranscodeParams};
pub enum PlaylistOutcome {
    Ready(String),
    HardwareFailed,
    NotReady,
}

impl HlsSessionHandle {
    pub async fn playlist(self, retry_hw: bool) -> PlaylistOutcome {
        match wait_for_playlist(
            &self.playlist_path,
            self.exit_rx,
            std::time::Duration::from_secs(12),
        )
        .await
        {
            Ok(content) => PlaylistOutcome::Ready(content),
            Err(error) => {
                tracing::warn!(playlist = %self.playlist_path.display(), %error, "HLS playlist did not become ready");
                if retry_hw
                    && self.hardware
                    && self.exit_failed.load(std::sync::atomic::Ordering::Acquire)
                {
                    PlaylistOutcome::HardwareFailed
                } else {
                    PlaylistOutcome::NotReady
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
        let retry = allow_hw_fallback && params.hw_accel.is_some();
        if !retry {
            return Ok(self
                .start_hls(
                    params,
                    session_id,
                    device_id,
                    item_id,
                    user_id,
                    request_meta,
                )
                .await?
                .playlist(false)
                .await);
        }
        let handle = self
            .start_hls(
                params.clone(),
                session_id.clone(),
                device_id.clone(),
                item_id.clone(),
                user_id.clone(),
                request_meta.clone(),
            )
            .await?;
        match handle.playlist(true).await {
            PlaylistOutcome::HardwareFailed => Ok(self
                .start_hls_software_fallback(
                    params,
                    session_id,
                    device_id,
                    item_id,
                    user_id,
                    request_meta,
                )
                .await?
                .playlist(false)
                .await),
            ready => Ok(ready),
        }
    }
}
async fn wait_for_playlist(
    playlist_path: &std::path::Path,
    mut exit_rx: tokio::sync::watch::Receiver<bool>,
    timeout: std::time::Duration,
) -> std::io::Result<String> {
    let deadline = tokio::time::Instant::now() + timeout;

    // Fast path: playlist is already written and contains the HLS header.
    if let Ok(content) = tokio::fs::read_to_string(playlist_path).await
        && content.contains("#EXTM3U")
    {
        return Ok(content);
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
    if let Ok(content) = tokio::fs::read_to_string(playlist_path).await
        && content.contains("#EXTM3U")
    {
        return Ok(content);
    }

    loop {
        if *exit_rx.borrow() {
            return match tokio::fs::read_to_string(playlist_path).await {
                Ok(content) if content.contains("#EXTM3U") => Ok(content),
                Ok(_) => Err(std::io::Error::other(
                    "FFmpeg exited before HLS playlist header was written",
                )),
                Err(err) => Err(std::io::Error::new(
                    err.kind(),
                    format!("FFmpeg exited before HLS playlist became ready: {err}"),
                )),
            };
        }

        if tokio::time::Instant::now() >= deadline {
            return match tokio::fs::read_to_string(playlist_path).await {
                Ok(content) if content.contains("#EXTM3U") => Ok(content),
                Ok(_) => Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "Timed out waiting for valid HLS playlist header (#EXTM3U)",
                )),
                Err(err) => Err(err),
            };
        }

        let notified = fs_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        if let Ok(content) = tokio::fs::read_to_string(playlist_path).await
            && content.contains("#EXTM3U")
        {
            return Ok(content);
        }

        // If the OS watcher could not be attached (e.g., inotify limit), fall
        // back to a bounded safety wake while preserving strict deadline/header checks.
        let wake_at = if watcher.is_some() {
            deadline
        } else {
            (tokio::time::Instant::now() + std::time::Duration::from_millis(100)).min(deadline)
        };

        tokio::select! {
            _ = notified => {}
            changed = exit_rx.changed() => {
                // Re-check once after process exit so a short clip that
                // finished cleanly still serves its completed playlist.
                match tokio::fs::read_to_string(playlist_path).await {
                    Ok(content) if content.contains("#EXTM3U") => return Ok(content),
                    Ok(_) => {
                        return Err(std::io::Error::other(
                            "FFmpeg exited before HLS playlist header was written",
                        ));
                    }
                    Err(err) if changed.is_err() || *exit_rx.borrow() => {
                        return Err(std::io::Error::new(
                            err.kind(),
                            format!("FFmpeg exited before HLS playlist became ready: {err}"),
                        ));
                    }
                    Err(_) => {}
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
        let (exit_tx, exit_rx) = tokio::sync::watch::channel(false);
        exit_tx.send(true).unwrap();
        let result = wait_for_playlist(&missing, exit_rx, std::time::Duration::from_secs(12)).await;
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn wait_for_playlist_serves_completed_playlist_after_fast_exit() {
        let playlist = std::env::temp_dir().join(format!(
            "linlang-ready-playlist-{}.m3u8",
            uuid::Uuid::new_v4()
        ));
        let (exit_tx, exit_rx) = tokio::sync::watch::channel(false);
        let playlist_writer = playlist.clone();
        tokio::spawn(async move {
            tokio::fs::write(&playlist_writer, "#EXTM3U\n#EXT-X-ENDLIST\n")
                .await
                .unwrap();
            let _ = exit_tx.send(true);
        });

        let content = wait_for_playlist(&playlist, exit_rx, std::time::Duration::from_secs(5))
            .await
            .unwrap();
        assert!(content.contains("#EXTM3U"));
        let _ = tokio::fs::remove_file(&playlist).await;
    }

    #[tokio::test]
    async fn cancellation_or_disabled_retry_never_reports_hardware_failure() {
        for (failed, retry, hardware) in [
            (false, true, true),
            (true, false, true),
            (true, true, false),
            (true, true, true),
        ] {
            let (_tx, exit_rx) = tokio::sync::watch::channel(true);
            let dir = tempfile::tempdir().unwrap();
            let handle = HlsSessionHandle {
                hardware,
                playlist_path: dir.path().join("missing.m3u8"),
                exit_rx,
                exit_failed: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(failed)),
            };
            assert_eq!(
                matches!(
                    handle.playlist(retry).await,
                    PlaylistOutcome::HardwareFailed
                ),
                failed && retry && hardware
            );
        }
    }
}
