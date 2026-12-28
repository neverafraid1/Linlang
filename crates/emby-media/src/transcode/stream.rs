use super::*;

impl TranscodeManager {
    /// Start a direct stream transcode and return a byte stream.
    /// The stream is backed by FFmpeg's stdout.
    pub async fn start_stream(
        &self,
        params: TranscodeParams,
        session_id: String,
        device_id: String,
        item_id: String,
        user_id: Option<Uuid>,
    ) -> MediaResult<DirectTranscodeStream> {
        let session_lock = self.session_locks.lock_for(session_id.clone());
        let _gate = session_lock.lock().await;
        let caller_uid = user_id.unwrap_or_else(Uuid::nil);
        if self.session_owned_by_other_caller(&session_id, caller_uid, &device_id) {
            return Err(MediaError::Forbidden(
                "PlaySessionId belongs to another active session".into(),
            ));
        }
        let permit = self.begin_generation(&session_id, &device_id).await?;
        let (args, plan) = build_stream_output_args(&params);
        debug!("FFmpeg stream args: {:?}", redacted_ffmpeg_args(&args));

        let mut command = media_command(&self.ffmpeg_path);
        command
            .args(&args)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let mut child = command
            .spawn()
            .map_err(|e| MediaError::TranscodeError(format!("Failed to spawn FFmpeg: {e}")))?;

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| MediaError::TranscodeError("FFmpeg stdout unavailable".into()))?;

        // Spawn stderr monitor
        if let Some(stderr) = child.stderr.take() {
            spawn_stderr_monitor(stderr, session_id.clone(), "stream");
        }

        let exit_failed = Arc::new(AtomicBool::new(false));
        let _registration = self.lock_registry();
        let (cancel_tx, exit_rx) = self.track_child(
            child,
            TranscodeTaskInfo {
                session_id,
                user_id,
                device_id,
                item_id,
                plan,
                generation: Uuid::new_v4(),
            },
            None,
            None,
            Some(Arc::clone(&exit_failed)),
            permit,
        );

        Ok(DirectTranscodeStream {
            first: None,
            inner: CancelOnDropStream {
                inner: ReaderStream::with_capacity(stdout, 256 * 1024),
                cancel_tx,
            },
            exit_rx,
            exit_failed,
        })
    }
}

impl TranscodeManager {
    /// Retry once only before the first output byte and after an unexpected
    /// process failure. The reaper releases capacity before signalling exit.
    pub async fn start_progressive(
        &self,
        params: TranscodeParams,
        session_id: String,
        device_id: String,
        item_id: String,
        user_id: Option<Uuid>,
        allow_hw_fallback: bool,
    ) -> MediaResult<DirectTranscodeStream> {
        use futures_util::StreamExt;
        if !allow_hw_fallback || params.hw_accel.is_none() {
            return self
                .start_stream(params, session_id, device_id, item_id, user_id)
                .await;
        }
        let mut stream = self
            .start_stream(
                params.clone(),
                session_id.clone(),
                device_id.clone(),
                item_id.clone(),
                user_id,
            )
            .await?;
        let first = loop {
            match stream.next().await {
                Some(Ok(bytes)) if bytes.is_empty() => continue,
                item => break item,
            }
        };
        if !matches!(first, Some(Ok(_)))
            && stream
                .wait_for_unexpected_failure(Duration::from_millis(500))
                .await
        {
            warn!(%session_id,%item_id,hw_accel=?params.hw_accel,"Hardware transcode failed before first byte, retrying in software");
            drop(stream);
            let mut software = params;
            software.hw_accel = None;
            return self
                .start_stream(software, session_id, device_id, item_id, user_id)
                .await;
        }
        stream.first = first;
        Ok(stream)
    }
}

/// Control access only. Does not allow a caller to start a new process.
pub struct TranscodeControl(Arc<TranscodeManager>);
impl TranscodeControl {
    pub fn new(manager: Arc<TranscodeManager>) -> Self {
        Self(manager)
    }
    pub async fn cancel(
        &self,
        user_id: Uuid,
        caller_device: &str,
        admin: bool,
        play_session_id: Option<&str>,
        device_id: Option<&str>,
    ) -> MediaResult<()> {
        if let Some(session_id) = play_session_id.map(str::trim).filter(|s| !s.is_empty()) {
            if !admin
                && self
                    .0
                    .session_owned_by_other_caller(session_id, user_id, caller_device)
            {
                return Err(MediaError::Forbidden(
                    "Cannot cancel another session's transcode".into(),
                ));
            }
            if admin {
                self.0.cleanup_hls(session_id).await;
            } else {
                self.0
                    .stop_for_caller(session_id, user_id, caller_device)
                    .await;
            }
        } else if let Some(device_id) = device_id.map(str::trim).filter(|s| !s.is_empty()) {
            if !admin && device_id != caller_device {
                return Err(MediaError::Forbidden(
                    "Cannot cancel another device's transcodes".into(),
                ));
            }
            if admin {
                self.0.stop_all_for_device(device_id).await;
            } else {
                self.0.stop_all_for_caller_device(user_id, device_id).await;
            }
        }
        Ok(())
    }
}
