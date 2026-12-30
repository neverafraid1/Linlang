use super::*;

const PROGRESSIVE_FIRST_CHUNK_TIMEOUT: Duration = Duration::from_secs(12);

enum FirstChunkFailure {
    ProcessFailed(String),
    EmptyOutput,
    Cancelled,
    TimedOut,
}

impl FirstChunkFailure {
    fn into_media_error(self) -> MediaError {
        match self {
            Self::ProcessFailed(reason) => MediaError::TranscodeError(reason),
            Self::EmptyOutput => {
                MediaError::TranscodeError("FFmpeg exited without producing stream output".into())
            }
            Self::Cancelled => {
                MediaError::TranscodeError("Transcode was cancelled before producing output".into())
            }
            Self::TimedOut => MediaError::GatewayTimeout(
                "Timed out waiting for FFmpeg to produce initial output".into(),
            ),
        }
    }
}

async fn await_first_non_empty_chunk(
    stream: &mut DirectTranscodeStream,
    timeout: Duration,
) -> Result<(), FirstChunkFailure> {
    use futures_util::StreamExt;

    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match tokio::time::timeout_at(deadline, stream.next()).await {
            Err(_) => return Err(FirstChunkFailure::TimedOut),
            Ok(Some(Ok(bytes))) if bytes.is_empty() => continue,
            Ok(Some(Ok(bytes))) => {
                stream.first = Some(Ok(bytes));
                return Ok(());
            }
            Ok(Some(Err(err))) => return Err(FirstChunkFailure::ProcessFailed(err.to_string())),
            Ok(None) => {
                return Err(match stream.outcome_rx.borrow().clone() {
                    ProcessOutcome::Failed(reason) => FirstChunkFailure::ProcessFailed(reason),
                    ProcessOutcome::Cancelled => FirstChunkFailure::Cancelled,
                    ProcessOutcome::Succeeded | ProcessOutcome::Running => {
                        FirstChunkFailure::EmptyOutput
                    }
                });
            }
        }
    }
}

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
        self.start_stream_tracked(params, session_id, device_id, item_id, user_id, None)
            .await
            .map(|(stream, _)| stream)
    }

    async fn start_stream_tracked(
        &self,
        params: TranscodeParams,
        session_id: String,
        device_id: String,
        item_id: String,
        user_id: Option<Uuid>,
        expected_hw_generation: Option<Uuid>,
    ) -> MediaResult<(DirectTranscodeStream, Uuid)> {
        let _launch = self.try_begin_launch()?;
        let session_lock = self.session_locks.lock_for(session_id.clone());
        let _gate = session_lock.lock().await;
        if self.is_shutting_down() {
            return Err(MediaError::ServiceUnavailable(
                "Server is shutting down; new transcodes are not accepted".into(),
            ));
        }
        if let Some(prev_generation) = expected_hw_generation
            && self.progressive_fallback_superseded(&session_id, prev_generation)
        {
            return Err(MediaError::TranscodeError(
                "Hardware transcode fallback superseded by a newer request".into(),
            ));
        }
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
        let stderr = child.stderr.take();

        let generation = Uuid::new_v4();
        let registration = self.lock_registry();
        if self.shutting_down.load(Ordering::Acquire) {
            drop(registration);
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(3), child.wait()).await;
            return Err(MediaError::ServiceUnavailable(
                "Server is shutting down; transcode cancelled".into(),
            ));
        }
        let (cancel_tx, outcome_rx) = self.track_child(
            child,
            stderr,
            "stream",
            TranscodeTaskInfo {
                session_id,
                user_id,
                device_id,
                item_id,
                plan,
                generation,
            },
            None,
            None,
            permit,
        );
        drop(registration);

        Ok((
            DirectTranscodeStream {
                first: None,
                inner: CancelOnDropStream {
                    inner: ReaderStream::with_capacity(stdout, 256 * 1024),
                    cancel_tx,
                },
                outcome_rx,
                state: DirectStreamState::Streaming,
            },
            generation,
        ))
    }

    fn progressive_fallback_superseded(&self, session_id: &str, prev_generation: Uuid) -> bool {
        self.active_tasks
            .get(session_id)
            .is_some_and(|task| task.generation != prev_generation)
            || self.hls_sessions.contains_key(session_id)
            || self.hls_outputs.iter().any(|output| {
                output.session_id == session_id && output.generation != prev_generation
            })
    }

    /// Await the first non-empty output chunk before committing HTTP `200 OK`
    /// across all progressive paths (software, remux, hardware, and software
    /// fallback). Retries once in software only when hardware acceleration
    /// fails unexpectedly before the first byte and no newer request has
    /// superseded the session.
    pub async fn start_progressive(
        &self,
        params: TranscodeParams,
        session_id: String,
        device_id: String,
        item_id: String,
        user_id: Option<Uuid>,
        allow_hw_fallback: bool,
    ) -> MediaResult<DirectTranscodeStream> {
        let can_retry_hw = allow_hw_fallback && params.hw_accel.is_some();
        let (mut stream, generation) = self
            .start_stream_tracked(
                params.clone(),
                session_id.clone(),
                device_id.clone(),
                item_id.clone(),
                user_id,
                None,
            )
            .await?;

        match await_first_non_empty_chunk(&mut stream, PROGRESSIVE_FIRST_CHUNK_TIMEOUT).await {
            Ok(()) => Ok(stream),
            Err(FirstChunkFailure::ProcessFailed(reason)) if can_retry_hw => {
                warn!(
                    %session_id,
                    %item_id,
                    hw_accel = ?params.hw_accel,
                    %reason,
                    "Hardware transcode failed before first byte, retrying in software"
                );
                drop(stream);
                let mut software = params;
                software.hw_accel = None;
                software.hw_gpu_scale = None;
                let (mut sw_stream, _) = self
                    .start_stream_tracked(
                        software,
                        session_id,
                        device_id,
                        item_id,
                        user_id,
                        Some(generation),
                    )
                    .await?;
                await_first_non_empty_chunk(&mut sw_stream, PROGRESSIVE_FIRST_CHUNK_TIMEOUT)
                    .await
                    .map_err(FirstChunkFailure::into_media_error)?;
                Ok(sw_stream)
            }
            Err(failure) => Err(failure.into_media_error()),
        }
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
