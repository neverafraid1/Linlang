use super::*;

impl TranscodeManager {
    /// Start an HLS transcode. Returns the playlist path and a process-outcome watch receiver.
    pub async fn start_hls(
        &self,
        params: TranscodeParams,
        session_id: String,
        device_id: String,
        item_id: String,
        user_id: String,
        request_meta: HlsRequestMetadata,
    ) -> MediaResult<HlsSessionHandle> {
        self.start_hls_for(
            params,
            HlsStartTarget {
                session_id,
                auth_session_id: String::new(),
                device_id,
                item_id,
                user_id,
            },
            request_meta,
        )
        .await
    }

    /// Start an HLS transcode bound to an authenticated session ID.
    pub async fn start_hls_for(
        &self,
        params: TranscodeParams,
        target: HlsStartTarget,
        request_meta: HlsRequestMetadata,
    ) -> MediaResult<HlsSessionHandle> {
        self.start_hls_inner(params, target, request_meta, false, None)
            .await
    }

    /// Start a single-attempt software fallback HLS transcode after a hardware
    /// transcode exited unexpectedly before producing a playlist. Marks the
    /// session so subsequent `main.m3u8` refreshes reuse this software session
    /// instead of restarting the failing hardware encoder.
    pub async fn start_hls_software_fallback(
        &self,
        mut params: TranscodeParams,
        session_id: String,
        device_id: String,
        item_id: String,
        user_id: String,
        request_meta: HlsRequestMetadata,
    ) -> MediaResult<HlsSessionHandle> {
        params.hw_accel = None;
        params.hw_gpu_scale = None;
        self.start_hls_inner(
            params,
            HlsStartTarget {
                session_id,
                auth_session_id: String::new(),
                device_id,
                item_id,
                user_id,
            },
            request_meta,
            true,
            None,
        )
        .await
    }

    /// Verified single-attempt software fallback that checks under the session
    /// lock that `expected` has not been superseded by a newer request or stop.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_hls_software_fallback_for(
        &self,
        params: TranscodeParams,
        session_id: String,
        device_id: String,
        item_id: String,
        user_id: String,
        request_meta: HlsRequestMetadata,
        expected: HlsFallbackTarget,
    ) -> MediaResult<HlsSessionHandle> {
        self.start_hls_software_fallback_target(
            params,
            HlsStartTarget {
                session_id,
                auth_session_id: String::new(),
                device_id,
                item_id,
                user_id,
            },
            request_meta,
            expected,
        )
        .await
    }

    /// Verified single-attempt software fallback bound to an authenticated session ID.
    pub async fn start_hls_software_fallback_target(
        &self,
        mut params: TranscodeParams,
        target: HlsStartTarget,
        request_meta: HlsRequestMetadata,
        expected: HlsFallbackTarget,
    ) -> MediaResult<HlsSessionHandle> {
        params.hw_accel = None;
        params.hw_gpu_scale = None;
        self.start_hls_inner(params, target, request_meta, true, Some(expected))
            .await
    }

    pub(super) async fn start_hls_inner(
        &self,
        params: TranscodeParams,
        target: HlsStartTarget,
        request_meta: HlsRequestMetadata,
        fell_back_to_software: bool,
        expected_fallback: Option<HlsFallbackTarget>,
    ) -> MediaResult<HlsSessionHandle> {
        self.ensure_hls_reaper();
        let _launch = self.try_begin_launch()?;
        let session_lock = self.session_locks.lock_for(target.session_id.clone());
        let _gate = session_lock.lock().await;
        self.start_hls_locked(
            params,
            target,
            request_meta,
            fell_back_to_software,
            expected_fallback,
        )
        .await
    }

    /// Cheap lock-free probe used before checking whether a `main.m3u8` refresh
    /// can reuse an active/completed HLS session without querying the database.
    pub fn has_hls_session(&self, session_id: &str) -> bool {
        self.hls_sessions.contains_key(session_id)
    }

    /// Attempt to reuse an existing HLS session purely in memory when the
    /// request metadata (item, media source, permission/catalog epochs),
    /// device/user ownership, and request/encoder transcode parameters match.
    pub fn try_reuse_hls_session(
        &self,
        session_id: &str,
        device_id: &str,
        user_id: &str,
        request_meta: &HlsRequestMetadata,
        candidate_params: &TranscodeParams,
    ) -> Option<HlsSessionHandle> {
        let existing = self.hls_sessions.get(session_id)?;
        if existing.access.user_id != user_id || !existing.access.matches(request_meta) {
            return None;
        }
        let mut normalized = candidate_params.clone();
        normalized.input = existing.params.input.clone();
        normalized.logical_input = existing.params.logical_input.clone();
        normalized.content_revision = existing.params.content_revision;
        normalized.source_video_codec = existing.params.source_video_codec.clone();
        normalized.source_video_bit_depth = existing.params.source_video_bit_depth;
        normalized.source_video_profile = existing.params.source_video_profile.clone();
        normalized.tracks = existing.params.tracks;
        if normalized.tracks == crate::playback::plan::TrackInventory::AudioOnly {
            normalized.hw_accel = None;
            normalized.hw_gpu_scale = None;
        }
        if !existing.matches_params(normalized) {
            return None;
        }
        let output = self.hls_outputs.get(&existing.storage_id)?;
        if output.access.device_id != device_id {
            return None;
        }
        output
            .last_access_unix
            .store(chrono::Utc::now().timestamp(), Ordering::Relaxed);
        Some(existing.handle(&output.plan))
    }

    /// Read-only probe returning an existing reusable HLS playlist path when one
    /// already matches `(session_id, device_id, user_id, item_id, params)`, without
    /// acquiring a transcode slot or spawning FFmpeg (used by `HEAD main.m3u8` / `live.m3u8`).
    pub fn peek_existing_hls_playlist(
        &self,
        params: &TranscodeParams,
        session_id: &str,
        device_id: &str,
        item_id: &str,
        user_id: &str,
    ) -> Option<PathBuf> {
        let existing = self.hls_sessions.get(session_id)?;
        if existing.access.item_id != item_id || existing.access.user_id != user_id {
            return None;
        }
        let mut normalized = params.clone();
        normalized.play_session_id = existing.params.play_session_id.clone();
        if !existing.matches_params(normalized) {
            return None;
        }
        let output = self.hls_outputs.get(&existing.storage_id)?;
        if output.access.device_id != device_id {
            return None;
        }
        Some(existing.playlist_path.clone())
    }

    pub(super) async fn start_hls_locked(
        &self,
        params: TranscodeParams,
        target: HlsStartTarget,
        request_meta: HlsRequestMetadata,
        fell_back_to_software: bool,
        expected_fallback: Option<HlsFallbackTarget>,
    ) -> MediaResult<HlsSessionHandle> {
        let HlsStartTarget {
            session_id,
            auth_session_id,
            device_id,
            item_id,
            user_id,
        } = target;
        if self.is_shutting_down() {
            return Err(MediaError::ServiceUnavailable(
                "Server is shutting down; new transcodes are not accepted".into(),
            ));
        }
        if let Some(expected) = expected_fallback
            && self.hls_fallback_superseded(&session_id, &expected)
        {
            return Err(MediaError::TranscodeError(
                "Hardware transcode fallback superseded by a newer HLS request".into(),
            ));
        }
        let parsed_user_id = Uuid::parse_str(&user_id).ok();
        let caller_uid = parsed_user_id.unwrap_or_else(Uuid::nil);
        let non_uuid_user_mismatch = parsed_user_id.is_none()
            && !user_id.is_empty()
            && (self
                .hls_sessions
                .get(&session_id)
                .is_some_and(|s| !s.access.user_id.is_empty() && s.access.user_id != user_id)
                || self.hls_outputs.iter().any(|o| {
                    o.session_id == session_id
                        && !o.access.user_id.is_empty()
                        && o.access.user_id != user_id
                }));
        if self.session_owned_by_other_caller(&session_id, caller_uid, &device_id)
            || non_uuid_user_mismatch
        {
            return Err(MediaError::Forbidden(
                "PlaySessionId belongs to another active session".into(),
            ));
        }

        if let Some(existing) = self.hls_sessions.get(&session_id)
            && existing.access.item_id == item_id
            && existing.access.user_id == user_id
            && existing.access.requested_item_id == request_meta.requested_item_id
            && existing.access.media_source_id == request_meta.media_source_id
            && existing.matches_params(params.clone())
            && let Some(output) = self.hls_outputs.get(&existing.storage_id)
            && output.access.device_id == device_id
        {
            // The slow path has just revalidated this exact source and owner.
            existing
                .access
                .refresh_epochs(request_meta.access_epoch, request_meta.catalog_epoch);
            output
                .last_access_unix
                .store(chrono::Utc::now().timestamp(), Ordering::Relaxed);
            return Ok(existing.handle(&output.plan));
        }

        let permit = self.begin_generation(&session_id, &device_id, None).await?;
        // PlaySessionId is supplied by the client and is not a filesystem
        // identifier. Keep it for task tracking, but use an opaque local id
        // for every path passed to FFmpeg.
        let storage_id = Uuid::new_v4().simple().to_string();
        let output_dir = self.transcode_dir.join(&storage_id);
        tokio::fs::create_dir_all(&output_dir)
            .await
            .map_err(|e| MediaError::TranscodeError(format!("Cannot create transcode dir: {e}")))?;

        let (args, plan) = build_hls_output_args(&params, &output_dir, &storage_id);
        debug!("FFmpeg HLS args: {:?}", redacted_ffmpeg_args(&args));

        let mut command = media_command(&self.ffmpeg_path);
        command
            .args(&args)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped());
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                let _ = tokio::fs::remove_dir_all(&output_dir).await;
                return Err(MediaError::TranscodeError(format!(
                    "Failed to spawn FFmpeg HLS: {error}"
                )));
            }
        };

        let stderr = child.stderr.take();

        let generation = Uuid::new_v4();
        let registration = self.lock_registry();
        if self.shutting_down.load(Ordering::Acquire) {
            drop(registration);
            let _ = child.start_kill();
            if matches!(
                tokio::time::timeout(Duration::from_secs(3), child.wait()).await,
                Ok(Ok(_))
            ) {
                let _ = tokio::fs::remove_dir_all(&output_dir).await;
            }
            return Err(MediaError::ServiceUnavailable(
                "Server is shutting down; HLS transcode cancelled".into(),
            ));
        }
        let access = HlsAccessContext::with_auth_session(
            auth_session_id.clone(),
            device_id.clone(),
            item_id.clone(),
            user_id,
            request_meta,
        );
        self.hls_outputs.insert(
            storage_id.clone(),
            HlsOutputInfo {
                session_id: session_id.clone(),
                access: Arc::clone(&access),
                generation,
                plan: plan.clone(),
                output_dir: output_dir.clone(),
                last_access_unix: Arc::new(AtomicI64::new(chrono::Utc::now().timestamp())),
                completed_at_unix: Arc::new(AtomicI64::new(0)),
                completed_successfully: Arc::new(AtomicBool::new(false)),
            },
        );
        self.hls_reaper_notify.notify_one();

        let playlist = output_dir.join(format!("{storage_id}.m3u8"));
        let (outcome_tx, outcome_rx) = watch::channel(ProcessOutcome::Running);
        self.hls_sessions.insert(
            session_id.clone(),
            HlsSessionInfo {
                storage_id: storage_id.clone(),
                generation,
                access,
                params,
                fell_back_to_software,
                playlist_path: playlist.clone(),
                outcome_tx: outcome_tx.clone(),
            },
        );

        let handle_plan = plan.clone();
        self.track_child(
            child,
            stderr,
            "HLS",
            TranscodeTaskInfo {
                session_id: session_id.clone(),
                auth_session_id,
                user_id: parsed_user_id,
                device_id,
                item_id,
                plan,
                generation,
            },
            Some(storage_id.clone()),
            Some(outcome_tx),
            permit,
        );
        drop(registration);

        Ok(HlsSessionHandle {
            plan: handle_plan,
            generation,
            storage_id,
            playlist_path: playlist,
            outcome_rx,
        })
    }

    fn hls_fallback_superseded(&self, session_id: &str, expected: &HlsFallbackTarget) -> bool {
        let output_still_current = self
            .hls_outputs
            .get(&expected.storage_id)
            .is_some_and(|o| o.generation == expected.generation && o.session_id == session_id);
        if !output_still_current {
            return true;
        }
        self.active_tasks
            .get(session_id)
            .is_some_and(|task| task.generation != expected.generation)
            || self
                .hls_sessions
                .get(session_id)
                .is_some_and(|session| session.storage_id != expected.storage_id)
    }
}
