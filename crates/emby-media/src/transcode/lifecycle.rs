use super::*;

/// Result of draining active transcodes during server shutdown/restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ShutdownReport {
    pub remaining_processes: usize,
    pub remaining_launches: usize,
}

impl ShutdownReport {
    pub fn is_clean(&self) -> bool {
        self.remaining_processes == 0 && self.remaining_launches == 0
    }
}

#[derive(Default, Clone, Copy)]
pub(super) struct StopFilter<'a> {
    pub(super) play_session_id: Option<&'a str>,
    pub(super) auth_session_id: Option<&'a str>,
    pub(super) item_id: Option<&'a str>,
    pub(super) item_ids: Option<&'a std::collections::HashSet<i64>>,
    pub(super) exclude_auth_session_id: Option<&'a str>,
    pub(super) user_id: Option<Uuid>,
    pub(super) device_id: Option<&'a str>,
}

impl StopFilter<'_> {
    fn matches(
        &self,
        play_session: &str,
        auth_session: &str,
        owner_uid: Option<Uuid>,
        device: &str,
    ) -> bool {
        self.play_session_id.is_none_or(|id| id == play_session)
            && self
                .auth_session_id
                .is_none_or(|id| !auth_session.is_empty() && id == auth_session)
            && self
                .exclude_auth_session_id
                .is_none_or(|keep| auth_session != keep)
            && self.device_id.is_none_or(|id| id == device)
            && self.user_id.is_none_or(|uid| owner_uid == Some(uid))
    }
}

impl TranscodeManager {
    /// Cancel a transcode session by session ID.
    pub fn cancel(&self, session_id: &str) -> bool {
        let Some(control) = self.process_controls.get(session_id) else {
            return false;
        };
        let _ = control.cancel_tx.send(true);
        true
    }

    /// Stop a transcode only when it belongs to `(user_id, device_id)`.
    pub async fn stop_for_caller(&self, session_id: &str, user_id: Uuid, device_id: &str) -> bool {
        self.stop_matching(StopFilter {
            play_session_id: Some(session_id),
            user_id: Some(user_id),
            device_id: Some(device_id),
            ..Default::default()
        })
        .await
    }

    pub(super) fn stop_snapshot(
        &self,
        filter: StopFilter<'_>,
        revoke_fallbacks: bool,
    ) -> HashMap<String, StopTargets> {
        let _registration = self.lock_registry();
        let mut snapshot = HashMap::<String, StopTargets>::new();
        for task in self.active_tasks.iter() {
            if filter.matches(
                task.key(),
                &task.auth_session_id,
                task.user_id,
                &task.device_id,
            ) && filter.item_id.is_none_or(|id| id == task.item_id)
                && filter
                    .item_ids
                    .is_none_or(|ids| matches_item_id_set(&task.item_id, ids))
            {
                let targets = snapshot.entry(task.key().clone()).or_default();
                targets.active_generation = Some(task.generation);
            }
        }
        let mut revoked_fallbacks = Vec::new();
        for reservation in self.progressive_fallbacks.iter() {
            if filter.matches(
                reservation.key(),
                &reservation.auth_session_id,
                reservation.user_id,
                &reservation.device_id,
            ) && filter.item_id.is_none_or(|id| id == reservation.item_id)
                && filter
                    .item_ids
                    .is_none_or(|ids| matches_item_id_set(&reservation.item_id, ids))
            {
                let targets = snapshot.entry(reservation.key().clone()).or_default();
                targets.fallback_generation = Some(reservation.generation);
                if revoke_fallbacks {
                    revoked_fallbacks.push((reservation.key().clone(), reservation.generation));
                }
            }
        }
        let mut removed_fallback = false;
        for (session_id, generation) in revoked_fallbacks {
            if self
                .progressive_fallbacks
                .remove_if(&session_id, |_, r| r.generation == generation)
                .is_some()
            {
                removed_fallback = true;
            }
        }
        if removed_fallback {
            self.transcode_ended_notify.notify_waiters();
        }
        for output in self.hls_outputs.iter() {
            let owner_uid = Uuid::parse_str(&output.access.user_id).ok();
            if filter.matches(
                &output.session_id,
                &output.access.auth_session_id,
                owner_uid,
                &output.access.device_id,
            ) && filter.item_id.is_none_or(|id| {
                id == output.access.item_id || id == output.access.requested_item_id
            }) && filter.item_ids.is_none_or(|ids| {
                matches_item_id_set(&output.access.item_id, ids)
                    || matches_item_id_set(&output.access.requested_item_id, ids)
            }) {
                let targets = snapshot.entry(output.session_id.clone()).or_default();
                // A Stop can name the logical item, while the active task
                // records the physical version. Match the exact output owner.
                if (filter.item_id.is_some() || filter.item_ids.is_some())
                    && targets.active_generation.is_none()
                    && self
                        .process_controls
                        .get(&output.session_id)
                        .is_some_and(|control| control.generation == output.generation)
                {
                    targets.active_generation = Some(output.generation);
                }
                targets.outputs.push(HlsOutputTarget {
                    storage_id: output.key().clone(),
                    output_dir: output.output_dir.clone(),
                    generation: output.generation,
                });
            }
        }
        snapshot
    }

    pub(super) async fn stop_matching(&self, filter: StopFilter<'_>) -> bool {
        // Capture every session (and atomically revoke pending progressive
        // fallback reservations under `registry_lock`) before waiting for the
        // first session lock or child. Any racing software fallback holding
        // `session_lock` deterministically observes cancellation when it
        // acquires `registry_lock` to publish its child.
        let snapshot = self.stop_snapshot(filter, true);
        let stopped = !snapshot.is_empty();
        for (id, targets) in snapshot {
            let session_lock = self.session_locks.lock_for(id.clone());
            let _gate = session_lock.lock().await;
            self.stop_locked(&id, targets).await;
        }
        stopped
    }

    pub(super) fn signal_matching_process(
        &self,
        session_id: &str,
        generation: Option<Uuid>,
    ) -> Option<watch::Receiver<ProcessOutcome>> {
        self.process_controls.get(session_id).and_then(|control| {
            if Some(control.generation) != generation {
                return None;
            }
            let _ = control.cancel_tx.send(true);
            Some(control.outcome_rx.clone())
        })
    }

    pub(super) async fn wait_for_process_exit(
        outcome_rx: Option<watch::Receiver<ProcessOutcome>>,
    ) -> bool {
        let Some(mut rx) = outcome_rx else {
            return true;
        };
        if rx.borrow().is_finished() {
            return true;
        }
        let waited = tokio::time::timeout(Duration::from_secs(3), async {
            rx.wait_for(ProcessOutcome::is_finished).await.map(|_| ())
        })
        .await;
        match waited {
            Ok(Ok(())) => true,
            Ok(Err(_)) => rx.borrow().is_finished(),
            Err(_) => {
                warn!("Timed out waiting for FFmpeg process to exit after cancellation");
                rx.borrow().is_finished()
            }
        }
    }

    pub(super) fn detach_matching_output(
        &self,
        session_id: &str,
        target: HlsOutputTarget,
    ) -> Option<PathBuf> {
        let (_, output) = self
            .hls_outputs
            .remove_if(&target.storage_id, |_, output| {
                output.generation == target.generation && output.output_dir == target.output_dir
            })?;
        self.hls_sessions.remove_if(session_id, |_, session| {
            session.storage_id == target.storage_id
        });
        self.transcode_ended_notify.notify_waiters();
        Some(output.output_dir)
    }

    fn is_process_generation_alive(&self, session_id: &str, generation: Uuid) -> bool {
        self.process_controls
            .get(session_id)
            .is_some_and(|control| {
                control.generation == generation && !control.outcome_rx.borrow().is_finished()
            })
    }

    pub(super) async fn stop_locked(&self, session_id: &str, targets: StopTargets) -> bool {
        if let Some(fallback_gen) = targets.fallback_generation {
            self.progressive_fallbacks
                .remove_if(session_id, |_, r| r.generation == fallback_gen);
        }
        let exited = Self::wait_for_process_exit(
            self.signal_matching_process(session_id, targets.active_generation),
        )
        .await;
        for target in targets.outputs {
            let output_still_active = (!exited
                && Some(target.generation) == targets.active_generation)
                || self.is_process_generation_alive(session_id, target.generation);
            if output_still_active {
                self.hls_sessions.remove_if(session_id, |_, session| {
                    session.storage_id == target.storage_id
                });
                warn!(
                    %session_id,
                    storage_id = %target.storage_id,
                    "Retaining HLS directory while FFmpeg child is still exiting"
                );
                continue;
            }
            if let Some(dir) = self.detach_matching_output(session_id, target) {
                remove_hls_dir(&dir).await;
            }
        }
        exited
    }

    /// Close new transcode admission, cancel every active FFmpeg child, drain
    /// any concurrent in-flight spawns racing with shutdown (preventing
    /// orphaned children across `System/Restart` `exec()`), and clean up HLS
    /// temp directories whose owning processes have confirmed exit.
    pub async fn shutdown_all(&self) -> ShutdownReport {
        {
            let _reg = self.lock_registry();
            self.shutting_down.store(true, Ordering::Release);
            self.progressive_fallbacks.clear();
        }
        self.cancel_and_wait_registered().await;
        let _ = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let notified = self.launches_drained.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.in_flight_launches.load(Ordering::Acquire) == 0 {
                    break;
                }
                notified.await;
            }
        })
        .await;
        // Final sweep for any launch that published right before observing `shutting_down`.
        self.cancel_and_wait_registered().await;
        self.clear_all_hls_outputs().await;
        ShutdownReport {
            remaining_processes: self
                .process_controls
                .iter()
                .filter(|entry| !entry.value().outcome_rx.borrow().is_finished())
                .count(),
            remaining_launches: self.in_flight_launches.load(Ordering::Acquire),
        }
    }

    async fn cancel_and_wait_registered(&self) {
        let mut outcome_receivers = Vec::new();
        for entry in self.process_controls.iter() {
            let _ = entry.value().cancel_tx.send(true);
            outcome_receivers.push(entry.value().outcome_rx.clone());
        }
        if !outcome_receivers.is_empty() {
            let wait_all = async {
                for mut rx in outcome_receivers {
                    let _ = rx.wait_for(ProcessOutcome::is_finished).await;
                }
            };
            let _ = tokio::time::timeout(Duration::from_secs(3), wait_all).await;
        }
    }

    async fn clear_all_hls_outputs(&self) {
        self.hls_sessions.clear();
        let outputs: Vec<(String, String, Uuid, PathBuf)> = self
            .hls_outputs
            .iter()
            .map(|o| {
                (
                    o.key().clone(),
                    o.session_id.clone(),
                    o.generation,
                    o.output_dir.clone(),
                )
            })
            .collect();
        for (storage_id, session_id, generation, dir) in outputs {
            if self.is_process_generation_alive(&session_id, generation) {
                warn!(
                    %session_id,
                    %storage_id,
                    "Skipping HLS directory removal during shutdown because owning FFmpeg process is still alive"
                );
                continue;
            }
            self.hls_outputs.remove(&storage_id);
            remove_hls_dir(&dir).await;
        }
        self.transcode_ended_notify.notify_waiters();
    }

    /// Returns `true` when `session_id` has an active transcode, pending
    /// progressive fallback reservation, or tracked HLS session/output owned
    /// by a different `(user_id, device_id)` caller.
    pub fn session_owned_by_other_caller(
        &self,
        session_id: &str,
        user_id: Uuid,
        device_id: &str,
    ) -> bool {
        if let Some(task) = self.active_tasks.get(session_id)
            && caller_mismatch(task.user_id, &task.device_id, user_id, device_id)
        {
            return true;
        }
        if let Some(reservation) = self.progressive_fallbacks.get(session_id)
            && caller_mismatch(
                reservation.user_id,
                &reservation.device_id,
                user_id,
                device_id,
            )
        {
            return true;
        }
        if let Some(session) = self.hls_sessions.get(session_id) {
            let owner_uid = Uuid::parse_str(&session.access.user_id).ok();
            if caller_mismatch(owner_uid, &session.access.device_id, user_id, device_id) {
                return true;
            }
        }
        self.hls_outputs.iter().any(|output| {
            output.session_id == session_id
                && caller_mismatch(
                    Uuid::parse_str(&output.access.user_id).ok(),
                    &output.access.device_id,
                    user_id,
                    device_id,
                )
        })
    }

    fn cancel_matching(&self, filter: StopFilter<'_>) {
        let snapshot = self.stop_snapshot(filter, true);
        if snapshot.is_empty() {
            return;
        }
        let mut cleanup_work: Vec<(Option<watch::Receiver<ProcessOutcome>>, Vec<PathBuf>)> =
            Vec::new();
        for (session_id, targets) in snapshot {
            if let Some(fallback_gen) = targets.fallback_generation {
                self.progressive_fallbacks
                    .remove_if(&session_id, |_, r| r.generation == fallback_gen);
            }
            let exit_rx = self.signal_matching_process(&session_id, targets.active_generation);
            let dirs_to_remove: Vec<_> = targets
                .outputs
                .into_iter()
                .filter_map(|target| self.detach_matching_output(&session_id, target))
                .collect();
            if !dirs_to_remove.is_empty() {
                cleanup_work.push((exit_rx, dirs_to_remove));
            }
        }
        if !cleanup_work.is_empty()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            handle.spawn(async move {
                for (exit_rx, dirs) in cleanup_work {
                    if !Self::wait_for_process_exit(exit_rx.clone()).await {
                        // Do not delete directories while the child is still live;
                        // wait until it actually finishes before removing them.
                        let Some(mut rx) = exit_rx else {
                            continue;
                        };
                        if rx.wait_for(ProcessOutcome::is_finished).await.is_err()
                            && !rx.borrow().is_finished()
                        {
                            continue;
                        }
                    }
                    for dir in dirs {
                        remove_hls_dir(&dir).await;
                    }
                }
            });
        }
    }

    /// Capture and signal only generations owned by this login. A client
    /// without a play ID can still stop its implicit HLS output.
    pub fn cancel_reported_playback(
        &self,
        auth_session: &str,
        user: Uuid,
        device: &str,
        play_id: Option<&str>,
        item: Option<i64>,
    ) {
        let item = item.filter(|_| play_id.is_none()).map(|id| id.to_string());
        self.cancel_matching(StopFilter {
            auth_session_id: Some(auth_session),
            user_id: Some(user),
            device_id: Some(device),
            play_session_id: play_id,
            item_id: item.as_deref(),
            ..Default::default()
        });
    }

    /// Cancel all active progressive/HLS transcodes, pending fallbacks, and
    /// tracked HLS sessions/outputs whose physical `item_id` or
    /// `requested_item_id` matches any ID in `item_ids`.
    pub fn cancel_by_items(&self, item_ids: &std::collections::HashSet<i64>) {
        if item_ids.is_empty() {
            return;
        }
        self.cancel_matching(StopFilter {
            item_ids: Some(item_ids),
            ..Default::default()
        });
    }

    /// Cancel all active transcodes and remove tracked HLS sessions and output
    /// directories for a device once their owning processes confirm exit.
    pub fn cancel_by_device(&self, device_id: &str) {
        self.cancel_matching(StopFilter {
            device_id: Some(device_id),
            ..Default::default()
        });
    }

    /// Cancel all active transcodes, pending fallbacks, and HLS outputs owned
    /// by a specific authenticated session ID (`auth.session_id`).
    pub fn cancel_by_auth_session(&self, auth_session_id: &str) {
        if auth_session_id.is_empty() {
            return;
        }
        self.cancel_matching(StopFilter {
            auth_session_id: Some(auth_session_id),
            ..Default::default()
        });
    }

    /// Cancel all active transcodes, pending fallbacks, and HLS outputs owned
    /// by `user_id`.
    pub fn cancel_by_user(&self, user_id: Uuid) {
        self.cancel_matching(StopFilter {
            user_id: Some(user_id),
            ..Default::default()
        });
    }

    /// Cancel all active transcodes, pending fallbacks, and HLS outputs owned
    /// by `user_id`, optionally sparing `keep_auth_session_id`.
    pub fn cancel_by_user_except_session(&self, user_id: Uuid, keep_auth_session_id: Option<&str>) {
        let exclude_auth_session_id = keep_auth_session_id.filter(|id| !id.is_empty());
        self.cancel_matching(StopFilter {
            user_id: Some(user_id),
            exclude_auth_session_id,
            ..Default::default()
        });
    }

    /// Cancel every active transcode and remove all tracked HLS output
    /// directories owned by `device_id`.
    pub async fn stop_all_for_device(&self, device_id: &str) {
        self.stop_matching(StopFilter {
            device_id: Some(device_id),
            ..Default::default()
        })
        .await;
    }

    /// Cancel every active transcode and remove all tracked HLS output
    /// directories owned specifically by `(user_id, device_id)`.
    pub async fn stop_all_for_caller_device(&self, user_id: Uuid, device_id: &str) {
        self.stop_matching(StopFilter {
            user_id: Some(user_id),
            device_id: Some(device_id),
            ..Default::default()
        })
        .await;
    }

    /// Stop the session and clean up its HLS outputs in one operation. Used
    /// for administrator cancellation where there is no device restriction.
    pub async fn cleanup_hls(&self, session_id: &str) {
        self.stop_matching(StopFilter {
            play_session_id: Some(session_id),
            ..Default::default()
        })
        .await;
    }

    /// Remove HLS directories left by a previous server process.
    pub async fn cleanup_orphaned_hls(&self) -> MediaResult<usize> {
        let mut entries = match tokio::fs::read_dir(&self.transcode_dir).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(error) => {
                return Err(MediaError::IoError(std::io::Error::new(
                    error.kind(),
                    format!(
                        "Cannot read transcode directory {}: {error}",
                        self.transcode_dir.display()
                    ),
                )));
            }
        };

        let mut removed = 0usize;
        while let Some(entry) = entries.next_entry().await.map_err(|error| {
            MediaError::IoError(std::io::Error::new(
                error.kind(),
                format!(
                    "Cannot enumerate transcode directory {}: {error}",
                    self.transcode_dir.display()
                ),
            ))
        })? {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.len() != 32 || !name.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                continue;
            }
            let file_type = entry.file_type().await.map_err(|error| {
                MediaError::IoError(std::io::Error::new(
                    error.kind(),
                    format!(
                        "Cannot inspect transcode output {}: {error}",
                        entry.path().display()
                    ),
                ))
            })?;
            if file_type.is_dir() {
                remove_hls_dir(&entry.path()).await;
                removed += 1;
            }
        }
        Ok(removed)
    }
}
