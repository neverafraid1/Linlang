use super::*;

fn consume_stored_notify(notify: &Notify) {
    let _ = futures_util::FutureExt::now_or_never(notify.notified());
}

impl TranscodeManager {
    pub(super) fn ensure_hls_reaper(&self) {
        if self
            .hls_reaper_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let clock_base = self.clock_base;
        let outputs = Arc::downgrade(&self.hls_outputs);
        let sessions = Arc::downgrade(&self.hls_sessions);
        let controls = Arc::downgrade(&self.process_controls);
        let notify = Arc::downgrade(&self.hls_reaper_notify);
        let ended = Arc::downgrade(&self.transcode_ended_notify);
        #[cfg(test)]
        let wakeups = Arc::downgrade(&self.reaper_wakeups);

        tokio::spawn(async move {
            #[cfg(test)]
            let mut count_next_wakeup = false;
            loop {
                let (Some(outputs_arc), Some(sessions_arc), Some(controls_arc), Some(notify_arc)) = (
                    outputs.upgrade(),
                    sessions.upgrade(),
                    controls.upgrade(),
                    notify.upgrade(),
                ) else {
                    return;
                };
                #[cfg(test)]
                {
                    if count_next_wakeup && let Some(counter) = wakeups.upgrade() {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                    count_next_wakeup = true;
                }

                consume_stored_notify(&notify_arc);
                let removed = reap_hls_outputs(
                    &outputs_arc,
                    &sessions_arc,
                    &controls_arc,
                    monotonic_now_secs(clock_base),
                )
                .await;
                if removed && let Some(ended_arc) = ended.upgrade() {
                    ended_arc.notify_waiters();
                }

                let notified = notify_arc.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();

                let earliest_deadline = next_hls_reap_deadline(
                    &outputs_arc,
                    &controls_arc,
                    monotonic_now_secs(clock_base),
                    tokio::time::Instant::now(),
                );
                drop((outputs_arc, sessions_arc, controls_arc));

                match earliest_deadline {
                    None => {
                        notified.await;
                    }
                    Some(deadline) => {
                        tokio::select! {
                            _ = tokio::time::sleep_until(deadline) => {}
                            _ = &mut notified => {}
                        }
                    }
                }
            }
        });
    }
}

pub(super) fn next_hls_reap_deadline(
    outputs: &DashMap<String, HlsOutputInfo>,
    controls: &DashMap<String, ProcessControl>,
    now_unix: i64,
    now_instant: tokio::time::Instant,
) -> Option<tokio::time::Instant> {
    outputs
        .iter()
        .map(|entry| hls_output_deadline(entry.value(), controls, now_unix, now_instant))
        .min()
}

fn hls_output_deadline(
    output: &HlsOutputInfo,
    controls: &DashMap<String, ProcessControl>,
    now_unix: i64,
    now_instant: tokio::time::Instant,
) -> tokio::time::Instant {
    let completed_at = output.completed_at_unix.load(Ordering::Acquire);
    let last_access = output.last_access_unix.load(Ordering::Relaxed);
    let due_unix = if completed_at <= 0 {
        last_access.saturating_add(ACTIVE_HLS_IDLE_TIMEOUT.as_secs() as i64)
    } else {
        let retention = if output.completed_successfully.load(Ordering::Acquire) {
            HLS_IDLE_RETENTION
        } else {
            FAILED_HLS_IDLE_RETENTION
        };
        completed_at
            .max(last_access)
            .saturating_add(retention.as_secs() as i64)
    };
    let remaining_secs = due_unix.saturating_sub(now_unix);
    if remaining_secs > 0 {
        return now_instant + Duration::from_secs(remaining_secs as u64);
    }
    let still_running = controls.get(&output.session_id).is_some_and(|control| {
        control.generation == output.generation && !control.outcome_rx.borrow().is_finished()
    });
    if still_running {
        now_instant + Duration::from_secs(1)
    } else {
        now_instant
    }
}

pub(super) async fn reap_hls_outputs(
    outputs: &DashMap<String, HlsOutputInfo>,
    sessions: &DashMap<String, HlsSessionInfo>,
    controls: &DashMap<String, ProcessControl>,
    now_unix: i64,
) -> bool {
    let mut removed_or_abandoned = false;
    let abandoned: Vec<(String, String, Uuid)> = outputs
        .iter()
        .filter(|output| hls_output_is_abandoned(output.value(), now_unix))
        .map(|output| {
            (
                output.key().clone(),
                output.session_id.clone(),
                output.generation,
            )
        })
        .collect();
    for (storage_id, session_id, generation) in abandoned {
        // Recheck after collection: a segment request may have refreshed this
        // output, or the client may have replaced the same PlaySessionId.
        if !outputs.get(&storage_id).is_some_and(|output| {
            output.generation == generation && hls_output_is_abandoned(output.value(), now_unix)
        }) {
            continue;
        }
        sessions.remove_if(&session_id, |_, session| session.storage_id == storage_id);
        if let Some(control) = controls
            .get(&session_id)
            .filter(|control| control.generation == generation)
        {
            let _ = control.cancel_tx.send(true);
        }
        // Start the short failed-output retention even if the child is stuck
        // in the operating system and never reports its own exit status.
        if let Some(output) = outputs.get(&storage_id) {
            output
                .completed_at_unix
                .compare_exchange(0, now_unix, Ordering::AcqRel, Ordering::Acquire)
                .ok();
        }
        removed_or_abandoned = true;
        warn!(%session_id, %storage_id, "Cancelled abandoned HLS transcode");
    }

    let expired: Vec<String> = outputs
        .iter()
        .filter(|output| hls_output_is_expired(output.value(), now_unix))
        .map(|output| output.key().clone())
        .collect();
    for storage_id in expired {
        let still_running = outputs.get(&storage_id).is_some_and(|output| {
            controls.get(&output.session_id).is_some_and(|control| {
                control.generation == output.generation
                    && !control.outcome_rx.borrow().is_finished()
            })
        });
        if still_running {
            if let Some(output) = outputs.get(&storage_id)
                && let Some(control) = controls
                    .get(&output.session_id)
                    .filter(|control| control.generation == output.generation)
            {
                let _ = control.cancel_tx.send(true);
            }
            continue;
        }
        if let Some((_, output)) = outputs.remove_if(&storage_id, |_, output| {
            hls_output_is_expired(output, now_unix)
        }) {
            sessions.remove_if(&output.session_id, |_, session| {
                session.storage_id == storage_id
            });
            remove_hls_dir(&output.output_dir).await;
            removed_or_abandoned = true;
        }
    }
    removed_or_abandoned
}

fn hls_output_is_abandoned(output: &HlsOutputInfo, now_unix: i64) -> bool {
    output.completed_at_unix.load(Ordering::Acquire) <= 0
        && now_unix.saturating_sub(output.last_access_unix.load(Ordering::Relaxed))
            >= ACTIVE_HLS_IDLE_TIMEOUT.as_secs() as i64
}

fn hls_output_is_expired(output: &HlsOutputInfo, now_unix: i64) -> bool {
    let completed_at = output.completed_at_unix.load(Ordering::Acquire);
    if completed_at <= 0 {
        return false;
    }
    let last_access = output.last_access_unix.load(Ordering::Relaxed);
    let retention = if output.completed_successfully.load(Ordering::Acquire) {
        HLS_IDLE_RETENTION
    } else {
        FAILED_HLS_IDLE_RETENTION
    };
    now_unix.saturating_sub(completed_at.max(last_access)) >= retention.as_secs() as i64
}

pub(super) async fn remove_hls_dir(dir: &std::path::Path) {
    if let Err(error) = tokio::fs::remove_dir_all(dir).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        warn!("Failed to clean up HLS dir {}: {error}", dir.display());
    }
}
