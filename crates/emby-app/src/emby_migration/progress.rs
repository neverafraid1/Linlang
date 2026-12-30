use super::*;

/// Persists non-terminal `emby_import_jobs` progress (including structured
/// `SummaryJson`) BEFORE broadcasting the matching `EmbyMigrationProgress`
/// WebSocket event. Terminal (`Done=true`) progress is settled exclusively by
/// the supervisor via [`settle_import_job`] after invalidating caches.
pub(super) struct ProgressReporter<'a> {
    pub(super) state: &'a MigrationService,
    pub(super) job_id: Uuid,
    pub(super) progress: MigrationProgress,
    pub(super) pending_hierarchy: PendingHierarchy,
    pub(super) already_settled: bool,
    last_report: Option<(Instant, String)>,
}

impl<'a> ProgressReporter<'a> {
    pub(super) fn new(state: &'a MigrationService, job_id: Uuid) -> Self {
        Self {
            state,
            job_id,
            progress: MigrationProgress {
                phase: "connect".into(),
                message: "正在读取源 Emby 配置".into(),
                ..Default::default()
            },
            pending_hierarchy: PendingHierarchy::default(),
            already_settled: false,
            last_report: None,
        }
    }

    pub(super) fn is_stopped(&self) -> bool {
        self.already_settled || self.progress.done
    }

    pub(super) async fn report_progress(&mut self, force: bool) {
        if self.is_stopped() {
            return;
        }
        let now = Instant::now();
        if !force && !self.progress.due_for_report(self.last_report.as_ref(), now) {
            return;
        }
        self.last_report = Some((now, self.progress.phase.clone()));
        if !publish_progress(self.state, self.job_id, &self.progress).await {
            self.already_settled = true;
        }
    }

    /// Marks the local progress snapshot as failed without publishing yet; the
    /// supervisor settles cache invalidation, DB persistence, and WS broadcast.
    pub(super) fn fail(&mut self, message: impl Into<String>) {
        self.progress.fail(message);
    }
}

fn progress_update<'s>(
    progress: &'s MigrationProgress,
    summary_json: &'s Value,
) -> import_jobs::ProgressUpdate<'s> {
    import_jobs::ProgressUpdate {
        phase: &progress.phase,
        current_name: progress.current_name.as_deref(),
        current_type: progress.current_type.as_deref(),
        processed: progress.processed,
        total: progress.total,
        imported: progress.imported,
        skipped: progress.skipped,
        failed: progress.failed,
        message: &progress.message,
        done: progress.done,
        cancelled: progress.cancelled,
        error: progress.error.as_deref(),
        summary_json: Some(summary_json),
    }
}

async fn publish_progress(
    state: &MigrationService,
    job_id: Uuid,
    progress: &MigrationProgress,
) -> bool {
    let summary_json = match serde_json::to_value(&progress.summary) {
        Ok(summary) => summary,
        Err(error) => {
            tracing::error!(%job_id, %error, "Cannot encode Emby import summary");
            return true;
        }
    };
    let update = progress_update(progress, &summary_json);
    let job_state = update.state();
    match import_jobs::update(&state.db, job_id, &update).await {
        Ok(true) => {}
        Ok(false) => return false,
        Err(error) => {
            tracing::error!(%job_id, %error, "Cannot persist Emby import progress");
            return true;
        }
    }
    state.broadcast_admin_ws(crate::runtime::WsMessage {
        message_type: "EmbyMigrationProgress".into(),
        data: json!({
            "JobId": job_id,
            "State": job_state,
            "Phase": progress.phase,
            "CurrentName": progress.current_name,
            "CurrentType": progress.current_type,
            "Processed": progress.processed,
            "Total": progress.total,
            "Imported": progress.imported,
            "Skipped": progress.skipped,
            "Failed": progress.failed,
            "Message": progress.message,
            "Done": progress.done,
            "Error": progress.error,
            "SummaryJson": summary_json,
        }),
        message_id: Uuid::new_v4().to_string(),
    });
    true
}

async fn settle_in_order<I, P>(invalidate: I, publish: P)
where
    I: Future<Output = ()>,
    P: Future<Output = ()>,
{
    invalidate.await;
    publish.await;
}

/// Authoritative terminal settlement owned by the migration supervisor (while
/// holding the exclusive migration permit). Always invalidates visible library
/// and resource-kind caches BEFORE persisting terminal DB state or broadcasting
/// WebSocket `Done=true`, covering normal completion, cancellation, error, and
/// worker panic uniformly.
pub(super) async fn settle_import_job(
    state: &MigrationService,
    job_id: Uuid,
    outcome: WorkerOutcome,
) {
    settle_in_order(
        async {
            state.invalidate_all_visible_library_ids().await;
            state.media_cache.clear_media_resource_kinds();
        },
        async {
            match outcome {
                WorkerOutcome::Terminal(progress) => {
                    let _ = publish_progress(state, job_id, &progress).await;
                }
                WorkerOutcome::Fatal(reason) => {
                    fail_job_and_broadcast(state, job_id, &reason).await;
                }
                WorkerOutcome::AlreadySettled => {}
            }
        },
    )
    .await;
}

async fn fail_job_and_broadcast(state: &MigrationService, job_id: Uuid, reason: &str) {
    let reason = sanitized_display(reason, MAX_DETAIL_CHARS);
    match import_jobs::mark_failed(&state.db, job_id, &reason).await {
        Ok(true) => {}
        Ok(false) => return,
        Err(update_error) => {
            tracing::error!(%job_id, %update_error, "Cannot mark Emby import job as failed");
            return;
        }
    }
    state.broadcast_admin_ws(crate::runtime::WsMessage {
        message_type: "EmbyMigrationProgress".into(),
        data: json!({
            "JobId": job_id,
            "State": "Failed",
            "Done": true,
            "Error": reason,
        }),
        message_id: Uuid::new_v4().to_string(),
    });
}

/// Tracks a library's reserved `1` placeholder slot in `MigrationProgress.total`
/// so each real item is counted once (no 2x metadata+artwork doubling and no `+1`
/// library inflation once items are discovered), while empty libraries still
/// consume their single reserved slot on completion.
#[derive(Default)]
pub struct LibraryProgressBudget {
    reserved_consumed: bool,
    budgeted_items: usize,
    processed_items: usize,
}

impl LibraryProgressBudget {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_pass_estimate(&mut self, progress: &mut MigrationProgress, est: usize) {
        if est == 0 {
            return;
        }
        if !self.reserved_consumed {
            progress.total = progress.total.saturating_add(est.saturating_sub(1));
            self.reserved_consumed = true;
        } else {
            progress.total = progress.total.saturating_add(est);
        }
        self.budgeted_items = self.budgeted_items.saturating_add(est);
    }

    pub fn record_item_processed(&mut self, progress: &mut MigrationProgress) {
        self.processed_items += 1;
        if !self.reserved_consumed {
            self.reserved_consumed = true;
            self.budgeted_items = self.budgeted_items.max(1);
        }
        if self.processed_items > self.budgeted_items {
            self.budgeted_items += 1;
            progress.total = progress.total.saturating_add(1);
        }
        progress.processed = progress.processed.saturating_add(1);
        progress.total = progress.total.max(progress.processed);
    }

    pub fn finish(&mut self, progress: &mut MigrationProgress) {
        if !self.reserved_consumed {
            progress.processed = progress.processed.saturating_add(1);
            progress.total = progress.total.max(progress.processed);
            self.reserved_consumed = true;
        }
    }

    pub(super) fn processed_items(&self) -> usize {
        self.processed_items
    }

    pub(super) fn budgeted_items(&self) -> usize {
        self.budgeted_items.max(self.processed_items)
    }
}

pub fn format_people_progress(library_name: &str, done: usize, total: usize) -> String {
    format!(
        "正在准备媒体库 {library_name} 的人物资料：{} / {total}",
        done.min(total)
    )
}

pub fn format_artwork_progress(name: &str, done: usize, total: usize) -> String {
    format!("正在导入媒体图片：{} / {total}（{name}）", done.min(total))
}

pub(super) fn format_collection_artwork_progress(name: &str, done: usize, total: usize) -> String {
    format!("正在导入合集图片：{} / {total}（{name}）", done.min(total))
}

impl MigrationProgress {
    fn due_for_report(&self, last: Option<&(Instant, String)>, now: Instant) -> bool {
        self.done
            || last.is_none_or(|(time, phase)| {
                phase != &self.phase || now.duration_since(*time) >= Duration::from_millis(200)
            })
    }

    pub(super) fn record_library_failure(
        &mut self,
        stage: &str,
        library: &SourceLibrary,
        error: impl ToString,
    ) {
        self.failed += 1;
        self.record_failure_detail(
            stage,
            Some(&library.name),
            &library.name,
            Some("Library"),
            None,
            error,
        );
    }

    pub(super) fn record_collection_failure(
        &mut self,
        stage: &str,
        library: &SourceLibrary,
        name: &str,
        item_type: &str,
        error: impl ToString,
    ) {
        self.failed += 1;
        self.summary.collections.failed += 1;
        self.record_failure_detail(
            stage,
            Some(&library.name),
            name,
            Some(item_type),
            None,
            error,
        );
    }
}

pub(super) enum LibraryStage {
    Media,
    Collections,
}

impl ProgressReporter<'_> {
    async fn library_transition_applied(&mut self, result: emby_db::DbResult<bool>) -> bool {
        match result {
            Ok(true) => return true,
            Ok(false) => {
                tracing::error!(job_id = %self.job_id, "Emby import library is no longer active")
            }
            Err(error) => {
                tracing::error!(job_id = %self.job_id, %error, "Cannot persist Emby import library state")
            }
        }
        self.fail("无法记录导入媒体库状态");
        false
    }

    pub(super) async fn begin_library(&mut self, library: &SourceLibrary) -> bool {
        let result =
            import_jobs::mark_library_running(&self.state.db, self.job_id, &library.id).await;
        self.library_transition_applied(result).await
    }

    pub(super) async fn record_library_outcome(
        &mut self,
        library: &SourceLibrary,
        error: Option<&str>,
    ) -> bool {
        let result = if let Some(reason) = error {
            import_jobs::mark_library_failed(&self.state.db, self.job_id, &library.id, reason).await
        } else {
            import_jobs::mark_library_completed(&self.state.db, self.job_id, &library.id).await
        };
        if !self.library_transition_applied(result).await {
            return false;
        }
        if error.is_some() {
            self.progress.summary.libraries.failed += 1;
        } else {
            self.progress.summary.libraries.imported += 1;
        }
        true
    }

    pub(super) async fn finish_library(
        &mut self,
        library: &SourceLibrary,
        stage: LibraryStage,
        failed: bool,
    ) {
        let (phase, kind, label, reason) = match stage {
            LibraryStage::Media => (
                "library",
                "Library",
                "媒体库",
                "部分项目未成功导入，可重新导入此媒体库",
            ),
            LibraryStage::Collections => (
                "collection",
                "CollectionLibrary",
                "合集",
                "部分合集或图片未成功导入，可重新导入此媒体库",
            ),
        };
        if !self
            .record_library_outcome(library, failed.then_some(reason))
            .await
        {
            return;
        }
        let suffix = if failed { "，但有部分失败" } else { "" };
        self.progress.enter_phase(
            phase,
            Some(&library.name),
            Some(kind),
            format!("{label} {} 导入完成{suffix}", library.name),
        );
        self.report_progress(true).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_failures_wait_for_the_interval_but_phase_changes_and_terminal_states_flush() {
        let mut progress = MigrationProgress::default();
        progress.enter_phase("metadata", None, None, "importing");
        let now = Instant::now();
        assert!(progress.due_for_report(None, now));
        let last = (now, progress.phase.clone());
        progress.failed += 1;
        assert!(!progress.due_for_report(Some(&last), now + Duration::from_millis(199)));
        assert!(progress.due_for_report(Some(&last), now + Duration::from_millis(200)));
        progress.enter_phase("artwork", None, None, "artwork");
        assert!(progress.due_for_report(Some(&last), now));
        progress.done = true;
        assert!(progress.due_for_report(Some(&(now, progress.phase.clone())), now));
    }

    #[tokio::test]
    async fn supervisor_settlement_invalidates_caches_strictly_before_terminal_broadcast() {
        use std::sync::{Arc, Mutex};
        use tokio::sync::oneshot;

        for label in ["complete", "cancelled", "fatal", "panic"] {
            let log: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
            let (invalidation_started_tx, invalidation_started_rx) = oneshot::channel();
            let (release_invalidation_tx, release_invalidation_rx) = oneshot::channel();
            let (done_broadcast_tx, done_broadcast_rx) = oneshot::channel();

            let log_inv = Arc::clone(&log);
            let log_pub = Arc::clone(&log);
            let settlement = tokio::spawn(async move {
                settle_in_order(
                    async move {
                        let _ = invalidation_started_tx.send(());
                        let _ = release_invalidation_rx.await;
                        log_inv.lock().unwrap().push("caches_invalidated");
                    },
                    async move {
                        log_pub.lock().unwrap().push("terminal_persisted");
                        log_pub.lock().unwrap().push("ws_done_broadcast");
                        let _ = done_broadcast_tx.send(());
                    },
                )
                .await;
            });

            // Even while cache invalidation is blocked, terminal publish MUST NOT run.
            invalidation_started_rx.await.unwrap();
            assert!(
                log.lock().unwrap().is_empty(),
                "terminal publish fired before invalidation on {label}"
            );
            let _ = release_invalidation_tx.send(());
            done_broadcast_rx.await.unwrap();
            settlement.await.unwrap();
            assert_eq!(
                *log.lock().unwrap(),
                vec![
                    "caches_invalidated",
                    "terminal_persisted",
                    "ws_done_broadcast"
                ],
                "unexpected settlement order for {label}"
            );
        }
    }
}
