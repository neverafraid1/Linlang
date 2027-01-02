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
        match publish_progress(self.state, self.job_id, &self.progress).await {
            Ok(false) => self.already_settled = true,
            Ok(true) => {}
            Err(error) => {
                tracing::warn!(job_id=%self.job_id,%error,"Cannot persist intermediate Emby import progress")
            }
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

// Admission and deferred settlement share one lifetime across all clones
// of the host service. The permit owner drains the slot before creating a
// new job, so even a prolonged outage cannot evict a pending settlement.
pub(crate) struct MigrationAdmission {
    pub(super) permit: Arc<Semaphore>,
    pending: Mutex<Option<Arc<PendingSettlement>>>,
}

impl Default for MigrationAdmission {
    fn default() -> Self {
        Self {
            permit: Arc::new(Semaphore::new(1)),
            pending: Mutex::new(None),
        }
    }
}

struct PendingSettlement {
    job_id: Uuid,
    progress: Option<MigrationProgress>,
    failure: &'static str,
}

impl MigrationAdmission {
    async fn reconcile<F, Fut>(&self, settle: F) -> AppResult<()>
    where
        F: FnOnce(Arc<PendingSettlement>) -> Fut,
        Fut: Future<Output = AppResult<()>>,
    {
        let pending = self.pending.lock().await.clone();
        let Some(pending) = pending else {
            return Ok(());
        };
        let result = settle(pending).await;
        if !matches!(&result, Err(error) if error.is_retryable_db_error()) {
            *self.pending.lock().await = None;
        }
        result
    }
}

impl MigrationService {
    /// Called with the exclusive permit. Recovery has no cancellation
    /// registration and never touches the active worker's channel.
    pub(super) async fn recover_unowned(&self) -> AppResult<()> {
        self.admission
            .reconcile(|pending| async move {
                let job_id = pending.job_id;
                if let Some(progress) = &pending.progress {
                    match publish_progress(self, job_id, progress).await {
                        Ok(_) => return Ok(()),
                        Err(error) if error.is_retryable_db_error() => return Err(error),
                        Err(error) => {
                            tracing::error!(%job_id, %error, "Cannot recover Emby import result");
                            // Only the fallback is eligible for another attempt.
                            *self.admission.pending.lock().await =
                                Some(Arc::new(PendingSettlement {
                                    job_id,
                                    progress: None,
                                    failure: pending.failure,
                                }));
                        }
                    }
                }
                fail_job_and_broadcast(self, job_id, pending.failure).await?;
                Ok(())
            })
            .await
    }

    pub(super) async fn recover_if_idle(&self) -> AppResult<()> {
        if self.admission.pending.lock().await.is_none() {
            return Ok(());
        }
        let Ok(permit) = self.admission.permit.clone().try_acquire_owned() else {
            return Ok(());
        };
        let state = self.clone();
        self.jobs
            .run_owned(async move {
                let _permit = permit;
                state.recover_unowned().await
            })
            .await
    }
}

const MIGRATION_DB_RETRY_DELAYS: [Duration; 3] = [
    Duration::from_millis(150),
    Duration::from_millis(400),
    Duration::from_millis(1000),
];

async fn sleep_retry_backoff(delay: Duration) {
    tokio::time::sleep_until(tokio::time::Instant::now() + delay).await;
}

async fn retry_creation<F, Fut, T>(job_id: Uuid, mut create: F) -> emby_db::DbResult<T>
where
    F: FnMut(Uuid) -> Fut,
    Fut: Future<Output = emby_db::DbResult<T>>,
{
    for delay in MIGRATION_DB_RETRY_DELAYS {
        match create(job_id).await {
            Err(error) if error.is_retryable_db_error() => sleep_retry_backoff(delay).await,
            result => return result,
        }
    }
    create(job_id).await
}

pub(super) async fn create_import_job(
    state: &MigrationService,
    job_id: Uuid,
    scope: &str,
    source_url: &str,
) -> emby_db::DbResult<()> {
    let result = retry_creation(job_id, |id| {
        import_jobs::create_with_id(&state.db, id, scope, source_url)
    })
    .await;
    match result {
        Ok(row) if row.state == "Queued" => Ok(()),
        Ok(_) => Err(emby_db::DbError::Conflict(
            "Emby import job already started".into(),
        )),
        // A different owner of the UUID must never be marked failed.
        Err(error @ emby_db::DbError::Conflict(_)) => Err(error),
        Err(error) => {
            record_failure(state, job_id, "无法确认导入任务创建结果", None).await;
            Err(error)
        }
    }
}

// A lost COMMIT acknowledgement is not evidence of a failed transition.
// Read back the job UUID before trying the guarded update again. Never
// regenerate the summary, or retry a permanent failure.
async fn terminal_transition<W, WF, R, RF>(
    mut write: W,
    mut reconcile: R,
) -> emby_db::DbResult<bool>
where
    W: FnMut() -> WF,
    WF: Future<Output = emby_db::DbResult<bool>>,
    R: FnMut() -> RF,
    RF: Future<Output = emby_db::DbResult<Option<bool>>>,
{
    let max_attempts = MIGRATION_DB_RETRY_DELAYS.len() + 1;
    for attempt in 0..max_attempts {
        let error = match write().await {
            Ok(false) if attempt > 0 => {
                // An earlier committed write may have lost both its ACK and
                // the first readback. Retry only the failed observation now.
                for &delay in &MIGRATION_DB_RETRY_DELAYS[attempt - 1..] {
                    match reconcile().await {
                        Err(error) if error.is_retryable_db_error() => {
                            sleep_retry_backoff(delay).await;
                        }
                        result => return result.map(|v| v == Some(true)),
                    }
                }
                return reconcile().await.map(|v| v == Some(true));
            }
            Ok(changed) => return Ok(changed),
            Err(error) if error.is_retryable_db_error() => error,
            Err(error) => return Err(error),
        };
        let Some(&delay) = MIGRATION_DB_RETRY_DELAYS.get(attempt) else {
            return match reconcile().await {
                Ok(Some(committed)) => Ok(committed),
                Ok(None) => Err(error),
                Err(check) => Err(check),
            };
        };
        match reconcile().await {
            Ok(Some(committed)) => return Ok(committed),
            Ok(None) => {}
            Err(check) if check.is_retryable_db_error() => {}
            Err(check) => return Err(check),
        }
        sleep_retry_backoff(delay).await;
    }
    unreachable!("final attempt always returns")
}

async fn publish_progress(
    state: &MigrationService,
    job_id: Uuid,
    progress: &MigrationProgress,
) -> AppResult<bool> {
    let summary_json = serde_json::to_value(&progress.summary).map_err(|err| {
        AppError::InternalError(format!("Cannot encode migration summary: {err}"))
    })?;
    let update = progress_update(progress, &summary_json);
    let job_state = update.state();
    let write = || import_jobs::update(&state.db, job_id, &update);
    let changed = if progress.done {
        terminal_transition(write, || async {
            let row = import_jobs::get(&state.db, job_id).await?;
            Ok(match row {
                Some(row) if matches!(row.state.as_str(), "Queued" | "Running") => None,
                Some(row) => Some(
                    row.state == job_state
                        && row.phase == progress.phase
                        && row.summary_json == summary_json
                        && row.message == progress.message,
                ),
                None => Some(false),
            })
        })
        .await?
    } else {
        write().await?
    };
    if !changed {
        return Ok(false);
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
    Ok(true)
}

async fn settle_in_order<I, P>(invalidate: I, publish: P)
where
    I: Future<Output = ()>,
    P: Future<Output = ()>,
{
    invalidate.await;
    publish.await;
}

async fn settle_with_registration<I, P, PFut>(
    invalidate: I,
    cancellation: (ImportCancellation, emby_core::jobs::JobCancelGuard),
    persist: P,
) where
    I: Future<Output = ()>,
    P: FnOnce(Option<CancelReason>) -> PFut,
    PFut: Future<Output = ()>,
{
    settle_in_order(invalidate, async move {
        // Lock the cancellation verdict after cache invalidation, while keeping
        // `registration` alive until terminal DB writes finish so concurrent
        // `cancel_import_job` never falls through to an unserialized DB write.
        let (receiver, registration) = cancellation;
        let reason = *receiver.borrow();
        persist(reason).await;
        drop(registration);
    })
    .await;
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
    cancellation: (ImportCancellation, emby_core::jobs::JobCancelGuard),
) {
    settle_with_registration(
        async {
            state.invalidate_all_visible_library_ids().await;
            state.media_cache.clear_media_resource_kinds();
        },
        cancellation,
        |reason| async move {
            let mut progress = match outcome {
                WorkerOutcome::Terminal(progress) => *progress,
                WorkerOutcome::Fatal(failure) if reason.is_none() => {
                    record_failure(state, job_id, failure, None).await;
                    return;
                }
                WorkerOutcome::Fatal(_) => MigrationProgress::default(),
                WorkerOutcome::AlreadySettled => return,
            };
            if let Some(reason) = reason {
                progress.cancel(reason);
            }
            if let Err(error) = publish_progress(state, job_id, &progress).await {
                tracing::error!(%job_id,%error,"Cannot settle Emby import, recording failure");
                let retry = error.is_retryable_db_error().then_some(progress);
                record_failure(
                    state,
                    job_id,
                    "无法持久化导入结果，请检查数据库和服务日志",
                    retry,
                )
                .await;
            }
        },
    )
    .await;
}

async fn record_failure(
    state: &MigrationService,
    job_id: Uuid,
    failure: &'static str,
    progress: Option<MigrationProgress>,
) {
    if let Err(error) = fail_job_and_broadcast(state, job_id, failure).await {
        tracing::error!(%job_id, %error, "Cannot mark Emby import job as failed");
        if error.is_retryable_db_error() {
            *state.admission.pending.lock().await = Some(Arc::new(PendingSettlement {
                job_id,
                progress,
                failure,
            }));
        }
    }
}

async fn fail_job_and_broadcast(
    state: &MigrationService,
    job_id: Uuid,
    reason: &str,
) -> emby_db::DbResult<()> {
    let reason = sanitized_display(reason, MAX_DETAIL_CHARS);
    let settled = terminal_transition(
        || import_jobs::mark_failed(&state.db, job_id, &reason),
        || async {
            let row = import_jobs::get(&state.db, job_id).await?;
            Ok(match row {
                Some(row) if matches!(row.state.as_str(), "Running" | "Queued") => None,
                Some(row) => {
                    Some(row.state == "Failed" && row.error.as_deref() == Some(reason.as_str()))
                }
                None => Some(false),
            })
        },
    )
    .await?;
    if !settled {
        return Ok(());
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
    Ok(())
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

    #[tokio::test(start_paused = true)]
    async fn creation_retries_the_same_uuid_only_for_transient_errors() {
        use std::future::ready;
        let id = Uuid::new_v4();
        for (code, attempts, expected_backoff) in [
            ("40003", 2, Duration::from_millis(150)),
            ("08006", 2, Duration::from_millis(150)),
            ("23505", 1, Duration::ZERO),
            ("08P01", 1, Duration::ZERO),
        ] {
            let start = tokio::time::Instant::now();
            let mut ids = Vec::new();
            let result = retry_creation(id, |observed| {
                ids.push(observed);
                ready(if ids.len() == 1 {
                    Err(emby_db::DbError::test_sqlstate(code))
                } else {
                    Ok(observed)
                })
            })
            .await;
            assert_eq!(ids, vec![id; attempts]);
            assert_eq!(result.ok(), (attempts == 2).then_some(id));
            assert_eq!(tokio::time::Instant::now() - start, expected_backoff);
        }
        let start = tokio::time::Instant::now();
        let mut calls = 0;
        let exhausted = retry_creation(id, |_| {
            calls += 1;
            ready(Err::<(), _>(emby_db::DbError::test_sqlstate("08006")))
        })
        .await;
        assert!(exhausted.is_err());
        assert_eq!(calls, 4);
        assert_eq!(
            tokio::time::Instant::now() - start,
            Duration::from_millis(1550)
        );
    }

    #[tokio::test]
    async fn recovery_keeps_the_intended_result_until_acknowledged() -> AppResult<()> {
        let admission = MigrationAdmission::default();
        let job_id = Uuid::new_v4();
        *admission.pending.lock().await = Some(Arc::new(PendingSettlement {
            job_id,
            progress: Some(MigrationProgress {
                done: true,
                imported: 42,
                ..Default::default()
            }),
            failure: "failed",
        }));
        let outage = admission
            .reconcile(|pending| async move {
                assert_eq!(pending.job_id, job_id);
                Err(emby_db::DbError::test_sqlstate("08006").into())
            })
            .await;
        assert!(outage.is_err());
        assert!(admission.pending.lock().await.is_some());
        admission
            .reconcile(|pending| async move {
                assert_eq!(pending.job_id, job_id);
                assert_eq!(pending.progress.as_ref().map(|p| p.imported), Some(42));
                Ok(())
            })
            .await?;
        assert!(admission.pending.lock().await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn recovery_skips_a_live_worker_and_keeps_its_cancellation_channel() -> AppResult<()> {
        let state = crate::runtime::tests::test_state().migration_service(Default::default());
        let _permit = state.try_begin_emby_migration()?;
        let id = Uuid::new_v4();
        let key = format!("import:{id}");
        let (receiver, _registration) = state.jobs.register_job_cancellation(key.clone());
        *state.admission.pending.lock().await = Some(Arc::new(PendingSettlement {
            job_id: id,
            progress: None,
            failure: "failed",
        }));
        state.recover_if_idle().await?;
        assert!(state.admission.pending.lock().await.is_some());
        assert!(state.jobs.cancel_job(&key, CancelReason::UserRequested));
        assert!(is_cancelled(&receiver));
        Ok(())
    }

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

    #[tokio::test(start_paused = true)]
    async fn terminal_retry_distinguishes_unknown_commit_conflict_and_permanent_errors() {
        use std::future::ready;
        let start = tokio::time::Instant::now();
        let mut writes = 0;
        let mut reads = 0;
        let recovered = terminal_transition(
            || {
                writes += 1;
                ready(if writes == 1 {
                    Err(emby_db::DbError::test_sqlstate("40003"))
                } else {
                    Ok(false)
                })
            },
            || {
                reads += 1;
                ready(if reads <= 2 {
                    Err(emby_db::DbError::test_sqlstate("08006"))
                } else {
                    Ok(Some(true))
                })
            },
        )
        .await;
        assert!(matches!(recovered, Ok(true)));
        assert_eq!((writes, reads), (2, 3));
        assert_eq!(
            tokio::time::Instant::now() - start,
            Duration::from_millis(300)
        );
        for (code, observed, writes, success, expected_backoff) in [
            ("40003", Some(true), 1, true, Duration::ZERO),
            ("08006", Some(false), 1, false, Duration::ZERO),
            ("40001", None, 4, false, Duration::from_millis(1550)),
            ("23505", None, 1, false, Duration::ZERO),
            ("57014", None, 1, false, Duration::ZERO),
        ] {
            let t0 = tokio::time::Instant::now();
            let mut count = 0;
            let result = terminal_transition(
                || {
                    count += 1;
                    ready(Err(emby_db::DbError::test_sqlstate(code)))
                },
                || ready(Ok(observed)),
            )
            .await;
            assert_eq!(count, writes);
            assert_eq!(result.is_ok(), observed.is_some());
            assert_eq!(result.is_ok_and(|ok| ok), success);
            assert_eq!(tokio::time::Instant::now() - t0, expected_backoff);
        }
    }

    #[tokio::test]
    async fn supervisor_settlement_invalidates_caches_strictly_before_terminal_broadcast()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;
        use tokio::sync::Mutex;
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
                        log_inv.lock().await.push("caches_invalidated");
                    },
                    async move {
                        log_pub.lock().await.push("terminal_persisted");
                        log_pub.lock().await.push("ws_done_broadcast");
                        let _ = done_broadcast_tx.send(());
                    },
                )
                .await;
            });

            // Even while cache invalidation is blocked, terminal publish MUST NOT run.
            invalidation_started_rx.await?;
            assert!(
                log.lock().await.is_empty(),
                "terminal publish fired before invalidation on {label}"
            );
            let _ = release_invalidation_tx.send(());
            done_broadcast_rx.await?;
            settlement.await?;
            assert_eq!(
                *log.lock().await,
                vec![
                    "caches_invalidated",
                    "terminal_persisted",
                    "ws_done_broadcast"
                ],
                "unexpected settlement order for {label}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn settle_retains_cancellation_registration_until_terminal_db_write_completes()
    -> anyhow::Result<()> {
        let state = crate::runtime::tests::test_state().migration_service(Default::default());
        let job_id = Uuid::new_v4();
        let key = format!("import:{job_id}");
        let cancellation = state.jobs.register_job_cancellation(key.clone());

        let (persist_started_tx, persist_started_rx) = tokio::sync::oneshot::channel();
        let (release_persist_tx, release_persist_rx) = tokio::sync::oneshot::channel();
        let (locked_reason_tx, locked_reason_rx) = tokio::sync::oneshot::channel();

        let settle_task = tokio::spawn(async move {
            settle_with_registration(async {}, cancellation, |reason| async move {
                let _ = locked_reason_tx.send(reason);
                let _ = persist_started_tx.send(());
                let _ = release_persist_rx.await;
            })
            .await;
        });

        persist_started_rx.await?;
        assert_eq!(locked_reason_rx.await?, None);
        // While terminal persistence is in flight, registration MUST still be alive
        // so `cancel_job` intercepts instead of falling through to `mark_cancelled`.
        assert!(state.jobs.cancel_job(&key, CancelReason::UserRequested));
        let _ = release_persist_tx.send(());
        settle_task.await?;
        assert!(!state.jobs.cancel_job(&key, CancelReason::UserRequested));
        Ok(())
    }
}
