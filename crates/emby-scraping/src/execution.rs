//! Per-version serialization and intake policy for all scrape entry points.
use crate::scraper::{ScrapeAdmission, ScrapeOutcome, ScrapeRequest, scrape_tracked};
use emby_core::concurrency::{DynamicGate, KeyedAsyncLocks, until_cancelled};
use emby_db::{PgPool, repo::scrape_tracking};
use std::{
    borrow::Cow,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock},
};
use tokio::sync::{OwnedMutexGuard, watch};

#[derive(Debug, thiserror::Error)]
pub enum ScrapeError {
    #[error(transparent)]
    Database(#[from] emby_db::DbError),
    #[error("{0}")]
    Failed(String),
    #[error("Missing identification target")]
    MissingTarget,
    #[error("{0}")]
    ValidationError(String),
    #[error(transparent)]
    IoError(#[from] std::io::Error),
    #[error("{0}")]
    NotFound(String),
    #[error("Metadata refresh cancelled")]
    Cancelled,
    #[error(transparent)]
    Provider(#[from] emby_metadata::MetadataError),
}

pub type ScrapeResult<T> = Result<T, ScrapeError>;

use emby_core::posterizarr::PosterizarrDispatchEvent;

/// Terminal or deferred disposition of a single-item scrape attempt so
/// post-scan orchestration can suppress premature `LibraryNew` notifications
/// whenever transient failures leave the item in `metadata_scrape_queue`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SingleScrapeDisposition {
    Ready {
        changed: bool,
        outcome: Option<ScrapeOutcome>,
    },
    DeferredToRetryQueue,
    SkippedOrCancelled,
}

impl SingleScrapeDisposition {
    pub fn is_ready(&self) -> bool {
        matches!(self, Self::Ready { .. })
    }

    pub fn is_deferred(&self) -> bool {
        matches!(self, Self::DeferredToRetryQueue)
    }

    pub fn catalog_changed(&self) -> bool {
        matches!(self, Self::Ready { changed: true, .. })
    }

    pub fn outcome(&self) -> Option<&ScrapeOutcome> {
        match self {
            Self::Ready { outcome, .. } => outcome.as_ref(),
            Self::DeferredToRetryQueue | Self::SkippedOrCancelled => None,
        }
    }
}

pub(crate) struct QueuedResumeOutcome {
    pub(crate) surviving_version_id: i64,
    pub(crate) observed_type: String,
    pub(crate) was_new: bool,
    pub(crate) outcome: ScrapeOutcome,
    pub(crate) queue_settled: bool,
}

#[async_trait::async_trait]
pub trait ScrapeHooks: Send + Sync {
    async fn settings(&self) -> crate::settings::ScrapeSettings;
    async fn invalidate(&self);
    fn identified(&self, library_id: i64, ids: Vec<i64>, from_resume: bool);
    async fn batch_settled(
        &self,
        library_id: i64,
        changed_version_ids: &[i64],
        newly_ready_items: &[(i64, String)],
    ) {
        let _ = (library_id, changed_version_ids, newly_ready_items);
    }
}
#[derive(Clone)]
pub struct ScrapeService {
    pub db: PgPool,
    pub cache_dir: PathBuf,
    pub gate: Arc<DynamicGate>,
    pub notify: Arc<tokio::sync::Notify>,
    pub shutdown: watch::Receiver<bool>,
    pub actor_enrichment: crate::scraper::ActorEnrichmentRuntime,
    pub artwork: &'static dyn crate::artwork::ArtworkPort,
    pub probe: Arc<dyn crate::refresh::ManualProbePort>,
    pub hooks: Arc<dyn ScrapeHooks>,
    pub dispatch: Option<tokio::sync::mpsc::Sender<PosterizarrDispatchEvent>>,
}

// Serialize an automatic attempt with a manual one for the same version,
// including the final queue acknowledgement, without holding a DB connection.
static VERSION_LOCKS: LazyLock<KeyedAsyncLocks<i64>> = LazyLock::new(KeyedAsyncLocks::default);

/// Acquire the per-version scrape serialization guard for `version_id` so an
/// in-flight background auto-scrape finishes before a manual Identify mutates
/// provider bindings and refreshes metadata.
pub async fn lock_version_scrape(version_id: i64) -> OwnedMutexGuard<()> {
    VERSION_LOCKS.lock_for(version_id).lock_owned().await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrapeMode {
    Queued,
    CatchUp,
    Manual,
    LocalSidecarOnly,
}

fn is_cancelled_any(
    cancel: Option<&watch::Receiver<bool>>,
    shutdown: &watch::Receiver<bool>,
) -> bool {
    *shutdown.borrow() || cancel.is_some_and(|rx| *rx.borrow())
}

async fn until_cancelled_any<T>(
    cancel: Option<&watch::Receiver<bool>>,
    shutdown: &watch::Receiver<bool>,
    work: impl std::future::Future<Output = T>,
) -> Option<T> {
    let mut shutdown_rx = shutdown.clone();
    match cancel.cloned() {
        Some(mut cancel_rx) => tokio::select! {
            biased;
            Ok(_) = shutdown_rx.wait_for(|&cancelled| cancelled) => None,
            Ok(_) = cancel_rx.wait_for(|&cancelled| cancelled) => None,
            result = work => Some(result),
        },
        None => until_cancelled(Some(shutdown), work).await,
    }
}

pub(crate) fn metadata_only(job: &scrape_tracking::QueueRowSnapshot) -> bool {
    job.nfo_path.is_none() && job.image_paths.is_empty() && job.replace_local_image_paths.is_empty()
}

pub(crate) fn queue_row_is_actionable(
    queue_row: &scrape_tracking::QueueRowSnapshot,
    target: &scrape_tracking::ScrapeTarget,
) -> bool {
    let status_retryable = match target.scrape_status.as_deref() {
        None | Some("ok" | "no_match") => true,
        Some("failed") => target.scrape_next_retry_at.is_some(),
        _ => false,
    };
    !target.is_locked && target.item_type == queue_row.observed_type && status_retryable
}

async fn is_actionable_in_retry_queue(
    pool: &PgPool,
    version_id: i64,
) -> Result<bool, emby_db::DbError> {
    let Some(queue_row) = scrape_tracking::queue_row_snapshot(pool, version_id).await? else {
        return Ok(false);
    };
    let Some(target) = scrape_tracking::scrape_target(pool, version_id).await? else {
        return Ok(false);
    };
    Ok(queue_row_is_actionable(&queue_row, &target))
}

async fn any_version_actionable_in_retry_queue(
    pool: &PgPool,
    initial_version_id: i64,
    surviving_version_id: i64,
) -> Result<bool, emby_db::DbError> {
    if is_actionable_in_retry_queue(pool, surviving_version_id).await? {
        return Ok(true);
    }
    if initial_version_id != surviving_version_id {
        return is_actionable_in_retry_queue(pool, initial_version_id).await;
    }
    Ok(false)
}

async fn classify_unadmitted_queued_version(
    pool: &PgPool,
    version_id: i64,
) -> Result<SingleScrapeDisposition, ScrapeError> {
    let Some(target) = scrape_tracking::scrape_target(pool, version_id).await? else {
        return Ok(SingleScrapeDisposition::SkippedOrCancelled);
    };
    if let Some(queue_row) = scrape_tracking::queue_row_snapshot(pool, version_id).await?
        && queue_row_is_actionable(&queue_row, &target)
    {
        return Ok(SingleScrapeDisposition::DeferredToRetryQueue);
    }
    Ok(SingleScrapeDisposition::Ready {
        changed: false,
        outcome: None,
    })
}

fn execution_error(error: anyhow::Error) -> ScrapeError {
    let error = match error.downcast::<emby_db::DbError>() {
        Ok(db) => return db.into(),
        Err(other) => other,
    };
    match error.downcast::<emby_metadata::MetadataError>() {
        Ok(provider) => provider.into(),
        Err(other) => {
            ScrapeError::Failed(scrape_tracking::sanitize_scrape_error(&other.to_string()))
        }
    }
}

fn apply_queued_job_options(
    options: &mut Cow<'_, crate::scraper::ScrapeOptions>,
    job: &emby_db::models::ScrapeQueueItem,
) -> Vec<PathBuf> {
    let mut images = job
        .image_paths
        .iter()
        .map(PathBuf::from)
        .collect::<Vec<_>>();
    // The freshly loaded DB queue row is 100% authoritative for queued-mode
    // paths and replacement authorization. Never union stale caller replacement
    // paths back on top of DB path rewrites or detaches.
    let replace_paths = job
        .replace_local_image_paths
        .iter()
        .map(PathBuf::from)
        .collect::<Vec<_>>();
    for path in &replace_paths {
        if !images.contains(path) {
            images.push(path.clone());
        }
    }
    if options.force_title_search != job.force_title_search {
        options.to_mut().force_title_search = job.force_title_search;
    }
    if options.replace_local_image_paths != replace_paths {
        options.to_mut().replace_local_image_paths = replace_paths;
    }
    if !options.replace_local_image_paths.is_empty() && options.reuse_existing_canonical {
        options.to_mut().reuse_existing_canonical = false;
    }
    images
}

impl ScrapeService {
    fn emit_posterizarr_dispatch(&self, event: emby_core::posterizarr::PosterizarrDispatchEvent) {
        if let Some(tx) = &self.dispatch
            && let Err(error) = tx.try_send(event)
        {
            tracing::warn!(
                item_id = error.into_inner().item_id,
                "Posterizarr queue unavailable"
            );
        }
    }

    pub async fn emit_for_outcome(&self, item_id: i64, outcome: &ScrapeOutcome, force: bool) {
        if !matches!(
            outcome,
            ScrapeOutcome::Updated {
                posterizarr_dispatch_needed: true,
                ..
            }
        ) || self.dispatch.is_none()
        {
            return;
        }
        // A provider match can bind a new version to another entity.
        if let Ok(Some(row)) = scrape_tracking::scrape_target(&self.db, item_id).await {
            self.emit_posterizarr_dispatch(PosterizarrDispatchEvent {
                item_id,
                entity_id: row.entity_id,
                library_id: row.library_id,
                item_type: row.item_type,
                force,
            });
        }
    }

    pub async fn manual(
        &self,
        request: ScrapeRequest<'_>,
        guard: Option<OwnedMutexGuard<()>>,
    ) -> Result<ScrapeOutcome, ScrapeError> {
        self.execute(request, ScrapeMode::Manual, None, guard, None)
            .await?
            .into_outcome()
            .ok_or(ScrapeError::Cancelled)
    }

    // Identify has already changed the binding. Never acquire queue ownership
    // from the surviving version after that change.
    pub(crate) async fn refresh_identified(
        &self,
        request: ScrapeRequest<'_>,
        guard: OwnedMutexGuard<()>,
        owned: Option<scrape_tracking::QueueRowSnapshot>,
    ) -> Result<ScrapeOutcome, ScrapeError> {
        self.execute(
            request,
            ScrapeMode::Manual,
            None,
            Some(guard),
            Some(scrape_tracking::QueueSettlement::Manual(owned)),
        )
        .await?
        .into_outcome()
        .ok_or(ScrapeError::Cancelled)
    }

    pub async fn run(
        &self,
        request: ScrapeRequest<'_>,
        mode: ScrapeMode,
        cancel: Option<&watch::Receiver<bool>>,
    ) -> Result<Option<ScrapeOutcome>, ScrapeError> {
        self.execute(request, mode, cancel, None, None)
            .await
            .map(|res| res.into_outcome())
    }

    pub(crate) async fn run_queued_for_resume(
        &self,
        request: ScrapeRequest<'_>,
        cancel: &watch::Receiver<bool>,
    ) -> Result<Option<QueuedResumeOutcome>, ScrapeError> {
        match self
            .execute(request, ScrapeMode::Queued, Some(cancel), None, None)
            .await?
        {
            ExecutionStep::Completed {
                outcome,
                surviving_version_id,
                queued_snapshot: Some(snapshot),
                queue_settled,
            } => {
                let snapshot = *snapshot;
                Ok(Some(QueuedResumeOutcome {
                    surviving_version_id,
                    observed_type: snapshot.observed_type,
                    was_new: snapshot.is_new,
                    outcome,
                    queue_settled,
                }))
            }
            ExecutionStep::Completed {
                queued_snapshot: None,
                ..
            }
            | ExecutionStep::CancelledOrSkipped
            | ExecutionStep::UnadmittedQueued { .. } => Ok(None),
        }
    }

    /// Execute a single-item scrape (used by `PostScan`) and classify whether
    /// the item settled cleanly (`Ready`), fell back into `metadata_scrape_queue`
    /// awaiting `resume` retry (`DeferredToRetryQueue`), or was skipped/cancelled.
    pub async fn scrape_single_item(
        &self,
        request: ScrapeRequest<'_>,
        mode: ScrapeMode,
        cancel: Option<&watch::Receiver<bool>>,
    ) -> Result<SingleScrapeDisposition, ScrapeError> {
        let item_id = request.item_id;
        let item_name = request.name;
        let Some(_guard) = until_cancelled_any(
            cancel,
            &self.shutdown,
            VERSION_LOCKS.lock_for(item_id).lock_owned(),
        )
        .await
        else {
            return Ok(SingleScrapeDisposition::SkippedOrCancelled);
        };
        let step = self
            .execute_with_version_guard(request, mode, cancel, _guard, None)
            .await;
        match step {
            Ok(ExecutionStep::CancelledOrSkipped) | Err(ExecFailure::Cancelled) => {
                Ok(SingleScrapeDisposition::SkippedOrCancelled)
            }
            Ok(ExecutionStep::UnadmittedQueued { item_id }) => {
                classify_unadmitted_queued_version(&self.db, item_id).await
            }
            Ok(ExecutionStep::Completed {
                outcome,
                surviving_version_id,
                queue_settled,
                ..
            }) => {
                if mode == ScrapeMode::Queued
                    && !queue_settled
                    && any_version_actionable_in_retry_queue(
                        &self.db,
                        item_id,
                        surviving_version_id,
                    )
                    .await?
                {
                    if outcome.catalog_changed() {
                        self.hooks.invalidate().await;
                    }
                    return Ok(SingleScrapeDisposition::DeferredToRetryQueue);
                }
                Ok(SingleScrapeDisposition::Ready {
                    changed: outcome.catalog_changed(),
                    outcome: Some(outcome),
                })
            }
            Err(ExecFailure::Failed {
                error,
                surviving_version_id,
            }) => {
                if mode == ScrapeMode::Queued
                    && any_version_actionable_in_retry_queue(
                        &self.db,
                        item_id,
                        surviving_version_id,
                    )
                    .await?
                {
                    tracing::warn!(
                        item_id,
                        surviving_version_id,
                        name = item_name,
                        %error,
                        "Transient scrape failure deferred to metadata retry queue"
                    );
                    return Ok(SingleScrapeDisposition::DeferredToRetryQueue);
                }
                Err(error)
            }
        }
    }

    async fn execute(
        &self,
        request: ScrapeRequest<'_>,
        mode: ScrapeMode,
        cancel: Option<&watch::Receiver<bool>>,
        existing_guard: Option<OwnedMutexGuard<()>>,
        manual_queue: Option<scrape_tracking::QueueSettlement>,
    ) -> Result<ExecutionStep, ScrapeError> {
        let guard = match existing_guard {
            Some(guard) => guard,
            None => {
                let lock = VERSION_LOCKS.lock_for(request.item_id);
                let Some(guard) =
                    until_cancelled_any(cancel, &self.shutdown, lock.lock_owned()).await
                else {
                    return Ok(ExecutionStep::CancelledOrSkipped);
                };
                guard
            }
        };
        self.execute_with_version_guard(request, mode, cancel, guard, manual_queue)
            .await
            .map_err(|failure| match failure {
                ExecFailure::Cancelled => ScrapeError::Cancelled,
                ExecFailure::Failed { error, .. } => error,
            })
    }

    async fn execute_with_version_guard(
        &self,
        request: ScrapeRequest<'_>,
        mode: ScrapeMode,
        cancel: Option<&watch::Receiver<bool>>,
        _guard: OwnedMutexGuard<()>,
        manual_queue: Option<scrape_tracking::QueueSettlement>,
    ) -> Result<ExecutionStep, ExecFailure> {
        let Some(_permit) = until_cancelled_any(cancel, &self.shutdown, self.gate.acquire()).await
        else {
            return Ok(ExecutionStep::CancelledOrSkipped);
        };
        let item_id = request.item_id;
        let mut options = Cow::Borrowed(request.options);
        let job;
        let images;
        let mut observed_version_path = None;
        let mut queued_snapshot = None;
        let mut queue_settlement = scrape_tracking::QueueSettlement::Manual(None);
        let request = match mode {
            ScrapeMode::Queued => {
                let Some((current, snapshot)) =
                    scrape_tracking::due_scrape_queue_item_with_snapshot(&self.db, item_id)
                        .await
                        .map_err(|err| ExecFailure::db(item_id, err))?
                else {
                    return Ok(ExecutionStep::UnadmittedQueued { item_id });
                };
                job = current;
                observed_version_path = job.observed_version_path.as_deref();
                queued_snapshot = Some(snapshot.clone());
                queue_settlement = scrape_tracking::QueueSettlement::Queued(Some(snapshot));
                images = apply_queued_job_options(&mut options, &job);
                ScrapeRequest {
                    name: &job.name,
                    year: job.production_year,
                    item_type: &job.item_type,
                    media_path: job.media_path.as_deref().map(Path::new),
                    nfo_path: job.nfo_path.as_deref().map(Path::new),
                    image_paths: &images,
                    ..request
                }
            }
            ScrapeMode::CatchUp => {
                if !scrape_tracking::can_catch_up(&self.db, item_id)
                    .await
                    .map_err(|err| ExecFailure::db(item_id, err))?
                {
                    return Ok(ExecutionStep::CancelledOrSkipped);
                }
                queue_settlement = scrape_tracking::QueueSettlement::CatchUp;
                request
            }
            ScrapeMode::LocalSidecarOnly => {
                if !options.local_sidecar_only {
                    options.to_mut().local_sidecar_only = true;
                }
                request
            }
            ScrapeMode::Manual => {
                queue_settlement = if let Some(owned) = manual_queue {
                    owned
                } else if options.local_sidecar_only {
                    scrape_tracking::QueueSettlement::Manual(None)
                } else {
                    scrape_tracking::QueueSettlement::Manual(
                        scrape_tracking::queue_row_snapshot(&self.db, item_id)
                            .await
                            .map_err(|err| ExecFailure::db(item_id, err))?
                            .filter(metadata_only),
                    )
                };
                request
            }
        };
        // Only admission and provider reads are cancellable. Once started, the
        // scrape retains its version guard until every DB write and acknowledgement
        // completes. Dropping this future could discard a commit acknowledgement.
        if is_cancelled_any(cancel, &self.shutdown) {
            return Ok(ExecutionStep::CancelledOrSkipped);
        }
        let catalog_written = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let report = scrape_tracked(
            &self.db,
            &self.cache_dir,
            self.artwork,
            ScrapeRequest {
                options: &options,
                ..request
            },
            Some(&self.actor_enrichment),
            ScrapeAdmission {
                queue: queue_settlement,
                observed_version_path,
                cancel,
                shutdown: Some(&self.shutdown),
                catalog_written: catalog_written.clone(),
            },
        )
        .await;
        let surviving_version_id = report.surviving_version_id;
        let queue_settled = report.queue_settled;
        let result = report.result;
        if result.is_err() && catalog_written.load(std::sync::atomic::Ordering::Relaxed) {
            self.hooks.invalidate().await;
        }
        if result
            .as_ref()
            .is_err_and(crate::scraper::is_cancelled_anyhow)
        {
            return if is_cancelled_any(cancel, &self.shutdown) {
                Ok(ExecutionStep::CancelledOrSkipped)
            } else {
                Err(ExecFailure::Cancelled)
            };
        }
        let outcome = result.map_err(|err| ExecFailure::Failed {
            error: execution_error(err),
            surviving_version_id,
        })?;
        self.emit_for_outcome(surviving_version_id, &outcome, options.replace_images)
            .await;
        Ok(ExecutionStep::Completed {
            outcome,
            surviving_version_id,
            queued_snapshot: queued_snapshot.map(Box::new),
            queue_settled,
        })
    }
}

enum ExecutionStep {
    CancelledOrSkipped,
    UnadmittedQueued {
        item_id: i64,
    },
    Completed {
        outcome: ScrapeOutcome,
        surviving_version_id: i64,
        queued_snapshot: Option<Box<scrape_tracking::QueueRowSnapshot>>,
        queue_settled: bool,
    },
}

impl ExecutionStep {
    fn into_outcome(self) -> Option<ScrapeOutcome> {
        match self {
            Self::Completed { outcome, .. } => Some(outcome),
            Self::CancelledOrSkipped | Self::UnadmittedQueued { .. } => None,
        }
    }
}

enum ExecFailure {
    Cancelled,
    Failed {
        error: ScrapeError,
        surviving_version_id: i64,
    },
}

impl ExecFailure {
    fn db(surviving_version_id: i64, error: emby_db::DbError) -> Self {
        Self::Failed {
            error: error.into(),
            surviving_version_id,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn manual_refresh_cannot_acknowledge_pending_sidecars() {
        let mut job = scrape_tracking::QueueRowSnapshot {
            version_id: 42,
            observed_type: "Movie".into(),
            name: "Movie".into(),
            production_year: None,
            media_path: None,
            nfo_path: None,
            image_paths: vec![],
            replace_local_image_paths: vec![],
            force_title_search: false,
            is_new: false,
            attempts: 0,
            updated_at: chrono::Utc::now(),
        };
        assert!(metadata_only(&job));
        job.replace_local_image_paths
            .push("/media/poster.jpg".into());
        assert!(Some(job.clone()).filter(metadata_only).is_none());
        job.image_paths = std::mem::take(&mut job.replace_local_image_paths);
        assert!(!metadata_only(&job));
        job.image_paths.clear();
        job.nfo_path = Some("/media/movie.nfo".into());
        assert!(!metadata_only(&job));
    }

    #[test]
    fn settlement_database_error_survives_context() {
        let error =
            anyhow::Error::new(emby_db::DbError::Conflict("settlement".into())).context("scrape");
        assert!(matches!(
            execution_error(error),
            ScrapeError::Database(emby_db::DbError::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn lock_version_scrape_serializes_same_version_without_blocking_distinct_versions() {
        let guard = lock_version_scrape(-1).await;
        let mut other = std::pin::pin!(lock_version_scrape(-2));
        assert!(futures_util::poll!(&mut other).is_ready());
        let mut waiting = std::pin::pin!(lock_version_scrape(-1));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        drop(guard);
        assert!(futures_util::poll!(&mut waiting).is_ready());
    }

    #[tokio::test]
    async fn until_cancelled_any_observes_both_caller_cancel_and_server_shutdown() {
        let (_caller_tx, caller_rx) = watch::channel(false);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut fut = std::pin::pin!(until_cancelled_any(
            Some(&caller_rx),
            &shutdown_rx,
            std::future::pending::<()>(),
        ));
        assert!(futures_util::poll!(&mut fut).is_pending());
        let _ = shutdown_tx.send(true);
        assert!(fut.await.is_none());

        let (caller_tx, caller_rx) = watch::channel(false);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut fut = std::pin::pin!(until_cancelled_any(
            Some(&caller_rx),
            &shutdown_rx,
            std::future::pending::<()>(),
        ));
        assert!(futures_util::poll!(&mut fut).is_pending());
        let _ = caller_tx.send(true);
        assert!(fut.await.is_none());
    }

    #[test]
    fn queued_job_options_thread_replace_local_image_paths_without_replace_all_images() {
        let base = crate::scraper::ScrapeOptions {
            reuse_existing_canonical: true,
            ..Default::default()
        };
        let mut opts = Cow::Borrowed(&base);
        let job = emby_db::models::ScrapeQueueItem {
            image_paths: vec!["/movies/A/fanart.jpg".into()],
            replace_local_image_paths: vec!["/movies/A/poster.jpg".into()],
            ..Default::default()
        };
        let images = apply_queued_job_options(&mut opts, &job);
        assert_eq!(
            images,
            vec![
                PathBuf::from("/movies/A/fanart.jpg"),
                PathBuf::from("/movies/A/poster.jpg"),
            ]
        );
        assert_eq!(
            opts.replace_local_image_paths,
            vec![PathBuf::from("/movies/A/poster.jpg")]
        );
        assert!(!opts.reuse_existing_canonical);
        assert!(!opts.replace_images);
    }

    #[test]
    fn queued_job_options_never_reintroduce_stale_caller_replacement_paths() {
        let base = crate::scraper::ScrapeOptions {
            reuse_existing_canonical: false,
            replace_local_image_paths: vec![PathBuf::from("/old/poster.jpg")],
            ..Default::default()
        };

        // Case 1: Fresh DB queue row detached/cleared replacement paths.
        let mut cleared_opts = Cow::Borrowed(&base);
        let cleared_job = emby_db::models::ScrapeQueueItem {
            image_paths: vec!["/new/fanart.jpg".into()],
            replace_local_image_paths: vec![],
            ..Default::default()
        };
        let cleared_images = apply_queued_job_options(&mut cleared_opts, &cleared_job);
        assert_eq!(cleared_images, vec![PathBuf::from("/new/fanart.jpg")]);
        assert!(cleared_opts.replace_local_image_paths.is_empty());

        // Case 2: Fresh DB queue row rewrote replacement path after directory rename.
        let mut rewritten_opts = Cow::Borrowed(&base);
        let rewritten_job = emby_db::models::ScrapeQueueItem {
            image_paths: vec!["/new/poster.jpg".into()],
            replace_local_image_paths: vec!["/new/poster.jpg".into()],
            ..Default::default()
        };
        let rewritten_images = apply_queued_job_options(&mut rewritten_opts, &rewritten_job);
        assert_eq!(rewritten_images, vec![PathBuf::from("/new/poster.jpg")]);
        assert_eq!(
            rewritten_opts.replace_local_image_paths,
            vec![PathBuf::from("/new/poster.jpg")]
        );
    }

    #[test]
    fn queue_row_actionable_classification_distinguishes_deferred_retry_from_terminal_states() {
        let now = chrono::Utc::now();
        let queue_row = scrape_tracking::QueueRowSnapshot {
            version_id: 10,
            observed_type: "Episode".into(),
            name: "Ep 1".into(),
            production_year: Some(2026),
            media_path: Some("/tv/Show/S01E01.mkv".into()),
            nfo_path: None,
            image_paths: vec![],
            replace_local_image_paths: vec![],
            force_title_search: false,
            is_new: true,
            attempts: 1,
            updated_at: now,
        };
        let mk_target =
            |is_locked: bool,
             item_type: &str,
             status: Option<&str>,
             next_retry: Option<chrono::DateTime<chrono::Utc>>| {
                scrape_tracking::ScrapeTarget {
                    entity_id: 99,
                    library_id: 1,
                    item_type: item_type.into(),
                    is_locked,
                    entity_date_modified: None,
                    scrape_status: status.map(str::to_owned),
                    scrape_error: None,
                    scrape_attempted_at: Some(now),
                    scrape_next_retry_at: next_retry,
                }
            };

        // Transiently failed item with future retry deadline -> DeferredToRetryQueue.
        assert!(queue_row_is_actionable(
            &queue_row,
            &mk_target(
                false,
                "Episode",
                Some("failed"),
                Some(now + chrono::Duration::minutes(5))
            )
        ));
        // Fresh Episode deferred behind its parent Series (`scrape_status = None`) -> DeferredToRetryQueue.
        assert!(queue_row_is_actionable(
            &queue_row,
            &mk_target(false, "Episode", None, None)
        ));
        // Terminal failed (no retry deadline), needs_confirmation, locked, or type mismatch -> not actionable.
        assert!(!queue_row_is_actionable(
            &queue_row,
            &mk_target(false, "Episode", Some("failed"), None)
        ));
        assert!(!queue_row_is_actionable(
            &queue_row,
            &mk_target(false, "Episode", Some("needs_confirmation"), None)
        ));
        assert!(!queue_row_is_actionable(
            &queue_row,
            &mk_target(
                true,
                "Episode",
                Some("failed"),
                Some(now + chrono::Duration::minutes(5))
            )
        ));
        assert!(!queue_row_is_actionable(
            &queue_row,
            &mk_target(false, "Movie", None, None)
        ));

        let ready = SingleScrapeDisposition::Ready {
            changed: true,
            outcome: Some(ScrapeOutcome::ReusedExisting),
        };
        assert!(ready.is_ready());
        assert!(!ready.is_deferred());
        assert!(ready.catalog_changed());
        assert_eq!(ready.outcome(), Some(&ScrapeOutcome::ReusedExisting));
        assert!(SingleScrapeDisposition::DeferredToRetryQueue.is_deferred());
        assert!(!SingleScrapeDisposition::DeferredToRetryQueue.catalog_changed());
        assert!(!SingleScrapeDisposition::SkippedOrCancelled.is_ready());
    }
}
