//! Keep person lookups off the item scrape and share their concurrency limit
//! across libraries. A full queue leaves the persisted stub eligible for retry.
//! Workers are supervised by [`ActorEnrichmentRuntime`] so shutdown stops
//! admission, cancels read-only HTTP fetches, drains already-claimed DB/file
//! writes, and joins all worker tasks cleanly.
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use emby_core::concurrency::{InflightClaimSet, InflightGuard, lock_unpoisoned, wait_for_shutdown};
use emby_db::PgPool;
use emby_db::repo::people::{PortraitSnapshot, claim_metadata_refreshes};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::warn;

use super::{PersonInfo, refresh_person};
use emby_metadata::tmdb::TmdbProvider;

const CAPACITY: usize = 256;
const WORKERS: usize = 2;

pub(super) struct ActorBatch {
    pub pool: PgPool,
    pub provider: TmdbProvider,
    pub client: reqwest::Client,
    pub cache_dir: PathBuf,
    pub language: String,
}

#[cfg(test)]
type TestJobFuture = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;
#[cfg(test)]
type TestJobFn =
    Box<dyn FnOnce(watch::Receiver<bool>, watch::Receiver<bool>) -> TestJobFuture + Send>;

enum JobPayload {
    RefreshPerson {
        batch: Arc<ActorBatch>,
        snapshot: Box<PortraitSnapshot>,
        credit: Box<PersonInfo>,
    },
    #[cfg(test)]
    Custom(TestJobFn),
}

struct Job {
    payload: JobPayload,
    _claim: InflightGuard<String>,
}

impl Job {
    async fn run(self, cancel_rx: &watch::Receiver<bool>, shutdown_rx: &watch::Receiver<bool>) {
        match self.payload {
            JobPayload::RefreshPerson {
                batch,
                snapshot,
                credit,
            } => {
                refresh_person(
                    &batch.pool,
                    &batch.provider,
                    &batch.client,
                    &batch.cache_dir,
                    &batch.language,
                    *snapshot,
                    *credit,
                    cancel_rx,
                    shutdown_rx,
                )
                .await;
            }
            #[cfg(test)]
            JobPayload::Custom(work) => {
                work(cancel_rx.clone(), shutdown_rx.clone()).await;
            }
        }
    }
}

struct WorkerPool {
    tx: Option<mpsc::Sender<Job>>,
    workers: Vec<JoinHandle<()>>,
    cancel_tx: watch::Sender<bool>,
    closed: bool,
}

struct ActorEnrichmentInner {
    claims: InflightClaimSet<String>,
    state: Mutex<WorkerPool>,
    shutdown_rx: watch::Receiver<bool>,
    // Retained only for `Default` so its internal shutdown channel stays open
    // until explicitly shut down or dropped.
    _default_shutdown_tx: Option<watch::Sender<bool>>,
    capacity: usize,
    worker_count: usize,
}

fn shutdown_signaled(rx: &watch::Receiver<bool>) -> bool {
    *rx.borrow() || rx.has_changed().is_err()
}

/// Supervised background worker runtime for TMDB person metadata & portrait
/// enrichment. Owned by `ScrapeService` / server runtime and drained cleanly
/// during graceful shutdown.
#[derive(Clone)]
pub struct ActorEnrichmentRuntime {
    inner: Arc<ActorEnrichmentInner>,
}

impl Default for ActorEnrichmentRuntime {
    fn default() -> Self {
        let (tx, rx) = watch::channel(false);
        Self::with_limits_and_default_sender(rx, Some(tx), CAPACITY, WORKERS)
    }
}

impl ActorEnrichmentRuntime {
    /// Construct a lazy, supervised runtime wired to `shutdown_rx`. Safe to
    /// call outside a Tokio runtime (workers start lazily on first enqueue).
    pub fn new(shutdown_rx: watch::Receiver<bool>) -> Self {
        Self::with_limits(shutdown_rx, CAPACITY, WORKERS)
    }

    fn with_limits(
        shutdown_rx: watch::Receiver<bool>,
        capacity: usize,
        worker_count: usize,
    ) -> Self {
        Self::with_limits_and_default_sender(shutdown_rx, None, capacity, worker_count)
    }

    fn with_limits_and_default_sender(
        shutdown_rx: watch::Receiver<bool>,
        default_shutdown_tx: Option<watch::Sender<bool>>,
        capacity: usize,
        worker_count: usize,
    ) -> Self {
        let (cancel_tx, _cancel_rx) = watch::channel(false);
        Self {
            inner: Arc::new(ActorEnrichmentInner {
                claims: InflightClaimSet::new(),
                state: Mutex::new(WorkerPool {
                    tx: None,
                    workers: Vec::new(),
                    cancel_tx,
                    closed: false,
                }),
                shutdown_rx,
                _default_shutdown_tx: default_shutdown_tx,
                capacity: capacity.max(1),
                worker_count: worker_count.max(1),
            }),
        }
    }

    fn is_shutting_down(&self) -> bool {
        shutdown_signaled(&self.inner.shutdown_rx) || lock_unpoisoned(&self.inner.state).closed
    }

    fn ensure_open_sender(&self) -> Option<(mpsc::Sender<Job>, watch::Receiver<bool>)> {
        let mut state = lock_unpoisoned(&self.inner.state);
        if state.closed || shutdown_signaled(&self.inner.shutdown_rx) {
            state.closed = true;
            state.tx = None;
            let _ = state.cancel_tx.send(true);
            return None;
        }
        if let Some(tx) = state.tx.as_ref().filter(|tx| !tx.is_closed()) {
            return Some((tx.clone(), state.cancel_tx.subscribe()));
        }
        let (tx, rx) = mpsc::channel::<Job>(self.inner.capacity);
        let receiver = Arc::new(tokio::sync::Mutex::new(rx));
        let mut handles = Vec::with_capacity(self.inner.worker_count);
        for _ in 0..self.inner.worker_count {
            let receiver = Arc::clone(&receiver);
            let mut worker_cancel_rx = state.cancel_tx.subscribe();
            let mut worker_shutdown_rx = self.inner.shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                loop {
                    let job = {
                        let mut guard = receiver.lock().await;
                        tokio::select! {
                            biased;
                            _ = wait_for_shutdown(&mut worker_shutdown_rx) => None,
                            _ = wait_for_shutdown(&mut worker_cancel_rx) => None,
                            job = guard.recv() => job,
                        }
                    };
                    let Some(job) = job else { break };
                    job.run(&worker_cancel_rx, &worker_shutdown_rx).await;
                }
            }));
        }
        state.workers.extend(handles);
        let cancel_rx = state.cancel_tx.subscribe();
        state.tx = Some(tx.clone());
        Some((tx, cancel_rx))
    }

    fn reserve(
        &self,
        tx: &mpsc::Sender<Job>,
        id: &str,
    ) -> Option<(mpsc::OwnedPermit<Job>, InflightGuard<String>)> {
        let permit = tx.clone().try_reserve_owned().ok()?;
        let claim = self.inner.claims.try_claim(id.to_owned())?;
        Some((permit, claim))
    }

    /// Wait for either the server worker shutdown signal or the runtime's own
    /// shutdown receiver, then stop admission, cancel read-only fetches, and
    /// join all worker tasks.
    pub async fn run_until_shutdown(self, mut worker_shutdown_rx: watch::Receiver<bool>) {
        let mut runtime_shutdown = self.inner.shutdown_rx.clone();
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut worker_shutdown_rx) => {}
            _ = wait_for_shutdown(&mut runtime_shutdown) => {}
        }
        self.shutdown_and_drain().await;
    }

    /// Stop accepting new items, close the sender, cancel read-only HTTP
    /// fetches, let in-flight DB/file writes finish, and join every worker.
    pub async fn shutdown_and_drain(&self) {
        let workers = {
            let mut state = lock_unpoisoned(&self.inner.state);
            state.closed = true;
            let _ = state.cancel_tx.send(true);
            state.tx = None;
            std::mem::take(&mut state.workers)
        };
        for handle in workers {
            if let Err(error) = handle.await {
                warn!(%error, "Actor enrichment worker exited with error during shutdown");
            }
        }
    }

    pub(super) async fn enqueue(&self, mut batch: ActorBatch, people: HashMap<String, PersonInfo>) {
        let Some((tx, cancel_rx)) = self.ensure_open_sender() else {
            return;
        };
        // Reserve both queue space and the local identity before recording a
        // database refresh attempt. Never spend the retry window on dropped jobs.
        let mut reserved: HashMap<_, _> = people
            .into_iter()
            .filter(|(_, person)| person.provider_ids.contains_key("Tmdb"))
            .filter_map(|(id, credit)| Some((id.clone(), (self.reserve(&tx, &id)?, credit))))
            .collect();
        drop(tx);
        if reserved.is_empty() || self.is_shutting_down() {
            return;
        }
        let keys: Vec<_> = reserved.keys().cloned().collect();
        let snapshots = match claim_metadata_refreshes(&batch.pool, &keys).await {
            Ok(snapshots) => snapshots,
            Err(error) => {
                warn!(%error, "Cannot reserve person metadata refreshes");
                return;
            }
        };
        if self.is_shutting_down() {
            return;
        }
        batch.provider = batch.provider.for_background_enrichment(cancel_rx);
        let batch = Arc::new(batch);
        let pending: Vec<_> = snapshots
            .into_iter()
            .filter_map(|snapshot| {
                let ((permit, claim), credit) = reserved.remove(&snapshot.identity_key)?;
                Some((
                    permit,
                    Job {
                        payload: JobPayload::RefreshPerson {
                            batch: Arc::clone(&batch),
                            snapshot: Box::new(snapshot),
                            credit: Box::new(credit),
                        },
                        _claim: claim,
                    },
                ))
            })
            .collect();
        drop(batch);
        for (permit, job) in pending {
            if self.is_shutting_down() {
                break;
            }
            let _ = permit.send(job);
        }
    }

    #[cfg(test)]
    fn try_enqueue_custom<F, Fut>(&self, id: &str, work: F) -> bool
    where
        F: FnOnce(watch::Receiver<bool>, watch::Receiver<bool>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let Some((tx, _cancel_rx)) = self.ensure_open_sender() else {
            return false;
        };
        let Some((permit, claim)) = self.reserve(&tx, id) else {
            return false;
        };
        let _ = permit.send(Job {
            payload: JobPayload::Custom(Box::new(move |cancel, shutdown| {
                Box::pin(work(cancel, shutdown))
            })),
            _claim: claim,
        });
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::oneshot;

    #[test]
    fn pending_credits_share_a_claim_and_release_capacity_when_dropped() {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let runtime = ActorEnrichmentRuntime::with_limits(shutdown_rx, 2, 1);
        let (tx, _rx) = mpsc::channel(2);
        let first = runtime.reserve(&tx, "one");
        assert!(first.is_some());
        assert!(runtime.reserve(&tx, "one").is_none());
        let second = runtime.reserve(&tx, "two");
        assert!(second.is_some());
        assert!(runtime.reserve(&tx, "three").is_none());
        assert!(!runtime.inner.claims.is_claimed(&"three".to_owned()));
        drop(first);
        assert!(runtime.reserve(&tx, "one").is_some());
        drop(second);
        assert!(runtime.inner.claims.is_empty());
    }

    #[tokio::test]
    async fn graceful_shutdown_cancels_readonly_fetch_drains_inflight_write_rejects_new_and_joins_workers()
    -> anyhow::Result<()> {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let runtime = ActorEnrichmentRuntime::with_limits(shutdown_rx, 8, 2);

        let (write_started_tx, write_started_rx) = oneshot::channel();
        let (allow_write_finish_tx, allow_write_finish_rx) = oneshot::channel();
        let write_finished = Arc::new(AtomicBool::new(false));
        let write_finished_flag = Arc::clone(&write_finished);

        let (fetch_started_tx, fetch_started_rx) = oneshot::channel();
        let (fetch_cancelled_tx, fetch_cancelled_rx) = oneshot::channel();
        let fetch_cancelled = Arc::new(AtomicBool::new(false));
        let fetch_cancelled_flag = Arc::clone(&fetch_cancelled);

        assert!(runtime.try_enqueue_custom(
            "person-writing",
            move |_cancel, _shutdown| async move {
                let _ = write_started_tx.send(());
                let _ = allow_write_finish_rx.await;
                write_finished_flag.store(true, Ordering::SeqCst);
            }
        ));
        assert!(runtime.try_enqueue_custom(
            "person-fetching",
            move |mut cancel, _shutdown| async move {
                let _ = fetch_started_tx.send(());
                wait_for_shutdown(&mut cancel).await;
                fetch_cancelled_flag.store(true, Ordering::SeqCst);
                let _ = fetch_cancelled_tx.send(());
            }
        ));

        // Both workers are deterministically in-flight before shutdown begins.
        write_started_rx.await?;
        fetch_started_rx.await?;

        let drain_runtime = runtime.clone();
        let mut drain = std::pin::pin!(drain_runtime.shutdown_and_drain());
        assert!(
            futures_util::poll!(&mut drain).is_pending(),
            "shutdown drain must wait for in-flight write to complete"
        );

        // New items must be rejected immediately once shutdown starts.
        assert!(!runtime.try_enqueue_custom("person-after-shutdown", |_, _| async {}));

        // Read-only fetch observes cancellation immediately.
        fetch_cancelled_rx.await?;
        assert!(fetch_cancelled.load(Ordering::SeqCst));
        assert!(!write_finished.load(Ordering::SeqCst));

        // Release the in-flight DB/file write; drain completes and joins workers.
        let _ = allow_write_finish_tx.send(());
        drain.await;

        assert!(write_finished.load(Ordering::SeqCst));
        assert!(runtime.inner.claims.is_empty());
        assert!(lock_unpoisoned(&runtime.inner.state).workers.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn default_runtime_executes_jobs_and_dropped_external_shutdown_closes_admission()
    -> anyhow::Result<()> {
        let runtime = ActorEnrichmentRuntime::default();
        let (done_tx, done_rx) = oneshot::channel();
        assert!(
            runtime.try_enqueue_custom("default-job", move |_, _| async move {
                let _ = done_tx.send(());
            })
        );
        done_rx.await?;
        runtime.shutdown_and_drain().await;

        let (tx, rx) = watch::channel(false);
        drop(tx);
        let closed = ActorEnrichmentRuntime::with_limits(rx, 4, 2);
        assert!(closed.is_shutting_down());
        assert!(!closed.try_enqueue_custom("after-drop", |_, _| async {}));
        assert!(lock_unpoisoned(&closed.inner.state).workers.is_empty());
        Ok(())
    }
}
