//! Bounded event fan-in. The database owns the stability deadline, even
//! when the process stops before a second event or a timer tick.
use super::{
    service::Task,
    storage::{Stamp, Storage, relative},
    *,
};
use emby_archive::eligibility::{FileEligibility, classify_candidate};
use emby_clouddrive::{CloudFsChange, CloudFsChangeKind};
use emby_db::repo::archive as db;
use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{self, Instant, Interval, MissedTickBehavior},
};
use tracing::{error, warn};

fn stability_timer() -> Interval {
    let mut timer = time::interval(Duration::from_secs(1));
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    timer
}
async fn run_stability_timer<F: Future<Output = AppResult<()>>>(
    mut stop: watch::Receiver<bool>,
    mut verify_due: impl FnMut() -> F,
) {
    let mut timer = stability_timer();
    while !*stop.borrow() {
        tokio::select! {
            _ = stop.changed() => break,
            _ = timer.tick() => {}
        }
        // Never race a running DB query against a shutdown future.
        report(verify_due().await);
    }
}
fn report<T>(result: AppResult<T>) {
    if let Err(error) = result {
        error!(%error,"Archive discovery failed")
    }
}

struct Watch {
    task: Task,
    _local: Option<RecommendedWatcher>,
    next_poll: Option<Instant>,
}

async fn watch_local(
    path: PathBuf,
    events: mpsc::Sender<PathBuf>,
) -> AppResult<RecommendedWatcher> {
    storage::read_local(move || {
        let mut watcher =
            notify::recommended_watcher(move |res: notify::Result<notify::Event>| match res {
                Ok(e) if matches!(e.kind, EventKind::Create(_) | EventKind::Modify(_)) => {
                    for p in e.paths {
                        if let Err(error) = events.try_send(p) {
                            warn!(%error,"Archive event overflow or shutdown")
                        }
                    }
                }
                Err(error) => warn!(%error,"Archive watcher error"),
                _ => {}
            })
            .map_err(internal)?;
        watcher
            .watch(&path, RecursiveMode::Recursive)
            .map_err(internal)?;
        Ok(watcher)
    })
    .await
}

impl ArchiveService {
    pub fn start_background_workers(&self) -> AppResult<JoinHandle<()>> {
        let cloud = emby_core::concurrency::lock_unpoisoned(&self.runtime.changes)
            .take()
            .ok_or_else(|| conflict("Archive workers already running"))?;
        let service = self.clone();
        self.jobs.maintenance.start_worker(|stop| {
            tokio::spawn(async move {
                tokio::join!(
                    service.events_loop(cloud, stop.clone()),
                    run_stability_timer(stop.clone(), || service.promote()),
                    service.writer_loop(stop)
                );
            })
        })
    }

    async fn events_loop(
        &self,
        mut cloud: mpsc::Receiver<CloudFsChange>,
        mut stop: watch::Receiver<bool>,
    ) {
        let (tx, mut rx) = mpsc::channel(1024);
        let mut watches = vec![];
        let mut timer = stability_timer();
        let mut config = self
            .index
            .indexing
            .cloud
            .as_ref()
            .map(|c| c.subscribe_config_reload());
        self.runtime.reload.notify_one();
        while !*stop.borrow() {
            tokio::select! {
                _ = stop.changed() => break,
                _ = self.runtime.reload.notified() => {
                    match self.watches(&tx).await {
                        Ok(next) => watches = next,
                        Err(error) => {
                            watches.clear();
                            error!(%error, "Cannot install archive watches");
                        }
                    }
                }
                _ = async {
                    if let Some(c) = &mut config {
                        c.changed().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => self.runtime.reload.notify_one(),
                Some(p) = rx.recv() => self.event(&watches, &p).await,
                Some(change) = cloud.recv() => {
                    let paths = match change.kind {
                        CloudFsChangeKind::Create => change.server_paths,
                        CloudFsChangeKind::Rename => change.new_server_paths,
                        CloudFsChangeKind::Delete => continue,
                    };
                    for p in paths {
                        self.event(&watches, Path::new(&p)).await;
                    }
                }
                _ = timer.tick() => {
                    for watch in &mut watches {
                        if watch.next_poll.is_some_and(|at| at <= Instant::now()) {
                            let secs = watch.task.filter.fallback_poll_interval_secs;
                            watch.next_poll = Some(Instant::now() + Duration::from_secs(secs.into()));
                            report(self.discover(&watch.task, &[], false).await);
                        }
                    }
                }
            }
        }
    }
    async fn watches(&self, tx: &mpsc::Sender<PathBuf>) -> AppResult<Vec<Watch>> {
        let mut result = vec![];
        let storage = self.storage();
        for row in db::list_tasks(&self.db)
            .await?
            .into_iter()
            .filter(|t| t.config.enabled)
        {
            let task = Task::decode(row.id, row.config)?;
            let local = match storage.locate(task.source()).await {
                Ok(loc) if loc.local() => match watch_local(task.source().into(), tx.clone()).await
                {
                    Ok(w) => Some(w),
                    Err(error) => {
                        error!(%error,task=%task.id,"Archive watcher unavailable");
                        None
                    }
                },
                Ok(_) => None,
                Err(error) => {
                    error!(%error,task=%task.id,"Cannot resolve staging route");
                    None
                }
            };
            let next_poll = task.filter.fallback_poll_enabled.then(Instant::now);
            result.push(Watch {
                task,
                _local: local,
                next_poll,
            });
        }
        Ok(result)
    }
    async fn event(&self, watches: &[Watch], p: &Path) {
        for w in watches {
            if let Ok(rel) = w.task.relative(p) {
                report(self.discover(&w.task, &[rel.to_owned()], true).await);
            }
        }
    }

    pub(super) async fn discover(
        &self,
        task: &Task,
        paths: &[String],
        recursive: bool,
    ) -> AppResult<u64> {
        let store = self.storage();
        let mut count = 0;
        let mut pending = paths_to_scan(task, &store, paths).await?;
        while let Some(p) = pending.pop() {
            let Some(s) = store.stat(&p).await? else {
                continue;
            };
            match eligibility(task, &p, &s)? {
                FileEligibility::InsideDiscPackage => continue,
                FileEligibility::Ignored if s.dir => {
                    if recursive && !storage::name(&p)?.eq_ignore_ascii_case("BDMV") {
                        pending.extend(store.list(&p, false).await?);
                    }
                    continue;
                }
                // Preserve a skipped fingerprint for ignored videos. Non-media
                // events and download placeholders never create history rows.
                FileEligibility::Ignored if !emby_scanner::formats::is_video_file(&p) => continue,
                _ => {}
            }
            if db::upsert_observed_job(&self.db, task.id, s.source)
                .await?
                .is_some()
            {
                count += 1
            }
        }
        Ok(count)
    }

    async fn promote(&self) -> AppResult<()> {
        let mut verified = Vec::new();
        let storage = self.storage();
        for job in db::list_due_observations(&self.db, 128).await? {
            let check = db::VerifiedObservation {
                id: job.id,
                source_fingerprint: job.source_fingerprint,
                observe_after_at: job
                    .observe_after_at
                    .ok_or_else(|| conflict("Missing stability deadline"))?,
            };
            let task_id = job.task_id.ok_or_else(|| conflict("Missing task"))?;
            match storage.stat(Path::new(&job.source_path)).await {
                Ok(Some(s)) if s.fp() == check.source_fingerprint => verified.push(check),
                Ok(Some(s)) => {
                    db::upsert_observed_job(&self.db, task_id, s.source).await?;
                }
                Ok(None) => {
                    db::record_observation_failure(
                        &self.db,
                        &check,
                        db::ObservationFailure::Missing,
                        "Source disappeared",
                    )
                    .await?
                }
                Err(e) => {
                    let (failure, reason) =
                        match observation_failure(&e, job.operation_plan.as_ref()) {
                            Ok(failure) => (failure, e.to_string()),
                            Err(invalid) => {
                                (db::ObservationFailure::Review, format!("{invalid}: {e}"))
                            }
                        };
                    error!(%reason, id=%job.id, "Cannot verify observation");
                    db::record_observation_failure(&self.db, &check, failure, &reason).await?;
                }
            }
        }
        if db::promote_due_observations(&self.db, &verified).await? > 0 {
            self.runtime.wake.notify_one()
        }
        Ok(())
    }
}

fn observation_failure(
    error: &AppError,
    plan: Option<&Value>,
) -> AppResult<db::ObservationFailure> {
    use db::ObservationFailure;
    use std::io::ErrorKind;
    let transient = match error {
        AppError::ServiceUnavailable(_) | AppError::GatewayTimeout(_) => true,
        AppError::IoError(io) => matches!(
            io.kind(),
            ErrorKind::Interrupted
                | ErrorKind::WouldBlock
                | ErrorKind::TimedOut
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::ConnectionRefused
                | ErrorKind::NotConnected
                | ErrorKind::BrokenPipe
                | ErrorKind::UnexpectedEof
                | ErrorKind::NetworkUnreachable
                | ErrorKind::HostUnreachable
                | ErrorKind::NetworkDown
                | ErrorKind::ResourceBusy
                | ErrorKind::StaleNetworkFileHandle
        ),
        _ => false,
    };
    if !transient {
        return Ok(ObservationFailure::Review);
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Retry {
        observation_retries: u8,
    }
    let attempts = match plan {
        None => 0,
        Some(raw) => {
            serde_json::from_value::<Retry>(raw.clone())
                .map_err(invalid)?
                .observation_retries
        }
    };
    Ok(match [5, 15, 60].get(usize::from(attempts)) {
        Some(&delay_secs) => ObservationFailure::Retry {
            attempt: attempts + 1,
            delay_secs,
        },
        None => ObservationFailure::Review,
    })
}

pub(super) fn eligibility(task: &Task, p: &Path, s: &Stamp) -> AppResult<FileEligibility> {
    Ok(classify_candidate(
        task.relative(p)?,
        s.source.source_size.try_into().map_err(invalid)?,
        s.dir,
        &task.filter,
    ))
}
pub(super) async fn paths_to_scan(
    task: &Task,
    store: &Storage,
    paths: &[String],
) -> AppResult<Vec<PathBuf>> {
    if paths.is_empty() {
        return store.list(task.source(), true).await;
    }
    paths
        .iter()
        .map(|p| Ok(task.source().join(relative(p)?)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn archive_stability_retries_only_transient_failures_with_a_bound() -> AppResult<()> {
        use db::ObservationFailure::*;
        use std::io::ErrorKind;
        let timeout = AppError::IoError(ErrorKind::TimedOut.into());
        let mut journal = None;
        for expected in [5, 15, 60] {
            let Retry {
                attempt,
                delay_secs,
            } = observation_failure(&timeout, journal.as_ref())?
            else {
                return Err(internal("expected retry"));
            };
            assert_eq!(delay_secs, expected);
            journal = Some(serde_json::json!({"observation_retries":attempt}));
        }
        assert!(matches!(
            observation_failure(&timeout, journal.as_ref())?,
            Review
        ));
        assert!(observation_failure(&timeout, Some(&serde_json::json!({"bad": 1}))).is_err());
        for error in [
            AppError::IoError(ErrorKind::PermissionDenied.into()),
            AppError::BadGateway("protocol".into()),
        ] {
            assert!(matches!(observation_failure(&error, None)?, Review));
        }
        assert!(matches!(
            observation_failure(&AppError::ServiceUnavailable("CD2".into()), None)?,
            Retry { .. }
        ));
        Ok(())
    }

    #[tokio::test]
    async fn archive_one_shot_observation_needs_no_second_event() -> anyhow::Result<()> {
        tokio::time::pause();
        let (tx, stop) = watch::channel(false);
        let (ticks, mut rx) = mpsc::channel(8);
        let deadline = Instant::now() + Duration::from_secs(5);
        let worker = tokio::spawn(async move {
            run_stability_timer(stop, || async {
                let now = Instant::now();
                ticks.send((now, now >= deadline)).await.map_err(internal)
            })
            .await;
        });
        // Wait for the real timer's initial pass to register the next tick.
        let (_, queued) = rx.recv().await.ok_or_else(|| internal("timer stopped"))?;
        assert!(!queued);
        tokio::time::advance(Duration::from_secs(5)).await;
        let (at, queued) = rx.recv().await.ok_or_else(|| internal("timer stopped"))?;
        assert!(queued && at <= deadline + Duration::from_secs(1));
        tx.send_replace(true);
        worker.await?;
        Ok(())
    }
}
