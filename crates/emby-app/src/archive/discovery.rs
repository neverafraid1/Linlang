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
    collections::VecDeque,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{self, Instant, Interval, MissedTickBehavior},
};
use tracing::{error, warn};

pub(super) const WEBHOOK_MAX_VISITED_ENTRIES: usize = 2000;

#[derive(Clone, Copy, Debug)]
pub(super) struct DiscoverOptions {
    pub recursive: bool,
    pub refresh_dirs: bool,
    pub max_visited_entries: Option<usize>,
}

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
                            report(
                                self.discover(
                                    &watch.task,
                                    &[],
                                    DiscoverOptions {
                                        recursive: true,
                                        refresh_dirs: true,
                                        max_visited_entries: None,
                                    },
                                )
                                .await,
                            );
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
                report(
                    self.discover(
                        &w.task,
                        &[rel.to_owned()],
                        DiscoverOptions {
                            recursive: true,
                            refresh_dirs: false,
                            max_visited_entries: None,
                        },
                    )
                    .await,
                );
            }
        }
    }

    pub(super) async fn discover(
        &self,
        task: &Task,
        paths: &[String],
        options: DiscoverOptions,
    ) -> AppResult<u64> {
        let store = self.storage();
        let db = &self.db;
        let task_id = task.id;
        walk_discover(task, &store, paths, options, |source| async move {
            Ok(db::upsert_observed_job(db, task_id, source)
                .await?
                .is_some())
        })
        .await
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
    let attempts = match plan {
        None => 0,
        Some(raw) => {
            serde_json::from_value::<ObservationRetryJournal>(raw.clone())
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

async fn enqueue_directory_children(
    task: &Task,
    store: &Storage,
    dir: &Path,
    options: DiscoverOptions,
    visited: usize,
    pending: &mut VecDeque<PathBuf>,
) -> AppResult<()> {
    let mut children = store.list(dir, options.refresh_dirs).await?;
    children.sort();
    if let Some(limit) = options.max_visited_entries {
        let budget = limit.saturating_sub(visited.saturating_add(pending.len()));
        if children.len() > budget {
            warn!(
                task = %task.id,
                limit,
                skipped = children.len() - budget,
                "Archive discovery reached visited entry limit; truncating directory listing"
            );
            children.truncate(budget);
        }
    }
    pending.extend(children);
    Ok(())
}

async fn walk_discover<F, Fut>(
    task: &Task,
    store: &Storage,
    paths: &[String],
    options: DiscoverOptions,
    mut on_candidate: F,
) -> AppResult<u64>
where
    F: FnMut(db::ObservedSource) -> Fut,
    Fut: Future<Output = AppResult<bool>>,
{
    let mut initial = paths_to_scan(task, store, paths).await?;
    if paths.is_empty() {
        initial.sort();
    }
    let mut pending = VecDeque::from(initial);
    let mut count = 0u64;
    let mut visited = 0usize;
    while let Some(p) = pending.pop_front() {
        if let Some(limit) = options.max_visited_entries {
            if visited >= limit {
                warn!(
                    task = %task.id,
                    limit,
                    remaining = pending.len() + 1,
                    "Archive discovery reached visited entry limit; truncating traversal"
                );
                break;
            }
            visited += 1;
        }
        let Some(s) = store.stat(&p).await? else {
            continue;
        };
        match eligibility(task, &p, &s)? {
            FileEligibility::InsideDiscPackage => continue,
            FileEligibility::Ignored if s.dir => {
                if options.recursive && !storage::name(&p)?.eq_ignore_ascii_case("BDMV") {
                    enqueue_directory_children(task, store, &p, options, visited, &mut pending)
                        .await?;
                }
                continue;
            }
            // Preserve a skipped fingerprint for ignored videos. Non-media
            // events and download placeholders never create history rows.
            FileEligibility::Ignored if !emby_scanner::formats::is_video_file(&p) => continue,
            _ => {}
        }
        if on_candidate(s.source).await? {
            count += 1;
        }
    }
    Ok(count)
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

    fn test_task(source: &Path, disc_policy: config::DiscPolicy) -> Task {
        let filter = config::ArchiveFilterConfig {
            min_filesize_mb: 0,
            disc_policy,
            ..Default::default()
        };
        Task {
            id: uuid::Uuid::new_v4(),
            config: ArchiveTaskConfig {
                name: "test".into(),
                enabled: true,
                source_path: source.to_string_lossy().into_owned(),
                default_library_id: 1,
                default_dest_root: "/dest".into(),
                category_library_map: serde_json::json!({}),
                naming_rule_id: uuid::Uuid::new_v4(),
                movie_profile_id: None,
                tv_profile_id: None,
                fallback_poll_enabled: filter.fallback_poll_enabled,
                fallback_poll_interval_secs: filter.fallback_poll_interval_secs as i32,
                stability_window_secs: filter.stability_window_secs as i32,
                filter_config: serde_json::json!({}),
                wash_config: serde_json::json!({}),
                disposal_config: serde_json::json!({}),
            },
            targets: std::collections::BTreeMap::new(),
            filter,
            disposal: config::ArchiveDisposalConfig::recycle_dir("/recycle"),
            wash: config::ArchiveWashConfig::default(),
        }
    }

    #[tokio::test]
    async fn recursive_discovery_finds_nested_episodes_protects_bdmv_and_respects_entry_limit()
    -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = std::fs::canonicalize(tmp.path())?;
        let ep1 = root.join("Show/Season 01/Show.S01E01.mkv");
        let ep2 = root.join("Show/Season 01/Show.S01E02.mkv");
        let bdmv_dir = root.join("Movie/BDMV");
        let bdmv_stream = bdmv_dir.join("STREAM/00001.m2ts");
        std::fs::create_dir_all(ep1.parent().unwrap())?;
        std::fs::create_dir_all(bdmv_stream.parent().unwrap())?;
        std::fs::write(&ep1, b"ep1")?;
        std::fs::write(&ep2, b"ep2")?;
        std::fs::write(&bdmv_stream, b"disc-stream")?;

        let state = crate::runtime::tests::test_state();
        let store = Storage::new(&state.indexing);
        let task = test_task(&root, config::DiscPolicy::NeedsConfirmation);

        // 1. Full poll recursion discovers nested TV episodes and Movie/BDMV as one unit,
        //    never unpacking BDMV/STREAM/*.m2ts.
        let mut paths = Vec::new();
        let count = walk_discover(
            &task,
            &store,
            &[],
            DiscoverOptions {
                recursive: true,
                refresh_dirs: true,
                max_visited_entries: None,
            },
            |source| {
                paths.push(source.source_path);
                std::future::ready(Ok(true))
            },
        )
        .await?;
        paths.sort();
        assert_eq!(count, 3);
        assert_eq!(
            paths,
            vec![
                bdmv_dir.to_string_lossy().into_owned(),
                ep1.to_string_lossy().into_owned(),
                ep2.to_string_lossy().into_owned(),
            ]
        );

        // 2. Webhook directory trigger recursively expands nested show and movie directories.
        let mut webhook_paths = Vec::new();
        let webhook_count = walk_discover(
            &task,
            &store,
            &["Show".into(), "Movie".into()],
            DiscoverOptions {
                recursive: true,
                refresh_dirs: false,
                max_visited_entries: Some(WEBHOOK_MAX_VISITED_ENTRIES),
            },
            |source| {
                webhook_paths.push(source.source_path);
                std::future::ready(Ok(true))
            },
        )
        .await?;
        webhook_paths.sort();
        assert_eq!(webhook_count, 3);
        assert_eq!(webhook_paths, paths);

        // 3. DiscPolicy::Ignore still skips descending into BDMV.
        let ignore_task = test_task(&root, config::DiscPolicy::Ignore);
        let mut ignore_found = Vec::new();
        let ignore_count = walk_discover(
            &ignore_task,
            &store,
            &["Movie".into()],
            DiscoverOptions {
                recursive: true,
                refresh_dirs: true,
                max_visited_entries: None,
            },
            |source| {
                ignore_found.push(source.source_path);
                std::future::ready(Ok(true))
            },
        )
        .await?;
        assert_eq!(ignore_count, 0);
        assert!(ignore_found.is_empty());

        // 4. Entry limit caps traversal cleanly on deep/wide directories.
        let mut capped_found = Vec::new();
        let capped_count = walk_discover(
            &task,
            &store,
            &["Show".into()],
            DiscoverOptions {
                recursive: true,
                refresh_dirs: false,
                max_visited_entries: Some(3),
            },
            |source| {
                capped_found.push(source.source_path);
                std::future::ready(Ok(true))
            },
        )
        .await?;
        // Show (1) -> Season 01 (2) -> S01E01.mkv (3); S01E02.mkv is truncated by limit 3.
        assert_eq!(capped_count, 1);
        assert_eq!(capped_found, vec![ep1.to_string_lossy().into_owned()]);
        Ok(())
    }
}
