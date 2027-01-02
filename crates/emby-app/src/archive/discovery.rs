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
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    sync::{Notify, mpsc, watch},
    task::JoinHandle,
    time::{self, Instant},
};
use tracing::{error, warn};

pub(super) const WEBHOOK_MAX_VISITED_ENTRIES: usize = 2000;

#[derive(Clone, Copy, Debug)]
pub(super) struct DiscoverOptions {
    pub refresh_dirs: bool,
    pub max_visited_entries: Option<usize>,
}

async fn run_observation_scheduler<D, DFut, P, PFut>(
    mut stop: watch::Receiver<bool>,
    wake: &Notify,
    mut next_delay: D,
    mut promote_due: P,
) where
    D: FnMut() -> DFut,
    DFut: Future<Output = AppResult<Option<Duration>>>,
    P: FnMut() -> PFut,
    PFut: Future<Output = AppResult<bool>>,
{
    while !*stop.borrow() {
        let notified = wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let delay = match next_delay().await {
            Ok(delay) => delay,
            Err(error) => {
                error!(%error, "Archive observation schedule query failed");
                Some(Duration::from_secs(5))
            }
        };

        let should_promote = match delay {
            Some(Duration::ZERO) => true,
            Some(wait) => {
                let deadline = Instant::now() + wait;
                tokio::select! {
                    biased;
                    _ = stop.changed() => break,
                    _ = &mut notified => false,
                    _ = time::sleep_until(deadline) => true,
                }
            }
            None => {
                tokio::select! {
                    biased;
                    _ = stop.changed() => break,
                    _ = &mut notified => false,
                }
            }
        };
        if !should_promote {
            continue;
        }
        let backoff = match promote_due().await {
            Ok(true) => continue,
            Ok(false) => Duration::from_millis(10),
            Err(error) => {
                error!(%error, "Archive discovery failed");
                Duration::from_secs(1)
            }
        };
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            _ = &mut notified => {}
            _ = time::sleep_until(Instant::now() + backoff) => {}
        }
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
    generation: u64,
    events: mpsc::Sender<(u64, PathBuf)>,
) -> AppResult<RecommendedWatcher> {
    storage::read_local(move || {
        let mut watcher =
            notify::recommended_watcher(move |res: notify::Result<notify::Event>| match res {
                Ok(e) if matches!(e.kind, EventKind::Create(_) | EventKind::Modify(_)) => {
                    for p in e.paths {
                        if let Err(error) = events.try_send((generation, p)) {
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
                    run_observation_scheduler(
                        stop.clone(),
                        &service.runtime.observe_wake,
                        || async { Ok(db::next_due_observation_delay(&service.db).await?) },
                        || service.promote(),
                    ),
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
        let mut watches: Vec<Watch> = vec![];
        let mut watch_generation: u64 = 0;
        let mut config = self
            .index
            .indexing
            .cloud
            .as_ref()
            .map(|c| c.subscribe_config_reload());
        self.runtime.reload.notify_one();
        while !*stop.borrow() {
            let next_poll = watches.iter().filter_map(|w| w.next_poll).min();
            tokio::select! {
                biased;
                _ = stop.changed() => break,
                _ = self.runtime.reload.notified() => {
                    watch_generation = watch_generation.wrapping_add(1);
                    match self.watches(&tx, watch_generation).await {
                        Ok(next) => watches = next,
                        Err(error) => {
                            watches.clear();
                            error!(%error, "Cannot install archive watches");
                        }
                    }
                }
                _ = async {
                    if let Some(c) = &mut config {
                        let _ = c.changed().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => self.runtime.reload.notify_one(),
                Some((generation, p)) = rx.recv() => {
                    if generation == watch_generation {
                        self.event(&watches, &p).await;
                    }
                }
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
                _ = async {
                    match next_poll {
                        Some(at) => time::sleep_until(at).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    self.run_due_fallback_polls(&mut watches).await;
                }
            }
        }
    }

    async fn run_due_fallback_polls(&self, watches: &mut [Watch]) {
        for watch in watches {
            if watch.next_poll.is_some_and(|at| at <= Instant::now()) {
                let secs = watch.task.filter.fallback_poll_interval_secs;
                watch.next_poll = Some(Instant::now() + Duration::from_secs(secs.into()));
                report(
                    self.discover(
                        &watch.task,
                        &[],
                        DiscoverOptions {
                            refresh_dirs: true,
                            max_visited_entries: None,
                        },
                    )
                    .await,
                );
            }
        }
    }

    async fn watches(
        &self,
        tx: &mpsc::Sender<(u64, PathBuf)>,
        generation: u64,
    ) -> AppResult<Vec<Watch>> {
        let mut result = vec![];
        let storage = self.storage();
        for row in db::list_tasks(&self.db)
            .await?
            .into_iter()
            .filter(|t| t.config.enabled)
        {
            let task = Task::from_row(&row)?;
            let local = match storage.locate(task.source()).await {
                Ok(loc) if loc.local() => {
                    match watch_local(task.source().into(), generation, tx.clone()).await {
                        Ok(w) => Some(w),
                        Err(error) => {
                            error!(%error,task=%task.id,"Archive watcher unavailable");
                            None
                        }
                    }
                }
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
        let inserted = walk_staging(
            task,
            &store,
            paths,
            options,
            false,
            None,
            |_, stamp, _| async move {
                Ok(db::upsert_observed_job(db, task_id, stamp.source)
                    .await?
                    .map(|_| ()))
            },
        )
        .await?;
        let count = inserted.len() as u64;
        if count > 0 {
            self.runtime.observe_wake.notify_one();
            self.runtime.bump_progress();
        }
        Ok(count)
    }

    async fn load_cached_task<'a>(
        &self,
        cache: &'a mut HashMap<uuid::Uuid, Option<Task>>,
        task_id: uuid::Uuid,
    ) -> AppResult<Option<&'a Task>> {
        if let std::collections::hash_map::Entry::Vacant(entry) = cache.entry(task_id) {
            let loaded = db::get_task(&self.db, task_id)
                .await?
                .map(|row| Task::from_row(&row))
                .transpose()?;
            entry.insert(loaded);
        }
        Ok(cache.get(&task_id).and_then(Option::as_ref))
    }

    async fn observation_belongs_to_enabled_task(
        &self,
        cache: &mut HashMap<uuid::Uuid, Option<Task>>,
        task_id: uuid::Uuid,
        source_path: &str,
        check: &db::VerifiedObservation,
    ) -> AppResult<bool> {
        let Some(task) = self.load_cached_task(cache, task_id).await? else {
            return Ok(false);
        };
        if !task.enabled {
            return Ok(false);
        }
        if task.relative(Path::new(source_path)).is_err() {
            db::record_observation_failure(
                &self.db,
                check,
                db::ObservationFailure::Missing,
                "Source path outside task staging root",
            )
            .await?;
            self.runtime.bump_progress();
            return Ok(false);
        }
        Ok(true)
    }

    async fn filter_still_promotable(
        &self,
        candidates: Vec<(uuid::Uuid, String, db::VerifiedObservation)>,
    ) -> AppResult<Vec<db::VerifiedObservation>> {
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let mut latest_tasks: HashMap<uuid::Uuid, Option<Task>> = HashMap::new();
        let mut ready = Vec::with_capacity(candidates.len());
        for (task_id, source_path, check) in candidates {
            if self
                .observation_belongs_to_enabled_task(
                    &mut latest_tasks,
                    task_id,
                    &source_path,
                    &check,
                )
                .await?
            {
                ready.push(check);
            }
        }
        Ok(ready)
    }

    async fn promote(&self) -> AppResult<bool> {
        let due = db::list_due_observations(&self.db, 128).await?;
        if due.is_empty() {
            return Ok(false);
        }
        let mut verified = Vec::new();
        let mut task_cache: HashMap<uuid::Uuid, Option<Task>> = HashMap::new();
        let storage = self.storage();
        for job in due {
            let check = db::VerifiedObservation {
                id: job.id,
                source_fingerprint: job.source_fingerprint,
                observe_after_at: job
                    .observe_after_at
                    .ok_or_else(|| conflict("Missing stability deadline"))?,
            };
            let task_id = job.task_id.ok_or_else(|| conflict("Missing task"))?;
            if !self
                .observation_belongs_to_enabled_task(
                    &mut task_cache,
                    task_id,
                    &job.source_path,
                    &check,
                )
                .await?
            {
                continue;
            }
            match storage.stat(Path::new(&job.source_path)).await {
                Ok(Some(s)) if s.fp() == check.source_fingerprint => {
                    verified.push((task_id, job.source_path, check));
                }
                Ok(Some(s)) => {
                    db::upsert_observed_job(&self.db, task_id, s.source).await?;
                    self.runtime.observe_wake.notify_one();
                    self.runtime.bump_progress();
                }
                Ok(None) => {
                    db::record_observation_failure(
                        &self.db,
                        &check,
                        db::ObservationFailure::Missing,
                        "Source disappeared",
                    )
                    .await?;
                    self.runtime.bump_progress();
                }
                Err(e) => {
                    let (failure, reason) =
                        match observation_failure(&e, job.operation_plan.as_ref()) {
                            Ok(failure) => (failure, e.to_string()),
                            Err(invalid) => {
                                (db::ObservationFailure::Review, format!("{invalid}: {e}"))
                            }
                        };
                    let is_retry = matches!(failure, db::ObservationFailure::Retry { .. });
                    error!(%reason, id=%job.id, "Cannot verify observation");
                    db::record_observation_failure(&self.db, &check, failure, &reason).await?;
                    if is_retry {
                        self.runtime.observe_wake.notify_one();
                    }
                    self.runtime.bump_progress();
                }
            }
        }
        let ready = self.filter_still_promotable(verified).await?;
        if db::promote_due_observations(&self.db, &ready).await? > 0 {
            self.runtime.wake.notify_one();
            self.runtime.bump_progress();
        }
        Ok(true)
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
            <ObservationRetryJournal as serde::Deserialize>::deserialize(raw)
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
    pending: &mut VecDeque<(PathBuf, bool)>,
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
    pending.extend(children.into_iter().map(|child| (child, false)));
    Ok(())
}

pub(super) async fn stat_staging_entry(
    storage: &Storage,
    path: &Path,
    required: bool,
) -> AppResult<Option<Stamp>> {
    if required {
        storage.require(path).await.map(Some)
    } else {
        storage.stat(path).await
    }
}

pub(super) async fn walk_staging<T, F, Fut>(
    task: &Task,
    store: &Storage,
    paths: &[String],
    options: DiscoverOptions,
    require_initial: bool,
    limit: Option<usize>,
    mut on_candidate: F,
) -> AppResult<Vec<T>>
where
    F: FnMut(PathBuf, Stamp, FileEligibility) -> Fut,
    Fut: Future<Output = AppResult<Option<T>>>,
{
    let mut initial = paths_to_scan(task, store, paths).await?;
    if paths.is_empty() {
        initial.sort();
    }
    let require_first = require_initial && !paths.is_empty();
    let mut pending: VecDeque<(PathBuf, bool)> = initial
        .into_iter()
        .map(|path| (path, require_first))
        .collect();
    let mut results = Vec::with_capacity(limit.unwrap_or(0));
    let mut visited = 0usize;
    while let Some((p, required)) = pending.pop_front() {
        if let Some(max_visited) = options.max_visited_entries {
            if visited >= max_visited {
                warn!(
                    task = %task.id,
                    limit = max_visited,
                    remaining = pending.len() + 1,
                    "Archive discovery reached visited entry limit; truncating traversal"
                );
                break;
            }
            visited += 1;
        }
        let Some(s) = stat_staging_entry(store, &p, required).await? else {
            continue;
        };
        let kind = eligibility(task, &p, &s)?;
        match kind {
            FileEligibility::InsideDiscPackage => continue,
            FileEligibility::Ignored if s.dir => {
                if !storage::name(&p)?.eq_ignore_ascii_case("BDMV") {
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
        if let Some(item) = on_candidate(p, s, kind).await? {
            results.push(item);
            if limit.is_some_and(|max| results.len() >= max) {
                break;
            }
        }
    }
    Ok(results)
}

pub(super) fn eligibility(task: &Task, p: &Path, s: &Stamp) -> AppResult<FileEligibility> {
    Ok(classify_candidate(
        task.relative(p)?,
        s.source.source_size.try_into().map_err(invalid)?,
        s.dir,
        &task.filter,
    ))
}

async fn paths_to_scan(task: &Task, store: &Storage, paths: &[String]) -> AppResult<Vec<PathBuf>> {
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

    #[tokio::test(start_paused = true)]
    async fn archive_one_shot_observation_needs_no_second_event_and_parks_when_idle()
    -> anyhow::Result<()> {
        let (tx, stop) = watch::channel(false);
        let wake = std::sync::Arc::new(Notify::new());
        let worker_wake = std::sync::Arc::clone(&wake);
        let (events, mut rx) = mpsc::channel(8);
        let scheduled_at = std::sync::Arc::new(std::sync::Mutex::new(None::<Instant>));
        let worker_deadline = std::sync::Arc::clone(&scheduled_at);
        let worker = tokio::spawn(async move {
            run_observation_scheduler(
                stop,
                &worker_wake,
                || {
                    let deadline = *worker_deadline.lock().unwrap();
                    let events = events.clone();
                    async move {
                        events
                            .send(("query", Instant::now()))
                            .await
                            .map_err(internal)?;
                        Ok(deadline.map(|at| at.saturating_duration_since(Instant::now())))
                    }
                },
                || {
                    *worker_deadline.lock().unwrap() = None;
                    let events = events.clone();
                    async move {
                        events
                            .send(("promote", Instant::now()))
                            .await
                            .map_err(internal)?;
                        Ok(true)
                    }
                },
            )
            .await;
        });
        // 1. Initial idle query returns None and parks with 0 wakeups across 24 hours.
        assert_eq!(rx.recv().await.unwrap().0, "query");
        tokio::time::advance(Duration::from_secs(86_400)).await;
        tokio::task::yield_now().await;
        assert!(
            rx.try_recv().is_err(),
            "idle scheduler must perform 0 polls"
        );

        // 2. Observing a new file wakes the scheduler once, sleeps exact window, and promotes.
        let deadline = Instant::now() + Duration::from_secs(5);
        *scheduled_at.lock().unwrap() = Some(deadline);
        wake.notify_one();
        assert_eq!(rx.recv().await.unwrap().0, "query");
        tokio::time::advance(Duration::from_secs(4)).await;
        tokio::task::yield_now().await;
        assert!(rx.try_recv().is_err());
        tokio::time::advance(Duration::from_secs(1)).await;
        let (kind, promoted_at) = rx.recv().await.unwrap();
        assert_eq!(kind, "promote");
        assert!(
            promoted_at >= deadline && promoted_at - deadline <= Duration::from_millis(2),
            "promoted_at={promoted_at:?}, deadline={deadline:?}"
        );
        // After promoting, scheduler sees None and returns to 0-wakeup idle state.
        assert_eq!(rx.recv().await.unwrap().0, "query");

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
            enabled: true,
            updated_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
            source_path: source.to_path_buf(),
            default_library_id: 1,
            default_dest_root: "/dest".into(),
            naming_rule_id: uuid::Uuid::new_v4(),
            movie_profile_id: None,
            tv_profile_id: None,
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
        let mut paths = walk_staging(
            &task,
            &store,
            &[],
            DiscoverOptions {
                refresh_dirs: true,
                max_visited_entries: None,
            },
            false,
            None,
            |_, stamp, _| std::future::ready(Ok(Some(stamp.source.source_path))),
        )
        .await?;
        paths.sort();
        assert_eq!(paths.len(), 3);
        assert_eq!(
            paths,
            vec![
                bdmv_dir.to_string_lossy().into_owned(),
                ep1.to_string_lossy().into_owned(),
                ep2.to_string_lossy().into_owned(),
            ]
        );

        // 2. Webhook directory trigger recursively expands nested show and movie directories.
        let mut webhook_paths = walk_staging(
            &task,
            &store,
            &["Show".into(), "Movie".into()],
            DiscoverOptions {
                refresh_dirs: false,
                max_visited_entries: Some(WEBHOOK_MAX_VISITED_ENTRIES),
            },
            false,
            None,
            |_, stamp, _| std::future::ready(Ok(Some(stamp.source.source_path))),
        )
        .await?;
        webhook_paths.sort();
        assert_eq!(webhook_paths, paths);

        // 3. DiscPolicy::Ignore still skips descending into BDMV.
        let ignore_task = test_task(&root, config::DiscPolicy::Ignore);
        let ignore_found = walk_staging(
            &ignore_task,
            &store,
            &["Movie".into()],
            DiscoverOptions {
                refresh_dirs: true,
                max_visited_entries: None,
            },
            false,
            None,
            |_, stamp, _| std::future::ready(Ok(Some(stamp.source.source_path))),
        )
        .await?;
        assert!(ignore_found.is_empty());

        // 4. Entry limit caps traversal cleanly on deep/wide directories.
        let capped_found = walk_staging(
            &task,
            &store,
            &["Show".into()],
            DiscoverOptions {
                refresh_dirs: false,
                max_visited_entries: Some(3),
            },
            false,
            None,
            |_, stamp, _| std::future::ready(Ok(Some(stamp.source.source_path))),
        )
        .await?;
        // Show (1) -> Season 01 (2) -> S01E01.mkv (3); S01E02.mkv is truncated by limit 3.
        assert_eq!(capped_found, vec![ep1.to_string_lossy().into_owned()]);
        Ok(())
    }
}
