//! Background retention and batching workers.

use std::collections::HashSet;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use crate::indexing::IndexingService;

use emby_core::concurrency::wait_for_shutdown;
use emby_db::repo::search_index::{
    BackfillStatus, SearchIndexBackfillStats, backfill_search_indexes_cancellable,
};
use emby_playback::progress::PlaybackProgressUpdate;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::indexing::library_changed_item_ids;

mod rendered_cache;
pub(crate) use rendered_cache::prune_rendered_image_cache;
pub use rendered_cache::{
    DEFAULT_RENDERED_IMAGE_DISK_CACHE_BYTES, RenderedDiskCacheBudget,
    effective_rendered_image_disk_cache_budget, persist_rendered_image_with_budget,
    rendered_image_disk_cache_bytes,
};

pub const DEFAULT_LOG_RETENTION_DAYS: i64 = 3;
pub const MAX_LOG_RETENTION_DAYS: i64 = 90;
// Keep the retry buffers bounded as well as their input channels. If
// PostgreSQL is unavailable for an extended period, accepting new unique
// heartbeats into these collections would otherwise grow memory indefinitely.
pub(crate) const MAX_PENDING_ACTIVITY_UPDATES: usize = 8192;

pub(crate) const RENDERED_IMAGE_CACHE_RETENTION_DAYS: u64 = 30;
pub(crate) const NON_IMAGE_CACHE_RETENTION_DAYS: u64 = 30;
pub(crate) const DEFAULT_ACTIVITY_LOG_RETENTION_DAYS: i64 = 365;
pub(crate) const ACTIVITY_LOG_RETENTION_SETTING_KEY: &str = "activity_log_retention_days";
const MAX_ACTIVITY_LOG_RETENTION_DAYS: i64 = 36_500;
const ACTIVITY_LOG_PRUNE_BATCH_SIZE: i64 = 2_000;
/// Stagger daily cache maintenance away from cold boot so startup stays fast
/// and does not immediately walk large image cache directories.
pub(crate) const RENDERED_IMAGE_CACHE_INITIAL_DELAY: Duration = Duration::from_secs(5 * 60);
pub(crate) const ORPHANED_IMAGE_CACHE_INITIAL_DELAY: Duration = Duration::from_secs(10 * 60);
pub(crate) const DAILY_MAINTENANCE_INITIAL_DELAY: Duration = Duration::from_secs(15 * 60);
/// A `LibraryChanged` notification is replicated to every connected client.
/// Keep normal incremental changes precise, but do not turn an initial large
/// scan into a multi-megabyte WebSocket payload per connection.
pub use crate::runtime::MAX_LIBRARY_CHANGED_ITEM_IDS;
pub(crate) const DELETED_MEDIA_REFRESH_INTERVAL: Duration = Duration::from_millis(500);
pub(crate) const DELETED_MEDIA_MAX_WAIT: Duration = Duration::from_secs(5);
pub(crate) const DELETED_MEDIA_MAX_BATCH_EVENTS: usize = 512;
pub(crate) const DELETED_MEDIA_MAX_CANDIDATE_CONTAINERS: usize = 512;
// A full reconciliation can remove hundreds of thousands of missing paths.

/// Resolve persisted log retention days fail-closed: only a legitimately
/// absent setting falls back to `DEFAULT_LOG_RETENTION_DAYS`. Database errors
/// or unparseable values skip pruning instead of silently deleting logs using
/// the short default retention.
pub fn resolve_log_retention_days<E: std::fmt::Display>(
    setting: Result<Option<String>, E>,
) -> Option<i64> {
    match setting {
        Ok(Some(value)) => match value.trim().parse::<i64>() {
            Ok(days) if (1..=MAX_LOG_RETENTION_DAYS).contains(&days) => Some(days),
            Ok(days) => {
                warn!(
                    days,
                    "Out-of-range log_file_retention_days; skipping log prune"
                );
                None
            }
            Err(error) => {
                warn!(%value, %error, "Invalid persisted log_file_retention_days; skipping log prune");
                None
            }
        },
        Ok(None) => Some(DEFAULT_LOG_RETENTION_DAYS),
        Err(error) => {
            warn!(%error, "Cannot load log_file_retention_days from database; skipping log prune");
            None
        }
    }
}

/// Resolve persisted `activity_log` retention days fail-closed:
/// - `Ok(None)` defaults to `DEFAULT_ACTIVITY_LOG_RETENTION_DAYS` (365 days);
/// - `Ok(Some("0"))` returns `Some(0)` (keep forever, skip pruning);
/// - positive values up to the retention limit are honored exactly;
/// - out-of-range values, parse errors, or database errors skip pruning.
pub(crate) fn resolve_activity_log_retention_days<E: std::fmt::Display>(
    setting: Result<Option<String>, E>,
) -> Option<i64> {
    match setting {
        Ok(Some(value)) => match value.trim().parse::<i64>() {
            Ok(days) if (0..=MAX_ACTIVITY_LOG_RETENTION_DAYS).contains(&days) => Some(days),
            Ok(days) => {
                warn!(
                    %value,
                    days,
                    "Out-of-range activity_log_retention_days; skipping activity_log prune"
                );
                None
            }
            Err(error) => {
                warn!(
                    %value,
                    %error,
                    "Invalid persisted activity_log_retention_days; skipping activity_log prune"
                );
                None
            }
        },
        Ok(None) => Some(DEFAULT_ACTIVITY_LOG_RETENTION_DAYS),
        Err(error) => {
            warn!(
                %error,
                "Cannot load activity_log_retention_days from database; skipping activity_log prune"
            );
            None
        }
    }
}

fn maintenance_interval(delay: Duration, period: Duration) -> tokio::time::Interval {
    let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + delay, period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval
}

async fn next_maintenance_tick(
    interval: &mut tokio::time::Interval,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        _ = wait_for_shutdown(shutdown) => false,
        _ = interval.tick() => true,
    }
}

async fn evict_timed_out_sessions(
    sessions: &crate::runtime::SessionRegistry,
    session_updates: &crate::sessions::SessionUpdates,
    transcode_manager: &emby_media::transcode::TranscodeManager,
    ids: &[String],
) {
    sessions.evict_cached_sessions_by_ids(ids).await;
    for session_id in ids {
        transcode_manager.cancel_by_auth_session(session_id);
    }
    session_updates.evict_sessions_capabilities(ids);
    session_updates.invalidate();
}

const SESSION_ACTIVE_POLL_PERIOD: Duration = Duration::from_secs(60);
const SESSION_FULL_MAINTENANCE_PERIOD: Duration = Duration::from_secs(15 * 60);

async fn wait_for_next_session_maintenance_pass(
    next_full_deadline: tokio::time::Instant,
    active: &mut (impl FnMut() -> bool + Send),
    had_active_or_stale_playback: &mut bool,
    playback_started: &tokio::sync::Notify,
    transcode_started: &tokio::sync::Notify,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    let sleep_step = |deadline: tokio::time::Instant| {
        (tokio::time::Instant::now() + SESSION_ACTIVE_POLL_PERIOD).min(deadline)
    };
    if *had_active_or_stale_playback || active() {
        let target = sleep_step(next_full_deadline);
        return tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown) => false,
            _ = tokio::time::sleep_until(target) => true,
        };
    }

    let playback_wake = playback_started.notified();
    let transcode_wake = transcode_started.notified();
    tokio::pin!(playback_wake);
    tokio::pin!(transcode_wake);
    playback_wake.as_mut().enable();
    transcode_wake.as_mut().enable();

    if active() {
        let target = sleep_step(next_full_deadline);
        return tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown) => false,
            _ = tokio::time::sleep_until(target) => true,
        };
    }

    let woke_for_playback = tokio::select! {
        biased;
        _ = wait_for_shutdown(shutdown) => return false,
        _ = &mut playback_wake => true,
        _ = &mut transcode_wake => true,
        _ = tokio::time::sleep_until(next_full_deadline) => false,
    };
    if woke_for_playback {
        *had_active_or_stale_playback = true;
        let target = sleep_step(next_full_deadline);
        return tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown) => false,
            _ = tokio::time::sleep_until(target) => true,
        };
    }
    true
}

async fn run_session_maintenance_loop<C, CFut, F, FFut>(
    mut active: impl FnMut() -> bool + Send,
    (playback_started, transcode_started): (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>),
    mut session_shutdown_rx: watch::Receiver<bool>,
    mut clear_stale_now_playing: C,
    mut run_full_maintenance: F,
) where
    C: FnMut() -> CFut,
    CFut: std::future::Future<Output = Result<usize, ()>>,
    F: FnMut() -> FFut,
    FFut: std::future::Future<Output = ()>,
{
    if *session_shutdown_rx.borrow() {
        return;
    }
    let mut next_full_deadline = tokio::time::Instant::now();
    let mut had_active_or_stale_playback = true;

    loop {
        let now = tokio::time::Instant::now();
        let is_full_maintenance_tick = now >= next_full_deadline;
        if is_full_maintenance_tick {
            while next_full_deadline <= now {
                next_full_deadline += SESSION_FULL_MAINTENANCE_PERIOD;
            }
        }
        let has_active_playback = active();
        if is_full_maintenance_tick || has_active_playback || had_active_or_stale_playback {
            match clear_stale_now_playing().await {
                Ok(cleared_count) => {
                    had_active_or_stale_playback = has_active_playback || cleared_count > 0;
                }
                Err(()) => {
                    had_active_or_stale_playback = true;
                }
            }
        }
        if is_full_maintenance_tick {
            run_full_maintenance().await;
        }
        if !wait_for_next_session_maintenance_pass(
            next_full_deadline,
            &mut active,
            &mut had_active_or_stale_playback,
            &playback_started,
            &transcode_started,
            &mut session_shutdown_rx,
        )
        .await
        {
            break;
        }
    }
}

pub fn spawn_session_maintenance_worker(
    clean_pool: emby_db::PgPool,
    sessions: crate::runtime::SessionRegistry,
    session_updates: Arc<crate::sessions::SessionUpdates>,
    transcode_manager: Arc<emby_media::transcode::TranscodeManager>,
    playback: Arc<emby_playback::PlaybackRuntime>,
    active: impl Fn() -> bool + Send + 'static,
    session_shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let wakeups = (
        playback.subscribe_playback_started(),
        transcode_manager.subscribe_transcode_started(),
    );
    tokio::spawn(async move {
        let pool_for_stale = clean_pool.clone();
        run_session_maintenance_loop(
            active,
            wakeups,
            session_shutdown_rx,
            move || {
                let pool = pool_for_stale.clone();
                let playback = Arc::clone(&playback);
                async move {
                    let playback_cutoff = chrono::Utc::now()
                        - chrono::Duration::seconds(
                            emby_playback::PLAYBACK_SESSION_STALE_TTL.as_secs() as i64,
                        );
                    match emby_db::repo::sessions::clear_stale_now_playing(&pool, playback_cutoff)
                        .await
                    {
                        Ok(cleared_ids) => {
                            let cleared_count = cleared_ids.len();
                            if cleared_count > 0 {
                                playback.mark_db_bindings_cleared(&cleared_ids);
                                info!("Cleared {cleared_count} stale now-playing sessions");
                            }
                            Ok(cleared_count)
                        }
                        Err(e) => {
                            warn!("Now-playing cleanup failed: {e}");
                            Err(())
                        }
                    }
                }
            },
            move || {
                let pool = clean_pool.clone();
                let sessions = sessions.clone();
                let session_updates = Arc::clone(&session_updates);
                let transcode_manager = Arc::clone(&transcode_manager);
                async move {
                    // 超时：活跃 session 超过 24 小时未活跃 → 标记为非活跃并驱逐内存/WS 缓存
                    let timeout_cutoff = chrono::Utc::now() - chrono::Duration::hours(24);
                    match emby_db::repo::sessions::timeout_inactive(&pool, timeout_cutoff).await {
                        Ok(ids) if !ids.is_empty() => {
                            let n = ids.len();
                            evict_timed_out_sessions(
                                &sessions,
                                &session_updates,
                                &transcode_manager,
                                &ids,
                            )
                            .await;
                            info!("Timed out {n} inactive sessions");
                        }
                        Err(e) => warn!("Session timeout failed: {e}"),
                        _ => {}
                    }
                    // 清理：非活跃 session 超过 30 天 → 物理删除
                    let delete_cutoff = chrono::Utc::now() - chrono::Duration::days(30);
                    match emby_db::repo::sessions::delete_old(&pool, delete_cutoff).await {
                        Ok(n) if n > 0 => info!("Deleted {n} old sessions"),
                        Err(e) => warn!("Session cleanup failed: {e}"),
                        _ => {}
                    }
                }
            },
        )
        .await;
    })
}

pub(crate) struct SearchRebuildGuard(Arc<AtomicBool>);

impl SearchRebuildGuard {
    pub(crate) fn claim(flag: Arc<AtomicBool>) -> Option<Self> {
        flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| Self(flag))
    }

    pub(crate) async fn run(
        self,
        pool: emby_db::PgPool,
        cache: emby_catalog::MediaReadCache,
        force_all: bool,
        shutdown: watch::Receiver<bool>,
    ) {
        let mut stats = SearchIndexBackfillStats::default();
        let outcome = backfill_search_indexes_cancellable(&pool, force_all, &mut stats, || {
            *shutdown.borrow() || shutdown.has_changed().is_err()
        })
        .await;
        self.finish(&cache, force_all, stats, outcome).await;
    }

    async fn finish(
        self,
        cache: &emby_catalog::MediaReadCache,
        force_all: bool,
        stats: SearchIndexBackfillStats,
        outcome: emby_db::DbResult<BackfillStatus>,
    ) {
        // A failed UPDATE can also mean a lost commit acknowledgement.
        if stats.entities_updated > 0
            || stats.people_updated > 0
            || stats.collections_updated > 0
            || outcome.is_err()
        {
            cache.invalidate_media_read_cache().await;
        }
        match outcome {
            Ok(BackfillStatus::Complete) => {
                info!(force_all, ?stats, "Search index backfill complete")
            }
            Ok(BackfillStatus::Cancelled) => {
                info!(force_all, ?stats, "Search index backfill cancelled")
            }
            Err(error) => warn!(force_all, ?stats, %error, "Search index backfill failed"),
        }
    }
}

impl Drop for SearchRebuildGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

pub fn start_search_backfill(
    pool_for_search: emby_db::PgPool,
    cache: emby_catalog::MediaReadCache,
    running_flag: Arc<AtomicBool>,
    shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let guard = SearchRebuildGuard::claim(running_flag);
    tokio::spawn(async move {
        if let Some(owner) = guard {
            owner.run(pool_for_search, cache, false, shutdown_rx).await;
        }
    })
}

pub fn start_log_retention_worker(
    pool: emby_db::PgPool,
    log_dir: PathBuf,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval =
            maintenance_interval(Duration::from_secs(60 * 60), Duration::from_secs(60 * 60));
        while next_maintenance_tick(&mut interval, &mut shutdown_rx).await {
            let Some(retention_days) = resolve_log_retention_days(
                emby_db::repo::settings::get(&pool, "log_file_retention_days").await,
            ) else {
                continue;
            };
            let prune_dir = log_dir.clone();
            let prune_result =
                tokio::task::spawn_blocking(move || prune_rolled_logs(&prune_dir, retention_days))
                    .await
                    .unwrap_or_else(|error| Err(std::io::Error::other(error.to_string())));
            match prune_result {
                Ok(removed) if removed > 0 => info!(removed, "Pruned expired log files"),
                Ok(_) => {}
                Err(error) => warn!(%error, "Cannot prune rolled log files"),
            }
        }
    })
}

/// Rendered artwork is keyed by source image tag. Replacing metadata makes
/// older variants unreachable, so trim them outside the request path. A
/// cache miss is harmless: the existing per-variant lock recreates it.
pub fn start_rendered_image_cache_retention_worker(
    cache_dir: PathBuf,
    budget: Arc<RenderedDiskCacheBudget>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = maintenance_interval(
            RENDERED_IMAGE_CACHE_INITIAL_DELAY,
            Duration::from_secs(24 * 60 * 60),
        );
        while next_maintenance_tick(&mut interval, &mut shutdown_rx).await {
            let rendered_dir = cache_dir.join("images").join("rendered");
            let pass_budget = Arc::clone(&budget);
            let result = tokio::task::spawn_blocking(move || {
                prune_rendered_image_cache(
                    &rendered_dir,
                    RENDERED_IMAGE_CACHE_RETENTION_DAYS,
                    Some(&pass_budget),
                )
            })
            .await
            .unwrap_or_else(|error| Err(std::io::Error::other(error.to_string())));
            match result {
                Ok(removed) if removed > 0 => {
                    info!(removed, "Pruned rendered image variants")
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => warn!(%error, "Cannot prune rendered image variants"),
            }
        }
    })
}

pub(crate) const ORPHANED_IMAGE_CACHE_GRACE: Duration = Duration::from_secs(24 * 60 * 60);
pub(crate) const ORPHANED_VERSION_CACHE_GRACE: Duration = Duration::from_secs(24 * 60 * 60);

/// Daily low-priority maintenance covering non-image disk cache TTL & orphan
/// directory reconciliation, `activity_log` retention, and lock-free PostgreSQL
/// `ANALYZE` / `VACUUM (ANALYZE)`.
pub fn start_daily_maintenance_worker(
    pool: emby_db::PgPool,
    archive: crate::archive::ArchiveService,
    cache_dir: PathBuf,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = maintenance_interval(
            DAILY_MAINTENANCE_INITIAL_DELAY,
            Duration::from_secs(24 * 60 * 60),
        );
        while next_maintenance_tick(&mut interval, &mut shutdown_rx).await {
            archive.schedule_retention();
            run_daily_maintenance_pass(&pool, &cache_dir, &shutdown_rx).await;
        }
    })
}

async fn run_daily_maintenance_pass(
    pool: &emby_db::PgPool,
    cache_dir: &Path,
    shutdown_rx: &watch::Receiver<bool>,
) {
    run_non_image_ttl_cache_prune(cache_dir).await;
    if *shutdown_rx.borrow() {
        return;
    }
    if let Some(ids) = run_lock_free_pg_maintenance(pool, shutdown_rx).await
        && !*shutdown_rx.borrow()
        && shutdown_rx.has_changed().is_ok()
    {
        run_orphaned_version_cache_prune(ids, cache_dir).await;
    }
}

async fn run_non_image_ttl_cache_prune(cache_dir: &Path) {
    let dir = cache_dir.to_path_buf();
    let result = tokio::task::spawn_blocking(move || {
        prune_non_image_ttl_cache(&dir, NON_IMAGE_CACHE_RETENTION_DAYS)
    })
    .await
    .unwrap_or_else(|error| Err(std::io::Error::other(error.to_string())));
    match result {
        Ok((removed, bytes)) if removed > 0 => info!(
            removed,
            reclaimed_bytes = bytes,
            "Pruned expired subtitle and attachment cache files"
        ),
        Ok(_) => {}
        Err(error) => warn!(%error, "Cannot prune expired subtitle and attachment cache files"),
    }
}

async fn run_orphaned_version_cache_prune(live_version_ids: HashSet<i64>, cache_dir: &Path) {
    let dir = cache_dir.to_path_buf();
    let result = tokio::task::spawn_blocking(move || {
        prune_orphaned_version_caches(&dir, &live_version_ids, ORPHANED_VERSION_CACHE_GRACE)
    })
    .await
    .unwrap_or_else(|error| Err(std::io::Error::other(error.to_string())));
    match result {
        Ok((removed, bytes)) if removed > 0 => info!(
            removed,
            reclaimed_bytes = bytes,
            "Pruned orphaned version cache directories"
        ),
        Ok(_) => {}
        Err(error) => warn!(%error, "Cannot prune orphaned version cache directories"),
    }
}

async fn run_activity_log_retention_prune(
    pass: &mut emby_db::repo::activity::MaintenancePass,
    shutdown_rx: &watch::Receiver<bool>,
) -> u64 {
    let Some(retention_days) =
        resolve_activity_log_retention_days(pass.setting(ACTIVITY_LOG_RETENTION_SETTING_KEY).await)
    else {
        return 0;
    };
    if retention_days == 0 {
        return 0;
    }
    let cutoff = chrono::Utc::now() - chrono::Duration::days(retention_days);
    match pass
        .delete_older_than_batched(cutoff, ACTIVITY_LOG_PRUNE_BATCH_SIZE, Some(shutdown_rx))
        .await
    {
        Ok(deleted) => {
            if deleted > 0 {
                info!(deleted, retention_days, "Pruned expired activity_log rows");
            }
            deleted
        }
        Err(error) => {
            warn!(%error, "Cannot prune expired activity_log rows");
            0
        }
    }
}

/// Runs lock-free daily PostgreSQL `ANALYZE` across core catalog tables and
/// lock-free `VACUUM (ANALYZE)` across high-churn tables. Never executes
/// table-locking `VACUUM FULL` or blocking `REINDEX`.
async fn run_lock_free_pg_maintenance(
    pool: &emby_db::PgPool,
    shutdown_rx: &watch::Receiver<bool>,
) -> Option<HashSet<i64>> {
    use emby_db::repo::activity::MaintenancePass;

    let stopped =
        || pool.is_closed() || *shutdown_rx.borrow() || shutdown_rx.has_changed().is_err();
    if stopped() {
        return None;
    }
    let mut pass = match MaintenancePass::open(pool).await {
        Ok(pass) => pass,
        Err(error) => {
            warn!(%error, "Cannot acquire PostgreSQL maintenance connection");
            return None;
        }
    };
    if stopped() {
        return None;
    }
    let deleted = run_activity_log_retention_prune(&mut pass, shutdown_rx).await;
    if !stopped() {
        refresh_planner_statistics(&mut pass, deleted, stopped).await;
    }
    if stopped() {
        return None;
    }
    // Take the live set last so no lease is held across filesystem work.
    match pass.version_ids().await {
        Ok(ids) => Some(ids),
        Err(error) => {
            warn!(%error, "Cannot load live media version IDs for orphaned cache maintenance");
            None
        }
    }
}

async fn refresh_planner_statistics(
    pass: &mut emby_db::repo::activity::MaintenancePass,
    activity_deleted: u64,
    stopped: impl Fn() -> bool,
) {
    use emby_db::repo::activity::LockFreeMaintenanceOp;

    let ops = [
        LockFreeMaintenanceOp::AnalyzeMediaEntities,
        LockFreeMaintenanceOp::AnalyzeMediaVersions,
        LockFreeMaintenanceOp::AnalyzePersonCredits,
        LockFreeMaintenanceOp::AnalyzeImages,
        LockFreeMaintenanceOp::AnalyzeUserItemData,
        if activity_deleted > 0 {
            LockFreeMaintenanceOp::VacuumAnalyzeActivityLog
        } else {
            LockFreeMaintenanceOp::AnalyzeActivityLog
        },
        LockFreeMaintenanceOp::VacuumAnalyzeSessions,
        LockFreeMaintenanceOp::VacuumAnalyzePlaybackActivity,
    ];
    let plan = match pass.plan(&ops).await {
        Ok(plan) => plan,
        Err(error) => {
            warn!(%error, "Cannot check PostgreSQL statistics freshness, skipping ANALYZE");
            Default::default()
        }
    };
    for op in ops {
        if stopped() {
            break;
        }
        let started = std::time::Instant::now();
        log_pg_maintenance(op.label(), started, pass.execute(&plan, op).await);
    }
}

fn log_pg_maintenance(
    statement: &str,
    started: std::time::Instant,
    result: emby_db::DbResult<bool>,
) {
    match result {
        Ok(true) => {
            tracing::debug!(
                statement,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "Completed lock-free PostgreSQL maintenance statement"
            );
        }
        Ok(false) => {
            tracing::debug!(
                statement,
                "Skipped PostgreSQL ANALYZE because planner statistics are fresh"
            );
        }
        Err(error) => {
            warn!(
                statement,
                %error,
                "Lock-free PostgreSQL maintenance statement failed"
            );
        }
    }
}

// Resolve only the operator-configured root. Never canonicalize a managed
// child, as that would turn a link target into a deletion root.
// runtime-guard: allow-blocking(spawn_blocking-cache-pruners)
fn managed_cache_root(cache: &Path, children: &[&str]) -> io::Result<Option<PathBuf>> {
    let root = match std::fs::canonicalize(cache) {
        Ok(root) => root,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    for child in children {
        match require_cache_directory(&root.join(child)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            result => result?,
        }
    }
    Ok(Some(root))
}

// runtime-guard: allow-blocking(spawn_blocking-cache-pruners)
fn require_cache_directory(path: &Path) -> io::Result<()> {
    if !std::fs::symlink_metadata(path)?.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Expected a real cache directory at {}", path.display()),
        ));
    }
    Ok(())
}

// Recheck each directory at descent, including queued version subdirectories.
// runtime-guard: allow-blocking(spawn_blocking-cache-pruners)
fn read_cache_directory(path: &Path) -> io::Result<std::fs::ReadDir> {
    require_cache_directory(path)?;
    std::fs::read_dir(path)
}

// runtime-guard: allow-blocking(spawn_blocking-cache-pruners)
fn reject_cache_link(entry: &std::fs::DirEntry, kind: std::fs::FileType) -> io::Result<()> {
    if kind.is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Unexpected cache symlink at {}", entry.path().display()),
        ));
    }
    Ok(())
}

const VERSION_CACHE_ROOTS: [&str; 4] = ["subtitles", "attachments", "chapters", "bif"];

fn is_temp_cache_file(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.ends_with(".tmp") || name.starts_with(".attachment-"))
}

enum TtlFilePruneOutcome {
    Kept,
    AlreadyGone,
    Removed(u64),
}

/// Prunes expired regular files under `cache/subtitles` and `cache/attachments`
/// (skipping `.tmp` files) and removes subdirectories emptied by pruning while
/// keeping top-level roots intact.
// runtime-guard: allow-blocking(spawn_blocking-non-image-ttl-pruner)
pub(crate) fn prune_non_image_ttl_cache(
    cache_dir: &Path,
    retention_days: u64,
) -> std::io::Result<(usize, u64)> {
    let Some(cutoff) =
        SystemTime::now().checked_sub(Duration::from_secs(retention_days.saturating_mul(86_400)))
    else {
        return Ok((0, 0));
    };
    let mut removed_files = 0usize;
    let mut reclaimed_bytes = 0u64;
    let Some(cache_dir) = managed_cache_root(cache_dir, &VERSION_CACHE_ROOTS)? else {
        return Ok((0, 0));
    };
    for subdir in ["subtitles", "attachments"] {
        let root = cache_dir.join(subdir);
        let (files, bytes, _) = prune_ttl_dir_recursive(&root, cutoff, false)?;
        removed_files = removed_files.saturating_add(files);
        reclaimed_bytes = reclaimed_bytes.saturating_add(bytes);
    }
    Ok((removed_files, reclaimed_bytes))
}

// runtime-guard: allow-blocking(spawn_blocking-non-image-ttl-pruner)
fn prune_ttl_dir_recursive(
    dir: &Path,
    cutoff: SystemTime,
    remove_if_empty: bool,
) -> std::io::Result<(usize, u64, bool)> {
    let entries = match read_cache_directory(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok((0, 0, true)),
        Err(error) => return Err(error),
    };
    let mut removed_files = 0usize;
    let mut reclaimed_bytes = 0u64;
    let mut remaining_entries = 0usize;

    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let file_type = match entry.file_type() {
            Ok(ft) => ft,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        reject_cache_link(&entry, file_type)?;
        let path = entry.path();
        if file_type.is_dir() {
            let (child_files, child_bytes, child_removed) =
                prune_ttl_dir_recursive(&path, cutoff, true)?;
            removed_files = removed_files.saturating_add(child_files);
            reclaimed_bytes = reclaimed_bytes.saturating_add(child_bytes);
            if !child_removed {
                remaining_entries += 1;
            }
        } else if file_type.is_file() {
            match prune_ttl_file_entry(&entry, &path, cutoff)? {
                TtlFilePruneOutcome::Kept => remaining_entries += 1,
                TtlFilePruneOutcome::AlreadyGone => {}
                TtlFilePruneOutcome::Removed(bytes) => {
                    removed_files += 1;
                    reclaimed_bytes = reclaimed_bytes.saturating_add(bytes);
                }
            }
        } else {
            remaining_entries += 1;
        }
    }

    let removed_self = if remove_if_empty && remaining_entries == 0 {
        match std::fs::remove_dir(dir) {
            Ok(()) => true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
            Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty => false,
            Err(error) => return Err(error),
        }
    } else {
        false
    };
    Ok((removed_files, reclaimed_bytes, removed_self))
}

// runtime-guard: allow-blocking(spawn_blocking-non-image-ttl-pruner)
fn prune_ttl_file_entry(
    entry: &std::fs::DirEntry,
    path: &Path,
    cutoff: SystemTime,
) -> std::io::Result<TtlFilePruneOutcome> {
    if is_temp_cache_file(path) {
        return Ok(TtlFilePruneOutcome::Kept);
    }
    let metadata = match entry.metadata() {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(TtlFilePruneOutcome::AlreadyGone);
        }
        Err(error) => return Err(error),
    };
    if metadata.modified()? >= cutoff {
        return Ok(TtlFilePruneOutcome::Kept);
    }
    match std::fs::remove_file(path) {
        Ok(()) => Ok(TtlFilePruneOutcome::Removed(metadata.len())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Ok(TtlFilePruneOutcome::AlreadyGone)
        }
        Err(error) => Err(error),
    }
}

/// Removes orphaned `<version_id>` subdirectories under
/// `cache/{subtitles,attachments,chapters,bif}` whose IDs are absent from
/// `live_version_ids` and whose subtree has no modifications within `grace`.
// runtime-guard: allow-blocking(spawn_blocking-orphaned-version-cache-pruner)
pub(crate) fn prune_orphaned_version_caches(
    cache_dir: &Path,
    live_version_ids: &HashSet<i64>,
    grace: Duration,
) -> std::io::Result<(usize, u64)> {
    let Some(cutoff) = SystemTime::now().checked_sub(grace) else {
        return Ok((0, 0));
    };
    let mut removed_dirs = 0usize;
    let mut reclaimed_bytes = 0u64;
    let Some(cache_dir) = managed_cache_root(cache_dir, &VERSION_CACHE_ROOTS)? else {
        return Ok((0, 0));
    };
    for subdir in VERSION_CACHE_ROOTS {
        let root = cache_dir.join(subdir);
        let (dirs, bytes) = prune_orphaned_version_root(&root, live_version_ids, cutoff)?;
        removed_dirs = removed_dirs.saturating_add(dirs);
        reclaimed_bytes = reclaimed_bytes.saturating_add(bytes);
    }
    Ok((removed_dirs, reclaimed_bytes))
}

// runtime-guard: allow-blocking(spawn_blocking-orphaned-version-cache-pruner)
fn prune_orphaned_version_root(
    root: &Path,
    live_version_ids: &HashSet<i64>,
    cutoff: SystemTime,
) -> std::io::Result<(usize, u64)> {
    let entries = match read_cache_directory(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok((0, 0)),
        Err(error) => return Err(error),
    };
    let mut removed_dirs = 0usize;
    let mut reclaimed_bytes = 0u64;
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if let Some(dir_bytes) = try_prune_orphaned_version_dir(&entry, live_version_ids, cutoff)? {
            removed_dirs += 1;
            reclaimed_bytes = reclaimed_bytes.saturating_add(dir_bytes);
        }
    }
    Ok((removed_dirs, reclaimed_bytes))
}

// runtime-guard: allow-blocking(spawn_blocking-orphaned-version-cache-pruner)
fn try_prune_orphaned_version_dir(
    entry: &std::fs::DirEntry,
    live_version_ids: &HashSet<i64>,
    cutoff: SystemTime,
) -> std::io::Result<Option<u64>> {
    let file_type = match entry.file_type() {
        Ok(ft) => ft,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    reject_cache_link(entry, file_type)?;
    if !file_type.is_dir() {
        return Ok(None);
    }
    let Some(version_id) = entry
        .file_name()
        .to_str()
        .and_then(|name| name.parse::<i64>().ok())
    else {
        return Ok(None);
    };
    if live_version_ids.contains(&version_id) {
        return Ok(None);
    }
    let path = entry.path();
    let Some((latest_mtime, dir_bytes)) = inspect_tree_mtime_and_bytes(&path)? else {
        return Ok(None);
    };
    if latest_mtime >= cutoff {
        return Ok(None);
    }
    match std::fs::remove_dir_all(&path) {
        Ok(()) => Ok(Some(dir_bytes)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

// runtime-guard: allow-blocking(spawn_blocking-orphaned-version-cache-pruner)
fn inspect_tree_mtime_and_bytes(dir: &Path) -> std::io::Result<Option<(SystemTime, u64)>> {
    let root_meta = match std::fs::symlink_metadata(dir) {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut latest_mtime = root_meta.modified()?;
    let mut total_bytes = 0u64;
    let mut stack = vec![dir.to_path_buf()];

    while let Some(current) = stack.pop() {
        scan_dir_mtime_and_bytes(&current, &mut stack, &mut latest_mtime, &mut total_bytes)?;
    }
    Ok(Some((latest_mtime, total_bytes)))
}

// runtime-guard: allow-blocking(spawn_blocking-orphaned-version-cache-pruner)
fn scan_dir_mtime_and_bytes(
    current: &Path,
    stack: &mut Vec<PathBuf>,
    latest_mtime: &mut SystemTime,
    total_bytes: &mut u64,
) -> std::io::Result<()> {
    let entries = match read_cache_directory(current) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let meta = match entry.metadata() {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        reject_cache_link(&entry, meta.file_type())?;
        let modified = meta.modified()?;
        if modified > *latest_mtime {
            *latest_mtime = modified;
        }
        if meta.is_dir() {
            stack.push(entry.path());
        } else if meta.is_file() {
            *total_bytes = total_bytes.saturating_add(meta.len());
        }
    }
    Ok(())
}

/// Reconcile physical artwork with database ownership once per day. A grace
/// period prevents the maintenance pass from racing an image that has been
/// published but whose owner row has not committed yet.
pub fn start_orphaned_image_cache_retention_worker(
    pool: emby_db::PgPool,
    cache_dir: PathBuf,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = maintenance_interval(
            ORPHANED_IMAGE_CACHE_INITIAL_DELAY,
            Duration::from_secs(24 * 60 * 60),
        );
        while next_maintenance_tick(&mut interval, &mut shutdown_rx).await {
            let referenced: Vec<String> =
                match emby_db::repo::images::list_all_referenced_paths(&pool).await {
                    Ok(paths) => paths,
                    Err(error) => {
                        warn!(%error, "Cannot load image references for cache maintenance");
                        continue;
                    }
                };
            let referenced = referenced.into_iter().map(PathBuf::from).collect();
            let cache_dir = cache_dir.clone();
            let result = tokio::task::spawn_blocking(move || {
                prune_orphaned_image_cache(&cache_dir, &referenced, ORPHANED_IMAGE_CACHE_GRACE)
            })
            .await
            .unwrap_or_else(|error| Err(std::io::Error::other(error.to_string())));
            match result {
                Ok((removed, bytes)) if removed > 0 => {
                    info!(
                        removed,
                        reclaimed_bytes = bytes,
                        "Pruned orphaned image cache files"
                    )
                }
                Ok(_) => {}
                Err(error) => warn!(%error, "Cannot prune orphaned image cache files"),
            }
        }
    })
}

// runtime-guard: allow-blocking(spawn_blocking-orphaned-image-pruner)
fn normalize_referenced_image_paths(
    referenced: &HashSet<PathBuf>,
    raw_images_dir: &Path,
    canonical_images_dir: &Path,
    raw_import_dir: &Path,
    canonical_import_dir: &Path,
) -> HashSet<PathBuf> {
    let mut normalized = HashSet::with_capacity(referenced.len().saturating_mul(2));
    for ref_path in referenced {
        normalized.insert(ref_path.clone());
        if canonical_images_dir != raw_images_dir
            && let Ok(relative) = ref_path.strip_prefix(raw_images_dir)
        {
            normalized.insert(canonical_images_dir.join(relative));
            continue;
        }
        if canonical_import_dir != raw_import_dir
            && let Ok(relative) = ref_path.strip_prefix(raw_import_dir)
        {
            normalized.insert(canonical_import_dir.join(relative));
            continue;
        }
        if !ref_path.starts_with(canonical_images_dir)
            && !ref_path.starts_with(canonical_import_dir)
            && let Ok(canonical_ref) = std::fs::canonicalize(ref_path)
        {
            normalized.insert(canonical_ref);
        }
    }
    normalized
}

// runtime-guard: allow-blocking(spawn_blocking-orphaned-image-pruner)
pub fn prune_orphaned_image_cache(
    cache_dir: &Path,
    referenced: &HashSet<PathBuf>,
    grace: Duration,
) -> std::io::Result<(usize, u64)> {
    let Some(cutoff) = SystemTime::now().checked_sub(grace) else {
        return Ok((0, 0));
    };
    let Some(root) = managed_cache_root(cache_dir, &["images", "emby-import-images"])? else {
        return Ok((0, 0));
    };
    let raw_images_dir = cache_dir.join("images");
    let raw_import_dir = cache_dir.join("emby-import-images");
    let images_dir = root.join("images");
    let import_dir = root.join("emby-import-images");
    let rendered_dir = images_dir.join("rendered");
    let normalized_referenced = normalize_referenced_image_paths(
        referenced,
        &raw_images_dir,
        &images_dir,
        &raw_import_dir,
        &import_dir,
    );

    let mut pending = vec![images_dir, import_dir];
    let mut removed = 0;
    let mut bytes = 0_u64;
    let mut prune = |path: &Path| -> std::io::Result<()> {
        if normalized_referenced.contains(path)
            || path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with('.') && name.ends_with(".tmp"))
        {
            return Ok(());
        }
        if let Some(size) = emby_metadata::images::prune_unreferenced_image(path, cutoff)? {
            removed += 1;
            bytes = bytes.saturating_add(size);
        }
        Ok(())
    };
    while let Some(directory) = pending.pop() {
        let dir_meta = match std::fs::symlink_metadata(&directory) {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if dir_meta.is_file() {
            prune(&directory)?;
            continue;
        }
        if !dir_meta.is_dir() {
            continue;
        }
        let entries = match std::fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            let path = entry.path();
            let file_type = match entry.file_type() {
                Ok(ft) => ft,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            if file_type.is_dir() {
                if path != rendered_dir {
                    pending.push(path);
                }
                continue;
            }
            if file_type.is_file() {
                prune(&path)?;
            }
        }
    }
    Ok((removed, bytes))
}

#[cfg(any(test, feature = "test-support"))]
pub fn cache_test_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("linlang-{name}-{}", uuid::Uuid::new_v4()))
}

// runtime-guard: allow-blocking(spawn_blocking-log-pruner)
pub fn prune_rolled_logs(log_dir: &Path, retention_days: i64) -> std::io::Result<usize> {
    if !(1..=MAX_LOG_RETENTION_DAYS).contains(&retention_days) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "Log retention days out of range",
        ));
    }
    let retention_days = retention_days as u64;
    let Some(cutoff) = SystemTime::now().checked_sub(Duration::from_secs(retention_days * 86_400))
    else {
        return Ok(0);
    };
    prune_log_entries(std::fs::read_dir(log_dir)?, cutoff)
}

// runtime-guard: allow-blocking(spawn_blocking-log-pruner)
fn prune_log_entries(
    entries: impl IntoIterator<Item = io::Result<std::fs::DirEntry>>,
    cutoff: SystemTime,
) -> io::Result<usize> {
    let mut removed = 0;
    for entry in entries {
        let result = (|| -> io::Result<bool> {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if (name != "linlangserver.log" && !name.starts_with("linlangserver.log."))
                || !entry.file_type()?.is_file()
                || entry.metadata()?.modified()? >= cutoff
            {
                return Ok(false);
            }
            std::fs::remove_file(entry.path())?;
            Ok(true)
        })();
        match result {
            Ok(true) => removed += 1,
            Ok(false) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(removed)
}

/// 每批按会话去重，满批或 30 秒时更新活动时间。
pub fn start_activity_updater(
    rx: mpsc::Receiver<String>,
    pool: emby_db::PgPool,
    shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    info!("Activity updater started (flush interval: 30s)");
    tokio::spawn(run_activity_updater(rx, shutdown_rx, move |ids| {
        let pool = pool.clone();
        async move { emby_db::repo::sessions::touch_batch(&pool, &ids).await }
    }))
}

async fn run_activity_updater<Fut: Future<Output = emby_db::DbResult<()>>>(
    mut rx: mpsc::Receiver<String>,
    mut shutdown_rx: watch::Receiver<bool>,
    mut touch: impl FnMut(std::sync::Arc<[String]>) -> Fut,
) {
    let batch_limit = rx.max_capacity().min(MAX_PENDING_ACTIVITY_UPDATES);
    let mut interval = tokio::time::interval(Duration::from_secs(30));
    let mut pending = HashSet::new();
    loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown_rx), if !rx.is_closed() => {
                rx.close();
                continue;
            }
            _ = interval.tick(), if !pending.is_empty() => {}
            session = rx.recv() => {
                if let Some(id) = session {
                    if pending.is_empty() {
                        interval.reset();
                    }
                    pending.insert(id);
                    if pending.len() < batch_limit {
                        continue;
                    }
                } else if pending.is_empty() {
                    break;
                }
            }
        }
        let batch: std::sync::Arc<[String]> = pending.drain().collect();
        flush_activity_batch(batch, &mut touch, &mut rx, &mut shutdown_rx, &mut interval).await;
    }
}

async fn flush_activity_batch<Fut: Future<Output = emby_db::DbResult<()>>>(
    batch: Arc<[String]>,
    touch: &mut impl FnMut(Arc<[String]>) -> Fut,
    rx: &mut mpsc::Receiver<String>,
    shutdown_rx: &mut watch::Receiver<bool>,
    interval: &mut tokio::time::Interval,
) {
    let count = batch.len();
    let mut result = touch(batch.clone()).await;
    // One retry at the next interval. Leave new events in the bounded
    // channel so neither request traffic nor a full batch drives retry I/O.
    if let Err(error) = &result
        && error.is_retryable_db_error()
        && !rx.is_closed()
    {
        warn!(%error, count, "Transient session activity failure, retrying next interval");
        interval.reset();
        tokio::select! {
            _ = wait_for_shutdown(shutdown_rx) => rx.close(),
            _ = interval.tick() => {}
        }
        result = touch(batch).await;
    }
    match result {
        Ok(()) => debug!(count, "Updated session activity"),
        Err(error) => tracing::error!(%error, count, "Session activity batch failed"),
    }
}

pub fn start_playback_progress_updater(
    rx: mpsc::Receiver<PlaybackProgressUpdate>,
    pool: emby_db::PgPool,
    cache: emby_catalog::MediaReadCache,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        emby_playback::progress::run(&pool, rx, wait_for_shutdown(&mut shutdown_rx), |users| {
            let cache = &cache;
            async move { cache.invalidate_users_media_read_cache(&users).await }
        })
        .await;
    })
}

pub(crate) fn broadcast_library_changed(
    state: &IndexingService,
    added: &[String],
    removed: &[String],
    updated: &[String],
    folders: &[String],
) {
    crate::runtime::broadcast_library_changed(
        &state.ws_broadcast_tx,
        added,
        removed,
        updated,
        folders,
    );
}

#[derive(Clone, Copy)]
pub struct DeletedMediaEvent {
    pub(crate) library_id: i64,
    pub(crate) item_id: i64,
    pub(crate) season_id: Option<i64>,
    pub(crate) series_id: Option<i64>,
}

#[derive(Default)]
pub(crate) struct PendingLibraryRemovals {
    pub(crate) item_ids: Vec<i64>,
    pub(crate) change_count: usize,
    pub(crate) candidate_seasons: std::collections::HashSet<i64>,
    pub(crate) candidate_series: std::collections::HashSet<i64>,
}

pub(crate) fn record_deleted_media_event(
    pending: &mut std::collections::HashMap<i64, PendingLibraryRemovals>,
    event: DeletedMediaEvent,
) {
    let library = pending.entry(event.library_id).or_default();
    library.change_count += 1;
    if library.item_ids.len() < MAX_LIBRARY_CHANGED_ITEM_IDS {
        library.item_ids.push(event.item_id);
    }
    if let Some(season_id) = event.season_id {
        library.candidate_seasons.insert(season_id);
    }
    if let Some(series_id) = event.series_id {
        library.candidate_series.insert(series_id);
    }
}

fn deleted_media_batch_at_capacity(
    pending: &std::collections::HashMap<i64, PendingLibraryRemovals>,
    pending_events: usize,
    max_batch_events: usize,
    max_candidate_containers: usize,
) -> bool {
    if pending_events >= max_batch_events {
        return true;
    }
    let total_candidates: usize = pending
        .values()
        .map(|batch| batch.candidate_seasons.len() + batch.candidate_series.len())
        .sum();
    total_candidates >= max_candidate_containers
}

async fn run_deleted_media_refresher<F, Fut>(
    mut rx: mpsc::Receiver<DeletedMediaEvent>,
    quiet_window: Duration,
    max_wait: Duration,
    max_batch_events: usize,
    max_candidate_containers: usize,
    mut flush: F,
) where
    F: FnMut(std::collections::HashMap<i64, PendingLibraryRemovals>) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let mut pending = std::collections::HashMap::new();
    let mut pending_events = 0usize;
    let mut first_pending_at: Option<tokio::time::Instant> = None;

    loop {
        let event = if pending.is_empty() {
            rx.recv().await
        } else {
            let now = tokio::time::Instant::now();
            let max_deadline = first_pending_at.unwrap_or(now) + max_wait;
            let deadline = (now + quiet_window).min(max_deadline);
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(event) => event,
                Err(_) => {
                    flush(std::mem::take(&mut pending)).await;
                    pending_events = 0;
                    first_pending_at = None;
                    continue;
                }
            }
        };
        let Some(event) = event else { break };
        let now = tokio::time::Instant::now();
        if first_pending_at.is_none() {
            first_pending_at = Some(now);
        }
        record_deleted_media_event(&mut pending, event);
        pending_events += 1;

        let max_deadline = first_pending_at.unwrap_or(now) + max_wait;
        if now >= max_deadline
            || deleted_media_batch_at_capacity(
                &pending,
                pending_events,
                max_batch_events,
                max_candidate_containers,
            )
        {
            flush(std::mem::take(&mut pending)).await;
            pending_events = 0;
            first_pending_at = None;
        }
    }
    if !pending.is_empty() {
        flush(pending).await;
    }
}

/// Coalesce watcher removals so a directory deletion invalidates shared
/// read caches and notifies clients once per batch, while enforcing bounded
/// batch sizes, bounded Season/Series candidate sets, and a maximum wait cap.
// The event processor is the only sender. Drain through channel closure so
// an in-flight rename or deletion can still publish its final result.
pub(crate) fn start_deleted_media_refresher(
    rx: mpsc::Receiver<DeletedMediaEvent>,
    state: IndexingService,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let state_ref = &state;
        run_deleted_media_refresher(
            rx,
            DELETED_MEDIA_REFRESH_INTERVAL,
            DELETED_MEDIA_MAX_WAIT,
            DELETED_MEDIA_MAX_BATCH_EVENTS,
            DELETED_MEDIA_MAX_CANDIDATE_CONTAINERS,
            |mut batches| async move {
                flush_deleted_media_events(state_ref, &mut batches).await;
            },
        )
        .await;
    })
}

struct TvOrphanPruneLease {
    _scan_guard: tokio::sync::OwnedMutexGuard<()>,
    consumed_deferred_flag: bool,
}

/// Acquire `library_scan_lock` for realtime TV orphan pruning when the library
/// is idle or only briefly held by a transient realtime mutation. If an active
/// full or incremental scan is running (or starts while waiting), defer pruning
/// to the scan's completion pass via `mark_tv_orphan_prune_needed`.
async fn acquire_tv_orphan_prune_lock(
    indexing: &crate::runtime::IndexingState,
    library_id: i64,
) -> Option<TvOrphanPruneLease> {
    let scan_lock = indexing.library_scan_lock(library_id);
    loop {
        if indexing.is_library_scan_active(library_id) {
            indexing.mark_tv_orphan_prune_needed(library_id);
            if indexing.is_library_scan_active(library_id) {
                return None;
            }
            continue;
        }
        let scan_started = indexing.library_scan_started_notify.notified();
        tokio::pin!(scan_started);
        scan_started.as_mut().enable();
        if indexing.is_library_scan_active(library_id) {
            continue;
        }
        let guard = tokio::select! {
            biased;
            guard = scan_lock.clone().lock_owned() => Some(guard),
            _ = &mut scan_started => None,
        };
        if let Some(guard) = guard {
            let consumed_deferred_flag = indexing.take_tv_orphan_prune_needed(library_id);
            return Some(TvOrphanPruneLease {
                _scan_guard: guard,
                consumed_deferred_flag,
            });
        }
    }
}

async fn prune_tv_orphans_for_batch<F, Fut>(
    indexing: &crate::runtime::IndexingState,
    library_id: i64,
    batch: &mut PendingLibraryRemovals,
    prune: F,
) where
    F: FnOnce(Option<Vec<i64>>, Option<Vec<i64>>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Vec<i64>>>,
{
    let Some(lease) = acquire_tv_orphan_prune_lock(indexing, library_id).await else {
        return;
    };
    let (seasons_opt, series_opt) = if lease.consumed_deferred_flag {
        (None, None)
    } else {
        let seasons: Vec<i64> = batch.candidate_seasons.iter().copied().collect();
        let series: Vec<i64> = batch.candidate_series.iter().copied().collect();
        (
            (!seasons.is_empty()).then_some(seasons),
            (!series.is_empty()).then_some(series),
        )
    };
    match prune(seasons_opt, series_opt).await {
        Ok(orphaned_ids) if !orphaned_ids.is_empty() => {
            let remaining = MAX_LIBRARY_CHANGED_ITEM_IDS.saturating_sub(batch.item_ids.len());
            batch
                .item_ids
                .extend(orphaned_ids.iter().take(remaining).copied());
            batch.change_count += orphaned_ids.len();
        }
        Ok(_) => {}
        Err(error) => {
            indexing.mark_tv_orphan_prune_needed(library_id);
            warn!(%library_id, %error, "Cannot prune orphaned TV hierarchy after realtime media deletion");
        }
    }
}

pub(crate) async fn flush_deleted_media_events(
    state: &IndexingService,
    pending: &mut std::collections::HashMap<i64, PendingLibraryRemovals>,
) {
    if pending.is_empty() {
        return;
    }
    let batches = std::mem::take(pending);
    let mut completed = Vec::with_capacity(batches.len());
    for (library_id, mut batch) in batches {
        let library = match emby_db::repo::libraries::get_by_id(&state.db, library_id).await {
            Ok(library) => library,
            Err(error) => {
                warn!(%library_id, %error, "Cannot resolve deleted media library metadata");
                None
            }
        };
        if library.as_ref().is_some_and(|lib| lib.r#type == "tvshows") {
            prune_tv_orphans_for_batch(
                &state.indexing,
                library_id,
                &mut batch,
                |seasons, series| async move {
                    crate::indexing::remove_orphaned_tv_hierarchy(
                        state,
                        library_id,
                        seasons.as_deref(),
                        series.as_deref(),
                    )
                    .await
                },
            )
            .await;
        }
        let folder_ids = library
            .map(|lib| vec![lib.id.to_string()])
            .unwrap_or_default();
        completed.push((library_id, batch, folder_ids));
    }
    if completed.is_empty() {
        return;
    }
    state.media_cache.invalidate_media_read_cache().await;
    for (library_id, batch, folder_ids) in completed {
        info!(
            %library_id,
            removed = batch.change_count,
            "Processed watcher-driven media deletions"
        );
        let removed = library_changed_item_ids(&batch.item_ids, batch.change_count);
        broadcast_library_changed(state, &[], &removed, &[], &folder_ids);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_backfill_and_rebuild_share_exclusive_ownership() {
        let running = Arc::new(AtomicBool::new(false));
        let Some(owner) = SearchRebuildGuard::claim(running.clone()) else {
            panic!("initial claim rejected");
        };
        assert!(SearchRebuildGuard::claim(running.clone()).is_none());
        drop(owner);
        assert!(SearchRebuildGuard::claim(running.clone()).is_some());
        assert!(!running.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn partial_search_writes_invalidate_before_releasing_rebuild_ownership()
    -> anyhow::Result<()> {
        let cache = emby_catalog::MediaReadCache::new();
        let running = Arc::new(AtomicBool::new(false));
        for (written, outcome, invalidates) in [
            (0, Ok(BackfillStatus::Cancelled), false),
            (1, Ok(BackfillStatus::Cancelled), true),
            (1, Err(emby_db::DbError::test_sqlstate("23514")), true),
            (0, Err(emby_db::DbError::test_sqlstate("08006")), true),
        ] {
            let guard = SearchRebuildGuard::claim(running.clone())
                .ok_or_else(|| anyhow::anyhow!("rebuild flag still held"))?;
            let before = cache.media_read_cache_epoch();
            let stats = SearchIndexBackfillStats {
                people_updated: written,
                ..Default::default()
            };
            guard.finish(&cache, false, stats, outcome).await;
            assert_eq!(cache.media_read_cache_epoch() != before, invalidates);
            assert!(!running.load(Ordering::Acquire));
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn session_activity_retries_only_transient_batches_once_and_drains_on_shutdown() {
        let (tx, rx) = mpsc::channel(2);
        let (shutdown, stopped) = watch::channel(false);
        let (record, mut batches) = mpsc::unbounded_channel();
        let mut failures = ["23505", "40001", "40001"].into_iter();
        let mut worker = std::pin::pin!(run_activity_updater(rx, stopped, |ids| {
            let mut batch = ids.to_vec();
            batch.sort();
            record.send(batch).unwrap();
            std::future::ready(match failures.next() {
                Some(code) => Err(emby_db::DbError::test_sqlstate(code)),
                None => Ok(()),
            })
        }));

        for pair in [["a", "b"], ["c", "d"], ["e", "e"]] {
            for id in pair {
                tx.try_send(id.into()).unwrap();
            }
            assert!(futures_util::poll!(&mut worker).is_pending());
        }
        assert_eq!(batches.try_recv().unwrap(), ["a", "b"]);
        assert_eq!(batches.try_recv().unwrap(), ["c", "d"]);
        assert!(batches.try_recv().is_err());
        assert_eq!(tx.capacity(), 0);
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(futures_util::poll!(&mut worker).is_pending());
        assert_eq!(batches.try_recv().unwrap(), ["c", "d"]);
        assert!(batches.try_recv().is_err());
        assert_eq!(tx.capacity(), 2);
        shutdown.send(true).unwrap();
        worker.await;
        assert_eq!(batches.try_recv().unwrap(), ["e"]);
        assert!(batches.try_recv().is_err());
    }

    #[cfg(unix)]
    #[test]
    fn orphan_pruner_rejects_links_to_unmanaged_directories_before_deleting_files() {
        for child in ["images", "emby-import-images"] {
            let cache = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            let unrelated = outside.path().join("important.txt");
            std::fs::write(&unrelated, b"keep").unwrap();
            set_file_mtime(&unrelated, SystemTime::UNIX_EPOCH);
            std::os::unix::fs::symlink(outside.path(), cache.path().join(child)).unwrap();
            let result = prune_orphaned_image_cache(cache.path(), &HashSet::new(), Duration::ZERO);
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
            assert_eq!(std::fs::read(unrelated).unwrap(), b"keep");
        }
    }

    #[tokio::test]
    async fn rendered_image_cache_worker_defers_boot_pass_and_exits_on_shutdown() {
        let dir = cache_test_path("deferred-rendered");
        let rendered_dir = dir.join("images").join("rendered");
        std::fs::create_dir_all(&rendered_dir).unwrap();
        let file = rendered_dir.join("stale.jpg");
        std::fs::write(&file, b"img").unwrap();

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = start_rendered_image_cache_retention_worker(
            dir.clone(),
            Arc::new(RenderedDiskCacheBudget::new(
                DEFAULT_RENDERED_IMAGE_DISK_CACHE_BYTES,
            )),
            shutdown_rx,
        );

        // Give the spawned task a moment to enter its initial deferred wait.
        tokio::task::yield_now().await;
        assert!(file.exists());

        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("worker should exit promptly on shutdown")
            .unwrap();
        assert!(file.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn wait_for_shutdown_resolves_when_signalled_or_already_true() {
        let (tx, mut rx) = watch::channel(true);
        tokio::time::timeout(Duration::from_millis(100), wait_for_shutdown(&mut rx))
            .await
            .expect("already-true shutdown should resolve immediately");
        drop(tx);

        let (tx, mut rx) = watch::channel(false);
        let waiter = tokio::spawn(async move {
            wait_for_shutdown(&mut rx).await;
        });
        tx.send(false).unwrap();
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("signalled shutdown should resolve")
            .unwrap();
    }

    pub(super) fn set_file_mtime(path: &Path, time: SystemTime) {
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(time)
            .unwrap();
    }

    fn set_tree_mtime(dir: &Path, time: SystemTime) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                set_tree_mtime(&path, time);
            } else {
                set_file_mtime(&path, time);
            }
        }
        std::fs::File::open(dir)
            .unwrap()
            .set_modified(time)
            .unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn both_pruners_reject_linked_version_roots_before_deleting_any_files() {
        for child in VERSION_CACHE_ROOTS {
            let cache = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            let version = outside.path().join("42");
            std::fs::create_dir(&version).unwrap();
            let file = version.join("keep.srt");
            std::fs::write(&file, b"outside").unwrap();
            set_tree_mtime(&version, SystemTime::UNIX_EPOCH);
            std::os::unix::fs::symlink(outside.path(), cache.path().join(child)).unwrap();

            let sibling = if child == "subtitles" {
                "attachments"
            } else {
                "subtitles"
            };
            let managed = cache.path().join(sibling).join("7");
            std::fs::create_dir_all(&managed).unwrap();
            let old = managed.join("old");
            std::fs::write(&old, b"inside").unwrap();
            set_tree_mtime(&managed, SystemTime::UNIX_EPOCH);
            for result in [
                prune_non_image_ttl_cache(cache.path(), 1),
                prune_orphaned_version_caches(cache.path(), &HashSet::new(), Duration::ZERO),
            ] {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
                assert_eq!(std::fs::read(&file).unwrap(), b"outside");
                assert_eq!(std::fs::read(&old).unwrap(), b"inside");
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn linked_operator_root_is_allowed_but_nested_cache_links_are_rejected() -> io::Result<()> {
        use std::os::unix::fs::symlink;
        let base = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        let cache = base.path().join("configured");
        let real = base.path().join("real");
        std::fs::create_dir_all(real.join("subtitles/42"))?;
        symlink(&real, &cache)?;
        let file = outside.path().join("keep");
        std::fs::write(&file, b"important")?;
        set_file_mtime(&file, SystemTime::UNIX_EPOCH);
        let nested = real.join("subtitles/42/link");
        symlink(outside.path(), &nested)?;
        for result in [
            prune_non_image_ttl_cache(&cache, 1),
            prune_orphaned_version_caches(&cache, &HashSet::new(), Duration::ZERO),
        ] {
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
        }
        assert_eq!(std::fs::read(file)?, b"important");
        std::fs::remove_file(nested)?;
        let old = real.join("subtitles/42/old");
        std::fs::write(&old, b"old")?;
        set_file_mtime(&old, SystemTime::UNIX_EPOCH);
        assert_eq!(prune_non_image_ttl_cache(&cache, 1)?, (1, 3));
        Ok(())
    }

    #[test]
    fn prune_non_image_ttl_cache_deletes_expired_and_prunes_empty_subdirs() {
        let cache_dir = cache_test_path("non-image-ttl");
        let subtitles = cache_dir.join("subtitles");
        let attachments = cache_dir.join("attachments");
        let chapters = cache_dir.join("chapters");
        let old_time = SystemTime::now() - Duration::from_secs(40 * 86_400);

        let mixed_dir = subtitles.join("10");
        let emptied_sub_dir = subtitles.join("11");
        let tmp_dir = subtitles.join("12");
        let nested_att_dir = attachments.join("20").join("nested");
        let chapter_dir = chapters.join("30");

        for dir in [
            &mixed_dir,
            &emptied_sub_dir,
            &tmp_dir,
            &nested_att_dir,
            &chapter_dir,
        ] {
            std::fs::create_dir_all(dir).unwrap();
        }

        let expired_mixed = mixed_dir.join("expired.vtt");
        let fresh_mixed = mixed_dir.join("fresh.vtt");
        let expired_emptied = emptied_sub_dir.join("expired.srt");
        let expired_tmp = tmp_dir.join(".embedded-1-inflight.tmp");
        let expired_attachment = nested_att_dir.join("3_font.ttf");
        let unrelated_chapter = chapter_dir.join("chapter_0000.jpg");

        std::fs::write(&expired_mixed, b"1234").unwrap();
        std::fs::write(&fresh_mixed, b"fresh").unwrap();
        std::fs::write(&expired_emptied, b"12345").unwrap();
        std::fs::write(&expired_tmp, b"tmp-data").unwrap();
        std::fs::write(&expired_attachment, b"123456").unwrap();
        std::fs::write(&unrelated_chapter, b"chapter").unwrap();

        for path in [
            &expired_mixed,
            &expired_emptied,
            &expired_tmp,
            &expired_attachment,
            &unrelated_chapter,
        ] {
            set_file_mtime(path, old_time);
        }

        let (removed_files, reclaimed_bytes) =
            prune_non_image_ttl_cache(&cache_dir, NON_IMAGE_CACHE_RETENTION_DAYS).unwrap();

        assert_eq!(removed_files, 3);
        assert_eq!(reclaimed_bytes, 4 + 5 + 6);
        assert!(!expired_mixed.exists());
        assert!(fresh_mixed.exists());
        assert!(!emptied_sub_dir.exists());
        assert!(expired_tmp.exists());
        assert!(tmp_dir.exists());
        assert!(!attachments.join("20").exists());
        assert!(subtitles.exists());
        assert!(attachments.exists());
        assert!(unrelated_chapter.exists());

        std::fs::remove_dir_all(&cache_dir).unwrap();
    }

    #[test]
    fn prune_orphaned_version_caches_respects_live_ids_grace_and_numeric_names() {
        let cache_dir = cache_test_path("orphaned-versions");
        let old_time = SystemTime::now() - Duration::from_secs(48 * 3_600);
        let live_ids = HashSet::from([100_i64]);

        // Live version 100 across all 4 roots (old mtime, must be kept).
        let live_paths = [
            cache_dir.join("subtitles/100/sub.vtt"),
            cache_dir.join("attachments/100/font.ttf"),
            cache_dir.join("chapters/100/chapter_0000.jpg"),
            cache_dir.join("bif/100/320/index.bif"),
        ];
        for path in &live_paths {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, b"live").unwrap();
        }
        for root in ["subtitles", "attachments", "chapters", "bif"] {
            set_tree_mtime(&cache_dir.join(root).join("100"), old_time);
        }

        // Old orphaned version 200 across all 4 roots (must be removed).
        let orphan_old_entries = [
            (cache_dir.join("subtitles/200/sub.vtt"), b"1234".as_slice()),
            (
                cache_dir.join("attachments/200/font.ttf"),
                b"12345".as_slice(),
            ),
            (
                cache_dir.join("chapters/200/chapter_0000.jpg"),
                b"123456".as_slice(),
            ),
            (
                cache_dir.join("bif/200/320/index.bif"),
                b"1234567".as_slice(),
            ),
        ];
        for (path, data) in &orphan_old_entries {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, data).unwrap();
        }
        for root in ["subtitles", "attachments", "chapters", "bif"] {
            set_tree_mtime(&cache_dir.join(root).join("200"), old_time);
        }

        // Recent orphaned version 300 within 24h grace (must be kept).
        let recent_orphan = cache_dir.join("subtitles/300/sub.vtt");
        std::fs::create_dir_all(recent_orphan.parent().unwrap()).unwrap();
        std::fs::write(&recent_orphan, b"recent").unwrap();

        // Orphaned version 301 whose directory mtime is old but has a freshly
        // modified child file (must be kept so active writes are never raced).
        let active_write_dir = cache_dir.join("chapters/301");
        let active_write_file = active_write_dir.join("chapter_0001.jpg");
        std::fs::create_dir_all(&active_write_dir).unwrap();
        std::fs::write(&active_write_file, b"writing").unwrap();
        set_tree_mtime(&active_write_dir, old_time);
        set_file_mtime(&active_write_file, SystemTime::now());

        // Non-numeric directory name with old mtime (must be ignored).
        let non_numeric_dir = cache_dir.join("subtitles/notes");
        std::fs::create_dir_all(&non_numeric_dir).unwrap();
        std::fs::write(non_numeric_dir.join("readme.txt"), b"keep").unwrap();
        set_tree_mtime(&non_numeric_dir, old_time);

        let (removed_dirs, reclaimed_bytes) =
            prune_orphaned_version_caches(&cache_dir, &live_ids, ORPHANED_VERSION_CACHE_GRACE)
                .unwrap();

        assert_eq!(removed_dirs, 4);
        assert_eq!(reclaimed_bytes, 4 + 5 + 6 + 7);
        for root in ["subtitles", "attachments", "chapters", "bif"] {
            assert!(cache_dir.join(root).join("100").exists());
            assert!(!cache_dir.join(root).join("200").exists());
        }
        assert!(recent_orphan.exists());
        assert!(active_write_file.exists());
        assert!(non_numeric_dir.exists());

        std::fs::remove_dir_all(&cache_dir).unwrap();
    }

    #[test]
    fn rolled_log_race_skips_missing_entries_but_surfaces_permission_errors() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        for day in 1..=2 {
            let log = std::fs::File::create(dir.path().join(format!("linlangserver.log.{day}")))?;
            log.set_modified(SystemTime::UNIX_EPOCH)?;
        }
        let entries = std::fs::read_dir(dir.path())?.collect::<io::Result<Vec<_>>>()?;
        std::fs::remove_file(entries[0].path())?;
        let missing = Err(io::Error::from(io::ErrorKind::NotFound));
        let pass = std::iter::once(missing).chain(entries.into_iter().map(Ok));
        assert_eq!(prune_log_entries(pass, SystemTime::now())?, 1);
        let denied = Err(io::Error::from(io::ErrorKind::PermissionDenied));
        assert!(
            matches!(prune_log_entries([denied],SystemTime::now()),Err(error) if error.kind()==io::ErrorKind::PermissionDenied)
        );
        Ok(())
    }

    #[test]
    fn invalid_log_file_retention_never_truncates_the_requested_window() -> io::Result<()> {
        let dir = cache_test_path("log-retention");
        std::fs::create_dir_all(&dir)?;
        let log = dir.join("linlangserver.log.2000-01-01");
        let file = std::fs::File::create(&log)?;
        file.set_modified(SystemTime::UNIX_EPOCH)?;
        drop(file);
        for days in [-1, 0, MAX_LOG_RETENTION_DAYS + 1, i64::MAX] {
            assert_eq!(
                resolve_log_retention_days(Ok::<_, &str>(Some(days.to_string()))),
                None
            );
            assert_eq!(
                prune_rolled_logs(&dir, days).unwrap_err().kind(),
                std::io::ErrorKind::InvalidInput
            );
            assert!(log.exists());
        }
        assert_eq!(prune_rolled_logs(&dir, MAX_LOG_RETENTION_DAYS)?, 1);
        std::fs::remove_dir_all(dir)
    }

    #[test]
    fn resolve_activity_log_retention_days_handles_defaults_zero_and_fail_closed() {
        assert_eq!(
            resolve_activity_log_retention_days(Ok::<Option<String>, &str>(None)),
            Some(365)
        );
        assert_eq!(
            resolve_activity_log_retention_days(Ok::<Option<String>, &str>(Some("0".into()))),
            Some(0)
        );
        assert_eq!(
            resolve_activity_log_retention_days(Ok::<Option<String>, &str>(Some(" 180 ".into()))),
            Some(180)
        );
        for (days, expected) in [
            (
                MAX_ACTIVITY_LOG_RETENTION_DAYS,
                Some(MAX_ACTIVITY_LOG_RETENTION_DAYS),
            ),
            (MAX_ACTIVITY_LOG_RETENTION_DAYS + 1, None),
            (i64::MAX, None),
        ] {
            assert_eq!(
                resolve_activity_log_retention_days(Ok::<_, &str>(Some(days.to_string()))),
                expected
            );
        }
        assert_eq!(
            resolve_activity_log_retention_days(Ok::<Option<String>, &str>(Some("-7".into()))),
            None
        );
        assert_eq!(
            resolve_activity_log_retention_days(Ok::<Option<String>, &str>(Some(
                "not-a-number".into()
            ))),
            None
        );
        assert_eq!(
            resolve_activity_log_retention_days(Ok::<Option<String>, &str>(Some(String::new()))),
            None
        );
        assert_eq!(
            resolve_activity_log_retention_days(Err("database unavailable")),
            None
        );
    }

    #[cfg(unix)]
    #[test]
    fn prune_orphaned_image_cache_preserves_referenced_files_across_symlinked_cache_dir() {
        let base = cache_test_path("symlink-image-prune");
        let real_cache = base.join("real_cache");
        let real_blobs = real_cache.join("images").join("blobs").join("bb");
        std::fs::create_dir_all(&real_blobs).unwrap();

        let linked_cache = base.join("linked_cache");
        std::os::unix::fs::symlink(&real_cache, &linked_cache).unwrap();

        let keep_via_canonical = real_blobs.join("keep_canonical.jpg");
        let keep_via_symlink = linked_cache
            .join("images")
            .join("blobs")
            .join("bb")
            .join("keep_symlink.jpg");
        let orphan = real_blobs.join("orphan.jpg");
        std::fs::write(&keep_via_canonical, b"canon").unwrap();
        std::fs::write(&keep_via_symlink, b"link").unwrap();
        std::fs::write(&orphan, b"delete").unwrap();

        let referenced = HashSet::from([
            std::fs::canonicalize(&keep_via_canonical).unwrap(),
            keep_via_symlink.clone(),
            real_blobs.join("already_vanished.jpg"),
        ]);
        let (removed, reclaimed) =
            prune_orphaned_image_cache(&linked_cache, &referenced, Duration::ZERO).unwrap();

        assert_eq!((removed, reclaimed), (1, 6));
        assert!(keep_via_canonical.exists());
        assert!(keep_via_symlink.exists());
        assert!(!orphan.exists());

        std::fs::remove_dir_all(&base).unwrap();
    }

    #[tokio::test]
    async fn evict_timed_out_sessions_clears_cache_streams_ws_and_capabilities() {
        use crate::{authentication::AuthenticatedUser, runtime::SessionCache};
        use tokio::sync::broadcast::error::TryRecvError;

        let factory = crate::runtime::tests::test_state();
        let sessions = factory.session_cache.clone();
        let updates = Arc::new(crate::sessions::SessionUpdates::default());
        let transcode_manager = Arc::new(emby_media::transcode::TranscodeManager::new(
            "ffmpeg",
            std::env::temp_dir(),
        ));
        let user_id = uuid::Uuid::new_v4();

        for (tok, sid, dev) in [
            ("tok-expired", "sid-expired", "dev-1"),
            ("tok-active", "sid-active", "dev-2"),
        ] {
            sessions
                .cache_session(
                    tok.into(),
                    SessionCache {
                        session_id: sid.into(),
                        user_id,
                        user_name: None,
                        device_id: dev.into(),
                        is_admin: false,
                        is_api_key: false,
                        client_name: None,
                        device_name: None,
                    },
                )
                .await;
            updates.cache_session_capabilities(
                sid,
                Arc::new(serde_json::json!({"SupportsMediaControl": true})),
            );
        }

        let auth_expired = AuthenticatedUser {
            user_id,
            user_name: None,
            device_id: "dev-1".into(),
            token: "tok-expired".into(),
            is_admin: false,
            is_api_key: false,
            client_name: None,
            session_id: "sid-expired".into(),
        };
        let auth_active = AuthenticatedUser {
            device_id: "dev-2".into(),
            token: "tok-active".into(),
            session_id: "sid-active".into(),
            ..auth_expired.clone()
        };
        let mut ws_expired = sessions
            .register_ws_connection("sid-expired".into(), &auth_expired, "dev-1")
            .1;
        let mut ws_active = sessions
            .register_ws_connection("sid-active".into(), &auth_active, "dev-2")
            .1;
        let mut stream_expired = sessions
            .streams
            .reserve(&auth_expired, 0, 1, None)
            .unwrap()
            .unwrap();
        let mut stream_active = sessions
            .streams
            .reserve(&auth_active, 0, 1, None)
            .unwrap()
            .unwrap();
        assert!(stream_expired.deliver());
        assert!(stream_active.deliver());

        evict_timed_out_sessions(
            &sessions,
            &updates,
            &transcode_manager,
            &["sid-expired".to_string()],
        )
        .await;

        assert!(sessions.cached_session("tok-expired").await.is_none());
        assert_eq!(ws_expired.try_recv(), Err(TryRecvError::Closed));
        assert!(!stream_expired.deliver());
        assert!(updates.cached_session_capabilities("sid-expired").is_none());
        assert_eq!(updates.generation(), 1);

        assert!(sessions.cached_session("tok-active").await.is_some());
        assert_eq!(ws_active.try_recv(), Err(TryRecvError::Empty));
        assert!(stream_active.deliver());
        assert!(updates.cached_session_capabilities("sid-active").is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn deleted_media_refresher_enforces_max_wait_max_batch_and_max_containers() {
        // 1. Continuous stream (every 350ms < 500ms quiet window) still flushes at max_wait (1s).
        let (tx, rx) = mpsc::channel(16);
        let (flushed_tx, mut flushed_rx) = mpsc::unbounded_channel();
        let mut worker = std::pin::pin!(run_deleted_media_refresher(
            rx,
            Duration::from_millis(500),
            Duration::from_secs(1),
            10,
            10,
            |batches| {
                flushed_tx.send(batches).unwrap();
                std::future::ready(())
            },
        ));

        for id in 1..=4 {
            tx.try_send(DeletedMediaEvent {
                library_id: 1,
                item_id: id,
                season_id: Some(100),
                series_id: Some(200),
            })
            .unwrap();
            assert!(futures_util::poll!(&mut worker).is_pending());
            if id < 4 {
                tokio::time::advance(Duration::from_millis(350)).await;
                assert!(futures_util::poll!(&mut worker).is_pending());
            }
        }
        let first_flush = flushed_rx
            .try_recv()
            .expect("continuous deletion stream must flush at max_wait without starvation");
        assert_eq!(first_flush[&1].change_count, 3);

        // 2. Reaching max_batch_events flushes immediately without waiting for quiet window.
        let (tx, rx) = mpsc::channel(16);
        let (flushed_tx, mut flushed_rx) = mpsc::unbounded_channel();
        let mut worker = std::pin::pin!(run_deleted_media_refresher(
            rx,
            Duration::from_secs(10),
            Duration::from_secs(60),
            3,
            100,
            |batches| {
                flushed_tx.send(batches).unwrap();
                std::future::ready(())
            },
        ));
        for id in 1..=3 {
            tx.try_send(DeletedMediaEvent {
                library_id: 7,
                item_id: id,
                season_id: Some(10),
                series_id: Some(20),
            })
            .unwrap();
        }
        assert!(futures_util::poll!(&mut worker).is_pending());
        let batch = flushed_rx
            .try_recv()
            .expect("batch reaching max_batch_events must flush immediately");
        assert_eq!(batch[&7].change_count, 3);

        // 3. Reaching max_candidate_containers flushes immediately to bound Season/Series sets.
        for (item_id, season_id, series_id) in [(10, 1, 100), (11, 2, 200)] {
            tx.try_send(DeletedMediaEvent {
                library_id: 7,
                item_id,
                season_id: Some(season_id),
                series_id: Some(series_id),
            })
            .unwrap();
        }
        drop(tx);
        worker.await;
        let final_batch = flushed_rx.try_recv().unwrap();
        assert_eq!(final_batch[&7].change_count, 2);

        let (tx, rx) = mpsc::channel(16);
        let (flushed_tx, mut flushed_rx) = mpsc::unbounded_channel();
        let mut worker = std::pin::pin!(run_deleted_media_refresher(
            rx,
            Duration::from_secs(10),
            Duration::from_secs(60),
            100,
            4,
            |batches| {
                flushed_tx.send(batches).unwrap();
                std::future::ready(())
            },
        ));
        for (item_id, season_id, series_id) in [(1, 10, 100), (2, 11, 101)] {
            tx.try_send(DeletedMediaEvent {
                library_id: 9,
                item_id,
                season_id: Some(season_id),
                series_id: Some(series_id),
            })
            .unwrap();
        }
        assert!(futures_util::poll!(&mut worker).is_pending());
        let container_batch = flushed_rx
            .try_recv()
            .expect("batch reaching max_candidate_containers must flush immediately");
        assert_eq!(container_batch[&9].candidate_seasons.len(), 2);
        assert_eq!(container_batch[&9].candidate_series.len(), 2);
    }

    #[tokio::test]
    async fn tv_orphan_prune_waits_for_short_mutation_lock_but_defers_for_active_scan() {
        let state = crate::runtime::tests::test_state();
        let indexing = &state.indexing;
        let library_id = 55_i64;
        let lock = indexing.library_scan_lock(library_id);

        // 1. Transient short mutation lock (NOT an active scan): pruner waits and acquires
        //    the lock as soon as the mutation finishes without stranding a deferred flag.
        let mutation_guard = lock.lock().await;
        let mut prune = std::pin::pin!(acquire_tv_orphan_prune_lock(indexing, library_id));
        assert!(futures_util::poll!(&mut prune).is_pending());
        assert!(!indexing.take_tv_orphan_prune_needed(library_id));
        drop(mutation_guard);
        let acquired = prune.await;
        assert!(acquired.is_some());
        drop(acquired);

        // 2. Active full/incremental scan holding scan_lock: pruner immediately defers
        //    and sets the pending TV orphan prune flag for the scan to drain.
        let scan_guard = lock.lock().await;
        let active_scan = indexing.begin_library_scan(library_id);
        let acquired = acquire_tv_orphan_prune_lock(indexing, library_id).await;
        assert!(acquired.is_none());
        assert!(indexing.take_tv_orphan_prune_needed(library_id));
        drop(active_scan);
        drop(scan_guard);

        // 3. If an active scan starts while pruner is waiting on a transient mutation lock,
        //    the pruner wakes immediately, records the deferred flag, and returns None.
        let mutation_guard = lock.lock().await;
        let mut prune = std::pin::pin!(acquire_tv_orphan_prune_lock(indexing, library_id));
        assert!(futures_util::poll!(&mut prune).is_pending());
        let active_scan = indexing.begin_library_scan(library_id);
        assert!(prune.await.is_none());
        assert!(indexing.take_tv_orphan_prune_needed(library_id));
        drop(active_scan);
        drop(mutation_guard);
    }

    #[tokio::test]
    async fn deferred_tv_orphan_prune_widens_to_whole_library_and_restores_flag_on_db_error() {
        let state = crate::runtime::tests::test_state();
        let indexing = &state.indexing;
        let library_id = 88_i64;

        // 1. Without a deferred flag, pruning stays scoped to the batch's candidate containers.
        let mut scoped_batch = PendingLibraryRemovals::default();
        scoped_batch.candidate_seasons.insert(21);
        scoped_batch.candidate_series.insert(201);
        let mut seen_scope = None;
        prune_tv_orphans_for_batch(
            indexing,
            library_id,
            &mut scoped_batch,
            |seasons, series| {
                seen_scope = Some((seasons, series));
                async { Ok(vec![900]) }
            },
        )
        .await;
        assert_eq!(seen_scope, Some((Some(vec![21]), Some(vec![201]))));
        assert_eq!(scoped_batch.item_ids, vec![900]);
        assert_eq!(scoped_batch.change_count, 1);
        assert!(!indexing.take_tv_orphan_prune_needed(library_id));

        // 2. When an earlier active scan deferred Series A's prune, a later unrelated Series B
        //    delete batch consumes the flag and MUST widen to whole-library `(None, None)`.
        indexing.mark_tv_orphan_prune_needed(library_id);
        let mut series_b_batch = PendingLibraryRemovals::default();
        series_b_batch.candidate_seasons.insert(31);
        series_b_batch.candidate_series.insert(301);
        let mut widened_scope = None;
        prune_tv_orphans_for_batch(
            indexing,
            library_id,
            &mut series_b_batch,
            |seasons, series| {
                widened_scope = Some((seasons, series));
                async { Ok(vec![101, 102]) }
            },
        )
        .await;
        assert_eq!(
            widened_scope,
            Some((None, None)),
            "consumed deferred flag must widen prune to whole library"
        );
        assert_eq!(series_b_batch.item_ids, vec![101, 102]);
        assert_eq!(series_b_batch.change_count, 2);
        assert!(
            !indexing.take_tv_orphan_prune_needed(library_id),
            "successful whole-library prune must keep deferred flag cleared"
        );

        // 3. If the whole-library prune DB call fails, the deferred flag MUST be restored.
        indexing.mark_tv_orphan_prune_needed(library_id);
        let mut failing_batch = PendingLibraryRemovals::default();
        failing_batch.candidate_seasons.insert(41);
        failing_batch.candidate_series.insert(401);
        let mut failed_scope = None;
        prune_tv_orphans_for_batch(
            indexing,
            library_id,
            &mut failing_batch,
            |seasons, series| {
                failed_scope = Some((seasons, series));
                async { Err(anyhow::anyhow!("transient db error")) }
            },
        )
        .await;
        assert_eq!(failed_scope, Some((None, None)));
        assert!(
            indexing.take_tv_orphan_prune_needed(library_id),
            "failed DB prune must re-mark deferred TV orphan prune flag"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn session_maintenance_sleeps_full_15m_when_idle_and_resumes_60s_on_playback_or_transcode()
     {
        use std::sync::atomic::AtomicUsize;

        let is_active = Arc::new(AtomicBool::new(false));
        let playback_started = Arc::new(tokio::sync::Notify::new());
        let transcode_started = Arc::new(tokio::sync::Notify::new());
        let stale_runs = Arc::new(AtomicUsize::new(0));
        let full_runs = Arc::new(AtomicUsize::new(0));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let active_flag = Arc::clone(&is_active);
        let stale_counter = Arc::clone(&stale_runs);
        let full_counter = Arc::clone(&full_runs);
        let mut loop_fut = std::pin::pin!(run_session_maintenance_loop(
            move || active_flag.load(Ordering::Acquire),
            (
                Arc::clone(&playback_started),
                Arc::clone(&transcode_started)
            ),
            shutdown_rx,
            move || {
                stale_counter.fetch_add(1, Ordering::SeqCst);
                async { Ok(0) }
            },
            move || {
                full_counter.fetch_add(1, Ordering::SeqCst);
                async {}
            },
        ));

        // Boot pass at t=0 runs both stale cleanup and full maintenance once, then enters 15m idle sleep.
        assert!(futures_util::poll!(&mut loop_fut).is_pending());
        assert_eq!(stale_runs.load(Ordering::SeqCst), 1);
        assert_eq!(full_runs.load(Ordering::SeqCst), 1);

        // Across 14 consecutive 60s steps while idle, ZERO intermediate passes execute!
        for _ in 0..14 {
            tokio::time::advance(Duration::from_secs(60)).await;
            assert!(futures_util::poll!(&mut loop_fut).is_pending());
            assert_eq!(stale_runs.load(Ordering::SeqCst), 1);
            assert_eq!(full_runs.load(Ordering::SeqCst), 1);
        }

        // At t=15m, full maintenance and stale sweep run exactly once.
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(futures_util::poll!(&mut loop_fut).is_pending());
        assert_eq!(stale_runs.load(Ordering::SeqCst), 2);
        assert_eq!(full_runs.load(Ordering::SeqCst), 2);

        // Waking via playback_started at t=17m enters 60s cadence, runs active ticks, plus one post-drain tick.
        tokio::time::advance(Duration::from_secs(2 * 60)).await;
        assert!(futures_util::poll!(&mut loop_fut).is_pending());
        is_active.store(true, Ordering::Release);
        playback_started.notify_waiters();
        assert!(futures_util::poll!(&mut loop_fut).is_pending());
        assert_eq!(
            stale_runs.load(Ordering::SeqCst),
            2,
            "start wakeup arms 60s timer without immediate 0ms DB hit"
        );

        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(futures_util::poll!(&mut loop_fut).is_pending());
        assert_eq!(stale_runs.load(Ordering::SeqCst), 3);

        // Playback ends; one final post-drain 60s check runs, then 0 wakeups until t=30m.
        is_active.store(false, Ordering::Release);
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(futures_util::poll!(&mut loop_fut).is_pending());
        assert_eq!(stale_runs.load(Ordering::SeqCst), 4);

        for _ in 0..5 {
            tokio::time::advance(Duration::from_secs(60)).await;
            assert!(futures_util::poll!(&mut loop_fut).is_pending());
            assert_eq!(stale_runs.load(Ordering::SeqCst), 4);
        }

        // Transcode start notification also wakes from idle into 60s cadence.
        transcode_started.notify_waiters();
        assert!(futures_util::poll!(&mut loop_fut).is_pending());
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(futures_util::poll!(&mut loop_fut).is_pending());
        assert_eq!(stale_runs.load(Ordering::SeqCst), 5);

        shutdown_tx.send(true).unwrap();
        loop_fut.await;
    }
}
