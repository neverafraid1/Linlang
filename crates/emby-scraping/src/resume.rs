//! Replay interrupted scans and deferred scrapes, one bounded page at a time.

use std::collections::{BTreeMap, HashMap};
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use crate::execution::{QueuedResumeOutcome, ScrapeError, ScrapeService};
use crate::scraper::{ScrapeOutcome, ScrapeRequest, ScrapeSources};
use crate::settings::ScrapeSettings;
use emby_core::concurrency::{KeyedAsyncLocks, wait_for_shutdown};
use emby_db::models::{LibraryRow, ScrapeQueueItem};
use emby_db::repo::{libraries, scrape_tracking};
use emby_metadata::provider::ProviderBundle;
use serde_json::Value;
use tokio::sync::watch;
use tracing::warn;

type ScrapeResult<T> = Result<T, ScrapeError>;

// Separate from discovery locks: live scans own their queue during enrichment,
// while replay yields between items so it cannot block a scan for a whole page.
pub static LIBRARY_SCRAPES: LazyLock<KeyedAsyncLocks<i64>> =
    LazyLock::new(KeyedAsyncLocks::default);

pub fn scan_providers(
    rt: &ScrapeSettings,
    opts: &Value,
    cancel: watch::Receiver<bool>,
) -> ScrapeResult<(String, ProviderBundle)> {
    crate::scraper::validate_options(opts)?;
    let language = opts
        .get("PreferredMetadataLanguage")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or(rt.preferred_metadata_language.as_deref())
        .unwrap_or("zh-CN");
    let country = opts
        .get("MetadataCountryCode")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_uppercase)
        .unwrap_or_else(|| rt.country.clone());
    let providers = rt
        .provider_bundle(language, &country)?
        .with_cancellation(cancel);
    Ok((language.to_owned(), providers))
}

fn compute_scrape_resume_wait(
    delay_secs: f64,
    due_floor: Duration,
    max_sleep: Duration,
) -> Duration {
    if !delay_secs.is_finite() || delay_secs <= 0.0 {
        // A due row remained in the queue (for example, its library is busy
        // with a live scan). Sleep briefly instead of spinning tightly.
        due_floor
    } else {
        Duration::from_secs_f64(delay_secs.clamp(1.0, max_sleep.as_secs_f64()))
    }
}

/// Waits until a scrape-queue notification, optional delay, or shutdown.
/// Returns `true` when the worker should exit.
async fn wait_for_resume_trigger(
    shutdown_rx: &mut watch::Receiver<bool>,
    cancelled: &mut watch::Receiver<bool>,
    notified: impl std::future::Future<Output = ()>,
    timeout: Option<Duration>,
) -> bool {
    match timeout {
        Some(delay) => {
            let deadline = tokio::time::Instant::now() + delay;
            tokio::select! {
                biased;
                _ = wait_for_shutdown(shutdown_rx) => true,
                _ = wait_for_shutdown(cancelled) => true,
                _ = notified => false,
                _ = tokio::time::sleep_until(deadline) => false,
            }
        }
        None => tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown_rx) => true,
            _ = wait_for_shutdown(cancelled) => true,
            _ = notified => false,
        },
    }
}

const ERROR_RETRY_DELAY: Duration = Duration::from_secs(60);

/// Permanently failed admissions cannot acknowledge their own rows. Exclude
/// them from both paging and the next deadline until operator restart.
#[derive(Default)]
struct Stopped {
    libraries: Vec<i64>,
    items: Vec<i64>,
}

fn retryable(error: &ScrapeError) -> bool {
    match error {
        ScrapeError::Database(error) => error.is_retryable_db_error(),
        ScrapeError::Provider(error) => error.is_retryable(),
        ScrapeError::IoError(error) => {
            emby_metadata::MetadataError::IoError(error.kind().into()).is_retryable()
        }
        _ => false,
    }
}

fn worker_backoff(error: &ScrapeError) -> Option<Duration> {
    if retryable(error) {
        warn!(%error, "Transient scrape worker failure, backing off");
        Some(ERROR_RETRY_DELAY)
    } else {
        tracing::error!(%error, "Permanent scrape worker failure, stopping automatic replay");
        None
    }
}

async fn resolve_next_scrape_wait(
    service: &ScrapeService,
    excluded_libraries: &[i64],
    stopped_items: &[i64],
) -> ScrapeResult<Option<Duration>> {
    let delay =
        scrape_tracking::next_due_delay_excluding(&service.db, excluded_libraries, stopped_items)
            .await?;
    Ok(delay.map(|seconds| {
        compute_scrape_resume_wait(seconds, Duration::from_secs(5), Duration::from_secs(3600))
    }))
}

fn should_stop_resume(cancel: &watch::Receiver<bool>, shutdown_rx: &watch::Receiver<bool>) -> bool {
    *cancel.borrow() || *shutdown_rx.borrow()
}

pub async fn metadata_scrape_resume_worker(
    service: ScrapeService,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut stopped = Stopped::default();
    let mut cancelled = service.shutdown.clone();
    let cancel = cancelled.clone();
    loop {
        if should_stop_resume(&cancel, &shutdown_rx) {
            break;
        }
        // Enable the wakeup listener before querying PostgreSQL or probing
        // `LIBRARY_SCRAPES` so concurrent queue notifications and `PostScan`
        // lock releases cannot miss a wakeup.
        let notified = service.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let drain_result = drain_due(&service, &cancel, &shutdown_rx, &mut stopped).await;
        if should_stop_resume(&cancel, &shutdown_rx) {
            if let Err(error) = drain_result {
                warn!(%error, "Could not finish flushing pending metadata scrapes during shutdown");
            }
            break;
        }
        let schedule = match drain_result {
            Ok(excluded_libraries) => {
                resolve_next_scrape_wait(&service, &excluded_libraries, &stopped.items).await
            }
            Err(error) => Err(error),
        };
        let sleep_timeout = match schedule {
            Ok(delay) => delay,
            Err(error) => match worker_backoff(&error) {
                Some(delay) => Some(delay),
                None => break,
            },
        };
        if wait_for_resume_trigger(&mut shutdown_rx, &mut cancelled, notified, sleep_timeout).await
        {
            break;
        }
    }
}

const RESUME_CACHE_FLUSH_INTERVAL: Duration = Duration::from_secs(15);

struct LibraryResumeContext {
    lib: LibraryRow,
    options: Value,
    language: String,
    providers: ProviderBundle,
}

#[derive(Default)]
struct LibrarySettledBatch {
    changed_version_ids: Vec<i64>,
    newly_ready_items: Vec<(i64, String)>,
    identified_ids: Vec<i64>,
}

#[derive(Default)]
struct ResumeSettlementBuffer {
    by_library: BTreeMap<i64, LibrarySettledBatch>,
}

impl ResumeSettlementBuffer {
    fn is_empty(&self) -> bool {
        self.by_library.is_empty()
    }

    fn record_resumed(&mut self, library_id: i64, resumed: &QueuedResumeOutcome) {
        let catalog_changed = resumed.outcome.catalog_changed();
        let newly_ready = resumed.was_new && resumed.queue_settled;
        let identified = catalog_changed
            && matches!(resumed.outcome, ScrapeOutcome::Updated { .. })
            && matches!(resumed.observed_type.as_str(), "Movie" | "Episode");
        if !catalog_changed && !newly_ready && !identified {
            return;
        }
        let entry = self.by_library.entry(library_id).or_default();
        let vid = resumed.surviving_version_id;
        if catalog_changed && !entry.changed_version_ids.contains(&vid) {
            entry.changed_version_ids.push(vid);
        }
        if newly_ready && !entry.newly_ready_items.iter().any(|(id, _)| *id == vid) {
            entry
                .newly_ready_items
                .push((vid, resumed.observed_type.clone()));
        }
        if identified && !entry.identified_ids.contains(&vid) {
            entry.identified_ids.push(vid);
        }
    }
}

async fn publish_resume_changes(service: &ScrapeService, pending: &mut ResumeSettlementBuffer) {
    if pending.is_empty() {
        return;
    }
    let batches = std::mem::take(&mut pending.by_library);
    service.hooks.invalidate().await;
    for (library_id, batch) in batches {
        if !batch.identified_ids.is_empty() {
            service
                .hooks
                .identified(library_id, batch.identified_ids, true);
        }
        if !batch.changed_version_ids.is_empty() || !batch.newly_ready_items.is_empty() {
            service
                .hooks
                .batch_settled(
                    library_id,
                    &batch.changed_version_ids,
                    &batch.newly_ready_items,
                )
                .await;
        }
    }
}

async fn resume_context(
    service: &ScrapeService,
    rt: &ScrapeSettings,
    cancel: &watch::Receiver<bool>,
    library_id: i64,
) -> ScrapeResult<Option<LibraryResumeContext>> {
    let Some(lib) = libraries::get_by_id(&service.db, library_id).await? else {
        return Ok(None);
    };
    let options = crate::scraper::persisted_options(&lib.options, &lib.r#type)?;
    let (language, providers) = scan_providers(rt, &options, cancel.clone())?;
    Ok(Some(LibraryResumeContext {
        lib,
        options,
        language,
        providers,
    }))
}

fn push_unique_library(list: &mut Vec<i64>, library_id: i64) {
    if !list.contains(&library_id) {
        list.push(library_id);
    }
}

async fn drain_due(
    service: &ScrapeService,
    cancel: &watch::Receiver<bool>,
    shutdown_rx: &watch::Receiver<bool>,
    stopped: &mut Stopped,
) -> ScrapeResult<Vec<i64>> {
    let mut pending = ResumeSettlementBuffer::default();
    let mut last_flush = Instant::now();
    let mut busy = stopped.libraries.clone();
    let outcome = drain_due_batches(
        service,
        cancel,
        shutdown_rx,
        &mut pending,
        &mut last_flush,
        &mut busy,
        stopped,
    )
    .await;
    publish_resume_changes(service, &mut pending).await;
    outcome.map(|()| busy)
}

async fn drain_due_batches(
    service: &ScrapeService,
    cancel: &watch::Receiver<bool>,
    shutdown_rx: &watch::Receiver<bool>,
    pending: &mut ResumeSettlementBuffer,
    last_flush: &mut Instant,
    busy: &mut Vec<i64>,
    stopped: &mut Stopped,
) -> ScrapeResult<()> {
    loop {
        if should_stop_resume(cancel, shutdown_rx) {
            break;
        }
        let due =
            scrape_tracking::list_resume_candidates(&service.db, 64, busy, &stopped.items).await?;
        if due.is_empty() {
            break;
        }
        // Refresh runtime settings and library options per page so long queues
        // observe API key, proxy, language, and library option updates promptly.
        let rt = service.hooks.settings().await;
        let mut batches = HashMap::<i64, Vec<ScrapeQueueItem>>::new();
        for item in due {
            batches.entry(item.library_id).or_default().push(item);
        }
        for (library_id, batch) in batches {
            if should_stop_resume(cancel, shutdown_rx) {
                return Ok(());
            }
            let ctx = match resume_context(service, &rt, cancel, library_id).await {
                Ok(Some(ctx)) => ctx,
                Ok(None) => {
                    push_unique_library(busy, library_id);
                    continue;
                }
                Err(error) if retryable(&error) => return Err(error),
                Err(error) => {
                    tracing::error!(library_id, %error, "Stopping replay for this library until restart");
                    push_unique_library(&mut stopped.libraries, library_id);
                    push_unique_library(busy, library_id);
                    continue;
                }
            };
            let finished = resume_library(
                service,
                &ctx,
                &rt,
                batch,
                cancel,
                shutdown_rx,
                stopped,
                pending,
            )
            .await?;
            if !finished {
                push_unique_library(busy, library_id);
            }
        }
        if !pending.is_empty()
            && !should_stop_resume(cancel, shutdown_rx)
            && last_flush.elapsed() >= RESUME_CACHE_FLUSH_INTERVAL
        {
            publish_resume_changes(service, pending).await;
            *last_flush = Instant::now();
        }
    }
    Ok(())
}

fn scrape_type_priority(item_type: &str) -> u8 {
    match item_type {
        "Series" => 0,
        "Season" => 1,
        "Episode" => 2,
        _ => 3,
    }
}

fn resume_scrape_options(
    ctx_options: &Value,
    library_name: &str,
    item: &ScrapeQueueItem,
) -> crate::scraper::ScrapeOptions {
    let mut opts =
        crate::scraper::ScrapeOptions::from_validated_options(ctx_options, &item.item_type);
    opts.library_name = Some(library_name.to_owned());
    opts.force_title_search = item.force_title_search;
    // Queued execution re-reads the authoritative fresh DB queue row under the
    // version guard; never seed stale page-read replacement paths on options.
    opts.replace_local_image_paths.clear();
    opts.reuse_existing_canonical = true;
    opts
}

#[allow(clippy::too_many_arguments)]
async fn resume_library(
    service: &ScrapeService,
    ctx: &LibraryResumeContext,
    rt: &ScrapeSettings,
    mut batch: Vec<ScrapeQueueItem>,
    cancel: &watch::Receiver<bool>,
    shutdown_rx: &watch::Receiver<bool>,
    stopped: &mut Stopped,
    pending: &mut ResumeSettlementBuffer,
) -> ScrapeResult<bool> {
    let sources = ctx.providers.scrape_sources();
    let lock = LIBRARY_SCRAPES.lock_for(ctx.lib.id);
    let mut finished = true;
    batch.sort_by_key(|item| scrape_type_priority(&item.item_type));
    for item in batch {
        if should_stop_resume(cancel, shutdown_rx) {
            break;
        }
        let Ok(_guard) = lock.try_lock() else {
            finished = false;
            break;
        };
        let opts = resume_scrape_options(&ctx.options, &ctx.lib.name, &item);
        let request = ScrapeRequest {
            item_id: item.item_id,
            name: &item.name,
            year: item.production_year,
            item_type: &item.item_type,
            sources: &sources,
            media_path: None,
            nfo_path: None,
            image_paths: &[],
            language: &ctx.language,
            proxy_url: rt.http_proxy.as_deref(),
            options: &opts,
        };
        match service.run_queued_for_resume(request, cancel).await {
            Ok(Some(resumed)) => {
                pending.record_resumed(ctx.lib.id, &resumed);
            }
            Ok(None) => {}
            Err(ScrapeError::Cancelled) => return Ok(false),
            Err(error) => {
                handle_failed_item(service, stopped, item.item_id, error).await?;
            }
        }
    }
    Ok(finished)
}

async fn handle_failed_item(
    service: &ScrapeService,
    stopped: &mut Stopped,
    item_id: i64,
    error: ScrapeError,
) -> ScrapeResult<()> {
    let transient = retryable(&error);
    if !transient {
        tracing::error!(item_id, %error, "Permanent resumed scrape failure");
    }
    // An acknowledged failure is already terminal or has its own finite
    // retry deadline. Only an unsettled version needs worker intervention.
    match scrape_tracking::scrape_queue_item_due(&service.db, item_id).await {
        Ok(false) => {
            if transient {
                warn!(item_id, %error, "Resumed scrape failed");
            }
        }
        Ok(true) if transient => return Err(error),
        Ok(true) => {
            tracing::error!(item_id, "Stopping replay for unsettled item until restart");
            stopped.items.push(item_id);
        }
        Err(db_err) => {
            if !transient {
                stopped.items.push(item_id);
            }
            return Err(db_err.into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn closed_pool_and_invalid_configuration_stop_replay() -> anyhow::Result<()> {
        let pool = emby_db::PgPool::connect_lazy("postgres://localhost:1/unused")?;
        pool.close().await;
        let Err(error) = scrape_tracking::next_due_delay_secs(&pool).await else {
            anyhow::bail!("closed pool unexpectedly accepted scheduling query");
        };
        assert_eq!(worker_backoff(&ScrapeError::Database(error)), None);
        assert_eq!(
            worker_backoff(&ScrapeError::ValidationError("TypeOptions".into())),
            None
        );
        assert_eq!(
            worker_backoff(&ScrapeError::Provider(
                emby_metadata::MetadataError::GatewayTimeout("provider".into())
            )),
            Some(ERROR_RETRY_DELAY)
        );
        Ok(())
    }

    #[test]
    fn should_stop_resume_reacts_to_either_job_cancel_or_worker_shutdown() {
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        assert!(!should_stop_resume(&cancel_rx, &shutdown_rx));

        shutdown_tx.send_replace(true);
        assert!(should_stop_resume(&cancel_rx, &shutdown_rx));

        shutdown_tx.send_replace(false);
        cancel_tx.send_replace(true);
        assert!(should_stop_resume(&cancel_rx, &shutdown_rx));
    }

    #[test]
    fn scrape_type_priority_orders_series_season_episode_before_other() {
        let mut types = vec!["Movie", "Episode", "Season", "Series"];
        types.sort_by_key(|&t| scrape_type_priority(t));
        assert_eq!(types, vec!["Series", "Season", "Episode", "Movie"]);
    }

    #[test]
    fn resume_scrape_options_defers_replacement_paths_to_fresh_queued_db_read() {
        let lib_opts = serde_json::json!({});
        let normal = ScrapeQueueItem {
            item_type: "Movie".into(),
            ..Default::default()
        };
        let normal_opts = resume_scrape_options(&lib_opts, "Movies", &normal);
        assert!(normal_opts.reuse_existing_canonical);
        assert!(normal_opts.replace_local_image_paths.is_empty());
        assert!(!normal_opts.replace_images);

        let watcher = ScrapeQueueItem {
            item_type: "Movie".into(),
            image_paths: vec!["/movies/A/poster.jpg".into(), "/movies/A/fanart.jpg".into()],
            replace_local_image_paths: vec!["/movies/A/poster.jpg".into()],
            ..Default::default()
        };
        let watcher_opts = resume_scrape_options(&lib_opts, "Movies", &watcher);
        assert!(watcher_opts.reuse_existing_canonical);
        assert!(watcher_opts.replace_local_image_paths.is_empty());
        assert!(!watcher_opts.replace_images);
    }

    struct NoopArtwork;
    #[async_trait::async_trait]
    impl crate::artwork::ArtworkPort for NoopArtwork {
        async fn remove_unreferenced(
            &self,
            _: &emby_db::PgPool,
            _: &std::path::Path,
            _: &[String],
        ) -> emby_db::DbResult<u64> {
            Ok(0)
        }
    }

    struct NoopProbe;
    #[async_trait::async_trait]
    impl crate::refresh::ManualProbePort for NoopProbe {
        async fn probe(
            &self,
            _: &emby_db::models::MediaItemRow,
            _: crate::refresh::ProbeOptions,
        ) -> Result<bool, String> {
            Ok(false)
        }
    }

    #[derive(Default)]
    struct RecordingHooks {
        events: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl crate::execution::ScrapeHooks for RecordingHooks {
        async fn settings(&self) -> ScrapeSettings {
            unreachable!("settings not queried in unit test")
        }

        async fn invalidate(&self) {
            self.events
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push("invalidate".into());
        }

        fn identified(&self, library_id: i64, ids: Vec<i64>, from_resume: bool) {
            self.events
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(format!("identified:{library_id}:{ids:?}:{from_resume}"));
        }

        async fn batch_settled(
            &self,
            library_id: i64,
            changed_version_ids: &[i64],
            newly_ready_items: &[(i64, String)],
        ) {
            self.events
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(format!(
                    "batch_settled:{library_id}:{changed_version_ids:?}:{newly_ready_items:?}"
                ));
        }
    }

    fn test_service(
        pool: emby_db::PgPool,
        hooks: std::sync::Arc<dyn crate::execution::ScrapeHooks>,
        notify: std::sync::Arc<tokio::sync::Notify>,
        shutdown: watch::Receiver<bool>,
    ) -> ScrapeService {
        static NOOP_ARTWORK: NoopArtwork = NoopArtwork;
        let actor_enrichment = crate::scraper::ActorEnrichmentRuntime::new(shutdown.clone());
        ScrapeService {
            db: pool,
            cache_dir: std::path::PathBuf::new(),
            gate: std::sync::Arc::new(emby_core::concurrency::DynamicGate::new(2)),
            notify,
            shutdown,
            actor_enrichment,
            artwork: &NOOP_ARTWORK,
            probe: std::sync::Arc::new(NoopProbe),
            hooks,
            dispatch: None,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn resume_worker_starts_without_10s_boot_sleep_and_suspends_without_5s_poll_when_busy()
    -> anyhow::Result<()> {
        let pool = emby_db::PgPool::connect_lazy("postgres://localhost:1/unused")?;
        pool.close().await;
        let hooks = std::sync::Arc::new(RecordingHooks::default());
        let notify = std::sync::Arc::new(tokio::sync::Notify::new());
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let service = test_service(pool, hooks, notify.clone(), shutdown_rx.clone());

        // 1. No 10-second INITIAL_BOOT_DELAY: worker drains immediately on boot and
        //    exits on the closed pool without advancing virtual time at all.
        let boot_instant = tokio::time::Instant::now();
        metadata_scrape_resume_worker(service, shutdown_rx.clone()).await;
        assert_eq!(tokio::time::Instant::now(), boot_instant);

        // 2. When all remaining queued libraries are excluded as `busy_libraries`
        //    (`timeout = None`), `wait_for_resume_trigger` performs ZERO 5-second polls
        //    across 60s of virtual time and wakes in 0ms on `notify_one()`.
        let mut worker_shutdown = shutdown_rx.clone();
        let mut worker_cancel = shutdown_rx.clone();
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let mut wait = std::pin::pin!(wait_for_resume_trigger(
            &mut worker_shutdown,
            &mut worker_cancel,
            notified,
            None,
        ));
        assert!(futures_util::poll!(&mut wait).is_pending());
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(
            futures_util::poll!(&mut wait).is_pending(),
            "busy library wait must remain suspended with zero 5s timer wakeups"
        );
        let wake_instant = tokio::time::Instant::now();
        notify.notify_one();
        assert!(!wait.await);
        assert_eq!(tokio::time::Instant::now(), wake_instant);

        // 3. Finite due deadline uses `sleep_until` accurately under virtual time.
        let mut timed_shutdown = shutdown_rx.clone();
        let mut timed_cancel = shutdown_rx;
        let mut timed_wait = std::pin::pin!(wait_for_resume_trigger(
            &mut timed_shutdown,
            &mut timed_cancel,
            std::future::pending::<()>(),
            Some(Duration::from_secs(12)),
        ));
        assert!(futures_util::poll!(&mut timed_wait).is_pending());
        tokio::time::advance(Duration::from_secs(11)).await;
        assert!(futures_util::poll!(&mut timed_wait).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!timed_wait.await);
        Ok(())
    }

    #[tokio::test]
    async fn publish_resume_changes_invalidates_cache_before_emitting_batch_settled()
    -> anyhow::Result<()> {
        let pool = emby_db::PgPool::connect_lazy("postgres://localhost:1/unused")?;
        pool.close().await;
        let hooks = std::sync::Arc::new(RecordingHooks::default());
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let service = test_service(
            pool,
            hooks.clone(),
            std::sync::Arc::new(tokio::sync::Notify::new()),
            shutdown_rx,
        );

        let mut pending = ResumeSettlementBuffer::default();
        // Existing item with NoMatch and `was_new == false` produces zero invalidation or callbacks.
        pending.record_resumed(
            7,
            &QueuedResumeOutcome {
                surviving_version_id: 100,
                observed_type: "Movie".into(),
                was_new: false,
                outcome: ScrapeOutcome::NoMatch,
                queue_settled: true,
            },
        );
        publish_resume_changes(&service, &mut pending).await;
        assert!(
            hooks
                .events
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
        );

        // Unsettled stale snapshot (`queue_settled == false`) must NOT claim `newly_ready_items`.
        pending.record_resumed(
            7,
            &QueuedResumeOutcome {
                surviving_version_id: 101,
                observed_type: "Episode".into(),
                was_new: true,
                outcome: ScrapeOutcome::SkippedLocked,
                queue_settled: false,
            },
        );
        assert!(pending.is_empty());

        // Settled new Movie + settled existing Series update: `invalidate` MUST fire BEFORE `batch_settled`.
        pending.record_resumed(
            7,
            &QueuedResumeOutcome {
                surviving_version_id: 201,
                observed_type: "Movie".into(),
                was_new: true,
                outcome: ScrapeOutcome::Updated {
                    posterizarr_dispatch_needed: false,
                    tmdb_collection_id: None,
                    tmdb_collection_name: None,
                },
                queue_settled: true,
            },
        );
        pending.record_resumed(
            7,
            &QueuedResumeOutcome {
                surviving_version_id: 202,
                observed_type: "Series".into(),
                was_new: false,
                outcome: ScrapeOutcome::ReusedExisting,
                queue_settled: true,
            },
        );
        publish_resume_changes(&service, &mut pending).await;
        let events = hooks
            .events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(
            events,
            vec![
                "invalidate",
                "identified:7:[201]:true",
                "batch_settled:7:[201, 202]:[(201, \"Movie\")]",
            ]
        );
        Ok(())
    }
}
