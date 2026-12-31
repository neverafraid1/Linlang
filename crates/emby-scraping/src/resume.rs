//! Replay interrupted scans and deferred scrapes, one bounded page at a time.

use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use crate::execution::{ScrapeError, ScrapeMode, ScrapeService};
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
        Some(delay) => tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown_rx) => true,
            _ = wait_for_shutdown(cancelled) => true,
            _ = notified => false,
            _ = tokio::time::sleep(delay) => false,
        },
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
    stopped: &Stopped,
) -> ScrapeResult<Option<Duration>> {
    let delay =
        scrape_tracking::next_due_delay_excluding(&service.db, &stopped.libraries, &stopped.items)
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
    const INITIAL_BOOT_DELAY: Duration = Duration::from_secs(10);
    let mut stopped = Stopped::default();
    let mut cancelled = service.shutdown.clone();
    if wait_for_resume_trigger(
        &mut shutdown_rx,
        &mut cancelled,
        std::future::pending::<()>(),
        Some(INITIAL_BOOT_DELAY),
    )
    .await
    {
        return;
    }

    let cancel = cancelled.clone();
    loop {
        if should_stop_resume(&cancel, &shutdown_rx) {
            break;
        }
        // Enable the wakeup listener before querying PostgreSQL so rows
        // enqueued concurrently with `drain_due` cannot miss a notification.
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
            Ok(()) => resolve_next_scrape_wait(&service, &stopped).await,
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

async fn publish_resume_changes(service: &ScrapeService, changed: &mut bool) {
    if std::mem::take(changed) {
        service.hooks.invalidate().await;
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

async fn drain_due(
    service: &ScrapeService,
    cancel: &watch::Receiver<bool>,
    shutdown_rx: &watch::Receiver<bool>,
    stopped: &mut Stopped,
) -> ScrapeResult<()> {
    let mut dirty = false;
    let mut last_flush = Instant::now();
    let mut busy = stopped.libraries.clone();
    let outcome = drain_due_batches(
        service,
        cancel,
        shutdown_rx,
        &mut dirty,
        &mut last_flush,
        &mut busy,
        stopped,
    )
    .await;
    publish_resume_changes(service, &mut dirty).await;
    outcome
}

async fn drain_due_batches(
    service: &ScrapeService,
    cancel: &watch::Receiver<bool>,
    shutdown_rx: &watch::Receiver<bool>,
    dirty: &mut bool,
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
                    busy.push(library_id);
                    continue;
                }
                Err(error) if retryable(&error) => return Err(error),
                Err(error) => {
                    tracing::error!(library_id, %error, "Stopping replay for this library until restart");
                    stopped.libraries.push(library_id);
                    busy.push(library_id);
                    continue;
                }
            };
            match resume_library(service, &ctx, &rt, batch, cancel, shutdown_rx, stopped).await {
                Ok((finished, changed)) => {
                    if changed {
                        *dirty = true;
                    }
                    if !finished {
                        busy.push(library_id);
                    }
                }
                Err((changed_before_err, error)) => {
                    if changed_before_err {
                        *dirty = true;
                    }
                    return Err(error);
                }
            }
        }
        if *dirty
            && !should_stop_resume(cancel, shutdown_rx)
            && last_flush.elapsed() >= RESUME_CACHE_FLUSH_INTERVAL
        {
            publish_resume_changes(service, dirty).await;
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

async fn resume_library(
    service: &ScrapeService,
    ctx: &LibraryResumeContext,
    rt: &ScrapeSettings,
    mut batch: Vec<ScrapeQueueItem>,
    cancel: &watch::Receiver<bool>,
    shutdown_rx: &watch::Receiver<bool>,
    stopped: &mut Stopped,
) -> Result<(bool, bool), (bool, ScrapeError)> {
    let sources = ctx.providers.scrape_sources();
    let lock = LIBRARY_SCRAPES.lock_for(ctx.lib.id);
    let mut changed = false;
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
        match service.run(request, ScrapeMode::Queued, Some(cancel)).await {
            Ok(Some(outcome)) if outcome.catalog_changed() => {
                changed = true;
                if matches!(outcome, ScrapeOutcome::Updated { .. })
                    && matches!(item.item_type.as_str(), "Movie" | "Episode")
                {
                    service
                        .hooks
                        .identified(ctx.lib.id, vec![item.item_id], true);
                }
            }
            Ok(_) => {}
            Err(ScrapeError::Cancelled) => return Ok((false, changed)),
            Err(error) => {
                handle_failed_item(service, stopped, item.item_id, error)
                    .await
                    .map_err(|err| (changed, err))?;
            }
        }
    }
    Ok((finished, changed))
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
}
