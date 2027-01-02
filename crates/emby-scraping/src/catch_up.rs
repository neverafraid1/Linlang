//! Incremental catch-up metadata refresh for recently aired or added episodes.
//!
//! Newly released episodes often arrive before TMDB/TVDB contributors publish
//! localized titles, overviews, or episode stills. This scheduled task scans
//! recent, unlocked episodes in TV libraries using keyset pagination so large
//! libraries with >1,000 complete episodes never starve older incomplete ones,
//! and refreshes only missing/placeholder fields using the process-wide
//! metadata scraping gate.

use crate::scraper::ScrapeSources;
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use crate::execution::ScrapeMode;
use crate::execution::ScrapeService;
use crate::scraper::ScrapeRequest;
use crate::scraper::{ScrapeOptions, ScrapeOutcome, is_placeholder_episode_title};
use anyhow::{Result, bail};
use emby_db::repo::{
    items::{CatchUpEpisodeRow, list_recent_episodes_for_catch_up_page},
    libraries, tasks,
};
use emby_metadata::provider::ProviderBundle;
use futures_util::{StreamExt, stream};
use serde_json::Value;
use tracing::{debug, info, warn};

use emby_core::concurrency::ProgressThrottle;
use emby_core::library_options::library_option_bool;

const PAGE_SIZE: i64 = 500;
const MAX_WORK_ITEMS_PER_LIBRARY: usize = 1_000;

/// Decide whether a recent episode candidate needs a catch-up metadata refresh.
pub fn episode_needs_catch_up_refresh(
    row: &CatchUpEpisodeRow,
    preferred_lang: &str,
    needs_primary_image: bool,
    refresh_non_chinese_titles: bool,
) -> bool {
    let is_locked = |field: &str| crate::scraper::json_has_locked_field(&row.locked_fields, field);

    let missing_overview = row
        .overview
        .as_deref()
        .map(str::trim)
        .unwrap_or_default()
        .is_empty();
    if missing_overview && !is_locked("Overview") {
        return true;
    }

    if needs_primary_image && !is_locked("Images") {
        let has_primary = row
            .image_tags
            .get("Primary")
            .and_then(Value::as_str)
            .map(str::trim)
            .is_some_and(|tag| !tag.is_empty());
        if !has_primary {
            return true;
        }
    }

    if !is_locked("Name") && is_placeholder_episode_title(&row.name) {
        return true;
    }

    if !is_locked("Name")
        && refresh_non_chinese_titles
        && preferred_lang.to_ascii_lowercase().starts_with("zh")
        && !emby_core::chinese::contains_hanzi(&row.name)
    {
        return true;
    }

    false
}

/// Library-scoped scraping context shared via [`Arc`] across all queued
/// catch-up episodes in a TV library (up to 1,000 candidates per library).
pub struct LibraryCatchUpContext {
    pub providers: ProviderBundle,
    pub lang: String,
    pub scrape_opts: ScrapeOptions,
}

impl LibraryCatchUpContext {
    pub fn scrape_sources(&self) -> Vec<crate::scraper::ScrapeSource<'_>> {
        self.providers.scrape_sources()
    }
}

struct CatchUpWorkItem {
    row: CatchUpEpisodeRow,
    context: Arc<LibraryCatchUpContext>,
}

#[derive(Clone)]
enum CatchUpTaskScope {
    Key(Arc<str>),
    Run(Arc<tasks::ClaimedTaskRun>),
}

impl CatchUpTaskScope {
    fn log_key(&self) -> &str {
        match self {
            Self::Key(key) => key,
            Self::Run(run) => &run.key,
        }
    }

    async fn is_cancelling(&self, pool: &emby_db::PgPool) -> emby_db::DbResult<bool> {
        match self {
            Self::Key(key) => tasks::is_cancelling(pool, key).await,
            Self::Run(run) => tasks::is_run_cancelling_or_superseded(pool, run).await,
        }
    }

    async fn set_progress(&self, pool: &emby_db::PgPool, progress: f32) -> emby_db::DbResult<()> {
        match self {
            Self::Key(key) => tasks::set_progress_by_key(pool, key, progress).await,
            Self::Run(run) => tasks::set_progress_for_run(pool, run, progress).await,
        }
    }
}

/// Run the built-in `RefreshRecentEpisodes` task across enabled TV libraries.
pub async fn refresh_recent_episodes(
    service: &ScrapeService,
    task_key: &str,
    cancel_rx: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    refresh_recent_episodes_scoped(
        service,
        CatchUpTaskScope::Key(Arc::from(task_key)),
        cancel_rx,
    )
    .await
}

/// Run `RefreshRecentEpisodes` scoped to a specific [`tasks::ClaimedTaskRun`] so
/// a superseded task generation cannot clobber a newer run's progress or state.
pub async fn refresh_recent_episodes_for_run(
    service: &ScrapeService,
    run: &tasks::ClaimedTaskRun,
    cancel_rx: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    refresh_recent_episodes_scoped(
        service,
        CatchUpTaskScope::Run(Arc::new(run.clone())),
        cancel_rx,
    )
    .await
}

async fn refresh_recent_episodes_scoped(
    service: &ScrapeService,
    task_scope: CatchUpTaskScope,
    cancel_rx: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    if task_scope.is_cancelling(&service.db).await? {
        return Ok(());
    }

    let rt = service.hooks.settings().await;
    let enhancements = rt.enhancements.clone().sanitized();
    let lookback_days = i32::try_from(enhancements.episode_catch_up_lookback_days)?;
    let refresh_non_chinese = enhancements.episode_catch_up_refresh_non_chinese_titles;
    let concurrency = enhancements.metadata_scrape_concurrency.clamp(1, 16);
    let proxy_url = rt.http_proxy.clone();
    let all_libraries = libraries::get_all(&service.db).await?;
    let mut work: Vec<CatchUpWorkItem> = Vec::new();
    let mut inspected = 0usize;

    for lib in all_libraries {
        if *cancel_rx.borrow() {
            return Ok(());
        }
        if lib.is_virtual() || !lib.r#type.eq_ignore_ascii_case("tvshows") {
            continue;
        }
        let effective = crate::scraper::persisted_options(&lib.options, &lib.r#type)?;
        let options = &effective;
        if !library_option_bool(options, "LinlangRefreshMetadataDuringLibraryScan", true) {
            continue;
        }

        let (lang, providers) = crate::resume::scan_providers(&rt, options, cancel_rx.clone())?;
        let providers = providers.with_task_scoped_refresh();
        let mut scrape_opts = ScrapeOptions::from_validated_options(options, "Episode");
        scrape_opts.library_name = Some(lib.name.clone());
        // Ignore stale local placeholder NFOs so newly published remote translations
        // and stills can fill missing day-1 metadata, while fill_missing_only
        // protects existing non-empty fields and never overwrites user NFOs on disk.
        scrape_opts.read_local_metadata = false;
        scrape_opts.save_local_metadata = false;
        scrape_opts.fill_missing_only = true;
        scrape_opts.refresh_non_chinese_title =
            refresh_non_chinese && lang.to_ascii_lowercase().starts_with("zh");

        if !providers.has_effective_sources_for_options(&scrape_opts) {
            debug!(
                library = %lib.name,
                "Skipping catch-up refresh: no metadata providers configured"
            );
            continue;
        }

        let library_ctx = Arc::new(LibraryCatchUpContext {
            providers,
            lang,
            scrape_opts,
        });
        inspected += collect_library_catch_up_work(
            service,
            lib.id,
            lookback_days,
            refresh_non_chinese,
            &library_ctx,
            &cancel_rx,
            &mut work,
        )
        .await?;
    }

    if *cancel_rx.borrow() {
        return Ok(());
    }
    let total = work.len();
    if total == 0 {
        info!(
            inspected,
            lookback_days, "Catch-up episode refresh found no incomplete recent episodes"
        );
        task_scope.set_progress(&service.db, 100.0).await?;
        return Ok(());
    }

    info!(
        inspected,
        pending = total,
        lookback_days,
        concurrency,
        "Starting catch-up episode metadata refresh"
    );

    refresh_queued_episodes(
        service,
        task_scope,
        work,
        inspected,
        concurrency,
        proxy_url,
        cancel_rx,
    )
    .await
}

async fn collect_library_catch_up_work(
    service: &ScrapeService,
    library_id: i64,
    lookback_days: i32,
    refresh_non_chinese: bool,
    context: &Arc<LibraryCatchUpContext>,
    cancel_rx: &tokio::sync::watch::Receiver<bool>,
    work: &mut Vec<CatchUpWorkItem>,
) -> Result<usize> {
    let needs_primary_image = context.scrape_opts.image_limit("Primary") > 0;
    let mut inspected = 0usize;
    let mut cursor = None;
    let mut library_queued = 0usize;
    while library_queued < MAX_WORK_ITEMS_PER_LIBRARY {
        if *cancel_rx.borrow() {
            break;
        }
        let page = list_recent_episodes_for_catch_up_page(
            &service.db,
            library_id,
            lookback_days,
            cursor,
            PAGE_SIZE,
        )
        .await?;
        if page.is_empty() {
            break;
        }
        let page_len = page.len();
        inspected += page_len;
        cursor = page.last().map(|row| (row.date_created, row.id));

        for row in page {
            if library_queued >= MAX_WORK_ITEMS_PER_LIBRARY {
                break;
            }
            if episode_needs_catch_up_refresh(
                &row,
                &context.lang,
                needs_primary_image,
                refresh_non_chinese,
            ) {
                work.push(CatchUpWorkItem {
                    row,
                    context: Arc::clone(context),
                });
                library_queued += 1;
            }
        }
        if (page_len as i64) < PAGE_SIZE {
            break;
        }
    }
    Ok(inspected)
}

async fn refresh_queued_episodes(
    service: &ScrapeService,
    task_scope: CatchUpTaskScope,
    work: Vec<CatchUpWorkItem>,
    inspected: usize,
    concurrency: usize,
    proxy_url: Option<String>,
    cancel_rx: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    if *cancel_rx.borrow() {
        return Ok(());
    }
    let total = work.len();
    let completed = Arc::new(AtomicUsize::new(0));
    let changed = Arc::new(AtomicBool::new(false));
    let updated = Arc::new(AtomicUsize::new(0));
    let no_match = Arc::new(AtomicUsize::new(0));
    let skipped_locked = Arc::new(AtomicUsize::new(0));
    let failed = Arc::new(AtomicUsize::new(0));
    let progress_throttle = ProgressThrottle::new();
    let pool = service.db.clone();
    let proxy_url: Option<Arc<str>> = proxy_url.map(Arc::from);

    stream::iter(work)
        .map(|item| {
            let pool = pool.clone();
            let proxy_url = proxy_url.clone();
            let cancel_rx = cancel_rx.clone();
            let completed = Arc::clone(&completed);
            let changed = Arc::clone(&changed);
            let updated = Arc::clone(&updated);
            let no_match = Arc::clone(&no_match);
            let skipped_locked = Arc::clone(&skipped_locked);
            let failed = Arc::clone(&failed);
            let progress_throttle = &progress_throttle;
            let task_scope = task_scope.clone();
            async move {
                if *cancel_rx.borrow() {
                    return;
                }
                let sources = item.context.scrape_sources();
                let media_path = item.row.path.as_deref().map(PathBuf::from);
                let request = ScrapeRequest {
                    item_id: item.row.id,
                    name: &item.row.name,
                    year: item.row.production_year,
                    item_type: "Episode",
                    sources: &sources,
                    media_path: media_path.as_deref(),
                    nfo_path: None,
                    image_paths: &[],
                    language: &item.context.lang,
                    proxy_url: proxy_url.as_deref(),
                    options: &item.context.scrape_opts,
                };
                match service
                    .run(request, ScrapeMode::CatchUp, Some(&cancel_rx))
                    .await
                {
                    Ok(Some(outcome)) => {
                        if outcome.catalog_changed() {
                            changed.store(true, Ordering::Relaxed);
                        }
                        let counter = match outcome {
                            ScrapeOutcome::Updated { .. } | ScrapeOutcome::ReusedExisting => {
                                &updated
                            }
                            ScrapeOutcome::NoMatch => &no_match,
                            ScrapeOutcome::SkippedLocked | ScrapeOutcome::LockedAfterChange => {
                                &skipped_locked
                            }
                        };
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(None) => {}
                    Err(error) => {
                        failed.fetch_add(1, Ordering::Relaxed);
                        warn!(
                            item_id = %item.row.id,
                            name = %item.row.name,
                            %error,
                            "Catch-up episode scrape failed"
                        );
                    }
                }
                let done = completed.fetch_add(1, Ordering::Relaxed) + 1;
                let pct = (((done as f64 / total as f64) * 100.0).min(100.0)) as f32;
                if progress_throttle.should_report(pct, done == total)
                    && let Err(error) = task_scope.set_progress(&pool, pct).await
                {
                    warn!(task_key = %task_scope.log_key(), %error, "Failed to update catch-up task progress");
                }
            }
        })
        .buffer_unordered(concurrency)
        .collect::<Vec<()>>()
        .await;

    let updated_count = updated.load(Ordering::Relaxed);
    let no_match_count = no_match.load(Ordering::Relaxed);
    let skipped_locked_count = skipped_locked.load(Ordering::Relaxed);
    let failed_count = failed.load(Ordering::Relaxed);
    if changed.load(Ordering::Relaxed) {
        service.hooks.invalidate().await;
    }
    info!(
        inspected,
        pending = total,
        updated = updated_count,
        no_match = no_match_count,
        skipped_locked = skipped_locked_count,
        failed = failed_count,
        "Catch-up episode metadata refresh complete"
    );
    if *cancel_rx.borrow() {
        return Ok(());
    }
    if failed_count > 0 && updated_count == 0 && no_match_count == 0 {
        bail!("Catch-up episode refresh failed for all {failed_count} attempted episodes");
    }
    task_scope.set_progress(&service.db, 100.0).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use serde_json::json;

    fn sample_episode(name: &str, overview: Option<&str>, has_primary: bool) -> CatchUpEpisodeRow {
        CatchUpEpisodeRow {
            id: 100,
            name: name.into(),
            overview: overview.map(str::to_string),
            image_tags: if has_primary {
                json!({ "Primary": "tag123" })
            } else {
                json!({})
            },
            locked_fields: json!([]),
            production_year: Some(2026),
            index_number: Some(5),
            path: Some("/media/tv/Show/S01E05.mkv".into()),
            date_created: Utc::now(),
        }
    }

    #[test]
    fn recognizes_placeholder_episode_titles() {
        for placeholder in [
            "",
            "   ",
            "5",
            "05",
            "第 5 集",
            "第05集",
            "第12话",
            "第3話",
            "Episode 5",
            "EP.05",
            "Ep 12",
            "E05",
            "S01E05",
        ] {
            assert!(
                is_placeholder_episode_title(placeholder),
                "expected '{placeholder}' to be detected as placeholder"
            );
        }

        for real_title in [
            "那美克星的决战",
            "The Boys Are Back",
            "第101次求婚",
            "Episode Zero: Origins",
        ] {
            assert!(
                !is_placeholder_episode_title(real_title),
                "expected '{real_title}' NOT to be treated as placeholder"
            );
        }
    }

    #[test]
    fn catch_up_predicate_targets_only_incomplete_or_untranslated_episodes() {
        let complete_zh = sample_episode("那美克星的决战", Some("弗利萨现身。"), true);
        assert!(!episode_needs_catch_up_refresh(
            &complete_zh,
            "zh-CN",
            true,
            true
        ));

        let missing_overview = sample_episode("那美克星的决战", Some("   "), true);
        assert!(episode_needs_catch_up_refresh(
            &missing_overview,
            "zh-CN",
            true,
            true
        ));

        let missing_thumb = sample_episode("那美克星的决战", Some("有简介"), false);
        assert!(episode_needs_catch_up_refresh(
            &missing_thumb,
            "zh-CN",
            true,
            true
        ));
        assert!(!episode_needs_catch_up_refresh(
            &missing_thumb,
            "zh-CN",
            false,
            true
        ));

        let placeholder = sample_episode("第 5 集", Some("有简介"), true);
        assert!(episode_needs_catch_up_refresh(
            &placeholder,
            "zh-CN",
            true,
            true
        ));

        let english_title = sample_episode("The Name of the Game", Some("有简介"), true);
        assert!(episode_needs_catch_up_refresh(
            &english_title,
            "zh-CN",
            true,
            true
        ));
        assert!(!episode_needs_catch_up_refresh(
            &english_title,
            "zh-CN",
            true,
            false
        ));
        assert!(!episode_needs_catch_up_refresh(
            &english_title,
            "en-US",
            true,
            true
        ));
    }

    #[test]
    fn catch_up_predicate_skips_episodes_whose_only_missing_fields_are_locked() {
        let mut locked_all = sample_episode("Episode 5", None, false);
        locked_all.locked_fields = json!(["Name", "Overview", "Images"]);
        assert!(!episode_needs_catch_up_refresh(
            &locked_all,
            "zh-CN",
            true,
            true
        ));

        // Locking Overview only still allows catching up a missing Primary image.
        let mut locked_overview = sample_episode("那美克星的决战", None, false);
        locked_overview.locked_fields = json!(["Plot"]);
        assert!(episode_needs_catch_up_refresh(
            &locked_overview,
            "zh-CN",
            true,
            true
        ));
        assert!(!episode_needs_catch_up_refresh(
            &locked_overview,
            "zh-CN",
            false,
            true
        ));

        // Locking Name protects an English/placeholder title from catch-up churn.
        let mut locked_name = sample_episode("The Name of the Game", Some("有简介"), true);
        locked_name.locked_fields = json!(["Title"]);
        assert!(!episode_needs_catch_up_refresh(
            &locked_name,
            "zh-CN",
            true,
            true
        ));
    }

    #[test]
    fn json_has_locked_field_matches_field_locked_aliases_without_allocation() {
        for (api, alias) in [
            ("Name", "Title"),
            ("SortName", "SortTitle"),
            ("SortName", "ForcedSortName"),
            ("Tagline", "Taglines"),
            ("Runtime", "RunTimeTicks"),
            ("Overview", "Plot"),
            ("Overview", "outline"),
            ("Overview", "description"),
            ("ProductionYear", "Year"),
            ("PremiereDate", "Aired"),
            ("PremiereDate", "releasedate"),
            ("PremiereDate", "Premiered"),
            ("CommunityRating", "Rating"),
            ("OfficialRating", "MPAA"),
            ("OfficialRating", "certification"),
            ("OfficialRating", "contentrating"),
            ("Genres", "Genre"),
            ("Studios", "Studio"),
            ("Tags", "Tag"),
            ("ProductionLocations", "Country"),
            ("Cast", "Actor"),
            ("Cast", "Director"),
            ("Cast", "Credits"),
            ("Cast", "People"),
            ("Cast", "Actors"),
            ("Cast", "writer"),
            ("ProviderIds", "uniqueid"),
            ("ProviderIds", "tmdbid"),
            ("ProviderIds", "tvdb"),
            ("Collection", "Set"),
            ("IndexNumber", "Episode"),
            ("Images", "images"),
        ] {
            assert!(
                crate::scraper::json_has_locked_field(&json!([format!(" {api} ")]), alias),
                "{api} -> {alias}"
            );
            assert!(
                crate::scraper::json_has_locked_field(&json!([alias.to_ascii_uppercase()]), api),
                "{alias} -> {api}"
            );
        }
        assert!(!crate::scraper::json_has_locked_field(&json!(null), "Name"));
        assert!(!crate::scraper::json_has_locked_field(&json!([]), "Name"));
        assert!(!crate::scraper::json_has_locked_field(
            &json!(["Overview"]),
            "Name"
        ));
    }
}
