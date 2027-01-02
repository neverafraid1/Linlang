//! PG19 coverage for durable scraping and the administrator work list.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context, Result};
use chrono::{Duration, Utc};
use emby_db::PgPool;
use emby_db::models::{EntityScrapeState, ScrapeQueueItem};
use emby_db::repo::scrape_tracking::{
    ObservedScrapeIdentity, QueueSettlement, ScrapeResult, SettlementOutcome,
    TransferredScrapeQueue,
};
use emby_db::repo::{images, items, libraries, scrape_tracking as tracking, users};
use emby_metadata::error::{MetadataError, ProviderResult};
use emby_metadata::provider::{
    MediaType, MetadataProvider, MetadataResult, MetadataSearchQuery, MetadataSearchResult,
    RemoteImageResult,
};
use emby_scraping::execution::{ScrapeError, ScrapeHooks, ScrapeMode};
use emby_scraping::scraper::ScrapeRequest;
use emby_scraping::scraper::{ScrapeOptions, ScrapeOutcome, ScrapeSource};
use emby_scraping::search::item_library_options;
use serde_json::{Value, json};
use sqlx::Connection;
use tokio::fs;
use uuid::Uuid;

use crate::common::{
    TestApp, empty_media_insert, insert_test_library, insert_test_series_and_episodes, test_pool,
    test_pool_with_size, unique_tmdb_id, wait_for_blocked_query,
};

async fn history(pool: &PgPool, item_id: i64) -> Result<EntityScrapeState> {
    let id = items::entity_id_for_version(pool, item_id)
        .await?
        .context("version")?;
    tracking::get_entity_scrape_states(pool, &[id])
        .await?
        .remove(&id)
        .context("entity")
}

async fn wait_for_status(app: &TestApp, id: i64, expected: &str) -> Result<EntityScrapeState> {
    anyhow::ensure!(
        app.state
            .jobs
            .wait_for_active_jobs(std::time::Duration::from_secs(10))
            .await,
        "timed out waiting for background metadata job on item {id}"
    );
    let state = history(&app.state.db, id).await?;
    anyhow::ensure!(
        state.status.as_deref() == Some(expected),
        "item {id} reached {:?} instead of {expected}",
        state.status
    );
    Ok(state)
}

async fn movie(
    pool: &PgPool,
    library_id: i64,
    name: &str,
    matched: bool,
) -> Result<ScrapeQueueItem> {
    let mut row = empty_media_insert(name.to_owned(), "Movie", library_id);
    row.path = Some(format!("/media/{library_id}/{name}.mkv"));
    row.production_year = Some(2025);
    row.overview = Some(if matched { "Synopsis" } else { "   " }.into());
    if matched {
        row.provider_ids = json!({"Tmdb": unique_tmdb_id().to_string()});
    }
    let item_id = items::insert(pool, &row).await?;
    Ok(ScrapeQueueItem {
        item_id,
        library_id,
        item_type: row.item_type,
        name: row.name,
        production_year: row.production_year,
        observed_version_path: row.path.clone(),
        media_path: row.path,
        ..Default::default()
    })
}

enum OfflineProvider {
    Timeout,
    Invalid,
    Cancelled,
    CancelCatalog,
    Poster(String),
    Tied([u64; 2], Option<String>),
    ForbiddenFallback,
}

#[async_trait::async_trait]
impl MetadataProvider for OfflineProvider {
    fn name(&self) -> &str {
        match self {
            Self::ForbiddenFallback => "TheTvDb",
            _ => "TheMovieDb",
        }
    }

    fn priority(&self) -> u32 {
        1
    }

    fn supports(&self, _: MediaType) -> bool {
        true
    }

    async fn search(
        &self,
        query: &MetadataSearchQuery,
    ) -> ProviderResult<Vec<MetadataSearchResult>> {
        let (ids, imdb) = match self {
            Self::Tied(ids, imdb) => (ids, imdb),
            Self::ForbiddenFallback => panic!("searched past a tie"),
            _ => {
                return Err(MetadataError::GatewayTimeout(format!(
                    "offline https://user:private@example.org/?api_\0key=hidden {}",
                    "错".repeat(550)
                )));
            }
        };
        assert_eq!(query.provider_ids.get("Imdb"), imdb.as_ref());
        assert_eq!(query.provider_ids.len(), usize::from(imdb.is_some()));
        assert_eq!(query.year, Some(2025));
        Ok(ids
            .iter()
            .map(|id| {
                let mut provider_ids = query.provider_ids.clone();
                provider_ids.insert("Tmdb".into(), id.to_string());
                MetadataSearchResult {
                    provider_name: self.name().into(),
                    external_id: id.to_string(),
                    provider_ids,
                    name: if imdb.is_some() {
                        format!("Localized {id}")
                    } else {
                        query.name.clone()
                    },
                    year: query.year,
                    ..Default::default()
                }
            })
            .collect())
    }

    async fn get_metadata(
        &self,
        id: &str,
        _: MediaType,
        _: Option<&str>,
    ) -> ProviderResult<MetadataResult> {
        match self {
            Self::Timeout => Err(MetadataError::GatewayTimeout("detail timed out".into())),
            Self::Invalid => Err(MetadataError::BadGateway("invalid payload".into())),
            Self::Cancelled => Err(MetadataError::Cancelled("stopped".into())),
            Self::CancelCatalog => Ok(MetadataResult {
                provider_ids: [("Tmdb".to_owned(), id.to_owned())].into(),
                overview: Some("Committed before catalog cancellation".into()),
                ..Default::default()
            }),
            Self::Poster(_) => Ok(MetadataResult {
                provider_ids: [("Tmdb".to_owned(), id.to_owned())].into(),
                ..Default::default()
            }),
            Self::Tied(..) | Self::ForbiddenFallback => {
                panic!("fetched unconfirmed details for {id}")
            }
        }
    }

    async fn get_episode_catalog(
        &self,
        _: &str,
        _: Option<&str>,
    ) -> ProviderResult<Vec<emby_metadata::provider::EpisodeCatalogEntry>> {
        if matches!(self, Self::CancelCatalog) {
            return Err(MetadataError::Cancelled("catalog cancelled".into()));
        }
        Ok(Vec::new())
    }

    async fn get_images(&self, _: &str, _: MediaType) -> ProviderResult<Vec<RemoteImageResult>> {
        let url = match self {
            Self::Tied(..) | Self::ForbiddenFallback => panic!("requested unconfirmed artwork"),
            Self::Poster(url) => url,
            _ => return Ok(Vec::new()),
        };
        Ok(vec![RemoteImageResult {
            url: url.clone(),
            thumbnail_url: None,
            image_type: "Primary".into(),
            width: None,
            height: None,
            language: None,
            provider_name: self.name().into(),
            rating: None,
            vote_count: None,
        }])
    }
}

#[tokio::test]
#[ignore]
async fn scrape_backoff_skips_automatic_work_but_allows_manual_refresh() -> Result<()> {
    let app = TestApp::spawn().await;
    let pool = &app.state.db;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin, token, _) = app
        .create_and_login_user(pool, &format!("scrape-{suffix}"), true)
        .await;
    let lib = insert_test_library(pool, &format!("history-{suffix}"), "tvshows").await;
    let dir = tempfile::tempdir()?;
    let mut row = empty_media_insert("Local Show".into(), "Series", lib);
    row.path = Some(dir.path().to_string_lossy().into_owned());
    row.is_folder = true;
    row.is_synthetic = true;
    let id = items::insert(pool, &row).await?;
    assert!(tracking::can_catch_up(pool, id).await?);
    assert!(!tracking::can_catch_up(pool, -1).await?);
    let job = ScrapeQueueItem {
        library_id: lib,
        item_id: id,
        item_type: row.item_type,
        name: row.name,
        observed_version_path: row.path.clone(),
        media_path: row.path,
        ..Default::default()
    };
    let jobs = std::slice::from_ref(&job);
    tracking::enqueue_scan_scrapes(pool, jobs).await?;
    let options = ScrapeOptions {
        outbound_policy: emby_metadata::provider::OutboundPolicy::AllowLoopbackForTests,
        ..Default::default()
    };
    let request = || ScrapeRequest {
        item_id: id,
        name: &job.name,
        year: None,
        item_type: &job.item_type,
        sources: &[],
        media_path: Some(dir.path()),
        nfo_path: None,
        image_paths: &[],
        language: "en",
        proxy_url: None,
        options: &options,
    };
    let (_tx, cancel) = tokio::sync::watch::channel(true);
    let cancelled = app
        .state
        .scraping()
        .run(request(), ScrapeMode::Queued, Some(&cancel))
        .await?;
    assert!(cancelled.is_none());
    assert!(tracking::scrape_queue_item_due(pool, id).await?);
    assert!(history(pool, id).await?.attempted_at.is_none());

    let result = app
        .state
        .scraping()
        .run(request(), ScrapeMode::Queued, None)
        .await?;
    assert_eq!(result, Some(ScrapeOutcome::NoMatch));
    let miss = history(pool, id).await?;
    assert_eq!(miss.status.as_deref(), Some("no_match"));
    assert_eq!(
        miss.next_retry_at,
        miss.attempted_at.map(|t| t + Duration::hours(24))
    );
    assert!(!tracking::can_catch_up(pool, id).await?);
    assert_eq!(tracking::scrape_counts(pool, Some(lib)).await?, (0, 0, 1));
    assert_eq!(tracking::enqueue_scan_scrapes(pool, jobs).await?.0, 0);
    for mode in [ScrapeMode::Queued, ScrapeMode::CatchUp] {
        assert!(
            app.state
                .scraping()
                .run(request(), mode, None)
                .await?
                .is_none()
        );
    }
    assert_eq!(history(pool, id).await?.attempted_at, miss.attempted_at);

    let sources = [ScrapeSource {
        name: "TheMovieDb",
        priority: 1,
        provider: &OfflineProvider::Timeout,
    }];
    let failing = ScrapeRequest {
        sources: &sources,
        ..request()
    };
    assert!(app.state.scraping().manual(failing, None).await.is_err());
    let failed = history(pool, id).await?;
    assert_eq!(failed.status.as_deref(), Some("failed"));
    assert_eq!(
        failed.next_retry_at,
        failed.attempted_at.map(|t| t + Duration::minutes(5))
    );
    let error = failed.error.context("redacted error")?;
    assert_eq!(error.chars().count(), 500);
    assert!(error.contains("[REDACTED]"));
    assert!(!error.contains('\0') && !error.contains("private") && !error.contains("hidden"));

    tokio::fs::write(
        dir.path().join("tvshow.nfo"),
        "<tvshow><title>Local Show</title><plot>Local overview</plot></tvshow>",
    )
    .await?;
    let response = app
        .post_auth(&format!("/Items/{id}/Refresh?Recursive=false"), &token)
        .send()
        .await?;
    assert_eq!(response.status(), 204);
    let success = wait_for_status(&app, id, "ok").await?;
    assert!(success.error.is_none() && success.next_retry_at.is_none());
    assert!(tracking::can_catch_up(pool, id).await?);
    verify_queued_sidecar_after_rescan(&app, lib).await?;
    verify_failed_scrape_queue(&app, lib).await?;
    verify_field_locked_replay(&app, lib).await?;
    verify_catalog_cancel_invalidation(&app, lib).await?;
    libraries::delete(pool, lib).await?;
    users::delete(pool, admin).await?;
    Ok(())
}

struct InvalidationCounter(AtomicUsize);

#[async_trait::async_trait]
impl ScrapeHooks for InvalidationCounter {
    async fn settings(&self) -> emby_scraping::settings::ScrapeSettings {
        unreachable!("this test supplies the provider directly")
    }

    async fn invalidate(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    fn identified(&self, _: i64, _: Vec<i64>, _: bool) {}
}

async fn verify_catalog_cancel_invalidation(app: &TestApp, library: i64) -> Result<()> {
    let pool = &app.state.db;
    let ids = json!({"Tmdb": unique_tmdb_id().to_string()});
    let mut job = synthetic_show(pool, library, ids.clone()).await?;
    job.image_paths.clear();
    job.replace_local_image_paths.clear();
    tracking::enqueue_scan_scrapes(pool, std::slice::from_ref(&job)).await?;
    let original = tracking::queue_row_snapshot(pool, job.item_id)
        .await?
        .context("queued series")?;
    let mut service = app.state.scraping();
    let counter = Arc::new(InvalidationCounter(AtomicUsize::new(0)));
    service.hooks = counter.clone();
    let sources = [ScrapeSource {
        name: "TheMovieDb",
        priority: 1,
        provider: &OfflineProvider::CancelCatalog,
    }];
    let options = ScrapeOptions {
        image_fetchers_configured: true,
        ..Default::default()
    };
    let request = ScrapeRequest {
        item_id: job.item_id,
        name: &job.name,
        year: None,
        item_type: "Series",
        sources: &sources,
        media_path: None,
        nfo_path: None,
        image_paths: &[],
        language: "en",
        proxy_url: None,
        options: &options,
    };
    assert!(matches!(
        service.run(request, ScrapeMode::Queued, None).await,
        Err(ScrapeError::Cancelled)
    ));
    let row = items::get_by_id(pool, job.item_id)
        .await?
        .context("committed series")?;
    assert_eq!(row.provider_ids, ids);
    assert_eq!(
        row.overview.as_deref(),
        Some("Committed before catalog cancellation")
    );
    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        tracking::queue_row_snapshot(pool, job.item_id).await?,
        Some(original)
    );
    assert!(history(pool, job.item_id).await?.attempted_at.is_none());
    Ok(())
}

async fn verify_field_locked_replay(app: &TestApp, library: i64) -> Result<()> {
    let pool = &app.state.db;
    let mut job = movie(pool, library, "Field locked", true).await?;
    let id = job.item_id;
    let dir = tempfile::tempdir()?;
    let nfo = dir.path().join("movie.nfo");
    fs::write(
        &nfo,
        format!(
            "<movie><title>Replacement</title><tmdbid>{}</tmdbid></movie>",
            unique_tmdb_id()
        ),
    )
    .await?;
    job.nfo_path = Some(nfo.to_string_lossy().into_owned());
    job.force_title_search = true;
    tracking::enqueue_scan_scrapes(pool, std::slice::from_ref(&job)).await?;
    let queue = QueueSettlement::Queued(tracking::queue_row_snapshot(pool, id).await?);
    let unlocked = observe(pool, id).await?;
    assert_eq!(
        tracking::settle_scrape_attempt(
            pool,
            id,
            ScrapeResult::FieldLocked,
            Some(&unlocked),
            &queue
        )
        .await?,
        SettlementOutcome::SkippedStaleOrSuperseded
    );
    for locked in [true, false] {
        items::update_metadata(
            pool,
            id,
            &items::MediaItemUpdate {
                is_locked: Some(locked),
                locked_fields: Some(json!(["Overview"])),
                ..Default::default()
            },
        )
        .await?;
    }
    let observed = observe(pool, id).await?;
    assert!(!observed.is_locked && !observed.locked_fields.is_empty());
    // Even a fresh identity cannot turn an obsolete full lock into a field lock.
    assert_eq!(
        tracking::settle_scrape_attempt(pool, id, ScrapeResult::Locked, Some(&observed), &queue)
            .await?,
        SettlementOutcome::SkippedStaleOrSuperseded
    );
    assert!(tracking::scrape_queue_item_due(pool, id).await?);
    let options = ScrapeOptions {
        read_local_metadata: true,
        ..Default::default()
    };
    let request = || ScrapeRequest {
        item_id: id,
        name: &job.name,
        year: None,
        item_type: "Movie",
        sources: &[],
        media_path: None,
        nfo_path: None,
        image_paths: &[],
        language: "en",
        proxy_url: None,
        options: &options,
    };
    let service = app.state.scraping();
    assert_eq!(
        service.run(request(), ScrapeMode::Queued, None).await?,
        Some(ScrapeOutcome::SkippedLocked)
    );
    assert_eq!(observe(pool, id).await?, observed);
    assert!(tracking::queue_row_snapshot(pool, id).await?.is_none());
    assert!(!tracking::scrape_queue_item_due(pool, id).await?);
    assert!(
        service
            .run(request(), ScrapeMode::Queued, None)
            .await?
            .is_none()
    );
    Ok(())
}

async fn verify_queued_sidecar_after_rescan(app: &TestApp, lib: i64) -> Result<()> {
    let pool = &app.state.db;
    let mut job = movie(pool, lib, "Sidecar", false).await?;
    let dir = tempfile::tempdir()?;
    let first = dir.path().join("old.nfo");
    let latest = dir.path().join("new.nfo");
    for (path, plot) in [(&first, "old plot"), (&latest, "current plot")] {
        tokio::fs::write(
            path,
            format!("<movie><title>Sidecar</title><plot>{plot}</plot></movie>"),
        )
        .await?;
        job.nfo_path = Some(path.to_string_lossy().into_owned());
        tracking::enqueue_scan_scrapes(pool, std::slice::from_ref(&job)).await?;
    }
    let opts = ScrapeOptions {
        read_local_metadata: true,
        ..Default::default()
    };
    let request = || ScrapeRequest {
        item_id: job.item_id,
        name: &job.name,
        year: None,
        item_type: "Movie",
        sources: &[],
        media_path: None,
        nfo_path: Some(&first),
        image_paths: &[],
        language: "en",
        proxy_url: None,
        options: &opts,
    };
    let service = app.state.scraping();
    let result = service.run(request(), ScrapeMode::Queued, None).await?;
    assert!(matches!(result, Some(ScrapeOutcome::Updated { .. })));
    let saved = items::get_by_id(pool, job.item_id)
        .await?
        .context("movie")?;
    assert_eq!(saved.overview.as_deref(), Some("current plot"));
    assert!(!tracking::scrape_queue_item_due(pool, job.item_id).await?);

    // A regular file cannot contain this NFO. Stage a field lock change
    // invisible to intake, then commit it while the read error is settling.
    job.nfo_path = Some(latest.join("child.nfo").to_string_lossy().into_owned());
    tracking::enqueue_scan_scrapes(pool, std::slice::from_ref(&job)).await?;
    let mut gate = pool.begin().await?;
    let blocker: i32 = sqlx::query_scalar(
        r#"UPDATE media_entities SET locked_fields = '["Name"]'::jsonb
           WHERE id = $1 RETURNING pg_backend_pid()"#,
    )
    .bind(saved.entity_id)
    .fetch_one(&mut *gate)
    .await?;
    let (scraped, edited) = tokio::join!(
        service.run(request(), ScrapeMode::Queued, None),
        async move {
            wait_for_blocked_query(&mut gate, blocker).await?;
            gate.commit().await?;
            Ok::<_, anyhow::Error>(())
        }
    );
    edited?;
    assert_eq!(scraped?, Some(ScrapeOutcome::SkippedLocked));
    assert_eq!(
        history(pool, job.item_id).await?.status.as_deref(),
        Some("ok")
    );
    assert!(tracking::scrape_queue_item_due(pool, job.item_id).await?);
    let snap = tracking::queue_row_snapshot(pool, job.item_id).await?;
    tracking::settle_scrape_attempt(
        pool,
        job.item_id,
        ScrapeResult::FieldLocked,
        None,
        &QueueSettlement::Queued(snap),
    )
    .await?;
    Ok(())
}

struct PosterFixture {
    url: String,
    requests: Arc<AtomicUsize>,
    png: Vec<u8>,
    _server: tokio::task::JoinSet<std::io::Result<()>>,
}

async fn serve_poster(block_directory: Option<PathBuf>) -> Result<PosterFixture> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let png = STANDARD.decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC"
    )?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/poster.png", listener.local_addr()?);
    let requests = Arc::new(AtomicUsize::new(0));
    let count = requests.clone();
    let bytes = png.clone();
    let router = axum::Router::new().route(
        "/poster.png",
        axum::routing::get(move || async move {
            // The scraper has read the original NFO but has not yet exported either file.
            if count.fetch_add(1, Ordering::Relaxed) == 0
                && let Some(dir) = block_directory
            {
                fs::rename(&dir, dir.with_extension("saved")).await.unwrap();
                fs::write(dir, b"blocked").await.unwrap();
            }
            ([("content-type", "image/png")], bytes)
        }),
    );
    let mut server = tokio::task::JoinSet::new();
    server.spawn(axum::serve(listener, router).into_future());
    Ok(PosterFixture {
        url,
        requests,
        png,
        _server: server,
    })
}

async fn verify_failed_scrape_queue(app: &TestApp, lib: i64) -> Result<()> {
    // Only this connection sees the injected serialization failure. Other
    // tests and the HTTP server continue to use the real images table.
    let mut service = app.state.scraping();
    service.db = crate::common::test_pool_with_size(1).await;
    let pool = &service.db;
    for ddl in [
        "CREATE TEMP TABLE images (LIKE public.images INCLUDING ALL)",
        "CREATE FUNCTION pg_temp.fail_image() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'poster write failed' USING ERRCODE = '40001'; END; $$",
        "CREATE TRIGGER fail_image BEFORE INSERT ON pg_temp.images
             FOR EACH ROW EXECUTE FUNCTION pg_temp.fail_image()",
    ] {
        sqlx::query(ddl).execute(pool).await?;
    }
    let poster = serve_poster(None).await?;

    let item = movie(pool, lib, "Detail failure", true).await?;
    let id = item.item_id;
    let jobs = std::slice::from_ref(&item);
    assert_eq!(tracking::enqueue_scan_scrapes(pool, jobs).await?.0, 1);
    let options = ScrapeOptions {
        outbound_policy: emby_metadata::provider::OutboundPolicy::AllowLoopbackForTests,
        ..Default::default()
    };
    for provider in [
        OfflineProvider::Cancelled,
        OfflineProvider::Timeout,
        OfflineProvider::Poster(poster.url),
        OfflineProvider::Invalid,
    ] {
        let sources = [ScrapeSource {
            name: "TheMovieDb",
            priority: 1,
            provider: &provider,
        }];
        let request = ScrapeRequest {
            item_id: id,
            name: &item.name,
            year: item.production_year,
            item_type: "Movie",
            sources: &sources,
            media_path: None,
            nfo_path: None,
            image_paths: &[],
            language: "en",
            proxy_url: None,
            options: &options,
        };
        assert!(
            service
                .run(request, ScrapeMode::Queued, None)
                .await
                .is_err()
        );
        let state = history(pool, id).await?;
        match provider {
            OfflineProvider::Cancelled => {
                assert!(state.attempted_at.is_none());
                assert!(tracking::scrape_queue_item_due(pool, id).await?);
                continue;
            }
            OfflineProvider::Timeout | OfflineProvider::Poster(_) => {
                let failure = if matches!(provider, OfflineProvider::Poster(_)) {
                    "poster write failed"
                } else {
                    "detail timed out"
                };
                assert_eq!(
                    state.next_retry_at,
                    state.attempted_at.map(|t| t + Duration::minutes(5))
                );
                assert!(state.error.as_deref().is_some_and(|s| s.contains(failure)));
                assert_eq!(tracking::scrape_counts(pool, Some(lib)).await?, (1, 1, 0));
            }
            OfflineProvider::Invalid => {
                assert!(state.next_retry_at.is_none());
                assert!(
                    state
                        .error
                        .as_deref()
                        .is_some_and(|s| s.contains("invalid payload"))
                );
                assert_eq!(tracking::scrape_counts(pool, Some(lib)).await?, (0, 1, 0));
            }
            OfflineProvider::CancelCatalog
            | OfflineProvider::Tied(..)
            | OfflineProvider::ForbiddenFallback => unreachable!(),
        }
        assert_eq!(state.status.as_deref(), Some("failed"));
        assert!(!tracking::can_catch_up(pool, id).await?);
        assert!(!tracking::scrape_queue_item_due(pool, id).await?);
        assert_eq!(tracking::enqueue_scan_scrapes(pool, jobs).await?.0, 0);
        assert_eq!(
            tracking::retry_failed_scrapes(pool, Some(lib), Some("failed")).await?,
            1
        );
        assert!(tracking::scrape_queue_item_due(pool, id).await?);
    }
    Ok(())
}

#[tokio::test]
#[ignore]
async fn scrape_sidecar_write_failures_recover_without_repeating_downloads() -> Result<()> {
    let app = TestApp::spawn().await;
    let (admin, token, _) = app
        .create_and_login_user(&app.state.db, &format!("sidecar-{}", Uuid::new_v4()), true)
        .await;
    for save_nfo in [true, false] {
        verify_sidecar_recovery(&app, &token, save_nfo).await?;
    }
    users::delete(&app.state.db, admin).await?;
    Ok(())
}

async fn verify_sidecar_recovery(app: &TestApp, token: &str, save_nfo: bool) -> Result<()> {
    let pool = &app.state.db;
    // Set only for the isolated drill with a dedicated 64 KiB tmpfs. Normal
    // CI simulates an unavailable directory at the same point in the scrape.
    let mount = std::env::var_os("LINLANG_TEST_SIDECAR_DIR");
    let root = match &mount {
        Some(path) => tempfile::tempdir_in(path)?,
        None => tempfile::tempdir()?,
    };
    let dir = root.path().join("movie");
    fs::create_dir(&dir).await?;
    let media = dir.join("Film.mkv");
    let original = "<movie><title>Film</title><custom>keep</custom></movie>";
    fs::write(&media, b"original video").await?;
    fs::write(dir.join("Film.nfo"), original).await?;
    let filler = root.path().join("filler");
    if mount.is_some() {
        let error = fs::write(&filler, vec![0u8; 128 * 1024]).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::StorageFull);
    }
    let poster = serve_poster(mount.is_none().then(|| dir.clone())).await?;
    let opts = json!({
        "SaveLocalMetadata": save_nfo,
        "SaveArtworkIntoMediaFolders": !save_nfo,
    });
    let lib = libraries::insert(
        pool,
        &Uuid::new_v4().to_string(),
        "movies",
        &json!([root.path()]),
        &opts,
    )
    .await?;
    let tmdb = unique_tmdb_id().to_string();
    let mut row = empty_media_insert("Film".into(), "Movie", lib);
    row.path = Some(media.to_string_lossy().into_owned());
    row.provider_ids = json!({"Tmdb": tmdb});
    row.overview = Some("Keep this synopsis".into());
    let id = items::insert(pool, &row).await?;
    let entity = items::entity_id_for_version(pool, id)
        .await?
        .context("entity")?;
    let job = ScrapeQueueItem {
        library_id: lib,
        item_id: id,
        name: row.name,
        item_type: row.item_type,
        observed_version_path: row.path.clone(),
        media_path: row.path,
        ..Default::default()
    };
    assert_eq!(tracking::enqueue_scan_scrapes(pool, &[job]).await?.0, 1);
    let sources = [ScrapeSource {
        name: "TheMovieDb",
        priority: 1,
        provider: &OfflineProvider::Poster(poster.url),
    }];
    // Missing Primary forces the first scrape. Only artwork copy failure
    // occurs before the metadata commit and remains a failed job.
    let mut options = ScrapeOptions::from_library_options(&opts, "Movie");
    options.reuse_existing_canonical = true;
    options.outbound_policy = emby_metadata::provider::OutboundPolicy::AllowLoopbackForTests;
    let service = app.state.scraping();
    let request = || ScrapeRequest {
        item_id: id,
        name: "Film",
        year: None,
        item_type: "Movie",
        sources: &sources,
        media_path: Some(&media),
        nfo_path: None,
        image_paths: &[],
        language: "en",
        proxy_url: None,
        options: &options,
    };
    let run = || service.run(request(), ScrapeMode::Queued, None);
    let result = run().await;
    let state = history(pool, id).await?;
    if save_nfo {
        assert!(matches!(result?, Some(ScrapeOutcome::Updated { .. })));
        assert_eq!(state.status.as_deref(), Some("ok"));
        assert!(state.error.is_none());
        assert!(tracking::queue_row_snapshot(pool, id).await?.is_none());
    } else {
        assert!(result.is_err());
        assert_eq!(state.status.as_deref(), Some("failed"));
        let error = state.error.context("artwork write error")?;
        assert!(error.contains("artwork"), "{error}");
        if mount.is_some() {
            assert!(error.contains("os error 28"), "{error}");
        }
    }
    assert_eq!(poster.requests.load(Ordering::Relaxed), 1);
    if mount.is_some() {
        fs::remove_file(filler).await?;
    } else {
        assert_eq!(fs::read(&dir).await?, b"blocked");
        fs::remove_file(&dir).await?;
        fs::rename(dir.with_extension("saved"), &dir).await?;
    }
    assert!(state.next_retry_at.is_none());
    assert_eq!(
        tracking::scrape_counts(pool, Some(lib)).await?,
        (0, i64::from(!save_nfo), 0)
    );
    assert!(run().await?.is_none());
    assert_eq!(fs::read_to_string(dir.join("Film.nfo")).await?, original);
    assert_eq!(fs::read(&media).await?, b"original video");
    let mut entries = fs::read_dir(&dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        assert!(entry.file_name() == "Film.nfo" || entry.file_name() == "Film.mkv");
    }
    let primary = || images::get_owner_image(pool, "Entity", entity, "Primary", 0);
    let stored = primary().await?.context("stored poster")?;
    assert_eq!(fs::read(&stored.path).await?, poster.png);

    let retry: Value = app
        .post_auth("/Linlang/Metadata/RetryFailed", token)
        .json(&json!({"LibraryId": lib.to_string(), "IssueFilter": "failed"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    if save_nfo {
        // A post-commit NFO export is not a failed metadata job. Only an
        // explicit refresh should run again once the directory is writable.
        assert_eq!(retry["EnqueuedCount"], 0);
        assert!(run().await?.is_none());
        let manual = ScrapeOptions {
            reuse_existing_canonical: false,
            ..options.clone()
        };
        service
            .manual(
                ScrapeRequest {
                    options: &manual,
                    ..request()
                },
                None,
            )
            .await?;
    } else {
        assert_eq!(retry["EnqueuedCount"], 1);
        assert!(run().await?.is_some());
    }
    assert!(run().await?.is_none());
    let state = history(pool, id).await?;
    assert_eq!(state.status.as_deref(), Some("ok"));
    assert!(state.error.is_none() && state.next_retry_at.is_none());
    assert_eq!(tracking::scrape_counts(pool, Some(lib)).await?, (0, 0, 0));
    assert_eq!(poster.requests.load(Ordering::Relaxed), 1);
    assert_eq!(primary().await?.context("reused poster")?.id, stored.id);
    let saved = items::get_by_id(pool, id).await?.context("movie")?;
    assert_eq!(saved.entity_id, entity);
    assert_eq!(saved.overview.as_deref(), Some("Keep this synopsis"));
    let nfo = fs::read_to_string(dir.join("Film.nfo")).await?;
    if save_nfo {
        assert!(
            nfo.contains("<custom>keep</custom>") && nfo.contains(&tmdb),
            "{nfo}"
        );
        assert!(!fs::try_exists(dir.join("poster.png")).await?);
    } else {
        assert_eq!(nfo, original);
        assert_eq!(fs::read(dir.join("poster.png")).await?, poster.png);
    }
    libraries::delete(pool, lib).await?;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn scrape_batches_resume_after_enqueue_and_settlement_interruptions() {
    crate::common::with_isolated_app(|app, pool| async move {
        check_batch_replay(app, pool).await.unwrap();
    })
    .await;
}

async fn check_batch_replay(app: TestApp, pool: PgPool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    for index in 0..257 {
        let name = format!("Film{index:03}");
        let nfo = format!("<movie><title>{name}</title><plot>Recovered {index}</plot></movie>");
        fs::write(dir.path().join(format!("{name}.mkv")), b"fixture").await?;
        fs::write(dir.path().join(format!("{name}.nfo")), nfo).await?;
    }
    let lib = libraries::insert(
        &pool,
        "Restart",
        "movies",
        &json!([dir.path()]),
        &json!({
            "LinlangRefreshMetadataDuringLibraryScan": true,
            "LinlangExtractMediaInfoDuringLibraryScan": false,
            "LocalMetadataReaderOrder": ["Nfo"],
            "TypeOptions": [{"Type":"Movie", "MetadataFetchers":[], "ImageFetchers":[]}]
        }),
    )
    .await?;
    // Check the checkpoint at the first INSERT, before error handling can
    // run. Reject the next statement only after the first page has committed.
    sqlx::query(
        "CREATE FUNCTION check_enqueue() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
            IF NOT EXISTS (SELECT FROM server_settings
                           WHERE key = 'indexing.interrupted_libraries' AND value <> '{}') THEN
                RAISE EXCEPTION 'missing recovery checkpoint';
            END IF;
            IF EXISTS (SELECT FROM metadata_scrape_queue) THEN
                RAISE EXCEPTION 'interrupt_batch';
            END IF;
            RETURN NULL;
         END $$;",
    )
    .execute(&pool)
    .await?;
    sqlx::query(
        "CREATE TRIGGER stop_enqueue BEFORE INSERT ON metadata_scrape_queue
         FOR EACH STATEMENT EXECUTE FUNCTION check_enqueue();",
    )
    .execute(&pool)
    .await?;
    let indexer = app.state.indexer();
    let scan = || {
        emby_app::indexing::run_library_scan(&indexer, Some(lib), None, false, false, None, None)
    };
    let service = app.state.scraping();
    let mut wake = std::pin::pin!(service.notify.notified());
    assert!(futures_util::poll!(&mut wake).is_pending());
    let error = scan().await.unwrap_err();
    assert!(
        format!("{error:#}").contains("interrupt_batch"),
        "{error:#}"
    );
    assert!(futures_util::poll!(&mut wake).is_ready());
    let interrupted = || emby_db::repo::settings::get(&pool, "indexing.interrupted_libraries");
    let plan: Value = serde_json::from_str(&interrupted().await?.context("recovery plan")?)?;
    assert_eq!(plan, json!({(lib.to_string()): []}));
    assert!(
        libraries::get_by_id(&pool, lib)
            .await?
            .context("library")?
            .last_scan_at
            .is_none()
    );
    sqlx::query("DROP TRIGGER stop_enqueue ON metadata_scrape_queue")
        .execute(&pool)
        .await?;
    verify_batch_settlement(&pool, &app.state.db).await?;
    // Rebuild the plan from the files, with no access to the failed in-memory work.
    scan().await?;
    assert_eq!(interrupted().await?.as_deref(), Some("{}"));
    assert_eq!(tracking::scrape_counts(&pool, Some(lib)).await?, (0, 0, 0));
    let recovered: i64 = sqlx::query_scalar("SELECT COUNT(DISTINCT overview) FROM media_entities WHERE library_id=$1 AND scrape_status='ok'")
        .bind(lib).fetch_one(&pool).await?;
    assert_eq!(recovered, 257);
    Ok(())
}

async fn verify_batch_settlement(pool: &PgPool, reopened: &PgPool) -> Result<()> {
    let candidates = tracking::list_resume_candidates(pool, 1000, &[], &[]).await?;
    let mut due = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let (item, _) = tracking::due_scrape_queue_item_with_snapshot(pool, candidate.item_id)
            .await?
            .context("due item")?;
        due.push(item);
    }
    assert_eq!(due.len(), 256);
    assert!(due.iter().all(|job| job.is_new));
    let rows = || {
        sqlx::query_as::<_, (i64, String)>(
            "SELECT version_id, xmin::text FROM metadata_scrape_queue ORDER BY version_id",
        )
        .fetch_all(reopened)
    };
    let committed = rows().await?;
    tracking::enqueue_scan_scrapes(pool, &due).await?;
    assert!(
        rows().await? == committed,
        "an unchanged batch must not be rewritten"
    );

    // Force the history write to fail after the queue DELETE in the same transaction.
    let id = due[0].item_id;
    sqlx::query(
        "ALTER TABLE media_entities ADD CONSTRAINT interrupt_settle CHECK (scrape_status IS NULL)",
    )
    .execute(pool)
    .await?;
    let snap = tracking::queue_row_snapshot(pool, id).await?;
    let error = tracking::settle_scrape_attempt(
        pool,
        id,
        tracking::ScrapeResult::Ok,
        None,
        &QueueSettlement::Queued(snap),
    )
    .await
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("interrupt_settle"),
        "{error:#}"
    );
    assert!(tracking::scrape_queue_item_due(reopened, id).await?);
    assert!(history(reopened, id).await?.status.is_none());
    sqlx::query("ALTER TABLE media_entities DROP CONSTRAINT interrupt_settle")
        .execute(reopened)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn scrape_queue_retains_paths_and_retry_budget_until_expiry_or_completion() -> Result<()> {
    let pool = test_pool().await;
    let lib = insert_test_library(&pool, &Uuid::new_v4().to_string(), "movies").await;
    let mut job = movie(&pool, lib, "Durable", false).await?;
    job.nfo_path = Some("/media/Durable.nfo".into());
    job.image_paths = vec!["/media/海报.jpg".into()];
    job.force_title_search = true;
    job.is_new = true;
    let id = job.item_id;
    let jobs = std::slice::from_ref(&job);
    tracking::enqueue_scan_scrapes(&pool, jobs).await?;
    tracking::enqueue_scan_scrapes(&pool, jobs).await?;
    assert_eq!(tracking::scrape_counts(&pool, Some(lib)).await?, (1, 0, 0));
    let reopened = test_pool_with_size(1).await;
    reopened.acquire().await?.clear_cached_statements().await?;
    let target = tracking::scrape_target(&reopened, id)
        .await?
        .context("scrape target")?;
    assert_eq!(target.library_id, lib);
    assert_eq!(target.item_type, "Movie");
    assert!(!target.is_locked);
    let options = item_library_options(&reopened, id)
        .await?
        .context("movie library options")?;
    assert_eq!(options["ContentType"], "movies");
    let reads: Vec<String> = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements
         WHERE statement LIKE '%media_versions%' AND statement NOT LIKE '%pg_prepared_statements%'",
    )
    .fetch_all(&reopened)
    .await?;
    assert_eq!(reads.len(), 2);
    for sql in reads {
        for field in [
            "catalog_entries",
            "media_streams",
            "media_sources",
            "chapters",
        ] {
            assert!(!sql.contains(field), "scrape lookup fetched {field}");
        }
    }
    let candidates = tracking::list_resume_candidates(&reopened, 1000, &[], &[]).await?;
    assert!(candidates.iter().any(|item| item.item_id == id));
    let (saved, _) = tracking::due_scrape_queue_item_with_snapshot(&reopened, id)
        .await?
        .context("due job")?;
    assert_eq!(saved.nfo_path, job.nfo_path);
    assert_eq!(saved.image_paths, job.image_paths);
    assert!(saved.is_new && saved.force_title_search);
    assert!(tracking::scrape_counts(&reopened, None).await?.0 > 0);

    let snap = tracking::queue_row_snapshot(&pool, id).await?;
    tracking::settle_scrape_attempt(
        &pool,
        id,
        tracking::ScrapeResult::RetryableFailure("token=hidden\0"),
        None,
        &QueueSettlement::Queued(snap),
    )
    .await?;
    assert_eq!(tracking::enqueue_scan_scrapes(&pool, jobs).await?.0, 0);
    assert!(!tracking::scrape_queue_item_due(&reopened, id).await?);
    let (attempts, last_error): (i32, String) = sqlx::query_as(
        "SELECT attempts, last_error FROM metadata_scrape_queue WHERE version_id = $1",
    )
    .bind(id)
    .fetch_one(&reopened)
    .await?;
    assert_eq!(attempts, 1);
    assert!(!last_error.contains("hidden") && !last_error.contains('\0'));
    let entity = items::entity_id_for_version(&pool, id)
        .await?
        .context("entity")?;
    assert_eq!(target.entity_id, entity);
    for (attempt, minutes) in [5, 15, 60, 360, 1440].into_iter().enumerate() {
        let failed = history(&pool, id).await?;
        assert_eq!(
            failed.next_retry_at,
            failed.attempted_at.map(|t| t + Duration::minutes(minutes))
        );
        let queued: (i32, chrono::DateTime<Utc>) = sqlx::query_as(
            "SELECT attempts, next_retry_at FROM metadata_scrape_queue WHERE version_id = $1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(queued.0 as usize, attempt + 1);
        assert_eq!(Some(queued.1), failed.next_retry_at);
        let snap = tracking::queue_row_snapshot(&pool, id).await?;
        tracking::settle_scrape_attempt(
            &pool,
            id,
            tracking::ScrapeResult::RetryableFailure("offline"),
            None,
            &QueueSettlement::Queued(snap),
        )
        .await?;
    }
    let terminal = history(&pool, id).await?;
    assert_eq!(terminal.status.as_deref(), Some("failed"));
    assert!(terminal.next_retry_at.is_none());
    assert!(!tracking::can_catch_up(&pool, id).await?);
    assert_eq!(tracking::enqueue_scan_scrapes(&pool, jobs).await?.0, 0);
    assert_eq!(tracking::scrape_counts(&pool, Some(lib)).await?, (0, 1, 0));
    assert_eq!(
        tracking::retry_failed_scrapes(&pool, Some(lib), Some("failed")).await?,
        1
    );
    assert!(tracking::scrape_queue_item_due(&pool, id).await?);
    let snap = tracking::queue_row_snapshot(&pool, id).await?;
    tracking::settle_scrape_attempt(
        &pool,
        id,
        tracking::ScrapeResult::RetryableFailure("after manual retry"),
        None,
        &QueueSettlement::Queued(snap),
    )
    .await?;
    let restarted = history(&pool, id).await?;
    assert_eq!(
        restarted.next_retry_at,
        restarted.attempted_at.map(|t| t + Duration::minutes(5))
    );
    let snap = tracking::queue_row_snapshot(&pool, id).await?;
    tracking::settle_scrape_attempt(
        &pool,
        id,
        tracking::ScrapeResult::Ok,
        None,
        &QueueSettlement::Queued(snap),
    )
    .await?;
    let state = history(&pool, id).await?;
    assert!(state.error.is_none() && state.next_retry_at.is_none());
    tracking::enqueue_scan_scrapes(&pool, jobs).await?;
    let snap = tracking::queue_row_snapshot(&pool, id).await?;
    tracking::settle_scrape_attempt(
        &pool,
        id,
        tracking::ScrapeResult::Ok,
        None,
        &QueueSettlement::Queued(snap),
    )
    .await?;
    assert_eq!(tracking::scrape_counts(&pool, Some(lib)).await?, (0, 0, 0));
    tracking::enqueue_scan_scrapes(&pool, jobs).await?;
    libraries::delete(&pool, lib).await?;
    assert!(tracking::scrape_target(&reopened, id).await?.is_none());
    assert!(item_library_options(&reopened, id).await?.is_none());
    assert_eq!(tracking::scrape_counts(&pool, Some(lib)).await?, (0, 0, 0));
    let library = insert_test_library(&pool, &Uuid::new_v4().to_string(), "mixed").await;
    verify_superseded_success(&pool, library).await?;
    verify_competing_sibling(&pool, library).await?;
    verify_superseded_rebind(&pool, library).await?;
    verify_secondary_artwork(&pool).await?;
    for coalesced in [false, true] {
        verify_synthetic_transfer(&pool, library, coalesced).await?;
    }
    libraries::delete(&pool, library).await?;
    Ok(())
}

async fn observe(pool: &PgPool, version: i64) -> Result<ObservedScrapeIdentity> {
    let row = items::get_by_id(pool, version)
        .await?
        .context("observe version")?;
    let target = tracking::scrape_target(pool, version)
        .await?
        .context("observe scrape target")?;
    Ok(ObservedScrapeIdentity::from_row(&row)?.with_scrape_target(target))
}

enum LockGate {
    Version(i64),
    Queue(i64),
}

// The first operation must hold the entity while blocked on the gated row.
// Start the second only then, and prove it waits on the first backend before
// releasing the gate. No query is cancelled to break contention.
async fn contend_on_owner<A, B>(
    pool: &PgPool,
    gate: LockGate,
    first: impl Future<Output = emby_db::DbResult<A>>,
    second: impl Future<Output = emby_db::DbResult<B>>,
) -> Result<(A, B)> {
    let mut tx = pool.begin().await?;
    let blocker: i32 = match gate {
        LockGate::Version(id) => {
            sqlx::query_scalar(
                "SELECT pg_backend_pid() FROM media_versions WHERE id = $1 FOR UPDATE",
            )
            .bind(id)
            .fetch_one(&mut *tx)
            .await?
        }
        LockGate::Queue(id) => sqlx::query_scalar(
            "SELECT pg_backend_pid() FROM metadata_scrape_queue WHERE version_id = $1 FOR UPDATE",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await?,
    };
    let (ready, waiting) = tokio::sync::oneshot::channel();
    let release = async move {
        let (writer, _) = wait_for_blocked_query(&mut tx, blocker).await?;
        ready
            .send(())
            .map_err(|_| anyhow::anyhow!("second operation stopped"))?;
        let (_, query) = wait_for_blocked_query(&mut tx, writer).await?;
        anyhow::ensure!(
            query.contains("media_entities"),
            "unexpected lock waiter: {query}"
        );
        tx.rollback().await?;
        Ok::<_, anyhow::Error>(())
    };
    let follower = async move {
        waiting.await?;
        Ok::<_, anyhow::Error>(second.await?)
    };
    let (writer, follower, released) = tokio::join!(first, follower, release);
    released?;
    Ok((writer?, follower?))
}

async fn race_settlements(
    pool: &PgPool,
    observed: &ObservedScrapeIdentity,
    newer_result: ScrapeResult<'_>,
    older: QueueSettlement,
) -> Result<()> {
    let version = observed.version_id;
    let snapshot = tracking::queue_row_snapshot(pool, version)
        .await?
        .context("pending row")?;
    let newer = QueueSettlement::Queued(Some(snapshot));
    let (writer, stale) = contend_on_owner(
        pool,
        LockGate::Queue(version),
        tracking::settle_scrape_attempt(pool, version, newer_result, Some(observed), &newer),
        tracking::settle_scrape_attempt(pool, version, ScrapeResult::Ok, Some(observed), &older),
    )
    .await?;
    assert_eq!(writer, SettlementOutcome::Settled);
    assert_eq!(stale, SettlementOutcome::SkippedStaleOrSuperseded);
    // Isolate the owned-row guard from the separate history check.
    let fresh = observe(pool, version).await?;
    assert_eq!(
        tracking::settle_scrape_attempt(pool, version, ScrapeResult::Ok, Some(&fresh), &newer)
            .await?,
        SettlementOutcome::SkippedStaleOrSuperseded
    );
    Ok(())
}

async fn verify_superseded_success(pool: &PgPool, library: i64) -> Result<()> {
    let job = movie(pool, library, "Concurrent", false).await?;
    let id = job.item_id;
    tracking::enqueue_scan_scrapes(pool, &[job]).await?;
    let observed = observe(pool, id).await?;
    race_settlements(
        pool,
        &observed,
        ScrapeResult::RetryableFailure("new failure"),
        QueueSettlement::Manual(tracking::queue_row_snapshot(pool, id).await?),
    )
    .await?;
    let failed = history(pool, id).await?;
    assert_eq!(failed.status.as_deref(), Some("failed"));
    assert_eq!(failed.error.as_deref(), Some("new failure"));
    assert_eq!(
        failed.next_retry_at,
        Some(failed.attempted_at.context("attempt")? + Duration::minutes(5))
    );
    assert_eq!(
        tracking::queue_row_snapshot(pool, id)
            .await?
            .context("retry")?
            .attempts,
        1
    );

    let observed = observe(pool, id).await?;
    race_settlements(
        pool,
        &observed,
        ScrapeResult::NeedsConfirmation("new tie"),
        QueueSettlement::Manual(tracking::queue_row_snapshot(pool, id).await?),
    )
    .await?;
    assert!(tracking::queue_row_snapshot(pool, id).await?.is_none());
    let pending = history(pool, id).await?;
    assert_eq!(pending.status.as_deref(), Some("needs_confirmation"));
    assert_eq!(pending.error.as_deref(), Some("new tie"));
    assert!(pending.next_retry_at.is_none());

    let edit = |ids| items::MediaItemUpdate {
        name: Some("Edited".into()),
        provider_ids: Some(ids),
        replace_provider_ids: true,
        clear_needs_confirmation_on_provider_change: true,
        ..Default::default()
    };
    for invalid in [
        json!({"Tmdb": "1396:1"}),
        json!({"Tmdb": "123", "Tvdb": "0"}),
    ] {
        assert!(matches!(
            items::update_metadata(pool, id, &edit(invalid)).await,
            Err(emby_db::DbError::ValidationError(_))
        ));
    }
    let row = items::get_by_id(pool, id).await?.context("movie")?;
    assert_eq!(row.name, "Concurrent");
    assert_eq!(row.provider_ids, json!({}));
    items::update_metadata(pool, id, &edit(json!({"Custom": "case:Sensitive"}))).await?;
    assert_eq!(history(pool, id).await?.error, pending.error);
    items::update_metadata(
        pool,
        id,
        &edit(json!({"Tmdb": unique_tmdb_id().to_string()})),
    )
    .await?;
    assert!(history(pool, id).await?.status.is_none());
    Ok(())
}

async fn verify_superseded_rebind(pool: &PgPool, library: i64) -> Result<()> {
    let ids = json!({"Tmdb": unique_tmdb_id().to_string()});
    let source = synthetic_show(pool, library, json!({})).await?;
    let target = synthetic_show(pool, library, ids.clone()).await?;
    let to = target.item_id;
    let prior = observe(pool, source.item_id).await?;
    assert!(
        tracking::queue_row_snapshot(pool, source.item_id)
            .await?
            .is_none()
    );
    tracking::enqueue_scan_scrapes(pool, &[target]).await?;
    let bound = items::MediaItemUpdate {
        provider_ids: Some(ids),
        ..Default::default()
    }
    .bind_scraped_if_unchanged(pool, &prior, false)
    .await?
    .context("rebind")?;
    assert_eq!(bound.write.version_id, to);
    assert_eq!(bound.transferred_queue, TransferredScrapeQueue::None);
    let observed = bound.post_bind_snapshot;
    assert_eq!(observed.scrape_state, Some(EntityScrapeState::default()));
    race_settlements(
        pool,
        &observed,
        ScrapeResult::PermanentFailure("terminal"),
        QueueSettlement::Manual(None),
    )
    .await?;
    assert!(tracking::queue_row_snapshot(pool, to).await?.is_none());
    let state = history(pool, to).await?;
    assert_eq!(state.status.as_deref(), Some("failed"));
    assert_eq!(state.error.as_deref(), Some("terminal"));
    assert!(state.next_retry_at.is_none());
    let live = observe(pool, to).await?;
    assert!(
        observed
            .clone()
            .with_scrape_state(state)
            .matches_live(&live)
    );
    assert!(!observed.matches_live(&live));
    Ok(())
}

async fn verify_competing_sibling(pool: &PgPool, library: i64) -> Result<()> {
    let first = movie(pool, library, "Original", true).await?;
    let id = first.item_id;
    let sibling = movie(pool, library, "Sibling", false).await?;
    items::update_metadata(
        pool,
        sibling.item_id,
        &items::MediaItemUpdate {
            provider_ids: items::get_provider_ids_for_version(pool, id).await?,
            ..Default::default()
        },
    )
    .await?;
    let observed = observe(pool, id).await?;
    assert_eq!(
        observe(pool, sibling.item_id).await?.entity_id,
        observed.entity_id
    );
    let sibling_id = sibling.item_id;
    for queue in [QueueSettlement::CatchUp, QueueSettlement::Manual(None)] {
        sqlx::query("DELETE FROM metadata_scrape_queue WHERE version_id = $1")
            .bind(sibling_id)
            .execute(pool)
            .await?;
        assert!(tracking::can_catch_up(pool, id).await?);
        let (enqueued, settled) = contend_on_owner(
            pool,
            LockGate::Version(sibling_id),
            async {
                tracking::enqueue_scan_scrapes(pool, std::slice::from_ref(&sibling))
                    .await
                    .map(|(n, _)| n)
            },
            tracking::settle_scrape_attempt(pool, id, ScrapeResult::Ok, Some(&observed), &queue),
        )
        .await?;
        assert_eq!(enqueued, 1);
        assert_eq!(settled, SettlementOutcome::SkippedStaleOrSuperseded);
        assert!(tracking::scrape_queue_item_due(pool, sibling_id).await?);
    }
    assert!(history(pool, id).await?.attempted_at.is_none());
    assert!(
        tracking::queue_row_snapshot(pool, sibling_id)
            .await?
            .is_some()
    );
    Ok(())
}

async fn synthetic_show(pool: &PgPool, library: i64, ids: Value) -> Result<ScrapeQueueItem> {
    let mut row = empty_media_insert(Uuid::new_v4().to_string(), "Series", library);
    row.is_folder = true;
    row.is_synthetic = true;
    row.path = Some(format!("/media/{library}/{}", row.name));
    row.provider_ids = ids;
    let poster = format!("/media/{library}/{}/poster.jpg", row.name);
    Ok(ScrapeQueueItem {
        item_id: items::insert(pool, &row).await?,
        library_id: library,
        item_type: row.item_type,
        name: row.name,
        observed_version_path: row.path.clone(),
        media_path: row.path,
        image_paths: vec![poster.clone()],
        replace_local_image_paths: vec![poster],
        ..Default::default()
    })
}

async fn verify_synthetic_transfer(pool: &PgPool, library: i64, coalesced: bool) -> Result<()> {
    let ids = json!({"Tmdb": unique_tmdb_id().to_string()});
    let source = synthetic_show(pool, library, json!({})).await?;
    let target = synthetic_show(pool, library, ids.clone()).await?;
    let (from, to) = (source.item_id, target.item_id);
    tracking::enqueue_scan_scrapes(pool, std::slice::from_ref(&source)).await?;
    let original = tracking::queue_row_snapshot(pool, from)
        .await?
        .context("source")?;
    let mut owned = QueueSettlement::Queued(Some(original));
    let observed = observe(pool, from).await?;
    let patch = items::MediaItemUpdate {
        provider_ids: Some(ids),
        ..Default::default()
    };
    let bind = patch.bind_scraped_if_unchanged(pool, &observed, false);
    let bound = if coalesced {
        // A target watcher owns a shared entity lock before the merge begins.
        let (enqueued, bound) = contend_on_owner(
            pool,
            LockGate::Version(to),
            async {
                tracking::enqueue_scan_scrapes(pool, std::slice::from_ref(&target))
                    .await
                    .map(|(n, _)| n)
            },
            bind,
        )
        .await?;
        assert_eq!(enqueued, 1);
        bound
    } else {
        // The merge owns both entities before a target catch-up tries to settle.
        let prior = observe(pool, to).await?;
        let (bound, stale) = contend_on_owner(
            pool,
            LockGate::Queue(from),
            bind,
            tracking::settle_scrape_attempt(
                pool,
                to,
                ScrapeResult::Ok,
                Some(&prior),
                &QueueSettlement::CatchUp,
            ),
        )
        .await?;
        assert_eq!(stale, SettlementOutcome::SkippedStaleOrSuperseded);
        bound
    }
    .context("bind source")?;
    assert_eq!(bound.write.version_id, to);
    let transfer = if coalesced {
        TransferredScrapeQueue::CoalescedIntoExisting { from, to }
    } else {
        TransferredScrapeQueue::MovedUncontested { from, to }
    };
    assert_eq!(bound.transferred_queue, transfer);
    owned.apply_transfer(bound.transferred_queue);
    assert!(tracking::queue_row_snapshot(pool, from).await?.is_none());
    let live = tracking::queue_row_snapshot(pool, to)
        .await?
        .context("transferred row")?;
    assert!(
        live.replace_local_image_paths
            .contains(&source.image_paths[0])
    );
    let settled = tracking::settle_scrape_attempt(
        pool,
        to,
        ScrapeResult::Ok,
        Some(&bound.post_bind_snapshot),
        &owned,
    )
    .await?;
    if coalesced {
        assert!(
            live.replace_local_image_paths
                .contains(&target.image_paths[0])
        );
        assert_eq!(settled, SettlementOutcome::SkippedStaleOrSuperseded);
        assert_eq!(tracking::queue_row_snapshot(pool, to).await?, Some(live));
        assert!(history(pool, to).await?.attempted_at.is_none());
    } else {
        assert_eq!(settled, SettlementOutcome::Settled);
        assert!(tracking::queue_row_snapshot(pool, to).await?.is_none());
        assert_eq!(history(pool, to).await?.status.as_deref(), Some("ok"));
    }
    Ok(())
}

enum IdentifyQueue {
    OnlyTarget,
    Coalesced,
    SourceMetadata,
    SourceWatcher,
}

async fn verify_identification_keeps_watcher(app: &TestApp) -> Result<()> {
    let pool = &app.state.db;
    let library = insert_test_library(pool, &Uuid::new_v4().to_string(), "tvshows").await;
    for scenario in [
        IdentifyQueue::OnlyTarget,
        IdentifyQueue::Coalesced,
        IdentifyQueue::SourceMetadata,
        IdentifyQueue::SourceWatcher,
    ] {
        verify_identification_transfer(app, library, scenario).await?;
    }
    libraries::delete(pool, library).await?;
    Ok(())
}

async fn verify_identification_transfer(
    app: &TestApp,
    library: i64,
    scenario: IdentifyQueue,
) -> Result<()> {
    let pool = &app.state.db;
    let tmdb = unique_tmdb_id().to_string();
    let mut source = synthetic_show(pool, library, json!({})).await?;
    let mut target = synthetic_show(pool, library, json!({"Tmdb": tmdb})).await?;
    let id = target.item_id;
    let from = source.item_id;
    source.image_paths.clear();
    source.replace_local_image_paths.clear();
    target.nfo_path = Some(format!("/media/{library}/{}/tvshow.nfo", target.name));
    if matches!(scenario, IdentifyQueue::SourceWatcher) {
        source.nfo_path = Some(format!("/media/{library}/{}/tvshow.nfo", source.name));
    }
    // A single batch gives both jobs the same deadline, so no timing
    // assumption is needed when comparing the target watcher snapshot.
    let jobs = match scenario {
        IdentifyQueue::OnlyTarget => vec![target],
        IdentifyQueue::Coalesced => vec![source, target],
        IdentifyQueue::SourceMetadata | IdentifyQueue::SourceWatcher => vec![source],
    };
    assert_eq!(
        tracking::enqueue_scan_scrapes(pool, &jobs).await?.0,
        jobs.len() as u64
    );
    let watcher = matches!(
        scenario,
        IdentifyQueue::OnlyTarget | IdentifyQueue::Coalesced
    );
    let mut expected = tracking::queue_row_snapshot(pool, if watcher { id } else { from })
        .await?
        .context("original queue row")?;
    expected.version_id = id;
    let service = app.state.scraping();
    let identification = service
        .identify(from, &json!({}), [("Tmdb", tmdb)].into(), false)
        .await?
        .context("identified source")?;
    assert!(items::get_by_id(pool, from).await?.is_none());
    assert_eq!(
        tracking::queue_row_snapshot(pool, id).await?,
        Some(expected.clone())
    );
    identification.complete(&service).await?;
    let preserved = !matches!(scenario, IdentifyQueue::SourceMetadata);
    assert_eq!(
        tracking::queue_row_snapshot(pool, id).await?,
        preserved.then_some(expected)
    );
    assert_eq!(tracking::scrape_queue_item_due(pool, id).await?, preserved);
    Ok(())
}

const PRIMARY_SHOW: &str = "/media/lib/Root1/Show";
const OTHER_ROOT: &str = "/media/lib/Root2";
const OLD_POSTER: &str = "/media/lib/Root2/Show/poster.jpg";
const NEW_POSTER: &str = "/media/lib/Renamed/Show/poster.jpg";

#[derive(Clone, Copy)]
enum DirectoryEdit {
    Rename,
    Detach,
}

async fn edit_secondary_root(
    pool: &PgPool,
    library: i64,
    edit: DirectoryEdit,
) -> emby_db::DbResult<()> {
    match edit {
        DirectoryEdit::Rename => {
            let changed = items::migrate_renamed_directory_paths_in_roots(
                pool,
                library,
                OTHER_ROOT,
                "/media/lib/Renamed",
            )
            .await?;
            assert!(!changed.conflicted);
            assert_eq!(changed.migrated_count, 0);
        }
        DirectoryEdit::Detach => {
            let tx = emby_db::begin_tx(pool).await?;
            let retained = ["/media/lib/Root1".to_owned()];
            let changed = libraries::update_locked_with_tx(&tx, library, |_| {
                Ok::<_, emby_db::DbError>(Some((Some(json!(retained)), None)))
            })
            .await?;
            assert_eq!(changed, Some(true));
            items::detach_library_root(&tx, library, OTHER_ROOT, &retained, false).await?;
            tx.commit().await?;
        }
    }
    Ok(())
}

async fn verify_secondary_artwork(pool: &PgPool) -> Result<()> {
    for edit in [DirectoryEdit::Rename, DirectoryEdit::Detach] {
        for publish_first in [false, true] {
            let library = insert_test_library(pool, &Uuid::new_v4().to_string(), "tvshows").await;
            let roots = match edit {
                DirectoryEdit::Rename => {
                    json!(["/media/lib/Root1", OTHER_ROOT, "/media/lib/Renamed"])
                }
                DirectoryEdit::Detach => json!(["/media/lib/Root1", OTHER_ROOT]),
            };
            libraries::update_locked_with(pool, library, |_| Ok(Some((Some(roots), None)))).await?;
            verify_secondary_publication(pool, library, edit, publish_first).await?;
            libraries::delete(pool, library).await?;
        }
    }
    Ok(())
}

async fn publish_secondary_poster(
    pool: &PgPool,
    observed: &ObservedScrapeIdentity,
    queue: &QueueSettlement,
    replacements: &[PathBuf],
    tag: &str,
) -> emby_db::DbResult<bool> {
    let staged = [images::StagedImage {
        reused_blob: false,
        image_type: "Primary".into(),
        image_index: 0,
        path: OLD_POSTER.into(),
        tag: tag.into(),
        width: None,
        height: None,
        size: Some(42),
        format: "jpg".into(),
    }];
    Ok(images::publish_local_images(
        pool,
        observed.entity_id,
        Some((observed.version_id, Some(PRIMARY_SHOW))),
        Some(observed),
        Some(queue),
        &staged,
        replacements,
    )
    .await?
    .is_some())
}

async fn verify_secondary_publication(
    pool: &PgPool,
    library: i64,
    edit: DirectoryEdit,
    publish_first: bool,
) -> Result<()> {
    let mut job = synthetic_show(pool, library, json!({})).await?;
    let id = job.item_id;
    items::MediaItemInsert::update_synthetic_version_path(pool, id, PRIMARY_SHOW).await?;
    job.observed_version_path = Some(PRIMARY_SHOW.into());
    job.media_path = Some(PRIMARY_SHOW.into());
    job.image_paths = vec![OLD_POSTER.into()];
    job.replace_local_image_paths.clone_from(&job.image_paths);
    tracking::enqueue_scan_scrapes(pool, &[job]).await?;
    let observed = observe(pool, id).await?;
    let original = tracking::queue_row_snapshot(pool, id)
        .await?
        .context("poster job")?;
    let mut stale = original.clone();
    stale.name.push_str(" before rescan");
    let stale = QueueSettlement::Queued(Some(stale));
    let owned = QueueSettlement::Queued(Some(original));
    let replacements = [PathBuf::from(OLD_POSTER)];
    // Check ownership and replacement authority separately, while the staged
    // file is still listed in the live queue and the slot is vacant.
    assert!(!publish_secondary_poster(pool, &observed, &stale, &replacements, "stale").await?);
    assert!(
        !publish_secondary_poster(
            pool,
            &observed,
            &owned,
            &[PathBuf::from(NEW_POSTER)],
            "wrong replacement"
        )
        .await?
    );
    let publish = publish_secondary_poster(pool, &observed, &owned, &replacements, "secondary");
    let change = edit_secondary_root(pool, library, edit);
    let gate = LockGate::Queue(id);
    // Start with no images. Only the pending secondary paths can identify
    // this owner before the first publication reaches its slot insert.
    let published = if publish_first {
        contend_on_owner(pool, gate, publish, change).await?.0
    } else {
        contend_on_owner(pool, gate, change, publish).await?.1
    };
    assert_eq!(published, publish_first);
    let current = items::get_by_id(pool, id)
        .await?
        .context("surviving series")?;
    assert_eq!(current.path.as_deref(), Some(PRIMARY_SHOW));
    assert!(observed.matches_media_row(&current)?);
    let live = tracking::queue_row_snapshot(pool, id)
        .await?
        .context("updated queue")?;
    let expected = match edit {
        DirectoryEdit::Rename => vec![NEW_POSTER.to_owned()],
        DirectoryEdit::Detach => Vec::new(),
    };
    assert_eq!(live.image_paths, expected);
    assert_eq!(live.replace_local_image_paths, expected);
    // A stale snapshot, a current snapshot with an obsolete path, and lost
    // ownership must all reject a different tag for the old file.
    for queue in [
        owned,
        QueueSettlement::Queued(Some(live)),
        QueueSettlement::Queued(None),
    ] {
        assert!(!publish_secondary_poster(pool, &observed, &queue, &replacements, "late").await?);
        assert!(!publish_secondary_poster(pool, &observed, &queue, &[], "unlisted").await?);
    }
    let image = images::get_owner_image(pool, "Entity", observed.entity_id, "Primary", 0).await?;
    let stored = image.as_ref().map(|row| row.path.as_str());
    assert_eq!(
        stored,
        (publish_first && matches!(edit, DirectoryEdit::Rename)).then_some(NEW_POSTER)
    );
    Ok(())
}

async fn verify_season_identity(app: &TestApp) -> Result<()> {
    let pool = &app.state.db;
    let library = insert_test_library(pool, &Uuid::new_v4().to_string(), "tvshows").await;
    let series = synthetic_show(pool, library, json!({"Bangumi": "400602"})).await?;
    let mut season = empty_media_insert("Season 1".into(), "Season", library);
    season.is_synthetic = true;
    season.is_folder = true;
    season.parent_id = Some(series.item_id);
    season.series_id = Some(series.item_id);
    season.index_number = Some(1);
    season.provider_ids = json!({"Bangumi": "400602:1"});
    let version = items::insert(pool, &season).await?;
    let observed = observe(pool, version).await?;
    let bound = items::MediaItemUpdate {
        provider_ids: Some(json!({"Bangumi": "400602"})),
        replace_provider_ids: true,
        ..Default::default()
    }
    .bind_scraped_if_unchanged(pool, &observed, false)
    .await?
    .context("season")?;
    assert_eq!(
        items::get_provider_ids_for_version(pool, version).await?,
        Some(season.provider_ids)
    );
    let prior = bound.post_bind_snapshot;
    assert_eq!(
        prior.parent_provider_ids,
        Some(vec![("bangumi".into(), "400602".into())])
    );
    items::update_metadata(
        pool,
        series.item_id,
        &items::MediaItemUpdate {
            provider_ids: Some(json!({"Bangumi": "500001"})),
            replace_provider_ids: true,
            ..Default::default()
        },
    )
    .await?;
    let staged = images::StagedImage {
        reused_blob: false,
        image_type: "Primary".into(),
        image_index: 0,
        path: format!("/media/{library}/stale-poster.jpg"),
        tag: "stale".into(),
        width: None,
        height: None,
        size: Some(42),
        format: "jpg".into(),
    };
    let unchanged_child_ids = items::get_provider_ids_for_version(pool, version)
        .await?
        .context("season IDs")?;
    assert!(
        !images::publish_scraped_image(
            pool,
            "Entity",
            prior.entity_id,
            Some(0),
            &staged,
            &unchanged_child_ids,
            Some(&prior),
            false,
        )
        .await?
    );
    assert_eq!(
        tracking::settle_scrape_attempt(
            pool,
            version,
            ScrapeResult::RetryableFailure("early read failed"),
            Some(&prior),
            &QueueSettlement::Manual(None),
        )
        .await?,
        SettlementOutcome::SkippedStaleOrSuperseded
    );
    assert!(history(pool, version).await?.attempted_at.is_none());
    libraries::delete(pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn scrape_issues_and_retry_are_admin_only_and_scoped_to_the_library() -> Result<()> {
    let app = TestApp::spawn().await;
    let pool = &app.state.db;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin, token, _) = app
        .create_and_login_user(pool, &format!("owner-{suffix}"), true)
        .await;
    let (user, guest, _) = app
        .create_and_login_user(pool, &format!("viewer-{suffix}"), false)
        .await;
    let lib = insert_test_library(pool, &suffix, "movies").await;
    let other = insert_test_library(pool, &format!("other-{suffix}"), "movies").await;
    let missed = movie(pool, lib, "First", false).await?;
    let failed = movie(pool, lib, "Second", true).await?;
    let outside = movie(pool, other, "Second", true).await?;
    items::update_metadata(
        pool,
        failed.item_id,
        &items::MediaItemUpdate {
            locked_fields: Some(json!(["Overview"])),
            genres: Some(json!(["Drama"])),
            studios: Some(json!([{"Name": "Studio"}])),
            ..Default::default()
        },
    )
    .await?;
    crate::common::set_artwork(pool, failed.item_id, &[("Primary", "issue-poster")]).await;
    tracking::settle_scrape_attempt(
        pool,
        missed.item_id,
        tracking::ScrapeResult::NoMatch,
        None,
        &QueueSettlement::Manual(None),
    )
    .await?;
    for job in [&failed, &outside] {
        tracking::settle_scrape_attempt(
            pool,
            job.item_id,
            tracking::ScrapeResult::RetryableFailure("error api_key=hidden\0"),
            None,
            &QueueSettlement::Manual(None),
        )
        .await?;
    }
    let issues = format!("/Linlang/Metadata/Issues?LibraryId={lib}&ItemType=Movie");
    let retry = "/Linlang/Metadata/RetryFailed";
    let scope = json!({ "LibraryId": lib.to_string() });
    assert_eq!(app.get_auth(&issues, &guest).send().await?.status(), 403);
    let denied = app.post_auth(retry, &guest).json(&scope).send().await?;
    assert_eq!(denied.status(), 403);
    assert_eq!(tracking::scrape_counts(pool, Some(lib)).await?, (0, 1, 1));

    for (filter, expected) in [
        ("unmatched", &missed),
        ("no_match", &missed),
        ("failed", &failed),
        ("missing_overview", &missed),
    ] {
        let path = format!("{issues}&IssueFilter={filter}&StartIndex=0&Limit=1");
        let response = app.get_auth(&path, &token).send().await?;
        assert_eq!(response.status(), 200);
        let page: Value = response.json().await?;
        assert_eq!(page["TotalRecordCount"], 1);
        assert_eq!(page["PendingQueueCount"], 0);
        let item = &page["Items"][0];
        assert_eq!(item["Id"], expected.item_id.to_string());
        assert_eq!(item["HasProviderId"], filter == "failed");
        assert_eq!(item["HasOverview"], filter == "failed");
        assert!(item["ScrapeAttemptedAt"].is_string());
        let status = if filter == "failed" {
            "failed"
        } else {
            "no_match"
        };
        assert_eq!(item["ScrapeStatus"], status);
        assert!(!page.to_string().contains("hidden"));
    }
    let path = format!("{issues}&SearchTerm=Second&IssueFilter=all&Genres=Drama&Studios=Studio");
    let search: Value = app
        .get_auth(&path, &token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(search["TotalRecordCount"], 1);
    let item = &search["Items"][0];
    assert_eq!(item["Id"], failed.item_id.to_string());
    assert_eq!(item["Overview"], "Synopsis");
    assert_eq!(item["ImageTags"]["Primary"], "issue-poster");
    assert_eq!(item["LockedFields"], json!(["Overview"]));
    assert!(item["ProviderIds"]["Tmdb"].is_string());
    let path = format!("{issues}&StartIndex=1&Limit=1");
    let second: Value = app.get_auth(&path, &token).send().await?.json().await?;
    assert_eq!(second["TotalRecordCount"], 2);
    assert_eq!(second["Items"][0]["Id"], failed.item_id.to_string());
    let result: Value = app
        .post_auth(retry, &token)
        .json(&scope)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(result["EnqueuedCount"], 2);
    assert_eq!(tracking::scrape_counts(pool, Some(lib)).await?, (2, 1, 1));
    assert!(tracking::scrape_queue_item_due(pool, missed.item_id).await?);
    assert!(tracking::scrape_queue_item_due(pool, failed.item_id).await?);
    assert!(!tracking::scrape_queue_item_due(pool, outside.item_id).await?);
    libraries::delete(pool, lib).await?;
    libraries::delete(pool, other).await?;
    users::delete(pool, user).await?;
    users::delete(pool, admin).await?;
    Ok(())
}

async fn run_ambiguous_search(
    app: &TestApp,
    job: &ScrapeQueueItem,
    ids: [u64; 2],
    imdb: Option<&str>,
) -> Result<()> {
    let pool = &app.state.db;
    let jobs = std::slice::from_ref(job);
    assert_eq!(tracking::enqueue_scan_scrapes(pool, jobs).await?.0, 1);
    let sources = [
        ScrapeSource {
            name: "TheMovieDb",
            priority: 1,
            provider: &OfflineProvider::Tied(ids, imdb.map(str::to_owned)),
        },
        ScrapeSource {
            name: "TheTvDb",
            priority: 2,
            provider: &OfflineProvider::ForbiddenFallback,
        },
    ];
    let options = ScrapeOptions {
        outbound_policy: emby_metadata::provider::OutboundPolicy::AllowLoopbackForTests,
        ..Default::default()
    };
    let request = || ScrapeRequest {
        item_id: job.item_id,
        name: &job.name,
        year: job.production_year,
        item_type: &job.item_type,
        sources: if imdb.is_some() {
            &sources[..1]
        } else {
            &sources
        },
        media_path: None,
        nfo_path: None,
        image_paths: &[],
        language: "en",
        proxy_url: None,
        options: &options,
    };
    let result = app
        .state
        .scraping()
        .run(request(), ScrapeMode::Queued, None)
        .await;
    assert!(result.is_err());
    let state = history(pool, job.item_id).await?;
    assert_eq!(state.status.as_deref(), Some("needs_confirmation"));
    let error = state.error.context("missing ambiguity explanation")?;
    assert!(
        error.contains("待确认") && error.contains("TheMovieDb"),
        "{error}"
    );
    let mut sorted = ids;
    sorted.sort_unstable();
    let first = error.find(&sorted[0].to_string()).context("lower ID")?;
    let second = error.find(&sorted[1].to_string()).context("higher ID")?;
    assert!(first < second, "{error}");
    assert!(state.next_retry_at.is_none());
    assert!(!tracking::can_catch_up(pool, job.item_id).await?);
    assert_eq!(tracking::enqueue_scan_scrapes(pool, jobs).await?.0, 0);
    // A recursive refresh of a parent is not a manual selection.
    assert_eq!(
        app.state.scraping().manual(request(), None).await?,
        ScrapeOutcome::SkippedLocked
    );
    assert_eq!(
        history(pool, job.item_id).await?.status.as_deref(),
        Some("needs_confirmation")
    );
    Ok(())
}

async fn verify_confirmation_worklist(app: &TestApp, token: &str, lib: i64) -> Result<()> {
    for filter in ["all", "failed"] {
        let result: Value = app
            .post_auth("/Linlang/Metadata/RetryFailed", token)
            .json(&json!({"LibraryId": lib.to_string(), "IssueFilter": filter}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(result["EnqueuedCount"], 0);
    }
    for (filter, expected) in [("needs_confirmation", 4), ("failed", 0)] {
        let path = format!("/Linlang/Metadata/Issues?LibraryId={lib}&IssueFilter={filter}");
        let page: Value = app
            .get_auth(&path, token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(page["TotalRecordCount"], expected);
        assert_eq!(page["PendingQueueCount"], 0);
        assert_eq!(page["FailedCount"], 0);
        assert_eq!(page["NoMatchCount"], 0);
        let items = page["Items"].as_array().context("confirmation worklist")?;
        assert_eq!(items.len(), expected);
        for item in items {
            assert_eq!(item["ScrapeStatus"], "needs_confirmation");
            assert!(
                item["ScrapeError"]
                    .as_str()
                    .is_some_and(|s| s.contains("待确认"))
            );
            assert!(item["ScrapeNextRetryAt"].is_null());
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore]
async fn ambiguous_title_search_keeps_metadata_until_manual_identification() -> Result<()> {
    let app = TestApp::spawn().await;
    let pool = &app.state.db;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin, token, _) = app
        .create_and_login_user(pool, &format!("tie-{suffix}"), true)
        .await;
    let lib = insert_test_library(pool, &suffix, "movies").await;
    let mut original = movie(pool, lib, "Original (2025)", true).await?;
    original.force_title_search = true;
    let mut editable = movie(pool, lib, "Editable", true).await?;
    editable.force_title_search = true;
    let new = movie(pool, lib, "Unidentified", false).await?;
    let crosswalk = movie(pool, lib, "Crosswalk", false).await?;
    let imdb = format!("tt{}", unique_tmdb_id());
    items::update_metadata(
        pool,
        crosswalk.item_id,
        &items::MediaItemUpdate {
            provider_ids: Some(json!({"Imdb": imdb})),
            ..Default::default()
        },
    )
    .await?;
    let id = original.item_id;
    items::update_metadata(
        pool,
        id,
        &items::MediaItemUpdate {
            name: Some("Original title".into()),
            production_year: Some(2024),
            locked_fields: Some(json!(["Images", "Overview"])),
            ..Default::default()
        },
    )
    .await?;
    crate::common::set_artwork(pool, id, &[("Primary", "original-poster")]).await;
    let original_row = items::get_by_id(pool, id)
        .await?
        .context("original movie")?;
    assert!(original_row.provider_ids["Tmdb"].is_string());

    // Only scrape history may change. Even rewriting identical bindings, files
    // or images would change their row stamps.
    let snapshot = |version: i64| {
        sqlx::query_scalar::<_, Value>(
            "SELECT jsonb_build_array(
                to_jsonb(e) - ARRAY['scrape_status', 'scrape_error', 'scrape_attempted_at', 'scrape_next_retry_at'],
                v.xmin::text,
                ARRAY(SELECT xmin::text FROM media_entity_provider_ids WHERE entity_id=e.id ORDER BY provider),
                ARRAY(SELECT xmin::text FROM images WHERE entity_id=e.id ORDER BY id))
             FROM media_versions v JOIN media_entities e ON e.id=v.entity_id WHERE v.id=$1",
        )
        .bind(version)
        .fetch_one(pool)
    };
    // Keep both choices outside movie()'s range of existing identities.
    let low = unique_tmdb_id() / 2;
    let high = low + 1;
    for (job, candidates, imdb_id) in [
        (&original, [high, low], None),
        (&editable, [low, high], None),
        (&new, [high, low], None),
        (&crosswalk, [low, high], Some(imdb.as_str())),
    ] {
        let before = snapshot(job.item_id).await?;
        run_ambiguous_search(&app, job, candidates, imdb_id).await?;
        if job.item_id == id {
            let preview: Value = app
                .get_auth(
                    &format!("/Items/{id}/MetadataEditor?Fields=Identification"),
                    &token,
                )
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            assert_eq!(preview["Id"], id.to_string());
            assert_eq!(preview["Type"], "Movie");
            assert_eq!(preview["Name"], "Original title");
            assert_eq!(preview["ProductionYear"], 2024);
            assert_eq!(preview["FileName"], "Original (2025).mkv");
            assert_eq!(preview["ParsedYear"], 2025);
            assert_eq!(preview["ProviderIds"], original_row.provider_ids);
            assert_eq!(preview["LockData"], false);
            assert_eq!(preview["LockedFields"], json!(["Images", "Overview"]));
            assert!(preview.get("Path").is_none());
        }
        assert_eq!(snapshot(job.item_id).await?, before);
    }
    // Include an untouched item so an ignored status filter cannot pass.
    movie(pool, lib, "Untouched", false).await?;
    verify_confirmation_worklist(&app, &token, lib).await?;

    items::update_metadata(
        pool,
        id,
        &items::MediaItemUpdate {
            locked_fields: Some(json!(["Images", "Overview", "ProviderIds"])),
            ..Default::default()
        },
    )
    .await?;
    let locked = snapshot(id).await?;
    let selected = high.to_string();
    for target in [id, editable.item_id] {
        let response = app
            .post_auth(&format!("/Items/RemoteSearch/Apply/{target}"), &token)
            .json(&json!({"ProviderIds": {"Tmdb": selected}}))
            .send()
            .await?;
        assert_eq!(response.status(), 204);
    }
    assert_eq!(snapshot(id).await?, locked);
    assert_eq!(
        history(pool, id).await?.status.as_deref(),
        Some("needs_confirmation")
    );
    // TestApp has no live providers. The explicit selection survives the
    // background refresh even when no additional metadata is available.
    let state = wait_for_status(&app, editable.item_id, "no_match").await?;
    assert!(state.error.is_none());
    let row = items::get_by_id(pool, editable.item_id)
        .await?
        .context("identified movie")?;
    assert_eq!(row.provider_ids["Tmdb"], selected);
    libraries::delete(pool, lib).await?;
    users::delete(pool, admin).await?;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn scrape_apply_bypasses_a_deferred_job_and_acknowledges_it() -> Result<()> {
    let app = TestApp::spawn().await;
    let pool = &app.state.db;
    let suffix = Uuid::new_v4().simple().to_string();
    let (admin, token, _) = app
        .create_and_login_user(pool, &format!("identify-{suffix}"), true)
        .await;
    let lib = insert_test_library(pool, &suffix, "movies").await;
    let job = movie(pool, lib, "Identify", false).await?;
    let id = job.item_id;
    tracking::enqueue_scan_scrapes(pool, &[job]).await?;
    for minutes in [5, 15] {
        let snap = tracking::queue_row_snapshot(pool, id).await?;
        tracking::settle_scrape_attempt(
            pool,
            id,
            tracking::ScrapeResult::RetryableFailure("offline"),
            None,
            &QueueSettlement::Queued(snap),
        )
        .await?;
        let failed = history(pool, id).await?;
        assert_eq!(
            failed.next_retry_at,
            failed.attempted_at.map(|t| t + Duration::minutes(minutes))
        );
        assert!(!tracking::scrape_queue_item_due(pool, id).await?);
    }
    let tmdb = unique_tmdb_id().to_string();
    let response = app
        .post_auth(&format!("/Items/RemoteSearch/Apply/{id}"), &token)
        .json(&json!({"ProviderIds": {"Tmdb": tmdb}}))
        .send()
        .await?;
    assert_eq!(response.status(), 204);
    // This TestApp has no remote providers. Identification saves the ID,
    // then the new background attempt records a miss instead of the old error.
    let state = wait_for_status(&app, id, "no_match").await?;
    assert!(state.error.is_none());
    let row = items::get_by_id(pool, id)
        .await?
        .context("identified movie")?;
    assert_eq!(row.provider_ids["Tmdb"], tmdb);
    assert_eq!(tracking::scrape_counts(pool, Some(lib)).await?, (0, 0, 1));
    verify_identification_keeps_watcher(&app).await?;
    verify_season_identity(&app).await?;
    libraries::delete(pool, lib).await?;
    users::delete(pool, admin).await?;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn scrape_catch_up_skips_backoff_before_pagination() -> Result<()> {
    let pool = test_pool().await;
    let name = Uuid::new_v4().simple().to_string();
    let lib = insert_test_library(&pool, &name, "tvshows").await;
    let (_, episodes) = insert_test_series_and_episodes(
        &pool,
        lib,
        &name,
        unique_tmdb_id(),
        10_000_000,
        &[(1, 1, "First"), (1, 2, "Second")],
    )
    .await;
    let deferred = episodes[1];
    tracking::settle_scrape_attempt(
        &pool,
        deferred,
        tracking::ScrapeResult::NoMatch,
        None,
        &QueueSettlement::Manual(None),
    )
    .await?;
    let page = items::list_recent_episodes_for_catch_up_page(&pool, lib, 7, None, 1).await?;
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].id, episodes[0]);
    libraries::delete(&pool, lib).await?;
    Ok(())
}
