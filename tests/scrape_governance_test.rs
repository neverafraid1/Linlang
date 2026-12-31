//! PG19 coverage for durable scraping and the administrator work list.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context, Result};
use chrono::{Duration, Utc};
use emby_db::PgPool;
use emby_db::models::{EntityScrapeState, ScrapeQueueItem};
use emby_db::repo::{images, items, libraries, scrape_tracking as tracking, users};
use emby_metadata::error::{MetadataError, ProviderResult};
use emby_metadata::provider::{
    MediaType, MetadataProvider, MetadataResult, MetadataSearchQuery, MetadataSearchResult,
    RemoteImageResult,
};
use emby_scraping::execution::ScrapeMode;
use emby_scraping::scraper::ScrapeRequest;
use emby_scraping::scraper::{ScrapeOptions, ScrapeOutcome, ScrapeSource};
use emby_scraping::search::item_library_options;
use serde_json::{Value, json};
use sqlx::Connection;
use tokio::fs;
use uuid::Uuid;

use crate::common::{
    TestApp, empty_media_insert, insert_test_library, insert_test_series_and_episodes, test_pool,
    test_pool_with_size, unique_tmdb_id,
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

async fn wait_for_status(pool: &PgPool, id: i64, expected: &str) -> Result<EntityScrapeState> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let state = history(pool, id).await?;
        if state.status.as_deref() == Some(expected) {
            return Ok(state);
        }
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "item {id} did not reach {expected}"
        );
        tokio::task::yield_now().await;
    }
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
            Self::Poster(_) => Ok(MetadataResult {
                provider_ids: [("Tmdb".to_owned(), id.to_owned())].into(),
                ..Default::default()
            }),
            Self::Tied(..) | Self::ForbiddenFallback => {
                panic!("fetched unconfirmed details for {id}")
            }
        }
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
    tracking::enqueue_scrape_queue_items(pool, jobs).await?;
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
    assert_eq!(tracking::enqueue_scrape_queue_items(pool, jobs).await?, 0);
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
    let success = wait_for_status(pool, id, "ok").await?;
    assert!(success.error.is_none() && success.next_retry_at.is_none());
    assert!(tracking::can_catch_up(pool, id).await?);
    verify_queued_sidecar_after_rescan(&app, lib).await?;
    verify_failed_scrape_queue(&app, lib).await?;
    libraries::delete(pool, lib).await?;
    users::delete(pool, admin).await?;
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
        tracking::enqueue_scrape_queue_items(pool, std::slice::from_ref(&job)).await?;
    }
    let opts = ScrapeOptions {
        read_local_metadata: true,
        ..Default::default()
    };
    let request = ScrapeRequest {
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
    let result = app
        .state
        .scraping()
        .run(request, ScrapeMode::Queued, None)
        .await?;
    assert!(matches!(result, Some(ScrapeOutcome::Updated { .. })));
    let saved = items::get_by_id(pool, job.item_id)
        .await?
        .context("movie")?;
    assert_eq!(saved.overview.as_deref(), Some("current plot"));
    assert!(!tracking::scrape_queue_item_due(pool, job.item_id).await?);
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
    assert_eq!(tracking::enqueue_scrape_queue_items(pool, jobs).await?, 1);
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
            OfflineProvider::Tied(..) | OfflineProvider::ForbiddenFallback => unreachable!(),
        }
        assert_eq!(state.status.as_deref(), Some("failed"));
        assert!(!tracking::can_catch_up(pool, id).await?);
        assert!(!tracking::scrape_queue_item_due(pool, id).await?);
        assert_eq!(tracking::enqueue_scrape_queue_items(pool, jobs).await?, 0);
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
    assert_eq!(tracking::enqueue_scrape_queue_items(pool, &[job]).await?, 1);
    let sources = [ScrapeSource {
        name: "TheMovieDb",
        priority: 1,
        provider: &OfflineProvider::Poster(poster.url),
    }];
    // Missing Primary forces the first scrape. The retry sees a complete
    // catalog, which must not be mistaken for a completed sidecar export.
    let mut options = ScrapeOptions::from_library_options(&opts, "Movie");
    options.reuse_existing_canonical = true;
    options.outbound_policy = emby_metadata::provider::OutboundPolicy::AllowLoopbackForTests;
    let service = app.state.scraping();
    let run = || {
        service.run(
            ScrapeRequest {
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
            },
            ScrapeMode::Queued,
            None,
        )
    };
    assert!(run().await.is_err());
    assert_eq!(poster.requests.load(Ordering::Relaxed), 1);
    let state = history(pool, id).await?;
    assert_eq!(state.status.as_deref(), Some("failed"));
    let error = state.error.context("sidecar write error")?;
    assert!(
        error.contains(if save_nfo { "NFO" } else { "artwork" }),
        "{error}"
    );
    if mount.is_some() {
        assert!(error.contains("os error 28"), "{error}");
        fs::remove_file(filler).await?;
    } else {
        assert_eq!(fs::read(&dir).await?, b"blocked");
        fs::remove_file(&dir).await?;
        fs::rename(dir.with_extension("saved"), &dir).await?;
    }
    assert!(state.next_retry_at.is_none());
    assert_eq!(tracking::scrape_counts(pool, Some(lib)).await?, (0, 1, 0));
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
    assert_eq!(retry["EnqueuedCount"], 1);
    assert!(run().await?.is_some());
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
    let due = tracking::list_due_scrape_queue_items(pool, 1000).await?;
    assert_eq!(due.len(), 256);
    assert!(due.iter().all(|job| job.is_new));
    let rows = || {
        sqlx::query_as::<_, (i64, String)>(
            "SELECT version_id, xmin::text FROM metadata_scrape_queue ORDER BY version_id",
        )
        .fetch_all(reopened)
    };
    let committed = rows().await?;
    tracking::enqueue_scrape_queue_items(pool, &due).await?;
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
    let error = tracking::finish_scrape_attempt(pool, id, tracking::ScrapeResult::Ok)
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
    tracking::enqueue_scrape_queue_items(&pool, jobs).await?;
    tracking::enqueue_scrape_queue_items(&pool, jobs).await?;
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
    let due = tracking::list_due_scrape_queue_items(&reopened, 1000).await?;
    let saved = due
        .iter()
        .find(|item| item.item_id == id)
        .context("due job")?;
    assert_eq!(saved.nfo_path, job.nfo_path);
    assert_eq!(saved.image_paths, job.image_paths);
    assert!(saved.is_new && saved.force_title_search);
    assert!(tracking::count_pending_scrape_queue(&reopened).await? > 0);

    tracking::finish_scrape_attempt(
        &pool,
        id,
        tracking::ScrapeResult::RetryableFailure("token=hidden\0"),
    )
    .await?;
    assert_eq!(tracking::enqueue_scrape_queue_items(&pool, jobs).await?, 0);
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
        tracking::finish_scrape_attempt(
            &pool,
            id,
            tracking::ScrapeResult::RetryableFailure("offline"),
        )
        .await?;
    }
    let terminal = history(&pool, id).await?;
    assert_eq!(terminal.status.as_deref(), Some("failed"));
    assert!(terminal.next_retry_at.is_none());
    assert!(!tracking::can_catch_up(&pool, id).await?);
    assert_eq!(tracking::enqueue_scrape_queue_items(&pool, jobs).await?, 0);
    assert_eq!(tracking::scrape_counts(&pool, Some(lib)).await?, (0, 1, 0));
    assert_eq!(
        tracking::retry_failed_scrapes(&pool, Some(lib), Some("failed")).await?,
        1
    );
    assert!(tracking::scrape_queue_item_due(&pool, id).await?);
    tracking::finish_scrape_attempt(
        &pool,
        id,
        tracking::ScrapeResult::RetryableFailure("after manual retry"),
    )
    .await?;
    let restarted = history(&pool, id).await?;
    assert_eq!(
        restarted.next_retry_at,
        restarted.attempted_at.map(|t| t + Duration::minutes(5))
    );
    tracking::finish_scrape_attempt(&pool, id, tracking::ScrapeResult::Ok).await?;
    let state = history(&pool, id).await?;
    assert!(state.error.is_none() && state.next_retry_at.is_none());
    tracking::enqueue_scrape_queue_items(&pool, jobs).await?;
    tracking::complete_scrape_queue_item(&pool, id).await?;
    assert_eq!(tracking::scrape_counts(&pool, Some(lib)).await?, (0, 0, 0));
    tracking::enqueue_scrape_queue_items(&pool, jobs).await?;
    libraries::delete(&pool, lib).await?;
    assert!(tracking::scrape_target(&reopened, id).await?.is_none());
    assert!(item_library_options(&reopened, id).await?.is_none());
    assert_eq!(tracking::scrape_counts(&pool, Some(lib)).await?, (0, 0, 0));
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
    tracking::finish_scrape_attempt(pool, missed.item_id, tracking::ScrapeResult::NoMatch).await?;
    for job in [&failed, &outside] {
        tracking::finish_scrape_attempt(
            pool,
            job.item_id,
            tracking::ScrapeResult::RetryableFailure("error api_key=hidden\0"),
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
    assert_eq!(tracking::enqueue_scrape_queue_items(pool, jobs).await?, 1);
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
    assert_eq!(tracking::enqueue_scrape_queue_items(pool, jobs).await?, 0);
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
    let state = wait_for_status(pool, editable.item_id, "no_match").await?;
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
    tracking::enqueue_scrape_queue_items(pool, &[job]).await?;
    for minutes in [5, 15] {
        tracking::finish_scrape_attempt(
            pool,
            id,
            tracking::ScrapeResult::RetryableFailure("offline"),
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
    let state = wait_for_status(pool, id, "no_match").await?;
    assert!(state.error.is_none());
    let row = items::get_by_id(pool, id)
        .await?
        .context("identified movie")?;
    assert_eq!(row.provider_ids["Tmdb"], tmdb);
    assert_eq!(tracking::scrape_counts(pool, Some(lib)).await?, (0, 0, 1));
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
    tracking::finish_scrape_attempt(&pool, deferred, tracking::ScrapeResult::NoMatch).await?;
    let page = items::list_recent_episodes_for_catch_up_page(&pool, lib, 7, None, 1).await?;
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].id, episodes[0]);
    libraries::delete(&pool, lib).await?;
    Ok(())
}
