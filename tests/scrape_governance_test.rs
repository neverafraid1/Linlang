//! PG19 coverage for durable scraping and the administrator work list.

use anyhow::{Context, Result};
use chrono::{Duration, Utc};
use emby_db::PgPool;
use emby_db::models::{EntityScrapeState, ScrapeQueueItem};
use emby_db::repo::{items, libraries, scrape_tracking as tracking, users};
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
}

#[async_trait::async_trait]
impl MetadataProvider for OfflineProvider {
    fn name(&self) -> &str {
        "TheMovieDb"
    }

    fn priority(&self) -> u32 {
        1
    }

    fn supports(&self, _: MediaType) -> bool {
        true
    }

    async fn search(&self, _: &MetadataSearchQuery) -> ProviderResult<Vec<MetadataSearchResult>> {
        Err(MetadataError::GatewayTimeout(format!(
            "offline https://user:private@example.org/?api_\0key=hidden {}",
            "错".repeat(550)
        )))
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
        }
    }

    async fn get_images(&self, _: &str, _: MediaType) -> ProviderResult<Vec<RemoteImageResult>> {
        let Self::Poster(url) = self else {
            return Ok(Vec::new());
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
    let options = ScrapeOptions::default();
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

async fn verify_failed_scrape_queue(app: &TestApp, lib: i64) -> Result<()> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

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
    let png = STANDARD.decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC"
    )?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/poster.png", listener.local_addr()?);
    let router = axum::Router::new().route(
        "/poster.png",
        axum::routing::get(move || async move { ([("content-type", "image/png")], png) }),
    );
    let server = tokio::spawn(axum::serve(listener, router).into_future());

    let item = movie(pool, lib, "Detail failure", true).await?;
    let id = item.item_id;
    let jobs = std::slice::from_ref(&item);
    assert_eq!(tracking::enqueue_scrape_queue_items(pool, jobs).await?, 1);
    let options = ScrapeOptions::default();
    for provider in [
        OfflineProvider::Cancelled,
        OfflineProvider::Timeout,
        OfflineProvider::Poster(url),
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
    server.abort();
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
