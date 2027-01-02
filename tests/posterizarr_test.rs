use emby_scraping::scraper::ScrapeSources;
use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{State, WebSocketUpgrade, ws::Message},
    http::{HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use emby_app::posterizarr::{POSTERIZARR_SETTING_KEY, dispatcher, ws_sync};
use emby_app::runtime::ServiceFactory;
use emby_db::repo::{images, items, libraries, settings};
use emby_metadata::error::ProviderResult;
use emby_metadata::provider::{
    MediaType, MetadataProvider, MetadataResult, MetadataSearchQuery, MetadataSearchResult,
    RemoteImageResult,
};
use emby_scraping::scraper::{ScrapeOptions, ScrapeOutcome, ScrapeSource};
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection};
use tokio::{
    sync::{broadcast, mpsc, watch},
    time::timeout,
};
use uuid::Uuid;

use crate::common::{TestApp, empty_media_insert, test_database_url, wait_for_blocked_query};

const CONFIG: &str = "/Linlang/Posterizarr/Config";
const TEST: &str = "/Linlang/Posterizarr/Test";
const LOGS: &str = "/Linlang/Posterizarr/Logs";
const KEY: &str = "poster-test-key";
const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";
const WAIT: Duration = Duration::from_secs(5);

struct Fixture {
    app: TestApp,
    admin: String,
    viewer: String,
    origin: String,
    events: mpsc::UnboundedReceiver<Value>,
    send: mpsc::UnboundedSender<Value>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

type Events = mpsc::UnboundedSender<Value>;

async fn webhook(
    State(tx): State<Events>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let key = headers.get("x-api-key").and_then(|v| v.to_str().ok());
    let _ = tx.send(json!({"key":key,"body":body}));
    if key.is_some() {
        StatusCode::OK.into_response()
    } else {
        (StatusCode::UNAUTHORIZED, "upstream-private").into_response()
    }
}

async fn asset(State(tx): State<Events>, uri: Uri, headers: HeaderMap) -> Response {
    let _ = tx.send(json!({"url":uri.to_string(), "authenticated":headers.get("x-api-key").is_some_and(|v| v==KEY)}));
    if uri.path().ends_with("/42") {
        return StatusCode::NOT_FOUND.into_response();
    }
    if uri.path().ends_with("/47") {
        return StatusCode::FORBIDDEN.into_response();
    }
    (
        [("content-type", "image/png")],
        STANDARD.decode(PNG).unwrap_or_default(),
    )
        .into_response()
}

async fn socket(
    State(tx): State<Events>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    if headers.get("x-api-key").is_none_or(|v| v != KEY) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    upgrade.on_upgrade(move |mut socket| async move {
        let _ = tx.send(json!("connected"));
        for (name, lib) in [
            ("Locked [tmdbid=9]", "Movies"),
            ("Off", "Other"),
            ("Title {tmdb-41}", "Movies"),
            ("Title {tmdb-41}", "Movies"),
            ("Editing {tmdb-43}", "Movies"),
            ("Reidentified {tmdb-45}", "Movies"),
            ("Denied {tmdb-47}", "Movies"),
            ("Untagged", "Movies"),
        ] {
            let event = json!({
                "event":"asset_updated","folderName":name,"assetType":"poster",
                "libraryName":lib,"relativePath":"Movies/Title & Art.png"
            });
            if socket
                .send(Message::Text(event.to_string().into()))
                .await
                .is_err()
            {
                return;
            }
        }
        let _ = socket.recv().await;
    })
}

impl Fixture {
    async fn new(url: String) -> Result<Self> {
        let app = TestApp::spawn_with_database_url(url).await;
        let (_, admin, _) = app
            .create_and_login_user(&app.state.db, "admin", true)
            .await;
        let (_, viewer, _) = app
            .create_and_login_user(&app.state.db, "viewer", false)
            .await;
        let (send, events) = mpsc::unbounded_channel();
        let mock = Router::new()
            .route("/api/webhook/arr", post(webhook))
            .route("/ws/events", get(socket))
            .route("/api/provider/v1/asset/{media}/{id}", get(asset))
            .route("/poster_assets/{*path}", get(asset))
            .route("/fallback", get(asset))
            .with_state(send.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let origin = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, mock).await;
        });
        Ok(Self {
            app,
            admin,
            viewer,
            origin,
            events,
            send,
            server,
        })
    }

    async fn recv(&mut self) -> Result<Value> {
        timeout(WAIT, self.events.recv())
            .await?
            .context("missing mock request")
    }

    async fn enable(&self, ws: bool) -> Result<Value> {
        Ok(self
            .app
            .post_auth(CONFIG, &self.admin)
            .json(&json!({
                "Enabled":true, "ServerUrl":self.origin, "ApiKey":KEY, "ExpectedServerOrigin":"",
                "AutoDispatch":true, "EnableWsSync":ws
            }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    async fn library(&self, name: &str, options: &Value) -> Result<i64> {
        Ok(libraries::insert(
            &self.app.state.db,
            name,
            "movies",
            &json!(["/media"]),
            options,
        )
        .await?)
    }

    async fn movie(&self, library: i64, title: &str, id: u32, locked: bool) -> Result<i64> {
        let mut row = empty_media_insert(title.into(), "Movie", library);
        row.path = Some(format!("/media/{title}/movie.mkv"));
        row.provider_ids = json!({"Tmdb":id.to_string()});
        row.is_locked = locked;
        Ok(items::insert(&self.app.state.db, &row).await?)
    }
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static) -> Result<()>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    let base = test_database_url();
    let mut maintenance = PgConnection::connect(&base).await?;
    let name = format!("posterizarr_{}_test", Uuid::new_v4().simple());
    let mut url = reqwest::Url::parse(&base)?;
    url.set_path(&name);
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&mut maintenance)
        .await?;
    let result =
        tokio::spawn(async move { test(Fixture::new(url.to_string()).await?).await }).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&mut maintenance)
    .await?;
    result?
}

async fn changed(rx: &mut broadcast::Receiver<String>, id: i64) -> Result<()> {
    let value: Value = serde_json::from_str(&timeout(WAIT, rx.recv()).await??)?;
    assert_eq!(value["MessageType"], "LibraryChanged");
    assert_eq!(value["Data"]["ItemsUpdated"], json!([id.to_string()]));
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn posterizarr_admin_config_reload_and_redaction() -> Result<()> {
    isolated(|mut f| async move {
        for req in [
            f.app.get_auth(CONFIG, &f.viewer),
            f.app.post_auth(CONFIG, &f.viewer).json(&json!({})),
            f.app.post_auth(TEST, &f.viewer).json(&json!({})),
            f.app.get_auth(LOGS, &f.viewer),
        ] {
            assert_eq!(req.send().await?.status(), StatusCode::FORBIDDEN);
        }
        assert_eq!(
            f.app.get(CONFIG).send().await?.status(),
            StatusCode::UNAUTHORIZED
        );
        assert!(
            f.app
                .posterizarr
                .load_persisted(&f.app.state.runtime_config, true, Some("{"))
                .await
                .is_err()
        );
        assert!(f.app.posterizarr.load_failure());
        assert!(!f.app.state.runtime_config.read().await.posterizarr.enabled);
        let saved = f.enable(false).await?;
        assert_eq!(saved["HasApiKey"], true);
        assert!(!saved.to_string().contains(KEY));
        f.app
            .posterizarr
            .load(&f.app.state.db, &f.app.state.runtime_config)
            .await?;
        let view: Value = f
            .app
            .get_auth(CONFIG, &f.admin)
            .send()
            .await?
            .json()
            .await?;
        assert_eq!(view, saved);
        assert_eq!(
            f.app.state.runtime_config.read().await.posterizarr.api_key,
            KEY
        );
        let test: Value = f
            .app
            .post_auth(TEST, &f.admin)
            .json(&json!({}))
            .send()
            .await?
            .json()
            .await?;
        assert_eq!(test["Ok"], true);
        assert_eq!(
            f.recv().await?,
            json!({"key":KEY,"body":{"eventType":"Test"}})
        );
        let draft = f.origin.replace("127.0.0.1", "localhost");
        let failed: Value = f
            .app
            .post_auth(TEST, &f.admin)
            .json(&json!({"ServerUrl":draft}))
            .send()
            .await?
            .json()
            .await?;
        assert_eq!(failed["Ok"], false);
        assert!(f.recv().await?["key"].is_null());
        let logs: Value = f.app.get_auth(LOGS, &f.admin).send().await?.json().await?;
        assert_eq!(logs.as_array().map(Vec::len), Some(2));
        for output in [test, failed, logs] {
            assert!(
                !output.to_string().contains(KEY)
                    && !output.to_string().contains("upstream-private")
            );
        }
        let cleared: Value = f
            .app
            .post_auth(CONFIG, &f.admin)
            .json(&json!({"ServerUrl":draft}))
            .send()
            .await?
            .json()
            .await?;
        assert_eq!(cleared["HasApiKey"], false);
        assert!(
            f.app
                .state
                .runtime_config
                .read()
                .await
                .posterizarr
                .api_key
                .is_empty()
        );
        let stale = f
            .app
            .post_auth(CONFIG, &f.admin)
            .json(&json!({"ExpectedServerOrigin":f.origin,"ApiKey":"stale"}))
            .send()
            .await?;
        assert_eq!(stale.status(), StatusCode::CONFLICT);

        let persisted = POSTERIZARR_SETTING_KEY;
        let pool = &f.app.state.db;
        let mut raw: Value =
            serde_json::from_str(&settings::get(pool, persisted).await?.context("config")?)?;
        raw["ApiKey"] = json!("replacement");
        raw["TimeoutMs"] = json!(7000);
        settings::set(pool, persisted, &raw.to_string()).await?;
        let updated: Value = f
            .app
            .post_auth(CONFIG, &f.admin)
            .json(&json!({"DispatchEpisodes":true}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(updated["TimeoutMs"], 7000);
        assert_eq!(updated["HasApiKey"], true);
        assert_eq!(updated["DispatchEpisodes"], true);
        assert_eq!(
            f.app.state.runtime_config.read().await.posterizarr.api_key,
            "replacement"
        );
        let live = f.app.posterizarr.config();
        f.app
            .post_auth(CONFIG, &f.admin)
            .json(&json!({}))
            .send()
            .await?
            .error_for_status()?;
        assert!(Arc::ptr_eq(&live, &f.app.posterizarr.config()));

        let damaged = r#"{"Enabled":true,"Typo":0}"#;
        settings::set(pool, persisted, damaged).await?;
        let failed = f
            .app
            .post_auth(CONFIG, &f.admin)
            .json(&json!({"Enabled":false}))
            .send()
            .await?;
        assert_eq!(failed.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            settings::get(pool, persisted).await?.as_deref(),
            Some(damaged)
        );
        assert!(f.app.posterizarr.load_failure());
        assert!(!f.app.state.runtime_config.read().await.posterizarr.enabled);
        assert!(f.app.posterizarr.config().api_key.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn posterizarr_upload_delete_and_available_options() -> Result<()> {
    isolated(|f| async move {
        let lib = f.library("Movies", &json!({})).await?;
        let id = f.movie(lib, "Title", 41, false).await?;
        let mut changes = f.app.state.ws_broadcast_tx.subscribe();
        for kind in ["Primary", "Backdrop"] {
            let path = format!("/items/{id}/images/{kind}/");
            assert_eq!(
                f.app
                    .post_auth(&path, &f.admin)
                    .body(PNG)
                    .send()
                    .await?
                    .status(),
                204
            );
            changed(&mut changes, id).await?;
        }
        let path = format!("/items/{id}/images/Backdrop/0");
        assert_eq!(
            f.app.delete_auth(&path, &f.admin).send().await?.status(),
            204
        );
        changed(&mut changes, id).await?;
        let (tags, backdrops) = images::get_entity_image_tags(&f.app.state.db, id)
            .await?
            .context("tags")?;
        assert!(tags["Primary"].is_string());
        assert_eq!(backdrops, json!([]));
        for lib in ["movies", "tvshows"] {
            let path = format!("/Libraries/AvailableOptions?LibraryContentType={lib}");
            let options: Value = f.app.get_auth(&path, &f.admin).send().await?.json().await?;
            let types = options["TypeOptions"].as_array().context("types")?;
            assert_eq!(types.len(), if lib == "movies" { 1 } else { 3 });
            for entry in types {
                assert!(
                    entry["ImageFetchers"]
                        .as_array()
                        .context("providers")?
                        .iter()
                        .any(|v| v["Name"] == "Posterizarr" && v["DefaultEnabled"] == false)
                );
            }
            assert!(
                !options["DefaultLibraryOptions"]
                    .to_string()
                    .contains("Posterizarr")
            );
        }
        Ok(())
    })
    .await
}

fn options() -> Value {
    json!({"TypeOptions":[{
        "Type":"Movie","MetadataFetchers":[],"ImageFetchers":["Posterizarr","FanArt","TheMovieDb"],
        "ImageOptions":[{"Type":"Backdrop","Limit":0},{"Type":"Logo","Limit":0},
            {"Type":"Thumb","Limit":0},{"Type":"Banner","Limit":0}]
    }]})
}

struct MockProvider<'a>(&'static str, &'a Fixture);

#[async_trait::async_trait]
impl MetadataProvider for MockProvider<'_> {
    fn name(&self) -> &str {
        self.0
    }
    fn priority(&self) -> u32 {
        1
    }
    fn supports(&self, _: MediaType) -> bool {
        true
    }
    async fn search(&self, _: &MetadataSearchQuery) -> ProviderResult<Vec<MetadataSearchResult>> {
        Ok(vec![])
    }
    async fn get_metadata(
        &self,
        _: &str,
        _: MediaType,
        _: Option<&str>,
    ) -> ProviderResult<MetadataResult> {
        Ok(MetadataResult::default())
    }
    async fn get_images(&self, _: &str, _: MediaType) -> ProviderResult<Vec<RemoteImageResult>> {
        let _ = self.1.send.send(json!(self.0));
        if self.0 == "FanArt" {
            return Ok(vec![]);
        }
        Ok(vec![RemoteImageResult {
            url: format!("{}/fallback", self.1.origin),
            thumbnail_url: None,
            image_type: "Primary".into(),
            width: None,
            height: None,
            language: None,
            provider_name: self.0.into(),
            rating: None,
            vote_count: None,
        }])
    }
}

struct FailingMetadataProvider;

#[async_trait::async_trait]
impl MetadataProvider for FailingMetadataProvider {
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
        Err(emby_metadata::error::MetadataError::ServiceUnavailable(
            "upstream unavailable".into(),
        ))
    }
    async fn get_metadata(
        &self,
        _: &str,
        _: MediaType,
        _: Option<&str>,
    ) -> ProviderResult<MetadataResult> {
        Err(emby_metadata::error::MetadataError::ServiceUnavailable(
            "upstream unavailable".into(),
        ))
    }
    async fn get_images(&self, _: &str, _: MediaType) -> ProviderResult<Vec<RemoteImageResult>> {
        Ok(vec![])
    }
}

async fn scrape(f: &Fixture, state: &ServiceFactory, id: i64) -> Result<ScrapeOutcome> {
    let runtime = state.runtime_config.read().await.clone();
    let bundle = runtime
        .scrape_settings(&state.providers)
        .provider_bundle("en", "US")?;
    let mut opts = ScrapeOptions::from_library_options(&options(), "Movie");
    opts.library_name = Some("Movies".into());
    opts.outbound_policy = emby_metadata::provider::OutboundPolicy::AllowLoopbackForTests;
    let tmdb = MockProvider("TheMovieDb", f);
    let fanart = MockProvider("FanArt", f);
    let mut sources = bundle.scrape_sources();
    sources.insert(
        0,
        ScrapeSource {
            name: tmdb.name(),
            provider: &tmdb,
            priority: 1,
        },
    );
    sources.push(ScrapeSource {
        name: fanart.name(),
        provider: &fanart,
        priority: 2,
    });
    let scraping = state.scraping();
    let outcome = scraping
        .manual(
            emby_scraping::scraper::ScrapeRequest {
                item_id: id,
                name: "Example",
                year: None,
                item_type: "Movie",
                sources: &sources,
                media_path: None,
                nfo_path: None,
                image_paths: &[],
                language: "en",
                proxy_url: None,
                options: &opts,
            },
            None,
        )
        .await?;
    scraping.emit_for_outcome(id, &outcome, false).await;
    Ok(outcome)
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn posterizarr_fast_hit_or_ordered_fallback_and_dispatch() -> Result<()> {
    isolated(|mut f| async move {
        f.enable(false).await?;
        let lib = f.library("Movies", &options()).await?;
        let hit = f.movie(lib, "Title", 41, false).await?;
        let miss = f.movie(lib, "Second", 42, false).await?;
        let (tx, rx) = mpsc::channel(4);
        let state = f.app.state.clone().with_posterizarr_dispatch(tx);
        let (stop, shutdown) = watch::channel(false);
        let worker = tokio::spawn(dispatcher::run(
            state.db.clone(),
            Arc::clone(&f.app.posterizarr),
            rx,
            shutdown,
        ));
        assert!(matches!(
            scrape(&f, &state, hit).await?,
            ScrapeOutcome::Updated {
                posterizarr_dispatch_needed: false,
                ..
            }
        ));
        let request = f.recv().await?;
        assert_eq!(request["authenticated"], true);
        assert!(
            request["url"]
                .as_str()
                .context("asset URL")?
                .starts_with("/api/provider/v1/asset/movie/41?")
        );
        assert!(!request.to_string().contains(KEY));
        assert!(f.events.try_recv().is_err());
        assert!(matches!(
            scrape(&f, &state, miss).await?,
            ScrapeOutcome::Updated {
                posterizarr_dispatch_needed: true,
                ..
            }
        ));
        assert!(
            f.recv().await?["url"]
                .as_str()
                .context("asset URL")?
                .contains("/movie/42?")
        );
        assert_eq!(f.recv().await?, "FanArt");
        assert_eq!(f.recv().await?, "TheMovieDb");
        assert_eq!(f.recv().await?["url"], "/fallback");
        let call = f.recv().await?;
        assert_eq!(call["key"], KEY);
        assert_eq!(call["body"]["eventType"], "Download");
        assert_eq!(call["body"]["movie"]["tmdbId"], 42);
        assert!(call["body"]["movieFile"].is_object());
        for id in [hit, miss] {
            let (tags, _) = images::get_entity_image_tags(&state.db, id)
                .await?
                .context("tags")?;
            assert!(tags["Primary"].is_string());
        }

        let tv = libraries::insert(
            &state.db,
            "Shows",
            "tvshows",
            &json!(["/tv"]),
            &json!({"TypeOptions":[
                {"Type":"Series","ImageFetchers":["Posterizarr"]},
                {"Type":"Season","ImageFetchers":["Posterizarr"]}
            ]}),
        )
        .await?;
        let (series, _) = crate::common::insert_test_series_and_episodes(
            &state.db,
            tv,
            "Show",
            43,
            100,
            &[(2, 1, "Earlier import")],
        )
        .await;
        let mut folder = empty_media_insert("Season 1".into(), "Season", tv);
        folder.is_folder = true;
        folder.is_synthetic = true;
        folder.parent_id = Some(series);
        folder.series_id = Some(series);
        folder.index_number = Some(1);
        let season = items::insert(&state.db, &folder).await?;
        // The first file of S01E01 wins even if the newer copy sorts earlier.
        let mut episode = empty_media_insert("Z".into(), "Episode", tv);
        episode.parent_id = Some(season);
        episode.series_id = Some(series);
        episode.season_id = Some(season);
        episode.parent_index_number = Some(1);
        episode.index_number = Some(1);
        episode.path = Some("/tv/HD/S01E01.mkv".into());
        let first = items::insert(&state.db, &episode).await?;
        episode.path = Some("/tv/UHD/S01E01.mkv".into());
        episode.name = "A".into();
        episode.sort_name = Some("a".into());
        items::insert(&state.db, &episode).await?;
        for id in [series, season] {
            state
                .scraping()
                .emit_for_outcome(
                    id,
                    &ScrapeOutcome::Updated {
                        posterizarr_dispatch_needed: true,
                        tmdb_collection_id: None,
                        tmdb_collection_name: None,
                    },
                    true,
                )
                .await;
            let call = f.recv().await?;
            assert_eq!(call["body"]["series"]["id"], series);
            assert_eq!(call["body"]["episodeFile"]["id"], first);
            assert_eq!(call["body"]["episodes"][0]["seasonNumber"], 1);
        }

        // Unmatched ID-less movie in a Posterizarr library must stay NoMatch and never dispatch.
        let mut unmatched_row = empty_media_insert("Unknown Film".into(), "Movie", lib);
        unmatched_row.path = Some("/media/Unknown/movie.mkv".into());
        let unmatched = items::insert(&state.db, &unmatched_row).await?;
        assert!(matches!(
            scrape(&f, &state, unmatched).await?,
            ScrapeOutcome::NoMatch
        ));
        assert!(f.events.try_recv().is_err());

        // Provider errors in a Posterizarr + TMDB library must propagate rather than turn into Updated.
        let runtime = state.runtime_config.read().await.clone();
        let bundle = runtime
            .scrape_settings(&state.providers)
            .provider_bundle("en", "US")?;
        let tmdb_and_posterizarr = json!({"TypeOptions":[{
            "Type":"Movie",
            "MetadataFetchers":["TheMovieDb"],
            "ImageFetchers":["Posterizarr"]
        }]});
        let opts = ScrapeOptions::from_library_options(&tmdb_and_posterizarr, "Movie");
        let failing = FailingMetadataProvider;
        let mut sources = bundle.scrape_sources();
        sources.insert(
            0,
            ScrapeSource {
                name: failing.name(),
                provider: &failing,
                priority: 1,
            },
        );
        assert!(
            state
                .scraping()
                .manual(
                    emby_scraping::scraper::ScrapeRequest {
                        item_id: hit,
                        name: "Title",
                        year: None,
                        item_type: "Movie",
                        sources: &sources,
                        media_path: None,
                        nfo_path: None,
                        image_paths: &[],
                        language: "en",
                        proxy_url: None,
                        options: &opts,
                    },
                    None,
                )
                .await
                .is_err()
        );
        assert!(f.events.try_recv().is_err());

        stop.send(true)?;
        timeout(WAIT, worker).await??;
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn posterizarr_asset_updated_respects_scope_and_lock() -> Result<()> {
    isolated(|mut f| async move {
        let lib = f.library("Movies", &options()).await?;
        let other = f.library("Other", &json!({})).await?;
        let on = f.movie(lib, "Title", 41, false).await?;
        let locked = f.movie(lib, "Locked", 9, true).await?;
        let mut namesake = empty_media_insert("Locked".into(), "Movie", lib);
        namesake.path = Some("/media/different/movie.mkv".into());
        let namesake = items::insert(&f.app.state.db, &namesake).await?;
        let editing = f.movie(lib, "Editing", 43, false).await?;
        let reidentified = f.movie(lib, "Reidentified", 45, false).await?;
        let denied = f.movie(lib, "Denied", 47, false).await?;
        let untagged = f.movie(lib, "Untagged", 44, false).await?;
        // Keep the lock edit invisible to the initial lookups. Automatic
        // publication must respect it when it reaches the image owner.
        let mut edit = f.app.state.db.begin().await?;
        let pid: i32 = sqlx::query_scalar(
            "UPDATE media_entities SET is_locked = TRUE WHERE id = (SELECT entity_id FROM media_versions WHERE id=$1) RETURNING pg_backend_pid()"
        ).bind(editing).fetch_one(&mut *edit).await?;
        let off = f.movie(other, "Off", 99, false).await?;
        let mut updates = f.app.state.ws_broadcast_tx.subscribe();
        let epoch = f.app.state.media_cache.media_read_cache_epoch();
        let (stop, shutdown) = watch::channel(false);
        let service = Arc::clone(&f.app.posterizarr);
        let worker = tokio::spawn(ws_sync::run(
            f.app.state.image_store(),
            service.clone(),
            shutdown,
        ));
        f.enable(true).await?;
        changed(&mut updates, on).await?;
        assert_eq!(f.recv().await?, "connected");
        let (_, query) = wait_for_blocked_query(&mut edit, pid).await?;
        assert!(query.contains("media_entities") && query.contains("FOR "), "{query}");
        // The WS lookup and final recheck still see TMDB 45. Change the
        // binding only once the image publisher is waiting on the owner.
        let mut change = f.app.state.db.begin().await?;
        let (entity, blocker): (i64, i32) = sqlx::query_as(
            "SELECT id, pg_backend_pid() FROM media_entities
             WHERE id = (SELECT entity_id FROM media_versions WHERE id=$1) FOR NO KEY UPDATE"
        ).bind(reidentified).fetch_one(&mut *change).await?;
        edit.commit().await?;
        let (_, query) = wait_for_blocked_query(&mut change, blocker).await?;
        assert!(query.contains("media_entities") && query.contains("FOR "), "{query}");
        let changed_rows = sqlx::query(
            "UPDATE media_entity_provider_ids SET external_id = '46'
             WHERE entity_id=$1 AND provider='tmdb' AND external_id='45'"
        ).bind(entity).execute(&mut *change).await?.rows_affected();
        assert_eq!(changed_rows, 1);
        change.commit().await?;
        // A duplicate, a user lock or a stale provider must not send updates.
        changed(&mut updates, untagged).await?;
        // An explicit denial must not fetch the file by path or publish its bytes.
        for id in [41, 41, 43, 45, 47, 44] {
            let request = f.recv().await?;
            assert!(request["url"].as_str().context("asset URL")?
                .starts_with(&format!("/api/provider/v1/asset/movie/{id}?")));
            assert_eq!(request["authenticated"], true);
        }
        assert!(f.events.try_recv().is_err());
        assert_eq!(epoch + 2, f.app.state.media_cache.media_read_cache_epoch());
        for id in [on, locked, namesake, off, editing, reidentified, denied, untagged] {
            let (tags, _) = images::get_entity_image_tags(&f.app.state.db, id)
                .await?
                .context("tags")?;
            if id == on || id == untagged {
                assert_eq!(
                    tags["Primary"],
                    emby_metadata::images::image_content_tag(&STANDARD.decode(PNG)?)
                );
            } else {
                assert!(tags["Primary"].is_null());
            }
        }
        assert!(service.logs().iter().any(|v| v.action == "ws_applied"));
        assert!(service.logs().iter().any(|v| v.action == "ws_error"));
        stop.send(true)?;
        timeout(WAIT, worker).await??;
        Ok(())
    })
    .await
}
