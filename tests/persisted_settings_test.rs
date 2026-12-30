//! Corruption and recovery of server-wide settings in a private database.

use crate::common::{TestApp, test_database_url};
use anyhow::Result;
use emby_app::cover_generator::COVER_GENERATOR_SETTING_KEY;
use emby_app::runtime::ENHANCEMENTS_SETTING_KEY;
use emby_clouddrive::{CLOUDDRIVE_SETTING_KEY, CloudDriveConfig};
use emby_core::playback_reporting::PLAYBACK_REPORTING_SETTING_KEY;
use emby_db::repo::settings;
use emby_playback::track_selection::PLAYBACK_TRACK_PREFERENCES_SETTING_KEY;
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection};

const CLOUD: &str = "/Linlang/CloudDrive/Config";
const PLAYBACK: &str = "/Linlang/PlaybackStats/Settings";
mod cover_generator;
mod media_options;

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL test database"]
async fn admin_settings_reject_corrupt_rows_and_merge_only_persisted_values() -> Result<()> {
    let base = test_database_url();
    let mut admin = PgConnection::connect(&base).await?;
    let name = format!("linlang_settings_{}_test", uuid::Uuid::new_v4().simple());
    let mut url = reqwest::Url::parse(&base)?;
    url.set_path(&name);
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&mut admin)
        .await?;
    let result = tokio::spawn(async move {
        let app = TestApp::spawn_with_database_url(url.to_string()).await;
        let (_, token, _) = app
            .create_and_login_user(&app.state.db, "settings-admin", true)
            .await;
        check_server_partial_settings(&app, &token).await?;
        check_enhancement_save_with_unrelated_task_locked(&app, &token).await?;
        media_options::check_library_enhancements(&app, &token).await?;
        media_options::check_encoding_patches(&app, &token).await?;
        check_cloud_merge(&app, &token).await?;
        check_rejected_setting(
            &app,
            &token,
            "encoding_codec_parameters_libx264",
            "/Encoding/CodecParameters?CodecId=V-E-libx264",
            r#"{"Preset":"slow","ConstantRateFactor":"bad"}"#,
            json!({"Preset":"fast"}),
        )
        .await?;
        cover_generator::check_publication(&app, &token).await?;
        check_corrupt_settings(&app, &token).await
    })
    .await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&mut admin)
    .await?;
    result?
}

async fn check_server_partial_settings(app: &TestApp, token: &str) -> Result<()> {
    const ROUTE: &str = "/System/Configuration";
    let pool = &app.state.db;
    let save = async |body: Value| app.post_auth(ROUTE, token).json(&body).send().await;
    let css = async || {
        app.get("/Branding/Css")
            .send()
            .await?
            .error_for_status()?
            .text()
            .await
    };
    let initial = css().await?;
    assert_eq!(save(json!([])).await?.status(), 400);
    assert_eq!(
        save(json!({"RemoteIPFilter":["127.0.0.1", 3], "CustomCss":"wrong"}))
            .await?
            .status(),
        400
    );
    assert_eq!(css().await?, initial);
    settings::set(pool, "private_other_setting", "kept").await?;
    save(json!({
        "ServerName": "local", "CustomCss": "saved", "TmdbApiKey": "stored",
        "OpenSubtitlesPassword": " secret***literal ", "RemoteIPFilter": []
    }))
    .await?
    .error_for_status()?;
    assert_eq!(css().await?, "saved");
    // A repeated save or a mixed patch must not create another tuple for
    // values which already match. xmin distinguishes writes without a clock.
    let css_revision = || {
        sqlx::query_scalar::<_, String>(
            "SELECT xmin::text FROM server_settings WHERE key = 'custom_css'",
        )
        .fetch_one(pool)
    };
    let original = css_revision().await?;
    save(json!({"CustomCss": "saved"}))
        .await?
        .error_for_status()?;
    assert_eq!(css_revision().await?, original);
    save(json!({"CustomCss": "saved", "UICulture": "en-US"}))
        .await?
        .error_for_status()?;
    assert_eq!(css_revision().await?, original);
    assert_eq!(
        settings::get(pool, "ui_culture").await?.as_deref(),
        Some("en-US")
    );
    assert_eq!(
        settings::get(pool, "opensubtitles_password")
            .await?
            .as_deref(),
        Some(" secret***literal ")
    );
    assert_eq!(
        settings::get(pool, "remote_ip_filter").await?.as_deref(),
        Some("")
    );

    sqlx::query("ALTER TABLE server_settings ADD CONSTRAINT reject_name CHECK (key <> 'server_name' OR value <> 'reject') NOT VALID")
        .execute(pool).await?;
    let invalid =
        save(json!({"ServerName": "reject", "CustomCss": "rejected", "TmdbApiKey": ""})).await?;
    assert_eq!(invalid.status(), 500);
    assert_eq!(
        settings::get(pool, "tmdb_api_key").await?.as_deref(),
        Some("stored")
    );
    assert_eq!(
        settings::get(pool, "custom_css").await?.as_deref(),
        Some("saved")
    );
    assert_eq!(css().await?, "saved");
    assert_eq!(
        app.state.runtime_config.read().await.server_name.as_deref(),
        Some("local")
    );
    sqlx::query("ALTER TABLE server_settings DROP CONSTRAINT reject_name")
        .execute(pool)
        .await?;

    save(json!({"CustomCss": "", "TmdbApiKey": "", "OpenSubtitlesPassword": "********"}))
        .await?
        .error_for_status()?;
    assert_eq!(css().await?, "");
    assert!(settings::get(pool, "tmdb_api_key").await?.is_none());
    assert_eq!(
        settings::get(pool, "opensubtitles_password")
            .await?
            .as_deref(),
        Some(" secret***literal ")
    );
    assert_eq!(
        settings::get(pool, "private_other_setting")
            .await?
            .as_deref(),
        Some("kept")
    );

    // Simulate a committed save while its runtime publication is still pending.
    settings::apply_batch(
        pool,
        &[
            ("server_name", Some("committed")),
            ("preferred_metadata_language", Some("de-DE")),
            ("metadata_country_code", Some("DE")),
        ],
    )
    .await?;
    let config: Value = app
        .get_auth(ROUTE, token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(config["ServerName"], "committed");
    assert_eq!(config["PreferredMetadataLanguage"], "de-DE");
    assert_eq!(config["MetadataCountryCode"], "DE");
    for (key, invalid) in [
        ("image_render_concurrency", "0"),
        ("log_file_retention_days", "91"),
    ] {
        settings::set(pool, key, invalid).await?;
        assert_eq!(app.get_auth(ROUTE, token).send().await?.status(), 500);
        settings::apply_batch(pool, &[(key, None)]).await?;
    }
    Ok(())
}

async fn check_enhancement_save_with_unrelated_task_locked(
    app: &TestApp,
    token: &str,
) -> Result<()> {
    use emby_app::tasks::{REFRESH_LIBRARY_TASK_KEY, REFRESH_RECENT_EPISODES_TASK_KEY};

    // TestApp seeded both definitions in this private database. Keep the
    // unrelated row locked until the HTTP transaction has actually committed.
    let mut blocker = app.state.db.begin().await?;
    sqlx::query("SELECT id FROM scheduled_tasks WHERE key = $1 FOR UPDATE")
        .bind(REFRESH_LIBRARY_TASK_KEY)
        .fetch_one(&mut *blocker)
        .await?;
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        app.post_auth("/Linlang/Enhancements", token)
            .json(&json!({"Global":{"EnableEpisodeCatchUp":true}}))
            .send(),
    )
    .await??
    .error_for_status()?;
    let saved: Value = response.json().await?;
    assert_eq!(saved["Global"]["EnableEpisodeCatchUp"], true);
    let catch_up =
        emby_db::repo::tasks::get_by_key(&app.state.db, REFRESH_RECENT_EPISODES_TASK_KEY)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing catch-up task"))?;
    assert!(catch_up.next_run_at.is_some());
    blocker.rollback().await?;
    Ok(())
}

async fn check_cloud_merge(app: &TestApp, token: &str) -> Result<()> {
    let pool = &app.state.db;
    let initial: Value = app
        .get_auth(CLOUD, token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(initial["HasApiToken"], false);
    assert_eq!(initial["PrefetchHeadMegabytes"], 32);

    // The live service has no credentials, as after a failed initial read.
    let raw = r#"{"CloudDriveUrl":"https://nas","ApiToken":"kept","Password":"also-kept"}"#;
    settings::set(pool, CLOUDDRIVE_SETTING_KEY, raw).await?;
    let response = app
        .post_auth(CLOUD, token)
        .json(&json!({"EnableLibraryRefresh":false}))
        .send()
        .await?
        .error_for_status()?;
    let view: Value = response.json().await?;
    assert_eq!(view["CloudDriveUrl"], "https://nas");
    assert_eq!(view["HasApiToken"], true);
    assert_eq!(view["HasPassword"], true);
    let saved = settings::get(pool, CLOUDDRIVE_SETTING_KEY).await?;
    let cfg = CloudDriveConfig::parse_persisted(saved.as_deref())?;
    assert_eq!(cfg.api_token, "kept");
    assert_eq!(cfg.password, "also-kept");
    assert!(!cfg.enable_library_refresh);
    assert_eq!(app.clouddrive.config(), cfg);
    Ok(())
}

async fn check_direct_link_merge(app: &TestApp, token: &str) -> Result<()> {
    use emby_playback::direct_link::{DIRECT_LINK_SETTING_KEY as KEY, DirectLinkConfig};
    const ROUTE: &str = "/Linlang/DirectLink/Config";
    let pool = &app.state.db;
    let stored = DirectLinkConfig {
        resolver_url: "https://resolver.example/".into(),
        auth_token: "kept".into(),
        allow_fallback: false,
        ..Default::default()
    };
    settings::set(pool, KEY, &serde_json::to_string(&stored)?).await?;
    app.post_auth(ROUTE, token)
        .json(&json!({"TimeoutMs": 4500}))
        .send()
        .await?
        .error_for_status()?;
    let saved = settings::get(pool, KEY).await?.unwrap();
    let config = DirectLinkConfig::parse_json_str(&saved)?;
    assert_eq!(
        config,
        DirectLinkConfig {
            timeout_ms: 4500,
            ..stored
        }
    );

    let mut invalid = serde_json::to_value(config)?;
    invalid["TimeoutMs"] = json!(1);
    let raw = invalid.to_string();
    settings::set(pool, KEY, &raw).await?;
    for patch in [
        json!({"Enabled": false}),
        json!({"ResolverUrl": "https://new.example/"}),
        json!({"AuthToken": "replacement"}),
    ] {
        let response = app.post_auth(ROUTE, token).json(&patch).send().await?;
        assert_eq!(response.status(), 503);
        assert_eq!(
            settings::get(pool, KEY).await?.as_deref(),
            Some(raw.as_str())
        );
    }
    assert_eq!(app.get_auth(ROUTE, token).send().await?.status(), 503);
    settings::set(pool, KEY, &saved).await?;
    app.get_auth(ROUTE, token)
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

async fn check_track_preferences(app: &TestApp, token: &str) -> Result<()> {
    let pool = &app.state.db;
    let tracks = PLAYBACK_TRACK_PREFERENCES_SETTING_KEY;
    let malformed = r#"{"SubtitleMode":"Bogus","Secret":"never-return-this"}"#;
    settings::set(pool, tracks, malformed).await?;
    let response = app.get_auth("/System/Configuration", token).send().await?;
    assert_eq!(response.status(), 500);
    let error: Value = response.json().await?;
    assert_eq!(error["error_code"], "InternalError");
    assert!(!error.to_string().contains("never-return-this"));
    let update = app
        .post_auth("/System/Configuration", token)
        .json(&json!({"PlaybackTrackPreferences":{"PreferAssSubtitles":"yes"}}))
        .send()
        .await?;
    assert_eq!(update.status(), 400);
    let previous_name = settings::get(pool, "server_name").await?;
    let partial = app
        .post_auth("/System/Configuration", token)
        .json(&json!({
            "ServerName":"must not be committed",
            "PlaybackTrackPreferences":{"SubtitleMode":"OnlyForced"}
        }))
        .send()
        .await?;
    assert_eq!(partial.status(), 500);
    assert_eq!(settings::get(pool, "server_name").await?, previous_name);
    assert_eq!(
        settings::get(pool, tracks).await?.as_deref(),
        Some(malformed)
    );
    let replacement = emby_playback::track_selection::PlaybackTrackPreferences {
        audio_language_order: vec!["jpn".into()],
        ..Default::default()
    };
    let repair = app
        .post_auth("/System/Configuration", token)
        .json(&json!({"PlaybackTrackPreferences":replacement}))
        .send()
        .await?;
    assert!(repair.status().is_success());
    app.post_auth("/System/Configuration", token)
        .json(&json!({"PlaybackTrackPreferences":{"SubtitleMode":"only_forced"}}))
        .send()
        .await?
        .error_for_status()?;
    let config: Value = app
        .get_auth("/System/Configuration", token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        config["PlaybackTrackPreferences"]["SubtitleMode"],
        "OnlyForced"
    );
    assert_eq!(
        config["PlaybackTrackPreferences"]["AudioLanguageOrder"],
        json!(["jpn"])
    );
    Ok(())
}

async fn check_corrupt_settings(app: &TestApp, token: &str) -> Result<()> {
    check_direct_link_merge(app, token).await?;
    check_track_preferences(app, token).await?;
    let pool = &app.state.db;
    let live = app.clouddrive.config();
    let activity: i64 = sqlx::query_scalar(
        "INSERT INTO playback_activity (started_at, user_id_raw, item_type, item_name)
         VALUES (now() - interval '120 days', 'user', 'Movie', 'Keep') RETURNING id",
    )
    .fetch_one(pool)
    .await?;
    for raw in [
        r#"{"ApiToken":"secret","#,
        r#"{"CloudDriveUrl":"https://nas","ApiToken":"kept","Passwrod":"keep"}"#,
        r#"{"CloudDriveUrl":"ftp://nas","ApiToken":"kept","Password":"keep"}"#,
        r#"{"CloudDriveUrl":"https://user@nas","ApiToken":"kept"}"#,
        r#"{"CloudDriveUrl":"https://nas?token=x","ApiToken":"kept"}"#,
        r#"{"CloudDriveUrl":"https://nas#frag","ApiToken":"kept"}"#,
        r#"{"CloudDriveUrl":"https://nas","ApiToken":"kept","PrefetchHeadMegabytes":0}"#,
    ] {
        check_rejected_setting(
            app,
            token,
            CLOUDDRIVE_SETTING_KEY,
            CLOUD,
            raw,
            json!({"EnablePlaybackPrefetch":true}),
        )
        .await?;
        assert_eq!(app.clouddrive.config(), live);
    }
    for (key, route, raw, patch) in [
        (
            COVER_GENERATOR_SETTING_KEY,
            "/Linlang/CoverGenerator/Config",
            r#"{"Targets":{"library:1":{}},"#,
            json!({"RespectManualCovers":false}),
        ),
        (
            ENHANCEMENTS_SETTING_KEY,
            "/Linlang/Enhancements",
            r#"{"EnableEpisodeCatchUp":true,"#,
            json!({"Global":{"MediaInfoConcurrency":4}}),
        ),
    ] {
        check_rejected_setting(app, token, key, route, raw, patch).await?;
    }
    for raw in [
        r#"{"RetentionDays":0,"#,
        "{}",
        r#"{"retention_days":0}"#,
        r#"{"RetentionDay":0}"#,
        r#"{"RetentionDays":90,"Unknown":false}"#,
    ] {
        check_rejected_setting(
            app,
            token,
            PLAYBACK_REPORTING_SETTING_KEY,
            PLAYBACK,
            raw,
            json!({"Enabled":true,"RetentionDays":90,"IgnoreShortPlays":true,"MinDurationSecs":15}),
        )
        .await?;
        let cleanup = app
            .post_auth("/Linlang/PlaybackStats/Cleanup", token)
            .json(&json!({"Mode":"expired"}))
            .send()
            .await?;
        assert_eq!(cleanup.status(), 500);
        let retained: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM playback_activity WHERE id = $1)")
                .bind(activity)
                .fetch_one(pool)
                .await?;
        assert!(retained);
        assert_eq!(
            settings::get(pool, PLAYBACK_REPORTING_SETTING_KEY)
                .await?
                .as_deref(),
            Some(raw)
        );
    }
    Ok(())
}

async fn check_rejected_setting(
    app: &TestApp,
    token: &str,
    key: &str,
    route: &str,
    raw: &str,
    patch: Value,
) -> Result<()> {
    let pool = &app.state.db;
    settings::set(pool, key, raw).await?;
    for request in [
        app.get_auth(route, token),
        app.post_auth(route, token).json(&patch),
    ] {
        let response = request.send().await?;
        assert_eq!(response.status(), 500, "{route}");
        let body: Value = response.json().await?;
        assert_eq!(body["error_code"], "InternalError");
        assert_eq!(settings::get(pool, key).await?.as_deref(), Some(raw));
    }
    Ok(())
}
