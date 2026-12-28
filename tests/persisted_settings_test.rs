//! Corruption and recovery of server-wide settings in a private database.

use crate::common::{TestApp, test_database_url};
use anyhow::Result;
use emby_app::cover_generator::COVER_GENERATOR_SETTING_KEY;
use emby_clouddrive::{CLOUDDRIVE_SETTING_KEY, CloudDriveConfig};
use emby_core::{
    playback_reporting::PLAYBACK_REPORTING_SETTING_KEY, state::ENHANCEMENTS_SETTING_KEY,
};
use emby_db::repo::settings;
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection};

const CLOUD: &str = "/Linlang/CloudDrive/Config";
const PLAYBACK: &str = "/Linlang/PlaybackStats/Settings";

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL 18 test database"]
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
        check_cloud_merge(&app, &token).await?;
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
    assert_eq!(app.state.clouddrive.config(), cfg);
    Ok(())
}

async fn check_corrupt_settings(app: &TestApp, token: &str) -> Result<()> {
    let pool = &app.state.db;
    let live = app.state.clouddrive.config();
    let activity: i64 = sqlx::query_scalar(
        "INSERT INTO playback_activity (started_at, user_id_raw, item_type, item_name)
         VALUES (now() - interval '120 days', 'user', 'Movie', 'Keep') RETURNING id",
    )
    .fetch_one(pool)
    .await?;
    for (key, route, raw, patch) in [
        (
            CLOUDDRIVE_SETTING_KEY,
            CLOUD,
            r#"{"ApiToken":"secret","#,
            json!({"EnablePlaybackPrefetch":true}),
        ),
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
        (
            PLAYBACK_REPORTING_SETTING_KEY,
            PLAYBACK,
            r#"{"RetentionDays":0,"#,
            json!({"Enabled":true,"RetentionDays":90,"IgnoreShortPlays":true,"MinDurationSecs":15}),
        ),
    ] {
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
    }
    assert_eq!(app.state.clouddrive.config(), live);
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
    Ok(())
}
