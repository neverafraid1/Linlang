use crate::common::{TestApp, insert_test_library, wait_for_blocked_query};
use anyhow::Result;
use emby_app::cover_generator::{COVER_GENERATOR_SETTING_KEY, DEFAULT_COVER_FONT};
use emby_db::repo::{images, settings};
use serde_json::{Value, json};

pub(super) async fn check_publication(app: &TestApp, token: &str) -> Result<()> {
    let pool = &app.state.db;
    let library = insert_test_library(pool, "Cover publication", "movies").await;
    let key = format!("library:{library}");
    let mut upload = pool.begin().await?;
    let pid: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM libraries WHERE id=$1 FOR NO KEY UPDATE")
            .bind(library)
            .fetch_one(&mut *upload)
            .await?;
    sqlx::query("INSERT INTO images (library_id,image_type,path,tag) VALUES ($1,'Primary','manual.png','manual')")
        .bind(library).execute(&mut *upload).await?;
    // The batch sees an empty slot at render time. Commit the manual upload
    // only after the publisher has reached the same owner lock.
    let request = app
        .post_auth("/Linlang/CoverGenerator/GenerateBatch", token)
        .json(&json!({"TargetKeys": [&key], "Force": false}))
        .send();
    let (response, released) = tokio::join!(request, async {
        let (_, sql) = wait_for_blocked_query(&mut upload, pid).await?;
        assert!(sql.contains("libraries") && sql.contains("FOR "), "{sql}");
        upload.commit().await?;
        anyhow::Ok(())
    });
    released?;
    let result: Value = response?.error_for_status()?.json().await?;
    assert_eq!(result["SkippedManual"], 1);
    assert_eq!(result["Generated"], 0);
    assert_eq!(result["Results"][0]["ImageTag"], "manual");

    let font = app.state.config.data_dir.join("fonts/test.ttf");
    tokio::fs::create_dir_all(app.state.config.data_dir.join("fonts")).await?;
    tokio::fs::write(&font, b"original font").await?;
    let config = "/Linlang/CoverGenerator/Config";
    // Saving the displayed defaults must preserve a missing or sparse row.
    for stored in [None, Some(r#"{"RespectManualCovers":true}"#)] {
        if let Some(raw) = stored {
            settings::set(pool, COVER_GENERATOR_SETTING_KEY, raw).await?;
        }
        app.post_auth(config, token)
            .json(&json!({"DefaultFont": DEFAULT_COVER_FONT, "RespectManualCovers": true}))
            .send()
            .await?
            .error_for_status()?;
        assert_eq!(
            settings::get(pool, COVER_GENERATOR_SETTING_KEY)
                .await?
                .as_deref(),
            stored
        );
    }
    app.post_auth(config, token)
        .json(&json!({"DefaultFont": "custom:test.ttf"}))
        .send()
        .await?
        .error_for_status()?;
    let original = settings::get(pool, COVER_GENERATOR_SETTING_KEY).await?;
    // This database belongs exclusively to the settings test. Reject the
    // second write in the publication, after the image slot has been updated.
    sqlx::query("ALTER TABLE server_settings ADD CONSTRAINT reject_cover_edit CHECK (key <> 'linlang_cover_generator_v1') NOT VALID")
        .execute(pool).await?;
    let generated = app
        .post_auth("/Linlang/CoverGenerator/Generate", token)
        .json(&json!({"TargetKey": key, "Font": DEFAULT_COVER_FONT}))
        .send()
        .await;
    let delete = "/Linlang/CoverGenerator/Fonts/custom:test.ttf";
    let deleted = app.delete_auth(delete, token).send().await;
    sqlx::query("ALTER TABLE server_settings DROP CONSTRAINT reject_cover_edit")
        .execute(pool)
        .await?;

    assert_eq!(generated?.status(), 500);
    assert_eq!(
        images::get_owner_image_path_and_tag(pool, "Library", library, "Primary", 0).await?,
        Some(("manual.png".into(), "manual".into()))
    );
    assert_eq!(deleted?.status(), 500);
    assert_eq!(tokio::fs::read(&font).await?, b"original font");
    assert_eq!(
        settings::get(pool, COVER_GENERATOR_SETTING_KEY).await?,
        original
    );

    assert_eq!(app.delete_auth(delete, token).send().await?.status(), 204);
    assert!(!tokio::fs::try_exists(&font).await?);
    let cfg: Value = app
        .get_auth(config, token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(cfg["DefaultFont"], DEFAULT_COVER_FONT);
    Ok(())
}
