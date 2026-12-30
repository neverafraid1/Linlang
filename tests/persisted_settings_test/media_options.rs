use super::*;
use emby_db::repo::libraries;

pub(super) async fn check_library_enhancements(app: &TestApp, token: &str) -> Result<()> {
    const ROUTE: &str = "/Linlang/Enhancements";
    let pool = &app.state.db;
    let previous = settings::get(pool, ENHANCEMENTS_SETTING_KEY).await?;
    let first = crate::common::insert_test_library(pool, "first", "movies").await;
    let second = crate::common::insert_test_library(pool, "second", "movies").await;
    let virtual_id = libraries::insert(
        pool,
        "rules",
        "movies",
        &json!([]),
        &json!({"LinlangVirtualLibrary":{"Mode":"rules","Genres":["Drama"]}}),
    )
    .await?;
    let read =
        async |id| -> Result<Value> { Ok(libraries::get_by_id(pool, id).await?.unwrap().options) };
    let save = async |body: Value| app.post_auth(ROUTE, token).json(&body).send().await;
    let damaged = json!({"EnableMarkerDetection":"true"});
    libraries::update(pool, second, None, None, Some(&damaged)).await?;
    let batch = json!({"Global":{"MediaInfoConcurrency":4},"Libraries":[
        {"Id":first,"MarkerDetection":true,"MarkerDetectionOnScan":true},
        {"Id":second,"ExtractMediaInfo":true,"ChapterImageExtraction":false,"ChapterImageExtractionOnScan":true}
    ]});
    assert_eq!(app.get_auth(ROUTE, token).send().await?.status(), 500);
    assert_eq!(save(batch.clone()).await?.status(), 500);
    assert_eq!(read(first).await?, json!({}));
    assert_eq!(read(second).await?, damaged);
    assert_eq!(
        settings::get(pool, ENHANCEMENTS_SETTING_KEY).await?,
        previous
    );
    let owned = json!({"LinlangEmbyImport": {"Source":"A"}, "PathInfos":[{"Path":"/media"}]});
    libraries::update(pool, second, None, None, Some(&owned)).await?;
    for (id, status) in [(virtual_id, 400), (i64::MAX, 404)] {
        let invalid = json!({"Libraries":[
            {"Id":first,"MarkerDetection":true},
            {"Id":id.to_string(),"ExtractMediaInfo":true}
        ]});
        assert_eq!(save(invalid).await?.status(), status);
        assert_eq!(read(first).await?, json!({}));
    }
    let revisions = async || {
        sqlx::query_scalar::<_, String>(
            "SELECT xmin::text FROM libraries WHERE id IN ($1,$2) ORDER BY id",
        )
        .bind(first)
        .bind(second)
        .fetch_all(pool)
        .await
    };
    let before = revisions().await?;
    let unchanged: Value = save(json!({"Libraries":[
        {"Id":first,"RefreshMetadata":true,"MarkerDetection":false},
        {"Id":second,"ExtractMediaInfo":false,"ThumbnailIntervalSeconds":-1}
    ]}))
    .await?
    .error_for_status()?
    .json()
    .await?;
    assert_eq!(revisions().await?, before);
    let current: Value = app
        .get_auth(ROUTE, token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(unchanged, current);
    let virtual_id = virtual_id.to_string();
    assert!(
        current["Libraries"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry["Id"] != virtual_id)
    );
    assert_eq!(read(first).await?, json!({}));
    assert_eq!(read(second).await?, owned);
    for invalid in [
        json!([{"Id":first},{"Id":first}]),
        json!([{"Id":first,"ThumbnailIntervalSeconds":1}]),
    ] {
        assert_eq!(save(json!({"Libraries":invalid})).await?.status(), 400);
    }
    // An unrelated global edit must not recreate a manually cleared schedule.
    sqlx::query("UPDATE scheduled_tasks SET triggers = '[]' WHERE key = $1")
        .bind(emby_app::tasks::REFRESH_RECENT_EPISODES_TASK_KEY)
        .execute(pool)
        .await?;
    let saved: Value = save(batch).await?.error_for_status()?.json().await?;
    assert_eq!(saved["Global"]["MediaInfoConcurrency"], 4);
    let task =
        emby_db::repo::tasks::get_by_key(pool, emby_app::tasks::REFRESH_RECENT_EPISODES_TASK_KEY)
            .await?
            .unwrap();
    assert_eq!(task.triggers, json!([]));
    let before = read(first).await?;
    assert_eq!(
        before,
        json!({"EnableMarkerDetection":true,"EnableMarkerDetectionDuringLibraryScan":true})
    );
    let after = read(second).await?;
    assert_eq!(after["ExtractChapterImagesDuringLibraryScan"], false);
    for field in ["LinlangEmbyImport", "PathInfos"] {
        assert_eq!(after[field], owned[field]);
    }
    let tx = emby_db::begin_tx(pool).await?;
    let conflict = libraries::update_physical_options_if_current_tx(
        &tx,
        &[
            (first, before.clone(), json!({})),
            (second, owned, json!({})),
        ],
    )
    .await;
    assert!(matches!(conflict, Err(emby_db::DbError::Conflict(_))));
    tx.rollback().await?;
    assert_eq!(read(first).await?, before);
    assert_eq!(read(second).await?, after);
    Ok(())
}

pub(super) async fn check_encoding_patches(app: &TestApp, token: &str) -> Result<()> {
    const CODEC: &str = "/Encoding/CodecParameters?CodecId=V-E-libx264";
    const SUBS: &str = "/Encoding/SubtitleOptions";
    const TONE: &str = "/Encoding/FullToneMapOptions";
    let pool = &app.state.db;
    let read = async |route: &str| -> Result<Value> {
        Ok(app
            .get_auth(route, token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    };
    let save = async |route: &str, body: Value| -> Result<()> {
        app.post_auth(route, token)
            .json(&body)
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    };
    for (route, key) in [
        (CODEC, "encoding_codec_parameters_libx264"),
        (SUBS, "encoding_subtitle_options"),
        (TONE, "encoding_tone_map_options"),
    ] {
        let options = read(route).await?;
        save(route, options["Object"].clone()).await?;
        assert_eq!(settings::get(pool, key).await?, None);
        assert_eq!(read(route).await?["Object"], options["Object"]);
    }
    save(CODEC, json!({"Preset":"slow","ThreadCount":4})).await?;
    save(CODEC, json!({"ConstantRateFactor":21,"ThreadCount":null})).await?;
    let codec = read(CODEC).await?;
    assert_eq!(codec["Object"]["Preset"], "slow");
    assert_eq!(codec["Object"]["ConstantRateFactor"], 21);
    assert!(codec["Object"]["ThreadCount"].is_null());
    save(SUBS, json!({"SubtitleOptionsOcr":{"FontSizeFactor":120}})).await?;
    save(
        SUBS,
        json!({"SubtitleOptionsOcr":{"EnableOcrConversion":true}}),
    )
    .await?;
    let options = read(SUBS).await?;
    assert_eq!(
        options["Object"]["SubtitleOptionsOcr"]["FontSizeFactor"],
        120
    );
    assert_eq!(
        options["Object"]["SubtitleOptionsOcr"]["EnableOcrConversion"],
        true
    );
    let raw = settings::get(pool, "encoding_subtitle_options")
        .await?
        .unwrap();
    assert!(!raw.contains("OcrModels") && !raw.contains("OptionsVisibility"));
    save(SUBS, options["Object"].clone()).await?;
    assert_eq!(
        settings::get(pool, "encoding_subtitle_options").await?,
        Some(raw)
    );
    check_rejected_setting(
        app,
        token,
        "encoding_subtitle_options",
        SUBS,
        r#"{"SubtitleOptionsOcr":{"Unknown":"bad"}}"#,
        json!({"AllowAssToText":true}),
    )
    .await?;
    settings::set(pool, "hardware_acceleration", "not-a-backend").await?;
    for route in ["/System/Configuration", "/System/Configuration/Encoding"] {
        assert_eq!(app.get_auth(route, token).send().await?.status(), 500);
        assert_eq!(
            app.post_auth(route, token)
                .json(&json!({"EnableHardwareEncoding":true}))
                .send()
                .await?
                .status(),
            500
        );
        assert_eq!(
            settings::get(pool, "hardware_acceleration")
                .await?
                .as_deref(),
            Some("not-a-backend")
        );
    }
    save(
        "/System/Configuration",
        json!({"HardwareAcceleration":"none"}),
    )
    .await?;
    assert_eq!(
        read("/System/Configuration/Encoding").await?["EnableHardwareEncoding"],
        false
    );
    Ok(())
}
