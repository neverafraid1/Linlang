//! HTTP aliases and error contracts not exercised by the business scenarios.
//! Use one disposable catalog. No credentials, real files, remote services,
//! or background task consumers are needed to reach these branches.
use super::{Catalog, with_catalog};
use crate::common::{empty_media_insert, insert_test_library};
use base64::Engine;
use emby_db::repo::items;
use reqwest::RequestBuilder;
use serde_json::{Value, json};

async fn check(request: RequestBuilder, expected: u16) {
    let response = request.send().await.unwrap();
    assert_eq!(response.status(), expected, "{}", response.url().path());
    // Finish each response before testing the next operation on the same file.
    response.bytes().await.unwrap();
}

// Build requests in batches, then execute them in declaration order so file
// updates and their subsequent reads have a single explicit ordering.
async fn check_all(cases: Vec<(u16, RequestBuilder)>) {
    for (status, request) in cases {
        check(request, status).await;
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn supplemental_http_contracts() {
    with_catalog(exercise_routes).await;
}

async fn exercise_routes(Catalog { app, pool, dir }: Catalog) {
    let suffix = "contract";
    let (user_id, token, session) = app
        .create_and_login_user(&pool, &format!("sql-{suffix}"), true)
        .await;
    let (other, restricted, _) = app
        .create_and_login_user(&pool, &format!("other-{suffix}"), false)
        .await;

    let directory = dir.path().to_str().unwrap();
    let lib = insert_test_library(&pool, &format!("audit-{suffix}"), "movies").await;
    sqlx::query("UPDATE libraries SET paths=jsonb_build_array($1::text) WHERE id=$2")
        .bind(directory)
        .bind(lib)
        .execute(&pool)
        .await
        .unwrap();
    let mut movie_row = empty_media_insert(format!("case-{suffix}"), "Movie", lib);
    let path = dir.path().join("case.mkv");
    movie_row.path = Some(path.to_string_lossy().to_string());
    movie_row.container = Some("mkv".into());
    movie_row.run_time_ticks = Some(18000000000);
    movie_row.genres = json!(["Audit"]);
    movie_row.people =
        json!([{"Id":format!("sql-{suffix}"),"Name":format!("Case-{suffix}"),"Type":"Actor"}]);
    let id = items::insert(&pool, &movie_row).await.unwrap();
    let tasks: Value = app
        .get_auth("/ScheduledTasks", &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let task = tasks.as_array().unwrap().first().unwrap()["Id"]
        .as_str()
        .unwrap();
    let collection: Value = app
        .post_auth(&format!("/Collections?Name=Test-{suffix}&Ids={id}"), &token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let box_id = collection["Id"].as_str().unwrap();
    let png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";

    let portrait = dir.path().join("portrait.png");
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(png)
        .unwrap();
    std::fs::write(&portrait, &bytes).unwrap();
    emby_db::repo::images::upsert_user_image(
        &pool,
        user_id,
        "Primary",
        0,
        portrait.to_str().unwrap(),
        "audit",
        Some(1),
        Some(1),
        bytes.len() as i64,
        "png",
    )
    .await
    .unwrap();
    let genre = emby_db::repo::taxonomy::ensure_genre_rows(&pool, &["Audit".to_owned()])
        .await
        .unwrap()
        .pop()
        .unwrap();
    let genre_path = dir.path().join("genre.png");
    std::fs::write(&genre_path, &bytes).unwrap();
    emby_db::repo::images::upsert_owner_image(
        &pool,
        "Genre",
        genre.id,
        "Primary",
        0,
        genre_path.to_str().unwrap(),
        "audit",
        Some(1),
        Some(1),
        bytes.len() as i64,
        "png",
    )
    .await
    .unwrap();
    let temporary = insert_test_library(&pool, &format!("remove-{suffix}"), "movies").await;
    sqlx::query("UPDATE libraries SET paths=jsonb_build_array($1::text,$2::text) WHERE id=$3")
        .bind(format!("{directory}/tmp1"))
        .bind(format!("{directory}/tmp2"))
        .bind(temporary)
        .execute(&pool)
        .await
        .unwrap();

    let media_source_id = format!("mediasource_{id}");
    let get = |path: &str| app.get_auth(path, &token);
    let head = |path: &str| {
        app.client
            .head(format!("{}{path}", app.base_url))
            .header("X-Emby-Token", &token)
    };
    let post = |path: &str| app.post_auth(path, &token);
    let delete = |path: &str| app.delete_auth(path, &token);
    let subtitle = || {
        post(&format!("/Videos/{id}/Subtitles")).json(&json!({
            "Data":"MQowMDowMDowMCwwMDAgLS0+IDAwOjAwOjAxLDAwMAphdWRpdAo=",
            "Format":"srt", "Language":"eng"
        }))
    };
    let upload = || async {
        let response = subtitle().send().await.unwrap();
        assert_eq!(response.status(), 200);
        response.json::<Value>().await.unwrap()["SubtitleStreamIndex"]
            .as_i64()
            .unwrap()
    };

    let sub = upload().await;

    // The Emby avatar POST is a compatibility acknowledgement. The image was seeded independently.
    check(
        post(&format!("/Users/{user_id}/Images/Primary")).body(png),
        204,
    )
    .await;
    check(post(&format!("/Items/{id}/Images/Primary")).body(png), 204).await;
    check(post(&format!("/Users/{user_id}/FavoriteItems/{id}")), 200).await;

    // Authenticated reads, explicit HEADs and compatibility responses.
    check_all(vec![
        (200, get("/Auth/Providers")),
        (200, get("/Devices")),
        (200, get("/Devices/CameraUploads?DeviceId=file-audit")),
        (200, get("/Encoding/CodecConfiguration/Defaults")),
        (200, get("/Encoding/CodecInformation/Video")),
        (200, get("/Encoding/PublicToneMapOptions")),
        (200, get("/Encoding/ToneMapOptions")),
        (200, get("/Environment/DefaultDirectoryBrowser")),
        (200, get(&format!("/Environment/DirectoryContents?Path={directory}"))),
        (200, get("/Environment/Drives")),
        (200, get("/Environment/NetworkDevices")),
        (200, get(&format!("/Environment/NetworkShares?Path={directory}"))),
        (200, get("/ExtendedVideoTypes")),
        (200, get("/Features")),
        (200, head("/Genres/Audit/Images/Primary")),
        (200, get("/Genres/Audit/Images/Primary/0")),
        (200, head("/Genres/Audit/Images/Primary/0")),
        (400, get("/Images/Remote")),
        (200, get("/ItemTypes")),
        (400, get("/Items/RemoteSearch/Image")),
        (404, get(&format!("/Items/{id}"))),
        (404, head(&format!("/Items/{id}"))),
        (200, get(&format!("/Items/{id}/CriticReviews"))),
        (200, get(&format!("/Items/{id}/ExternalIdInfos"))),
        (200, head(&format!("/Items/{id}/Images/Primary"))),
        (200, head(&format!("/Items/{id}/Images/Primary/0"))),
        (200, head(&format!("/Items/{id}/Images/Primary/0/x/jpg/128/128/0/0"))),
        (200, head(&format!("/Items/{id}/Images/Primary/0/x/jpg/128/128/0/0/0"))),
        (200, get(&format!("/Items/{id}/InstantMix"))),
        (200, get(&format!("/Items/{id}/MetadataEditor"))),
        (200, get(&format!("/Items/{id}/RemoteImages/Providers"))),
        (200, get(&format!("/Items/{id}/RemoteSearch/Subtitles/eng"))),
        (200, get(&format!("/Items/{id}/ThemeMedia"))),
        (200, get(&format!("/Items/{id}/ThemeSongs"))),
        (200, get(&format!("/Items/{id}/ThemeVideos"))),
        (200, get(&format!("/Items/{id}/ThumbnailSet"))),
        (200, get(&format!(
            "/Items/{id}/{media_source_id}/Subtitles/{sub}/Stream.srt"
        ))),
        (200, head(&format!(
            "/Items/{id}/{media_source_id}/Subtitles/{sub}/Stream.srt"
        ))),
        (200, get(&format!(
            "/Items/{id}/{media_source_id}/Subtitles/{sub}/0/Stream.srt"
        ))),
        (200, head(&format!(
            "/Items/{id}/{media_source_id}/Subtitles/{sub}/0/Stream.srt"
        ))),
        (200, get("/Library/MediaFolders")),
        (200, get("/Library/PhysicalPaths")),
        (200, get("/Library/SelectableMediaFolders")),
        (200, get("/Linlang/Backups")),
        (400, get("/Linlang/Backups/absent")),
        (200, get("/Linlang/MetadataProviders")),
        (200, get("/Localization/Countries")),
        (200, get("/Localization/Cultures")),
        (200, get("/Localization/Options")),
        (200, get("/Localization/ParentalRatings")),
        (404, get(&format!("/MediaInfo/PlaybackInfo/{id}"))),
        (200, get(&format!("/Movies/{id}/Similar"))),
        (200, get("/Notifications/Services/Configured")),
        (200, head(&format!("/Persons/Case-{suffix}/Images/Primary"))),
        (200, get(&format!("/Persons/Case-{suffix}/Images/Primary/0"))),
        (200, get("/Playback/BitrateTest?Size=64")),
        (200, get(&format!("/Playlists/{id}/InstantMix"))),
        (500, get("/Providers/Subtitles/Subtitles/invalid")),
        (200, get(&format!("/ScheduledTasks/{task}"))),
        (200, get("/Search/Hints?SearchTerm=case")),
        (200, get(&format!("/Shows/{id}/Similar"))),
        (200, get("/StreamLanguages")),
        (404, get("/Studios/absent/Images/Primary")),
        (404, head("/Studios/absent/Images/Primary")),
        (404, get("/Studios/absent/Images/Primary/0")),
        (404, head("/Studios/absent/Images/Primary/0")),
        (200, get("/SubtitleCodecs")),
        (200, get("/System/Endpoint")),
        (200, get("/System/Info")),
        (404, head("/System/Info/Public")),
        (404, get("/System/Logs/Log?Name=ll-missing.log")),
        (404, get("/System/Logs/ll-missing.log")),
        (404, get("/System/Logs/ll-missing.log/Lines")),
        (200, get("/System/Ping")),
        (204, get("/System/ReleaseNotes")),
        (200, get("/System/ReleaseNotes/Versions")),
        (200, get("/System/WakeOnLanInfo")),
        (200, get("/Trailers")),
        (200, get(&format!("/Trailers/{id}/Similar"))),
        (403, get(&format!("/Users/ItemAccess?ItemId={id}"))),
        (404, get(&format!("/Users/{user_id}/Configuration"))),
        (404, get(&format!("/Users/{user_id}/FavoriteItems/{id}"))),
        (200, head(&format!("/Users/{user_id}/Images/Primary"))),
        (200, get(&format!("/Users/{user_id}/Images/Primary/0"))),
        (200, get(&format!("/Users/{user_id}/Items/Root"))),
        (200, get(&format!("/Users/{user_id}/Items/{id}/Intros"))),
        (200, get(&format!("/Users/{user_id}/Items/{id}/LocalTrailers"))),
        (200, get(&format!("/Users/{user_id}/Items/{id}/SpecialFeatures"))),
        (404, get(&format!("/Users/{user_id}/Policy"))),
        (200, get(&format!("/Users/{user_id}/Views/DisplayPreferences"))),
        (404, get(&format!(
            "/Videos/ActiveEncodings?DeviceId=dev-sql-{suffix}"
        ))),
        (404, head(&format!(
            "/Videos/ActiveEncodings?DeviceId=dev-sql-{suffix}"
        ))),
        (400, get(&format!("/Videos/{id}/hls/0/0.ts"))),
        (400, head(&format!("/Videos/{id}/hls/0/0.ts"))),
        (200, get(&format!("/Videos/{id}/index.bif"))),
        (503, get(&format!("/Videos/{id}/live.m3u8"))),
        (200, head(&format!("/Videos/{id}/live.m3u8"))),
        (200, get(&format!("/Videos/{id}/live_subtitles.m3u8?MediaSourceId={media_source_id}&CurrentSubtitleStreamIndex={sub}&SubtitleSegmentLength=5"))),
        (503, get(&format!("/Videos/{id}/main.m3u8"))),
        (200, head(&format!("/Videos/{id}/main.m3u8"))),
        (200, head(&format!("/Videos/{id}/master.m3u8"))),
        (404, get(&format!(
            "/Videos/{id}/{media_source_id}/Attachments/0/Stream"
        ))),
        (200, head(&format!(
            "/Videos/{id}/{media_source_id}/Subtitles/{sub}/Stream.srt"
        ))),
        (200, get(&format!(
            "/Videos/{id}/{media_source_id}/Subtitles/{sub}/0/Stream.srt"
        ))),
        (200, head(&format!(
            "/Videos/{id}/{media_source_id}/Subtitles/{sub}/0/Stream.srt"
        ))),
        (404, get(&format!("/Videos/{id}/0/stream.aac"))),
        (404, get(&format!("/Videos/{id}/0/stream.ts"))),
        (200, get("/swagger")),
        (200, get("/swagger.json")),
        (404, get("/web/ConfigurationPage")),
        (200, get("/web/ConfigurationPages")),
        (500, get("/web/strings")),
        (500, get("/web/stringset")),
    ]).await;

    // Mutations are limited to the isolated database and the temporary directory.
    check_all(vec![
        (
            204,
            post(&format!("/Collections/{box_id}/Items/Delete?Ids={id}")).json(&json!({})),
        ),
        (404, app.delete_auth("/Devices/CameraUploads", &restricted)),
        (
            500,
            app.post_auth("/Devices/CameraUploads", &restricted)
                .json(&json!({})),
        ),
        (204, post("/Encoding/FfmpegOptions").json(&json!({}))),
        (204, post("/Encoding/PublicToneMapOptions").json(&json!({}))),
        (
            200,
            post("/Environment/DirectoryContents").json(&json!({"Path": directory})),
        ),
        (
            204,
            post("/Environment/ValidatePath").json(&json!({"Path": directory})),
        ),
        (204, post("/Items/Access").json(&json!({}))),
        (200, post("/Items/RemoteSearch/Book").json(&json!({}))),
        (200, post("/Items/RemoteSearch/BoxSet").json(&json!({}))),
        (200, post("/Items/RemoteSearch/Game").json(&json!({}))),
        (200, post("/Items/RemoteSearch/MusicAlbum").json(&json!({}))),
        (
            200,
            post("/Items/RemoteSearch/MusicArtist").json(&json!({})),
        ),
        (200, post("/Items/RemoteSearch/MusicVideo").json(&json!({}))),
        (200, post("/Items/RemoteSearch/Person").json(&json!({}))),
        (200, post("/Items/RemoteSearch/Series").json(&json!({}))),
        (200, post("/Items/RemoteSearch/Trailer").json(&json!({}))),
        (204, post("/Items/Shared/Leave").json(&json!({}))),
        (
            204,
            post(&format!("/Items/{id}/Images/Primary/Delete")).json(&json!({})),
        ),
        (
            204,
            post(&format!("/Items/{id}/Images/Primary/0")).body(png),
        ),
        (
            204,
            post(&format!("/Items/{id}/Images/Primary/0/Delete")).json(&json!({})),
        ),
        (
            400,
            post(&format!("/Items/{id}/Images/Primary/0/Url")).json(&json!({})),
        ),
        (
            204,
            post(&format!("/Items/{id}/MakePrivate")).json(&json!({})),
        ),
        (
            204,
            post(&format!("/Items/{id}/MakePublic")).json(&json!({})),
        ),
        (
            500,
            post(&format!("/Items/{id}/RemoteSearch/Subtitles/invalid")).json(&json!({})),
        ),
        (204, delete(&format!("/Items/{id}/Subtitles/{sub}"))),
    ])
    .await;

    let sub = upload().await;
    check_all(vec![
        (
            204,
            post(&format!("/Items/{id}/Subtitles/{sub}/Delete")).json(&json!({})),
        ),
        (
            204,
            post("/Library/Media/Updated").json(&json!({"Updates": []})),
        ),
        (
            204,
            post("/Library/Movies/Added").json(&json!({"Updates": []})),
        ),
        (
            204,
            post("/Library/Movies/Updated").json(&json!({"Updates": []})),
        ),
        (
            204,
            post("/Library/Series/Added").json(&json!({"Updates": []})),
        ),
        (
            204,
            post("/Library/Series/Updated").json(&json!({"Updates": []})),
        ),
    ])
    .await;

    // Deny destructive operations before dispatching work.
    check_all(vec![
        (
            403,
            app.post_auth("/Linlang/Backups", &restricted)
                .json(&json!({})),
        ),
        (
            403,
            app.post_auth("/Linlang/Backups/Upload", &restricted)
                .json(&json!({})),
        ),
        (
            403,
            app.post_auth("/Linlang/Backups/absent/Restore", &restricted)
                .json(&json!({})),
        ),
        (204, delete("/Linlang/Scrobble/trakt/Logs")),
        (
            204,
            post("/LiveStreams/Close?LiveStreamId=absent").json(&json!({})),
        ),
        (
            204,
            post("/LiveStreams/MediaInfo?LiveStreamId=absent").json(&json!({})),
        ),
        (400, post("/LiveStreams/Open").json(&json!({}))),
        (204, delete(&format!("/ScheduledTasks/Running/{task}"))),
        (
            204,
            post(&format!("/ScheduledTasks/Running/{task}/Delete")).json(&json!({})),
        ),
        (
            204,
            post(&format!("/ScheduledTasks/{task}/Triggers")).json(&json!([])),
        ),
        (
            204,
            post(&format!("/Sessions/{session}/Command"))
                .json(&json!({"Name": "GoHome", "Arguments": {}})),
        ),
        (
            204,
            post(&format!("/Sessions/{session}/Command/GoHome")).json(&json!({})),
        ),
        (
            204,
            post(&format!(
                "/Sessions/{session}/Playing?PlayCommand=PlayNow&ItemIds={id}"
            ))
            .json(&json!({})),
        ),
        (
            204,
            post(&format!("/Sessions/{session}/System/GoHome")).json(&json!({})),
        ),
        (204, post(&format!("/Sessions/{session}/Users/{other}"))),
        (204, delete(&format!("/Sessions/{session}/Users/{other}"))),
        (204, post(&format!("/Sessions/{session}/Users/{other}"))),
        (
            204,
            post(&format!("/Sessions/{session}/Users/{other}/Delete")).json(&json!({})),
        ),
        (
            204,
            post(&format!("/Sessions/{session}/Viewing?ItemId={id}")).json(&json!({})),
        ),
        (204, post("/System/Configuration/Partial").json(&json!({}))),
        (200, post("/System/Ping").json(&json!({}))),
        (
            403,
            app.post_auth("/System/Restart", &restricted)
                .json(&json!({})),
        ),
        (
            403,
            app.post_auth("/System/Shutdown", &restricted)
                .json(&json!({})),
        ),
        (
            400,
            post(&format!("/UserSettings/{user_id}")).json(&json!({})),
        ),
        (
            204,
            post(&format!("/Users/{user_id}/Connect/Link/Delete")).json(&json!({})),
        ),
        (200, delete(&format!("/Users/{user_id}/FavoriteItems/{id}"))),
        (204, delete(&format!("/Users/{user_id}/Images/Primary"))),
        (
            204,
            post(&format!("/Users/{user_id}/Images/Primary/Delete")).json(&json!({})),
        ),
        (
            204,
            post(&format!("/Users/{user_id}/Images/Primary/0")).body(png),
        ),
        (
            204,
            post(&format!("/Users/{user_id}/Images/Primary/0/Delete")).json(&json!({})),
        ),
        (200, delete(&format!("/Users/{user_id}/Items/{id}/Rating"))),
        (
            200,
            post(&format!("/Users/{user_id}/Items/{id}/Rating/Delete")).json(&json!({})),
        ),
        (
            200,
            post(&format!("/Users/{user_id}/PlayedItems/{id}/Delete")).json(&json!({})),
        ),
        (
            204,
            post(&format!("/Users/{user_id}/PlayingItems/{id}/Delete")).json(&json!({})),
        ),
        (
            204,
            post(&format!("/Users/{user_id}/Views/DisplayPreferences")).json(&json!({})),
        ),
        (204, delete("/Videos/ActiveEncodings")),
        (204, post("/Videos/ActiveEncodings/Delete").json(&json!({}))),
    ])
    .await;

    let sub = upload().await;
    check(
        delete(&format!(
            "/Videos/{id}/MediaSources/{media_source_id}/Subtitles/{sub}"
        )),
        204,
    )
    .await;

    let sub = upload().await;
    check(
        post(&format!("/Videos/{id}/Subtitles/{sub}/Delete")).json(&json!({})),
        204,
    )
    .await;

    // Remove only the extra library. The temporary directory is owned by this test.
    check(delete(&format!("/Library/VirtualFolders/Paths?Id={temporary}&Path={directory}/tmp2&RefreshLibrary=false")), 204).await;
    check(
        post(&format!(
            "/Library/VirtualFolders/Delete?Id={temporary}&RefreshLibrary=false"
        ))
        .json(&json!({})),
        204,
    )
    .await;
    check(
        post(&format!("/Users/{other}/Delete")).json(&json!({})),
        204,
    )
    .await;

    // Exercise both bulk delete forms with files that belong to this test.
    check(
        post(&format!("/Users/{user_id}/Policy")).json(&json!({
            "IsAdministrator": true, "EnableAllFolders": true, "EnableContentDeletion": true,
        })),
        204,
    )
    .await;
    for (i, use_post) in [false, true].into_iter().enumerate() {
        let file = dir.path().join(format!("delete-{i}.mkv"));
        std::fs::write(&file, b"test").unwrap();
        let mut item = empty_media_insert(format!("delete-{i}"), "Movie", lib);
        item.path = Some(file.to_string_lossy().into_owned());
        let target = items::insert(&pool, &item).await.unwrap();
        let req = if use_post {
            post("/Items/Delete").json(&json!({"Ids":[target]}))
        } else {
            delete(&format!("/Items?Ids={target}"))
        };
        check(req, 204).await;
        assert!(
            items::entity_id_for_version(&pool, target)
                .await
                .unwrap()
                .is_none()
        );
        assert!(!file.try_exists().unwrap());
    }
}
