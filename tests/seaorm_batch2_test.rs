use crate::common::{empty_media_insert, insert_test_library, test_pool};
use emby_db::repo::items;
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn media_item_projection_lite_vs_full_and_tx_backend_pid() {
    let pool = test_pool().await;
    let tx = emby_db::begin_tx(&pool).await.unwrap();
    let pid = tx.backend_pid().await.unwrap();
    assert!(pid > 0);
    let active: bool = sqlx::query_scalar(
        "SELECT EXISTS (
            SELECT 1 FROM pg_stat_activity
            WHERE pid = $1 AND pid <> pg_backend_pid()
              AND datname = current_database() AND xact_start IS NOT NULL
        )",
    )
    .bind(pid)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(active, "no transaction on backend {pid}");
    assert_eq!(tx.backend_pid().await.unwrap(), pid);
    tx.rollback().await.unwrap();

    let name = format!("projection-{}", Uuid::new_v4());
    let library = insert_test_library(&pool, &name, "movies").await;
    let mut movie = empty_media_insert(name.clone(), "Movie", library);
    movie.path = Some(format!("/media/{name}.mkv"));
    movie.date_modified = Some(movie.date_created);
    movie.premiere_date = Some(movie.date_created - chrono::Duration::days(10));
    movie.end_date = Some(movie.date_created - chrono::Duration::days(5));
    movie.run_time_ticks = Some(111);
    movie.video_codec = Some("h264".into());
    movie.audio_codec = Some("aac".into());
    movie.width = Some(1920);
    movie.height = Some(1080);
    movie.is_locked = true;
    movie.tmdb_collection_id = Some("123".into());
    movie.tmdb_collection_name = Some("Collection".into());
    movie.provider_ids = json!({"Tmdb": crate::common::unique_tmdb_id().to_string()});
    movie.image_tags = json!({"Primary": "poster"});
    movie.backdrop_image_tags = json!(["backdrop"]);
    movie.extra_data = json!({"entity": true, "shared": "entity"});
    movie.media_sources = json!([{"RunTimeTicks": 222}]);
    movie.media_streams = json!([{"Type": "Video"}]);
    movie.people = json!([{"Name": "Actor"}]);
    movie.genres = json!(["Drama"]);
    movie.studios = json!([{"Name": "Studio"}]);
    movie.tags = json!(["Tag"]);
    movie.chapters = json!([{"StartPositionTicks": 10}]);
    movie.external_urls = json!([{"Url": "https://example.org/movie"}]);
    movie.remote_trailers = json!([{"Url": "https://example.org/trailer"}]);
    movie.locked_fields = json!(["Name"]);
    let id = items::insert(&pool, &movie).await.unwrap();
    sqlx::query(
        "UPDATE media_versions SET extra_data = $2, date_modified = date_modified + INTERVAL '1 day'
         WHERE id = $1",
    )
    .bind(id)
    .bind(json!({"version": true, "shared": "version"}))
    .execute(&pool)
    .await
    .unwrap();

    // Compare each batch projection with the independent single-item query.
    let reference = items::get_by_id(&pool, id).await.unwrap().unwrap();
    assert_eq!(reference.provider_ids, movie.provider_ids);
    assert_eq!(reference.image_tags, movie.image_tags);
    assert_eq!(reference.backdrop_image_tags, movie.backdrop_image_tags);
    assert_eq!(reference.media_source_run_time_ticks, Some(222));
    assert_eq!(
        reference.extra_data,
        json!({"entity": true, "version": true, "shared": "version"})
    );
    for lite in [true, false] {
        let rows = items::get_by_ids_projected(&pool, &[id, id, 0], lite)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        macro_rules! assert_shared {
            ($($field:ident),+ $(,)?) => {
                $(assert_eq!(row.$field, reference.$field, "{} (lite={lite})", stringify!($field));)+
            };
        }
        assert_shared!(
            id,
            entity_id,
            presentation_id,
            guid,
            etag,
            name,
            original_title,
            sort_name,
            r#type,
            parent_id,
            series_id,
            season_id,
            index_number,
            parent_index_number,
            production_year,
            community_rating,
            official_rating,
            date_created,
            date_modified,
            premiere_date,
            end_date,
            run_time_ticks,
            is_folder,
            path,
            library_id,
            overview,
            tagline,
            video_codec,
            audio_codec,
            width,
            height,
            average_frame_rate,
            container,
            size,
            media_source_run_time_ticks,
            provider_ids,
            image_tags,
            backdrop_image_tags,
            extra_data,
            is_locked,
            tmdb_collection_id,
            tmdb_collection_name,
            strm_target,
            intro_start_ticks,
            intro_end_ticks,
            credits_start_ticks,
        );
        let empty = json!([]);
        for (actual, populated) in [
            (&row.media_sources, &movie.media_sources),
            (&row.media_streams, &movie.media_streams),
            (&row.people, &movie.people),
            (&row.genres, &movie.genres),
            (&row.studios, &movie.studios),
            (&row.tags, &movie.tags),
            (&row.chapters, &movie.chapters),
            (&row.external_urls, &movie.external_urls),
            (&row.remote_trailers, &movie.remote_trailers),
            (&row.locked_fields, &movie.locked_fields),
        ] {
            assert_eq!(actual, if lite { &empty } else { populated });
        }
    }
}
