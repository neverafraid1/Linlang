pub mod error;
pub use error::{DbError, DbResult};

pub(crate) mod entities;
pub(crate) mod entities_ext;
pub mod models;
pub(crate) mod orm;
pub mod pool;
pub(crate) mod projections;
pub mod repo;

#[doc(hidden)]
pub use entities_ext::covered_seaorm_table_names;
pub use orm::{DbTransaction, begin_tx};
pub use sqlx::PgPool;

#[cfg(any(test, feature = "test-support"))]
mod test_driver;

#[cfg(feature = "test-support")]
pub fn sample_media_row(
    is_locked: bool,
    locked_fields: serde_json::Value,
    extra_data: serde_json::Value,
) -> crate::models::MediaItemRow {
    let now = chrono::Utc::now();
    crate::models::MediaItemRow {
        id: 1,
        entity_id: 1,
        content_id: 1,
        presentation_id: 1,
        content_revision: 0,
        guid: None,
        etag: None,
        name: "Sample".into(),
        original_title: None,
        sort_name: None,
        r#type: "Movie".into(),
        parent_id: None,
        library_id: 1,
        path: None,
        strm_target: None,
        overview: None,
        tagline: None,
        production_year: Some(2024),
        community_rating: None,
        official_rating: None,
        premiere_date: None,
        end_date: None,
        date_created: now,
        date_modified: None,
        run_time_ticks: None,
        container: None,
        size: None,
        width: None,
        height: None,
        video_codec: None,
        audio_codec: None,
        average_frame_rate: None,
        is_folder: false,
        is_locked,
        locked_fields,
        index_number: None,
        index_number_end: None,
        parent_index_number: None,
        series_entity_id: None,
        series_id: None,
        season_id: None,
        series_name: None,
        season_name: None,
        provider_ids: serde_json::json!({}),
        media_streams: serde_json::json!([]),
        media_sources: serde_json::json!([]),
        image_tags: serde_json::json!({}),
        backdrop_image_tags: serde_json::json!([]),
        people: serde_json::json!([]),
        genres: serde_json::json!([]),
        studios: serde_json::json!([]),
        tags: serde_json::json!([]),
        chapters: serde_json::json!([]),
        external_urls: serde_json::json!([]),
        remote_trailers: serde_json::json!([]),
        extra_data,
        tmdb_collection_id: None,
        tmdb_collection_name: None,
        intro_start_ticks: None,
        intro_end_ticks: None,
        credits_start_ticks: None,
    }
}
