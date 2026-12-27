//! Alias-qualified projections of a canonical entity joined to a playable version.

use chrono::Utc;
use emby_core::error::AppResult;
use sea_orm::{
    ConnectionTrait, FromQueryResult,
    prelude::DateTimeWithTimeZone,
    sea_query::{Alias, Expr, Func, SelectStatement, extension::postgres::PgExpr},
};
use serde_json::Value as JsonValue;

use crate::{
    entities::{media_entities::Column as EntityCol, media_versions::Column as VersionCol},
    models::MediaItemRow,
    orm::orm_err,
};

#[derive(FromQueryResult)]
struct MediaItemLiteQueryRow {
    id: i64,
    entity_id: i64,
    presentation_id: i64,
    guid: Option<String>,
    etag: Option<String>,
    name: String,
    original_title: Option<String>,
    sort_name: Option<String>,
    r#type: String,
    parent_id: Option<i64>,
    series_id: Option<i64>,
    season_id: Option<i64>,
    index_number: Option<i32>,
    parent_index_number: Option<i32>,
    production_year: Option<i32>,
    community_rating: Option<f32>,
    official_rating: Option<String>,
    date_created: DateTimeWithTimeZone,
    date_modified: Option<DateTimeWithTimeZone>,
    premiere_date: Option<DateTimeWithTimeZone>,
    end_date: Option<DateTimeWithTimeZone>,
    run_time_ticks: Option<i64>,
    is_folder: bool,
    path: Option<String>,
    library_id: i64,
    overview: Option<String>,
    tagline: Option<String>,
    video_codec: Option<String>,
    audio_codec: Option<String>,
    width: Option<i32>,
    height: Option<i32>,
    average_frame_rate: Option<f32>,
    container: Option<String>,
    size: Option<i64>,
    media_source_run_time_ticks: Option<i64>,
    provider_ids: JsonValue,
    image_tags: JsonValue,
    backdrop_image_tags: JsonValue,
    extra_data: JsonValue,
    is_locked: bool,
    tmdb_collection_id: Option<String>,
    tmdb_collection_name: Option<String>,
    strm_target: Option<String>,
    intro_start_ticks: Option<i64>,
    intro_end_ticks: Option<i64>,
    credits_start_ticks: Option<i64>,
}

#[derive(FromQueryResult)]
struct MediaItemFullQueryRow {
    #[sea_orm(nested)]
    common: MediaItemLiteQueryRow,
    media_sources: JsonValue,
    media_streams: JsonValue,
    people: JsonValue,
    genres: JsonValue,
    studios: JsonValue,
    tags: JsonValue,
    chapters: JsonValue,
    external_urls: JsonValue,
    remote_trailers: JsonValue,
    locked_fields: JsonValue,
}

impl From<MediaItemLiteQueryRow> for MediaItemRow {
    fn from(row: MediaItemLiteQueryRow) -> Self {
        Self {
            id: row.id,
            entity_id: row.entity_id,
            presentation_id: row.presentation_id,
            guid: row.guid,
            etag: row.etag,
            name: row.name,
            original_title: row.original_title,
            sort_name: row.sort_name,
            r#type: row.r#type,
            parent_id: row.parent_id,
            series_id: row.series_id,
            season_id: row.season_id,
            index_number: row.index_number,
            parent_index_number: row.parent_index_number,
            production_year: row.production_year,
            community_rating: row.community_rating,
            official_rating: row.official_rating,
            date_created: row.date_created.with_timezone(&Utc),
            date_modified: row.date_modified.map(|dt| dt.with_timezone(&Utc)),
            premiere_date: row.premiere_date.map(|dt| dt.with_timezone(&Utc)),
            end_date: row.end_date.map(|dt| dt.with_timezone(&Utc)),
            run_time_ticks: row.run_time_ticks,
            is_folder: row.is_folder,
            path: row.path,
            library_id: row.library_id,
            overview: row.overview,
            tagline: row.tagline,
            video_codec: row.video_codec,
            audio_codec: row.audio_codec,
            width: row.width,
            height: row.height,
            average_frame_rate: row.average_frame_rate,
            container: row.container,
            size: row.size,
            media_source_run_time_ticks: row.media_source_run_time_ticks,
            provider_ids: row.provider_ids,
            image_tags: row.image_tags,
            backdrop_image_tags: row.backdrop_image_tags,
            extra_data: row.extra_data,
            is_locked: row.is_locked,
            tmdb_collection_id: row.tmdb_collection_id,
            tmdb_collection_name: row.tmdb_collection_name,
            strm_target: row.strm_target,
            intro_start_ticks: row.intro_start_ticks,
            intro_end_ticks: row.intro_end_ticks,
            credits_start_ticks: row.credits_start_ticks,
            media_sources: JsonValue::Array(Vec::new()),
            media_streams: JsonValue::Array(Vec::new()),
            people: JsonValue::Array(Vec::new()),
            genres: JsonValue::Array(Vec::new()),
            studios: JsonValue::Array(Vec::new()),
            tags: JsonValue::Array(Vec::new()),
            chapters: JsonValue::Array(Vec::new()),
            external_urls: JsonValue::Array(Vec::new()),
            remote_trailers: JsonValue::Array(Vec::new()),
            locked_fields: JsonValue::Array(Vec::new()),
        }
    }
}

impl From<MediaItemFullQueryRow> for MediaItemRow {
    fn from(row: MediaItemFullQueryRow) -> Self {
        Self {
            media_sources: row.media_sources,
            media_streams: row.media_streams,
            people: row.people,
            genres: row.genres,
            studios: row.studios,
            tags: row.tags,
            chapters: row.chapters,
            external_urls: row.external_urls,
            remote_trailers: row.remote_trailers,
            locked_fields: row.locked_fields,
            ..row.common.into()
        }
    }
}

/// Append the shared columns and, for full reads only, the ten wide JSONB columns.
/// Lite reads synthesize their empty arrays in Rust so the query never names them.
pub(crate) fn apply_media_item_projection(
    select: &mut SelectStatement,
    entity_alias: Alias,
    version_alias: Alias,
    lite: bool,
) {
    let entity = |column: EntityCol| (entity_alias.clone(), column);
    let version = |column: VersionCol| (version_alias.clone(), column);

    select.columns(
        [
            VersionCol::Id,
            VersionCol::EntityId,
            VersionCol::PresentationId,
            VersionCol::RunTimeTicks,
            VersionCol::Path,
            VersionCol::VideoCodec,
            VersionCol::AudioCodec,
            VersionCol::Width,
            VersionCol::Height,
            VersionCol::AverageFrameRate,
            VersionCol::Container,
            VersionCol::Size,
            VersionCol::MediaSourceRunTimeTicks,
            VersionCol::StrmTarget,
            VersionCol::IntroStartTicks,
            VersionCol::IntroEndTicks,
            VersionCol::CreditsStartTicks,
        ]
        .map(version),
    );
    select.columns(
        [
            EntityCol::Guid,
            EntityCol::Etag,
            EntityCol::Name,
            EntityCol::OriginalTitle,
            EntityCol::SortName,
            EntityCol::Type,
            EntityCol::ParentId,
            EntityCol::SeriesId,
            EntityCol::SeasonId,
            EntityCol::IndexNumber,
            EntityCol::ParentIndexNumber,
            EntityCol::ProductionYear,
            EntityCol::CommunityRating,
            EntityCol::OfficialRating,
            EntityCol::DateCreated,
            EntityCol::PremiereDate,
            EntityCol::EndDate,
            EntityCol::IsFolder,
            EntityCol::LibraryId,
            EntityCol::Overview,
            EntityCol::Tagline,
            EntityCol::ProviderIds,
            EntityCol::ImageTags,
            EntityCol::BackdropImageTags,
            EntityCol::IsLocked,
            EntityCol::TmdbCollectionId,
            EntityCol::TmdbCollectionName,
        ]
        .map(entity),
    );
    select.expr_as(
        Func::greatest([
            Expr::col(entity(EntityCol::DateModified)),
            Expr::col(version(VersionCol::DateModified)),
        ]),
        EntityCol::DateModified,
    );
    let extra_data = |column| Func::coalesce([column, Expr::cust("'{}'::jsonb")]);
    select.expr_as(
        extra_data(Expr::col(entity(EntityCol::ExtraData)))
            .concatenate(extra_data(Expr::col(version(VersionCol::ExtraData)))),
        EntityCol::ExtraData,
    );

    if !lite {
        select.columns(
            [
                VersionCol::MediaSources,
                VersionCol::MediaStreams,
                VersionCol::Chapters,
            ]
            .map(version),
        );
        select.columns(
            [
                EntityCol::People,
                EntityCol::Genres,
                EntityCol::Studios,
                EntityCol::Tags,
                EntityCol::ExternalUrls,
                EntityCol::RemoteTrailers,
                EntityCol::LockedFields,
            ]
            .map(entity),
        );
    }
}

/// Decode the same projection mode passed to [`apply_media_item_projection`].
pub(crate) async fn fetch_media_items_from_select<C: ConnectionTrait>(
    conn: &C,
    select: &SelectStatement,
    lite: bool,
) -> AppResult<Vec<MediaItemRow>> {
    conn.query_all(select)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| {
            if lite {
                MediaItemLiteQueryRow::from_query_result(&row, "").map(Into::into)
            } else {
                MediaItemFullQueryRow::from_query_result(&row, "").map(Into::into)
            }
            .map_err(orm_err)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::apply_media_item_projection;
    use sea_orm::{
        DbBackend,
        sea_query::{Alias, Query},
    };

    #[test]
    fn lite_projection_sql_omits_all_ten_wide_toast_jsonb_columns() {
        let projection_sql = |lite| {
            let mut select = Query::select();
            apply_media_item_projection(
                &mut select,
                Alias::new("media_items"),
                Alias::new("version"),
                lite,
            );
            DbBackend::Postgres.build(&select).sql.replace('"', "")
        };
        let lite = projection_sql(true);
        let full = projection_sql(false);
        assert!(!lite.contains('*'), "lite used a wildcard: {lite}");
        for column in [
            "media_sources",
            "media_streams",
            ".people",
            ".genres",
            ".studios",
            ".tags",
            "chapters",
            "external_urls",
            "remote_trailers",
            "locked_fields",
        ] {
            assert!(!lite.contains(column), "lite selected {column}: {lite}");
            assert!(full.contains(column), "full omitted {column}: {full}");
        }
        for column in [
            "media_items.provider_ids",
            "media_items.image_tags",
            "media_items.backdrop_image_tags",
            "version.media_source_run_time_ticks",
            "GREATEST(media_items.date_modified, version.date_modified) AS date_modified",
            "COALESCE(media_items.extra_data, '{}'::jsonb) || COALESCE(version.extra_data, '{}'::jsonb) AS extra_data",
        ] {
            assert!(lite.contains(column), "lite omitted {column}: {lite}");
            assert!(full.contains(column), "full omitted {column}: {full}");
        }
    }
}
