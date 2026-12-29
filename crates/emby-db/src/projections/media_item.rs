//! Alias-qualified projections of a canonical entity joined to a playable version.

use crate::error::DbResult;
use chrono::Utc;
use sea_orm::{
    ConnectionTrait, DbBackend, FromQueryResult, QueryResult, Statement,
    prelude::DateTimeWithTimeZone,
    sea_query::{Alias, Expr, Func, Query, SelectStatement, extension::postgres::PgExpr},
};
use serde_json::Value as JsonValue;

use crate::{
    entities::media_entities::Column as EntityCol, entities::media_versions::Column as VersionCol,
    models::MediaItemRow, orm::orm_err,
};

/// Derived columns of the non-materialized catalog projection. Use the
/// generated entity columns for every attribute persisted on the item.
#[derive(Clone, Copy, sea_orm::DeriveIden)]
pub(crate) enum Catalog {
    #[sea_orm(iden = "catalog_entries")]
    Table,
    SeriesEntityId,
    ParentId,
    SeriesId,
    SeasonId,
    SeriesName,
    SeasonName,
    ParentIndexNumber,
    ProviderIds,
    ImageTags,
    BackdropImageTags,
    People,
}

/// PostgreSQL computes this field. It must be queryable but never part of
/// the generated version ActiveModel sent to INSERT or UPDATE.
#[derive(Clone, Copy, sea_orm::DeriveIden)]
pub(crate) enum VersionComputed {
    HasSubtitles,
}

#[derive(FromQueryResult)]
struct MediaItemLiteQueryRow {
    id: i64,
    entity_id: i64,
    content_id: i64,
    presentation_id: i64,
    content_revision: i64,
    guid: Option<String>,
    etag: Option<String>,
    name: String,
    original_title: Option<String>,
    sort_name: Option<String>,
    r#type: String,
    parent_id: Option<i64>,
    series_id: Option<i64>,
    season_id: Option<i64>,
    series_name: Option<String>,
    season_name: Option<String>,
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
            content_id: row.content_id,
            presentation_id: row.presentation_id,
            content_revision: row.content_revision,
            guid: row.guid,
            etag: row.etag,
            name: row.name,
            original_title: row.original_title,
            sort_name: row.sort_name,
            r#type: row.r#type,
            parent_id: row.parent_id,
            series_id: row.series_id,
            season_id: row.season_id,
            series_name: row.series_name,
            season_name: row.season_name,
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
            VersionCol::ContentRevision,
            VersionCol::RunTimeTicks,
            VersionCol::Path,
            VersionCol::VideoCodec,
            VersionCol::AudioCodec,
            VersionCol::Width,
            VersionCol::Height,
            VersionCol::AverageFrameRate,
            VersionCol::Container,
            VersionCol::Size,
            VersionCol::StrmTarget,
            VersionCol::IntroStartTicks,
            VersionCol::IntroEndTicks,
            VersionCol::CreditsStartTicks,
        ]
        .map(version),
    );
    select.columns(
        [
            EntityCol::ContentId,
            EntityCol::Guid,
            EntityCol::Etag,
            EntityCol::Name,
            EntityCol::OriginalTitle,
            EntityCol::SortName,
            EntityCol::Type,
            EntityCol::IndexNumber,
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
            EntityCol::IsLocked,
            EntityCol::TmdbCollectionId,
            EntityCol::TmdbCollectionName,
        ]
        .map(entity),
    );
    select.columns(
        [
            Catalog::ParentId,
            Catalog::SeriesId,
            Catalog::SeasonId,
            Catalog::SeriesName,
            Catalog::SeasonName,
            Catalog::ParentIndexNumber,
            Catalog::ProviderIds,
            Catalog::ImageTags,
            Catalog::BackdropImageTags,
        ]
        .map(|col| (entity_alias.clone(), col)),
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
        select.column((entity_alias.clone(), Catalog::People));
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

/// Render only the columns for CTEs, leaving all binds to the enclosing statement.
pub(crate) fn media_item_select_list_sql(
    entity_alias: &str,
    version_alias: &str,
    lite: bool,
) -> String {
    let mut select = Query::select();
    apply_media_item_projection(
        &mut select,
        Alias::new(entity_alias),
        Alias::new(version_alias),
        lite,
    );
    super::select_list_sql(&select)
}

/// Decode the same projection mode passed to [`apply_media_item_projection`].
pub(crate) fn decode_media_item_row(row: &QueryResult, lite: bool) -> DbResult<MediaItemRow> {
    if lite {
        MediaItemLiteQueryRow::from_query_result(row, "").map(Into::into)
    } else {
        MediaItemFullQueryRow::from_query_result(row, "").map(Into::into)
    }
    .map_err(orm_err)
}

fn decode_media_items(rows: Vec<QueryResult>, lite: bool) -> DbResult<Vec<MediaItemRow>> {
    rows.into_iter()
        .map(|row| decode_media_item_row(&row, lite))
        .collect()
}

pub(crate) async fn fetch_media_items_from_select<C: ConnectionTrait>(
    conn: &C,
    select: &SelectStatement,
    lite: bool,
) -> DbResult<Vec<MediaItemRow>> {
    fetch_media_items_from_statement(conn, DbBackend::Postgres.build(select), lite).await
}

pub(crate) async fn fetch_media_items_from_statement<C: ConnectionTrait>(
    conn: &C,
    stmt: Statement,
    lite: bool,
) -> DbResult<Vec<MediaItemRow>> {
    decode_media_items(conn.query_all_raw(stmt).await.map_err(orm_err)?, lite)
}

pub(crate) async fn fetch_counted_media_items_from_select<C: ConnectionTrait>(
    conn: &C,
    select: &SelectStatement,
    count_col: &str,
    lite: bool,
) -> DbResult<(Vec<MediaItemRow>, Option<i64>)> {
    fetch_counted_media_items_from_statement(
        conn,
        DbBackend::Postgres.build(select),
        count_col,
        lite,
    )
    .await
}

/// A window count is repeated on every row. An empty page leaves the total
/// unknown, so the caller can distinguish a deep offset from an empty result.
pub(crate) async fn fetch_counted_media_items_from_statement<C: ConnectionTrait>(
    conn: &C,
    stmt: Statement,
    count_col: &str,
    lite: bool,
) -> DbResult<(Vec<MediaItemRow>, Option<i64>)> {
    let rows = conn.query_all_raw(stmt).await.map_err(orm_err)?;
    let count = rows
        .first()
        .map(|row| row.try_get("", count_col))
        .transpose()
        .map_err(orm_err)?;
    Ok((decode_media_items(rows, lite)?, count))
}

#[cfg(test)]
mod tests {
    use super::{apply_media_item_projection, media_item_select_list_sql};
    use sea_orm::{
        DbBackend,
        sea_query::{Alias, Query},
    };

    const WIDE_COLUMNS: [&str; 10] = [
        "media_sources",
        "media_streams",
        "people",
        "genres",
        "studios",
        "tags",
        "chapters",
        "external_urls",
        "remote_trailers",
        "locked_fields",
    ];

    // Integration crates cannot call these private fetchers directly. Exercise
    // both paths with a page smaller than its window count and an empty page.
    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn counted_media_projections_on_postgres() -> Result<(), Box<dyn std::error::Error>> {
        use crate::entities::{media_entities, media_versions};
        use sea_orm::{ColumnTrait, ConnectionTrait, ExprTrait, Statement, sea_query::Expr};
        use serde_json::json;

        let pool = crate::pool::migrated_test_pool(2).await?;
        let tx = crate::begin_tx(&pool).await?;
        // arch-guard: allow-raw-sql(PG19 test fixture inserts two versions in one data-modifying CTE)
        let seed = Statement::from_string(
            DbBackend::Postgres,
            r#"
            WITH library AS (
                INSERT INTO libraries (name, type) VALUES ('projection', 'movies') RETURNING id
            ), content AS (
                INSERT INTO content_identities (type) VALUES ('Movie') RETURNING id
            ), entity AS (
                INSERT INTO media_entities (library_id, content_id, type, name, tags)
                SELECT library.id,content.id, 'Movie', 'Example', '["Drama"]' FROM library,content RETURNING id, library_id
            ), presentation AS (
                INSERT INTO media_presentations (entity_id, library_id)
                SELECT id, library_id FROM entity CROSS JOIN generate_series(1, 2) RETURNING id, entity_id, library_id
            )
            INSERT INTO media_versions (presentation_id, entity_id, library_id, path)
            SELECT id, entity_id, library_id, '/movie-' || id || '.mkv' FROM presentation
            RETURNING entity_id"#,
        );
        let entity_id: i64 = tx
            .conn()
            .query_one_raw(seed)
            .await?
            .unwrap()
            .try_get("", "entity_id")?;
        for lite in [true, false] {
            let mut select = Query::select();
            apply_media_item_projection(
                &mut select,
                Alias::new("media_entities"),
                Alias::new("media_versions"),
                lite,
            );
            select
                .expr_as(Expr::cust("COUNT(*) OVER ()"), Alias::new("matches"))
                .from_as(super::Catalog::Table, media_entities::Entity)
                .inner_join(
                    media_versions::Entity,
                    Expr::col((media_entities::Entity, super::EntityCol::Id))
                        .equals((media_versions::Entity, super::VersionCol::EntityId)),
                )
                .and_where(super::EntityCol::Id.eq(entity_id))
                .limit(1);
            let (rows, count) =
                super::fetch_counted_media_items_from_select(tx.conn(), &select, "matches", lite)
                    .await?;
            assert_eq!(count, Some(2));
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0].tags,
                if lite { json!([]) } else { json!(["Drama"]) }
            );

            let cols = media_item_select_list_sql("e", "v", lite);
            // arch-guard: allow-raw-sql(PG19 test embeds a projection in a parameterized CTE with a window count)
            let stmt = Statement::from_sql_and_values(
                DbBackend::Postgres,
                format!(
                    "WITH page AS (SELECT {cols}, COUNT(*) OVER () AS total
                    FROM catalog_entries e JOIN media_versions v ON v.entity_id = e.id
                    WHERE e.id = $1 LIMIT 1) SELECT * FROM page"
                ),
                [entity_id.into()],
            );
            let (items, total) = super::fetch_counted_media_items_from_statement(
                tx.conn(),
                stmt.clone(),
                "total",
                lite,
            )
            .await?;
            assert_eq!(total, count);
            assert_eq!(items[0].tags, rows[0].tags);
            let plain = super::fetch_media_items_from_statement(tx.conn(), stmt, lite).await?;
            assert_eq!(plain[0].entity_id, entity_id);
            select.offset(2);
            let (empty, total) =
                super::fetch_counted_media_items_from_select(tx.conn(), &select, "matches", lite)
                    .await?;
            assert!(empty.is_empty());
            assert_eq!(total, None);
        }
        tx.rollback().await?;
        Ok(())
    }

    #[test]
    fn media_item_select_list_sql_matches_lite_toast_omission() {
        for lite in [true, false] {
            let sql = media_item_select_list_sql("media_items", "version", lite);
            assert!(!sql.contains('$'), "unexpected bind in projection: {sql}");
            assert!(
                !sql.contains("SELECT "),
                "expected just the column list: {sql}"
            );
            assert!(sql.contains("'{}'::jsonb"));
            for column in WIDE_COLUMNS {
                assert_eq!(
                    sql.contains(&format!(r#"."{column}""#)),
                    !lite,
                    "{column}: {sql}"
                );
            }
        }
    }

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
        for column in WIDE_COLUMNS {
            let column = format!(".{column}");
            assert!(!lite.contains(&column), "lite selected {column}: {lite}");
            assert!(full.contains(&column), "full omitted {column}: {full}");
        }
        for column in [
            "media_items.provider_ids",
            "media_items.image_tags",
            "media_items.backdrop_image_tags",
            "version.run_time_ticks",
            "GREATEST(media_items.date_modified, version.date_modified) AS date_modified",
            "COALESCE(media_items.extra_data, '{}'::jsonb) || COALESCE(version.extra_data, '{}'::jsonb) AS extra_data",
        ] {
            assert!(lite.contains(column), "lite omitted {column}: {lite}");
            assert!(full.contains(column), "full omitted {column}: {full}");
        }
    }
}
