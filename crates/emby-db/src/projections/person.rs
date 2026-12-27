//! Canonical person columns shared by typed queries and PG18 page CTEs.

use chrono::Utc;
use emby_core::error::AppResult;
use sea_orm::{
    ConnectionTrait, DbBackend, FromQueryResult, Statement,
    prelude::DateTimeWithTimeZone,
    sea_query::{Alias, Query, SelectStatement},
};
use serde_json::Value;

use crate::{entities::people, orm::orm_err, repo::people::PersonRow};

#[derive(FromQueryResult)]
struct PersonQueryRow {
    id: i64,
    identity_key: String,
    name: String,
    overview: Option<String>,
    provider_ids: Value,
    external_urls: Value,
    image_url: Option<String>,
    image_path: Option<String>,
    primary_image_tag: Option<String>,
    premiere_date: Option<DateTimeWithTimeZone>,
    production_locations: Value,
    metadata_refreshed_at: Option<DateTimeWithTimeZone>,
    metadata_refresh_attempted_at: Option<DateTimeWithTimeZone>,
    date_created: DateTimeWithTimeZone,
    date_modified: DateTimeWithTimeZone,
}

impl From<PersonQueryRow> for PersonRow {
    fn from(row: PersonQueryRow) -> Self {
        Self {
            id: row.id,
            identity_key: row.identity_key,
            name: row.name,
            overview: row.overview,
            provider_ids: row.provider_ids,
            external_urls: row.external_urls,
            image_url: row.image_url,
            image_path: row.image_path,
            primary_image_tag: row.primary_image_tag,
            premiere_date: row.premiere_date.map(|dt| dt.with_timezone(&Utc)),
            production_locations: row.production_locations,
            metadata_refreshed_at: row.metadata_refreshed_at.map(|dt| dt.with_timezone(&Utc)),
            metadata_refresh_attempted_at: row
                .metadata_refresh_attempted_at
                .map(|dt| dt.with_timezone(&Utc)),
            date_created: row.date_created.with_timezone(&Utc),
            date_modified: row.date_modified.with_timezone(&Utc),
        }
    }
}

#[allow(dead_code, reason = "used by the upcoming people repository migration")]
pub(crate) fn person_row_from_model(model: people::Model) -> PersonRow {
    PersonQueryRow {
        id: model.id,
        identity_key: model.identity_key,
        name: model.name,
        overview: model.overview,
        provider_ids: model.provider_ids,
        external_urls: model.external_urls,
        image_url: model.image_url,
        image_path: model.image_path,
        primary_image_tag: model.primary_image_tag,
        premiere_date: model.premiere_date,
        production_locations: model.production_locations,
        metadata_refreshed_at: model.metadata_refreshed_at,
        metadata_refresh_attempted_at: model.metadata_refresh_attempted_at,
        date_created: model.date_created,
        date_modified: model.date_modified,
    }
    .into()
}

pub(crate) fn apply_person_projection(select: &mut SelectStatement, person_alias: Alias) {
    use people::Column;
    select.columns(
        [
            Column::Id,
            Column::IdentityKey,
            Column::Name,
            Column::Overview,
            Column::ProviderIds,
            Column::ExternalUrls,
            Column::ImageUrl,
            Column::ImagePath,
            Column::PrimaryImageTag,
            Column::PremiereDate,
            Column::ProductionLocations,
            Column::MetadataRefreshedAt,
            Column::MetadataRefreshAttemptedAt,
            Column::DateCreated,
            Column::DateModified,
        ]
        .map(|column| (person_alias.clone(), column)),
    );
}

pub(crate) fn person_select_list_sql(alias: &str) -> String {
    let mut select = Query::select();
    apply_person_projection(&mut select, Alias::new(alias));
    super::select_list_sql(&select)
}

#[allow(dead_code, reason = "used by the upcoming people repository migration")]
pub(crate) async fn fetch_person_rows_from_select<C: ConnectionTrait>(
    conn: &C,
    select: &SelectStatement,
) -> AppResult<Vec<PersonRow>> {
    fetch_person_rows_from_statement(conn, DbBackend::Postgres.build(select)).await
}

pub(crate) async fn fetch_person_rows_from_statement<C: ConnectionTrait>(
    conn: &C,
    stmt: Statement,
) -> AppResult<Vec<PersonRow>> {
    conn.query_all_raw(stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| {
            PersonQueryRow::from_query_result(&row, "")
                .map(Into::into)
                .map_err(orm_err)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::person_select_list_sql;

    #[test]
    fn person_select_list_is_qualified_and_bind_free() {
        let cols = person_select_list_sql("p3");
        assert!(!cols.contains('$'));
        assert_eq!(
            cols.split(", ").collect::<Vec<_>>(),
            [
                "id",
                "identity_key",
                "name",
                "overview",
                "provider_ids",
                "external_urls",
                "image_url",
                "image_path",
                "primary_image_tag",
                "premiere_date",
                "production_locations",
                "metadata_refreshed_at",
                "metadata_refresh_attempted_at",
                "date_created",
                "date_modified",
            ]
            .map(|col| format!(r#""p3"."{col}""#))
        );
    }
}
