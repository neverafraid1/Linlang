//! Batch lookup of the series and season metadata needed by TV children.

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    error::DbResult,
    orm::{col_eq_any, fetch_rows, orm_db},
    projections::media_item::Catalog,
    repo::{VisibilityPolicy, seaorm_visibility_condition},
};
use sea_orm::{
    ColumnTrait, ExprTrait, FromQueryResult, JoinType,
    sea_query::{Expr, Query, SelectStatement},
};
use serde_json::Value;
use sqlx::PgPool;

query_result! {
    #[derive(Debug, Clone)]
    pub struct TvFolder {
        pub id: i64,
        pub r#type: String,
        pub library_id: i64,
        pub series_id: Option<i64>,
        pub name: String,
        pub image_tags: Value,
        pub backdrop_image_tags: Value,
    }
    #[derive(FromQueryResult)]
    struct TvFolderQueryRow;
}

fn folder_query(ids: &[i64], images: bool, policy: VisibilityPolicy<'_>) -> SelectStatement {
    let mut query = Query::select();
    query
        .column((MediaVersions, VerCol::Id))
        .column((MediaEntities, EntCol::Type))
        .column((MediaEntities, EntCol::LibraryId))
        .column((MediaEntities, Catalog::SeriesId))
        .column((MediaEntities, EntCol::Name))
        .from(MediaVersions)
        .join_as(
            JoinType::InnerJoin,
            Catalog::Table,
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(col_eq_any(VerCol::Id, ids.to_vec()))
        .and_where(EntCol::Type.is_in(["Series", "Season"]))
        .cond_where(seaorm_visibility_condition("media_entities", policy));
    // A child can inherit series artwork. Season rows provide only a
    // visible parent identity and title, even in mixed parent batches.
    for (column, empty) in [
        (Catalog::ImageTags, "'{}'::jsonb"),
        (Catalog::BackdropImageTags, "'[]'::jsonb"),
    ] {
        if images {
            query.expr_as(
                Expr::case(
                    EntCol::Type.eq("Series"),
                    Expr::col((MediaEntities, column)),
                )
                .finally(Expr::cust(empty)),
                column,
            );
        } else {
            query.expr_as(Expr::cust(empty), column);
        }
    }
    query
}

pub async fn visible_tv_folders(
    pool: &PgPool,
    ids: &[i64],
    images: bool,
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<TvFolder>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let query = folder_query(ids, images, policy);
    Ok(fetch_rows::<TvFolderQueryRow>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folder_projection_only_reads_requested_parent_metadata() {
        for images in [false, true] {
            let query = folder_query(&[1, 2], images, VisibilityPolicy::default());
            let sql = sea_orm::DbBackend::Postgres
                .build(&query)
                .sql
                .replace('"', "");
            assert!(sql.contains("media_versions.id = ANY("), "{sql}");
            assert!(sql.contains("media_entities.type IN ("), "{sql}");
            assert!(sql.contains("media_entities.series_id"), "{sql}");
            assert_eq!(sql.contains("CASE WHEN"), images, "{sql}");
            for field in ["image_tags", "backdrop_image_tags"] {
                assert_eq!(
                    sql.contains(&format!("media_entities.{field}")),
                    images,
                    "{sql}"
                );
            }
            for field in ["provider_ids", "people", "extra_data", "media_streams"] {
                assert!(!sql.contains(field), "{sql}");
            }
        }
    }
}
