//! Read the current parent provider context for an episode.

use crate::error::DbResult;
use crate::projections::media_item::Catalog;
use sea_orm::{
    ExprTrait, FromQueryResult, JoinType,
    sea_query::{Expr, Query},
};
use serde_json::Value;
use sqlx::PgPool;

use crate::{
    entities::{
        media_entities::Column as EntCol,
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    orm::{fetch_optional_row, orm_db},
};

query_result! {
    pub struct SeriesHierarchy {
        pub provider_ids: Value,
        pub parent_index_number: Option<i32>,
        pub index_number: Option<i32>,
    }
    #[derive(FromQueryResult)]
    struct SeriesHierarchyQueryRow;
}

pub async fn series_hierarchy(pool: &PgPool, item_id: i64) -> DbResult<Option<SeriesHierarchy>> {
    let mut query = Query::select();
    query
        .column(("series_entity", Catalog::ProviderIds))
        .column(("item_entity", Catalog::ParentIndexNumber))
        .column(("item_entity", EntCol::IndexNumber))
        .from_as(MediaVersions, "item_version")
        .join_as(
            JoinType::InnerJoin,
            Catalog::Table,
            "item_entity",
            Expr::col(("item_entity", EntCol::Id)).equals(("item_version", VerCol::EntityId)),
        )
        .join_as(
            JoinType::InnerJoin,
            Catalog::Table,
            "series_entity",
            Expr::col(("series_entity", EntCol::Id))
                .equals(("item_entity", Catalog::SeriesEntityId)),
        )
        .and_where(Expr::col(("item_version", VerCol::Id)).eq(item_id));

    Ok(
        fetch_optional_row::<SeriesHierarchyQueryRow>(&orm_db(pool), &query)
            .await?
            .map(Into::into),
    )
}
