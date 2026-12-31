//! Batch chart verification within the contributor authorization snapshot.
use super::*;
use crate::{DbTransaction, orm::fetch_rows};
use sea_orm::sea_query::{Query, SelectStatement};

pub async fn cover_lists_tx(
    tx: &DbTransaction,
    library_ids: &[i64],
    collection_ids: &[i64],
) -> DbResult<Vec<ExternalListRow>> {
    if library_ids.is_empty() && collection_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = list_query()
        .filter(
            Condition::any()
                .add(col_in_scope(
                    Col::TargetLibraryId,
                    library_ids.iter().copied(),
                ))
                .add(col_in_scope(
                    Col::TargetCollectionId,
                    collection_ids.iter().copied(),
                )),
        )
        .into_model::<ListSnapshot>()
        .all(tx.conn())
        .await
        .map_err(orm_err)?;
    rows.into_iter().map(list_row).collect()
}

query_result! {
    /// A hidden match still suppresses the corresponding missing chart slot.
    #[derive(Debug)]
    pub struct CoverChartRow {
        pub id: i64,
        pub list_id: i64,
        pub media_type: String,
        pub entity: Option<i64>,
        pub version: Option<i64>,
        pub content: Option<i64>,
        pub visible: Option<bool>,
    }

    #[derive(FromQueryResult)]
    struct ChartQueryRow;
}

impl MatchEntry for CoverChartRow {
    fn match_key(&self) -> (i64, &str, Option<&str>, Option<&str>) {
        (self.id, &self.media_type, None, None)
    }
}

fn chart_copy(policy: VisibilityPolicy<'_>, libraries: &[i64]) -> SelectStatement {
    use crate::entities::media_entity_provider_ids as provider;
    let allowed = if policy.is_restricted() {
        Expr::case(seaorm_visibility_condition("media_entities", policy), true)
            .finally(false)
            .into()
    } else {
        Expr::val(true)
    };
    Query::select()
        .expr_as(Expr::col((MediaEntities, EntCol::Id)), "entity")
        .expr_as(Expr::col((MediaEntities, EntCol::PrimaryVersionId)), "version")
        .expr_as(Expr::col((MediaEntities, EntCol::ContentId)), "content")
        .expr_as(allowed, "visible")
        .from(provider::Entity)
        .inner_join(MediaEntities, Expr::cust(
            "media_entities.id = media_entity_provider_ids.entity_id
             AND media_entities.type = media_entity_provider_ids.media_type"))
        .and_where(col_in_scope(provider::Column::LibraryId, libraries.iter().copied()))
        .and_where(EntCol::PrimaryVersionId.is_not_null())
        .and_where(Expr::cust(
            "media_entity_provider_ids.media_type = external_list_items.media_type
             AND ((media_entity_provider_ids.provider = 'tmdb' AND external_id = NULLIF(lower(btrim(external_list_items.tmdb_id)), ''))
               OR (media_entity_provider_ids.provider = 'imdb' AND external_id = NULLIF(lower(btrim(external_list_items.imdb_id)), '')))
             AND (external_lists.source_scope = 'all_visible' OR EXISTS (
                 SELECT 1 FROM external_list_sources s WHERE s.list_id=external_lists.id
                    AND s.library_id=media_entities.library_id))"))
        .order_by("visible", Order::Desc)
        .order_by(provider::Column::Provider, Order::Desc)
        .order_by(EntCol::PrimaryVersionId, Order::Asc)
        .limit(1)
        .to_owned()
}

pub async fn cover_chart_rows_tx(
    tx: &DbTransaction,
    lists: &[i64],
    libraries: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<CoverChartRow>> {
    use crate::entities::external_list_items::{Column as Entry, Entity as Entries};
    let mut query = Query::select();
    query
        .columns([Entry::Id, Entry::ListId, Entry::MediaType].map(|col| (Entries, col)))
        .columns(["entity", "version", "content", "visible"].map(|name| ("copy", name)))
        .from(Entries)
        .inner_join(
            ExternalLists,
            Expr::col((ExternalLists, Col::Id)).equals((Entries, Entry::ListId)),
        )
        .join_lateral(
            JoinType::LeftJoin,
            chart_copy(policy, libraries),
            "copy",
            Expr::cust("TRUE"),
        )
        .and_where(col_in_scope(Entry::ListId, lists.iter().copied()))
        .order_by((Entries, Entry::ListId), Order::Asc)
        .order_by((Entries, Entry::Position), Order::Asc)
        .order_by((Entries, Entry::Id), Order::Asc);
    Ok(fetch_rows::<ChartQueryRow>(tx.conn(), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

pub async fn visible_chart_pins_tx(
    tx: &DbTransaction,
    versions: &[i64],
    libraries: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<PinnedMatchTarget>> {
    visible_pins(tx.conn(), versions, libraries, "mixed", policy).await
}
