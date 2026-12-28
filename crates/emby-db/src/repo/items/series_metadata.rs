//! Parent provider context and transactional propagation of renamed TV folders.

use crate::error::DbResult;
use crate::projections::media_item::Catalog;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, ExprTrait, FromQueryResult,
    JoinType, QuerySelect, Statement, TransactionTrait,
    sea_query::{Expr, Query},
};
use serde_json::Value;
use sqlx::PgPool;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    orm::{col_eq_any, fetch_all, fetch_optional_row, fetch_values, orm_db, orm_err},
    repo::search_index::entity_search_and_sort_keys,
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

// The two parent FKs include library_id. Pin the parent's library, then
// lock parent and descendants together in item-ID order. Recheck after
// waiting: a concurrent reparent or merge can change both sets of IDs.
async fn lock_hierarchy(
    pool: &PgPool,
    version_id: i64,
    parent: Catalog,
) -> DbResult<(DatabaseTransaction, Vec<i64>)> {
    let db = orm_db(pool);
    let owner = || {
        MediaVersions::find_by_id(version_id)
            .select_only()
            .columns([VerCol::LibraryId, VerCol::EntityId])
            .into_tuple::<(i64, i64)>()
    };
    loop {
        let tx = db.begin().await.map_err(orm_err)?;
        let Some((library, entity)) = owner().one(&tx).await.map_err(orm_err)? else {
            return Ok((tx, Vec::new()));
        };
        super::version_locks::pin_library_key_share(&tx, library).await?;
        let mut predicate = Expr::col(parent).eq(entity);
        if matches!(parent, Catalog::SeasonEntityId) {
            predicate = predicate.or(Expr::col(EntCol::Id).eq(entity));
        }
        let scope = Query::select()
            .column(EntCol::Id)
            .from(Catalog::Table)
            .and_where(predicate)
            .order_by(EntCol::Id, sea_orm::Order::Asc)
            .take();
        let ids: Vec<i64> = fetch_values(&tx, &scope).await?;
        let mut targets = ids.clone();
        targets.push(entity);
        super::version_locks::lock_entities_ordered(&tx, &targets).await?;
        if owner().one(&tx).await.map_err(orm_err)? == Some((library, entity))
            && fetch_values::<i64>(&tx, &scope).await? == ids
        {
            return Ok((tx, ids));
        }
        tx.rollback().await.map_err(orm_err)?;
    }
}

pub async fn propagate_series_name(
    pool: &PgPool,
    series_id: i64,
    series_name: &str,
) -> DbResult<()> {
    let (tx, ids) = lock_hierarchy(pool, series_id, Catalog::SeriesEntityId).await?;
    propagate_extra_name_in_tx(&tx, ids, "SeriesName", series_name).await?;
    tx.commit().await.map_err(orm_err)
}

pub async fn propagate_season_name(
    pool: &PgPool,
    season_id: i64,
    season_name: &str,
) -> DbResult<()> {
    let (tx, ids) = lock_hierarchy(pool, season_id, Catalog::SeasonEntityId).await?;
    propagate_extra_name_in_tx(&tx, ids, "SeasonName", season_name).await?;
    tx.commit().await.map_err(orm_err)
}

#[derive(FromQueryResult)]
struct EntitySearchKeyRow {
    id: i64,
    name: String,
    original_title: Option<String>,
    sort_name: Option<String>,
    extra_data: Value,
}

async fn propagate_extra_name_in_tx(
    tx: &DatabaseTransaction,
    locked_ids: Vec<i64>,
    extra_key: &str,
    new_name: &str,
) -> DbResult<()> {
    if locked_ids.is_empty() {
        return Ok(());
    }

    // SeaQuery treats brackets as quotes, so bind the entire jsonb_set path.
    let path = sea_orm::Value::from(vec![extra_key.to_owned()]);
    let mut update_stmt = Query::update();
    update_stmt
        .table(MediaEntities)
        .value(
            EntCol::ExtraData,
            Expr::cust_with_values(
                "jsonb_set( \
                    CASE WHEN jsonb_typeof(extra_data) = 'object' THEN extra_data ELSE '{}'::jsonb END, \
                    $1::text[], to_jsonb($2::text), true \
                )",
                [path, new_name.into()],
            ),
        )
        .value(EntCol::DateModified, Expr::current_timestamp())
        .and_where(col_eq_any(EntCol::Id, locked_ids))
        // The text-key extractor returns SQL NULL for non-objects as well as missing keys.
        .and_where(Expr::cust_with_values(
            "(extra_data ->> $1::text) IS DISTINCT FROM $2::text",
            [extra_key, new_name],
        ))
        .returning(Query::returning().columns([
            EntCol::Id,
            EntCol::Name,
            EntCol::OriginalTitle,
            EntCol::SortName,
            EntCol::ExtraData,
        ]));
    let rows = fetch_all(tx, DbBackend::Postgres.build(&update_stmt)).await?;
    refresh_entity_search_keys_tx(tx, rows).await
}

async fn refresh_entity_search_keys_tx(
    tx: &DatabaseTransaction,
    rows: Vec<EntitySearchKeyRow>,
) -> DbResult<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut ids = Vec::with_capacity(rows.len());
    let mut search_texts = Vec::with_capacity(rows.len());
    let mut sort_names = Vec::with_capacity(rows.len());
    for row in rows {
        let (search_text, pinyin_sort_name) = entity_search_and_sort_keys(
            &row.name,
            row.original_title.as_deref(),
            row.sort_name.as_deref(),
            &row.extra_data,
        );
        ids.push(row.id);
        search_texts.push(search_text);
        sort_names.push(pinyin_sort_name);
    }
    // arch-guard: allow-raw-sql(PG19 UPDATE FROM UNNEST refreshes both search keys in one batch)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"UPDATE media_entities AS target
           SET search_text = updates.search_text,
               pinyin_sort_name = updates.pinyin_sort_name
           FROM UNNEST($1::bigint[], $2::text[], $3::text[])
                AS updates(id, search_text, pinyin_sort_name)
           WHERE target.id = updates.id
             AND (
                 target.search_text IS DISTINCT FROM updates.search_text
                 OR target.pinyin_sort_name IS DISTINCT FROM updates.pinyin_sort_name
             )"#,
        [ids.into(), search_texts.into(), sort_names.into()],
    );
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    Ok(())
}
