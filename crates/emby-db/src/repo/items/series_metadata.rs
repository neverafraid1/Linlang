//! Parent provider context and transactional propagation of renamed TV folders.

use emby_core::error::AppResult;
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    ExprTrait, FromQueryResult, JoinType, QueryFilter, QueryOrder, QuerySelect, Statement,
    TransactionTrait,
    sea_query::{Expr, Query},
};
use serde_json::Value;
use sqlx::PgPool;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    orm::{col_eq_any, orm_db, orm_err},
    repo::search_index::entity_search_and_sort_keys,
};

pub struct SeriesHierarchy {
    pub provider_ids: Value,
    pub parent_index_number: Option<i32>,
    pub index_number: Option<i32>,
}

#[derive(FromQueryResult)]
struct SeriesHierarchyQueryRow {
    provider_ids: Value,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
}

pub async fn series_hierarchy(pool: &PgPool, item_id: i64) -> AppResult<Option<SeriesHierarchy>> {
    let mut query = Query::select();
    query
        .column(("series_entity", EntCol::ProviderIds))
        .column(("item_entity", EntCol::ParentIndexNumber))
        .column(("item_entity", EntCol::IndexNumber))
        .from_as(MediaVersions, "item_version")
        .join_as(
            JoinType::InnerJoin,
            MediaEntities,
            "item_entity",
            Expr::col(("item_entity", EntCol::Id)).equals(("item_version", VerCol::EntityId)),
        )
        .join_as(
            JoinType::InnerJoin,
            MediaVersions,
            "series_version",
            Expr::col(("series_version", VerCol::Id)).equals(("item_entity", EntCol::SeriesId)),
        )
        .join_as(
            JoinType::InnerJoin,
            MediaEntities,
            "series_entity",
            Expr::col(("series_entity", EntCol::Id)).equals(("series_version", VerCol::EntityId)),
        )
        .and_where(Expr::col(("item_version", VerCol::Id)).eq(item_id));

    let row = SeriesHierarchyQueryRow::find_by_statement(DbBackend::Postgres.build(&query))
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(|row| SeriesHierarchy {
        provider_ids: row.provider_ids,
        parent_index_number: row.parent_index_number,
        index_number: row.index_number,
    }))
}

pub async fn propagate_series_name(
    pool: &PgPool,
    series_id: i64,
    series_name: &str,
) -> AppResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_parent_version(&tx, series_id).await?;
    let targets = Condition::all().add(EntCol::SeriesId.eq(series_id));
    propagate_extra_name_in_tx(&tx, targets, "SeriesName", series_name).await?;
    tx.commit().await.map_err(orm_err)
}

pub async fn propagate_season_name(
    pool: &PgPool,
    season_id: i64,
    season_name: &str,
) -> AppResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let season_entity_id = lock_parent_version(&tx, season_id).await?;
    let targets = Condition::any()
        .add(EntCol::SeasonId.eq(season_id))
        .add_option(season_entity_id.map(|id| EntCol::Id.eq(id)));
    propagate_extra_name_in_tx(&tx, targets, "SeasonName", season_name).await?;
    tx.commit().await.map_err(orm_err)
}

// Tier 2a: hold the parent version FOR SHARE until the search keys are committed.
async fn lock_parent_version(tx: &DatabaseTransaction, id: i64) -> AppResult<Option<i64>> {
    MediaVersions::find_by_id(id)
        .select_only()
        .column(VerCol::EntityId)
        .lock_shared()
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)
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
    targets: Condition,
    extra_key: &str,
    new_name: &str,
) -> AppResult<()> {
    // Tier 2c: acquire all entity locks in ascending ID order before updating.
    let locked_ids = MediaEntities::find()
        .select_only()
        .column(EntCol::Id)
        .filter(targets)
        .order_by_asc(EntCol::Id)
        .lock_exclusive()
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)?;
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
    let rows = tx
        .query_all(&update_stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| EntitySearchKeyRow::from_query_result(&row, ""))
        .collect::<Result<Vec<_>, _>>()
        .map_err(orm_err)?;
    refresh_entity_search_keys_tx(tx, rows).await
}

async fn refresh_entity_search_keys_tx(
    tx: &DatabaseTransaction,
    rows: Vec<EntitySearchKeyRow>,
) -> AppResult<()> {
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
    // arch-guard: allow-raw-sql(PG18 UPDATE FROM UNNEST refreshes both search keys in one batch)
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
