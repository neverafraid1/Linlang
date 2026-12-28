//! Repository for `smart_collections` (rule-driven global `BoxSet` collections).

use crate::error::DbResult;
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, ConnectionTrait, DbErr, EntityTrait, FromQueryResult, QueryFilter, QueryOrder,
    QueryResult, QuerySelect, Select, TransactionTrait,
    sea_query::{Expr, OnConflict, Query},
};
use serde_json::Value;
use sqlx::PgPool;

use crate::{
    DbTransaction,
    entities::{
        collections::{Column as CollectionCol, Entity as Collections},
        smart_collections::{self, Column as Col, Entity as SmartCollections},
    },
    models::SmartCollectionRow,
    orm::{orm_db, orm_err},
    repo::collections,
};

struct SmartCollectionQueryRow(SmartCollectionRow);

impl FromQueryResult for SmartCollectionQueryRow {
    fn from_query_result(row: &QueryResult, prefix: &str) -> Result<Self, DbErr> {
        let rule = smart_collections::Model::from_query_result(row, prefix)?;
        Ok(Self(SmartCollectionRow {
            collection_id: rule.collection_id,
            name: row.try_get(prefix, "name")?,
            overview: row.try_get(prefix, "overview")?,
            collection_type: rule.collection_type,
            config: rule.config,
            matched_count: rule.matched_count,
            last_synced_at: rule.last_synced_at.map(Into::into),
            created_at: rule.created_at.into(),
            updated_at: rule.updated_at.into(),
        }))
    }
}

fn rules() -> Select<SmartCollections> {
    SmartCollections::find()
        .inner_join(Collections)
        .columns([CollectionCol::Name, CollectionCol::Overview])
}

pub async fn list_all(pool: &PgPool) -> DbResult<Vec<SmartCollectionRow>> {
    rules()
        .order_by_asc(Col::CreatedAt)
        .order_by_asc(Col::CollectionId)
        .into_model::<SmartCollectionQueryRow>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(|row| row.0).collect())
        .map_err(orm_err)
}

pub async fn get_by_collection_id(
    pool: &PgPool,
    collection_id: i64,
) -> DbResult<Option<SmartCollectionRow>> {
    rules()
        .filter(Col::CollectionId.eq(collection_id))
        .into_model::<SmartCollectionQueryRow>()
        .one(&orm_db(pool))
        .await
        .map(|row| row.map(|row| row.0))
        .map_err(orm_err)
}

/// Adopt an existing global collection and publish its metadata, rule and members atomically.
#[allow(clippy::too_many_arguments)]
pub async fn create_adopted_atomic(
    pool: &PgPool,
    collection_id: i64,
    name: &str,
    overview: Option<&str>,
    update_overview: bool,
    collection_type: &str,
    config: &Value,
    ordered_version_ids: &[i64],
) -> DbResult<i32> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let destination = CollectionDestination::Adopt(collection_id);
    let rule = CollectionRule {
        name,
        overview,
        update_overview,
        collection_type,
        config,
        ordered_version_ids,
    };
    let matched_count = publish_on(&tx, destination, rule).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(matched_count)
}

pub struct ReservedCollectionId(i64);

pub enum CollectionDestination {
    Adopt(i64),
    Create(ReservedCollectionId),
}

impl CollectionDestination {
    pub fn id(&self) -> i64 {
        match self {
            Self::Adopt(id) | Self::Create(ReservedCollectionId(id)) => *id,
        }
    }

    /// The rule's deterministic random seed uses the final collection ID.
    /// Reserve it before evaluation without publishing a row or holding locks.
    pub async fn reserve(pool: &PgPool) -> DbResult<Self> {
        let query = Query::select()
            .expr(Expr::cust("nextval('public.emby_public_media_id_seq')"))
            .take();
        let id = crate::orm::fetch_optional_value(&orm_db(pool), &query)
            .await?
            .ok_or_else(|| crate::DbError::InternalError("Missing public collection ID".into()))?;
        Ok(Self::Create(ReservedCollectionId(id)))
    }
}

pub struct CollectionRule<'a> {
    pub name: &'a str,
    pub overview: Option<&'a str>,
    pub update_overview: bool,
    pub collection_type: &'a str,
    pub config: &'a Value,
    pub ordered_version_ids: &'a [i64],
}

/// The source library and destination collection cannot be observed half converted.
pub async fn convert_virtual_library(
    pool: &PgPool,
    library_id: i64,
    target: CollectionDestination,
    rule: CollectionRule<'_>,
) -> DbResult<Vec<String>> {
    use crate::repo::libraries::{LibraryDeleteScope, delete_checked_on};
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let removed = delete_checked_on(&tx, library_id, LibraryDeleteScope::RuleConversion).await?;
    publish_on(&tx, target, rule).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(removed)
}

async fn publish_on(
    tx: &sea_orm::DatabaseTransaction,
    target: CollectionDestination,
    rule: CollectionRule<'_>,
) -> DbResult<i32> {
    let collection_id = target.id();
    let CollectionRule {
        name,
        overview,
        update_overview,
        collection_type,
        config,
        ordered_version_ids,
    } = rule;
    // Acquire Tier 2a -> Tier 2c shared locks BEFORE Tier 3b collection FOR UPDATE lock.
    let data_keys = collections::resolve_ordered_unique_keys_orm(tx, ordered_version_ids).await?;
    match target {
        CollectionDestination::Adopt(_) => {
            collections::lock_adoptable_global_collection_orm(tx, collection_id).await?;
        }
        CollectionDestination::Create(_) => {
            collections::insert_reserved_on(tx, collection_id, name).await?
        }
    }
    collections::update_manual_metadata_orm(
        tx,
        collection_id,
        Some(name),
        overview,
        update_overview,
        None,
        Some(true),
    )
    .await?;
    let matched_count = i32::try_from(data_keys.len()).unwrap_or(i32::MAX);
    // Adoption is insert-only. Use the transaction timestamp for the initial sync.
    let insert = Query::insert()
        .into_table(SmartCollections)
        .columns([
            Col::CollectionId,
            Col::CollectionType,
            Col::Config,
            Col::MatchedCount,
            Col::LastSyncedAt,
        ])
        .values([
            Expr::val(collection_id),
            Expr::val(collection_type),
            Expr::val(config.clone()),
            Expr::val(matched_count),
            Expr::current_timestamp(),
        ])
        .map_err(|e| orm_err(DbErr::Custom(e.to_string())))?
        .to_owned();
    tx.execute(&insert).await.map_err(orm_err)?;
    collections::replace_locked_collection_items_orm(tx, collection_id, &data_keys).await?;
    Ok(matched_count)
}

pub async fn upsert(
    pool: &PgPool,
    collection_id: i64,
    collection_type: &str,
    config: &Value,
    matched_count: i32,
    last_synced_at: Option<DateTime<Utc>>,
) -> DbResult<()> {
    upsert_on(
        &orm_db(pool),
        collection_id,
        collection_type,
        config,
        matched_count,
        last_synced_at,
    )
    .await
}

pub async fn upsert_tx(
    tx: &DbTransaction,
    collection_id: i64,
    collection_type: &str,
    config: &Value,
    matched_count: i32,
    last_synced_at: Option<DateTime<Utc>>,
) -> DbResult<()> {
    upsert_on(
        tx.conn(),
        collection_id,
        collection_type,
        config,
        matched_count,
        last_synced_at,
    )
    .await
}

async fn upsert_on<C: ConnectionTrait>(
    conn: &C,
    collection_id: i64,
    collection_type: &str,
    config: &Value,
    matched_count: i32,
    last_synced_at: Option<DateTime<Utc>>,
) -> DbResult<()> {
    SmartCollections::insert(smart_collections::ActiveModel {
        collection_id: Set(collection_id),
        collection_type: Set(collection_type.to_owned()),
        config: Set(config.clone()),
        matched_count: Set(matched_count),
        last_synced_at: Set(last_synced_at.map(Into::into)),
        ..Default::default()
    })
    .on_conflict(
        OnConflict::column(Col::CollectionId)
            .update_columns([
                Col::CollectionType,
                Col::Config,
                Col::MatchedCount,
                Col::LastSyncedAt,
            ])
            .value(Col::UpdatedAt, Expr::current_timestamp())
            .to_owned(),
    )
    .exec_without_returning(conn)
    .await
    .map_err(orm_err)?;
    Ok(())
}

pub async fn update_sync_stats(
    pool: &PgPool,
    collection_id: i64,
    matched_count: i32,
    synced_at: DateTime<Utc>,
) -> DbResult<()> {
    SmartCollections::update_many()
        .filter(Col::CollectionId.eq(collection_id))
        .col_expr(Col::MatchedCount, Expr::val(matched_count))
        .col_expr(Col::LastSyncedAt, Expr::val(synced_at))
        .col_expr(Col::UpdatedAt, Expr::current_timestamp())
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}
