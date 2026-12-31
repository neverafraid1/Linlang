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

const NEXT_UPDATED_AT: &str = "GREATEST(clock_timestamp(), updated_at + INTERVAL '1 microsecond')";
const NEXT_CONFLICT_UPDATED_AT: &str =
    "GREATEST(clock_timestamp(), smart_collections.updated_at + INTERVAL '1 microsecond')";
const NEXT_LAST_SYNCED_AT: &str = "GREATEST(clock_timestamp(), COALESCE(last_synced_at + INTERVAL '1 microsecond', clock_timestamp()))";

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

/// Scheduled work reloads each current rule after acquiring its sync guard.
pub async fn list_ids(pool: &PgPool) -> DbResult<Vec<i64>> {
    SmartCollections::find()
        .select_only()
        .column(Col::CollectionId)
        .order_by_asc(Col::CreatedAt)
        .order_by_asc(Col::CollectionId)
        .into_tuple::<i64>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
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

/// Publish metadata, ownership and the first evaluated member set together.
/// An evaluation or commit error must never trigger a compensating delete.
pub async fn publish(
    pool: &PgPool,
    target: CollectionDestination,
    rule: CollectionRule<'_>,
) -> DbResult<i32> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let matched = publish_on(&tx, target, rule).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(matched)
}

pub struct ReservedCollectionId(i64);

pub enum CollectionDestination {
    Adopt(i64),
    Create(ReservedCollectionId),
    Update(SmartCollectionRow),
}

impl CollectionDestination {
    pub fn id(&self) -> i64 {
        match self {
            Self::Adopt(id) | Self::Create(ReservedCollectionId(id)) => *id,
            Self::Update(row) => row.collection_id,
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
    source: &crate::models::LibraryRow,
    target: CollectionDestination,
    rule: CollectionRule<'_>,
) -> DbResult<Vec<String>> {
    use crate::repo::libraries::{LibraryDeleteScope, delete_checked_on};
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let removed = delete_checked_on(
        &tx,
        source.id,
        LibraryDeleteScope::RuleConversion,
        Some(source),
    )
    .await?;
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
    let content_ids = collections::resolve_rule_keys(tx, ordered_version_ids).await?;
    let updating = matches!(target, CollectionDestination::Update(_));
    let smart = collections::ManagedCollection::Smart;
    match target {
        CollectionDestination::Update(expected) => {
            lock_current_rule(tx, &expected).await?;
            collections::update_locked_managed_collection(
                tx,
                collection_id,
                name,
                overview,
                update_overview,
                Some(true),
                Some(&content_ids),
            )
            .await?;
        }
        CollectionDestination::Adopt(id) => {
            smart.adopt(tx, id, name, overview, update_overview).await?;
            collections::sync_collection_items(tx, id, &content_ids).await?;
        }
        CollectionDestination::Create(_) => {
            smart
                .create(tx, Some(collection_id), name, overview)
                .await?;
            collections::insert_initial_items(tx, collection_id, &content_ids).await?;
        }
    }
    let matched_count = i32::try_from(content_ids.len()).unwrap_or(i32::MAX);
    if updating {
        SmartCollections::update_many()
            .filter(Col::CollectionId.eq(collection_id))
            .col_expr(Col::CollectionType, Expr::val(collection_type))
            .col_expr(Col::Config, Expr::val(config.clone()))
            .col_expr(Col::MatchedCount, Expr::val(matched_count))
            .col_expr(Col::LastSyncedAt, Expr::cust(NEXT_LAST_SYNCED_AT))
            .col_expr(Col::UpdatedAt, Expr::cust(NEXT_UPDATED_AT))
            .exec(tx)
            .await
            .map_err(orm_err)?;
    } else {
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
    }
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
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    upsert_on(
        &tx,
        collection_id,
        collection_type,
        config,
        matched_count,
        last_synced_at,
    )
    .await?;
    tx.commit().await.map_err(orm_err)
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

async fn upsert_on(
    conn: &sea_orm::DatabaseTransaction,
    collection_id: i64,
    collection_type: &str,
    config: &Value,
    matched_count: i32,
    last_synced_at: Option<DateTime<Utc>>,
) -> DbResult<()> {
    let owner = collections::lock_owner(conn, collection_id).await?;
    owner.require_global()?;
    match owner.management.as_str() {
        "manual" => collections::set_management(conn, collection_id, "smart").await?,
        "smart" => {}
        _ => {
            return Err(crate::DbError::Conflict(
                "Collection is already managed".into(),
            ));
        }
    }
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
            .value(Col::UpdatedAt, Expr::cust(NEXT_CONFLICT_UPDATED_AT))
            .to_owned(),
    )
    .exec_without_returning(conn)
    .await
    .map_err(orm_err)?;
    Ok(())
}

/// The in-process sync gate cannot protect another server or a stale HTTP
/// request. Recheck ownership and rule contents after taking the parent lock.
async fn lock_current_rule(
    tx: &sea_orm::DatabaseTransaction,
    expected: &SmartCollectionRow,
) -> DbResult<()> {
    let id = expected.collection_id;
    let missing = || crate::DbError::NotFound(format!("Smart collection {id} not found"));
    collections::lock_owner(tx, id).await?.require_global()?;
    // The composite FK guarantees a rule can only reference a smart parent.
    let current = rules()
        .filter(Col::CollectionId.eq(id))
        .lock_exclusive()
        .into_model::<SmartCollectionQueryRow>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .ok_or_else(missing)?;
    require_current_rule(expected, &current.0)
}

// NEXT_LAST_SYNCED_AT strictly advances even for equal counts and clock rollback.
// An unchanged no-op refresh makes no publication and needs no conflict.
fn require_current_rule(
    expected: &SmartCollectionRow,
    current: &SmartCollectionRow,
) -> DbResult<()> {
    if current != expected {
        return Err(crate::DbError::Conflict(
            "Smart collection definition or synchronization state changed during operation".into(),
        ));
    }
    Ok(())
}

pub async fn refresh_members(
    pool: &PgPool,
    expected: &SmartCollectionRow,
    ids: &[i64],
) -> DbResult<bool> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let keys = collections::resolve_rule_keys(&tx, ids).await?;
    lock_current_rule(&tx, expected).await?;
    let id = expected.collection_id;
    let changed = collections::replace_locked_collection_items_orm(&tx, id, &keys).await?;
    let count = i32::try_from(keys.len()).unwrap_or(i32::MAX);
    // Keep `updated_at` exclusively for rule-definition edits. An unchanged
    // already-synced rule stays a lightweight no-op so neither `collections`
    // nor `smart_collections` is rewritten unnecessarily.
    if changed || expected.matched_count != count || expected.last_synced_at.is_none() {
        SmartCollections::update_many()
            .filter(Col::CollectionId.eq(id))
            .col_expr(Col::MatchedCount, Expr::val(count))
            .col_expr(Col::LastSyncedAt, Expr::cust(NEXT_LAST_SYNCED_AT))
            .exec(&tx)
            .await
            .map_err(orm_err)?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(changed)
}

pub async fn delete(pool: &PgPool, expected: &SmartCollectionRow) -> DbResult<Vec<String>> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_current_rule(&tx, expected).await?;
    let removed = collections::delete_locked_orm(&tx, expected.collection_id).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(removed)
}

/// Never expose the new virtual library if the old collection cannot be removed.
pub async fn convert_to_library(
    pool: &PgPool,
    expected: &SmartCollectionRow,
    name: &str,
    kind: &str,
    options: &Value,
) -> DbResult<(i64, Vec<String>)> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let id =
        crate::repo::libraries::insert_on(&tx, name, kind, &serde_json::json!([]), options).await?;
    lock_current_rule(&tx, expected).await?;
    let removed = collections::delete_locked_orm(&tx, expected.collection_id).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok((id, removed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_edits_conflict_even_when_member_count_is_unchanged() {
        let now = Utc::now();
        let expected = SmartCollectionRow {
            collection_id: 1,
            name: "A".into(),
            overview: None,
            collection_type: "movies".into(),
            config: serde_json::json!({}),
            matched_count: 1,
            last_synced_at: Some(now),
            created_at: now,
            updated_at: now,
        };
        assert!(require_current_rule(&expected, &expected).is_ok());
        for changed in [
            SmartCollectionRow {
                last_synced_at: Some(now + chrono::Duration::microseconds(1)),
                ..expected.clone()
            },
            SmartCollectionRow {
                matched_count: 2,
                ..expected.clone()
            },
            SmartCollectionRow {
                name: "B".into(),
                ..expected.clone()
            },
        ] {
            assert!(matches!(
                require_current_rule(&expected, &changed),
                Err(crate::DbError::Conflict(_))
            ));
        }
    }
}
