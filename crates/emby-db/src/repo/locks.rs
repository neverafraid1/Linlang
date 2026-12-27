//! Row locks shared by repositories. Keep multi-row locks in primary key order.

use emby_core::error::{AppError, AppResult};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityName, Order, TryGetableMany, Value,
    sea_query::{Expr, LockType, Query},
};
use uuid::Uuid;

use crate::{
    entities::{libraries, users},
    orm::{col_in_scope, fetch_values, orm_err},
};

/// Lock the row identified by a primary or unique key, if it still exists.
pub(crate) async fn lock_id_exists<E, C, V>(
    tx: &DatabaseTransaction,
    entity: E,
    id_col: C,
    id_val: V,
    mode: LockType,
) -> AppResult<bool>
where
    E: EntityName,
    C: ColumnTrait<EntityName = E>,
    V: Into<Value>,
{
    let mut query = Query::select();
    query
        .column(id_col)
        .from(entity)
        .and_where(id_col.eq(id_val))
        .lock(mode);
    Ok(tx.query_one(&query).await.map_err(orm_err)?.is_some())
}

/// Pin the library before a concurrent delete can cascade to media rows.
pub(crate) async fn pin_library_key_share(
    tx: &DatabaseTransaction,
    library_id: i64,
) -> AppResult<()> {
    if !lock_id_exists(
        tx,
        libraries::Entity,
        libraries::Column::Id,
        library_id,
        LockType::KeyShare,
    )
    .await?
    {
        return Err(AppError::NotFound(format!(
            "Library {library_id} not found"
        )));
    }
    Ok(())
}

async fn pin_ids_ordered<C, T>(tx: &DatabaseTransaction, id_col: C, ids: &[T]) -> AppResult<Vec<T>>
where
    C: ColumnTrait,
    T: Ord + Clone + Into<Value> + TryGetableMany,
    Vec<T>: Into<Expr>,
{
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    let mut query = Query::select();
    query
        .column(id_col)
        .from(id_col.entity_name())
        .and_where(col_in_scope(id_col, ids))
        .order_by(id_col, Order::Asc)
        .lock(LockType::KeyShare);
    fetch_values(tx, &query).await
}

#[allow(dead_code)]
pub(crate) async fn pin_libraries_ordered(
    tx: &DatabaseTransaction,
    library_ids: &[i64],
) -> AppResult<Vec<i64>> {
    pin_ids_ordered(tx, libraries::Column::Id, library_ids).await
}

#[allow(dead_code)]
pub(crate) async fn pin_users_ordered(
    tx: &DatabaseTransaction,
    user_ids: &[Uuid],
) -> AppResult<Vec<Uuid>> {
    pin_ids_ordered(tx, users::Column::Id, user_ids).await
}
