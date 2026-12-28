//! Acquire old and new libraries in id order before locking the list.
//! Under READ COMMITTED a binding can change between discovery and locking.
//! Re-discover it in a fresh transaction instead of expanding the lock set.
use super::*;
use crate::{DbError, models::LibraryRow, repo::libraries};
use sea_orm::DatabaseTransaction;

struct LockedTargets {
    tx: DatabaseTransaction,
    old_library: Option<LibraryRow>,
    collection_id: Option<i64>,
}

async fn lock_targets(
    pool: &PgPool,
    id: i64,
    new_id: Option<i64>,
) -> DbResult<Option<LockedTargets>> {
    loop {
        let tx = orm_db(pool).begin().await.map_err(orm_err)?;
        let Some((_, candidate)) = ExternalLists::find_by_id(id)
            .select_only()
            .columns([Col::Id, Col::TargetLibraryId])
            .into_tuple::<(i64, Option<i64>)>()
            .one(&tx)
            .await
            .map_err(orm_err)?
        else {
            tx.rollback().await.map_err(orm_err)?;
            return Ok(None);
        };
        let mut ids: Vec<i64> = candidate.into_iter().chain(new_id).collect();
        ids.sort_unstable();
        ids.dedup();
        let mut old_library = None;
        for library_id in ids {
            let row = libraries::lock_library(&tx, library_id).await?;
            if Some(library_id) == new_id && row.is_none() {
                return Err(DbError::NotFound(format!("Library {library_id} not found")));
            }
            if Some(library_id) == candidate {
                old_library = row;
            }
        }
        let Some((current, collection_id)) = ExternalLists::find_by_id(id)
            .select_only()
            .columns([Col::TargetLibraryId, Col::TargetCollectionId])
            .lock_exclusive()
            .into_tuple::<(Option<i64>, Option<i64>)>()
            .one(&tx)
            .await
            .map_err(orm_err)?
        else {
            tx.rollback().await.map_err(orm_err)?;
            return Ok(None);
        };
        if current != candidate {
            tx.rollback().await.map_err(orm_err)?;
            continue;
        }
        if current.is_some() && old_library.is_none() {
            return Err(DbError::InternalError("Missing bound library".into()));
        }
        return Ok(Some(LockedTargets {
            tx,
            old_library,
            collection_id,
        }));
    }
}

pub async fn insert(pool: &PgPool, input: &NewExternalList<'_>) -> DbResult<ExternalListRow> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    if let Some(id) = input.target_library_id
        && libraries::lock_library(&tx, id).await?.is_none()
    {
        return Err(DbError::NotFound(format!("Library {id} not found")));
    }
    if let Some(id) = input.target_collection_id {
        collections::lock_adoptable_global_collection_orm(&tx, id).await?;
    }
    let created = insert_on(&tx, input).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(created)
}

/// Both IDs are private to this transaction until the binding commits.
/// No compensation may delete a target after another request adopts it.
pub async fn insert_with_library(
    pool: &PgPool,
    input: &NewExternalList<'_>,
    options_for: impl FnOnce(i64) -> DbResult<JsonValue>,
) -> DbResult<(ExternalListRow, i64)> {
    if input.target_library_id.is_some()
        || input.target_collection_id.is_some()
        || input.output_mode != "virtual_library"
    {
        return Err(DbError::ValidationError(
            "Expected an unbound virtual list".into(),
        ));
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let list = insert_on(&tx, input).await?;
    let options = options_for(list.id)?;
    let id = libraries::insert_on(
        &tx,
        input.name,
        input.collection_type,
        &serde_json::json!([]),
        &options,
    )
    .await?;
    let row = bind_on(&tx, list.id, Some(id), None).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok((row, id))
}

async fn bind_on(
    tx: &DatabaseTransaction,
    id: i64,
    target_library_id: Option<i64>,
    target_collection_id: Option<i64>,
) -> DbResult<ExternalListRow> {
    let patch = external_lists::ActiveModel {
        target_library_id: Set(target_library_id),
        target_collection_id: Set(target_collection_id),
        ..Default::default()
    };
    update_on(tx, id, patch).await?.ok_or_else(missing_list)
}

pub async fn set_targets(
    pool: &PgPool,
    id: i64,
    target_library_id: Option<i64>,
    target_collection_id: Option<i64>,
) -> DbResult<ExternalListRow> {
    let locked = lock_targets(pool, id, target_library_id)
        .await?
        .ok_or_else(missing_list)?;
    if let Some(col_id) = target_collection_id
        && locked.collection_id != Some(col_id)
    {
        collections::lock_adoptable_global_collection_orm(&locked.tx, col_id).await?;
    }
    let row = bind_on(&locked.tx, id, target_library_id, target_collection_id).await?;
    locked.tx.commit().await.map_err(orm_err)?;
    Ok(row)
}

pub struct DeletedExternalList {
    pub removed_library: Option<(i64, Vec<String>)>,
    pub removed_collection_id: Option<i64>,
    pub removed_collection_images: Vec<String>,
}

pub async fn delete(pool: &PgPool, id: i64) -> DbResult<bool> {
    Ok(delete_with_targets(pool, id, false).await?.is_some())
}

/// Remove the list and only the targets that it exclusively owns.
pub async fn delete_with_targets(
    pool: &PgPool,
    id: i64,
    delete_target: bool,
) -> DbResult<Option<DeletedExternalList>> {
    let Some(LockedTargets {
        tx,
        old_library,
        collection_id,
    }) = lock_targets(pool, id, None).await?
    else {
        return Ok(None);
    };
    let locked_collection = if delete_target && let Some(col_id) = collection_id {
        collections::lock_collection_orm(&tx, col_id).await?
    } else {
        None
    };
    ExternalLists::delete_by_id(id)
        .exec(&tx)
        .await
        .map_err(orm_err)?;

    let removed_library = if delete_target && let Some(row) = old_library {
        libraries::delete_unbound_target(&tx, &row, id)
            .await?
            .map(|paths| (row.id, paths))
    } else {
        None
    };

    let mut removed_collection_id = None;
    let mut removed_collection_images = Vec::new();
    if let Some(col_id) = locked_collection
        && !collections::is_collection_managed_orm(&tx, col_id).await?
    {
        removed_collection_images = collections::delete_locked_orm(&tx, col_id).await?;
        removed_collection_id = Some(col_id);
    }

    tx.commit().await.map_err(orm_err)?;
    Ok(Some(DeletedExternalList {
        removed_library,
        removed_collection_id,
        removed_collection_images,
    }))
}
