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
    updated_at: DateTime<Utc>,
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
        let Some((current, collection_id, updated_at)) = ExternalLists::find_by_id(id)
            .select_only()
            .columns([
                Col::TargetLibraryId,
                Col::TargetCollectionId,
                Col::UpdatedAt,
            ])
            .lock_exclusive()
            .into_tuple::<(Option<i64>, Option<i64>, DateTime<Utc>)>()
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
            updated_at,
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
        ..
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

/// Recheck ownership after acquiring library and list locks in the same
/// order as rebinding and deletion. A source reset and its backing metadata
/// must commit together.
pub async fn update_and_reset_if_source_changed(
    pool: &PgPool,
    existing: &ExternalListRow,
    input: &UpdateExternalList<'_>,
    overview: Option<&str>,
    update_overview: bool,
    update_rule: impl FnOnce(&mut JsonValue) -> DbResult<()>,
) -> DbResult<Option<ExternalListRow>> {
    let id = existing.id;
    let Some(locked) = lock_targets(pool, id, None).await? else {
        return Ok(None);
    };
    if locked.updated_at != existing.updated_at
        || locked.old_library.as_ref().map(|lib| lib.id) != existing.target_library_id
        || locked.collection_id != existing.target_collection_id
        || existing.output_mode != input.output_mode
    {
        return Err(DbError::Conflict(
            "External list changed during update".into(),
        ));
    }
    let tx = locked.tx;
    match (input.output_mode, locked.old_library, locked.collection_id) {
        ("virtual_library", Some(library), None) if libraries::owns_target(&library, id)? => {
            let mut options = library.options;
            update_rule(&mut options)?;
            libraries::update_virtual_library_on(
                &tx,
                library.id,
                input.name,
                input.collection_type,
                options,
            )
            .await?;
        }
        ("collection", None, Some(collection_id)) => {
            collections::update_manual_metadata_orm(
                &tx,
                collection_id,
                Some(input.name),
                overview,
                update_overview,
                None,
                None,
            )
            .await?;
        }
        _ => return Err(DbError::Conflict("Invalid external list target".into())),
    }
    let source_changed = input.provider != existing.provider
        || input.source_url != existing.source_url
        || input.source_list_id != existing.source_list_id;
    let row = update_and_reset_on(&tx, id, input, source_changed)
        .await?
        .ok_or_else(missing_list)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(Some(row))
}
