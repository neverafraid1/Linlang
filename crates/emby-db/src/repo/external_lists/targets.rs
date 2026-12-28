//! All existing-list mutations acquire the same locks in the same order.
//! Creation has no public list row yet and publishes its binding on commit.
use super::*;
use crate::{DbError, models::LibraryRow, repo::libraries};
use sea_orm::DatabaseTransaction;

pub async fn insert(pool: &PgPool, input: &NewExternalList<'_>) -> DbResult<ExternalListRow> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    if let Some(id) = input.target_library_id {
        let library = libraries::lock_library(&tx, id)
            .await?
            .ok_or_else(|| DbError::NotFound(format!("Library {id} not found")))?;
        validate_destination(&library, None)?;
    }
    let scope =
        ListScope::resolve(&tx, input.source_library_ids, input.pinned_item_ids, &[]).await?;
    if let Some(id) = input.target_collection_id {
        collections::lock_adoptable_global_collection_orm(&tx, id).await?;
    }
    let created = insert_on(&tx, input, scope).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(created)
}

/// Both IDs are private to this transaction until the binding commits.
/// No compensation may delete a target after another request adopts it.
pub async fn insert_with_library(
    pool: &PgPool,
    input: &NewExternalList<'_>,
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
    let scope =
        ListScope::resolve(&tx, input.source_library_ids, input.pinned_item_ids, &[]).await?;
    let id = libraries::create_external(&tx, input.name, input.collection_type).await?;
    let bound = NewExternalList {
        target_library_id: Some(id),
        ..input.clone()
    };
    let row = insert_on(&tx, &bound, scope).await?;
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

fn validate_destination(row: &LibraryRow, list_id: Option<i64>) -> DbResult<()> {
    if row.kind != "external" || row.external_list_id.is_some() && row.external_list_id != list_id {
        return Err(DbError::Conflict(
            "Expected an available external library".into(),
        ));
    }
    Ok(())
}

enum Action<'a> {
    Bind {
        library: Option<i64>,
        collection: Option<i64>,
    },
    Update {
        expected: &'a ExternalListRow,
        input: &'a UpdateExternalList<'a>,
        overview: Option<&'a str>,
        update_overview: bool,
    },
    Sync {
        expected: &'a ExternalListRow,
        change: SyncChange<'a>,
    },
    Rename {
        library_id: i64,
        name: &'a str,
    },
    Delete {
        delete_target: bool,
    },
}

/// Only a successful upstream fetch replaces entries. Recounts never advance
/// last_synced_at, and errors cannot overwrite the previous member set.
pub enum SyncChange<'a> {
    Fetched {
        items: &'a [UpsertExternalListItem],
        matched: i32,
        versions: Option<&'a [i64]>,
        at: DateTime<Utc>,
    },
    Failed(&'a str),
}

#[derive(Default)]
pub struct DeletedExternalList {
    pub removed_library: Option<(i64, Vec<String>)>,
    pub removed_collection_id: Option<i64>,
    pub removed_collection_images: Vec<String>,
}

enum Applied {
    Saved(Box<ExternalListRow>, Option<usize>),
    Deleted(DeletedExternalList),
}

impl Applied {
    fn saved(self) -> DbResult<(ExternalListRow, Option<usize>)> {
        match self {
            Self::Saved(row, count) => Ok((*row, count)),
            Self::Deleted(_) => Err(DbError::InternalError(
                "Expected a saved external list".into(),
            )),
        }
    }
}

pub async fn set_targets(
    pool: &PgPool,
    id: i64,
    library: Option<i64>,
    collection: Option<i64>,
) -> DbResult<ExternalListRow> {
    let (row, _) = apply(
        pool,
        id,
        Action::Bind {
            library,
            collection,
        },
    )
    .await?
    .ok_or_else(missing_list)?
    .saved()?;
    Ok(row)
}

pub async fn rename_library(
    pool: &PgPool,
    id: i64,
    library_id: i64,
    name: &str,
) -> DbResult<ExternalListRow> {
    let (row, _) = apply(pool, id, Action::Rename { library_id, name })
        .await?
        .ok_or_else(missing_list)?
        .saved()?;
    Ok(row)
}

pub async fn delete(pool: &PgPool, id: i64) -> DbResult<bool> {
    Ok(delete_with_targets(pool, id, false).await?.is_some())
}

pub async fn delete_with_targets(
    pool: &PgPool,
    id: i64,
    delete_target: bool,
) -> DbResult<Option<DeletedExternalList>> {
    match apply(pool, id, Action::Delete { delete_target }).await? {
        None => Ok(None),
        Some(Applied::Deleted(removed)) => Ok(Some(removed)),
        Some(Applied::Saved(..)) => Err(DbError::InternalError(
            "Expected a deleted external list".into(),
        )),
    }
}

pub async fn update_and_reset_if_source_changed(
    pool: &PgPool,
    existing: &ExternalListRow,
    input: &UpdateExternalList<'_>,
    overview: Option<&str>,
    update_overview: bool,
) -> DbResult<Option<ExternalListRow>> {
    apply(
        pool,
        existing.id,
        Action::Update {
            expected: existing,
            input,
            overview,
            update_overview,
        },
    )
    .await?
    .map(|result| result.saved().map(|(row, _)| row))
    .transpose()
}

pub async fn publish_sync(
    pool: &PgPool,
    expected: &ExternalListRow,
    change: SyncChange<'_>,
) -> DbResult<(ExternalListRow, Option<usize>)> {
    apply(pool, expected.id, Action::Sync { expected, change })
        .await?
        .ok_or_else(missing_list)?
        .saved()
}

/// Discover before locking. If a binding moves, restart in a fresh transaction
/// rather than acquiring a lower-ranked library lock after the list.
async fn apply(pool: &PgPool, id: i64, action: Action<'_>) -> DbResult<Option<Applied>> {
    let new_id = match &action {
        Action::Bind { library, .. } => *library,
        _ => None,
    };
    loop {
        let tx = orm_db(pool).begin().await.map_err(orm_err)?;
        let Some((candidate, collection_id)) = ExternalLists::find_by_id(id)
            .select_only()
            .columns([Col::TargetLibraryId, Col::TargetCollectionId])
            .into_tuple::<(Option<i64>, Option<i64>)>()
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
            if Some(library_id) == new_id {
                let destination = row
                    .as_ref()
                    .ok_or_else(|| DbError::NotFound(format!("Library {library_id} not found")))?;
                validate_destination(destination, Some(id))?;
            }
            if Some(library_id) == candidate {
                old_library = row;
            }
        }

        let versions = match &action {
            Action::Sync {
                change: SyncChange::Fetched { versions, .. },
                ..
            } => *versions,
            Action::Update { input, .. } => input
                .local_matches
                .as_ref()
                .and_then(|counts| counts.versions.as_deref()),
            _ => None,
        };
        let selection = if let Action::Update { input, .. } = &action {
            Some(
                ListScope::resolve(
                    &tx,
                    input.source_library_ids,
                    input.pinned_item_ids,
                    versions.unwrap_or_default(),
                )
                .await?,
            )
        } else {
            None
        };
        let keys = if let Some(ids) = versions {
            Some(collections::resolve_ordered_unique_keys_orm(&tx, ids).await?)
        } else {
            None
        };
        // All actions take owner locks before locking the external list.
        // Recheck both target IDs after any wait before dispatching the action.
        let destination = match &action {
            Action::Bind { collection, .. } => *collection,
            _ => None,
        };
        let owners = lock_collection_owners(&tx, collection_id, destination).await?;
        let locked = ExternalLists::find_by_id(id)
            .select_only()
            .column(Col::Id)
            .lock_exclusive()
            .into_tuple::<i64>()
            .one(&tx)
            .await
            .map_err(orm_err)?;
        if locked.is_none() {
            tx.rollback().await.map_err(orm_err)?;
            return Ok(None);
        }
        let current = scope::load(&tx, id).await?.ok_or_else(missing_list)?;
        if (current.target_library_id, current.target_collection_id) != (candidate, collection_id) {
            tx.rollback().await.map_err(orm_err)?;
            continue;
        }
        if candidate.is_some() && old_library.is_none() {
            return Err(DbError::InternalError("Missing bound library".into()));
        }
        validate_target(&owners, &current, &action)?;
        let count = if let Some(keys) = keys {
            let target = current
                .target_collection_id
                .ok_or_else(|| DbError::Conflict("Missing collection target".into()))?;
            collections::replace_locked_collection_items_orm(&tx, target, &keys).await?;
            Some(keys.len())
        } else {
            None
        };
        let outcome = match action {
            Action::Rename { library_id, name } => Applied::Saved(
                Box::new(rename_on(&tx, id, old_library, library_id, name).await?),
                None,
            ),
            Action::Bind {
                library,
                collection,
            } => {
                if let Some(target) = collection
                    && Some(target) != collection_id
                {
                    collections::set_management(&tx, target, "external").await?;
                }
                let saved = bind_on(&tx, id, library, collection).await?;
                if let Some(old) = collection_id
                    && Some(old) != collection
                {
                    collections::set_management(&tx, old, "manual").await?;
                }
                Applied::Saved(Box::new(saved), None)
            }
            Action::Update {
                input,
                overview,
                update_overview,
                ..
            } => Applied::Saved(
                Box::new(
                    edit_on(
                        &tx,
                        &current,
                        old_library,
                        input,
                        overview,
                        update_overview,
                        selection.ok_or_else(|| {
                            DbError::InternalError("Missing list selection".into())
                        })?,
                    )
                    .await?,
                ),
                None,
            ),
            Action::Sync { change, .. } => {
                Applied::Saved(Box::new(sync_on(&tx, &current, change).await?), count)
            }
            Action::Delete { delete_target } => Applied::Deleted(
                delete_on(
                    &tx,
                    id,
                    old_library,
                    current.target_collection_id,
                    delete_target,
                )
                .await?,
            ),
        };
        tx.commit().await.map_err(orm_err)?;
        return Ok(Some(outcome));
    }
}

// The two management FKs exclude simultaneous smart and external ownership.
// Read owner and mode in the same statement that locks both ends of a rebind.
#[derive(FromQueryResult)]
struct CollectionOwner {
    id: i64,
    user_id: Option<uuid::Uuid>,
    management: String,
}

async fn lock_collection_owners(
    tx: &DatabaseTransaction,
    current: Option<i64>,
    destination: Option<i64>,
) -> DbResult<Vec<CollectionOwner>> {
    use crate::entities::collections::{Column as C, Entity};
    if current.is_none() && destination.is_none() {
        return Ok(Vec::new());
    }
    Entity::find()
        .select_only()
        .columns([C::Id, C::UserId, C::Management])
        .filter(C::Id.is_in(current.into_iter().chain(destination)))
        .order_by_asc(C::Id)
        .lock_exclusive()
        .into_model::<CollectionOwner>()
        .all(tx)
        .await
        .map_err(orm_err)
}

fn validate_target(
    owners: &[CollectionOwner],
    current: &ExternalListRow,
    action: &Action<'_>,
) -> DbResult<()> {
    let invalid = || DbError::Conflict("Invalid external list target".into());
    let check_collection = |id| {
        let owner = owners
            .iter()
            .find(|row| row.id == id)
            .ok_or_else(|| DbError::NotFound(format!("Collection {id} not found")))?;
        if owner.user_id.is_some() {
            return Err(DbError::ValidationError(
                "仅支持接管全局共享合集，不支持接管个人私有合集".into(),
            ));
        }
        if Some(id) == current.target_collection_id {
            if owner.management != "external" {
                return Err(invalid());
            }
        } else if owner.management != "manual" {
            return Err(DbError::ValidationError(
                "该合集已绑定智能编排规则或外部榜单".into(),
            ));
        }
        Ok(())
    };
    match action {
        Action::Bind {
            library,
            collection,
        } => {
            match (current.output_mode.as_str(), library, collection) {
                ("collection", None, Some(id)) => check_collection(*id)?,
                ("virtual_library", Some(_), None) | (_, None, None) => {}
                _ => return Err(invalid()),
            }
            return Ok(());
        }
        Action::Update { expected, .. } | Action::Sync { expected, .. } if *expected != current => {
            return Err(DbError::Conflict(
                "External list changed during operation".into(),
            ));
        }
        Action::Update { input, .. } if input.output_mode != current.output_mode => {
            return Err(invalid());
        }
        Action::Delete {
            delete_target: false,
        }
        | Action::Sync {
            change: SyncChange::Failed(_),
            ..
        } => return Ok(()),
        _ => {}
    }
    match (
        current.output_mode.as_str(),
        current.target_library_id,
        current.target_collection_id,
    ) {
        ("collection", None, Some(id)) => check_collection(id),
        ("virtual_library", Some(_), None) => Ok(()),
        (_, None, None) if matches!(action, Action::Delete { .. }) => Ok(()),
        _ => Err(invalid()),
    }
}

async fn edit_on(
    tx: &DatabaseTransaction,
    existing: &ExternalListRow,
    old_library: Option<LibraryRow>,
    input: &UpdateExternalList<'_>,
    overview: Option<&str>,
    update_overview: bool,
    selection: ListScope,
) -> DbResult<ExternalListRow> {
    let id = existing.id;
    match (
        input.output_mode,
        old_library,
        existing.target_collection_id,
    ) {
        ("virtual_library", Some(library), None) if libraries::owns_target(&library, id)? => {
            let options = library.options;
            libraries::update_virtual_library_on(
                tx,
                library.id,
                input.name,
                input.collection_type,
                options,
            )
            .await?;
        }
        ("collection", None, Some(collection_id)) => {
            collections::update_manual_metadata_orm(
                tx,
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
    let row = update_and_reset_on(tx, id, input, source_changed, selection)
        .await?
        .ok_or_else(missing_list)?;
    Ok(row)
}

async fn delete_on(
    tx: &DatabaseTransaction,
    id: i64,
    old_library: Option<LibraryRow>,
    collection_id: Option<i64>,
    delete_target: bool,
) -> DbResult<DeletedExternalList> {
    ExternalLists::delete_by_id(id)
        .exec(tx)
        .await
        .map_err(orm_err)?;

    let removed_library = if delete_target && let Some(row) = old_library {
        libraries::delete_unbound_target(tx, &row, id)
            .await?
            .map(|paths| (row.id, paths))
    } else {
        None
    };

    let mut removed_collection_id = None;
    let mut removed_collection_images = Vec::new();
    if let Some(col_id) = collection_id {
        if delete_target {
            removed_collection_images = collections::delete_locked_orm(tx, col_id).await?;
            removed_collection_id = Some(col_id);
        } else {
            collections::set_management(tx, col_id, "manual").await?;
        }
    }

    Ok(DeletedExternalList {
        removed_library,
        removed_collection_id,
        removed_collection_images,
    })
}

async fn sync_on(
    tx: &DatabaseTransaction,
    current: &ExternalListRow,
    change: SyncChange<'_>,
) -> DbResult<ExternalListRow> {
    let id = current.id;
    let mut patch = external_lists::ActiveModel::default();
    match change {
        SyncChange::Fetched {
            items, matched, at, ..
        } => {
            replace_items_on(tx, id, items).await?;
            patch.last_synced_at = Set(Some(at.into()));
            patch.last_sync_status = Set("ok".into());
            patch.last_error = Set(None);
            patch.total_entries = Set(i32::try_from(items.len())
                .map_err(|_| DbError::ValidationError("Too many list entries".into()))?);
            patch.matched_entries = Set(matched);
        }
        SyncChange::Failed(error) => {
            patch.last_sync_status = Set("error".into());
            patch.last_error = Set(Some(error.into()));
        }
    }
    update_on(tx, id, patch).await?.ok_or_else(missing_list)
}

/// A valid binding can only refer to a global collection with one rule owner.
async fn rename_on(
    tx: &DatabaseTransaction,
    id: i64,
    library: Option<LibraryRow>,
    library_id: i64,
    name: &str,
) -> DbResult<ExternalListRow> {
    let name = name.trim();
    if name.is_empty() {
        return Err(DbError::ValidationError(
            "External list name cannot be empty".into(),
        ));
    }
    let Some(library) = library else {
        return Err(DbError::Conflict("External list library detached".into()));
    };
    if library.id != library_id || !libraries::owns_target(&library, id)? {
        return Err(DbError::Conflict("External list library changed".into()));
    }
    libraries::update_virtual_library_on(tx, library_id, name, &library.r#type, library.options)
        .await?;
    update_on(
        tx,
        id,
        external_lists::ActiveModel {
            name: Set(name.to_owned()),
            ..Default::default()
        },
    )
    .await?
    .ok_or_else(missing_list)
}
