use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, DatabaseTransaction, ExprTrait,
    FromQueryResult, Order, TransactionTrait,
    sea_query::{Expr, Query},
};

use super::*;
use crate::entities::{
    images::{Column as ImageCol, Entity as Images},
    media_entities::{Column as EntCol, Entity as MediaEntities},
    media_presentations::{Column as PresCol, Entity as Presentations},
    media_versions::{Column as VerCol, Entity as MediaVersions},
};
use crate::orm::{col_eq_any, orm_db, orm_err};
use crate::repo::items::version_locks::{
    LockedVersion, lock_entities_ordered, lock_presentations_ordered, lock_version_families,
    migrate_version_references, version_membership_locked,
};

#[derive(Debug, Default)]
pub struct DeletedMediaCleanup {
    pub media_paths: Vec<String>,
    pub version_ids: Vec<i64>,
    pub entity_ids: Vec<i64>,
    pub image_paths: Vec<String>,
}

pub async fn delete(pool: &PgPool, id: i64) -> AppResult<DeletedMediaCleanup> {
    delete_many(pool, &[id]).await
}

/// Remove a scanner reconciliation batch in one transaction.  Versions can
/// share an entity or a presentation, so cleanup remains conditional on there
/// being no surviving version.  Keeping all three deletion stages in the same
/// transaction avoids both per-file commits and transient orphan rows.
pub async fn delete_many(pool: &PgPool, ids: &[i64]) -> AppResult<DeletedMediaCleanup> {
    delete_candidates(&orm_db(pool), ids, None).await
}

/// Only reconcile paths that still match the scanner's snapshot after locking.
/// A rename or a disappearing version is a successful no-op for that candidate.
pub async fn delete_many_matching_paths(
    pool: &PgPool,
    candidates: &[(i64, String)],
) -> AppResult<DeletedMediaCleanup> {
    let ids: Vec<_> = candidates.iter().map(|(id, _)| *id).collect();
    let paths = candidates
        .iter()
        .map(|(id, path)| (*id, path.as_str()))
        .collect();
    delete_candidates(&orm_db(pool), &ids, Some(&paths)).await
}

async fn delete_candidates(
    db: &DatabaseConnection,
    ids: &[i64],
    paths: Option<&HashSet<(i64, &str)>>,
) -> AppResult<DeletedMediaCleanup> {
    if ids.is_empty() {
        return Ok(DeletedMediaCleanup::default());
    }
    loop {
        let tx = db.begin().await.map_err(orm_err)?;
        let deletion = lock_deletion_versions(&tx, ids, paths, &[]).await?;
        if !deletion.lock_parents(&tx, None, Vec::new()).await? {
            tx.rollback().await.map_err(orm_err)?;
            continue;
        }
        let cleanup = deletion.execute(&tx).await?;
        tx.commit().await.map_err(orm_err)?;
        return Ok(cleanup);
    }
}

#[derive(Default)]
pub(super) struct LockedDeletion {
    versions: Vec<LockedVersion>,
    pub(super) targets: Vec<(i64, i64)>,
}

pub(super) async fn lock_deletion_versions(
    tx: &DatabaseTransaction,
    ids: &[i64],
    paths: Option<&HashSet<(i64, &str)>>,
    parent_ids: &[i64],
) -> AppResult<LockedDeletion> {
    let rows = lock_version_families(tx, ids, parent_ids).await?;
    let requested: HashSet<_> = ids.iter().copied().collect();
    let targets: Vec<_> = rows
        .iter()
        .filter(|v| requested.contains(&v.id))
        .filter(|v| {
            paths.is_none_or(|paths| {
                v.path
                    .as_deref()
                    .is_some_and(|p| paths.contains(&(v.id, p)))
            })
        })
        .map(|v| (v.id, v.entity_id))
        .collect();
    let affected: HashSet<_> = targets.iter().map(|&(_, entity)| entity).collect();
    let versions = rows
        .into_iter()
        .filter(|v| affected.contains(&v.entity_id))
        .collect();
    Ok(LockedDeletion { versions, targets })
}

impl LockedDeletion {
    pub(super) async fn lock_parents(
        &self,
        tx: &DatabaseTransaction,
        destination: Option<i64>,
        mut entities: Vec<i64>,
    ) -> AppResult<bool> {
        let presentations: Vec<_> = self
            .versions
            .iter()
            .map(|v| v.presentation_id)
            .chain(destination)
            .collect();
        lock_presentations_ordered(tx, &presentations).await?;
        let affected: Vec<_> = self.targets.iter().map(|t| t.1).collect();
        entities.extend_from_slice(&affected);
        lock_entities_ordered(tx, &entities).await?;
        if affected.is_empty() {
            return Ok(true);
        }
        // A sibling may have joined while we waited. Retry from the version
        // tier instead of acquiring a late lock when promoting the survivor.
        let locked: Vec<_> = self.versions.iter().map(|v| v.id).collect();
        version_membership_locked(tx, &affected, &locked).await
    }

    pub(super) async fn execute(&self, tx: &DatabaseTransaction) -> AppResult<DeletedMediaCleanup> {
        if self.targets.is_empty() {
            return Ok(DeletedMediaCleanup::default());
        }
        delete_many_in_locked_tx(tx, &self.versions, &self.targets).await
    }
}

async fn delete_many_in_locked_tx(
    transaction: &DatabaseTransaction,
    entity_versions: &[LockedVersion],
    targets: &[(i64, i64)],
) -> AppResult<DeletedMediaCleanup> {
    let ids: Vec<_> = targets.iter().map(|&(id, _)| id).collect();
    let requested_set: HashSet<_> = ids.iter().copied().collect();

    // For any entity that retains at least one surviving sibling version, pick
    // the exact sibling that `refresh_media_entity_primary_version` will
    // promote and migrate sessions / activity_log before `DELETE FROM media_versions`.
    let mut survivors_by_entity: HashMap<i64, (bool, i64)> = HashMap::new();
    for version in entity_versions {
        let ver_id = version.id;
        if requested_set.contains(&ver_id) {
            continue;
        }
        let candidate_rank = (version.run_time_ticks.is_none(), ver_id);
        survivors_by_entity
            .entry(version.entity_id)
            .and_modify(|current| *current = (*current).min(candidate_rank))
            .or_insert(candidate_rank);
    }
    let mut migrate_old_ids = Vec::new();
    let mut migrate_new_ids = Vec::new();
    for &(deleted_id, entity_id) in targets {
        if let Some(&(_, survivor_id)) = survivors_by_entity.get(&entity_id) {
            migrate_old_ids.push(deleted_id);
            migrate_new_ids.push(survivor_id);
        }
    }
    migrate_version_references(transaction, &migrate_old_ids, &migrate_new_ids).await?;

    #[derive(FromQueryResult)]
    struct DeletedVersionQueryRow {
        id: i64,
        entity_id: i64,
        presentation_id: i64,
        path: Option<String>,
    }
    let delete = Query::delete()
        .from_table(MediaVersions)
        .and_where(col_eq_any(VerCol::Id, ids))
        .returning(Query::returning().columns([
            VerCol::Id,
            VerCol::EntityId,
            VerCol::PresentationId,
            VerCol::Path,
        ]))
        .take();
    let deleted = transaction
        .query_all(&delete)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| DeletedVersionQueryRow::from_query_result(&row, ""))
        .collect::<Result<Vec<_>, _>>()
        .map_err(orm_err)?;
    debug_assert!(!deleted.is_empty());

    let presentation_ids: Vec<_> = deleted.iter().map(|v| v.presentation_id).collect();
    let entity_ids: Vec<_> = deleted.iter().map(|v| v.entity_id).collect();
    let removed_entities = delete_empty_parents(transaction, presentation_ids, entity_ids).await?;
    let candidate_paths = delete_entity_images(transaction, &removed_entities).await?;
    // Imported artwork can still belong to another entity, an avatar or a person.
    let image_paths =
        crate::repo::images::unreferenced_paths_on(transaction, &candidate_paths).await?;

    Ok(DeletedMediaCleanup {
        version_ids: deleted.iter().map(|version| version.id).collect(),
        media_paths: deleted
            .into_iter()
            .filter_map(|version| version.path)
            .collect(),
        entity_ids: removed_entities,
        image_paths,
    })
}

async fn delete_empty_parents(
    tx: &DatabaseTransaction,
    presentation_ids: Vec<i64>,
    entity_ids: Vec<i64>,
) -> AppResult<Vec<i64>> {
    let members = Query::select()
        .column(VerCol::Id)
        .from(MediaVersions)
        .and_where(
            Expr::col((MediaVersions, VerCol::PresentationId)).equals((Presentations, PresCol::Id)),
        )
        .take();
    let presentations = Query::delete()
        .from_table(Presentations)
        .and_where(col_eq_any(PresCol::Id, presentation_ids))
        .and_where(Expr::not_exists(members))
        .take();
    tx.execute(&presentations).await.map_err(orm_err)?;

    let siblings = Query::select()
        .column(VerCol::Id)
        .from(MediaVersions)
        .and_where(Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)))
        .take();
    let entities = Query::delete()
        .from_table(MediaEntities)
        .and_where(col_eq_any(EntCol::Id, entity_ids))
        .and_where(Expr::not_exists(siblings))
        .returning_col(EntCol::Id)
        .take();
    tx.query_all(&entities)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_by_index(0).map_err(orm_err))
        .collect()
}

async fn delete_entity_images(
    tx: &DatabaseTransaction,
    entities: &[i64],
) -> AppResult<Vec<String>> {
    if entities.is_empty() {
        return Ok(Vec::new());
    }
    let delete = Query::delete()
        .from_table(Images)
        .and_where(ImageCol::OwnerType.eq("Entity"))
        .and_where(col_eq_any(ImageCol::OwnerId, entities.to_vec()))
        .returning_col(ImageCol::Path)
        .take();
    tx.query_all(&delete)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_by_index(0).map_err(orm_err))
        .collect()
}

/// Atomically verify and delete orphaned synthetic TV `Season` or `Series` rows
/// inside a single transaction, locking candidate version/presentation/entity
/// rows and re-checking `NOT EXISTS` before deletion so a concurrent episode
/// insert can never have its parent container deleted out from under it.
pub async fn delete_orphaned_synthetic_tv_containers(
    pool: &PgPool,
    library_id: i64,
    container_type: &str,
    candidate_ids: Option<&[i64]>,
) -> AppResult<DeletedMediaCleanup> {
    let child_link_col = match container_type {
        "Season" => EntCol::SeasonId,
        "Series" => EntCol::SeriesId,
        _ => return Ok(DeletedMediaCleanup::default()),
    };
    if let Some(ids) = candidate_ids
        && ids.is_empty()
    {
        return Ok(DeletedMediaCleanup::default());
    }

    let db = orm_db(pool);
    loop {
        let tx = db.begin().await.map_err(orm_err)?;
        let ids = orphaned_tv_ids(
            &tx,
            library_id,
            container_type,
            child_link_col,
            candidate_ids,
        )
        .await?;
        if ids.is_empty() {
            tx.commit().await.map_err(orm_err)?;
            return Ok(DeletedMediaCleanup::default());
        }
        let mut deletion = lock_deletion_versions(&tx, &ids, None, &[]).await?;
        if !deletion.lock_parents(&tx, None, Vec::new()).await? {
            tx.rollback().await.map_err(orm_err)?;
            continue;
        }
        // Verify the type and absence of children after taking the parent
        // locks. Only a verified subset may be passed to reference migration.
        let verified =
            orphaned_tv_ids(&tx, library_id, container_type, child_link_col, Some(&ids)).await?;
        let verified: HashSet<_> = verified.into_iter().collect();
        deletion.targets.retain(|(id, _)| verified.contains(id));
        let cleanup = deletion.execute(&tx).await?;
        tx.commit().await.map_err(orm_err)?;
        return Ok(cleanup);
    }
}

async fn orphaned_tv_ids(
    tx: &DatabaseTransaction,
    library_id: i64,
    container_type: &str,
    child_link_col: EntCol,
    candidate_ids: Option<&[i64]>,
) -> AppResult<Vec<i64>> {
    let children = Query::select()
        .column(EntCol::Id)
        .from(MediaEntities)
        .and_where(EntCol::LibraryId.eq(library_id))
        .cond_where(
            Condition::any()
                .add(Expr::col(EntCol::ParentId).equals((MediaVersions, VerCol::Id)))
                .add(Expr::col(child_link_col).equals((MediaVersions, VerCol::Id))),
        )
        .take();
    let mut candidates = Query::select();
    candidates
        .column((MediaVersions, VerCol::Id))
        .from(MediaVersions)
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(EntCol::LibraryId.eq(library_id))
        .and_where(EntCol::Type.eq(container_type))
        .and_where(Expr::col((MediaVersions, VerCol::IsSynthetic)).eq(Expr::Constant(true.into())))
        .and_where(Expr::not_exists(children))
        .order_by((MediaVersions, VerCol::Id), Order::Asc);
    if let Some(ids) = candidate_ids {
        candidates.and_where(col_eq_any(VerCol::Id, ids.to_vec()));
    }
    tx.query_all(&candidates)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_by_index(0).map_err(orm_err))
        .collect()
}
