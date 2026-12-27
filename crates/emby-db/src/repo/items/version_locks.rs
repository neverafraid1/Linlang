//! Shared version write primitives. Acquire advisory locks (source group,
//! presentation, provider identities, then user-data scopes) before any rows.
//! Inserts and replacements pin the library FOR KEY SHARE before locking versions.
//! Lock versions, presentations, then entities in ascending ID order within
//! each table. User and curation state follows all three media tables.

use std::collections::{BTreeMap, BTreeSet};

use emby_core::error::{AppError, AppResult};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend,
    DbErr, EntityTrait, ExprTrait, FromQueryResult, QueryFilter, QueryOrder, QuerySelect,
    Statement, TransactionTrait,
    sea_query::{Expr, InsertStatement, LockType, Query},
};

use crate::{
    entities::{
        images,
        libraries::{Column as LibCol, Entity as Libraries},
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids,
        media_presentations::{Column as PresCol, Entity as Presentations},
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    orm::{col_eq_any, col_ne_all, orm_err},
    repo::lock_text_advisory_orm,
};

pub(super) async fn lock_source_group(
    tx: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    source_group: &str,
) -> AppResult<()> {
    let key = format!("source-group:{library_id}:{item_type}:{source_group}");
    lock_text_advisory_orm(tx, &key).await
}

pub(super) async fn lock_presentation(
    tx: &DatabaseTransaction,
    presentation_id: i64,
) -> AppResult<()> {
    lock_text_advisory_orm(tx, &format!("presentation:{presentation_id}")).await
}

fn ordered_identities(identities: &[(String, String)]) -> impl Iterator<Item = &(String, String)> {
    identities.iter().collect::<BTreeSet<_>>().into_iter()
}

pub(super) async fn lock_provider_identities(
    tx: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    identities: &[(String, String)],
) -> AppResult<()> {
    for (provider, external_id) in ordered_identities(identities) {
        let key = format!("{library_id}:{item_type}:{provider}:{external_id}");
        lock_text_advisory_orm(tx, &key).await?;
    }
    Ok(())
}

#[derive(FromQueryResult)]
struct ScopeQueryRow {
    presentation_id: i64,
    library_id: i64,
    item_type: String,
    source_group: Option<String>,
    is_synthetic: bool,
}

/// Re-read the scope after waiting, since a concurrent split can change it.
pub(super) async fn lock_version_scope_advisory(
    tx: &DatabaseTransaction,
    version_id: i64,
) -> AppResult<(i64, i64, String, bool)> {
    let query = Query::select()
        .column((MediaVersions, VerCol::PresentationId))
        .column((MediaVersions, VerCol::LibraryId))
        .expr_as(Expr::col((MediaEntities, EntCol::Type)), "item_type")
        .column((Presentations, PresCol::SourceGroup))
        .column((MediaVersions, VerCol::IsSynthetic))
        .from(MediaVersions)
        .inner_join(
            Presentations,
            Expr::col((MediaVersions, VerCol::PresentationId)).equals((Presentations, PresCol::Id)),
        )
        .inner_join(
            MediaEntities,
            Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)),
        )
        .and_where(VerCol::Id.eq(version_id))
        .take();

    let read_scope = async |sp: &DatabaseTransaction| {
        ScopeQueryRow::find_by_statement(DbBackend::Postgres.build(&query))
            .one(sp)
            .await
            .map_err(orm_err)?
            .ok_or_else(|| orm_err(DbErr::RecordNotFound("version scope".into())))
    };
    for _ in 0..4 {
        // A failed attempt must release the presentation before requesting
        // a different source group. RELEASE retains the successful locks.
        let sp = tx.begin().await.map_err(orm_err)?;
        let scope = read_scope(&sp).await?;
        if let Some(group) = scope
            .source_group
            .as_deref()
            .map(str::trim)
            .filter(|g| !g.is_empty())
        {
            lock_source_group(&sp, scope.library_id, &scope.item_type, group).await?;
        }
        lock_presentation(&sp, scope.presentation_id).await?;
        let live = read_scope(&sp).await?;
        if live.source_group != scope.source_group || live.presentation_id != scope.presentation_id
        {
            sp.rollback().await.map_err(orm_err)?;
            continue;
        }
        sp.commit().await.map_err(orm_err)?;
        return Ok((
            live.presentation_id,
            live.library_id,
            live.item_type,
            live.is_synthetic,
        ));
    }
    Err(AppError::InternalError(
        "Media version presentation changed repeatedly while acquiring locks".into(),
    ))
}

/// Take the insert's library FK lock before a cascade can reach media rows.
pub(super) async fn pin_library_key_share(
    tx: &DatabaseTransaction,
    library_id: i64,
) -> AppResult<()> {
    Libraries::find_by_id(library_id)
        .select_only()
        .column(LibCol::Id)
        .lock(LockType::KeyShare)
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| AppError::NotFound(format!("Library {library_id} not found")))?;
    Ok(())
}

pub(super) async fn entity_version_ids(
    tx: &DatabaseTransaction,
    entity_id: i64,
) -> AppResult<Vec<i64>> {
    MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .filter(VerCol::EntityId.eq(entity_id))
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)
}

fn mixed_lock_plan(update_ids: &[i64], share_only_ids: &[i64]) -> Vec<(i64, LockType)> {
    let mut plan = BTreeMap::new();
    for &id in share_only_ids {
        plan.insert(id, LockType::Share);
    }
    for &id in update_ids {
        plan.insert(id, LockType::Update);
    }
    plan.into_iter().collect()
}

/// Plan overlaps at full strength up front. Batching only consecutive runs
/// keeps FOR UPDATE and FOR SHARE in one global ascending order.
pub(super) async fn lock_versions_ordered_mixed(
    tx: &DatabaseTransaction,
    update_ids: &[i64],
    share_only_ids: &[i64],
) -> AppResult<Vec<(i64, i64)>> {
    let plan = mixed_lock_plan(update_ids, share_only_ids);
    let mut locked = Vec::with_capacity(plan.len());
    for run in plan.chunk_by(|a, b| a.1 == b.1) {
        let ids = run.iter().map(|&(id, _)| id).collect::<Vec<_>>();
        let rows = MediaVersions::find()
            .select_only()
            .columns([VerCol::Id, VerCol::PresentationId])
            .filter(col_eq_any(VerCol::Id, ids))
            .order_by_asc(VerCol::Id)
            .lock(run[0].1)
            .into_tuple::<(i64, i64)>()
            .all(tx)
            .await
            .map_err(orm_err)?;
        locked.extend(rows);
    }
    Ok(locked)
}

fn sorted_ids(ids: &[i64]) -> Vec<i64> {
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    ids
}

pub(super) async fn lock_presentations_ordered(
    tx: &DatabaseTransaction,
    presentation_ids: &[i64],
) -> AppResult<Vec<i64>> {
    if presentation_ids.is_empty() {
        return Ok(Vec::new());
    }
    Presentations::find()
        .select_only()
        .column(PresCol::Id)
        .filter(col_eq_any(PresCol::Id, sorted_ids(presentation_ids)))
        .order_by_asc(PresCol::Id)
        .lock_exclusive()
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)
}

pub(super) async fn lock_entities_ordered(
    tx: &DatabaseTransaction,
    entity_ids: &[i64],
) -> AppResult<Vec<i64>> {
    if entity_ids.is_empty() {
        return Ok(Vec::new());
    }
    MediaEntities::find()
        .select_only()
        .column(EntCol::Id)
        .filter(col_eq_any(EntCol::Id, sorted_ids(entity_ids)))
        .order_by_asc(EntCol::Id)
        .lock_exclusive()
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)
}

/// Check after locking the entities so no unlocked sibling can be selected
/// by a deferred primary-version FK check.
pub(super) async fn version_membership_locked(
    tx: &DatabaseTransaction,
    entities: &[i64],
    locked: &[i64],
) -> AppResult<bool> {
    let missing = MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .filter(col_eq_any(VerCol::EntityId, entities.to_vec()))
        .filter(col_ne_all(VerCol::Id, locked.to_vec()))
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)?;
    Ok(missing.is_none())
}

pub(super) struct LockedVersion {
    pub id: i64,
    pub presentation_id: i64,
    pub entity_id: i64,
    pub run_time_ticks: Option<i64>,
    pub path: Option<String>,
}

#[derive(FromQueryResult)]
struct LockedVersionQueryRow {
    id: i64,
    presentation_id: i64,
    entity_id: i64,
    run_time_ticks: Option<i64>,
    path: Option<String>,
}

/// Include requested versions directly even if they move while we wait.
/// Parent FK targets participate in the same ordered pass as all siblings.
pub(super) async fn lock_version_families(
    tx: &DatabaseTransaction,
    ids: &[i64],
    parent_ids: &[i64],
) -> AppResult<Vec<LockedVersion>> {
    let families = Query::select()
        .column(VerCol::EntityId)
        .from(MediaVersions)
        .and_where(col_eq_any(VerCol::Id, ids.to_vec()))
        .take();
    // Preserve the indexable ANY(ARRAY(SELECT ...)) predicate under OR.
    let entity_ids =
        Expr::cust_with_expr("ARRAY $1", Expr::SubQuery(None, Box::new(families.into())));
    let rows = MediaVersions::find()
        .select_only()
        .columns([
            VerCol::Id,
            VerCol::PresentationId,
            VerCol::EntityId,
            VerCol::RunTimeTicks,
            VerCol::Path,
        ])
        .filter(
            Condition::any()
                .add(col_eq_any(VerCol::Id, ids.to_vec()))
                .add(col_eq_any(VerCol::Id, parent_ids.to_vec()))
                .add(col_eq_any(VerCol::EntityId, entity_ids)),
        )
        .order_by_asc(VerCol::Id)
        .lock_exclusive()
        .into_model::<LockedVersionQueryRow>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    Ok(rows
        .into_iter()
        .map(|row| LockedVersion {
            id: row.id,
            presentation_id: row.presentation_id,
            entity_id: row.entity_id,
            run_time_ticks: row.run_time_ticks,
            path: row.path,
        })
        .collect())
}

/// A new sibling discovered after taking entity locks requires a fresh
/// transaction so the next version lock still precedes every entity lock.
pub(super) async fn begin_version_change(
    db: &DatabaseConnection,
    ids: &[i64],
) -> AppResult<DatabaseTransaction> {
    loop {
        let tx = db.begin().await.map_err(orm_err)?;
        let versions = lock_version_families(&tx, ids, &[]).await?;
        let locked: Vec<_> = versions.iter().map(|v| v.id).collect();
        let presentations: Vec<_> = versions.iter().map(|v| v.presentation_id).collect();
        let entities: Vec<_> = versions.iter().map(|v| v.entity_id).collect();
        lock_presentations_ordered(&tx, &presentations).await?;
        lock_entities_ordered(&tx, &entities).await?;
        if version_membership_locked(&tx, &entities, &locked).await? {
            return Ok(tx);
        }
        tx.rollback().await.map_err(orm_err)?;
    }
}

async fn inserted_id(tx: &DatabaseTransaction, insert: &InsertStatement) -> AppResult<i64> {
    tx.query_one(insert)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("missing insert source".into())))?
        .try_get_by_index(0)
        .map_err(orm_err)
}

/// Copy only the local hierarchy shell. Scraped metadata and provider
/// identities belong to the old canonical entity.
pub(super) async fn create_provisional_entity(
    tx: &DatabaseTransaction,
    source_entity_id: i64,
) -> AppResult<i64> {
    let local = [
        EntCol::Name,
        EntCol::SortName,
        EntCol::Type,
        EntCol::ParentId,
        EntCol::SeriesId,
        EntCol::SeasonId,
        EntCol::IndexNumber,
        EntCol::ParentIndexNumber,
        EntCol::IsFolder,
        EntCol::LibraryId,
        EntCol::SearchText,
        EntCol::PinyinSortName,
    ];
    let source = Query::select()
        .columns(local)
        .expr(Expr::current_timestamp())
        .expr(Expr::current_timestamp())
        .from(MediaEntities)
        .and_where(EntCol::Id.eq(source_entity_id))
        .take();
    let mut insert = Query::insert();
    insert
        .into_table(MediaEntities)
        .columns(
            local
                .into_iter()
                .chain([EntCol::DateCreated, EntCol::DateModified]),
        )
        .select_from(source)
        .map_err(|err| AppError::InternalError(err.to_string()))?
        .returning_col(EntCol::Id);
    inserted_id(tx, &insert).await
}

pub(super) async fn delete_entity_if_unused(
    tx: &DatabaseTransaction,
    entity_id: i64,
) -> AppResult<()> {
    let versions = Query::select()
        .column(VerCol::Id)
        .from(MediaVersions)
        .and_where(Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)))
        .take();
    let delete = Query::delete()
        .from_table(MediaEntities)
        .and_where(EntCol::Id.eq(entity_id))
        .and_where(Expr::not_exists(versions))
        .returning_col(EntCol::Id)
        .take();
    if tx.query_one(&delete).await.map_err(orm_err)?.is_some() {
        images::Entity::delete_many()
            .filter(images::Column::OwnerType.eq("Entity"))
            .filter(images::Column::OwnerId.eq(entity_id))
            .exec(tx)
            .await
            .map_err(orm_err)?;
    }
    Ok(())
}

pub(super) async fn move_presentation_to_entity(
    tx: &DatabaseTransaction,
    presentation_id: i64,
    current_entity_id: i64,
    target_entity_id: i64,
) -> AppResult<Option<String>> {
    if current_entity_id == target_entity_id {
        return Ok(None);
    }
    let current_entity_key = MediaEntities::find_by_id(current_entity_id)
        .select_only()
        .column(EntCol::UserDataKey)
        .into_tuple::<String>()
        .one(tx)
        .await
        .map_err(orm_err)?;

    // The composite FK is deferred until both sides of the move are complete.
    let presentation = Query::update()
        .table(Presentations)
        .value(PresCol::EntityId, target_entity_id)
        .value(PresCol::DateModified, Expr::current_timestamp())
        .and_where(PresCol::Id.eq(presentation_id))
        .and_where(PresCol::EntityId.eq(current_entity_id))
        .take();
    tx.execute(&presentation).await.map_err(orm_err)?;
    let versions = Query::update()
        .table(MediaVersions)
        .value(VerCol::EntityId, target_entity_id)
        .value(VerCol::DateModified, Expr::current_timestamp())
        .and_where(VerCol::PresentationId.eq(presentation_id))
        .and_where(VerCol::EntityId.eq(current_entity_id))
        .take();
    let moved = tx.execute(&versions).await.map_err(orm_err)?;
    if moved.rows_affected() == 0 {
        return Err(AppError::InternalError(
            "Presentation changed while updating canonical metadata".into(),
        ));
    }
    let current_still_used = MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .filter(VerCol::EntityId.eq(current_entity_id))
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .is_some();
    delete_entity_if_unused(tx, current_entity_id).await?;
    Ok((!current_still_used)
        .then_some(current_entity_key)
        .flatten())
}

pub(super) async fn split_version_into_singleton_presentation(
    tx: &DatabaseTransaction,
    version_id: i64,
    source_presentation_id: i64,
    source_entity_id: i64,
) -> AppResult<(i64, i64)> {
    let entity_id = create_provisional_entity(tx, source_entity_id).await?;
    let source = Query::select()
        .expr(Expr::val(entity_id))
        .column(PresCol::LibraryId)
        .expr(Expr::val(None::<String>))
        .from(Presentations)
        .and_where(PresCol::Id.eq(source_presentation_id))
        .take();
    let mut insert = Query::insert();
    insert
        .into_table(Presentations)
        .columns([PresCol::EntityId, PresCol::LibraryId, PresCol::SourceGroup])
        .select_from(source)
        .map_err(|err| AppError::InternalError(err.to_string()))?
        .returning_col(PresCol::Id);
    let presentation_id = inserted_id(tx, &insert).await?;
    let update = Query::update()
        .table(MediaVersions)
        .value(VerCol::EntityId, entity_id)
        .value(VerCol::PresentationId, presentation_id)
        .value(VerCol::SourceGroup, None::<String>)
        .value(VerCol::DateModified, Expr::current_timestamp())
        .and_where(VerCol::Id.eq(version_id))
        .and_where(VerCol::PresentationId.eq(source_presentation_id))
        .and_where(VerCol::EntityId.eq(source_entity_id))
        .take();
    if tx.execute(&update).await.map_err(orm_err)?.rows_affected() != 1 {
        return Err(AppError::InternalError(
            "Media version changed while splitting a source package".into(),
        ));
    }
    Ok((presentation_id, entity_id))
}

pub(super) async fn required_entity_id_for_version_tx(
    tx: &DatabaseTransaction,
    version_id: i64,
) -> AppResult<i64> {
    MediaVersions::find_by_id(version_id)
        .select_only()
        .column(VerCol::EntityId)
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("version entity".into())))
}

pub(super) async fn clear_entity_provider_identity_tx(
    tx: &DatabaseTransaction,
    entity_id: i64,
) -> AppResult<()> {
    media_entity_provider_ids::Entity::delete_many()
        .filter(media_entity_provider_ids::Column::EntityId.eq(entity_id))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    let update = Query::update()
        .table(MediaEntities)
        .value(EntCol::ProviderIds, serde_json::json!({}))
        .value(EntCol::TmdbCollectionId, None::<String>)
        .value(EntCol::TmdbCollectionName, None::<String>)
        .value(EntCol::DateModified, Expr::current_timestamp())
        .and_where(EntCol::Id.eq(entity_id))
        .take();
    tx.execute(&update).await.map_err(orm_err)?;
    Ok(())
}

/// Only sessions and activity logs still point to version IDs. User and
/// curation state is addressed by the canonical user-data key.
pub(super) async fn migrate_version_references(
    tx: &DatabaseTransaction,
    old_ids: &[i64],
    new_ids: &[i64],
) -> AppResult<()> {
    if old_ids.is_empty() {
        return Ok(());
    }
    // arch-guard: allow-raw-sql(PG18 paired UNNEST maps session playback references in one UPDATE FROM)
    let sessions = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "UPDATE sessions t SET now_playing_item_id = m.new_id
         FROM UNNEST($1::bigint[], $2::bigint[]) AS m(old_id, new_id)
         WHERE t.now_playing_item_id = m.old_id",
        [old_ids.to_vec().into(), new_ids.to_vec().into()],
    );
    tx.execute_raw(sessions).await.map_err(orm_err)?;
    // arch-guard: allow-raw-sql(PG18 paired UNNEST maps activity log references in one UPDATE FROM)
    let activity = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "UPDATE activity_log t SET item_id = m.new_id
         FROM UNNEST($1::bigint[], $2::bigint[]) AS m(old_id, new_id)
         WHERE t.item_id = m.old_id",
        [old_ids.to_vec().into(), new_ids.to_vec().into()],
    );
    tx.execute_raw(activity).await.map_err(orm_err)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entities::{
        activity_log, images, libraries, media_entities, media_entity_provider_ids,
        media_presentations, media_versions, sessions,
    };
    use crate::orm::orm_db;
    use sea_orm::{ActiveModelTrait, Set, sea_query::LockBehavior};
    use serde_json::json;
    use std::time::Duration;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    #[test]
    fn provider_locks_are_unique_and_lexicographic_by_pair() {
        let pairs = [
            ("tmdb".to_owned(), "2".to_owned()),
            ("imdb".into(), "tt1".into()),
            ("tmdb".into(), "10".into()),
            ("imdb".into(), "tt1".into()),
        ];
        assert_eq!(
            ordered_identities(&pairs).collect::<Vec<_>>(),
            [&pairs[1], &pairs[2], &pairs[0]]
        );
    }

    #[test]
    fn mixed_plan_upgrades_overlaps_before_taking_any_lock() {
        use LockType::{Share, Update};
        assert_eq!(
            mixed_lock_plan(&[5, 2, 3, 2], &[4, 1, 2, 4]),
            [
                (1, Share),
                (2, Update),
                (3, Update),
                (4, Share),
                (5, Update)
            ]
        );
        assert!(mixed_lock_plan(&[], &[]).is_empty());
    }

    struct Family {
        library: i64,
        entity: i64,
        presentation: i64,
        first: i64,
        second: i64,
        parent: i64,
    }

    async fn seed_family() -> TestResult<(DatabaseConnection, Family)> {
        let url = std::env::var("TEST_DATABASE_URL")?;
        let pool = crate::pool::create_pool(&url, 5).await?;
        let db = orm_db(&pool);
        let mut active_db = Query::select();
        active_db.expr(Expr::cust("current_database()"));
        let active_db: String = db
            .query_one(&active_db)
            .await?
            .ok_or("current_database() returned no row")?
            .try_get_by_index(0)?;
        assert!(
            active_db.ends_with("_test"),
            "refusing to run version_locks tests against non-_test database: {active_db}"
        );
        crate::pool::run_migrations(&pool).await?;
        let tx = db.begin().await?;
        let library = libraries::ActiveModel {
            name: Set(format!("Version locks {}", uuid::Uuid::new_v4())),
            r#type: Set("movies".into()),
            ..Default::default()
        }
        .insert(&tx)
        .await?
        .id;
        let group = Some(format!(" group-{library} "));
        let insert_group = async |source_group: Option<String>| -> TestResult<_> {
            let entity = media_entities::ActiveModel {
                library_id: Set(library),
                name: Set("Example".into()),
                r#type: Set("Movie".into()),
                index_number: Set(Some(7)),
                provider_ids: Set(json!({"Tmdb": "123"})),
                tmdb_collection_id: Set(Some("456".into())),
                tmdb_collection_name: Set(Some("Box set".into())),
                ..Default::default()
            }
            .insert(&tx)
            .await?
            .id;
            let presentation = media_presentations::ActiveModel {
                library_id: Set(library),
                entity_id: Set(entity),
                source_group: Set(source_group),
                ..Default::default()
            }
            .insert(&tx)
            .await?
            .id;
            Ok((entity, presentation))
        };
        let (entity, presentation) = insert_group(group.clone()).await?;
        let (parent_entity, parent_presentation) = insert_group(None).await?;
        let version = async |eid, pid, name: &str, ticks| {
            media_versions::ActiveModel {
                library_id: Set(library),
                entity_id: Set(eid),
                presentation_id: Set(pid),
                source_group: Set(if eid == entity { group.clone() } else { None }),
                path: Set(Some(format!("/{library}/{name}.mkv"))),
                run_time_ticks: Set(ticks),
                ..Default::default()
            }
            .insert(&tx)
            .await
        };
        let first = version(entity, presentation, "a", None).await?.id;
        let second = version(entity, presentation, "b", Some(42)).await?.id;
        let parent = version(parent_entity, parent_presentation, "parent", None)
            .await?
            .id;
        tx.commit().await?;
        Ok((
            db,
            Family {
                library,
                entity,
                presentation,
                first,
                second,
                parent,
            },
        ))
    }

    async fn try_advisory_lock(probe: &DatabaseTransaction, key: String) -> TestResult<bool> {
        // arch-guard: allow-raw-sql(PG18 nonblocking transaction advisory lock probe on the exact hashed key)
        let stmt = Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))",
            [key.into()],
        );
        Ok(probe
            .query_one_raw(stmt)
            .await?
            .ok_or("missing probe")?
            .try_get_by_index(0)?)
    }

    async fn wait_for_peer(blocker: &DatabaseTransaction) -> TestResult {
        // arch-guard: allow-raw-sql(PG18 pg_blocking_pids synchronizes the test with the waiting transaction)
        let waiting = Statement::from_string(
            DbBackend::Postgres,
            "SELECT EXISTS (SELECT FROM pg_locks
                 WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
        );
        while !blocker
            .query_one_raw(waiting.clone())
            .await?
            .ok_or("missing lock observation")?
            .try_get_by_index::<bool>(0)?
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 18"]
    async fn advisory_retry_releases_the_previous_group_on_rename_or_clear() -> TestResult {
        for next in [Some("renamed"), None] {
            let (db, f) = seed_family().await?;
            // Only a singleton presentation can lose its source group.
            if next.is_none() {
                MediaVersions::delete_by_id(f.second).exec(&db).await?;
            }
            let blocker = db.begin().await?;
            lock_presentation(&blocker, f.presentation).await?;
            let editor = db.begin().await?;
            let rename = async {
                // The editor has taken G1 and is waiting on the presentation.
                wait_for_peer(&blocker).await?;
                Presentations::update_many()
                    .col_expr(PresCol::SourceGroup, Expr::val(next.map(str::to_owned)))
                    .filter(PresCol::Id.eq(f.presentation))
                    .exec(&blocker)
                    .await?;
                MediaVersions::update_many()
                    .col_expr(VerCol::SourceGroup, Expr::val(next.map(str::to_owned)))
                    .filter(VerCol::PresentationId.eq(f.presentation))
                    .exec(&blocker)
                    .await?;
                blocker.commit().await?;
                TestResult::Ok(())
            };
            let lock =
                async { TestResult::Ok(lock_version_scope_advisory(&editor, f.first).await?) };
            let (scope, ()) = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::try_join!(lock, rename)
            })
            .await??;
            assert_eq!(scope, (f.presentation, f.library, "Movie".into(), false));

            let probe = db.begin().await?;
            let group = |name: &str| format!("source-group:{}:Movie:{name}", f.library);
            assert!(try_advisory_lock(&probe, group(&format!("group-{}", f.library))).await?);
            if let Some(name) = next {
                assert!(!try_advisory_lock(&probe, group(name)).await?);
            }
            assert!(!try_advisory_lock(&probe, format!("presentation:{}", f.presentation)).await?);
            probe.rollback().await?;
            editor.rollback().await?;
            libraries::Entity::delete_by_id(f.library).exec(&db).await?;
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 18"]
    async fn advisory_and_mixed_locks_serialize_opposite_orders() -> TestResult {
        let (db, f) = seed_family().await?;
        let tx = db.begin().await?;
        assert_eq!(
            lock_version_scope_advisory(&tx, f.first).await?,
            (f.presentation, f.library, "Movie".into(), false)
        );
        let pairs = [
            ("tmdb".into(), "123".into()),
            ("imdb".into(), "tt1".into()),
            ("tmdb".into(), "123".into()),
        ];
        lock_provider_identities(&tx, f.library, "Movie", &pairs).await?;
        let probe = db.begin().await?;
        for key in [
            format!("source-group:{}:Movie:group-{}", f.library, f.library),
            format!("presentation:{}", f.presentation),
            format!("{}:Movie:imdb:tt1", f.library),
            format!("{}:Movie:tmdb:123", f.library),
        ] {
            assert!(!try_advisory_lock(&probe, key).await?);
        }
        let all = [f.first, f.second, f.parent];
        let rows =
            lock_versions_ordered_mixed(&tx, &[f.second], &[f.parent, f.second, f.first]).await?;
        assert_eq!(rows.iter().map(|r| r.0).collect::<Vec<_>>(), all);
        assert_eq!(rows[1].1, f.presentation);
        // KEY SHARE would pass a NO KEY UPDATE lock. NO KEY UPDATE would
        // pass a KEY SHARE lock. Probe both boundaries of the required modes.
        let available = async |mode| {
            media_versions::Entity::find()
                .select_only()
                .column(VerCol::Id)
                .filter(col_eq_any(VerCol::Id, all.to_vec()))
                .order_by_asc(VerCol::Id)
                .lock_with_behavior(mode, LockBehavior::SkipLocked)
                .into_tuple::<i64>()
                .all(&probe)
                .await
        };
        assert_eq!(available(LockType::KeyShare).await?, [f.first, f.parent]);
        assert_eq!(available(LockType::Share).await?, [f.first, f.parent]);
        assert!(available(LockType::NoKeyUpdate).await?.is_empty());
        probe.rollback().await?;
        tx.rollback().await?;

        let barrier = tokio::sync::Barrier::new(2);
        let contend = async |updates: &[i64], shares: &[i64]| -> TestResult {
            let tx = db.begin().await?;
            barrier.wait().await;
            let rows = lock_versions_ordered_mixed(&tx, updates, shares).await?;
            assert_eq!(rows.iter().map(|r| r.0).collect::<Vec<_>>(), all);
            tx.commit().await?;
            Ok(())
        };
        let outside = [f.first, f.parent];
        let middle = [f.second];
        let reversed = [f.parent, f.second, f.first];
        let shared = [f.second, f.parent];
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::try_join!(contend(&outside, &shared), contend(&middle, &reversed))
        })
        .await??;
        libraries::Entity::delete_by_id(f.library).exec(&db).await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 18"]
    async fn family_locks_cover_siblings_parents_and_membership() -> TestResult {
        let (db, f) = seed_family().await?;
        let tx = db.begin().await?;
        let versions = lock_version_families(&tx, &[f.second], &[f.parent]).await?;
        let ids: Vec<_> = versions.iter().map(|v| v.id).collect();
        assert_eq!(ids, [f.first, f.second, f.parent]);
        assert_eq!(versions[1].run_time_ticks, Some(42));
        assert_eq!(versions[1].path, Some(format!("/{}/b.mkv", f.library)));
        let p = versions[2].presentation_id;
        let e = versions[2].entity_id;
        assert_eq!(
            lock_presentations_ordered(&tx, &[p, f.presentation, p]).await?,
            [f.presentation, p]
        );
        assert_eq!(
            lock_entities_ordered(&tx, &[e, f.entity, e]).await?,
            [f.entity, e]
        );
        assert!(!version_membership_locked(&tx, &[f.entity], &[f.second]).await?);
        assert!(version_membership_locked(&tx, &[f.entity, e], &ids).await?);
        tx.rollback().await?;

        // Grow the family after the version SELECT takes its snapshot. The
        // change must retry the full lock sequence to include this sibling.
        let blocker = db.begin().await?;
        lock_versions_ordered_mixed(&blocker, &[f.first], &[]).await?;
        let grow_family = async {
            wait_for_peer(&blocker).await?;
            media_versions::ActiveModel {
                library_id: Set(f.library),
                entity_id: Set(f.entity),
                presentation_id: Set(f.presentation),
                source_group: Set(Some(format!(" group-{} ", f.library))),
                path: Set(Some(format!("/{}/new.mkv", f.library))),
                ..Default::default()
            }
            .insert(&blocker)
            .await?;
            blocker.commit().await?;
            TestResult::Ok(())
        };
        let requested = [f.second];
        let change = async { TestResult::Ok(begin_version_change(&db, &requested).await?) };
        let (tx, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::try_join!(change, grow_family)
        })
        .await??;
        let probe = db.begin().await?;
        let unlocked = media_versions::Entity::find()
            .select_only()
            .column(VerCol::Id)
            .filter(VerCol::LibraryId.eq(f.library))
            .lock_with_behavior(LockType::KeyShare, LockBehavior::SkipLocked)
            .into_tuple::<i64>()
            .all(&probe)
            .await?;
        assert_eq!(unlocked, [f.parent]);
        assert!(
            media_presentations::Entity::find_by_id(f.presentation)
                .lock_with_behavior(LockType::KeyShare, LockBehavior::SkipLocked)
                .one(&probe)
                .await?
                .is_none()
        );
        assert!(
            media_entities::Entity::find_by_id(f.entity)
                .lock_with_behavior(LockType::KeyShare, LockBehavior::SkipLocked)
                .one(&probe)
                .await?
                .is_none()
        );
        probe.rollback().await?;
        tx.rollback().await?;
        libraries::Entity::delete_by_id(f.library).exec(&db).await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 18"]
    async fn split_and_move_promote_primaries_and_reclaim_only_unused_entities() -> TestResult {
        let (db, f) = seed_family().await?;
        let tx = begin_version_change(&db, &[f.second]).await?;
        let provisional = create_provisional_entity(&tx, f.entity).await?;
        let shell = media_entities::Entity::find_by_id(provisional)
            .one(&tx)
            .await?
            .ok_or("no shell")?;
        assert_eq!((shell.library_id, shell.index_number), (f.library, Some(7)));
        assert_eq!(shell.name, "Example");
        assert_eq!(shell.provider_ids, json!({}));
        assert!(shell.tmdb_collection_id.is_none());
        delete_entity_if_unused(&tx, provisional).await?;
        assert!(
            media_entities::Entity::find_by_id(provisional)
                .one(&tx)
                .await?
                .is_none()
        );

        let (pid, eid) =
            split_version_into_singleton_presentation(&tx, f.second, f.presentation, f.entity)
                .await?;
        assert_ne!(pid, f.presentation);
        assert_ne!(eid, f.entity);
        assert_eq!(required_entity_id_for_version_tx(&tx, f.second).await?, eid);
        let version = media_versions::Entity::find_by_id(f.second)
            .one(&tx)
            .await?
            .ok_or("no split version")?;
        assert_eq!((version.presentation_id, version.source_group), (pid, None));
        let group = media_presentations::Entity::find_by_id(pid)
            .one(&tx)
            .await?
            .ok_or("no split group")?;
        assert_eq!((group.entity_id, group.source_group), (eid, None));
        let primary = async |id: i64| {
            media_entities::Entity::find_by_id(id)
                .select_only()
                .column(EntCol::PrimaryVersionId)
                .into_tuple::<i64>()
                .one(&tx)
                .await
        };
        assert_eq!(primary(f.entity).await?, Some(f.first));
        assert_eq!(primary(eid).await?, Some(f.second));
        images::ActiveModel {
            owner_id: Set(eid),
            image_type: Set("Primary".into()),
            path: Set("split.jpg".into()),
            tag: Set("split".into()),
            ..Default::default()
        }
        .insert(&tx)
        .await?;
        let image = async || {
            images::Entity::find()
                .filter(images::Column::OwnerId.eq(eid))
                .filter(images::Column::OwnerType.eq("Entity"))
                .one(&tx)
                .await
        };
        delete_entity_if_unused(&tx, eid).await?;
        assert!(image().await?.is_some());
        assert_eq!(move_presentation_to_entity(&tx, pid, eid, eid).await?, None);
        assert_eq!(
            move_presentation_to_entity(&tx, pid, eid, f.entity).await?,
            Some(format!("entity:{eid}"))
        );
        assert!(image().await?.is_none());
        assert!(
            media_entities::Entity::find_by_id(eid)
                .one(&tx)
                .await?
                .is_none()
        );
        assert_eq!(primary(f.entity).await?, Some(f.second));
        assert_eq!(
            required_entity_id_for_version_tx(&tx, f.second).await?,
            f.entity
        );
        tx.commit().await?;
        libraries::Entity::delete_by_id(f.library).exec(&db).await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 18"]
    async fn clear_bindings_and_migrate_both_version_references() -> TestResult {
        let (db, f) = seed_family().await?;
        let tx = begin_version_change(&db, &[f.first]).await?;
        media_entity_provider_ids::ActiveModel {
            entity_id: Set(f.entity),
            library_id: Set(f.library),
            media_type: Set("Movie".into()),
            provider: Set("tmdb".into()),
            external_id: Set("123".into()),
        }
        .insert(&tx)
        .await?;
        clear_entity_provider_identity_tx(&tx, f.entity).await?;
        assert!(
            media_entity_provider_ids::Entity::find()
                .filter(media_entity_provider_ids::Column::EntityId.eq(f.entity))
                .one(&tx)
                .await?
                .is_none()
        );
        let entity = media_entities::Entity::find_by_id(f.entity)
            .one(&tx)
            .await?
            .ok_or("missing entity")?;
        assert_eq!(entity.provider_ids, json!({}));
        assert!(entity.tmdb_collection_id.is_none() && entity.tmdb_collection_name.is_none());

        let session = sessions::ActiveModel {
            id: Set(format!("session-{}", f.library)),
            device_id: Set("test".into()),
            now_playing_item_id: Set(Some(f.first)),
            ..Default::default()
        }
        .insert(&tx)
        .await?;
        let activity = activity_log::ActiveModel {
            name: Set("Example".into()),
            r#type: Set("Test".into()),
            item_id: Set(Some(f.second)),
            ..Default::default()
        }
        .insert(&tx)
        .await?;
        migrate_version_references(&tx, &[], &[]).await?;
        migrate_version_references(&tx, &[f.first, f.second], &[f.second, f.first]).await?;
        assert_eq!(
            sessions::Entity::find_by_id(session.id)
                .one(&tx)
                .await?
                .ok_or("no session")?
                .now_playing_item_id,
            Some(f.second)
        );
        assert_eq!(
            activity_log::Entity::find_by_id(activity.id)
                .one(&tx)
                .await?
                .ok_or("no activity")?
                .item_id,
            Some(f.first)
        );
        tx.rollback().await?;
        libraries::Entity::delete_by_id(f.library).exec(&db).await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 18"]
    async fn missing_rows_and_stale_presentation_writes_keep_the_original_errors() -> TestResult {
        let (db, f) = seed_family().await?;
        let tx = db.begin().await?;
        assert!(
            lock_version_scope_advisory(&tx, -1)
                .await
                .is_err_and(|e| e.is_db_not_found())
        );
        assert!(
            required_entity_id_for_version_tx(&tx, -1)
                .await
                .is_err_and(|e| e.is_db_not_found())
        );
        assert!(
            create_provisional_entity(&tx, -1)
                .await
                .is_err_and(|e| e.is_db_not_found())
        );
        assert!(
            matches!(move_presentation_to_entity(&tx, -1, f.entity, -1).await,
            Err(AppError::InternalError(s)) if s == "Presentation changed while updating canonical metadata")
        );
        assert!(
            matches!(split_version_into_singleton_presentation(&tx, -1, f.presentation, f.entity).await,
            Err(AppError::InternalError(s)) if s == "Media version changed while splitting a source package")
        );
        tx.rollback().await?;
        libraries::Entity::delete_by_id(f.library).exec(&db).await?;
        Ok(())
    }
}
