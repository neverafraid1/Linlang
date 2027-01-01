//! Reserve a missing source group or provider identity before taking row locks.
//! Existing presentations are protected by the membership write itself.
//! Writers that touch version families pin the library FOR KEY SHARE before locking versions.
//! Lock entities, presentations and versions in that order, by ascending ID.
//! User and curation state follows the catalog locks.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::{DbError, DbResult};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend, DbErr,
    DerivePartialModel, EntityTrait, ExprTrait, FromQueryResult, QueryFilter, QueryOrder,
    QuerySelect, Statement, TransactionTrait,
    sea_query::{Expr, InsertStatement, LockType, Query},
};

use super::cleanup::delete_entity_if_unused;
pub(super) use crate::repo::locks::pin_library_key_share;
use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids,
        media_presentations::{Column as PresCol, Entity as Presentations},
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    orm::{col_eq_any, col_in_scope, fetch_optional_row, orm_err},
    repo::{
        lock_text_advisory_orm, locks::pin_libraries_ordered,
        scrape_tracking::normalize_validated_trusted_provider_id_for_type,
    },
};

pub(super) fn source_group_key(library_id: i64, item_type: &str, source_group: &str) -> String {
    format!("source-group:{library_id}:{item_type}:{source_group}")
}

pub(super) async fn lock_source_group(
    tx: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    source_group: &str,
) -> DbResult<()> {
    let key = source_group_key(library_id, item_type, source_group);
    lock_text_advisory_orm(tx, &key).await
}

fn provider_lock_identity(item_type: &str, provider: &str, external_id: &str) -> (String, String) {
    let provider = provider.trim().to_ascii_lowercase();
    // Legacy imports and untrusted providers can have opaque binding IDs.
    // Keep those exact keys while sharing the archive's trusted-ID rules.
    let id = normalize_validated_trusted_provider_id_for_type(item_type, &provider, external_id)
        .unwrap_or_else(|| external_id.to_owned());
    (provider, id)
}

fn ordered_identities(
    item_type: &str,
    identities: &[(String, String)],
) -> BTreeSet<(String, String)> {
    // Canonicalize before ordering so padded aliases cannot invert lock order.
    identities
        .iter()
        .map(|(provider, id)| provider_lock_identity(item_type, provider, id))
        .collect()
}

pub(super) async fn lock_provider_identities(
    tx: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    identities: &[(String, String)],
) -> DbResult<()> {
    let keys = ordered_identities(item_type, identities)
        .into_iter()
        .map(|(provider, external_id)| format!("{library_id}:{item_type}:{provider}:{external_id}"))
        .collect();
    crate::repo::lock_ordered_texts(tx, keys).await
}

#[derive(FromQueryResult)]
struct ScopeQueryRow {
    presentation_id: i64,
    library_id: i64,
    item_type: String,
    is_synthetic: bool,
}

/// Optimistic scope. Membership writers validate it after locking the affected rows.
pub(super) async fn version_scope(
    tx: &DatabaseTransaction,
    version_id: i64,
) -> DbResult<(i64, i64, String, bool)> {
    let query = Query::select()
        .column((MediaVersions, VerCol::PresentationId))
        .column((MediaVersions, VerCol::LibraryId))
        .expr_as(Expr::col((MediaEntities, EntCol::Type)), "item_type")
        .column((MediaVersions, VerCol::IsSynthetic))
        .from(MediaVersions)
        .inner_join(
            MediaEntities,
            Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)),
        )
        .and_where(VerCol::Id.eq(version_id))
        .take();

    let scope = fetch_optional_row::<ScopeQueryRow>(tx, &query)
        .await?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("version scope".into())))?;
    Ok((
        scope.presentation_id,
        scope.library_id,
        scope.item_type,
        scope.is_synthetic,
    ))
}

pub(super) async fn entity_version_ids(
    tx: &DatabaseTransaction,
    entity_id: i64,
) -> DbResult<Vec<i64>> {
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
#[cfg(test)]
async fn lock_versions_ordered_mixed(
    tx: &DatabaseTransaction,
    update_ids: &[i64],
    share_only_ids: &[i64],
) -> DbResult<Vec<(i64, i64)>> {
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
) -> DbResult<Vec<i64>> {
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
) -> DbResult<Vec<i64>> {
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

/// Pin all affected libraries before locking any version. Replacement may
/// involve a second library, which must participate in the same ordered pass.
pub(super) async fn pin_version_libraries(
    tx: &DatabaseTransaction,
    ids: &[i64],
    destination: Option<i64>,
) -> DbResult<()> {
    let mut libraries = MediaVersions::find()
        .select_only()
        .column(VerCol::LibraryId)
        .distinct()
        .filter(col_in_scope(VerCol::Id, ids.iter().copied()))
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    libraries.extend(destination);
    let pinned = pin_libraries_ordered(tx, &libraries).await?;
    if let Some(id) = destination
        && !pinned.contains(&id)
    {
        return Err(DbError::NotFound(format!("Library {id} not found")));
    }
    Ok(())
}

#[derive(DerivePartialModel)]
#[sea_orm(entity = "MediaVersions")]
pub(in crate::repo) struct LockedVersion {
    pub is_synthetic: bool,
    pub library_id: i64,
    pub id: i64,
    pub presentation_id: i64,
    pub entity_id: i64,
    pub run_time_ticks: Option<i64>,
    pub path: Option<String>,
}

/// Lock the closure of a catalog edit before publishing any change. The
/// caller pins the libraries first. The optimistic ID lookup takes no locks.
/// An item lock prevents siblings from joining or leaving while we collect
/// presentations and versions. Parent-only readers may coexist.
pub(super) async fn lock_catalog(
    tx: &DatabaseTransaction,
    versions: &[i64],
    parent_versions: &[i64],
    extra_entities: &[i64],
    extra_groups: &[i64],
) -> DbResult<Vec<LockedVersion>> {
    if versions.is_empty() && parent_versions.is_empty() {
        lock_entities_ordered(tx, extra_entities).await?;
        lock_presentations_ordered(tx, extra_groups).await?;
        return Ok(Vec::new());
    }
    let update = lock_item_rows(
        tx,
        versions,
        parent_versions,
        extra_entities,
        LockType::Update,
    )
    .await?;
    lock_members(tx, update, parent_versions, extra_groups).await
}

/// Editing an item or a file's runtime does not change its membership.
/// Stabilize the version → item mapping without blocking unrelated files or FK checks.
pub(in crate::repo) async fn lock_item_for_edit(
    tx: &DatabaseTransaction,
    id: i64,
) -> DbResult<i64> {
    pin_version_libraries(tx, &[id], None).await?;
    lock_item_rows(tx, &[id], &[], &[], LockType::NoKeyUpdate)
        .await?
        .first()
        .copied()
        .ok_or_else(|| DbError::NotFound(format!("Item {id} not found")))
}

/// Resolve owners optimistically. Roll back only the locks of a stale plan
/// if a competing writer moved a file before its original item was locked.
pub(super) async fn lock_item_rows(
    tx: &DatabaseTransaction,
    versions: &[i64],
    parent_versions: &[i64],
    extra_entities: &[i64],
    mode: LockType,
) -> DbResult<Vec<i64>> {
    let requested: BTreeSet<_> = versions.iter().copied().collect();
    let all: Vec<_> = versions.iter().chain(parent_versions).copied().collect();
    let owners = || {
        MediaVersions::find()
            .select_only()
            .columns([VerCol::Id, VerCol::EntityId])
            .filter(col_in_scope(VerCol::Id, all.iter().copied()))
            .order_by_asc(VerCol::Id)
            .into_tuple::<(i64, i64)>()
    };
    for _ in 0..4 {
        let snapshot = owners().all(tx).await.map_err(orm_err)?;
        let mut update = Vec::new();
        let mut share = Vec::new();
        for &(v, e) in &snapshot {
            if requested.contains(&v) {
                update.push(e);
            } else {
                share.push(e);
            }
        }
        let sp = tx.begin().await.map_err(orm_err)?;
        let mut affected = update.clone();
        affected.extend_from_slice(extra_entities);
        let plan = mixed_lock_plan(&affected, &share);
        for run in plan.chunk_by(|a, b| a.1 == b.1) {
            let ids = run.iter().map(|&(id, _)| id).collect::<Vec<_>>();
            MediaEntities::find()
                .select_only()
                .column(EntCol::Id)
                .filter(col_eq_any(EntCol::Id, ids))
                .order_by_asc(EntCol::Id)
                .lock(if run[0].1 == LockType::Update {
                    mode
                } else {
                    LockType::Share
                })
                .into_tuple::<i64>()
                .all(&sp)
                .await
                .map_err(orm_err)?;
        }
        if owners().all(&sp).await.map_err(orm_err)? != snapshot {
            sp.rollback().await.map_err(orm_err)?;
            continue;
        }
        sp.commit().await.map_err(orm_err)?;
        return Ok(update);
    }
    Err(DbError::Conflict(
        "Version ownership changed while locking the catalog".into(),
    ))
}

/// Readers of mutable membership use the same ordered pass as writers.
/// They need only the requested items and versions, never their siblings.
pub(in crate::repo) async fn lock_version_owners(
    tx: &DatabaseTransaction,
    ids: &[i64],
) -> DbResult<Vec<LockedVersion>> {
    lock_catalog(tx, &[], ids, &[], &[]).await
}

async fn lock_members(
    tx: &DatabaseTransaction,
    update: Vec<i64>,
    parents: &[i64],
    extra_groups: &[i64],
) -> DbResult<Vec<LockedVersion>> {
    let mut groups = extra_groups.to_vec();
    let mut members = Vec::new();
    if !update.is_empty() {
        let rows = MediaVersions::find()
            .select_only()
            .columns([VerCol::Id, VerCol::PresentationId])
            .filter(col_in_scope(VerCol::EntityId, update))
            .into_tuple::<(i64, i64)>()
            .all(tx)
            .await
            .map_err(orm_err)?;
        for (v, g) in rows {
            members.push(v);
            groups.push(g);
        }
    }
    lock_presentations_ordered(tx, &groups).await?;
    let plan = mixed_lock_plan(&members, parents);
    let mut locked = Vec::with_capacity(plan.len());
    for run in plan.chunk_by(|a, b| a.1 == b.1) {
        let rows = MediaVersions::find()
            .filter(col_in_scope(VerCol::Id, run.iter().map(|v| v.0)))
            .order_by_asc(VerCol::Id)
            .lock(run[0].1)
            .into_partial_model::<LockedVersion>()
            .all(tx)
            .await
            .map_err(orm_err)?;
        locked.extend(rows);
    }
    Ok(locked)
}

pub(super) async fn lock_version_families(
    tx: &DatabaseTransaction,
    ids: &[i64],
    parents: &[i64],
) -> DbResult<Vec<LockedVersion>> {
    lock_catalog(tx, ids, parents, &[], &[]).await
}

pub(super) async fn begin_version_change(
    db: &DatabaseConnection,
    ids: &[i64],
) -> DbResult<(DatabaseTransaction, Vec<LockedVersion>)> {
    let tx = db.begin().await.map_err(orm_err)?;
    pin_version_libraries(&tx, ids, None).await?;
    let versions = lock_version_families(&tx, ids, &[]).await?;
    Ok((tx, versions))
}

async fn inserted_id(tx: &DatabaseTransaction, insert: &InsertStatement) -> DbResult<i64> {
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
) -> DbResult<i64> {
    create_provisional_entity_with_hints(tx, source_entity_id, false).await
}

pub(super) async fn create_provisional_entity_with_hints(
    tx: &DatabaseTransaction,
    source_entity_id: i64,
    keep_search_hints: bool,
) -> DbResult<i64> {
    let mut local = vec![
        EntCol::Name,
        EntCol::SortName,
        EntCol::Type,
        EntCol::BrowseParentId,
        EntCol::TvParentId,
        EntCol::TvParentType,
        EntCol::IndexNumber,
        EntCol::IndexNumberEnd,
        EntCol::ObservedSeasonNumber,
        EntCol::IsFolder,
        EntCol::LibraryId,
        // The same file remains subject to parental and tag restrictions.
        EntCol::OfficialRating,
        EntCol::Tags,
    ];
    // A title reset keeps the parsed search hints of this presentation.
    // Other splits start from a local shell with no inherited aliases.
    let extra = if keep_search_hints {
        local.extend([EntCol::ExtraData, EntCol::ProductionYear]);
        Expr::col(EntCol::ExtraData)
    } else {
        Expr::val(serde_json::json!({}))
    };
    let (kind, name, sort_name, hints) = MediaEntities::find_by_id(source_entity_id)
        .select_only()
        .columns([EntCol::Type, EntCol::Name, EntCol::SortName])
        .column_as(extra, "hints")
        .into_tuple::<(String, String, Option<String>, serde_json::Value)>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("missing insert source".into())))?;
    let (search, pinyin) = crate::repo::search_index::entity_search_and_sort_keys(
        &name,
        None,
        sort_name.as_deref(),
        &hints,
    );
    let content = crate::repo::user_data_key::allocate(tx, &kind).await?;
    let source = Query::select()
        .columns(local.iter().copied())
        .expr(Expr::val(search))
        .expr(Expr::val(pinyin))
        .expr(Expr::val(content))
        .expr(Expr::current_timestamp())
        .expr(Expr::current_timestamp())
        .from(MediaEntities)
        .and_where(EntCol::Id.eq(source_entity_id))
        .take();
    let mut insert = Query::insert();
    insert
        .into_table(MediaEntities)
        .columns(local.into_iter().chain([
            EntCol::SearchText,
            EntCol::PinyinSortName,
            EntCol::ContentId,
            EntCol::DateCreated,
            EntCol::DateModified,
        ]))
        .select_from(source)
        .map_err(|err| DbError::InternalError(err.to_string()))?
        .returning_col(EntCol::Id);
    inserted_id(tx, &insert).await
}

pub(super) async fn move_presentation_to_entity(
    tx: &DatabaseTransaction,
    presentation_id: i64,
    current_entity_id: i64,
    target_entity_id: i64,
) -> DbResult<Option<i64>> {
    if current_entity_id == target_entity_id {
        return Ok(None);
    }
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
        return Err(DbError::InternalError(
            "Presentation changed while updating canonical metadata".into(),
        ));
    }
    delete_entity_if_unused(tx, current_entity_id).await
}

pub(super) async fn mark_manual(tx: &DatabaseTransaction, groups: Vec<i64>) -> DbResult<()> {
    let protect = Query::update()
        .table(Presentations)
        .value(PresCol::GroupingMode, "manual")
        .value(PresCol::DateModified, Expr::current_timestamp())
        .and_where(PresCol::GroupingMode.ne("manual"))
        .and_where(col_in_scope(PresCol::Id, groups))
        .take();
    tx.execute(&protect).await.map_err(orm_err)?;
    Ok(())
}

pub(super) async fn split_version_into_singleton_presentation(
    tx: &DatabaseTransaction,
    version_id: i64,
    source_presentation_id: i64,
    source_entity_id: i64,
) -> DbResult<(i64, i64)> {
    let entity_id = create_provisional_entity(tx, source_entity_id).await?;
    mark_manual(tx, vec![source_presentation_id]).await?;
    let source = Query::select()
        .expr(Expr::val(entity_id))
        .column(PresCol::LibraryId)
        .column(PresCol::SourceGroup)
        .expr(Expr::val("manual"))
        .from(Presentations)
        .and_where(PresCol::Id.eq(source_presentation_id))
        .take();
    let mut insert = Query::insert();
    insert
        .into_table(Presentations)
        .columns([
            PresCol::EntityId,
            PresCol::LibraryId,
            PresCol::SourceGroup,
            PresCol::GroupingMode,
        ])
        .select_from(source)
        .map_err(|err| DbError::InternalError(err.to_string()))?
        .returning_col(PresCol::Id);
    let presentation_id = inserted_id(tx, &insert).await?;
    let update = Query::update()
        .table(MediaVersions)
        .value(VerCol::EntityId, entity_id)
        .value(VerCol::PresentationId, presentation_id)
        .value(VerCol::DateModified, Expr::current_timestamp())
        .and_where(VerCol::Id.eq(version_id))
        .and_where(VerCol::PresentationId.eq(source_presentation_id))
        .and_where(VerCol::EntityId.eq(source_entity_id))
        .take();
    if tx.execute(&update).await.map_err(orm_err)?.rows_affected() != 1 {
        return Err(DbError::InternalError(
            "Media version changed while splitting a source package".into(),
        ));
    }
    Ok((presentation_id, entity_id))
}

pub(super) async fn required_entity_id_for_version_tx(
    tx: &DatabaseTransaction,
    version_id: i64,
) -> DbResult<i64> {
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
) -> DbResult<()> {
    media_entity_provider_ids::Entity::delete_many()
        .filter(media_entity_provider_ids::Column::EntityId.eq(entity_id))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    let update = Query::update()
        .table(MediaEntities)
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
) -> DbResult<()> {
    if old_ids.is_empty() {
        return Ok(());
    }
    // arch-guard: allow-raw-sql(PG19 paired UNNEST maps session playback references in one UPDATE FROM)
    let sessions = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "UPDATE sessions t SET now_playing_item_id = m.new_id
         FROM UNNEST($1::bigint[], $2::bigint[]) AS m(old_id, new_id)
         WHERE t.now_playing_item_id = m.old_id",
        [old_ids.to_vec().into(), new_ids.to_vec().into()],
    );
    tx.execute_raw(sessions).await.map_err(orm_err)?;
    // arch-guard: allow-raw-sql(PG19 paired UNNEST maps activity log references in one UPDATE FROM)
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
    use std::time::{Duration, Instant};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    #[test]
    fn provider_lock_keys_share_trusted_aliases_and_preserve_opaque_ids() {
        let canonical_provider_lock_key =
            |provider, id| provider_lock_identity("Movie", provider, id);
        assert_eq!(
            canonical_provider_lock_key("tmdb", "00123"),
            canonical_provider_lock_key("tmdb", "123")
        );
        assert_eq!(
            canonical_provider_lock_key("TvDB", " 00123 "),
            canonical_provider_lock_key("tvdb", "123")
        );
        assert_eq!(
            canonical_provider_lock_key("IMDb", "TT007"),
            ("imdb".into(), "tt007".into())
        );
        assert_eq!(
            canonical_provider_lock_key("Other", "AbC00123"),
            ("other".into(), "AbC00123".into())
        );
        assert_eq!(
            provider_lock_identity("Episode", "tmdb", "00123:00:01"),
            ("tmdb".into(), "123:0:1".into())
        );
    }

    #[test]
    fn provider_locks_are_unique_and_lexicographic_by_pair() {
        let pairs = [
            ("tmdb".to_owned(), "002".to_owned()),
            ("imdb".into(), "tt1".into()),
            ("tmdb".into(), "10".into()),
            ("imdb".into(), "TT1".into()),
            ("tmdb".into(), "2".into()),
        ];
        assert_eq!(
            ordered_identities("Movie", &pairs)
                .into_iter()
                .collect::<Vec<_>>(),
            [pairs[1].clone(), pairs[2].clone(), pairs[4].clone()]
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
        let pool = crate::pool::migrated_test_pool(5).await?;
        let db = orm_db(&pool);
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
                content_id: Set(crate::repo::user_data_key::allocate(&tx, "Movie").await?),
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
        // arch-guard: allow-raw-sql(PG19 nonblocking transaction advisory lock probe on the exact hashed key)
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
        // arch-guard: allow-raw-sql(PG19 pg_blocking_pids synchronizes the test with the waiting transaction)
        let waiting = Statement::from_string(
            DbBackend::Postgres,
            "SELECT EXISTS (SELECT FROM pg_locks
                 WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
        );
        let started = Instant::now();
        while !blocker
            .query_one_raw(waiting.clone())
            .await?
            .ok_or("missing lock observation")?
            .try_get_by_index::<bool>(0)?
        {
            if started.elapsed() > Duration::from_secs(10) {
                return Err("peer never waited for the row lock".into());
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn item_edit_rechecks_the_owner_without_locking_files_or_groups() -> TestResult {
        let (db, f) = seed_family().await?;
        let blocker = db.begin().await?;
        lock_entities_ordered(&blocker, &[f.entity]).await?;
        let editor = db.begin().await?;
        let redirect = async {
            wait_for_peer(&blocker).await?;
            let target = create_provisional_entity(&blocker, f.entity).await?;
            move_presentation_to_entity(&blocker, f.presentation, f.entity, target).await?;
            blocker.commit().await?;
            TestResult::Ok(target)
        };
        let edit = async { TestResult::Ok(lock_item_for_edit(&editor, f.first).await?) };
        let (locked, target) = tokio::try_join!(edit, redirect)?;
        assert_eq!(locked, target);
        let probe = db.begin().await?;
        assert!(
            MediaEntities::find_by_id(target)
                .lock_with_behavior(LockType::NoKeyUpdate, LockBehavior::SkipLocked)
                .one(&probe)
                .await?
                .is_none()
        );
        assert!(
            MediaEntities::find_by_id(target)
                .lock_with_behavior(LockType::KeyShare, LockBehavior::Nowait)
                .one(&probe)
                .await?
                .is_some()
        );
        Presentations::find_by_id(f.presentation)
            .lock_with_behavior(LockType::Update, LockBehavior::Nowait)
            .one(&probe)
            .await?
            .ok_or("missing presentation")?;
        let available = MediaVersions::find()
            .filter(VerCol::EntityId.eq(target))
            .lock_with_behavior(LockType::Update, LockBehavior::Nowait)
            .all(&probe)
            .await?;
        assert_eq!(available.len(), 2);
        probe.rollback().await?;
        editor.rollback().await?;
        libraries::Entity::delete_by_id(f.library).exec(&db).await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn advisory_and_mixed_locks_serialize_opposite_orders() -> TestResult {
        let (db, f) = seed_family().await?;
        let tx = db.begin().await?;
        assert_eq!(
            version_scope(&tx, f.first).await?,
            (f.presentation, f.library, "Movie".into(), false)
        );
        lock_source_group(&tx, f.library, "Movie", &format!("group-{}", f.library)).await?;
        let pairs = [
            ("tmdb".into(), "00123".into()),
            ("imdb".into(), "TT1".into()),
            ("tvdb".into(), "00456".into()),
        ];
        lock_provider_identities(&tx, f.library, "Movie", &pairs).await?;
        let probe = db.begin().await?;
        for key in [
            format!("source-group:{}:Movie:group-{}", f.library, f.library),
            format!("{}:Movie:imdb:tt1", f.library),
            format!("{}:Movie:tmdb:123", f.library),
            format!("{}:Movie:tvdb:456", f.library),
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
        tokio::try_join!(contend(&outside, &shared), contend(&middle, &reversed))?;
        libraries::Entity::delete_by_id(f.library).exec(&db).await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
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
        assert_eq!(
            sorted_ids(&entity_version_ids(&tx, f.entity).await?),
            [f.first, f.second]
        );
        tx.rollback().await?;

        // Insert a sibling while a competing editor waits for the item lock.
        // Its subsequent group and version scan must include the new sibling.
        let blocker = db.begin().await?;
        lock_entities_ordered(&blocker, &[f.entity]).await?;
        let grow_family = async {
            wait_for_peer(&blocker).await?;
            media_versions::ActiveModel {
                library_id: Set(f.library),
                entity_id: Set(f.entity),
                presentation_id: Set(f.presentation),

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
        let ((tx, _), ()) = tokio::try_join!(change, grow_family)?;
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
    #[ignore = "requires PostgreSQL"]
    async fn split_and_move_promote_primaries_and_reclaim_only_unused_entities() -> TestResult {
        let (db, f) = seed_family().await?;
        let (tx, _) = begin_version_change(&db, &[f.second]).await?;
        let provisional = create_provisional_entity(&tx, f.entity).await?;
        let shell = media_entities::Entity::find_by_id(provisional)
            .one(&tx)
            .await?
            .ok_or("no shell")?;
        assert_eq!((shell.library_id, shell.index_number), (f.library, Some(7)));
        assert_eq!(shell.name, "Example");
        assert!(
            media_entity_provider_ids::Entity::find()
                .filter(media_entity_provider_ids::Column::EntityId.eq(provisional))
                .one(&tx)
                .await?
                .is_none()
        );
        assert!(shell.tmdb_collection_id.is_none());
        assert!(delete_entity_if_unused(&tx, provisional).await?.is_some());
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
        assert_eq!(version.presentation_id, pid);
        let group = media_presentations::Entity::find_by_id(pid)
            .one(&tx)
            .await?
            .ok_or("no split group")?;
        assert_eq!(group.entity_id, eid);
        assert_eq!(group.source_group, Some(format!(" group-{} ", f.library)));
        assert_eq!(group.grouping_mode, "manual");
        let original = Presentations::find_by_id(f.presentation)
            .one(&tx)
            .await?
            .ok_or("source group")?;
        assert_eq!(original.grouping_mode, "manual");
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
            entity_id: Set(Some(eid)),
            image_type: Set("Primary".into()),
            path: Set("split.jpg".into()),
            tag: Set("split".into()),
            ..Default::default()
        }
        .insert(&tx)
        .await?;
        let image = async || {
            images::Entity::find()
                .filter(images::Column::EntityId.eq(eid))
                .one(&tx)
                .await
        };
        assert!(delete_entity_if_unused(&tx, eid).await?.is_none());
        assert!(image().await?.is_some());
        assert_eq!(move_presentation_to_entity(&tx, pid, eid, eid).await?, None);
        let content_id = media_entities::Entity::find_by_id(eid)
            .one(&tx)
            .await?
            .ok_or("missing singleton")?
            .content_id;
        assert_eq!(
            move_presentation_to_entity(&tx, pid, eid, f.entity).await?,
            Some(content_id)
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
    #[ignore = "requires PostgreSQL"]
    async fn clear_bindings_and_migrate_both_version_references() -> TestResult {
        let (db, f) = seed_family().await?;
        let (tx, _) = begin_version_change(&db, &[f.first]).await?;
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
    #[ignore = "requires PostgreSQL"]
    async fn missing_rows_and_stale_presentation_writes_keep_the_original_errors() -> TestResult {
        let (db, f) = seed_family().await?;
        let tx = db.begin().await?;
        assert!(
            version_scope(&tx, -1)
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
            Err(DbError::InternalError(s)) if s == "Presentation changed while updating canonical metadata")
        );
        assert!(
            matches!(split_version_into_singleton_presentation(&tx, -1, f.presentation, f.entity).await,
            Err(DbError::InternalError(s)) if s == "Media version changed while splitting a source package")
        );
        tx.rollback().await?;
        libraries::Entity::delete_by_id(f.library).exec(&db).await?;
        Ok(())
    }
}
