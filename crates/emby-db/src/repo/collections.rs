//! Repository for collections and collection_items tables.

use super::NEXT_MODIFIED;
use std::collections::{HashMap, HashSet};

use crate::error::{DbError, DbResult};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, DbBackend, DbErr, EntityTrait,
    ExprTrait, FromQueryResult, JoinType, Order, QueryFilter, QueryOrder, QueryResult, QuerySelect,
    Select, SelectExt, Statement, TransactionTrait,
    sea_query::{
        Asterisk, CommonTableExpression, Expr, NullOrdering, OnConflict, Query, SelectStatement,
        WithClause, extension::postgres::PgFunc,
    },
};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    DbTransaction,
    entities::{
        collection_items::{Column as ItemCol, Entity as CollectionItems},
        collections::{self, Column as Col, Entity as Collections},
        external_list_sources::{Column as ExtSrcCol, Entity as ExternalListSources},
        external_lists::{Column as ExtListCol, Entity as ExternalLists},
        images::{Column as ImageCol, Entity as Images},
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        user_collection_data::{self, Column as UserCol, Entity as UserCollectionData},
    },
    models::{CollectionRow, ExternalListRow},
    orm::{col_eq_any, col_in_scope, fetch_rows, fetch_values, orm_db, orm_err},
    repo::{
        can_use_bigram_index, chinese_search_terms, escape_like_substring,
        images::delete_owner_image_paths_on,
        pagination::{PagedResult, SortKey, SortSpec},
        patterns_from_terms, policy_filter_sql,
        search_index::collection_search_and_sort_keys,
        user_data_key::{
            ResolvedMediaRef, resolve_media_refs_locked_orm, resolve_version_content_ids_locked_orm,
        },
        visibility::{VisibilityPolicy, normalize_policy_tags, seaorm_visibility_condition},
    },
};

const COLLECTION_COLUMNS: [Col; 9] = [
    Col::Id,
    Col::Name,
    Col::UserId,
    Col::CreatedAt,
    Col::Overview,
    Col::ProviderIds,
    Col::IsLocked,
    Col::DateModified,
    Col::PinyinSortName,
];

struct CollectionQueryRow(CollectionRow);

impl FromQueryResult for CollectionQueryRow {
    fn from_query_result(row: &QueryResult, prefix: &str) -> Result<Self, DbErr> {
        Ok(Self(CollectionRow {
            id: row.try_get(prefix, "id")?,
            name: row.try_get(prefix, "name")?,
            user_id: row.try_get(prefix, "user_id")?,
            created_at: row.try_get(prefix, "created_at")?,
            overview: row.try_get(prefix, "overview")?,
            provider_ids: row.try_get(prefix, "provider_ids")?,
            is_locked: row.try_get(prefix, "is_locked")?,
            date_modified: row.try_get(prefix, "date_modified")?,
            pinyin_sort_name: row.try_get(prefix, "pinyin_sort_name")?,
        }))
    }
}

fn collection_rows() -> Select<Collections> {
    Collections::find()
        .select_only()
        .columns(COLLECTION_COLUMNS)
}

pub async fn get_by_id(pool: &PgPool, id: i64) -> DbResult<Option<CollectionRow>> {
    collection_rows()
        .filter(Col::Id.eq(id))
        .into_model::<CollectionQueryRow>()
        .one(&orm_db(pool))
        .await
        .map(|row| row.map(|row| row.0))
        .map_err(orm_err)
}

/// A global collection has a NULL owner. A missing collection is a separate error.
pub async fn owner_id(pool: &PgPool, id: i64) -> DbResult<Option<Uuid>> {
    Collections::find_by_id(id)
        .select_only()
        .column(Col::UserId)
        .into_tuple::<Option<Uuid>>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?
        .ok_or_else(|| DbError::NotFound("Collection not found".into()))
}

pub async fn get_all(pool: &PgPool) -> DbResult<Vec<CollectionRow>> {
    list_filtered(pool, None, false).await
}

pub async fn exists(pool: &PgPool, id: i64) -> DbResult<bool> {
    Collections::find_by_id(id)
        .exists(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn exists_any(pool: &PgPool) -> DbResult<bool> {
    Collections::find()
        .exists(&orm_db(pool))
        .await
        .map_err(orm_err)
}

/// For collections backed by an external list with `source_scope = 'selected'`,
/// require `media_entities.library_id` to belong to `external_list_sources`.
/// Preserves `source_scope = 'all_visible'` (unrestricted) and an empty
/// `selected` source set (matches no library).
fn external_source_scope_guard() -> Expr {
    let selected_source = Query::select()
        .expr(Expr::cust("1"))
        .from(ExternalListSources)
        .and_where(
            Expr::col((ExternalListSources, ExtSrcCol::ListId))
                .equals((ExternalLists, ExtListCol::Id)),
        )
        .and_where(
            Expr::col((ExternalListSources, ExtSrcCol::LibraryId))
                .equals((MediaEntities, EntCol::LibraryId)),
        )
        .to_owned();
    let outside_selected_scope = Query::select()
        .expr(Expr::cust("1"))
        .from(ExternalLists)
        .and_where(
            Expr::col((ExternalLists, ExtListCol::TargetCollectionId))
                .equals((CollectionItems, ItemCol::CollectionId)),
        )
        .and_where(Expr::col((ExternalLists, ExtListCol::SourceScope)).eq("selected"))
        .and_where(Expr::exists(selected_source).not())
        .to_owned();
    Expr::exists(outside_selected_scope).not()
}

fn member_entity() -> SelectStatement {
    Query::select()
        .column(EntCol::PrimaryVersionId)
        .from(MediaEntities)
        .and_where(
            Expr::col((MediaEntities, EntCol::ContentId))
                .equals((CollectionItems, ItemCol::ContentId)),
        )
        .and_where(EntCol::PrimaryVersionId.is_not_null())
        .and_where(external_source_scope_guard())
        .to_owned()
}

/// Fast existence check for whether a user has at least one visible collection
/// (used to decide whether the top-level `"合集"` view should be shown).
pub async fn has_any_visible_collection(
    pool: &PgPool,
    viewer_user_id: Uuid,
    is_admin: bool,
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<bool> {
    if is_admin {
        return exists_any(pool).await;
    }
    if visible_library_ids.is_empty() {
        return Ok(false);
    }
    Collections::find()
        .inner_join(CollectionItems)
        .filter(
            Condition::any()
                .add(Col::UserId.is_null())
                .add(Col::UserId.eq(viewer_user_id)),
        )
        .filter(Expr::exists(
            member_entity()
                .cond_where(seaorm_visibility_condition("media_entities", policy))
                .and_where(col_in_scope(
                    EntCol::LibraryId,
                    visible_library_ids.iter().copied(),
                ))
                .to_owned(),
        ))
        .exists(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn list_filtered(
    pool: &PgPool,
    search_term: Option<&str>,
    enable_chinese_search: bool,
) -> DbResult<Vec<CollectionRow>> {
    let mut query = collection_rows();
    if let Some(term) = search_term.map(str::trim).filter(|term| !term.is_empty()) {
        query = query.filter(search_predicate(term, enable_chinese_search));
    }
    query
        .order_by_asc(Col::Name)
        .into_model::<CollectionQueryRow>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(|row| row.0).collect())
        .map_err(orm_err)
}

fn search_predicate(term: &str, chinese: bool) -> Condition {
    let terms = chinese_search_terms(term, chinese);
    // Collections suppress the raw branch if either spelling matches.
    let lower = term.to_lowercase();
    let include_raw = !terms.iter().flatten().any(|value| value == &lower);
    let raw = include_raw.then(|| term.to_owned());
    let patterns: Vec<_> = patterns_from_terms(terms, raw, escape_like_substring).collect();
    let use_bigram_index = can_use_bigram_index(&patterns);
    let mut matches = Condition::any();
    for search in patterns {
        let mut branch = Condition::all();
        if use_bigram_index {
            branch = branch.add(Expr::cust_with_values(
                "linlang_search_bigrams(collections.search_text) @> linlang_search_bigrams($1)",
                [search.term],
            ));
        }
        let predicate = if search.raw {
            r"collections.name ILIKE $1 ESCAPE E'\\'"
        } else {
            r"collections.search_text LIKE $1 ESCAPE E'\\'"
        };
        matches = matches.add(branch.add(Expr::cust_with_values(predicate, [search.pattern])));
    }
    Condition::all()
        .add(Expr::cust("collections.search_text <> ''"))
        .add(matches)
}

pub async fn favorite_ids(
    pool: &PgPool,
    user_id: Uuid,
    collection_ids: &[i64],
) -> DbResult<HashSet<i64>> {
    if collection_ids.is_empty() {
        return Ok(HashSet::new());
    }
    let ids = UserCollectionData::find()
        .select_only()
        .column(UserCol::CollectionId)
        .filter(UserCol::UserId.eq(user_id))
        .filter(col_eq_any(UserCol::CollectionId, collection_ids.to_vec()))
        .filter(Expr::cust("is_favorite = TRUE"))
        .into_tuple::<i64>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(ids.into_iter().collect())
}

pub async fn set_favorite(
    pool: &PgPool,
    user_id: Uuid,
    collection_id: i64,
    is_favorite: bool,
) -> DbResult<bool> {
    if is_favorite {
        return add_favorites(&orm_db(pool), user_id, &[collection_id]).await;
    }
    let removed = UserCollectionData::delete_many()
        .filter(UserCol::UserId.eq(user_id))
        .filter(UserCol::CollectionId.eq(collection_id))
        .filter(UserCol::IsFavorite.eq(true))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(removed.rows_affected > 0)
}

fn collection_user_join(user_id: Uuid) -> Condition {
    Condition::all()
        .add(Expr::col((UserCollectionData, UserCol::CollectionId)).equals((Collections, Col::Id)))
        .add(UserCol::UserId.eq(user_id))
}

/// Count matched source occurrences, but write each missing favorite only once.
/// The unique source key and the user/collection key make this join one-to-one.
pub async fn import_favorites(
    pool: &PgPool,
    user_id: Uuid,
    source_server_id: &str,
    source_ids: &[String],
) -> DbResult<usize> {
    if source_ids.is_empty() {
        return Ok(0);
    }
    let query = Query::select()
        .columns([Col::Id, Col::SourceItemId].map(|col| (Collections, col)))
        .column((UserCollectionData, UserCol::IsFavorite))
        .from(Collections)
        .left_join(UserCollectionData, collection_user_join(user_id))
        .and_where(Col::SourceServerId.eq(source_server_id))
        .and_where(col_in_scope(Col::SourceItemId, source_ids.iter().cloned()))
        .order_by((Collections, Col::Id), Order::Asc)
        .to_owned();
    let rows: Vec<(i64, String, Option<bool>)> = fetch_values(&orm_db(pool), &query).await?;
    let mut matched = HashSet::with_capacity(rows.len());
    let mut changes = Vec::new();
    for (id, source, favorite) in rows {
        matched.insert(source);
        if favorite != Some(true) {
            changes.push(id);
        }
    }
    if !changes.is_empty() {
        // A batch can update an old false row before inserting a new one.
        // Take the user FK lock first, in the same order as a cascading delete.
        let tx = orm_db(pool).begin().await.map_err(orm_err)?;
        if super::locks::pin_users_ordered(&tx, &[user_id])
            .await?
            .is_empty()
        {
            tx.rollback().await.map_err(orm_err)?;
            return Ok(0);
        }
        add_favorites(&tx, user_id, &changes).await?;
        tx.commit().await.map_err(orm_err)?;
    }
    Ok(source_ids.iter().filter(|id| matched.contains(*id)).count())
}

async fn add_favorites(db: &impl ConnectionTrait, user_id: Uuid, ids: &[i64]) -> DbResult<bool> {
    let rows = ids.iter().map(|&id| user_collection_data::ActiveModel {
        user_id: Set(user_id),
        collection_id: Set(id),
        is_favorite: Set(true),
    });
    let affected = UserCollectionData::insert_many(rows)
        .on_conflict(
            OnConflict::columns([UserCol::UserId, UserCol::CollectionId])
                .update_column(UserCol::IsFavorite)
                .action_and_where(Expr::col((UserCollectionData, UserCol::IsFavorite)).eq(false))
                .to_owned(),
        )
        .exec_without_returning(db)
        .await
        .map_err(orm_err)?;
    Ok(affected != 0)
}

/// Fetch only the requested collections.  Callers that merge BoxSets with an
/// explicit media-ID list preserve client order themselves, so the database
/// need not scan and return every collection first.
pub async fn get_by_ids(pool: &PgPool, ids: &[i64]) -> DbResult<Vec<CollectionRow>> {
    get_by_ids_on(&orm_db(pool), ids).await
}

pub async fn get_by_ids_tx(tx: &crate::DbTransaction, ids: &[i64]) -> DbResult<Vec<CollectionRow>> {
    get_by_ids_on(tx.conn(), ids).await
}

async fn get_by_ids_on(db: &impl ConnectionTrait, ids: &[i64]) -> DbResult<Vec<CollectionRow>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    collection_rows()
        .filter(col_eq_any(Col::Id, ids.to_vec()))
        .into_model::<CollectionQueryRow>()
        .all(db)
        .await
        .map(|rows| rows.into_iter().map(|row| row.0).collect())
        .map_err(orm_err)
}

fn new_collection(name: &str, user_id: Option<Uuid>, is_locked: bool) -> collections::ActiveModel {
    let (search_text, pinyin_sort_name) = collection_search_and_sort_keys(name);
    collections::ActiveModel {
        name: Set(name.to_owned()),
        user_id: Set(user_id),
        is_locked: Set(is_locked),
        search_text: Set(search_text),
        pinyin_sort_name: Set(pinyin_sort_name),
        ..Default::default()
    }
}

pub async fn insert(
    pool: &PgPool,
    name: &str,
    user_id: Option<Uuid>,
    is_locked: bool,
) -> DbResult<i64> {
    insert_on_orm(&orm_db(pool), name, user_id, is_locked).await
}

async fn insert_on_orm<C: ConnectionTrait>(
    conn: &C,
    name: &str,
    user_id: Option<Uuid>,
    is_locked: bool,
) -> DbResult<i64> {
    let result = Collections::insert(new_collection(name, user_id, is_locked))
        .exec(conn)
        .await
        .map_err(orm_err)?;
    Ok(result.last_insert_id)
}

/// Smart rules own the metadata lock. External lists keep an adopted BoxSet's
/// lock choice. In both cases the parent is fully configured before binding.
pub(super) enum ManagedCollection {
    Smart,
    External,
}

impl ManagedCollection {
    fn mode(&self) -> &'static str {
        match self {
            Self::Smart => "smart",
            Self::External => "external",
        }
    }

    pub(super) async fn create(
        self,
        tx: &DatabaseTransaction,
        reserved_id: Option<i64>,
        name: &str,
        overview: Option<&str>,
    ) -> DbResult<i64> {
        let mut model = new_collection(name, None, matches!(self, Self::Smart));
        if let Some(id) = reserved_id {
            model.id = Set(id);
        }
        model.management = Set(self.mode().to_owned());
        model.overview = Set(overview.map(str::to_owned));
        let inserted = Collections::insert(model).exec(tx).await.map_err(orm_err)?;
        Ok(inserted.last_insert_id)
    }

    pub(super) async fn adopt(
        self,
        tx: &DatabaseTransaction,
        id: i64,
        name: &str,
        overview: Option<&str>,
        update_overview: bool,
    ) -> DbResult<()> {
        lock_adoptable_global_collection_orm(tx, id).await?;
        let lock = matches!(self, Self::Smart).then_some(true);
        metadata_update(id, Some(name), overview, update_overview, None, lock)
            .col_expr(Col::Management, Expr::val(self.mode()))
            .col_expr(Col::DateModified, Expr::cust(NEXT_MODIFIED))
            .exec(tx)
            .await
            .map_err(orm_err)?;
        Ok(())
    }
}

async fn resolve_ordered_unique_keys_orm(
    tx: &DatabaseTransaction,
    item_ids: &[i64],
) -> DbResult<Vec<i64>> {
    let key_map = resolve_version_content_ids_locked_orm(tx, item_ids).await?;
    Ok(ordered_unique_keys(item_ids, &key_map))
}

fn ordered_unique_keys(item_ids: &[i64], key_map: &HashMap<i64, i64>) -> Vec<i64> {
    let mut keys = Vec::with_capacity(item_ids.len());
    let mut seen = HashSet::with_capacity(item_ids.len());
    for item_id in item_ids {
        if let Some(key) = key_map.get(item_id)
            && seen.insert(*key)
        {
            keys.push(*key);
        }
    }
    keys
}

pub async fn insert_with_items(
    pool: &PgPool,
    name: &str,
    user_id: Option<Uuid>,
    item_ids: &[i64],
    is_locked: bool,
) -> DbResult<i64> {
    if item_ids.is_empty() {
        return insert(pool, name, user_id, is_locked).await;
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    // Tier 2a -> Tier 2c BEFORE Tier 3 collection writes.
    let content_ids = resolve_ordered_unique_keys_orm(&tx, item_ids).await?;
    let id = insert_on_orm(&tx, name, user_id, is_locked).await?;
    insert_initial_items(&tx, id, &content_ids).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(id)
}

fn source_collection_id(source_server_id: &str, source_item_id: &str) -> Select<Collections> {
    Collections::find()
        .select_only()
        .column(Col::Id)
        .filter(Col::SourceServerId.eq(source_server_id))
        .filter(Col::SourceItemId.eq(source_item_id))
}

pub async fn id_by_source_identity(
    pool: &PgPool,
    source_server_id: &str,
    source_item_id: &str,
) -> DbResult<Option<i64>> {
    source_collection_id(source_server_id, source_item_id)
        .into_tuple::<i64>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollectionUpsertOutcome {
    Created {
        id: i64,
        member_count: usize,
        deferred_count: usize,
    },
    Replaced {
        id: i64,
        member_count: usize,
        deferred_count: usize,
    },
    PreservedIncomplete {
        id: i64,
    },
    PreservedLocked {
        id: i64,
    },
    PreservedManaged {
        id: i64,
    },
}

impl CollectionUpsertOutcome {
    pub fn id(self) -> i64 {
        match self {
            Self::Created { id, .. }
            | Self::Replaced { id, .. }
            | Self::PreservedIncomplete { id }
            | Self::PreservedLocked { id }
            | Self::PreservedManaged { id } => id,
        }
    }
}

/// Upserts an imported collection using [`ResolvedMediaRef`] under the strict
/// Tier 1d -> Tier 2a -> Tier 2c -> Tier 3 lock hierarchy.
///
/// When the collection already existed and either `replace_existing_members`
/// is `false` OR any member fails post-lock resolution, metadata is updated
/// while existing members are preserved.
#[allow(clippy::too_many_arguments)]
pub async fn upsert_imported_with_refs(
    pool: &PgPool,
    source_server_id: &str,
    source_item_id: &str,
    name: &str,
    overview: Option<&str>,
    provider_ids: &Value,
    is_locked: bool,
    member_refs: &[ResolvedMediaRef],
    replace_existing_members: bool,
) -> DbResult<CollectionUpsertOutcome> {
    Ok(upsert_imported_checked(
        pool,
        source_server_id,
        source_item_id,
        name,
        overview,
        provider_ids,
        is_locked,
        member_refs,
        replace_existing_members,
    )
    .await?
    .outcome)
}

pub struct CollectionImport {
    pub outcome: CollectionUpsertOutcome,
    pub unresolved_after_lock: usize,
    pub snapshot: Option<CollectionSnapshot>,
}

#[derive(Clone)]
pub struct CollectionSnapshot {
    pub id: i64,
    pub server_id: String,
    pub item_id: String,
    pub provider_ids: Value,
    pub modified: chrono::DateTime<chrono::Utc>,
}

impl CollectionSnapshot {
    pub async fn lock_for_import(&self, tx: &DbTransaction) -> DbResult<()> {
        let current = Collections::find_by_id(self.id)
            .select_only()
            .column(Col::Id)
            .filter(Col::SourceServerId.eq(&self.server_id))
            .filter(Col::SourceItemId.eq(&self.item_id))
            .filter(Col::Management.eq("manual"))
            .filter(Col::UserId.is_null())
            .filter(Col::ProviderIds.eq(self.provider_ids.clone()))
            .filter(Col::DateModified.eq(self.modified))
            .filter(Col::IsLocked.eq(false))
            .lock_exclusive()
            .into_tuple::<i64>()
            .one(tx.conn())
            .await
            .map_err(orm_err)?;
        if current.is_none() {
            return Err(DbError::Conflict("Collection changed during import".into()));
        }
        Ok(())
    }

    pub async fn adopt_lock(&self, pool: &PgPool) -> DbResult<()> {
        let tx = crate::begin_tx(pool).await?;
        self.lock_for_import(&tx).await?;
        let update = metadata_update(self.id, None, None, false, None, Some(true));
        if !save_metadata(tx.conn(), update, false).await? {
            return Err(DbError::Conflict("Collection lock was not applied".into()));
        }
        tx.commit().await
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn upsert_imported_checked(
    pool: &PgPool,
    source_server_id: &str,
    source_item_id: &str,
    name: &str,
    overview: Option<&str>,
    provider_ids: &Value,
    is_locked: bool,
    member_refs: &[ResolvedMediaRef],
    replace_existing_members: bool,
) -> DbResult<CollectionImport> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let resolved_keys = resolve_media_refs_locked_orm(&tx, member_refs).await?;
    let unresolved_after_lock = resolved_keys.iter().filter(|key| key.is_none()).count();

    let mut content_ids = Vec::with_capacity(resolved_keys.len());
    let mut seen = HashSet::with_capacity(resolved_keys.len());
    let mut deferred_count = 0usize;
    for resolved in resolved_keys.into_iter().flatten() {
        if seen.insert(resolved.content_id) {
            if resolved.is_deferred {
                deferred_count += 1;
            }
            content_ids.push(resolved.content_id);
        }
    }

    // A lookup cannot lock an absent source. Let the unique key decide who
    // creates it, then apply the existing-row policy under the winner's lock.
    let inserted = Collections::insert(collections::ActiveModel {
        overview: Set(overview.map(str::to_owned)),
        provider_ids: Set(provider_ids.clone()),
        source_server_id: Set(Some(source_server_id.to_owned())),
        source_item_id: Set(Some(source_item_id.to_owned())),
        ..new_collection(name, None, is_locked)
    })
    .on_conflict(
        OnConflict::columns([Col::SourceServerId, Col::SourceItemId])
            .target_and_where(Expr::col(Col::SourceServerId).is_not_null())
            .target_and_where(Expr::col(Col::SourceItemId).is_not_null())
            .do_nothing()
            .to_owned(),
    )
    .exec(&tx)
    .await;
    let (id, existed, preserve) = match inserted {
        Ok(row) => (row.last_insert_id, false, false),
        Err(DbErr::RecordNotInserted) => {
            let (id, management, locked, user) =
                source_collection_id(source_server_id, source_item_id)
                    .columns([Col::Management, Col::IsLocked, Col::UserId])
                    .lock_exclusive()
                    .into_tuple::<(i64, String, bool, Option<Uuid>)>()
                    .one(&tx)
                    .await
                    .map_err(orm_err)?
                    .ok_or_else(|| DbError::Conflict("Import collection disappeared".into()))?;
            if locked || management != "manual" || user.is_some() {
                tx.commit().await.map_err(orm_err)?;
                let outcome = if locked {
                    CollectionUpsertOutcome::PreservedLocked { id }
                } else {
                    CollectionUpsertOutcome::PreservedManaged { id }
                };
                return Ok(CollectionImport {
                    outcome,
                    snapshot: None,
                    unresolved_after_lock,
                });
            }
            let preserve = !replace_existing_members || unresolved_after_lock != 0;
            let members_changed = !preserve && sync_collection_items(&tx, id, &content_ids).await?;
            let update = metadata_update(
                id,
                Some(name),
                overview,
                true,
                Some(provider_ids),
                Some(is_locked),
            );
            save_metadata(&tx, update, members_changed).await?;
            (id, true, preserve)
        }
        Err(err) => return Err(orm_err(err)),
    };

    if !existed {
        insert_initial_items(&tx, id, &content_ids).await?;
    }
    let modified = Collections::find_by_id(id)
        .select_only()
        .column(Col::DateModified)
        .into_tuple::<chrono::DateTime<chrono::Utc>>()
        .one(&tx)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| DbError::Conflict("Missing imported collection".into()))?;
    let snapshot = CollectionSnapshot {
        id,
        server_id: source_server_id.to_owned(),
        item_id: source_item_id.to_owned(),
        provider_ids: provider_ids.clone(),
        modified,
    };
    let member_count = content_ids.len();
    let outcome = if preserve {
        CollectionUpsertOutcome::PreservedIncomplete { id }
    } else if existed {
        CollectionUpsertOutcome::Replaced {
            id,
            member_count,
            deferred_count,
        }
    } else {
        CollectionUpsertOutcome::Created {
            id,
            member_count,
            deferred_count,
        }
    };
    tx.commit().await.map_err(orm_err)?;
    Ok(CollectionImport {
        outcome,
        unresolved_after_lock,
        snapshot: Some(snapshot),
    })
}

/// A refresh may finish after a manual edit. Keep other provider IDs and
/// discard results for a locked collection or an outdated TMDB binding.
pub async fn refresh_tmdb_metadata(
    pool: &PgPool,
    id: i64,
    tmdb_id: &str,
    name: Option<&str>,
    overview: Option<&str>,
) -> DbResult<bool> {
    let name = name.map(str::trim).filter(|v| !v.is_empty());
    let overview = overview.map(str::trim).filter(|v| !v.is_empty());
    let result = metadata_update(id, name, overview, overview.is_some(), None, None)
        .col_expr(Col::DateModified, Expr::cust(NEXT_MODIFIED))
        .filter(Col::IsLocked.eq(false))
        .filter(Expr::cust_with_values(
            "trim(provider_ids->>'Tmdb') = $1",
            [tmdb_id],
        ))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected != 0)
}

/// The parent row carries the authoritative mode. Read it with the lock,
/// including both ends of a rebind, in the same order for all writers.
#[derive(FromQueryResult)]
pub(super) struct CollectionOwner {
    pub(super) id: i64,
    user_id: Option<Uuid>,
    pub(super) management: String,
}

impl CollectionOwner {
    pub(super) fn require_global(&self) -> DbResult<()> {
        if self.user_id.is_some() {
            return Err(DbError::ValidationError(
                "仅支持接管全局共享合集，不支持接管个人私有合集".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn require_adoptable(&self) -> DbResult<()> {
        self.require_global()?;
        if self.management != "manual" {
            return Err(DbError::ValidationError(
                "该合集已绑定智能编排规则或外部榜单".into(),
            ));
        }
        Ok(())
    }
}

pub(super) async fn lock_owners(
    tx: &DatabaseTransaction,
    ids: impl IntoIterator<Item = i64>,
) -> DbResult<Vec<CollectionOwner>> {
    let ids: Vec<_> = ids.into_iter().collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    Collections::find()
        .select_only()
        .columns([Col::Id, Col::UserId, Col::Management])
        .filter(Col::Id.is_in(ids))
        .order_by_asc(Col::Id)
        .lock_exclusive()
        .into_model::<CollectionOwner>()
        .all(tx)
        .await
        .map_err(orm_err)
}

pub(super) async fn lock_owner(tx: &DatabaseTransaction, id: i64) -> DbResult<CollectionOwner> {
    lock_owners(tx, [id])
        .await?
        .pop()
        .ok_or_else(|| DbError::NotFound(format!("Collection {id} not found")))
}

/// Caller holds the parent collection lock. A typed foreign key prevents
/// changing the mode while a previous rule or list is still attached.
pub(super) async fn set_management(tx: &DatabaseTransaction, id: i64, mode: &str) -> DbResult<()> {
    let rows = Collections::update_many()
        .col_expr(Col::Management, Expr::val(mode))
        .filter(Col::Id.eq(id))
        .filter(Col::UserId.is_null())
        .exec(tx)
        .await
        .map_err(orm_err)?
        .rows_affected;
    if rows != 1 {
        return Err(DbError::Conflict(
            "Only global collections can be managed".into(),
        ));
    }
    Ok(())
}

/// Lock a global collection for adoption until the caller commits the binding.
pub async fn lock_adoptable_global_collection_tx(
    tx: &DbTransaction,
    collection_id: i64,
) -> DbResult<()> {
    lock_adoptable_global_collection_orm(tx.conn(), collection_id).await
}

pub(crate) async fn lock_adoptable_global_collection_orm(
    tx: &DatabaseTransaction,
    collection_id: i64,
) -> DbResult<()> {
    lock_owner(tx, collection_id).await?.require_adoptable()
}

fn metadata_update(
    id: i64,
    name: Option<&str>,
    overview: Option<&str>,
    update_overview: bool,
    provider_ids: Option<&Value>,
    is_locked: Option<bool>,
) -> sea_orm::UpdateMany<Collections> {
    let mut patch = collections::ActiveModel::default();
    if let Some(name) = name {
        let (search, sort) = collection_search_and_sort_keys(name);
        patch.name = Set(name.to_owned());
        patch.search_text = Set(search);
        patch.pinyin_sort_name = Set(sort);
    }
    if update_overview {
        patch.overview = Set(overview.map(str::to_owned));
    }
    if let Some(ids) = provider_ids {
        patch.provider_ids = Set(ids.clone());
    }
    if let Some(locked) = is_locked {
        patch.is_locked = Set(locked);
    }
    Collections::update_many().filter(Col::Id.eq(id)).set(patch)
}

// A changed membership already requires a new timestamp. In that case save
// metadata in the same UPDATE, even when the parent fields compare equal.
async fn save_metadata(
    conn: &impl ConnectionTrait,
    mut update: sea_orm::UpdateMany<Collections>,
    members_changed: bool,
) -> DbResult<bool> {
    if !members_changed {
        let query = sea_orm::QueryTrait::query(&mut update);
        if query.get_values().is_empty() {
            return Ok(false);
        }
        crate::orm::require_changed_fields(query);
    }
    let result = update
        .col_expr(Col::DateModified, Expr::cust(NEXT_MODIFIED))
        .exec(conn)
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected != 0)
}

/// The caller holds the parent lock. A metadata edit and a membership
/// replacement publish one BoxSet revision, including when both change.
pub(super) async fn update_locked_managed_collection(
    tx: &DatabaseTransaction,
    id: i64,
    name: &str,
    overview: Option<&str>,
    update_overview: bool,
    is_locked: Option<bool>,
    content_ids: Option<&[i64]>,
) -> DbResult<bool> {
    let members_changed = match content_ids {
        Some(ids) => sync_collection_items(tx, id, ids).await?,
        None => false,
    };
    let update = metadata_update(id, Some(name), overview, update_overview, None, is_locked);
    save_metadata(tx, update, members_changed).await
}

/// Manual search results are allowed to rebind only an unlocked collection.
pub async fn identify_unlocked(pool: &PgPool, id: i64, provider_ids: &Value) -> DbResult<bool> {
    let result = metadata_update(id, None, None, false, Some(provider_ids), None)
        .col_expr(Col::DateModified, Expr::cust(NEXT_MODIFIED))
        .filter(Col::IsLocked.eq(false))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected == 1)
}

pub async fn update_manual_metadata(
    pool: &PgPool,
    id: i64,
    name: Option<&str>,
    overview: Option<&str>,
    update_overview: bool,
    provider_ids: Option<&serde_json::Value>,
    is_locked: Option<bool>,
) -> DbResult<bool> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let Some(owner) = lock_owners(&tx, [id]).await?.pop() else {
        tx.commit().await.map_err(orm_err)?;
        return Ok(false);
    };
    if owner.management != "manual" {
        tx.rollback().await.map_err(orm_err)?;
        return Err(DbError::Conflict(
            "This collection is managed by Smart Curation; edit its rule in Smart Curation instead"
                .into(),
        ));
    }
    let update = metadata_update(id, name, overview, update_overview, provider_ids, is_locked)
        .filter(Col::Management.eq("manual"));
    let updated = save_metadata(&tx, update, false).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(updated)
}

#[derive(Debug, PartialEq, Eq)]
pub enum DeleteCollectionOutcome {
    Deleted(Vec<String>),
    Managed,
    NotFound,
}

/// Serialize ordinary deletion with both kinds of adoption.
pub async fn delete_if_unmanaged(pool: &PgPool, id: i64) -> DbResult<DeleteCollectionOutcome> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let outcome = match lock_owners(&tx, [id]).await?.pop() {
        None => DeleteCollectionOutcome::NotFound,
        Some(owner) if owner.management != "manual" => DeleteCollectionOutcome::Managed,
        Some(_) => DeleteCollectionOutcome::Deleted(delete_locked_orm(&tx, id).await?),
    };
    tx.commit().await.map_err(orm_err)?;
    Ok(outcome)
}

/// Unconditional removal for curation-owned targets and rollback.
pub async fn delete(pool: &PgPool, id: i64) -> DbResult<Vec<String>> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_owners(&tx, [id]).await?;
    let removed_images = delete_locked_orm(&tx, id).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(removed_images)
}

/// Always lock the collection before removing its images, as image writers do.
pub(crate) async fn delete_locked_orm(tx: &DatabaseTransaction, id: i64) -> DbResult<Vec<String>> {
    let paths = delete_owner_image_paths_on(tx, "Collection", &[id]).await?;
    Collections::delete_by_id(id)
        .exec(tx)
        .await
        .map_err(orm_err)?;
    Ok(paths)
}

#[derive(Debug, Clone, Default)]
pub struct PublicCollectionSampleScope<'a> {
    pub allowed_library_ids: Option<&'a [i64]>,
    pub max_parental_rating: Option<i32>,
    pub block_unrated: crate::repo::BlockedUnratedItems,
    pub blocked_tags: &'a [String],
    pub inclusive_tag_allowlists: &'a [Vec<String>],
}

fn sample_entity(scope: &PublicCollectionSampleScope<'_>) -> SelectStatement {
    let mut entity = member_entity();
    constrain_cover_entity(&mut entity, scope);
    entity
}

fn constrain_cover_entity(entity: &mut SelectStatement, scope: &PublicCollectionSampleScope<'_>) {
    entity.cond_where(seaorm_visibility_condition(
        "media_entities",
        VisibilityPolicy {
            parental_rating_limit: scope.max_parental_rating,
            blocked_tags: Some(scope.blocked_tags),
            tag_blocking_mode_inclusive: false,
            block_unrated: scope.block_unrated,
        },
    ));
    if let Some(ids) = scope.allowed_library_ids {
        entity.and_where(col_in_scope(EntCol::LibraryId, ids.iter().copied()));
    }
    for allow in scope.inclusive_tag_allowlists {
        entity.cond_where(seaorm_visibility_condition(
            "media_entities",
            VisibilityPolicy {
                blocked_tags: Some(allow),
                tag_blocking_mode_inclusive: true,
                ..Default::default()
            },
        ));
    }
}

/// Public collection recipients must have at least one visible committed
/// member. This uses the same selected-source guard as representative selection.
pub async fn has_visible_cover_member_tx(
    tx: &DbTransaction,
    collection_id: i64,
    scope: &PublicCollectionSampleScope<'_>,
) -> DbResult<bool> {
    CollectionItems::find()
        .filter(ItemCol::CollectionId.eq(collection_id))
        .filter(Expr::exists(sample_entity(scope)))
        .exists(tx.conn())
        .await
        .map_err(orm_err)
}

/// A pin or persisted contributor identifies an exact entity, not just content
/// that might also be present in a different library.
#[derive(Clone, Copy)]
pub enum CoverMembership<'a> {
    Physical,
    VirtualRules(&'a [crate::repo::items::ItemQuery]),
    Ranked,
    Collection(i64),
    PublicCollections,
}

pub async fn eligible_cover_entities(
    pool: &PgPool,
    ids: &[i64],
    scope: &PublicCollectionSampleScope<'_>,
    membership: CoverMembership<'_>,
) -> DbResult<Vec<i64>> {
    if ids.is_empty() || scope.allowed_library_ids.is_some_and(<[i64]>::is_empty) {
        return Ok(Vec::new());
    }
    let query = cover_entity_query(Some(ids), scope, membership);
    fetch_values(&orm_db(pool), &query).await
}

fn cover_entity_query(
    ids: Option<&[i64]>,
    scope: &PublicCollectionSampleScope<'_>,
    membership: CoverMembership<'_>,
) -> SelectStatement {
    let mut query = Query::select();
    query
        .column(EntCol::Id)
        .from(MediaEntities)
        .and_where(EntCol::PrimaryVersionId.is_not_null());
    if let Some(ids) = ids {
        query.and_where(col_in_scope(EntCol::Id, ids.iter().copied()));
    }
    constrain_cover_entity(&mut query, scope);
    match membership {
        CoverMembership::Physical => {
            query.and_where(EntCol::Type.is_in(["Movie", "Series", "Video", "MusicVideo"]));
        }
        CoverMembership::VirtualRules(rules) => {
            for rule in rules {
                query.and_where(Expr::col(EntCol::Id).in_subquery(rule.cover_membership(ids)));
            }
        }
        // The catalog supplies only exact IDs from the already capped pool.
        CoverMembership::Ranked => {
            query.and_where(EntCol::Type.is_in(["Movie", "Series"]));
        }
        CoverMembership::Collection(_) | CoverMembership::PublicCollections => {
            let mut member = Query::select();
            member
                .expr(Expr::cust("1"))
                .from(CollectionItems)
                .and_where(
                    Expr::col((CollectionItems, ItemCol::ContentId))
                        .equals((MediaEntities, EntCol::ContentId)),
                )
                .and_where(external_source_scope_guard());
            if let CoverMembership::Collection(id) = membership {
                member.and_where(ItemCol::CollectionId.eq(id));
            } else {
                member
                    .inner_join(
                        Collections,
                        Expr::col((Collections, Col::Id))
                            .equals((CollectionItems, ItemCol::CollectionId)),
                    )
                    .and_where(Col::UserId.is_null());
            }
            query.and_where(Expr::exists(member));
        }
    }
    query
}

#[derive(FromQueryResult)]
struct CoverListSnapshot {
    #[sea_orm(nested)]
    model: crate::entities::external_lists::Model,
    source_library_ids: Option<Vec<i64>>,
    pinned_item_ids: Vec<i64>,
}

// NULL is exclusively the explicit all-visible scope. ARRAY(SELECT ...) keeps
// an empty selection empty, even when the last source no longer exists.
fn cover_source_ids() -> Expr {
    Expr::cust(
        "CASE WHEN external_lists.source_scope = 'all_visible' THEN NULL::bigint[]
        ELSE ARRAY(SELECT s.library_id FROM external_list_sources s
                   WHERE s.list_id=external_lists.id ORDER BY s.library_id) END",
    )
}

fn cover_list_query() -> Select<ExternalLists> {
    let pins = Expr::cust(
        "ARRAY(SELECT e.primary_version_id FROM external_list_pins p
         JOIN media_entities e ON e.id=p.entity_id
         WHERE p.list_id=external_lists.id AND e.primary_version_id IS NOT NULL ORDER BY p.position)",
    );
    ExternalLists::find()
        .column_as(cover_source_ids(), "source_library_ids")
        .column_as(pins, "pinned_item_ids")
}

fn cover_list_row(
    CoverListSnapshot {
        model,
        source_library_ids,
        pinned_item_ids,
    }: CoverListSnapshot,
) -> ExternalListRow {
    ExternalListRow {
        id: model.id,
        name: model.name,
        provider: model.provider,
        source_url: model.source_url,
        source_list_id: model.source_list_id,
        output_mode: model.output_mode,
        target_library_id: model.target_library_id,
        target_collection_id: model.target_collection_id,
        show_missing_items: model.show_missing_items,
        collection_type: model.collection_type,
        source_library_ids,
        pinned_item_ids,
        max_items: model.max_items,
        auto_refresh_hours: model.auto_refresh_hours,
        enabled: model.enabled,
        last_synced_at: model.last_synced_at.map(Into::into),
        last_sync_status: model.last_sync_status,
        last_error: model.last_error,
        total_entries: model.total_entries,
        matched_entries: model.matched_entries,
        created_at: model.created_at.into(),
        updated_at: model.updated_at.into(),
    }
}

/// Read the bindings, explicit empty source sets and ordered pin versions for
/// every requested target through the same connection as contributor checks.
pub async fn cover_lists_tx(
    tx: &DbTransaction,
    library_ids: &[i64],
    collection_ids: &[i64],
) -> DbResult<Vec<ExternalListRow>> {
    if library_ids.is_empty() && collection_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = cover_list_query()
        .filter(
            Condition::any()
                .add(col_in_scope(
                    ExtListCol::TargetLibraryId,
                    library_ids.iter().copied(),
                ))
                .add(col_in_scope(
                    ExtListCol::TargetCollectionId,
                    collection_ids.iter().copied(),
                )),
        )
        .into_model::<CoverListSnapshot>()
        .all(tx.conn())
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(cover_list_row).collect())
}

query_result! {
    /// A hidden match still suppresses the corresponding missing chart slot.
    #[derive(Debug)]
    pub struct CoverChartRow {
        pub id: i64,
        pub list_id: i64,
        pub media_type: String,
        pub entity: Option<i64>,
        pub version: Option<i64>,
        pub content: Option<i64>,
        pub visible: Option<bool>,
    }

    #[derive(FromQueryResult)]
    struct ChartQueryRow;
}

impl crate::repo::external_lists::MatchEntry for CoverChartRow {
    fn match_key(&self) -> (i64, &str, Option<&str>, Option<&str>) {
        (self.id, &self.media_type, None, None)
    }
}

fn chart_copy(policy: VisibilityPolicy<'_>, libraries: &[i64]) -> SelectStatement {
    use crate::entities::media_entity_provider_ids as provider;
    let allowed = if policy.is_restricted() {
        Expr::case(seaorm_visibility_condition("media_entities", policy), true)
            .finally(false)
            .into()
    } else {
        Expr::val(true)
    };
    Query::select()
        .expr_as(Expr::col((MediaEntities, EntCol::Id)), "entity")
        .expr_as(Expr::col((MediaEntities, EntCol::PrimaryVersionId)), "version")
        .expr_as(Expr::col((MediaEntities, EntCol::ContentId)), "content")
        .expr_as(allowed, "visible")
        .from(provider::Entity)
        .inner_join(MediaEntities, Expr::cust(
            "media_entities.id = media_entity_provider_ids.entity_id
             AND media_entities.type = media_entity_provider_ids.media_type"))
        .and_where(col_in_scope(provider::Column::LibraryId, libraries.iter().copied()))
        .and_where(EntCol::PrimaryVersionId.is_not_null())
        .and_where(Expr::cust(
            "media_entity_provider_ids.media_type = external_list_items.media_type
             AND ((media_entity_provider_ids.provider = 'tmdb' AND external_id = NULLIF(lower(btrim(external_list_items.tmdb_id)), ''))
               OR (media_entity_provider_ids.provider = 'imdb' AND external_id = NULLIF(lower(btrim(external_list_items.imdb_id)), '')))
             AND (external_lists.source_scope = 'all_visible' OR EXISTS (
                 SELECT 1 FROM external_list_sources s WHERE s.list_id=external_lists.id
                    AND s.library_id=media_entities.library_id))"))
        .order_by("visible", Order::Desc)
        .order_by(provider::Column::Provider, Order::Desc)
        .order_by(EntCol::PrimaryVersionId, Order::Asc)
        .limit(1)
        .to_owned()
}

pub async fn cover_chart_rows_tx(
    tx: &DbTransaction,
    lists: &[i64],
    libraries: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<CoverChartRow>> {
    use crate::entities::external_list_items::{Column as Entry, Entity as Entries};
    let mut query = Query::select();
    query
        .columns([Entry::Id, Entry::ListId, Entry::MediaType].map(|col| (Entries, col)))
        .columns(["entity", "version", "content", "visible"].map(|name| ("copy", name)))
        .from(Entries)
        .inner_join(
            ExternalLists,
            Expr::col((ExternalLists, ExtListCol::Id)).equals((Entries, Entry::ListId)),
        )
        .join_lateral(
            JoinType::LeftJoin,
            chart_copy(policy, libraries),
            "copy",
            Expr::cust("TRUE"),
        )
        .and_where(col_in_scope(Entry::ListId, lists.iter().copied()))
        .order_by((Entries, Entry::ListId), Order::Asc)
        .order_by((Entries, Entry::Position), Order::Asc)
        .order_by((Entries, Entry::Id), Order::Asc);
    Ok(fetch_rows::<ChartQueryRow>(tx.conn(), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

pub async fn visible_chart_pins_tx(
    tx: &DbTransaction,
    versions: &[i64],
    libraries: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<super::external_lists::PinnedMatchTarget>> {
    if versions.is_empty() {
        return Ok(Vec::new());
    }
    let query = Query::select()
        .columns([
            EntCol::PrimaryVersionId,
            EntCol::Id,
            EntCol::ContentId,
            EntCol::LibraryId,
            EntCol::Type,
        ])
        .from(MediaEntities)
        .and_where(col_in_scope(
            EntCol::PrimaryVersionId,
            versions.iter().copied(),
        ))
        .and_where(col_in_scope(EntCol::LibraryId, libraries.iter().copied()))
        .cond_where(seaorm_visibility_condition("media_entities", policy))
        .to_owned();
    let rows = fetch_values(tx.conn(), &query).await?;
    Ok(rows
        .into_iter()
        .map(
            |(version_id, entity_id, content_id, library_id, media_type)| {
                super::external_lists::PinnedMatchTarget {
                    version_id,
                    entity_id,
                    content_id,
                    library_id,
                    media_type,
                }
            },
        )
        .collect())
}

/// Group independent indexed membership probes into bounded UNION ALL batches.
pub struct CoverCheck<'a> {
    pub target: i64,
    pub ids: Vec<i64>,
    pub scope: PublicCollectionSampleScope<'a>,
    pub membership: CoverMembership<'a>,
}

pub async fn eligible_cover_entities_tx(
    tx: &DbTransaction,
    checks: &[CoverCheck<'_>],
) -> DbResult<HashMap<i64, HashSet<i64>>> {
    use sea_orm::sea_query::UnionType;
    let mut result = HashMap::<i64, HashSet<i64>>::new();
    for batch in checks.chunks(32) {
        let mut union: Option<SelectStatement> = None;
        for check in batch {
            if check.ids.is_empty()
                || check
                    .scope
                    .allowed_library_ids
                    .is_some_and(<[i64]>::is_empty)
            {
                continue;
            }
            let mut query = cover_entity_query(Some(&check.ids), &check.scope, check.membership);
            query.expr(Expr::val(check.target));
            if let Some(combined) = &mut union {
                combined.union(UnionType::All, query);
            } else {
                union = Some(query);
            }
        }
        if let Some(query) = union {
            for (id, target) in fetch_values::<(i64, i64)>(tx.conn(), &query).await? {
                result.entry(target).or_default().insert(id);
            }
        }
    }
    Ok(result)
}

/// Intersect parent IDs in SQL before ranking. Each viewer may qualify via a
/// different episode or a different set of watched items.
pub async fn ranked_rule_cover_entities(
    pool: &PgPool,
    rules: &[crate::repo::items::ItemQuery],
    scope: &PublicCollectionSampleScope<'_>,
    excluded: &[i64],
    order: CoverOrder,
    offset: usize,
    limit: usize,
) -> DbResult<Vec<i64>> {
    let mut query = cover_entity_query(None, scope, CoverMembership::VirtualRules(rules));
    // Apply artwork availability outside each ranked membership pool. A
    // non-renderable member still consumes its position in a capped rule.
    let artwork = Query::select()
        .expr(Expr::cust("1"))
        .from(Images)
        .and_where(Expr::col(ImageCol::EntityId).equals((MediaEntities, EntCol::Id)))
        .and_where(ImageCol::ImageIndex.eq(0))
        .and_where(ImageCol::ImageType.is_in(["Primary", "Backdrop"]))
        .to_owned();
    query.and_where(Expr::exists(artwork));
    if !excluded.is_empty() {
        query.and_where(Expr::col(EntCol::PrimaryVersionId).ne(PgFunc::all(excluded.to_vec())));
    }
    if order == CoverOrder::Rating {
        query.order_by_with_nulls(EntCol::CommunityRating, Order::Desc, NullOrdering::Last);
    }
    query
        .order_by(EntCol::DateCreated, Order::Desc)
        .order_by(EntCol::Id, Order::Asc)
        .offset(offset as u64)
        .limit(limit as u64);
    fetch_values(&orm_db(pool), &query).await
}

#[derive(FromQueryResult)]
struct MemberVersion {
    collection_id: i64,
    primary_version_id: i64,
}

fn join_first_member_entity(query: &mut SelectStatement, mut entity: SelectStatement) {
    entity
        .order_by(EntCol::DateCreated, Order::Asc)
        .order_by(EntCol::Id, Order::Asc)
        .limit(1);
    query.join_lateral(JoinType::InnerJoin, entity, "resolved", Expr::cust("TRUE"));
}

fn order_by_membership(query: &mut SelectStatement) {
    query
        .order_by(ItemCol::SortOrder, Order::Asc)
        .order_by(ItemCol::AddedAt, Order::Asc)
        .order_by(ItemCol::ContentId, Order::Asc);
}

/// Resolve each key to the first eligible version, preserving the collection's member order.
async fn member_versions(
    pool: &PgPool,
    mut query: SelectStatement,
    entity: SelectStatement,
) -> DbResult<Vec<MemberVersion>> {
    query
        .column(ItemCol::CollectionId)
        .column(("resolved", EntCol::PrimaryVersionId));
    join_first_member_entity(&mut query, entity);
    order_by_membership(&mut query);
    fetch_rows(&orm_db(pool), &query).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CoverOrder {
    Rating,
    DateCreated,
    Membership,
}

/// Ranked covers need only members with a usable slot. Membership order
/// returns the whole pool with empty positions for the seeded shuffle.
pub async fn cover_entity_ids(
    pool: &PgPool,
    collection_id: i64,
    excluded_versions: &[i64],
    order: CoverOrder,
    offset: usize,
    limit: usize,
) -> DbResult<Vec<Option<i64>>> {
    scoped_cover_entity_ids(
        pool,
        collection_id,
        excluded_versions,
        order,
        offset,
        limit,
        &PublicCollectionSampleScope::default(),
    )
    .await
}

pub async fn scoped_cover_entity_ids(
    pool: &PgPool,
    collection_id: i64,
    excluded_versions: &[i64],
    order: CoverOrder,
    offset: usize,
    limit: usize,
    scope: &PublicCollectionSampleScope<'_>,
) -> DbResult<Vec<Option<i64>>> {
    // Filter copies inside LATERAL, before ORDER BY date_created, id LIMIT 1.
    let mut entity = sample_entity(scope);
    entity.column(EntCol::Id);
    let mut query = Query::select();
    query
        .from(CollectionItems)
        .and_where(ItemCol::CollectionId.eq(collection_id))
        .order_by(("art", "preferred"), Order::Desc);
    let key = match order {
        CoverOrder::Rating => Some(EntCol::CommunityRating),
        CoverOrder::DateCreated => Some(EntCol::DateCreated),
        CoverOrder::Membership => None,
    };
    if let Some(key) = key {
        entity.column(key);
        query.column(("resolved", EntCol::Id));
        query.order_by_with_nulls(("resolved", key), Order::Desc, NullOrdering::Last);
        query.and_where(Expr::col(("art", "has_slot")));
        query.offset(offset as u64).limit(limit as u64);
    } else {
        query.expr(Expr::cust("CASE WHEN art.has_slot THEN resolved.id END"));
    }
    join_first_member_entity(&mut query, entity);
    if !excluded_versions.is_empty() {
        query.and_where(
            Expr::col(("resolved", EntCol::PrimaryVersionId))
                .ne(PgFunc::all(excluded_versions.to_vec())),
        );
    }
    // An untagged primary still has a readable path. A nonzero backdrop
    // contributes to the priority flag but cannot supply the image itself.
    let artwork = Query::select()
        .expr_as(
            Expr::cust("COALESCE(bool_or(image_type = 'Backdrop' OR tag <> ''), false)"),
            "preferred",
        )
        .expr_as(Expr::cust("bool_or(image_index = 0)"), "has_slot")
        .from(Images)
        .and_where(Expr::col(ImageCol::EntityId).equals(("resolved", EntCol::Id)))
        .and_where(
            ImageCol::ImageType.eq("Backdrop").or(ImageCol::ImageType
                .eq("Primary")
                .and(ImageCol::ImageIndex.eq(0))),
        )
        .to_owned();
    query.join_lateral(JoinType::InnerJoin, artwork, "art", Expr::cust("TRUE"));
    order_by_membership(&mut query);
    fetch_values(&orm_db(pool), &query).await
}

/// Fetch ordered member `primary_version_id` lists for up to `max_collections`
/// non-empty public global collections (`user_id IS NULL`) whose members satisfy
/// `scope`, skipping empty or out-of-scope collections before applying `LIMIT`.
pub async fn list_non_empty_public_collection_item_ids(
    pool: &PgPool,
    scope: &PublicCollectionSampleScope<'_>,
    max_collections: usize,
) -> DbResult<Vec<(i64, Vec<i64>)>> {
    if max_collections == 0
        || scope.allowed_library_ids.is_some_and(|ids| ids.is_empty())
        || scope.max_parental_rating.is_some_and(|limit| limit < 0)
        || scope
            .inclusive_tag_allowlists
            .iter()
            .any(|allow_list| normalize_policy_tags(Some(allow_list.as_slice())).is_none())
    {
        return Ok(Vec::new());
    }

    let entity = sample_entity(scope);
    let eligible = Query::select()
        .column(ItemCol::CollectionId)
        .from(CollectionItems)
        .and_where(Expr::col(ItemCol::CollectionId).equals((Collections, Col::Id)))
        .and_where(Expr::exists(entity.clone()))
        .to_owned();
    let sampled = Query::select()
        .columns([Col::Id, Col::Name])
        .from(Collections)
        .and_where(Col::UserId.is_null())
        .and_where(Expr::exists(eligible))
        .order_by(Col::Name, Order::Asc)
        .order_by(Col::Id, Order::Asc)
        .limit(max_collections.min(i64::MAX as usize) as u64)
        .to_owned();
    let query = Query::select()
        .from_subquery(sampled, "sampled")
        .inner_join(
            CollectionItems,
            Expr::col(ItemCol::CollectionId).equals(("sampled", Col::Id)),
        )
        .order_by(("sampled", Col::Name), Order::Asc)
        .order_by(("sampled", Col::Id), Order::Asc)
        .to_owned();
    let rows = member_versions(pool, query, entity).await?;
    let mut grouped: Vec<(i64, Vec<i64>)> = Vec::new();
    for MemberVersion {
        collection_id,
        primary_version_id: version_id,
    } in rows
    {
        if let Some((last_id, items)) = grouped.last_mut()
            && *last_id == collection_id
        {
            items.push(version_id);
        } else {
            grouped.push((collection_id, vec![version_id]));
        }
    }
    Ok(grouped)
}

pub async fn get_item_ids(pool: &PgPool, collection_id: i64) -> DbResult<Vec<i64>> {
    let query = Query::select()
        .from(CollectionItems)
        .and_where(ItemCol::CollectionId.eq(collection_id))
        .to_owned();
    let rows = member_versions(pool, query, member_entity()).await?;
    Ok(rows.into_iter().map(|row| row.primary_version_id).collect())
}

/// Creation already sets the parent timestamp. All keys have been resolved
/// and deduplicated in display order, and no previous membership exists.
pub(super) async fn insert_initial_items(
    tx: &DatabaseTransaction,
    collection_id: i64,
    content_ids: &[i64],
) -> DbResult<()> {
    if content_ids.is_empty() {
        return Ok(());
    }
    // arch-guard: allow-raw-sql(PostgreSQL UNNEST WITH ORDINALITY writes the initial member order with two binds)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"INSERT INTO collection_items (collection_id, content_id, sort_order)
           SELECT $1, content_id, ord - 1
           FROM unnest($2::bigint[]) WITH ORDINALITY AS entry(content_id, ord)"#,
        [collection_id.into(), content_ids.to_vec().into()],
    );
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    Ok(())
}

/// The existing parent must already be locked. Keep duplicate adds
/// idempotent, including the modification timestamp used by BoxSet ETags.
async fn append_locked_items(
    tx: &DatabaseTransaction,
    collection_id: i64,
    content_ids: &[i64],
) -> DbResult<bool> {
    if content_ids.is_empty() {
        return Ok(false);
    }
    // arch-guard: allow-raw-sql(PostgreSQL UNNEST WITH ORDINALITY and writable CTE touch the parent only for new keys)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            r#"WITH added AS (
               INSERT INTO collection_items (collection_id, content_id, sort_order)
               SELECT $1, entry.content_id,
                      (SELECT COALESCE(MAX(sort_order), -1) FROM collection_items
                       WHERE collection_id = $1) + entry.ordinality
               FROM unnest($2::bigint[]) WITH ORDINALITY AS entry(content_id, ordinality)
               ON CONFLICT (collection_id, content_id) DO NOTHING
               RETURNING 1
           )
           UPDATE collections SET date_modified = {NEXT_MODIFIED}
           WHERE id = $1 AND EXISTS (SELECT 1 FROM added)"#
        ),
        [collection_id.into(), content_ids.to_vec().into()],
    );
    Ok(tx.execute_raw(stmt).await.map_err(orm_err)?.rows_affected() != 0)
}

/// All manual edits resolve media first, then check management under the
/// parent lock. A replacement additionally requires every version to exist.
async fn begin_manual_edit(
    pool: &PgPool,
    collection_id: i64,
    item_ids: &[i64],
) -> DbResult<(DatabaseTransaction, HashMap<i64, i64>)> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let keys = resolve_version_content_ids_locked_orm(&tx, item_ids).await?;
    if lock_owner(&tx, collection_id).await?.management != "manual" {
        return Err(DbError::Conflict(
            "托管合集的成员请通过智能编排规则或外部榜单管理".into(),
        ));
    }
    Ok((tx, keys))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CollectionEdit {
    Add,
    Remove,
}

pub async fn change_members(
    pool: &PgPool,
    collection_id: i64,
    action: CollectionEdit,
    item_ids: &[i64],
) -> DbResult<bool> {
    if item_ids.is_empty() {
        return Ok(false);
    }
    let (tx, keys) = begin_manual_edit(pool, collection_id, item_ids).await?;
    let content_ids = ordered_unique_keys(item_ids, &keys);
    let changed = match action {
        CollectionEdit::Add => append_locked_items(&tx, collection_id, &content_ids).await?,
        CollectionEdit::Remove => remove_locked_items(&tx, collection_id, content_ids).await?,
    };
    tx.commit().await.map_err(orm_err)?;
    Ok(changed)
}

fn replacement_keys(item_ids: &[i64], keys: &HashMap<i64, i64>) -> Result<Vec<i64>, i64> {
    if let Some(id) = item_ids.iter().find(|id| !keys.contains_key(*id)) {
        return Err(*id);
    }
    Ok(ordered_unique_keys(item_ids, keys))
}

/// A rule was evaluated against existing versions. A lost candidate invalidates
/// that evaluation, unlike an explicit empty result which clears the membership.
pub(crate) async fn resolve_rule_keys(
    tx: &DatabaseTransaction,
    item_ids: &[i64],
) -> DbResult<Vec<i64>> {
    let keys = resolve_version_content_ids_locked_orm(tx, item_ids).await?;
    replacement_keys(item_ids, &keys).map_err(|id| {
        DbError::Conflict(format!(
            "Collection item {id} disappeared during evaluation"
        ))
    })
}

/// Only an explicit empty replacement may clear all members.
pub async fn replace_items_ordered(
    pool: &PgPool,
    collection_id: i64,
    item_ids: &[i64],
) -> DbResult<usize> {
    let (tx, keys) = begin_manual_edit(pool, collection_id, item_ids).await?;
    let content_ids = replacement_keys(item_ids, &keys)
        .map_err(|id| DbError::NotFound(format!("Item {id} not found")))?;
    replace_locked_collection_items_orm(&tx, collection_id, &content_ids).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(content_ids.len())
}

async fn remove_locked_items(
    tx: &DatabaseTransaction,
    collection_id: i64,
    content_ids: Vec<i64>,
) -> DbResult<bool> {
    if !content_ids.is_empty() {
        let removed = CollectionItems::delete_many()
            .filter(ItemCol::CollectionId.eq(collection_id))
            .filter(col_eq_any(ItemCol::ContentId, content_ids))
            .exec(tx)
            .await
            .map_err(orm_err)?;
        if removed.rows_affected > 0 {
            touch_locked_collection(tx, collection_id).await?;
            return Ok(true);
        }
    }
    Ok(false)
}

async fn touch_locked_collection(tx: &DatabaseTransaction, id: i64) -> DbResult<()> {
    Collections::update_many()
        .filter(Col::Id.eq(id))
        .col_expr(Col::DateModified, Expr::cust(NEXT_MODIFIED))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// The caller holds the collection lock and owns the parent timestamp.
/// Keep added_at for surviving members, including items that change position.
pub(super) async fn sync_collection_items(
    tx: &DatabaseTransaction,
    collection_id: i64,
    content_ids: &[i64],
) -> DbResult<bool> {
    // arch-guard: allow-raw-sql(Scoped membership diff and PostgreSQL MERGE update only removed, new or repositioned entries)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH current_items AS (
             SELECT content_id, sort_order, added_at FROM collection_items WHERE collection_id = $1
           ), requested AS (
             SELECT content_id, ord - 1 AS pos
             FROM unnest($2::bigint[]) WITH ORDINALITY AS src(content_id, ord)
           )
           MERGE INTO collection_items c
           USING (SELECT content_id, pos FROM current_items
                  FULL JOIN requested USING (content_id)
                  WHERE (SELECT array_agg(content_id ORDER BY sort_order, added_at, content_id)
                         FROM current_items) IS DISTINCT FROM $2::bigint[]) AS diff
           ON c.collection_id = $1 AND c.content_id = diff.content_id
           WHEN MATCHED AND diff.pos IS NULL THEN DELETE
           WHEN MATCHED AND c.sort_order <> diff.pos THEN UPDATE SET sort_order = diff.pos
           WHEN NOT MATCHED THEN INSERT (collection_id, content_id, sort_order)
                VALUES ($1, diff.content_id, diff.pos)"#,
        [collection_id.into(), content_ids.to_vec().into()],
    );
    Ok(tx.execute_raw(stmt).await.map_err(orm_err)?.rows_affected() != 0)
}

pub(crate) async fn replace_locked_collection_items_orm(
    tx: &DatabaseTransaction,
    collection_id: i64,
    content_ids: &[i64],
) -> DbResult<bool> {
    let changed = sync_collection_items(tx, collection_id, content_ids).await?;
    if changed {
        touch_locked_collection(tx, collection_id).await?;
    }
    Ok(changed)
}

pub struct CollectionBrowseQuery<'a> {
    pub viewer_user_id: Uuid,
    pub is_admin: bool,
    pub visible_library_ids: &'a [i64],
    pub policy: VisibilityPolicy<'a>,
    pub collection_ids: &'a [i64],
    pub requested_item_ids: &'a [i64],
    pub exclude_tokens: &'a [String],
    pub include_user_data: bool,
    pub is_favorite: Option<bool>,
    pub search_term: Option<&'a str>,
    pub enable_chinese_search: bool,
    pub enable_pinyin_sort: bool,
    pub name_starts_with: Option<&'a str>,
    pub name_starts_with_or_greater: Option<&'a str>,
    pub name_less_than: Option<&'a str>,
    pub sort_by: Option<&'a str>,
    pub sort_order: Option<&'a str>,
    pub start_index: i64,
    pub limit: Option<i64>,
}

pub struct CollectionBrowseRow {
    pub collection: CollectionRow,
    pub management: String,
    pub is_favorite: bool,
    pub visible_child_count: Option<i64>,
}

struct BrowseResult {
    total_count: i64,
    item: Option<CollectionBrowseRow>,
}

impl FromQueryResult for BrowseResult {
    fn from_query_result(row: &QueryResult, prefix: &str) -> Result<Self, DbErr> {
        // The totals left join always yields one row even for a page past the end.
        let item = if row.try_get::<Option<i64>>(prefix, "id")?.is_some() {
            Some(CollectionBrowseRow {
                collection: CollectionQueryRow::from_query_result(row, prefix)?.0,
                management: row.try_get(prefix, "management")?,
                is_favorite: row.try_get(prefix, "is_favorite")?,
                visible_child_count: row.try_get(prefix, "visible_child_count")?,
            })
        } else {
            None
        };
        Ok(Self {
            total_count: row.try_get(prefix, "total_count")?,
            item,
        })
    }
}

fn browse_order(query: &mut SelectStatement, sort: Option<&SortSpec>) {
    if let Some(spec) = sort {
        let mut has_sort_key = false;
        for clause in &spec.clauses {
            let column = match clause.key {
                SortKey::DateCreated | SortKey::DateLastContentAdded => "created_at",
                SortKey::DateModified => "date_modified",
                SortKey::IsFavoriteOrLiked => "is_favorite",
                _ => {
                    has_sort_key = true;
                    "sort_key"
                }
            };
            query.order_by(("p", column), clause.direction.sea_order());
        }
        if !has_sort_key {
            query.order_by(("p", "sort_key"), spec.primary_direction.sea_order());
        }
    }
    query
        .order_by(("p", Col::Name), Order::Asc)
        .order_by(("p", Col::Id), Order::Asc);
}

// A data key counts once even when several visible entities resolve to it.
// Inline this relation so both eligibility and page-only counts can use the member index.
fn visible_members(
    q: &CollectionBrowseQuery<'_>,
    libraries: &[i64],
    scoped_entity_ids: Option<&[i64]>,
) -> CommonTableExpression {
    // Bind the rating and tag policy once for both uses of visible_members.
    let tags = normalize_policy_tags(q.policy.blocked_tags);
    let predicate = policy_filter_sql(
        "media_entities",
        "policy.rating",
        "policy.tags",
        "policy.inclusive",
        tags.is_some(),
        q.policy.tag_blocking_mode_inclusive,
        q.policy.block_unrated,
    );
    let policy = Query::select()
        .expr_as(Expr::val(q.policy.parental_rating_limit), "rating")
        .expr_as(Expr::val(tags), "tags")
        .expr_as(Expr::val(q.policy.tag_blocking_mode_inclusive), "inclusive")
        .to_owned();
    let mut entity = member_entity();
    entity
        .from_subquery(policy, "policy")
        .and_where(Expr::cust(predicate));
    entity.and_where(col_in_scope(EntCol::LibraryId, libraries.iter().copied()));
    if let Some(ids) = scoped_entity_ids {
        entity.and_where(col_eq_any(EntCol::Id, ids.to_vec()));
    }
    let members = Query::select()
        .columns([ItemCol::CollectionId, ItemCol::ContentId])
        .from(CollectionItems)
        .and_where(Expr::exists(entity))
        .to_owned();
    CommonTableExpression::new()
        .table_name("visible_members")
        .materialized(false)
        .query(members)
        .to_owned()
}

fn has_requested_member(q: &CollectionBrowseQuery<'_>) -> Expr {
    let mut member = Query::select();
    member
        .column(ItemCol::CollectionId)
        .from("visible_members")
        .and_where(Expr::col(ItemCol::CollectionId).equals((Collections, Col::Id)));
    if !q.requested_item_ids.is_empty() {
        let requested = Query::select()
            .column(EntCol::ContentId)
            .from(MediaVersions)
            .inner_join(
                MediaEntities,
                Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
            )
            .and_where(col_eq_any(VerCol::Id, q.requested_item_ids.to_vec()))
            .and_where(EntCol::PrimaryVersionId.is_not_null())
            .and_where(col_in_scope(
                EntCol::LibraryId,
                q.visible_library_ids.iter().copied(),
            ))
            .cond_where(seaorm_visibility_condition("media_entities", q.policy))
            .to_owned();
        member.and_where(Expr::col(ItemCol::ContentId).in_subquery(requested));
    }
    Expr::exists(member)
}

fn name_starts_with_predicate(value: &str, enable_pinyin_sort: bool) -> Expr {
    if enable_pinyin_sort && value == "#" {
        Expr::cust("LEFT(sort_key, 1) !~ '^[a-z]$'")
    } else {
        Expr::cust_with_values("sort_key ^@ $1", [value.to_lowercase()])
    }
}

fn browse_matches(
    q: &CollectionBrowseQuery<'_>,
    require_visible_member: bool,
    sort: Option<&SortSpec>,
) -> CommonTableExpression {
    let sort_key = if q.enable_pinyin_sort {
        r#"COALESCE(NULLIF(collections.pinyin_sort_name, ''), lower(collections.name)) COLLATE "C""#
    } else {
        r#"lower(collections.name) COLLATE "C""#
    };
    let mut candidates = Query::select();
    candidates
        .columns(
            [Col::Id, Col::Name, Col::CreatedAt, Col::DateModified].map(|col| (Collections, col)),
        )
        .expr_as(Expr::cust(sort_key), "sort_key")
        .from(Collections);
    let user_data = collection_user_join(q.viewer_user_id);
    let favorite = if q.is_favorite == Some(true) {
        // Match user_collection_data_favorite_idx even on generic plans.
        candidates.inner_join(
            UserCollectionData,
            user_data.add(Expr::cust("user_collection_data.is_favorite = TRUE")),
        );
        Expr::cust("TRUE")
    } else if q.include_user_data
        || q.is_favorite == Some(false)
        || sort.is_some_and(|spec| {
            spec.clauses
                .iter()
                .any(|clause| clause.key == SortKey::IsFavoriteOrLiked)
        })
    {
        candidates.left_join(UserCollectionData, user_data);
        let favorite = Expr::cust("COALESCE(user_collection_data.is_favorite, FALSE)");
        if q.is_favorite == Some(false) {
            candidates.and_where(favorite.clone().eq(Expr::cust("FALSE")));
        }
        favorite
    } else {
        Expr::cust("FALSE")
    };
    candidates.expr_as(favorite, UserCol::IsFavorite);
    if !q.is_admin {
        candidates.cond_where(
            Condition::any()
                .add(Col::UserId.is_null())
                .add(Col::UserId.eq(q.viewer_user_id)),
        );
    }
    if !q.collection_ids.is_empty() {
        candidates.and_where(col_eq_any(Col::Id, q.collection_ids.to_vec()));
    }
    if !q.exclude_tokens.is_empty() {
        candidates.and_where(Expr::cust_with_values(
            "collections.id::text <> ALL($1)",
            [q.exclude_tokens.to_vec()],
        ));
    }
    if let Some(term) = q.search_term.map(str::trim).filter(|v| !v.is_empty()) {
        candidates.cond_where(search_predicate(term, q.enable_chinese_search));
    }
    if require_visible_member {
        candidates.and_where(has_requested_member(q));
    }

    let mut matches = Query::select();
    matches
        .column(Asterisk)
        .from_subquery(candidates, "candidates");
    if let Some(value) = q.name_starts_with.map(str::trim).filter(|v| !v.is_empty()) {
        matches.and_where(name_starts_with_predicate(value, q.enable_pinyin_sort));
    }
    for (value, predicate) in [
        (q.name_starts_with_or_greater, "sort_key >= $1"),
        (q.name_less_than, "sort_key < $1"),
    ] {
        if let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) {
            matches.and_where(Expr::cust_with_values(predicate, [value.to_lowercase()]));
        }
    }
    CommonTableExpression::new()
        .table_name("matches")
        .query(matches)
        .to_owned()
}

fn effective_browse_scope(
    q: &CollectionBrowseQuery<'_>,
    scope_library_ids: Option<&[i64]>,
    scoped_entity_ids: Option<&[i64]>,
) -> Option<(bool, Vec<i64>)> {
    if scoped_entity_ids.is_some_and(|ids| ids.is_empty()) {
        return None;
    }
    let require_visible_member = scope_library_ids.is_some()
        || scoped_entity_ids.is_some()
        || !q.is_admin
        || !q.requested_item_ids.is_empty();
    let effective_library_ids: Vec<i64> = match scope_library_ids {
        Some(scope_ids) => scope_ids
            .iter()
            .copied()
            .filter(|id| q.visible_library_ids.contains(id))
            .collect(),
        None => q.visible_library_ids.to_vec(),
    };
    if require_visible_member && effective_library_ids.is_empty() {
        return None;
    }
    Some((require_visible_member, effective_library_ids))
}

/// Explicit IDs in a mixed /Items page use the ordinary collection predicates,
/// without child counts, images or the collection payload.
pub async fn requested_collection_ids(
    pool: &PgPool,
    q: &CollectionBrowseQuery<'_>,
) -> DbResult<Vec<i64>> {
    requested_collection_ids_in_scope(pool, q, None, None).await
}

/// Like [`requested_collection_ids`], optionally scoping collections to those
/// that contain at least one visible member item belonging to
/// `scope_library_ids` and/or `scoped_entity_ids`.
pub async fn requested_collection_ids_in_scope(
    pool: &PgPool,
    q: &CollectionBrowseQuery<'_>,
    scope_library_ids: Option<&[i64]>,
    scoped_entity_ids: Option<&[i64]>,
) -> DbResult<Vec<i64>> {
    if q.collection_ids.is_empty() {
        return Ok(Vec::new());
    }
    let Some((require_member, effective_library_ids)) =
        effective_browse_scope(q, scope_library_ids, scoped_entity_ids)
    else {
        return Ok(Vec::new());
    };
    let mut ctes = WithClause::new();
    if require_member {
        ctes.cte(visible_members(
            q,
            &effective_library_ids,
            scoped_entity_ids,
        ));
    }
    ctes.cte(browse_matches(q, require_member, None));
    let mut ids = Query::select();
    ids.with_cte(ctes).column(Col::Id).from("matches");
    crate::orm::fetch_values(&orm_db(pool), &ids).await
}

/// Keep count, visibility, sort and page in one snapshot. Fetch the collection
/// metadata only after the page has been selected. Omit member counts.
pub async fn browse_page(
    pool: &PgPool,
    q: &CollectionBrowseQuery<'_>,
) -> DbResult<PagedResult<CollectionBrowseRow>> {
    browse_page_in_scope(pool, q, None, None, false).await
}

/// Like [`browse_page`], optionally scoping collections to those that contain at
/// least one visible member item belonging to `scope_library_ids` (intersected
/// with `q.visible_library_ids`) and/or `scoped_entity_ids`. When either scope
/// filter is `Some(...)`, even administrators see only collections that have at
/// least one member in scope.
pub async fn browse_page_in_scope(
    pool: &PgPool,
    q: &CollectionBrowseQuery<'_>,
    scope_library_ids: Option<&[i64]>,
    scoped_entity_ids: Option<&[i64]>,
    include_child_count: bool,
) -> DbResult<PagedResult<CollectionBrowseRow>> {
    let Some((require_visible_member, effective_library_ids)) =
        effective_browse_scope(q, scope_library_ids, scoped_entity_ids)
    else {
        return Ok(PagedResult {
            items: Vec::new(),
            total_count: 0,
        });
    };

    let mut page = Query::select();
    page.column(Asterisk)
        .from_as("matches", "p")
        .offset(u64::try_from(q.start_index).unwrap_or_default());
    if let Some(limit) = q.limit {
        page.limit(u64::try_from(limit).unwrap_or_default());
    }
    // The same sort keys determine membership of each page and its final order,
    // even when the client omits UserData from the response.
    let sort = (q.sort_by.is_some() || q.sort_order.is_some() || q.enable_pinyin_sort)
        .then(|| SortSpec::parse(q.sort_by, q.sort_order));
    browse_order(&mut page, sort.as_ref());
    let mut ctes = WithClause::new();
    if require_visible_member || include_child_count {
        ctes.cte(visible_members(
            q,
            &effective_library_ids,
            scoped_entity_ids,
        ));
    }
    ctes.cte(browse_matches(q, require_visible_member, sort.as_ref()));
    let child_count = if include_child_count {
        Expr::cust("(SELECT COUNT(*) FROM visible_members vm WHERE vm.collection_id = p.id)")
    } else {
        Expr::cust("NULL::bigint")
    };
    let totals = Query::select()
        .expr_as(Expr::cust("COUNT(*)"), "total_count")
        .from("matches")
        .to_owned();
    let mut query = Query::select();
    query
        .with_cte(ctes)
        .column("total_count")
        .columns(COLLECTION_COLUMNS.map(|col| (Collections, col)))
        .column((Collections, Col::Management))
        .column(("p", UserCol::IsFavorite))
        .expr_as(child_count, "visible_child_count")
        .from_subquery(totals, "totals")
        .join_subquery(JoinType::LeftJoin, page, "p", Expr::cust("TRUE"))
        .left_join(
            Collections,
            Expr::col((Collections, Col::Id)).equals(("p", Col::Id)),
        );
    browse_order(&mut query, sort.as_ref());
    let rows = fetch_rows::<BrowseResult>(&orm_db(pool), &query).await?;
    let total_count = rows.first().map_or(0, |row| row.total_count);
    let items = rows.into_iter().filter_map(|row| row.item).collect();
    Ok(PagedResult { items, total_count })
}

fn tmdb_collection(tmdb_id: &str) -> Select<Collections> {
    collection_rows()
        .filter(Expr::cust_with_values(
            "provider_ids->>'Tmdb' = $1",
            [tmdb_id],
        ))
        .order_by_asc(Col::CreatedAt)
}

/// Find an existing collection linked to a TMDB collection ID.
pub async fn find_by_tmdb_collection_id(
    pool: &PgPool,
    tmdb_collection_id: &str,
) -> DbResult<Option<CollectionRow>> {
    tmdb_collection(tmdb_collection_id)
        .into_model::<CollectionQueryRow>()
        .one(&orm_db(pool))
        .await
        .map(|row| row.map(|row| row.0))
        .map_err(orm_err)
}

/// Return the canonical primary movie version ID for each distinct movie entity
/// in `library_id` that belongs to `tmdb_collection_id`, ordered by premiere/year/name.
pub async fn list_library_movie_version_ids_by_tmdb_collection(
    pool: &PgPool,
    library_id: i64,
    tmdb_collection_id: &str,
) -> DbResult<Vec<i64>> {
    // Keep the literal movie predicate for media_entities_tmdb_collection_idx.
    MediaEntities::find()
        .select_only()
        .column(EntCol::PrimaryVersionId)
        .filter(EntCol::LibraryId.eq(library_id))
        .filter(Expr::cust("media_entities.type = 'Movie'"))
        .filter(EntCol::TmdbCollectionId.eq(tmdb_collection_id))
        .filter(EntCol::PrimaryVersionId.is_not_null())
        .order_by_asc(EntCol::PremiereDate)
        .order_by_asc(EntCol::ProductionYear)
        .order_by_asc(EntCol::SortName)
        .order_by_asc(EntCol::Name)
        .into_tuple::<i64>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

/// Create a TMDB-backed collection if it doesn't exist yet, or merge new member
/// items into the existing collection. Uses a transaction-scoped advisory lock
/// keyed by TMDB collection ID so concurrent movie scrapes never duplicate a BoxSet.
/// Returns `(collection_id, created)`.
pub async fn upsert_tmdb_collection(
    pool: &PgPool,
    tmdb_collection_id: &str,
    name: &str,
    overview: Option<&str>,
    item_ids: &[i64],
) -> DbResult<(i64, bool)> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    // Tier 1 advisory lock -> Tier 2a/2c version/entity locks -> Tier 3 collection writes.
    // arch-guard: allow-raw-sql(PostgreSQL transaction advisory lock on the shared TMDB collection namespace)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT pg_advisory_xact_lock(hashtext('linlang:tmdb_collection:' || $1))",
        [tmdb_collection_id.into()],
    );
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    let content_ids = resolve_ordered_unique_keys_orm(&tx, item_ids).await?;
    let existing = tmdb_collection(tmdb_collection_id)
        .select_only()
        .columns([Col::Id, Col::Management])
        .lock_exclusive()
        .into_tuple::<(i64, String)>()
        .one(&tx)
        .await
        .map_err(orm_err)?;
    let (collection_id, created) = if let Some((id, management)) = existing {
        // A global TMDB BoxSet can be adopted without losing its provider
        // identity. Once adopted, only the rule or list may change membership.
        if management != "manual" {
            tx.commit().await.map_err(orm_err)?;
            return Ok((id, false));
        }
        append_locked_items(&tx, id, &content_ids).await?;
        (id, false)
    } else {
        let result = Collections::insert(collections::ActiveModel {
            overview: Set(overview.map(str::to_owned)),
            provider_ids: Set(serde_json::json!({"Tmdb": tmdb_collection_id})),
            ..new_collection(name, None, false)
        })
        .exec(&tx)
        .await
        .map_err(orm_err)?;
        insert_initial_items(&tx, result.last_insert_id, &content_ids).await?;
        (result.last_insert_id, true)
    };
    tx.commit().await.map_err(orm_err)?;
    Ok((collection_id, created))
}

#[cfg(test)]
mod membership_tests {
    use super::*;
    use sea_orm::sea_query::PostgresQueryBuilder;

    #[test]
    fn replacement_requires_all_versions_but_can_clear_explicitly() {
        let keys = HashMap::from([(1, 10), (2, 10), (3, 20)]);
        assert_eq!(replacement_keys(&[], &keys), Ok(vec![]));
        assert_eq!(replacement_keys(&[1, 4], &keys), Err(4));
        assert_eq!(replacement_keys(&[3, 2, 1], &keys), Ok(vec![20, 10]));
        assert_eq!(ordered_unique_keys(&[2, 4, 1], &keys), [10]);
    }

    fn render_expr(expr: Expr) -> String {
        Query::select().expr(expr).to_string(PostgresQueryBuilder)
    }

    #[test]
    fn pinyin_name_starts_with_hash_uses_non_letter_bucket_and_literal_when_disabled() {
        let pinyin_hash = render_expr(name_starts_with_predicate("#", true));
        assert!(
            pinyin_hash.contains("LEFT(sort_key, 1) !~ '^[a-z]$'"),
            "pinyin '#' must use non-letter bucket predicate: {pinyin_hash}"
        );
        let literal_hash = render_expr(name_starts_with_predicate("#", false));
        assert!(
            literal_hash.contains("sort_key ^@ '#'"),
            "non-pinyin '#' must keep literal prefix predicate: {literal_hash}"
        );
        let mixed_case = render_expr(name_starts_with_predicate("Ab", true));
        assert!(
            mixed_case.contains("sort_key ^@ 'ab'"),
            "alphabetic prefix must lowercase cleanly: {mixed_case}"
        );

        // Verify collection pinyin sort keys route numeric/punctuation to '#',
        // and Chinese/mixed-case ASCII letters out of '#'.
        let is_non_letter = |name: &str| {
            let (_, sort_key) = collection_search_and_sort_keys(name);
            let effective = if sort_key.is_empty() {
                name.to_lowercase()
            } else {
                sort_key
            };
            !effective
                .chars()
                .next()
                .is_some_and(|ch| ch.is_ascii_lowercase())
        };
        assert!(is_non_letter("2001 Space Odyssey"));
        assert!(is_non_letter("!Exclamation"));
        assert!(is_non_letter("#1 Favorites"));
        assert!(!is_non_letter("中文合集"));
        assert!(!is_non_letter("Apple"));
        assert!(!is_non_letter("zebra"));
    }

    #[test]
    fn member_entity_enforces_external_selected_source_scope() {
        let sql = member_entity().to_string(PostgresQueryBuilder);
        assert!(
            sql.contains("\"external_lists\""),
            "missing external_lists check: {sql}"
        );
        assert!(
            sql.contains("'selected'"),
            "missing selected scope check: {sql}"
        );
        assert!(
            sql.contains("\"external_list_sources\""),
            "missing external_list_sources check: {sql}"
        );
    }

    #[test]
    fn has_requested_member_enforces_viewer_library_and_policy_acl() {
        let tags = vec!["Restricted".to_string()];
        let q = CollectionBrowseQuery {
            viewer_user_id: Uuid::new_v4(),
            is_admin: false,
            visible_library_ids: &[10, 20],
            policy: VisibilityPolicy {
                parental_rating_limit: Some(13),
                blocked_tags: Some(&tags),
                tag_blocking_mode_inclusive: false,
                block_unrated: crate::repo::BlockedUnratedItems::MOVIE,
            },
            collection_ids: &[],
            requested_item_ids: &[999],
            exclude_tokens: &[],
            include_user_data: false,
            is_favorite: None,
            search_term: None,
            enable_chinese_search: false,
            enable_pinyin_sort: false,
            name_starts_with: None,
            name_starts_with_or_greater: None,
            name_less_than: None,
            sort_by: None,
            sort_order: None,
            start_index: 0,
            limit: None,
        };
        let sql = render_expr(has_requested_member(&q));
        assert!(
            sql.contains("\"library_id\""),
            "requested member lookup must constrain library_id: {sql}"
        );
        assert!(
            sql.contains("\"primary_version_id\" IS NOT NULL"),
            "requested member lookup must require active primary version: {sql}"
        );
        assert!(
            sql.contains("Restricted") || sql.contains("restricted"),
            "requested member lookup must apply viewer visibility policy: {sql}"
        );
    }
}
