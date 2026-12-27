//! Repository for `external_lists` and `external_list_items` tables.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use emby_core::error::AppResult;
use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, Condition, ConnectionTrait, DbErr, DerivePartialModel, EntityTrait, ExprTrait,
    FromQueryResult, JoinType, Order, QueryFilter, QueryOrder, QueryResult, QuerySelect,
    RelationTrait, Select, TransactionTrait,
    sea_query::{Expr, Func, NullOrdering, Query, extension::postgres::PgFunc},
};
use serde_json::Value as JsonValue;
use sqlx::PgPool;

use crate::{
    entities::{
        external_list_items::{self, Column as ItemCol, Entity as ExternalListItems},
        external_lists::{self, Column as Col, Entity as ExternalLists},
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids::{
            Column as ProviderCol, Entity as ProviderIds, Relation as ProviderRel,
        },
        media_versions::{Column as VerCol, Entity as MediaVersions, Relation as VerRel},
    },
    models::{ExternalListItemRow, ExternalListRow},
    orm::{col_eq_any, orm_db, orm_err},
    repo::{VisibilityPolicy, collections, seaorm_visibility_condition},
};

const INSERT_CHUNK_SIZE: usize = 200;

#[derive(Debug, Clone)]
pub struct NewExternalList<'a> {
    pub name: &'a str,
    pub provider: &'a str,
    pub source_url: &'a str,
    pub source_list_id: &'a str,
    pub output_mode: &'a str,
    pub target_library_id: Option<i64>,
    pub target_collection_id: Option<i64>,
    pub show_missing_items: bool,
    pub collection_type: &'a str,
    pub source_library_ids: &'a [i64],
    pub pinned_item_ids: &'a [i64],
    pub max_items: Option<i32>,
    pub auto_refresh_hours: i32,
    pub enabled: bool,
}

#[derive(Debug, Clone)]
pub struct UpdateExternalList<'a> {
    pub name: &'a str,
    pub provider: &'a str,
    pub source_url: &'a str,
    pub source_list_id: &'a str,
    pub output_mode: &'a str,
    pub show_missing_items: bool,
    pub collection_type: &'a str,
    pub source_library_ids: &'a [i64],
    pub pinned_item_ids: &'a [i64],
    pub max_items: Option<i32>,
    pub auto_refresh_hours: i32,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct UpsertExternalListItem {
    pub position: i32,
    pub media_type: String,
    pub title: String,
    pub original_title: Option<String>,
    pub production_year: Option<i32>,
    pub overview: Option<String>,
    pub community_rating: Option<f32>,
    pub tmdb_id: Option<String>,
    pub imdb_id: Option<String>,
    pub poster_url: Option<String>,
    pub backdrop_url: Option<String>,
    pub genres: JsonValue,
}

#[derive(Debug, Clone, DerivePartialModel)]
#[sea_orm(entity = "ExternalListItems")]
struct ExistingItemSnapshot {
    id: i64,
    media_type: String,
    tmdb_id: Option<String>,
    imdb_id: Option<String>,
    overview: Option<String>,
    poster_url: Option<String>,
    backdrop_url: Option<String>,
    genres: JsonValue,
}

#[derive(Debug, Clone)]
struct PreparedListItem {
    preserved_id: Option<i64>,
    position: i32,
    media_type: String,
    title: String,
    original_title: Option<String>,
    production_year: Option<i32>,
    overview: Option<String>,
    community_rating: Option<f32>,
    tmdb_id: Option<String>,
    imdb_id: Option<String>,
    poster_url: Option<String>,
    backdrop_url: Option<String>,
    genres: JsonValue,
}

query_result! {
    #[derive(Debug)]
    pub struct ExternalListAccess {
        pub output_mode: String,
        pub target_library_id: Option<i64>,
        pub target_collection_id: Option<i64>,
        pub show_missing_items: bool,
        pub source_library_ids: Vec<i64>,
    }

    #[derive(FromQueryResult)]
    struct ExternalListAccessQueryRow;
}

fn list_row(model: external_lists::Model) -> ExternalListRow {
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
        source_library_ids: model.source_library_ids,
        pinned_item_ids: model.pinned_item_ids,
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

fn item_row(model: external_list_items::Model) -> ExternalListItemRow {
    ExternalListItemRow {
        id: model.id,
        list_id: model.list_id,
        position: model.position,
        media_type: model.media_type,
        title: model.title,
        original_title: model.original_title,
        production_year: model.production_year,
        overview: model.overview,
        community_rating: model.community_rating,
        tmdb_id: model.tmdb_id,
        imdb_id: model.imdb_id,
        poster_url: model.poster_url,
        backdrop_url: model.backdrop_url,
        genres: model.genres,
        updated_at: model.updated_at.into(),
    }
}

pub async fn get_all(pool: &PgPool) -> AppResult<Vec<ExternalListRow>> {
    let rows = ExternalLists::find()
        .order_by_asc(Col::CreatedAt)
        .order_by_asc(Col::Id)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(list_row).collect())
}

pub async fn get_by_id(pool: &PgPool, id: i64) -> AppResult<Option<ExternalListRow>> {
    let row = ExternalLists::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(list_row))
}

pub async fn get_by_target_library_id(
    pool: &PgPool,
    library_id: i64,
) -> AppResult<Option<ExternalListRow>> {
    let row = ExternalLists::find()
        .filter(Col::TargetLibraryId.eq(library_id))
        .order_by_asc(Col::Id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(list_row))
}

pub async fn get_by_target_collection_id(
    pool: &PgPool,
    collection_id: i64,
) -> AppResult<Option<ExternalListRow>> {
    let row = ExternalLists::find()
        .filter(Col::TargetCollectionId.eq(collection_id))
        .order_by_asc(Col::Id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(list_row))
}

pub async fn insert(pool: &PgPool, input: &NewExternalList<'_>) -> AppResult<ExternalListRow> {
    insert_on(&orm_db(pool), input).await
}

/// Bind the list at insertion so a concurrent adoption cannot observe a partial target.
pub async fn insert_with_collection(
    pool: &PgPool,
    input: &NewExternalList<'_>,
    adopt_id: Option<i64>,
    overview: Option<&str>,
    update_overview: bool,
) -> AppResult<(ExternalListRow, i64)> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let id = if let Some(id) = adopt_id {
        collections::lock_adoptable_global_collection_orm(&tx, id).await?;
        id
    } else {
        collections::insert_on_orm(&tx, input.name, None, false).await?
    };
    if adopt_id.is_some() || update_overview {
        collections::update_manual_metadata_orm(
            &tx,
            id,
            Some(input.name),
            overview,
            update_overview,
            None,
            None,
        )
        .await?;
    }
    let mut bound = input.clone();
    bound.target_library_id = None;
    bound.target_collection_id = Some(id);
    let row = insert_on(&tx, &bound).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok((row, id))
}

async fn insert_on<C: ConnectionTrait>(
    conn: &C,
    input: &NewExternalList<'_>,
) -> AppResult<ExternalListRow> {
    let row = ExternalLists::insert(external_lists::ActiveModel {
        name: Set(input.name.to_owned()),
        provider: Set(input.provider.to_owned()),
        source_url: Set(input.source_url.to_owned()),
        source_list_id: Set(input.source_list_id.to_owned()),
        output_mode: Set(input.output_mode.to_owned()),
        target_library_id: Set(input.target_library_id),
        target_collection_id: Set(input.target_collection_id),
        show_missing_items: Set(input.show_missing_items),
        collection_type: Set(input.collection_type.to_owned()),
        source_library_ids: Set(input.source_library_ids.to_vec()),
        pinned_item_ids: Set(input.pinned_item_ids.to_vec()),
        max_items: Set(input.max_items),
        auto_refresh_hours: Set(input.auto_refresh_hours),
        enabled: Set(input.enabled),
        ..Default::default()
    })
    .exec_with_returning(conn)
    .await
    .map_err(orm_err)?;
    Ok(list_row(row))
}

/// Atomically updates an `external_lists` row and, when `source_changed` is
/// `true`, resets sync metadata (`last_synced_at = NULL`, `last_sync_status =
/// 'pending'`, `last_error = NULL`, `total_entries = 0`, `matched_entries = 0`)
/// and clears stale `external_list_items` in the same transaction.
pub async fn update_and_reset_if_source_changed(
    pool: &PgPool,
    id: i64,
    input: &UpdateExternalList<'_>,
    source_changed: bool,
) -> AppResult<Option<ExternalListRow>> {
    let mut patch = external_lists::ActiveModel {
        name: Set(input.name.to_owned()),
        provider: Set(input.provider.to_owned()),
        source_url: Set(input.source_url.to_owned()),
        source_list_id: Set(input.source_list_id.to_owned()),
        output_mode: Set(input.output_mode.to_owned()),
        show_missing_items: Set(input.show_missing_items),
        collection_type: Set(input.collection_type.to_owned()),
        source_library_ids: Set(input.source_library_ids.to_vec()),
        pinned_item_ids: Set(input.pinned_item_ids.to_vec()),
        max_items: Set(input.max_items),
        auto_refresh_hours: Set(input.auto_refresh_hours),
        enabled: Set(input.enabled),
        ..Default::default()
    };
    if !source_changed {
        return update_on(&orm_db(pool), id, patch).await;
    }
    patch.last_synced_at = Set(None);
    patch.last_sync_status = Set("pending".into());
    patch.last_error = Set(None);
    patch.total_entries = Set(0);
    patch.matched_entries = Set(0);
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let row = update_on(&tx, id, patch).await?;
    if row.is_some() {
        ExternalListItems::delete_many()
            .filter(ItemCol::ListId.eq(id))
            .exec(&tx)
            .await
            .map_err(orm_err)?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(row)
}

async fn update_on<C: ConnectionTrait>(
    conn: &C,
    id: i64,
    patch: external_lists::ActiveModel,
) -> AppResult<Option<ExternalListRow>> {
    let mut rows = ExternalLists::update_many()
        .filter(Col::Id.eq(id))
        .set(patch)
        .col_expr(Col::UpdatedAt, Expr::current_timestamp())
        .exec_with_returning(conn)
        .await
        .map_err(orm_err)?;
    Ok(rows.pop().map(list_row))
}

fn missing_list() -> emby_core::error::AppError {
    orm_err(DbErr::RecordNotFound("external list".into()))
}

pub async fn set_targets(
    pool: &PgPool,
    id: i64,
    target_library_id: Option<i64>,
    target_collection_id: Option<i64>,
) -> AppResult<ExternalListRow> {
    let patch = external_lists::ActiveModel {
        target_library_id: Set(target_library_id),
        target_collection_id: Set(target_collection_id),
        ..Default::default()
    };
    update_on(&orm_db(pool), id, patch)
        .await?
        .ok_or_else(missing_list)
}

pub async fn update_name_by_target_library_id(
    pool: &PgPool,
    library_id: i64,
    name: &str,
) -> AppResult<u64> {
    let result = ExternalLists::update_many()
        .filter(Col::TargetLibraryId.eq(library_id))
        .col_expr(Col::Name, Expr::val(name))
        .col_expr(Col::UpdatedAt, Expr::current_timestamp())
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected)
}

pub struct DeletedExternalList {
    pub target_library_id: Option<i64>,
    pub removed_collection_id: Option<i64>,
    pub removed_collection_images: Vec<String>,
}

pub async fn delete(pool: &PgPool, id: i64) -> AppResult<bool> {
    let result = ExternalLists::delete_by_id(id)
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected > 0)
}

/// Atomically delete an external list and, when `delete_target` is true, its
/// owned target collection under a single `FOR UPDATE` transaction so no
/// concurrent re-adoption can slip between unbinding and collection deletion.
pub async fn delete_with_collection_target(
    pool: &PgPool,
    id: i64,
    delete_target: bool,
) -> AppResult<Option<DeletedExternalList>> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let Some((target_library_id, target_collection_id)) = ExternalLists::find_by_id(id)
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
    let locked_collection = if delete_target && let Some(col_id) = target_collection_id {
        collections::lock_collection_orm(&tx, col_id).await?
    } else {
        None
    };
    ExternalLists::delete_by_id(id)
        .exec(&tx)
        .await
        .map_err(orm_err)?;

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
        target_library_id,
        removed_collection_id,
        removed_collection_images,
    }))
}

fn non_empty_opt(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn has_non_empty_json_array(value: &JsonValue) -> bool {
    value.as_array().is_some_and(|arr| !arr.is_empty())
}

fn prepare_replacement_items(
    existing: &[ExistingItemSnapshot],
    incoming: &[UpsertExternalListItem],
) -> Vec<PreparedListItem> {
    let mut by_tmdb: HashMap<(&str, &str), usize> = HashMap::with_capacity(existing.len());
    let mut by_imdb: HashMap<(&str, String), usize> = HashMap::with_capacity(existing.len());

    for (idx, row) in existing.iter().enumerate() {
        if let Some(tmdb) = row
            .tmdb_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            by_tmdb
                .entry((row.media_type.as_str(), tmdb))
                .or_insert(idx);
        }
        if let Some(imdb) = row
            .imdb_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            by_imdb
                .entry((row.media_type.as_str(), imdb.to_ascii_lowercase()))
                .or_insert(idx);
        }
    }

    let mut used_ids: HashSet<i64> = HashSet::with_capacity(existing.len());
    let mut prepared = Vec::with_capacity(incoming.len());

    for item in incoming {
        let matched = item
            .tmdb_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|tmdb| by_tmdb.get(&(item.media_type.as_str(), tmdb)).copied())
            .filter(|&idx| !used_ids.contains(&existing[idx].id))
            .or_else(|| {
                item.imdb_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .and_then(|imdb| {
                        by_imdb
                            .get(&(item.media_type.as_str(), imdb.to_ascii_lowercase()))
                            .copied()
                    })
                    .filter(|&idx| !used_ids.contains(&existing[idx].id))
            })
            .map(|idx| &existing[idx]);

        let preserved_id = matched.map(|row| {
            used_ids.insert(row.id);
            row.id
        });
        let overview = non_empty_opt(item.overview.as_deref())
            .or_else(|| matched.and_then(|row| non_empty_opt(row.overview.as_deref())));
        let poster_url = non_empty_opt(item.poster_url.as_deref())
            .or_else(|| matched.and_then(|row| non_empty_opt(row.poster_url.as_deref())));
        let backdrop_url = non_empty_opt(item.backdrop_url.as_deref())
            .or_else(|| matched.and_then(|row| non_empty_opt(row.backdrop_url.as_deref())));
        let genres = if has_non_empty_json_array(&item.genres) {
            item.genres.clone()
        } else if let Some(row) = matched.filter(|row| has_non_empty_json_array(&row.genres)) {
            row.genres.clone()
        } else if item.genres.is_array() {
            item.genres.clone()
        } else {
            serde_json::json!([])
        };

        prepared.push(PreparedListItem {
            preserved_id,
            position: item.position,
            media_type: item.media_type.clone(),
            title: item.title.clone(),
            original_title: non_empty_opt(item.original_title.as_deref()),
            production_year: item.production_year,
            overview,
            community_rating: item.community_rating,
            tmdb_id: non_empty_opt(item.tmdb_id.as_deref()),
            imdb_id: non_empty_opt(item.imdb_id.as_deref()),
            poster_url,
            backdrop_url,
            genres,
        });
    }

    prepared
}

/// Atomically replace all entries of an external list while preserving stable
/// `external_list_items.id` values and previously enriched metadata fields for
/// matching `(media_type, tmdb_id)` or `(media_type, imdb_id)` entries.
pub async fn replace_items(
    pool: &PgPool,
    list_id: i64,
    items: &[UpsertExternalListItem],
) -> AppResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let list_exists = ExternalLists::find_by_id(list_id)
        .select_only()
        .column(Col::Id)
        .lock_exclusive()
        .into_tuple::<i64>()
        .one(&tx)
        .await
        .map_err(orm_err)?;
    if list_exists.is_none() {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(());
    }

    let existing = ordered_items(list_id)
        .lock_exclusive()
        .into_partial_model::<ExistingItemSnapshot>()
        .all(&tx)
        .await
        .map_err(orm_err)?;
    let prepared = prepare_replacement_items(&existing, items);
    ExternalListItems::delete_many()
        .filter(ItemCol::ListId.eq(list_id))
        .exec(&tx)
        .await
        .map_err(orm_err)?;

    // Each INSERT has one column list. Omit id for every fresh row so the public
    // media sequence supplies it, even when the incoming list interleaves both kinds.
    let (preserved, fresh): (Vec<_>, Vec<_>) = prepared
        .into_iter()
        .partition(|item| item.preserved_id.is_some());
    for group in [preserved, fresh] {
        let mut rows = group.into_iter();
        while rows.len() > 0 {
            let models = rows.by_ref().take(INSERT_CHUNK_SIZE).map(|item| {
                external_list_items::ActiveModel {
                    id: item.preserved_id.map_or(NotSet, Set),
                    list_id: Set(list_id),
                    position: Set(item.position),
                    media_type: Set(item.media_type),
                    title: Set(item.title),
                    original_title: Set(item.original_title),
                    production_year: Set(item.production_year),
                    overview: Set(item.overview),
                    community_rating: Set(item.community_rating),
                    tmdb_id: Set(item.tmdb_id),
                    imdb_id: Set(item.imdb_id),
                    poster_url: Set(item.poster_url),
                    backdrop_url: Set(item.backdrop_url),
                    genres: Set(item.genres),
                    ..Default::default()
                }
            });
            ExternalListItems::insert_many(models)
                .exec_without_returning(&tx)
                .await
                .map_err(orm_err)?;
        }
    }
    tx.commit().await.map_err(orm_err)
}

pub async fn update_sync_status(
    pool: &PgPool,
    id: i64,
    status: &str,
    last_error: Option<&str>,
    total_entries: i32,
    matched_entries: i32,
    synced_at: Option<DateTime<Utc>>,
) -> AppResult<ExternalListRow> {
    let (row, _) = complete_sync_and_replace_collection(
        pool,
        id,
        status,
        last_error,
        total_entries,
        matched_entries,
        synced_at,
        None,
    )
    .await?;
    Ok(row)
}

/// Atomically replace target `collection_items` (when provided) and update
/// `external_lists` sync metadata (`last_synced_at`, counts, status) in one
/// transaction so a failed status write never leaves an adopted collection
/// wiped with `last_synced_at IS NULL`.
#[allow(clippy::too_many_arguments)]
pub async fn complete_sync_and_replace_collection(
    pool: &PgPool,
    id: i64,
    status: &str,
    last_error: Option<&str>,
    total_entries: i32,
    matched_entries: i32,
    synced_at: Option<DateTime<Utc>>,
    target_collection_items: Option<(i64, &[i64])>,
) -> AppResult<(ExternalListRow, Option<usize>)> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let synced_count = if let Some((collection_id, ordered_ids)) = target_collection_items {
        Some(
            collections::replace_items_ordered_orm(&tx, collection_id, ordered_ids)
                .await?
                .unwrap_or(0),
        )
    } else {
        None
    };

    let patch = external_lists::ActiveModel {
        last_sync_status: Set(status.to_owned()),
        last_error: Set(last_error.map(str::to_owned)),
        total_entries: Set(total_entries),
        matched_entries: Set(matched_entries),
        last_synced_at: synced_at.map_or(NotSet, |time| Set(Some(time.into()))),
        ..Default::default()
    };
    let row = update_on(&tx, id, patch).await?.ok_or_else(missing_list)?;
    tx.commit().await.map_err(orm_err)?;
    Ok((row, synced_count))
}

fn ordered_items(list_id: i64) -> Select<ExternalListItems> {
    ExternalListItems::find()
        .filter(ItemCol::ListId.eq(list_id))
        .order_by_asc(ItemCol::Position)
        .order_by_asc(ItemCol::Id)
}

pub async fn list_items(pool: &PgPool, list_id: i64) -> AppResult<Vec<ExternalListItemRow>> {
    let rows = ordered_items(list_id)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(item_row).collect())
}

struct JoinedExternalListItemRow {
    item: ExternalListItemRow,
    access: ExternalListAccess,
}

impl FromQueryResult for JoinedExternalListItemRow {
    fn from_query_result(row: &QueryResult, prefix: &str) -> Result<Self, DbErr> {
        Ok(Self {
            item: item_row(external_list_items::Model::from_query_result(row, prefix)?),
            access: ExternalListAccessQueryRow::from_query_result(row, prefix)?.into(),
        })
    }
}

pub async fn get_item_by_id(
    pool: &PgPool,
    item_id: i64,
) -> AppResult<Option<(ExternalListItemRow, ExternalListAccess)>> {
    let row = ExternalListItems::find_by_id(item_id)
        .inner_join(ExternalLists)
        .columns([
            Col::OutputMode,
            Col::TargetLibraryId,
            Col::TargetCollectionId,
            Col::ShowMissingItems,
            Col::SourceLibraryIds,
        ])
        .into_model::<JoinedExternalListItemRow>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(|row| (row.item, row.access)))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalMatchTarget {
    pub entity_id: i64,
    pub version_id: i64,
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct ExternalListItemStub {
        pub id: i64,
        pub position: i32,
        pub media_type: String,
        pub tmdb_id: Option<String>,
        pub imdb_id: Option<String>,
    }

    #[derive(DerivePartialModel)]
    #[sea_orm(entity = "ExternalListItems")]
    struct ExternalListItemStubQueryRow;
}

pub async fn list_item_stubs(pool: &PgPool, list_id: i64) -> AppResult<Vec<ExternalListItemStub>> {
    ordered_items(list_id)
        .into_partial_model::<ExternalListItemStubQueryRow>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

query_result! {
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct PinnedMatchTarget {
        pub entity_id: i64,
        pub version_id: i64,
        pub media_type: String,
    }

    #[derive(FromQueryResult)]
    struct PinnedMatchTargetQueryRow;
}

/// Filter `pinned_ids` to locally visible `(entity_id, version_id, media_type)`
/// targets inside `allowed_library_ids` matching `collection_type` and `policy`,
/// preserving the original `pinned_ids` order without hydrating wide JSONB rows.
pub async fn filter_visible_pinned_targets(
    pool: &PgPool,
    pinned_ids: &[i64],
    allowed_library_ids: &[i64],
    collection_type: &str,
    policy: VisibilityPolicy<'_>,
) -> AppResult<Vec<PinnedMatchTarget>> {
    if pinned_ids.is_empty() || allowed_library_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = MediaVersions::find()
        .select_only()
        .column_as(VerCol::Id, "version_id")
        .column_as(EntCol::Id, "entity_id")
        .column_as(EntCol::Type, "media_type")
        .join(JoinType::InnerJoin, VerRel::MediaEntities2.def())
        .filter(col_eq_any(VerCol::Id, pinned_ids.to_vec()))
        .filter(col_eq_any(EntCol::LibraryId, allowed_library_ids.to_vec()))
        .filter(seaorm_visibility_condition("media_entities", policy));
    match collection_type.trim().to_ascii_lowercase().as_str() {
        "movies" => query = query.filter(EntCol::Type.eq("Movie")),
        "tvshows" => query = query.filter(EntCol::Type.eq("Series")),
        _ => {}
    }
    let rows = query
        .into_model::<PinnedMatchTargetQueryRow>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    let mut by_version: HashMap<_, _> = rows
        .into_iter()
        .map(|row| (row.version_id, PinnedMatchTarget::from(row)))
        .collect();
    Ok(pinned_ids
        .iter()
        .filter_map(|id| by_version.remove(id))
        .collect())
}

fn normalized_non_empty_lower(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
}

async fn query_indexed_provider_targets(
    pool: &PgPool,
    provider_lower: &str,
    external_ids_lower: &[String],
    allowed_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> AppResult<HashMap<(String, String), LocalMatchTarget>> {
    if external_ids_lower.is_empty() || allowed_library_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let query = MediaEntities::find()
        .join(JoinType::InnerJoin, ProviderRel::MediaEntities2.def().rev())
        .filter(
            Expr::col((MediaEntities, EntCol::Type)).equals((ProviderIds, ProviderCol::MediaType)),
        )
        .filter(col_eq_any(
            ProviderCol::LibraryId,
            allowed_library_ids.to_vec(),
        ))
        .filter(Func::lower(Expr::col((ProviderIds, ProviderCol::Provider))).eq(provider_lower));
    let id = Func::lower(Expr::col((ProviderIds, ProviderCol::ExternalId))).into();
    local_provider_targets(
        pool,
        query,
        id,
        external_ids_lower,
        allowed_library_ids,
        policy,
    )
    .await
}

async fn query_jsonb_fallback_provider_targets(
    pool: &PgPool,
    provider_lower: &str,
    external_ids_lower: &[String],
    allowed_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> AppResult<HashMap<(String, String), LocalMatchTarget>> {
    if external_ids_lower.is_empty() || allowed_library_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let json_extract_sql = match provider_lower {
        "tmdb" => {
            "LOWER(BTRIM(COALESCE(media_entities.provider_ids->>'Tmdb', media_entities.provider_ids->>'tmdb', media_entities.provider_ids->>'TMDB', '')))"
        }
        "imdb" => {
            "LOWER(BTRIM(COALESCE(media_entities.provider_ids->>'Imdb', media_entities.provider_ids->>'imdb', media_entities.provider_ids->>'IMDB', '')))"
        }
        _ => return Ok(HashMap::new()),
    };
    let indexed = Query::select()
        .column(ProviderCol::EntityId)
        .from(ProviderIds)
        .and_where(
            Expr::col((ProviderIds, ProviderCol::EntityId)).equals((MediaEntities, EntCol::Id)),
        )
        .and_where(Func::lower(Expr::col(ProviderCol::Provider)).eq(provider_lower))
        .to_owned();
    let query = MediaEntities::find()
        // The catalog's partial indexes require both the literal types and a primary version.
        .filter(Expr::cust("media_entities.type IN ('Movie', 'Series')"))
        .filter(Expr::not_exists(indexed));
    local_provider_targets(
        pool,
        query,
        Expr::cust(json_extract_sql),
        external_ids_lower,
        allowed_library_ids,
        policy,
    )
    .await
}

async fn local_provider_targets(
    pool: &PgPool,
    query: Select<MediaEntities>,
    external_id: Expr,
    external_ids_lower: &[String],
    allowed_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> AppResult<HashMap<ProviderKey, LocalMatchTarget>> {
    let rows = query
        .select_only()
        .column(EntCol::Type)
        .column_as(external_id.clone(), "external_id")
        .columns([EntCol::Id, EntCol::PrimaryVersionId])
        .filter(col_eq_any(EntCol::LibraryId, allowed_library_ids.to_vec()))
        .filter(EntCol::PrimaryVersionId.is_not_null())
        .filter(external_id.eq(PgFunc::any(external_ids_lower.to_vec())))
        .filter(seaorm_visibility_condition("media_entities", policy))
        .order_by_asc(EntCol::PrimaryVersionId)
        .into_tuple::<(String, String, i64, i64)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    let mut out = HashMap::with_capacity(rows.len());
    for (media_type, external_id, entity_id, version_id) in rows {
        out.entry((media_type, external_id))
            .or_insert(LocalMatchTarget {
                entity_id,
                version_id,
            });
    }
    Ok(out)
}

pub trait MatchEntry {
    fn match_key(&self) -> (i64, &str, Option<&str>, Option<&str>);
}

impl MatchEntry for ExternalListItemStub {
    fn match_key(&self) -> (i64, &str, Option<&str>, Option<&str>) {
        (
            self.id,
            &self.media_type,
            self.tmdb_id.as_deref(),
            self.imdb_id.as_deref(),
        )
    }
}

impl MatchEntry for ExternalListItemRow {
    fn match_key(&self) -> (i64, &str, Option<&str>, Option<&str>) {
        (
            self.id,
            &self.media_type,
            self.tmdb_id.as_deref(),
            self.imdb_id.as_deref(),
        )
    }
}

type ProviderKey = (String, String);

async fn provider_targets(
    pool: &PgPool,
    provider: &'static str,
    keys: &HashSet<ProviderKey>,
    libraries: &[i64],
    policy: VisibilityPolicy<'_>,
) -> AppResult<HashMap<ProviderKey, LocalMatchTarget>> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }
    let ids: Vec<_> = keys
        .iter()
        .map(|(_, id)| id.clone())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let mut found = query_indexed_provider_targets(pool, provider, &ids, libraries, policy).await?;
    let missing: Vec<_> = keys
        .iter()
        .filter(|key| !found.contains_key(*key))
        .map(|(_, id)| id.clone())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if !missing.is_empty() {
        let fallback =
            query_jsonb_fallback_provider_targets(pool, provider, &missing, libraries, policy)
                .await?;
        for (key, target) in fallback {
            found.entry(key).or_insert(target);
        }
    }
    Ok(found)
}

pub async fn match_items_to_local_targets(
    pool: &PgPool,
    entries: &[impl MatchEntry + Sync],
    allowed_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> AppResult<HashMap<i64, LocalMatchTarget>> {
    if allowed_library_ids.is_empty() || entries.is_empty() {
        return Ok(HashMap::new());
    }
    let keys: Vec<_> = entries
        .iter()
        .map(|entry| {
            let (id, kind, tmdb, imdb) = entry.match_key();
            let key = |raw| normalized_non_empty_lower(raw).map(|id| (kind.to_owned(), id));
            (id, key(tmdb), key(imdb))
        })
        .collect();
    let tmdb = keys.iter().filter_map(|(_, key, _)| key.clone()).collect();
    let primary = provider_targets(pool, "tmdb", &tmdb, allowed_library_ids, policy).await?;
    let imdb = keys
        .iter()
        .filter(|(_, key, _)| !key.as_ref().is_some_and(|key| primary.contains_key(key)))
        .filter_map(|(_, _, key)| key.clone())
        .collect();
    let secondary = provider_targets(pool, "imdb", &imdb, allowed_library_ids, policy).await?;
    Ok(keys
        .into_iter()
        .filter_map(|(id, tmdb, imdb)| {
            let target = tmdb
                .and_then(|key| primary.get(&key))
                .or_else(|| imdb.and_then(|key| secondary.get(&key)))?;
            Some((id, *target))
        })
        .collect())
}

/// Match entries of an external list to locally available primary media version
/// IDs inside `allowed_library_ids`, enforcing the caller's [`VisibilityPolicy`].
pub async fn match_items_to_local_versions(
    pool: &PgPool,
    entries: &[ExternalListItemRow],
    allowed_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> AppResult<HashMap<i64, i64>> {
    let targets = match_items_to_local_targets(pool, entries, allowed_library_ids, policy).await?;
    Ok(targets
        .into_iter()
        .map(|(item_id, target)| (item_id, target.version_id))
        .collect())
}

/// Bulk-check which `(media_type, tmdb_id)` and `(media_type, imdb_id_lower)`
/// keys already exist locally within `allowed_library_ids`. Uses
/// `media_entity_provider_ids_lookup_idx` directly and only checks JSONB for
/// entities without normalized provider rows.
pub async fn find_matched_provider_keys(
    pool: &PgPool,
    allowed_library_ids: &[i64],
    tmdb_pairs: &[(String, String)],
    imdb_pairs: &[(String, String)],
) -> AppResult<(HashSet<(String, String)>, HashSet<(String, String)>)> {
    if allowed_library_ids.is_empty() {
        return Ok((HashSet::new(), HashSet::new()));
    }

    async fn matched_keys(
        pool: &PgPool,
        libraries: &[i64],
        provider: &'static str,
        pairs: &[ProviderKey],
    ) -> AppResult<HashSet<ProviderKey>> {
        let normalize = |(kind, raw): &ProviderKey| {
            Some((kind.clone(), normalized_non_empty_lower(Some(raw))?))
        };
        let keys = pairs.iter().filter_map(normalize).collect();
        let found = provider_targets(
            pool,
            provider,
            &keys,
            libraries,
            VisibilityPolicy::default(),
        )
        .await?;
        Ok(pairs
            .iter()
            .filter_map(|pair| {
                let key = normalize(pair)?;
                found.contains_key(&key).then(|| {
                    if provider == "tmdb" {
                        pair.clone()
                    } else {
                        key
                    }
                })
            })
            .collect())
    }
    let tmdb = matched_keys(pool, allowed_library_ids, "tmdb", tmdb_pairs).await?;
    let imdb = matched_keys(pool, allowed_library_ids, "imdb", imdb_pairs).await?;
    Ok((tmdb, imdb))
}

pub async fn list_due_for_refresh(
    pool: &PgPool,
    now: DateTime<Utc>,
) -> AppResult<Vec<ExternalListRow>> {
    let rows = ExternalLists::find()
        .filter(Expr::cust("enabled = TRUE"))
        .filter(Col::AutoRefreshHours.gt(0))
        .filter(Condition::any().add(Col::LastSyncedAt.is_null()).add(Expr::cust_with_values(
            "last_synced_at <= $1::timestamptz - make_interval(hours => auto_refresh_hours)", [now],
        )))
        .order_by_with_nulls(Col::LastSyncedAt, Order::Asc, NullOrdering::First)
        .order_by_asc(Col::Id)
        .all(&orm_db(pool)).await.map_err(orm_err)?;
    Ok(rows.into_iter().map(list_row).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn prepare_replacement_items_preserves_ids_and_enriched_fields_without_reuse() {
        let existing = vec![
            ExistingItemSnapshot {
                id: 1001,
                media_type: "Movie".into(),
                tmdb_id: Some("278".into()),
                imdb_id: Some("tt0111161".into()),
                overview: Some("已缓存的中文简介".into()),
                poster_url: Some("https://image.tmdb.org/t/p/w500/p1.jpg".into()),
                backdrop_url: Some("https://image.tmdb.org/t/p/w1280/b1.jpg".into()),
                genres: json!(["剧情", "犯罪"]),
            },
            ExistingItemSnapshot {
                id: 1002,
                media_type: "Series".into(),
                tmdb_id: None,
                imdb_id: Some("tt0903747".into()),
                overview: Some("毒师简介".into()),
                poster_url: Some("https://image.tmdb.org/t/p/w500/p2.jpg".into()),
                backdrop_url: None,
                genres: json!(["剧情"]),
            },
        ];

        let incoming = vec![
            UpsertExternalListItem {
                position: 1,
                media_type: "Movie".into(),
                title: "The Shawshank Redemption".into(),
                original_title: None,
                production_year: Some(1994),
                overview: None,
                community_rating: Some(9.3),
                tmdb_id: Some("278".into()),
                imdb_id: Some("tt0111161".into()),
                poster_url: None,
                backdrop_url: None,
                genres: json!([]),
            },
            UpsertExternalListItem {
                position: 2,
                media_type: "Series".into(),
                title: "Breaking Bad".into(),
                original_title: None,
                production_year: Some(2008),
                overview: Some("新简介".into()),
                community_rating: Some(9.5),
                tmdb_id: None,
                imdb_id: Some("TT0903747".into()),
                poster_url: None,
                backdrop_url: Some("https://image.tmdb.org/t/p/w1280/b2.jpg".into()),
                genres: json!(["犯罪"]),
            },
            UpsertExternalListItem {
                position: 3,
                media_type: "Movie".into(),
                title: "Brand New Movie".into(),
                original_title: None,
                production_year: Some(2025),
                overview: None,
                community_rating: None,
                tmdb_id: Some("999999".into()),
                imdb_id: None,
                poster_url: None,
                backdrop_url: None,
                genres: json!([]),
            },
        ];

        let prepared = prepare_replacement_items(&existing, &incoming);
        assert_eq!(prepared.len(), 3);

        assert_eq!(prepared[0].preserved_id, Some(1001));
        assert_eq!(prepared[0].overview.as_deref(), Some("已缓存的中文简介"));
        assert_eq!(
            prepared[0].poster_url.as_deref(),
            Some("https://image.tmdb.org/t/p/w500/p1.jpg")
        );
        assert_eq!(
            prepared[0].backdrop_url.as_deref(),
            Some("https://image.tmdb.org/t/p/w1280/b1.jpg")
        );
        assert_eq!(prepared[0].genres, json!(["剧情", "犯罪"]));

        assert_eq!(prepared[1].preserved_id, Some(1002));
        assert_eq!(prepared[1].overview.as_deref(), Some("新简介"));
        assert_eq!(
            prepared[1].poster_url.as_deref(),
            Some("https://image.tmdb.org/t/p/w500/p2.jpg")
        );
        assert_eq!(
            prepared[1].backdrop_url.as_deref(),
            Some("https://image.tmdb.org/t/p/w1280/b2.jpg")
        );
        assert_eq!(prepared[1].genres, json!(["犯罪"]));

        assert_eq!(prepared[2].preserved_id, None);
    }
}
