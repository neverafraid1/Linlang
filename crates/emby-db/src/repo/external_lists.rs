//! Repository for `external_lists` and `external_list_items` tables.

use std::collections::{HashMap, HashSet};

use crate::error::DbResult;
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, Condition, ConnectionTrait, DbErr, DerivePartialModel, EntityTrait, ExprTrait,
    FromQueryResult, JoinType, Order, QueryFilter, QueryOrder, QueryResult, QuerySelect,
    RelationTrait, Select, TransactionTrait,
    sea_query::{Expr, NullOrdering, extension::postgres::PgFunc},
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
    orm::{col_eq_any, col_in_scope, orm_db, orm_err},
    repo::{VisibilityPolicy, collections, seaorm_visibility_condition},
};

pub mod recovery;
mod scope;
use scope::{ListScope, ListSnapshot, list_query};
mod charts;
pub use charts::{CoverChartRow, cover_chart_rows_tx, cover_lists_tx, visible_chart_pins_tx};
mod targets;
pub use targets::{
    DeletedExternalList, SyncChange, delete, delete_with_targets, insert, insert_with_library,
    publish_sync, rename_library, set_targets, update_and_reset_if_source_changed,
};

const INSERT_CHUNK_SIZE: usize = 200;
const MAX_EXTERNAL_LIST_CAP: i32 = 500;
const MAX_REFRESH_HOURS: i32 = 720;
pub const PERMANENT_ERROR_PREFIX: &str = "[永久错误] ";

pub fn is_permanent_sync_error(row: &ExternalListRow) -> bool {
    row.last_sync_status == "error"
        && row
            .last_error
            .as_deref()
            .is_some_and(|msg| msg.starts_with(PERMANENT_ERROR_PREFIX))
}

pub fn validated_max_items(max_items: Option<i32>) -> DbResult<Option<usize>> {
    match max_items {
        None => Ok(None),
        Some(n @ 1..=MAX_EXTERNAL_LIST_CAP) => Ok(Some(n as usize)),
        Some(n) => Err(crate::DbError::ValidationError(format!(
            "Invalid external_lists.max_items {n}"
        ))),
    }
}

pub fn fetch_cap(max_items: Option<i32>) -> DbResult<usize> {
    Ok(validated_max_items(max_items)?.unwrap_or(MAX_EXTERNAL_LIST_CAP as usize))
}

fn validate_limits(max_items: Option<i32>, hours: i32) -> DbResult<()> {
    validated_max_items(max_items)?;
    if !(0..=MAX_REFRESH_HOURS).contains(&hours) {
        return Err(crate::DbError::ValidationError(format!(
            "Invalid external_lists.auto_refresh_hours {hours}"
        )));
    }
    Ok(())
}

pub fn same_source_widens_scope(
    existing: &ExternalListRow,
    collection_type: &str,
    max_items: Option<i32>,
) -> bool {
    if existing.last_synced_at.is_none() {
        return false;
    }
    let old_type = existing.collection_type.trim().to_ascii_lowercase();
    let new_type = collection_type.trim().to_ascii_lowercase();
    let old_cap = existing.max_items.unwrap_or(MAX_EXTERNAL_LIST_CAP);
    let new_cap = max_items.unwrap_or(MAX_EXTERNAL_LIST_CAP);
    let type_widened = old_type != new_type
        && match (old_type.as_str(), new_type.as_str()) {
            ("movies", "tvshows" | "mixed") | ("tvshows", "movies" | "mixed") => true,
            ("mixed", "movies" | "tvshows") => existing.total_entries >= old_cap,
            _ => false,
        };
    let cap_widened = new_cap > old_cap;
    type_widened || cap_widened
}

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
    pub source_library_ids: Option<&'a [i64]>,
    pub pinned_item_ids: &'a [i64],
    pub max_items: Option<i32>,
    pub auto_refresh_hours: i32,
    pub enabled: bool,
}

#[derive(Debug, Clone)]
pub struct LocalMatches {
    pub total: i32,
    pub matched: i32,
    pub versions: Option<Vec<i64>>,
}

#[derive(Debug, Clone)]
pub struct UpdateExternalList<'a> {
    pub local_matches: Option<LocalMatches>,
    pub name: &'a str,
    pub provider: &'a str,
    pub source_url: &'a str,
    pub source_list_id: &'a str,
    pub output_mode: &'a str,
    pub show_missing_items: bool,
    pub collection_type: &'a str,
    pub source_library_ids: Option<&'a [i64]>,
    pub pinned_item_ids: &'a [i64],
    pub max_items: Option<i32>,
    pub auto_refresh_hours: i32,
    pub enabled: bool,
}

impl UpdateExternalList<'_> {
    fn source_changed(&self, existing: &ExternalListRow) -> bool {
        self.provider != existing.provider
            || self.source_url != existing.source_url
            || self.source_list_id != existing.source_list_id
    }
}

query_result! {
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
        pub enriched_language: Option<String>,
    }

    #[derive(Debug, PartialEq, FromQueryResult)]
    struct ListItemFields;
}

#[derive(FromQueryResult)]
struct ExistingItemSnapshot {
    id: i64,
    #[sea_orm(nested)]
    item: ListItemFields,
}

struct ListItemChanges {
    remove: Vec<i64>,
    insert: Vec<(Option<i64>, ListItemFields)>,
}

query_result! {
    #[derive(Debug)]
    pub struct ExternalListAccess {
        pub output_mode: String,
        pub target_library_id: Option<i64>,
        pub target_collection_id: Option<i64>,
        pub show_missing_items: bool,
        pub collection_type: String,
        pub max_items: Option<i32>,
        pub has_synced: bool,
        pub source_library_ids: Option<Vec<i64>>,
        pub pinned_item_ids: Vec<i64>,
    }

    #[derive(FromQueryResult)]
    struct ExternalListAccessQueryRow;
}

fn list_row(
    ListSnapshot {
        model,
        source_library_ids,
        pinned_item_ids,
    }: ListSnapshot,
) -> DbResult<ExternalListRow> {
    validate_limits(model.max_items, model.auto_refresh_hours)?;
    Ok(ExternalListRow {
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
    })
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
        enriched_language: model.enriched_language,
        updated_at: model.updated_at.into(),
    }
}

pub async fn get_all(pool: &PgPool) -> DbResult<Vec<ExternalListRow>> {
    let rows = list_query()
        .order_by_asc(Col::CreatedAt)
        .order_by_asc(Col::Id)
        .into_model::<ListSnapshot>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    rows.into_iter().map(list_row).collect()
}

pub async fn get_by_id(pool: &PgPool, id: i64) -> DbResult<Option<ExternalListRow>> {
    scope::load(&orm_db(pool), id).await
}

pub async fn get_by_target_library_id(
    pool: &PgPool,
    library_id: i64,
) -> DbResult<Option<ExternalListRow>> {
    Ok(get_by_target_library_ids(pool, &[library_id]).await?.pop())
}

pub async fn get_by_target_library_ids(
    pool: &PgPool,
    library_ids: &[i64],
) -> DbResult<Vec<ExternalListRow>> {
    get_by_targets(pool, Col::TargetLibraryId, library_ids).await
}

pub async fn get_by_target_collection_id(
    pool: &PgPool,
    collection_id: i64,
) -> DbResult<Option<ExternalListRow>> {
    Ok(get_by_target_collection_ids(pool, &[collection_id])
        .await?
        .pop())
}

pub async fn get_by_target_collection_ids(
    pool: &PgPool,
    collection_ids: &[i64],
) -> DbResult<Vec<ExternalListRow>> {
    get_by_targets(pool, Col::TargetCollectionId, collection_ids).await
}

async fn get_by_targets(pool: &PgPool, target: Col, ids: &[i64]) -> DbResult<Vec<ExternalListRow>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = list_query()
        .filter(col_in_scope(target, ids.iter().copied()))
        .into_model::<ListSnapshot>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    rows.into_iter().map(list_row).collect()
}

/// Bind the list at insertion so a concurrent adoption cannot observe a partial target.
pub async fn insert_with_collection(
    pool: &PgPool,
    input: &NewExternalList<'_>,
    adopt_id: Option<i64>,
    overview: Option<&str>,
    update_overview: bool,
) -> DbResult<(ExternalListRow, i64)> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let scope =
        ListScope::resolve(&tx, input.source_library_ids, input.pinned_item_ids, &[]).await?;
    let external = collections::ManagedCollection::External;
    let id = if let Some(id) = adopt_id {
        external
            .adopt(&tx, id, input.name, overview, update_overview)
            .await?;
        id
    } else {
        external.create(&tx, None, input.name, overview).await?
    };
    let mut bound = input.clone();
    bound.target_library_id = None;
    bound.target_collection_id = Some(id);
    let row = insert_on(&tx, &bound, scope).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok((row, id))
}

async fn insert_on(
    conn: &sea_orm::DatabaseTransaction,
    input: &NewExternalList<'_>,
    scope: ListScope,
) -> DbResult<ExternalListRow> {
    validate_limits(input.max_items, input.auto_refresh_hours)?;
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
        source_scope: Set(scope.mode()),
        max_items: Set(input.max_items),
        auto_refresh_hours: Set(input.auto_refresh_hours),
        enabled: Set(input.enabled),
        ..Default::default()
    })
    .exec_with_returning(conn)
    .await
    .map_err(orm_err)?;
    scope.save(conn, row.id, None).await?;
    scope::load(conn, row.id).await?.ok_or_else(missing_list)
}

fn resolve_enrichment_language(
    incoming: Option<&str>,
    matched: Option<&str>,
) -> (Option<String>, bool) {
    match (non_empty_opt(incoming), non_empty_opt(matched)) {
        (Some(incoming_l), Some(prev_l)) if incoming_l.eq_ignore_ascii_case(&prev_l) => {
            // Preserve exact stored casing on case-insensitive match to keep xmin stable.
            (Some(prev_l), true)
        }
        (Some(incoming_l), _) => (Some(incoming_l), false),
        (None, None) => (None, true),
        (None, Some(_)) => (None, false),
    }
}

fn apply_same_source_status_patch(
    existing: &ExternalListRow,
    input: &UpdateExternalList<'_>,
    patch: &mut external_lists::ActiveModel,
) {
    if let Some(counts) = &input.local_matches {
        patch.total_entries = Set(counts.total);
        patch.matched_entries = Set(counts.matched);
    }
    let widened = same_source_widens_scope(existing, input.collection_type, input.max_items);
    // Local selection, display and scheduling edits do not change the upstream request
    // identity. due_at computes the next run from the current interval.
    if !is_permanent_sync_error(existing)
        && widened
        && input.enabled
        && input.auto_refresh_hours > 0
    {
        patch.last_sync_status = Set("pending".into());
    }
}

async fn update_and_reset_on(
    tx: &sea_orm::DatabaseTransaction,
    existing: &ExternalListRow,
    input: &UpdateExternalList<'_>,
    source_changed: bool,
    scope: ListScope,
    target_changed: bool,
) -> DbResult<ExternalListRow> {
    validate_limits(input.max_items, input.auto_refresh_hours)?;
    if source_changed && input.local_matches.is_some() {
        return Err(crate::DbError::Conflict(
            "Cannot reuse entries from the previous list source".into(),
        ));
    }
    let id = existing.id;
    let mut patch = external_lists::ActiveModel {
        name: Set(input.name.to_owned()),
        provider: Set(input.provider.to_owned()),
        source_url: Set(input.source_url.to_owned()),
        source_list_id: Set(input.source_list_id.to_owned()),
        output_mode: Set(input.output_mode.to_owned()),
        show_missing_items: Set(input.show_missing_items),
        collection_type: Set(input.collection_type.to_owned()),
        source_scope: Set(scope.mode()),
        max_items: Set(input.max_items),
        auto_refresh_hours: Set(input.auto_refresh_hours),
        enabled: Set(input.enabled),
        ..Default::default()
    };
    let selection_changed = scope
        .save(tx, id, Some((existing, input.pinned_item_ids)))
        .await?;
    if source_changed {
        recovery::reset_list(tx, id).await?;
        patch.last_synced_at = Set(None);
        patch.last_sync_status = Set("pending".into());
        patch.last_error = Set(None);
        patch.total_entries = Set(0);
        patch.matched_entries = Set(0);
        ExternalListItems::delete_many()
            .filter(ItemCol::ListId.eq(id))
            .exec(tx)
            .await
            .map_err(orm_err)?;
    } else {
        apply_same_source_status_patch(existing, input, &mut patch);
    }
    update_on(tx, existing, patch, target_changed || selection_changed).await
}

/// All callers have locked and reloaded the parent. Related rows that changed
/// independently (membership, pins, sources) also advance its modification time.
async fn update_on(
    tx: &sea_orm::DatabaseTransaction,
    current: &ExternalListRow,
    patch: external_lists::ActiveModel,
    related_changed: bool,
) -> DbResult<ExternalListRow> {
    let mut update = ExternalLists::update_many()
        .filter(Col::Id.eq(current.id))
        .set(patch);
    if !related_changed {
        crate::orm::require_changed_fields(sea_orm::QueryTrait::query(&mut update));
    }
    let updated = update
        .col_expr(Col::UpdatedAt, Expr::current_timestamp())
        .exec(tx)
        .await
        .map_err(orm_err)?;
    if updated.rows_affected == 0 {
        return Ok(current.clone());
    }
    scope::load(tx, current.id).await?.ok_or_else(missing_list)
}

fn missing_list() -> crate::error::DbError {
    orm_err(DbErr::RecordNotFound("external list".into()))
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
) -> ListItemChanges {
    let mut by_tmdb: HashMap<(&str, &str), usize> = HashMap::with_capacity(existing.len());
    let mut by_imdb: HashMap<(&str, String), usize> = HashMap::with_capacity(existing.len());

    // Match title-only entries by the same key used for upstream deduplication.
    let mut by_title = HashMap::new();
    for (idx, stored) in existing.iter().enumerate() {
        let row = &stored.item;
        if row.tmdb_id.is_none() && row.imdb_id.is_none() {
            by_title
                .entry((row.media_type.as_str(), row.title.to_lowercase()))
                .or_insert(idx);
        }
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
    let mut remove = Vec::new();
    let mut insert = Vec::new();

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
            .or_else(|| {
                if item.tmdb_id.is_some() || item.imdb_id.is_some() {
                    return None;
                }
                by_title
                    .get(&(item.media_type.as_str(), item.title.to_lowercase()))
                    .copied()
                    .filter(|&idx| !used_ids.contains(&existing[idx].id))
            })
            .map(|idx| &existing[idx]);

        let preserved_id = matched.map(|row| {
            used_ids.insert(row.id);
            row.id
        });
        // An IMDb alias may preserve the public item ID across a TMDB correction,
        // but text and artwork belong to the original detail lookup.
        let matched =
            matched
                .map(|row| &row.item)
                .filter(|row| match (&item.tmdb_id, &row.tmdb_id) {
                    (Some(new), Some(old)) => new.trim() == old.trim(),
                    _ => true,
                });
        let (enriched_language, allow_text_fallback) = resolve_enrichment_language(
            item.enriched_language.as_deref(),
            matched.and_then(|row| row.enriched_language.as_deref()),
        );
        let overview = non_empty_opt(item.overview.as_deref());
        // Validate the incoming pair before considering any stored fallback.
        let enriched_language =
            enriched_language.filter(|_| !item.title.trim().is_empty() && overview.is_some());
        let overview = overview.or_else(|| {
            allow_text_fallback
                .then(|| matched.and_then(|row| non_empty_opt(row.overview.as_deref())))
                .flatten()
        });
        let poster_url = non_empty_opt(item.poster_url.as_deref())
            .or_else(|| matched.and_then(|row| non_empty_opt(row.poster_url.as_deref())));
        let backdrop_url = non_empty_opt(item.backdrop_url.as_deref())
            .or_else(|| matched.and_then(|row| non_empty_opt(row.backdrop_url.as_deref())));
        let genres = if has_non_empty_json_array(&item.genres) {
            item.genres.clone()
        } else if allow_text_fallback
            && let Some(row) = matched.filter(|row| has_non_empty_json_array(&row.genres))
        {
            row.genres.clone()
        } else if item.genres.is_array() {
            item.genres.clone()
        } else {
            serde_json::json!([])
        };

        let next = ListItemFields {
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
            enriched_language,
        };
        if matched == Some(&next) {
            continue;
        }
        remove.extend(preserved_id);
        insert.push((preserved_id, next));
    }

    remove.extend(
        existing
            .iter()
            .filter(|row| !used_ids.contains(&row.id))
            .map(|row| row.id),
    );
    ListItemChanges { remove, insert }
}

/// Atomically replace all entries of an external list while preserving stable
/// `external_list_items.id` values and previously enriched metadata fields for
/// matching `(media_type, tmdb_id)` or `(media_type, imdb_id)` entries.
async fn replace_items_on(
    tx: &sea_orm::DatabaseTransaction,
    list_id: i64,
    items: &[UpsertExternalListItem],
) -> DbResult<()> {
    // All writers already hold the parent list lock. Avoid dirtying unchanged
    // child pages with FOR UPDATE locks during periodic refresh.
    let existing = ordered_items(&[list_id])
        .into_model::<ExistingItemSnapshot>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    let changes = prepare_replacement_items(&existing, items);
    // Free all changed positions before inserting any replacements, including
    // cycles that cross chunk boundaries. Untouched rows retain their xmin.
    if !changes.remove.is_empty() {
        ExternalListItems::delete_many()
            .filter(ItemCol::ListId.eq(list_id))
            .filter(col_eq_any(ItemCol::Id, changes.remove))
            .exec(tx)
            .await
            .map_err(orm_err)?;
    }

    // Each INSERT has one column list. Omit id for every fresh row so the public
    // media sequence supplies it, even when the incoming list interleaves both kinds.
    let (preserved, fresh): (Vec<_>, Vec<_>) =
        changes.insert.into_iter().partition(|(id, _)| id.is_some());
    for group in [preserved, fresh] {
        let mut rows = group.into_iter();
        while rows.len() > 0 {
            let models = rows.by_ref().take(INSERT_CHUNK_SIZE).map(|(id, item)| {
                external_list_items::ActiveModel {
                    id: id.map_or(NotSet, Set),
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
                    enriched_language: Set(item.enriched_language),
                    ..Default::default()
                }
            });
            ExternalListItems::insert_many(models)
                .exec_without_returning(tx)
                .await
                .map_err(orm_err)?;
        }
    }
    Ok(())
}

fn ordered_items(list_ids: &[i64]) -> Select<ExternalListItems> {
    ExternalListItems::find()
        .filter(col_in_scope(ItemCol::ListId, list_ids.iter().copied()))
        .order_by_asc(ItemCol::ListId)
        .order_by_asc(ItemCol::Position)
        .order_by_asc(ItemCol::Id)
}

pub async fn list_items(pool: &PgPool, list_id: i64) -> DbResult<Vec<ExternalListItemRow>> {
    let rows = ordered_items(&[list_id])
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(item_row).collect())
}

/// Fetch only the missing titles selected for display. The caller owns rank order.
pub async fn list_items_by_ids(
    pool: &PgPool,
    list_id: i64,
    ids: Vec<i64>,
) -> DbResult<Vec<ExternalListItemRow>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = ExternalListItems::find()
        .filter(ItemCol::ListId.eq(list_id))
        .filter(col_eq_any(ItemCol::Id, ids))
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(item_row).collect())
}

struct JoinedExternalListItemRow {
    hours: i32,
    item: ExternalListItemRow,
    access: ExternalListAccess,
}

impl FromQueryResult for JoinedExternalListItemRow {
    fn from_query_result(row: &QueryResult, prefix: &str) -> Result<Self, DbErr> {
        Ok(Self {
            hours: row.try_get(prefix, "auto_refresh_hours")?,
            item: item_row(external_list_items::Model::from_query_result(row, prefix)?),
            access: ExternalListAccessQueryRow::from_query_result(row, prefix)?.into(),
        })
    }
}

pub async fn get_item_by_id(
    pool: &PgPool,
    item_id: i64,
) -> DbResult<Option<(ExternalListItemRow, ExternalListAccess)>> {
    let row = ExternalListItems::find_by_id(item_id)
        .inner_join(ExternalLists)
        .columns([
            Col::OutputMode,
            Col::TargetLibraryId,
            Col::TargetCollectionId,
            Col::ShowMissingItems,
            Col::CollectionType,
            Col::MaxItems,
            Col::AutoRefreshHours,
        ])
        .column_as(
            Expr::col((ExternalLists, Col::LastSyncedAt)).is_not_null(),
            "has_synced",
        )
        .column_as(scope::source_ids(), "source_library_ids")
        .column_as(scope::pin_ids(), "pinned_item_ids")
        .into_model::<JoinedExternalListItemRow>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    row.map(|row| {
        validate_limits(row.access.max_items, row.hours)?;
        Ok((row.item, row.access))
    })
    .transpose()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalMatchTarget {
    pub content_id: i64,
    pub entity_id: i64,
    pub version_id: i64,
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct ExternalListItemStub {
        pub id: i64,
        pub list_id: i64,
        pub position: i32,
        pub media_type: String,
        pub tmdb_id: Option<String>,
        pub imdb_id: Option<String>,
    }

    #[derive(DerivePartialModel)]
    #[sea_orm(entity = "ExternalListItems")]
    struct ExternalListItemStubQueryRow;
}

pub async fn list_item_stubs(pool: &PgPool, list_id: i64) -> DbResult<Vec<ExternalListItemStub>> {
    list_item_stubs_for_lists(pool, &[list_id]).await
}

pub async fn list_item_stubs_for_lists(
    pool: &PgPool,
    list_ids: &[i64],
) -> DbResult<Vec<ExternalListItemStub>> {
    if list_ids.is_empty() {
        return Ok(Vec::new());
    }
    ordered_items(list_ids)
        .into_partial_model::<ExternalListItemStubQueryRow>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

query_result! {
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct PinnedMatchTarget {
        pub library_id: i64,
        pub content_id: i64,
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
) -> DbResult<Vec<PinnedMatchTarget>> {
    visible_pins(
        &orm_db(pool),
        pinned_ids,
        allowed_library_ids,
        collection_type,
        policy,
    )
    .await
}

async fn visible_pins(
    conn: &impl ConnectionTrait,
    pinned_ids: &[i64],
    allowed_library_ids: &[i64],
    collection_type: &str,
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<PinnedMatchTarget>> {
    if pinned_ids.is_empty() || allowed_library_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = MediaVersions::find()
        .select_only()
        .column_as(VerCol::Id, "version_id")
        .column_as(EntCol::Id, "entity_id")
        .column_as(EntCol::Type, "media_type")
        .columns([EntCol::LibraryId, EntCol::ContentId])
        .join(JoinType::InnerJoin, VerRel::MediaEntities.def())
        .filter(col_eq_any(VerCol::Id, pinned_ids.to_vec()))
        .filter(col_in_scope(
            EntCol::LibraryId,
            allowed_library_ids.iter().copied(),
        ))
        .filter(seaorm_visibility_condition("media_entities", policy));
    match collection_type.trim().to_ascii_lowercase().as_str() {
        "movies" => query = query.filter(EntCol::Type.eq("Movie")),
        "tvshows" => query = query.filter(EntCol::Type.eq("Series")),
        _ => query = query.filter(EntCol::Type.is_in(["Movie", "Series"])),
    }
    let rows = query
        .into_model::<PinnedMatchTargetQueryRow>()
        .all(conn)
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

type ProviderKey = (String, String);
type ProviderTargets = HashMap<ProviderKey, Vec<(i64, LocalMatchTarget)>>;

async fn query_indexed_provider_targets(
    pool: &PgPool,
    provider_lower: &str,
    external_ids_lower: &[String],
    allowed_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<ProviderTargets> {
    if external_ids_lower.is_empty() || allowed_library_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let query = MediaEntities::find()
        .join(JoinType::InnerJoin, ProviderRel::MediaEntities.def().rev())
        .filter(
            Expr::col((MediaEntities, EntCol::Type)).equals((ProviderIds, ProviderCol::MediaType)),
        )
        .filter(col_in_scope(
            ProviderCol::LibraryId,
            allowed_library_ids.iter().copied(),
        ))
        .filter(ProviderCol::Provider.eq(provider_lower));
    let external_id = Expr::col((ProviderIds, ProviderCol::ExternalId));
    let rows = query
        .select_only()
        .column(EntCol::Type)
        .column_as(external_id.clone(), "external_id")
        .columns([
            EntCol::LibraryId,
            EntCol::ContentId,
            EntCol::Id,
            EntCol::PrimaryVersionId,
        ])
        .filter(col_in_scope(
            EntCol::LibraryId,
            allowed_library_ids.iter().copied(),
        ))
        .filter(EntCol::PrimaryVersionId.is_not_null())
        .filter(external_id.eq(PgFunc::any(external_ids_lower.to_vec())))
        .filter(seaorm_visibility_condition("media_entities", policy))
        .order_by_asc(EntCol::PrimaryVersionId)
        .into_tuple::<(String, String, i64, i64, i64, i64)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    let mut out = ProviderTargets::with_capacity(rows.len());
    for (media_type, external_id, library_id, content_id, entity_id, version_id) in rows {
        out.entry((media_type, external_id)).or_default().push((
            library_id,
            LocalMatchTarget {
                content_id,
                entity_id,
                version_id,
            },
        ));
    }
    Ok(out)
}

pub trait MatchEntry {
    fn match_key(&self) -> (i64, &str, Option<&str>, Option<&str>);
}

// Position is unique per list. Before publication it is the stable key for
// matching a provider response without exposing uncommitted database IDs.
impl MatchEntry for UpsertExternalListItem {
    fn match_key(&self) -> (i64, &str, Option<&str>, Option<&str>) {
        (
            self.position.into(),
            &self.media_type,
            self.tmdb_id.as_deref(),
            self.imdb_id.as_deref(),
        )
    }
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

async fn provider_targets(
    pool: &PgPool,
    provider: &'static str,
    keys: &HashSet<ProviderKey>,
    libraries: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<ProviderTargets> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }
    let ids: Vec<_> = keys
        .iter()
        .map(|(_, id)| id.clone())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    query_indexed_provider_targets(pool, provider, &ids, libraries, policy).await
}

pub async fn match_items_to_local_targets(
    pool: &PgPool,
    entries: &[impl MatchEntry + Sync],
    allowed_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<HashMap<i64, LocalMatchTarget>> {
    match_scoped_items_to_local_targets(
        pool,
        entries.iter().map(|entry| (entry, None)),
        allowed_library_ids,
        policy,
    )
    .await
}

/// Match one batch of ranked entries. A page can include several charts with
/// different sources, so choose the first visible copy within each chart before
/// considering its IMDb fallback. Persisted item IDs are unique across lists.
pub async fn match_scoped_items_to_local_targets<'a, T: MatchEntry + Sync + 'a>(
    pool: &PgPool,
    entries: impl IntoIterator<Item = (&'a T, Option<&'a [i64]>)>,
    allowed_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<HashMap<i64, LocalMatchTarget>> {
    if allowed_library_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let keys: Vec<_> = entries
        .into_iter()
        .map(|(entry, scope)| {
            let (id, kind, tmdb, imdb) = entry.match_key();
            let key = |raw| normalized_non_empty_lower(raw).map(|id| (kind.to_owned(), id));
            (id, scope, [key(tmdb), key(imdb)])
        })
        .collect();
    let mut matched = HashMap::new();
    for (index, provider) in ["tmdb", "imdb"].into_iter().enumerate() {
        let wanted = keys
            .iter()
            .filter(|(id, _, _)| !matched.contains_key(id))
            .filter_map(|(_, _, ids)| ids[index].clone())
            .collect();
        let targets =
            provider_targets(pool, provider, &wanted, allowed_library_ids, policy).await?;
        for (id, scope, ids) in &keys {
            if matched.contains_key(id) {
                continue;
            }
            if let Some((_, target)) = ids[index]
                .as_ref()
                .and_then(|key| targets.get(key))
                .and_then(|copies| {
                    copies
                        .iter()
                        .find(|(library, _)| scope.is_none_or(|ids| ids.contains(library)))
                })
            {
                matched.insert(*id, *target);
            }
        }
    }
    Ok(matched)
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
) -> DbResult<(HashSet<(String, String)>, HashSet<(String, String)>)> {
    if allowed_library_ids.is_empty() {
        return Ok((HashSet::new(), HashSet::new()));
    }

    async fn matched_keys(
        pool: &PgPool,
        libraries: &[i64],
        provider: &'static str,
        pairs: &[ProviderKey],
    ) -> DbResult<HashSet<ProviderKey>> {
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

// Include corrupt rows even when a negative interval would otherwise make them invisible.
fn scheduled_or_invalid(eligible: Condition) -> Condition {
    Condition::any()
        .add(eligible)
        .add(Col::AutoRefreshHours.lt(0))
        .add(Col::AutoRefreshHours.gt(MAX_REFRESH_HOURS))
        .add(Col::MaxItems.lte(0))
        .add(Col::MaxItems.gt(MAX_EXTERNAL_LIST_CAP))
}

fn scheduled() -> Condition {
    Condition::all()
        .add(Col::Enabled.eq(true))
        .add(Col::AutoRefreshHours.gt(0))
}

fn permanent_error() -> Condition {
    Condition::all()
        .add(Col::LastSyncStatus.eq("error"))
        .add(Expr::cust_with_values(
            "strpos(coalesce(last_error, ''), $1) = 1",
            [PERMANENT_ERROR_PREFIX],
        ))
}

fn due_at(now: DateTime<Utc>) -> Condition {
    scheduled().add(permanent_error().not()).add(
        Condition::any()
            .add(Col::LastSyncedAt.is_null())
            .add(Col::LastSyncStatus.eq("pending"))
            .add(Expr::cust_with_values(
                "last_synced_at <= $1::timestamptz - make_interval(hours => auto_refresh_hours)",
                [now],
            )),
    )
}

pub async fn due_ids(pool: &PgPool, now: DateTime<Utc>) -> DbResult<Vec<i64>> {
    let rows = ExternalLists::find()
        .select_only()
        .columns([Col::Id, Col::MaxItems, Col::AutoRefreshHours])
        .filter(scheduled_or_invalid(due_at(now)))
        .order_by_with_nulls(Col::LastSyncedAt, Order::Asc, NullOrdering::First)
        .order_by_asc(Col::Id)
        .into_tuple::<(i64, Option<i32>, i32)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    rows.into_iter()
        .map(|(id, max_items, hours)| {
            validate_limits(max_items, hours)?;
            Ok(id)
        })
        .collect()
}

pub async fn clear_permanent_sync_errors(
    pool: &PgPool,
    providers: Option<&[&str]>,
) -> DbResult<u64> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let count = clear_permanent_sync_errors_on(&tx, providers).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(count)
}

async fn clear_permanent_sync_errors_on(
    tx: &sea_orm::DatabaseTransaction,
    providers: Option<&[&str]>,
) -> DbResult<u64> {
    let mut update = ExternalLists::update_many()
        .col_expr(Col::LastSyncStatus, Expr::val("pending"))
        .col_expr(Col::LastError, Expr::val(Option::<String>::None))
        .filter(permanent_error());
    if let Some(providers) = providers {
        if providers.is_empty() {
            return Ok(0);
        }
        let values: Vec<String> = providers.iter().map(|p| (*p).to_owned()).collect();
        update = update.filter(Col::Provider.is_in(values));
    }
    let rows = update.exec_with_returning(tx).await.map_err(orm_err)?;
    for row in &rows {
        recovery::write_failure(tx, row.id, None).await?;
    }
    Ok(rows.len() as u64)
}

pub async fn get_if_due(
    pool: &PgPool,
    id: i64,
    now: DateTime<Utc>,
) -> DbResult<Option<ExternalListRow>> {
    scheduled_list(pool, id, due_at(now)).await
}

/// A corrected credential can recover immediately, even when the last
/// successful sync was recent. Recheck the fingerprint under the list guard.
pub async fn get_failed_scheduled_list(
    pool: &PgPool,
    id: i64,
) -> DbResult<Option<ExternalListRow>> {
    scheduled_list(pool, id, scheduled().add(permanent_error())).await
}

async fn scheduled_list(
    pool: &PgPool,
    id: i64,
    eligibility: Condition,
) -> DbResult<Option<ExternalListRow>> {
    list_query()
        .filter(Col::Id.eq(id))
        .filter(scheduled_or_invalid(eligibility))
        .into_model::<ListSnapshot>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?
        .map(list_row)
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn persisted_limits_are_never_clamped_or_disabled() -> DbResult<()> {
        for cap in [None, Some(1), Some(500)] {
            for hours in [0, 1, 720] {
                validate_limits(cap, hours)?;
            }
        }
        for (cap, hours) in [
            (Some(-1), 1),
            (Some(0), 0),
            (Some(501), 720),
            (None, -1),
            (None, 721),
        ] {
            assert!(matches!(
                validate_limits(cap, hours),
                Err(crate::DbError::ValidationError(_))
            ));
        }
        Ok(())
    }

    #[test]
    fn prepare_replacement_items_preserves_ids_and_enriched_fields_without_reuse() {
        let existing = vec![
            ExistingItemSnapshot {
                id: 1001,
                item: ListItemFields {
                    position: 1,
                    title: "Old title".into(),
                    original_title: None,
                    production_year: Some(1994),
                    community_rating: None,
                    media_type: "Movie".into(),
                    tmdb_id: Some("278".into()),
                    imdb_id: Some("tt0111161".into()),
                    overview: Some("已缓存的中文简介".into()),
                    poster_url: Some("https://image.tmdb.org/t/p/w500/p1.jpg".into()),
                    backdrop_url: Some("https://image.tmdb.org/t/p/w1280/b1.jpg".into()),
                    genres: json!(["剧情", "犯罪"]),
                    enriched_language: None,
                },
            },
            ExistingItemSnapshot {
                id: 1002,
                item: ListItemFields {
                    position: 2,
                    title: "Breaking Bad".into(),
                    original_title: None,
                    production_year: None,
                    community_rating: None,
                    media_type: "Series".into(),
                    tmdb_id: None,
                    imdb_id: Some("tt0903747".into()),
                    overview: Some("毒师简介".into()),
                    poster_url: Some("https://image.tmdb.org/t/p/w500/p2.jpg".into()),
                    backdrop_url: None,
                    genres: json!(["剧情"]),
                    enriched_language: None,
                },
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
                enriched_language: None,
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
                enriched_language: None,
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
                enriched_language: None,
            },
        ];

        let changes = prepare_replacement_items(&existing, &incoming);
        assert_eq!(changes.remove, [1001, 1002]);
        let prepared = changes.insert;
        assert_eq!(prepared.len(), 3);

        assert_eq!(prepared[0].0, Some(1001));
        assert_eq!(prepared[0].1.overview.as_deref(), Some("已缓存的中文简介"));
        assert_eq!(
            prepared[0].1.poster_url.as_deref(),
            Some("https://image.tmdb.org/t/p/w500/p1.jpg")
        );
        assert_eq!(
            prepared[0].1.backdrop_url.as_deref(),
            Some("https://image.tmdb.org/t/p/w1280/b1.jpg")
        );
        assert_eq!(prepared[0].1.genres, json!(["剧情", "犯罪"]));

        assert_eq!(prepared[1].0, Some(1002));
        assert_eq!(prepared[1].1.overview.as_deref(), Some("新简介"));
        assert_eq!(
            prepared[1].1.poster_url.as_deref(),
            Some("https://image.tmdb.org/t/p/w500/p2.jpg")
        );
        assert_eq!(
            prepared[1].1.backdrop_url.as_deref(),
            Some("https://image.tmdb.org/t/p/w1280/b2.jpg")
        );
        assert_eq!(prepared[1].1.genres, json!(["犯罪"]));

        assert_eq!(prepared[2].0, None);
    }

    #[test]
    fn newly_localized_records_never_inherit_unverified_text() {
        assert_eq!(
            resolve_enrichment_language(Some("zh-CN"), None),
            (Some("zh-CN".into()), false)
        );
        assert!(!resolve_enrichment_language(Some("zh-CN"), Some("en")).1);
    }

    #[test]
    fn prepare_replacement_items_respects_enriched_language_provenance_and_xmin_idempotence() {
        let existing = vec![ExistingItemSnapshot {
            id: 2001,
            item: ListItemFields {
                position: 1,
                media_type: "Movie".into(),
                title: "沙丘2".into(),
                original_title: Some("Dune: Part Two".into()),
                production_year: Some(2024),
                overview: Some("中文简介".into()),
                community_rating: Some(8.6),
                tmdb_id: Some("693134".into()),
                imdb_id: Some("tt15239678".into()),
                poster_url: Some("https://image.tmdb.org/t/p/w500/dune.jpg".into()),
                backdrop_url: None,
                genres: json!(["科幻", "冒险"]),
                enriched_language: Some("zh-CN".into()),
            },
        }];

        // Same language (case-insensitive) with identical fields keeps row untouched (no delete/reinsert).
        let unchanged = vec![UpsertExternalListItem {
            position: 1,
            media_type: "Movie".into(),
            title: "沙丘2".into(),
            original_title: Some("Dune: Part Two".into()),
            production_year: Some(2024),
            overview: Some("中文简介".into()),
            community_rating: Some(8.6),
            tmdb_id: Some("693134".into()),
            imdb_id: Some("tt15239678".into()),
            poster_url: Some("https://image.tmdb.org/t/p/w500/dune.jpg".into()),
            backdrop_url: None,
            genres: json!(["科幻", "冒险"]),
            enriched_language: Some("ZH-CN".into()),
        }];
        let same_changes = prepare_replacement_items(&existing, &unchanged);
        assert!(same_changes.remove.is_empty());
        assert!(same_changes.insert.is_empty());

        // Switching language to en-US with empty overview/genres must NOT backfill old zh-CN text.
        let switched = vec![UpsertExternalListItem {
            position: 1,
            media_type: "Movie".into(),
            title: "Dune: Part Two".into(),
            original_title: Some("Dune: Part Two".into()),
            production_year: Some(2024),
            overview: None,
            community_rating: Some(8.6),
            tmdb_id: Some("693134".into()),
            imdb_id: Some("tt15239678".into()),
            poster_url: None,
            backdrop_url: None,
            genres: json!([]),
            enriched_language: Some("en-US".into()),
        }];
        let switched_changes = prepare_replacement_items(&existing, &switched);
        assert_eq!(switched_changes.remove, [2001]);
        assert_eq!(switched_changes.insert.len(), 1);
        let (preserved_id, fields) = &switched_changes.insert[0];
        assert_eq!(*preserved_id, Some(2001));
        assert_eq!(fields.enriched_language, None);
        assert_eq!(fields.overview, None);
        assert_eq!(fields.genres, json!([]));
        assert_eq!(
            fields.poster_url.as_deref(),
            Some("https://image.tmdb.org/t/p/w500/dune.jpg")
        );

        // Unenriched incoming after language change must NOT carry forward stale zh-CN provenance.
        let unenriched = vec![UpsertExternalListItem {
            enriched_language: None,
            ..switched[0].clone()
        }];
        let unenriched_changes = prepare_replacement_items(&existing, &unenriched);
        assert_eq!(unenriched_changes.insert[0].1.enriched_language, None);
        assert_eq!(unenriched_changes.insert[0].1.overview, None);

        let mut partial = unchanged;
        partial[0].title = "New title".into();
        partial[0].overview = None;
        let changes = prepare_replacement_items(&existing, &partial);
        assert_eq!(changes.insert[0].1.enriched_language, None);

        let mut unknown = existing;
        unknown[0].item.enriched_language = None;
        let changes = prepare_replacement_items(&unknown, &switched);
        assert_eq!(changes.insert[0].1.overview, None);
        assert_eq!(changes.insert[0].1.enriched_language, None);
    }

    #[test]
    fn same_source_widens_scope_and_permanent_error_detection_are_exact() {
        let now = Utc::now();
        let make_row =
            |collection_type: &str, max_items: Option<i32>, total_entries: i32| ExternalListRow {
                id: 1,
                name: "Chart".into(),
                provider: "mdblist".into(),
                source_url: "https://mdblist.com/lists/u/s/json".into(),
                source_list_id: String::new(),
                output_mode: "collection".into(),
                target_library_id: None,
                target_collection_id: Some(10),
                show_missing_items: false,
                collection_type: collection_type.into(),
                source_library_ids: None,
                pinned_item_ids: vec![],
                max_items,
                auto_refresh_hours: 24,
                enabled: true,
                last_synced_at: Some(now),
                last_sync_status: "ok".into(),
                last_error: None,
                total_entries,
                matched_entries: 0,
                created_at: now,
                updated_at: now,
            };

        let movies_10 = make_row("movies", Some(10), 10);
        assert!(same_source_widens_scope(&movies_10, "tvshows", Some(10)));
        assert!(same_source_widens_scope(&movies_10, "mixed", Some(10)));
        assert!(same_source_widens_scope(&movies_10, "movies", Some(25)));
        assert!(same_source_widens_scope(&movies_10, "movies", None));
        assert!(!same_source_widens_scope(&movies_10, "movies", Some(10)));
        assert!(!same_source_widens_scope(&movies_10, "movies", Some(5)));

        let mixed_uncapped = make_row("mixed", None, 3);
        assert!(!same_source_widens_scope(&mixed_uncapped, "movies", None));
        let mixed_capped = make_row("mixed", Some(10), 10);
        assert!(same_source_widens_scope(&mixed_capped, "movies", Some(10)));

        let mut unsynced = make_row("movies", Some(10), 0);
        unsynced.last_synced_at = None;
        assert!(!same_source_widens_scope(&unsynced, "mixed", None));

        let mut perm = make_row("movies", None, 0);
        perm.last_sync_status = "error".into();
        perm.last_error = Some(format!("{PERMANENT_ERROR_PREFIX}HTTP 401"));
        assert!(is_permanent_sync_error(&perm));
        let mut input = UpdateExternalList {
            name: "Renamed",
            auto_refresh_hours: 1,
            show_missing_items: true,
            provider: &perm.provider,
            source_url: &perm.source_url,
            source_list_id: "",
            output_mode: "collection",
            local_matches: None,
            collection_type: "mixed",
            source_library_ids: None,
            pinned_item_ids: &[],
            max_items: None,
            enabled: true,
        };
        let mut patch = external_lists::ActiveModel::default();
        assert!(!input.source_changed(&perm));
        apply_same_source_status_patch(&perm, &input, &mut patch);
        assert_eq!(patch.last_sync_status, NotSet);
        assert_eq!(patch.last_error, NotSet);
        input.source_url = "https://example.org/other";
        assert!(input.source_changed(&perm));

        let mut transient = make_row("movies", None, 0);
        transient.last_sync_status = "error".into();
        transient.last_error = Some("MDBList 返回错误: \"source unavailable\"".into());
        assert!(!is_permanent_sync_error(&transient));
    }
}
