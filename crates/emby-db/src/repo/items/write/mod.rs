//! Media entity/version insertion, metadata & media-info updates, and deletion.

pub(super) mod archive;
mod insertion;
pub use insertion::*;
mod migration;
pub use migration::*;
mod metadata;
pub use metadata::*;
mod streams;
pub use streams::*;
mod chapters;
pub use chapters::*;
mod paths;
pub use paths::*;
mod hierarchy;
pub use hierarchy::*;
mod scan;
pub use scan::*;
mod deletion;
pub use deletion::*;

use std::collections::{HashMap, HashSet};
use std::path::Path;

use crate::error::{DbError, DbResult};
use crate::repo::NEXT_MODIFIED;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbErr, EntityTrait, ExprTrait, QueryFilter,
    QueryOrder, QuerySelect, TransactionTrait,
    sea_query::{Expr, LockType, Query, SelectStatement, UnionType},
};
use serde_json::Value as JsonValue;
use uuid::Uuid;

use super::version_locks::{
    lock_catalog, lock_item_for_edit, lock_item_rows, pin_version_libraries,
};
use crate::{
    PgPool,
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids,
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    orm::{col_eq_any, fetch_values, orm_db, orm_err, require_changed_fields},
    repo::{
        search_index::entity_search_and_sort_keys,
        user_data_key::{
            self, EntityUserDataKeys, KeySyncExtra, KeySyncMode, lock_udk_scopes_advisory_orm,
            sync_locked_entities_user_data_keys_orm,
        },
    },
};

pub(super) fn normalized_community_rating(value: Option<f32>) -> Option<f32> {
    value.filter(|value| value.is_finite() && (0.0..=10.0).contains(value))
}

const STRIPPED_ENTITY_EXTRA_KEYS: [&str; 17] = [
    "LockData",
    "TmdbCollectionId",
    "TmdbCollectionName",
    "StrmTarget",
    "IntroStartTicks",
    "IntroEndTicks",
    "CreditsStartTicks",
    "SeriesPrimaryImageItemId",
    "SeriesPrimaryImageTag",
    "ParentPrimaryImageItemId",
    "ParentPrimaryImageTag",
    "ParentThumbItemId",
    "ParentThumbImageTag",
    "ParentLogoItemId",
    "ParentLogoImageTag",
    "ParentBackdropItemId",
    "ParentBackdropImageTags",
];

struct ExtractedInsertFields {
    entity_extra_data: JsonValue,
    version_extra_data: JsonValue,
    is_locked: bool,
    tmdb_collection_id: Option<String>,
    tmdb_collection_name: Option<String>,
    strm_target: Option<String>,
    intro_start_ticks: Option<i64>,
    intro_end_ticks: Option<i64>,
    credits_start_ticks: Option<i64>,
}

fn non_empty_trimmed(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn extract_insert_fields(row: &MediaItemInsert) -> ExtractedInsertFields {
    let mut entity_extra_data = if row.extra_data.is_object() {
        row.extra_data.clone()
    } else {
        serde_json::json!({})
    };
    let mut is_locked = row.is_locked;
    let mut tmdb_collection_id = non_empty_trimmed(row.tmdb_collection_id.as_deref());
    let mut tmdb_collection_name = non_empty_trimmed(row.tmdb_collection_name.as_deref());
    let mut strm_target = non_empty_trimmed(row.strm_target.as_deref());

    if let Some(obj) = entity_extra_data.as_object_mut() {
        if let Some(v) = obj.remove("LockData").and_then(|v| v.as_bool()) {
            is_locked = is_locked || v;
        }
        if let Some(v) = obj
            .remove("TmdbCollectionId")
            .and_then(|v| v.as_str().map(str::to_string))
            && tmdb_collection_id.is_none()
        {
            tmdb_collection_id = non_empty_trimmed(Some(&v));
        }
        if let Some(v) = obj
            .remove("TmdbCollectionName")
            .and_then(|v| v.as_str().map(str::to_string))
            && tmdb_collection_name.is_none()
        {
            tmdb_collection_name = non_empty_trimmed(Some(&v));
        }
        if let Some(v) = obj
            .remove("StrmTarget")
            .and_then(|v| v.as_str().map(str::to_string))
            && strm_target.is_none()
        {
            strm_target = non_empty_trimmed(Some(&v));
        }
        for key in STRIPPED_ENTITY_EXTRA_KEYS {
            obj.remove(key);
        }
    }

    let (intro_start_ticks, intro_end_ticks, credits_start_ticks) =
        extract_skip_marker_ticks(&row.chapters);

    let mut version_extra_data = serde_json::json!({});
    if !row.is_synthetic
        && let Some(marker) = entity_extra_data
            .get("LinlangEmbyImport")
            .filter(|m| m.is_object())
    {
        version_extra_data["LinlangEmbyImport"] = marker.clone();
    }
    ExtractedInsertFields {
        entity_extra_data,
        version_extra_data,
        is_locked,
        tmdb_collection_id,
        tmdb_collection_name,
        strm_target,
        intro_start_ticks,
        intro_end_ticks,
        credits_start_ticks,
    }
}

fn version_entity(version_id: i64) -> SelectStatement {
    Query::select()
        .column(VerCol::EntityId)
        .from(MediaVersions)
        .and_where(VerCol::Id.eq(version_id))
        .take()
}

fn unnumbered_episodes(season_id: i64) -> Expr {
    // Keep the Episode predicate literal for the partial season index.
    Expr::col((MediaEntities, EntCol::Type))
        .eq(Expr::Constant("Episode".into()))
        .and(EntCol::TvParentId.in_subquery(version_entity(season_id)))
        .and(EntCol::ObservedSeasonNumber.is_null())
        .and(Expr::col((MediaEntities, EntCol::IsLocked)).not())
}

/// Only requested for a previously unnumbered synthetic season.
#[derive(Clone, Copy, Debug)]
pub struct SeasonNumber {
    pub series_id: i64,
    pub season_id: i64,
    pub number: i32,
}

impl super::lookup::MigrationSeasonTarget {
    pub async fn supply_number(self, pool: &PgPool, series_id: i64, number: i32) -> DbResult<Self> {
        let tx = orm_db(pool).begin().await.map_err(orm_err)?;
        let request = SeasonNumber {
            series_id,
            season_id: self.id,
            number,
        };
        let plan = request.plan(&tx).await?;
        if let Some(ids) = &plan.providers {
            lock_udk_scopes_advisory_orm(
                &tx,
                &user_data_key::cross_library_scopes_for_provider_ids("Series", ids),
            )
            .await?;
        }
        pin_version_libraries(&tx, &plan.ids, None).await?;
        lock_item_rows(&tx, &plan.ids, &[], &[], LockType::NoKeyUpdate).await?;
        let (result, _) = request.apply(&tx, &plan, None).await?;
        tx.commit().await.map_err(orm_err)?;
        Ok(result)
    }
}

#[derive(Default)]
struct SeasonPlan {
    ids: Vec<i64>,
    providers: Option<JsonValue>,
}

impl SeasonPlan {
    async fn prepare(tx: &DatabaseTransaction, request: Option<SeasonNumber>) -> DbResult<Self> {
        match request {
            Some(request) => request.plan(tx).await,
            None => Ok(Self::default()),
        }
    }

    async fn reconcile(
        &self,
        tx: &DatabaseTransaction,
        request: Option<SeasonNumber>,
        editing: Option<i64>,
    ) -> DbResult<Option<SeasonNumber>> {
        let Some(request) = request else {
            return Ok(None);
        };
        let (season, changed) = request.apply(tx, self, editing).await?;
        if season.index_number != Some(request.number) {
            return Err(DbError::Conflict(
                "Season number changed during import".into(),
            ));
        }
        Ok(changed.then_some(request))
    }
}

impl SeasonNumber {
    fn candidates(self, include_fields: bool) -> SelectStatement {
        let mut query = Query::select();
        query
            .column((MediaVersions, VerCol::Id))
            .from(MediaVersions)
            .inner_join(
                MediaEntities,
                Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)),
            );
        if include_fields {
            query
                .column((MediaVersions, VerCol::EntityId))
                .column((MediaEntities, EntCol::LockedFields));
        }
        let mut children = query.clone();
        children.and_where(unnumbered_episodes(self.season_id));
        query
            .and_where(VerCol::Id.is_in([self.season_id, self.series_id]))
            .union(UnionType::All, children)
            .take()
    }

    async fn plan(self, tx: &DatabaseTransaction) -> DbResult<SeasonPlan> {
        Ok(SeasonPlan {
            ids: fetch_values(tx, &self.candidates(false)).await?,
            providers: series_providers(tx, Some(self.series_id)).await?,
        })
    }

    // The caller includes these versions in the child's ordered catalog lock
    // pass. Never acquire advisory locks after the child has been locked.
    async fn apply(
        self,
        tx: &DatabaseTransaction,
        plan: &SeasonPlan,
        editing: Option<i64>,
    ) -> DbResult<(super::lookup::MigrationSeasonTarget, bool)> {
        use emby_core::metadata_fields::field_locked;
        let Self {
            series_id, number, ..
        } = self;
        let current = fetch_values::<(i64, i64, JsonValue)>(tx, &self.candidates(true)).await?;
        if plan.providers != series_providers(tx, Some(series_id)).await?
            || plan.ids.iter().collect::<HashSet<_>>()
                != current.iter().map(|row| &row.0).collect::<HashSet<_>>()
        {
            return Err(DbError::Conflict(
                "Season membership changed during number reconciliation".into(),
            ));
        }
        let mut season_locked = false;
        let mut children = Vec::new();
        for (id, entity, fields) in current {
            let fields = decode_locked_fields(&fields)?;
            if id == self.season_id {
                season_locked = field_locked(&fields, "IndexNumber");
            } else if id != series_id
                && Some(entity) != editing
                && !field_locked(&fields, "ParentIndexNumber")
            {
                // The edited child gets its final coordinates and keys from
                // the metadata writer. Never publish an alias for its old span.
                children.push(entity);
            }
        }

        let mut synthetic = version_entity(self.season_id);
        synthetic.and_where(Expr::col(VerCol::IsSynthetic));
        let season = EntCol::Id
            .in_subquery(synthetic)
            .and(EntCol::Type.eq("Season"))
            .and(EntCol::TvParentId.in_subquery(version_entity(series_id)));
        let update = Query::update()
            .table(MediaEntities)
            .value(EntCol::IndexNumber, number)
            .and_where(season.clone())
            .and_where(EntCol::IndexNumber.is_null())
            .and_where(Expr::col(EntCol::IsLocked).not())
            .returning_col(EntCol::Id)
            .take();
        let (effective_number, numbered) =
            if !season_locked && let Some(row) = tx.query_one(&update).await.map_err(orm_err)? {
                let season_id: i64 = row.try_get_by_index(0).map_err(orm_err)?;
                let mut changed = vec![season_id];
                if !children.is_empty() {
                    let update = Query::update()
                        .table(MediaEntities)
                        .value(EntCol::ObservedSeasonNumber, number)
                        .and_where(col_eq_any(EntCol::Id, children))
                        .and_where(unnumbered_episodes(self.season_id))
                        .returning_col(EntCol::Id)
                        .take();
                    for row in tx.query_all(&update).await.map_err(orm_err)? {
                        changed.push(row.try_get_by_index(0).map_err(orm_err)?);
                    }
                }
                sync_locked_entities_user_data_keys_orm(
                    tx,
                    &changed,
                    &KeySyncExtra::default(),
                    KeySyncMode::Enrich,
                )
                .await?;
                (number, true)
            } else {
                // A locked parent retains its catalog. A concurrently assigned
                // number wins over the incoming hint.
                let existing = MediaEntities::find()
                    .select_only()
                    .column(EntCol::IndexNumber)
                    .filter(season)
                    .into_tuple::<Option<i32>>()
                    .one(tx)
                    .await
                    .map_err(orm_err)?
                    .ok_or_else(|| orm_err(DbErr::RecordNotFound("synthetic season".into())))?
                    .unwrap_or(number);
                (existing, false)
            };

        Ok((
            super::lookup::MigrationSeasonTarget {
                id: self.season_id,
                index_number: Some(effective_number),
            },
            numbered,
        ))
    }
}

fn merge_entity_extra_data(
    existing: &JsonValue,
    patch: Option<&JsonValue>,
    strip_keys: &[&str],
) -> JsonValue {
    let mut obj = existing.as_object().cloned().unwrap_or_default();
    for key in strip_keys {
        obj.remove(*key);
    }
    if let Some(patch_obj) = patch.and_then(JsonValue::as_object) {
        for (key, value) in patch_obj {
            obj.insert(key.clone(), value.clone());
        }
    }
    JsonValue::Object(obj)
}

async fn version_reset_scope(
    tx: &sea_orm::DatabaseTransaction,
    item_ids: &[i64],
) -> DbResult<(Vec<i64>, Vec<i64>, Vec<i64>)> {
    let query = Query::select()
        .distinct()
        .column((MediaEntities, EntCol::Id))
        .column((MediaEntities, EntCol::Type))
        .from(MediaVersions)
        .inner_join(
            MediaEntities,
            Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)),
        )
        .and_where(col_eq_any(VerCol::Id, item_ids.to_vec()))
        .order_by((MediaEntities, EntCol::Id), sea_orm::Order::Asc)
        .take();
    let rows = fetch_values::<(i64, String)>(tx, &query).await?;
    let targets: Vec<_> = rows.iter().map(|(id, _)| *id).collect();
    let series: Vec<_> = rows
        .into_iter()
        .filter_map(|(id, kind)| (kind == "Series").then_some(id))
        .collect();
    if series.is_empty() {
        return Ok((targets.clone(), Vec::new(), targets));
    }
    let mut affected =
        fetch_values::<i64>(tx, &super::hierarchy::tv_descendant_ids(&series)).await?;
    affected.extend_from_slice(&targets);
    affected.sort_unstable();
    affected.dedup();
    Ok((targets, series, affected))
}

async fn clear_reset_scrape_queue_rows(
    tx: &sea_orm::DatabaseTransaction,
    entity_ids: &[i64],
) -> DbResult<()> {
    use crate::entities::metadata_scrape_queue::{
        Column as QueueCol, Entity as MetadataScrapeQueue,
    };

    let reset_version_ids = MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .filter(col_eq_any(VerCol::EntityId, entity_ids.to_vec()))
        .order_by_asc(VerCol::Id)
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    if reset_version_ids.is_empty() {
        return Ok(());
    }
    let queued_ids = MetadataScrapeQueue::find()
        .select_only()
        .column(QueueCol::VersionId)
        .filter(col_eq_any(QueueCol::VersionId, reset_version_ids))
        .order_by_asc(QueueCol::VersionId)
        .lock_exclusive()
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    if !queued_ids.is_empty() {
        MetadataScrapeQueue::delete_many()
            .filter(col_eq_any(QueueCol::VersionId, queued_ids))
            .exec(tx)
            .await
            .map_err(orm_err)?;
    }
    Ok(())
}

/// Reset scraped metadata columns across all entities referenced by `item_ids`,
/// clearing `media_entity_provider_ids`, scrape state, obsolete queued scrapes,
/// and `remote_episode_catalog` for reset Series in the same transaction so
/// reset items do not retain phantom provider identities or stale scrape blocks.
pub async fn reset_metadata_fields_for_versions(pool: &PgPool, item_ids: &[i64]) -> DbResult<()> {
    if item_ids.is_empty() {
        return Ok(());
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    pin_version_libraries(&tx, item_ids, None).await?;
    let (entity_ids, series_ids, locked) = version_reset_scope(&tx, item_ids).await?;
    if entity_ids.is_empty() {
        return tx.commit().await.map_err(orm_err);
    }
    lock_catalog(&tx, item_ids, &[], &locked, &[]).await?;
    let (live, live_series, affected) = version_reset_scope(&tx, item_ids).await?;
    if live != entity_ids || live_series != series_ids || locked != affected {
        return Err(DbError::Conflict(
            "Hierarchy changed during metadata reset".into(),
        ));
    }
    use crate::entities::person_credits;
    person_credits::Entity::delete_many()
        .filter(col_eq_any(
            person_credits::Column::EntityId,
            entity_ids.clone(),
        ))
        .exec(&tx)
        .await
        .map_err(orm_err)?;
    media_entity_provider_ids::Entity::delete_many()
        .filter(col_eq_any(
            media_entity_provider_ids::Column::EntityId,
            entity_ids.clone(),
        ))
        .exec(&tx)
        .await
        .map_err(orm_err)?;
    if !series_ids.is_empty() {
        use crate::entities::remote_episode_catalog;
        remote_episode_catalog::Entity::delete_many()
            .filter(col_eq_any(
                remote_episode_catalog::Column::SeriesEntityId,
                series_ids,
            ))
            .exec(&tx)
            .await
            .map_err(orm_err)?;
    }
    clear_reset_scrape_queue_rows(&tx, &entity_ids).await?;
    let update = Query::update()
        .table(MediaEntities)
        .value(EntCol::Overview, None::<String>)
        .value(EntCol::Tagline, None::<String>)
        .value(EntCol::CommunityRating, None::<f32>)
        .value(EntCol::OfficialRating, None::<String>)
        .value(EntCol::TmdbCollectionId, None::<String>)
        .value(EntCol::TmdbCollectionName, None::<String>)
        .value(EntCol::Genres, serde_json::json!([]))
        .value(EntCol::Studios, serde_json::json!([]))
        .value(EntCol::Tags, serde_json::json!([]))
        .value(EntCol::ExternalUrls, serde_json::json!([]))
        .value(EntCol::RemoteTrailers, serde_json::json!([]))
        .value(EntCol::LockedFields, serde_json::json!([]))
        .value(EntCol::IsLocked, false)
        .value(EntCol::ScrapeStatus, None::<String>)
        .value(EntCol::ScrapeError, None::<String>)
        .value(
            EntCol::ScrapeAttemptedAt,
            None::<chrono::DateTime<chrono::Utc>>,
        )
        .value(
            EntCol::ScrapeNextRetryAt,
            None::<chrono::DateTime<chrono::Utc>>,
        )
        .value(EntCol::DateModified, Expr::current_timestamp())
        .and_where(col_eq_any(EntCol::Id, entity_ids))
        .take();
    tx.execute(&update).await.map_err(orm_err)?;
    sync_locked_entities_user_data_keys_orm(
        &tx,
        &locked,
        &KeySyncExtra::default(),
        KeySyncMode::Reidentify,
    )
    .await?;
    tx.commit().await.map_err(orm_err)
}

pub async fn set_item_public(pool: &PgPool, version_id: i64, is_public: bool) -> DbResult<bool> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let entity = lock_item_for_edit(&tx, version_id).await?;
    let changed = MediaEntities::update_many()
        .filter(EntCol::Id.eq(entity))
        .filter(Expr::cust_with_values(
            "extra_data->'IsPublic' IS DISTINCT FROM to_jsonb($1::boolean)",
            [is_public],
        ))
        .col_expr(
            EntCol::ExtraData,
            Expr::cust_with_values(
                "jsonb_set(extra_data, '{IsPublic}', to_jsonb($1::boolean), true)",
                [is_public],
            ),
        )
        .col_expr(EntCol::DateModified, Expr::cust(NEXT_MODIFIED))
        .exec(&tx)
        .await
        .map_err(orm_err)?
        .rows_affected
        > 0;
    tx.commit().await.map_err(orm_err)?;
    Ok(changed)
}

#[derive(Clone, Copy)]
pub enum TagAction {
    Add,
    Delete,
}

impl TagAction {
    fn apply(self, tags: &mut Vec<String>, input: &[String]) -> bool {
        let original_len = tags.len();
        let names = input
            .iter()
            .map(|tag| tag.trim())
            .filter(|tag| !tag.is_empty());
        match self {
            Self::Add => {
                let mut seen: HashSet<_> =
                    tags.iter().map(|tag| tag.trim().to_lowercase()).collect();
                tags.extend(
                    names
                        .filter(|tag| seen.insert(tag.to_lowercase()))
                        .map(str::to_owned),
                );
            }
            Self::Delete => {
                let remove: HashSet<_> = names.map(str::to_lowercase).collect();
                tags.retain(|tag| !remove.contains(&tag.trim().to_lowercase()));
            }
        }
        original_len != tags.len()
    }
}

/// Tag edits follow the version through a concurrent merge or split. Reuse
/// the same membership check as other metadata edits and read just this field.
pub async fn update_item_tags(
    pool: &PgPool,
    version_id: i64,
    action: TagAction,
    input: &[String],
) -> DbResult<bool> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let entity = lock_item_for_edit(&tx, version_id).await?;
    let stored = MediaEntities::find_by_id(entity)
        .select_only()
        .column(EntCol::Tags)
        .into_tuple::<JsonValue>()
        .one(&tx)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| DbError::NotFound(format!("Item {version_id} not found")))?;
    let mut tags: Vec<String> = serde_json::from_value(stored).map_err(|err| {
        DbError::InternalError(format!("Invalid tags on item {version_id}: {err}"))
    })?;
    let changed = action.apply(&mut tags, input);
    if changed {
        MediaEntities::update_many()
            .filter(EntCol::Id.eq(entity))
            .col_expr(EntCol::Tags, Expr::val(serde_json::json!(tags)))
            .col_expr(EntCol::DateModified, Expr::cust(NEXT_MODIFIED))
            .exec(&tx)
            .await
            .map_err(orm_err)?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(changed)
}

// Parameter structs
// ============================================================

#[derive(Debug)]
pub struct MediaItemInsert {
    pub name: String,
    pub original_title: Option<String>,
    pub sort_name: Option<String>,
    pub item_type: String,
    pub parent_id: Option<i64>,
    pub series_id: Option<i64>,
    pub season_id: Option<i64>,
    pub index_number: Option<i32>,
    pub index_number_end: Option<i32>,
    pub parent_index_number: Option<i32>,
    pub production_year: Option<i32>,
    pub community_rating: Option<f32>,
    pub official_rating: Option<String>,
    pub date_created: chrono::DateTime<chrono::Utc>,
    pub date_modified: Option<chrono::DateTime<chrono::Utc>>,
    pub premiere_date: Option<chrono::DateTime<chrono::Utc>>,
    pub end_date: Option<chrono::DateTime<chrono::Utc>>,
    pub run_time_ticks: Option<i64>,
    pub is_folder: bool,
    /// Non-playable Series/Season container that still has an Emby item ID.
    pub is_synthetic: bool,
    pub path: Option<String>,
    /// Scanner-confirmed release hint stored on the group. A directory alone
    /// is insufficient to choose a group or a shared content identity.
    pub source_group: Option<String>,
    pub library_id: i64,
    pub overview: Option<String>,
    pub tagline: Option<String>,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub average_frame_rate: Option<f32>,
    pub container: Option<String>,
    pub size: Option<i64>,
    pub media_sources: JsonValue,
    pub media_streams: JsonValue,
    pub provider_ids: JsonValue,
    pub people: JsonValue,
    pub genres: JsonValue,
    pub studios: JsonValue,
    pub tags: JsonValue,
    pub chapters: JsonValue,
    pub external_urls: JsonValue,
    pub remote_trailers: JsonValue,
    pub locked_fields: JsonValue,
    pub extra_data: JsonValue,
    pub is_locked: bool,
    pub tmdb_collection_id: Option<String>,
    pub tmdb_collection_name: Option<String>,
    pub strm_target: Option<String>,
}

// A new record may omit relations. JSON null is not an empty cast or
// provider map and must still be rejected when supplied explicitly.
impl Default for MediaItemInsert {
    fn default() -> Self {
        Self {
            name: String::new(),
            original_title: None,
            sort_name: None,
            item_type: String::new(),
            parent_id: None,
            series_id: None,
            season_id: None,
            index_number: None,
            index_number_end: None,
            parent_index_number: None,
            production_year: None,
            community_rating: None,
            official_rating: None,
            date_created: Default::default(),
            date_modified: None,
            premiere_date: None,
            end_date: None,
            run_time_ticks: None,
            is_folder: false,
            is_synthetic: false,
            path: None,
            source_group: None,
            library_id: 0,
            overview: None,
            tagline: None,
            video_codec: None,
            audio_codec: None,
            width: None,
            height: None,
            average_frame_rate: None,
            container: None,
            size: None,
            media_sources: serde_json::json!([]),
            media_streams: serde_json::json!([]),
            provider_ids: serde_json::json!({}),
            people: serde_json::json!([]),
            genres: serde_json::json!([]),
            studios: serde_json::json!([]),
            tags: serde_json::json!([]),
            chapters: serde_json::json!([]),
            external_urls: serde_json::json!([]),
            remote_trailers: serde_json::json!([]),
            locked_fields: serde_json::json!([]),
            extra_data: Default::default(),
            is_locked: false,
            tmdb_collection_id: None,
            tmdb_collection_name: None,
            strm_target: None,
        }
    }
}

pub(crate) fn decode_locked_fields(value: &JsonValue) -> DbResult<Vec<String>> {
    serde::Deserialize::deserialize(value)
        .map_err(|error| DbError::ValidationError(format!("Invalid LockedFields: {error}")))
}

#[derive(Debug, Default, Clone)]
pub struct MediaItemUpdate {
    pub name: Option<String>,
    pub original_title: Option<String>,
    pub clear_original_title: bool,
    pub sort_name: Option<String>,
    pub clear_sort_name: bool,
    pub overview: Option<String>,
    pub clear_overview: bool,
    pub tagline: Option<String>,
    pub clear_tagline: bool,
    pub production_year: Option<i32>,
    pub clear_production_year: bool,
    pub community_rating: Option<f32>,
    pub clear_community_rating: bool,
    pub official_rating: Option<String>,
    pub clear_official_rating: bool,
    pub premiere_date: Option<chrono::DateTime<chrono::Utc>>,
    pub clear_premiere_date: bool,
    pub end_date: Option<chrono::DateTime<chrono::Utc>>,
    pub clear_end_date: bool,
    pub run_time_ticks: Option<i64>,
    pub index_number: Option<i32>,
    pub index_number_end: Option<i32>,
    pub clear_index_number_end: bool,
    pub parent_index_number: Option<i32>,
    pub provider_ids: Option<JsonValue>,
    /// Manual edits replace the object. Provider refreshes merge by default.
    pub replace_provider_ids: bool,
    /// Clear `needs_confirmation` in the same commit when a manual edit
    /// genuinely changes validated trusted `ProviderIds`.
    pub clear_needs_confirmation_on_provider_change: bool,
    pub people: Option<JsonValue>,
    pub genres: Option<JsonValue>,
    pub studios: Option<JsonValue>,
    pub tags: Option<JsonValue>,
    pub external_urls: Option<JsonValue>,
    pub remote_trailers: Option<JsonValue>,
    pub locked_fields: Option<JsonValue>,
    pub extra_data: Option<JsonValue>,
    pub is_locked: Option<bool>,
    pub tmdb_collection_id: Option<String>,
    pub tmdb_collection_name: Option<String>,
}

#[cfg(test)]
mod tests {
    #[test]
    fn tag_edits_preserve_other_labels_and_report_real_changes_only() {
        use super::TagAction;
        let mut tags = vec![" Drama ".to_owned(), "偏好".into()];
        assert!(!TagAction::Add.apply(&mut tags, &["DRAMA".into(), "  ".into()]));
        assert!(TagAction::Add.apply(&mut tags, &[" SF ".into(), "sf".into()]));
        assert_eq!(tags, [" Drama ", "偏好", "SF"]);
        assert!(!TagAction::Delete.apply(&mut tags, &["missing".into()]));
        assert!(TagAction::Delete.apply(&mut tags, &[" drAMA".into()]));
        assert_eq!(tags, ["偏好", "SF"]);
    }

    use serde_json::json;

    use super::{reconcile_external_subtitle_streams, rewrite_directory_child_path};

    #[test]
    fn rewrite_directory_child_path_respects_directory_boundary() {
        assert_eq!(
            rewrite_directory_child_path(
                "/media/TV/ShowA/Season 01/S01E01.mkv",
                "/media/TV/ShowA",
                "/media/TV/ShowA (2020)"
            ),
            Some("/media/TV/ShowA (2020)/Season 01/S01E01.mkv".into())
        );
        assert_eq!(
            rewrite_directory_child_path("/media/TV/ShowA", "/media/TV/ShowA", "/media/TV/ShowB"),
            Some("/media/TV/ShowB".into())
        );
        assert_eq!(
            rewrite_directory_child_path(
                "/media/TV/ShowA2/S01E01.mkv",
                "/media/TV/ShowA",
                "/media/TV/ShowB"
            ),
            None
        );
    }

    #[test]
    fn subtitle_index_reservation_wraps_without_reusing_embedded_indices()
    -> Result<(), &'static str> {
        let embedded = json!([
            {"Type": "Video", "Index": 0},
            {"Type": "Audio", "Index": i64::MAX}
        ]);
        let subtitle =
            json!({"Type": "Subtitle", "IsExternal": true, "Path": "/m/a.srt", "Index": 0});
        let merged = super::merge_external_subtitles(&embedded, vec![subtitle.clone()]);
        assert_eq!(merged[2]["Index"], 1);
        let scanned = reconcile_external_subtitle_streams(
            embedded.as_array().ok_or("invalid fixture")?,
            &[subtitle],
            None,
        )
        .ok_or("missing subtitle reconciliation")?;
        assert_eq!(scanned[2]["Index"], 1);
        Ok(())
    }

    #[test]
    fn scanner_owns_only_explicit_external_siblings_and_reserves_managed_indices()
    -> Result<(), &'static str> {
        let root = Some(std::path::Path::new("/data/subtitles"));
        let external = |path: &str, index: i64| json!({"Type": "Subtitle", "IsExternal": true, "Path": path, "Index": index});
        let mut tagged = external("/old-data/imported.srt", 4);
        tagged["LinlangManaged"] = json!(true);
        let kept = vec![
            json!({"Type": "Subtitle", "IsExternal": false, "Path": "/m/movie.mkv", "Index": 0}),
            external("/data/subtitles/42/legacy.srt", 1),
            tagged,
        ];
        assert!(reconcile_external_subtitle_streams(&kept, &[], root).is_none());

        let mut existing = kept.clone();
        existing.push(external("/m/movie.fr.srt", 4));
        let unchanged_paths = [external("/m/movie.fr.srt", 0)];
        let repaired = reconcile_external_subtitle_streams(&existing, &unchanged_paths, root)
            .ok_or("missing subtitle reconciliation")?;
        assert!(repaired.starts_with(&kept));
        assert_eq!(repaired[3]["Index"], 5);

        existing.push(external("/data/subtitles-other/stale.srt", 5));
        let desired = vec![
            external("/m/movie.en.srt", 0),
            external("/m/movie.fr.srt", 1),
            external("/m/movie.en.srt", 2),
        ];
        let result = reconcile_external_subtitle_streams(&existing, &desired, root)
            .ok_or("missing subtitle reconciliation")?;
        assert!(result.starts_with(&kept));
        assert_eq!(result.len(), 5);
        assert_eq!(result[3], external("/m/movie.en.srt", 5));
        assert_eq!(result[4], external("/m/movie.fr.srt", 6));
        assert!(reconcile_external_subtitle_streams(&result, &desired, root).is_none());
        Ok(())
    }

    #[test]
    fn reconcile_external_subtitles_keeps_embedded_preserves_indices_and_drops_deleted()
    -> Result<(), &'static str> {
        let existing = vec![
            json!({"Index": 0, "Type": "Video", "Codec": "hevc"}),
            json!({"Index": 1, "Type": "Audio", "Codec": "aac"}),
            json!({"Index": 2, "Type": "Subtitle", "IsExternal": true, "Path": "/m/a.zh.srt"}),
            json!({"Index": 3, "Type": "Subtitle", "IsExternal": true, "Path": "/m/a.old.srt"}),
        ];

        // Identical external subtitles -> None (no DB write needed)
        let same = vec![
            json!({"Index": 0, "Type": "Subtitle", "IsExternal": true, "Path": "/m/a.zh.srt"}),
            json!({"Index": 1, "Type": "Subtitle", "IsExternal": true, "Path": "/m/a.old.srt"}),
        ];
        assert!(reconcile_external_subtitle_streams(&existing, &same, None).is_none());

        // Drop a.old.srt and add a.en.ass -> keeps embedded 0 & 1, preserves zh at 2, assigns 3 to en
        let next = vec![
            json!({"Index": 0, "Type": "Subtitle", "IsExternal": true, "Path": "/m/a.zh.srt"}),
            json!({"Index": 1, "Type": "Subtitle", "IsExternal": true, "Path": "/m/a.en.ass"}),
        ];
        let reconciled = reconcile_external_subtitle_streams(&existing, &next, None)
            .ok_or("missing subtitle reconciliation")?;
        assert_eq!(reconciled.len(), 4);
        assert_eq!(reconciled[0]["Type"], "Video");
        assert_eq!(reconciled[1]["Type"], "Audio");
        assert_eq!(reconciled[2]["Path"], "/m/a.zh.srt");
        assert_eq!(reconciled[2]["Index"], 2);
        assert_eq!(reconciled[3]["Path"], "/m/a.en.ass");
        assert_eq!(reconciled[3]["Index"], 3);
        Ok(())
    }

    #[test]
    fn physical_import_marker_is_copied_without_leaking_other_entity_fields() {
        let marker = json!({"ServerId":"s","ItemId":"hd"});
        let row = super::MediaItemInsert {
            extra_data: json!({"LinlangEmbyImport":marker,"SeriesName":"Series"}),
            ..Default::default()
        };
        let physical = super::extract_insert_fields(&row);
        assert_eq!(physical.entity_extra_data, row.extra_data);
        assert_eq!(
            physical.version_extra_data,
            json!({"LinlangEmbyImport":marker})
        );
        let folder = super::MediaItemInsert {
            is_synthetic: true,
            ..row
        };
        let synthetic = super::extract_insert_fields(&folder);
        assert_eq!(synthetic.entity_extra_data, folder.extra_data);
        assert_eq!(synthetic.version_extra_data, json!({}));
    }

    #[test]
    fn merge_entity_extra_data_strips_managed_keys_and_handles_non_objects() {
        use super::merge_entity_extra_data;

        assert_eq!(
            merge_entity_extra_data(
                &json!({"ParsedName": "Show", "SeriesName": "Old", "SeasonName": "S1"}),
                Some(&json!({"SeriesName": "New"})),
                &["SeriesName", "SeasonName"],
            ),
            json!({"ParsedName": "Show", "SeriesName": "New"})
        );
        assert_eq!(
            merge_entity_extra_data(&json!(null), Some(&json!({"IsPublic": true})), &[]),
            json!({"IsPublic": true})
        );
    }
}
