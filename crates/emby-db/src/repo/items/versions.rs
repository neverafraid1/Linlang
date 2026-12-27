//! Canonical entity identity resolution, presentation grouping, and hierarchy merging.
//!
//! # Global Lock Hierarchy
//! Every write transaction touching `media_versions`, `media_presentations`,
//! `media_entities`, and content-addressed user/curation tables MUST obey this
//! strict total order to prevent AB-BA deadlocks (including PostgreSQL's
//! implicit foreign-key `FOR KEY SHARE` locks):
//! 1. Transaction-scoped advisory locks (strictly BEFORE any row locks):
//!    - 1a: `source-group:{library_id}:{item_type}:{source_group}`
//!    - 1b: `presentation:{presentation_id}` (ascending ID order if multiple)
//!    - 1c: `{library_id}:{item_type}:{provider}:{external_id}` (ascending order)
//!    - 1d: `udk:{scope}` cross-library key scopes (ascending order, Enrich only)
//! 2. Row locks strictly bottom-up, ascending by `id`:
//!    - Replacement inserts take `FOR KEY SHARE` on the library before 2a
//!      to serialize with library deletion and its cascading writes.
//!    - 2a: `media_versions` (`ORDER BY id`, including FK parent/series/season
//!      version rows with `FOR SHARE` alongside mutated versions with `FOR UPDATE`)
//!    - 2b: `media_presentations` (`ORDER BY id FOR UPDATE`)
//!    - 2c: `media_entities` (`ORDER BY id FOR UPDATE` or `FOR SHARE`)
//! 3. Content-addressed state & container tables, strictly AFTER Tier 2:
//!    - 3a: `users` (`ORDER BY id FOR KEY SHARE`) ->
//!      `user_item_data` (`ORDER BY user_id, data_key COLLATE "C" FOR UPDATE`)
//!    - 3b: `collections` (`ORDER BY id`) -> `collection_items` (`ORDER BY collection_id, data_key`)
//!    - 3c: `playlists` (`ORDER BY id`) -> `playlist_items` (`ORDER BY playlist_id, entry_id`)

use std::collections::{HashMap, HashSet};

use emby_core::error::{AppError, AppResult};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, DbBackend, DbErr, EntityTrait,
    ExprTrait, FromQueryResult, JoinType, Order, QueryFilter, QueryOrder, QuerySelect,
    RelationTrait, TransactionTrait,
    sea_query::{Expr, NullOrdering, OnConflict, Query},
};
use serde_json::Value as JsonValue;

use super::version_locks as locks;
use crate::{
    PgPool,
    entities::{
        images,
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids::{Column as ProviderCol, Entity as Providers},
        media_presentations::{Column as PresCol, Entity as Presentations},
        media_versions::{Column as VerCol, Entity as MediaVersions, Relation as VerRel},
        remote_episode_catalog::{Column as CatalogCol, Entity as Catalog},
    },
    orm::{col_eq_any, orm_db, orm_err},
    repo::user_data_key::{self, KeySyncExtra, KeySyncMode},
};

/// Resolve a scraped identity without changing the local presentation boundary.
/// Matching metadata is shared by moving only the current presentation's
/// versions to the canonical entity; other directory groups remain intact.
pub(super) enum CanonicalResolution {
    Resolved(CanonicalVersion),
    /// A candidate target entity resolved before acquiring Tier 2c row locks
    /// vanished, changed provider identity, conflicted, shifted Episode
    /// coordinates, or changed presentation membership while waiting. Callers
    /// MUST roll back; normal updates retry cleanly while conditional attach
    /// returns `TargetChanged`.
    TargetChanged,
    /// Returned when `abort_if_source_locked` is enabled and the locked source
    /// entity has `is_locked = TRUE`.
    SourceLocked(i64),
}

type ExpectedTarget = (i64, Option<(i64, i32, i32)>);

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct CanonicalResolveOptions {
    pub(super) replace_provider_ids: bool,
    pub(super) write_provider_bindings: bool,
    pub(super) will_sync_key: bool,
    pub(super) expected_target: Option<ExpectedTarget>,
    pub(super) abort_if_source_locked: bool,
    pub(super) reset_before_identify: bool,
}

/// Bulk pre-mutation snapshot of already-locked `media_entities` rows and
/// their normalized `media_entity_provider_ids`, replacing fragmented per-field
/// queries (`is_locked`, `provider_ids`, `user_data_key`, identities, old keys).
#[derive(FromQueryResult)]
struct LockedEntitySnapshot {
    id: i64,
    item_type: String,
    is_locked: bool,
    provider_ids: JsonValue,
    user_data_key: String,
    series_id: Option<i64>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
    series_provider_ids: Option<JsonValue>,
    #[sea_orm(skip)]
    normalized_identities: Vec<(String, String)>,
}

impl LockedEntitySnapshot {
    fn has_provider_ids(&self) -> bool {
        self.provider_ids != serde_json::json!({})
    }

    fn trusted_identities(&self) -> Vec<(String, String)> {
        let mut combined = self.normalized_identities.clone();
        for pair in user_data_key::trusted_provider_pairs_from_json(&self.provider_ids) {
            if !combined.contains(&pair) {
                combined.push(pair);
            }
        }
        combined
    }

    fn all_user_data_keys(&self) -> HashSet<String> {
        let mut keys = HashSet::new();
        keys.insert(user_data_key::entity_fallback_key(self.id));
        keys.insert(self.user_data_key.clone());
        let derived = user_data_key::derive_entity_user_data_keys(
            self.id,
            &self.item_type,
            &self.provider_ids,
            self.series_provider_ids.as_ref(),
            self.parent_index_number,
            self.index_number,
        );
        keys.insert(derived.canonical_key);
        keys.extend(derived.alias_keys);
        keys
    }

    fn matches_episode_coords(&self, series: i64, season: i32, episode: i32) -> bool {
        self.item_type == "Episode"
            && self.series_id == Some(series)
            && self.parent_index_number == Some(season)
            && self.index_number == Some(episode)
    }
}

async fn load_locked_entity_snapshots(
    transaction: &DatabaseTransaction,
    entity_ids: &[i64],
) -> AppResult<HashMap<i64, LockedEntitySnapshot>> {
    let mut ids = entity_ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    if ids.is_empty() {
        return Ok(HashMap::new());
    }

    let query = Query::select()
        .columns(
            [
                EntCol::Id,
                EntCol::IsLocked,
                EntCol::ProviderIds,
                EntCol::UserDataKey,
                EntCol::SeriesId,
                EntCol::ParentIndexNumber,
                EntCol::IndexNumber,
            ]
            .map(|col| (MediaEntities, col)),
        )
        .expr_as(Expr::col((MediaEntities, EntCol::Type)), "item_type")
        .expr_as(
            Expr::col(("series", EntCol::ProviderIds)),
            "series_provider_ids",
        )
        .from(MediaEntities)
        .left_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::Id)).equals((MediaEntities, EntCol::SeriesId)),
        )
        .join_as(
            JoinType::LeftJoin,
            MediaEntities,
            "series",
            Expr::col(("series", EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(col_eq_any(EntCol::Id, ids.clone()))
        .take();
    let rows = LockedEntitySnapshot::find_by_statement(DbBackend::Postgres.build(&query))
        .all(transaction)
        .await
        .map_err(orm_err)?;
    let bindings = Providers::find()
        .select_only()
        .columns([
            ProviderCol::EntityId,
            ProviderCol::Provider,
            ProviderCol::ExternalId,
        ])
        .filter(col_eq_any(ProviderCol::EntityId, ids))
        .into_tuple::<(i64, String, String)>()
        .all(transaction)
        .await
        .map_err(orm_err)?;

    let mut snapshots: HashMap<_, _> = rows.into_iter().map(|row| (row.id, row)).collect();
    for (entity_id, provider, external_id) in bindings {
        if let Some(snapshot) = snapshots.get_mut(&entity_id) {
            snapshot.normalized_identities.push((provider, external_id));
        }
    }
    Ok(snapshots)
}

async fn entity_keys(tx: &DatabaseTransaction, ids: &[i64]) -> AppResult<Vec<String>> {
    MediaEntities::find()
        .select_only()
        .column(EntCol::UserDataKey)
        .filter(col_eq_any(EntCol::Id, ids.to_vec()))
        .into_tuple::<String>()
        .all(tx)
        .await
        .map_err(orm_err)
}

/// Acquire Tier 1d cross-library `user_data_key` advisory locks strictly BEFORE
/// any Tier 2 row locks, covering:
/// - incoming provider identities (including `TmdbSeries` and standalone `_id` keys),
/// - `current_entity_id` and `matching_entity_id`'s current keys,
/// - for `Series`: any non-fallback descendant keys (e.g. standalone `episode:tmdb_id:*`),
/// - for `Season`/`Episode`: the parent `Series`'s current `user_data_key`.
async fn acquire_udk_scopes_for_entity_in_tx(
    transaction: &DatabaseTransaction,
    current_entity_id: i64,
    matching_entity_id: Option<i64>,
    item_type: &str,
    provider_ids: Option<&JsonValue>,
) -> AppResult<()> {
    let mut udk_scopes = provider_ids
        .map(|pids| user_data_key::cross_library_scopes_for_provider_ids(item_type, pids))
        .unwrap_or_default();
    let mut key_probe_entities = vec![current_entity_id];
    if let Some(target_id) = matching_entity_id {
        key_probe_entities.push(target_id);
    }
    let mut probed_keys = entity_keys(transaction, &key_probe_entities).await?;
    let is_series = item_type.eq_ignore_ascii_case("Series");
    if is_series
        || item_type.eq_ignore_ascii_case("Season")
        || item_type.eq_ignore_ascii_case("Episode")
    {
        let mut relatives = Query::select();
        relatives.distinct().from(MediaEntities).inner_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::Id)).equals((MediaEntities, EntCol::SeriesId)),
        );
        let key = if is_series {
            relatives.and_where(col_eq_any(VerCol::EntityId, key_probe_entities));
            Expr::col((MediaEntities, EntCol::UserDataKey))
        } else {
            relatives
                .join_as(
                    JoinType::InnerJoin,
                    MediaEntities,
                    "series",
                    Expr::col(("series", EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
                )
                .and_where(col_eq_any(EntCol::Id, key_probe_entities));
            Expr::col(("series", EntCol::UserDataKey))
        };
        relatives
            .expr(key.clone())
            .and_where(key.not_like("entity:%"));
        for row in transaction.query_all(&relatives).await.map_err(orm_err)? {
            probed_keys.push(row.try_get_by_index(0).map_err(orm_err)?);
        }
    }

    for key in &probed_keys {
        if let Some(scope) = user_data_key::cross_library_key_lock_scope(key) {
            udk_scopes.push(scope);
        }
    }
    user_data_key::lock_udk_scopes_advisory_orm(transaction, &udk_scopes).await
}

/// Verify an external target entity after Tier 2c locks are acquired:
/// it must still exist, hold non-empty `provider_ids`, own at least one
/// matching incoming provider without stronger-provider conflicts, and (for
/// conditional Episode reuse) match expected coordinates on BOTH target and source.
#[allow(clippy::too_many_arguments)]
async fn verify_post_lock_target(
    transaction: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    identities: &[(String, String)],
    source: &LockedEntitySnapshot,
    target: &LockedEntitySnapshot,
    expected_target: Option<ExpectedTarget>,
) -> AppResult<bool> {
    // The initial provider lookup is only a plan. Series merges can reparent
    // either season while we wait for the two entity locks.
    if item_type == "Season" && source.series_id != target.series_id {
        return Ok(false);
    }
    if !target.has_provider_ids() {
        return Ok(false);
    }
    let mut positive_match = false;
    for (provider, external_id) in identities {
        let owns_match = target
            .normalized_identities
            .iter()
            .any(|(p, id)| p == provider && id == external_id);
        let owns_conflict = target
            .normalized_identities
            .iter()
            .any(|(p, id)| p == provider && id != external_id);
        if owns_conflict {
            // Conditional reuse (`expected_target.is_some()`) rejects ANY
            // conflicting provider (even weaker IMDb). Normal updates only
            // reject conflicts on providers stronger than the matched ID;
            // weaker conflicting providers are stripped by `bind_canonical_provider_ids`.
            if expected_target.is_some() || !positive_match {
                return Ok(false);
            }
            continue;
        }
        if !positive_match {
            let owner = provider_owner_tx(
                transaction,
                library_id,
                item_type,
                provider,
                external_id,
                Some(source.id),
            )
            .await?;
            if owner.is_some_and(|id| id != target.id) {
                return Ok(false);
            }
        }
        if owns_match {
            positive_match = true;
        }
    }
    if !positive_match {
        return Ok(false);
    }
    if let Some((_, Some((exp_series, exp_season, exp_ep)))) = expected_target
        && (!target.matches_episode_coords(exp_series, exp_season, exp_ep)
            || !source.matches_episode_coords(exp_series, exp_season, exp_ep))
    {
        return Ok(false);
    }
    Ok(true)
}

pub(super) async fn entity_shared_elsewhere(
    tx: &DatabaseTransaction,
    entity_id: i64,
    presentation_id: i64,
) -> AppResult<bool> {
    Ok(MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .filter(VerCol::EntityId.eq(entity_id))
        .filter(VerCol::PresentationId.ne(presentation_id))
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .is_some())
}

/// Detach or clear `current_entity_id` before re-binding or redirecting:
/// - If `split_multi_version_on_conflict` is true and the presentation has >1
///   version, split ONLY `version_id` into a singleton presentation.
/// - Otherwise, if `current_entity_id` is shared with other presentations,
///   detach the whole presentation onto a fresh provisional entity.
/// - Otherwise (unshared singleton), clear provider bindings in place so
///   existing artwork and unedited metadata stay intact.
async fn detach_or_clear_source_entity(
    transaction: &DatabaseTransaction,
    version_id: i64,
    presentation_id: i64,
    current_entity_id: i64,
    presentation_version_count: usize,
    split_multi_version_on_conflict: bool,
) -> AppResult<(i64, i64)> {
    if split_multi_version_on_conflict && presentation_version_count > 1 {
        return locks::split_version_into_singleton_presentation(
            transaction,
            version_id,
            presentation_id,
            current_entity_id,
        )
        .await;
    }

    if entity_shared_elsewhere(transaction, current_entity_id, presentation_id).await? {
        let provisional_entity_id =
            locks::create_provisional_entity(transaction, current_entity_id).await?;
        let _ = locks::move_presentation_to_entity(
            transaction,
            presentation_id,
            current_entity_id,
            provisional_entity_id,
        )
        .await?;
        return Ok((presentation_id, provisional_entity_id));
    }

    locks::clear_entity_provider_identity_tx(transaction, current_entity_id).await?;
    Ok((presentation_id, current_entity_id))
}

/// Matching a season requires the same parent series. Binding a provider
/// still checks the library-wide unique identity, even across series.
async fn provider_owner_tx(
    tx: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    provider: &str,
    external_id: &str,
    match_source: Option<i64>,
) -> AppResult<Option<i64>> {
    let mut query = Query::select();
    query
        .column((Providers, ProviderCol::EntityId))
        .from(Providers)
        .and_where(ProviderCol::LibraryId.eq(library_id))
        .and_where(ProviderCol::MediaType.eq(item_type))
        .and_where(ProviderCol::Provider.eq(provider))
        .and_where(ProviderCol::ExternalId.eq(external_id));
    if let Some(source) = match_source.filter(|_| item_type == "Season") {
        query
            .inner_join(
                MediaEntities,
                Expr::col((MediaEntities, EntCol::Id)).equals((Providers, ProviderCol::EntityId)),
            )
            .join_as(
                JoinType::InnerJoin,
                MediaEntities,
                "source",
                Expr::col(("source", EntCol::Id)).eq(source),
            )
            .and_where(Expr::cust_with_exprs(
                "$1 IS NOT DISTINCT FROM $2",
                [
                    Expr::col((MediaEntities, EntCol::SeriesId)),
                    Expr::col(("source", EntCol::SeriesId)),
                ],
            ));
    }
    tx.query_one(&query)
        .await
        .map_err(orm_err)?
        .map(|row| row.try_get_by_index(0))
        .transpose()
        .map_err(orm_err)
}

async fn provider_conflict_tx(
    tx: &DatabaseTransaction,
    entity_id: i64,
    provider: &str,
    external_id: &str,
) -> AppResult<bool> {
    Ok(Providers::find()
        .select_only()
        .column(ProviderCol::EntityId)
        .filter(ProviderCol::EntityId.eq(entity_id))
        .filter(ProviderCol::Provider.eq(provider))
        .filter(ProviderCol::ExternalId.ne(external_id))
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .is_some())
}

/// Persist non-conflicting normalized `media_entity_provider_ids` bindings for
/// `entity_id` and return the filtered `provider_ids` JSONB with any rejected
/// conflicting providers removed.
#[allow(clippy::too_many_arguments)]
async fn bind_canonical_provider_ids(
    transaction: &DatabaseTransaction,
    entity_id: i64,
    library_id: i64,
    item_type: &str,
    identities: Vec<(String, String)>,
    provider_ids: Option<&JsonValue>,
    replace_existing: bool,
    write_bindings: bool,
) -> AppResult<Option<JsonValue>> {
    let mut rejected_providers = HashSet::new();
    if write_bindings {
        if replace_existing {
            Providers::delete_many()
                .filter(ProviderCol::EntityId.eq(entity_id))
                .exec(transaction)
                .await
                .map_err(orm_err)?;
        }
        for (provider, external_id) in identities {
            let target_conflict =
                provider_conflict_tx(transaction, entity_id, &provider, &external_id).await?;
            if target_conflict {
                rejected_providers.insert(provider);
                continue;
            }
            let identity_owner = provider_owner_tx(
                transaction,
                library_id,
                item_type,
                &provider,
                &external_id,
                None,
            )
            .await?;
            if identity_owner.is_some_and(|owner| owner != entity_id) {
                rejected_providers.insert(provider);
                continue;
            }
            let mut insert = Query::insert();
            insert
                .into_table(Providers)
                .columns([
                    ProviderCol::EntityId,
                    ProviderCol::LibraryId,
                    ProviderCol::MediaType,
                    ProviderCol::Provider,
                    ProviderCol::ExternalId,
                ])
                .values([
                    Expr::val(entity_id),
                    Expr::val(library_id),
                    Expr::val(item_type),
                    Expr::val(provider),
                    Expr::val(external_id),
                ])
                .map_err(|err| AppError::InternalError(err.to_string()))?
                .on_conflict(OnConflict::new().do_nothing().to_owned());
            transaction.execute(&insert).await.map_err(orm_err)?;
        }
    }
    let mut canonical_provider_ids = provider_ids.cloned();
    if let Some(provider_ids) = canonical_provider_ids
        .as_mut()
        .and_then(JsonValue::as_object_mut)
    {
        provider_ids
            .retain(|provider, _| !rejected_providers.contains(&provider.to_ascii_lowercase()));
    }
    Ok(canonical_provider_ids)
}

async fn matching_provider_owner(
    transaction: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    source_id: i64,
    identities: &[(String, String)],
) -> AppResult<Option<i64>> {
    for (identity_index, (provider, external_id)) in identities.iter().enumerate() {
        let candidate = provider_owner_tx(
            transaction,
            library_id,
            item_type,
            provider,
            external_id,
            Some(source_id),
        )
        .await?;
        if let Some(candidate) = candidate {
            let mut compatible = true;
            for (stronger_provider, stronger_external_id) in
                identities.iter().take(identity_index + 1)
            {
                let conflict = provider_conflict_tx(
                    transaction,
                    candidate,
                    stronger_provider,
                    stronger_external_id,
                )
                .await?;
                if conflict {
                    compatible = false;
                    break;
                }
            }
            if compatible {
                return Ok(Some(candidate));
            }
        }
    }

    Ok(None)
}

struct CanonicalLockPlan<'a> {
    version_id: i64,
    presentation_id: i64,
    current_entity_id: i64,
    matching_entity_id: Option<i64>,
    target_synthetic_version_id: Option<i64>,
    item_type: &'a str,
    is_synthetic: bool,
    reset_before_identify: bool,
}

struct CanonicalLocks {
    presentation_size: usize,
    locked_entities: Vec<i64>,
    locked_descendant_entity_ids: Vec<i64>,
    source_series_child_entities: Vec<i64>,
}

async fn lock_canonical_rows(
    transaction: &DatabaseTransaction,
    plan: &CanonicalLockPlan<'_>,
) -> AppResult<Option<CanonicalLocks>> {
    let CanonicalLockPlan {
        version_id,
        presentation_id,
        current_entity_id,
        matching_entity_id,
        target_synthetic_version_id,
        item_type,
        is_synthetic,
        reset_before_identify,
    } = *plan;
    // Tier 2a: lock presentation siblings + target synthetic version +
    // (when resetting a Series atomically) descendant versions (`FOR UPDATE`)
    // alongside parent/series/season FK targets (`FOR SHARE`) in ascending ID order.
    // Moving the primary may promote a sibling in a different presentation.
    // Lock those candidates before the entity, so the deferred ownership FK
    // never has to wait on a reassignment holding a sibling at commit.
    let mut version_ids_to_update = MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .filter(VerCol::EntityId.eq(current_entity_id))
        .into_tuple::<i64>()
        .all(transaction)
        .await
        .map_err(orm_err)?;
    if let Some(target_id) = target_synthetic_version_id {
        version_ids_to_update.push(target_id);
    }
    if reset_before_identify && item_type == "Series" {
        let descendant_versions = MediaVersions::find()
            .select_only()
            .column(VerCol::Id)
            .join(JoinType::InnerJoin, VerRel::MediaEntities2.def())
            .filter(EntCol::SeriesId.eq(version_id))
            .filter(EntCol::Type.is_in(["Season", "Episode"]))
            .into_tuple::<i64>()
            .all(transaction)
            .await
            .map_err(orm_err)?;
        version_ids_to_update.extend(descendant_versions);
    }
    let parent_fk_versions = MediaEntities::find_by_id(current_entity_id)
        .select_only()
        .columns([EntCol::ParentId, EntCol::SeriesId, EntCol::SeasonId])
        .into_tuple::<(Option<i64>, Option<i64>, Option<i64>)>()
        .one(transaction)
        .await
        .map_err(orm_err)?;
    let share_only_versions: Vec<i64> = parent_fk_versions
        .into_iter()
        .flat_map(|(parent_id, series_id, season_id)| {
            [parent_id, series_id, season_id].into_iter().flatten()
        })
        .collect();
    let locked_versions = locks::lock_versions_ordered_mixed(
        transaction,
        &version_ids_to_update,
        &share_only_versions,
    )
    .await?;
    if let Some(target_id) = target_synthetic_version_id
        && !locked_versions.iter().any(|(id, _)| *id == target_id)
    {
        return Ok(None);
    }
    if !locked_versions.contains(&(version_id, presentation_id)) {
        return Ok(None);
    }
    let presentation_size = locked_versions
        .iter()
        .filter(|(_, pid)| *pid == presentation_id)
        .count();

    // Tier 2b -> 2c: lock presentations, then all participating entities in ascending ID order.
    let mut presentations_to_lock = vec![presentation_id];
    if reset_before_identify && item_type == "Series" {
        presentations_to_lock.extend(locked_versions.iter().map(|(_, pid)| *pid));
    }
    locks::lock_presentations_ordered(transaction, &presentations_to_lock).await?;
    let mut entities_to_lock = vec![current_entity_id];
    let mut locked_descendant_entity_ids = Vec::new();
    let mut source_series_child_entities = Vec::new();
    if let Some(target_entity_id) = matching_entity_id
        && target_entity_id != current_entity_id
    {
        entities_to_lock.push(target_entity_id);
        if is_synthetic && matches!(item_type, "Series" | "Season") {
            let child_entities = MediaEntities::find()
                .select_only()
                .column(EntCol::Id)
                .filter(
                    Condition::any()
                        .add(EntCol::ParentId.eq(version_id))
                        .add(EntCol::SeriesId.eq(version_id))
                        .add(EntCol::SeasonId.eq(version_id)),
                )
                .into_tuple::<i64>()
                .all(transaction)
                .await
                .map_err(orm_err)?;
            if item_type == "Series" {
                locked_descendant_entity_ids.extend(child_entities.iter().copied());
                source_series_child_entities.extend(child_entities.iter().copied());
            }
            entities_to_lock.extend(child_entities);
        }
    }
    if item_type == "Series" {
        let mut series_version_ids = vec![version_id];
        if let Some(target_id) = target_synthetic_version_id {
            series_version_ids.push(target_id);
        }
        let series_children = MediaEntities::find()
            .select_only()
            .column(EntCol::Id)
            .filter(col_eq_any(EntCol::SeriesId, series_version_ids))
            .filter(EntCol::Type.is_in(["Season", "Episode"]))
            .into_tuple::<i64>()
            .all(transaction)
            .await
            .map_err(orm_err)?;
        locked_descendant_entity_ids.extend(series_children.iter().copied());
        entities_to_lock.extend(series_children);
    }
    locked_descendant_entity_ids.sort_unstable();
    locked_descendant_entity_ids.dedup();
    source_series_child_entities.sort_unstable();
    source_series_child_entities.dedup();
    let locked_entities = locks::lock_entities_ordered(transaction, &entities_to_lock).await?;

    let locked_ids: Vec<_> = locked_versions.iter().map(|v| v.0).collect();
    if !locks::version_membership_locked(transaction, &[current_entity_id], &locked_ids).await? {
        return Ok(None);
    }
    let live = locks::required_entity_id_for_version_tx(transaction, version_id).await?;
    if live != current_entity_id {
        return Ok(None);
    }

    Ok(Some(CanonicalLocks {
        presentation_size,
        locked_entities,
        locked_descendant_entity_ids,
        source_series_child_entities,
    }))
}

pub(super) struct LockedReset {
    pub(super) transaction: DatabaseTransaction,
    pub(super) presentation_id: i64,
    pub(super) entity_id: i64,
    pub(super) descendant_ids: Vec<i64>,
}

/// A reset can detach the same presentation as a normal provider change.
pub(super) async fn lock_reset_source(pool: &PgPool, version_id: i64) -> AppResult<LockedReset> {
    let db = orm_db(pool);
    for _ in 0..4 {
        let transaction = db.begin().await.map_err(orm_err)?;
        let (presentation_id, _, item_type, is_synthetic) =
            locks::lock_version_scope_advisory(&transaction, version_id).await?;
        let entity_id = locks::required_entity_id_for_version_tx(&transaction, version_id).await?;
        let plan = CanonicalLockPlan {
            version_id,
            presentation_id,
            current_entity_id: entity_id,
            matching_entity_id: None,
            target_synthetic_version_id: None,
            item_type: &item_type,
            is_synthetic,
            reset_before_identify: false,
        };
        if let Some(locks) = lock_canonical_rows(&transaction, &plan).await? {
            return Ok(LockedReset {
                transaction,
                presentation_id,
                entity_id,
                descendant_ids: locks.locked_descendant_entity_ids,
            });
        }
        transaction.rollback().await.map_err(orm_err)?;
    }
    Err(AppError::InternalError(
        "Version membership changed repeatedly while resetting provider identity".into(),
    ))
}

fn source_has_conflict(
    source_snapshot: &LockedEntitySnapshot,
    target_snapshot: Option<&LockedEntitySnapshot>,
    identities: &[(String, String)],
) -> bool {
    let source_identities = source_snapshot.trusted_identities();
    let mut strongest_current_match = None;
    let mut strongest_current_conflict = None;
    for (identity_index, (provider, external_id)) in identities.iter().enumerate() {
        if source_identities
            .iter()
            .any(|(p, id)| p == provider && id == external_id)
            && strongest_current_match.is_none()
        {
            strongest_current_match = Some(identity_index);
        }
        if source_identities
            .iter()
            .any(|(p, id)| p == provider && id != external_id)
            && strongest_current_conflict.is_none()
        {
            strongest_current_conflict = Some(identity_index);
        }
    }

    let incoming_conflicts_source = strongest_current_conflict
        .is_some_and(|conflict| strongest_current_match.is_none_or(|matching| conflict < matching));
    let source_conflicts_with_target = target_snapshot.is_some_and(|target| {
        let target_identities = target.trusted_identities();
        source_identities.iter().any(|(sp, sid)| {
            target_identities
                .iter()
                .any(|(tp, tid)| tp == sp && tid != sid)
        })
    });
    incoming_conflicts_source || source_conflicts_with_target
}

async fn reset_unlocked_descendants(
    transaction: &DatabaseTransaction,
    version_id: i64,
) -> AppResult<Vec<i64>> {
    let unlocked_descendants = MediaEntities::find()
        .select_only()
        .columns([EntCol::Id, EntCol::PrimaryVersionId])
        .filter(EntCol::SeriesId.eq(version_id))
        .filter(EntCol::Type.is_in(["Season", "Episode"]))
        .filter(EntCol::IsLocked.eq(false))
        .order_by_desc(EntCol::Type.eq("Season"))
        .order_by_with_nulls(EntCol::ParentIndexNumber, Order::Asc, NullOrdering::Last)
        .order_by_with_nulls(EntCol::IndexNumber, Order::Asc, NullOrdering::Last)
        .order_by_asc(EntCol::Id)
        .into_tuple::<(i64, Option<i64>)>()
        .all(transaction)
        .await
        .map_err(orm_err)?;
    let unlocked_ids: Vec<i64> = unlocked_descendants.iter().map(|(id, _)| *id).collect();
    if !unlocked_ids.is_empty() {
        Providers::delete_many()
            .filter(col_eq_any(ProviderCol::EntityId, unlocked_ids.clone()))
            .exec(transaction)
            .await
            .map_err(orm_err)?;
        let update = Query::update()
            .table(MediaEntities)
            .value(EntCol::ProviderIds, serde_json::json!({}))
            .value(EntCol::TmdbCollectionId, None::<String>)
            .value(EntCol::TmdbCollectionName, None::<String>)
            .value(EntCol::DateModified, Expr::current_timestamp())
            .and_where(col_eq_any(EntCol::Id, unlocked_ids))
            .take();
        transaction.execute(&update).await.map_err(orm_err)?;
    }
    Catalog::delete_many()
        .filter(CatalogCol::SeriesId.eq(version_id))
        .exec(transaction)
        .await
        .map_err(orm_err)?;
    Ok(unlocked_descendants
        .into_iter()
        .filter_map(|(_, primary_version_id)| primary_version_id)
        .collect())
}

async fn resolve_without_provider_change(
    transaction: &DatabaseTransaction,
    version_id: i64,
    provider_ids: Option<&JsonValue>,
    will_sync_key: bool,
    abort_if_source_locked: bool,
) -> AppResult<CanonicalResolution> {
    // When updating Episode/Season coordinates (`index_number` /
    // `parent_index_number`) or `TmdbSeries` without changing normalized
    // `provider_ids`, still acquire Tier 1d cross-library key scopes BEFORE
    // Tier 2 row locks so concurrent upgrades share the same advisory lock.
    let probed_entity = if will_sync_key {
        let (entity_id, item_type) = MediaVersions::find_by_id(version_id)
            .select_only()
            .column(VerCol::EntityId)
            .column(EntCol::Type)
            .join(JoinType::InnerJoin, VerRel::MediaEntities2.def())
            .into_tuple::<(i64, String)>()
            .one(transaction)
            .await
            .map_err(orm_err)?
            .ok_or_else(|| orm_err(DbErr::RecordNotFound("version entity".into())))?;
        acquire_udk_scopes_for_entity_in_tx(transaction, entity_id, None, &item_type, provider_ids)
            .await?;
        Some(entity_id)
    } else {
        None
    };

    // Even an ordinary metadata update may need a deferred FK lock on a
    // sibling primary. Acquire the entire family before the shared entity.
    let versions = locks::lock_version_families(transaction, &[version_id], &[]).await?;
    let entity_id = versions
        .iter()
        .find(|version| version.id == version_id)
        .map(|version| version.entity_id)
        .ok_or_else(|| AppError::NotFound(format!("Item {version_id} not found")))?;
    if probed_entity.is_some_and(|id| id != entity_id) {
        return Ok(CanonicalResolution::TargetChanged);
    }
    locks::lock_entities_ordered(transaction, &[entity_id]).await?;
    let locked: Vec<_> = versions.iter().map(|version| version.id).collect();
    if !locks::version_membership_locked(transaction, &[entity_id], &locked).await? {
        return Ok(CanonicalResolution::TargetChanged);
    }
    if abort_if_source_locked
        && MediaEntities::find_by_id(entity_id)
            .select_only()
            .column(EntCol::IsLocked)
            .into_tuple::<bool>()
            .one(transaction)
            .await
            .map_err(orm_err)?
            .ok_or_else(|| orm_err(DbErr::RecordNotFound("source entity".into())))?
    {
        return Ok(CanonicalResolution::SourceLocked(entity_id));
    }
    Ok(CanonicalResolution::Resolved(CanonicalVersion {
        entity_id,
        version_id,
        provider_ids: provider_ids.cloned(),
        locked_descendant_entity_ids: Vec::new(),
        key_sync_extra: KeySyncExtra::default(),
        unlocked_descendant_representative_ids: Vec::new(),
        redirected_to_existing_entity: false,
        target_is_locked: false,
        source_conflicted: false,
    }))
}

async fn synthetic_version_id(tx: &DatabaseTransaction, entity_id: i64) -> AppResult<Option<i64>> {
    MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .filter(VerCol::EntityId.eq(entity_id))
        .filter(Expr::col((MediaVersions, VerCol::IsSynthetic)).eq(Expr::Constant(true.into())))
        .order_by_asc(VerCol::Id)
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)
}

pub(super) async fn canonical_entity_for_version_with_options(
    transaction: &DatabaseTransaction,
    version_id: i64,
    provider_ids: Option<&JsonValue>,
    options: CanonicalResolveOptions,
) -> AppResult<CanonicalResolution> {
    let CanonicalResolveOptions {
        replace_provider_ids,
        write_provider_bindings,
        will_sync_key,
        expected_target,
        abort_if_source_locked,
        reset_before_identify,
    } = options;
    let identities = provider_ids
        .map(user_data_key::trusted_provider_pairs_from_json)
        .unwrap_or_default();
    if identities.is_empty() && !replace_provider_ids {
        return resolve_without_provider_change(
            transaction,
            version_id,
            provider_ids,
            will_sync_key,
            abort_if_source_locked,
        )
        .await;
    }

    // Tier 1a -> 1b -> 1c: acquire source-group, presentation, and sorted
    // provider advisory locks BEFORE taking any row locks.
    let (mut presentation_id, library_id, item_type, is_synthetic) =
        locks::lock_version_scope_advisory(transaction, version_id).await?;
    locks::lock_provider_identities(transaction, library_id, &item_type, &identities).await?;

    // Resolve current entity & candidate target under Tier 1a-1c before Tier 1d
    // so cross-library key scopes can be locked strictly BEFORE any Tier 2 rows.
    let mut current_entity_id =
        locks::required_entity_id_for_version_tx(transaction, version_id).await?;

    let matching_entity_id = matching_provider_owner(
        transaction,
        library_id,
        &item_type,
        current_entity_id,
        &identities,
    )
    .await?;

    if let Some((expected_id, _)) = expected_target
        && matching_entity_id != Some(expected_id)
    {
        return Ok(CanonicalResolution::TargetChanged);
    }

    // Tier 1d: always acquire sorted cross-library `user_data_key` advisory locks
    // strictly BEFORE any Tier 2 row locks.
    acquire_udk_scopes_for_entity_in_tx(
        transaction,
        current_entity_id,
        matching_entity_id,
        &item_type,
        provider_ids,
    )
    .await?;

    let target_synthetic_version_id = if is_synthetic
        && matches!(item_type.as_str(), "Series" | "Season")
        && let Some(target_entity_id) = matching_entity_id
        && target_entity_id != current_entity_id
    {
        match synthetic_version_id(transaction, target_entity_id).await? {
            Some(id) => Some(id),
            None => return Ok(CanonicalResolution::TargetChanged),
        }
    } else {
        None
    };

    let Some(CanonicalLocks {
        presentation_size,
        locked_entities,
        locked_descendant_entity_ids,
        source_series_child_entities,
    }) = lock_canonical_rows(
        transaction,
        &CanonicalLockPlan {
            version_id,
            presentation_id,
            current_entity_id,
            matching_entity_id,
            target_synthetic_version_id,
            item_type: &item_type,
            is_synthetic,
            reset_before_identify,
        },
    )
    .await?
    else {
        return Ok(CanonicalResolution::TargetChanged);
    };
    let initial_entity_id = current_entity_id;

    // Load ONE bulk pre-mutation snapshot for source (and external target, if any).
    let mut snapshot_ids = vec![initial_entity_id];
    if let Some(target_id) = matching_entity_id {
        snapshot_ids.push(target_id);
    }
    let snapshots = load_locked_entity_snapshots(transaction, &snapshot_ids).await?;
    let Some(source_snapshot) = snapshots.get(&initial_entity_id) else {
        return Ok(CanonicalResolution::TargetChanged);
    };
    if abort_if_source_locked && source_snapshot.is_locked {
        return Ok(CanonicalResolution::SourceLocked(initial_entity_id));
    }

    let redirected_to_existing_entity =
        matching_entity_id.is_some_and(|target| target != initial_entity_id);
    let target_snapshot = if let Some(target_id) = matching_entity_id
        && (expected_target.is_some() || redirected_to_existing_entity)
    {
        if !locked_entities.contains(&target_id) {
            return Ok(CanonicalResolution::TargetChanged);
        }
        let Some(target) = snapshots.get(&target_id) else {
            return Ok(CanonicalResolution::TargetChanged);
        };
        if !verify_post_lock_target(
            transaction,
            library_id,
            &item_type,
            &identities,
            source_snapshot,
            target,
            expected_target,
        )
        .await?
        {
            return Ok(CanonicalResolution::TargetChanged);
        }
        Some(target)
    } else {
        None
    };

    let source_conflicted = source_has_conflict(source_snapshot, target_snapshot, &identities);
    let allow_source_absorption = !replace_provider_ids && !source_conflicted;
    let target_is_locked =
        redirected_to_existing_entity && target_snapshot.is_some_and(|target| target.is_locked);

    // Build pre-mutation isolation rules BEFORE clearing or moving the source.
    let mut key_sync_extra = KeySyncExtra::default();
    if !allow_source_absorption && redirected_to_existing_entity {
        let mut forbidden = source_snapshot.all_user_data_keys();
        if !source_series_child_entities.is_empty() {
            forbidden.extend(entity_keys(transaction, &source_series_child_entities).await?);
            key_sync_extra
                .reidentify_entity_ids
                .extend(source_series_child_entities.iter().copied());
        }
        if let Some(target) = target_snapshot {
            let target_old_keys = target.all_user_data_keys();
            forbidden.retain(|key| !target_old_keys.contains(key));
        }
        key_sync_extra.forbidden_source_keys.extend(forbidden);
    }

    let unlocked_descendant_representative_ids = if reset_before_identify && item_type == "Series" {
        reset_unlocked_descendants(transaction, version_id).await?
    } else {
        Vec::new()
    };

    if reset_before_identify || source_conflicted {
        (presentation_id, current_entity_id) = detach_or_clear_source_entity(
            transaction,
            version_id,
            presentation_id,
            current_entity_id,
            presentation_size,
            !reset_before_identify,
        )
        .await?;
    }

    let mut canonical_version_id = version_id;
    if let Some(target_entity_id) = matching_entity_id
        && target_entity_id != current_entity_id
    {
        if is_synthetic && matches!(item_type.as_str(), "Series" | "Season") {
            let target_version_id = target_synthetic_version_id.ok_or_else(|| {
                AppError::InternalError(
                    "Synthetic hierarchy metadata target version was not locked".into(),
                )
            })?;
            let preserve_target_catalog =
                target_is_locked || replace_provider_ids || source_conflicted;
            merge_synthetic_hierarchy_references(
                transaction,
                version_id,
                target_version_id,
                preserve_target_catalog,
            )
            .await?;
            if allow_source_absorption && item_type == "Series" {
                key_sync_extra
                    .repointed_descendant_ids
                    .extend(source_series_child_entities);
            }
            if let Some(old_key) = remove_redundant_synthetic_hierarchy_version(
                transaction,
                version_id,
                presentation_id,
                current_entity_id,
                target_version_id,
            )
            .await?
                && allow_source_absorption
            {
                key_sync_extra
                    .absorbed_source_keys
                    .push((old_key, target_entity_id));
            }
            canonical_version_id = target_version_id;
        } else {
            if is_synthetic
                && synthetic_version_id(transaction, target_entity_id)
                    .await?
                    .is_some()
            {
                return Err(AppError::InternalError(
                    "Cannot merge two synthetic hierarchy entities with the same provider identity"
                        .into(),
                ));
            }
            if let Some(old_key) = locks::move_presentation_to_entity(
                transaction,
                presentation_id,
                current_entity_id,
                target_entity_id,
            )
            .await?
                && allow_source_absorption
            {
                key_sync_extra
                    .absorbed_source_keys
                    .push((old_key, target_entity_id));
            }
        }
        current_entity_id = target_entity_id;
    }

    let effective_write_bindings =
        write_provider_bindings && !(redirected_to_existing_entity && target_is_locked);
    let canonical_provider_ids = bind_canonical_provider_ids(
        transaction,
        current_entity_id,
        library_id,
        &item_type,
        identities,
        provider_ids,
        replace_provider_ids && !redirected_to_existing_entity,
        effective_write_bindings,
    )
    .await?;

    Ok(CanonicalResolution::Resolved(CanonicalVersion {
        entity_id: current_entity_id,
        version_id: canonical_version_id,
        provider_ids: canonical_provider_ids,
        locked_descendant_entity_ids,
        key_sync_extra,
        unlocked_descendant_representative_ids,
        redirected_to_existing_entity,
        target_is_locked,
        source_conflicted,
    }))
}

pub(super) struct CanonicalVersion {
    pub(super) entity_id: i64,
    pub(super) version_id: i64,
    pub(super) provider_ids: Option<JsonValue>,
    pub(super) locked_descendant_entity_ids: Vec<i64>,
    pub(super) key_sync_extra: KeySyncExtra,
    pub(super) unlocked_descendant_representative_ids: Vec<i64>,
    pub(super) redirected_to_existing_entity: bool,
    pub(super) target_is_locked: bool,
    pub(super) source_conflicted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachCanonicalOutcome {
    /// Successfully bound `version_id` onto `expected_target_entity_id`; returns
    /// the surviving addressable version ID.
    Attached(i64),
    /// The expected target entity was deleted, reset, or rejected by stronger
    /// provider conflict rules; transaction was rolled back cleanly with zero
    /// mutations so caller should proceed with a normal scrape.
    TargetChanged,
}

/// Conditionally bind `version_id` onto `expected_target_entity_id` using the
/// incoming file's own `incoming_provider_ids` so all stronger-provider conflict
/// checks in [`canonical_entity_for_version_with_options`] remain enforced.
///
/// After acquiring entity locks (and BEFORE moving any presentation), verifies
/// that `expected_target_entity_id` still exists, still owns at least one
/// matching incoming provider identity, has zero provider conflicts, and (when
/// `expected_episode_coords` is provided) both target and source still hold the
/// expected Episode coordinates. Rolls back cleanly and returns
/// [`AttachCanonicalOutcome::TargetChanged`] on any mismatch.
pub async fn attach_version_to_existing_entity(
    pool: &PgPool,
    version_id: i64,
    expected_target_entity_id: i64,
    incoming_provider_ids: &JsonValue,
    expected_episode_coords: Option<(i64, i32, i32)>,
) -> AppResult<AttachCanonicalOutcome> {
    let incoming_identities =
        user_data_key::trusted_provider_pairs_from_json(incoming_provider_ids);
    if incoming_identities.is_empty() {
        return Ok(AttachCanonicalOutcome::TargetChanged);
    }

    let transaction = orm_db(pool).begin().await.map_err(orm_err)?;
    let CanonicalResolution::Resolved(canonical) = canonical_entity_for_version_with_options(
        &transaction,
        version_id,
        Some(incoming_provider_ids),
        CanonicalResolveOptions {
            replace_provider_ids: false,
            write_provider_bindings: false,
            will_sync_key: true,
            expected_target: Some((expected_target_entity_id, expected_episode_coords)),
            abort_if_source_locked: false,
            reset_before_identify: false,
        },
    )
    .await?
    else {
        transaction.rollback().await.map_err(orm_err)?;
        return Ok(AttachCanonicalOutcome::TargetChanged);
    };

    if canonical.entity_id != expected_target_entity_id {
        transaction.rollback().await.map_err(orm_err)?;
        return Ok(AttachCanonicalOutcome::TargetChanged);
    }

    if !canonical.locked_descendant_entity_ids.is_empty()
        || canonical.key_sync_extra.has_pending_work()
    {
        let mut entities_to_sync = canonical.locked_descendant_entity_ids;
        entities_to_sync.sort_unstable();
        entities_to_sync.dedup();
        user_data_key::sync_locked_entities_user_data_keys_orm(
            &transaction,
            &entities_to_sync,
            &canonical.key_sync_extra,
            KeySyncMode::Enrich,
        )
        .await?;
    }
    transaction.commit().await.map_err(orm_err)?;
    Ok(AttachCanonicalOutcome::Attached(canonical.version_id))
}

/// Return the one client-visible synthetic version for a canonical TV
/// hierarchy entity. Metadata persistence uses this after identity resolution
/// so remote episode catalogues and child propagation do not follow an alias.
pub async fn canonical_hierarchy_version_id(
    pool: &PgPool,
    version_id: i64,
) -> AppResult<Option<i64>> {
    let query = Query::select()
        .column(("canonical", VerCol::Id))
        .from(MediaVersions)
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .join_as(
            JoinType::InnerJoin,
            MediaVersions,
            "canonical",
            Expr::col(("canonical", VerCol::EntityId)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(VerCol::Id.eq(version_id))
        .and_where(Expr::col((MediaVersions, VerCol::IsSynthetic)).eq(Expr::Constant(true.into())))
        .and_where(Expr::col(("canonical", VerCol::IsSynthetic)).eq(Expr::Constant(true.into())))
        .and_where(EntCol::Type.is_in(["Series", "Season"]))
        .order_by(("canonical", VerCol::Id), Order::Asc)
        .limit(1)
        .take();
    orm_db(pool)
        .query_one(&query)
        .await
        .map_err(orm_err)?
        .map(|row| row.try_get_by_index(0))
        .transpose()
        .map_err(orm_err)
}

/// When two synthetic series or season entities resolve to one provider
/// identity, retain one addressable hierarchy version and repoint all
/// descendants before moving the duplicate presentation to that entity.
///
/// When `preserve_target_catalog` is true (target Series is locked or source
/// was manually re-identified), discard the source's stale remote episode
/// catalogue without overwriting the surviving target's catalogue.
async fn merge_synthetic_hierarchy_references(
    transaction: &DatabaseTransaction,
    source_version_id: i64,
    target_version_id: i64,
    preserve_target_catalog: bool,
) -> AppResult<()> {
    for column in [EntCol::ParentId, EntCol::SeriesId, EntCol::SeasonId] {
        let update = Query::update()
            .table(MediaEntities)
            .value(column, target_version_id)
            .and_where(column.eq(source_version_id))
            .take();
        transaction.execute(&update).await.map_err(orm_err)?;
    }

    if !preserve_target_catalog {
        let fields = [
            CatalogCol::Provider,
            CatalogCol::SeasonNumber,
            CatalogCol::EpisodeNumber,
            CatalogCol::Name,
            CatalogCol::Overview,
            CatalogCol::PremiereDate,
            CatalogCol::ProductionYear,
            CatalogCol::UpdatedAt,
        ];
        let source = Query::select()
            .expr(Expr::val(target_version_id))
            .columns(fields)
            .from(Catalog)
            .and_where(CatalogCol::SeriesId.eq(source_version_id))
            .take();
        let mut insert = Query::insert();
        insert
            .into_table(Catalog)
            .columns(std::iter::once(CatalogCol::SeriesId).chain(fields))
            .select_from(source)
            .map_err(|err| AppError::InternalError(err.to_string()))?
            .on_conflict(
                OnConflict::columns([
                    CatalogCol::SeriesId,
                    CatalogCol::SeasonNumber,
                    CatalogCol::EpisodeNumber,
                ])
                .do_nothing()
                .to_owned(),
            );
        transaction.execute(&insert).await.map_err(orm_err)?;
    }
    Catalog::delete_many()
        .filter(CatalogCol::SeriesId.eq(source_version_id))
        .exec(transaction)
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// Remove the duplicate, non-playable hierarchy node after its children have
/// been repointed. Synthetic containers are singleton presentations, so
/// retaining both versions would expose the same Series/Season twice.
/// Returns the deleted entity's `user_data_key` so the outer transaction can
/// merge it once at the end under the unified key-sync lifecycle.
async fn remove_redundant_synthetic_hierarchy_version(
    transaction: &DatabaseTransaction,
    source_version_id: i64,
    source_presentation_id: i64,
    source_entity_id: i64,
    target_version_id: i64,
) -> AppResult<Option<String>> {
    // Both sets must contain exactly the locked source. A second match is
    // sufficient to reject the operation, even for a large presentation.
    let members = MediaVersions::find()
        .select_only()
        .columns([VerCol::Id, VerCol::PresentationId, VerCol::EntityId])
        .filter(
            Condition::any()
                .add(VerCol::PresentationId.eq(source_presentation_id))
                .add(VerCol::EntityId.eq(source_entity_id)),
        )
        .limit(2)
        .into_tuple::<(i64, i64, i64)>()
        .all(transaction)
        .await
        .map_err(orm_err)?;
    if members != [(source_version_id, source_presentation_id, source_entity_id)] {
        return Err(AppError::InternalError(
            "Refusing to remove a non-singleton synthetic hierarchy presentation".into(),
        ));
    }

    locks::migrate_version_references(transaction, &[source_version_id], &[target_version_id])
        .await?;

    images::Entity::delete_many()
        .filter(images::Column::OwnerType.eq("Entity"))
        .filter(images::Column::OwnerId.eq(source_entity_id))
        .exec(transaction)
        .await
        .map_err(orm_err)?;
    MediaVersions::delete_by_id(source_version_id)
        .exec(transaction)
        .await
        .map_err(orm_err)?;
    Presentations::delete_by_id(source_presentation_id)
        .exec(transaction)
        .await
        .map_err(orm_err)?;
    let delete = Query::delete()
        .from_table(MediaEntities)
        .and_where(EntCol::Id.eq(source_entity_id))
        .returning_col(EntCol::UserDataKey)
        .take();
    transaction
        .query_one(&delete)
        .await
        .map_err(orm_err)?
        .map(|row| row.try_get_by_index(0))
        .transpose()
        .map_err(orm_err)
}

pub enum MergeVersionsResult {
    Merged(Vec<String>),
    MissingItem(i64),
    Incompatible,
}

#[derive(FromQueryResult)]
struct MergeVersionQueryRow {
    id: i64,
    entity_id: i64,
    presentation_id: i64,
    library_id: i64,
    item_type: String,
    is_folder: bool,
}

/// Manually merge selected playable versions into a primary version's
/// canonical entity and presentation group inside one transaction.
///
/// Obeys the global bottom-up lock order (`media_versions` ->
/// `media_presentations` -> `media_entities`, ascending by `id`) and validates
/// live ownership after locking so concurrent metadata updates or deletes
/// cannot cause TOCTOU corruption or AB-BA deadlocks.
pub async fn merge_versions_into_primary(
    pool: &PgPool,
    primary_version_id: i64,
    secondary_version_ids: &[i64],
) -> AppResult<MergeVersionsResult> {
    let mut requested_ids = Vec::with_capacity(secondary_version_ids.len() + 1);
    requested_ids.push(primary_version_id);
    for &id in secondary_version_ids {
        if id != primary_version_id && !requested_ids.contains(&id) {
            requested_ids.push(id);
        }
    }
    if requested_ids.len() < 2 {
        return Ok(MergeVersionsResult::Merged(Vec::new()));
    }

    let tx = locks::begin_version_change(pool, &requested_ids).await?;
    let by_id: HashMap<_, _> = MediaVersions::find()
        .select_only()
        .columns([
            VerCol::Id,
            VerCol::EntityId,
            VerCol::PresentationId,
            VerCol::LibraryId,
        ])
        .column_as(EntCol::Type, "item_type")
        .column(EntCol::IsFolder)
        .join(JoinType::InnerJoin, VerRel::MediaEntities2.def())
        .filter(col_eq_any(VerCol::Id, requested_ids.clone()))
        .order_by_asc(VerCol::Id)
        .into_model::<MergeVersionQueryRow>()
        .all(&tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| (row.id, row))
        .collect();
    for &id in &requested_ids {
        if !by_id.contains_key(&id) {
            tx.rollback().await.map_err(orm_err)?;
            return Ok(MergeVersionsResult::MissingItem(id));
        }
    }

    let primary = &by_id[&primary_version_id];
    let primary_entity_id = primary.entity_id;
    let primary_presentation_id = primary.presentation_id;
    if by_id.values().any(|row| {
        row.library_id != primary.library_id || row.item_type != primary.item_type || row.is_folder
    }) {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(MergeVersionsResult::Incompatible);
    }

    // Multiple versions sharing one presentation must have a non-null
    // `source_group` to satisfy `media_versions_singleton_presentation_unique`
    // (`UNIQUE (presentation_id) WHERE source_group IS NULL`). Reuse the
    // primary presentation's group if it already has one, otherwise assign a
    // deterministic manual group key.
    let existing_group = Presentations::find_by_id(primary_presentation_id)
        .select_only()
        .column(PresCol::SourceGroup)
        .into_tuple::<Option<String>>()
        .one(&tx)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("primary presentation".into())))?;
    let merged_source_group = existing_group
        .filter(|group| !group.trim().is_empty())
        .unwrap_or_else(|| format!("manual:{primary_presentation_id}"));

    let presentation = Query::update()
        .table(Presentations)
        .value(PresCol::SourceGroup, merged_source_group.clone())
        .value(PresCol::DateModified, Expr::current_timestamp())
        .and_where(PresCol::Id.eq(primary_presentation_id))
        .and_where(PresCol::SourceGroup.is_null())
        .take();
    tx.execute(&presentation).await.map_err(orm_err)?;
    let siblings = Query::update()
        .table(MediaVersions)
        .value(VerCol::SourceGroup, merged_source_group.clone())
        .value(VerCol::DateModified, Expr::current_timestamp())
        .and_where(VerCol::PresentationId.eq(primary_presentation_id))
        .and_where(VerCol::SourceGroup.is_null())
        .take();
    tx.execute(&siblings).await.map_err(orm_err)?;

    let secondary_ids = &requested_ids[1..];
    let secondary_presentation_ids: Vec<i64> = secondary_ids
        .iter()
        .map(|id| by_id[id].presentation_id)
        .filter(|presentation_id| *presentation_id != primary_presentation_id)
        .collect();
    let secondary_entity_ids: Vec<i64> = secondary_ids
        .iter()
        .map(|id| by_id[id].entity_id)
        .filter(|entity_id| *entity_id != primary_entity_id)
        .collect();

    let move_versions = Query::update()
        .table(MediaVersions)
        .value(VerCol::EntityId, primary_entity_id)
        .value(VerCol::PresentationId, primary_presentation_id)
        .value(VerCol::SourceGroup, merged_source_group)
        .value(VerCol::DateModified, Expr::current_timestamp())
        .and_where(col_eq_any(VerCol::Id, secondary_ids.to_vec()))
        .take();
    tx.execute(&move_versions).await.map_err(orm_err)?;
    if !secondary_presentation_ids.is_empty() {
        let members = Query::select()
            .column(VerCol::Id)
            .from(MediaVersions)
            .and_where(
                Expr::col((MediaVersions, VerCol::PresentationId))
                    .equals((Presentations, PresCol::Id)),
            )
            .take();
        Presentations::delete_many()
            .filter(col_eq_any(PresCol::Id, secondary_presentation_ids))
            .filter(Expr::not_exists(members))
            .exec(&tx)
            .await
            .map_err(orm_err)?;
    }
    let removed_image_paths =
        reclaim_merged_entities(&tx, primary_entity_id, secondary_entity_ids).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(MergeVersionsResult::Merged(removed_image_paths))
}

/// Only deleted provisional entities contribute keys. A surviving presentation
/// or a trusted identity retains its own history.
async fn reclaim_merged_entities(
    tx: &DatabaseTransaction,
    primary_entity_id: i64,
    secondary_ids: Vec<i64>,
) -> AppResult<Vec<String>> {
    if secondary_ids.is_empty() {
        return Ok(Vec::new());
    }
    let members = Query::select()
        .column(VerCol::Id)
        .from(MediaVersions)
        .and_where(Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)))
        .take();
    let delete = Query::delete()
        .from_table(MediaEntities)
        .and_where(col_eq_any(EntCol::Id, secondary_ids))
        .and_where(Expr::not_exists(members))
        .returning(Query::returning().columns([EntCol::Id, EntCol::UserDataKey]))
        .take();
    let mut removed: Vec<(i64, String)> = tx
        .query_all(&delete)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index())
        .collect::<Result<_, _>>()
        .map_err(orm_err)?;
    if removed.is_empty() {
        return Ok(Vec::new());
    }
    removed.sort_unstable_by_key(|(id, _)| *id);
    let mut removed_ids = Vec::with_capacity(removed.len());
    let mut provisional_source_keys = Vec::new();
    for (id, key) in removed {
        removed_ids.push(id);
        if key == user_data_key::entity_fallback_key(id) {
            provisional_source_keys.push(key);
        }
    }
    user_data_key::merge_absorbed_entity_keys_into_target_orm(
        tx,
        &provisional_source_keys,
        primary_entity_id,
    )
    .await?;
    let images = Query::delete()
        .from_table(images::Entity)
        .and_where(images::Column::OwnerType.eq("Entity"))
        .and_where(col_eq_any(images::Column::OwnerId, removed_ids))
        .returning_col(images::Column::Path)
        .take();
    tx.query_all(&images)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_by_index(0).map_err(orm_err))
        .collect()
}

// LEGACY_WAVE2_SHIM_START
// Only the still-unmigrated write modules use these helpers. Remove in Task 7.
pub(super) use super::version_locks::LockedVersion;
use sqlx::{Postgres, Transaction};
use std::collections::BTreeMap;

#[allow(dead_code)]
pub(super) async fn lock_source_group(
    transaction: &mut Transaction<'_, Postgres>,
    library_id: i64,
    item_type: &str,
    source_group: &str,
) -> AppResult<()> {
    let lock_key = format!("source-group:{library_id}:{item_type}:{source_group}");
    crate::repo::lock_text_advisory_tx(transaction, &lock_key).await?;
    Ok(())
}

#[allow(dead_code)]
pub(super) async fn lock_provider_identities(
    transaction: &mut Transaction<'_, Postgres>,
    library_id: i64,
    item_type: &str,
    identities: &[(String, String)],
) -> AppResult<()> {
    let mut lock_identities = identities.to_vec();
    lock_identities.sort();
    lock_identities.dedup();
    for (provider, external_id) in &lock_identities {
        let lock_key = format!("{library_id}:{item_type}:{provider}:{external_id}");
        crate::repo::lock_text_advisory_tx(transaction, &lock_key).await?;
    }
    Ok(())
}

/// Acquires `source-group` (if present) and `presentation` advisory locks for
/// `version_id` BEFORE any row locks, retrying if a concurrent split moves
/// `version_id` into a new presentation while waiting.
#[allow(dead_code)]
pub(super) async fn lock_version_scope_advisory(
    transaction: &mut Transaction<'_, Postgres>,
    version_id: i64,
) -> AppResult<(i64, i64, String, bool)> {
    let mut locked_source_group: Option<String> = None;
    let mut locked_presentation: Option<i64> = None;

    for _ in 0..4 {
        let (presentation_id, library_id, item_type, source_group, is_synthetic): (
            i64,
            i64,
            String,
            Option<String>,
            bool,
        ) = sqlx::query_as(
            r#"SELECT version.presentation_id,
                      version.library_id,
                      entity.type,
                      presentation.source_group,
                      version.is_synthetic
                 FROM media_versions version
                 JOIN media_presentations presentation ON presentation.id = version.presentation_id
                 JOIN media_entities entity ON entity.id = version.entity_id
                WHERE version.id = $1"#,
        )
        .bind(version_id)
        .fetch_one(&mut **transaction)
        .await?;

        let normalized_group = source_group
            .as_deref()
            .map(str::trim)
            .filter(|group| !group.is_empty())
            .map(str::to_owned);

        if locked_presentation == Some(presentation_id) && locked_source_group == normalized_group {
            return Ok((presentation_id, library_id, item_type, is_synthetic));
        }

        if let Some(group) = normalized_group.as_deref()
            && locked_source_group.as_deref() != Some(group)
        {
            lock_source_group(transaction, library_id, &item_type, group).await?;
            locked_source_group = Some(group.to_owned());
        }
        if locked_presentation != Some(presentation_id) {
            crate::repo::lock_text_advisory_tx(
                transaction,
                &format!("presentation:{presentation_id}"),
            )
            .await?;
            locked_presentation = Some(presentation_id);
        }
    }

    Err(AppError::InternalError(
        "Media version presentation changed repeatedly while acquiring locks".into(),
    ))
}

/// Lock a mixed set of `media_versions` rows in strictly ascending ID order
/// (`FOR UPDATE` for `update_ids`, `FOR SHARE` for `share_only_ids` such as
/// parent/series/season FK targets). Grouping contiguous runs of equal strength
/// guarantees ascending lock acquisition order without lock-upgrade cycles.
#[allow(dead_code)]
pub(super) async fn lock_versions_ordered_mixed(
    transaction: &mut Transaction<'_, Postgres>,
    update_ids: &[i64],
    share_only_ids: &[i64],
) -> AppResult<Vec<(i64, i64)>> {
    let mut plan: BTreeMap<i64, bool> = BTreeMap::new();
    for &id in share_only_ids {
        plan.entry(id).or_insert(false);
    }
    for &id in update_ids {
        plan.insert(id, true);
    }
    if plan.is_empty() {
        return Ok(Vec::new());
    }

    let mut locked = Vec::with_capacity(plan.len());
    let mut iter = plan.into_iter().peekable();
    while let Some((first_id, needs_update)) = iter.next() {
        let mut batch = vec![first_id];
        while let Some(&(_, next_update)) = iter.peek() {
            if next_update != needs_update {
                break;
            }
            if let Some((next_id, _)) = iter.next() {
                batch.push(next_id);
            }
        }
        let sql = if needs_update {
            "SELECT id, presentation_id FROM media_versions WHERE id = ANY($1) ORDER BY id FOR UPDATE"
        } else {
            "SELECT id, presentation_id FROM media_versions WHERE id = ANY($1) ORDER BY id FOR SHARE"
        };
        let rows: Vec<(i64, i64)> = sqlx::query_as(sql)
            .bind(&batch)
            .fetch_all(&mut **transaction)
            .await?;
        locked.extend(rows);
    }
    Ok(locked)
}

#[allow(dead_code)]
pub(super) async fn lock_presentations_ordered(
    transaction: &mut Transaction<'_, Postgres>,
    presentation_ids: &[i64],
) -> AppResult<Vec<i64>> {
    let mut ids = presentation_ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let locked = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM media_presentations WHERE id = ANY($1) ORDER BY id FOR UPDATE",
    )
    .bind(&ids)
    .fetch_all(&mut **transaction)
    .await?;
    Ok(locked)
}

#[allow(dead_code)]
pub(super) async fn lock_entities_ordered(
    transaction: &mut Transaction<'_, Postgres>,
    entity_ids: &[i64],
) -> AppResult<Vec<i64>> {
    let mut ids = entity_ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let locked = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM media_entities WHERE id = ANY($1) ORDER BY id FOR UPDATE",
    )
    .bind(&ids)
    .fetch_all(&mut **transaction)
    .await?;
    Ok(locked)
}

/// After locking the entities, verify no new sibling can be selected for a
/// deferred primary-version FK check without a prior version lock.
#[allow(dead_code)]
pub(super) async fn version_membership_locked(
    tx: &mut Transaction<'_, Postgres>,
    entities: &[i64],
    locked: &[i64],
) -> AppResult<bool> {
    Ok(sqlx::query_scalar(
        r#"SELECT NOT EXISTS (
               SELECT 1 FROM media_versions
               WHERE entity_id = ANY($1) AND NOT (id = ANY($2))
           )"#,
    )
    .bind(entities)
    .bind(locked)
    .fetch_one(&mut **tx)
    .await?)
}

/// Lock requested rows directly as well as their siblings. A requested row
/// may move while the statement waits. Include replacement FK targets in
/// the same ordered pass.
#[allow(dead_code)]
pub(super) async fn lock_version_families(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[i64],
    parent_ids: &[i64],
) -> AppResult<Vec<LockedVersion>> {
    let versions = sqlx::query_as::<_, (i64, i64, i64, Option<i64>, Option<String>)>(
        r#"SELECT id, presentation_id, entity_id, run_time_ticks, path
           FROM media_versions
           WHERE id = ANY($1) OR id = ANY($2)
              OR entity_id = ANY(ARRAY(SELECT entity_id FROM media_versions WHERE id = ANY($1)))
           ORDER BY id FOR UPDATE"#,
    )
    .bind(ids)
    .bind(parent_ids)
    .fetch_all(&mut **tx)
    .await?;
    Ok(versions
        .into_iter()
        .map(
            |(id, presentation_id, entity_id, run_time_ticks, path)| LockedVersion {
                id,
                presentation_id,
                entity_id,
                run_time_ticks,
                path,
            },
        )
        .collect())
}

/// Clearing a runtime or moving a primary can promote any sibling. Lock the
/// full source set in version order and retry if membership grew while waiting.
#[allow(dead_code)]
pub(super) async fn begin_version_change(
    pool: &PgPool,
    ids: &[i64],
) -> AppResult<Transaction<'static, Postgres>> {
    loop {
        let mut tx = pool.begin().await?;
        let versions = lock_version_families(&mut tx, ids, &[]).await?;
        let locked: Vec<_> = versions.iter().map(|v| v.id).collect();
        let presentations: Vec<_> = versions.iter().map(|v| v.presentation_id).collect();
        let entities: Vec<_> = versions.iter().map(|v| v.entity_id).collect();
        lock_presentations_ordered(&mut tx, &presentations).await?;
        lock_entities_ordered(&mut tx, &entities).await?;
        if version_membership_locked(&mut tx, &entities, &locked).await? {
            return Ok(tx);
        }
        tx.rollback().await?;
    }
}

/// Clone only the local hierarchy shell when a presentation resolves to a
/// conflicting trusted identity. Scraped fields and provider mappings remain
/// canonical and are filled by the incoming metadata update.
#[allow(dead_code)]
pub(super) async fn create_provisional_entity(
    transaction: &mut Transaction<'_, Postgres>,
    source_entity_id: i64,
) -> AppResult<i64> {
    sqlx::query_scalar(
        r#"INSERT INTO media_entities (
               name, sort_name, type, parent_id, series_id, season_id,
               index_number, parent_index_number, date_created, date_modified,
               is_folder, library_id, search_text, pinyin_sort_name
           )
           SELECT name, sort_name, type, parent_id, series_id, season_id,
                  index_number, parent_index_number, NOW(), NOW(),
                  is_folder, library_id, search_text, pinyin_sort_name
             FROM media_entities
            WHERE id = $1
           RETURNING id"#,
    )
    .bind(source_entity_id)
    .fetch_one(&mut **transaction)
    .await
    .map_err(AppError::DatabaseError)
}

#[allow(dead_code)]
pub(super) async fn move_presentation_to_entity(
    transaction: &mut Transaction<'_, Postgres>,
    presentation_id: i64,
    current_entity_id: i64,
    target_entity_id: i64,
) -> AppResult<Option<String>> {
    if current_entity_id == target_entity_id {
        return Ok(None);
    }

    let current_entity_key: Option<String> =
        sqlx::query_scalar("SELECT user_data_key FROM media_entities WHERE id = $1")
            .bind(current_entity_id)
            .fetch_optional(&mut **transaction)
            .await?;

    // The composite presentation/version foreign key is deferred so this
    // group move is checked atomically at commit rather than half-applied.
    sqlx::query(
        "UPDATE media_presentations SET entity_id = $2, date_modified = NOW() WHERE id = $1 AND entity_id = $3",
    )
    .bind(presentation_id)
    .bind(target_entity_id)
    .bind(current_entity_id)
    .execute(&mut **transaction)
    .await?;
    let moved = sqlx::query(
        "UPDATE media_versions SET entity_id = $2, date_modified = NOW() WHERE presentation_id = $1 AND entity_id = $3",
    )
    .bind(presentation_id)
    .bind(target_entity_id)
    .bind(current_entity_id)
    .execute(&mut **transaction)
    .await?;
    if moved.rows_affected() == 0 {
        return Err(AppError::InternalError(
            "Presentation changed while updating canonical metadata".into(),
        ));
    }
    let current_still_used = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM media_versions WHERE entity_id = $1)",
    )
    .bind(current_entity_id)
    .fetch_one(&mut **transaction)
    .await?;
    let removed = sqlx::query_scalar::<_, i64>(
        r#"DELETE FROM media_entities entity
           WHERE entity.id = $1
             AND NOT EXISTS (
                 SELECT 1 FROM media_versions version WHERE version.entity_id = entity.id
             )
           RETURNING entity.id"#,
    )
    .bind(current_entity_id)
    .fetch_optional(&mut **transaction)
    .await?;
    if removed.is_some() {
        sqlx::query("DELETE FROM images WHERE owner_type = 'Entity' AND owner_id = $1")
            .bind(current_entity_id)
            .execute(&mut **transaction)
            .await?;
    }
    Ok((!current_still_used)
        .then_some(current_entity_key)
        .flatten())
}

#[allow(dead_code)]
pub(super) async fn split_version_into_singleton_presentation(
    transaction: &mut Transaction<'_, Postgres>,
    version_id: i64,
    source_presentation_id: i64,
    source_entity_id: i64,
) -> AppResult<(i64, i64)> {
    let entity_id = create_provisional_entity(transaction, source_entity_id).await?;
    let presentation_id: i64 = sqlx::query_scalar(
        r#"INSERT INTO media_presentations (entity_id, library_id, source_group)
           SELECT $2, library_id, NULL
             FROM media_presentations
            WHERE id = $1
           RETURNING id"#,
    )
    .bind(source_presentation_id)
    .bind(entity_id)
    .fetch_one(&mut **transaction)
    .await?;
    let moved = sqlx::query(
        r#"UPDATE media_versions
              SET entity_id = $2,
                  presentation_id = $3,
                  source_group = NULL,
                  date_modified = NOW()
            WHERE id = $1
              AND presentation_id = $4
              AND entity_id = $5"#,
    )
    .bind(version_id)
    .bind(entity_id)
    .bind(presentation_id)
    .bind(source_presentation_id)
    .bind(source_entity_id)
    .execute(&mut **transaction)
    .await?;
    if moved.rows_affected() != 1 {
        return Err(AppError::InternalError(
            "Media version changed while splitting a source package".into(),
        ));
    }
    Ok((presentation_id, entity_id))
}

#[allow(dead_code)]
pub(super) async fn required_entity_id_for_version_tx(
    tx: &mut Transaction<'_, Postgres>,
    version_id: i64,
) -> AppResult<i64> {
    let id = sqlx::query_scalar("SELECT entity_id FROM media_versions WHERE id = $1")
        .bind(version_id)
        .fetch_one(&mut **tx)
        .await?;
    Ok(id)
}

#[allow(dead_code)]
pub(super) async fn clear_entity_provider_identity_tx(
    tx: &mut Transaction<'_, Postgres>,
    entity_id: i64,
) -> AppResult<()> {
    sqlx::query("DELETE FROM media_entity_provider_ids WHERE entity_id = $1")
        .bind(entity_id)
        .execute(&mut **tx)
        .await?;
    sqlx::query(
        r#"UPDATE media_entities
              SET provider_ids = '{}'::jsonb,
                  tmdb_collection_id = NULL,
                  tmdb_collection_name = NULL,
                  date_modified = NOW()
            WHERE id = $1"#,
    )
    .bind(entity_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Move version-scoped runtime references (`sessions`, `activity_log`) before
/// deleting old versions. User playstate, collection membership, and playlist
/// entries are content-addressed via `media_entities.user_data_key` and survive
/// version deletion without per-version migration.
#[allow(dead_code)]
pub(super) async fn migrate_version_references(
    tx: &mut Transaction<'_, Postgres>,
    old_ids: &[i64],
    new_ids: &[i64],
) -> AppResult<()> {
    if old_ids.is_empty() {
        return Ok(());
    }
    for (table, column) in [
        ("sessions", "now_playing_item_id"),
        ("activity_log", "item_id"),
    ] {
        sqlx::query(trusted_sql!(
            "UPDATE {table} t SET {column} = m.new_id
             FROM UNNEST($1::bigint[], $2::bigint[]) AS m(old_id, new_id)
             WHERE t.{column} = m.old_id"
        ))
        .bind(old_ids)
        .bind(new_ids)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}
// LEGACY_WAVE2_SHIM_END
