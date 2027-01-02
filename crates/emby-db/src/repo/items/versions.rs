//! Canonical entity identity resolution, presentation grouping, and hierarchy merging.
//!
//! # Global Lock Hierarchy
//! Every write transaction touching `media_versions`, `media_presentations`,
//! `media_entities`, and content-addressed user/curation tables MUST obey this
//! strict total order to prevent AB-BA deadlocks (including PostgreSQL's
//! implicit foreign-key `FOR KEY SHARE` locks):
//! 1. Transaction-scoped advisory locks (strictly BEFORE any row locks):
//!    - 1a: `source-group:{library_id}:{item_type}:{source_group}`
//!    - 1b: `{library_id}:{item_type}:{provider}:{external_id}` (ascending order)
//!    - 1c: `udk:{scope}` cross-library key scopes (ascending order, Enrich only)
//! 2. Pin libraries, then lock entities, presentations, and versions in
//!    ascending ID order within each relation. Recheck ownership under lock.
//! 3. Lock user and curation state in user, content, collection, playlist order.

use crate::{
    entities::content_keys::{Column as Key, Entity as Keys},
    projections::media_item::Catalog as Entry,
};
use chrono::{DateTime, Utc};
use emby_core::episode_range::{EpisodeCoords, EpisodeSpan};
use std::collections::{HashMap, HashSet};

use crate::error::{DbError, DbResult};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, DbErr, EntityTrait, ExprTrait,
    FromQueryResult, JoinType, Order, QueryFilter, QueryOrder, QuerySelect, RelationTrait,
    TransactionTrait,
    sea_query::{Expr, NullOrdering, OnConflict, Query},
};
use serde_json::Value as JsonValue;

use super::{
    cleanup,
    provider_bindings::{
        ProviderSource, bind_canonical_provider_ids, bindings_for_entities, is_unique_binding,
        matching_provider_owner_with_season, provider_owners_with_season,
        validate_provider_bindings,
    },
    version_locks as locks,
};
use crate::{
    PgPool,
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids::{Column as ProviderCol, Entity as Providers},
        media_presentations::{Column as PresCol, Entity as Presentations},
        media_versions::{Column as VerCol, Entity as MediaVersions, Relation as VerRel},
        remote_episode_catalog::{Column as CatalogCol, Entity as Catalog},
    },
    models::EntityScrapeState,
    orm::{col_eq_any, fetch_optional_value, fetch_rows, fetch_values, orm_db, orm_err},
    repo::{
        VisibilityPolicy, images,
        scrape_tracking::{
            ObservedScrapeIdentity, ScrapeAttachOutcome, TransferredScrapeQueue,
            load_observed_scrape_identity_tx, normalize_observed_pair,
            transfer_synthetic_scrape_queue_tx,
        },
        seaorm_visibility_condition,
        user_data_key::{self, KeySyncExtra, KeySyncMode},
    },
};

/// Resolve a scraped identity without changing the local presentation boundary.
/// Matching metadata is shared by moving only the current presentation's
/// versions to the canonical entity; other directory groups remain intact.
pub(super) enum CanonicalResolution {
    Resolved(Box<CanonicalVersion>),
    /// A candidate target entity resolved before acquiring Tier 2c row locks
    /// vanished, changed provider identity, conflicted, shifted Episode
    /// coordinates, or changed presentation membership while waiting. Callers
    /// MUST roll back; normal updates retry cleanly while conditional attach
    /// returns `TargetChanged`.
    TargetChanged,
    /// The locked source is protected against this operation.
    SourceLocked(i64, Vec<String>),
    /// Pre-remote-I/O observed identity or lock state changed concurrently
    /// before row locks were acquired. Callers MUST roll back with zero
    /// mutations and MUST NOT settle scrape status over the newer state.
    StaleSnapshot,
}

type ExpectedTarget = (i64, Option<EpisodeCoords>);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum IdentityReset {
    #[default]
    None,
    /// A verified title match replaces one presentation's old identity.
    TitleSearch,
    /// An explicit Series identification also resets its unlocked children.
    Manual,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum MetadataLocks {
    #[default]
    ManualEdit,
    RespectItem,
    Import,
}

impl MetadataLocks {
    fn locked_fields(self, fields: &JsonValue) -> DbResult<Vec<String>> {
        match self {
            Self::Import | Self::RespectItem => super::decode_locked_fields(fields),
            Self::ManualEdit => Ok(Vec::new()),
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct CanonicalResolveOptions<'a> {
    pub(super) replace_provider_ids: bool,
    pub(super) write_provider_bindings: bool,
    pub(super) will_sync_key: bool,
    pub(super) expected_target: Option<ExpectedTarget>,
    pub(super) locks: MetadataLocks,
    pub(super) reset: IdentityReset,
    /// `(index_number, index_number_end, clear_index_number_end)` from an
    /// incoming metadata update so multi-episode transitions never claim or
    /// match single-episode direct provider bindings, and Season matches
    /// require the same effective season number.
    pub(super) episode_index_update: (Option<i32>, Option<i32>, bool),
    /// Optional pre-remote-I/O snapshot verified under Tier 2 row locks before
    /// any split, clear, redirect, or provider-binding write.
    pub(super) observed_source: Option<&'a ObservedScrapeIdentity>,
    pub(super) physical: Option<&'a super::MigrationTargetRow>,
    pub(super) season_versions: &'a [i64],
}

/// Bulk pre-mutation snapshot of already-locked `media_entities` rows and
/// their normalized `media_entity_provider_ids`, replacing fragmented per-field
/// queries (`is_locked`, `provider_ids`, `user_data_key`, identities, old keys).
#[derive(FromQueryResult)]
struct LockedEntitySnapshot {
    id: i64,
    item_type: String,
    entity_date_modified: Option<DateTime<Utc>>,
    scrape_status: Option<String>,
    scrape_error: Option<String>,
    scrape_attempted_at: Option<DateTime<Utc>>,
    scrape_next_retry_at: Option<DateTime<Utc>>,
    is_locked: bool,
    locked_fields: JsonValue,
    provider_ids: JsonValue,
    content_id: i64,
    series_entity_id: Option<i64>,
    series_id: Option<i64>,
    series_provider_ids: Option<JsonValue>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
    index_number_end: Option<i32>,
    #[sea_orm(skip)]
    normalized_identities: Vec<(String, String)>,
}

impl LockedEntitySnapshot {
    fn to_observed_scrape_identity(&self, version_id: i64) -> DbResult<ObservedScrapeIdentity> {
        let mut normalized_provider_ids: Vec<(String, String)> = self
            .normalized_identities
            .iter()
            .map(|(provider, external_id)| normalize_observed_pair(provider, external_id))
            .collect();
        normalized_provider_ids.sort();
        normalized_provider_ids.dedup();
        let parent_provider_ids = match (&self.series_entity_id, &self.series_provider_ids) {
            (Some(_), Some(value)) => {
                Some(crate::repo::scrape_tracking::normalize_observed_provider_map(value)?)
            }
            (Some(_), None) => Some(Vec::new()),
            (None, _) => None,
        };
        Ok(ObservedScrapeIdentity {
            version_id,
            entity_id: self.id,
            normalized_provider_ids,
            is_locked: self.is_locked,
            scrape_state: Some(EntityScrapeState {
                status: self.scrape_status.clone(),
                error: self.scrape_error.clone(),
                attempted_at: self.scrape_attempted_at,
                next_retry_at: self.scrape_next_retry_at,
            }),
            entity_date_modified: Some(self.entity_date_modified),
            locked_fields: super::decode_locked_fields(&self.locked_fields)?,
            series_entity_id: self.series_entity_id,
            parent_provider_ids,
            parent_index_number: self.parent_index_number,
            index_number: self.index_number,
            index_number_end: self.index_number_end,
        })
    }

    fn has_provider_ids(&self) -> bool {
        self.provider_ids != serde_json::json!({})
    }

    fn is_reset_or_item_locked(&self, reset: IdentityReset) -> bool {
        // A reset can move the presentation off this entity entirely, losing
        // even unrelated locked fields. Normal enrichment uses per-field locks.
        self.is_locked
            || (reset != IdentityReset::None && self.locked_fields != serde_json::json!([]))
    }

    fn trusted_identities(&self) -> Vec<(String, String)> {
        let mut combined = self.normalized_identities.clone();
        for pair in user_data_key::trusted_provider_pairs_from_json(&self.provider_ids) {
            if is_unique_binding(&self.item_type, &pair.0, &pair.1) && !combined.contains(&pair) {
                combined.push(pair);
            }
        }
        combined
    }

    fn matches_episode_coords(&self, expected: EpisodeCoords) -> bool {
        self.item_type == "Episode"
            && self.series_id == Some(expected.series_id)
            && self.parent_index_number == Some(expected.season)
            && self.index_number == Some(expected.span.start())
            && EpisodeSpan::normalize_end(&self.item_type, self.index_number, self.index_number_end)
                == expected.span.end()
    }
}

async fn load_locked_entity_snapshots(
    transaction: &DatabaseTransaction,
    entity_ids: &[i64],
) -> DbResult<HashMap<i64, LockedEntitySnapshot>> {
    let mut ids = entity_ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    if ids.is_empty() {
        return Ok(HashMap::new());
    }

    let mut query = user_data_key::entity_identity_query();
    query
        .column((MediaEntities, EntCol::Id))
        .column((MediaEntities, EntCol::LockedFields))
        .column((MediaEntities, EntCol::IsLocked))
        .expr_as(
            Expr::col((MediaEntities, EntCol::DateModified)),
            "entity_date_modified",
        )
        .column((MediaEntities, EntCol::ScrapeStatus))
        .column((MediaEntities, EntCol::ScrapeError))
        .column((MediaEntities, EntCol::ScrapeAttemptedAt))
        .column((MediaEntities, EntCol::ScrapeNextRetryAt))
        .column((MediaEntities, Entry::SeriesEntityId))
        .expr_as(Expr::col((MediaEntities, EntCol::Type)), "item_type")
        .and_where(col_eq_any(EntCol::Id, ids.clone()));
    let rows = fetch_rows::<LockedEntitySnapshot>(transaction, &query).await?;
    let bindings = bindings_for_entities(transaction, ids).await?;

    let mut snapshots: HashMap<_, _> = rows.into_iter().map(|row| (row.id, row)).collect();
    for (entity_id, provider, external_id) in bindings {
        if let Some(snapshot) = snapshots.get_mut(&entity_id) {
            snapshot.normalized_identities.push((provider, external_id));
        }
    }
    Ok(snapshots)
}

async fn entity_contents(tx: &DatabaseTransaction, ids: &[i64]) -> DbResult<Vec<i64>> {
    MediaEntities::find()
        .select_only()
        .column(EntCol::ContentId)
        .filter(col_eq_any(EntCol::Id, ids.to_vec()))
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)
}

async fn acquire_udk_scopes_for_entity_in_tx(
    transaction: &DatabaseTransaction,
    current_entity_id: i64,
    matching_entity_id: Option<i64>,
    item_type: &str,
    provider_ids: Option<&JsonValue>,
) -> DbResult<()> {
    let mut scopes = provider_ids
        .map(|pids| user_data_key::cross_library_scopes_for_provider_ids(item_type, pids))
        .unwrap_or_default();
    let mut ids = vec![current_entity_id];
    ids.extend(matching_entity_id);
    if item_type == "Series" {
        ids.extend(relatives(transaction, &ids).await?.into_iter().map(|r| r.0));
    } else if matches!(item_type, "Season" | "Episode") {
        let query = Query::select()
            .column(Entry::SeriesEntityId)
            .from(Entry::Table)
            .and_where(Expr::col(EntCol::Id).is_in(ids.iter().copied()))
            .and_where(Expr::col(Entry::SeriesEntityId).is_not_null())
            .take();
        ids.extend(fetch_values::<i64>(transaction, &query).await?);
    }
    let query = Query::select()
        .column(Key::DataKey)
        .from(Keys)
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::ContentId)).equals((Keys, Key::ContentId)),
        )
        .and_where(col_eq_any(EntCol::Id, ids))
        .take();
    let keys = fetch_values::<String>(transaction, &query).await?;
    scopes.extend(
        keys.iter()
            .filter_map(|key| user_data_key::cross_library_key_lock_scope(key)),
    );
    user_data_key::lock_udk_scopes_advisory_orm(transaction, &scopes).await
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
    effective_season_number: Option<i32>,
) -> DbResult<bool> {
    if let Some((_, Some(coords))) = expected_target
        && coords.span.is_multi_episode()
    {
        return Ok(source.matches_episode_coords(coords)
            && target.matches_episode_coords(coords)
            && source.normalized_identities.is_empty()
            && target.normalized_identities.is_empty());
    }
    if item_type == "Season" {
        let source_season = effective_season_number.or(source.index_number);
        if source.series_id != target.series_id || source_season != target.index_number {
            return Ok(false);
        }
    }
    if !target.has_provider_ids() {
        return Ok(false);
    }
    let owners = provider_owners_with_season(
        transaction,
        library_id,
        item_type,
        ProviderSource::Existing(source.id),
        identities,
        effective_season_number,
    )
    .await?;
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
        if !positive_match
            && owners.iter().any(|(id, p, external)| {
                *id != target.id && p == provider && external == external_id
            })
        {
            return Ok(false);
        }
        if owns_match {
            positive_match = true;
        }
    }
    if !positive_match {
        return Ok(false);
    }
    if let Some((_, Some(coords))) = expected_target
        && (!target.matches_episode_coords(coords) || !source.matches_episode_coords(coords))
    {
        return Ok(false);
    }
    Ok(true)
}

/// Detach or clear `current_entity_id` before re-binding or redirecting:
/// - A conflict during ordinary enrichment splits only this version, whereas
///   an explicit reset keeps the whole presentation together.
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
    shared_entity: bool,
    reset: IdentityReset,
) -> DbResult<(i64, i64)> {
    if reset == IdentityReset::None && presentation_version_count > 1 {
        return locks::split_version_into_singleton_presentation(
            transaction,
            version_id,
            presentation_id,
            current_entity_id,
        )
        .await;
    }

    if shared_entity {
        let provisional_entity_id = locks::create_provisional_entity_with_hints(
            transaction,
            current_entity_id,
            reset == IdentityReset::TitleSearch,
        )
        .await?;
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

struct CanonicalLockPlan<'a> {
    library_id: i64,
    version_id: i64,
    presentation_id: i64,
    current_entity_id: i64,
    matching_entity_id: Option<i64>,
    target_synthetic_version_id: Option<i64>,
    item_type: &'a str,
    is_synthetic: bool,
    reset_descendants: bool,
    season_versions: &'a [i64],
    parents: &'a [i64],
}

struct CanonicalLocks {
    presentation_size: usize,
    shared_entity: bool,
    locked_entities: Vec<i64>,
    locked_descendant_entity_ids: Vec<i64>,
    source_series_child_entities: Vec<i64>,
}

/// Include all descendants of either TV tree in one ordered item-lock pass.
/// The second read also detects a child committed between discovery and the
/// parent lock. A waiter then restarts without acquiring a late item lock.
async fn relatives(
    tx: &DatabaseTransaction,
    roots: &[i64],
) -> DbResult<Vec<(i64, Option<i64>, Option<i64>)>> {
    let browse = Query::select()
        .column(EntCol::Id)
        .from(MediaEntities)
        .and_where(col_eq_any(EntCol::BrowseParentId, roots.to_vec()))
        .take();
    let mut ids = super::hierarchy::tv_descendant_ids(roots);
    ids.union(sea_orm::sea_query::UnionType::All, browse);
    let query = Query::select()
        .columns([EntCol::Id, EntCol::PrimaryVersionId])
        .column(Entry::SeriesEntityId)
        .from(Entry::Table)
        .and_where(Expr::col(EntCol::Id).in_subquery(ids))
        .order_by(EntCol::Id, Order::Asc)
        .take();
    fetch_values(tx, &query).await
}

// Only a hierarchy merge can redirect an existing browse edge. Include the
// destination's parent chain in the same ordered lock pass as the children.
// UNION terminates even on a corrupt cycle, which then includes the target.
async fn merge_ancestors(tx: &DatabaseTransaction, target: Option<i64>) -> DbResult<Vec<i64>> {
    let Some(target) = target else {
        return Ok(Vec::new());
    };
    let query = Query::select()
        .column(EntCol::Id)
        .from(MediaEntities)
        .and_where(Expr::cust_with_values(
            "id IN (WITH RECURSIVE ancestors(id) AS (
                SELECT COALESCE(browse_parent_id, tv_parent_id) FROM media_entities WHERE id=$1
                UNION
                SELECT COALESCE(e.browse_parent_id, e.tv_parent_id)
                FROM ancestors a JOIN media_entities e ON e.id=a.id
            ) SELECT id FROM ancestors)",
            [target],
        ))
        .order_by(EntCol::Id, Order::Asc)
        .take();
    fetch_values(tx, &query).await
}

async fn lock_canonical_rows(
    transaction: &DatabaseTransaction,
    plan: &CanonicalLockPlan<'_>,
) -> DbResult<Option<CanonicalLocks>> {
    let CanonicalLockPlan {
        library_id,
        version_id,
        presentation_id,
        current_entity_id,
        matching_entity_id,
        target_synthetic_version_id,
        item_type,
        is_synthetic,
        reset_descendants,
        season_versions,
        parents,
    } = *plan;
    locks::pin_library_key_share(transaction, library_id).await?;
    let mut roots = vec![current_entity_id];
    roots.extend(matching_entity_id.filter(|&e| e != current_entity_id));
    let tree = item_type == "Series" || (is_synthetic && item_type == "Season" && roots.len() > 1);
    let children = if tree {
        relatives(transaction, &roots).await?
    } else {
        Vec::new()
    };
    let mut update = vec![version_id];
    update.extend(target_synthetic_version_id);
    update.extend_from_slice(season_versions);
    let merge_target = matching_entity_id.filter(|_| target_synthetic_version_id.is_some());
    let ancestors = merge_ancestors(transaction, merge_target).await?;
    let mut entities = roots.clone();
    entities.extend_from_slice(&ancestors);
    let mut locked_descendant_entity_ids = Vec::new();
    let mut source_series_child_entities = Vec::new();
    for &(id, primary, series) in &children {
        entities.push(id);
        if item_type == "Series" && series.is_some_and(|parent| roots.contains(&parent)) {
            locked_descendant_entity_ids.push(id);
            if series == Some(current_entity_id) {
                source_series_child_entities.push(id);
                if reset_descendants {
                    update.extend(primary);
                }
            }
        }
    }
    if let Some(target) = matching_entity_id.filter(|&e| e != current_entity_id) {
        update.extend(locks::entity_version_ids(transaction, target).await?);
    }
    let versions = locks::lock_catalog(transaction, &update, parents, &entities, &[]).await?;
    let matches = |version, entity| {
        versions
            .iter()
            .any(|v| v.id == version && v.entity_id == entity)
    };
    if !versions.iter().any(|v| {
        v.id == version_id
            && v.entity_id == current_entity_id
            && v.presentation_id == presentation_id
    }) || target_synthetic_version_id
        .zip(matching_entity_id)
        .is_some_and(|(v, e)| !matches(v, e))
        || (tree && children != relatives(transaction, &roots).await?)
        || ancestors != merge_ancestors(transaction, merge_target).await?
    {
        return Ok(None);
    }
    if roots.iter().any(|id| ancestors.contains(id)) {
        return Err(DbError::Conflict(
            "Hierarchy merge would create a parent cycle".into(),
        ));
    }
    let presentation_size = versions
        .iter()
        .filter(|v| v.presentation_id == presentation_id)
        .count();
    Ok(Some(CanonicalLocks {
        presentation_size,
        shared_entity: versions
            .iter()
            .any(|v| v.entity_id == current_entity_id && v.presentation_id != presentation_id),
        locked_entities: entities,
        locked_descendant_entity_ids,
        source_series_child_entities,
    }))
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
) -> DbResult<Vec<i64>> {
    let descendants = Query::select()
        .columns([EntCol::Id, EntCol::PrimaryVersionId])
        .from(Entry::Table)
        .and_where(Expr::col(EntCol::TvParentId).in_subquery(super::series_parent_ids(version_id)))
        .and_where(Expr::col(EntCol::Type).is_in(["Season", "Episode"]))
        .and_where(Expr::col(EntCol::IsLocked).eq(false))
        .and_where(Expr::col(EntCol::LockedFields).eq(serde_json::json!([])))
        .order_by_expr(Expr::col(EntCol::Type).eq("Season"), Order::Desc)
        .order_by_with_nulls(Entry::ParentIndexNumber, Order::Asc, NullOrdering::Last)
        .order_by_with_nulls(EntCol::IndexNumber, Order::Asc, NullOrdering::Last)
        .order_by(EntCol::Id, Order::Asc)
        .take();
    let unlocked_descendants: Vec<(i64, Option<i64>)> =
        fetch_values(transaction, &descendants).await?;
    let unlocked_ids: Vec<i64> = unlocked_descendants.iter().map(|(id, _)| *id).collect();
    if !unlocked_ids.is_empty() {
        Providers::delete_many()
            .filter(col_eq_any(ProviderCol::EntityId, unlocked_ids.clone()))
            .exec(transaction)
            .await
            .map_err(orm_err)?;
        let update = Query::update()
            .table(MediaEntities)
            .value(EntCol::TmdbCollectionId, None::<String>)
            .value(EntCol::TmdbCollectionName, None::<String>)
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
            .and_where(col_eq_any(EntCol::Id, unlocked_ids))
            .take();
        transaction.execute(&update).await.map_err(orm_err)?;
    }
    Catalog::delete_many()
        .filter(
            CatalogCol::SeriesEntityId.eq(locks::required_entity_id_for_version_tx(
                transaction,
                version_id,
            )
            .await?),
        )
        .exec(transaction)
        .await
        .map_err(orm_err)?;
    Ok(unlocked_descendants
        .into_iter()
        .filter_map(|(_, primary_version_id)| primary_version_id)
        .collect())
}

fn import_parents(physical: Option<&super::MigrationTargetRow>) -> Vec<i64> {
    physical
        .into_iter()
        .flat_map(|row| [row.parent_id, row.series_id, row.season_id])
        .flatten()
        .collect()
}

async fn resolve_without_provider_change(
    transaction: &DatabaseTransaction,
    version_id: i64,
    provider_ids: Option<&JsonValue>,
    options: CanonicalResolveOptions<'_>,
) -> DbResult<CanonicalResolution> {
    let CanonicalResolveOptions {
        will_sync_key,
        locks,
        observed_source,
        physical,
        season_versions,
        ..
    } = options;
    // When updating Episode/Season coordinates (`index_number` /
    // `parent_index_number`) or `TmdbSeries` without changing normalized
    // `provider_ids`, still acquire Tier 1d cross-library key scopes BEFORE
    // Tier 2 row locks so concurrent upgrades share the same advisory lock.
    let probed = if will_sync_key {
        let (entity_id, item_type) = MediaVersions::find_by_id(version_id)
            .select_only()
            .column(VerCol::EntityId)
            .column(EntCol::Type)
            .join(JoinType::InnerJoin, VerRel::MediaEntities.def())
            .into_tuple::<(i64, String)>()
            .one(transaction)
            .await
            .map_err(orm_err)?
            .ok_or_else(|| orm_err(DbErr::RecordNotFound("version entity".into())))?;
        acquire_udk_scopes_for_entity_in_tx(transaction, entity_id, None, &item_type, provider_ids)
            .await?;
        Some((entity_id, item_type))
    } else {
        None
    };

    let entity_id = if let Some(target) = physical {
        locks::pin_library_key_share(transaction, target.library_id).await?;
        let mut versions = vec![version_id];
        versions.extend_from_slice(season_versions);
        locks::lock_catalog(transaction, &versions, &import_parents(physical), &[], &[]).await?;
        target.verify_locked(transaction, version_id).await?;
        target.entity_id
    } else {
        locks::lock_item_for_edit(transaction, version_id).await?
    };
    if probed.as_ref().is_some_and(|(id, _)| *id != entity_id) {
        return Ok(CanonicalResolution::TargetChanged);
    }
    if observed_source.is_some_and(|obs| obs.entity_id != entity_id) {
        return Ok(CanonicalResolution::StaleSnapshot);
    }
    let mut item_type = probed.map(|(_, kind)| kind).unwrap_or_default();
    let mut import_locks = Vec::new();
    if observed_source.is_some() || locks != MetadataLocks::ManualEdit {
        let snapshots = load_locked_entity_snapshots(transaction, &[entity_id]).await?;
        let Some(snapshot) = snapshots.get(&entity_id) else {
            return Err(orm_err(DbErr::RecordNotFound("source entity".into())));
        };
        item_type.clone_from(&snapshot.item_type);
        if let Some(observed) = observed_source {
            let live = snapshot.to_observed_scrape_identity(version_id)?;
            if !observed.matches_live(&live) {
                return Ok(CanonicalResolution::StaleSnapshot);
            }
        }
        if locks != MetadataLocks::ManualEdit {
            import_locks = locks.locked_fields(&snapshot.locked_fields)?;
            if snapshot.is_locked {
                return Ok(CanonicalResolution::SourceLocked(entity_id, import_locks));
            }
        }
    }
    Ok(CanonicalResolution::Resolved(Box::new(CanonicalVersion {
        import_locks,
        bindings_changed: false,
        entity_id,
        version_id,
        item_type,
        locked_descendant_entity_ids: Vec::new(),
        key_sync_extra: KeySyncExtra::default(),
        unlocked_descendant_representative_ids: Vec::new(),
        redirected_to_existing_entity: false,
        target_is_locked: false,
        source_conflicted: false,
        source_trusted_bindings: Vec::new(),
        transferred_queue: TransferredScrapeQueue::None,
    })))
}

pub(super) async fn synthetic_version_id(
    tx: &DatabaseTransaction,
    entity_id: i64,
) -> DbResult<Option<i64>> {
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

async fn is_effective_multi_episode(
    tx: &DatabaseTransaction,
    entity_id: i64,
    item_type: &str,
    (upd_start, upd_end, clear_end): (Option<i32>, Option<i32>, bool),
) -> DbResult<bool> {
    if item_type != "Episode" {
        return Ok(false);
    }
    let Some((cur_start, cur_end)) = MediaEntities::find_by_id(entity_id)
        .select_only()
        .columns([EntCol::IndexNumber, EntCol::IndexNumberEnd])
        .into_tuple::<(Option<i32>, Option<i32>)>()
        .one(tx)
        .await
        .map_err(orm_err)?
    else {
        return Ok(false);
    };
    let effective_start = upd_start.or(cur_start);
    let effective_end = if clear_end { None } else { upd_end.or(cur_end) };
    Ok(EpisodeSpan::normalize_end(item_type, effective_start, effective_end).is_some())
}

enum CanonicalPreLock {
    Early(CanonicalResolution),
    Proceed(CanonicalPreLockPlan),
}

struct CanonicalPreLockPlan {
    presentation_id: i64,
    library_id: i64,
    item_type: String,
    is_synthetic: bool,
    current_entity_id: i64,
    matching_entity_id: Option<i64>,
    identities: Vec<(String, String)>,
    bindings: Vec<(String, String)>,
    multi_episode_entity: bool,
}

async fn prepare_canonical_pre_lock(
    transaction: &DatabaseTransaction,
    version_id: i64,
    provider_ids: Option<&JsonValue>,
    options: CanonicalResolveOptions<'_>,
) -> DbResult<CanonicalPreLock> {
    let CanonicalResolveOptions {
        replace_provider_ids,
        expected_target,
        reset,
        episode_index_update,
        observed_source,
        ..
    } = options;
    let multi_episode_attach = expected_target
        .and_then(|(id, coords)| coords.filter(|c| c.span.is_multi_episode()).map(|_| id));
    let mut identities = if multi_episode_attach.is_some() {
        Vec::new()
    } else {
        provider_ids
            .map(user_data_key::trusted_provider_pairs_from_json)
            .unwrap_or_default()
    };
    let mut bindings = if multi_episode_attach.is_some() {
        Vec::new()
    } else {
        provider_ids
            .map(super::provider_bindings::provider_pairs)
            .transpose()?
            .unwrap_or_default()
    };
    if bindings.is_empty() && !replace_provider_ids && expected_target.is_none() {
        let resolved =
            resolve_without_provider_change(transaction, version_id, provider_ids, options).await?;
        return Ok(CanonicalPreLock::Early(resolved));
    }

    // Reserve incoming provider identities. The row plan below rechecks
    // the version's presentation and owner after waiting.
    let (presentation_id, library_id, item_type, is_synthetic) =
        locks::version_scope(transaction, version_id).await?;
    let probed_entity_id =
        locks::required_entity_id_for_version_tx(transaction, version_id).await?;
    let multi_episode_entity = multi_episode_attach.is_some()
        || is_effective_multi_episode(
            transaction,
            probed_entity_id,
            &item_type,
            episode_index_update,
        )
        .await?;
    if multi_episode_entity {
        // Multi-episode entities never claim or merge via single-episode direct
        // provider bindings in `media_entity_provider_ids`.
        identities.clear();
        bindings.clear();
    } else {
        identities
            .retain(|(provider, external_id)| is_unique_binding(&item_type, provider, external_id));
        // Keep non-unique hints until binding so a filtered replacement
        // cannot be mistaken for an explicit reset of all providers.
    }
    if bindings.is_empty()
        && !replace_provider_ids
        && reset == IdentityReset::None
        && expected_target.is_none()
    {
        let resolved =
            resolve_without_provider_change(transaction, version_id, provider_ids, options).await?;
        return Ok(CanonicalPreLock::Early(resolved));
    }
    locks::lock_provider_identities(transaction, library_id, &item_type, &bindings).await?;

    // Re-read current entity after waiting on any provider advisory lock.
    let current_entity_id =
        locks::required_entity_id_for_version_tx(transaction, version_id).await?;
    if observed_source.is_some_and(|obs| obs.entity_id != current_entity_id) {
        return Ok(CanonicalPreLock::Early(CanonicalResolution::StaleSnapshot));
    }
    let effective_season_number = (item_type == "Season")
        .then_some(episode_index_update.0)
        .flatten();
    let matching_entity_id = if let Some(expected_id) = multi_episode_attach {
        Some(expected_id)
    } else if multi_episode_entity {
        None
    } else {
        matching_provider_owner_with_season(
            transaction,
            library_id,
            &item_type,
            ProviderSource::Existing(current_entity_id),
            &identities,
            effective_season_number,
        )
        .await?
    };

    if let Some((expected_id, _)) = expected_target
        && matching_entity_id != Some(expected_id)
    {
        return Ok(CanonicalPreLock::Early(CanonicalResolution::TargetChanged));
    }

    Ok(CanonicalPreLock::Proceed(CanonicalPreLockPlan {
        presentation_id,
        library_id,
        item_type,
        is_synthetic,
        current_entity_id,
        matching_entity_id,
        identities,
        bindings,
        multi_episode_entity,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn apply_canonical_redirect(
    transaction: &DatabaseTransaction,
    item_type: &str,
    is_synthetic: bool,
    version_id: i64,
    presentation_id: i64,
    current_entity_id: i64,
    target_entity_id: i64,
    target_synthetic_version_id: Option<i64>,
    preserve_target_catalog: bool,
    allow_source_absorption: bool,
    source_series_child_entities: Vec<i64>,
    key_sync_extra: &mut KeySyncExtra,
) -> DbResult<(i64, i64, TransferredScrapeQueue)> {
    if is_synthetic && matches!(item_type, "Series" | "Season") {
        let target_version_id = target_synthetic_version_id.ok_or_else(|| {
            DbError::InternalError(
                "Synthetic hierarchy metadata target version was not locked".into(),
            )
        })?;
        merge_synthetic_hierarchy_references(
            transaction,
            current_entity_id,
            target_entity_id,
            preserve_target_catalog,
        )
        .await?;
        if allow_source_absorption && item_type == "Series" {
            key_sync_extra
                .repointed_descendant_ids
                .extend(source_series_child_entities);
        }
        let (old_key, transferred_queue) = remove_redundant_synthetic_hierarchy_version(
            transaction,
            version_id,
            presentation_id,
            current_entity_id,
            target_version_id,
        )
        .await?;
        if let Some(old_key) = old_key
            && allow_source_absorption
        {
            key_sync_extra
                .absorbed_source_keys
                .push((old_key, target_entity_id));
        }
        return Ok((target_version_id, target_entity_id, transferred_queue));
    }

    if is_synthetic
        && synthetic_version_id(transaction, target_entity_id)
            .await?
            .is_some()
    {
        return Err(DbError::InternalError(
            "Cannot merge two synthetic hierarchy entities with the same provider identity".into(),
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
    Ok((version_id, target_entity_id, TransferredScrapeQueue::None))
}

async fn reject_manual_group_change(
    transaction: &DatabaseTransaction,
    presentation_id: i64,
    expected_target: Option<ExpectedTarget>,
) -> DbResult<Option<CanonicalResolution>> {
    // The group lock is held. Automatic identification may enrich a
    // manual group, but cannot move it or split any member out of it.
    let mode = Presentations::find_by_id(presentation_id)
        .select_only()
        .column(PresCol::GroupingMode)
        .into_tuple::<String>()
        .one(transaction)
        .await
        .map_err(orm_err)?;
    if mode.as_deref() == Some("manual") {
        if expected_target.is_some() {
            return Ok(Some(CanonicalResolution::TargetChanged));
        }
        return Err(DbError::Conflict(
            "Automatic identification would change a manual group".into(),
        ));
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
async fn resolve_verified_target<'a>(
    transaction: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    identities: &[(String, String)],
    source_snapshot: &LockedEntitySnapshot,
    snapshots: &'a HashMap<i64, LockedEntitySnapshot>,
    locked_entities: &[i64],
    matching_entity_id: Option<i64>,
    expected_target: Option<ExpectedTarget>,
    redirected_to_existing_entity: bool,
    effective_season_number: Option<i32>,
) -> DbResult<Option<Option<&'a LockedEntitySnapshot>>> {
    let Some(target_id) = matching_entity_id else {
        return Ok(Some(None));
    };
    if expected_target.is_none() && !redirected_to_existing_entity {
        return Ok(Some(None));
    }
    if !locked_entities.contains(&target_id) {
        return Ok(None);
    }
    let Some(target) = snapshots.get(&target_id) else {
        return Ok(None);
    };
    let valid = verify_post_lock_target(
        transaction,
        library_id,
        item_type,
        identities,
        source_snapshot,
        target,
        expected_target,
        effective_season_number,
    )
    .await?;
    Ok(valid.then_some(Some(target)))
}

pub(super) async fn canonical_entity_for_version_with_options(
    transaction: &DatabaseTransaction,
    version_id: i64,
    provider_ids: Option<&JsonValue>,
    options: CanonicalResolveOptions<'_>,
) -> DbResult<CanonicalResolution> {
    let CanonicalResolveOptions {
        replace_provider_ids,
        write_provider_bindings,
        expected_target,
        locks,
        reset,
        episode_index_update,
        observed_source,
        ..
    } = options;
    let CanonicalPreLockPlan {
        mut presentation_id,
        library_id,
        item_type,
        is_synthetic,
        mut current_entity_id,
        matching_entity_id,
        identities,
        bindings,
        multi_episode_entity,
    } = match prepare_canonical_pre_lock(transaction, version_id, provider_ids, options).await? {
        CanonicalPreLock::Early(early) => return Ok(early),
        CanonicalPreLock::Proceed(plan) => plan,
    };

    // Tier 1c: always acquire sorted cross-library `user_data_key` advisory locks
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
        shared_entity,
        locked_entities,
        locked_descendant_entity_ids,
        source_series_child_entities,
    }) = lock_canonical_rows(
        transaction,
        &CanonicalLockPlan {
            library_id,
            version_id,
            presentation_id,
            current_entity_id,
            matching_entity_id,
            target_synthetic_version_id,
            item_type: &item_type,
            is_synthetic,
            reset_descendants: reset == IdentityReset::Manual,
            season_versions: options.season_versions,
            parents: &import_parents(options.physical),
        },
    )
    .await?
    else {
        return Ok(CanonicalResolution::TargetChanged);
    };
    if let Some(target) = options.physical {
        target.verify_locked(transaction, version_id).await?;
    }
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
    // Verify pre-remote-I/O identity, hierarchy coordinates, parent bindings,
    // and lock state BEFORE any lock-skip, split, clear, redirect, or write.
    if let Some(observed) = observed_source {
        let live = source_snapshot.to_observed_scrape_identity(version_id)?;
        if !observed.matches_live(&live) {
            return Ok(CanonicalResolution::StaleSnapshot);
        }
    }
    validate_provider_bindings(
        &source_snapshot.item_type,
        &bindings,
        reset == IdentityReset::Manual
            || (locks == MetadataLocks::ManualEdit
                && source_snapshot.scrape_status.as_deref() == Some("needs_confirmation")),
    )?;
    let mut source_trusted_bindings: Vec<(String, String)> = source_snapshot
        .normalized_identities
        .iter()
        .filter(|(provider, _)| user_data_key::TRUSTED_PROVIDERS.contains(&provider.as_str()))
        .cloned()
        .collect();
    source_trusted_bindings.sort();

    let mut import_locks = locks.locked_fields(&source_snapshot.locked_fields)?;
    if locks != MetadataLocks::ManualEdit && source_snapshot.is_reset_or_item_locked(reset) {
        return Ok(CanonicalResolution::SourceLocked(
            initial_entity_id,
            import_locks,
        ));
    }

    // Recheck multi-episode status under the locked source snapshot so a
    // concurrent coordinate change cannot bypass single-episode binding isolation.
    let locked_multi_episode = EpisodeSpan::normalize_end(
        &source_snapshot.item_type,
        episode_index_update.0.or(source_snapshot.index_number),
        if episode_index_update.2 {
            None
        } else {
            episode_index_update.1.or(source_snapshot.index_number_end)
        },
    )
    .is_some();
    if locked_multi_episode != multi_episode_entity {
        return Ok(CanonicalResolution::TargetChanged);
    }

    let effective_season_number = (item_type == "Season")
        .then_some(episode_index_update.0)
        .flatten();
    let redirected_to_existing_entity =
        matching_entity_id.is_some_and(|target| target != initial_entity_id);
    let Some(target_snapshot) = resolve_verified_target(
        transaction,
        library_id,
        &item_type,
        &identities,
        source_snapshot,
        &snapshots,
        &locked_entities,
        matching_entity_id,
        expected_target,
        redirected_to_existing_entity,
        effective_season_number,
    )
    .await?
    else {
        return Ok(CanonicalResolution::TargetChanged);
    };

    let source_conflicted = source_has_conflict(source_snapshot, target_snapshot, &identities);
    // A move or split would discard even unrelated local fields. If a move is
    // allowed, the surviving entity's locks decide which fields can change.
    if (redirected_to_existing_entity || source_conflicted) && !import_locks.is_empty() {
        return Ok(CanonicalResolution::SourceLocked(
            initial_entity_id,
            import_locks,
        ));
    }
    if let Some(target) = target_snapshot {
        import_locks = locks.locked_fields(&target.locked_fields)?;
    }
    if reset != IdentityReset::Manual
        && (redirected_to_existing_entity || source_conflicted)
        && let Some(early) =
            reject_manual_group_change(transaction, presentation_id, expected_target).await?
    {
        return Ok(early);
    }
    let allow_source_absorption = !replace_provider_ids && !source_conflicted;
    let target_is_locked = redirected_to_existing_entity
        && target_snapshot.is_some_and(|target| target.is_reset_or_item_locked(reset));

    // Build pre-mutation isolation rules BEFORE clearing or moving the source.
    let mut key_sync_extra = KeySyncExtra::default();
    if !allow_source_absorption && redirected_to_existing_entity {
        let mut forbidden = HashSet::from([source_snapshot.content_id]);
        if !source_series_child_entities.is_empty() {
            forbidden.extend(entity_contents(transaction, &source_series_child_entities).await?);
            key_sync_extra
                .reidentify_entity_ids
                .extend(source_series_child_entities.iter().copied());
        }
        if let Some(target) = target_snapshot {
            forbidden.remove(&target.content_id);
        }
        key_sync_extra.forbidden_source_keys.extend(forbidden);
    }

    let unlocked_descendant_representative_ids =
        if reset == IdentityReset::Manual && item_type == "Series" {
            reset_unlocked_descendants(transaction, version_id).await?
        } else {
            Vec::new()
        };

    // A confirmed match back to the shared source is enrichment. Detaching
    // and immediately rejoining it would discard the other groups' aliases.
    let confirmed_shared = reset != IdentityReset::None
        && shared_entity
        && matching_entity_id == Some(initial_entity_id);
    if !confirmed_shared && (reset != IdentityReset::None || source_conflicted) {
        (presentation_id, current_entity_id) = detach_or_clear_source_entity(
            transaction,
            version_id,
            presentation_id,
            current_entity_id,
            presentation_size,
            shared_entity,
            reset,
        )
        .await?;
    }

    let mut canonical_version_id = version_id;
    let mut transferred_queue = TransferredScrapeQueue::None;
    if let Some(target_entity_id) = matching_entity_id
        && target_entity_id != current_entity_id
    {
        let preserve_target_catalog = target_is_locked || replace_provider_ids || source_conflicted;
        (canonical_version_id, current_entity_id, transferred_queue) = apply_canonical_redirect(
            transaction,
            &item_type,
            is_synthetic,
            version_id,
            presentation_id,
            current_entity_id,
            target_entity_id,
            target_synthetic_version_id,
            preserve_target_catalog,
            allow_source_absorption,
            source_series_child_entities,
            &mut key_sync_extra,
        )
        .await?;
    }

    let bindings_changed = if write_provider_bindings
        && !target_is_locked
        && !emby_core::metadata_fields::field_locked(&import_locks, "ProviderIds")
    {
        bind_canonical_provider_ids(
            transaction,
            current_entity_id,
            library_id,
            &item_type,
            bindings,
            replace_provider_ids && !redirected_to_existing_entity && !confirmed_shared,
        )
        .await?
    } else {
        false
    };

    Ok(CanonicalResolution::Resolved(Box::new(CanonicalVersion {
        import_locks,
        bindings_changed,
        entity_id: current_entity_id,
        version_id: canonical_version_id,
        item_type,
        locked_descendant_entity_ids,
        key_sync_extra,
        unlocked_descendant_representative_ids,
        redirected_to_existing_entity,
        target_is_locked,
        source_conflicted,
        source_trusted_bindings,
        transferred_queue,
    })))
}

pub(super) struct CanonicalVersion {
    pub(super) import_locks: Vec<String>,
    pub(super) bindings_changed: bool,
    pub(super) entity_id: i64,
    pub(super) version_id: i64,
    pub(super) item_type: String,
    pub(super) locked_descendant_entity_ids: Vec<i64>,
    pub(super) key_sync_extra: KeySyncExtra,
    pub(super) unlocked_descendant_representative_ids: Vec<i64>,
    pub(super) redirected_to_existing_entity: bool,
    pub(super) target_is_locked: bool,
    pub(super) source_conflicted: bool,
    pub(super) source_trusted_bindings: Vec<(String, String)>,
    pub(super) transferred_queue: TransferredScrapeQueue,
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
    expected_episode_coords: Option<EpisodeCoords>,
) -> DbResult<AttachCanonicalOutcome> {
    let outcome = attach_version_to_existing_entity_checked(
        pool,
        version_id,
        expected_target_entity_id,
        incoming_provider_ids,
        expected_episode_coords,
        None,
    )
    .await?;
    Ok(match outcome {
        Some(ScrapeAttachOutcome::Attached { version_id, .. }) => {
            AttachCanonicalOutcome::Attached(version_id)
        }
        None | Some(ScrapeAttachOutcome::TargetChanged) => AttachCanonicalOutcome::TargetChanged,
    })
}

/// Same as [`attach_version_to_existing_entity`], additionally verifying an
/// optional pre-remote-I/O [`ObservedScrapeIdentity`]. Returns `Ok(None)`
/// without mutating anything when the observed source went stale concurrently,
/// and returns the authoritative post-attach snapshot when attached.
pub(super) async fn attach_version_to_existing_entity_checked(
    pool: &PgPool,
    version_id: i64,
    expected_target_entity_id: i64,
    incoming_provider_ids: &JsonValue,
    expected_episode_coords: Option<EpisodeCoords>,
    observed_source: Option<&ObservedScrapeIdentity>,
) -> DbResult<Option<ScrapeAttachOutcome>> {
    let is_multi_episode = expected_episode_coords.is_some_and(|c| c.span.is_multi_episode());
    let incoming_identities =
        user_data_key::trusted_provider_pairs_from_json(incoming_provider_ids);
    if !is_multi_episode && incoming_identities.is_empty() {
        return Ok(Some(ScrapeAttachOutcome::TargetChanged));
    }
    let empty_providers = serde_json::json!({});
    let effective_providers = if is_multi_episode {
        &empty_providers
    } else {
        incoming_provider_ids
    };

    let transaction = orm_db(pool).begin().await.map_err(orm_err)?;
    let canonical = match canonical_entity_for_version_with_options(
        &transaction,
        version_id,
        Some(effective_providers),
        CanonicalResolveOptions {
            replace_provider_ids: false,
            write_provider_bindings: false,
            will_sync_key: true,
            expected_target: Some((expected_target_entity_id, expected_episode_coords)),
            locks: MetadataLocks::RespectItem,
            reset: IdentityReset::None,
            episode_index_update: (None, None, false),
            observed_source,
            physical: None,
            season_versions: &[],
        },
    )
    .await?
    {
        CanonicalResolution::Resolved(canonical) => *canonical,
        CanonicalResolution::StaleSnapshot => {
            transaction.rollback().await.map_err(orm_err)?;
            return Ok(None);
        }
        CanonicalResolution::TargetChanged | CanonicalResolution::SourceLocked(..) => {
            transaction.rollback().await.map_err(orm_err)?;
            return Ok(Some(ScrapeAttachOutcome::TargetChanged));
        }
    };

    if canonical.entity_id != expected_target_entity_id {
        transaction.rollback().await.map_err(orm_err)?;
        return Ok(Some(ScrapeAttachOutcome::TargetChanged));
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
    let post_attach_snapshot =
        load_observed_scrape_identity_tx(&transaction, canonical.version_id, canonical.entity_id)
            .await?
            .ok_or_else(|| {
                DbError::InternalError("Attached canonical entity vanished before commit".into())
            })?;
    transaction.commit().await.map_err(orm_err)?;
    Ok(Some(ScrapeAttachOutcome::Attached {
        version_id: canonical.version_id,
        post_attach_snapshot: Box::new(post_attach_snapshot),
        transferred_queue: canonical.transferred_queue,
    }))
}

/// Resolve a public version to its current playback identity without loading
/// the detail projection. The same snapshot checks library and content access.
pub async fn visible_version_identity(
    pool: &PgPool,
    id: i64,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Option<(i64, String)>> {
    if library_ids.is_empty() {
        return Ok(None);
    }
    MediaVersions::find_by_id(id)
        .select_only()
        .columns([EntCol::ContentId, EntCol::Type])
        .join(JoinType::InnerJoin, VerRel::MediaEntities.def())
        .filter(col_eq_any(VerCol::LibraryId, library_ids.to_vec()))
        .filter(seaorm_visibility_condition("media_entities", policy))
        .into_tuple::<(i64, String)>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

/// Return the one client-visible synthetic version for a canonical TV
/// hierarchy entity. Metadata persistence uses this after identity resolution
/// so remote episode catalogues and child propagation do not follow an alias.
pub async fn canonical_hierarchy_version_id(
    pool: &PgPool,
    version_id: i64,
) -> DbResult<Option<i64>> {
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
    fetch_optional_value(&orm_db(pool), &query).await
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
    source_entity_id: i64,
    target_entity_id: i64,
    preserve_target_catalog: bool,
) -> DbResult<()> {
    for column in [EntCol::BrowseParentId, EntCol::TvParentId] {
        let update = Query::update()
            .table(MediaEntities)
            .value(column, target_entity_id)
            .and_where(column.eq(source_entity_id))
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
            .expr(Expr::val(target_entity_id))
            .columns(fields)
            .from(Catalog)
            .and_where(CatalogCol::SeriesEntityId.eq(source_entity_id))
            .take();
        let mut insert = Query::insert();
        insert
            .into_table(Catalog)
            .columns(std::iter::once(CatalogCol::SeriesEntityId).chain(fields))
            .select_from(source)
            .map_err(|err| DbError::InternalError(err.to_string()))?
            .on_conflict(
                OnConflict::columns([
                    CatalogCol::SeriesEntityId,
                    CatalogCol::SeasonNumber,
                    CatalogCol::EpisodeNumber,
                ])
                .do_nothing()
                .to_owned(),
            );
        transaction.execute(&insert).await.map_err(orm_err)?;
    }
    Catalog::delete_many()
        .filter(CatalogCol::SeriesEntityId.eq(source_entity_id))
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
) -> DbResult<(Option<i64>, TransferredScrapeQueue)> {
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
        return Err(DbError::InternalError(
            "Refusing to remove a non-singleton synthetic hierarchy presentation".into(),
        ));
    }

    let transferred_queue =
        transfer_synthetic_scrape_queue_tx(transaction, source_version_id, target_version_id)
            .await?;

    locks::migrate_version_references(transaction, &[source_version_id], &[target_version_id])
        .await?;

    MediaVersions::delete_by_id(source_version_id)
        .exec(transaction)
        .await
        .map_err(orm_err)?;
    cleanup::delete_empty_presentations(transaction, vec![source_presentation_id]).await?;
    let absorbed_key = cleanup::delete_entity_if_unused(transaction, source_entity_id).await?;
    Ok((absorbed_key, transferred_queue))
}

/// Only these item types expose sibling versions in detail and playback responses.
pub const MULTI_VERSION_ITEM_TYPES: [&str; 2] = ["Movie", "Episode"];

pub enum MergeVersionsResult {
    Merged(Vec<String>),
    MissingItem(i64),
    Incompatible,
}

/// Keep the requested file on the canonical item, including its provider
/// bindings. Detach the other files that the detail endpoint lists as sources.
/// Legacy inline alternatives on the selected file are removed atomically.
pub async fn remove_alternate_media_sources(pool: &PgPool, id: i64) -> DbResult<bool> {
    let (tx, family) = locks::begin_version_change(&orm_db(pool), &[id]).await?;
    let Some(selected) = family.iter().find(|v| v.id == id) else {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(false);
    };
    let mut detached = Vec::new();
    if family.len() > 1
        && !selected.is_synthetic
        && MediaEntities::find_by_id(selected.entity_id)
            .filter(EntCol::Type.is_in(MULTI_VERSION_ITEM_TYPES))
            .filter(EntCol::IsFolder.eq(false))
            .select_only()
            .column(EntCol::Id)
            .into_tuple::<i64>()
            .one(&tx)
            .await
            .map_err(orm_err)?
            .is_some()
    {
        for sibling in family.iter().filter(|v| v.id != id && !v.is_synthetic) {
            locks::split_version_into_singleton_presentation(
                &tx,
                sibling.id,
                sibling.presentation_id,
                sibling.entity_id,
            )
            .await?;
            detached.push(sibling.presentation_id);
        }
    }
    let changed = !detached.is_empty();
    if changed && !detached.contains(&selected.presentation_id) {
        locks::mark_manual(&tx, vec![selected.presentation_id]).await?;
    }
    cleanup::delete_empty_presentations(&tx, detached).await?;
    let update = Query::update()
        .table(MediaVersions)
        .value(
            VerCol::MediaSources,
            Expr::cust("jsonb_build_array(media_sources->0)"),
        )
        .value(VerCol::DateModified, Expr::current_timestamp())
        .and_where(VerCol::Id.eq(id))
        .and_where(Expr::cust("jsonb_typeof(media_sources) = 'array'"))
        .and_where(Expr::cust("media_sources->1 IS NOT NULL"))
        .take();
    let trimmed = tx.execute(&update).await.map_err(orm_err)?.rows_affected() > 0;
    tx.commit().await.map_err(orm_err)?;
    Ok(changed || trimmed)
}

/// Validate all requested IDs against the same locked membership snapshot
/// used to move the files. The primary is always the first requested ID.
pub async fn merge_versions_into_primary(
    pool: &PgPool,
    primary_version_id: i64,
    secondary_version_ids: &[i64],
) -> DbResult<MergeVersionsResult> {
    let mut seen = HashSet::new();
    let requested_ids = std::iter::once(primary_version_id)
        .chain(secondary_version_ids.iter().copied())
        .filter(|id| seen.insert(*id))
        .collect::<Vec<_>>();
    if requested_ids.len() < 2 {
        return Ok(MergeVersionsResult::Merged(Vec::new()));
    }
    let (tx, family) = locks::begin_version_change(&orm_db(pool), &requested_ids).await?;
    let by_id: HashMap<_, _> = family
        .into_iter()
        .filter(|v| seen.contains(&v.id))
        .map(|v| (v.id, v))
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
    let types = MediaEntities::find()
        .select_only()
        .columns([EntCol::Type, EntCol::IsFolder])
        .filter(col_eq_any(
            EntCol::Id,
            by_id.values().map(|v| v.entity_id).collect::<Vec<_>>(),
        ))
        .distinct()
        .into_tuple::<(String, bool)>()
        .all(&tx)
        .await
        .map_err(orm_err)?;
    let compatible = matches!(
        types.as_slice(),
        [(kind, false)] if MULTI_VERSION_ITEM_TYPES.contains(&kind.as_str())
    );
    if !compatible
        || by_id
            .values()
            .any(|v| v.library_id != primary.library_id || v.is_synthetic)
    {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(MergeVersionsResult::Incompatible);
    }

    // Protect both the destination and any surviving fragments. A directory
    // hint can never override an explicit membership decision on rescan.
    let groups = by_id
        .values()
        .map(|v| v.presentation_id)
        .collect::<Vec<_>>();
    locks::mark_manual(&tx, groups).await?;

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
        .value(VerCol::DateModified, Expr::current_timestamp())
        .and_where(col_eq_any(VerCol::Id, secondary_ids.to_vec()))
        .take();
    tx.execute(&move_versions).await.map_err(orm_err)?;
    cleanup::delete_empty_presentations(&tx, secondary_presentation_ids).await?;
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
) -> DbResult<Vec<String>> {
    let paths = images::entity_image_paths_on(tx, &secondary_ids).await?;
    let mut removed = cleanup::delete_empty_entities(tx, secondary_ids).await?;
    if removed.is_empty() {
        return Ok(Vec::new());
    }
    removed.sort_unstable_by_key(|(id, _)| *id);
    let provisional_source_keys = removed.into_iter().map(|(_, key)| key).collect::<Vec<_>>();
    user_data_key::merge_absorbed_entity_keys_into_target_orm(
        tx,
        &provisional_source_keys,
        primary_entity_id,
    )
    .await?;
    images::unreferenced_paths_on(tx, &paths).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn observed_scrape_identity_detects_entity_provider_hierarchy_and_lock_drift() -> DbResult<()> {
        use crate::repo::scrape_tracking::normalize_observed_provider_map;

        let t0 = Utc::now();
        let observed = ObservedScrapeIdentity {
            version_id: 100,
            entity_id: 42,
            normalized_provider_ids: normalize_observed_provider_map(&json!({
                "Tmdb": "27205",
                "Imdb": "TT1375666",
                "Custom": "AbC"
            }))?,
            is_locked: false,
            locked_fields: vec!["Overview".into()],
            scrape_state: Some(EntityScrapeState::default()),
            entity_date_modified: Some(Some(t0)),
            series_entity_id: Some(7),
            parent_provider_ids: Some(vec![("tmdb".into(), "1396".into())]),
            parent_index_number: Some(1),
            index_number: Some(3),
            index_number_end: None,
        };
        let base_live = ObservedScrapeIdentity {
            version_id: 100,
            entity_id: 42,
            normalized_provider_ids: vec![
                ("custom".to_string(), "AbC".to_string()),
                ("imdb".to_string(), "tt1375666".to_string()),
                ("tmdb".to_string(), "27205".to_string()),
            ],
            is_locked: false,
            locked_fields: vec!["Overview".into()],
            scrape_state: Some(EntityScrapeState::default()),
            entity_date_modified: Some(Some(t0)),
            series_entity_id: Some(7),
            parent_provider_ids: Some(vec![("tmdb".into(), "1396".into())]),
            parent_index_number: Some(1),
            index_number: Some(3),
            index_number_end: None,
        };
        assert!(observed.matches_live(&base_live));
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            entity_date_modified: Some(Some(t0 + chrono::Duration::microseconds(1))),
            ..base_live.clone()
        }));
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            entity_date_modified: Some(None),
            ..base_live.clone()
        }));
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            scrape_state: None,
            ..base_live.clone()
        }));
        assert!(
            !observed.matches_live(&base_live.clone().with_scrape_state(EntityScrapeState {
                error: Some("later failure".into()),
                ..Default::default()
            }))
        );
        // Different entity ID (version moved/split concurrently)
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            entity_id: 43,
            ..base_live.clone()
        }));
        // Concurrent manual identity edit
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            normalized_provider_ids: vec![
                ("custom".to_string(), "AbC".to_string()),
                ("imdb".to_string(), "tt1375666".to_string()),
                ("tmdb".to_string(), "99999".to_string()),
            ],
            ..base_live.clone()
        }));
        // Concurrent identity reset
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            normalized_provider_ids: vec![],
            ..base_live.clone()
        }));
        // Concurrent LockData toggle
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            is_locked: true,
            ..base_live.clone()
        }));
        // Concurrent locked_fields edit
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            locked_fields: vec!["Overview".into(), "ProviderIds".into()],
            ..base_live.clone()
        }));
        // Concurrent parent series reparenting or re-identification
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            series_entity_id: Some(8),
            ..base_live.clone()
        }));
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            parent_provider_ids: Some(vec![("tmdb".into(), "9999".into())]),
            ..base_live.clone()
        }));
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            parent_provider_ids: Some(vec![]),
            ..base_live.clone()
        }));
        // Concurrent episode/season coordinate edits
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            parent_index_number: Some(2),
            ..base_live.clone()
        }));
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            index_number: Some(4),
            ..base_live.clone()
        }));
        assert!(!observed.matches_live(&ObservedScrapeIdentity {
            index_number_end: Some(4),
            ..base_live
        }));
        Ok(())
    }

    #[test]
    fn metadata_locks_loads_db_locks_for_both_import_and_respect_item() -> DbResult<()> {
        let fields = json!(["ProviderIds", "Overview"]);
        assert_eq!(
            MetadataLocks::Import.locked_fields(&fields)?,
            vec!["ProviderIds".to_string(), "Overview".to_string()]
        );
        assert_eq!(
            MetadataLocks::RespectItem.locked_fields(&fields)?,
            vec!["ProviderIds".to_string(), "Overview".to_string()]
        );
        assert!(MetadataLocks::ManualEdit.locked_fields(&fields)?.is_empty());
        Ok(())
    }
}
