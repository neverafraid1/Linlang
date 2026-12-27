//! Content-addressed `user_data_key` derivation, locked version-to-key resolution,
//! and transactional state migration.
//!
//! Aligns with Emby's `UserDataKey` model so watch progress, play counts,
//! favorites, ratings, collections, and playlists bind to logical content
//! identity rather than volatile `media_versions(id)` rows.

use crate::{
    entities::{
        collection_items::{Column as CollectionItemCol, Entity as CollectionItems},
        collections::{Column as CollectionCol, Entity as Collections},
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        playlist_items::{Column as PlaylistItemCol, Entity as PlaylistItems},
        playlists::{Column as PlaylistCol, Entity as Playlists},
        user_item_data::{Column as DataCol, Entity as UserItemData},
        users::{Column as UserCol, Entity as Users},
    },
    orm::{col_eq_any, orm_db, orm_err},
};
use emby_core::error::AppResult;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, ExprTrait,
    FromQueryResult, JoinType, Order, QueryFilter, QueryOrder, QuerySelect, Statement,
    TransactionTrait,
    sea_query::{Expr, IntoIden, LockType, Query, SelectStatement, TableRef, UnionType},
};
use serde_json::Value as JsonValue;
use sqlx::PgPool;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeySyncMode {
    /// Normal first identification or cross-provider enrichment: safely merges
    /// provisional `entity:{id}` and unused provider alias rows into a newly
    /// changed canonical key.
    Enrich,
    /// Explicit identity replacement, re-identification, or metadata reset:
    /// updates `media_entities.user_data_key` only and never merges old keys.
    Reidentify,
}

/// Additional per-transaction key-sync directives produced during canonical
/// entity absorption or re-identification. Normal single-entity updates pass
/// `&KeySyncExtra::default()`.
#[derive(Debug, Default)]
pub struct KeySyncExtra {
    /// `(old_key, target_entity_id)` pairs from non-conflicting source entities
    /// deleted during safe entity absorption.
    pub absorbed_source_keys: Vec<(String, i64)>,
    /// Season/Episode entities repointed from an absorbed Series into a
    /// surviving Series during safe `Enrich` absorption; their prior trusted
    /// coordinate keys migrate cleanly even if the surviving Series didn't copy
    /// the absorbed Series's weaker provider bindings.
    pub repointed_descendant_ids: Vec<i64>,
    /// Specific entities inside `entity_ids` (e.g. repointed children of a
    /// re-identified or conflicted source Series) that MUST sync in
    /// [`KeySyncMode::Reidentify`] mode with zero state migration.
    pub reidentify_entity_ids: Vec<i64>,
    /// Pre-mutation keys owned by a re-identified or conflicted source
    /// entity/descendant that MUST NEVER be migrated as aliases into the target.
    pub forbidden_source_keys: Vec<String>,
}

impl KeySyncExtra {
    pub fn has_pending_work(&self) -> bool {
        !self.absorbed_source_keys.is_empty()
            || !self.repointed_descendant_ids.is_empty()
            || !self.reidentify_entity_ids.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntityUserDataKeys {
    pub canonical_key: String,
    pub alias_keys: Vec<String>,
}

pub fn entity_fallback_key(entity_id: i64) -> String {
    format!("entity:{entity_id}")
}

pub fn is_entity_fallback_key(key: &str) -> bool {
    key.starts_with("entity:")
}

fn normalized_provider_id(provider_ids: &JsonValue, provider: &str) -> Option<String> {
    let ids = provider_ids.as_object()?;
    ids.iter().find_map(|(key, value)| {
        if !key.eq_ignore_ascii_case(provider) {
            return None;
        }
        let trimmed = value.as_str()?.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_ascii_lowercase())
    })
}

fn trusted_provider_ids(value: &JsonValue) -> impl Iterator<Item = (&'static str, String)> {
    ["tmdb", "tvdb", "imdb", "bangumi"]
        .into_iter()
        .filter_map(move |provider| {
            normalized_provider_id(value, provider).map(|id| (provider, id))
        })
}

fn push_unique(candidates: &mut Vec<String>, seen: &mut HashSet<String>, key: String) {
    if seen.insert(key.clone()) {
        candidates.push(key);
    }
}

/// Derive the canonical `user_data_key` and ordered secondary alias keys for
/// a logical media entity.
///
/// For `Season` and `Episode`, when the parent `Series` already carries trusted
/// provider IDs (`series_provider_ids`), the child's own `TmdbSeries` field is
/// intentionally NOT added as an alias so re-identifying a Series never treats
/// a stale `TmdbSeries` from the old show as a mergeable alias of the new show.
pub fn derive_entity_user_data_keys(
    entity_id: i64,
    item_type: &str,
    provider_ids: &JsonValue,
    series_provider_ids: Option<&JsonValue>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
) -> EntityUserDataKeys {
    let mut candidates = Vec::new();
    let mut seen = HashSet::new();

    match item_type {
        "Series" => {
            for (provider, id) in trusted_provider_ids(provider_ids) {
                push_unique(
                    &mut candidates,
                    &mut seen,
                    format!("series:{provider}:{id}"),
                );
            }
        }
        "Season" | "Episode" => {
            let (prefix, suffix) = if item_type == "Season" {
                ("season", index_number.map(|season| format!("s{season}")))
            } else {
                (
                    "episode",
                    parent_index_number
                        .zip(index_number)
                        .map(|(season, episode)| format!("s{season}:e{episode}")),
                )
            };
            if let Some(suffix) = suffix {
                for (provider, series_id) in series_provider_ids
                    .into_iter()
                    .flat_map(trusted_provider_ids)
                {
                    push_unique(
                        &mut candidates,
                        &mut seen,
                        format!("{prefix}:{provider}:{series_id}:{suffix}"),
                    );
                }
                if candidates.is_empty()
                    && let Some(series_tmdb) = normalized_provider_id(provider_ids, "TmdbSeries")
                {
                    push_unique(
                        &mut candidates,
                        &mut seen,
                        format!("{prefix}:tmdb:{series_tmdb}:{suffix}"),
                    );
                }
            }
            for (provider, id) in trusted_provider_ids(provider_ids) {
                push_unique(
                    &mut candidates,
                    &mut seen,
                    format!("{prefix}:{provider}_id:{id}"),
                );
            }
        }
        other => {
            // Movies and other non-TV items prefer IMDb over TVDB, with Bangumi lowest priority.
            let prefix = other.trim().to_ascii_lowercase();
            if !prefix.is_empty() {
                for provider in ["tmdb", "imdb", "tvdb", "bangumi"] {
                    if let Some(id) = normalized_provider_id(provider_ids, provider) {
                        push_unique(
                            &mut candidates,
                            &mut seen,
                            format!("{prefix}:{provider}:{id}"),
                        );
                    }
                }
            }
        }
    }

    let mut iter = candidates.into_iter();
    EntityUserDataKeys {
        canonical_key: iter
            .next()
            .unwrap_or_else(|| entity_fallback_key(entity_id)),
        alias_keys: iter.collect(),
    }
}

/// Derives the initial `user_data_key` for an uninserted `media_entities` row.
/// Returns `""` when no provider-backed key exists so PostgreSQL's `BEFORE INSERT`
/// trigger automatically assigns `'entity:' || NEW.id::text` after allocating
/// the identity primary key.
pub fn derive_entity_user_data_key_for_insert(
    item_type: &str,
    provider_ids: &JsonValue,
    series_provider_ids: Option<&JsonValue>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
) -> String {
    let derived = derive_entity_user_data_keys(
        0,
        item_type,
        provider_ids,
        series_provider_ids,
        parent_index_number,
        index_number,
    );
    if is_entity_fallback_key(&derived.canonical_key) {
        String::new()
    } else {
        derived.canonical_key
    }
}

/// Determine which source keys may be safely merged into `new_keys.canonical_key`
/// when an entity transitions from `old_key` to `new_keys`.
///
/// Safety invariants:
/// - `KeySyncMode::Reidentify` (explicit re-identification / reset): NEVER merge.
/// - No canonical key change (`old_key == new_keys.canonical_key`): NEVER merge
///   (avoids unnecessary locks/WAL on refreshes and prevents re-copying active
///   cross-library aliases over user edits).
/// - Fallback destination (`entity:{id}`): NEVER merge.
/// - Provisional fallback (`entity:{id}`) or valid alias transition under
///   `KeySyncMode::Enrich`: returns candidate source keys (which `merge_content_keys_in_tx_orm`
///   further restricts to keys with zero live `media_entities` references).
pub fn collect_safe_merge_source_keys(
    entity_id: i64,
    old_key: &str,
    new_keys: &EntityUserDataKeys,
    mode: KeySyncMode,
) -> Vec<String> {
    if mode == KeySyncMode::Reidentify
        || is_entity_fallback_key(&new_keys.canonical_key)
        || old_key == new_keys.canonical_key
    {
        return Vec::new();
    }

    let mut sources = Vec::new();
    let mut seen = HashSet::new();
    let fallback = entity_fallback_key(entity_id);
    if !old_key.is_empty()
        && (old_key == fallback || new_keys.alias_keys.iter().any(|alias| alias == old_key))
        && seen.insert(old_key.to_string())
    {
        sources.push(old_key.to_string());
    }

    for alias in &new_keys.alias_keys {
        if alias != &new_keys.canonical_key && seen.insert(alias.clone()) {
            sources.push(alias.clone());
        }
    }

    sources
}

/// Map a content `user_data_key` to its cross-library advisory lock scope so
/// concurrent upgrades of the SAME trusted source key across two libraries
/// serialize their "last live reference disappeared" migration check.
///
/// Provisional `entity:{uuid}` keys are unique to one entity and can never be
/// shared across libraries, so they return `None` (0 advisory locks).
/// TV `series`/`season`/`episode` keys collapse onto a single show-level scope
/// (`udk:show:{provider}:{id}`) so a 500-episode Series takes 1 lock instead of 500.
pub fn cross_library_key_lock_scope(data_key: &str) -> Option<String> {
    let mut parts = data_key.split(':');
    let kind = parts.next()?;
    if kind == "entity" {
        return None;
    }
    let provider = parts.next()?;
    let external_id = parts.next()?;
    let norm_provider = provider.strip_suffix("_id").unwrap_or(provider);
    if norm_provider.is_empty() || external_id.is_empty() {
        return None;
    }
    match kind {
        "movie" => Some(format!("udk:movie:{norm_provider}:{external_id}")),
        "series" | "season" | "episode" => Some(format!("udk:show:{norm_provider}:{external_id}")),
        _ => Some(format!("udk:{kind}:{norm_provider}:{external_id}")),
    }
}

/// Derive Tier 1d cross-library advisory lock scopes from the exact keys
/// [`derive_entity_user_data_keys`] would emit for `(item_type, provider_ids)`
/// (covering `Tmdb`/`Tvdb`/`Imdb`/`Bangumi` AND standalone `TmdbSeries` on Season/Episode).
pub fn cross_library_scopes_for_provider_ids(
    item_type: &str,
    provider_ids: &JsonValue,
) -> Vec<String> {
    let derived = derive_entity_user_data_keys(0, item_type, provider_ids, None, Some(1), Some(1));
    let mut scopes = Vec::new();
    for key in std::iter::once(derived.canonical_key).chain(derived.alias_keys) {
        if let Some(scope) = cross_library_key_lock_scope(&key) {
            scopes.push(scope);
        }
    }
    scopes.sort();
    scopes.dedup();
    scopes
}

/// Acquire Tier 1d cross-library `user_data_key` advisory locks in ascending
/// lexicographic order BEFORE acquiring any Tier 2 row locks.
pub(crate) async fn lock_udk_scopes_advisory_orm(
    tx: &DatabaseTransaction,
    scopes: &[String],
) -> AppResult<()> {
    let mut sorted = scopes.to_vec();
    sorted.sort();
    sorted.dedup();
    for scope in &sorted {
        crate::repo::lock_text_advisory_orm(tx, scope).await?;
    }
    Ok(())
}

/// Live locked snapshot of a `media_versions` row and its canonical `media_entities` row
/// acquired under Tier 2a (`media_versions FOR SHARE`) -> Tier 2c (`media_entities FOR SHARE`).
#[derive(Debug, Clone)]
struct LockedVersionEntity {
    user_data_key: String,
    media_type: String,
    provider_ids: JsonValue,
    series_id: Option<i64>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
}

#[derive(Debug, sea_orm::DerivePartialModel)]
#[sea_orm(entity = "crate::entities::media_entities::Entity")]
struct LockedEntityPartial {
    id: i64,
    user_data_key: String,
    r#type: String,
    provider_ids: JsonValue,
    series_id: Option<i64>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
}

async fn lock_version_entity_ids_orm(
    tx: &DatabaseTransaction,
    version_ids: &[i64],
) -> AppResult<(Vec<(i64, i64)>, Vec<i64>)> {
    if version_ids.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut unique_versions = version_ids.to_vec();
    unique_versions.sort_unstable();
    unique_versions.dedup();

    // Tier 2a: lock versions in ascending ID order (`FOR SHARE`) and read live `entity_id`.
    let version_entities: Vec<(i64, i64)> = MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .column(VerCol::EntityId)
        .filter(col_eq_any(VerCol::Id, unique_versions))
        .order_by_asc(VerCol::Id)
        .lock_shared()
        .into_tuple::<(i64, i64)>()
        .all(tx)
        .await
        .map_err(orm_err)?;

    let mut entity_ids: Vec<i64> = version_entities.iter().map(|(_, e)| *e).collect();
    entity_ids.sort_unstable();
    entity_ids.dedup();
    Ok((version_entities, entity_ids))
}

async fn resolve_locked_version_entities_orm(
    tx: &DatabaseTransaction,
    version_ids: &[i64],
) -> AppResult<HashMap<i64, LockedVersionEntity>> {
    let (version_entities, entity_ids) = lock_version_entity_ids_orm(tx, version_ids).await?;
    if entity_ids.is_empty() {
        return Ok(HashMap::new());
    }
    // Tier 2c: lock live entities in ascending ID order (`FOR SHARE`).
    let entity_rows: HashMap<i64, LockedVersionEntity> = MediaEntities::find()
        .filter(col_eq_any(EntCol::Id, entity_ids))
        .order_by_asc(EntCol::Id)
        .lock_shared()
        .into_partial_model::<LockedEntityPartial>()
        .all(tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|p| {
            (
                p.id,
                LockedVersionEntity {
                    user_data_key: p.user_data_key,
                    media_type: p.r#type,
                    provider_ids: p.provider_ids,
                    series_id: p.series_id,
                    parent_index_number: p.parent_index_number,
                    index_number: p.index_number,
                },
            )
        })
        .collect();

    Ok(version_entities
        .into_iter()
        .filter_map(|(version_id, entity_id)| {
            entity_rows
                .get(&entity_id)
                .map(|info| (version_id, info.clone()))
        })
        .collect())
}

/// SeaORM `DatabaseTransaction` counterpart of [`resolve_version_data_keys_locked`],
/// strictly obeying `Tier 2a (media_versions ORDER BY id FOR SHARE)` ->
/// `Tier 2c (media_entities ORDER BY id FOR SHARE)`.
pub(crate) async fn resolve_version_data_keys_locked_orm(
    tx: &DatabaseTransaction,
    version_ids: &[i64],
) -> AppResult<HashMap<i64, String>> {
    let (versions, entity_ids) = lock_version_entity_ids_orm(tx, version_ids).await?;
    if entity_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let keys: HashMap<i64, String> = MediaEntities::find()
        .select_only()
        .column(EntCol::Id)
        .column(EntCol::UserDataKey)
        .filter(col_eq_any(EntCol::Id, entity_ids))
        .order_by_asc(EntCol::Id)
        .lock_shared()
        .into_tuple::<(i64, String)>()
        .all(tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .collect();

    Ok(versions
        .into_iter()
        .filter_map(|(version, entity)| keys.get(&entity).map(|key| (version, key.clone())))
        .collect())
}

/// SeaORM `DatabaseTransaction` counterpart of [`resolve_single_version_data_key_locked`].
pub(crate) async fn resolve_single_version_data_key_locked_orm(
    tx: &DatabaseTransaction,
    version_id: i64,
) -> AppResult<Option<String>> {
    let mut map = resolve_version_data_keys_locked_orm(tx, &[version_id]).await?;
    Ok(map.remove(&version_id))
}

/// Opaque [`crate::DbTransaction`] wrapper around [`resolve_single_version_data_key_locked_orm`].
pub async fn resolve_single_version_data_key_locked_in_tx(
    tx: &crate::DbTransaction,
    version_id: i64,
) -> AppResult<Option<String>> {
    resolve_single_version_data_key_locked_orm(tx.conn(), version_id).await
}

/// Extracts normalized `(provider_lower, external_id_lower)` pairs for trusted
/// external providers (`Tmdb`, `Tvdb`, `Imdb`, `Bangumi`) from a `provider_ids` JSON object.
pub fn trusted_provider_pairs_from_json(value: &serde_json::Value) -> Vec<(String, String)> {
    trusted_provider_ids(value)
        .map(|(provider, id)| (provider.to_owned(), id))
        .collect()
}

/// A supplied identity needs positive evidence. Extra providers are fine, but
/// at least one ID must match and no shared provider may disagree.
pub fn has_trusted_provider_conflict(
    expected: &[(String, String)],
    actual_json: &serde_json::Value,
) -> bool {
    if expected.is_empty() {
        return false;
    }
    let actual = trusted_provider_pairs_from_json(actual_json);
    let mut matched = false;
    for (provider, expected_id) in expected {
        let Some((_, actual_id)) = actual
            .iter()
            .find(|(p, _)| p.eq_ignore_ascii_case(provider))
        else {
            continue;
        };
        if !expected_id.eq_ignore_ascii_case(actual_id) {
            return true;
        }
        matched = true;
    }
    !matched
}

/// Local identity observed during resolution, including evidence that the
/// source may lack (e.g. a direct Episode ID without a SeriesId).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationTarget {
    pub version_id: i64,
    pub user_data_key: String,
    provider_ids: JsonValue,
    series_id: Option<i64>,
    series_key: Option<String>,
    series_provider_ids: Option<JsonValue>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
}

#[derive(FromQueryResult)]
struct MigrationTargetQueryRow {
    version_id: i64,
    user_data_key: String,
    provider_ids: JsonValue,
    series_id: Option<i64>,
    series_key: Option<String>,
    series_provider_ids: Option<JsonValue>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
}

impl From<MigrationTargetQueryRow> for MigrationTarget {
    fn from(row: MigrationTargetQueryRow) -> Self {
        Self {
            version_id: row.version_id,
            user_data_key: row.user_data_key,
            provider_ids: row.provider_ids,
            series_id: row.series_id,
            series_key: row.series_key,
            series_provider_ids: row.series_provider_ids,
            parent_index_number: row.parent_index_number,
            index_number: row.index_number,
        }
    }
}

// Both optimistic migration snapshots and locked key sync resolve series_id
// through the parent version, including children with no local Series.
fn entity_identity_query() -> SelectStatement {
    Query::select()
        .columns(
            [
                EntCol::UserDataKey,
                EntCol::ProviderIds,
                EntCol::ParentIndexNumber,
                EntCol::IndexNumber,
            ]
            .map(|col| (MediaEntities, col)),
        )
        .expr_as(
            Expr::col(("se", EntCol::ProviderIds)),
            "series_provider_ids",
        )
        .from(MediaEntities)
        .join_as(
            JoinType::LeftJoin,
            MediaVersions,
            "sv",
            Expr::col(("sv", VerCol::Id)).equals((MediaEntities, EntCol::SeriesId)),
        )
        .join_as(
            JoinType::LeftJoin,
            MediaEntities,
            "se",
            Expr::col(("se", EntCol::Id)).equals(("sv", VerCol::EntityId)),
        )
        .take()
}

/// Capture local keys and TV hierarchy in one statement for the entire batch.
/// The snapshot is optimistic until both versions and entities are locked.
pub async fn migration_targets_for_versions(
    pool: &PgPool,
    version_ids: &[i64],
) -> AppResult<HashMap<i64, MigrationTarget>> {
    if version_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut query = entity_identity_query();
    query
        .expr_as(Expr::col((MediaVersions, VerCol::Id)), "version_id")
        .column((MediaEntities, EntCol::SeriesId))
        .expr_as(Expr::col(("se", EntCol::UserDataKey)), "series_key")
        .inner_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)),
        )
        .and_where(col_eq_any(VerCol::Id, version_ids.to_vec()));
    let rows = MigrationTargetQueryRow::find_by_statement(DbBackend::Postgres.build(&query))
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows
        .into_iter()
        .map(|row| (row.version_id, row.into()))
        .collect())
}

impl MigrationTarget {
    fn matches_locked(
        &self,
        live: &LockedVersionEntity,
        series: Option<&LockedVersionEntity>,
    ) -> bool {
        if self.user_data_key != live.user_data_key
            || has_trusted_provider_conflict(
                &trusted_provider_pairs_from_json(&self.provider_ids),
                &live.provider_ids,
            )
        {
            return false;
        }
        if !matches!(live.media_type.as_str(), "Season" | "Episode") {
            return true;
        }
        if self.series_id != live.series_id
            || self.index_number != live.index_number
            || (live.media_type == "Episode"
                && self.parent_index_number != live.parent_index_number)
        {
            return false;
        }
        match (self.series_id, series) {
            (None, None) => true,
            (Some(_), Some(parent)) => {
                parent.media_type == "Series"
                    && self.series_key.as_ref() == Some(&parent.user_data_key)
                    && self.series_provider_ids.as_ref().is_some_and(|ids| {
                        !has_trusted_provider_conflict(
                            &trusted_provider_pairs_from_json(ids),
                            &parent.provider_ids,
                        )
                    })
            }
            _ => false,
        }
    }
}

/// Source identity and the selected local target are independently checked.
/// A source may know only an alias of the local canonical key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedMediaIdentity {
    pub media_type: String,
    pub trusted_providers: Vec<(String, String)>,
    pub series_providers: Vec<(String, String)>,
    pub parent_index_number: Option<i32>,
    pub index_number: Option<i32>,
    target: Option<Arc<MigrationTarget>>,
}

impl ExpectedMediaIdentity {
    fn matches_locked(
        &self,
        version_id: i64,
        live: &LockedVersionEntity,
        series: Option<&LockedVersionEntity>,
    ) -> bool {
        if !live.media_type.eq_ignore_ascii_case(&self.media_type)
            || has_trusted_provider_conflict(&self.trusted_providers, &live.provider_ids)
            || self.target.as_ref().is_some_and(|target| {
                target.version_id != version_id || !target.matches_locked(live, series)
            })
        {
            return false;
        }
        if !matches!(live.media_type.as_str(), "Season" | "Episode") {
            return true;
        }
        if self
            .index_number
            .is_some_and(|n| Some(n) != live.index_number)
            || (live.media_type == "Episode"
                && self
                    .parent_index_number
                    .is_some_and(|n| Some(n) != live.parent_index_number))
        {
            return false;
        }
        if self.series_providers.is_empty() {
            return true;
        }
        // Match key derivation: a trusted parent always supersedes a child's
        // possibly stale TmdbSeries tag.
        if let Some(parent) = series
            && !trusted_provider_pairs_from_json(&parent.provider_ids).is_empty()
        {
            return !has_trusted_provider_conflict(&self.series_providers, &parent.provider_ids);
        }
        let Some(tmdb) = normalized_provider_id(&live.provider_ids, "TmdbSeries") else {
            return false;
        };
        self.series_providers
            .iter()
            .any(|(p, id)| p.eq_ignore_ascii_case("tmdb") && id.eq_ignore_ascii_case(&tmdb))
    }
}

/// Live `user_data_key` returned by [`resolve_media_refs_locked`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedLockedKey {
    pub data_key: String,
    /// `true` only when a [`ResolvedMediaRef::DeferredProviderKey`] stayed
    /// deferred under lock (no live local entity existed yet).
    pub is_deferred: bool,
}

/// Content reference produced outside a database transaction by import/migration
/// resolvers and resolved strictly inside a transaction under the global lock
/// hierarchy (Tier 1d advisory -> Tier 2a versions -> Tier 2c entities).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedMediaRef {
    /// Migration references retain both source identity and the selected
    /// target. Plain local references resolve the live key without checks.
    LocalVersion {
        version_id: i64,
        expected: Option<ExpectedMediaIdentity>,
    },
    /// No local match was found before entering the transaction, but the source
    /// item carries a trusted external provider identity (never `entity:*`).
    /// Locked via Tier 1d advisory scope and re-checked inside the transaction
    /// against `media_entity_provider_ids` before falling back to `canonical_key`.
    DeferredProviderKey {
        canonical_key: String,
        media_type: String,
        /// `(provider_lower, external_id_lower)` for the item itself (`Movie`/`Series`)
        /// or parent `Series` (`Season`/`Episode`).
        lookup_providers: Vec<(String, String)>,
        /// Trusted providers for the item itself (used for child conflict checks
        /// on `Season`/`Episode` and direct checks on `Movie`/`Series`).
        item_providers: Vec<(String, String)>,
        parent_index_number: Option<i32>,
        index_number: Option<i32>,
    },
}

impl ResolvedMediaRef {
    pub fn local(version_id: i64) -> Self {
        Self::LocalVersion {
            version_id,
            expected: None,
        }
    }

    pub fn local_checked(
        version_id: i64,
        media_type: impl Into<String>,
        trusted_providers: Vec<(String, String)>,
    ) -> Self {
        Self::LocalVersion {
            version_id,
            expected: Some(ExpectedMediaIdentity {
                media_type: media_type.into(),
                trusted_providers,
                series_providers: Vec::new(),
                parent_index_number: None,
                index_number: None,
                target: None,
            }),
        }
    }

    /// Preserve the observed target through batching, including aliases that
    /// use a different source provider than the local canonical key.
    pub fn local_target(
        target: MigrationTarget,
        media_type: String,
        trusted_providers: Vec<(String, String)>,
        series_providers: Vec<(String, String)>,
        parent_index_number: Option<i32>,
        index_number: Option<i32>,
    ) -> Self {
        Self::LocalVersion {
            version_id: target.version_id,
            expected: Some(ExpectedMediaIdentity {
                media_type,
                trusted_providers,
                series_providers,
                parent_index_number,
                index_number,
                target: Some(Arc::new(target)),
            }),
        }
    }

    /// Stable deterministic grouping key so callers can keep source records
    /// targeting the same logical media in the same write batch.
    pub fn batch_group_key(&self) -> String {
        match self {
            Self::LocalVersion {
                version_id,
                expected,
            } => expected
                .as_ref()
                .and_then(|identity| identity.target.as_ref())
                .map(|target| format!("k:{}", target.user_data_key))
                .unwrap_or_else(|| format!("v:{version_id}")),
            Self::DeferredProviderKey { canonical_key, .. } => format!("k:{canonical_key}"),
        }
    }
}

/// Outcome of selecting a single unambiguous canonical work from filtered
/// local media candidates (shared across out-of-transaction resolution and
/// in-transaction Tier 1d re-checks).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateSelection {
    Empty,
    Unique(i64),
    Ambiguous,
}

/// Selects a single version ID from already conflict-filtered candidates
/// `(version_id, library_id, user_data_key)`:
/// - Returns `Empty` when no candidate survived filtering.
/// - Returns `Ambiguous` when candidates span >1 distinct `user_data_key`.
/// - Otherwise returns `Unique(version_id)`, using `preferred_libraries`
///   strictly as a tie-breaker among candidates sharing the SAME canonical key.
pub fn select_unambiguous_candidate<'a, I>(
    candidates: I,
    preferred_libraries: Option<&HashSet<i64>>,
) -> CandidateSelection
where
    I: IntoIterator<Item = (i64, Option<i64>, &'a str)>,
{
    let mut distinct_udks: HashSet<&'a str> = HashSet::new();
    let mut first_ver: Option<i64> = None;
    let mut preferred_ver: Option<i64> = None;
    for (ver_id, lib_id, udk) in candidates {
        if first_ver.is_none() {
            first_ver = Some(ver_id);
        }
        if preferred_ver.is_none()
            && let (Some(pref), Some(lib)) = (preferred_libraries, lib_id)
            && pref.contains(&lib)
        {
            preferred_ver = Some(ver_id);
        }
        distinct_udks.insert(udk);
    }
    match preferred_ver.or(first_ver) {
        None => CandidateSelection::Empty,
        Some(id) if distinct_udks.len() == 1 => CandidateSelection::Unique(id),
        Some(_) => CandidateSelection::Ambiguous,
    }
}

fn collect_deferred_lock_scopes(refs: &[ResolvedMediaRef]) -> Vec<String> {
    let mut scopes = Vec::new();
    for r in refs {
        let ResolvedMediaRef::DeferredProviderKey {
            canonical_key,
            media_type,
            lookup_providers,
            item_providers,
            ..
        } = r
        else {
            continue;
        };
        if let Some(scope) = cross_library_key_lock_scope(canonical_key) {
            scopes.push(scope);
        }
        let scope_kind = if media_type == "Movie" {
            "movie"
        } else {
            "show"
        };
        let providers = if lookup_providers.is_empty() {
            item_providers
        } else {
            lookup_providers
        };
        for (provider, external_id) in providers {
            if !provider.is_empty() && !external_id.is_empty() {
                scopes.push(format!("udk:{scope_kind}:{provider}:{external_id}"));
            }
        }
    }
    scopes
}

fn collect_deferred_query_inputs(refs: &[ResolvedMediaRef]) -> Vec<DeferredQueryInput<'_>> {
    let mut inputs = Vec::new();
    for (slot, reference) in refs.iter().enumerate() {
        let ResolvedMediaRef::DeferredProviderKey {
            media_type,
            lookup_providers,
            item_providers,
            parent_index_number,
            index_number,
            ..
        } = reference
        else {
            continue;
        };
        let child = matches!(media_type.as_str(), "Season" | "Episode");
        let pairs = if child && lookup_providers.is_empty() {
            item_providers
        } else {
            lookup_providers
        };
        let via_series = child && !lookup_providers.is_empty();
        for (provider, id) in pairs {
            inputs.push(DeferredQueryInput {
                slot: slot as i64,
                media_type: media_type.as_str(),
                provider: provider.as_str(),
                external_id: id.as_str(),
                via_series,
                parent_idx: *parent_index_number,
                idx: *index_number,
            });
        }
    }
    inputs
}

impl ResolvedMediaRef {
    fn promote_deferred(&self, hits: Option<&[MigrationTarget]>) -> Option<Cow<'_, Self>> {
        let Self::DeferredProviderKey {
            media_type,
            lookup_providers,
            item_providers,
            parent_index_number,
            index_number,
            ..
        } = self
        else {
            return Some(Cow::Borrowed(self));
        };
        let Some(hits) = hits else {
            return Some(Cow::Borrowed(self));
        };
        let series_providers = if matches!(media_type.as_str(), "Season" | "Episode") {
            lookup_providers.clone()
        } else {
            Vec::new()
        };
        let eligible = hits.iter().filter(|hit| {
            !has_trusted_provider_conflict(item_providers, &hit.provider_ids)
                && (series_providers.is_empty()
                    || hit
                        .series_provider_ids
                        .as_ref()
                        .is_some_and(|ids| !has_trusted_provider_conflict(&series_providers, ids)))
        });
        let candidates = eligible.map(|hit| (hit.version_id, None, hit.user_data_key.as_str()));
        let CandidateSelection::Unique(id) = select_unambiguous_candidate(candidates, None) else {
            return None;
        };
        let target = hits.iter().find(|hit| hit.version_id == id)?;
        Some(Cow::Owned(Self::local_target(
            target.clone(),
            media_type.clone(),
            item_providers.clone(),
            series_providers,
            *parent_index_number,
            *index_number,
        )))
    }

    fn lock_ids(&self) -> [Option<i64>; 2] {
        let Self::LocalVersion {
            version_id,
            expected,
        } = self
        else {
            return [None, None];
        };
        let parent = expected
            .as_ref()
            .and_then(|identity| identity.target.as_ref())
            .and_then(|target| target.series_id);
        [Some(*version_id), parent]
    }

    fn resolve_locked(
        &self,
        locked: &HashMap<i64, LockedVersionEntity>,
    ) -> Option<ResolvedLockedKey> {
        let (version_id, expected) = match self {
            Self::DeferredProviderKey { canonical_key, .. } => {
                return (!canonical_key.is_empty() && !is_entity_fallback_key(canonical_key)).then(
                    || ResolvedLockedKey {
                        data_key: canonical_key.clone(),
                        is_deferred: true,
                    },
                );
            }
            Self::LocalVersion {
                version_id,
                expected,
            } => (version_id, expected),
        };
        let live = locked.get(version_id)?;
        let series = live.series_id.and_then(|id| locked.get(&id));
        if let Some(identity) = expected
            && !identity.matches_locked(*version_id, live, series)
        {
            return None;
        }
        Some(ResolvedLockedKey {
            data_key: live.user_data_key.clone(),
            is_deferred: false,
        })
    }
}

#[derive(serde::Serialize)]
struct DeferredQueryInput<'a> {
    slot: i64,
    media_type: &'a str,
    provider: &'a str,
    external_id: &'a str,
    via_series: bool,
    parent_idx: Option<i32>,
    idx: Option<i32>,
}

#[derive(FromQueryResult)]
struct LandedCandidateOrm {
    slot: i64,
    #[sea_orm(nested)]
    target: MigrationTargetQueryRow,
}

async fn lock_deferred_scopes_orm(
    tx: &DatabaseTransaction,
    refs: &[ResolvedMediaRef],
) -> AppResult<()> {
    let scopes = collect_deferred_lock_scopes(refs);
    if !scopes.is_empty() {
        lock_udk_scopes_advisory_orm(tx, &scopes).await?;
    }
    Ok(())
}

async fn deferred_candidates_orm(
    tx: &DatabaseTransaction,
    refs: &[ResolvedMediaRef],
) -> AppResult<HashMap<i64, Vec<MigrationTarget>>> {
    let inputs = collect_deferred_query_inputs(refs);
    if inputs.is_empty() {
        return Ok(HashMap::new());
    }
    let payload = serde_json::to_value(&inputs).map_err(|e| {
        emby_core::error::AppError::InternalError(format!("serialize deferred query inputs: {e}"))
    })?;
    let sql = r#"WITH queries AS (
               SELECT * FROM jsonb_to_recordset($1::jsonb)
                 AS q(slot bigint, media_type text, provider text, external_id text,
                      via_series boolean, parent_idx integer, idx integer)
           ), hits AS (
               SELECT q.slot, p.entity_id
                 FROM queries q
                 JOIN media_entity_provider_ids p
                   ON p.media_type = q.media_type
                  AND LOWER(p.provider) = q.provider
                  AND LOWER(p.external_id) = q.external_id
                WHERE NOT q.via_series
               UNION ALL
               SELECT q.slot, child.id
                 FROM queries q
                 JOIN media_entity_provider_ids p
                   ON p.media_type = 'Series'
                  AND LOWER(p.provider) = q.provider
                  AND LOWER(p.external_id) = q.external_id
                 JOIN media_versions parent ON parent.entity_id = p.entity_id
                 JOIN media_entities child
                   ON child.series_id = parent.id AND child.type = q.media_type
                  AND child.index_number IS NOT DISTINCT FROM q.idx
                  AND (q.media_type = 'Season'
                       OR child.parent_index_number IS NOT DISTINCT FROM q.parent_idx)
                WHERE q.via_series
           )
           SELECT hits.slot, e.primary_version_id AS version_id,
                  e.user_data_key, e.provider_ids, e.series_id,
                  se.user_data_key AS series_key, se.provider_ids AS series_provider_ids,
                  e.parent_index_number, e.index_number
             FROM hits
             JOIN media_entities e ON e.id = hits.entity_id
             LEFT JOIN media_versions sv ON sv.id = e.series_id
             LEFT JOIN media_entities se ON se.id = sv.entity_id
            WHERE e.primary_version_id IS NOT NULL
            ORDER BY hits.slot, e.date_created, e.id"#;
    // arch-guard: allow-raw-sql(PG18 jsonb_to_recordset provider and series-hierarchy deferred candidate lookup)
    let landed = LandedCandidateOrm::find_by_statement(Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [payload.into()],
    ))
    .all(tx)
    .await
    .map_err(orm_err)?;

    let mut by_slot: HashMap<i64, Vec<MigrationTarget>> = HashMap::new();
    for row in landed {
        by_slot.entry(row.slot).or_default().push(row.target.into());
    }
    Ok(by_slot)
}

/// SeaORM `DatabaseTransaction` counterpart of [`resolve_media_refs_locked`].
pub(crate) async fn resolve_media_refs_locked_orm(
    tx: &DatabaseTransaction,
    refs: &[ResolvedMediaRef],
) -> AppResult<Vec<Option<ResolvedLockedKey>>> {
    lock_deferred_scopes_orm(tx, refs).await?;
    let landed = deferred_candidates_orm(tx, refs).await?;
    let planned: Vec<_> = refs
        .iter()
        .enumerate()
        .map(|(slot, r)| r.promote_deferred(landed.get(&(slot as i64)).map(Vec::as_slice)))
        .collect();
    let version_ids: Vec<_> = planned
        .iter()
        .flatten()
        .flat_map(|r| r.lock_ids())
        .flatten()
        .collect();
    let locked = resolve_locked_version_entities_orm(tx, &version_ids).await?;
    Ok(planned
        .into_iter()
        .map(|reference| reference.and_then(|r| r.resolve_locked(&locked)))
        .collect())
}

/// Opaque [`crate::DbTransaction`] wrapper around [`resolve_media_refs_locked_orm`].
pub async fn resolve_media_refs_locked_in_tx(
    tx: &crate::DbTransaction,
    refs: &[ResolvedMediaRef],
) -> AppResult<Vec<Option<ResolvedLockedKey>>> {
    resolve_media_refs_locked_orm(tx.conn(), refs).await
}

/// Merge inactive aliases into their canonical content keys in one transaction.
pub async fn merge_content_keys(
    pool: &PgPool,
    old_keys: &[String],
    new_keys: &[String],
) -> AppResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    merge_content_keys_in_tx_orm(&tx, old_keys, new_keys).await?;
    tx.commit().await.map_err(orm_err)
}

fn filter_key_pairs(old_keys: &[String], new_keys: &[String]) -> (Vec<String>, Vec<String>) {
    debug_assert_eq!(old_keys.len(), new_keys.len());

    let mut filtered_old = Vec::with_capacity(old_keys.len());
    let mut filtered_new = Vec::with_capacity(new_keys.len());
    let mut seen = HashSet::with_capacity(old_keys.len());
    for (old_key, new_key) in old_keys.iter().zip(new_keys.iter()) {
        if !old_key.is_empty()
            && !new_key.is_empty()
            && old_key != new_key
            && seen.insert((old_key.as_str(), new_key.as_str()))
        {
            filtered_old.push(old_key.clone());
            filtered_new.push(new_key.clone());
        }
    }
    (filtered_old, filtered_new)
}

const ACTIVE_PAIRS_SQL: &str = r#"SELECT DISTINCT m.old_key, m.new_key
             FROM UNNEST($1::text[], $2::text[]) AS m(old_key, new_key)
            WHERE m.old_key <> m.new_key
              AND NOT EXISTS (
                  SELECT 1 FROM media_entities e WHERE e.user_data_key = m.old_key
              )
              AND (
                  EXISTS (SELECT 1 FROM user_item_data u WHERE u.data_key = m.old_key)
                  OR EXISTS (SELECT 1 FROM collection_items c WHERE c.data_key = m.old_key)
                  OR EXISTS (SELECT 1 FROM playlist_items p WHERE p.data_key = m.old_key)
              )
            ORDER BY m.old_key, m.new_key"#;

fn merge_playstate_sql() -> String {
    // 1a. Merge user_item_data rows strictly obeying Tier 3b ascending
    // `(user_id, data_key)` lock order:
    // - Lock ONLY inactive source rows (`data_key = ANY($1)`). Step 0 already
    //   proved zero live `media_entities` reference them, so concurrent normal
    //   playstate writes can never contend on these source keys.
    // - Do NOT pre-lock existing target rows before the UPSERT; instead let the
    //   ordered `INSERT ... ORDER BY user_id, new_key ON CONFLICT DO UPDATE`
    //   acquire and fuse target rows in strictly ascending `(user_id, data_key)`
    //   order (identical to `mark_played_many` / `mark_unplayed_many`),
    //   eliminating cross-library missing-target-key deadlocks.
    // - Keep `(played, playback_position_ticks, hide_from_resume, playback_position_updated_at)`
    //   together from the newest update so a newer rewatch is never swallowed by an old `played=true`.
    // Single source of truth for watch-state dominance & explicit manual-reset
    // protection during content-key merges (mirrors `playstate::merge_imported_user_data_batch`).
    let row_is_explicit_unplayed = |p: &str| {
        format!(
            "(NOT {p}played AND {p}playback_position_ticks = 0 AND {p}play_count = 0 AND {p}last_played_date IS NULL AND {p}playback_position_updated_at IS NOT NULL)"
        )
    };
    let agg_reset = row_is_explicit_unplayed("");
    let excluded_reset = row_is_explicit_unplayed("EXCLUDED.");
    let target_reset = row_is_explicit_unplayed("user_item_data.");
    let target_no_watch = "(user_item_data.playback_position_updated_at IS NULL AND user_item_data.last_played_date IS NULL AND NOT user_item_data.played AND user_item_data.playback_position_ticks = 0 AND user_item_data.play_count = 0)";
    let excluded_has_watch = "(EXCLUDED.played OR EXCLUDED.playback_position_ticks > 0 OR EXCLUDED.play_count > 0 OR EXCLUDED.last_played_date IS NOT NULL OR EXCLUDED.playback_position_updated_at IS NOT NULL)";
    let excluded_wins = format!(
        "((\
            COALESCE(EXCLUDED.playback_position_updated_at, EXCLUDED.last_played_date) IS NOT NULL \
            AND (\
                COALESCE(user_item_data.playback_position_updated_at, user_item_data.last_played_date) IS NULL \
                OR COALESCE(EXCLUDED.playback_position_updated_at, EXCLUDED.last_played_date) \
                   > COALESCE(user_item_data.playback_position_updated_at, user_item_data.last_played_date)\
            )\
        ) OR ({target_no_watch} AND {excluded_has_watch}))"
    );

    // Break timestamp ties using the source count, before MAX over siblings
    // replaces it with the aggregate. Newer resets still win by timestamp.
    format!(
        r#"WITH raw_mapping AS (
               SELECT old_key, new_key
                 FROM UNNEST($1::text[], $2::text[]) AS m(old_key, new_key)
           ),
           locked_sources AS (
               SELECT u.*, m.new_key
                 FROM user_item_data u
                 JOIN raw_mapping m ON m.old_key = u.data_key
                ORDER BY u.user_id, u.data_key COLLATE "C"
                  FOR UPDATE OF u
           ),
           aggregated AS (
               SELECT DISTINCT ON (user_id, new_key)
                      user_id,
                      new_key,
                      playback_position_ticks,
                      CASE WHEN {agg_reset} THEN 0 ELSE MAX(play_count) OVER siblings END AS play_count,
                      BOOL_OR(is_favorite) OVER siblings AS is_favorite,
                      played,
                      CASE WHEN {agg_reset} THEN NULL ELSE MAX(last_played_date) OVER siblings END AS last_played_date,
                      COALESCE(rating, MAX(rating) OVER siblings) AS rating,
                      hide_from_resume,
                      playback_position_updated_at
                 FROM locked_sources
               WINDOW siblings AS (PARTITION BY user_id, new_key)
                ORDER BY user_id, new_key,
                         COALESCE(playback_position_updated_at, last_played_date) DESC NULLS LAST,
                         (played OR playback_position_ticks > 0 OR play_count > 0) DESC,
                         played DESC, playback_position_ticks DESC,
                         locked_sources.play_count DESC, data_key COLLATE "C" ASC
           ),
           upserted AS (
               INSERT INTO user_item_data (
                   user_id, data_key, playback_position_ticks, play_count, is_favorite,
                   played, last_played_date, rating, hide_from_resume, playback_position_updated_at
               )
               SELECT user_id, new_key, playback_position_ticks, play_count, is_favorite,
                      played, last_played_date, rating, hide_from_resume, playback_position_updated_at
                 FROM aggregated
                ORDER BY user_id, new_key COLLATE "C"
               ON CONFLICT (user_id, data_key) DO UPDATE SET
                   playback_position_ticks = CASE WHEN {excluded_wins} THEN EXCLUDED.playback_position_ticks ELSE user_item_data.playback_position_ticks END,
                   played = CASE WHEN {excluded_wins} THEN EXCLUDED.played ELSE user_item_data.played END,
                   hide_from_resume = CASE WHEN {excluded_wins} THEN EXCLUDED.hide_from_resume ELSE user_item_data.hide_from_resume END,
                   playback_position_updated_at = GREATEST(
                       user_item_data.playback_position_updated_at,
                       EXCLUDED.playback_position_updated_at
                   ),
                   play_count = CASE
                       WHEN {excluded_wins} AND {excluded_reset} THEN 0
                       WHEN NOT {excluded_wins} AND {target_reset} THEN 0
                       ELSE GREATEST(user_item_data.play_count, EXCLUDED.play_count)
                   END,
                   is_favorite = user_item_data.is_favorite OR EXCLUDED.is_favorite,
                   last_played_date = CASE
                       WHEN {excluded_wins} AND {excluded_reset} THEN NULL
                       WHEN NOT {excluded_wins} AND {target_reset} THEN NULL
                       ELSE GREATEST(user_item_data.last_played_date, EXCLUDED.last_played_date)
                   END,
                   rating = COALESCE(user_item_data.rating, EXCLUDED.rating)
               RETURNING 1
           )
           SELECT DISTINCT src.user_id, src.data_key
             FROM locked_sources src
            WHERE EXISTS (SELECT 1 FROM upserted)"#
    )
}

const DELETE_MIGRATED_PLAYSTATE_SQL: &str = r#"DELETE FROM user_item_data u
                USING UNNEST($1::uuid[], $2::text[]) AS migrated(user_id, data_key)
                WHERE u.user_id = migrated.user_id
                  AND u.data_key = migrated.data_key"#;

/// Merge `user_item_data`, `collection_items`, and `playlist_items` from `old_keys`
/// into `new_keys` inside an existing transaction (Tier 3 lock order: strictly after
/// `media_entities` have already been updated to their new `user_data_key`).
///
/// Only migrates source keys that:
/// 1. Have ZERO remaining live `media_entities` pointing to them (consistent
///    across all three tables; prevents cross-library alias resurrection), and
/// 2. Actually have rows in at least one state table (zero-lock fast path for
///    fresh scrapes).
pub(crate) async fn merge_content_keys_in_tx_orm(
    tx: &DatabaseTransaction,
    old_keys: &[String],
    new_keys: &[String],
) -> AppResult<()> {
    let (old, new) = filter_key_pairs(old_keys, new_keys);
    if old.is_empty() {
        return Ok(());
    }
    // arch-guard: allow-raw-sql(Paired UNNEST filters inactive aliases with stored state in a single snapshot)
    let statement = Statement::from_sql_and_values(
        DbBackend::Postgres,
        ACTIVE_PAIRS_SQL,
        [old.into(), new.into()],
    );
    let pairs = tx.query_all_raw(statement).await.map_err(orm_err)?;
    if pairs.is_empty() {
        return Ok(());
    }
    let (old, new): (Vec<String>, Vec<String>) = pairs
        .into_iter()
        .map(|row| row.try_get_many_by_index::<(String, String)>())
        .collect::<Result<_, _>>()
        .map_err(orm_err)?;

    lock_content_key_owners(tx, &old, &new).await?;
    merge_playstate_keys(tx, &old, &new).await?;
    merge_collection_keys(tx, &old, &new).await?;
    repoint_playlist_keys(tx, &old, &new).await
}

// User deletion locks users before cascading to collections and playstate.
// Include existing targets even when the upsert would skip their FK check.
// Lock the union in one global order, then re-read children after any wait.
async fn lock_content_key_owners(
    tx: &DatabaseTransaction,
    old: &[String],
    new: &[String],
) -> AppResult<()> {
    let collection_owners = Query::select()
        .column((Collections, CollectionCol::UserId))
        .from(Collections)
        .inner_join(
            CollectionItems,
            Expr::col((CollectionItems, CollectionItemCol::CollectionId))
                .equals((Collections, CollectionCol::Id)),
        )
        .and_where(col_eq_any(CollectionItemCol::DataKey, old.to_vec()))
        .take();
    let playlist_owners = Query::select()
        .column((Playlists, PlaylistCol::UserId))
        .from(Playlists)
        .inner_join(
            PlaylistItems,
            Expr::col((PlaylistItems, PlaylistItemCol::PlaylistId))
                .equals((Playlists, PlaylistCol::Id)),
        )
        .and_where(col_eq_any(PlaylistItemCol::DataKey, old.to_vec()))
        .take();
    let owners = Query::select()
        .column(DataCol::UserId)
        .from(UserItemData)
        .and_where(
            col_eq_any(DataCol::DataKey, old.to_vec())
                .or(col_eq_any(DataCol::DataKey, new.to_vec())),
        )
        .union(UnionType::All, collection_owners)
        .union(UnionType::All, playlist_owners)
        .take();
    let lock = Query::select()
        .column(UserCol::Id)
        .from(Users)
        .and_where(UserCol::Id.in_subquery(owners))
        .order_by(UserCol::Id, Order::Asc)
        .lock(LockType::KeyShare)
        .take();
    tx.execute(&lock).await.map_err(orm_err)?;
    Ok(())
}

async fn merge_playstate_keys(
    tx: &DatabaseTransaction,
    old: &[String],
    new: &[String],
) -> AppResult<()> {
    // arch-guard: allow-raw-sql(PG18 ordered FOR UPDATE and windowed playstate merge with reset-aware ON CONFLICT)
    let statement = Statement::from_sql_and_values(
        DbBackend::Postgres,
        merge_playstate_sql(),
        [old.to_vec().into(), new.to_vec().into()],
    );
    let migrated = tx.query_all_raw(statement).await.map_err(orm_err)?;
    if !migrated.is_empty() {
        // Never delete a concurrent write that was absent from locked_sources.
        let (users, keys): (Vec<Uuid>, Vec<String>) = migrated
            .into_iter()
            .map(|row| row.try_get_many_by_index::<(Uuid, String)>())
            .collect::<Result<_, _>>()
            .map_err(orm_err)?;
        // arch-guard: allow-raw-sql(DELETE USING paired UNNEST removes only the exact locked and merged sources)
        let delete = Statement::from_sql_and_values(
            DbBackend::Postgres,
            DELETE_MIGRATED_PLAYSTATE_SQL,
            [users.into(), keys.into()],
        );
        tx.execute_raw(delete).await.map_err(orm_err)?;
    }
    Ok(())
}

const MERGE_COLLECTION_ITEMS_SQL: &str = r#"WITH raw_mapping AS (
                   SELECT old_key, new_key
                     FROM UNNEST($1::text[], $2::text[]) AS m(old_key, new_key)
               ),
               deduped AS (
                   SELECT DISTINCT ON (c.collection_id, m.new_key)
                          c.collection_id, m.new_key, c.sort_order, c.added_at
                     FROM collection_items c
                     JOIN raw_mapping m ON m.old_key = c.data_key
                    WHERE c.collection_id = ANY($3)
                    ORDER BY c.collection_id, m.new_key, c.sort_order, c.added_at
               )
               INSERT INTO collection_items (collection_id, data_key, sort_order, added_at)
               SELECT collection_id, new_key, sort_order, added_at
                 FROM deduped
                ORDER BY collection_id, new_key
               ON CONFLICT (collection_id, data_key) DO UPDATE SET
                   sort_order = EXCLUDED.sort_order,
                   added_at = EXCLUDED.added_at
               WHERE (EXCLUDED.sort_order, EXCLUDED.added_at)
                   < (collection_items.sort_order, collection_items.added_at)"#;

async fn merge_collection_keys(
    tx: &DatabaseTransaction,
    old: &[String],
    new: &[String],
) -> AppResult<()> {
    let parents = Query::select()
        .column(CollectionItemCol::CollectionId)
        .from(CollectionItems)
        .and_where(col_eq_any(CollectionItemCol::DataKey, old.to_vec()))
        .take();
    let ids = Collections::find()
        .select_only()
        .column(CollectionCol::Id)
        .filter(CollectionCol::Id.in_subquery(parents))
        .order_by_asc(CollectionCol::Id)
        .lock(LockType::NoKeyUpdate)
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    if ids.is_empty() {
        return Ok(());
    }

    // Serialize both sides of a collision before picking the earliest entry.
    let lock = Query::select()
        .column(CollectionItemCol::CollectionId)
        .from(CollectionItems)
        .and_where(col_eq_any(CollectionItemCol::CollectionId, ids.clone()))
        .and_where(
            col_eq_any(CollectionItemCol::DataKey, old.to_vec())
                .or(col_eq_any(CollectionItemCol::DataKey, new.to_vec())),
        )
        .order_by(CollectionItemCol::CollectionId, Order::Asc)
        .order_by_expr(Expr::cust(r#"data_key COLLATE "C""#), Order::Asc)
        .lock_exclusive()
        .take();
    tx.execute(&lock).await.map_err(orm_err)?;

    // arch-guard: allow-raw-sql(Paired UNNEST and DISTINCT ON fold collection collisions by sort_order and added_at)
    let merge = Statement::from_sql_and_values(
        DbBackend::Postgres,
        MERGE_COLLECTION_ITEMS_SQL,
        [old.to_vec().into(), new.to_vec().into(), ids.clone().into()],
    );
    tx.execute_raw(merge).await.map_err(orm_err)?;
    CollectionItems::delete_many()
        .filter(col_eq_any(CollectionItemCol::CollectionId, ids))
        .filter(col_eq_any(CollectionItemCol::DataKey, old.to_vec()))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    Ok(())
}

const REPOINT_PLAYLIST_ITEMS_SQL: &str = r#"WITH raw_mapping AS (
                   SELECT DISTINCT ON (old_key) old_key, new_key
                     FROM UNNEST($1::text[], $2::text[]) AS m(old_key, new_key)
                    ORDER BY old_key, new_key
               )
               UPDATE playlist_items p
                  SET data_key = m.new_key
                 FROM raw_mapping m
                WHERE p.playlist_id = ANY($3)
                  AND p.data_key = m.old_key"#;

async fn repoint_playlist_keys(
    tx: &DatabaseTransaction,
    old: &[String],
    new: &[String],
) -> AppResult<()> {
    let parents = Query::select()
        .column(PlaylistItemCol::PlaylistId)
        .from(PlaylistItems)
        .and_where(col_eq_any(PlaylistItemCol::DataKey, old.to_vec()))
        .take();
    let ids = Playlists::find()
        .select_only()
        .column(PlaylistCol::Id)
        .filter(PlaylistCol::Id.in_subquery(parents))
        .order_by_asc(PlaylistCol::Id)
        .lock(LockType::NoKeyUpdate)
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    if !ids.is_empty() {
        // arch-guard: allow-raw-sql(UPDATE FROM paired UNNEST chooses one destination per source without collapsing playlist entries)
        let update = Statement::from_sql_and_values(
            DbBackend::Postgres,
            REPOINT_PLAYLIST_ITEMS_SQL,
            [old.to_vec().into(), new.to_vec().into(), ids.into()],
        );
        tx.execute_raw(update).await.map_err(orm_err)?;
    }
    Ok(())
}

#[derive(FromQueryResult)]
struct EntityIdentityQueryRow {
    id: i64,
    media_type: String,
    provider_ids: JsonValue,
    user_data_key: String,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
    series_provider_ids: Option<JsonValue>,
}

fn key_sync_entity_ids(entity_ids: &[i64], extra: &KeySyncExtra) -> Vec<i64> {
    let mut all_query_ids = entity_ids.to_vec();
    for (_, target_id) in &extra.absorbed_source_keys {
        all_query_ids.push(*target_id);
    }
    all_query_ids.extend(extra.repointed_descendant_ids.iter().copied());
    all_query_ids.extend(extra.reidentify_entity_ids.iter().copied());
    all_query_ids.sort_unstable();
    all_query_ids.dedup();

    all_query_ids
}

struct KeySyncPlan {
    update_ids: Vec<i64>,
    update_keys: Vec<String>,
    merge_old_keys: Vec<String>,
    merge_new_keys: Vec<String>,
}

fn plan_key_sync(
    rows: Vec<EntityIdentityQueryRow>,
    extra: &KeySyncExtra,
    mode: KeySyncMode,
) -> KeySyncPlan {
    let repointed_set: HashSet<i64> = extra.repointed_descendant_ids.iter().copied().collect();
    let reidentify_set: HashSet<i64> = extra.reidentify_entity_ids.iter().copied().collect();
    let forbidden_set: HashSet<&str> = extra
        .forbidden_source_keys
        .iter()
        .map(String::as_str)
        .collect();

    let mut update_ids = Vec::new();
    let mut update_keys = Vec::new();
    let mut merge_old_keys = Vec::new();
    let mut merge_new_keys = Vec::new();
    let mut final_key_by_entity: HashMap<i64, String> = HashMap::with_capacity(rows.len());

    for row in rows {
        let derived = derive_entity_user_data_keys(
            row.id,
            &row.media_type,
            &row.provider_ids,
            row.series_provider_ids.as_ref(),
            row.parent_index_number,
            row.index_number,
        );
        final_key_by_entity.insert(row.id, derived.canonical_key.clone());
        if derived.canonical_key != row.user_data_key {
            update_ids.push(row.id);
            update_keys.push(derived.canonical_key.clone());
            let effective_mode = if reidentify_set.contains(&row.id) {
                KeySyncMode::Reidentify
            } else {
                mode
            };
            let mut sources = collect_safe_merge_source_keys(
                row.id,
                &row.user_data_key,
                &derived,
                effective_mode,
            );
            if effective_mode == KeySyncMode::Enrich
                && repointed_set.contains(&row.id)
                && !is_entity_fallback_key(&derived.canonical_key)
                && !sources.iter().any(|k| k == &row.user_data_key)
            {
                sources.push(row.user_data_key.clone());
            }
            for source_key in sources {
                if !forbidden_set.contains(source_key.as_str()) {
                    merge_old_keys.push(source_key);
                    merge_new_keys.push(derived.canonical_key.clone());
                }
            }
        }
    }

    if mode == KeySyncMode::Enrich {
        for (source_key, target_entity_id) in &extra.absorbed_source_keys {
            if forbidden_set.contains(source_key.as_str()) {
                continue;
            }
            if let Some(target_key) = final_key_by_entity.get(target_entity_id)
                && source_key != target_key
                && (!is_entity_fallback_key(target_key) || is_entity_fallback_key(source_key))
            {
                merge_old_keys.push(source_key.clone());
                merge_new_keys.push(target_key.clone());
            }
        }
    }

    KeySyncPlan {
        update_ids,
        update_keys,
        merge_old_keys,
        merge_new_keys,
    }
}

/// Recompute and persist `media_entities.user_data_key` for an already-locked
/// batch of entity IDs, then safely merge eligible user/collection/playlist keys
/// according to `mode` and [`KeySyncExtra`].
///
/// Callers acquire `lock_udk_scopes_advisory_orm` before any row locks and
/// lock all affected entities in ascending ID order (Tier 2c) before syncing.
#[allow(
    dead_code,
    reason = "used by Wave 2 items/versions and items/write migrations"
)]
pub(crate) async fn sync_locked_entities_user_data_keys_orm(
    tx: &DatabaseTransaction,
    entity_ids: &[i64],
    extra: &KeySyncExtra,
    mode: KeySyncMode,
) -> AppResult<()> {
    if entity_ids.is_empty() && extra.absorbed_source_keys.is_empty() {
        return Ok(());
    }

    let mut query = entity_identity_query();
    query
        .column((MediaEntities, EntCol::Id))
        .expr_as(Expr::col((MediaEntities, EntCol::Type)), "media_type")
        .and_where(col_eq_any(
            EntCol::Id,
            key_sync_entity_ids(entity_ids, extra),
        ))
        .order_by((MediaEntities, EntCol::Id), Order::Asc);
    let rows = EntityIdentityQueryRow::find_by_statement(DbBackend::Postgres.build(&query))
        .all(tx)
        .await
        .map_err(orm_err)?;
    let plan = plan_key_sync(rows, extra, mode);

    if !plan.update_ids.is_empty() {
        // PostgreSQL expands these equal-length arrays in lockstep. Publish all
        // changed keys before checking which aliases have no live references.
        let changes = Query::select()
            .expr_as(
                Expr::cust_with_values("UNNEST($1::bigint[])", [plan.update_ids]),
                "id",
            )
            .expr_as(
                Expr::cust_with_values("UNNEST($1::text[])", [plan.update_keys]),
                "new_key",
            )
            .take();
        let update = Query::update()
            .table(MediaEntities)
            .value(EntCol::UserDataKey, Expr::col(("updated", "new_key")))
            .from(TableRef::SubQuery(Box::new(changes), "updated".into_iden()))
            .and_where(Expr::col((MediaEntities, EntCol::Id)).equals(("updated", "id")))
            .and_where(Expr::cust(
                "media_entities.user_data_key IS DISTINCT FROM updated.new_key",
            ))
            .to_owned();
        tx.execute(&update).await.map_err(orm_err)?;
    }
    merge_content_keys_in_tx_orm(tx, &plan.merge_old_keys, &plan.merge_new_keys).await
}

/// Migrate absorbed provisional keys from deleted secondary entities into
/// `target_entity_id`'s `user_data_key` (used by manual version merge AFTER the
/// unused secondary entities have been deleted).
#[allow(
    dead_code,
    reason = "used by Wave 2 items/versions and items/write migrations"
)]
pub(crate) async fn merge_absorbed_entity_keys_into_target_orm(
    tx: &DatabaseTransaction,
    source_keys: &[String],
    target_entity_id: i64,
) -> AppResult<()> {
    if source_keys.is_empty() {
        return Ok(());
    }
    let Some(target_key) = MediaEntities::find_by_id(target_entity_id)
        .select_only()
        .column(EntCol::UserDataKey)
        .into_tuple::<String>()
        .one(tx)
        .await
        .map_err(orm_err)?
    else {
        return Ok(());
    };
    let new_keys = vec![target_key; source_keys.len()];
    merge_content_keys_in_tx_orm(tx, source_keys, &new_keys).await
}

// LEGACY_WAVE1_SHIM_START
// Remove after Wave 2 switches items/versions and items/write to the ORM helpers.
use sqlx::{Postgres, Transaction};

/// Acquire Tier 1d cross-library `user_data_key` advisory locks in ascending
/// lexicographic order BEFORE acquiring any Tier 2 row locks.
#[allow(dead_code)]
pub(crate) async fn lock_udk_scopes_advisory(
    tx: &mut Transaction<'_, Postgres>,
    scopes: &[String],
) -> AppResult<()> {
    let mut sorted = scopes.to_vec();
    sorted.sort();
    sorted.dedup();
    for scope in &sorted {
        crate::repo::lock_text_advisory_tx(tx, scope).await?;
    }
    Ok(())
}

#[allow(dead_code)]
pub(crate) async fn merge_content_keys_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    old_keys: &[String],
    new_keys: &[String],
) -> AppResult<()> {
    let (filtered_old, filtered_new) = filter_key_pairs(old_keys, new_keys);
    if filtered_old.is_empty() {
        return Ok(());
    }

    // Step 0: Filter once to inactive source keys that actually have stored rows.
    let active_pairs: Vec<(String, String)> = sqlx::query_as(ACTIVE_PAIRS_SQL)
        .bind(&filtered_old)
        .bind(&filtered_new)
        .fetch_all(&mut **tx)
        .await?;

    if active_pairs.is_empty() {
        return Ok(());
    }

    let active_old: Vec<String> = active_pairs.iter().map(|(o, _)| o.clone()).collect();
    let active_new: Vec<String> = active_pairs.iter().map(|(_, n)| n.clone()).collect();

    // User deletion takes FOR UPDATE before locking collections and cascading
    // to playstate. Serialize there first, even when updating an existing target
    // would skip the FK check. Re-read the children below after any wait.
    sqlx::query(
        r#"SELECT id
             FROM users
            WHERE id IN (
                SELECT user_id FROM user_item_data
                 WHERE data_key = ANY($1) OR data_key = ANY($2)
                UNION ALL
                SELECT c.user_id FROM collections c
                  JOIN collection_items ci ON ci.collection_id = c.id
                 WHERE ci.data_key = ANY($1)
                UNION ALL
                SELECT p.user_id FROM playlists p
                  JOIN playlist_items pi ON pi.playlist_id = p.id
                 WHERE pi.data_key = ANY($1)
            )
            ORDER BY id
              FOR KEY SHARE"#,
    )
    .bind(&active_old)
    .bind(&active_new)
    .execute(&mut **tx)
    .await?;

    let migrated_user_rows: Vec<(Uuid, String)> =
        sqlx::query_as(sqlx::AssertSqlSafe(merge_playstate_sql()))
            .bind(&active_old)
            .bind(&active_new)
            .fetch_all(&mut **tx)
            .await?;

    // 1b. Delete ONLY the exact `(user_id, data_key)` source rows locked and
    // fused by Step 1a so no concurrent user write can ever be deleted without
    // first being merged.
    if !migrated_user_rows.is_empty() {
        let migrated_users: Vec<Uuid> = migrated_user_rows.iter().map(|(u, _)| *u).collect();
        let migrated_keys: Vec<String> = migrated_user_rows.into_iter().map(|(_, k)| k).collect();
        sqlx::query(DELETE_MIGRATED_PLAYSTATE_SQL)
            .bind(&migrated_users)
            .bind(&migrated_keys)
            .execute(&mut **tx)
            .await?;
    }

    // 2. Migrate collection_items obeying Tier 3a -> Tier 3b:
    // Lock affected parent `collections` rows in ascending `id` order FIRST
    // (aligning with `collections::add_items` and `collections::upsert_imported`,
    // which lock the parent collection before touching `collection_items`), then
    // re-read and migrate `collection_items` in ascending `(collection_id, data_key)` order.
    let touched_collections: Vec<i64> = sqlx::query_scalar(
        r#"SELECT id
             FROM collections
            WHERE id IN (
                SELECT DISTINCT collection_id
                  FROM collection_items
                 WHERE data_key = ANY($1)
            )
            ORDER BY id
              FOR SHARE"#,
    )
    .bind(&active_old)
    .fetch_all(&mut **tx)
    .await?;
    if !touched_collections.is_empty() {
        sqlx::query(MERGE_COLLECTION_ITEMS_SQL)
            .bind(&active_old)
            .bind(&active_new)
            .bind(&touched_collections)
            .execute(&mut **tx)
            .await?;

        sqlx::query(
            "DELETE FROM collection_items WHERE collection_id = ANY($1) AND data_key = ANY($2)",
        )
        .bind(&touched_collections)
        .bind(&active_old)
        .execute(&mut **tx)
        .await?;
    }

    // 3. Repoint playlist_items obeying Tier 3a -> Tier 3b: lock affected parent
    // `playlists` rows in ascending `id` order before updating `playlist_items`.
    let touched_playlists: Vec<i64> = sqlx::query_scalar(
        r#"SELECT id
             FROM playlists
            WHERE id IN (
                SELECT DISTINCT playlist_id
                  FROM playlist_items
                 WHERE data_key = ANY($1)
            )
            ORDER BY id
              FOR SHARE"#,
    )
    .bind(&active_old)
    .fetch_all(&mut **tx)
    .await?;
    if !touched_playlists.is_empty() {
        sqlx::query(REPOINT_PLAYLIST_ITEMS_SQL)
            .bind(&active_old)
            .bind(&active_new)
            .bind(&touched_playlists)
            .execute(&mut **tx)
            .await?;
    }

    Ok(())
}

#[allow(dead_code)]
pub(crate) async fn sync_locked_entities_user_data_keys(
    tx: &mut Transaction<'_, Postgres>,
    entity_ids: &[i64],
    extra: &KeySyncExtra,
    mode: KeySyncMode,
) -> AppResult<()> {
    if entity_ids.is_empty() && extra.absorbed_source_keys.is_empty() {
        return Ok(());
    }

    let all_query_ids = key_sync_entity_ids(entity_ids, extra);
    use sqlx::Row;
    let rows = sqlx::query(
        r#"SELECT entity.id,
                  entity.type AS "type",
                  entity.provider_ids,
                  entity.user_data_key,
                  entity.parent_index_number,
                  entity.index_number,
                  series_entity.provider_ids AS series_provider_ids
             FROM media_entities entity
             LEFT JOIN media_versions series_version ON series_version.id = entity.series_id
             LEFT JOIN media_entities series_entity ON series_entity.id = series_version.entity_id
            WHERE entity.id = ANY($1)
            ORDER BY entity.id"#,
    )
    .bind(&all_query_ids)
    .fetch_all(&mut **tx)
    .await?
    .iter()
    .map(|row| {
        Ok(EntityIdentityQueryRow {
            id: row.try_get("id")?,
            media_type: row.try_get("type")?,
            provider_ids: row.try_get("provider_ids")?,
            user_data_key: row.try_get("user_data_key")?,
            parent_index_number: row.try_get("parent_index_number")?,
            index_number: row.try_get("index_number")?,
            series_provider_ids: row.try_get("series_provider_ids")?,
        })
    })
    .collect::<Result<Vec<_>, sqlx::Error>>()?;

    let KeySyncPlan {
        update_ids,
        update_keys,
        merge_old_keys,
        merge_new_keys,
    } = plan_key_sync(rows, extra, mode);
    if !update_ids.is_empty() {
        sqlx::query(
            r#"UPDATE media_entities entity
                  SET user_data_key = updated.new_key
                 FROM UNNEST($1::bigint[], $2::text[]) AS updated(id, new_key)
                WHERE entity.id = updated.id
                  AND entity.user_data_key IS DISTINCT FROM updated.new_key"#,
        )
        .bind(&update_ids)
        .bind(&update_keys)
        .execute(&mut **tx)
        .await?;
    }

    if !merge_old_keys.is_empty() {
        merge_content_keys_in_tx(tx, &merge_old_keys, &merge_new_keys).await?;
    }

    Ok(())
}

#[allow(dead_code)]
pub(crate) async fn merge_absorbed_entity_keys_into_target(
    tx: &mut Transaction<'_, Postgres>,
    source_keys: &[String],
    target_entity_id: i64,
) -> AppResult<()> {
    if source_keys.is_empty() {
        return Ok(());
    }
    let Some(target_key) =
        sqlx::query_scalar::<_, String>("SELECT user_data_key FROM media_entities WHERE id = $1")
            .bind(target_entity_id)
            .fetch_optional(&mut **tx)
            .await?
    else {
        return Ok(());
    };
    let old_keys: Vec<String> = source_keys
        .iter()
        .filter(|key| *key != &target_key)
        .cloned()
        .collect();
    if old_keys.is_empty() {
        return Ok(());
    }
    let new_keys = vec![target_key; old_keys.len()];
    merge_content_keys_in_tx(tx, &old_keys, &new_keys).await
}

// LEGACY_WAVE1_SHIM_END

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn trusted_identity_requires_overlap_without_contradictions() {
        let ids = trusted_provider_pairs_from_json(&json!({"Tmdb": "100", "Imdb": "TT7"}));
        for actual in [
            json!({}),
            json!({"Tvdb": "100"}),
            json!({"Tmdb": "100", "Imdb": "tt999"}),
        ] {
            assert!(has_trusted_provider_conflict(&ids, &actual));
        }
        let enriched = json!({"IMDB": " tt7 ", "Tvdb": "200"});
        assert!(!has_trusted_provider_conflict(&ids, &enriched));
        assert!(!has_trusted_provider_conflict(&[], &enriched));
    }

    #[test]
    fn episode_requires_source_coordinates_and_the_live_series() {
        let expected = ExpectedMediaIdentity {
            media_type: "Episode".into(),
            trusted_providers: Vec::new(),
            series_providers: vec![("tmdb".into(), "100".into())],
            parent_index_number: Some(0),
            index_number: Some(1),
            target: None,
        };
        let mut episode = LockedVersionEntity {
            user_data_key: "episode:tmdb:100:s0:e1".into(),
            media_type: "Episode".into(),
            provider_ids: json!({"TmdbSeries": "100"}),
            series_id: Some(11),
            parent_index_number: Some(0),
            index_number: Some(1),
        };
        let mut series = LockedVersionEntity {
            user_data_key: "series:tmdb:100".into(),
            media_type: "Series".into(),
            provider_ids: json!({"Tmdb": "100"}),
            series_id: None,
            parent_index_number: None,
            index_number: None,
        };
        assert!(expected.matches_locked(23, &episode, Some(&series)));
        episode.parent_index_number = Some(1);
        assert!(!expected.matches_locked(23, &episode, Some(&series)));
        episode.parent_index_number = Some(0);
        episode.index_number = None;
        assert!(!expected.matches_locked(23, &episode, Some(&series)));
        episode.index_number = Some(1);
        series.provider_ids = json!({"Imdb": "tt999"});
        assert!(!expected.matches_locked(23, &episode, Some(&series)));
    }

    #[test]
    fn movie_derives_tmdb_over_imdb_over_tvdb_with_aliases() {
        let id = 42_i64;
        let keys = derive_entity_user_data_keys(
            id,
            "Movie",
            &json!({ "Imdb": "TT1375666 ", "Tmdb": " 27205 ", "Tvdb": "999" }),
            None,
            None,
            None,
        );
        assert_eq!(keys.canonical_key, "movie:tmdb:27205");
        assert_eq!(
            keys.alias_keys,
            vec!["movie:imdb:tt1375666", "movie:tvdb:999"]
        );
        assert_eq!(
            cross_library_key_lock_scope(&keys.canonical_key).as_deref(),
            Some("udk:movie:tmdb:27205")
        );
        assert_eq!(
            cross_library_key_lock_scope("episode:imdb:tt0903747:s1:e1").as_deref(),
            Some("udk:show:imdb:tt0903747")
        );
        assert_eq!(
            cross_library_key_lock_scope("episode:tmdb_id:900").as_deref(),
            Some("udk:show:tmdb:900")
        );
        assert_eq!(
            cross_library_key_lock_scope("season:tvdb_id:777").as_deref(),
            Some("udk:show:tvdb:777")
        );
        assert_eq!(
            cross_library_scopes_for_provider_ids(
                "Episode",
                &json!({ "Tmdb": "900", "TmdbSeries": "200" })
            ),
            vec![
                "udk:show:tmdb:200".to_string(),
                "udk:show:tmdb:900".to_string()
            ]
        );
        assert_eq!(cross_library_key_lock_scope(&entity_fallback_key(id)), None);
    }

    #[test]
    fn movie_without_tmdb_falls_back_to_imdb_then_tvdb_then_entity() {
        let id = 42_i64;
        let imdb = derive_entity_user_data_keys(
            id,
            "Movie",
            &json!({ "Imdb": "tt0133093", "Tvdb": "111" }),
            None,
            None,
            None,
        );
        assert_eq!(imdb.canonical_key, "movie:imdb:tt0133093");
        assert_eq!(imdb.alias_keys, vec!["movie:tvdb:111"]);

        let unscraped = derive_entity_user_data_keys(id, "Movie", &json!({}), None, None, None);
        assert_eq!(unscraped.canonical_key, format!("entity:{id}"));
        assert!(unscraped.alias_keys.is_empty());
    }

    #[test]
    fn series_derives_tmdb_over_tvdb_over_imdb() {
        let id = 42_i64;
        let keys = derive_entity_user_data_keys(
            id,
            "Series",
            &json!({ "Imdb": "tt0903747", "Tvdb": "81189", "Tmdb": "1396" }),
            None,
            None,
            None,
        );
        assert_eq!(keys.canonical_key, "series:tmdb:1396");
        assert_eq!(
            keys.alias_keys,
            vec!["series:tvdb:81189", "series:imdb:tt0903747"]
        );
    }

    #[test]
    fn season_prefers_parent_series_provider_and_ignores_stale_tmdb_series() {
        let id = 42_i64;
        let new_series_ids = json!({ "Tmdb": "222" });
        let stale_season_ids = json!({ "Tmdb": "3572", "TmdbSeries": "111" });
        let keys = derive_entity_user_data_keys(
            id,
            "Season",
            &stale_season_ids,
            Some(&new_series_ids),
            None,
            Some(1),
        );
        assert_eq!(keys.canonical_key, "season:tmdb:222:s1");
        assert!(
            !keys.alias_keys.contains(&"season:tmdb:111:s1".to_string()),
            "Stale child TmdbSeries must NEVER become an alias when parent Series has trusted IDs"
        );
        assert_eq!(keys.alias_keys, vec!["season:tmdb_id:3572"]);
    }

    #[test]
    fn episode_prefers_parent_series_provider_and_ignores_stale_tmdb_series() {
        let id = 42_i64;
        let new_series_ids = json!({ "Tmdb": "222", "Tvdb": "888" });
        let stale_ep_ids = json!({
            "Tmdb": "62085",
            "TmdbSeries": "111",
            "Tvdb": "349232",
            "Imdb": "tt0959621"
        });
        let keys = derive_entity_user_data_keys(
            id,
            "Episode",
            &stale_ep_ids,
            Some(&new_series_ids),
            Some(1),
            Some(1),
        );
        assert_eq!(keys.canonical_key, "episode:tmdb:222:s1:e1");
        assert!(
            !keys
                .alias_keys
                .contains(&"episode:tmdb:111:s1:e1".to_string()),
            "Stale child TmdbSeries from old show must NOT appear in alias_keys"
        );
        assert_eq!(
            keys.alias_keys,
            vec![
                "episode:tvdb:888:s1:e1",
                "episode:tmdb_id:62085",
                "episode:tvdb_id:349232",
                "episode:imdb_id:tt0959621",
            ]
        );
    }

    #[test]
    fn episode_uses_tmdb_series_fallback_only_when_parent_series_ids_absent() {
        let id = 42_i64;
        let ep_ids = json!({ "Tmdb": "62085", "TmdbSeries": "1396" });
        let keys = derive_entity_user_data_keys(id, "Episode", &ep_ids, None, Some(1), Some(2));
        assert_eq!(keys.canonical_key, "episode:tmdb:1396:s1:e2");
        assert_eq!(keys.alias_keys, vec!["episode:tmdb_id:62085"]);
    }

    #[test]
    fn safe_merge_respects_mode_unchanged_key_and_reidentify_isolation() {
        let id = 42_i64;
        let fallback = entity_fallback_key(id);
        let movie_b = EntityUserDataKeys {
            canonical_key: "movie:tmdb:222".into(),
            alias_keys: vec!["movie:imdb:tt0000222".into()],
        };

        // Provisional -> identified under Enrich: merges fallback + alias recovery.
        assert_eq!(
            collect_safe_merge_source_keys(id, &fallback, &movie_b, KeySyncMode::Enrich),
            vec![fallback.clone(), "movie:imdb:tt0000222".to_string()]
        );

        // Unchanged canonical key: MUST NOT submit aliases again (prevents #9 & #22).
        assert!(
            collect_safe_merge_source_keys(id, "movie:tmdb:222", &movie_b, KeySyncMode::Enrich)
                .is_empty()
        );

        // IMDb-only -> TMDB+IMDb enrichment: merges old IMDb key into TMDB key.
        assert_eq!(
            collect_safe_merge_source_keys(
                id,
                "movie:imdb:tt0000222",
                &movie_b,
                KeySyncMode::Enrich
            ),
            vec!["movie:imdb:tt0000222".to_string()]
        );

        // Re-identify mode: NEVER merges ANY old key or alias!
        assert!(
            collect_safe_merge_source_keys(id, "movie:tmdb:111", &movie_b, KeySyncMode::Reidentify)
                .is_empty()
        );

        // Metadata reset (tmdb:111 -> entity:id): NEVER migrates back to fallback!
        let reset_keys = EntityUserDataKeys {
            canonical_key: fallback.clone(),
            alias_keys: Vec::new(),
        };
        assert!(
            collect_safe_merge_source_keys(id, "movie:tmdb:111", &reset_keys, KeySyncMode::Enrich)
                .is_empty()
        );
    }

    #[test]
    fn key_sync_isolates_reidentified_and_forbidden_sources_during_absorption() {
        let rows = || {
            Vec::from([1, 2].map(|id| EntityIdentityQueryRow {
                id,
                media_type: "Movie".into(),
                user_data_key: format!("movie:imdb:tt{id}"),
                provider_ids: json!({"Imdb": format!("tt{id}"), "Tmdb": id.to_string()}),
                parent_index_number: None,
                index_number: None,
                series_provider_ids: None,
            }))
        };
        let extra = KeySyncExtra {
            absorbed_source_keys: vec![("entity:3".into(), 1), ("movie:imdb:tt4".into(), 1)],
            reidentify_entity_ids: vec![2],
            forbidden_source_keys: vec!["movie:imdb:tt4".into()],
            ..Default::default()
        };
        let enrich = plan_key_sync(rows(), &extra, KeySyncMode::Enrich);
        assert_eq!(enrich.update_ids, [1, 2]);
        assert_eq!(enrich.update_keys, ["movie:tmdb:1", "movie:tmdb:2"]);
        assert_eq!(enrich.merge_old_keys, ["movie:imdb:tt1", "entity:3"]);
        assert_eq!(enrich.merge_new_keys, ["movie:tmdb:1", "movie:tmdb:1"]);

        let reidentify = plan_key_sync(rows(), &extra, KeySyncMode::Reidentify);
        assert_eq!(reidentify.update_keys, enrich.update_keys);
        assert!(reidentify.merge_old_keys.is_empty());
        assert!(reidentify.merge_new_keys.is_empty());
    }

    #[test]
    fn bangumi_keys_generate_stable_identity_and_yield_to_tmdb() {
        let id = 42_i64;

        let bgm_movie = derive_entity_user_data_keys(
            id,
            "Movie",
            &json!({ "Bangumi": " 400603 " }),
            None,
            None,
            None,
        );
        assert_eq!(bgm_movie.canonical_key, "movie:bangumi:400603");
        assert!(bgm_movie.alias_keys.is_empty());

        let bgm_series = derive_entity_user_data_keys(
            id,
            "Series",
            &json!({ "Bangumi": "400602" }),
            None,
            None,
            None,
        );
        assert_eq!(bgm_series.canonical_key, "series:bangumi:400602");
        assert!(bgm_series.alias_keys.is_empty());

        let bgm_episode = derive_entity_user_data_keys(
            id,
            "Episode",
            &json!({ "Bangumi": "900101" }),
            Some(&json!({ "Bangumi": "400602" })),
            Some(1),
            Some(1),
        );
        assert_eq!(bgm_episode.canonical_key, "episode:bangumi:400602:s1:e1");
        assert_eq!(bgm_episode.alias_keys, vec!["episode:bangumi_id:900101"]);

        // Dual TMDB + Bangumi items keep TMDB as canonical key and Bangumi as lowest-priority alias.
        let dual_movie = derive_entity_user_data_keys(
            id,
            "Movie",
            &json!({ "Bangumi": "400603", "Tmdb": "27205" }),
            None,
            None,
            None,
        );
        assert_eq!(dual_movie.canonical_key, "movie:tmdb:27205");
        assert_eq!(dual_movie.alias_keys, vec!["movie:bangumi:400603"]);

        let dual_series = derive_entity_user_data_keys(
            id,
            "Series",
            &json!({
                "Bangumi": "400602",
                "Imdb": "tt22248376",
                "Tvdb": "424536",
                "Tmdb": "209867"
            }),
            None,
            None,
            None,
        );
        assert_eq!(dual_series.canonical_key, "series:tmdb:209867");
        assert_eq!(
            dual_series.alias_keys,
            vec![
                "series:tvdb:424536",
                "series:imdb:tt22248376",
                "series:bangumi:400602",
            ]
        );
        assert_eq!(
            trusted_provider_pairs_from_json(&json!({ "Bangumi": "400602", "Tmdb": "209867" })),
            vec![
                ("tmdb".to_string(), "209867".to_string()),
                ("bangumi".to_string(), "400602".to_string()),
            ]
        );
    }
}
