//! Resolve version IDs and provider aliases to stable content identities.
//! Lock ownership before applying playback or curation changes.

mod identity;
use crate::error::DbResult;
use crate::projections::media_item::Catalog;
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
    orm::{col_eq_any, fetch_all, fetch_rows, orm_db, orm_err},
};
pub(crate) use identity::{allocate, for_insert, for_scan_batch};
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeySyncMode {
    /// Normal first identification or cross-provider enrichment: safely merges
    /// provisional `entity:{id}` and unused provider alias rows into a newly
    /// changed canonical key.
    Enrich,
    /// Explicit identity replacement, re-identification, or metadata reset:
    /// updates `media_entities.content_id` only and never merges old keys.
    Reidentify,
}

/// Additional per-transaction key-sync directives produced during canonical
/// entity absorption or re-identification. Normal single-entity updates pass
/// `&KeySyncExtra::default()`.
#[derive(Debug, Default)]
pub struct KeySyncExtra {
    /// `(old_key, target_entity_id)` pairs from non-conflicting source entities
    /// deleted during safe entity absorption.
    pub absorbed_source_keys: Vec<(i64, i64)>,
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
    pub forbidden_source_keys: Vec<i64>,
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

pub(super) const TRUSTED_PROVIDERS: [&str; 4] = ["tmdb", "tvdb", "imdb", "bangumi"];

fn trusted_provider_ids(value: &JsonValue) -> impl Iterator<Item = (&'static str, String)> {
    TRUSTED_PROVIDERS.into_iter().filter_map(move |provider| {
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
    derive_entity_user_data_keys_with_range(
        entity_id,
        item_type,
        provider_ids,
        series_provider_ids,
        parent_index_number,
        index_number,
        None,
    )
}

/// Multi-episode-aware variant of [`derive_entity_user_data_keys`]. When an
/// `Episode` spans `index_number..=index_number_end` (`end > start`), its
/// coordinate key uses `s{season}:e{start}-e{end}` so a multi-episode file
/// never collides on cross-library playback state with a single-episode copy.
pub fn derive_entity_user_data_keys_with_range(
    entity_id: i64,
    item_type: &str,
    provider_ids: &JsonValue,
    series_provider_ids: Option<&JsonValue>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
    index_number_end: Option<i32>,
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
            let valid_end = (item_type == "Episode")
                .then(|| index_number.zip(index_number_end).filter(|(s, e)| e > s))
                .flatten()
                .map(|(_, e)| e);
            let (prefix, suffix) = if item_type == "Season" {
                ("season", index_number.map(|season| format!("s{season}")))
            } else {
                (
                    "episode",
                    parent_index_number
                        .zip(index_number)
                        .map(|(season, episode)| {
                            if let Some(end) = valid_end {
                                format!("s{season}:e{episode}-e{end}")
                            } else {
                                format!("s{season}:e{episode}")
                            }
                        }),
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
            if valid_end.is_none() {
                for (provider, id) in trusted_provider_ids(provider_ids) {
                    if !crate::repo::items::is_unique_binding(item_type, provider, &id) {
                        continue;
                    }
                    push_unique(
                        &mut candidates,
                        &mut seen,
                        format!("{prefix}:{provider}_id:{id}"),
                    );
                }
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
) -> DbResult<()> {
    let mut sorted = scopes.to_vec();
    sorted.sort();
    sorted.dedup();
    crate::repo::lock_ordered_texts(tx, sorted).await
}

/// The entity is the write boundary for catalog identity. Lock it before
/// the requested versions, then re-read membership after any wait. A savepoint
/// releases all locks from a stale attempt before retrying in ascending order.
#[derive(Debug, Clone, FromQueryResult)]
struct LockedVersionEntity {
    content_id: i64,
    media_type: String,
    provider_ids: JsonValue,
    series_id: Option<i64>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
    index_number_end: Option<i32>,
}

pub(super) async fn lock_version_entity_ids_orm(
    tx: &DatabaseTransaction,
    version_ids: &[i64],
) -> DbResult<Vec<(i64, i64)>> {
    Ok(super::items::lock_version_owners(tx, version_ids)
        .await?
        .into_iter()
        .map(|row| (row.id, row.entity_id))
        .collect())
}

async fn resolve_locked_version_entities_orm(
    tx: &DatabaseTransaction,
    version_ids: &[i64],
) -> DbResult<HashMap<i64, LockedVersionEntity>> {
    #[derive(FromQueryResult)]
    struct Row {
        id: i64,
        #[sea_orm(nested)]
        identity: LockedVersionEntity,
    }
    let versions = lock_version_entity_ids_orm(tx, version_ids).await?;
    if versions.is_empty() {
        return Ok(HashMap::new());
    }
    let mut query = entity_identity_query();
    query
        .column((MediaEntities, EntCol::Id))
        .expr_as(Expr::col((MediaEntities, EntCol::Type)), "media_type")
        .and_where(col_eq_any(
            EntCol::Id,
            versions.iter().map(|v| v.1).collect::<Vec<_>>(),
        ));
    let rows: HashMap<_, _> = fetch_rows::<Row>(tx, &query)
        .await?
        .into_iter()
        .map(|row| (row.id, row.identity))
        .collect();
    Ok(versions
        .into_iter()
        .filter_map(|(v, e)| rows.get(&e).map(|row| (v, row.clone())))
        .collect())
}

pub(crate) async fn resolve_version_content_ids_locked_orm(
    tx: &DatabaseTransaction,
    version_ids: &[i64],
) -> DbResult<HashMap<i64, i64>> {
    let versions = lock_version_entity_ids_orm(tx, version_ids).await?;
    if versions.is_empty() {
        return Ok(HashMap::new());
    }
    let contents: HashMap<i64, i64> = MediaEntities::find()
        .select_only()
        .columns([EntCol::Id, EntCol::ContentId])
        .filter(col_eq_any(
            EntCol::Id,
            versions.iter().map(|row| row.1).collect::<Vec<_>>(),
        ))
        .into_tuple()
        .all(tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .collect();
    Ok(versions
        .into_iter()
        .filter_map(|(version, entity)| contents.get(&entity).map(|&id| (version, id)))
        .collect())
}

pub(crate) async fn resolve_single_version_content_id_locked_orm(
    tx: &DatabaseTransaction,
    version_id: i64,
) -> DbResult<Option<i64>> {
    Ok(resolve_version_content_ids_locked_orm(tx, &[version_id])
        .await?
        .remove(&version_id))
}

pub async fn resolve_single_version_content_id_locked_in_tx(
    tx: &crate::DbTransaction,
    version_id: i64,
) -> DbResult<Option<i64>> {
    resolve_single_version_content_id_locked_orm(tx.conn(), version_id).await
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

query_result! {
    /// Local identity observed during resolution, including evidence that the
    /// source may lack (e.g. a direct Episode ID without a SeriesId).
    #[derive(Debug, Clone, PartialEq, Eq)]
    #[cfg_attr(feature = "test-support", derive(Default))]
    pub struct MigrationTarget {
        pub version_id: i64,
        pub content_id: i64,
        provider_ids: JsonValue,
        series_id: Option<i64>,
        series_key: Option<i64>,
        series_provider_ids: Option<JsonValue>,
        parent_index_number: Option<i32>,
        index_number: Option<i32>,
        index_number_end: Option<i32>,
    }
    #[derive(FromQueryResult)]
    struct MigrationTargetQueryRow;
}

/// Use the same relation for optimistic checks and locked reconciliation.
pub(crate) fn entity_identity_query() -> SelectStatement {
    Query::select()
        .columns(
            [
                EntCol::ContentId,
                EntCol::IndexNumber,
                EntCol::IndexNumberEnd,
            ]
            .map(|col| (MediaEntities, col)),
        )
        .columns(
            [
                Catalog::ProviderIds,
                Catalog::ParentIndexNumber,
                Catalog::SeriesId,
            ]
            .map(|col| (MediaEntities, col)),
        )
        .expr_as(
            Expr::col(("se", Catalog::ProviderIds)),
            "series_provider_ids",
        )
        .from_as(Catalog::Table, MediaEntities)
        .join_as(
            JoinType::LeftJoin,
            Catalog::Table,
            "se",
            Expr::col(("se", EntCol::Id)).equals((MediaEntities, Catalog::SeriesEntityId)),
        )
        .take()
}

/// Capture local keys and TV hierarchy in one statement for the entire batch.
/// The snapshot is optimistic until both versions and entities are locked.
pub async fn migration_targets_for_versions(
    pool: &PgPool,
    version_ids: &[i64],
) -> DbResult<HashMap<i64, MigrationTarget>> {
    if version_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut query = entity_identity_query();
    query
        .expr_as(Expr::col((MediaVersions, VerCol::Id)), "version_id")
        .expr_as(Expr::col(("se", EntCol::ContentId)), "series_key")
        .inner_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)),
        )
        .and_where(col_eq_any(VerCol::Id, version_ids.to_vec()));
    let rows = fetch_rows::<MigrationTargetQueryRow>(&orm_db(pool), &query).await?;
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
        if self.content_id != live.content_id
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
                && (self.parent_index_number != live.parent_index_number
                    || emby_core::episode_range::EpisodeSpan::normalize_end(
                        &live.media_type,
                        self.index_number,
                        self.index_number_end,
                    ) != emby_core::episode_range::EpisodeSpan::normalize_end(
                        &live.media_type,
                        live.index_number,
                        live.index_number_end,
                    )))
        {
            return false;
        }
        match (self.series_id, series) {
            (None, None) => true,
            (Some(_), Some(parent)) => {
                parent.media_type == "Series"
                    && self.series_key.as_ref() == Some(&parent.content_id)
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
    pub index_number_end: Option<i32>,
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
            || (live.media_type == "Episode"
                && self.index_number.is_some()
                && emby_core::episode_range::EpisodeSpan::normalize_end(
                    &live.media_type,
                    self.index_number,
                    self.index_number_end,
                ) != emby_core::episode_range::EpisodeSpan::normalize_end(
                    &live.media_type,
                    live.index_number,
                    live.index_number_end,
                ))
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
    pub content_id: i64,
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
        index_number_end: Option<i32>,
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
                index_number_end: None,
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
        index_number_end: Option<i32>,
    ) -> Self {
        let index_number_end = emby_core::episode_range::EpisodeSpan::normalize_end(
            &media_type,
            index_number,
            index_number_end,
        );
        Self::LocalVersion {
            version_id: target.version_id,
            expected: Some(ExpectedMediaIdentity {
                media_type,
                trusted_providers,
                series_providers,
                parent_index_number,
                index_number,
                index_number_end,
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
                .map(|target| format!("k:{}", target.content_id))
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
pub fn select_unambiguous_candidate<I>(
    candidates: I,
    preferred_libraries: Option<&HashSet<i64>>,
) -> CandidateSelection
where
    I: IntoIterator<Item = (i64, Option<i64>, i64)>,
{
    let mut distinct_udks: HashSet<i64> = HashSet::new();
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
            index_number_end,
            ..
        } = reference
        else {
            continue;
        };
        let normalized_end = emby_core::episode_range::EpisodeSpan::normalize_end(
            media_type,
            *index_number,
            *index_number_end,
        );
        let child = matches!(media_type.as_str(), "Season" | "Episode");
        // Multi-episode items never fall back to direct single-episode provider IDs.
        if child && lookup_providers.is_empty() && normalized_end.is_some() {
            continue;
        }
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
                idx_end: normalized_end,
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
            index_number_end,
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
        let candidates = eligible.map(|hit| (hit.version_id, None, hit.content_id));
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
            *index_number_end,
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
        deferred: &HashMap<String, i64>,
    ) -> Option<ResolvedLockedKey> {
        let (version_id, expected) = match self {
            Self::DeferredProviderKey { canonical_key, .. } => {
                return Some(ResolvedLockedKey {
                    content_id: *deferred.get(canonical_key)?,
                    is_deferred: true,
                });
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
            content_id: live.content_id,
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
    idx_end: Option<i32>,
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
) -> DbResult<()> {
    let scopes = collect_deferred_lock_scopes(refs);
    if !scopes.is_empty() {
        lock_udk_scopes_advisory_orm(tx, &scopes).await?;
    }
    Ok(())
}

async fn deferred_candidates_orm(
    tx: &DatabaseTransaction,
    refs: &[ResolvedMediaRef],
) -> DbResult<HashMap<i64, Vec<MigrationTarget>>> {
    let inputs = collect_deferred_query_inputs(refs);
    if inputs.is_empty() {
        return Ok(HashMap::new());
    }
    let payload = serde_json::to_value(&inputs).map_err(|e| {
        crate::error::DbError::InternalError(format!("serialize deferred query inputs: {e}"))
    })?;
    let sql = r#"WITH queries AS (
               SELECT * FROM jsonb_to_recordset($1::jsonb)
                 AS q(slot bigint, media_type text, provider text, external_id text,
                      via_series boolean, parent_idx integer, idx integer, idx_end integer)
           ), hits AS (
               SELECT q.slot, p.entity_id
                 FROM queries q
                 JOIN media_entity_provider_ids p
                   ON p.media_type = q.media_type
                  AND p.provider = q.provider
                  AND p.external_id = q.external_id
                 JOIN media_entities direct_e ON direct_e.id = p.entity_id
                WHERE NOT q.via_series
                  AND (q.media_type <> 'Episode'
                       OR (q.idx_end IS NULL AND direct_e.index_number_end IS NULL))
               UNION ALL
               SELECT q.slot, child.id
                 FROM queries q
                 JOIN media_entity_provider_ids p
                   ON p.media_type = 'Series'
                  AND p.provider = q.provider
                  AND p.external_id = q.external_id
                 CROSS JOIN LATERAL (
                     SELECT p.entity_id AS parent_id
                     UNION ALL SELECT id FROM media_entities
                     WHERE tv_parent_id = p.entity_id AND type = 'Season'
                 ) family
                 JOIN catalog_entries child
                   ON child.tv_parent_id = family.parent_id AND child.type = q.media_type
                  AND child.index_number IS NOT DISTINCT FROM q.idx
                  AND (q.media_type = 'Season'
                       OR (child.parent_index_number IS NOT DISTINCT FROM q.parent_idx
                           AND child.index_number_end IS NOT DISTINCT FROM q.idx_end))
                WHERE q.via_series
           )
           SELECT hits.slot, e.primary_version_id AS version_id,
                  e.content_id, e.provider_ids, e.series_id,
                  se.content_id AS series_key, se.provider_ids AS series_provider_ids,
                  e.parent_index_number, e.index_number, e.index_number_end
             FROM hits
             JOIN catalog_entries e ON e.id = hits.entity_id
             LEFT JOIN catalog_entries se ON se.id = e.series_entity_id
            WHERE e.primary_version_id IS NOT NULL
            ORDER BY hits.slot, e.date_created, e.id"#;
    // arch-guard: allow-raw-sql(PG19 jsonb_to_recordset provider and series-hierarchy deferred candidate lookup)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, [payload.into()]);
    let landed = fetch_all::<LandedCandidateOrm>(tx, stmt).await?;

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
) -> DbResult<Vec<Option<ResolvedLockedKey>>> {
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
    let mut aliases = std::collections::BTreeMap::new();
    for reference in planned.iter().flatten() {
        if let ResolvedMediaRef::DeferredProviderKey {
            canonical_key,
            media_type,
            ..
        } = reference.as_ref()
            && !canonical_key.is_empty()
            && !is_entity_fallback_key(canonical_key)
        {
            aliases
                .entry(canonical_key.clone())
                .or_insert(media_type.as_str());
        }
    }
    let deferred = identity::resolve_deferred(tx, aliases).await?;
    Ok(planned
        .into_iter()
        .map(|reference| reference.and_then(|r| r.resolve_locked(&locked, &deferred)))
        .collect())
}

/// Opaque [`crate::DbTransaction`] wrapper around [`resolve_media_refs_locked_orm`].
pub async fn resolve_media_refs_locked_in_tx(
    tx: &crate::DbTransaction,
    refs: &[ResolvedMediaRef],
) -> DbResult<Vec<Option<ResolvedLockedKey>>> {
    resolve_media_refs_locked_orm(tx.conn(), refs).await
}

/// Merge inactive aliases into their canonical content keys in one transaction.
pub async fn merge_content_keys(pool: &PgPool, old_keys: &[i64], new_keys: &[i64]) -> DbResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    merge_content_keys_in_tx_orm(&tx, old_keys, new_keys).await?;
    tx.commit().await.map_err(orm_err)
}

const ACTIVE_PAIRS_SQL: &str = r#"SELECT DISTINCT m.old_key, m.new_key
             FROM UNNEST($1::bigint[], $2::bigint[]) AS m(old_key, new_key)
            WHERE m.old_key <> m.new_key
              AND NOT EXISTS (
                  SELECT 1 FROM media_entities e WHERE e.content_id = m.old_key
              )
              AND (
                  EXISTS (SELECT 1 FROM user_item_data u WHERE u.content_id = m.old_key)
                  OR EXISTS (SELECT 1 FROM collection_items c WHERE c.content_id = m.old_key)
                  OR EXISTS (SELECT 1 FROM playlist_items p WHERE p.content_id = m.old_key)
              )
            ORDER BY m.old_key, m.new_key"#;

/// Merge `user_item_data`, `collection_items`, and `playlist_items` from `old_keys`
/// into `new_keys` inside an existing transaction (Tier 3 lock order: strictly after
/// `media_entities` have already been updated to their new `content_id`).
///
/// Only migrates source keys that:
/// 1. Have ZERO remaining live `media_entities` pointing to them (consistent
///    across all three tables; prevents cross-library alias resurrection), and
/// 2. Actually have rows in at least one state table (zero-lock fast path for
///    fresh scrapes).
pub(crate) async fn merge_content_keys_in_tx_orm(
    tx: &DatabaseTransaction,
    old_keys: &[i64],
    new_keys: &[i64],
) -> DbResult<()> {
    let (old, new): (Vec<_>, Vec<_>) = identity::validate_merge(old_keys, new_keys)?
        .into_iter()
        .unzip();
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
    let (old, new): (Vec<i64>, Vec<i64>) = pairs
        .into_iter()
        .map(|row| row.try_get_many_by_index::<(i64, i64)>())
        .collect::<Result<_, _>>()
        .map_err(orm_err)?;

    lock_content_key_owners(tx, &old, &new).await?;
    super::playstate::rekey::merge_tx(tx, &old, &new).await?;
    merge_collection_keys(tx, &old, &new).await?;
    repoint_playlist_keys(tx, &old, &new).await
}

// User deletion locks users before cascading to collections and playstate.
// Include existing targets even when the upsert would skip their FK check.
// Lock the union in one global order, then re-read children after any wait.
async fn lock_content_key_owners(
    tx: &DatabaseTransaction,
    old: &[i64],
    new: &[i64],
) -> DbResult<()> {
    let collection_owners = Query::select()
        .column((Collections, CollectionCol::UserId))
        .from(Collections)
        .inner_join(
            CollectionItems,
            Expr::col((CollectionItems, CollectionItemCol::CollectionId))
                .equals((Collections, CollectionCol::Id)),
        )
        .and_where(col_eq_any(CollectionItemCol::ContentId, old.to_vec()))
        .take();
    let playlist_owners = Query::select()
        .column((Playlists, PlaylistCol::UserId))
        .from(Playlists)
        .inner_join(
            PlaylistItems,
            Expr::col((PlaylistItems, PlaylistItemCol::PlaylistId))
                .equals((Playlists, PlaylistCol::Id)),
        )
        .and_where(col_eq_any(PlaylistItemCol::ContentId, old.to_vec()))
        .take();
    let owners = Query::select()
        .column(DataCol::UserId)
        .from(UserItemData)
        .and_where(
            col_eq_any(DataCol::ContentId, old.to_vec())
                .or(col_eq_any(DataCol::ContentId, new.to_vec())),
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

const MERGE_COLLECTION_ITEMS_SQL: &str = r#"WITH raw_mapping AS (
                   SELECT old_key, new_key
                     FROM UNNEST($1::bigint[], $2::bigint[]) AS m(old_key, new_key)
               ),
               deduped AS (
                   SELECT DISTINCT ON (c.collection_id, m.new_key)
                          c.collection_id, m.new_key, c.sort_order, c.added_at
                     FROM collection_items c
                     JOIN raw_mapping m ON m.old_key = c.content_id
                    WHERE c.collection_id = ANY($3)
                    ORDER BY c.collection_id, m.new_key, c.sort_order, c.added_at
               )
               INSERT INTO collection_items (collection_id, content_id, sort_order, added_at)
               SELECT collection_id, new_key, sort_order, added_at
                 FROM deduped
                ORDER BY collection_id, new_key
               ON CONFLICT (collection_id, content_id) DO UPDATE SET
                   sort_order = EXCLUDED.sort_order,
                   added_at = EXCLUDED.added_at
               WHERE (EXCLUDED.sort_order, EXCLUDED.added_at)
                   < (collection_items.sort_order, collection_items.added_at)"#;

async fn merge_collection_keys(tx: &DatabaseTransaction, old: &[i64], new: &[i64]) -> DbResult<()> {
    let parents = Query::select()
        .column(CollectionItemCol::CollectionId)
        .from(CollectionItems)
        .and_where(col_eq_any(CollectionItemCol::ContentId, old.to_vec()))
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
            col_eq_any(CollectionItemCol::ContentId, old.to_vec())
                .or(col_eq_any(CollectionItemCol::ContentId, new.to_vec())),
        )
        .order_by(CollectionItemCol::CollectionId, Order::Asc)
        .order_by(CollectionItemCol::ContentId, Order::Asc)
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
        .filter(col_eq_any(CollectionItemCol::ContentId, old.to_vec()))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    Ok(())
}

const REPOINT_PLAYLIST_ITEMS_SQL: &str = r#"WITH raw_mapping AS (
                   SELECT DISTINCT ON (old_key) old_key, new_key
                     FROM UNNEST($1::bigint[], $2::bigint[]) AS m(old_key, new_key)
                    ORDER BY old_key, new_key
               )
               UPDATE playlist_items p
                  SET content_id = m.new_key
                 FROM raw_mapping m
                WHERE p.playlist_id = ANY($3)
                  AND p.content_id = m.old_key"#;

async fn repoint_playlist_keys(tx: &DatabaseTransaction, old: &[i64], new: &[i64]) -> DbResult<()> {
    let parents = Query::select()
        .column(PlaylistItemCol::PlaylistId)
        .from(PlaylistItems)
        .and_where(col_eq_any(PlaylistItemCol::ContentId, old.to_vec()))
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
    content_id: i64,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
    index_number_end: Option<i32>,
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

/// Reconcile changed items in one batch. Enriching a known work generally
/// adds aliases only. A correction leaves the previous content and all
/// user history intact. Only an unambiguous, retired source can donate state.
pub(crate) async fn sync_locked_entities_user_data_keys_orm(
    tx: &DatabaseTransaction,
    entity_ids: &[i64],
    extra: &KeySyncExtra,
    mode: KeySyncMode,
) -> DbResult<()> {
    let ids = key_sync_entity_ids(entity_ids, extra);
    if ids.is_empty() {
        return Ok(());
    }
    let mut query = entity_identity_query();
    query
        .column((MediaEntities, EntCol::Id))
        .expr_as(Expr::col((MediaEntities, EntCol::Type)), "media_type")
        .and_where(col_eq_any(EntCol::Id, ids))
        .order_by((MediaEntities, EntCol::Id), Order::Asc);
    let rows = fetch_rows::<EntityIdentityQueryRow>(tx, &query).await?;
    let candidates: Vec<_> = rows
        .iter()
        .map(|row| {
            derive_entity_user_data_keys_with_range(
                row.id,
                &row.media_type,
                &row.provider_ids,
                row.series_provider_ids.as_ref(),
                row.parent_index_number,
                row.index_number,
                row.index_number_end,
            )
        })
        .collect();
    let mut identities = identity::Identities::load(
        tx,
        rows.iter().map(|row| row.content_id).collect(),
        candidates
            .iter()
            .flat_map(EntityUserDataKeys::confirmed)
            .map(str::to_owned)
            .collect(),
    )
    .await?;
    let forbidden: HashSet<_> = extra.forbidden_source_keys.iter().copied().collect();
    let corrected: HashSet<_> = extra.reidentify_entity_ids.iter().copied().collect();
    let repointed: HashSet<_> = extra.repointed_descendant_ids.iter().copied().collect();
    let mut mergeable = Vec::with_capacity(rows.len());
    for (row, aliases) in rows.iter().zip(&candidates) {
        let action = if corrected.contains(&row.id) {
            KeySyncMode::Reidentify
        } else {
            mode
        };
        mergeable.push(
            action == KeySyncMode::Enrich
                && !forbidden.contains(&row.content_id)
                && (!identities.known(row.content_id) || repointed.contains(&row.id)),
        );
        identities.plan(
            &row.media_type,
            Some(row.content_id),
            &aliases.confirmed().collect::<Vec<_>>(),
            action,
            &forbidden,
        );
    }
    let owners = identities.publish(tx).await?;
    let mut assignments = HashMap::new();
    let mut changed = Vec::new();
    let mut merge = Vec::new();
    for ((row, id), can_merge) in rows.iter().zip(owners).zip(mergeable) {
        assignments.insert(row.id, id);
        if id != row.content_id {
            changed.push((row.id, id));
            if can_merge {
                merge.push((row.content_id, id));
            }
        }
    }
    if mode == KeySyncMode::Enrich {
        for &(source, target) in &extra.absorbed_source_keys {
            if !forbidden.contains(&source)
                && let Some(&dest) = assignments.get(&target)
            {
                merge.push((source, dest));
            }
        }
    }
    publish_assignments(tx, changed).await?;
    let (old, new): (Vec<_>, Vec<_>) = merge.into_iter().unzip();
    merge_content_keys_in_tx_orm(tx, &old, &new).await
}

async fn publish_assignments(tx: &DatabaseTransaction, pairs: Vec<(i64, i64)>) -> DbResult<()> {
    if pairs.is_empty() {
        return Ok(());
    }
    let (items, contents): (Vec<_>, Vec<_>) = pairs.into_iter().unzip();
    let changes = Query::select()
        .expr_as(
            Expr::cust_with_values("UNNEST($1::bigint[])", [items]),
            "id",
        )
        .expr_as(
            Expr::cust_with_values("UNNEST($1::bigint[])", [contents]),
            "content_id",
        )
        .take();
    let update = Query::update()
        .table(MediaEntities)
        .value(EntCol::ContentId, Expr::col(("updated", "content_id")))
        .from(TableRef::SubQuery(Box::new(changes), "updated".into_iden()))
        .and_where(Expr::col((MediaEntities, EntCol::Id)).equals(("updated", "id")))
        .take();
    tx.execute(&update).await.map_err(orm_err)?;
    Ok(())
}

/// Manual grouping must not merge two externally identified works.
pub(crate) async fn merge_absorbed_entity_keys_into_target_orm(
    tx: &DatabaseTransaction,
    source_ids: &[i64],
    target_entity_id: i64,
) -> DbResult<()> {
    if source_ids.is_empty() {
        return Ok(());
    }
    let known = identity::Identities::load(tx, source_ids.to_vec(), Vec::new()).await?;
    let sources: Vec<_> = source_ids
        .iter()
        .copied()
        .filter(|&id| !known.known(id))
        .collect();
    let target = MediaEntities::find_by_id(target_entity_id)
        .select_only()
        .column(EntCol::ContentId)
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| crate::DbError::NotFound("Merge target no longer exists".into()))?;
    merge_content_keys_in_tx_orm(tx, &sources, &vec![target; sources.len()]).await
}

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
            index_number_end: None,
            target: None,
        };
        let mut episode = LockedVersionEntity {
            content_id: 8,
            media_type: "Episode".into(),
            provider_ids: json!({"TmdbSeries": "100"}),
            series_id: Some(11),
            parent_index_number: Some(0),
            index_number: Some(1),
            index_number_end: None,
        };
        let mut series = LockedVersionEntity {
            content_id: 9,
            media_type: "Series".into(),
            provider_ids: json!({"Tmdb": "100"}),
            series_id: None,
            parent_index_number: None,
            index_number: None,
            index_number_end: None,
        };
        assert!(expected.matches_locked(23, &episode, Some(&series)));
        episode.index_number_end = Some(2);
        assert!(
            !expected.matches_locked(23, &episode, Some(&series)),
            "single-episode expectation must not match a locked multi-episode entity"
        );
        episode.index_number_end = None;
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
