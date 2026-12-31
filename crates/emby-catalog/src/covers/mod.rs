//! Resolve cover candidates within the same catalog scope as the source.
mod audience;
mod boxsets;
use crate::virtual_libraries::{apply_rules, physical_library_ids};
pub use audience::CoverAudience;
use audience::{CoverScope, Recipients, recipients};
use boxsets::collect_boxsets_library_candidates;
use emby_core::virtual_library::{VirtualLibraryConfig, VirtualLibraryMode};
use emby_db::repo::{
    collections::{self, CoverMembership, CoverOrder},
    items, libraries,
};
use emby_db::{
    DbResult, PgPool,
    models::LibraryRow,
    repo::items::{CoverCandidate, ItemQuery, query_cover_artwork},
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoverSelectionMode {
    #[default]
    TopRated,
    RecentlyAdded,
    Random,
}

const MIN_CANDIDATE_POOL: usize = 24;
const MAX_CANDIDATE_POOL: usize = 128;
const MAX_BOXSET_SAMPLE_COLLECTIONS: usize = 30;

#[derive(Clone, Copy)]
pub enum CoverSource<'a> {
    Physical(&'a LibraryRow),
    Virtual(&'a LibraryRow, &'a VirtualLibraryConfig),
    Collection(i64),
}

pub fn candidate_batch_size(limit: usize) -> usize {
    (limit.saturating_mul(5)).clamp(MIN_CANDIDATE_POOL, MAX_CANDIDATE_POOL)
}

/// Membership and policy are resolved once for both pins and all candidate
/// pages. Rebuild this plan from current rows at publication and delivery.
pub struct CoverPlan {
    scope: CoverScope,
    members: Members,
}

enum Members {
    Physical,
    Boxsets,
    Collection(i64),
    Rule(Box<ItemQuery>),
    // Unbounded watched_filter != Any with 2+ viewers: verify only the small
    // contributor slice per viewer in SQL without materializing the library.
    MultiRule(Vec<ItemQuery>),
    // Capped / taste / pinned virtual library pool: sort full pool by selection
    // mode before truncating to `limit`.
    Pool(Vec<(i64, i64)>),
    // External chart slots. A missing chart rank is still a `None` slot.
    Ranked(Vec<Option<(i64, i64)>>),
}

impl CoverSource<'_> {
    pub async fn plan(self, pool: &PgPool, audience: CoverAudience) -> DbResult<CoverPlan> {
        let (sources, members) = match self {
            Self::Physical(library) if libraries::is_boxsets_library(library) => {
                let sources = libraries::physical_sources(pool, None, None)
                    .await?
                    .into_iter()
                    .filter_map(|(id, ty)| (!ty.eq_ignore_ascii_case("boxsets")).then_some(id))
                    .collect();
                (sources, Members::Boxsets)
            }
            Self::Physical(library) => (vec![library.id], Members::Physical),
            Self::Collection(id) => {
                let list =
                    emby_db::repo::external_lists::get_by_target_collection_id(pool, id).await?;
                let selected = list
                    .as_ref()
                    .and_then(|list| list.source_library_ids.as_deref());
                (
                    physical_library_ids(pool, selected, None, None).await?,
                    Members::Collection(id),
                )
            }
            Self::Virtual(library, config) if config.mode == VirtualLibraryMode::ExternalList => {
                let Some(list) = crate::charts::resolve_external_list_for_library(
                    pool,
                    library.id,
                    config.external_list_id,
                )
                .await?
                else {
                    return Ok(CoverPlan {
                        scope: CoverScope::new(Vec::new()),
                        members: Members::Ranked(Vec::new()),
                    });
                };
                let ids =
                    physical_library_ids(pool, list.source_library_ids.as_deref(), None, None)
                        .await?;
                let resolved = recipients(pool, self, ids, audience).await?;
                let ranks = external_chart_members(pool, &list, &resolved).await?;
                return Ok(CoverPlan {
                    scope: resolved.common,
                    members: Members::Ranked(ranks),
                });
            }
            Self::Virtual(library, config) => {
                let selected = (!config.source_library_ids.is_empty())
                    .then_some(config.source_library_ids.as_slice());
                let ids = physical_library_ids(pool, selected, None, Some(&library.r#type)).await?;
                let audience = recipients(pool, self, ids, audience).await?;
                let members = rule_members(pool, library, config, &audience).await?;
                return Ok(CoverPlan {
                    scope: audience.common,
                    members,
                });
            }
        };
        let scope = recipients(pool, self, sources, audience).await?.common;
        Ok(CoverPlan { scope, members })
    }
}

async fn external_chart_members(
    pool: &PgPool,
    list: &emby_db::models::ExternalListRow,
    audience: &Recipients,
) -> DbResult<Vec<Option<(i64, i64)>>> {
    if audience.common.sources.is_empty() {
        return Ok(Vec::new());
    }
    let mut viewers = audience.viewers.iter();
    let Some((_, first_scope)) = viewers.next() else {
        return crate::charts::cover_versions(
            pool,
            list,
            &audience.common.sources,
            emby_db::repo::VisibilityPolicy::default(),
        )
        .await;
    };
    let mut slots = crate::charts::cover_versions(
        pool,
        list,
        &first_scope.sources,
        first_scope.as_single_policy(),
    )
    .await?;
    for (_, scope) in viewers {
        if !slots.iter().any(Option::is_some) {
            break;
        }
        let other =
            crate::charts::cover_versions(pool, list, &scope.sources, scope.as_single_policy())
                .await?;
        let allowed: HashSet<i64> = other
            .into_iter()
            .flatten()
            .map(|(entity, _)| entity)
            .collect();
        for slot in &mut slots {
            if let Some((entity, _)) = slot
                && !allowed.contains(entity)
            {
                *slot = None;
            }
        }
    }
    Ok(slots)
}

async fn rule_query(
    pool: &PgPool,
    library: &LibraryRow,
    config: &VirtualLibraryConfig,
    scope: &CoverScope,
    user_id: Option<uuid::Uuid>,
) -> DbResult<ItemQuery> {
    let mut query = ItemQuery {
        skip_total_count: true,
        user_id,
        ..Default::default()
    };
    scope.apply(&mut query);
    apply_rules(
        pool,
        library.id,
        &library.r#type,
        config,
        scope.sources.clone(),
        user_id,
        &mut query,
        false,
    )
    .await?;
    Ok(query)
}

async fn rule_members(
    pool: &PgPool,
    library: &LibraryRow,
    config: &VirtualLibraryConfig,
    audience: &Recipients,
) -> DbResult<Members> {
    use emby_core::virtual_library::VirtualWatchedFilter;
    if audience.common.sources.is_empty() {
        return Ok(Members::Pool(Vec::new()));
    }
    let query = rule_query(pool, library, config, &audience.common, None).await?;
    let is_unbounded_pure = query
        .virtual_rule
        .as_ref()
        .is_some_and(items::VirtualLibraryQuery::is_unbounded_pure_rule);
    if is_unbounded_pure {
        if config.watched_filter == VirtualWatchedFilter::Any || audience.viewers.is_empty() {
            return Ok(Members::Rule(Box::new(query)));
        }
        if let [(uid, scope)] = audience.viewers.as_slice() {
            let single = rule_query(pool, library, config, scope, Some(*uid)).await?;
            return Ok(Members::Rule(Box::new(single)));
        }
        let mut per_viewer = Vec::with_capacity(audience.viewers.len());
        for (uid, scope) in &audience.viewers {
            per_viewer.push(rule_query(pool, library, config, scope, Some(*uid)).await?);
        }
        return Ok(Members::MultiRule(per_viewer));
    }
    // Apply caps, taste and watched state in each actual viewer's pool
    // before intersecting. A requested pin must never reshape a capped pool.
    let mut viewers = audience.viewers.iter();
    let first = match viewers.next() {
        Some((uid, scope)) => rule_query(pool, library, config, scope, Some(*uid)).await?,
        None => query,
    };
    let mut pairs = items::query_matching_targets(pool, &first).await?;
    for (uid, scope) in viewers {
        if pairs.is_empty() {
            break;
        }
        let query = rule_query(pool, library, config, scope, Some(*uid)).await?;
        let allowed: HashSet<_> = items::query_matching_targets(pool, &query)
            .await?
            .into_iter()
            .map(|(entity, _)| entity)
            .collect();
        pairs.retain(|(entity, _)| allowed.contains(entity));
    }
    Ok(Members::Pool(pairs))
}

impl CoverPlan {
    async fn eligible(&self, pool: &PgPool, ids: &[i64]) -> DbResult<HashSet<i64>> {
        if ids.is_empty() {
            return Ok(HashSet::new());
        }
        let mut requested = ids.to_vec();
        let membership = match &self.members {
            Members::Physical => CoverMembership::Physical,
            Members::Boxsets => CoverMembership::PublicCollections,
            Members::Collection(id) => CoverMembership::Collection(*id),
            Members::Rule(query) => CoverMembership::VirtualRule(query),
            Members::MultiRule(queries) => {
                let db_scope = self.scope.as_db_scope();
                for query in queries {
                    if requested.is_empty() {
                        break;
                    }
                    requested = collections::eligible_cover_entities(
                        pool,
                        &requested,
                        &db_scope,
                        CoverMembership::VirtualRule(query),
                    )
                    .await?;
                }
                return Ok(requested.into_iter().collect());
            }
            Members::Pool(pairs) => {
                let members: HashSet<_> = pairs.iter().map(|&(entity, _)| entity).collect();
                requested.retain(|id| members.contains(id));
                CoverMembership::Ranked
            }
            Members::Ranked(slots) => {
                let members: HashSet<_> =
                    slots.iter().flatten().map(|&(entity, _)| entity).collect();
                requested.retain(|id| members.contains(id));
                CoverMembership::Ranked
            }
        };
        Ok(collections::eligible_cover_entities(
            pool,
            &requested,
            &self.scope.as_db_scope(),
            membership,
        )
        .await?
        .into_iter()
        .collect())
    }

    pub async fn permits_contributors(&self, pool: &PgPool, ids: &[i64]) -> DbResult<bool> {
        let allowed = self.eligible(pool, ids).await?;
        Ok(ids.iter().all(|id| allowed.contains(id)))
    }

    pub async fn resolve_pinned_entities(
        &self,
        pool: &PgPool,
        pinned: &[i64],
    ) -> DbResult<Vec<i64>> {
        if pinned.is_empty() || self.scope.sources.is_empty() {
            return Ok(Vec::new());
        }
        let versions = items::entity_ids_for_versions(pool, pinned).await?;
        let mut entities: Vec<_> = pinned
            .iter()
            .filter_map(|id| versions.get(id).copied())
            .collect();
        let allowed = self.eligible(pool, &entities).await?;
        entities.retain(|id| allowed.contains(id));
        Ok(entities)
    }

    pub async fn candidate_entities(
        &self,
        pool: &PgPool,
        mode: CoverSelectionMode,
        excluded: &[i64],
        offset: usize,
        limit: usize,
    ) -> DbResult<(Vec<Option<i64>>, bool)> {
        if self.scope.sources.is_empty() || limit == 0 {
            return Ok((Vec::new(), false));
        }
        let excluded_set = || excluded.iter().copied().collect();
        let candidates = match &self.members {
            Members::Collection(id) => {
                let order = match mode {
                    CoverSelectionMode::TopRated => CoverOrder::Rating,
                    CoverSelectionMode::RecentlyAdded => CoverOrder::DateCreated,
                    CoverSelectionMode::Random => CoverOrder::Membership,
                };
                let mut ids = collections::scoped_cover_entity_ids(
                    pool,
                    *id,
                    excluded,
                    order,
                    offset,
                    limit.saturating_add(1),
                    &self.scope.as_db_scope(),
                )
                .await?;
                let more = order != CoverOrder::Membership && ids.len() > limit;
                if more {
                    ids.pop();
                }
                return Ok((ids, more));
            }
            Members::Boxsets => {
                let mut ids = collect_boxsets_library_candidates(
                    pool,
                    &self.scope,
                    mode,
                    &excluded_set(),
                    limit,
                )
                .await?;
                let allowed = self.eligible(pool, &ids).await?;
                ids.retain(|id| allowed.contains(id));
                ids
            }
            Members::MultiRule(queries) => {
                self.multi_rule_candidates(pool, queries, mode, &excluded_set(), limit)
                    .await?
            }
            Members::Pool(pairs) => {
                self.pool_candidates(pool, pairs, mode, &excluded_set(), limit)
                    .await?
            }
            Members::Ranked(slots) => {
                let ids = self
                    .ranked_candidates(pool, slots, mode, &excluded_set(), limit)
                    .await?;
                return Ok((ids, false));
            }
            Members::Physical | Members::Rule(_) => {
                self.library_candidates(pool, mode, excluded, limit).await?
            }
        };
        Ok((candidates.into_iter().map(Some).collect(), false))
    }

    async fn pool_candidates(
        &self,
        pool: &PgPool,
        pairs: &[(i64, i64)],
        mode: CoverSelectionMode,
        excluded: &HashSet<i64>,
        limit: usize,
    ) -> DbResult<Vec<i64>> {
        let ids: Vec<_> = pairs.iter().map(|&(entity, _)| entity).collect();
        let allowed = self.eligible(pool, &ids).await?;
        let versions: Vec<_> = pairs
            .iter()
            .filter(|(entity, version)| allowed.contains(entity) && !excluded.contains(version))
            .map(|&(_, version)| version)
            .collect();
        // Sort the full intersected pool by `mode` before truncating so higher-
        // rated or newer entries past index `limit` are never discarded.
        let mut ordered = order_hydrated_versions(pool, &versions, mode).await?;
        ordered.retain(|id| allowed.contains(id));
        ordered.truncate(limit);
        Ok(ordered)
    }

    async fn multi_rule_candidates(
        &self,
        pool: &PgPool,
        queries: &[ItemQuery],
        mode: CoverSelectionMode,
        excluded: &HashSet<i64>,
        limit: usize,
    ) -> DbResult<Vec<i64>> {
        let Some((first, rest)) = queries.split_first() else {
            return Ok(Vec::new());
        };
        let (sort_by, sort_order) = sql_sort_for_selection_mode(mode);
        let mut first_query = first.clone();
        first_query.sort_by = Some(sort_by.into());
        first_query.sort_order = Some(sort_order.into());
        let mut pairs = items::query_matching_targets(pool, &first_query).await?;
        for query in rest {
            if pairs.is_empty() {
                break;
            }
            let allowed: HashSet<_> = items::query_matching_targets(pool, query)
                .await?
                .into_iter()
                .map(|(entity, _)| entity)
                .collect();
            pairs.retain(|(entity, _)| allowed.contains(entity));
        }
        self.pool_candidates(pool, &pairs, mode, excluded, limit)
            .await
    }

    async fn ranked_candidates(
        &self,
        pool: &PgPool,
        slots: &[Option<(i64, i64)>],
        mode: CoverSelectionMode,
        excluded: &HashSet<i64>,
        limit: usize,
    ) -> DbResult<Vec<Option<i64>>> {
        let ids: Vec<_> = slots.iter().flatten().map(|&(id, _)| id).collect();
        let allowed = self.eligible(pool, &ids).await?;
        let mut versions = Vec::new();
        let mut positions = Vec::new();
        for slot in slots {
            match slot {
                Some((entity, version))
                    if allowed.contains(entity) && !excluded.contains(version) =>
                {
                    versions.push(*version);
                    positions.push(true);
                    if versions.len() == limit {
                        break;
                    }
                }
                None => positions.push(false),
                _ => {}
            }
        }
        let mut ordered = order_hydrated_versions(pool, &versions, mode)
            .await?
            .into_iter()
            .filter(|id| allowed.contains(id));
        Ok(positions
            .into_iter()
            .map(|local| if local { ordered.next() } else { None })
            .collect())
    }

    async fn library_candidates(
        &self,
        pool: &PgPool,
        mode: CoverSelectionMode,
        excluded: &[i64],
        limit: usize,
    ) -> DbResult<Vec<i64>> {
        let mut query = if let Members::Rule(rule) = &self.members {
            rule.as_ref().clone()
        } else {
            let mut query = ItemQuery {
                item_types: Some(vec!["Movie".into(), "Series".into()]),
                collapse_media_versions: true,
                skip_total_count: true,
                ..Default::default()
            };
            self.scope.apply(&mut query);
            query
        };
        let (sort_by, sort_order) = sql_sort_for_selection_mode(mode);
        query.sort_by = Some(sort_by.into());
        query.sort_order = Some(sort_order.into());
        query.exclude_ids = (!excluded.is_empty()).then(|| excluded.to_vec());
        query.limit = Some(limit as i64);
        let mut rows = query_cover_artwork(pool, &query).await?;
        if rows.is_empty() && matches!(self.members, Members::Physical) {
            query.item_types = Some(vec!["Video".into(), "MusicVideo".into()]);
            query.start_index = 0;
            rows = query_cover_artwork(pool, &query).await?;
        }
        Ok(prioritize_artwork(rows))
    }
}

pub(super) async fn order_hydrated_versions(
    pool: &PgPool,
    ordered_version_ids: &[i64],
    mode: CoverSelectionMode,
) -> DbResult<Vec<i64>> {
    if ordered_version_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = emby_db::repo::items::cover_candidates(pool, ordered_version_ids).await?;
    let mut by_id: HashMap<i64, CoverCandidate> =
        rows.into_iter().map(|row| (row.id, row)).collect();
    let mut ranked: Vec<(usize, CoverCandidate)> = ordered_version_ids
        .iter()
        .enumerate()
        .filter_map(|(pos, id)| by_id.remove(id).map(|row| (pos, row)))
        .collect();

    match mode {
        CoverSelectionMode::TopRated => {
            ranked.sort_by(|(pos_a, a), (pos_b, b)| {
                let rating_a = a.community_rating.unwrap_or(-1.0);
                let rating_b = b.community_rating.unwrap_or(-1.0);
                rating_b.total_cmp(&rating_a).then_with(|| pos_a.cmp(pos_b))
            });
        }
        CoverSelectionMode::RecentlyAdded => {
            ranked.sort_by(|(pos_a, a), (pos_b, b)| {
                b.date_created
                    .cmp(&a.date_created)
                    .then_with(|| pos_a.cmp(pos_b))
            });
        }
        CoverSelectionMode::Random => {}
    }

    Ok(prioritize_artwork(
        ranked
            .into_iter()
            .map(|(_, row)| (row.entity_id, row.has_artwork)),
    ))
}

fn prioritize_artwork(rows: impl IntoIterator<Item = (i64, bool)>) -> Vec<i64> {
    let mut with_art = Vec::new();
    let mut without_art = Vec::new();
    for (id, has_artwork) in rows {
        if has_artwork {
            with_art.push(id);
        } else {
            without_art.push(id);
        }
    }
    with_art.extend(without_art);
    with_art
}

fn sql_sort_for_selection_mode(mode: CoverSelectionMode) -> (&'static str, &'static str) {
    match mode {
        CoverSelectionMode::TopRated => ("CommunityRating,DateCreated", "Descending,Descending"),
        CoverSelectionMode::RecentlyAdded => ("DateCreated", "Descending"),
        CoverSelectionMode::Random => ("CommunityRating,DateCreated", "Descending,Descending"),
    }
}
