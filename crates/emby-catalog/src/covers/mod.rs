//! Resolve cover candidates within the same catalog scope as the source.
mod audience;
mod boxsets;
mod verification;
use crate::virtual_libraries::{
    build_virtual_library_rules, physical_library_matches_collection_type,
    virtual_library_allowed_types,
};
pub use audience::CoverAudience;
use audience::{CoverScope, Policies, Recipients, recipients};
use boxsets::collect_boxsets_library_candidates;
use emby_core::virtual_library::{VirtualLibraryConfig, VirtualLibraryMode};
use emby_db::repo::{
    collections::{self, CoverMembership, CoverOrder},
    items, libraries,
};
use emby_db::{
    DbResult, DbTransaction, PgPool,
    models::{CollectionRow, ExternalListRow, LibraryRow},
    repo::items::{CoverCandidate, ItemQuery, query_cover_artwork},
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
pub use verification::{CoverTargets, allowed_contributors_tx, permits_contributors_tx};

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
    Collection(&'a CollectionRow),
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
    Rules(Vec<ItemQuery>),
    // External chart slots. A missing chart rank is still a `None` slot.
    Ranked(Vec<Option<(i64, i64)>>),
}

impl CoverSource<'_> {
    fn sources(self, physical: &[(i64, String)], list: Option<&ExternalListRow>) -> Vec<i64> {
        let (explicit, automatic) = match self {
            Self::Physical(lib) if libraries::is_boxsets_library(lib) => {
                return physical
                    .iter()
                    .filter_map(|(id, ty)| (!ty.eq_ignore_ascii_case("boxsets")).then_some(*id))
                    .collect();
            }
            Self::Physical(lib) => return vec![lib.id],
            Self::Virtual(lib, config) if config.mode != VirtualLibraryMode::ExternalList => (
                (!config.source_library_ids.is_empty())
                    .then_some(config.source_library_ids.as_slice()),
                Some(lib.r#type.as_str()),
            ),
            Self::Virtual(_, _) | Self::Collection(_) => {
                (list.and_then(|row| row.source_library_ids.as_deref()), None)
            }
        };
        physical
            .iter()
            .filter(|(id, ty)| {
                explicit.map_or_else(
                    || {
                        automatic
                            .is_none_or(|kind| physical_library_matches_collection_type(ty, kind))
                    },
                    |ids| ids.contains(id),
                )
            })
            .map(|(id, _)| *id)
            .collect()
    }

    fn members(self, audience: &Recipients) -> Members {
        match self {
            Self::Physical(lib) if libraries::is_boxsets_library(lib) => Members::Boxsets,
            Self::Physical(_) => Members::Physical,
            Self::Collection(collection) => Members::Collection(collection.id),
            Self::Virtual(_, config) if config.mode == VirtualLibraryMode::ExternalList => {
                Members::Ranked(Vec::new())
            }
            Self::Virtual(lib, config) => rule_members(lib, config, audience),
        }
    }

    /// Generation uses the chart projector directly. No transaction is held
    /// during ranking, filesystem reads or rendering.
    pub async fn plan(self, pool: &PgPool, audience: CoverAudience) -> DbResult<CoverPlan> {
        let (owner, list) = match self {
            Self::Collection(row) => (
                row.user_id,
                emby_db::repo::external_lists::get_by_target_collection_id(pool, row.id).await?,
            ),
            Self::Virtual(lib, config) if config.mode == VirtualLibraryMode::ExternalList => (
                None,
                crate::charts::resolve_external_list_for_library(
                    pool,
                    lib.id,
                    config.external_list_id,
                )
                .await?,
            ),
            _ => (None, None),
        };
        let tx = DbTransaction::begin_repeatable_read_read_only(pool).await?;
        let policies = Policies::load(&tx, audience, owner.into_iter().collect()).await?;
        let physical = match self {
            Self::Physical(lib) if !libraries::is_boxsets_library(lib) => Vec::new(),
            _ => libraries::physical_sources_tx(&tx, None, None).await?,
        };
        let ids = self.sources(&physical, list.as_ref());
        let resolved = recipients(&tx, self, ids, &policies).await?;
        let mut members = self.members(&resolved);
        if let Self::Virtual(_, config) = self {
            verification::load_tastes(&tx, [(&mut members, config)]).await?;
        }
        tx.commit().await?;
        if let Some(list) = list
            && (matches!(self, Self::Virtual(..)) || list.uses_dynamic_projection())
        {
            members = Members::Ranked(external_chart_members(pool, &list, &resolved).await?);
        }
        Ok(CoverPlan {
            scope: resolved.common,
            members,
        })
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

fn rule_query(
    library: &LibraryRow,
    config: &VirtualLibraryConfig,
    scope: &CoverScope,
    user_id: Option<uuid::Uuid>,
) -> ItemQuery {
    use emby_core::virtual_library::VirtualWatchedFilter;
    let (rule_is_played, rule_is_favorite) = match config.watched_filter {
        VirtualWatchedFilter::Any => (None, None),
        VirtualWatchedFilter::Unplayed => (Some(false), None),
        VirtualWatchedFilter::Played => (Some(true), None),
        VirtualWatchedFilter::Favorite => (None, Some(true)),
    };
    let now = chrono::Utc::now();
    let types = virtual_library_allowed_types(&library.r#type);
    let single = (types.len() == 1).then(|| types[0].clone());
    let rule = items::VirtualLibraryQuery {
        rule_is_played,
        rule_is_favorite,
        deterministic_random_seed: config.random_seed_bucket(library.id, now),
        pool_item_types: Some(types.clone()),
        has_explicit_client_sort: false,
        ..build_virtual_library_rules(config, now)
    };
    let mut query = ItemQuery {
        skip_total_count: true,
        collapse_media_versions: true,
        user_id,
        item_types: single.is_none().then_some(types),
        item_type: single,
        virtual_rule: Some(rule),
        sort_by: Some(config.default_sort_by.clone()),
        sort_order: Some(config.default_sort_order.clone()),
        ..Default::default()
    };
    scope.apply(&mut query);
    query
}

fn has_child_dependent_predicates(query: &ItemQuery) -> bool {
    query.can_include_type("Series")
        && query.virtual_rule.as_ref().is_some_and(|rule| {
            rule.min_video_width.is_some()
                || rule.hdr_mode.is_some()
                || rule.min_runtime_ticks.is_some()
                || rule.max_runtime_ticks.is_some()
        })
}

fn rule_members(
    library: &LibraryRow,
    config: &VirtualLibraryConfig,
    audience: &Recipients,
) -> Members {
    let query = rule_query(library, config, &audience.common, None);
    // Entity-local predicates distribute over the combined policy. Episode
    // existence, averages, watch state and ranked caps must intersect parents.
    let per_viewer = config.max_items.is_some()
        || config.watched_filter != emby_core::virtual_library::VirtualWatchedFilter::Any
        || (audience.viewers.len() > 1 && has_child_dependent_predicates(&query));
    if !per_viewer || audience.viewers.is_empty() {
        return Members::Rules(vec![query]);
    }
    Members::Rules(
        audience
            .viewers
            .iter()
            .map(|(uid, scope)| rule_query(library, config, scope, Some(*uid)))
            .collect(),
    )
}

impl CoverPlan {
    fn check(&self, target: i64, ids: &[i64]) -> collections::CoverCheck<'_> {
        let mut requested = ids.to_vec();
        let membership = match &self.members {
            Members::Physical => CoverMembership::Physical,
            Members::Boxsets => CoverMembership::PublicCollections,
            Members::Collection(id) => CoverMembership::Collection(*id),
            Members::Rules(queries) => CoverMembership::VirtualRules(queries),
            Members::Ranked(slots) => {
                let members: HashSet<_> = slots.iter().flatten().map(|&(id, _)| id).collect();
                requested.retain(|id| members.contains(id));
                CoverMembership::Ranked
            }
        };
        collections::CoverCheck {
            target,
            ids: requested,
            scope: self.scope.as_db_scope(),
            membership,
        }
    }

    async fn eligible(&self, pool: &PgPool, ids: &[i64]) -> DbResult<HashSet<i64>> {
        let check = self.check(0, ids);
        Ok(
            collections::eligible_cover_entities(pool, &check.ids, &check.scope, check.membership)
                .await?
                .into_iter()
                .collect(),
        )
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
            Members::Rules(queries) => {
                let order = if mode == CoverSelectionMode::RecentlyAdded {
                    CoverOrder::DateCreated
                } else {
                    CoverOrder::Rating
                };
                let mut page = collections::ranked_rule_cover_entities(
                    pool,
                    queries,
                    &self.scope.as_db_scope(),
                    excluded,
                    order,
                    offset,
                    limit + 1,
                )
                .await?;
                let more = page.len() > limit;
                page.truncate(limit);
                return Ok((page.into_iter().map(Some).collect(), more));
            }
            Members::Ranked(slots) => {
                let ids = self
                    .ranked_candidates(pool, slots, mode, &excluded_set(), limit)
                    .await?;
                return Ok((ids, false));
            }
            Members::Physical => self.library_candidates(pool, mode, excluded, limit).await?,
        };
        Ok((candidates.into_iter().map(Some).collect(), false))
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
        let mut query = ItemQuery {
            item_types: Some(vec!["Movie".into(), "Series".into()]),
            collapse_media_versions: true,
            skip_total_count: true,
            ..Default::default()
        };
        self.scope.apply(&mut query);
        let (sort_by, sort_order) = sql_sort_for_selection_mode(mode);
        query.sort_by = Some(sort_by.into());
        query.sort_order = Some(sort_order.into());
        query.exclude_ids = (!excluded.is_empty()).then(|| excluded.to_vec());
        query.limit = Some(limit as i64);
        let mut rows = query_cover_artwork(pool, &query).await?;
        if rows.is_empty() {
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
