//! Virtual library scope shared by browse, taxonomy, charts and app jobs.
mod rules;
mod scope;
use crate::access::UserAccessContext;
use emby_core::virtual_library::{VirtualLibraryConfig, VirtualLibraryMode};
use emby_db::{models::LibraryRow, repo::items::ItemQuery};
pub use rules::{
    RuleOptions, TICKS_PER_MINUTE, apply_rules, apply_virtual_library_config_to_item_query,
    build_virtual_library_rules, prepare_rule_query, virtual_library_allowed_types,
};
pub use scope::{
    physical_library_ids, physical_library_matches_collection_type, select_physical_source_ids,
    visible_physical_library_ids, visible_physical_library_sources,
};
use uuid::Uuid;
fn virtual_library_allowed_lowercase_types(collection_type: &str) -> Vec<String> {
    virtual_library_allowed_types(collection_type)
        .into_iter()
        .map(|item_type| item_type.to_ascii_lowercase())
        .collect()
}

pub async fn apply_virtual_library_to_item_query(
    pool: &emby_db::PgPool,
    library: &LibraryRow,
    config: &VirtualLibraryConfig,
    access: &UserAccessContext,
    viewer_user_id: Option<Uuid>,
    query: &mut ItemQuery,
    has_explicit_client_sort: bool,
) -> emby_db::DbResult<()> {
    apply_virtual_library_config_to_item_query(
        pool,
        library.id,
        &library.r#type,
        config,
        access,
        viewer_user_id,
        query,
        has_explicit_client_sort,
        true,
    )
    .await
}

/// Empty is a resolved restriction. Callers must never broaden it to Physical.
pub enum ResolvedScope {
    Physical,
    Empty,
    Matched(MatchedCatalogScope),
}

impl ResolvedScope {
    fn from_targets(libraries: Vec<i64>, types: Vec<String>, pairs: Vec<(i64, i64)>) -> Self {
        if libraries.is_empty() || types.is_empty() || pairs.is_empty() {
            return Self::Empty;
        }
        let (matched_entity_ids, matched_version_ids) = pairs.into_iter().unzip();
        Self::Matched(MatchedCatalogScope {
            effective_library_ids: libraries,
            allowed_lowercase_types: types,
            matched_entity_ids,
            matched_version_ids,
        })
    }
}

pub struct MatchedCatalogScope {
    pub effective_library_ids: Vec<i64>,
    pub allowed_lowercase_types: Vec<String>,
    pub matched_entity_ids: Vec<i64>,
    pub matched_version_ids: Vec<i64>,
}

/// Only pure unbounded rules are eligible for a SQL semi-join. Other scopes
/// retain the exact ranked or externally matched targets.
pub enum ResolvedVirtualScope {
    Physical,
    Empty,
    UnboundedRule {
        effective_library_ids: Vec<i64>,
        allowed_lowercase_types: Vec<String>,
        query: Box<ItemQuery>,
    },
    Materialized(MatchedCatalogScope),
}

/// Resolve a virtual library `ParentId` without materializing thousands of IDs
/// when the rule is a pure, unbounded filter (`max_items.is_none()`, no pins,
/// no taste profile, no deterministic random seed). Bounded pools, pinned
/// rules, and external charts stay on the materialized path.
pub async fn resolve_virtual_library_scope(
    pool: &emby_db::PgPool,
    parent_id: Option<i64>,
    access: &UserAccessContext,
    viewer_user_id: Uuid,
    requested_include_types: Option<Vec<String>>,
    enable_pinyin_sort: bool,
) -> emby_db::DbResult<ResolvedVirtualScope> {
    let Some(pid) = parent_id else {
        return Ok(ResolvedVirtualScope::Physical);
    };
    let Some(library) = emby_db::repo::libraries::get_by_id(pool, pid).await? else {
        return Ok(ResolvedVirtualScope::Physical);
    };
    let Some(config) = library.virtual_library_config()? else {
        return Ok(ResolvedVirtualScope::Physical);
    };
    virtual_scope_for_library(
        pool,
        &library,
        &config,
        access,
        viewer_user_id,
        requested_include_types,
        enable_pinyin_sort,
    )
    .await
}

fn membership_query(viewer_user_id: Uuid, enable_pinyin_sort: bool) -> ItemQuery {
    ItemQuery {
        user_id: Some(viewer_user_id),
        enable_pinyin_sort,
        collapse_media_versions: true,
        skip_total_count: true,
        ..Default::default()
    }
}

pub async fn virtual_scope_for_library(
    pool: &emby_db::PgPool,
    library: &LibraryRow,
    config: &VirtualLibraryConfig,
    access: &UserAccessContext,
    viewer_user_id: Uuid,
    requested_include_types: Option<Vec<String>>,
    enable_pinyin_sort: bool,
) -> emby_db::DbResult<ResolvedVirtualScope> {
    if !access.visible_library_ids.contains(&library.id) {
        return Ok(ResolvedVirtualScope::Empty);
    }
    let allowed_types = virtual_library_allowed_lowercase_types(&library.r#type);
    let merged_types =
        intersect_lowercase_types(requested_include_types, Some(allowed_types)).unwrap_or_default();
    if merged_types.is_empty() {
        return Ok(ResolvedVirtualScope::Empty);
    }

    if config.mode == VirtualLibraryMode::ExternalList {
        let (effective_library_ids, pairs) = crate::charts::matched_local_targets_for_library(
            pool,
            library.id,
            config.external_list_id,
            access,
            Some(&merged_types),
        )
        .await?;
        return Ok(
            match ResolvedScope::from_targets(effective_library_ids, merged_types, pairs) {
                ResolvedScope::Matched(scope) => ResolvedVirtualScope::Materialized(scope),
                ResolvedScope::Empty | ResolvedScope::Physical => ResolvedVirtualScope::Empty,
            },
        );
    }

    let mut query = membership_query(viewer_user_id, enable_pinyin_sort);
    let canonical_types: Vec<String> = merged_types
        .iter()
        .map(|t| emby_db::repo::items::canonical_item_type(t))
        .collect();
    if canonical_types.len() == 1 {
        query.item_type = canonical_types.into_iter().next();
    } else {
        query.item_types = Some(canonical_types);
    }
    access.apply_to_item_query(&mut query);
    // Only load taste profile when `max_items` bounds which items enter the pool.
    if config.mode == VirtualLibraryMode::TasteRecommend && config.max_items.is_none() {
        query.limit = Some(0);
    }
    apply_virtual_library_to_item_query(
        pool,
        library,
        config,
        access,
        Some(viewer_user_id),
        &mut query,
        false,
    )
    .await?;
    query.limit = None;
    let effective_library_ids = query.library_ids.clone().unwrap_or_default();
    if query.force_empty || effective_library_ids.is_empty() {
        return Ok(ResolvedVirtualScope::Empty);
    }
    if query
        .virtual_rule
        .as_ref()
        .is_some_and(emby_db::repo::items::VirtualLibraryQuery::is_unbounded_pure_rule)
    {
        return Ok(ResolvedVirtualScope::UnboundedRule {
            effective_library_ids,
            allowed_lowercase_types: merged_types,
            query: Box::new(query),
        });
    }
    let pairs = emby_db::repo::items::query_matching_targets(pool, &query).await?;
    Ok(
        match ResolvedScope::from_targets(effective_library_ids, merged_types, pairs) {
            ResolvedScope::Matched(scope) => ResolvedVirtualScope::Materialized(scope),
            ResolvedScope::Empty | ResolvedScope::Physical => ResolvedVirtualScope::Empty,
        },
    )
}

/// Resolve exact version IDs for consumers requiring materialized membership.
pub async fn resolve_virtual_library_matched_scope(
    pool: &emby_db::PgPool,
    parent_id: Option<i64>,
    access: &UserAccessContext,
    viewer_user_id: Uuid,
    requested_include_types: Option<Vec<String>>,
    enable_pinyin_sort: bool,
) -> emby_db::DbResult<ResolvedScope> {
    let Some(pid) = parent_id else {
        return Ok(ResolvedScope::Physical);
    };
    let Some(library) = emby_db::repo::libraries::get_by_id(pool, pid).await? else {
        return Ok(ResolvedScope::Physical);
    };
    let Some(config) = library.virtual_library_config()? else {
        return Ok(ResolvedScope::Physical);
    };
    matched_scope_for_library(
        pool,
        &library,
        &config,
        access,
        viewer_user_id,
        requested_include_types,
        enable_pinyin_sort,
    )
    .await
}

pub async fn matched_scope_for_library(
    pool: &emby_db::PgPool,
    library: &LibraryRow,
    config: &VirtualLibraryConfig,
    access: &UserAccessContext,
    viewer_user_id: Uuid,
    requested_include_types: Option<Vec<String>>,
    enable_pinyin_sort: bool,
) -> emby_db::DbResult<ResolvedScope> {
    match virtual_scope_for_library(
        pool,
        library,
        config,
        access,
        viewer_user_id,
        requested_include_types,
        enable_pinyin_sort,
    )
    .await?
    {
        ResolvedVirtualScope::Physical => Ok(ResolvedScope::Physical),
        ResolvedVirtualScope::Empty => Ok(ResolvedScope::Empty),
        ResolvedVirtualScope::Materialized(scope) => Ok(ResolvedScope::Matched(scope)),
        ResolvedVirtualScope::UnboundedRule {
            effective_library_ids,
            allowed_lowercase_types,
            query,
        } => {
            let pairs = emby_db::repo::items::query_matching_targets(pool, &query).await?;
            Ok(ResolvedScope::from_targets(
                effective_library_ids,
                allowed_lowercase_types,
                pairs,
            ))
        }
    }
}

fn intersect_lowercase_types(
    requested: Option<Vec<String>>,
    allowed: Option<Vec<String>>,
) -> Option<Vec<String>> {
    match (requested, allowed) {
        (None, allowed) => allowed,
        (requested, None) => requested,
        (Some(requested), Some(allowed)) => Some(
            requested
                .into_iter()
                .filter(|item_type| {
                    allowed
                        .iter()
                        .any(|candidate| candidate.eq_ignore_ascii_case(item_type))
                })
                .collect(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn membership_keeps_the_callers_sort_setting() {
        for enabled in [true, false] {
            let query = membership_query(Uuid::nil(), enabled);
            assert_eq!(query.enable_pinyin_sort, enabled);
        }
    }

    #[test]
    fn empty_scope_never_falls_through_to_physical_browsing() {
        for (libs, types, targets) in [
            (vec![], vec!["movie".into()], vec![(1, 2)]),
            (vec![10], vec![], vec![(1, 2)]),
            (vec![10], vec!["movie".into()], vec![]),
        ] {
            assert!(matches!(
                ResolvedScope::from_targets(libs, types, targets),
                ResolvedScope::Empty
            ));
        }
        let ResolvedScope::Matched(scope) =
            ResolvedScope::from_targets(vec![10], vec!["movie".into()], vec![(11, 41), (12, 42)])
        else {
            panic!("valid scope discarded")
        };
        assert_eq!(scope.matched_entity_ids, [11, 12]);
        assert_eq!(scope.matched_version_ids, [41, 42]);
    }

    #[test]
    fn intersect_lowercase_types_handles_all_cases() {
        assert_eq!(
            intersect_lowercase_types(None, Some(vec!["movie".into()])),
            Some(vec!["movie".into()])
        );
        assert_eq!(
            intersect_lowercase_types(
                Some(vec!["movie".into(), "episode".into()]),
                Some(vec!["movie".into(), "series".into()]),
            ),
            Some(vec!["movie".into()])
        );
        assert_eq!(
            intersect_lowercase_types(Some(vec!["series".into()]), Some(vec!["movie".into()])),
            Some(vec![])
        );
    }
}
