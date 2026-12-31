use emby_core::virtual_library::{
    VirtualHdrFilter, VirtualLibraryConfig, VirtualLibraryMode, VirtualResolutionFilter,
    VirtualWatchedFilter,
};
use emby_db::DbResult;
use emby_db::repo::items::{ItemQuery, VirtualLibraryQuery};
use uuid::Uuid;

use super::scope::physical_library_ids;
use crate::access::UserAccessContext;

pub const TICKS_PER_MINUTE: i64 = 600_000_000;
const UHD_4K_MIN_WIDTH: i32 = 3800;
const HD_MIN_WIDTH: i32 = 1280;

pub fn virtual_library_allowed_types(collection_type: &str) -> Vec<String> {
    match collection_type.trim().to_ascii_lowercase().as_str() {
        "movies" => vec!["Movie".into()],
        "tvshows" => vec!["Series".into()],
        _ => vec!["Movie".into(), "Series".into()],
    }
}

fn apply_allowed_types_to_query(query: &mut ItemQuery, collection_type: &str) -> bool {
    let allowed_types = virtual_library_allowed_types(collection_type);
    let existing: Vec<String> = if let Some(types) = query.item_types.take() {
        types
    } else if let Some(single) = query.item_type.take() {
        vec![single]
    } else {
        Vec::new()
    };
    let final_types: Vec<String> = if existing.is_empty() {
        allowed_types
    } else {
        existing
            .into_iter()
            .filter(|requested| {
                allowed_types
                    .iter()
                    .any(|allowed| allowed.eq_ignore_ascii_case(requested))
            })
            .collect()
    };
    if final_types.is_empty() {
        query.force_empty = true;
        return false;
    }
    if final_types.len() == 1 {
        query.item_type = final_types.into_iter().next();
        query.item_types = None;
    } else {
        query.item_type = None;
        query.item_types = Some(final_types);
    }
    true
}

#[allow(clippy::too_many_arguments)]
pub async fn apply_virtual_library_config_to_item_query(
    pool: &emby_db::PgPool,
    library_id: i64,
    collection_type: &str,
    config: &VirtualLibraryConfig,
    access: &UserAccessContext,
    viewer_user_id: Option<Uuid>,
    query: &mut ItemQuery,
    has_explicit_client_sort: bool,
    check_virtual_library_acl: bool,
) -> DbResult<()> {
    if check_virtual_library_acl && !access.visible_library_ids.contains(&library_id) {
        query.force_empty = true;
        query.library_id = None;
        query.library_ids = Some(Vec::new());
        return Ok(());
    }

    let ids = physical_library_ids(
        pool,
        (!config.source_library_ids.is_empty()).then_some(config.source_library_ids.as_slice()),
        Some(access),
        Some(collection_type),
    )
    .await?;
    apply_rules(
        pool,
        library_id,
        collection_type,
        config,
        ids,
        viewer_user_id,
        query,
        has_explicit_client_sort,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn apply_rules(
    pool: &emby_db::PgPool,
    library_id: i64,
    collection_type: &str,
    config: &VirtualLibraryConfig,
    effective_source_ids: Vec<i64>,
    viewer_user_id: Option<Uuid>,
    query: &mut ItemQuery,
    has_explicit_client_sort: bool,
) -> DbResult<()> {
    query.library_id = None;
    query.library_ids = Some(effective_source_ids.clone());
    query.collapse_media_versions = true;

    let allowed_types = virtual_library_allowed_types(collection_type);
    if effective_source_ids.is_empty() || !apply_allowed_types_to_query(query, collection_type) {
        query.force_empty = true;
        return Ok(());
    }

    let effective_user_id = viewer_user_id.or(query.user_id);
    // Count-only queries (`limit == Some(0)`) can skip taste-profile scoring
    // only when pool membership does not depend on ranking — either the pool
    // is unbounded or there are no client-stage filters narrowing the cap.
    let skip_taste_load = should_skip_taste_profile_load(query, config, &allowed_types);
    let taste_profile = if !skip_taste_load && config.mode == VirtualLibraryMode::TasteRecommend {
        if let Some(uid) = effective_user_id {
            query.user_id = Some(uid);
            Some(
                emby_db::repo::items::load_user_taste_profile(
                    pool,
                    uid,
                    config.taste_seed_days,
                    &effective_source_ids,
                )
                .await?,
            )
        } else {
            None
        }
    } else {
        None
    };

    let options = RuleOptions {
        library_id,
        viewer: effective_user_id,
        enable_pinyin_sort: query.enable_pinyin_sort,
        cap: config.max_items,
        now: chrono::Utc::now(),
        has_explicit_client_sort,
    };
    prepare_rule_query(query, config, allowed_types, options, taste_profile);
    Ok(())
}

/// Inputs shared by browse, materialization, and transactional cover checks.
pub struct RuleOptions {
    pub library_id: i64,
    pub viewer: Option<Uuid>,
    pub enable_pinyin_sort: bool,
    pub cap: Option<i64>,
    pub now: chrono::DateTime<chrono::Utc>,
    pub has_explicit_client_sort: bool,
}

pub fn prepare_rule_query(
    query: &mut ItemQuery,
    config: &VirtualLibraryConfig,
    allowed_types: Vec<String>,
    options: RuleOptions,
    taste_profile: Option<emby_db::repo::items::UserTasteProfile>,
) {
    let (rule_is_played, rule_is_favorite) = match config.watched_filter {
        VirtualWatchedFilter::Any => (None, None),
        VirtualWatchedFilter::Unplayed => (Some(false), None),
        VirtualWatchedFilter::Played => (Some(true), None),
        VirtualWatchedFilter::Favorite => (None, Some(true)),
    };
    if config.watched_filter != VirtualWatchedFilter::Any || taste_profile.is_some() {
        query.user_id = options.viewer;
    }
    query.collapse_media_versions = true;
    query.enable_pinyin_sort = options.enable_pinyin_sort;
    if query.item_types.is_none() && query.item_type.is_none() {
        if allowed_types.len() == 1 {
            query.item_type = allowed_types.first().cloned();
        } else {
            query.item_types = Some(allowed_types.clone());
        }
    }
    if !options.has_explicit_client_sort {
        query.sort_by = Some(config.default_sort_by.clone());
        query.sort_order = Some(config.default_sort_order.clone());
    }
    let seed = config
        .random_seed_bucket(options.library_id, options.now)
        .or_else(|| {
            (options.cap.is_some() && config.default_sort_by.eq_ignore_ascii_case("Random"))
                .then(|| format!("vlib:{}:stable", options.library_id))
        });
    query.virtual_rule = Some(VirtualLibraryQuery {
        rule_is_played,
        rule_is_favorite,
        deterministic_random_seed: seed,
        max_pool_items: options.cap,
        taste_profile,
        has_explicit_client_sort: options.has_explicit_client_sort,
        pool_item_types: Some(allowed_types),
        ..build_virtual_library_rules(config, options.now)
    });
}

pub fn build_virtual_library_rules(
    config: &VirtualLibraryConfig,
    now: chrono::DateTime<chrono::Utc>,
) -> VirtualLibraryQuery {
    VirtualLibraryQuery {
        rule_min_community_rating: config.min_community_rating,
        rule_max_community_rating: config.max_community_rating,
        min_production_year: config.min_year,
        max_production_year: config.max_year,
        min_runtime_ticks: config
            .min_runtime_minutes
            .map(|m| i64::from(m).saturating_mul(TICKS_PER_MINUTE)),
        max_runtime_ticks: config
            .max_runtime_minutes
            .map(|m| i64::from(m).saturating_mul(TICKS_PER_MINUTE)),
        required_genres_any: (!config.genres.is_empty()).then(|| config.genres.clone()),
        exclude_genres: (!config.exclude_genres.is_empty()).then(|| config.exclude_genres.clone()),
        required_studios_any: (!config.studios.is_empty()).then(|| config.studios.clone()),
        people: config.people.clone(),
        external_ids: config.external_ids.clone(),
        required_tags_all: (!config.tags.is_empty()).then(|| config.tags.clone()),
        exclude_tags: (!config.exclude_tags.is_empty()).then(|| config.exclude_tags.clone()),
        production_locations: (!config.production_locations.is_empty())
            .then(|| config.production_locations.clone()),
        added_after: config
            .added_within_days
            .map(|days| now - chrono::Duration::days(i64::from(days))),
        min_video_width: match config.resolution {
            VirtualResolutionFilter::Uhd4k => Some(UHD_4K_MIN_WIDTH),
            VirtualResolutionFilter::Hd => Some(HD_MIN_WIDTH),
            VirtualResolutionFilter::Any => None,
        },
        hdr_mode: match config.hdr_mode {
            VirtualHdrFilter::Any => None,
            VirtualHdrFilter::Hdr => Some("hdr".into()),
            VirtualHdrFilter::DolbyVision => Some("dolby_vision".into()),
            VirtualHdrFilter::Hdr10 => Some("hdr10".into()),
        },
        rule_is_played: None,
        rule_is_favorite: None,
        pinned_item_ids: config.pinned_item_ids.clone(),
        deterministic_random_seed: None,
        max_pool_items: config.max_items,
        taste_profile: None,
        has_explicit_client_sort: true,
        pool_item_types: None,
        pool_sort_by: Some(config.default_sort_by.clone()),
        pool_sort_order: Some(config.default_sort_order.clone()),
    }
}

fn should_skip_taste_profile_load(
    query: &ItemQuery,
    config: &VirtualLibraryConfig,
    allowed_types: &[String],
) -> bool {
    query.limit == Some(0)
        && (config.max_items.is_none()
            || !query.has_bounded_pool_client_filters(Some(allowed_types)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn taste_load_on_zero_limit_only_skips_when_pool_cardinality_is_rank_independent() {
        let allowed = virtual_library_allowed_types("mixed");
        let unbounded = VirtualLibraryConfig {
            mode: VirtualLibraryMode::TasteRecommend,
            max_items: None,
            ..Default::default()
        };
        let bounded = VirtualLibraryConfig {
            mode: VirtualLibraryMode::TasteRecommend,
            max_items: Some(10),
            ..Default::default()
        };

        let mut unfiltered = ItemQuery {
            item_types: Some(allowed.clone()),
            limit: Some(0),
            ..Default::default()
        };
        assert!(should_skip_taste_profile_load(
            &unfiltered,
            &unbounded,
            &allowed
        ));
        assert!(should_skip_taste_profile_load(
            &unfiltered,
            &bounded,
            &allowed
        ));

        // Whitespace-only search does not count as a client filter.
        unfiltered.name_contains = Some("   ".into());
        assert!(should_skip_taste_profile_load(
            &unfiltered,
            &bounded,
            &allowed
        ));

        // Any real client filter on a bounded pool MUST load taste profile on Limit=0.
        let mut searched = unfiltered.clone();
        searched.name_contains = Some("dune".into());
        assert!(should_skip_taste_profile_load(
            &searched, &unbounded, &allowed
        ));
        assert!(!should_skip_taste_profile_load(
            &searched, &bounded, &allowed
        ));

        // Narrowing a mixed bounded pool to Movie-only is also a client filter.
        let narrowed_type = ItemQuery {
            item_type: Some("Movie".into()),
            limit: Some(0),
            ..Default::default()
        };
        assert!(!should_skip_taste_profile_load(
            &narrowed_type,
            &bounded,
            &allowed
        ));

        // Non-zero limit always loads taste profile.
        let paged = ItemQuery {
            item_types: Some(allowed.clone()),
            limit: Some(20),
            ..Default::default()
        };
        assert!(!should_skip_taste_profile_load(&paged, &bounded, &allowed));
    }

    #[test]
    fn capped_random_pool_is_stable_and_specific_to_the_library() {
        let seed = |library_id, cap, now| {
            let config = VirtualLibraryConfig {
                default_sort_by: "Random".into(),
                ..Default::default()
            };
            let mut query = ItemQuery::default();
            prepare_rule_query(
                &mut query,
                &config,
                virtual_library_allowed_types("movies"),
                RuleOptions {
                    library_id,
                    viewer: None,
                    enable_pinyin_sort: true,
                    cap,
                    now,
                    has_explicit_client_sort: false,
                },
                None,
            );
            assert!(query.enable_pinyin_sort);
            query.virtual_rule.and_then(|r| r.deterministic_random_seed)
        };
        let now = chrono::Utc::now();
        assert_eq!(seed(10, None, now), None);
        assert_ne!(seed(10, Some(5), now), seed(11, Some(5), now));
        assert_eq!(
            seed(10, Some(5), now),
            seed(10, Some(5), now + chrono::Duration::days(8))
        );
    }

    #[test]
    fn build_virtual_library_rules_preserves_configured_pool_sort() {
        let cfg = VirtualLibraryConfig {
            default_sort_by: "DateCreated".into(),
            default_sort_order: "Ascending".into(),
            max_items: Some(25),
            ..Default::default()
        };
        let vr = build_virtual_library_rules(&cfg, chrono::Utc::now());
        assert_eq!(vr.pool_sort_by.as_deref(), Some("DateCreated"));
        assert_eq!(vr.pool_sort_order.as_deref(), Some("Ascending"));
        assert_eq!(vr.max_pool_items, Some(25));
    }
}
