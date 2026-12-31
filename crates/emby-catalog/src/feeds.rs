//! Resume, Next Up and latest selections.
use crate::access::UserAccessContext;
use uuid::Uuid;

pub async fn next_up_rule_episode_rows(
    pool: &emby_db::PgPool,
    rule: &emby_db::repo::items::ItemQuery,
    user: Uuid,
    start: i64,
    limit: i64,
    total: bool,
    fields: emby_db::repo::items::MediaItemFields,
) -> emby_db::DbResult<(Vec<emby_db::models::MediaItemRow>, i32)> {
    emby_db::repo::items::VirtualLibraryQuery::next_up_for_rule(
        pool, rule, user, start, limit, total, fields,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn next_up_episode_rows(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    visible_library_ids: &[i64],
    tag_policy: Option<&crate::access::TagVisibilityPolicy>,
    series_id: i64,
    rating_limit: Option<i32>,
    start_index: i64,
    limit: i64,
    include_total_count: bool,
) -> emby_db::DbResult<(Vec<emby_db::models::MediaItemRow>, i32)> {
    next_up_episode_rows_projected(
        pool,
        user_id,
        visible_library_ids,
        tag_policy,
        series_id,
        rating_limit,
        start_index,
        limit,
        include_total_count,
        Default::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn next_up_episode_rows_with_policy(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    visible_library_ids: &[i64],
    series_id: i64,
    policy: emby_db::repo::VisibilityPolicy<'_>,
    start_index: i64,
    limit: i64,
    include_total_count: bool,
    fields: emby_db::repo::items::MediaItemFields,
) -> emby_db::DbResult<(Vec<emby_db::models::MediaItemRow>, i32)> {
    emby_db::repo::items::get_next_up_for_series_with_policy(
        pool,
        user_id,
        series_id,
        visible_library_ids,
        policy,
        start_index,
        limit,
        include_total_count,
        fields,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn next_up_episode_rows_projected(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    visible_library_ids: &[i64],
    tag_policy: Option<&crate::access::TagVisibilityPolicy>,
    series_id: i64,
    rating_limit: Option<i32>,
    start_index: i64,
    limit: i64,
    include_total_count: bool,
    fields: emby_db::repo::items::MediaItemFields,
) -> emby_db::DbResult<(Vec<emby_db::models::MediaItemRow>, i32)> {
    // Emby only populates this feed for an explicitly selected series. It starts
    // after the most recently played regular episode; timestamps rounded to the
    // same second fall back to the earlier episode in series order.
    emby_db::repo::items::get_next_up_for_series_projected(
        pool,
        user_id,
        series_id,
        visible_library_ids,
        tag_policy.map(|policy| policy.tags.as_slice()),
        tag_policy.is_some_and(|policy| policy.inclusive),
        rating_limit,
        start_index,
        limit,
        include_total_count,
        fields,
    )
    .await
}

/// Builds Emby's global Next Up fallback. A nonempty `SeriesId` that does not
/// resolve to a Series switches the server into this mode, where each watched
/// show contributes only the episode following its most recently played one.
pub async fn next_up_global_episode_rows(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    visible_library_ids: &[i64],
    tag_policy: Option<&crate::access::TagVisibilityPolicy>,
    rating_limit: Option<i32>,
    start_index: i64,
    limit: i64,
) -> emby_db::DbResult<(Vec<emby_db::models::MediaItemRow>, i32)> {
    next_up_global_scoped_episode_rows(
        pool,
        user_id,
        visible_library_ids,
        None,
        tag_policy,
        rating_limit,
        start_index,
        limit,
        true,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn next_up_global_scoped_episode_rows(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    visible_library_ids: &[i64],
    allowed_series_ids: Option<&[i64]>,
    tag_policy: Option<&crate::access::TagVisibilityPolicy>,
    rating_limit: Option<i32>,
    start_index: i64,
    limit: i64,
    include_total_count: bool,
) -> emby_db::DbResult<(Vec<emby_db::models::MediaItemRow>, i32)> {
    next_up_global_scoped_episode_rows_projected(
        pool,
        user_id,
        visible_library_ids,
        allowed_series_ids,
        tag_policy,
        rating_limit,
        start_index,
        limit,
        include_total_count,
        Default::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn next_up_global_scoped_episode_rows_with_policy(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    visible_library_ids: &[i64],
    allowed_series_ids: Option<&[i64]>,
    policy: emby_db::repo::VisibilityPolicy<'_>,
    start_index: i64,
    limit: i64,
    include_total_count: bool,
    fields: emby_db::repo::items::MediaItemFields,
) -> emby_db::DbResult<(Vec<emby_db::models::MediaItemRow>, i32)> {
    emby_db::repo::items::get_next_up_global_with_policy(
        pool,
        user_id,
        visible_library_ids,
        allowed_series_ids,
        policy,
        start_index,
        limit,
        include_total_count,
        fields,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn next_up_global_scoped_episode_rows_projected(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    visible_library_ids: &[i64],
    allowed_series_ids: Option<&[i64]>,
    tag_policy: Option<&crate::access::TagVisibilityPolicy>,
    rating_limit: Option<i32>,
    start_index: i64,
    limit: i64,
    include_total_count: bool,
    fields: emby_db::repo::items::MediaItemFields,
) -> emby_db::DbResult<(Vec<emby_db::models::MediaItemRow>, i32)> {
    emby_db::repo::items::get_next_up_global_scoped_projected(
        pool,
        user_id,
        visible_library_ids,
        allowed_series_ids,
        tag_policy.map(|policy| policy.tags.as_slice()),
        tag_policy.is_some_and(|policy| policy.inclusive),
        rating_limit,
        start_index,
        limit,
        include_total_count,
        fields,
    )
    .await
}

pub const RESUME_MAX_LIMIT: i64 = 1_000;

pub fn resume_limit(limit: i64) -> i64 {
    limit.clamp(0, RESUME_MAX_LIMIT)
}

pub struct ResumePage<'a> {
    pub library_ids: &'a [i64],
    pub parent_id: Option<i64>,
    pub scoped_entity_ids: Option<&'a [i64]>,
    pub include_types: Option<&'a [String]>,
    pub start: i64,
    pub limit: i64,
    pub enable_total_record_count: Option<bool>,
    pub fields: emby_db::repo::items::MediaItemFields,
}

pub async fn resume_item_page(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    access: &UserAccessContext,
    page: ResumePage<'_>,
) -> emby_db::DbResult<(Vec<emby_db::models::MediaItemRow>, i32)> {
    let policy = access.visibility_policy();
    let limit = resume_limit(page.limit);
    let rows = emby_db::repo::playstate::get_resume_item_page_with_policy(
        pool,
        user_id,
        page.library_ids,
        page.parent_id,
        page.scoped_entity_ids,
        page.include_types,
        policy,
        page.start,
        limit,
        page.fields,
    )
    .await?;
    let total = if page.enable_total_record_count == Some(false) {
        0
    } else if let Some(derived) =
        emby_db::repo::items::derived_total_from_page(page.start, Some(limit), rows.len())
    {
        derived as i32
    } else {
        emby_db::repo::playstate::count_resume_items_with_policy(
            pool,
            user_id,
            page.library_ids,
            page.parent_id,
            page.scoped_entity_ids,
            page.include_types,
            policy,
        )
        .await? as i32
    };
    Ok((rows, total))
}

pub fn latest_item_types(
    library_type: Option<&str>,
    item_parent_scope: bool,
    requested_types: &[String],
    group_items: bool,
) -> Vec<String> {
    let has_requested = requested_types.iter().any(|t| !t.trim().is_empty());
    let has_movie = requested_types
        .iter()
        .any(|item_type| item_type.trim().eq_ignore_ascii_case("Movie"));
    let has_episode = requested_types
        .iter()
        .any(|item_type| item_type.trim().eq_ignore_ascii_case("Episode"));
    let has_series = requested_types
        .iter()
        .any(|item_type| item_type.trim().eq_ignore_ascii_case("Series"));

    if item_parent_scope {
        if group_items {
            return if !has_requested || has_episode || has_series {
                vec!["Series".into()]
            } else {
                Vec::new()
            };
        }
        return if !has_requested || has_episode {
            vec!["Episode".into()]
        } else {
            Vec::new()
        };
    }

    if group_items {
        return match library_type {
            Some("tvshows") => {
                // Reference compatibility: grouped TV-library Latest treats
                // Movie/Episode/Series requests as Series, while unsupported
                // item types (e.g. Audio, BoxSet) never fall back to Series.
                if !has_requested || has_series || has_episode || has_movie {
                    vec!["Series".into()]
                } else {
                    Vec::new()
                }
            }
            Some("movies") => {
                if !has_requested || has_movie {
                    vec!["Movie".into()]
                } else {
                    Vec::new()
                }
            }
            _ => {
                if !has_requested {
                    return vec!["Movie".into(), "Series".into()];
                }
                let mut types = Vec::new();
                if has_movie {
                    types.push("Movie".into());
                }
                if has_episode || has_series {
                    types.push("Series".into());
                }
                types
            }
        };
    }

    let mut raw_types = match library_type {
        Some("tvshows") => vec!["Episode".into()],
        Some("movies") => vec!["Movie".into()],
        _ => vec!["Movie".into(), "Episode".into()],
    };
    if has_requested {
        raw_types.retain(|item_type| {
            (item_type == "Movie" && has_movie) || (item_type == "Episode" && has_episode)
        });
    }
    raw_types
}

#[cfg(test)]
mod resume_tests {
    #[test]
    fn home_and_ordinary_resume_limits_are_bounded() {
        assert_eq!(super::resume_limit(-1), 0);
        assert_eq!(super::resume_limit(16), 16);
        assert_eq!(super::resume_limit(i64::MAX), 1_000);
    }
}
