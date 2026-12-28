//! Resume, Next Up and latest selections.
use crate::access::UserAccessContext;
use std::collections::HashMap;
use uuid::Uuid;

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
        false,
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
    lite_projection: bool,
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
        lite_projection,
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
        false,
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
    lite_projection: bool,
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
        lite_projection,
    )
    .await
}

pub struct ResumePage<'a> {
    pub library_ids: &'a [i64],
    pub parent_id: Option<i64>,
    pub include_types: Option<&'a [String]>,
    pub start: i64,
    pub limit: i64,
    pub enable_total_record_count: Option<bool>,
    pub lite_projection: bool,
}

pub async fn resume_item_page(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    access: &UserAccessContext,
    page: ResumePage<'_>,
) -> emby_db::DbResult<(Vec<emby_db::models::MediaItemRow>, i32)> {
    let rows = emby_db::repo::playstate::get_resume_item_page_projected(
        pool,
        user_id,
        page.library_ids,
        page.parent_id,
        page.include_types,
        access.parental_rating_limit,
        access.policy_tags(),
        access.policy_inclusive(),
        page.start,
        page.limit,
        page.lite_projection,
    )
    .await?;
    let total = if page.enable_total_record_count == Some(false) {
        0
    } else if let Some(derived) =
        emby_db::repo::items::derived_total_from_page(page.start, Some(page.limit), rows.len())
    {
        derived as i32
    } else {
        emby_db::repo::playstate::count_resume_items(
            pool,
            user_id,
            page.library_ids,
            page.parent_id,
            page.include_types,
            access.parental_rating_limit,
            access.policy_tags(),
            access.policy_inclusive(),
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
    let has_movie = requested_types
        .iter()
        .any(|item_type| item_type.eq_ignore_ascii_case("Movie"));
    let has_episode = requested_types
        .iter()
        .any(|item_type| item_type.eq_ignore_ascii_case("Episode"));

    if item_parent_scope {
        if group_items {
            return vec!["Series".into()];
        }
        if has_movie && !has_episode {
            return Vec::new();
        }
        return vec!["Episode".into()];
    }

    if group_items {
        return match library_type {
            Some("tvshows") => vec!["Series".into()],
            Some("movies") => vec!["Movie".into()],
            _ => {
                let mut types = Vec::new();
                if has_movie {
                    types.push("Movie".into());
                }
                if has_episode {
                    types.push("Series".into());
                }
                if types.is_empty() {
                    vec!["Movie".into(), "Series".into()]
                } else {
                    types
                }
            }
        };
    }

    let mut raw_types = match library_type {
        Some("tvshows") => vec!["Episode".into()],
        Some("movies") => vec!["Movie".into()],
        _ => vec!["Movie".into(), "Episode".into()],
    };
    if has_movie || has_episode {
        raw_types.retain(|item_type| {
            (item_type == "Movie" && has_movie) || (item_type == "Episode" && has_episode)
        });
    }
    raw_types
}

pub fn requested_resource_positions(requested_ids: &[i64]) -> HashMap<i64, usize> {
    let mut positions = HashMap::with_capacity(requested_ids.len());
    for (position, id) in requested_ids.iter().enumerate() {
        positions.entry(*id).or_insert(position);
    }
    positions
}

pub fn sort_media_rows_by_requested_ids(
    rows: &mut [emby_db::models::MediaItemRow],
    requested_ids: &[i64],
) {
    if requested_ids.is_empty() {
        return;
    }
    let positions = requested_resource_positions(requested_ids);
    rows.sort_by_key(|row| positions.get(&row.id).copied().unwrap_or(usize::MAX));
}
