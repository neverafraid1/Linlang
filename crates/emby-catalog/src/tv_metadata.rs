//! TV metadata and playback counts for catalog lists and details.
use crate::{
    item_dto::normalize_people_for_item,
    projection::{ItemProjection, projection_keys},
    resource_ids::parse_media_id,
};
use emby_db::{DbResult, PgPool, repo::VisibilityPolicy};
use emby_dto::base_item::{BaseItemDto, BaseItemPerson};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub async fn attach_tv_folder_metadata(
    pool: &PgPool,
    items: &mut [BaseItemDto],
    policy: VisibilityPolicy<'_>,
) -> DbResult<()> {
    attach_tv_folder_metadata_for_projection(
        pool,
        items,
        ItemProjection::Detail,
        None,
        None,
        None,
        policy,
    )
    .await
}

pub async fn attach_tv_folder_metadata_for_projection(
    pool: &PgPool,
    items: &mut [BaseItemDto],
    projection: ItemProjection,
    fields: Option<&str>,
    enable_images: Option<bool>,
    preloaded_series: Option<&emby_db::models::MediaItemRow>,
    policy: VisibilityPolicy<'_>,
) -> DbResult<()> {
    let mut has_series = false;
    let mut has_season = false;
    let mut has_episode = false;
    for item in items.iter() {
        match item.item_type.as_deref() {
            Some("Series") => has_series = true,
            Some("Season") => has_season = true,
            Some("Episode") => has_episode = true,
            _ => {}
        }
    }
    if !has_series && !has_season && !has_episode {
        return Ok(());
    }

    let allow_images = matches!(projection, ItemProjection::Detail) || enable_images != Some(false);
    let mut need_path = false;
    let mut need_people = false;
    let mut need_backdrops = false;
    let mut need_parent_artwork = false;
    for item_type in [
        has_series.then_some("Series"),
        has_season.then_some("Season"),
        has_episode.then_some("Episode"),
    ]
    .into_iter()
    .flatten()
    {
        let allowed = projection_keys(projection, fields, item_type, true);
        if matches!(item_type, "Series" | "Season") && allowed.contains("Path") {
            need_path = true;
        }
        if item_type == "Series" && allowed.contains("People") {
            need_people = true;
        }
        if item_type == "Series" && allow_images && allowed.contains("BackdropImageTags") {
            need_backdrops = true;
        }
        if matches!(item_type, "Season" | "Episode")
            && ((allow_images
                && (allowed.contains("SeriesPrimaryImageTag")
                    || allowed.contains("ParentPrimaryImageTag")
                    || allowed.contains("ParentLogoImageTag")
                    || allowed.contains("ParentBackdropItemId")
                    || allowed.contains("ParentThumbImageTag")))
                || allowed.contains("SeriesName")
                || allowed.contains("SeasonName"))
        {
            need_parent_artwork = true;
        }
    }

    for item in items.iter_mut() {
        if item.item_type.as_deref() == Some("Season") {
            item.people.clear();
        }
    }
    if need_parent_artwork {
        attach_tv_parents(pool, items, preloaded_series, policy).await?;
    }
    if !need_path && !need_people && !need_backdrops {
        return Ok(());
    }

    fill_missing_folder_metadata(pool, items, need_path, need_people, need_backdrops, policy).await
}

async fn fill_missing_folder_metadata(
    pool: &PgPool,
    items: &mut [BaseItemDto],
    need_path: bool,
    need_people: bool,
    need_backdrops: bool,
    policy: VisibilityPolicy<'_>,
) -> DbResult<()> {
    let mut series_path_ids: Vec<i64> = Vec::new();
    let mut season_path_ids: Vec<i64> = Vec::new();
    let mut backdrop_series_ids: Vec<i64> = Vec::new();
    let mut people_series_ids: Vec<i64> = Vec::new();
    for item in items.iter() {
        let Some(item_type) = item.item_type.as_deref() else {
            continue;
        };
        if !matches!(item_type, "Series" | "Season") {
            continue;
        }
        let Some(item_id) = item.id.as_deref().and_then(parse_media_id) else {
            continue;
        };
        if need_path && item.path.as_deref().unwrap_or_default().is_empty() {
            if item_type == "Series" {
                series_path_ids.push(item_id);
            } else {
                season_path_ids.push(item_id);
            }
        }
        if item_type == "Series" {
            if need_backdrops && item.backdrop_image_tags.is_empty() {
                backdrop_series_ids.push(item_id);
            }
            if need_people && item.people.is_empty() {
                people_series_ids.push(item_id);
            }
        }
    }
    if series_path_ids.is_empty()
        && season_path_ids.is_empty()
        && backdrop_series_ids.is_empty()
        && people_series_ids.is_empty()
    {
        return Ok(());
    }

    series_path_ids.sort_unstable();
    series_path_ids.dedup();
    season_path_ids.sort_unstable();
    season_path_ids.dedup();
    backdrop_series_ids.sort_unstable();
    backdrop_series_ids.dedup();
    people_series_ids.sort_unstable();
    people_series_ids.dedup();

    let (child_paths, backdrop_tags_by_series, people_rows) = tokio::try_join!(
        emby_db::repo::items::get_tv_folder_child_paths(
            pool,
            &series_path_ids,
            &season_path_ids,
            policy
        ),
        emby_db::repo::items::get_series_backdrop_tags(pool, &backdrop_series_ids),
        emby_db::repo::items::get_series_child_people(pool, &people_series_ids, policy),
    )?;
    let mut people_by_series: HashMap<i64, Vec<Value>> = HashMap::new();
    for (item_id, people) in people_rows {
        people_by_series.entry(item_id).or_default().push(people);
    }

    for item in items {
        let Some(item_type) = item.item_type.as_deref() else {
            continue;
        };
        if !matches!(item_type, "Series" | "Season") {
            continue;
        }
        let Some(item_id) = item.id.as_deref().and_then(parse_media_id) else {
            continue;
        };

        if need_path
            && item.path.as_deref().unwrap_or_default().is_empty()
            && let Some(Some(path)) = child_paths.get(&item_id)
        {
            item.path = folder_path_from_episode_path(path, item_type);
        }

        if item_type == "Series"
            && need_backdrops
            && item.backdrop_image_tags.is_empty()
            && let Some(tags) = backdrop_tags_by_series.get(&item_id)
            && !tags.is_empty()
        {
            item.backdrop_image_tags = tags.clone();
        }

        if item_type == "Series" && need_people && item.people.is_empty() {
            item.people =
                folder_people_from_values(people_by_series.remove(&item_id).unwrap_or_default());
        }
    }
    Ok(())
}

// The caller has already authorized a preloaded show. An explicit SeasonId
// can select another show, so match each parent by its actual public ID.
async fn attach_tv_parents(
    pool: &PgPool,
    items: &mut [BaseItemDto],
    preloaded_series: Option<&emby_db::models::MediaItemRow>,
    policy: VisibilityPolicy<'_>,
) -> DbResult<()> {
    let restricted = policy.is_restricted();
    let preloaded = preloaded_series.filter(|row| row.r#type == "Series");
    let mut ids = HashSet::new();
    for item in items
        .iter()
        .filter(|item| matches!(item.item_type.as_deref(), Some("Season" | "Episode")))
    {
        if let Some(id) = item.series_id.as_deref().and_then(parse_media_id)
            && preloaded.is_none_or(|row| row.id != id)
        {
            ids.insert(id);
        }
        if restricted
            && item.item_type.as_deref() == Some("Episode")
            && item.season_name.is_some()
            && let Some(id) = item.season_id.as_deref().and_then(parse_media_id)
        {
            ids.insert(id);
        }
    }
    let rows = emby_db::repo::items::get_visible_by_ids_projected(
        pool,
        &ids.into_iter().collect::<Vec<_>>(),
        true,
        policy,
    )
    .await?;
    let mut series_by_id = HashMap::new();
    let mut season_names = HashMap::new();
    for row in rows.iter().chain(preloaded) {
        match row.r#type.as_str() {
            "Season" => {
                season_names.insert(row.id, &row.name);
            }
            "Series" => {
                let tags: HashMap<String, String> = serde_json::from_value(row.image_tags.clone())
                    .map_err(|err| {
                        emby_db::DbError::InternalError(format!("Invalid series image tags: {err}"))
                    })?;
                let backdrops: Vec<String> =
                    serde_json::from_value(row.backdrop_image_tags.clone()).map_err(|err| {
                        emby_db::DbError::InternalError(format!("Invalid series backdrops: {err}"))
                    })?;
                series_by_id.insert(row.id, (&row.name, tags, backdrops));
            }
            _ => {}
        }
    }
    for item in items
        .iter_mut()
        .filter(|item| matches!(item.item_type.as_deref(), Some("Season" | "Episode")))
    {
        if restricted {
            // Never trust a copied parent field before checking the source.
            clear_series_metadata(item);
        }
        // The catalog already supplies current titles. Only restricted viewers
        // require a separate check that the season itself is visible.
        if restricted && item.item_type.as_deref() == Some("Episode") && item.season_name.is_some()
        {
            item.season_name = item
                .season_id
                .as_deref()
                .and_then(parse_media_id)
                .and_then(|id| season_names.get(&id))
                .map(|name| (*name).clone());
        }
        let Some(series_id) = item.series_id.as_deref().and_then(parse_media_id) else {
            continue;
        };
        let Some((series_name, image_tags, backdrops)) = series_by_id.get(&series_id) else {
            continue;
        };
        let series_id_str = series_id.to_string();

        item.series_name = (!series_name.is_empty()).then(|| (*series_name).clone());
        if item.series_primary_image_tag.is_none()
            && let Some(primary_tag) = image_tags.get("Primary")
        {
            item.series_primary_image_tag = Some(primary_tag.clone());
            if item.parent_primary_image_tag.is_none() {
                item.parent_primary_image_item_id = Some(series_id_str.clone());
                item.parent_primary_image_tag = Some(primary_tag.clone());
            }
        }
        if item.parent_logo_image_tag.is_none()
            && let Some(logo_tag) = image_tags.get("Logo")
        {
            item.parent_logo_item_id = Some(series_id_str.clone());
            item.parent_logo_image_tag = Some(logo_tag.clone());
        }
        if !backdrops.is_empty() {
            if item.parent_backdrop_item_id.is_none() {
                item.parent_backdrop_item_id = Some(series_id_str.clone());
            }
            if item.parent_backdrop_image_tags.is_empty() {
                item.parent_backdrop_image_tags = backdrops.clone();
            }
        }
        if item.parent_thumb_image_tag.is_none()
            && let Some(thumb_tag) = image_tags.get("Thumb")
            && image_tags.get("Primary") != Some(thumb_tag)
        {
            item.parent_thumb_item_id = Some(series_id_str);
            item.parent_thumb_image_tag = Some(thumb_tag.clone());
        }
    }
    Ok(())
}

fn clear_series_metadata(item: &mut BaseItemDto) {
    item.series_name = None;
    item.series_primary_image_tag = None;
    item.parent_logo_item_id = None;
    item.parent_logo_image_tag = None;
    item.parent_backdrop_item_id = None;
    item.parent_backdrop_image_tags.clear();
    item.parent_thumb_item_id = None;
    item.parent_thumb_image_tag = None;
    if item.parent_primary_image_item_id != item.id {
        item.parent_primary_image_item_id = None;
        item.parent_primary_image_tag = None;
    }
}

pub(crate) fn folder_people_from_values(values: Vec<Value>) -> Vec<BaseItemPerson> {
    let mut seen = HashSet::new();
    let mut people = Vec::new();
    for value in values {
        let parsed: Vec<BaseItemPerson> = serde_json::from_value(value).unwrap_or_default();
        for person in normalize_people_for_item("Episode", parsed) {
            let key = format!(
                "{}|{}|{}|{}",
                person.id.as_deref().unwrap_or_default(),
                person.name.as_deref().unwrap_or_default(),
                person.person_type.as_deref().unwrap_or_default(),
                person.role.as_deref().unwrap_or_default()
            );
            if seen.insert(key) {
                people.push(person);
            }
        }
    }
    people
}

pub(crate) fn folder_path_from_episode_path(path: &str, item_type: &str) -> Option<String> {
    let parent = std::path::Path::new(path).parent()?;
    let folder = if item_type == "Series"
        && parent
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(looks_like_season_folder)
    {
        parent.parent().unwrap_or(parent)
    } else {
        parent
    };
    Some(folder.to_string_lossy().to_string())
}

pub(crate) fn looks_like_season_folder(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    lower == "season"
        || lower.starts_with("season ")
        || lower.starts_with("season.")
        || lower.starts_with("season-")
        || lower.starts_with("第")
        || (lower.starts_with('s')
            && lower[1..]
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_digit()))
}

fn partition_tv_folder_ids(candidates: &[(i64, &str)]) -> (Vec<i64>, Vec<i64>) {
    let mut series_ids: Vec<i64> = Vec::new();
    let mut season_ids: Vec<i64> = Vec::new();
    for (id, item_type) in candidates {
        if *item_type == "Series" {
            series_ids.push(*id);
        } else {
            season_ids.push(*id);
        }
    }
    series_ids.sort_unstable();
    series_ids.dedup();
    season_ids.sort_unstable();
    season_ids.dedup();
    (series_ids, season_ids)
}

pub async fn attach_folder_runtime_ticks(
    pool: &PgPool,
    items: &mut [BaseItemDto],
    policy: VisibilityPolicy<'_>,
) -> DbResult<()> {
    let candidates: Vec<(i64, &str)> = items
        .iter()
        .filter(|item| item.run_time_ticks.is_none())
        .filter_map(|item| {
            let item_type = item.item_type.as_deref()?;
            matches!(item_type, "Series" | "Season")
                .then_some((parse_media_id(item.id.as_deref()?)?, item_type))
        })
        .collect();
    if candidates.is_empty() {
        return Ok(());
    }
    let (series_ids, season_ids) = partition_tv_folder_ids(&candidates);
    if series_ids.is_empty() && season_ids.is_empty() {
        return Ok(());
    }

    let runtimes =
        emby_db::repo::items::get_tv_folder_avg_runtimes(pool, &series_ids, &season_ids, policy)
            .await?;

    for item in items {
        if item.run_time_ticks.is_some() {
            continue;
        }
        if let Some(runtime) = item
            .id
            .as_deref()
            .and_then(parse_media_id)
            .and_then(|id| runtimes.get(&id))
        {
            item.run_time_ticks = *runtime;
        }
    }
    Ok(())
}

pub async fn attach_tv_counts(
    pool: &PgPool,
    items: &mut [BaseItemDto],
    user_id: Uuid,
    policy: VisibilityPolicy<'_>,
) -> DbResult<()> {
    let candidates: Vec<(i64, &str)> = items
        .iter()
        .filter_map(|item| {
            let item_type = item.item_type.as_deref()?;
            matches!(item_type, "Series" | "Season")
                .then_some((parse_media_id(item.id.as_deref()?)?, item_type))
        })
        .collect();
    if candidates.is_empty() {
        return Ok(());
    }
    let (series_ids, season_ids) = partition_tv_folder_ids(&candidates);
    if series_ids.is_empty() && season_ids.is_empty() {
        return Ok(());
    }

    let counts =
        emby_db::repo::items::get_tv_folder_counts(pool, &series_ids, &season_ids, user_id, policy)
            .await?;

    apply_tv_counts(items, &counts);
    Ok(())
}

pub(crate) fn episode_count(
    item: &BaseItemDto,
    count: &emby_db::repo::items::TvFolderCountRow,
) -> Option<i64> {
    match item.item_type.as_deref() {
        Some("Season") => Some(count.recursive_item_count),
        Some("Series") => Some(count.series_episode_count),
        _ => None,
    }
}

pub(crate) fn all_episodes_played(total_episodes: i64, unplayed_count: i32) -> bool {
    total_episodes > 0 && unplayed_count == 0
}

pub fn apply_tv_counts(
    items: &mut [BaseItemDto],
    counts: &HashMap<i64, emby_db::repo::items::TvFolderCountRow>,
) {
    for item in items {
        let Some(item_id) = item.id.as_deref().and_then(parse_media_id) else {
            continue;
        };
        let Some(count) = counts.get(&item_id) else {
            continue;
        };
        let Some(total_episodes) = episode_count(item, count) else {
            continue;
        };
        item.child_count = Some(if item.item_type.as_deref() == Some("Season") {
            count.child_count as i32
        } else {
            count.series_season_count as i32
        });
        item.recursive_item_count = Some(total_episodes as i32);
        set_tv_folder_user_data(item, total_episodes, count.unplayed_item_count as i32);
    }
}

pub(crate) fn set_tv_folder_user_data(
    item: &mut BaseItemDto,
    total_episodes: i64,
    unplayed_count: i32,
) {
    let all_played = all_episodes_played(total_episodes, unplayed_count);
    let value = item.user_data.get_or_insert_with(|| {
        json!({
            "PlaybackPositionTicks": 0,
            "PlayCount": 0,
            "IsFavorite": false,
            "Played": all_played,
        })
    });
    if let Some(object) = value.as_object_mut() {
        object.insert("UnplayedItemCount".into(), json!(unplayed_count));
        object.insert("Played".into(), json!(all_played));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn series_paths_strip_only_season_directories() {
        for path in [
            "/media/Show/Season 01/a.mkv",
            "/media/Show/S01/a.mkv",
            "/media/Show/a.mkv",
        ] {
            assert_eq!(
                folder_path_from_episode_path(path, "Series").as_deref(),
                Some("/media/Show")
            );
        }
        assert_eq!(
            folder_path_from_episode_path("/media/Show/S01/a.mkv", "Season").as_deref(),
            Some("/media/Show/S01")
        );
    }

    #[test]
    fn folder_counts_preserve_favorites_and_require_at_least_one_episode_to_be_played() {
        let mut folder = BaseItemDto {
            user_data: Some(json!({"IsFavorite":true})),
            ..Default::default()
        };
        for (total, remaining, played) in [(0, 0, false), (3, 1, false), (3, 0, true)] {
            set_tv_folder_user_data(&mut folder, total, remaining);
            assert_eq!(
                folder.user_data,
                Some(json!({"IsFavorite":true, "Played":played, "UnplayedItemCount":remaining}))
            );
        }
    }
}
