//! TV metadata and playback counts for catalog lists and details.
use crate::{
    item_dto::normalize_people_for_item,
    projection::{ItemProjection, projection_keys},
    resource_ids::parse_media_id,
};
use emby_db::repo::items::TvFolder;
use emby_db::{DbResult, PgPool, repo::VisibilityPolicy};
use emby_dto::base_item::{BaseItemDto, BaseItemPerson};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use uuid::Uuid;

pub async fn attach_tv_folder_metadata(
    pool: &PgPool,
    cache: &crate::MediaReadCache,
    items: &mut [BaseItemDto],
    policy: VisibilityPolicy<'_>,
) -> DbResult<()> {
    attach_tv_folder_metadata_for_projection(
        pool,
        cache,
        items,
        ItemProjection::Detail,
        None,
        None,
        &[],
        policy,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn attach_tv_folder_metadata_for_projection(
    pool: &PgPool,
    cache: &crate::MediaReadCache,
    items: &mut [BaseItemDto],
    projection: ItemProjection,
    fields: Option<&str>,
    enable_images: Option<bool>,
    parents: &[Arc<TvFolder>],
    policy: VisibilityPolicy<'_>,
) -> DbResult<()> {
    let images = projection.includes_images(enable_images);
    let targets = tv_metadata_targets(items, projection, fields, images, policy);
    if targets.parents {
        attach_tv_parents(pool, cache, items, parents, policy, images).await?;
    }
    fill_missing_folder_metadata(pool, items, targets, policy).await
}

#[derive(Default)]
struct TvMetadataTargets {
    parents: bool,
    series_paths: Vec<i64>,
    season_paths: Vec<i64>,
    backdrops: Vec<i64>,
    people: Vec<i64>,
    series_runtimes: Vec<i64>,
    season_runtimes: Vec<i64>,
}

// Project each TV type present on this page once. A default search exposes
// runtime for series, while a season needs an explicit runtime-bearing field.
fn tv_metadata_targets(
    items: &mut [BaseItemDto],
    projection: ItemProjection,
    fields: Option<&str>,
    images: bool,
    policy: VisibilityPolicy<'_>,
) -> TvMetadataTargets {
    let mut targets = TvMetadataTargets::default();
    let (mut series, mut season, mut episode) = (None, None, None);
    for item in items {
        let Some(kind) = item.item_type.as_deref() else {
            continue;
        };
        let keys = match kind {
            "Series" => &mut series,
            "Season" => {
                item.people.clear();
                &mut season
            }
            "Episode" => &mut episode,
            _ => continue,
        };
        let allowed = keys.get_or_insert_with(|| projection_keys(projection, fields, kind, true));
        if kind != "Series" && !targets.parents {
            targets.parents = (images
                && (allowed.contains("SeriesPrimaryImageTag")
                    || allowed.contains("ParentPrimaryImageTag")
                    || allowed.contains("ParentLogoImageTag")
                    || allowed.contains("ParentBackdropItemId")
                    || allowed.contains("ParentThumbImageTag")))
                || (policy.is_restricted()
                    && (allowed.contains("SeriesName") || allowed.contains("SeasonName")));
        }
        if kind == "Episode" {
            continue;
        }
        let Some(id) = item.id.as_deref().and_then(parse_media_id) else {
            continue;
        };
        let (paths, runtimes) = if kind == "Series" {
            if images
                && allowed.contains("BackdropImageTags")
                && item.backdrop_image_tags.is_empty()
            {
                targets.backdrops.push(id);
            }
            if allowed.contains("People") && item.people.is_empty() {
                targets.people.push(id);
            }
            (&mut targets.series_paths, &mut targets.series_runtimes)
        } else {
            (&mut targets.season_paths, &mut targets.season_runtimes)
        };
        if allowed.contains("Path") && item.path.as_deref().unwrap_or_default().is_empty() {
            paths.push(id);
        }
        if projection == ItemProjection::Search
            && allowed.contains("RunTimeTicks")
            && item.run_time_ticks.is_none()
        {
            runtimes.push(id);
        }
    }
    targets
}

async fn fill_missing_folder_metadata(
    pool: &PgPool,
    items: &mut [BaseItemDto],
    mut targets: TvMetadataTargets,
    policy: VisibilityPolicy<'_>,
) -> DbResult<()> {
    let mut any = false;
    for ids in [
        &mut targets.series_paths,
        &mut targets.season_paths,
        &mut targets.backdrops,
        &mut targets.people,
        &mut targets.series_runtimes,
        &mut targets.season_runtimes,
    ] {
        if !ids.is_empty() {
            any = true;
            ids.sort_unstable();
            ids.dedup();
        }
    }
    if !any {
        return Ok(());
    }
    let (child_paths, backdrop_tags_by_series, people_rows, runtimes) = tokio::try_join!(
        emby_db::repo::items::get_tv_folder_child_paths(
            pool,
            &targets.series_paths,
            &targets.season_paths,
            policy
        ),
        emby_db::repo::items::get_series_backdrop_tags(pool, &targets.backdrops),
        emby_db::repo::items::get_series_child_people(pool, &targets.people, policy),
        emby_db::repo::items::get_tv_folder_avg_runtimes(
            pool,
            &targets.series_runtimes,
            &targets.season_runtimes,
            policy
        ),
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

        if item.run_time_ticks.is_none()
            && let Some(runtime) = runtimes.get(&item_id)
        {
            item.run_time_ticks = *runtime;
        }
        if item.path.as_deref().unwrap_or_default().is_empty()
            && let Some(Some(path)) = child_paths.get(&item_id)
        {
            item.path = folder_path_from_episode_path(path, item_type);
        }

        if item_type == "Series"
            && item.backdrop_image_tags.is_empty()
            && let Some(tags) = backdrop_tags_by_series.get(&item_id)
            && !tags.is_empty()
        {
            item.backdrop_image_tags = tags.clone();
        }

        if item_type == "Series"
            && item.people.is_empty()
            && let Some(people) = people_by_series.remove(&item_id)
        {
            item.people = folder_people_from_values(people);
        }
    }
    Ok(())
}

// The caller has already authorized a preloaded show. An explicit SeasonId
// can select another show, so match each parent by its actual public ID.
fn missing_parent_ids(
    items: &[BaseItemDto],
    parents: &[Arc<TvFolder>],
    restricted: bool,
) -> Vec<i64> {
    let mut ids = Vec::new();
    for item in items
        .iter()
        .filter(|item| matches!(item.item_type.as_deref(), Some("Season" | "Episode")))
    {
        if let Some(id) = item.series_id.as_deref().and_then(parse_media_id) {
            ids.push(id);
        }
        if restricted
            && item.item_type.as_deref() == Some("Episode")
            && item.season_name.is_some()
            && let Some(id) = item.season_id.as_deref().and_then(parse_media_id)
        {
            ids.push(id);
        }
    }
    ids.retain(|id| !parents.iter().any(|parent| parent.id == *id));
    ids
}

async fn attach_tv_parents(
    pool: &PgPool,
    cache: &crate::MediaReadCache,
    items: &mut [BaseItemDto],
    parents: &[Arc<TvFolder>],
    policy: VisibilityPolicy<'_>,
    images: bool,
) -> DbResult<()> {
    let restricted = policy.is_restricted();
    let ids = missing_parent_ids(items, parents, restricted);
    let rows = cache.tv_folders(pool, &ids, images, policy).await?;
    let mut series_by_id = HashMap::new();
    let mut season_names = HashMap::new();
    for row in rows.iter().chain(parents).map(AsRef::as_ref) {
        match row.r#type.as_str() {
            "Season" => {
                season_names.insert(row.id, &row.name);
            }
            "Series" => {
                let tags =
                    serde_json::from_value::<HashMap<String, String>>(row.image_tags.clone())
                        .map_err(|error| {
                            emby_db::DbError::InternalError(format!(
                                "Invalid series image tags: {error}"
                            ))
                        })?;
                let backdrops =
                    serde_json::from_value::<Vec<String>>(row.backdrop_image_tags.clone())
                        .map_err(|error| {
                            emby_db::DbError::InternalError(format!(
                                "Invalid series backdrops: {error}"
                            ))
                        })?;
                series_by_id.insert(
                    row.id,
                    (row.id.to_string(), row.name.as_str(), tags, backdrops),
                );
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
        let Some((id_str, name, tags, backdrops)) = series_by_id.get(&series_id) else {
            continue;
        };
        item.series_name = (!name.is_empty()).then(|| (*name).to_owned());
        let primary = tags.get("Primary").map(String::as_str);
        if item.series_primary_image_tag.is_none()
            && let Some(primary_tag) = primary
        {
            item.series_primary_image_tag = Some(primary_tag.to_owned());
            if item.parent_primary_image_tag.is_none() {
                item.parent_primary_image_item_id = Some(id_str.clone());
                item.parent_primary_image_tag = Some(primary_tag.to_owned());
            }
        }
        if item.parent_logo_image_tag.is_none()
            && let Some(logo_tag) = tags.get("Logo")
        {
            item.parent_logo_item_id = Some(id_str.clone());
            item.parent_logo_image_tag = Some(logo_tag.clone());
        }
        if !backdrops.is_empty() {
            item.parent_backdrop_item_id
                .get_or_insert_with(|| id_str.clone());
            if item.parent_backdrop_image_tags.is_empty() {
                item.parent_backdrop_image_tags.clone_from(backdrops);
            }
        }
        if item.parent_thumb_image_tag.is_none()
            && let Some(thumb_tag) = tags.get("Thumb").map(String::as_str)
            && primary != Some(thumb_tag)
        {
            item.parent_thumb_item_id = Some(id_str.clone());
            item.parent_thumb_image_tag = Some(thumb_tag.to_owned());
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
    fn restricted_episode_reuses_both_authorized_parents_and_loads_only_new_ones() {
        let folder = |id, kind: &str| {
            Arc::new(TvFolder {
                id,
                r#type: kind.into(),
                library_id: 40,
                series_id: None,
                name: String::new(),
                image_tags: json!({}),
                backdrop_image_tags: json!([]),
            })
        };
        let parents = [folder(11, "Series"), folder(12, "Season")];
        let mut episode = BaseItemDto {
            item_type: Some("Episode".into()),
            series_id: Some("11".into()),
            season_id: Some("12".into()),
            season_name: Some("Season 1".into()),
            ..Default::default()
        };
        let missing =
            |item: &BaseItemDto| missing_parent_ids(std::slice::from_ref(item), &parents, true);
        assert!(missing(&episode).is_empty());
        episode.series_id = Some("13".into());
        assert_eq!(missing(&episode), [13]);
        episode.season_id = Some("14".into());
        assert_eq!(missing(&episode), [13, 14]);
        assert_eq!(missing_parent_ids(&[episode], &parents, false), [13]);
    }

    #[test]
    fn search_aggregates_only_projected_missing_folder_runtimes() {
        let item = |id: i64, kind: &str, runtime| BaseItemDto {
            id: Some(id.to_string()),
            item_type: Some(kind.to_owned()),
            run_time_ticks: runtime,
            ..Default::default()
        };
        let mut items = [
            item(20, "Series", None),
            item(21, "Season", None),
            item(22, "Season", Some(100)),
            item(23, "Series", Some(100)),
            item(24, "Episode", None),
        ];
        for (fields, expected) in [
            (None, vec![]),
            (Some("People"), vec![]),
            (Some("RunTimeTicks"), vec![21]),
            (Some("runtime"), vec![21]),
            (Some("MediaSources"), vec![21]),
        ] {
            let targets = tv_metadata_targets(
                &mut items,
                ItemProjection::Search,
                fields,
                false,
                VisibilityPolicy::default(),
            );
            assert_eq!(targets.series_runtimes, [20], "{fields:?}");
            assert_eq!(targets.season_runtimes, expected, "{fields:?}");
            assert_eq!(
                targets.people,
                if fields == Some("People") {
                    // Both shows lack credits, regardless of their runtime.
                    vec![20, 23]
                } else {
                    vec![]
                }
            );
        }
    }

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

    #[tokio::test]
    async fn attach_tv_parents_extracts_tags_and_fails_closed_on_malformed_json() {
        let pool = PgPool::connect_lazy("postgres://localhost/unused").unwrap();
        let cache = crate::MediaReadCache::new();
        let valid = TvFolder {
            id: 77,
            r#type: "Series".into(),
            library_id: 1,
            series_id: None,
            name: "Severance".into(),
            image_tags: json!({"Primary": "p1", "Logo": "l1", "Thumb": "t1", "Banner": "b1"}),
            backdrop_image_tags: json!(["bd1", "bd2"]),
        };
        let mut ep = BaseItemDto {
            item_type: Some("Episode".into()),
            series_id: Some("77".into()),
            ..Default::default()
        };
        attach_tv_parents(
            &pool,
            &cache,
            std::slice::from_mut(&mut ep),
            &[Arc::new(valid.clone())],
            VisibilityPolicy::default(),
            true,
        )
        .await
        .unwrap();
        assert_eq!(ep.series_name.as_deref(), Some("Severance"));
        assert_eq!(ep.series_primary_image_tag.as_deref(), Some("p1"));
        assert_eq!(ep.parent_primary_image_item_id.as_deref(), Some("77"));
        assert_eq!(ep.parent_logo_image_tag.as_deref(), Some("l1"));
        assert_eq!(ep.parent_thumb_image_tag.as_deref(), Some("t1"));
        assert_eq!(ep.parent_backdrop_image_tags, vec!["bd1", "bd2"]);

        for bad_tags in [
            json!(["not-object"]),
            json!({"Primary": 123}),
            json!({"Banner": false}),
        ] {
            let folder = Arc::new(TvFolder {
                image_tags: bad_tags,
                ..valid.clone()
            });
            let mut ep = BaseItemDto {
                item_type: Some("Episode".into()),
                series_id: Some("77".into()),
                ..Default::default()
            };
            assert!(matches!(
                attach_tv_parents(
                    &pool,
                    &cache,
                    std::slice::from_mut(&mut ep),
                    &[folder],
                    VisibilityPolicy::default(),
                    true,
                )
                .await,
                Err(emby_db::DbError::InternalError(_))
            ));
        }
        for bad_backdrops in [json!({"not": "array"}), json!(["ok", 42])] {
            let folder = Arc::new(TvFolder {
                backdrop_image_tags: bad_backdrops,
                ..valid.clone()
            });
            let mut ep = BaseItemDto {
                item_type: Some("Episode".into()),
                series_id: Some("77".into()),
                ..Default::default()
            };
            assert!(matches!(
                attach_tv_parents(
                    &pool,
                    &cache,
                    std::slice::from_mut(&mut ep),
                    &[folder],
                    VisibilityPolicy::default(),
                    true,
                )
                .await,
                Err(emby_db::DbError::InternalError(_))
            ));
        }
    }
}
