use crate::{presentation::emby_date, resource_ids::parse_media_id};
use emby_dto::base_item::BaseItemDto;
use serde_json::{Value, json};
use std::collections::HashMap;
use uuid::Uuid;

pub fn default_user_data_json() -> serde_json::Value {
    default_user_data_with_favorite(false)
}

pub fn default_user_data_with_favorite(is_favorite: bool) -> serde_json::Value {
    json!({
        "PlaybackPositionTicks": 0,
        "PlayCount": 0,
        "IsFavorite": is_favorite,
        "Played": false,
    })
}

pub fn user_data_json(
    ud: &emby_db::models::UserItemDataRow,
    runtime_ticks: Option<i64>,
) -> serde_json::Value {
    let mut value = json!({
        "PlaybackPositionTicks": ud.playback_position_ticks,
        "PlayCount": ud.play_count,
        "IsFavorite": ud.is_favorite,
        "Played": ud.played,
    });
    if let Some(last_played_date) = ud.last_played_date {
        value["LastPlayedDate"] = json!(emby_date(last_played_date));
    }
    if let Some(played_percentage) = played_percentage(ud.playback_position_ticks, runtime_ticks) {
        value["PlayedPercentage"] = if played_percentage.fract() == 0.0 {
            json!(played_percentage as i64)
        } else {
            json!(played_percentage)
        };
    }
    value
}

pub fn played_percentage(position_ticks: i64, runtime_ticks: Option<i64>) -> Option<f64> {
    let runtime_ticks = runtime_ticks.filter(|ticks| *ticks > 0)?;
    (position_ticks > 0).then_some(position_ticks as f64 / runtime_ticks as f64 * 100.0)
}

pub async fn build_user_item_data_json(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    item_id: i64,
) -> emby_db::DbResult<Value> {
    let Some(row) = emby_db::repo::playstate::get(pool, user_id, item_id).await? else {
        return Ok(default_user_data_json());
    };
    if row.playback_position_ticks == 0 {
        return Ok(user_data_json(&row, None));
    }
    let runtime_ticks = emby_db::repo::items::get_by_id(pool, item_id)
        .await?
        .and_then(|item| item.run_time_ticks);
    Ok(user_data_json(&row, runtime_ticks))
}

pub struct ListUserData {
    pub user_data: HashMap<i64, emby_db::models::UserItemDataRow>,
    pub tv_counts: HashMap<i64, emby_db::repo::items::TvFolderCountRow>,
}

pub async fn attach_user_data_with_access(
    pool: &emby_db::PgPool,
    items: &mut [BaseItemDto],
    user_id: Uuid,
    downloads_allowed: bool,
    preloaded: Option<&ListUserData>,
) -> emby_db::DbResult<()> {
    let mut ids: Vec<i64> = items
        .iter()
        .filter_map(|item| item.id.as_deref().and_then(parse_media_id))
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let loaded;
    let user_data = if let Some(data) = preloaded {
        &data.user_data
    } else {
        loaded = emby_db::repo::playstate::get_for_user_and_ids(pool, user_id, &ids).await?;
        &loaded
    };
    let has_people = items
        .iter()
        .any(|item| item.item_type.as_deref() == Some("Person"));
    let person_favorites = if has_people {
        emby_db::repo::people::favorite_ids(pool, user_id, &ids).await?
    } else {
        std::collections::HashSet::new()
    };

    for item in items {
        let item_user_data = item
            .id
            .as_deref()
            .and_then(parse_media_id)
            .and_then(|id| user_data.get(&id));
        let is_person = item.item_type.as_deref() == Some("Person");
        item.user_data = Some(
            item_user_data
                .map(|data| user_data_json(data, item.run_time_ticks))
                .unwrap_or_else(|| {
                    let is_favorite = is_person
                        && item
                            .id
                            .as_deref()
                            .and_then(parse_media_id)
                            .is_some_and(|id| person_favorites.contains(&id));
                    default_user_data_with_favorite(is_favorite)
                }),
        );
        apply_download_capability(item, downloads_allowed);
    }
    Ok(())
}

pub fn apply_download_capability(dto: &mut BaseItemDto, downloads_allowed: bool) {
    if !downloads_allowed {
        dto.can_download = Some(false);
    }
}
/// Attach user-scoped state when the caller already resolved the media-version ID.
pub async fn attach_user_data_for_item_id(
    pool: &emby_db::PgPool,
    dto: &mut BaseItemDto,
    user_id: Uuid,
    item_id: i64,
    downloads_allowed: bool,
) -> emby_db::DbResult<()> {
    dto.user_data = Some(
        emby_db::repo::playstate::get(pool, user_id, item_id)
            .await?
            .map(|ud| user_data_json(&ud, dto.run_time_ticks))
            .unwrap_or_else(default_user_data_json),
    );
    apply_download_capability(dto, downloads_allowed);
    Ok(())
}

pub async fn attach_user_data(
    access: crate::access::AccessService<'_>,
    dto: &mut BaseItemDto,
    user_id: Uuid,
) -> emby_db::DbResult<()> {
    let downloads_allowed =
        crate::access::policy_allows(access, user_id, "EnableContentDownloading").await?;
    attach_user_data_with_capabilities(access, dto, user_id, downloads_allowed).await
}

async fn attach_user_data_with_capabilities(
    access: crate::access::AccessService<'_>,
    dto: &mut BaseItemDto,
    user_id: Uuid,
    downloads_allowed: bool,
) -> emby_db::DbResult<()> {
    let Some(id_str) = dto.id.as_deref() else {
        return Ok(());
    };
    let Some(item_id) = parse_media_id(id_str) else {
        return Ok(());
    };
    let pool = access.db;
    if dto.item_type.as_deref() == Some("Person") {
        let is_favorite = emby_db::repo::people::is_favorite(pool, user_id, item_id).await?;
        dto.user_data = Some(default_user_data_with_favorite(is_favorite));
        return Ok(());
    }
    attach_user_data_for_item_id(pool, dto, user_id, item_id, downloads_allowed).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use emby_db::models::UserItemDataRow;
    #[test]
    fn played_percentage_matches_emby_unrounded_runtime_ratio() {
        assert_eq!(played_percentage(0, Some(100)), None);
        assert_eq!(played_percentage(25, Some(100)), Some(25.0));
        assert_eq!(
            played_percentage(1_092_992_000, Some(21_859_840_000)),
            Some(5.0)
        );
        assert_eq!(played_percentage(10, None), None);
    }

    #[test]
    fn integral_played_percentage_serializes_as_an_emby_integer() {
        let user_data = UserItemDataRow {
            user_id: Uuid::nil(),
            content_id: 1,
            playback_position_ticks: 50,
            play_count: 1,
            is_favorite: false,
            hide_from_resume: false,
            played: false,
            last_played_date: None,
            rating: None,
        };

        assert_eq!(
            user_data_json(&user_data, Some(100))["PlayedPercentage"],
            50
        );
    }
}
