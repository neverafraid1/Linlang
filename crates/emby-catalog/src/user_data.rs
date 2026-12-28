use crate::presentation::emby_date;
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
    (position_ticks > 0).then(|| position_ticks as f64 / runtime_ticks as f64 * 100.0)
}

pub async fn build_user_item_data_json(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    item_id: i64,
) -> emby_db::DbResult<Value> {
    let Some(row) = emby_db::repo::playstate::get(pool, user_id, item_id).await? else {
        return Ok(default_user_data_json());
    };
    let runtime_ticks = emby_db::repo::items::get_by_id(pool, item_id)
        .await?
        .and_then(|item| item.run_time_ticks);
    Ok(user_data_json(&row, runtime_ticks))
}

pub struct ListUserData {
    pub user_data: HashMap<i64, emby_db::models::UserItemDataRow>,
    pub tv_counts: HashMap<i64, emby_db::repo::items::TvFolderCountRow>,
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
            data_key: format!("entity:{}", Uuid::nil()),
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
