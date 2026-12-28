//! Batched lookups shared by session snapshots and playback reporting.
use emby_db::{DbResult, PgPool};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub struct SessionDetails {
    pub user_names: HashMap<Uuid, String>,
    pub now_playing_items: HashMap<i64, emby_db::models::MediaItemRow>,
    pub device_internal_ids: HashMap<String, i64>,
}
pub async fn load_now_playing_items(
    pool: &PgPool,
    rows: &[emby_db::models::SessionRow],
) -> DbResult<HashMap<i64, emby_db::models::MediaItemRow>> {
    let item_ids: Vec<i64> = rows
        .iter()
        .filter_map(|row| row.now_playing_item_id)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if item_ids.is_empty() {
        return Ok(HashMap::new());
    }
    Ok(emby_db::repo::items::get_by_ids(pool, &item_ids)
        .await?
        .into_iter()
        .map(|item| (item.id, item))
        .collect())
}

impl SessionDetails {
    pub async fn load(pool: &PgPool, rows: &[emby_db::models::SessionRow]) -> DbResult<Self> {
        let user_ids: Vec<Uuid> = rows.iter().filter_map(|row| row.user_id).collect();
        let user_names = emby_db::repo::users::get_names_by_ids(pool, &user_ids)
            .await?
            .into_iter()
            .collect::<HashMap<_, _>>();

        let now_playing_items = load_now_playing_items(pool, rows).await?;

        let device_ids: Vec<String> = rows
            .iter()
            .map(|row| row.device_id.clone())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let device_internal_ids =
            emby_db::repo::devices::internal_ids_by_reported_ids(pool, &device_ids).await?;

        Ok(Self {
            user_names,
            now_playing_items,
            device_internal_ids,
        })
    }
}
