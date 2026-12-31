WITH episode_parents AS (
    SELECT parent_entity_id AS id FROM tv_folder_scope
    WHERE folder_id = $2 AND folder_type = 'Series'
), latest_watched AS (
    SELECT
        COALESCE(media_items.parent_index_number, 0) AS watched_season,
        COALESCE(media_items.index_number_end, media_items.index_number, 0) AS watched_episode
    FROM catalog_entries media_items
    JOIN user_item_data uid
      ON uid.content_id = media_items.content_id
     AND uid.user_id = $1
    WHERE media_items.type = 'Episode'
      AND media_items.tv_parent_id IN (SELECT id FROM episode_parents)
      AND media_items.primary_version_id IS NOT NULL
      AND media_items.library_id = ANY($3)
      AND {policy_filter}
      AND uid.played = TRUE
      AND uid.last_played_date IS NOT NULL
      AND (media_items.parent_index_number IS NULL OR media_items.parent_index_number > 0)
    ORDER BY uid.last_played_date DESC,
             COALESCE(media_items.parent_index_number, 0) DESC,
             COALESCE(media_items.index_number_end, media_items.index_number, 0) DESC,
             media_items.primary_version_id ASC
    LIMIT 1
)
SELECT {projection}
FROM catalog_entries media_items
JOIN media_versions version ON version.id = media_items.primary_version_id
CROSS JOIN latest_watched watched
WHERE media_items.type = 'Episode'
  AND media_items.tv_parent_id IN (SELECT id FROM episode_parents)
  AND media_items.primary_version_id IS NOT NULL
  AND version.library_id = ANY($3)
  AND (media_items.parent_index_number IS NULL OR media_items.parent_index_number > 0)
  AND COALESCE(media_items.parent_index_number, 0) >= watched.watched_season
  AND (
      COALESCE(media_items.parent_index_number, 0),
      COALESCE(media_items.index_number_end, media_items.index_number, 0)
  ) > (watched.watched_season, watched.watched_episode)
  AND {policy_filter}
  AND NOT EXISTS (
      SELECT 1
      FROM user_item_data played_uid
      WHERE played_uid.user_id = $1
        AND played_uid.content_id = media_items.content_id
        AND played_uid.played = TRUE
  )
