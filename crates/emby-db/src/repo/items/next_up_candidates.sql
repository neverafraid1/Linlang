WITH latest_watched AS (
    SELECT DISTINCT ON (series_entity.content_id)
        series_entity.content_id AS series_key,
        COALESCE(m.parent_index_number, 0) AS watched_season,
        COALESCE(m.index_number_end, m.index_number, 0) AS watched_episode,
        uid.last_played_date
    FROM user_item_data uid
    JOIN catalog_entries m ON m.content_id = uid.content_id
    JOIN media_entities series_entity ON series_entity.id = m.series_entity_id
    WHERE uid.user_id = $1
      AND uid.played = TRUE
      AND uid.last_played_date IS NOT NULL
      AND m.type = 'Episode'
      AND m.series_id IS NOT NULL
      AND ($3::bigint[] IS NULL OR m.series_id = ANY($3))
      AND m.primary_version_id IS NOT NULL
      AND m.library_id = ANY($2)
      AND {policy_filter}
      AND (m.parent_index_number IS NULL OR m.parent_index_number > 0)
    ORDER BY series_entity.content_id,
             uid.last_played_date DESC,
             COALESCE(m.parent_index_number, 0) DESC,
             COALESCE(m.index_number_end, m.index_number, 0) DESC,
             m.primary_version_id ASC
),
-- Resolve watched shows and their episode parents once. Inlining this join
-- lets a generic plan rescan the user's history for every library series.
matched_series AS MATERIALIZED (
    SELECT latest_watched.*, scope.parent_entity_id AS episode_parent_id
    FROM latest_watched
    JOIN tv_folder_scope scope ON scope.content_id = latest_watched.series_key
    WHERE scope.folder_type = 'Series' AND scope.library_id = ANY($2)
      AND ($3::bigint[] IS NULL OR scope.folder_id = ANY($3))
),
candidates AS (
    SELECT DISTINCT ON (matched_series.series_key)
        m.primary_version_id AS item_id,
        m.sort_name,
        matched_series.last_played_date
    FROM matched_series
    JOIN catalog_entries m
      ON m.tv_parent_id = matched_series.episode_parent_id
     AND m.type = 'Episode'
    WHERE m.primary_version_id IS NOT NULL
      AND m.library_id = ANY($2)
      AND (m.parent_index_number IS NULL OR m.parent_index_number > 0)
      AND COALESCE(m.parent_index_number, 0) >= matched_series.watched_season
      AND (
          COALESCE(m.parent_index_number, 0),
          COALESCE(m.index_number_end, m.index_number, 0)
      ) > (matched_series.watched_season, matched_series.watched_episode)
      AND {policy_filter}
      AND NOT EXISTS (
          SELECT 1
          FROM user_item_data played_uid
          WHERE played_uid.user_id = $1
            AND played_uid.content_id = m.content_id
            AND played_uid.played = TRUE
      )
    ORDER BY matched_series.series_key,
             COALESCE(m.parent_index_number, 0) ASC,
             CASE
                 WHEN COALESCE(m.parent_index_number, 0) = matched_series.watched_season
                     THEN GREATEST(
                         COALESCE(m.index_number, 0)::BIGINT,
                         matched_series.watched_episode::BIGINT + 1
                     )
                 ELSE COALESCE(m.index_number, 0)::BIGINT
             END ASC,
             CASE
                 WHEN COALESCE(m.parent_index_number, 0) = matched_series.watched_season
                     THEN GREATEST(
                         0::BIGINT,
                         matched_series.watched_episode::BIGINT - COALESCE(m.index_number, 0)::BIGINT + 1
                     )
                 ELSE 0::BIGINT
             END ASC,
             COALESCE(m.index_number, 0) ASC,
             COALESCE(m.index_number_end, m.index_number, 0) ASC,
             m.date_created ASC,
             m.sort_name ASC,
             m.primary_version_id ASC
)
