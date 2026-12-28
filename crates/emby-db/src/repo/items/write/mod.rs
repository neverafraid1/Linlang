//! Media entity/version insertion, metadata & media-info updates, and deletion.

mod insertion;
pub use insertion::*;
mod migration;
pub use migration::*;
mod metadata;
pub use metadata::*;
mod streams;
pub use streams::*;
mod chapters;
pub use chapters::*;
mod paths;
pub use paths::*;
mod hierarchy;
pub use hierarchy::*;
mod deletion;
pub use deletion::*;

use std::collections::{HashMap, HashSet};
use std::path::Path;

use crate::error::{DbError, DbResult};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbBackend, DbErr, EntityTrait, ExprTrait, QueryFilter,
    QueryOrder, QuerySelect, Statement, TransactionTrait,
    sea_query::{Expr, LockType, Query, SelectStatement, UnionType},
};
use serde_json::Value as JsonValue;
use uuid::Uuid;

use super::version_locks::{
    lock_catalog, lock_item_for_edit, lock_item_rows, pin_version_libraries,
};
use crate::{
    PgPool,
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids,
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    orm::{col_eq_any, fetch_values, orm_db, orm_err},
    repo::{
        search_index::entity_search_and_sort_keys,
        user_data_key::{
            self, EntityUserDataKeys, KeySyncExtra, KeySyncMode, lock_udk_scopes_advisory_orm,
            sync_locked_entities_user_data_keys_orm,
        },
    },
};

pub(super) fn normalized_community_rating(value: Option<f32>) -> Option<f32> {
    value.filter(|value| value.is_finite() && (0.0..=10.0).contains(value))
}

const STRIPPED_ENTITY_EXTRA_KEYS: [&str; 17] = [
    "LockData",
    "TmdbCollectionId",
    "TmdbCollectionName",
    "StrmTarget",
    "IntroStartTicks",
    "IntroEndTicks",
    "CreditsStartTicks",
    "SeriesPrimaryImageItemId",
    "SeriesPrimaryImageTag",
    "ParentPrimaryImageItemId",
    "ParentPrimaryImageTag",
    "ParentThumbItemId",
    "ParentThumbImageTag",
    "ParentLogoItemId",
    "ParentLogoImageTag",
    "ParentBackdropItemId",
    "ParentBackdropImageTags",
];

struct ExtractedInsertFields {
    entity_extra_data: JsonValue,
    version_extra_data: JsonValue,
    is_locked: bool,
    tmdb_collection_id: Option<String>,
    tmdb_collection_name: Option<String>,
    strm_target: Option<String>,
    intro_start_ticks: Option<i64>,
    intro_end_ticks: Option<i64>,
    credits_start_ticks: Option<i64>,
}

fn non_empty_trimmed(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn extract_insert_fields(row: &MediaItemInsert) -> ExtractedInsertFields {
    let mut entity_extra_data = if row.extra_data.is_object() {
        row.extra_data.clone()
    } else {
        serde_json::json!({})
    };
    let mut is_locked = row.is_locked;
    let mut tmdb_collection_id = non_empty_trimmed(row.tmdb_collection_id.as_deref());
    let mut tmdb_collection_name = non_empty_trimmed(row.tmdb_collection_name.as_deref());
    let mut strm_target = non_empty_trimmed(row.strm_target.as_deref());

    if let Some(obj) = entity_extra_data.as_object_mut() {
        if let Some(v) = obj.remove("LockData").and_then(|v| v.as_bool()) {
            is_locked = is_locked || v;
        }
        if let Some(v) = obj
            .remove("TmdbCollectionId")
            .and_then(|v| v.as_str().map(str::to_string))
            && tmdb_collection_id.is_none()
        {
            tmdb_collection_id = non_empty_trimmed(Some(&v));
        }
        if let Some(v) = obj
            .remove("TmdbCollectionName")
            .and_then(|v| v.as_str().map(str::to_string))
            && tmdb_collection_name.is_none()
        {
            tmdb_collection_name = non_empty_trimmed(Some(&v));
        }
        if let Some(v) = obj
            .remove("StrmTarget")
            .and_then(|v| v.as_str().map(str::to_string))
            && strm_target.is_none()
        {
            strm_target = non_empty_trimmed(Some(&v));
        }
        for key in STRIPPED_ENTITY_EXTRA_KEYS {
            obj.remove(key);
        }
    }

    let (intro_start_ticks, intro_end_ticks, credits_start_ticks) =
        extract_skip_marker_ticks(&row.chapters);

    ExtractedInsertFields {
        entity_extra_data,
        version_extra_data: serde_json::json!({}),
        is_locked,
        tmdb_collection_id,
        tmdb_collection_name,
        strm_target,
        intro_start_ticks,
        intro_end_ticks,
        credits_start_ticks,
    }
}

fn version_entity(version_id: i64) -> SelectStatement {
    Query::select()
        .column(VerCol::EntityId)
        .from(MediaVersions)
        .and_where(VerCol::Id.eq(version_id))
        .take()
}

fn unnumbered_episodes(season_id: i64) -> Expr {
    // Keep the Episode predicate literal for the partial season index.
    Expr::col((MediaEntities, EntCol::Type))
        .eq(Expr::Constant("Episode".into()))
        .and(EntCol::TvParentId.in_subquery(version_entity(season_id)))
        .and(EntCol::ObservedSeasonNumber.is_null())
        .and(Expr::col((MediaEntities, EntCol::IsLocked)).not())
}

impl super::lookup::MigrationSeasonTarget {
    /// A later episode may be the first source of a number. Upgrade the
    /// season and its still-unnumbered children together, including children
    /// imported on previous pages, and migrate their fallback keys once.
    pub async fn supply_number(self, pool: &PgPool, series_id: i64, number: i32) -> DbResult<Self> {
        let tx = orm_db(pool).begin().await.map_err(orm_err)?;
        // Keep the two indexed lookups separate, then lock all show scopes
        // before taking any version or entity row locks.
        let mut candidates = Query::select()
            .column((MediaVersions, VerCol::Id))
            .from(MediaVersions)
            .inner_join(
                MediaEntities,
                Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)),
            )
            .take();
        let mut children = candidates.clone();
        children.and_where(unnumbered_episodes(self.id));
        candidates
            .and_where(VerCol::Id.is_in([self.id, series_id]))
            .union(UnionType::All, children);
        let ids = fetch_values::<i64>(&tx, &candidates).await?;
        let providers = series_providers(&tx, Some(series_id)).await?;
        if let Some(ids) = providers.as_ref() {
            lock_udk_scopes_advisory_orm(
                &tx,
                &user_data_key::cross_library_scopes_for_provider_ids("Series", ids),
            )
            .await?;
        }
        pin_version_libraries(&tx, &ids, None).await?;
        let entities = lock_item_rows(&tx, &ids, &[], &[], LockType::NoKeyUpdate).await?;
        let current = fetch_values::<i64>(&tx, &candidates).await?;
        if providers != series_providers(&tx, Some(series_id)).await?
            || ids.iter().collect::<HashSet<_>>() != current.iter().collect::<HashSet<_>>()
        {
            return Err(DbError::Conflict(
                "Season membership changed during number reconciliation".into(),
            ));
        }

        let mut synthetic = version_entity(self.id);
        synthetic.and_where(Expr::col(VerCol::IsSynthetic));
        let season = EntCol::Id
            .in_subquery(synthetic)
            .and(EntCol::Type.eq("Season"))
            .and(EntCol::TvParentId.in_subquery(version_entity(series_id)));
        let update = Query::update()
            .table(MediaEntities)
            .value(EntCol::IndexNumber, number)
            .and_where(season.clone())
            .and_where(EntCol::IndexNumber.is_null())
            .and_where(Expr::col(EntCol::IsLocked).not())
            .returning_col(EntCol::Id)
            .take();
        let effective_number = if let Some(row) = tx.query_one(&update).await.map_err(orm_err)? {
            let season_id: i64 = row.try_get_by_index(0).map_err(orm_err)?;
            let update = Query::update()
                .table(MediaEntities)
                .value(EntCol::ObservedSeasonNumber, number)
                .and_where(col_eq_any(EntCol::Id, entities))
                .and_where(unnumbered_episodes(self.id))
                .returning_col(EntCol::Id)
                .take();
            let mut changed = vec![season_id];
            for row in tx.query_all(&update).await.map_err(orm_err)? {
                changed.push(row.try_get_by_index(0).map_err(orm_err)?);
            }
            sync_locked_entities_user_data_keys_orm(
                &tx,
                &changed,
                &KeySyncExtra::default(),
                KeySyncMode::Enrich,
            )
            .await?;
            number
        } else {
            // A locked parent retains its catalog. A concurrently assigned
            // number wins over the incoming hint.
            MediaEntities::find()
                .select_only()
                .column(EntCol::IndexNumber)
                .filter(season)
                .into_tuple::<Option<i32>>()
                .one(&tx)
                .await
                .map_err(orm_err)?
                .ok_or_else(|| orm_err(DbErr::RecordNotFound("synthetic season".into())))?
                .unwrap_or(number)
        };
        tx.commit().await.map_err(orm_err)?;
        Ok(Self {
            id: self.id,
            index_number: Some(effective_number),
        })
    }
}

fn merge_entity_extra_data(
    existing: &JsonValue,
    patch: Option<&JsonValue>,
    strip_keys: &[&str],
) -> JsonValue {
    let mut obj = existing.as_object().cloned().unwrap_or_default();
    for key in strip_keys {
        obj.remove(*key);
    }
    if let Some(patch_obj) = patch.and_then(JsonValue::as_object) {
        for (key, value) in patch_obj {
            obj.insert(key.clone(), value.clone());
        }
    }
    JsonValue::Object(obj)
}

/// Update the scanner-derived display name without touching scraped metadata.
///
/// This is used when a pre-existing `.strm` filename was URL-escaped before
/// Linlang learned to decode it during library discovery.
pub async fn update_scanned_display_name(pool: &PgPool, id: i64, name: &str) -> DbResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let entity_id = lock_item_for_edit(&tx, id).await?;
    let current = MediaEntities::find_by_id(entity_id)
        .select_only()
        .columns([EntCol::OriginalTitle, EntCol::ExtraData])
        .into_tuple::<(Option<String>, JsonValue)>()
        .one(&tx)
        .await
        .map_err(orm_err)?;
    if let Some((original_title, extra_data)) = current {
        let sort_name = name.to_lowercase();
        let (search_text, pinyin_sort_name) = entity_search_and_sort_keys(
            name,
            original_title.as_deref(),
            Some(&sort_name),
            &extra_data,
        );
        let update = Query::update()
            .table(MediaEntities)
            .value(EntCol::Name, name)
            .value(EntCol::SortName, sort_name)
            .value(EntCol::SearchText, search_text)
            .value(EntCol::PinyinSortName, pinyin_sort_name)
            .value(EntCol::DateModified, Expr::current_timestamp())
            .and_where(EntCol::Id.eq(entity_id))
            .take();
        tx.execute(&update).await.map_err(orm_err)?;
    }
    tx.commit().await.map_err(orm_err)
}

/// Trim the current JSON in one statement so a concurrent probe or subtitle
/// edit cannot be undone by a stale copy of the primary media source.
pub async fn remove_alternate_media_sources(pool: &PgPool, id: i64) -> DbResult<bool> {
    let update = Query::update()
        .table(MediaVersions)
        .value(
            VerCol::MediaSources,
            Expr::cust("jsonb_build_array(media_sources->0)"),
        )
        .value(VerCol::DateModified, Expr::current_timestamp())
        .and_where(VerCol::Id.eq(id))
        .and_where(Expr::cust("jsonb_typeof(media_sources) = 'array'"))
        .and_where(Expr::cust("media_sources->1 IS NOT NULL"))
        .take();
    let result = orm_db(pool).execute(&update).await.map_err(orm_err)?;
    Ok(result.rows_affected() > 0)
}

async fn version_reset_scope(
    tx: &sea_orm::DatabaseTransaction,
    item_ids: &[i64],
) -> DbResult<(Vec<i64>, Vec<i64>)> {
    use crate::projections::media_item::Catalog;
    let targets = MediaVersions::find()
        .select_only()
        .column(VerCol::EntityId)
        .distinct()
        .filter(col_eq_any(VerCol::Id, item_ids.to_vec()))
        .order_by_asc(VerCol::EntityId)
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    let query = Query::select()
        .column(EntCol::Id)
        .from(Catalog::Table)
        .and_where(Expr::col(Catalog::SeriesEntityId).is_in(targets.iter().copied()))
        .take();
    let mut affected = fetch_values::<i64>(tx, &query).await?;
    affected.extend_from_slice(&targets);
    affected.sort_unstable();
    affected.dedup();
    Ok((targets, affected))
}

/// Reset scraped metadata columns across all entities referenced by `item_ids`,
/// clearing `media_entity_provider_ids` in the same transaction so reset items
/// do not retain phantom provider identities or block future scrapes.
pub async fn reset_metadata_fields_for_versions(pool: &PgPool, item_ids: &[i64]) -> DbResult<()> {
    if item_ids.is_empty() {
        return Ok(());
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    pin_version_libraries(&tx, item_ids, None).await?;
    let targets = version_reset_scope(&tx, item_ids).await?;
    let (entity_ids, locked) = targets;
    if entity_ids.is_empty() {
        return tx.commit().await.map_err(orm_err);
    }
    lock_catalog(&tx, item_ids, &[], &locked, &[]).await?;
    let (live, affected) = version_reset_scope(&tx, item_ids).await?;
    if live != entity_ids || locked != affected {
        return Err(DbError::Conflict(
            "Hierarchy changed during metadata reset".into(),
        ));
    }
    use crate::entities::person_credits;
    person_credits::Entity::delete_many()
        .filter(col_eq_any(
            person_credits::Column::EntityId,
            entity_ids.clone(),
        ))
        .exec(&tx)
        .await
        .map_err(orm_err)?;
    media_entity_provider_ids::Entity::delete_many()
        .filter(col_eq_any(
            media_entity_provider_ids::Column::EntityId,
            entity_ids.clone(),
        ))
        .exec(&tx)
        .await
        .map_err(orm_err)?;
    let update = Query::update()
        .table(MediaEntities)
        .value(EntCol::Overview, None::<String>)
        .value(EntCol::Tagline, None::<String>)
        .value(EntCol::CommunityRating, None::<f32>)
        .value(EntCol::OfficialRating, None::<String>)
        .value(EntCol::TmdbCollectionId, None::<String>)
        .value(EntCol::TmdbCollectionName, None::<String>)
        .value(EntCol::Genres, serde_json::json!([]))
        .value(EntCol::Studios, serde_json::json!([]))
        .value(EntCol::Tags, serde_json::json!([]))
        .value(EntCol::ExternalUrls, serde_json::json!([]))
        .value(EntCol::RemoteTrailers, serde_json::json!([]))
        .value(EntCol::LockedFields, serde_json::json!([]))
        .value(EntCol::IsLocked, false)
        .value(EntCol::DateModified, Expr::current_timestamp())
        .and_where(col_eq_any(EntCol::Id, entity_ids))
        .take();
    tx.execute(&update).await.map_err(orm_err)?;
    sync_locked_entities_user_data_keys_orm(
        &tx,
        &locked,
        &KeySyncExtra::default(),
        KeySyncMode::Reidentify,
    )
    .await?;
    tx.commit().await.map_err(orm_err)
}

pub async fn set_item_public(pool: &PgPool, version_id: i64, is_public: bool) -> DbResult<()> {
    let update = Query::update()
        .table(MediaEntities)
        .value(
            EntCol::ExtraData,
            Expr::cust_with_values(
                "jsonb_set( \
                    CASE WHEN jsonb_typeof(extra_data) = 'object' THEN extra_data ELSE '{}'::jsonb END, \
                    '{IsPublic}', to_jsonb($1::boolean), true \
                )",
                [is_public],
            ),
        )
        .value(EntCol::DateModified, Expr::current_timestamp())
        .and_where(EntCol::Id.in_subquery(version_entity(version_id)))
        .take();
    orm_db(pool).execute(&update).await.map_err(orm_err)?;
    Ok(())
}

pub async fn add_entity_tags_for_version(
    pool: &PgPool,
    version_id: i64,
    new_tags: &[String],
) -> DbResult<()> {
    let trimmed: Vec<String> = new_tags
        .iter()
        .map(|tag| tag.trim().to_string())
        .filter(|tag| !tag.is_empty())
        .collect();
    if trimmed.is_empty() {
        return Ok(());
    }
    // arch-guard: allow-raw-sql(DISTINCT ON and UNNEST WITH ORDINALITY keep first tag spelling)
    let update = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"UPDATE media_entities entity SET
               tags = (
                   SELECT COALESCE(
                       jsonb_agg(deduped.display_tag ORDER BY deduped.source_priority, deduped.ord),
                       '[]'::jsonb
                   )
                   FROM (
                       SELECT DISTINCT ON (LOWER(BTRIM(raw.t)))
                              BTRIM(raw.t) AS display_tag,
                              raw.source_priority,
                              raw.ord
                         FROM (
                             SELECT existing.t, 0 AS source_priority, existing.ord
                               FROM jsonb_array_elements_text(
                                   CASE WHEN jsonb_typeof(entity.tags) = 'array' THEN entity.tags ELSE '[]'::jsonb END
                               ) WITH ORDINALITY AS existing(t, ord)
                             UNION ALL
                             SELECT incoming.t, 1 AS source_priority, incoming.ord
                               FROM UNNEST($2::text[]) WITH ORDINALITY AS incoming(t, ord)
                         ) raw
                        WHERE BTRIM(raw.t) <> ''
                        ORDER BY LOWER(BTRIM(raw.t)), raw.source_priority ASC, raw.ord ASC
                   ) deduped
               ),
               date_modified = NOW()
           WHERE entity.id = (SELECT entity_id FROM media_versions WHERE id = $1)"#,
        [version_id.into(), trimmed.into()],
    );
    orm_db(pool).execute_raw(update).await.map_err(orm_err)?;
    Ok(())
}

pub async fn remove_entity_tags_for_version(
    pool: &PgPool,
    version_id: i64,
    del_tags: &[String],
) -> DbResult<()> {
    let normalized: Vec<String> = del_tags
        .iter()
        .map(|tag| tag.trim().to_lowercase())
        .filter(|tag| !tag.is_empty())
        .collect();
    if normalized.is_empty() {
        return Ok(());
    }
    // arch-guard: allow-raw-sql(JSONB WITH ORDINALITY preserves the order of surviving tags)
    let update = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"UPDATE media_entities entity SET
               tags = (
                   SELECT COALESCE(jsonb_agg(existing.t ORDER BY existing.ord), '[]'::jsonb)
                   FROM jsonb_array_elements_text(
                       CASE WHEN jsonb_typeof(entity.tags) = 'array' THEN entity.tags ELSE '[]'::jsonb END
                   ) WITH ORDINALITY AS existing(t, ord)
                   WHERE BTRIM(existing.t) <> ''
                     AND NOT (LOWER(BTRIM(existing.t)) = ANY($2::text[]))
               ),
               date_modified = NOW()
           WHERE entity.id = (SELECT entity_id FROM media_versions WHERE id = $1)"#,
        [version_id.into(), normalized.into()],
    );
    orm_db(pool).execute_raw(update).await.map_err(orm_err)?;
    Ok(())
}

// Parameter structs
// ============================================================

#[derive(Debug)]
pub struct MediaItemInsert {
    pub name: String,
    pub original_title: Option<String>,
    pub sort_name: Option<String>,
    pub item_type: String,
    pub parent_id: Option<i64>,
    pub series_id: Option<i64>,
    pub season_id: Option<i64>,
    pub index_number: Option<i32>,
    pub parent_index_number: Option<i32>,
    pub production_year: Option<i32>,
    pub community_rating: Option<f32>,
    pub official_rating: Option<String>,
    pub date_created: chrono::DateTime<chrono::Utc>,
    pub date_modified: Option<chrono::DateTime<chrono::Utc>>,
    pub premiere_date: Option<chrono::DateTime<chrono::Utc>>,
    pub end_date: Option<chrono::DateTime<chrono::Utc>>,
    pub run_time_ticks: Option<i64>,
    pub is_folder: bool,
    /// Non-playable Series/Season container that still has an Emby item ID.
    pub is_synthetic: bool,
    pub path: Option<String>,
    /// Scanner-confirmed release hint stored on the group. A directory alone
    /// is insufficient to choose a group or a shared content identity.
    pub source_group: Option<String>,
    pub library_id: i64,
    pub overview: Option<String>,
    pub tagline: Option<String>,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub average_frame_rate: Option<f32>,
    pub container: Option<String>,
    pub size: Option<i64>,
    pub media_sources: JsonValue,
    pub media_streams: JsonValue,
    pub provider_ids: JsonValue,
    pub people: JsonValue,
    pub genres: JsonValue,
    pub studios: JsonValue,
    pub tags: JsonValue,
    pub chapters: JsonValue,
    pub external_urls: JsonValue,
    pub remote_trailers: JsonValue,
    pub locked_fields: JsonValue,
    pub extra_data: JsonValue,
    pub is_locked: bool,
    pub tmdb_collection_id: Option<String>,
    pub tmdb_collection_name: Option<String>,
    pub strm_target: Option<String>,
}

// A new record may omit relations. JSON null is not an empty cast or
// provider map and must still be rejected when supplied explicitly.
impl Default for MediaItemInsert {
    fn default() -> Self {
        Self {
            name: String::new(),
            original_title: None,
            sort_name: None,
            item_type: String::new(),
            parent_id: None,
            series_id: None,
            season_id: None,
            index_number: None,
            parent_index_number: None,
            production_year: None,
            community_rating: None,
            official_rating: None,
            date_created: Default::default(),
            date_modified: None,
            premiere_date: None,
            end_date: None,
            run_time_ticks: None,
            is_folder: false,
            is_synthetic: false,
            path: None,
            source_group: None,
            library_id: 0,
            overview: None,
            tagline: None,
            video_codec: None,
            audio_codec: None,
            width: None,
            height: None,
            average_frame_rate: None,
            container: None,
            size: None,
            media_sources: serde_json::json!([]),
            media_streams: serde_json::json!([]),
            provider_ids: serde_json::json!({}),
            people: serde_json::json!([]),
            genres: serde_json::json!([]),
            studios: serde_json::json!([]),
            tags: serde_json::json!([]),
            chapters: serde_json::json!([]),
            external_urls: serde_json::json!([]),
            remote_trailers: serde_json::json!([]),
            locked_fields: serde_json::json!([]),
            extra_data: Default::default(),
            is_locked: false,
            tmdb_collection_id: None,
            tmdb_collection_name: None,
            strm_target: None,
        }
    }
}

#[derive(Debug, Default)]
pub struct MediaItemUpdate {
    pub name: Option<String>,
    pub original_title: Option<String>,
    pub sort_name: Option<String>,
    pub overview: Option<String>,
    pub tagline: Option<String>,
    pub production_year: Option<i32>,
    pub clear_production_year: bool,
    pub community_rating: Option<f32>,
    pub clear_community_rating: bool,
    pub official_rating: Option<String>,
    pub premiere_date: Option<chrono::DateTime<chrono::Utc>>,
    pub end_date: Option<chrono::DateTime<chrono::Utc>>,
    pub run_time_ticks: Option<i64>,
    pub index_number: Option<i32>,
    pub parent_index_number: Option<i32>,
    pub provider_ids: Option<JsonValue>,
    /// Manual edits replace the object. Provider refreshes merge by default.
    pub replace_provider_ids: bool,
    pub people: Option<JsonValue>,
    pub genres: Option<JsonValue>,
    pub studios: Option<JsonValue>,
    pub tags: Option<JsonValue>,
    pub external_urls: Option<JsonValue>,
    pub remote_trailers: Option<JsonValue>,
    pub locked_fields: Option<JsonValue>,
    pub extra_data: Option<JsonValue>,
    pub is_locked: Option<bool>,
    pub tmdb_collection_id: Option<String>,
    pub tmdb_collection_name: Option<String>,
}

#[cfg(test)]
mod rename_and_subtitle_tests {
    use serde_json::json;

    use super::{reconcile_external_subtitle_streams, rewrite_directory_child_path};

    #[test]
    fn rewrite_directory_child_path_respects_directory_boundary() {
        assert_eq!(
            rewrite_directory_child_path(
                "/media/TV/ShowA/Season 01/S01E01.mkv",
                "/media/TV/ShowA",
                "/media/TV/ShowA (2020)"
            ),
            Some("/media/TV/ShowA (2020)/Season 01/S01E01.mkv".into())
        );
        assert_eq!(
            rewrite_directory_child_path("/media/TV/ShowA", "/media/TV/ShowA", "/media/TV/ShowB"),
            Some("/media/TV/ShowB".into())
        );
        assert_eq!(
            rewrite_directory_child_path(
                "/media/TV/ShowA2/S01E01.mkv",
                "/media/TV/ShowA",
                "/media/TV/ShowB"
            ),
            None
        );
    }

    #[test]
    fn subtitle_index_reservation_wraps_without_reusing_embedded_indices() {
        let embedded = json!([
            {"Type": "Video", "Index": 0},
            {"Type": "Audio", "Index": i64::MAX}
        ]);
        let subtitle =
            json!({"Type": "Subtitle", "IsExternal": true, "Path": "/m/a.srt", "Index": 0});
        let merged = super::merge_external_subtitles(&embedded, vec![subtitle.clone()]);
        assert_eq!(merged[2]["Index"], 1);
        let scanned =
            reconcile_external_subtitle_streams(embedded.as_array().unwrap(), &[subtitle], None)
                .unwrap();
        assert_eq!(scanned[2]["Index"], 1);
    }

    #[test]
    fn scanner_owns_only_explicit_external_siblings_and_reserves_managed_indices() {
        let root = Some(std::path::Path::new("/data/subtitles"));
        let external = |path: &str, index: i64| json!({"Type": "Subtitle", "IsExternal": true, "Path": path, "Index": index});
        let mut tagged = external("/old-data/imported.srt", 4);
        tagged["LinlangManaged"] = json!(true);
        let kept = vec![
            json!({"Type": "Subtitle", "IsExternal": false, "Path": "/m/movie.mkv", "Index": 0}),
            external("/data/subtitles/42/legacy.srt", 1),
            tagged,
        ];
        assert!(reconcile_external_subtitle_streams(&kept, &[], root).is_none());

        let mut existing = kept.clone();
        existing.push(external("/m/movie.fr.srt", 4));
        let unchanged_paths = [external("/m/movie.fr.srt", 0)];
        let repaired =
            reconcile_external_subtitle_streams(&existing, &unchanged_paths, root).unwrap();
        assert!(repaired.starts_with(&kept));
        assert_eq!(repaired[3]["Index"], 5);

        existing.push(external("/data/subtitles-other/stale.srt", 5));
        let desired = vec![
            external("/m/movie.en.srt", 0),
            external("/m/movie.fr.srt", 1),
            external("/m/movie.en.srt", 2),
        ];
        let result = reconcile_external_subtitle_streams(&existing, &desired, root).unwrap();
        assert!(result.starts_with(&kept));
        assert_eq!(result.len(), 5);
        assert_eq!(result[3], external("/m/movie.en.srt", 5));
        assert_eq!(result[4], external("/m/movie.fr.srt", 6));
        assert!(reconcile_external_subtitle_streams(&result, &desired, root).is_none());
    }

    #[test]
    fn reconcile_external_subtitles_keeps_embedded_preserves_indices_and_drops_deleted() {
        let existing = vec![
            json!({"Index": 0, "Type": "Video", "Codec": "hevc"}),
            json!({"Index": 1, "Type": "Audio", "Codec": "aac"}),
            json!({"Index": 2, "Type": "Subtitle", "IsExternal": true, "Path": "/m/a.zh.srt"}),
            json!({"Index": 3, "Type": "Subtitle", "IsExternal": true, "Path": "/m/a.old.srt"}),
        ];

        // Identical external subtitles -> None (no DB write needed)
        let same = vec![
            json!({"Index": 0, "Type": "Subtitle", "IsExternal": true, "Path": "/m/a.zh.srt"}),
            json!({"Index": 1, "Type": "Subtitle", "IsExternal": true, "Path": "/m/a.old.srt"}),
        ];
        assert!(reconcile_external_subtitle_streams(&existing, &same, None).is_none());

        // Drop a.old.srt and add a.en.ass -> keeps embedded 0 & 1, preserves zh at 2, assigns 3 to en
        let next = vec![
            json!({"Index": 0, "Type": "Subtitle", "IsExternal": true, "Path": "/m/a.zh.srt"}),
            json!({"Index": 1, "Type": "Subtitle", "IsExternal": true, "Path": "/m/a.en.ass"}),
        ];
        let reconciled = reconcile_external_subtitle_streams(&existing, &next, None).unwrap();
        assert_eq!(reconciled.len(), 4);
        assert_eq!(reconciled[0]["Type"], "Video");
        assert_eq!(reconciled[1]["Type"], "Audio");
        assert_eq!(reconciled[2]["Path"], "/m/a.zh.srt");
        assert_eq!(reconciled[2]["Index"], 2);
        assert_eq!(reconciled[3]["Path"], "/m/a.en.ass");
        assert_eq!(reconciled[3]["Index"], 3);
    }

    #[test]
    fn merge_entity_extra_data_strips_managed_keys_and_handles_non_objects() {
        use super::merge_entity_extra_data;

        assert_eq!(
            merge_entity_extra_data(
                &json!({"ParsedName": "Show", "SeriesName": "Old", "SeasonName": "S1"}),
                Some(&json!({"SeriesName": "New"})),
                &["SeriesName", "SeasonName"],
            ),
            json!({"ParsedName": "Show", "SeriesName": "New"})
        );
        assert_eq!(
            merge_entity_extra_data(&json!(null), Some(&json!({"IsPublic": true})), &[]),
            json!({"IsPublic": true})
        );
    }

    #[test]
    fn strip_chapter_image_fields_clears_thumbnail_refs_while_preserving_skip_markers() {
        use super::strip_chapter_image_fields;

        let chapters = json!([
            {
                "StartPositionTicks": 0,
                "Name": "Chapter 1",
                "MarkerType": "Chapter",
                "ChapterIndex": 0,
                "ImageTag": "stale-tag-0",
                "ImagePath": "/cache/chapters/42/chapter_0000.jpg"
            },
            {
                "StartPositionTicks": 900_000_000_i64,
                "Name": "IntroStart",
                "MarkerType": "IntroStart",
                "ChapterIndex": 1
            },
            {
                "StartPositionTicks": 1_800_000_000_i64,
                "Name": "IntroEnd",
                "MarkerType": "IntroEnd",
                "ChapterIndex": 2
            },
            {
                "StartPositionTicks": 3_600_000_000_i64,
                "Name": "Chapter 2",
                "ChapterIndex": 3,
                "ImageTag": "stale-tag-1",
                "ImagePath": "/cache/chapters/42/chapter_0001.jpg"
            },
            {
                "StartPositionTicks": 25_000_000_000_i64,
                "Name": "CreditsStart",
                "MarkerType": "CreditsStart",
                "ChapterIndex": 4
            }
        ]);

        let cleaned = strip_chapter_image_fields(chapters);
        let arr = cleaned.as_array().unwrap();
        assert_eq!(arr.len(), 5);
        assert!(arr[0].get("ImageTag").is_none());
        assert!(arr[0].get("ImagePath").is_none());
        assert_eq!(arr[0]["Name"], "Chapter 1");
        assert_eq!(arr[1]["MarkerType"], "IntroStart");
        assert_eq!(arr[1]["StartPositionTicks"], 900_000_000_i64);
        assert_eq!(arr[2]["MarkerType"], "IntroEnd");
        assert!(arr[3].get("ImageTag").is_none());
        assert!(arr[3].get("ImagePath").is_none());
        assert_eq!(arr[3]["Name"], "Chapter 2");
        assert_eq!(arr[4]["MarkerType"], "CreditsStart");
        assert_eq!(arr[4]["StartPositionTicks"], 25_000_000_000_i64);
    }
}
