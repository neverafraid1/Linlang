use sea_orm::{DatabaseTransaction, DerivePartialModel};

use super::*;
use crate::repo::items::version_locks::{
    clear_entity_provider_identity_tx, create_provisional_entity, lock_entities_ordered,
    lock_presentations_ordered, lock_version_scope_advisory, lock_versions_ordered_mixed,
    move_presentation_to_entity, pin_library_key_share, required_entity_id_for_version_tx,
    split_version_into_singleton_presentation,
};
use crate::repo::user_data_key::sync_locked_entities_user_data_keys_orm;

/// Result of reconciling a scanned episode with its TV hierarchy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EpisodeStructureUpdate {
    /// Hierarchy and managed display labels were already up to date.
    Unchanged,
    /// Only managed display labels (`SeriesName` / `SeasonName`) changed.
    LabelsOnly,
    /// Logical Episode coordinates (`series_id` / `season` / `episode`) changed:
    /// shared entities were detached into a fresh provisional entity and single
    /// entities had stale provider bindings cleared, so the scanner MUST queue
    /// this version for fresh metadata scraping.
    IdentityReset,
}

#[derive(DerivePartialModel)]
#[sea_orm(entity = "MediaEntities")]
struct EpisodeQueryRow {
    r#type: String,
    parent_id: Option<i64>,
    series_id: Option<i64>,
    season_id: Option<i64>,
    index_number: Option<i32>,
    parent_index_number: Option<i32>,
    name: String,
    original_title: Option<String>,
    sort_name: Option<String>,
    extra_data: JsonValue,
}

async fn sibling_ids(
    tx: &DatabaseTransaction,
    entity_id: i64,
    presentation_id: i64,
) -> AppResult<Vec<i64>> {
    let same_entity = VerCol::EntityId.eq(entity_id);
    let same_presentation = VerCol::PresentationId.eq(presentation_id);
    MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .filter(same_entity.or(same_presentation))
        .order_by_asc(VerCol::Id)
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)
}

/// Detach only the edited file. If it already has a singleton presentation,
/// keep that presentation and move it off the shared entity.
async fn detach_episode(
    tx: &DatabaseTransaction,
    id: i64,
    presentation_id: i64,
    entity_id: i64,
    siblings: &[(i64, i64)],
) -> AppResult<i64> {
    if siblings
        .iter()
        .any(|&(version, presentation)| version != id && presentation == presentation_id)
    {
        let (_, new_entity_id) =
            split_version_into_singleton_presentation(tx, id, presentation_id, entity_id).await?;
        Ok(new_entity_id)
    } else {
        let new_entity_id = create_provisional_entity(tx, entity_id).await?;
        move_presentation_to_entity(tx, presentation_id, entity_id, new_entity_id).await?;
        Ok(new_entity_id)
    }
}

/// Surgically update an Episode entity's TV hierarchy pointers and managed
/// hierarchy `extra_data` keys (`SeriesName`, `SeasonName`) while strictly
/// obeying the global bottom-up lock hierarchy (including parent/series/season
/// FK `media_versions` locks before presentations and entities).
#[allow(clippy::too_many_arguments)]
pub async fn update_tv_episode_structure(
    pool: &PgPool,
    id: i64,
    parent_id: i64,
    series_id: i64,
    season_id: i64,
    index_number: Option<i32>,
    parent_index_number: Option<i32>,
    managed_extra_patch: &JsonValue,
) -> AppResult<EpisodeStructureUpdate> {
    const MANAGED_HIERARCHY_KEYS: [&str; 2] = ["SeriesName", "SeasonName"];
    let patch = JsonValue::Object(
        MANAGED_HIERARCHY_KEYS
            .into_iter()
            .filter_map(|key| Some((key.to_owned(), managed_extra_patch.get(key)?.clone())))
            .collect(),
    );

    let db = orm_db(pool);
    for _ in 0..4 {
        let tx = db.begin().await.map_err(orm_err)?;
        let version = MediaVersions::find_by_id(id)
            .select_only()
            .column(VerCol::Id)
            .into_tuple::<i64>()
            .one(&tx)
            .await
            .map_err(orm_err)?;
        if version.is_none() {
            tx.commit().await.map_err(orm_err)?;
            return Ok(EpisodeStructureUpdate::Unchanged);
        }

        // Take advisory locks first. Both the provisional copy and the final
        // update can check parent FKs, so lock old and new parents FOR SHARE
        // in the same ascending pass as the siblings locked FOR UPDATE.
        let (presentation_id, library_id, _, _) = lock_version_scope_advisory(&tx, id).await?;
        pin_library_key_share(&tx, library_id).await?;
        let entity_id = required_entity_id_for_version_tx(&tx, id).await?;
        let candidates = sibling_ids(&tx, entity_id, presentation_id).await?;
        let old_parents = MediaEntities::find_by_id(entity_id)
            .select_only()
            .columns([EntCol::ParentId, EntCol::SeriesId, EntCol::SeasonId])
            .into_tuple::<(Option<i64>, Option<i64>, Option<i64>)>()
            .one(&tx)
            .await
            .map_err(orm_err)?;
        let mut parents = vec![parent_id, series_id, season_id];
        if let Some((parent, series, season)) = old_parents {
            parents.extend([parent, series, season].into_iter().flatten());
        }
        let mut siblings = lock_versions_ordered_mixed(&tx, &candidates, &parents).await?;
        siblings.retain(|(version, _)| candidates.binary_search(version).is_ok());
        if !siblings.contains(&(id, presentation_id))
            || required_entity_id_for_version_tx(&tx, id).await? != entity_id
        {
            tx.rollback().await.map_err(orm_err)?;
            continue;
        }
        let presentations: Vec<_> = siblings.iter().map(|(_, p)| *p).collect();
        lock_presentations_ordered(&tx, &presentations).await?;
        lock_entities_ordered(&tx, &[entity_id]).await?;

        // An attach or split while waiting requires a new ordered lock pass.
        if sibling_ids(&tx, entity_id, presentation_id).await? != candidates {
            tx.rollback().await.map_err(orm_err)?;
            continue;
        }
        let current = MediaEntities::find_by_id(entity_id)
            .into_partial_model::<EpisodeQueryRow>()
            .one(&tx)
            .await
            .map_err(orm_err)?
            .ok_or_else(|| orm_err(DbErr::RecordNotFound("episode entity".into())))?;
        let coords_changed = current.r#type != "Episode"
            || current.parent_id != Some(parent_id)
            || current.series_id != Some(series_id)
            || current.season_id != Some(season_id)
            || current.index_number != index_number
            || current.parent_index_number != parent_index_number;

        let (entity_id, base_extra, original_title) = if coords_changed && siblings.len() > 1 {
            let detached = detach_episode(&tx, id, presentation_id, entity_id, &siblings).await?;
            (detached, &JsonValue::Null, None)
        } else {
            if coords_changed {
                clear_entity_provider_identity_tx(&tx, entity_id).await?;
            }
            (
                entity_id,
                &current.extra_data,
                current.original_title.as_deref(),
            )
        };
        let extra_data = merge_entity_extra_data(base_extra, Some(&patch), &MANAGED_HIERARCHY_KEYS);
        if !coords_changed && current.extra_data == extra_data {
            tx.commit().await.map_err(orm_err)?;
            return Ok(EpisodeStructureUpdate::Unchanged);
        }

        let (search_text, pinyin_sort_name) = entity_search_and_sort_keys(
            &current.name,
            original_title,
            current.sort_name.as_deref(),
            &extra_data,
        );
        let update = Query::update()
            .table(MediaEntities)
            .value(EntCol::Type, "Episode")
            .value(EntCol::ParentId, parent_id)
            .value(EntCol::SeriesId, series_id)
            .value(EntCol::SeasonId, season_id)
            .value(EntCol::IndexNumber, index_number)
            .value(EntCol::ParentIndexNumber, parent_index_number)
            .value(EntCol::ExtraData, extra_data)
            .value(EntCol::SearchText, search_text)
            .value(EntCol::PinyinSortName, pinyin_sort_name)
            .value(EntCol::DateModified, Expr::current_timestamp())
            .and_where(EntCol::Id.eq(entity_id))
            .take();
        tx.execute(&update).await.map_err(orm_err)?;

        let (mode, outcome) = if coords_changed {
            (
                KeySyncMode::Reidentify,
                EpisodeStructureUpdate::IdentityReset,
            )
        } else {
            (KeySyncMode::Enrich, EpisodeStructureUpdate::LabelsOnly)
        };
        sync_locked_entities_user_data_keys_orm(&tx, &[entity_id], &KeySyncExtra::default(), mode)
            .await?;
        tx.commit().await.map_err(orm_err)?;
        return Ok(outcome);
    }

    Err(AppError::InternalError(
        "Episode version membership changed repeatedly while updating hierarchy structure".into(),
    ))
}
