use sea_orm::{DatabaseTransaction, DerivePartialModel};

use super::*;
use crate::repo::items::version_locks::{
    clear_entity_provider_identity_tx, create_provisional_entity, lock_version_families,
    move_presentation_to_entity, pin_library_key_share, required_entity_id_for_version_tx,
    split_version_into_singleton_presentation, version_scope,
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
    browse_parent_id: Option<i64>,
    tv_parent_id: Option<i64>,
    index_number: Option<i32>,
    observed_season_number: Option<i32>,
    name: String,
    original_title: Option<String>,
    sort_name: Option<String>,
    extra_data: JsonValue,
}

/// Detach only the edited file. If it already has a singleton presentation,
/// keep that presentation and move it off the shared entity.
async fn detach_episode(
    tx: &DatabaseTransaction,
    id: i64,
    presentation_id: i64,
    entity_id: i64,
    siblings: &[(i64, i64)],
) -> DbResult<i64> {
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

/// Resolve the complete hierarchy under the same locks used by metadata
/// correction and version moves. An identity change affects one file.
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
) -> DbResult<EpisodeStructureUpdate> {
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

        let (presentation_id, library_id, _, _) = version_scope(&tx, id).await?;
        let series = series_providers(&tx, Some(series_id)).await?;
        if let Some(ids) = series.as_ref() {
            lock_udk_scopes_advisory_orm(
                &tx,
                &user_data_key::cross_library_scopes_for_provider_ids("Series", ids),
            )
            .await?;
        }
        pin_library_key_share(&tx, library_id).await?;
        let rows = lock_version_families(&tx, &[id], &[parent_id, series_id, season_id]).await?;
        let entity_id = required_entity_id_for_version_tx(&tx, id).await?;
        let siblings: Vec<_> = rows
            .iter()
            .filter(|v| v.entity_id == entity_id)
            .map(|v| (v.id, v.presentation_id))
            .collect();
        if !siblings.contains(&(id, presentation_id))
            || series != series_providers(&tx, Some(series_id)).await?
        {
            tx.rollback().await.map_err(orm_err)?;
            continue;
        }
        let parents = resolve_parents(
            &tx,
            library_id,
            "Episode",
            Some(parent_id),
            Some(series_id),
            Some(season_id),
        )
        .await?;
        if parents.browse.is_some() {
            return Err(DbError::ValidationError(
                "The episode browse parent must be its season".into(),
            ));
        }
        let current = MediaEntities::find_by_id(entity_id)
            .into_partial_model::<EpisodeQueryRow>()
            .one(&tx)
            .await
            .map_err(orm_err)?
            .ok_or_else(|| orm_err(DbErr::RecordNotFound("episode entity".into())))?;
        let coords_changed = current.r#type != "Episode"
            || current.browse_parent_id != parents.browse
            || current.tv_parent_id != parents.tv
            || current.index_number != index_number
            || current.observed_season_number != parent_index_number;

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
            .value(EntCol::BrowseParentId, parents.browse)
            .value(EntCol::TvParentId, parents.tv)
            .value(EntCol::TvParentType, parents.kind)
            .value(EntCol::IndexNumber, index_number)
            .value(EntCol::ObservedSeasonNumber, parent_index_number)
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

    Err(DbError::InternalError(
        "Episode version membership changed repeatedly while updating hierarchy structure".into(),
    ))
}
