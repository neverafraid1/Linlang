use emby_core::metadata_fields::field_locked;
use sea_orm::{Condition, DatabaseTransaction, DerivePartialModel, JoinType};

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
    tv_parent_type: Option<String>,
    index_number: Option<i32>,
    index_number_end: Option<i32>,
    observed_season_number: Option<i32>,
    name: String,
    original_title: Option<String>,
    sort_name: Option<String>,
    is_locked: bool,
    locked_fields: JsonValue,
    extra_data: JsonValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EpisodeCurrentState {
    item_type: String,
    tv_parent_id: Option<i64>,
    tv_parent_type: Option<String>,
    index_number: Option<i32>,
    index_number_end: Option<i32>,
    observed_season_number: Option<i32>,
    parent_season_index: Option<i32>,
    is_locked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EpisodeIncomingState {
    tv_parent_id: Option<i64>,
    tv_parent_type: Option<&'static str>,
    index_number: Option<i32>,
    index_number_end: Option<i32>,
    observed_season_number: Option<i32>,
    target_season_index: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EpisodeReconcilePlan {
    coords_changed: bool,
    apply_labels: bool,
    backfill_observed_season: Option<i32>,
    next_type: String,
    next_tv_parent_id: Option<i64>,
    next_tv_parent_type: Option<String>,
    next_index_number: Option<i32>,
    next_index_number_end: Option<i32>,
    next_observed_season_number: Option<i32>,
}

fn plan_episode_reconcile(
    current: &EpisodeCurrentState,
    locked_fields: &[String],
    incoming: &EpisodeIncomingState,
) -> EpisodeReconcilePlan {
    let index_locked = current.is_locked || field_locked(locked_fields, "IndexNumber");
    let parent_index_locked = current.is_locked || field_locked(locked_fields, "ParentIndexNumber");
    let provider_ids_locked = current.is_locked || field_locked(locked_fields, "ProviderIds");

    let current_effective_season = current
        .parent_season_index
        .or(current.observed_season_number);
    let incoming_effective_season = incoming
        .target_season_index
        .or(incoming.observed_season_number);

    let next_type = if current.is_locked {
        current.item_type.clone()
    } else {
        "Episode".to_owned()
    };
    let (next_tv_parent_id, next_tv_parent_type) = if parent_index_locked {
        (current.tv_parent_id, current.tv_parent_type.clone())
    } else {
        (
            incoming.tv_parent_id,
            incoming.tv_parent_type.map(str::to_owned),
        )
    };
    let (next_index_number, next_index_number_end) = if index_locked {
        (current.index_number, current.index_number_end)
    } else {
        (incoming.index_number, incoming.index_number_end)
    };
    let next_effective_season = if parent_index_locked {
        current_effective_season
    } else {
        incoming_effective_season
    };
    let next_observed_season_number = if parent_index_locked {
        current.observed_season_number
    } else {
        incoming.observed_season_number
    };

    let wants_identity_change = next_type != current.item_type
        || next_tv_parent_id != current.tv_parent_id
        || next_tv_parent_type != current.tv_parent_type
        || next_index_number != current.index_number
        || next_index_number_end != current.index_number_end
        || next_effective_season != current_effective_season;

    if wants_identity_change && provider_ids_locked {
        let parents_match = current.tv_parent_id == incoming.tv_parent_id
            && current.tv_parent_type.as_deref() == incoming.tv_parent_type;
        let backfill_observed_season = (!parent_index_locked
            && parents_match
            && current.observed_season_number.is_none()
            && current_effective_season == incoming.observed_season_number)
            .then_some(incoming.observed_season_number)
            .flatten();
        return EpisodeReconcilePlan {
            coords_changed: false,
            apply_labels: parents_match,
            backfill_observed_season,
            next_type: current.item_type.clone(),
            next_tv_parent_id: current.tv_parent_id,
            next_tv_parent_type: current.tv_parent_type.clone(),
            next_index_number: current.index_number,
            next_index_number_end: current.index_number_end,
            next_observed_season_number: backfill_observed_season
                .or(current.observed_season_number),
        };
    }

    let parents_match = next_tv_parent_id == incoming.tv_parent_id
        && next_tv_parent_type.as_deref() == incoming.tv_parent_type;
    let backfill_observed_season = (!wants_identity_change
        && !parent_index_locked
        && parents_match
        && current.observed_season_number.is_none()
        && current_effective_season == incoming.observed_season_number)
        .then_some(incoming.observed_season_number)
        .flatten();
    EpisodeReconcilePlan {
        coords_changed: wants_identity_change,
        apply_labels: parents_match,
        backfill_observed_season,
        next_type,
        next_tv_parent_id,
        next_tv_parent_type,
        next_index_number,
        next_index_number_end,
        next_observed_season_number: if wants_identity_change {
            next_observed_season_number
        } else {
            backfill_observed_season.or(current.observed_season_number)
        },
    }
}

enum PathCollisionAction {
    Preserve(Option<String>),
    Retry,
    Propagate,
}

async fn resolve_synthetic_path_collision(
    tx: &DatabaseTransaction,
    id: i64,
    path: &str,
    can_retry: bool,
) -> DbResult<PathCollisionAction> {
    let Some((entity_id, library_id, existing_path)) = MediaVersions::find_by_id(id)
        .select_only()
        .columns([VerCol::EntityId, VerCol::LibraryId, VerCol::Path])
        .into_tuple::<(i64, i64, Option<String>)>()
        .one(tx)
        .await
        .map_err(orm_err)?
    else {
        return Ok(PathCollisionAction::Preserve(None));
    };
    match insertion::path_occupant_entity(tx, library_id, path).await? {
        Some(occupant) if occupant != entity_id => {
            tracing::debug!(
                version_id = id,
                entity_id,
                occupant_entity_id = occupant,
                path,
                "Synthetic container path update occupied by another entity; preserving existing path"
            );
            Ok(PathCollisionAction::Preserve(existing_path))
        }
        None if can_retry => Ok(PathCollisionAction::Retry),
        _ => Ok(PathCollisionAction::Propagate),
    }
}

impl MediaItemInsert {
    /// Bind a synthetic container version to `path`. If `media_versions_library_path_unique`
    /// (`23505`) fires because a DIFFERENT entity occupies `(library_id, path)`, preserve
    /// the version's existing stored path and return `(existing_path, false)` without
    /// swallowing any unrelated unique constraint violations.
    pub async fn update_synthetic_version_path(
        pool: &PgPool,
        id: i64,
        path: &str,
    ) -> DbResult<(Option<String>, bool)> {
        let tx = orm_db(pool).begin().await.map_err(orm_err)?;
        for attempt in 0..2 {
            let sp = tx.begin().await.map_err(orm_err)?;
            let updated = MediaVersions::update_many()
                .col_expr(VerCol::Path, Expr::val(path))
                .col_expr(VerCol::DateModified, Expr::current_timestamp())
                .filter(VerCol::Id.eq(id))
                .filter(VerCol::IsSynthetic.eq(true))
                .filter(
                    Condition::any()
                        .add(VerCol::Path.is_null())
                        .add(VerCol::Path.ne(path)),
                )
                .exec(&sp)
                .await
                .map_err(orm_err);
            match updated {
                Ok(res) => {
                    sp.commit().await.map_err(orm_err)?;
                    if res.rows_affected > 0 {
                        tx.commit().await.map_err(orm_err)?;
                        return Ok((Some(path.to_owned()), true));
                    }
                    let existing_path = MediaVersions::find_by_id(id)
                        .select_only()
                        .column(VerCol::Path)
                        .into_tuple::<Option<String>>()
                        .one(&tx)
                        .await
                        .map_err(orm_err)?
                        .flatten();
                    tx.commit().await.map_err(orm_err)?;
                    return Ok((existing_path, false));
                }
                Err(err) if insertion::is_library_path_unique_violation(&err) => {
                    sp.rollback().await.map_err(orm_err)?;
                    match resolve_synthetic_path_collision(&tx, id, path, attempt == 0).await? {
                        PathCollisionAction::Preserve(existing_path) => {
                            tx.commit().await.map_err(orm_err)?;
                            return Ok((existing_path, false));
                        }
                        PathCollisionAction::Retry => continue,
                        PathCollisionAction::Propagate => {
                            tx.rollback().await.map_err(orm_err)?;
                            return Err(err);
                        }
                    }
                }
                Err(err) => {
                    sp.rollback().await.map_err(orm_err)?;
                    tx.rollback().await.map_err(orm_err)?;
                    return Err(err);
                }
            }
        }
        tx.rollback().await.map_err(orm_err)?;
        Err(DbError::Conflict(
            "Synthetic container path occupation changed repeatedly while updating".into(),
        ))
    }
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

pub struct ScannedEpisode {
    pub series_id: i64,
    pub season_id: i64,
    pub index_number: Option<i32>,
    pub index_number_end: Option<i32>,
    pub parent_index_number: Option<i32>,
    pub managed_extra_patch: JsonValue,
}

impl ScannedEpisode {
    pub(super) fn differs_from(&self, row: &super::super::ScannerMediaItemRow) -> bool {
        let normalized_end =
            insertion::normalized_episode_end("Episode", self.index_number, self.index_number_end);
        row.series_id != Some(self.series_id)
            || row.season_id != Some(self.season_id)
            || row.index_number != self.index_number
            || row.index_number_end != normalized_end
            || row.parent_index_number != self.parent_index_number
            // Imported labels opt into parent-title search. A rename is not
            // a change to any of the files we are reconciling.
            || ["SeriesName", "SeasonName"].iter().any(|key| {
                row.extra_data.get(key).and_then(JsonValue::as_str).is_none_or(str::is_empty)
                    && self.managed_extra_patch.get(key).and_then(JsonValue::as_str).is_some_and(|s| !s.is_empty())
            })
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
    let episode = ScannedEpisode {
        series_id,
        season_id,
        index_number,
        index_number_end: None,
        parent_index_number,
        managed_extra_patch: managed_extra_patch.clone(),
    };
    Ok(apply_episode(&orm_db(pool), id, parent_id, episode, None)
        .await?
        .unwrap_or(EpisodeStructureUpdate::Unchanged))
}

const MANAGED_HIERARCHY_KEYS: [&str; 2] = ["SeriesName", "SeasonName"];

async fn current_episode_season_target(
    tx: &DatabaseTransaction,
    version_id: i64,
) -> DbResult<Option<(i64, Option<i64>)>> {
    let query = Query::select()
        .column(("season", EntCol::Id))
        .column(("season", EntCol::PrimaryVersionId))
        .from(MediaVersions)
        .inner_join(
            MediaEntities,
            Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)),
        )
        .join_as(
            JoinType::InnerJoin,
            MediaEntities,
            "season",
            Expr::col(("season", EntCol::Id))
                .equals((MediaEntities, EntCol::TvParentId))
                .and(Expr::col((MediaEntities, EntCol::TvParentType)).eq("Season")),
        )
        .and_where(Expr::col((MediaVersions, VerCol::Id)).eq(version_id))
        .take();
    crate::orm::fetch_optional_value(tx, &query).await
}

async fn season_index_number(
    tx: &DatabaseTransaction,
    tv_parent_id: Option<i64>,
    tv_parent_type: Option<&str>,
) -> DbResult<Option<i32>> {
    let (Some(season_entity_id), Some("Season")) = (tv_parent_id, tv_parent_type) else {
        return Ok(None);
    };
    Ok(MediaEntities::find_by_id(season_entity_id)
        .select_only()
        .column(EntCol::IndexNumber)
        .into_tuple::<Option<i32>>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .flatten())
}

async fn apply_non_reset_episode_update(
    tx: &DatabaseTransaction,
    entity_id: i64,
    current: &EpisodeQueryRow,
    plan: &EpisodeReconcilePlan,
    patch: &JsonValue,
) -> DbResult<EpisodeStructureUpdate> {
    let mut update = Query::update();
    update.table(MediaEntities);
    let mut changed = false;

    if plan.apply_labels {
        let extra_data =
            merge_entity_extra_data(&current.extra_data, Some(patch), &MANAGED_HIERARCHY_KEYS);
        if current.extra_data != extra_data {
            update.value(EntCol::ExtraData, extra_data);
            changed = true;
        }
    }
    if let Some(season_num) = plan.backfill_observed_season {
        update.value(EntCol::ObservedSeasonNumber, season_num);
        changed = true;
    }
    if !changed {
        return Ok(EpisodeStructureUpdate::Unchanged);
    }
    update
        .value(EntCol::DateModified, Expr::cust(NEXT_MODIFIED))
        .and_where(EntCol::Id.eq(entity_id));
    tx.execute(&update).await.map_err(orm_err)?;
    Ok(EpisodeStructureUpdate::LabelsOnly)
}

/// Extract the subset of source `locked_fields` governing TV episode
/// coordinates (`IndexNumber` / `ParentIndexNumber` and any aliases matched by
/// `field_locked` such as `Episode` or `Season`), excluding unrelated manual
/// field locks and `ProviderIds`.
fn detached_coordinate_locks(locked_fields: &[String]) -> Vec<String> {
    locked_fields
        .iter()
        .filter(|entry| {
            let single = std::slice::from_ref(*entry);
            field_locked(single, "IndexNumber") || field_locked(single, "ParentIndexNumber")
        })
        .cloned()
        .collect()
}

#[allow(clippy::too_many_arguments)]
async fn apply_episode_identity_reset(
    tx: &DatabaseTransaction,
    id: i64,
    presentation_id: i64,
    entity_id: i64,
    siblings: &[(i64, i64)],
    current: &EpisodeQueryRow,
    locked_fields: &[String],
    plan: &EpisodeReconcilePlan,
    patch: &JsonValue,
) -> DbResult<()> {
    let (entity_id, base_extra, original_title, detached_locks) = if siblings.len() > 1 {
        let detached = detach_episode(tx, id, presentation_id, entity_id, siblings).await?;
        let coord_locks = detached_coordinate_locks(locked_fields);
        let persisted_locks = (!coord_locks.is_empty()).then(|| serde_json::json!(coord_locks));
        (detached, &JsonValue::Null, None, persisted_locks)
    } else {
        clear_entity_provider_identity_tx(tx, entity_id).await?;
        (
            entity_id,
            &current.extra_data,
            current.original_title.as_deref(),
            None,
        )
    };
    let extra_data = if plan.apply_labels {
        merge_entity_extra_data(base_extra, Some(patch), &MANAGED_HIERARCHY_KEYS)
    } else if base_extra.is_object() {
        base_extra.clone()
    } else {
        serde_json::json!({})
    };
    let (search_text, pinyin_sort_name) = entity_search_and_sort_keys(
        &current.name,
        original_title,
        current.sort_name.as_deref(),
        &extra_data,
    );
    let mut update = Query::update();
    update
        .table(MediaEntities)
        .value(EntCol::Type, plan.next_type.clone())
        // An explicit browsing location is independent of TV coordinates.
        .value(EntCol::BrowseParentId, current.browse_parent_id)
        .value(EntCol::TvParentId, plan.next_tv_parent_id)
        .value(EntCol::TvParentType, plan.next_tv_parent_type.clone())
        .value(EntCol::IndexNumber, plan.next_index_number)
        .value(EntCol::IndexNumberEnd, plan.next_index_number_end)
        .value(
            EntCol::ObservedSeasonNumber,
            plan.next_observed_season_number,
        )
        .value(EntCol::ExtraData, extra_data)
        .value(EntCol::SearchText, search_text)
        .value(EntCol::PinyinSortName, pinyin_sort_name)
        .value(EntCol::DateModified, Expr::cust(NEXT_MODIFIED))
        .and_where(EntCol::Id.eq(entity_id));
    if let Some(detached_locks) = detached_locks {
        update.value(EntCol::LockedFields, detached_locks);
    }
    tx.execute(&update).await.map_err(orm_err)?;

    sync_locked_entities_user_data_keys_orm(
        tx,
        &[entity_id],
        &KeySyncExtra::default(),
        KeySyncMode::Reidentify,
    )
    .await
}

enum EpisodeAttempt {
    Retry,
    Done(Option<EpisodeStructureUpdate>),
}

#[allow(clippy::too_many_arguments)]
async fn apply_episode_attempt(
    tx: &DatabaseTransaction,
    id: i64,
    parent_id: i64,
    series_id: i64,
    season_id: i64,
    index_number: Option<i32>,
    normalized_end: Option<i32>,
    parent_index_number: Option<i32>,
    patch: &JsonValue,
    observed: Option<&super::super::ScannerMediaItemRow>,
) -> DbResult<EpisodeAttempt> {
    let version = MediaVersions::find_by_id(id)
        .select_only()
        .column(VerCol::Id)
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)?;
    if version.is_none() {
        return Ok(EpisodeAttempt::Done(None));
    }

    let (presentation_id, library_id, _, _) = version_scope(tx, id).await?;
    let series = series_providers(tx, Some(series_id)).await?;
    if let Some(ids) = series.as_ref() {
        lock_udk_scopes_advisory_orm(
            tx,
            &user_data_key::cross_library_scopes_for_provider_ids("Series", ids),
        )
        .await?;
    }
    pin_library_key_share(tx, library_id).await?;
    let optimistic_season = current_episode_season_target(tx, id).await?;
    let mut parent_lock_versions = vec![parent_id, series_id, season_id];
    if let Some((_, Some(cur_season_ver_id))) = optimistic_season {
        parent_lock_versions.push(cur_season_ver_id);
    }
    let rows = lock_version_families(tx, &[id], &parent_lock_versions).await?;
    let entity_id = required_entity_id_for_version_tx(tx, id).await?;
    if let Some(seen) = observed
        && !seen.matches_source(tx, entity_id).await?
    {
        return Ok(EpisodeAttempt::Done(None));
    }
    let siblings: Vec<_> = rows
        .iter()
        .filter(|v| v.entity_id == entity_id)
        .map(|v| (v.id, v.presentation_id))
        .collect();
    if !siblings.contains(&(id, presentation_id))
        || series != series_providers(tx, Some(series_id)).await?
    {
        return Ok(EpisodeAttempt::Retry);
    }
    let parents = resolve_parents(
        tx,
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
        .one(tx)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("episode entity".into())))?;
    if current.tv_parent_type.as_deref() == Some("Season")
        && let Some(cur_season_ent_id) = current.tv_parent_id
        && optimistic_season != Some((cur_season_ent_id, None))
        && !rows.iter().any(|v| v.entity_id == cur_season_ent_id)
    {
        return Ok(EpisodeAttempt::Retry);
    }

    // Fail-Closed decode of persisted lock fields after locking the row.
    let locked_fields = decode_locked_fields(&current.locked_fields)?;
    let parent_season_index =
        season_index_number(tx, current.tv_parent_id, current.tv_parent_type.as_deref()).await?;
    let target_season_index = if parents.tv == current.tv_parent_id
        && parents.kind == current.tv_parent_type.as_deref()
    {
        parent_season_index
    } else {
        season_index_number(tx, parents.tv, parents.kind).await?
    };
    let plan = plan_episode_reconcile(
        &EpisodeCurrentState {
            item_type: current.r#type.clone(),
            tv_parent_id: current.tv_parent_id,
            tv_parent_type: current.tv_parent_type.clone(),
            index_number: current.index_number,
            index_number_end: current.index_number_end,
            observed_season_number: current.observed_season_number,
            parent_season_index,
            is_locked: current.is_locked,
        },
        &locked_fields,
        &EpisodeIncomingState {
            tv_parent_id: parents.tv,
            tv_parent_type: parents.kind,
            index_number,
            index_number_end: normalized_end,
            observed_season_number: parent_index_number,
            target_season_index,
        },
    );
    if !plan.coords_changed {
        let outcome = apply_non_reset_episode_update(tx, entity_id, &current, &plan, patch).await?;
        return Ok(EpisodeAttempt::Done(Some(outcome)));
    }

    apply_episode_identity_reset(
        tx,
        id,
        presentation_id,
        entity_id,
        &siblings,
        &current,
        &locked_fields,
        &plan,
        patch,
    )
    .await?;
    Ok(EpisodeAttempt::Done(Some(
        EpisodeStructureUpdate::IdentityReset,
    )))
}

pub(super) async fn apply_episode(
    db: &impl TransactionTrait<Transaction = DatabaseTransaction>,
    id: i64,
    parent_id: i64,
    episode: ScannedEpisode,
    observed: Option<&super::super::ScannerMediaItemRow>,
) -> DbResult<Option<EpisodeStructureUpdate>> {
    let ScannedEpisode {
        series_id,
        season_id,
        index_number,
        index_number_end,
        parent_index_number,
        managed_extra_patch,
    } = episode;
    let normalized_end =
        insertion::normalized_episode_end("Episode", index_number, index_number_end);
    let patch = JsonValue::Object(
        MANAGED_HIERARCHY_KEYS
            .into_iter()
            .filter_map(|key| Some((key.to_owned(), managed_extra_patch.get(key)?.clone())))
            .collect(),
    );

    for _ in 0..4 {
        let tx = db.begin().await.map_err(orm_err)?;
        match apply_episode_attempt(
            &tx,
            id,
            parent_id,
            series_id,
            season_id,
            index_number,
            normalized_end,
            parent_index_number,
            &patch,
            observed,
        )
        .await?
        {
            EpisodeAttempt::Retry => tx.rollback().await.map_err(orm_err)?,
            EpisodeAttempt::Done(Some(outcome)) => {
                tx.commit().await.map_err(orm_err)?;
                return Ok(Some(outcome));
            }
            EpisodeAttempt::Done(None) => {
                tx.rollback().await.map_err(orm_err)?;
                return Ok(None);
            }
        }
    }

    Err(DbError::InternalError(
        "Episode version membership changed repeatedly while updating hierarchy structure".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_current() -> EpisodeCurrentState {
        EpisodeCurrentState {
            item_type: "Episode".into(),
            tv_parent_id: Some(10),
            tv_parent_type: Some("Season".into()),
            index_number: Some(1),
            index_number_end: None,
            observed_season_number: Some(1),
            parent_season_index: Some(1),
            is_locked: false,
        }
    }

    fn sample_incoming() -> EpisodeIncomingState {
        EpisodeIncomingState {
            tv_parent_id: Some(10),
            tv_parent_type: Some("Season"),
            index_number: Some(1),
            index_number_end: None,
            observed_season_number: Some(1),
            target_season_index: Some(1),
        }
    }

    #[test]
    fn is_locked_protects_coordinates_without_triggering_reset() {
        let mut current = sample_current();
        current.is_locked = true;
        let incoming = EpisodeIncomingState {
            tv_parent_id: Some(20),
            tv_parent_type: Some("Season"),
            index_number: Some(5),
            index_number_end: Some(6),
            observed_season_number: Some(2),
            target_season_index: Some(2),
        };
        let plan = plan_episode_reconcile(&current, &[], &incoming);
        assert!(!plan.coords_changed);
        assert!(!plan.apply_labels);
        assert_eq!(plan.backfill_observed_season, None);
        assert_eq!(plan.next_tv_parent_id, Some(10));
        assert_eq!(plan.next_index_number, Some(1));
        assert_eq!(plan.next_index_number_end, None);
        assert_eq!(plan.next_observed_season_number, Some(1));

        // Same parent on locked item still allows missing managed labels.
        let same_parent = plan_episode_reconcile(&current, &[], &sample_incoming());
        assert!(!same_parent.coords_changed);
        assert!(same_parent.apply_labels);
    }

    #[test]
    fn index_number_lock_protects_both_start_and_end_and_locked_null() {
        let mut current = sample_current();
        current.index_number = Some(1);
        current.index_number_end = Some(2);
        let mut incoming = sample_incoming();
        incoming.index_number = Some(3);
        incoming.index_number_end = Some(4);
        let locks = vec!["IndexNumber".into()];
        let plan = plan_episode_reconcile(&current, &locks, &incoming);
        assert!(!plan.coords_changed);
        assert_eq!(plan.next_index_number, Some(1));
        assert_eq!(plan.next_index_number_end, Some(2));

        // Locked NULL stays NULL.
        current.index_number = None;
        current.index_number_end = None;
        let null_plan = plan_episode_reconcile(&current, &["Episode".into()], &incoming);
        assert!(!null_plan.coords_changed);
        assert_eq!(null_plan.next_index_number, None);
        assert_eq!(null_plan.next_index_number_end, None);
    }

    #[test]
    fn parent_index_number_lock_protects_season_and_parent_reassignment() {
        let mut current = sample_current();
        let incoming = EpisodeIncomingState {
            tv_parent_id: Some(20),
            tv_parent_type: Some("Season"),
            index_number: Some(1),
            index_number_end: None,
            observed_season_number: Some(2),
            target_season_index: Some(2),
        };
        let locks = vec!["ParentIndexNumber".into()];
        let plan = plan_episode_reconcile(&current, &locks, &incoming);
        assert!(!plan.coords_changed);
        assert!(!plan.apply_labels);
        assert_eq!(plan.next_tv_parent_id, Some(10));
        assert_eq!(plan.next_observed_season_number, Some(1));

        // Locked NULL observed_season_number stays NULL even when effective season matches.
        current.observed_season_number = None;
        let null_plan = plan_episode_reconcile(&current, &locks, &sample_incoming());
        assert!(!null_plan.coords_changed);
        assert_eq!(null_plan.backfill_observed_season, None);
        assert_eq!(null_plan.next_observed_season_number, None);
    }

    #[test]
    fn unlocked_null_observed_season_backfills_without_identity_reset_when_effective_season_matches()
     {
        let mut current = sample_current();
        current.observed_season_number = None;
        current.parent_season_index = Some(1);
        let plan = plan_episode_reconcile(&current, &[], &sample_incoming());
        assert!(!plan.coords_changed);
        assert!(plan.apply_labels);
        assert_eq!(plan.backfill_observed_season, Some(1));
        assert_eq!(plan.next_observed_season_number, Some(1));
    }

    #[test]
    fn unlocked_same_season_number_under_different_parent_still_detects_move() {
        let current = sample_current();
        let mut incoming = sample_incoming();
        incoming.tv_parent_id = Some(99);
        let plan = plan_episode_reconcile(&current, &[], &incoming);
        assert!(plan.coords_changed);
        assert!(plan.apply_labels);
        assert_eq!(plan.next_tv_parent_id, Some(99));
    }

    #[test]
    fn provider_ids_lock_prevents_coordinate_changes_from_clearing_provider_identity() {
        let current = sample_current();
        let mut incoming = sample_incoming();
        incoming.index_number = Some(9);
        for lock in ["ProviderIds", "tmdbid", "uniqueid"] {
            let plan = plan_episode_reconcile(&current, &[lock.into()], &incoming);
            assert!(!plan.coords_changed, "{lock}");
            assert_eq!(plan.next_index_number, Some(1), "{lock}");
            assert_eq!(plan.next_tv_parent_id, Some(10), "{lock}");
        }
    }

    #[test]
    fn decode_locked_fields_fails_closed_on_malformed_json() {
        assert!(decode_locked_fields(&json!(["IndexNumber"])).is_ok());
        for bad in [json!(null), json!("IndexNumber"), json!({}), json!([42])] {
            assert!(decode_locked_fields(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn detached_coordinate_locks_preserve_only_coordinate_aliases_across_second_scan() {
        let source_locks = vec![
            "Name".into(),
            "Overview".into(),
            "Episode".into(),
            "ProviderIds".into(),
            "tmdbid".into(),
            "ParentIndexNumber".into(),
            "Genres".into(),
        ];
        let detached = detached_coordinate_locks(&source_locks);
        assert_eq!(
            detached,
            vec!["Episode".to_owned(), "ParentIndexNumber".to_owned()]
        );

        // Simulate a partially locked multi-version episode whose IndexNumber is locked
        // via the "Episode" alias while its season parent moves on scan 1 -> detaches with
        // only coordinate locks copied, so scan 2 keeps the locked episode coordinate.
        let source_partial_locks = vec!["Name".into(), "Episode".into(), "Overview".into()];
        let initial = EpisodeCurrentState {
            index_number: Some(5),
            ..sample_current()
        };
        let moved_incoming = EpisodeIncomingState {
            tv_parent_id: Some(20),
            tv_parent_type: Some("Season"),
            index_number: Some(9),
            index_number_end: None,
            observed_season_number: Some(2),
            target_season_index: Some(2),
        };
        let first_scan = plan_episode_reconcile(&initial, &source_partial_locks, &moved_incoming);
        assert!(first_scan.coords_changed);
        assert_eq!(first_scan.next_tv_parent_id, Some(20));
        assert_eq!(first_scan.next_index_number, Some(5));

        let provisional_locks = detached_coordinate_locks(&source_partial_locks);
        assert_eq!(provisional_locks, vec!["Episode".to_owned()]);
        let detached_state = EpisodeCurrentState {
            item_type: first_scan.next_type,
            tv_parent_id: first_scan.next_tv_parent_id,
            tv_parent_type: first_scan.next_tv_parent_type,
            index_number: first_scan.next_index_number,
            index_number_end: first_scan.next_index_number_end,
            observed_season_number: first_scan.next_observed_season_number,
            parent_season_index: moved_incoming.target_season_index,
            is_locked: false,
        };
        let second_scan =
            plan_episode_reconcile(&detached_state, &provisional_locks, &moved_incoming);
        assert!(
            !second_scan.coords_changed,
            "second scan must keep locked episode coordinate without re-triggering reset"
        );
        assert_eq!(second_scan.next_index_number, Some(5));
        assert_eq!(second_scan.next_tv_parent_id, Some(20));
    }
}
