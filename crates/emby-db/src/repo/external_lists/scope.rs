//! Resolve Emby version IDs to stable item IDs before taking the collection
//! and list locks. Source selection and pin order are independent relations.

use super::*;
use crate::{
    DbError,
    entities::{external_list_pins as pins, external_list_sources as sources, libraries},
    repo::user_data_key::lock_version_entity_ids_orm,
};
use sea_orm::{DatabaseTransaction, sea_query::OnConflict};

#[derive(FromQueryResult)]
pub(super) struct ListSnapshot {
    #[sea_orm(nested)]
    pub model: external_lists::Model,
    pub source_library_ids: Option<Vec<i64>>,
    pub pinned_item_ids: Vec<i64>,
}

// NULL is exclusively the explicit all-visible scope. ARRAY(SELECT ...) keeps
// an empty selection empty, even when the last source no longer exists.
pub(super) fn source_ids() -> Expr {
    Expr::cust(
        "CASE WHEN external_lists.source_scope = 'all_visible' THEN NULL::bigint[]
        ELSE ARRAY(SELECT s.library_id FROM external_list_sources s
                   WHERE s.list_id=external_lists.id ORDER BY s.library_id) END",
    )
}

pub(super) fn pin_ids() -> Expr {
    Expr::cust("ARRAY(SELECT e.primary_version_id FROM external_list_pins p
             JOIN media_entities e ON e.id=p.entity_id
             WHERE p.list_id=external_lists.id AND e.primary_version_id IS NOT NULL ORDER BY p.position)")
}

pub(super) fn list_query() -> Select<ExternalLists> {
    ExternalLists::find()
        .column_as(source_ids(), "source_library_ids")
        .column_as(pin_ids(), "pinned_item_ids")
}

pub(super) async fn load(
    conn: &impl ConnectionTrait,
    id: i64,
) -> DbResult<Option<ExternalListRow>> {
    list_query()
        .filter(Col::Id.eq(id))
        .into_model::<ListSnapshot>()
        .one(conn)
        .await
        .map_err(orm_err)?
        .map(list_row)
        .transpose()
}

pub(super) struct ListScope {
    sources: Option<Vec<i64>>,
    pins: Vec<i64>,
}

impl ListScope {
    pub(super) fn mode(&self) -> String {
        if self.sources.is_none() {
            "all_visible".into()
        } else {
            "selected".into()
        }
    }

    pub(super) async fn resolve(
        tx: &DatabaseTransaction,
        sources: Option<&[i64]>,
        pins: &[i64],
        members: &[i64],
    ) -> DbResult<Self> {
        let sources = sources.map(|input| {
            let mut ids = input.to_vec();
            ids.sort_unstable();
            ids.dedup();
            ids
        });
        if let Some(ids) = sources.as_ref().filter(|ids| !ids.is_empty()) {
            let selected = libraries::Entity::find()
                .select_only()
                .column(libraries::Column::Id)
                .filter(col_eq_any(libraries::Column::Id, ids.clone()))
                .filter(libraries::Column::Kind.eq("physical"))
                .order_by_asc(libraries::Column::Id)
                .lock(sea_orm::sea_query::LockType::KeyShare)
                .into_tuple::<i64>()
                .all(tx)
                .await
                .map_err(orm_err)?;
            if selected != *ids {
                return Err(DbError::ValidationError(
                    "Sources must be existing physical libraries".into(),
                ));
            }
        }
        if pins.is_empty() {
            return Ok(Self {
                sources,
                pins: Vec::new(),
            });
        }
        let requested = pins.iter().chain(members).copied().collect::<Vec<_>>();
        let owners = lock_version_entity_ids_orm(tx, &requested)
            .await?
            .into_iter()
            .collect::<HashMap<_, _>>();
        let mut seen = HashSet::new();
        let mut entities = Vec::new();
        for pin in pins {
            let &entity = owners
                .get(pin)
                .ok_or_else(|| DbError::ValidationError(format!("Unknown pinned item {pin}")))?;
            if seen.insert(entity) {
                entities.push(entity);
            }
        }
        let rows = MediaEntities::find()
            .select_only()
            .columns([EntCol::Id, EntCol::Type, EntCol::LibraryId])
            .filter(col_eq_any(EntCol::Id, entities.clone()))
            .filter(EntCol::PrimaryVersionId.is_not_null())
            .into_tuple::<(i64, String, i64)>()
            .all(tx)
            .await
            .map_err(orm_err)?;
        if rows.len() != entities.len() {
            return Err(DbError::ValidationError(
                "Pinned items must belong to a source library".into(),
            ));
        }
        if rows
            .iter()
            .any(|(_, media_type, _)| !matches!(media_type.as_str(), "Movie" | "Series"))
        {
            return Err(DbError::ValidationError(
                "Pinned items must be Movie or Series".into(),
            ));
        }
        if let Some(selected) = &sources
            && rows
                .iter()
                .any(|(_, _, library_id)| selected.binary_search(library_id).is_err())
        {
            return Err(DbError::ValidationError(
                "Pinned items must belong to a source library".into(),
            ));
        }
        Ok(Self {
            sources,
            pins: entities,
        })
    }

    pub(super) async fn save(
        &self,
        tx: &DatabaseTransaction,
        list_id: i64,
        edit: Option<(&ExternalListRow, &[i64])>,
    ) -> DbResult<bool> {
        // Both source arrays are sorted and unique. Only write the difference.
        let old = edit
            .and_then(|(row, _)| row.source_library_ids.as_deref())
            .unwrap_or_default();
        let new = self.sources.as_deref().unwrap_or_default();
        let mut changed = old != new;
        if changed {
            let removed = old
                .iter()
                .copied()
                .filter(|id| new.binary_search(id).is_err())
                .collect::<Vec<_>>();
            if !removed.is_empty() {
                sources::Entity::delete_many()
                    .filter(sources::Column::ListId.eq(list_id))
                    .filter(col_eq_any(sources::Column::LibraryId, removed))
                    .exec(tx)
                    .await
                    .map_err(orm_err)?;
            }
            let mut added = new
                .iter()
                .copied()
                .filter(|id| old.binary_search(id).is_err())
                .peekable();
            if added.peek().is_some() {
                sources::Entity::insert_many(added.map(|library_id| sources::ActiveModel {
                    list_id: Set(list_id),
                    library_id: Set(library_id),
                }))
                .exec_without_returning(tx)
                .await
                .map_err(orm_err)?;
            }
        }
        if let Some((row, requested)) = edit {
            if row.pinned_item_ids == requested {
                return Ok(changed);
            }
            let removed = pins::Entity::delete_many()
                .filter(pins::Column::ListId.eq(list_id))
                .filter(col_eq_any(pins::Column::EntityId, self.pins.clone()).not())
                .exec(tx)
                .await
                .map_err(orm_err)?;
            changed |= removed.rows_affected > 0;
        }
        if !self.pins.is_empty() {
            let pins = self
                .pins
                .iter()
                .enumerate()
                .map(|(index, &entity_id)| {
                    Ok(pins::ActiveModel {
                        list_id: Set(list_id),
                        entity_id: Set(entity_id),
                        position: Set(i32::try_from(index)
                            .map_err(|_| DbError::ValidationError("Too many pins".into()))?),
                    })
                })
                .collect::<DbResult<Vec<_>>>()?;
            for chunk in pins.chunks(1000) {
                let written = pins::Entity::insert_many(chunk.iter().cloned())
                    .on_conflict(
                        OnConflict::columns([pins::Column::ListId, pins::Column::EntityId])
                            .update_column(pins::Column::Position)
                            .action_and_where(
                                Expr::col((pins::Entity, pins::Column::Position))
                                    .ne(Expr::col(("excluded", pins::Column::Position))),
                            )
                            .to_owned(),
                    )
                    .exec_without_returning(tx)
                    .await
                    .map_err(orm_err)?;
                changed |= written > 0;
            }
        }
        Ok(changed)
    }
}
