//! Coordinate metadata writes with the cascades started by library deletion.

use emby_core::error::{AppError, AppResult};
use sea_orm::{
    ColumnTrait, Condition, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    TransactionTrait,
    sea_query::{LockType, Query},
};
use sqlx::PgPool;

use crate::{
    entities::{
        libraries::{Column as LibCol, Entity as Libraries},
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    orm::{col_eq_any, col_ne_all, orm_db, orm_err},
};

#[derive(Clone, Copy)]
pub(in crate::repo) enum MetadataTargets {
    Credits,
    Series,
    Season,
}

impl MetadataTargets {
    /// Return the still-open transaction and its pinned entity IDs. A moved
    /// target requires a fresh transaction, never another library lock after 2a.
    pub(in crate::repo) async fn lock(
        self,
        pool: &PgPool,
        version_id: i64,
    ) -> AppResult<(DatabaseTransaction, Vec<i64>)> {
        let children = match self {
            Self::Credits => None,
            Self::Series => Some(EntCol::SeriesId.eq(version_id)),
            Self::Season => Some(EntCol::SeasonId.eq(version_id)),
        };
        let parent_library = Query::select()
            .column(VerCol::LibraryId)
            .from(MediaVersions)
            .and_where(VerCol::Id.eq(version_id))
            .take();
        let mut candidates = Condition::any().add(LibCol::Id.in_subquery(parent_library));
        if let Some(children) = &children {
            let child_libraries = Query::select()
                .column(EntCol::LibraryId)
                .from(MediaEntities)
                .and_where(children.clone())
                .take();
            candidates = candidates.add(LibCol::Id.in_subquery(child_libraries));
        }

        let db = orm_db(pool);
        for _ in 0..4 {
            let tx = db.begin().await.map_err(orm_err)?;
            // Library deletion locks the library before cascading to either table.
            let libraries = Libraries::find()
                .select_only()
                .column(LibCol::Id)
                .filter(candidates.clone())
                .order_by_asc(LibCol::Id)
                .lock(LockType::KeyShare)
                .into_tuple::<i64>()
                .all(&tx)
                .await
                .map_err(orm_err)?;

            // Tier 2a. The composite FK pins the entity to this library too.
            let version = MediaVersions::find_by_id(version_id)
                .select_only()
                .columns([VerCol::LibraryId, VerCol::EntityId])
                .lock_shared()
                .into_tuple::<(i64, i64)>()
                .one(&tx)
                .await
                .map_err(orm_err)?;
            let Some((library_id, entity_id)) = version else {
                return Ok((tx, Vec::new()));
            };
            if !libraries.contains(&library_id) {
                tx.rollback().await.map_err(orm_err)?;
                continue;
            }

            // Tier 2c. Only lock rows protected by a library lock, even if a
            // concurrent reparenting changes the set while we wait.
            let mut targets = Condition::any().add_option(children.clone());
            if !matches!(self, Self::Series) {
                targets = targets.add(EntCol::Id.eq(entity_id));
            }
            let ids = MediaEntities::find()
                .select_only()
                .column(EntCol::Id)
                .filter(targets.clone())
                .filter(col_eq_any(EntCol::LibraryId, libraries.clone()))
                .order_by_asc(EntCol::Id)
                .lock(if children.is_some() {
                    LockType::Update
                } else {
                    LockType::NoKeyUpdate
                })
                .into_tuple::<i64>()
                .all(&tx)
                .await
                .map_err(orm_err)?;
            if children.is_some()
                && MediaEntities::find()
                    .select_only()
                    .column(EntCol::Id)
                    .filter(targets)
                    .filter(col_ne_all(EntCol::LibraryId, libraries))
                    .into_tuple::<i64>()
                    .one(&tx)
                    .await
                    .map_err(orm_err)?
                    .is_some()
            {
                tx.rollback().await.map_err(orm_err)?;
                continue;
            }
            return Ok((tx, ids));
        }
        Err(AppError::InternalError(
            "Library changed repeatedly while locking metadata targets".into(),
        ))
    }
}
