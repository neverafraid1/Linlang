//! Reclaim only parents left empty by a locked version move or deletion.

use crate::error::DbResult;
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, ExprTrait, FromQueryResult, Statement,
    sea_query::{Expr, Query},
};

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_presentations::{Column as PresCol, Entity as Presentations},
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    orm::{col_in_scope, fetch_optional, orm_err},
};

pub(super) async fn delete_empty_presentations(
    tx: &DatabaseTransaction,
    ids: Vec<i64>,
) -> DbResult<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let members = Query::select()
        .column(VerCol::Id)
        .from(MediaVersions)
        .and_where(
            Expr::col((MediaVersions, VerCol::PresentationId)).equals((Presentations, PresCol::Id)),
        )
        .take();
    let delete = Query::delete()
        .from_table(Presentations)
        .and_where(col_in_scope(PresCol::Id, ids))
        .and_where(Expr::not_exists(members))
        .take();
    tx.execute(&delete).await.map_err(orm_err)?;
    Ok(())
}

pub(super) async fn delete_empty_entities(
    tx: &DatabaseTransaction,
    ids: Vec<i64>,
) -> DbResult<Vec<(i64, i64)>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let members = Query::select()
        .column(VerCol::Id)
        .from(MediaVersions)
        .and_where(Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)))
        .take();
    let delete = Query::delete()
        .from_table(MediaEntities)
        .and_where(col_in_scope(EntCol::Id, ids))
        .and_where(Expr::not_exists(members))
        .returning(Query::returning().columns([EntCol::Id, EntCol::ContentId]))
        .take();
    tx.query_all(&delete)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .collect()
}

/// A surviving source keeps both its artwork and its history.
pub(super) async fn delete_entity_if_unused(
    tx: &DatabaseTransaction,
    entity_id: i64,
) -> DbResult<Option<i64>> {
    #[derive(FromQueryResult)]
    struct Removed {
        content_id: i64,
    }

    // arch-guard: allow-raw-sql(Conditional DELETE RETURNING yields the absorbed key only when the last version moved)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "DELETE FROM media_entities AS e
          WHERE e.id = $1 AND NOT EXISTS (
              SELECT 1 FROM media_versions AS v WHERE v.entity_id = e.id
          ) RETURNING e.content_id",
        [entity_id.into()],
    );
    let Some(removed) = fetch_optional::<Removed>(tx, stmt).await? else {
        return Ok(None);
    };
    Ok(Some(removed.content_id))
}
