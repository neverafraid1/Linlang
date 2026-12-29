//! Copy an existing user's watch state during user creation.

use crate::error::{DbError, DbResult};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction,
    sea_query::{Expr, Query},
};
use uuid::Uuid;

use crate::{
    entities::user_item_data::{Column as DataCol, Entity as UserItemData},
    orm::orm_err,
};

pub(in crate::repo) async fn copy_tx(
    tx: &DatabaseTransaction,
    source_user_id: Uuid,
    target_user_id: Uuid,
) -> DbResult<()> {
    // Keep the playstate copy server-side, with a single column list for both sides.
    let fields = [
        DataCol::ContentId,
        DataCol::PlaybackPositionTicks,
        DataCol::ResumeVersionId,
        DataCol::PlayCount,
        DataCol::IsFavorite,
        DataCol::Played,
        DataCol::LastPlayedDate,
        DataCol::Rating,
        DataCol::HideFromResume,
        DataCol::PlaybackPositionUpdatedAt,
    ];
    let source = Query::select()
        .expr(Expr::val(target_user_id))
        .columns(fields)
        .from(UserItemData)
        .and_where(DataCol::UserId.eq(source_user_id))
        .take();
    let mut copy = Query::insert();
    copy.into_table(UserItemData)
        .columns([DataCol::UserId].into_iter().chain(fields))
        .select_from(source)
        .map_err(|err| DbError::InternalError(err.to_string()))?;
    tx.execute(&copy).await.map_err(orm_err)?;
    Ok(())
}
