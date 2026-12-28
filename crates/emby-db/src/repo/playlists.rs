//! Repository for `playlists` and content-addressed `playlist_items` tables.

use crate::error::{DbError, DbResult};
use chrono::Utc;
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, ExprTrait,
    FromQueryResult, PaginatorTrait, QueryFilter, QueryOrder, QueryResult, QuerySelect, Select,
    Statement, TransactionTrait,
    sea_query::{Alias, Expr, LockType, OnConflict, Query},
};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        playlist_items::{Column as ItemCol, Entity as PlaylistItems},
        playlists::{self, Column as Col, Entity as Playlists},
    },
    models::{PlaylistItemRow, PlaylistRow},
    orm::{alias_col_eq_any, col_eq_any, fetch_all, orm_db, orm_err},
    repo::{
        locks::lock_id_exists,
        pagination::saturating_count,
        user_data_key::{
            ResolvedMediaRef, resolve_media_refs_locked_orm, resolve_version_content_ids_locked_orm,
        },
        visibility::{VisibilityPolicy, positional_policy_filter, seaorm_visibility_condition},
    },
};

query_result! {
    #[derive(Debug, Clone)]
    pub struct VisiblePlaylistItemPageRow {
        pub entry_id: i64,
        pub item_id: i64,
        pub total_record_count: i64,
    }

    #[derive(FromQueryResult)]
    struct VisiblePlaylistItemPageQueryRow;
}

fn playlist_row(model: playlists::Model) -> PlaylistRow {
    PlaylistRow {
        id: model.id,
        name: model.name,
        user_id: model.user_id,
        media_type: model.media_type,
        created_at: model.created_at.with_timezone(&Utc),
    }
}

pub async fn get_by_id(pool: &PgPool, id: i64) -> DbResult<Option<PlaylistRow>> {
    let row = Playlists::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(playlist_row))
}

pub async fn get_by_user(pool: &PgPool, user_id: Uuid) -> DbResult<Vec<PlaylistRow>> {
    let rows = Playlists::find()
        .filter(Col::UserId.eq(user_id))
        .order_by_asc(Col::Name)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(playlist_row).collect())
}

fn new_playlist(name: &str, user_id: Uuid, media_type: Option<&str>) -> playlists::ActiveModel {
    playlists::ActiveModel {
        name: Set(name.to_owned()),
        user_id: Set(user_id),
        media_type: Set(media_type.map(str::to_owned)),
        ..Default::default()
    }
}

pub async fn insert(
    pool: &PgPool,
    name: &str,
    user_id: Uuid,
    media_type: Option<&str>,
) -> DbResult<i64> {
    let result = Playlists::insert(new_playlist(name, user_id, media_type))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.last_insert_id)
}

async fn lock_playlist_orm(tx: &DatabaseTransaction, playlist_id: i64) -> DbResult<()> {
    if !lock_id_exists(tx, Playlists, Col::Id, playlist_id, LockType::Update).await? {
        return Err(DbError::NotFound(format!(
            "Playlist {playlist_id} not found"
        )));
    }
    Ok(())
}

/// Lock versions and entities (Tier 2a -> Tier 2c) before the playlist (Tier 3).
/// Replay the input after resolution to retain order and intentional duplicates.
async fn ordered_version_keys_orm(
    tx: &DatabaseTransaction,
    item_ids: &[i64],
) -> DbResult<Vec<i64>> {
    let key_map = resolve_version_content_ids_locked_orm(tx, item_ids).await?;
    Ok(item_ids
        .iter()
        .filter_map(|id| key_map.get(id).copied())
        .collect())
}

async fn insert_playlist_entries_orm(
    tx: &DatabaseTransaction,
    playlist_id: i64,
    keys: Vec<i64>,
    first_entry_id: i64,
    first_sort_order: i32,
) -> DbResult<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let (entry_ids, sort_orders): (Vec<i64>, Vec<i32>) = (0..keys.len())
        .map(|index| {
            (
                first_entry_id.saturating_add(i64::try_from(index).unwrap_or(i64::MAX)),
                first_sort_order.saturating_add(i32::try_from(index).unwrap_or(i32::MAX)),
            )
        })
        .unzip();
    // arch-guard: allow-raw-sql(Parallel UNNEST arrays preserve duplicate playlist entries and fixed bind arity)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"INSERT INTO playlist_items (playlist_id, entry_id, content_id, sort_order)
           SELECT $1, u.entry_id, u.content_id, u.sort_order
           FROM UNNEST($2::bigint[], $3::bigint[], $4::integer[]) AS u(entry_id, content_id, sort_order)"#,
        [
            playlist_id.into(),
            entry_ids.into(),
            keys.into(),
            sort_orders.into(),
        ],
    );
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    Ok(())
}

pub async fn insert_with_items(
    pool: &PgPool,
    name: &str,
    user_id: Uuid,
    media_type: Option<&str>,
    item_ids: &[i64],
) -> DbResult<(i64, i32)> {
    if item_ids.is_empty() {
        let id = insert(pool, name, user_id, media_type).await?;
        return Ok((id, 0));
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let resolved_keys = ordered_version_keys_orm(&tx, item_ids).await?;
    let id = Playlists::insert(new_playlist(name, user_id, media_type))
        .exec(&tx)
        .await
        .map_err(orm_err)?
        .last_insert_id;

    let item_count = i32::try_from(resolved_keys.len()).unwrap_or(i32::MAX);
    insert_playlist_entries_orm(&tx, id, resolved_keys, 1, 0).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok((id, item_count))
}

fn source_playlist_id(
    user_id: Uuid,
    source_server_id: &str,
    source_item_id: &str,
) -> Select<Playlists> {
    Playlists::find()
        .select_only()
        .column(Col::Id)
        .filter(Col::UserId.eq(user_id))
        .filter(Col::SourceServerId.eq(source_server_id))
        .filter(Col::SourceItemId.eq(source_item_id))
}

pub async fn find_by_source_identity(
    pool: &PgPool,
    user_id: Uuid,
    source_server_id: &str,
    source_item_id: &str,
) -> DbResult<Option<i64>> {
    source_playlist_id(user_id, source_server_id, source_item_id)
        .into_tuple::<i64>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlaylistUpsertOutcome {
    Created {
        id: i64,
        member_count: usize,
        deferred_count: usize,
    },
    Replaced {
        id: i64,
        member_count: usize,
        deferred_count: usize,
    },
    SkippedExisting {
        id: i64,
    },
    PreservedIncomplete {
        id: i64,
    },
}

/// Upserts an imported user playlist under the strict Tier 1d -> Tier 2a ->
/// Tier 2c -> Tier 3 lock hierarchy, preserving exact item order and
/// intentional duplicates.
///
/// When `replace_existing` is `false` and the playlist already exists for this
/// `(user_id, source_server_id, source_item_id)`, existing contents are left
/// untouched (`SkippedExisting`). When the playlist already exists and either
/// `had_unresolved_before_lock` is `true` or any member fails post-lock
/// resolution, existing contents are preserved (`PreservedIncomplete`).
#[allow(clippy::too_many_arguments)]
pub async fn upsert_imported_with_refs(
    pool: &PgPool,
    user_id: Uuid,
    source_server_id: &str,
    source_item_id: &str,
    name: &str,
    media_type: Option<&str>,
    member_refs: &[ResolvedMediaRef],
    replace_existing: bool,
    had_unresolved_before_lock: bool,
) -> DbResult<PlaylistUpsertOutcome> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let resolved_keys = resolve_media_refs_locked_orm(&tx, member_refs).await?;
    let any_missing_post_lock = resolved_keys.iter().any(Option::is_none);

    let existing_id = source_playlist_id(user_id, source_server_id, source_item_id)
        .lock_exclusive()
        .into_tuple::<i64>()
        .one(&tx)
        .await
        .map_err(orm_err)?;

    if let Some(id) = existing_id {
        if !replace_existing {
            tx.commit().await.map_err(orm_err)?;
            return Ok(PlaylistUpsertOutcome::SkippedExisting { id });
        }
        if had_unresolved_before_lock || any_missing_post_lock {
            tx.commit().await.map_err(orm_err)?;
            return Ok(PlaylistUpsertOutcome::PreservedIncomplete { id });
        }
    }

    let existed = existing_id.is_some();
    let mut deferred_count = 0usize;
    let ordered_keys: Vec<i64> = resolved_keys
        .into_iter()
        .flatten()
        .map(|resolved| {
            if resolved.is_deferred {
                deferred_count += 1;
            }
            resolved.content_id
        })
        .collect();

    // Match the literal predicate of playlists_source_identity_unique.
    let id = Playlists::insert(playlists::ActiveModel {
        source_server_id: Set(Some(source_server_id.to_owned())),
        source_item_id: Set(Some(source_item_id.to_owned())),
        ..new_playlist(name, user_id, media_type)
    })
    .on_conflict(
        OnConflict::columns([Col::UserId, Col::SourceServerId, Col::SourceItemId])
            .target_and_where(Expr::col(Col::SourceServerId).is_not_null())
            .target_and_where(Expr::col(Col::SourceItemId).is_not_null())
            .update_columns([Col::Name, Col::MediaType])
            .to_owned(),
    )
    .exec(&tx)
    .await
    .map_err(orm_err)?
    .last_insert_id;

    PlaylistItems::delete_many()
        .filter(ItemCol::PlaylistId.eq(id))
        .exec(&tx)
        .await
        .map_err(orm_err)?;
    let member_count = ordered_keys.len();
    insert_playlist_entries_orm(&tx, id, ordered_keys, 1, 0).await?;

    tx.commit().await.map_err(orm_err)?;
    if existed {
        Ok(PlaylistUpsertOutcome::Replaced {
            id,
            member_count,
            deferred_count,
        })
    } else {
        Ok(PlaylistUpsertOutcome::Created {
            id,
            member_count,
            deferred_count,
        })
    }
}

pub async fn delete(pool: &PgPool, id: i64) -> DbResult<()> {
    Playlists::delete_by_id(id)
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

struct PlaylistItemQueryRow(PlaylistItemRow);

impl FromQueryResult for PlaylistItemQueryRow {
    fn from_query_result(row: &QueryResult, prefix: &str) -> Result<Self, sea_orm::DbErr> {
        Ok(Self(PlaylistItemRow {
            playlist_id: row.try_get(prefix, "playlist_id")?,
            entry_id: row.try_get(prefix, "entry_id")?,
            content_id: row.try_get(prefix, "content_id")?,
            item_id: row.try_get(prefix, "item_id")?,
            sort_order: row.try_get(prefix, "sort_order")?,
        }))
    }
}

pub async fn get_items(pool: &PgPool, playlist_id: i64) -> DbResult<Vec<PlaylistItemRow>> {
    // arch-guard: allow-raw-sql(LEFT JOIN LATERAL selects the earliest live version per entry and retains offline slots)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"SELECT entry.playlist_id,
                  entry.entry_id,
                  entry.content_id,
                  resolved.primary_version_id AS item_id,
                  entry.sort_order
           FROM playlist_items entry
           LEFT JOIN LATERAL (
               SELECT entity.primary_version_id
                 FROM media_entities entity
                WHERE entity.content_id = entry.content_id
                  AND entity.primary_version_id IS NOT NULL
                ORDER BY entity.date_created ASC, entity.id ASC
                LIMIT 1
           ) resolved ON TRUE
           WHERE entry.playlist_id = $1
           ORDER BY entry.sort_order, entry.entry_id"#,
        [playlist_id.into()],
    );
    let rows = fetch_all::<PlaylistItemQueryRow>(&orm_db(pool), stmt).await?;
    Ok(rows.into_iter().map(|row| row.0).collect())
}

/// Return one visible playlist page with the total after library, parental-rating,
/// and tag visibility policies have been applied. Building DTOs for every
/// playlist entry before pagination is prohibitively expensive for large user
/// playlists.
#[allow(clippy::too_many_arguments)]
pub async fn get_visible_items_page(
    pool: &PgPool,
    playlist_id: i64,
    visible_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    start_index: i64,
    limit: i64,
) -> DbResult<Vec<VisiblePlaylistItemPageRow>> {
    if visible_library_ids.is_empty() || limit <= 0 {
        return Ok(Vec::new());
    }
    let (normalized_tags, policy_filter) =
        positional_policy_filter("entity", 5, policy_tags, policy_inclusive);
    let sql = format!(
        r#"SELECT entry.entry_id,
                  resolved.primary_version_id AS item_id,
                  COUNT(*) OVER () AS total_record_count
           FROM playlist_items entry
           JOIN LATERAL (
               SELECT entity.primary_version_id
                 FROM media_entities entity
                WHERE entity.content_id = entry.content_id
                  AND entity.primary_version_id IS NOT NULL
                  AND entity.library_id = ANY($2)
                  AND {policy_filter}
                ORDER BY entity.date_created ASC, entity.id ASC
                LIMIT 1
           ) resolved ON TRUE
           WHERE entry.playlist_id = $1
           ORDER BY entry.sort_order, entry.entry_id
           OFFSET $3
           LIMIT $4"#,
    );
    // arch-guard: allow-raw-sql(JOIN LATERAL picks one visible version per entry before the window count and pagination)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [
            playlist_id.into(),
            visible_library_ids.to_vec().into(),
            Ord::max(start_index, 0).into(),
            limit.into(),
            parental_rating_limit.into(),
            normalized_tags.into(),
            policy_inclusive.into(),
        ],
    );
    let rows = fetch_all::<VisiblePlaylistItemPageQueryRow>(&orm_db(pool), stmt).await?;
    Ok(rows.into_iter().map(Into::into).collect())
}

fn visible_entry_select(
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> sea_orm::sea_query::SelectStatement {
    let entity = Alias::new("entity");
    Query::select()
        .column((entity.clone(), EntCol::PrimaryVersionId))
        .from_as(MediaEntities, entity.clone())
        .and_where(
            Expr::col((entity.clone(), EntCol::ContentId))
                .equals((PlaylistItems, ItemCol::ContentId)),
        )
        .and_where(Expr::col((entity.clone(), EntCol::PrimaryVersionId)).is_not_null())
        .and_where(alias_col_eq_any(
            entity,
            EntCol::LibraryId,
            visible_library_ids.to_vec(),
        ))
        .cond_where(seaorm_visibility_condition("entity", policy))
        .to_owned()
}

pub async fn get_visible_item_count(
    pool: &PgPool,
    playlist_id: i64,
    visible_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
) -> DbResult<i64> {
    if visible_library_ids.is_empty() {
        return Ok(0);
    }
    let visible = visible_entry_select(
        visible_library_ids,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
        },
    );
    let count = PlaylistItems::find()
        .filter(ItemCol::PlaylistId.eq(playlist_id))
        .filter(Expr::exists(visible))
        .count(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(saturating_count(count))
}

type VisibleReorder<'a> = Box<dyn FnOnce(&[(i64, bool)]) -> Option<Vec<i64>> + Send + 'a>;

enum EntryAction<'a> {
    Add(&'a [i64]),
    Remove(&'a [i64]),
    Reorder(&'a [i64]),
    MoveVisible {
        libraries: &'a [i64],
        policy: VisibilityPolicy<'a>,
        reorder: VisibleReorder<'a>,
    },
}

pub async fn add_items(pool: &PgPool, playlist_id: i64, item_ids: &[i64]) -> DbResult<i32> {
    let count = change_entries(pool, playlist_id, EntryAction::Add(item_ids)).await?;
    Ok(i32::try_from(count).unwrap_or(i32::MAX))
}

pub async fn remove_entries(pool: &PgPool, playlist_id: i64, entry_ids: &[i64]) -> DbResult<usize> {
    change_entries(pool, playlist_id, EntryAction::Remove(entry_ids)).await
}

pub async fn reorder_entries(
    pool: &PgPool,
    playlist_id: i64,
    ordered_entry_ids: &[i64],
) -> DbResult<()> {
    change_entries(pool, playlist_id, EntryAction::Reorder(ordered_entry_ids))
        .await
        .map(|_| ())
}

pub async fn reorder_visible_with(
    pool: &PgPool,
    playlist_id: i64,
    libraries: &[i64],
    policy: VisibilityPolicy<'_>,
    reorder: impl FnOnce(&[(i64, bool)]) -> Option<Vec<i64>> + Send,
) -> DbResult<bool> {
    let action = EntryAction::MoveVisible {
        libraries,
        policy,
        reorder: Box::new(reorder),
    };
    Ok(change_entries(pool, playlist_id, action).await? != 0)
}

async fn change_entries(
    pool: &PgPool,
    playlist_id: i64,
    action: EntryAction<'_>,
) -> DbResult<usize> {
    match &action {
        EntryAction::Add([])
        | EntryAction::Remove([])
        | EntryAction::Reorder([])
        | EntryAction::MoveVisible { libraries: [], .. } => return Ok(0),
        _ => {}
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    // Imports and additions both lock versions and entities before the parent.
    // Existing entry IDs need no media locks. Read slots only under the parent lock.
    let keys = if let EntryAction::Add(ids) = action {
        ordered_version_keys_orm(&tx, ids).await?
    } else {
        Vec::new()
    };
    lock_playlist_orm(&tx, playlist_id).await?;
    let count = match action {
        EntryAction::Add(_) => {
            let count = keys.len();
            if count > 0 {
                append_locked_entries(&tx, playlist_id, keys).await?;
            }
            count
        }
        EntryAction::Remove(ids) => remove_locked_entries(&tx, playlist_id, ids).await?,
        EntryAction::Reorder(ids) => reorder_entries_on(&tx, playlist_id, ids).await?,
        EntryAction::MoveVisible {
            libraries,
            policy,
            reorder,
        } => {
            let slots = visible_slots(&tx, playlist_id, libraries, policy).await?;
            if let Some(ids) = reorder(&slots) {
                reorder_entries_on(&tx, playlist_id, &ids).await?
            } else {
                0
            }
        }
    };
    tx.commit().await.map_err(orm_err)?;
    Ok(count)
}

async fn remove_locked_entries(
    tx: &DatabaseTransaction,
    playlist_id: i64,
    entry_ids: &[i64],
) -> DbResult<usize> {
    let removed = PlaylistItems::delete_many()
        .filter(ItemCol::PlaylistId.eq(playlist_id))
        .filter(col_eq_any(ItemCol::EntryId, entry_ids.to_vec()))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    Ok(usize::try_from(removed.rows_affected).unwrap_or(usize::MAX))
}

async fn append_locked_entries(
    tx: &DatabaseTransaction,
    playlist_id: i64,
    resolved_keys: Vec<i64>,
) -> DbResult<()> {
    let (max_entry_id, max_order) = PlaylistItems::find()
        .select_only()
        .column_as(ItemCol::EntryId.max(), "max_entry_id")
        .column_as(ItemCol::SortOrder.max(), "max_order")
        .filter(ItemCol::PlaylistId.eq(playlist_id))
        .into_tuple::<(Option<i64>, Option<i32>)>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .unwrap_or_default();

    insert_playlist_entries_orm(
        tx,
        playlist_id,
        resolved_keys,
        max_entry_id.unwrap_or(0).saturating_add(1),
        max_order.unwrap_or(-1).saturating_add(1),
    )
    .await
}

async fn visible_slots(
    tx: &DatabaseTransaction,
    playlist_id: i64,
    libraries: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<(i64, bool)>> {
    PlaylistItems::find()
        .select_only()
        .column(ItemCol::EntryId)
        .column_as(
            Expr::exists(visible_entry_select(libraries, policy)),
            "visible",
        )
        .filter(ItemCol::PlaylistId.eq(playlist_id))
        .order_by_asc(ItemCol::SortOrder)
        .order_by_asc(ItemCol::EntryId)
        .into_tuple::<(i64, bool)>()
        .all(tx)
        .await
        .map_err(orm_err)
}

async fn reorder_entries_on(
    tx: &DatabaseTransaction,
    playlist_id: i64,
    ordered_entry_ids: &[i64],
) -> DbResult<usize> {
    let sort_orders: Vec<i32> = (0..ordered_entry_ids.len())
        .map(|index| i32::try_from(index).unwrap_or(i32::MAX))
        .collect();
    // arch-guard: allow-raw-sql(UNNEST WITH ORDINALITY and DISTINCT ON apply the last position of each repeated ID in one UPDATE FROM)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH ordered AS (
               SELECT entry_id, sort_order, ordinal
               FROM UNNEST($2::bigint[], $3::integer[]) WITH ORDINALITY
                    AS entries(entry_id, sort_order, ordinal)
           ), final_positions AS (
               SELECT DISTINCT ON (entry_id) entry_id, sort_order
               FROM ordered
               ORDER BY entry_id, ordinal DESC
           )
           UPDATE playlist_items item
           SET sort_order = final_positions.sort_order
           FROM final_positions
           WHERE item.playlist_id = $1
             AND item.entry_id = final_positions.entry_id"#,
        [
            playlist_id.into(),
            ordered_entry_ids.to_vec().into(),
            sort_orders.into(),
        ],
    );
    let result = tx.execute_raw(stmt).await.map_err(orm_err)?;
    Ok(usize::try_from(result.rows_affected()).unwrap_or(usize::MAX))
}

#[cfg(test)]
mod entry_tests {
    use super::*;

    #[tokio::test]
    async fn empty_membership_changes_skip_the_transaction_and_visible_callback() {
        let pool = PgPool::connect_lazy("postgres://localhost/unused").unwrap();
        assert_eq!(add_items(&pool, 1, &[]).await.unwrap(), 0);
        remove_entries(&pool, 1, &[]).await.unwrap();
        reorder_entries(&pool, 1, &[]).await.unwrap();
        assert!(
            !reorder_visible_with(&pool, 1, &[], VisibilityPolicy::default(), |_| {
                panic!("no visible libraries")
            })
            .await
            .unwrap()
        );
    }
}
