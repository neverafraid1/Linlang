//! Repository for `playlists` and content-addressed `playlist_items` tables.

use chrono::Utc;
use emby_core::error::AppResult;
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, ExprTrait,
    FromQueryResult, PaginatorTrait, QueryFilter, QueryOrder, QueryResult, QuerySelect, Select,
    Statement, TransactionTrait,
    sea_query::{Alias, Expr, OnConflict, Query},
};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        playlist_items::{self, Column as ItemCol, Entity as PlaylistItems},
        playlists::{self, Column as Col, Entity as Playlists},
    },
    models::{PlaylistItemRow, PlaylistRow},
    orm::{alias_col_eq_any, col_eq_any, orm_db, orm_err},
    repo::{
        user_data_key::{
            ResolvedMediaRef, resolve_media_refs_locked_orm, resolve_version_data_keys_locked_orm,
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

pub async fn get_by_id(pool: &PgPool, id: i64) -> AppResult<Option<PlaylistRow>> {
    let row = Playlists::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(playlist_row))
}

pub async fn get_by_user(pool: &PgPool, user_id: Uuid) -> AppResult<Vec<PlaylistRow>> {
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
) -> AppResult<i64> {
    let result = Playlists::insert(new_playlist(name, user_id, media_type))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.last_insert_id)
}

async fn lock_playlist_orm(tx: &DatabaseTransaction, playlist_id: i64) -> AppResult<()> {
    Playlists::find_by_id(playlist_id)
        .select_only()
        .column(Col::Id)
        .lock_exclusive()
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// Lock versions and entities (Tier 2a -> Tier 2c) before the playlist (Tier 3).
/// Replay the input after resolution to retain order and intentional duplicates.
async fn ordered_version_keys_orm(
    tx: &DatabaseTransaction,
    item_ids: &[i64],
) -> AppResult<Vec<String>> {
    let key_map = resolve_version_data_keys_locked_orm(tx, item_ids).await?;
    Ok(item_ids
        .iter()
        .filter_map(|id| key_map.get(id).cloned())
        .collect())
}

async fn insert_playlist_entries_orm(
    tx: &DatabaseTransaction,
    playlist_id: i64,
    keys: &[String],
    first_entry_id: i64,
    first_sort_order: i32,
) -> AppResult<()> {
    // Four binds per entry. Keep large playlists below PostgreSQL's parameter
    // limit and carry the original position across batches in this transaction.
    const BATCH_SIZE: usize = 1_000;
    for (batch, chunk) in keys.chunks(BATCH_SIZE).enumerate() {
        let models = chunk.iter().enumerate().map(|(offset, key)| {
            let index = batch * BATCH_SIZE + offset;
            playlist_items::ActiveModel {
                playlist_id: Set(playlist_id),
                entry_id: Set(
                    first_entry_id.saturating_add(i64::try_from(index).unwrap_or(i64::MAX))
                ),
                data_key: Set(key.clone()),
                sort_order: Set(
                    first_sort_order.saturating_add(i32::try_from(index).unwrap_or(i32::MAX))
                ),
            }
        });
        PlaylistItems::insert_many(models)
            .exec_without_returning(tx)
            .await
            .map_err(orm_err)?;
    }
    Ok(())
}

pub async fn insert_with_items(
    pool: &PgPool,
    name: &str,
    user_id: Uuid,
    media_type: Option<&str>,
    item_ids: &[i64],
) -> AppResult<(i64, i32)> {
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
    insert_playlist_entries_orm(&tx, id, &resolved_keys, 1, 0).await?;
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
) -> AppResult<Option<i64>> {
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
) -> AppResult<PlaylistUpsertOutcome> {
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
    let ordered_keys: Vec<String> = resolved_keys
        .into_iter()
        .flatten()
        .map(|resolved| {
            if resolved.is_deferred {
                deferred_count += 1;
            }
            resolved.data_key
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
    insert_playlist_entries_orm(&tx, id, &ordered_keys, 1, 0).await?;

    tx.commit().await.map_err(orm_err)?;
    if existed {
        Ok(PlaylistUpsertOutcome::Replaced {
            id,
            member_count: ordered_keys.len(),
            deferred_count,
        })
    } else {
        Ok(PlaylistUpsertOutcome::Created {
            id,
            member_count: ordered_keys.len(),
            deferred_count,
        })
    }
}

pub async fn delete(pool: &PgPool, id: i64) -> AppResult<()> {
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
            data_key: row.try_get(prefix, "data_key")?,
            item_id: row.try_get(prefix, "item_id")?,
            sort_order: row.try_get(prefix, "sort_order")?,
        }))
    }
}

pub async fn get_items(pool: &PgPool, playlist_id: i64) -> AppResult<Vec<PlaylistItemRow>> {
    // arch-guard: allow-raw-sql(LEFT JOIN LATERAL selects the earliest live version per entry and retains offline slots)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"SELECT entry.playlist_id,
                  entry.entry_id,
                  entry.data_key,
                  resolved.primary_version_id AS item_id,
                  entry.sort_order
           FROM playlist_items entry
           LEFT JOIN LATERAL (
               SELECT entity.primary_version_id
                 FROM media_entities entity
                WHERE entity.user_data_key = entry.data_key
                  AND entity.primary_version_id IS NOT NULL
                ORDER BY entity.date_created ASC, entity.id ASC
                LIMIT 1
           ) resolved ON TRUE
           WHERE entry.playlist_id = $1
           ORDER BY entry.sort_order, entry.entry_id"#,
        [playlist_id.into()],
    );
    PlaylistItemQueryRow::find_by_statement(stmt)
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(|row| row.0).collect())
        .map_err(orm_err)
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
) -> AppResult<Vec<VisiblePlaylistItemPageRow>> {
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
                WHERE entity.user_data_key = entry.data_key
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
    VisiblePlaylistItemPageQueryRow::find_by_statement(stmt)
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

pub async fn get_visible_item_count(
    pool: &PgPool,
    playlist_id: i64,
    visible_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
) -> AppResult<i64> {
    if visible_library_ids.is_empty() {
        return Ok(0);
    }
    let entity = Alias::new("entity");
    let visible = Query::select()
        .column((entity.clone(), EntCol::PrimaryVersionId))
        .from_as(MediaEntities, entity.clone())
        .and_where(
            Expr::col((entity.clone(), EntCol::UserDataKey))
                .equals((PlaylistItems, ItemCol::DataKey)),
        )
        .and_where(Expr::col((entity.clone(), EntCol::PrimaryVersionId)).is_not_null())
        .and_where(alias_col_eq_any(
            entity,
            EntCol::LibraryId,
            visible_library_ids.to_vec(),
        ))
        .cond_where(seaorm_visibility_condition(
            "entity",
            VisibilityPolicy {
                parental_rating_limit,
                blocked_tags: policy_tags,
                tag_blocking_mode_inclusive: policy_inclusive,
            },
        ))
        .to_owned();
    let count = PlaylistItems::find()
        .filter(ItemCol::PlaylistId.eq(playlist_id))
        .filter(Expr::exists(visible))
        .count(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(i64::try_from(count).unwrap_or(i64::MAX))
}

pub async fn add_items(pool: &PgPool, playlist_id: i64, item_ids: &[i64]) -> AppResult<i32> {
    if item_ids.is_empty() {
        return Ok(0);
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let resolved_keys = ordered_version_keys_orm(&tx, item_ids).await?;
    if resolved_keys.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(0);
    }

    // Serialize additions before allocating per-playlist IDs and positions.
    lock_playlist_orm(&tx, playlist_id).await?;
    let (max_entry_id, max_order) = PlaylistItems::find()
        .select_only()
        .column_as(ItemCol::EntryId.max(), "max_entry_id")
        .column_as(ItemCol::SortOrder.max(), "max_order")
        .filter(ItemCol::PlaylistId.eq(playlist_id))
        .into_tuple::<(Option<i64>, Option<i32>)>()
        .one(&tx)
        .await
        .map_err(orm_err)?
        .unwrap_or_default();

    insert_playlist_entries_orm(
        &tx,
        playlist_id,
        &resolved_keys,
        max_entry_id.unwrap_or(0).saturating_add(1),
        max_order.unwrap_or(-1).saturating_add(1),
    )
    .await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(i32::try_from(resolved_keys.len()).unwrap_or(i32::MAX))
}

pub async fn remove_entries(pool: &PgPool, playlist_id: i64, entry_ids: &[i64]) -> AppResult<()> {
    if entry_ids.is_empty() {
        return Ok(());
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_playlist_orm(&tx, playlist_id).await?;
    PlaylistItems::delete_many()
        .filter(ItemCol::PlaylistId.eq(playlist_id))
        .filter(col_eq_any(ItemCol::EntryId, entry_ids.to_vec()))
        .exec(&tx)
        .await
        .map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)
}

/// Reorder playlist entries by providing their numeric PlaylistItemIds.
pub async fn reorder_entries(
    pool: &PgPool,
    playlist_id: i64,
    ordered_entry_ids: &[i64],
) -> AppResult<()> {
    if ordered_entry_ids.is_empty() {
        return Ok(());
    }
    let sort_orders: Vec<i32> = (0..ordered_entry_ids.len())
        .map(|index| i32::try_from(index).unwrap_or(i32::MAX))
        .collect();
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_playlist_orm(&tx, playlist_id).await?;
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
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)
}
