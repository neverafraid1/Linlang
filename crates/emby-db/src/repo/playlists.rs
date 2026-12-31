//! Repository for `playlists` and content-addressed `playlist_items` tables.

use crate::error::{DbError, DbResult};
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, ExprTrait,
    FromQueryResult, JoinType, PaginatorTrait, QueryFilter, QueryOrder, QueryResult, QuerySelect,
    Select, SelectExt, Statement, TransactionTrait,
    sea_query::{Alias, Expr, LockType, OnConflict, Query},
};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        playlist_items::{Column as ItemCol, Entity as PlaylistItems},
        playlists::{self, Column as Col, Entity as Playlists},
    },
    models::{PlaylistItemRow, PlaylistRow},
    orm::{alias_col_eq_any, col_eq_any, col_in_scope, fetch_all, orm_db, orm_err},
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
        date_modified: model.date_modified.with_timezone(&Utc),
    }
}

pub async fn get_by_id(pool: &PgPool, id: i64) -> DbResult<Option<PlaylistRow>> {
    let row = Playlists::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(playlist_row))
}

pub async fn owner_id(pool: &PgPool, id: i64) -> DbResult<Option<Uuid>> {
    Playlists::find_by_id(id)
        .select_only()
        .column(Col::UserId)
        .into_tuple::<Uuid>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

query_result! {
    pub struct PlaylistFolder {
        pub id: i64,
        pub name: String,
        pub created_at: DateTime<Utc>,
        pub date_modified: DateTime<Utc>,
    }

    #[derive(sea_orm::DerivePartialModel)]
    #[sea_orm(entity = "Playlists")]
    struct PlaylistFolderQueryRow;
}

pub struct FolderScope<'a> {
    pub user_id: Uuid,
    pub requested: Option<&'a [i64]>,
    pub excluded: &'a [String],
    pub authorized_versions: Option<&'a [i64]>,
}

fn folder_select(scope: &FolderScope<'_>) -> Select<Playlists> {
    let mut query = Playlists::find().filter(Col::UserId.eq(scope.user_id));
    if let Some(ids) = scope.requested {
        query = query.filter(col_eq_any(Col::Id, ids.to_vec()));
    }
    if !scope.excluded.is_empty() {
        query = query.filter(Expr::cust_with_values(
            "playlists.id::text <> ALL($1)",
            [scope.excluded.to_vec()],
        ));
    }
    if let Some(versions) = scope.authorized_versions {
        let owners = Query::select()
            .column(ItemCol::PlaylistId)
            .from(PlaylistItems)
            .and_where(ItemCol::ContentId.in_subquery(version_content_ids(versions.to_vec())))
            .take();
        query = query.filter(Col::Id.in_subquery(owners));
    }
    query
}

/// Only custom search and pinyin require Rust processing. Return distinct
/// matching labels without hydrating a folder or its dates for each playlist.
pub async fn folder_names(pool: &PgPool, scope: &FolderScope<'_>) -> DbResult<Vec<String>> {
    folder_select(scope)
        .select_only()
        .column(Col::Name)
        .distinct()
        .into_tuple::<String>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

fn ordered_folders(
    mut query: Select<Playlists>,
    sort: &crate::repo::SortSpec,
    name_keys: Option<&serde_json::Value>,
) -> Select<Playlists> {
    let direction = sort.primary_direction.sea_order();
    query = match sort.primary_key() {
        crate::repo::SortKey::DateCreated => query.order_by(Col::CreatedAt, direction.clone()),
        crate::repo::SortKey::DateModified => query.order_by(Col::DateModified, direction.clone()),
        _ => query,
    };
    let name = match name_keys {
        Some(keys) => Expr::cust_with_values(
            r#"($1::jsonb ->> playlists.name) COLLATE "C""#,
            [keys.clone()],
        ),
        None => Expr::cust(r#"lower(playlists.name COLLATE "pg_unicode_fast") COLLATE "C""#),
    };
    query
        .order_by(name, direction.clone())
        .order_by(Col::Id, direction)
}

pub async fn folder_page(
    pool: &PgPool,
    scope: &FolderScope<'_>,
    name_keys: Option<serde_json::Map<String, serde_json::Value>>,
    sort: &crate::repo::SortSpec,
    start: i64,
    limit: Option<i64>,
) -> DbResult<(Vec<PlaylistFolder>, i32)> {
    let db = orm_db(pool);
    let mut query = folder_select(scope);
    let keys = name_keys.map(serde_json::Value::Object);
    if let Some(keys) = &keys {
        query = query.filter(Expr::cust_with_values(
            "$1::jsonb ? playlists.name",
            [keys.clone()],
        ));
    }
    let start = std::cmp::max(start, 0);
    let limit = limit.map(|n| std::cmp::max(n, 0));
    let rows = if limit == Some(0) {
        Vec::new()
    } else {
        ordered_folders(query.clone(), sort, keys.as_ref())
            .offset(start as u64)
            .limit(limit.map(|n| n as u64))
            .into_partial_model::<PlaylistFolderQueryRow>()
            .all(&db)
            .await
            .map_err(orm_err)?
    };
    let total = match crate::repo::pagination::derived_total_from_page(start, limit, rows.len()) {
        Some(total) => total,
        None => saturating_count(query.count(&db).await.map_err(orm_err)?),
    };
    Ok((
        rows.into_iter().map(Into::into).collect(),
        i32::try_from(total).unwrap_or(i32::MAX),
    ))
}

pub async fn get_by_user(
    pool: &PgPool,
    user_id: Uuid,
    requested: Option<&[i64]>,
    excluded: &[String],
) -> DbResult<Vec<PlaylistFolder>> {
    if requested.is_some_and(<[i64]>::is_empty) {
        return Ok(Vec::new());
    }
    folder_select(&FolderScope {
        user_id,
        requested,
        excluded,
        authorized_versions: None,
    })
    .into_partial_model::<PlaylistFolderQueryRow>()
    .all(&orm_db(pool))
    .await
    .map(|rows| rows.into_iter().map(Into::into).collect())
    .map_err(orm_err)
}

fn new_playlist(name: &str, user_id: Uuid, media_type: Option<&str>) -> playlists::ActiveModel {
    playlists::ActiveModel {
        name: Set(name.to_owned()),
        user_id: Set(user_id),
        media_type: Set(media_type.map(str::to_owned)),
        ..Default::default()
    }
}

fn is_missing_playlist_owner_fk(sqlstate: Option<&str>, constraint: Option<&str>) -> bool {
    sqlstate == Some("23503") && constraint == Some("playlists_user_id_fkey")
}

fn map_playlist_insert_err(err: sea_orm::DbErr, user_id: Uuid) -> DbError {
    let db_err = orm_err(err);
    if is_missing_playlist_owner_fk(db_err.sqlstate_code().as_deref(), db_err.constraint_name()) {
        return DbError::NotFound(format!("User {user_id} not found"));
    }
    db_err
}

fn require_playlist_owner(user_id: Uuid) -> DbResult<()> {
    if user_id.is_nil() {
        return Err(DbError::ValidationError("UserId is required".into()));
    }
    Ok(())
}

pub async fn insert(
    pool: &PgPool,
    name: &str,
    user_id: Uuid,
    media_type: Option<&str>,
) -> DbResult<i64> {
    require_playlist_owner(user_id)?;
    let result = Playlists::insert(new_playlist(name, user_id, media_type))
        .exec(&orm_db(pool))
        .await
        .map_err(|err| map_playlist_insert_err(err, user_id))?;
    Ok(result.last_insert_id)
}

fn playlist_change(id: i64) -> sea_orm::UpdateMany<Playlists> {
    Playlists::update_many()
        .filter(Col::Id.eq(id))
        .col_expr(Col::DateModified, Expr::cust(super::NEXT_MODIFIED))
}

pub async fn rename(pool: &PgPool, id: i64, name: &str) -> DbResult<bool> {
    let changed = playlist_change(id)
        .filter(Col::Name.ne(name))
        .col_expr(Col::Name, Expr::val(name))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(changed.rows_affected != 0)
}

async fn touch_playlist(tx: &DatabaseTransaction, id: i64) -> DbResult<()> {
    if playlist_change(id)
        .exec(tx)
        .await
        .map_err(orm_err)?
        .rows_affected
        == 0
    {
        return Err(DbError::NotFound(format!("Playlist {id} not found")));
    }
    Ok(())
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
/// Fail closed if any expanded version vanished concurrently, then replay the
/// input order to preserve intentional duplicates.
async fn ordered_version_keys_orm(
    tx: &DatabaseTransaction,
    item_ids: &[i64],
) -> DbResult<Vec<i64>> {
    let key_map = resolve_version_content_ids_locked_orm(tx, item_ids).await?;
    let mut resolved = Vec::with_capacity(item_ids.len());
    for &id in item_ids {
        let content_id = key_map
            .get(&id)
            .copied()
            .ok_or_else(|| DbError::NotFound(format!("Item {id} not found")))?;
        resolved.push(content_id);
    }
    Ok(resolved)
}

/// Position belongs to the playlist. The database assigns a fresh identity
/// to each occurrence, even after a tail deletion or full replacement.
async fn append_locked_entries(
    tx: &DatabaseTransaction,
    playlist_id: i64,
    keys: Vec<i64>,
) -> DbResult<()> {
    if keys.is_empty() {
        return Ok(());
    }
    // arch-guard: allow-raw-sql(PostgreSQL UNNEST WITH ORDINALITY appends a batch in input order)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"INSERT INTO playlist_items (playlist_id, content_id, sort_order)
           SELECT $1, item.content_id,
                  (SELECT COALESCE(MAX(sort_order), -1) FROM playlist_items
                   WHERE playlist_id = $1) + item.ordinality
           FROM unnest($2::bigint[]) WITH ORDINALITY AS item(content_id, ordinality)"#,
        [playlist_id.into(), keys.into()],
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
    require_playlist_owner(user_id)?;
    if item_ids.is_empty() {
        let id = insert(pool, name, user_id, media_type).await?;
        return Ok((id, 0));
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let resolved_keys = ordered_version_keys_orm(&tx, item_ids).await?;
    let id = Playlists::insert(new_playlist(name, user_id, media_type))
        .exec(&tx)
        .await
        .map_err(|err| map_playlist_insert_err(err, user_id))?
        .last_insert_id;

    let item_count = i32::try_from(resolved_keys.len()).unwrap_or(i32::MAX);
    append_locked_entries(&tx, id, resolved_keys).await?;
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
    if super::locks::pin_users_ordered(&tx, &[user_id]).await? != [user_id] {
        return Err(DbError::Conflict(
            "Playlist user disappeared during import".into(),
        ));
    }
    let any_missing_post_lock = resolved_keys.iter().any(Option::is_none);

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

    let member_count = ordered_keys.len();
    // A concurrent import can create this source while our insert waits.
    // Only the transaction that actually inserted a row may skip replacement checks.
    let inserted = Playlists::insert(playlists::ActiveModel {
        source_server_id: Set(Some(source_server_id.to_owned())),
        source_item_id: Set(Some(source_item_id.to_owned())),
        ..new_playlist(name, user_id, media_type)
    })
    .on_conflict(
        OnConflict::columns([Col::UserId, Col::SourceServerId, Col::SourceItemId])
            .target_and_where(Expr::col(Col::SourceServerId).is_not_null())
            .target_and_where(Expr::col(Col::SourceItemId).is_not_null())
            .do_nothing()
            .to_owned(),
    )
    .exec(&tx)
    .await;
    let (id, existed) = match inserted {
        Ok(row) => (row.last_insert_id, false),
        Err(sea_orm::DbErr::RecordNotInserted) => {
            let id = source_playlist_id(user_id, source_server_id, source_item_id)
                .lock_exclusive()
                .into_tuple::<i64>()
                .one(&tx)
                .await
                .map_err(orm_err)?
                .ok_or_else(|| DbError::Conflict("Import playlist disappeared".into()))?;
            if !replace_existing {
                tx.commit().await.map_err(orm_err)?;
                return Ok(PlaylistUpsertOutcome::SkippedExisting { id });
            }
            if had_unresolved_before_lock || any_missing_post_lock {
                tx.commit().await.map_err(orm_err)?;
                return Ok(PlaylistUpsertOutcome::PreservedIncomplete { id });
            }
            let changed = sync_imported_entries(&tx, id, ordered_keys.as_slice()).await?;
            let mut update = playlist_change(id);
            if !changed {
                update = update.filter(Expr::cust_with_values(
                    "(name, media_type) IS DISTINCT FROM ($1::text, $2::text)",
                    [
                        name.to_owned().into(),
                        sea_orm::Value::from(media_type.map(str::to_owned)),
                    ],
                ));
            }
            update
                .col_expr(Col::Name, Expr::val(name.to_owned()))
                .col_expr(Col::MediaType, Expr::val(media_type.map(str::to_owned)))
                .exec(&tx)
                .await
                .map_err(orm_err)?;
            (id, true)
        }
        Err(err) => return Err(orm_err(err)),
    };

    if !existed {
        append_locked_entries(&tx, id, ordered_keys).await?;
    }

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

/// A playlist can contain the same film more than once. Pair occurrences in
/// playback order so a retained entry ID never starts referring to another film.
/// Only the current playlist participates in the full join, including removals.
async fn sync_imported_entries(
    tx: &DatabaseTransaction,
    playlist_id: i64,
    keys: &[i64],
) -> DbResult<bool> {
    // arch-guard: allow-raw-sql(PostgreSQL windowed occurrence matching and MERGE preserve playlist entry identities in one statement)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH previous AS (
             SELECT content_id, entry_id, sort_order FROM playlist_items WHERE playlist_id = $1
           ), numbered AS (
             SELECT content_id, entry_id, row_number() OVER (
                 PARTITION BY content_id ORDER BY sort_order, entry_id) AS occurrence
             FROM previous
           ), requested AS (
             SELECT content_id, ord - 1 AS pos, row_number() OVER (
                 PARTITION BY content_id ORDER BY ord) AS occurrence
             FROM unnest($2::bigint[]) WITH ORDINALITY AS src(content_id, ord)
           )
           MERGE INTO playlist_items p
           USING (SELECT entry_id, content_id, pos FROM numbered
                  FULL JOIN requested USING (content_id, occurrence)
                  WHERE (SELECT array_agg(content_id ORDER BY sort_order, entry_id)
                         FROM previous) IS DISTINCT FROM $2::bigint[]) AS diff
           ON p.playlist_id = $1 AND p.entry_id = diff.entry_id
           WHEN MATCHED AND diff.pos IS NULL THEN DELETE
           WHEN MATCHED AND p.sort_order <> diff.pos THEN UPDATE SET sort_order = diff.pos
           WHEN NOT MATCHED THEN INSERT (playlist_id, content_id, sort_order)
                VALUES ($1, diff.content_id, diff.pos)"#,
        [playlist_id.into(), keys.to_vec().into()],
    );
    Ok(tx.execute_raw(stmt).await.map_err(orm_err)?.rows_affected() != 0)
}

pub async fn delete(pool: &PgPool, id: i64) -> DbResult<()> {
    Playlists::delete_by_id(id)
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// Match by content so a different version of the same item also counts.
pub async fn contains_any_version(
    pool: &PgPool,
    playlist_id: i64,
    version_ids: Vec<i64>,
) -> DbResult<bool> {
    if version_ids.is_empty() {
        return Ok(false);
    }
    let requested = version_content_ids(version_ids);
    PlaylistItems::find()
        .filter(ItemCol::PlaylistId.eq(playlist_id))
        .filter(ItemCol::ContentId.in_subquery(requested))
        .exists(&orm_db(pool))
        .await
        .map_err(orm_err)
}

fn version_content_ids(version_ids: Vec<i64>) -> sea_orm::sea_query::SelectStatement {
    Query::select()
        .column((MediaEntities, EntCol::ContentId))
        .from(MediaVersions)
        .join(
            JoinType::InnerJoin,
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(col_eq_any(VerCol::Id, version_ids))
        .take()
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
    get_visible_items_page_with_policy(
        pool,
        playlist_id,
        visible_library_ids,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
        start_index,
        limit,
    )
    .await
}

pub async fn get_visible_items_page_with_policy(
    pool: &PgPool,
    playlist_id: i64,
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    start_index: i64,
    limit: i64,
) -> DbResult<Vec<VisiblePlaylistItemPageRow>> {
    if visible_library_ids.is_empty() || limit <= 0 {
        return Ok(Vec::new());
    }
    let (normalized_tags, policy_filter) = positional_policy_filter(
        "entity",
        5,
        policy.blocked_tags,
        policy.tag_blocking_mode_inclusive,
        policy.block_unrated,
    );
    let parental_rating_limit = policy.parental_rating_limit;
    let policy_inclusive = policy.tag_blocking_mode_inclusive;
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

/// Count visible occurrences, including duplicates, once per returned folder.
pub async fn visible_item_counts(
    pool: &PgPool,
    playlist_ids: &[i64],
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<std::collections::HashMap<i64, i64>> {
    if playlist_ids.is_empty() || visible_library_ids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let rows = PlaylistItems::find()
        .select_only()
        .column(ItemCol::PlaylistId)
        .column_as(Expr::cust("COUNT(*)"), "visible_count")
        .filter(col_in_scope(
            ItemCol::PlaylistId,
            playlist_ids.iter().copied(),
        ))
        .filter(Expr::exists(visible_entry_select(
            visible_library_ids,
            policy,
        )))
        .group_by(ItemCol::PlaylistId)
        .into_tuple::<(i64, i64)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().collect())
}

pub async fn get_visible_item_count(
    pool: &PgPool,
    playlist_id: i64,
    visible_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
) -> DbResult<i64> {
    get_visible_item_count_with_policy(
        pool,
        playlist_id,
        visible_library_ids,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
    )
    .await
}

pub async fn get_visible_item_count_with_policy(
    pool: &PgPool,
    playlist_id: i64,
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<i64> {
    if visible_library_ids.is_empty() {
        return Ok(0);
    }
    let visible = visible_entry_select(visible_library_ids, policy);
    let count = PlaylistItems::find()
        .filter(ItemCol::PlaylistId.eq(playlist_id))
        .filter(Expr::exists(visible))
        .count(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(saturating_count(count))
}

pub async fn add_items(pool: &PgPool, playlist_id: i64, item_ids: &[i64]) -> DbResult<i32> {
    if item_ids.is_empty() {
        return Ok(0);
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    // As in import, resolve and lock media before locking the parent.
    let keys = ordered_version_keys_orm(&tx, item_ids).await?;
    let added = i32::try_from(keys.len()).unwrap_or(i32::MAX);
    if !keys.is_empty() {
        // Updating the parent also serializes append positions.
        touch_playlist(&tx, playlist_id).await?;
        append_locked_entries(&tx, playlist_id, keys).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(added)
}

/// Edits by entry ID need only the parent lock, never a media lookup.
async fn begin_entry_edit(pool: &PgPool, playlist_id: i64) -> DbResult<DatabaseTransaction> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_playlist_orm(&tx, playlist_id).await?;
    Ok(tx)
}

pub async fn remove_entries(pool: &PgPool, playlist_id: i64, entry_ids: &[i64]) -> DbResult<usize> {
    if entry_ids.is_empty() {
        return Ok(0);
    }
    let tx = begin_entry_edit(pool, playlist_id).await?;
    let removed = PlaylistItems::delete_many()
        .filter(ItemCol::PlaylistId.eq(playlist_id))
        .filter(col_eq_any(ItemCol::EntryId, entry_ids.to_vec()))
        .exec(&tx)
        .await
        .map_err(orm_err)?;
    if removed.rows_affected > 0 {
        touch_playlist(&tx, playlist_id).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(usize::try_from(removed.rows_affected).unwrap_or(usize::MAX))
}

pub async fn reorder_entries(
    pool: &PgPool,
    playlist_id: i64,
    ordered_entry_ids: &[i64],
) -> DbResult<()> {
    if ordered_entry_ids.is_empty() {
        return Ok(());
    }
    let tx = begin_entry_edit(pool, playlist_id).await?;
    reorder_entries_on(&tx, playlist_id, ordered_entry_ids).await?;
    tx.commit().await.map_err(orm_err)
}

pub async fn move_visible_entry(
    pool: &PgPool,
    playlist_id: i64,
    entry_id: i64,
    visible_index: i32,
    libraries: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<bool> {
    if libraries.is_empty() {
        return Ok(false);
    }
    let tx = begin_entry_edit(pool, playlist_id).await?;
    let slots = visible_slots(&tx, playlist_id, libraries, policy).await?;
    let order = reorder_visible_playlist_entries(&slots, entry_id, visible_index);
    if let Some(ids) = &order {
        reorder_entries_on(&tx, playlist_id, ids).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(order.is_some())
}

/// Reorder visible playlist entries while keeping every hidden / offline entry
/// pinned at its exact persisted slot index.
fn reorder_visible_playlist_entries(
    slots: &[(i64, bool)],
    moving_entry_id: i64,
    new_visible_index: i32,
) -> Option<Vec<i64>> {
    let mut visible: Vec<_> = slots
        .iter()
        .filter_map(|&(id, allowed)| allowed.then_some(id))
        .collect();
    let from = visible.iter().position(|&id| id == moving_entry_id)?;
    let to = Ord::min(Ord::max(new_visible_index, 0) as usize, visible.len() - 1);
    if from == to {
        return None;
    }
    let moved = visible.remove(from);
    visible.insert(to, moved);
    let mut reordered: Vec<_> = slots.iter().map(|&(id, _)| id).collect();
    let visible_slots = slots
        .iter()
        .enumerate()
        .filter_map(|(index, &(_, allowed))| allowed.then_some(index));
    for (slot, id) in visible_slots.zip(visible) {
        reordered[slot] = id;
    }
    Some(reordered)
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
) -> DbResult<()> {
    // arch-guard: allow-raw-sql(UNNEST WITH ORDINALITY maps each entry to its last requested position in a single UPDATE FROM)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"UPDATE playlist_items item
           SET sort_order = positions.sort_order
           FROM (
               SELECT entry_id, MAX(ordinality) - 1 AS sort_order
               FROM unnest($2::bigint[]) WITH ORDINALITY AS entries(entry_id, ordinality)
               GROUP BY entry_id
           ) AS positions
           WHERE item.playlist_id = $1
             AND item.entry_id = positions.entry_id
             AND item.sort_order <> positions.sort_order"#,
        [playlist_id.into(), ordered_entry_ids.to_vec().into()],
    );
    if tx.execute_raw(stmt).await.map_err(orm_err)?.rows_affected() > 0 {
        touch_playlist(tx, playlist_id).await?;
    }
    Ok(())
}

#[cfg(test)]
mod entry_tests {
    use super::*;

    #[test]
    fn folder_membership_is_a_semijoin_before_stable_paging() {
        use sea_orm::QueryTrait;
        let scope = FolderScope {
            user_id: Uuid::nil(),
            requested: None,
            excluded: &[],
            authorized_versions: Some(&[9, 11]),
        };
        let query = ordered_folders(
            folder_select(&scope),
            &crate::repo::SortSpec::parse(None, None),
            None,
        )
        .limit(3_u64)
        .offset(2_u64);
        let sql = query.build(DbBackend::Postgres).sql;
        for fragment in [
            "playlist_items",
            "content_id",
            "media_versions",
            "ORDER BY",
            "LIMIT",
            "OFFSET",
        ] {
            assert!(sql.contains(fragment), "{sql}");
        }
    }

    #[tokio::test]
    async fn empty_membership_changes_skip_the_transaction()
    -> Result<(), Box<dyn std::error::Error>> {
        let pool = PgPool::connect_lazy("postgres://localhost/unused")?;
        assert!(
            get_by_user(&pool, Uuid::new_v4(), Some(&[]), &[])
                .await?
                .is_empty()
        );
        assert_eq!(add_items(&pool, 1, &[]).await?, 0);
        remove_entries(&pool, 1, &[]).await?;
        reorder_entries(&pool, 1, &[]).await?;
        assert!(!move_visible_entry(&pool, 1, 2, 0, &[], VisibilityPolicy::default()).await?);
        Ok(())
    }

    #[test]
    fn visible_playlist_reorder_pins_all_hidden_slots_across_all_small_permutations()
    -> Result<(), Box<dyn std::error::Error>> {
        // Explicit middle-offline example: [A(1), X_offline(2), B(3)] -> move A to visible index 1
        let moved = reorder_visible_playlist_entries(&[(1, true), (2, false), (3, true)], 1, 1)
            .ok_or("expected visible move")?;
        assert_eq!(moved, vec![3, 2, 1]);

        // Exhaustively verify all 702 non-trivial visible moves for lengths 2..=6:
        // every visible order matches remove/insert AND every hidden slot stays pinned!
        let mut checked = 0usize;
        for len in 2usize..=6 {
            let all: Vec<i64> = (1..=len as i64).collect();
            for mask in 1usize..(1usize << len) {
                let visible: Vec<i64> = (0..len)
                    .filter(|bit| (mask & (1 << bit)) != 0)
                    .map(|bit| all[bit])
                    .collect();
                if visible.len() < 2 {
                    continue;
                }
                let slots: Vec<_> = all.iter().map(|&id| (id, visible.contains(&id))).collect();
                for from in 0..visible.len() {
                    for to in 0..visible.len() {
                        if from == to {
                            assert!(
                                reorder_visible_playlist_entries(&slots, visible[from], to as i32)
                                    .is_none()
                            );
                            continue;
                        }
                        let reordered =
                            reorder_visible_playlist_entries(&slots, visible[from], to as i32)
                                .ok_or("distinct visible indices must produce reordered list")?;
                        // Every hidden entry remains at its exact original slot index.
                        for (idx, &entry) in all.iter().enumerate() {
                            if (mask & (1 << idx)) == 0 {
                                assert_eq!(reordered[idx], entry);
                            }
                        }
                        // Visible subsequence matches expected move.
                        let mut expected_vis = visible.clone();
                        let item = expected_vis.remove(from);
                        expected_vis.insert(to, item);
                        let actual_vis: Vec<i64> = reordered
                            .iter()
                            .copied()
                            .filter(|id| visible.contains(id))
                            .collect();
                        assert_eq!(actual_vis, expected_vis);
                        checked += 1;
                    }
                }
            }
        }
        assert_eq!(checked, 702);
        Ok(())
    }

    #[tokio::test]
    async fn nil_owner_is_rejected_before_hitting_database()
    -> Result<(), Box<dyn std::error::Error>> {
        let pool = PgPool::connect_lazy("postgres://localhost/unused")?;
        assert!(matches!(
            insert(&pool, "Unbound", Uuid::nil(), None).await,
            Err(DbError::ValidationError(_))
        ));
        assert!(matches!(
            insert_with_items(&pool, "Unbound", Uuid::nil(), None, &[]).await,
            Err(DbError::ValidationError(_))
        ));
        Ok(())
    }

    #[test]
    fn playlists_user_fk_violation_matches_only_owner_constraint() {
        assert!(is_missing_playlist_owner_fk(
            Some("23503"),
            Some("playlists_user_id_fkey")
        ));
        assert!(!is_missing_playlist_owner_fk(
            Some("23503"),
            Some("other_fkey")
        ));
        assert!(!is_missing_playlist_owner_fk(Some("23503"), None));
        assert!(!is_missing_playlist_owner_fk(
            Some("23505"),
            Some("playlists_user_id_fkey")
        ));
        assert!(!is_missing_playlist_owner_fk(
            None,
            Some("playlists_user_id_fkey")
        ));
    }
}
