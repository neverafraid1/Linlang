//! Image record integrity and denormalized item image tags.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::ErrorKind;

use emby_core::error::{AppError, AppResult};
use futures_util::{StreamExt, stream};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, DbBackend, DerivePartialModel,
    EntityTrait, ExprTrait, FromQueryResult, Iterable, JoinType, QueryFilter, QueryOrder,
    QueryResult, QuerySelect, Statement, TransactionTrait, Value,
    sea_query::{Alias, Expr, Func, LockType, OnConflict, Query, UnionType},
};
use serde_json::{Value as JsonValue, json};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        collections,
        images::{
            ActiveModel as ImageActiveModel, Column as Col, Entity as Images, Model as ImageModel,
        },
        libraries,
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        people, taxonomy_items,
        user_images::{self, Column as UserCol, Entity as UserImages},
        users,
    },
    models::{ImageRow, UserImageRow},
    orm::{col_eq_any, col_in_scope, orm_db, orm_err},
    repo::locks::lock_id_exists,
};

fn string_column(rows: Vec<QueryResult>) -> AppResult<Vec<String>> {
    rows.into_iter()
        .map(|row| row.try_get_by_index(0).map_err(orm_err))
        .collect()
}

pub async fn unreferenced_paths(pool: &PgPool, paths: &[String]) -> AppResult<Vec<String>> {
    unreferenced_paths_on(&orm_db(pool), paths).await
}

pub(crate) async fn unreferenced_paths_on<C: ConnectionTrait>(
    conn: &C,
    paths: &[String],
) -> AppResult<Vec<String>> {
    if paths.is_empty() {
        return Ok(Vec::new());
    }
    // arch-guard: allow-raw-sql(PostgreSQL UNNEST anti-joins candidate paths against all three reference tables)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"SELECT DISTINCT candidate.path
           FROM UNNEST($1::text[]) AS candidate(path)
           WHERE NULLIF(candidate.path, '') IS NOT NULL
             AND NOT EXISTS (SELECT 1 FROM images image WHERE image.path = candidate.path)
             AND NOT EXISTS (
                 SELECT 1 FROM user_images user_image
                  WHERE user_image.path = candidate.path
             )
             AND NOT EXISTS (
                 SELECT 1 FROM people person
                  WHERE person.image_path = candidate.path
                    AND person.image_path IS NOT NULL
                    AND person.image_path <> ''
             )"#,
        [paths.to_vec().into()],
    );
    string_column(conn.query_all_raw(stmt).await.map_err(orm_err)?)
}

fn owner_scope(owner_type: &str, ids: Expr) -> Condition {
    Condition::all().add(Col::OwnerType.eq(owner_type)).add(ids)
}

fn owner_filter(owner_type: &str, owner_id: i64) -> Condition {
    owner_scope(owner_type, Col::OwnerId.eq(owner_id))
}

fn owner_images(owner_type: &str, owner_id: i64, image_type: &str) -> Condition {
    owner_filter(owner_type, owner_id).add(Col::ImageType.eq(image_type))
}

fn user_images_filter(user_id: Uuid, image_type: &str) -> Condition {
    Condition::all()
        .add(UserCol::UserId.eq(user_id))
        .add(UserCol::ImageType.eq(image_type))
}

// Keep DELETE RETURNING narrow even when removing an entire set of artwork.
async fn delete_returning(
    conn: &impl ConnectionTrait,
    filter: Condition,
    column: impl ColumnTrait,
) -> AppResult<Vec<String>> {
    let query = Query::delete()
        .from_table(column.entity_name())
        .cond_where(filter)
        .returning_col(column)
        .to_owned();
    string_column(conn.query_all(&query).await.map_err(orm_err)?)
}

async fn delete_paths(
    conn: &impl ConnectionTrait,
    filter: Condition,
    path: impl ColumnTrait,
) -> AppResult<Vec<String>> {
    let mut paths = delete_returning(conn, filter, path).await?;
    paths.retain(|path| !path.is_empty());
    Ok(paths)
}

/// Remove artwork for owners being deleted in the caller's transaction.
pub(crate) async fn delete_owner_image_paths_on<C: ConnectionTrait>(
    conn: &C,
    owner_type: &str,
    owner_ids: &[i64],
) -> AppResult<Vec<String>> {
    if owner_ids.is_empty() {
        return Ok(Vec::new());
    }
    // The images_owner_type_check constraint stores item artwork as 'Entity'.
    let owner_type = if owner_type == "item" {
        "Entity"
    } else {
        owner_type
    };
    let filter = owner_scope(owner_type, col_eq_any(Col::OwnerId, owner_ids.to_vec()));
    delete_paths(conn, filter, Col::Path).await
}

#[allow(dead_code)]
pub(crate) async fn delete_entity_image_paths_on<C: ConnectionTrait>(
    conn: &C,
    entity_ids: &[i64],
) -> AppResult<Vec<String>> {
    delete_owner_image_paths_on(conn, "item", entity_ids).await
}

#[allow(dead_code)]
pub(crate) async fn delete_user_avatar_paths_on<C: ConnectionTrait>(
    conn: &C,
    user_id: Uuid,
) -> AppResult<Vec<String>> {
    let filter = Condition::all().add(UserCol::UserId.eq(user_id));
    delete_paths(conn, filter, UserCol::Path).await
}

#[derive(DerivePartialModel)]
#[sea_orm(entity = "Images")]
struct StoredImagePath {
    id: i64,
    path: String,
}

// Metadata refreshes verify only the canonical entity being processed. This
// keeps cache-filesystem work proportional to active work rather than doing a
// full catalogue sweep at every startup or library scan.
const IMAGE_PRUNE_METADATA_CONCURRENCY: usize = 8;

/// Remove stale image records for one canonical title before its metadata is
/// refreshed. Cache directories may be cleared independently from PostgreSQL;
/// the request path performs the same lazy repair when a client encounters a
/// missing file.
///
/// Limiting verification to one entity prevents a 500k-item catalogue from
/// issuing millions of filesystem metadata calls during server startup.
pub async fn prune_missing_files_for_entity(pool: &PgPool, entity_id: i64) -> AppResult<u64> {
    let rows = Images::find()
        .filter(owner_filter("Entity", entity_id))
        .order_by_asc(Col::ImageType)
        .order_by_asc(Col::ImageIndex)
        .into_partial_model::<StoredImagePath>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;

    let missing: Vec<StoredImagePath> = stream::iter(rows)
        .map(|row| async move {
            match tokio::fs::metadata(&row.path).await {
                Ok(metadata) if metadata.is_file() => None,
                Ok(_) => Some(row),
                Err(error) if error.kind() == ErrorKind::NotFound => Some(row),
                Err(error) => {
                    tracing::warn!(
                        path = %row.path,
                        %error,
                        "Cannot verify stored image path; keeping the record"
                    );
                    None
                }
            }
        })
        .buffer_unordered(IMAGE_PRUNE_METADATA_CONCURRENCY)
        .filter_map(|row| async move { row })
        .collect()
        .await;

    if missing.is_empty() {
        return Ok(0);
    }

    let (image_ids, paths): (Vec<_>, Vec<_>) =
        missing.into_iter().map(|row| (row.id, row.path)).unzip();
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let owner_exists = lock_image_owner_exists(&tx, "Entity", entity_id).await?;
    // arch-guard: allow-raw-sql(PostgreSQL DELETE USING paired UNNEST arrays rechecks each observed id and path atomically)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "DELETE FROM images i USING UNNEST($1::bigint[], $2::text[]) AS missing(id, path)
         WHERE i.id = missing.id AND i.path = missing.path AND i.owner_type = 'Entity'
           AND i.owner_id = $3 RETURNING i.image_type",
        [image_ids.into(), paths.into(), entity_id.into()],
    );
    let types = string_column(tx.query_all_raw(stmt).await.map_err(orm_err)?)?;
    let removed = types.len() as u64;
    if owner_exists {
        finish_image_deletion(&tx, "Entity", entity_id, types).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(removed)
}

/// Delete one image record after its file was observed missing at request time.
pub async fn delete_missing_file_record(
    pool: &PgPool,
    image_id: i64,
    observed_path: &str,
    owner_type: &str,
    owner_id: i64,
) -> AppResult<bool> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let owner_exists = lock_image_owner_exists(&tx, owner_type, owner_id).await?;
    let types = delete_returning(
        &tx,
        owner_filter(owner_type, owner_id)
            .add(Col::Id.eq(image_id))
            .add(Col::Path.eq(observed_path)),
        Col::ImageType,
    )
    .await?;
    let removed = !types.is_empty();
    if owner_exists {
        finish_image_deletion(&tx, owner_type, owner_id, types).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(removed)
}

/// Prune stale artwork files for the entity owning `version_id` and return its
/// current `(image_tags, backdrop_image_tags)` JSONB columns.
pub async fn get_entity_image_tags(
    pool: &PgPool,
    version_id: i64,
) -> AppResult<Option<(JsonValue, JsonValue)>> {
    let db = orm_db(pool);
    let Some(entity_id) = MediaVersions::find_by_id(version_id)
        .select_only()
        .column(VerCol::EntityId)
        .into_tuple::<i64>()
        .one(&db)
        .await
        .map_err(orm_err)?
    else {
        return Ok(None);
    };
    prune_missing_files_for_entity(pool, entity_id).await?;
    MediaEntities::find_by_id(entity_id)
        .select_only()
        .columns([EntCol::ImageTags, EntCol::BackdropImageTags])
        .into_tuple::<(JsonValue, JsonValue)>()
        .one(&db)
        .await
        .map_err(orm_err)
}

/// Serialize all `Entity` image table mutations and denormalized `media_entities`
/// tag refreshes for the same canonical entity so concurrent image writes/deletes
/// cannot lose tags or race on `media_entities.image_tags`.
async fn lock_entity_images_advisory(tx: &DatabaseTransaction, entity_id: i64) -> AppResult<()> {
    super::lock_text_advisory_orm(tx, &format!("entity-images:{entity_id}")).await
}

// FOR NO KEY UPDATE serializes writers without blocking unrelated FK checks.
async fn lock_owner_row<C: ColumnTrait>(
    tx: &DatabaseTransaction,
    id: C,
    value: impl Into<Value>,
) -> AppResult<bool> {
    lock_id_exists(
        tx,
        C::EntityName::default(),
        id,
        value,
        LockType::NoKeyUpdate,
    )
    .await
}

/// Serialize mutations before reading indices, always locking the owner before its images.
async fn lock_image_owner_exists(
    tx: &DatabaseTransaction,
    owner_type: &str,
    owner_id: i64,
) -> AppResult<bool> {
    match owner_type {
        "Entity" => {
            lock_entity_images_advisory(tx, owner_id).await?;
            lock_owner_row(tx, EntCol::Id, owner_id).await
        }
        "Collection" => lock_owner_row(tx, collections::Column::Id, owner_id).await,
        "Library" => lock_owner_row(tx, libraries::Column::Id, owner_id).await,
        "Genre" => lock_owner_row(tx, taxonomy_items::Column::Id, owner_id).await,
        _ => {
            super::lock_text_advisory_orm(tx, &format!("owner-images:{owner_type}:{owner_id}"))
                .await?;
            Ok(true)
        }
    }
}

async fn lock_image_owner(
    tx: &DatabaseTransaction,
    owner_type: &str,
    owner_id: i64,
) -> AppResult<()> {
    if !lock_image_owner_exists(tx, owner_type, owner_id).await? {
        return Err(AppError::NotFound(format!(
            "{owner_type} {owner_id} not found"
        )));
    }
    Ok(())
}

async fn finish_image_deletion(
    tx: &DatabaseTransaction,
    owner_type: &str,
    owner_id: i64,
    types: Vec<String>,
) -> AppResult<()> {
    if types.is_empty() {
        return Ok(());
    }
    // Stage dense ranks as -1, -2, ... so neither update can collide with a live index.
    // arch-guard: allow-raw-sql(PostgreSQL ranked UPDATE FROM stages negative indices partitioned by image type)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH ranked AS (
               SELECT id, row_number() OVER (PARTITION BY image_type ORDER BY image_index) AS n
               FROM images WHERE owner_type = $1 AND owner_id = $2 AND image_type = ANY($3)
           )
           UPDATE images i SET image_index = -ranked.n
           FROM ranked WHERE i.id = ranked.id AND i.image_index <> ranked.n - 1"#,
        [owner_type.into(), owner_id.into(), types.clone().into()],
    );
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    Images::update_many()
        .col_expr(
            Col::ImageIndex,
            Expr::val(-1).sub(Expr::col(Col::ImageIndex)),
        )
        .filter(owner_filter(owner_type, owner_id))
        .filter(col_eq_any(Col::ImageType, types))
        .filter(Col::ImageIndex.lt(0))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    if owner_type == "Entity" {
        sync_entity_image_tags_in_transaction(tx, owner_id).await?;
    }
    Ok(())
}

async fn sync_entity_image_tags_in_transaction(
    tx: &DatabaseTransaction,
    entity_id: i64,
) -> AppResult<()> {
    let rows = Images::find()
        .select_only()
        .columns([Col::ImageType, Col::Tag])
        .filter(owner_filter("Entity", entity_id))
        .order_by_asc(Col::ImageType)
        .order_by_asc(Col::ImageIndex)
        .into_tuple::<(String, String)>()
        .all(tx)
        .await
        .map_err(orm_err)?;

    let mut image_tags = HashMap::new();
    let mut backdrop_tags = Vec::new();
    for (image_type, tag) in rows {
        if image_type.eq_ignore_ascii_case("Backdrop") {
            backdrop_tags.push(tag);
        } else {
            image_tags.entry(image_type).or_insert(tag);
        }
    }

    MediaEntities::update_many()
        .col_expr(EntCol::ImageTags, Expr::val(json!(image_tags)))
        .col_expr(EntCol::BackdropImageTags, Expr::val(json!(backdrop_tags)))
        .col_expr(EntCol::DateModified, Expr::current_timestamp())
        .filter(EntCol::Id.eq(entity_id))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// List `(owner_id, image_type, tag)` rows ordered by `(owner_id, image_type, image_index)`
/// for a batch of owners of the same `owner_type` (e.g. `'Collection'`, `'Library'`).
pub async fn list_owner_image_tags(
    pool: &PgPool,
    owner_type: &str,
    owner_ids: &[i64],
) -> AppResult<Vec<(i64, String, String)>> {
    if owner_ids.is_empty() {
        return Ok(Vec::new());
    }
    Images::find()
        .select_only()
        .columns([Col::OwnerId, Col::ImageType, Col::Tag])
        .filter(owner_scope(
            owner_type,
            col_in_scope(Col::OwnerId, owner_ids.iter().copied()),
        ))
        .order_by_asc(Col::OwnerId)
        .order_by_asc(Col::ImageType)
        .order_by_asc(Col::ImageIndex)
        .into_tuple::<(i64, String, String)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

#[derive(Debug, Clone)]
pub struct MediaVersionImageTarget {
    pub entity_id: i64,
    pub library_id: i64,
    pub item_type: String,
    pub official_rating: Option<String>,
    pub tags: JsonValue,
    pub image: Option<ImageRow>,
}

fn image_row(image: ImageModel) -> ImageRow {
    ImageRow {
        id: image.id,
        item_id: image.owner_id,
        owner_type: Some(image.owner_type),
        image_type: image.image_type,
        image_index: image.image_index,
        path: image.path,
        tag: image.tag,
        width: image.width,
        height: image.height,
        size: image.size,
        format: image.format,
    }
}

impl MediaVersionImageTarget {
    fn decode(row: &QueryResult, prefix: &str) -> Result<Self, sea_orm::DbErr> {
        // Only a NULL image primary key means no match. Propagate decode errors
        // for every other column of a matching image.
        let image = if row.try_get::<Option<i64>>(prefix, "id")?.is_some() {
            Some(image_row(ImageModel::from_query_result(row, prefix)?))
        } else {
            None
        };
        Ok(Self {
            entity_id: row.try_get(prefix, "entity_id")?,
            library_id: row.try_get(prefix, "library_id")?,
            item_type: row.try_get(prefix, "item_type")?,
            official_rating: row.try_get(prefix, "official_rating")?,
            tags: row.try_get(prefix, "tags")?,
            image,
        })
    }
}

/// Return the version's access scope and item type even when it has no matching image.
pub async fn get_media_version_image_target(
    pool: &PgPool,
    version_id: i64,
    image_type: &str,
    image_index: i32,
) -> AppResult<Option<MediaVersionImageTarget>> {
    let series_v = Alias::new("series_v");
    let series_e = Alias::new("series_e");
    let query = Query::select()
        .column((MediaVersions, VerCol::EntityId))
        .column((MediaEntities, EntCol::LibraryId))
        .expr_as(
            Expr::col((MediaEntities, EntCol::Type)),
            Alias::new("item_type"),
        )
        .expr_as(
            Expr::cust_with_exprs(
                "COALESCE(NULLIF(btrim($1), ''), $2)",
                [
                    Expr::col((MediaEntities, EntCol::OfficialRating)),
                    Expr::col((series_e.clone(), EntCol::OfficialRating)),
                ],
            ),
            EntCol::OfficialRating,
        )
        .column((MediaEntities, EntCol::Tags))
        .columns(Col::iter().map(|col| (Images, col)))
        .from(MediaVersions)
        .join(
            JoinType::InnerJoin,
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .join_as(
            JoinType::LeftJoin,
            MediaVersions,
            series_v.clone(),
            Expr::col((series_v.clone(), VerCol::Id)).equals((MediaEntities, EntCol::SeriesId)),
        )
        .join_as(
            JoinType::LeftJoin,
            MediaEntities,
            series_e.clone(),
            Condition::all()
                .add(Expr::col((series_e.clone(), EntCol::Id)).equals((series_v, VerCol::EntityId)))
                .add(Expr::col((series_e, EntCol::Type)).eq("Series")),
        )
        .join(
            JoinType::LeftJoin,
            Images,
            Condition::all()
                .add(Col::OwnerType.eq("Entity"))
                .add(Expr::col((Images, Col::OwnerId)).equals((MediaVersions, VerCol::EntityId)))
                .add(Col::ImageType.eq(image_type))
                .add(Col::ImageIndex.eq(image_index)),
        )
        .and_where(VerCol::Id.eq(version_id))
        .to_owned();
    orm_db(pool)
        .query_one(&query)
        .await
        .map_err(orm_err)?
        .map(|row| MediaVersionImageTarget::decode(&row, ""))
        .transpose()
        .map_err(orm_err)
}

/// Replace an incomplete dimension pair if the image still matches the inspected file.
pub async fn backfill_dimensions_if_missing(
    pool: &PgPool,
    image_id: i64,
    expected_tag: &str,
    expected_path: &str,
    width: i32,
    height: i32,
) -> AppResult<bool> {
    if width <= 0 || height <= 0 {
        return Ok(false);
    }
    let result = Images::update_many()
        .col_expr(Col::Width, Expr::val(width))
        .col_expr(Col::Height, Expr::val(height))
        .filter(Col::Id.eq(image_id))
        .filter(Col::Tag.eq(expected_tag))
        .filter(Col::Path.eq(expected_path))
        .filter(Col::Width.is_null().or(Col::Height.is_null()))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected > 0)
}

pub async fn get_owner_image(
    pool: &PgPool,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
    image_index: i32,
) -> AppResult<Option<ImageRow>> {
    let row = Images::find()
        .filter(owner_images(owner_type, owner_id, image_type))
        .filter(Col::ImageIndex.eq(image_index))
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(image_row))
}

pub async fn delete_owner_images(
    pool: &PgPool,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
    image_index: Option<i32>,
) -> AppResult<Vec<String>> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_image_owner(&tx, owner_type, owner_id).await?;
    let filter = owner_images(owner_type, owner_id, image_type)
        .add_option(image_index.map(|index| Col::ImageIndex.eq(index)));
    let paths = delete_returning(&tx, filter, Col::Path).await?;
    if image_index.is_some() && !paths.is_empty() {
        finish_image_deletion(&tx, owner_type, owner_id, vec![image_type.to_owned()]).await?;
    } else if owner_type == "Entity" {
        sync_entity_image_tags_in_transaction(&tx, owner_id).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(paths)
}

pub async fn list_owner_images_ordered(
    pool: &PgPool,
    owner_type: &str,
    owner_id: i64,
) -> AppResult<Vec<ImageRow>> {
    let kind = |name: &str| Func::lower(Expr::col(Col::ImageType)).eq(name);
    let priority: Expr = Expr::case(kind("primary"), 0)
        .case(kind("art"), 1)
        .case(kind("banner"), 2)
        .case(kind("disc"), 3)
        .case(kind("logo"), 4)
        .case(kind("thumb"), 5)
        .case(kind("backdrop"), 6)
        .finally(100)
        .into();
    let rows = Images::find()
        .filter(owner_filter(owner_type, owner_id))
        .order_by_asc(priority)
        .order_by_asc(Col::ImageIndex)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(image_row).collect())
}

async fn move_image_index_tx(
    tx: &DatabaseTransaction,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
    from: i32,
    to: i32,
) -> AppResult<u64> {
    let result = Images::update_many()
        .col_expr(Col::ImageIndex, Expr::val(to))
        .filter(owner_images(owner_type, owner_id, image_type))
        .filter(Col::ImageIndex.eq(from))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected)
}

pub async fn swap_owner_image_index(
    pool: &PgPool,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
    index: i32,
    new_index: i32,
) -> AppResult<bool> {
    if index < 0 || new_index < 0 {
        return Ok(false);
    }
    let temp_index = i32::MIN;
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_image_owner(&tx, owner_type, owner_id).await?;
    Images::find()
        .select_only()
        .column(Col::Id)
        .filter(owner_images(owner_type, owner_id, image_type))
        .order_by_asc(Col::ImageIndex)
        .lock_exclusive()
        .into_tuple::<i64>()
        .all(&tx)
        .await
        .map_err(orm_err)?;

    let updated =
        move_image_index_tx(&tx, owner_type, owner_id, image_type, index, temp_index).await?;
    if updated == 0 {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(false);
    }
    if index != new_index {
        move_image_index_tx(&tx, owner_type, owner_id, image_type, new_index, index).await?;
    }
    move_image_index_tx(&tx, owner_type, owner_id, image_type, temp_index, new_index).await?;
    if owner_type == "Entity" {
        sync_entity_image_tags_in_transaction(&tx, owner_id).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(true)
}

pub async fn list_owner_primary_tags(
    pool: &PgPool,
    owner_type: &str,
    owner_ids: &[i64],
    case_insensitive: bool,
) -> AppResult<Vec<(i64, String)>> {
    if owner_ids.is_empty() {
        return Ok(Vec::new());
    }
    let primary = if case_insensitive {
        Col::ImageType.is_in(["Primary", "primary"])
    } else {
        Col::ImageType.eq("Primary")
    };
    Images::find()
        .select_only()
        .columns([Col::OwnerId, Col::Tag])
        .filter(Col::OwnerType.eq(owner_type))
        .filter(col_eq_any(Col::OwnerId, owner_ids.to_vec()))
        .filter(primary)
        .filter(Col::ImageIndex.eq(0))
        .into_tuple::<(i64, String)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

/// Fetch both fallback candidates without imposing an order on cover sampling.
pub async fn get_entity_artwork_paths(
    pool: &PgPool,
    entity_ids: &[i64],
) -> AppResult<HashMap<(i64, bool), String>> {
    if entity_ids.is_empty() {
        return Ok(Default::default());
    }
    let rows = Images::find()
        .select_only()
        .column(Col::OwnerId)
        .expr(Col::ImageType.eq("Backdrop"))
        .column(Col::Path)
        .filter(Col::OwnerType.eq("Entity"))
        .filter(col_eq_any(Col::OwnerId, entity_ids.to_vec()))
        .filter(Col::ImageIndex.eq(0))
        .filter(Col::ImageType.is_in(["Primary", "Backdrop"]))
        .into_tuple::<(i64, bool, String)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows
        .into_iter()
        .map(|(id, backdrop, path)| ((id, backdrop), path))
        .collect())
}

pub async fn get_owner_image_path_and_tag(
    pool: &PgPool,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
    image_index: i32,
) -> AppResult<Option<(String, String)>> {
    Images::find()
        .select_only()
        .columns([Col::Path, Col::Tag])
        .filter(owner_images(owner_type, owner_id, image_type))
        .filter(Col::ImageIndex.eq(image_index))
        .into_tuple::<(String, String)>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

async fn next_image_index(
    tx: &DatabaseTransaction,
    filter: Condition,
    column: impl ColumnTrait,
) -> AppResult<i32> {
    let query = Query::select()
        .expr(Func::coalesce([
            Func::max(Expr::col(column)).add(1),
            Expr::val(0),
        ]))
        .from(column.entity_name())
        .cond_where(filter)
        .to_owned();
    tx.query_one(&query)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(sea_orm::DbErr::RecordNotFound("image index".into())))?
        .try_get_by_index(0)
        .map_err(orm_err)
}

/// Passing None appends under the owner lock. Explicit indices replace only that slot.
#[allow(clippy::too_many_arguments)]
pub async fn upsert_owner_image(
    pool: &PgPool,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
    image_index: impl Into<Option<i32>>,
    path: &str,
    tag: &str,
    width: Option<i32>,
    height: Option<i32>,
    size: impl Into<Option<i64>>,
    format: &str,
) -> AppResult<i32> {
    let requested_index = image_index.into();
    if matches!(requested_index, Some(index) if index < 0) {
        return Err(AppError::ValidationError("Invalid image index".into()));
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_image_owner(&tx, owner_type, owner_id).await?;
    let index = match requested_index {
        Some(index) => index,
        None => {
            next_image_index(
                &tx,
                owner_images(owner_type, owner_id, image_type),
                Col::ImageIndex,
            )
            .await?
        }
    };
    let image = StagedImage {
        image_type: image_type.to_owned(),
        image_index: index,
        path: path.to_owned(),
        tag: tag.to_owned(),
        width,
        height,
        size: size.into(),
        format: format.to_owned(),
    };
    Images::insert(image.active_model(owner_type, owner_id))
        .on_conflict(
            OnConflict::columns([
                Col::OwnerType,
                Col::OwnerId,
                Col::ImageType,
                Col::ImageIndex,
            ])
            .update_columns([
                Col::Path,
                Col::Tag,
                Col::Width,
                Col::Height,
                Col::Size,
                Col::Format,
            ])
            .to_owned(),
        )
        .exec_without_returning(&tx)
        .await
        .map_err(orm_err)?;
    if owner_type == "Entity" {
        sync_entity_image_tags_in_transaction(&tx, owner_id).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(index)
}

pub struct StagedImage {
    pub image_type: String,
    pub image_index: i32,
    pub path: String,
    pub tag: String,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub size: Option<i64>,
    pub format: String,
}

impl StagedImage {
    fn active_model(&self, owner_type: &str, owner_id: i64) -> ImageActiveModel {
        ImageActiveModel {
            owner_type: Set(owner_type.to_owned()),
            owner_id: Set(owner_id),
            image_type: Set(self.image_type.clone()),
            image_index: Set(self.image_index),
            path: Set(self.path.clone()),
            tag: Set(self.tag.clone()),
            width: Set(self.width),
            height: Set(self.height),
            size: Set(self.size),
            format: Set(Some(self.format.clone())),
            ..Default::default()
        }
    }
}

/// Replace only types with successful downloads and publish their tags atomically.
pub async fn replace_entity_images(
    pool: &PgPool,
    entity_id: i64,
    images: &[StagedImage],
) -> AppResult<Vec<String>> {
    // Sequential upserts kept the last download for each slot.
    let mut slots = BTreeMap::new();
    for image in images {
        slots.insert((image.image_type.as_str(), image.image_index), image);
    }
    let mut types: Vec<_> = slots.keys().map(|(kind, _)| (*kind).to_owned()).collect();
    types.dedup();

    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    if !lock_image_owner_exists(&tx, "Entity", entity_id).await? {
        return Err(orm_err(sea_orm::DbErr::RecordNotFound(
            "image owner".into(),
        )));
    }
    let paths = delete_returning(
        &tx,
        owner_filter("Entity", entity_id).add(col_in_scope(Col::ImageType, types)),
        Col::Path,
    )
    .await?;
    let models = slots
        .into_values()
        .map(|image| image.active_model("Entity", entity_id));
    Images::insert_many(models)
        .exec_without_returning(&tx)
        .await
        .map_err(orm_err)?;
    sync_entity_image_tags_in_transaction(&tx, entity_id).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(paths)
}

// ============================================================
// Dedicated `user_images` table (UUID FK -> users(id))
// ============================================================

query_result! {
    #[derive(Debug, Clone)]
    pub struct UserPrimaryImageRow {
        pub user_id: Uuid,
        pub tag: String,
        pub width: Option<i32>,
        pub height: Option<i32>,
    }

    #[derive(DerivePartialModel)]
    #[sea_orm(entity = "UserImages")]
    struct UserPrimaryImageQueryRow;
}

async fn lock_user_owner(tx: &DatabaseTransaction, user_id: Uuid) -> AppResult<()> {
    if !lock_owner_row(tx, users::Column::Id, user_id).await? {
        return Err(AppError::NotFound(format!("User {user_id} not found")));
    }
    Ok(())
}

async fn compact_user_image_indices(
    tx: &DatabaseTransaction,
    user_id: Uuid,
    image_type: &str,
) -> AppResult<()> {
    // arch-guard: allow-raw-sql(PostgreSQL ranked UPDATE FROM stages negative user image indices without unique conflicts)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH ranked AS (
               SELECT id, row_number() OVER (ORDER BY image_index) AS n
               FROM user_images WHERE user_id = $1 AND image_type = $2
           )
           UPDATE user_images i SET image_index = -ranked.n
           FROM ranked WHERE i.id = ranked.id AND i.image_index <> ranked.n - 1"#,
        [user_id.into(), image_type.into()],
    );
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    UserImages::update_many()
        .col_expr(
            UserCol::ImageIndex,
            Expr::val(-1).sub(Expr::col(UserCol::ImageIndex)),
        )
        .filter(user_images_filter(user_id, image_type))
        .filter(UserCol::ImageIndex.lt(0))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn get_user_image(
    pool: &PgPool,
    user_id: Uuid,
    image_type: &str,
    image_index: i32,
) -> AppResult<Option<UserImageRow>> {
    let row = UserImages::find()
        .filter(user_images_filter(user_id, image_type))
        .filter(UserCol::ImageIndex.eq(image_index))
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(|image| UserImageRow {
        id: image.id,
        user_id: image.user_id,
        image_type: image.image_type,
        image_index: image.image_index,
        path: image.path,
        tag: image.tag,
        width: image.width,
        height: image.height,
        size: image.size,
        format: image.format,
    }))
}

pub async fn get_user_image_path_and_tag(
    pool: &PgPool,
    user_id: Uuid,
    image_type: &str,
    image_index: i32,
) -> AppResult<Option<(String, String)>> {
    UserImages::find()
        .select_only()
        .columns([UserCol::Path, UserCol::Tag])
        .filter(user_images_filter(user_id, image_type))
        .filter(UserCol::ImageIndex.eq(image_index))
        .into_tuple::<(String, String)>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn list_user_primary_images(
    pool: &PgPool,
    user_ids: &[Uuid],
) -> AppResult<Vec<UserPrimaryImageRow>> {
    if user_ids.is_empty() {
        return Ok(Vec::new());
    }
    UserImages::find()
        .filter(col_eq_any(UserCol::UserId, user_ids.to_vec()))
        .filter(UserCol::ImageType.is_in(["Primary", "primary"]))
        .filter(UserCol::ImageIndex.eq(0))
        .into_partial_model::<UserPrimaryImageQueryRow>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

#[allow(clippy::too_many_arguments)]
pub async fn upsert_user_image(
    pool: &PgPool,
    user_id: Uuid,
    image_type: &str,
    image_index: impl Into<Option<i32>>,
    path: &str,
    tag: &str,
    width: Option<i32>,
    height: Option<i32>,
    size: impl Into<Option<i64>>,
    format: &str,
) -> AppResult<i32> {
    let requested_index = image_index.into();
    if matches!(requested_index, Some(index) if index < 0) {
        return Err(AppError::ValidationError("Invalid image index".into()));
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_user_owner(&tx, user_id).await?;
    let index = match requested_index {
        Some(index) => index,
        None => {
            next_image_index(
                &tx,
                user_images_filter(user_id, image_type),
                UserCol::ImageIndex,
            )
            .await?
        }
    };
    UserImages::insert(user_images::ActiveModel {
        user_id: Set(user_id),
        image_type: Set(image_type.to_owned()),
        image_index: Set(index),
        path: Set(path.to_owned()),
        tag: Set(tag.to_owned()),
        width: Set(width),
        height: Set(height),
        size: Set(size.into()),
        format: Set(Some(format.to_owned())),
        ..Default::default()
    })
    .on_conflict(
        OnConflict::columns([UserCol::UserId, UserCol::ImageType, UserCol::ImageIndex])
            .update_columns([
                UserCol::Path,
                UserCol::Tag,
                UserCol::Width,
                UserCol::Height,
                UserCol::Size,
                UserCol::Format,
            ])
            .to_owned(),
    )
    .exec_without_returning(&tx)
    .await
    .map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(index)
}

pub async fn delete_user_images(
    pool: &PgPool,
    user_id: Uuid,
    image_type: &str,
    image_index: Option<i32>,
) -> AppResult<Vec<String>> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_user_owner(&tx, user_id).await?;
    let filter = user_images_filter(user_id, image_type)
        .add_option(image_index.map(|index| UserCol::ImageIndex.eq(index)));
    let paths = delete_returning(&tx, filter, UserCol::Path).await?;
    if image_index.is_some() && !paths.is_empty() {
        compact_user_image_indices(&tx, user_id, image_type).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(paths)
}

/// List every cached artwork path currently referenced by `images`, `user_images`,
/// or `people` for periodic orphaned-cache pruning.
pub async fn list_all_referenced_paths(pool: &PgPool) -> AppResult<Vec<String>> {
    let query = Query::select()
        .column(Col::Path)
        .from(Images)
        .union(
            UnionType::All,
            Query::select()
                .column(UserCol::Path)
                .from(UserImages)
                .to_owned(),
        )
        .union(
            UnionType::All,
            Query::select()
                .column(people::Column::ImagePath)
                .from(people::Entity)
                .and_where(people::Column::ImagePath.is_not_null())
                // Generic plans need the literal predicate to use people_image_path_idx.
                .and_where(Expr::cust("people.image_path <> ''"))
                .to_owned(),
        )
        .to_owned();
    string_column(orm_db(pool).query_all(&query).await.map_err(orm_err)?)
}

/// List every live `media_versions.id` for daily orphaned cache-directory
/// reconciliation (`cache/{subtitles,attachments,chapters,bif}/<version_id>`).
pub async fn list_all_version_ids(pool: &PgPool) -> AppResult<HashSet<i64>> {
    let ids = MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .into_tuple::<i64>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(ids.into_iter().collect())
}
