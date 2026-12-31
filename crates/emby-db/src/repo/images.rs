//! Image slots owned by a catalog entity, library, collection, genre or user.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::ErrorKind;

use crate::error::{DbError, DbResult};
use crate::projections::media_item::Catalog;
use futures_util::{StreamExt, stream};
use sea_orm::{
    ActiveModelTrait,
    ActiveValue::Set,
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, DbBackend, DerivePartialModel,
    EntityTrait, ExprTrait, FromQueryResult, Iterable, JoinType, QueryFilter, QueryOrder,
    QueryResult, QuerySelect, Statement, TransactionTrait, Value,
    sea_query::{Alias, Expr, Func, LockType, OnConflict, Query, UnionType},
};
use serde_json::Value as JsonValue;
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
        metadata_scrape_queue::Entity as MetadataScrapeQueue,
        people, taxonomy_items,
        user_images::{self, Column as UserCol, Entity as UserImages},
        users,
    },
    models::{ImageRow, UserImageRow},
    orm::{col_eq_any, col_in_scope, orm_db, orm_err},
    repo::{
        locks::lock_id_exists,
        scrape_tracking::{QueueSettlement, queue_model_to_snapshot},
    },
};

fn string_column(rows: Vec<QueryResult>) -> DbResult<Vec<String>> {
    rows.into_iter()
        .map(|row| row.try_get_by_index(0).map_err(orm_err))
        .collect()
}

pub async fn unreferenced_paths(pool: &PgPool, paths: &[String]) -> DbResult<Vec<String>> {
    unreferenced_paths_on(&orm_db(pool), paths).await
}

pub(crate) async fn unreferenced_paths_on<C: ConnectionTrait>(
    conn: &C,
    paths: &[String],
) -> DbResult<Vec<String>> {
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

fn owner_column(owner_type: &str) -> DbResult<Col> {
    match owner_type {
        "Entity" => Ok(Col::EntityId),
        "Collection" => Ok(Col::CollectionId),
        "Library" => Ok(Col::LibraryId),
        "Genre" => Ok(Col::GenreId),
        _ => Err(DbError::ValidationError(format!(
            "Invalid image owner type {owner_type}"
        ))),
    }
}

fn owner_filter(owner_type: &str, owner_id: i64) -> DbResult<Condition> {
    Ok(Condition::all().add(owner_column(owner_type)?.eq(owner_id)))
}

fn owner_images(owner_type: &str, owner_id: i64, image_type: &str) -> DbResult<Condition> {
    Ok(owner_filter(owner_type, owner_id)?.add(Col::ImageType.eq(image_type)))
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
) -> DbResult<Vec<String>> {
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
) -> DbResult<Vec<String>> {
    let mut paths = delete_returning(conn, filter, path).await?;
    paths.retain(|path| !path.is_empty());
    Ok(paths)
}

/// Remove artwork for owners being deleted in the caller's transaction.
pub(crate) async fn delete_owner_image_paths_on<C: ConnectionTrait>(
    conn: &C,
    owner_type: &str,
    owner_ids: &[i64],
) -> DbResult<Vec<String>> {
    if owner_ids.is_empty() {
        return Ok(Vec::new());
    }
    let filter = Condition::all().add(col_eq_any(owner_column(owner_type)?, owner_ids.to_vec()));
    delete_paths(conn, filter, Col::Path).await
}

/// Capture paths under the owner lock, before ON DELETE CASCADE removes them.
/// After deletion, filter out surviving owners and any other references.
pub(crate) async fn entity_image_paths_on(
    conn: &impl ConnectionTrait,
    entity_ids: &[i64],
) -> DbResult<Vec<String>> {
    if entity_ids.is_empty() {
        return Ok(Vec::new());
    }
    Images::find()
        .select_only()
        .column(Col::Path)
        .filter(col_eq_any(Col::EntityId, entity_ids.to_vec()))
        .into_tuple::<String>()
        .all(conn)
        .await
        .map_err(orm_err)
}

pub(crate) async fn delete_user_avatar_paths_on<C: ConnectionTrait>(
    conn: &C,
    user_id: Uuid,
) -> DbResult<Vec<String>> {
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
pub async fn prune_missing_files_for_entity(pool: &PgPool, entity_id: i64) -> DbResult<u64> {
    let rows = Images::find()
        .filter(owner_filter("Entity", entity_id)?)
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

    delete_missing_file_records(
        pool,
        "Entity",
        entity_id,
        missing.into_iter().map(|row| (row.id, row.path)),
    )
    .await
}

/// Recheck all observed slots under one owner lock and compact each affected
/// image type once, whether the caller was a list request or a scraper.
pub async fn delete_missing_file_records(
    pool: &PgPool,
    owner_type: &str,
    owner_id: i64,
    missing: impl IntoIterator<Item = (i64, String)>,
) -> DbResult<u64> {
    use sea_orm::Iden;
    let owner = owner_column(owner_type)?.to_string();
    let (image_ids, paths): (Vec<_>, Vec<_>) = missing.into_iter().unzip();
    if image_ids.is_empty() {
        return Ok(0);
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let owner_exists = lock_image_owner_exists(&tx, owner_type, owner_id).await?;
    // arch-guard: allow-raw-sql(PostgreSQL DELETE USING paired UNNEST arrays rechecks each observed id and path atomically)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!("DELETE FROM images i USING UNNEST($1::bigint[], $2::text[]) AS missing(id, path)
         WHERE i.id = missing.id AND i.path = missing.path AND i.{owner} = $3 RETURNING i.image_type"),
        [image_ids.into(), paths.into(), owner_id.into()],
    );
    let types = string_column(tx.query_all_raw(stmt).await.map_err(orm_err)?)?;
    let removed = types.len() as u64;
    if owner_exists {
        finish_image_deletion(&tx, owner_type, owner_id, types).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(removed)
}

/// Prune stale artwork files for the entity owning `version_id` and return its
/// current tags derived from the surviving image slots.
pub async fn get_entity_image_tags(
    pool: &PgPool,
    version_id: i64,
) -> DbResult<Option<(JsonValue, JsonValue)>> {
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
    let query = Query::select()
        .columns([Catalog::ImageTags, Catalog::BackdropImageTags])
        .from(Catalog::Table)
        .and_where(Expr::col(EntCol::Id).eq(entity_id))
        .take();
    db.query_one(&query)
        .await
        .map_err(orm_err)?
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .transpose()
}

// FOR NO KEY UPDATE serializes writers without blocking unrelated FK checks.
async fn lock_owner_row<C: ColumnTrait>(
    tx: &DatabaseTransaction,
    id: C,
    value: impl Into<Value>,
) -> DbResult<bool> {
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
) -> DbResult<bool> {
    match owner_type {
        "Entity" => lock_owner_row(tx, EntCol::Id, owner_id).await,
        "Collection" => lock_owner_row(tx, collections::Column::Id, owner_id).await,
        "Library" => lock_owner_row(tx, libraries::Column::Id, owner_id).await,
        "Genre" => lock_owner_row(tx, taxonomy_items::Column::Id, owner_id).await,
        _ => Err(DbError::ValidationError(format!(
            "Invalid image owner type {owner_type}"
        ))),
    }
}

async fn lock_image_owner(
    tx: &DatabaseTransaction,
    owner_type: &str,
    owner_id: i64,
) -> DbResult<()> {
    if !lock_image_owner_exists(tx, owner_type, owner_id).await? {
        return Err(DbError::NotFound(format!(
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
) -> DbResult<()> {
    if types.is_empty() {
        return Ok(());
    }
    let owner = owner_column(owner_type)?;
    let filter = Condition::all()
        .add(owner.eq(owner_id))
        .add(col_eq_any(Col::ImageType, types));
    compact_indices(tx, filter, owner, Col::Id, Col::ImageType, Col::ImageIndex).await
}

/// Only unregister local files under the removed root. The caller has locked
/// their surviving owners. Never send these paths to filesystem cleanup.
pub(super) async fn detach_local_images(
    tx: &DatabaseTransaction,
    owners: Vec<i64>,
    paths: Condition,
) -> DbResult<()> {
    if owners.is_empty() {
        return Ok(());
    }
    let delete = Query::delete()
        .from_table(Images)
        .and_where(col_eq_any(Col::EntityId, owners))
        .cond_where(paths)
        .returning(Query::returning().columns([Col::EntityId, Col::ImageType]))
        .take();
    let mut affected = BTreeMap::<String, Vec<i64>>::new();
    for row in tx.query_all(&delete).await.map_err(orm_err)? {
        let (id, kind) = row
            .try_get_many_by_index::<(i64, String)>()
            .map_err(orm_err)?;
        affected.entry(kind).or_default().push(id);
    }
    if affected.is_empty() {
        return Ok(());
    }
    let mut slots = Condition::any();
    for (kind, ids) in affected {
        slots = slots.add(
            Condition::all()
                .add(Col::ImageType.eq(kind))
                .add(col_eq_any(Col::EntityId, ids)),
        );
    }
    compact_indices(
        tx,
        slots,
        Col::EntityId,
        Col::Id,
        Col::ImageType,
        Col::ImageIndex,
    )
    .await
}

// Compute the dense positions for each affected owner and type in one read.
// Move slots in ascending order so the unique index never sees a collision.
async fn compact_indices<C: ColumnTrait>(
    tx: &DatabaseTransaction,
    filter: Condition,
    owner: C,
    id: C,
    kind: C,
    index: C,
) -> DbResult<()> {
    let query = Query::select()
        .columns([id, index])
        .expr(Expr::cust_with_exprs(
            "ROW_NUMBER() OVER (PARTITION BY $1, $2 ORDER BY $3) - 1",
            [owner.into_expr(), kind.into_expr(), index.into_expr()],
        ))
        .from(id.entity_name())
        .cond_where(filter)
        .order_by(owner, sea_orm::Order::Asc)
        .order_by(kind, sea_orm::Order::Asc)
        .order_by(index, sea_orm::Order::Asc)
        .take();
    for row in tx.query_all(&query).await.map_err(orm_err)? {
        let (image_id, current, target): (i64, i32, i64) =
            row.try_get_many_by_index().map_err(orm_err)?;
        if i64::from(current) != target {
            let slot = i32::try_from(target)
                .map_err(|_| DbError::ValidationError("Too many images".into()))?;
            let update = Query::update()
                .table(id.entity_name())
                .value(index, slot)
                .and_where(id.eq(image_id))
                .take();
            tx.execute(&update).await.map_err(orm_err)?;
        }
    }
    Ok(())
}

/// List `(owner_id, image_type, tag)` rows ordered by `(owner_id, image_type, image_index)`
/// for a batch of owners of the same `owner_type` (e.g. `'Collection'`, `'Library'`).
pub async fn list_owner_image_tags(
    pool: &PgPool,
    owner_type: &str,
    owner_ids: &[i64],
) -> DbResult<Vec<(i64, String, String)>> {
    if owner_ids.is_empty() {
        return Ok(Vec::new());
    }
    let owner = owner_column(owner_type)?;
    Images::find()
        .select_only()
        .columns([owner, Col::ImageType, Col::Tag])
        .filter(col_in_scope(owner, owner_ids.iter().copied()))
        .order_by_asc(owner)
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

fn image_row(image: ImageModel) -> Result<ImageRow, sea_orm::DbErr> {
    let (owner_type, item_id) = match (
        image.entity_id,
        image.library_id,
        image.collection_id,
        image.genre_id,
    ) {
        (Some(id), None, None, None) => ("Entity", id),
        (None, Some(id), None, None) => ("Library", id),
        (None, None, Some(id), None) => ("Collection", id),
        (None, None, None, Some(id)) => ("Genre", id),
        _ => {
            return Err(sea_orm::DbErr::Type(format!(
                "Invalid owner of image {}",
                image.id
            )));
        }
    };
    Ok(ImageRow {
        id: image.id,
        item_id,
        owner_type: Some(owner_type.into()),
        image_type: image.image_type,
        image_index: image.image_index,
        path: image.path,
        tag: image.tag,
        width: image.width,
        height: image.height,
        size: image.size,
        format: image.format,
    })
}

impl MediaVersionImageTarget {
    fn decode(row: &QueryResult, prefix: &str) -> Result<Self, sea_orm::DbErr> {
        // Only a NULL image primary key means no match. Propagate decode errors
        // for every other column of a matching image.
        let image = if row.try_get::<Option<i64>>(prefix, "id")?.is_some() {
            Some(image_row(ImageModel::from_query_result(row, prefix)?)?)
        } else {
            None
        };
        Ok(Self {
            entity_id: row.try_get(prefix, "scope_entity_id")?,
            library_id: row.try_get(prefix, "scope_library_id")?,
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
) -> DbResult<Option<MediaVersionImageTarget>> {
    let series_e = Alias::new("series_e");
    let query = Query::select()
        .expr_as(
            Expr::col((MediaVersions, VerCol::EntityId)),
            "scope_entity_id",
        )
        .expr_as(
            Expr::col((MediaEntities, EntCol::LibraryId)),
            "scope_library_id",
        )
        .expr_as(
            Expr::col((MediaEntities, EntCol::Type)),
            Alias::new("item_type"),
        )
        .expr_as(
            Expr::cust_with_exprs(
                "COALESCE(NULLIF(public.linlang_trim_ws($1), ''), NULLIF(public.linlang_trim_ws($2), ''))",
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
        .join_as(
            JoinType::InnerJoin,
            Catalog::Table,
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .join_as(
            JoinType::LeftJoin,
            MediaEntities,
            series_e.clone(),
            Condition::all()
                .add(
                    Expr::col((series_e.clone(), EntCol::Id))
                        .equals((MediaEntities, Catalog::SeriesEntityId)),
                )
                .add(Expr::col((series_e, EntCol::Type)).eq("Series")),
        )
        .join(
            JoinType::LeftJoin,
            Images,
            Condition::all()
                .add(Expr::col((Images, Col::EntityId)).equals((MediaVersions, VerCol::EntityId)))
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
) -> DbResult<bool> {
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
) -> DbResult<Option<ImageRow>> {
    get_owner_image_on(&orm_db(pool), owner_type, owner_id, image_type, image_index).await
}

pub async fn get_owner_image_tx(
    tx: &crate::DbTransaction,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
    image_index: i32,
) -> DbResult<Option<ImageRow>> {
    get_owner_image_on(tx.conn(), owner_type, owner_id, image_type, image_index).await
}

async fn get_owner_image_on(
    db: &impl ConnectionTrait,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
    image_index: i32,
) -> DbResult<Option<ImageRow>> {
    let row = Images::find()
        .filter(owner_images(owner_type, owner_id, image_type)?)
        .filter(Col::ImageIndex.eq(image_index))
        .one(db)
        .await
        .map_err(orm_err)?;
    row.map(image_row).transpose().map_err(orm_err)
}

pub async fn delete_owner_images(
    pool: &PgPool,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
    image_index: Option<i32>,
) -> DbResult<Vec<String>> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_image_owner(&tx, owner_type, owner_id).await?;
    let filter = owner_images(owner_type, owner_id, image_type)?
        .add_option(image_index.map(|index| Col::ImageIndex.eq(index)));
    let paths = delete_returning(&tx, filter, Col::Path).await?;
    if image_index.is_some() && !paths.is_empty() {
        finish_image_deletion(&tx, owner_type, owner_id, vec![image_type.to_owned()]).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(paths)
}

/// The publisher holds the owner lock, so reorders and compaction cannot race
/// this read of the post-replacement Primary slots.
pub async fn live_primary_tags_tx(
    tx: &crate::DbTransaction,
    owner_type: &str,
    owner_id: i64,
) -> DbResult<HashSet<String>> {
    let tags = Images::find()
        .select_only()
        .column(Col::Tag)
        .filter(owner_images(owner_type, owner_id, "Primary")?)
        .into_tuple::<String>()
        .all(tx.conn())
        .await
        .map_err(orm_err)?;
    Ok(tags.into_iter().collect())
}

pub async fn list_owner_images_ordered(
    pool: &PgPool,
    owner_type: &str,
    owner_id: i64,
) -> DbResult<Vec<ImageRow>> {
    list_owner_images_ordered_on(&orm_db(pool), owner_type, owner_id).await
}

pub async fn list_owner_images_ordered_tx(
    tx: &crate::DbTransaction,
    owner_type: &str,
    owner_id: i64,
) -> DbResult<Vec<ImageRow>> {
    list_owner_images_ordered_on(tx.conn(), owner_type, owner_id).await
}

async fn list_owner_images_ordered_on(
    db: &impl ConnectionTrait,
    owner_type: &str,
    owner_id: i64,
) -> DbResult<Vec<ImageRow>> {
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
        .filter(owner_filter(owner_type, owner_id)?)
        .order_by_asc(priority)
        .order_by_asc(Col::ImageIndex)
        .all(db)
        .await
        .map_err(orm_err)?;
    rows.into_iter()
        .map(image_row)
        .collect::<Result<_, _>>()
        .map_err(orm_err)
}

async fn move_image_index_tx(
    tx: &DatabaseTransaction,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
    from: i32,
    to: i32,
) -> DbResult<()> {
    let result = Images::update_many()
        .col_expr(Col::ImageIndex, Expr::val(to))
        .filter(owner_images(owner_type, owner_id, image_type)?)
        .filter(Col::ImageIndex.eq(from))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    if result.rows_affected != 1 {
        return Err(DbError::ValidationError(
            "Image slot changed during swap".into(),
        ));
    }
    Ok(())
}

pub async fn swap_owner_image_index(
    pool: &PgPool,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
    index: i32,
    new_index: i32,
) -> DbResult<bool> {
    if index < 0 || new_index < 0 {
        return Ok(false);
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_image_owner(&tx, owner_type, owner_id).await?;
    let slots = Images::find()
        .select_only()
        .column(Col::ImageIndex)
        .filter(owner_images(owner_type, owner_id, image_type)?)
        .order_by_asc(Col::ImageIndex)
        .into_tuple::<i32>()
        .all(&tx)
        .await
        .map_err(orm_err)?;
    if !slots.contains(&index) || !slots.contains(&new_index) {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(false);
    }
    if index != new_index {
        // Both endpoints must exist. Use the first gap for the swap so a
        // sparse explicit upload at i32::MAX cannot break other reorders.
        let mut spare = 0_i32;
        for slot in slots {
            if slot != spare {
                break;
            }
            spare = spare
                .checked_add(1)
                .ok_or_else(|| DbError::ValidationError("Too many images".into()))?;
        }
        move_image_index_tx(&tx, owner_type, owner_id, image_type, new_index, spare).await?;
        move_image_index_tx(&tx, owner_type, owner_id, image_type, index, new_index).await?;
        move_image_index_tx(&tx, owner_type, owner_id, image_type, spare, index).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(true)
}

pub async fn list_owner_primary_tags(
    pool: &PgPool,
    owner_type: &str,
    owner_ids: &[i64],
    case_insensitive: bool,
) -> DbResult<Vec<(i64, String)>> {
    list_owner_primary_tags_on(&orm_db(pool), owner_type, owner_ids, case_insensitive).await
}

pub async fn list_owner_primary_tags_tx(
    tx: &crate::DbTransaction,
    owner_type: &str,
    owner_ids: &[i64],
    case_insensitive: bool,
) -> DbResult<Vec<(i64, String)>> {
    list_owner_primary_tags_on(tx.conn(), owner_type, owner_ids, case_insensitive).await
}

async fn list_owner_primary_tags_on(
    db: &impl ConnectionTrait,
    owner_type: &str,
    owner_ids: &[i64],
    case_insensitive: bool,
) -> DbResult<Vec<(i64, String)>> {
    if owner_ids.is_empty() {
        return Ok(Vec::new());
    }
    let primary = if case_insensitive {
        Col::ImageType.is_in(["Primary", "primary"])
    } else {
        Col::ImageType.eq("Primary")
    };
    let owner = owner_column(owner_type)?;
    Images::find()
        .select_only()
        .columns([owner, Col::Tag])
        .filter(col_eq_any(owner, owner_ids.to_vec()))
        .filter(primary)
        .filter(Col::ImageIndex.eq(0))
        .into_tuple::<(i64, String)>()
        .all(db)
        .await
        .map_err(orm_err)
}

/// Fetch both fallback candidates without imposing an order on cover sampling.
pub async fn get_entity_artwork_paths(
    pool: &PgPool,
    entity_ids: &[i64],
) -> DbResult<HashMap<(i64, bool), String>> {
    if entity_ids.is_empty() {
        return Ok(Default::default());
    }
    let rows = Images::find()
        .select_only()
        .column(Col::EntityId)
        .expr(Col::ImageType.eq("Backdrop"))
        .column(Col::Path)
        .filter(col_eq_any(Col::EntityId, entity_ids.to_vec()))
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
) -> DbResult<Option<(String, String)>> {
    owner_image_path_and_tag_on(&orm_db(pool), owner_type, owner_id, image_type, image_index).await
}

/// Serialize with uploads and deletions even when the requested slot is empty.
pub async fn lock_owner_image_tx(
    tx: &crate::DbTransaction,
    owner_type: &str,
    owner_id: i64,
    image: &StagedImage,
) -> DbResult<Option<(String, String)>> {
    lock_image_owner(tx.conn(), owner_type, owner_id).await?;
    owner_image_path_and_tag_on(
        tx.conn(),
        owner_type,
        owner_id,
        &image.image_type,
        image.image_index,
    )
    .await
}

/// Publish under the owner lock acquired by [`lock_owner_image_tx`].
pub async fn replace_locked_owner_image_tx(
    tx: &crate::DbTransaction,
    owner_type: &str,
    owner_id: i64,
    image: &StagedImage,
) -> DbResult<()> {
    insert_image_at(
        tx.conn(),
        owner_type,
        owner_id,
        image,
        Some(image.image_index),
    )
    .await?;
    Ok(())
}

async fn owner_image_path_and_tag_on(
    db: &impl ConnectionTrait,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
    image_index: i32,
) -> DbResult<Option<(String, String)>> {
    Images::find()
        .select_only()
        .columns([Col::Path, Col::Tag])
        .filter(owner_images(owner_type, owner_id, image_type)?)
        .filter(Col::ImageIndex.eq(image_index))
        .into_tuple::<(String, String)>()
        .one(db)
        .await
        .map_err(orm_err)
}

async fn next_image_index(
    tx: &DatabaseTransaction,
    filter: Condition,
    column: impl ColumnTrait,
) -> DbResult<i32> {
    let query = Query::select()
        .expr(Func::max(Expr::col(column)))
        .from(column.entity_name())
        .cond_where(filter)
        .to_owned();
    tx.query_one(&query)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(sea_orm::DbErr::RecordNotFound("image index".into())))?
        .try_get_by_index::<Option<i32>>(0)
        .map_err(orm_err)?
        .unwrap_or(-1)
        .checked_add(1)
        .ok_or_else(|| DbError::ValidationError("No available image index".into()))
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
) -> DbResult<i32> {
    let requested_index = image_index.into();
    let image = StagedImage {
        image_type: image_type.to_owned(),
        image_index: requested_index.unwrap_or(0),
        reused_blob: false,
        path: path.to_owned(),
        tag: tag.to_owned(),
        width,
        height,
        size: size.into(),
        format: format.to_owned(),
    };
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_image_owner(&tx, owner_type, owner_id).await?;
    let index = insert_image_at(&tx, owner_type, owner_id, &image, requested_index).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(index)
}

fn editable_image_fields(locked: bool, fields: JsonValue) -> DbResult<Option<Vec<String>>> {
    let fields = super::items::decode_locked_fields(&fields)?;
    Ok((!locked && !emby_core::metadata_fields::field_locked(&fields, "Images")).then_some(fields))
}

// A local edit during network I/O always wins, including when the source
// requests a lock of its own.
async fn imported_image_fields(
    tx: &DatabaseTransaction,
    entity_id: i64,
) -> DbResult<Option<Vec<String>>> {
    let (locked, fields) = MediaEntities::find_by_id(entity_id)
        .select_only()
        .columns([EntCol::IsLocked, EntCol::LockedFields])
        .lock(LockType::NoKeyUpdate)
        .into_tuple::<(bool, JsonValue)>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| DbError::NotFound(format!("Entity {entity_id} not found")))?;
    editable_image_fields(locked, fields)
}

/// Adopt the source lock only after every advertised image has been saved.
pub async fn lock_imported_images(pool: &PgPool, entity_id: i64) -> DbResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    if let Some(mut fields) = imported_image_fields(&tx, entity_id).await? {
        fields.push("Images".into());
        let mut update = Query::update();
        update
            .table(MediaEntities)
            .value(EntCol::LockedFields, serde_json::json!(fields))
            .value(EntCol::DateModified, Expr::current_timestamp())
            .and_where(EntCol::Id.eq(entity_id));
        tx.execute(&update).await.map_err(orm_err)?;
    }
    tx.commit().await.map_err(orm_err)
}

pub async fn publish_imported_entity_image(
    pool: &PgPool,
    entity_id: i64,
    index: Option<i32>,
    image: &StagedImage,
) -> DbResult<bool> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let allowed = imported_image_fields(&tx, entity_id).await?.is_some();
    if allowed {
        insert_image_at(&tx, "Entity", entity_id, image, index).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(allowed)
}

/// The entity is already locked. Pin the observed version once, in catalog
/// lock order, before validating its path and the authoritative identity.
async fn matches_scraped_image_owner(
    tx: &DatabaseTransaction,
    entity_id: i64,
    expected_version: Option<(i64, Option<&str>)>,
    expected_identity: Option<&super::scrape_tracking::ObservedScrapeIdentity>,
) -> DbResult<bool> {
    let Some(version_id) = expected_version
        .map(|(id, _)| id)
        .or_else(|| expected_identity.map(|identity| identity.version_id))
    else {
        return Ok(true);
    };
    if expected_identity.is_some_and(|identity| {
        identity.entity_id != entity_id || identity.version_id != version_id
    }) {
        return Ok(false);
    }
    let Some((owner, path)) = MediaVersions::find_by_id(version_id)
        .select_only()
        .columns([VerCol::EntityId, VerCol::Path])
        .lock_shared()
        .into_tuple::<(i64, Option<String>)>()
        .one(tx)
        .await
        .map_err(orm_err)?
    else {
        return Ok(false);
    };
    if owner != entity_id
        || expected_version.is_some_and(|(_, expected_path)| expected_path != path.as_deref())
    {
        return Ok(false);
    }
    let Some(expected) = expected_identity else {
        return Ok(true);
    };
    Ok(
        super::scrape_tracking::load_observed_scrape_identity_tx(tx, version_id, entity_id)
            .await?
            .is_some_and(|live| expected.matches_live(&live)),
    )
}

/// Only automatic imports obey LockData. Read this under the same owner lock
/// that protects the slot write, after any network download has completed.
async fn accepts_scraped_images(
    tx: &DatabaseTransaction,
    owner_type: &str,
    owner_id: i64,
    expected_provider_ids: Option<&JsonValue>,
    expected_identity: Option<&super::scrape_tracking::ObservedScrapeIdentity>,
    expected_version: Option<(i64, Option<&str>)>,
    fill: Option<&StagedImage>,
) -> DbResult<bool> {
    // The decision to fill a gap precedes the download. An intervening manual
    // upload wins, including an appended backdrop at the expected next slot.
    let vacant = if let Some(image) = fill {
        let mut occupied = Query::select();
        occupied
            .column(Col::Id)
            .from(Images)
            .cond_where(owner_images(owner_type, owner_id, &image.image_type)?)
            .and_where(
                Col::ImageIndex
                    .eq(image.image_index)
                    .or(Col::Tag.eq(image.tag.as_str())),
            );
        Condition::all().add(Expr::exists(occupied.take()).not())
    } else {
        Condition::all()
    };
    match owner_type {
        "Entity" => {
            if !matches_scraped_image_owner(tx, owner_id, expected_version, expected_identity)
                .await?
            {
                return Ok(false);
            }
            let mut query = MediaEntities::find_by_id(owner_id).filter(vacant);
            if let Some(ids) = expected_provider_ids {
                query = query.filter(super::items::provider_snapshot_matches(ids));
            }
            let Some((locked, fields)) = query
                .select_only()
                .columns([EntCol::IsLocked, EntCol::LockedFields])
                .into_tuple::<(bool, JsonValue)>()
                .one(tx)
                .await
                .map_err(orm_err)?
            else {
                // The owner was locked above. A changed binding invalidates
                // this download before it can replace a slot or a local copy.
                return Ok(false);
            };
            Ok(editable_image_fields(locked, fields)?.is_some())
        }
        "Collection" => {
            let tmdb_id = expected_provider_ids
                .and_then(|ids| ids.get("Tmdb"))
                .and_then(JsonValue::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    DbError::ValidationError("Missing collection TMDB identity".into())
                })?;
            Ok(collections::Entity::find_by_id(owner_id)
                .select_only()
                .column(collections::Column::Id)
                .filter(vacant)
                .filter(collections::Column::IsLocked.eq(false))
                .filter(Expr::cust_with_values(
                    "trim(provider_ids->>'Tmdb') = $1",
                    [tmdb_id],
                ))
                .into_tuple::<i64>()
                .one(tx)
                .await
                .map_err(orm_err)?
                .is_some())
        }
        _ => Err(DbError::ValidationError(format!(
            "Invalid scraped image owner: {owner_type}"
        ))),
    }
}

/// Slots captured before network I/O. A verified local blob needs the same
/// owner and slot checks as a download, but can never cause a write.
pub enum StagedImportedImage<'a> {
    Downloaded {
        previous: Option<&'a (String, String)>,
        image: &'a StagedImage,
    },
    Verified {
        image_type: &'a str,
        image_index: i32,
        previous: &'a (String, String),
    },
}

impl StagedImportedImage<'_> {
    fn key(&self) -> (&str, i32) {
        match self {
            Self::Downloaded { image, .. } => (&image.image_type, image.image_index),
            Self::Verified {
                image_type,
                image_index,
                ..
            } => (image_type, *image_index),
        }
    }
}

fn imported_changes<'a>(
    batch: &[StagedImportedImage<'a>],
    live: &ImageSlots,
) -> DbResult<Vec<&'a StagedImage>> {
    let mut slots = BTreeMap::new();
    for entry in batch {
        let key = entry.key();
        if key.1 < 0 {
            return Err(DbError::ValidationError("Invalid image index".into()));
        }
        if slots.insert(key, entry).is_some() {
            return Err(DbError::ValidationError(
                "Duplicate imported image slot".into(),
            ));
        }
    }
    let mut changes = Vec::new();
    for ((kind, index), entry) in slots {
        let current = live.0.get(kind).and_then(|images| images.get(&index));
        match entry {
            StagedImportedImage::Verified { previous, .. } if current == Some(*previous) => {}
            StagedImportedImage::Downloaded { previous, image } => {
                if (image.reused_blob || current != *previous)
                    && current.is_some_and(|(path, tag)| path == &image.path && tag == &image.tag)
                {
                    continue;
                }
                if current != *previous {
                    return Err(DbError::Conflict("Image changed during import".into()));
                }
                changes.push(*image);
            }
            _ => return Err(DbError::Conflict("Image changed during import".into())),
        }
    }
    Ok(changes)
}

/// Publish one migration owner's complete batch under the normal upload lock.
/// Validate every slot before writing the first chunk. Reuse the single-slot
/// model and partial-index conflict clause, including fresh IDs on repairs.
pub async fn publish_imported_images_tx(
    tx: &crate::DbTransaction,
    expected: &super::scrape_tracking::ObservedScrapeIdentity,
    batch: &[StagedImportedImage<'_>],
) -> DbResult<()> {
    if batch.is_empty() {
        return Ok(());
    }
    let id = expected.entity_id;
    let conn = tx.conn();
    lock_image_owner(conn, "Entity", id).await?;
    if !accepts_scraped_images(conn, "Entity", id, None, Some(expected), None, None).await? {
        return Err(DbError::Conflict(
            "Image owner changed during import".into(),
        ));
    }
    let types: HashSet<_> = batch.iter().map(|entry| entry.key().0.to_owned()).collect();
    let rows = Images::find()
        .select_only()
        .columns([Col::ImageType, Col::ImageIndex, Col::Path, Col::Tag])
        .filter(Col::EntityId.eq(id))
        .filter(col_in_scope(Col::ImageType, types))
        .into_tuple::<(String, i32, String, String)>()
        .all(conn)
        .await
        .map_err(orm_err)?;
    let changes = imported_changes(batch, &ImageSlots::from_slots(rows))?;
    for chunk in changes.chunks(250) {
        let models = chunk
            .iter()
            .map(|image| image.active_model(Col::EntityId, id));
        Images::insert_many(models)
            .on_conflict(image_conflict(Col::EntityId))
            .exec_without_returning(conn)
            .await
            .map_err(orm_err)?;
    }
    Ok(())
}

/// Compare only the exact slot under the same lock as admin uploads. Distinct
/// indices can intentionally share one blob (especially chapter thumbnails).
pub async fn publish_imported_image_tx(
    tx: &crate::DbTransaction,
    expected: &super::scrape_tracking::ObservedScrapeIdentity,
    previous: Option<&(String, String)>,
    image: &StagedImage,
) -> DbResult<()> {
    let id = expected.entity_id;
    let current = lock_owner_image_tx(tx, "Entity", id, image).await?;
    if !accepts_scraped_images(tx.conn(), "Entity", id, None, Some(expected), None, None).await? {
        return Err(DbError::Conflict(
            "Image owner changed during import".into(),
        ));
    }
    if (image.reused_blob || current.as_ref() != previous)
        && current
            .as_ref()
            .is_some_and(|(path, tag)| path == &image.path && tag == &image.tag)
    {
        return Ok(());
    }
    if current.as_ref() != previous {
        return Err(DbError::Conflict("Image changed during import".into()));
    }
    replace_locked_owner_image_tx(tx, "Entity", id, image).await
}

#[allow(clippy::too_many_arguments)]
pub async fn publish_scraped_image(
    pool: &PgPool,
    owner_type: &str,
    owner_id: i64,
    index: Option<i32>,
    image: &StagedImage,
    expected_provider_ids: &JsonValue,
    expected_identity: Option<&super::scrape_tracking::ObservedScrapeIdentity>,
    replace: bool,
) -> DbResult<bool> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_image_owner(&tx, owner_type, owner_id).await?;
    let allowed = accepts_scraped_images(
        &tx,
        owner_type,
        owner_id,
        Some(expected_provider_ids),
        expected_identity,
        None,
        (!replace).then_some(image),
    )
    .await?;
    if allowed {
        insert_image_at(&tx, owner_type, owner_id, image, index).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(allowed)
}

// The entity and version are already locked. A synthetic primary path alone
// cannot authorize artwork collected from another library root.
async fn permits_local_queue_paths(
    tx: &DatabaseTransaction,
    expected_queue: Option<&QueueSettlement>,
    version_id: Option<i64>,
    images: &[StagedImage],
    replacements: &[std::path::PathBuf],
) -> DbResult<bool> {
    let expected = match expected_queue {
        Some(QueueSettlement::Queued(Some(expected))) => expected,
        Some(QueueSettlement::Queued(None)) => return Ok(false),
        None | Some(QueueSettlement::Manual(_) | QueueSettlement::CatchUp) => return Ok(true),
    };
    if version_id != Some(expected.version_id) {
        return Ok(false);
    }
    let Some(model) = MetadataScrapeQueue::find_by_id(expected.version_id)
        .lock_shared()
        .one(tx)
        .await
        .map_err(orm_err)?
    else {
        return Ok(false);
    };
    let live = queue_model_to_snapshot(&model)?;
    if live != *expected {
        return Ok(false);
    }
    Ok(images.iter().all(|image| {
        live.image_paths.contains(&image.path)
            || live.replace_local_image_paths.contains(&image.path)
    }) && replacements.iter().all(|path| {
        live.replace_local_image_paths
            .iter()
            .any(|allowed| path.to_str() == Some(allowed.as_str()))
    }))
}

/// Publish only changed local files. Read slots under the same owner lock as
/// manual reorder and deletion; all file I/O has already completed.
pub async fn publish_local_images(
    pool: &PgPool,
    entity_id: i64,
    expected_version: Option<(i64, Option<&str>)>,
    expected_identity: Option<&super::scrape_tracking::ObservedScrapeIdentity>,
    expected_queue: Option<&QueueSettlement>,
    images: &[StagedImage],
    replacements: &[std::path::PathBuf],
) -> DbResult<Option<(HashMap<String, String>, Vec<String>)>> {
    if images.is_empty() {
        return Ok(None);
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    if !lock_id_exists(&tx, MediaEntities, EntCol::Id, entity_id, LockType::Update).await? {
        tx.commit().await.map_err(orm_err)?;
        if expected_version.is_some() || expected_identity.is_some() || expected_queue.is_some() {
            return Ok(None);
        }
        return Err(DbError::NotFound(format!("Entity {entity_id} not found")));
    }
    if !accepts_scraped_images(
        &tx,
        "Entity",
        entity_id,
        None,
        expected_identity,
        expected_version,
        None,
    )
    .await?
        || !permits_local_queue_paths(
            &tx,
            expected_queue,
            expected_version.map(|(id, _)| id),
            images,
            replacements,
        )
        .await?
    {
        tx.commit().await.map_err(orm_err)?;
        return Ok(None);
    }
    let rows = Images::find()
        .select_only()
        .columns([Col::ImageType, Col::ImageIndex, Col::Path, Col::Tag])
        .filter(Col::EntityId.eq(entity_id))
        .order_by_asc(Col::ImageIndex)
        .into_tuple::<(String, i32, String, String)>()
        .all(&tx)
        .await
        .map_err(orm_err)?;
    let mut tags = HashMap::new();
    let mut backdrops = Vec::new();
    for (kind, index, path, tag) in rows {
        if kind == "Backdrop" {
            backdrops.push((index, path, tag));
        } else if index == 0 {
            tags.insert(kind, tag);
        }
    }
    let mut changes = BTreeMap::new();
    for image in images {
        let index = if image.image_type == "Backdrop" {
            let Some(index) = local_backdrop_slot(&mut backdrops, image)? else {
                continue;
            };
            index
        } else {
            if let Some(tag) = tags.get(&image.image_type)
                && (*tag == image.tag
                    || !replacements
                        .iter()
                        .any(|path| path == std::path::Path::new(&image.path)))
            {
                continue;
            }
            tags.insert(image.image_type.clone(), image.tag.clone());
            0
        };
        // Multiple local filenames can target the same slot. Preserve the
        // last accepted value without updating that row twice in one INSERT.
        changes.insert((image.image_type.as_str(), index), image);
    }
    if !changes.is_empty() {
        let models = changes.iter().map(|(&(_, index), image)| {
            let mut model = image.active_model(Col::EntityId, entity_id);
            model.image_index = Set(index);
            model
        });
        Images::insert_many(models)
            .on_conflict(image_conflict(Col::EntityId))
            .exec_without_returning(&tx)
            .await
            .map_err(orm_err)?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok((!changes.is_empty())
        .then(|| (tags, backdrops.into_iter().map(|(_, _, tag)| tag).collect())))
}

fn local_backdrop_slot(
    slots: &mut Vec<(i32, String, String)>,
    image: &StagedImage,
) -> DbResult<Option<i32>> {
    if let Some((index, _, tag)) = slots.iter_mut().find(|(_, path, _)| *path == image.path) {
        if *tag == image.tag {
            return Ok(None);
        }
        tag.clone_from(&image.tag);
        return Ok(Some(*index));
    }
    // A local copy of downloaded artwork shares its SHA-256 digest, shortened
    // to 16 hex digits by the scanner. Do not append a duplicate of that blob.
    if slots.iter().any(|(_, _, tag)| tag.starts_with(&image.tag)) {
        return Ok(None);
    }
    let index = slots
        .last()
        .map_or(-1, |slot| slot.0)
        .checked_add(1)
        .ok_or_else(|| DbError::ValidationError("No available image index".into()))?;
    slots.push((index, image.path.clone(), image.tag.clone()));
    Ok(Some(index))
}

async fn insert_image_at(
    tx: &DatabaseTransaction,
    owner_type: &str,
    owner_id: i64,
    image: &StagedImage,
    requested_index: Option<i32>,
) -> DbResult<i32> {
    if matches!(requested_index, Some(index) if index < 0) {
        return Err(DbError::ValidationError("Invalid image index".into()));
    }
    let index = match requested_index {
        Some(index) => index,
        None => {
            next_image_index(
                tx,
                owner_images(owner_type, owner_id, &image.image_type)?,
                Col::ImageIndex,
            )
            .await?
        }
    };
    let owner = owner_column(owner_type)?;
    let mut model = image.active_model(owner, owner_id);
    model.image_index = Set(index);
    Images::insert(model)
        .on_conflict(image_conflict(owner))
        .exec_without_returning(tx)
        .await
        .map_err(orm_err)?;
    Ok(index)
}

fn image_conflict(owner: Col) -> OnConflict {
    OnConflict::columns([owner, Col::ImageType, Col::ImageIndex])
        .target_and_where(Expr::col(owner).is_not_null())
        .update_columns([
            // A replacement is a new image even when repairing the same
            // path. Missing-file cleanup acts only on the observed ID.
            Col::Id,
            Col::Path,
            Col::Tag,
            Col::Width,
            Col::Height,
            Col::Size,
            Col::Format,
        ])
        .to_owned()
}

pub struct StagedImage {
    /// A repaired blob needs a fresh row ID even when its hash and path match.
    /// This prevents an earlier missing-file observation from deleting the repair.
    pub reused_blob: bool,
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
    fn active_model(&self, owner: Col, owner_id: i64) -> ImageActiveModel {
        let mut image = ImageActiveModel {
            image_type: Set(self.image_type.clone()),
            image_index: Set(self.image_index),
            path: Set(self.path.clone()),
            tag: Set(self.tag.clone()),
            width: Set(self.width),
            height: Set(self.height),
            size: Set(self.size),
            format: Set(Some(self.format.clone())),
            ..Default::default()
        };
        image.set(owner, owner_id.into());
        image
    }
}

/// Compare all slots of a kind as a unit, including additions, removals and
/// backdrop reordering. Dimension backfills do not change artwork ownership.
#[derive(Default)]
pub struct ImageSlots(BTreeMap<String, BTreeMap<i32, (String, String)>>);

impl ImageSlots {
    fn from_slots(rows: impl IntoIterator<Item = (String, i32, String, String)>) -> Self {
        let mut snapshot = Self::default();
        for (kind, index, path, tag) in rows {
            snapshot
                .0
                .entry(kind)
                .or_default()
                .insert(index, (path, tag));
        }
        snapshot
    }

    fn unchanged(&self, current: &Self, kind: &str) -> bool {
        self.0.get(kind) == current.0.get(kind)
    }
}

pub async fn artwork_library_id(pool: &PgPool, entity_id: i64) -> DbResult<Option<i64>> {
    MediaEntities::find_by_id(entity_id)
        .select_only()
        .column(EntCol::LibraryId)
        .into_tuple::<i64>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn entity_image_slots(pool: &PgPool, entity_id: i64) -> DbResult<ImageSlots> {
    let rows = Images::find()
        .select_only()
        .columns([Col::ImageType, Col::ImageIndex, Col::Path, Col::Tag])
        .filter(Col::EntityId.eq(entity_id))
        .into_tuple::<(String, i32, String, String)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(ImageSlots::from_slots(rows))
}

pub struct ImageReplacement {
    pub changed: bool,
    pub removed_paths: Vec<String>,
    pub accepted_types: HashSet<String>,
}

/// Replace only types with successful downloads and publish their tags atomically.
/// Return None for a stale/locked owner, otherwise (catalog changed, old paths).
pub async fn replace_entity_images(
    pool: &PgPool,
    observed: &crate::models::MediaItemRow,
    expected_identity: Option<&super::scrape_tracking::ObservedScrapeIdentity>,
    images: &[StagedImage],
) -> DbResult<Option<(bool, Vec<String>)>> {
    Ok(
        replace_images_inner(pool, observed, expected_identity, images, None)
            .await?
            .map(|result| (result.changed, result.removed_paths)),
    )
}

pub async fn replace_unchanged_entity_images(
    pool: &PgPool,
    observed: &crate::models::MediaItemRow,
    expected_identity: &super::scrape_tracking::ObservedScrapeIdentity,
    images: &[StagedImage],
    before: &ImageSlots,
) -> DbResult<Option<ImageReplacement>> {
    replace_images_inner(
        pool,
        observed,
        Some(expected_identity),
        images,
        Some(before),
    )
    .await
}

async fn replace_images_inner(
    pool: &PgPool,
    observed: &crate::models::MediaItemRow,
    expected_identity: Option<&super::scrape_tracking::ObservedScrapeIdentity>,
    images: &[StagedImage],
    before: Option<&ImageSlots>,
) -> DbResult<Option<ImageReplacement>> {
    let entity_id = observed.entity_id;
    // Sequential upserts kept the last download for each slot.
    let mut slots = BTreeMap::new();
    for image in images {
        slots.insert((image.image_type.clone(), image.image_index), image);
    }
    let mut types: Vec<_> = slots.keys().map(|(kind, _)| kind.clone()).collect();
    types.dedup();

    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    if !lock_image_owner_exists(&tx, "Entity", entity_id).await? {
        return Err(orm_err(sea_orm::DbErr::RecordNotFound(
            "image owner".into(),
        )));
    }
    if !accepts_scraped_images(
        &tx,
        "Entity",
        entity_id,
        Some(&observed.provider_ids),
        expected_identity,
        None,
        None,
    )
    .await?
    {
        tx.commit().await.map_err(orm_err)?;
        return Ok(None);
    }
    let existing = Images::find()
        .filter(Col::EntityId.eq(entity_id))
        .filter(col_in_scope(Col::ImageType, types.iter().cloned()))
        .all(&tx)
        .await
        .map_err(orm_err)?;
    if let Some(before) = before {
        let current = ImageSlots::from_slots(existing.iter().map(|row| {
            (
                row.image_type.clone(),
                row.image_index,
                row.path.clone(),
                row.tag.clone(),
            )
        }));
        types.retain(|kind| before.unchanged(&current, kind));
    }
    let accepted_types: HashSet<_> = types.into_iter().collect();
    slots.retain(|(kind, _), _| accepted_types.contains(kind));
    let mut remove = Vec::new();
    for row in existing {
        let ImageModel {
            id,
            image_type: kind,
            image_index: index,
            path,
            tag,
            width,
            height,
            size,
            format,
            ..
        } = row;
        if !accepted_types.contains(&kind) {
            continue;
        }
        let key = (kind, index);
        if slots.get(&key).is_some_and(|image| {
            image.reused_blob
                && image.path == path
                && image.tag == tag
                && image.width == width
                && image.height == height
                && image.size == size
                && Some(image.format.as_str()) == format.as_deref()
        }) {
            slots.remove(&key);
        } else {
            remove.push(id);
        }
    }
    let paths = if remove.is_empty() {
        Vec::new()
    } else {
        delete_returning(
            &tx,
            Condition::all().add(col_in_scope(Col::Id, remove)),
            Col::Path,
        )
        .await?
    };
    let changed = !paths.is_empty() || !slots.is_empty();
    if !slots.is_empty() {
        let models = slots
            .into_values()
            .map(|image| image.active_model(Col::EntityId, entity_id));
        Images::insert_many(models)
            .exec_without_returning(&tx)
            .await
            .map_err(orm_err)?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(Some(ImageReplacement {
        changed,
        removed_paths: paths,
        accepted_types,
    }))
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

async fn lock_user_owner(tx: &DatabaseTransaction, user_id: Uuid) -> DbResult<()> {
    if !lock_owner_row(tx, users::Column::Id, user_id).await? {
        return Err(DbError::NotFound(format!("User {user_id} not found")));
    }
    Ok(())
}

async fn compact_user_image_indices(
    tx: &DatabaseTransaction,
    user_id: Uuid,
    image_type: &str,
) -> DbResult<()> {
    compact_indices(
        tx,
        user_images_filter(user_id, image_type),
        UserCol::UserId,
        UserCol::Id,
        UserCol::ImageType,
        UserCol::ImageIndex,
    )
    .await
}

/// Keep the user's name for the missing-image response even if the slot is empty.
pub async fn get_user_image_with_name(
    pool: &PgPool,
    user_id: Uuid,
    image_type: &str,
    image_index: i32,
) -> DbResult<Option<(String, Option<UserImageRow>)>> {
    let query = Query::select()
        .column((users::Entity, users::Column::Name))
        .columns([UserCol::Path, UserCol::Tag, UserCol::Format].map(|col| (UserImages, col)))
        .from(users::Entity)
        .join(
            JoinType::LeftJoin,
            UserImages,
            Condition::all()
                .add(
                    Expr::col((UserImages, UserCol::UserId))
                        .equals((users::Entity, users::Column::Id)),
                )
                .add(UserCol::ImageType.eq(image_type))
                .add(UserCol::ImageIndex.eq(image_index)),
        )
        .and_where(users::Column::Id.eq(user_id))
        .to_owned();
    let Some(row) = orm_db(pool).query_one(&query).await.map_err(orm_err)? else {
        return Ok(None);
    };
    let name = row.try_get("", "name").map_err(orm_err)?;
    // The path is NOT NULL on a matched slot.
    let image = match row.try_get("", "path").map_err(orm_err)? {
        Some(path) => Some(UserImageRow {
            path,
            tag: row.try_get("", "tag").map_err(orm_err)?,
            format: row.try_get("", "format").map_err(orm_err)?,
        }),
        None => None,
    };
    Ok(Some((name, image)))
}

pub async fn get_user_image_path_and_tag(
    pool: &PgPool,
    user_id: Uuid,
    image_type: &str,
    image_index: i32,
) -> DbResult<Option<(String, String)>> {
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

pub(super) fn primary_user_image() -> Condition {
    Condition::all()
        .add(UserCol::ImageType.is_in(["Primary", "primary"]))
        .add(UserCol::ImageIndex.eq(0))
}

pub async fn list_user_primary_images(
    pool: &PgPool,
    user_ids: &[Uuid],
) -> DbResult<Vec<UserPrimaryImageRow>> {
    if user_ids.is_empty() {
        return Ok(Vec::new());
    }
    UserImages::find()
        .filter(col_eq_any(UserCol::UserId, user_ids.to_vec()))
        .filter(primary_user_image())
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
) -> DbResult<i32> {
    let requested_index = image_index.into();
    if matches!(requested_index, Some(index) if index < 0) {
        return Err(DbError::ValidationError("Invalid image index".into()));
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
    let fields = [
        UserCol::Path,
        UserCol::Tag,
        UserCol::Width,
        UserCol::Height,
        UserCol::Size,
        UserCol::Format,
    ];
    let mut changed = sea_orm::Condition::any();
    for col in fields {
        changed = changed.add(Expr::cust_with_exprs(
            "$1 IS DISTINCT FROM $2",
            [Expr::col((UserImages, col)), Expr::col(("excluded", col))],
        ));
    }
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
            .update_columns(fields)
            .action_cond_where(changed)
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
) -> DbResult<Vec<String>> {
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
pub async fn list_all_referenced_paths(pool: &PgPool) -> DbResult<Vec<String>> {
    referenced_paths_on(&orm_db(pool)).await
}

async fn referenced_paths_on(db: &impl ConnectionTrait) -> DbResult<Vec<String>> {
    string_column(
        db.query_all(&referenced_paths_query())
            .await
            .map_err(orm_err)?,
    )
}

/// Probe one managed original without loading the catalog at startup.
pub async fn first_artwork_below(
    pool: &PgPool,
    directories: &[String],
) -> DbResult<Option<String>> {
    if directories.is_empty() {
        return Ok(None);
    }
    let mut paths = Condition::any();
    for dir in directories {
        paths = paths.add(Expr::col(Col::Path).like(crate::repo::directory_like_pattern(dir)));
    }
    let query = Query::select()
        .column(Col::Path)
        .from_subquery(referenced_paths_query(), "artwork")
        .cond_where(paths)
        .limit(1)
        .take();
    crate::orm::fetch_optional_value(&orm_db(pool), &query).await
}

fn referenced_paths_query() -> sea_orm::sea_query::SelectStatement {
    Query::select()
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
        .to_owned()
}

query_result! {
    /// External subtitle stream captured from `media_versions.media_streams`
    /// during backup/restore inventory.
    ///
    /// Includes BOTH explicitly tagged `LinlangManaged: true` streams (even when
    /// `Path` is missing, `null`, or non-string so backup/restore fails closed
    /// instead of silently skipping corrupt metadata) AND legacy untagged external
    /// subtitle streams so uploads under `<data_dir>/subtitles/<id>/...` are
    /// inventoried consistently.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct BackupSubtitleStream {
        pub version_id: i64,
        pub managed: bool,
        pub path: Option<String>,
    }
    #[derive(FromQueryResult)]
    struct BackupSubtitleStreamQueryRow;
}

/// References required alongside a logical dump. Chapter images and managed
/// subtitle files belong to physical versions and are recorded inside JSONB
/// columns rather than the `images` table.
#[derive(Default)]
pub struct BackupImagePaths {
    pub originals: Vec<String>,
    /// (physical item ID, exact path) from the same snapshot as the dump.
    pub chapters: Vec<(i64, String)>,
    /// Explicitly managed (`LinlangManaged: true`) and external subtitle
    /// streams observed in the same snapshot as the dump.
    pub managed_subtitles: Vec<BackupSubtitleStream>,
}

impl BackupImagePaths {
    /// Returns `true` when the dump references at least one explicitly managed
    /// subtitle stream or a legacy untagged external subtitle located beneath
    /// `subtitles_dir`. Ordinary external sidecar subtitles beside media files
    /// return `false` so they do not force `manifest.managed_subtitle_root`.
    pub fn has_managed_subtitles(&self, subtitles_dir: &std::path::Path) -> bool {
        self.managed_subtitles.iter().any(|entry| {
            entry.managed
                || entry.path.as_deref().is_some_and(|path| {
                    crate::repo::items::is_managed_subtitle_path(
                        std::path::Path::new(path),
                        Some(subtitles_dir),
                    )
                })
        })
    }
}

async fn backup_image_paths_on(db: &impl ConnectionTrait) -> DbResult<BackupImagePaths> {
    let originals = referenced_paths_on(db).await?;
    let chapters = crate::orm::fetch_values(
        db,
        Query::select()
            .column(VerCol::Id)
            .expr(Expr::cust(
                "jsonb_path_query(chapters, '$[*].ImagePath ? (@ != null)') #>> '{}'",
            ))
            .from(MediaVersions)
            .and_where(Expr::cust("chapters <> '[]'::jsonb")),
    )
    .await?;
    // arch-guard: allow-raw-sql(Extract LinlangManaged and legacy untagged external subtitle streams from JSONB array)
    let subtitle_stmt = Statement::from_string(
        DbBackend::Postgres,
        r#"SELECT v.id AS version_id,
                  COALESCE(stream->'LinlangManaged' = 'true'::jsonb, FALSE) AS managed,
                  CASE
                      WHEN jsonb_typeof(stream->'Path') = 'string' THEN stream->>'Path'
                      ELSE NULL
                  END AS path
             FROM media_versions v
             CROSS JOIN LATERAL jsonb_array_elements(
                 CASE
                     WHEN jsonb_typeof(v.media_streams) = 'array' THEN v.media_streams
                     ELSE '[]'::jsonb
                 END
             ) AS stream
            WHERE jsonb_typeof(v.media_streams) = 'array'
              AND v.media_streams <> '[]'::jsonb
              AND (
                  COALESCE(stream->'LinlangManaged' = 'true'::jsonb, FALSE)
                  OR (
                      LOWER(COALESCE(stream->>'Type', '')) = 'subtitle'
                      AND (
                          COALESCE(stream->'IsExternal' = 'true'::jsonb, FALSE)
                          OR (NOT (stream ? 'IsExternal') AND jsonb_typeof(stream->'Path') = 'string')
                      )
                  )
              )"#,
    );
    let managed_subtitles = db
        .query_all_raw(subtitle_stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| BackupSubtitleStreamQueryRow::from_query_result(&row, "").map(Into::into))
        .collect::<Result<Vec<_>, _>>()
        .map_err(orm_err)?;
    Ok(BackupImagePaths {
        originals,
        chapters,
        managed_subtitles,
    })
}

/// Called in the restore maintenance window, before replacing live files.
pub async fn restored_image_paths(pool: &PgPool) -> DbResult<BackupImagePaths> {
    backup_image_paths_on(&orm_db(pool)).await
}

/// Keep the exported PostgreSQL snapshot importable until pg_dump exits.
pub struct BackupSnapshot {
    tx: crate::DbTransaction,
    name: String,
}

impl BackupSnapshot {
    pub async fn export(pool: &PgPool) -> DbResult<Self> {
        let tx = crate::begin_tx(pool).await?;
        // arch-guard: allow-raw-sql(PostgreSQL snapshot must remain stable across pg_dump and reference queries)
        tx.conn()
            .execute_unprepared("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .await
            .map_err(orm_err)?;
        let name = crate::orm::fetch_optional_value(
            tx.conn(),
            Query::select().expr(Expr::cust("pg_export_snapshot()")),
        )
        .await?
        .ok_or_else(|| DbError::InternalError("Missing backup snapshot identifier".into()))?;
        Ok(Self { tx, name })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub async fn finish(self) -> DbResult<BackupImagePaths> {
        let paths = backup_image_paths_on(self.tx.conn()).await?;
        self.tx.commit().await?;
        Ok(paths)
    }
}

/// List every live `media_versions.id` for daily orphaned cache-directory
/// reconciliation (`cache/{subtitles,attachments,chapters,bif}/<version_id>`).
pub async fn list_all_version_ids(pool: &PgPool) -> DbResult<HashSet<i64>> {
    let ids = MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .into_tuple::<i64>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(ids.into_iter().collect())
}

#[cfg(test)]
mod replacement_tests {
    use super::{
        DbError, DbResult, ImageSlots, StagedImage, StagedImportedImage, imported_changes,
    };

    fn staged(kind: &str, index: i32, reused_blob: bool) -> StagedImage {
        StagedImage {
            image_type: kind.into(),
            image_index: index,
            reused_blob,
            path: "new.jpg".into(),
            tag: "new".into(),
            width: None,
            height: None,
            size: None,
            format: "jpg".into(),
        }
    }

    #[test]
    fn import_skips_converged_slots_but_replaces_repairs_in_slot_order() -> DbResult<()> {
        let current = ("new.jpg".to_owned(), "new".to_owned());
        let live = ImageSlots::from_slots(
            ["Primary", "Logo", "Thumb"]
                .map(|kind| (kind.into(), 0, current.0.clone(), current.1.clone())),
        );
        let images = [
            staged("Primary", 0, false),
            staged("Logo", 0, true),
            staged("Chapter", 7, true),
            staged("Chapter", 1, false),
            staged("Thumb", 0, false),
        ];
        let batch = images
            .each_ref()
            .map(|image| StagedImportedImage::Downloaded {
                previous: matches!(image.image_type.as_str(), "Logo" | "Primary")
                    .then_some(&current),
                image,
            });
        let changed = imported_changes(&batch, &live)?;
        let keys: Vec<_> = changed
            .iter()
            .map(|image| (image.image_type.as_str(), image.image_index))
            .collect();
        assert_eq!(keys, [("Chapter", 1), ("Chapter", 7), ("Primary", 0)]);
        Ok(())
    }

    #[test]
    fn manual_edits_and_duplicate_slots_reject_the_entire_import() {
        let live = ImageSlots::from_slots([("Primary".into(), 0, "manual".into(), "local".into())]);
        let image = staged("Primary", 0, true);
        let slot = || StagedImportedImage::Downloaded {
            previous: None,
            image: &image,
        };
        assert!(matches!(
            imported_changes(&[slot()], &live),
            Err(DbError::Conflict(_))
        ));
        assert!(matches!(
            imported_changes(&[slot(), slot()], &live),
            Err(DbError::ValidationError(_))
        ));
        let previous = ("old".into(), "previous".into());
        let verified = StagedImportedImage::Verified {
            image_type: "Primary",
            image_index: 0,
            previous: &previous,
        };
        assert!(matches!(
            imported_changes(&[verified], &live),
            Err(DbError::Conflict(_))
        ));
    }

    #[test]
    fn intervening_upload_or_reorder_only_blocks_its_own_kind() {
        let snapshot = |poster: &str, first: &str, second: &str| {
            ImageSlots::from_slots([
                ("Primary".into(), 0, "poster.jpg".into(), poster.into()),
                ("Backdrop".into(), 0, first.into(), "a".into()),
                ("Backdrop".into(), 1, second.into(), "b".into()),
            ])
        };
        let before = snapshot("old", "one", "two");
        let uploaded = snapshot("manual", "one", "two");
        assert!(!before.unchanged(&uploaded, "Primary"));
        assert!(before.unchanged(&uploaded, "Backdrop"));
        let reordered = snapshot("old", "two", "one");
        assert!(before.unchanged(&reordered, "Primary"));
        assert!(!before.unchanged(&reordered, "Backdrop"));
        assert!(!ImageSlots::default().unchanged(&uploaded, "Primary"));
        assert!(before.unchanged(&uploaded, "Logo"));
    }
}
