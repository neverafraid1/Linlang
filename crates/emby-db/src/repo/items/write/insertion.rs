use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, DatabaseConnection, DatabaseTransaction, DbErr, EntityTrait, ExprTrait,
    FromQueryResult, QueryFilter, QueryOrder, QuerySelect, Select, TransactionTrait,
    sea_query::{Expr, Query},
};

use super::*;
use crate::entities::{
    media_entities::{self, Column as EntCol, Entity as MediaEntities},
    media_presentations::{self, Column as PresCol, Entity as Presentations},
    media_versions::{self, Column as VerCol, Entity as MediaVersions},
};
use crate::orm::{fetch_optional, fetch_optional_value, orm_db, orm_err};
use crate::repo::items::version_locks::{
    lock_source_group, lock_versions_ordered_mixed, pin_library_key_share,
    required_entity_id_for_version_tx,
};

pub(super) fn parent_versions(row: &MediaItemInsert) -> Vec<i64> {
    [row.parent_id, row.series_id, row.season_id]
        .into_iter()
        .flatten()
        .collect()
}

pub(super) fn series_version(row: &MediaItemInsert) -> Option<i64> {
    match row.item_type.as_str() {
        "Season" | "Episode" => row.series_id,
        _ => None,
    }
}

pub(super) fn series_provider_query(series_id: i64) -> Select<MediaEntities> {
    let entity = Query::select()
        .column(VerCol::EntityId)
        .from(MediaVersions)
        .and_where(VerCol::Id.eq(series_id))
        .take();
    MediaEntities::find()
        .select_only()
        .column(EntCol::ProviderIds)
        .filter(EntCol::Id.in_subquery(entity))
}

/// Call after locking all referenced parent versions. The series cannot move
/// between reading its entity ID and taking the entity lock.
pub(super) async fn locked_series_providers(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
) -> AppResult<Option<JsonValue>> {
    let Some(series_id) = series_version(row) else {
        return Ok(None);
    };
    series_provider_query(series_id)
        .lock_shared()
        .into_tuple::<JsonValue>()
        .one(tx)
        .await
        .map_err(orm_err)
}

pub(super) fn insert_keys(
    row: &MediaItemInsert,
    provider_ids: &JsonValue,
    series_providers: Option<&JsonValue>,
) -> EntityUserDataKeys {
    let mut keys = user_data_key::derive_entity_user_data_keys(
        0,
        &row.item_type,
        provider_ids,
        series_providers,
        row.parent_index_number,
        row.index_number,
    );
    // The BEFORE INSERT trigger fills in the real entity ID for fallback keys.
    if user_data_key::is_entity_fallback_key(&keys.canonical_key) {
        keys.canonical_key.clear();
    }
    keys
}

pub async fn insert(pool: &PgPool, row: &MediaItemInsert) -> AppResult<i64> {
    let (version_id, _, _) = insert_with_status(pool, row).await?;
    Ok(version_id)
}

/// Returns (version ID, entity ID, created new entity).
pub async fn insert_with_status(
    pool: &PgPool,
    row: &MediaItemInsert,
) -> AppResult<(i64, i64, bool)> {
    let (id, entity_id, created, _) = insert_or_replace(&orm_db(pool), None, row).await?;
    Ok((id, entity_id, created))
}

/// Free the old path and insert the replacement atomically. Only committed
/// deletions are exposed to the scanner for post-commit cache cleanup.
pub async fn replace_version_with_insert(
    pool: &PgPool,
    replace_id: i64,
    item: &MediaItemInsert,
) -> AppResult<(i64, i64, bool, DeletedMediaCleanup)> {
    insert_or_replace(&orm_db(pool), Some(replace_id), item).await
}

async fn insert_or_replace(
    db: &DatabaseConnection,
    replace_id: Option<i64>,
    row: &MediaItemInsert,
) -> AppResult<(i64, i64, bool, DeletedMediaCleanup)> {
    let group = row
        .source_group
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let parents = parent_versions(row);
    let extracted = extract_insert_fields(row);
    if group.is_none() && replace_id.is_none() && parents.is_empty() {
        let inserted = insert_independent(db, row, &extracted).await?;
        return Ok((
            inserted.id,
            inserted.entity_id,
            true,
            DeletedMediaCleanup::default(),
        ));
    }

    loop {
        let tx = db.begin().await.map_err(orm_err)?;
        if let Some(group) = group {
            lock_source_group(&tx, row.library_id, &row.item_type, group).await?;
        }
        let deletion = if let Some(id) = replace_id {
            pin_version_libraries(&tx, &[id], Some(row.library_id)).await?;
            lock_deletion_versions(&tx, &[id], None, &parents).await?
        } else {
            pin_library_key_share(&tx, row.library_id).await?;
            lock_versions_ordered_mixed(&tx, &[], &parents).await?;
            LockedDeletion::default()
        };

        if let Some(id) = replace_id
            && deletion.targets.is_empty()
        {
            return Err(AppError::NotFound(format!("Item {id} not found")));
        }

        // Lock the union of old and new presentations, then their entities.
        // The source group can disappear while waiting for a concurrent delete.
        let destination = insert_destination(&tx, row, group, replace_id).await?;
        let mut entities = Vec::new();
        if let Some((_, id)) = destination {
            entities.push(id);
        } else if replace_id.is_some()
            && let Some(series_id) = series_version(row)
        {
            entities.push(required_entity_id_for_version_tx(&tx, series_id).await?);
        }
        let presentations = destination.map(|(id, _)| id);
        if !deletion.lock_parents(&tx, presentations, entities).await?
            || destination != insert_destination(&tx, row, group, replace_id).await?
        {
            tx.rollback().await.map_err(orm_err)?;
            continue;
        }

        let cleanup = deletion.execute(&tx).await?;
        let (id, entity_id, created) = match destination {
            Some((presentation_id, entity_id)) => {
                let id = insert_version(
                    &tx,
                    row,
                    &extracted,
                    InsertMode::Scan(group),
                    presentation_id,
                    entity_id,
                )
                .await?;
                (id, entity_id, false)
            }
            None => {
                let series = locked_series_providers(&tx, row).await?;
                let (id, entity_id) =
                    insert_scanned_entity(&tx, row, &extracted, group, series.as_ref()).await?;
                (id, entity_id, true)
            }
        };
        tx.commit().await.map_err(orm_err)?;
        return Ok((id, entity_id, created, cleanup));
    }
}

fn scanned_key(row: &MediaItemInsert, series: Option<&JsonValue>) -> String {
    user_data_key::derive_entity_user_data_key_for_insert(
        &row.item_type,
        &row.provider_ids,
        series,
        row.parent_index_number,
        row.index_number,
    )
}

fn insert_search_keys(
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
) -> (String, String) {
    entity_search_and_sort_keys(
        &row.name,
        row.original_title.as_deref(),
        row.sort_name.as_deref(),
        &extracted.entity_extra_data,
    )
}

#[derive(FromQueryResult)]
struct InsertedVersion {
    id: i64,
    entity_id: i64,
}

/// The library pin gates all three writes. An empty key lets the entity's
/// BEFORE INSERT trigger use NEW.id. The version trigger selects the primary.
async fn insert_independent(
    db: &DatabaseConnection,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
) -> AppResult<InsertedVersion> {
    let (search_text, pinyin_sort_name) = insert_search_keys(row, extracted);
    // arch-guard: allow-raw-sql(PostgreSQL writable CTE pins the library and publishes the independent scan in one statement)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH pinned AS (
               SELECT id FROM libraries WHERE id = $1 FOR KEY SHARE
           ), entity AS (
               INSERT INTO media_entities (
                   library_id, name, original_title, sort_name, type,
                   index_number, parent_index_number, production_year, community_rating,
                   official_rating, date_created, date_modified, premiere_date, end_date,
                   is_folder, overview, tagline, provider_ids, image_tags, backdrop_image_tags,
                   people, genres, studios, tags, external_urls, remote_trailers, locked_fields,
                   extra_data, search_text, pinyin_sort_name, is_locked,
                   tmdb_collection_id, tmdb_collection_name, user_data_key
               )
               SELECT id, $2, $3, $4, $5,
                      $6, $7, $8, $9,
                      $10, $11, $12, $13, $14,
                      $15, $16, $17, $18, $19, $20,
                      $21, $22, $23, $24, $25, $26, $27,
                      $28, $29, $30, $31, $32, $33, $34
                 FROM pinned
               RETURNING id
           ), presentation AS (
               INSERT INTO media_presentations (entity_id, library_id, date_created, date_modified)
               SELECT id, $1, $11, $12 FROM entity
               RETURNING id, entity_id
           ), version AS (
               INSERT INTO media_versions (
                   entity_id, presentation_id, library_id, entity_type, date_created, date_modified,
                   path, is_synthetic, run_time_ticks, video_codec, audio_codec, width, height,
                   average_frame_rate, container, size, media_sources, media_streams, chapters,
                   extra_data, strm_target, intro_start_ticks, intro_end_ticks, credits_start_ticks
               )
               SELECT entity_id, id, $1, $5, $11, $12,
                      $35, $36, $37, $38, $39, $40, $41,
                      $42, $43, $44, $45, $46, $47,
                      $48, $49, $50, $51, $52
                 FROM presentation
               RETURNING id, entity_id
           ) SELECT id, entity_id FROM version"#,
        [
            row.library_id.into(),
            row.name.clone().into(),
            row.original_title.clone().into(),
            row.sort_name.clone().into(),
            row.item_type.clone().into(),
            row.index_number.into(),
            row.parent_index_number.into(),
            row.production_year.into(),
            normalized_community_rating(row.community_rating).into(),
            row.official_rating.clone().into(),
            row.date_created.into(),
            row.date_modified.into(),
            row.premiere_date.into(),
            row.end_date.into(),
            row.is_folder.into(),
            row.overview.clone().into(),
            row.tagline.clone().into(),
            row.provider_ids.clone().into(),
            row.image_tags.clone().into(),
            row.backdrop_image_tags.clone().into(),
            row.people.clone().into(),
            row.genres.clone().into(),
            row.studios.clone().into(),
            row.tags.clone().into(),
            row.external_urls.clone().into(),
            row.remote_trailers.clone().into(),
            row.locked_fields.clone().into(),
            extracted.entity_extra_data.clone().into(),
            search_text.into(),
            pinyin_sort_name.into(),
            extracted.is_locked.into(),
            extracted.tmdb_collection_id.clone().into(),
            extracted.tmdb_collection_name.clone().into(),
            scanned_key(row, None).into(),
            row.path.clone().into(),
            row.is_synthetic.into(),
            row.run_time_ticks.into(),
            row.video_codec.clone().into(),
            row.audio_codec.clone().into(),
            row.width.into(),
            row.height.into(),
            row.average_frame_rate.into(),
            row.container.clone().into(),
            row.size.into(),
            row.media_sources.clone().into(),
            row.media_streams.clone().into(),
            row.chapters.clone().into(),
            extracted.version_extra_data.clone().into(),
            extracted.strm_target.clone().into(),
            extracted.intro_start_ticks.into(),
            extracted.intro_end_ticks.into(),
            extracted.credits_start_ticks.into(),
        ],
    );
    fetch_optional(db, stmt)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Library {} not found", row.library_id)))
}

async fn insert_scanned_entity(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    group: Option<&str>,
    series: Option<&JsonValue>,
) -> AppResult<(i64, i64)> {
    let key = scanned_key(row, series);
    insert_new_entity(
        tx,
        row,
        extracted,
        &row.provider_ids,
        &key,
        InsertMode::Scan(group),
    )
    .await
}

async fn insert_destination(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    group: Option<&str>,
    replace_id: Option<i64>,
) -> AppResult<Option<(i64, i64)>> {
    let Some(group) = group else {
        return Ok(None);
    };
    // A singleton presentation removed by this replacement cannot be reused.
    let mut destination = Presentations::find()
        .select_only()
        .columns([PresCol::Id, PresCol::EntityId])
        .inner_join(MediaEntities)
        .filter(PresCol::LibraryId.eq(row.library_id))
        .filter(PresCol::SourceGroup.eq(group))
        .filter(EntCol::Type.eq(row.item_type.as_str()));
    if let Some(id) = replace_id {
        let siblings = Query::select()
            .column(VerCol::Id)
            .from(MediaVersions)
            .and_where(
                Expr::col((MediaVersions, VerCol::PresentationId))
                    .equals((Presentations, PresCol::Id)),
            )
            .and_where(VerCol::Id.ne(id))
            .take();
        destination = destination.filter(Expr::exists(siblings));
    }
    destination
        .order_by_asc(PresCol::Id)
        .into_tuple::<(i64, i64)>()
        .one(tx)
        .await
        .map_err(orm_err)
}

#[derive(Clone, Copy)]
pub(super) enum InsertMode<'a> {
    Scan(Option<&'a str>),
    Migration,
}

impl<'a> InsertMode<'a> {
    fn source_group(self) -> Option<&'a str> {
        match self {
            Self::Scan(group) => group,
            Self::Migration => None,
        }
    }
}

pub(super) async fn insert_new_entity(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    provider_ids: &JsonValue,
    user_data_key: &str,
    mode: InsertMode<'_>,
) -> AppResult<(i64, i64)> {
    let (search_text, pinyin_sort_name) = insert_search_keys(row, extracted);
    let entity_id = MediaEntities::insert(media_entities::ActiveModel {
        name: Set(row.name.clone()),
        original_title: Set(row.original_title.clone()),
        sort_name: Set(row.sort_name.clone()),
        r#type: Set(row.item_type.clone()),
        parent_id: Set(row.parent_id),
        series_id: Set(row.series_id),
        season_id: Set(row.season_id),
        index_number: Set(row.index_number),
        parent_index_number: Set(row.parent_index_number),
        production_year: Set(row.production_year),
        community_rating: Set(normalized_community_rating(row.community_rating)),
        official_rating: Set(row.official_rating.clone()),
        date_created: Set(row.date_created.fixed_offset()),
        date_modified: Set(row.date_modified.map(|dt| dt.fixed_offset())),
        premiere_date: Set(row.premiere_date.map(|dt| dt.fixed_offset())),
        end_date: Set(row.end_date.map(|dt| dt.fixed_offset())),
        is_folder: Set(row.is_folder),
        library_id: Set(row.library_id),
        overview: Set(row.overview.clone()),
        tagline: Set(row.tagline.clone()),
        provider_ids: Set(provider_ids.clone()),
        image_tags: Set(row.image_tags.clone()),
        backdrop_image_tags: Set(row.backdrop_image_tags.clone()),
        people: Set(row.people.clone()),
        genres: Set(row.genres.clone()),
        studios: Set(row.studios.clone()),
        tags: Set(row.tags.clone()),
        external_urls: Set(row.external_urls.clone()),
        remote_trailers: Set(row.remote_trailers.clone()),
        locked_fields: Set(row.locked_fields.clone()),
        extra_data: Set(extracted.entity_extra_data.clone()),
        search_text: Set(search_text),
        pinyin_sort_name: Set(pinyin_sort_name),
        is_locked: Set(extracted.is_locked),
        tmdb_collection_id: Set(extracted.tmdb_collection_id.clone()),
        tmdb_collection_name: Set(extracted.tmdb_collection_name.clone()),
        user_data_key: Set(user_data_key.to_owned()),
        ..Default::default()
    })
    .exec(tx)
    .await
    .map_err(orm_err)?
    .last_insert_id;
    let version_id = insert_singleton(tx, row, extracted, mode, entity_id).await?;
    Ok((version_id, entity_id))
}

pub(super) async fn insert_singleton(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    mode: InsertMode<'_>,
    entity_id: i64,
) -> AppResult<i64> {
    let presentation_id = Presentations::insert(media_presentations::ActiveModel {
        entity_id: Set(entity_id),
        library_id: Set(row.library_id),
        source_group: Set(mode.source_group().map(str::to_owned)),
        date_created: Set(row.date_created.fixed_offset()),
        date_modified: Set(row.date_modified.map(|dt| dt.fixed_offset())),
        ..Default::default()
    })
    .exec(tx)
    .await
    .map_err(orm_err)?
    .last_insert_id;
    insert_version(tx, row, extracted, mode, presentation_id, entity_id).await
}

async fn insert_version(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    mode: InsertMode<'_>,
    presentation_id: i64,
    entity_id: i64,
) -> AppResult<i64> {
    let (id, sources) = match mode {
        InsertMode::Scan(_) => (NotSet, row.media_sources.clone()),
        InsertMode::Migration => {
            let mut sources = row.media_sources.as_array().cloned().unwrap_or_default();
            let id = if sources.is_empty() {
                NotSet
            } else {
                let id = next_version_id(tx).await?;
                rewrite_migrated_sources(&mut sources, id);
                Set(id)
            };
            (id, JsonValue::Array(sources))
        }
    };
    let version = media_versions::ActiveModel {
        id,
        entity_id: Set(entity_id),
        presentation_id: Set(presentation_id),
        library_id: Set(row.library_id),
        path: Set(row.path.clone()),
        is_synthetic: Set(row.is_synthetic),
        date_created: Set(row.date_created.fixed_offset()),
        date_modified: Set(row.date_modified.map(|dt| dt.fixed_offset())),
        run_time_ticks: Set(row.run_time_ticks),
        video_codec: Set(row.video_codec.clone()),
        audio_codec: Set(row.audio_codec.clone()),
        width: Set(row.width),
        height: Set(row.height),
        average_frame_rate: Set(row.average_frame_rate),
        container: Set(row.container.clone()),
        size: Set(row.size),
        media_sources: Set(sources),
        media_streams: Set(row.media_streams.clone()),
        chapters: Set(row.chapters.clone()),
        extra_data: Set(extracted.version_extra_data.clone()),
        source_group: Set(mode.source_group().map(str::to_owned)),
        strm_target: Set(extracted.strm_target.clone()),
        intro_start_ticks: Set(extracted.intro_start_ticks),
        intro_end_ticks: Set(extracted.intro_end_ticks),
        credits_start_ticks: Set(extracted.credits_start_ticks),
        ..Default::default()
    };
    Ok(MediaVersions::insert(version)
        .exec(tx)
        .await
        .map_err(orm_err)?
        .last_insert_id)
}

// Reserve the public ID before inserting a version with imported sources.
// The row and every embedded source must agree from the first write.
async fn next_version_id(tx: &DatabaseTransaction) -> AppResult<i64> {
    let query = Query::select()
        .expr(Expr::cust("nextval('public.emby_public_media_id_seq')"))
        .take();
    fetch_optional_value(tx, &query)
        .await?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("public version ID".into())))
}

fn rewrite_migrated_sources(sources: &mut [JsonValue], id: i64) {
    for (index, source) in sources.iter_mut().enumerate() {
        if let Some(source) = source.as_object_mut() {
            let source_id = if index == 0 {
                format!("mediasource_{id}")
            } else {
                format!("mediasource_{id}_{index}")
            };
            source.insert("Id".into(), source_id.into());
            source.insert("ItemId".into(), id.to_string().into());
        }
    }
}
