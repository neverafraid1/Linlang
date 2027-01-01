use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, DatabaseConnection, DatabaseTransaction, DbErr, EntityTrait, ExprTrait,
    QueryFilter, QuerySelect, TransactionTrait,
    sea_query::{Expr, LockType, Query},
};

use super::*;

mod batch;
use crate::entities::{
    media_entities::{self, Column as EntCol, Entity as MediaEntities},
    media_presentations::{self, Column as PresCol, Entity as Presentations},
    media_versions::{self, Column as VerCol, Entity as MediaVersions},
};
use crate::orm::{fetch_optional_value, orm_db, orm_err};
use crate::projections::media_item::Catalog;
use crate::repo::items::provider_bindings::{self, ProviderSource};
use crate::repo::items::version_locks::{self as locks, lock_source_group, pin_library_key_share};
pub use batch::{insert_independent_scan_files, insert_scan_files_partitioned};
use emby_core::media_name::{is_movie_segment, movie_release_signature};

const MEDIA_VERSIONS_LIBRARY_PATH_UNIQUE: &str = "media_versions_library_path_unique";

fn is_library_path_unique_violation_parts(
    sqlstate: Option<&str>,
    constraint: Option<&str>,
) -> bool {
    sqlstate == Some("23505") && constraint == Some(MEDIA_VERSIONS_LIBRARY_PATH_UNIQUE)
}

pub(super) fn is_library_path_unique_violation(error: &DbError) -> bool {
    is_library_path_unique_violation_parts(
        error.sqlstate_code().as_deref(),
        error.constraint_name(),
    )
}

pub(super) async fn path_occupant_entity(
    tx: &DatabaseTransaction,
    library_id: i64,
    path: &str,
) -> DbResult<Option<i64>> {
    MediaVersions::find()
        .select_only()
        .column(VerCol::EntityId)
        .filter(VerCol::LibraryId.eq(library_id))
        .filter(VerCol::Path.eq(path))
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)
}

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

pub(super) async fn series_providers(
    tx: &DatabaseTransaction,
    id: Option<i64>,
) -> DbResult<Option<JsonValue>> {
    let Some(id) = id else { return Ok(None) };
    let query = Query::select()
        .column(Catalog::ProviderIds)
        .from(Catalog::Table)
        .and_where(Expr::col(EntCol::Id).in_subquery(version_entity(id)))
        .take();
    fetch_optional_value(tx, &query).await
}

/// Resolve only public version IDs here. Library roots are represented by
/// library_id and are never stored as a self-reference to a catalog item.
pub(super) struct Parents {
    pub browse: Option<i64>,
    pub tv: Option<i64>,
    pub kind: Option<&'static str>,
}

pub(super) async fn resolve_parents(
    tx: &DatabaseTransaction,
    library: i64,
    item_type: &str,
    parent: Option<i64>,
    series: Option<i64>,
    season: Option<i64>,
) -> DbResult<Parents> {
    let parent = parent.filter(|&id| id != library);
    let ids: Vec<_> = [parent, series, season].into_iter().flatten().collect();
    if ids.is_empty() {
        return Ok(Parents {
            browse: None,
            tv: None,
            kind: None,
        });
    }
    let query = Query::select()
        .column((MediaVersions, VerCol::Id))
        .column((MediaVersions, VerCol::LibraryId))
        .columns([EntCol::Id, EntCol::Type, EntCol::TvParentId].map(|col| (MediaEntities, col)))
        .from(MediaVersions)
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(col_eq_any(VerCol::Id, ids))
        .take();
    let rows: Vec<(i64, i64, i64, String, Option<i64>)> = fetch_values(tx, &query).await?;
    let owner = |id: i64| match rows.iter().find(|r| r.0 == id) {
        Some(row) if row.1 == library => Ok(row),
        Some(_) => Err(DbError::ValidationError(format!(
            "Parent {id} is outside library {library}"
        ))),
        None => Err(DbError::MissingParent(id)),
    };
    let show = series.map(owner).transpose()?;
    let season = season.map(owner).transpose()?;
    if show.is_some_and(|r| r.3 != "Series" || !matches!(item_type, "Season" | "Episode"))
        || season.is_some_and(|r| {
            r.3 != "Season" || item_type != "Episode" || show.is_some_and(|s| r.4 != Some(s.2))
        })
    {
        return Err(DbError::ValidationError("Inconsistent TV parents".into()));
    }
    let tv = season.or(show);
    let browse = parent
        .map(owner)
        .transpose()?
        .map(|r| r.2)
        .filter(|&id| tv.is_none_or(|t| t.2 != id));
    Ok(Parents {
        browse,
        tv: tv.map(|r| r.2),
        kind: tv.map(|_| if season.is_some() { "Season" } else { "Series" }),
    })
}

pub(super) fn normalized_episode_end(
    item_type: &str,
    index_number: Option<i32>,
    index_number_end: Option<i32>,
) -> Option<i32> {
    emby_core::episode_range::EpisodeSpan::normalize_end(item_type, index_number, index_number_end)
}

pub(super) fn is_multi_episode_insert(row: &MediaItemInsert) -> bool {
    normalized_episode_end(&row.item_type, row.index_number, row.index_number_end).is_some()
}

pub(super) fn insert_keys(
    row: &MediaItemInsert,
    provider_ids: &JsonValue,
    series_providers: Option<&JsonValue>,
) -> EntityUserDataKeys {
    user_data_key::derive_entity_user_data_keys_with_range(
        0,
        &row.item_type,
        provider_ids,
        series_providers,
        row.parent_index_number,
        row.index_number,
        normalized_episode_end(&row.item_type, row.index_number, row.index_number_end),
    )
}

pub async fn insert(pool: &PgPool, row: &MediaItemInsert) -> DbResult<i64> {
    let (version_id, _, _) = insert_with_status(pool, row).await?;
    Ok(version_id)
}

/// Returns (version ID, entity ID, created new entity).
pub async fn insert_with_status(
    pool: &PgPool,
    row: &MediaItemInsert,
) -> DbResult<(i64, i64, bool)> {
    let (id, entity_id, created, _) = insert_or_replace(&orm_db(pool), None, row, None).await?;
    Ok((id, entity_id, created))
}

/// Free the old path and insert the replacement atomically. Only committed
/// deletions are exposed to the scanner for post-commit cache cleanup.
pub async fn replace_version_with_insert(
    pool: &PgPool,
    replace_id: i64,
    item: &MediaItemInsert,
) -> DbResult<(i64, i64, bool, DeletedMediaCleanup)> {
    insert_or_replace(&orm_db(pool), Some(replace_id), item, None).await
}

/// A discovery can rebuild the wrong type only while the observed file,
/// its owner and the library policy still match.
pub async fn replace_scanned_version(
    pool: &PgPool,
    library: &crate::models::LibraryRow,
    observed: &super::super::ScannerMediaItemRow,
    row: &MediaItemInsert,
) -> DbResult<(i64, i64, bool, DeletedMediaCleanup)> {
    if row.library_id != library.id || row.path.as_deref() != Some(observed.path.as_str()) {
        return Err(DbError::Conflict("Scanned path or library changed".into()));
    }
    insert_or_replace(
        &orm_db(pool),
        Some(observed.id),
        row,
        Some((library, observed)),
    )
    .await
}

fn source_group(row: &MediaItemInsert) -> Option<&str> {
    row.source_group
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// A disabled scan supplies no hint. If a caller did supply one, pin the
/// persisted option so a concurrent settings edit cannot enable a stale match.
async fn pin_insert_grouping(
    tx: &DatabaseTransaction,
    library_id: i64,
    has_hint: bool,
) -> DbResult<bool> {
    if !has_hint {
        pin_library_key_share(tx, library_id).await?;
        return Ok(false);
    }
    use crate::entities::libraries::{Column, Entity};
    let options = Entity::find_by_id(library_id)
        .select_only()
        .column(Column::Options)
        .lock(LockType::KeyShare)
        .into_tuple::<JsonValue>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| DbError::NotFound(format!("Library {library_id} not found")))?;
    emby_core::library_options::enable_multi_version_by_files(&options)
        .map_err(DbError::ValidationError)
}

async fn insert_or_replace(
    db: &DatabaseConnection,
    replace_id: Option<i64>,
    row: &MediaItemInsert,
    scan: Option<(
        &crate::models::LibraryRow,
        &super::super::ScannerMediaItemRow,
    )>,
) -> DbResult<(i64, i64, bool, DeletedMediaCleanup)> {
    let group = source_group(row);
    let parents = parent_versions(row);
    let extracted = extract_insert_fields(row);
    let bindings = if is_multi_episode_insert(row) {
        Vec::new()
    } else {
        provider_bindings::provider_pairs(&row.provider_ids)?
            .into_iter()
            .filter(|(provider, external_id)| {
                provider_bindings::is_unique_binding(&row.item_type, provider, external_id)
            })
            .collect()
    };
    for _ in 0..4 {
        let tx = db.begin().await.map_err(orm_err)?;
        if let Some(group) = group {
            lock_source_group(&tx, row.library_id, &row.item_type, group).await?;
        }
        locks::lock_provider_identities(&tx, row.library_id, &row.item_type, &bindings).await?;
        let observed = series_providers(&tx, series_version(row)).await?;
        let aliases = insert_keys(row, &row.provider_ids, observed.as_ref());
        let scopes: Vec<_> = aliases
            .confirmed()
            .filter_map(user_data_key::cross_library_key_lock_scope)
            .collect();
        lock_udk_scopes_advisory_orm(&tx, &scopes).await?;
        let to_replace = replace_id.as_slice();
        let enable_multi_version_by_files = if let Some((library, _)) = scan {
            deletion::verify_library_snapshot(&tx, library).await?;
            emby_core::library_options::enable_multi_version_by_files(&library.options)
                .map_err(DbError::ValidationError)?
        } else {
            if replace_id.is_some() {
                pin_version_libraries(&tx, to_replace, Some(row.library_id)).await?;
            }
            if replace_id.is_some() && group.is_none() {
                false
            } else {
                pin_insert_grouping(&tx, row.library_id, group.is_some()).await?
            }
        };
        let group = group.filter(|_| enable_multi_version_by_files);
        let destination = insert_destination(&tx, row, group, replace_id).await?;
        let versions = locks::lock_catalog(
            &tx,
            to_replace,
            &parents,
            destination.map(|x| x.entity).as_slice(),
            destination.and_then(|x| x.group).as_slice(),
        )
        .await?;
        if destination != insert_destination(&tx, row, group, replace_id).await?
            || observed != series_providers(&tx, series_version(row)).await?
        {
            tx.rollback().await.map_err(orm_err)?;
            continue;
        }
        if let Some(id) = replace_id {
            verify_replacement(&tx, &versions, id, row, scan.map(|(_, seen)| seen)).await?;
        }
        let deletion = LockedDeletion::from_versions(versions, to_replace, None);
        let cleanup = deletion.execute(&tx).await?;
        let (id, entity_id, created) = match destination {
            Some(target) => {
                let mode = InsertMode::Scan(group);
                let id = match target.group {
                    Some(presentation) => {
                        insert_version(&tx, row, &extracted, mode, presentation, target.entity)
                            .await?
                    }
                    None => insert_singleton(&tx, row, &extracted, mode, target.entity).await?,
                };
                (id, target.entity, false)
            }
            None => {
                let (id, entity_id) = insert_new_entity(
                    &tx,
                    row,
                    &extracted,
                    &row.provider_ids,
                    &aliases,
                    InsertMode::Scan(group),
                )
                .await?;
                (id, entity_id, true)
            }
        };
        tx.commit().await.map_err(orm_err)?;
        return Ok((id, entity_id, created, cleanup));
    }
    Err(DbError::Conflict(
        "Version ownership changed while inserting".into(),
    ))
}

async fn verify_replacement(
    tx: &DatabaseTransaction,
    versions: &[locks::LockedVersion],
    id: i64,
    row: &MediaItemInsert,
    observed: Option<&super::super::ScannerMediaItemRow>,
) -> DbResult<()> {
    let current = versions
        .iter()
        .find(|version| version.id == id)
        .ok_or_else(|| DbError::NotFound(format!("Item {id} not found")))?;
    if current.path != row.path || current.library_id != row.library_id {
        return Err(DbError::Conflict("Media moved during replacement".into()));
    }
    if let Some(seen) = observed
        && (!seen.matches_source(tx, current.entity_id).await?
            || MediaEntities::find_by_id(current.entity_id)
                .select_only()
                .column(EntCol::Type)
                .into_tuple::<String>()
                .one(tx)
                .await
                .map_err(orm_err)?
                .as_deref()
                != Some(seen.r#type.as_str()))
    {
        return Err(DbError::Conflict("Media changed during scan".into()));
    }
    Ok(())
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

#[derive(PartialEq, Eq, Clone, Copy)]
struct Destination {
    entity: i64,
    group: Option<i64>,
}

fn same_release(row: &MediaItemInsert, existing: &str, path: Option<&str>) -> bool {
    let (incoming, year) = movie_release_signature(&row.name);
    if incoming.is_empty() {
        return false;
    }
    let matches = |title: &str| {
        let (name, released) = movie_release_signature(title);
        name == incoming
            && year
                .or(row.production_year)
                .zip(released)
                .is_none_or(|(a, b)| a == b)
    };
    // A scrape may have translated the title since the first file arrived.
    matches(existing)
        || path
            .and_then(|path| Path::new(path).file_stem()?.to_str())
            .is_some_and(matches)
}

async fn insert_destination(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    group: Option<&str>,
    replace_id: Option<i64>,
) -> DbResult<Option<Destination>> {
    let index_number_end =
        normalized_episode_end(&row.item_type, row.index_number, row.index_number_end);
    let trusted = if index_number_end.is_some() {
        Vec::new()
    } else {
        user_data_key::trusted_provider_pairs_from_json(&row.provider_ids)
    };
    let effective_season_number = (row.item_type == "Season")
        .then_some(row.index_number)
        .flatten();
    let owner = provider_bindings::matching_provider_owner_with_season(
        tx,
        row.library_id,
        &row.item_type,
        ProviderSource::Incoming {
            series_id: row.series_id,
            index_number_end,
        },
        &trusted,
        effective_season_number,
    )
    .await?;
    // A confirmed local identity may own several groups. Never infer that
    // every file in its directory belongs to the same group.
    let mut target = owner.map(|entity| Destination {
        entity,
        group: None,
    });
    if let (Some(id), Some(entity)) = (replace_id, owner) {
        let other = MediaVersions::find()
            .select_only()
            .column(VerCol::Id)
            .filter(VerCol::EntityId.eq(entity))
            .filter(VerCol::Id.ne(id))
            .into_tuple::<i64>()
            .one(tx)
            .await
            .map_err(orm_err)?;
        if other.is_none() {
            // Deleting the last version also removes its entity.
            return Ok(None);
        }
    }
    let Some(group) = group else {
        return Ok(target);
    };
    let episode = row.item_type == "Episode";
    if !episode
        && row
            .path
            .as_deref()
            .and_then(|p| Path::new(p).file_stem()?.to_str())
            .is_some_and(is_movie_segment)
    {
        return Ok(target);
    }
    let mut query = Query::select();
    query
        .columns([PresCol::Id, PresCol::EntityId].map(|col| (Presentations, col)))
        .column((Catalog::Table, EntCol::Name))
        .column((MediaVersions, VerCol::Path))
        .from(Presentations)
        .inner_join(
            Catalog::Table,
            Expr::col((Presentations, PresCol::EntityId)).equals((Catalog::Table, EntCol::Id)),
        )
        .inner_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::PresentationId)).equals((Presentations, PresCol::Id)),
        )
        .and_where(PresCol::LibraryId.eq(row.library_id))
        .and_where(PresCol::GroupingMode.eq("auto"))
        .and_where(PresCol::SourceGroup.eq(group))
        .and_where(Expr::col((Catalog::Table, EntCol::Type)).eq(row.item_type.as_str()));
    if let Some(id) = replace_id {
        query.and_where(VerCol::Id.ne(id));
    }
    if let Some(id) = owner {
        query.and_where(PresCol::EntityId.eq(id));
    } else if !trusted.is_empty() {
        // Unmatched new evidence must not disappear in an old group.
        return Ok(None);
    }
    if let Some(year) = row.production_year {
        let year_col = Expr::col((Catalog::Table, EntCol::ProductionYear));
        query.and_where(year_col.clone().is_null().or(year_col.eq(year)));
    }
    if episode {
        let (Some(number), Some(parent)) = (row.index_number, row.season_id.or(row.series_id))
        else {
            return Ok(target);
        };
        query
            .and_where(
                Expr::col((Catalog::Table, EntCol::TvParentId)).in_subquery(version_entity(parent)),
            )
            .and_where(Expr::col((Catalog::Table, EntCol::IndexNumber)).eq(number));
        match normalized_episode_end(&row.item_type, row.index_number, row.index_number_end) {
            Some(end) => {
                query.and_where(Expr::col((Catalog::Table, EntCol::IndexNumberEnd)).eq(end));
            }
            None => {
                query.and_where(Expr::col((Catalog::Table, EntCol::IndexNumberEnd)).is_null());
            }
        }
        if let Some(season) = row.parent_index_number {
            query.and_where(Expr::col((Catalog::Table, Catalog::ParentIndexNumber)).eq(season));
        } else if row.season_id.is_none() {
            return Ok(target);
        }
    }
    let rows = fetch_values::<(i64, i64, String, Option<String>)>(tx, &query).await?;
    for (id, entity, title, path) in rows {
        if !episode && owner.is_none() && !same_release(row, &title, path.as_deref()) {
            continue;
        }
        if target
            .and_then(|t| t.group)
            .is_some_and(|previous| previous != id)
        {
            // Multiple compatible groups have no unambiguous winner.
            return Ok(owner.map(|entity| Destination {
                entity,
                group: None,
            }));
        }
        target = Some(Destination {
            entity,
            group: Some(id),
        });
    }
    Ok(target)
}

#[derive(Clone, Copy)]
pub(super) enum InsertMode<'a> {
    Scan(Option<&'a str>),
    Migration(&'a [crate::repo::people::ResolvedCredit]),
}

impl<'a> InsertMode<'a> {
    fn source_group(self) -> Option<&'a str> {
        match self {
            Self::Scan(group) => group,
            Self::Migration(_) => None,
        }
    }
}

fn entity_model(
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    parents: &Parents,
    content_id: i64,
) -> media_entities::ActiveModel {
    let (search_text, pinyin_sort_name) = insert_search_keys(row, extracted);
    media_entities::ActiveModel {
        name: Set(row.name.clone()),
        original_title: Set(row.original_title.clone()),
        sort_name: Set(row.sort_name.clone()),
        r#type: Set(row.item_type.clone()),
        browse_parent_id: Set(parents.browse),
        tv_parent_id: Set(parents.tv),
        tv_parent_type: Set(parents.kind.map(str::to_owned)),
        index_number: Set(row.index_number),
        index_number_end: Set(normalized_episode_end(
            &row.item_type,
            row.index_number,
            row.index_number_end,
        )),
        observed_season_number: Set(row.parent_index_number),
        production_year: Set(row.production_year),
        community_rating: Set(normalized_community_rating(row.community_rating)),
        official_rating: Set(non_empty_trimmed(row.official_rating.as_deref())),
        date_created: Set(row.date_created.fixed_offset()),
        date_modified: Set(row.date_modified.map(|dt| dt.fixed_offset())),
        premiere_date: Set(row.premiere_date.map(|dt| dt.fixed_offset())),
        end_date: Set(row.end_date.map(|dt| dt.fixed_offset())),
        is_folder: Set(row.is_folder),
        library_id: Set(row.library_id),
        overview: Set(row.overview.clone()),
        tagline: Set(row.tagline.clone()),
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
        content_id: Set(content_id),
        ..Default::default()
    }
}

pub(super) async fn insert_new_entity(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    provider_ids: &JsonValue,
    aliases: &EntityUserDataKeys,
    mode: InsertMode<'_>,
) -> DbResult<(i64, i64)> {
    let parents = resolve_parents(
        tx,
        row.library_id,
        &row.item_type,
        row.parent_id,
        row.series_id,
        row.season_id,
    )
    .await?;
    let content_id = user_data_key::for_insert(tx, &row.item_type, aliases).await?;
    let entity_id = MediaEntities::insert(entity_model(row, extracted, &parents, content_id))
        .exec(tx)
        .await
        .map_err(orm_err)?
        .last_insert_id;
    if !is_multi_episode_insert(row) {
        let bindings = provider_bindings::provider_pairs(provider_ids)?;
        provider_bindings::insert_bindings(tx, entity_id, row.library_id, &row.item_type, bindings)
            .await?;
    }
    if !row.people.as_array().is_some_and(Vec::is_empty) {
        let known = match mode {
            InsertMode::Migration(credits) => credits,
            InsertMode::Scan(_) => &[],
        };
        crate::repo::people::replace_credits(tx, entity_id, &row.people, known).await?;
    }
    let version_id = insert_singleton(tx, row, extracted, mode, entity_id).await?;
    Ok((version_id, entity_id))
}

fn presentation_model(
    row: &MediaItemInsert,
    mode: InsertMode<'_>,
    entity_id: i64,
) -> media_presentations::ActiveModel {
    media_presentations::ActiveModel {
        entity_id: Set(entity_id),
        library_id: Set(row.library_id),
        source_group: Set(mode.source_group().map(str::to_owned)),
        date_created: Set(row.date_created.fixed_offset()),
        date_modified: Set(row.date_modified.map(|dt| dt.fixed_offset())),
        ..Default::default()
    }
}

pub(super) async fn insert_singleton(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    mode: InsertMode<'_>,
    entity_id: i64,
) -> DbResult<i64> {
    let presentation_id = Presentations::insert(presentation_model(row, mode, entity_id))
        .exec(tx)
        .await
        .map_err(orm_err)?
        .last_insert_id;
    insert_version(tx, row, extracted, mode, presentation_id, entity_id).await
}

fn version_model(
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    presentation_id: i64,
    entity_id: i64,
    sources: JsonValue,
) -> media_versions::ActiveModel {
    media_versions::ActiveModel {
        id: NotSet,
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
        strm_target: Set(extracted.strm_target.clone()),
        intro_start_ticks: Set(extracted.intro_start_ticks),
        intro_end_ticks: Set(extracted.intro_end_ticks),
        credits_start_ticks: Set(extracted.credits_start_ticks),
        content_revision: NotSet,
    }
}

async fn insert_version(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    mode: InsertMode<'_>,
    presentation_id: i64,
    entity_id: i64,
) -> DbResult<i64> {
    let (id, sources) = match mode {
        InsertMode::Scan(_) => (NotSet, row.media_sources.clone()),
        InsertMode::Migration(_) => {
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
    let mut version = version_model(row, extracted, presentation_id, entity_id, sources);
    version.id = id;
    Ok(MediaVersions::insert(version)
        .exec(tx)
        .await
        .map_err(orm_err)?
        .last_insert_id)
}

// Reserve the public ID before inserting a version with imported sources.
// The row and every embedded source must agree from the first write.
async fn next_version_id(tx: &DatabaseTransaction) -> DbResult<i64> {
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

impl MediaItemInsert {
    /// Insert a synthetic Series/Season container while protecting against
    /// `media_versions_library_path_unique` (`23505`). If another entity
    /// already owns `(library_id, path)`, insert with `path = None` and return
    /// `(version_id, None)`; unrelated unique violations always propagate.
    pub async fn insert_synthetic_container(
        &self,
        pool: &PgPool,
    ) -> DbResult<(i64, Option<String>)> {
        if !self.is_synthetic {
            return Err(DbError::ValidationError(
                "insert_synthetic_container requires is_synthetic = true".into(),
            ));
        }
        let db = orm_db(pool);
        let parents = parent_versions(self);
        let extracted = extract_insert_fields(self);
        let bindings = provider_bindings::provider_pairs(&self.provider_ids)?;
        for _ in 0..4 {
            let tx = db.begin().await.map_err(orm_err)?;
            locks::lock_provider_identities(&tx, self.library_id, &self.item_type, &bindings)
                .await?;
            let observed = series_providers(&tx, series_version(self)).await?;
            let aliases = insert_keys(self, &self.provider_ids, observed.as_ref());
            let scopes: Vec<_> = aliases
                .confirmed()
                .filter_map(user_data_key::cross_library_key_lock_scope)
                .collect();
            lock_udk_scopes_advisory_orm(&tx, &scopes).await?;
            pin_library_key_share(&tx, self.library_id).await?;
            locks::lock_catalog(&tx, &[], &parents, &[], &[]).await?;
            if observed != series_providers(&tx, series_version(self)).await? {
                tx.rollback().await.map_err(orm_err)?;
                continue;
            }
            let (version_id, _, stored_path) =
                insert_synthetic_in_tx(&tx, self, &extracted, &aliases, bindings.clone()).await?;
            tx.commit().await.map_err(orm_err)?;
            return Ok((version_id, stored_path));
        }
        Err(DbError::Conflict(
            "Parent series providers changed while inserting synthetic container".into(),
        ))
    }
}

/// Caller has already pinned the library, provider bindings and parent identities.
pub(super) async fn insert_synthetic_in_tx(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    aliases: &EntityUserDataKeys,
    bindings: Vec<(String, String)>,
) -> DbResult<(i64, i64, Option<String>)> {
    let resolved_parents = resolve_parents(
        tx,
        row.library_id,
        &row.item_type,
        row.parent_id,
        row.series_id,
        row.season_id,
    )
    .await?;
    let content_id = user_data_key::for_insert(tx, &row.item_type, aliases).await?;
    let entity_id =
        MediaEntities::insert(entity_model(row, extracted, &resolved_parents, content_id))
            .exec(tx)
            .await
            .map_err(orm_err)?
            .last_insert_id;
    if !bindings.is_empty() {
        provider_bindings::insert_bindings(tx, entity_id, row.library_id, &row.item_type, bindings)
            .await?;
    }
    let presentation_id =
        Presentations::insert(presentation_model(row, InsertMode::Scan(None), entity_id))
            .exec(tx)
            .await
            .map_err(orm_err)?
            .last_insert_id;
    let (version_id, stored_path) =
        insert_synthetic_version_with_path_guard(tx, row, extracted, presentation_id, entity_id)
            .await?;
    Ok((version_id, entity_id, stored_path))
}

async fn insert_synthetic_version_with_path_guard(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    presentation_id: i64,
    entity_id: i64,
) -> DbResult<(i64, Option<String>)> {
    let Some(requested_path) = row.path.as_deref() else {
        let id = insert_version(
            tx,
            row,
            extracted,
            InsertMode::Scan(None),
            presentation_id,
            entity_id,
        )
        .await?;
        return Ok((id, None));
    };

    for attempt in 0..2 {
        let sp = tx.begin().await.map_err(orm_err)?;
        let version = version_model(
            row,
            extracted,
            presentation_id,
            entity_id,
            row.media_sources.clone(),
        );
        match MediaVersions::insert(version)
            .exec(&sp)
            .await
            .map_err(orm_err)
        {
            Ok(inserted) => {
                sp.commit().await.map_err(orm_err)?;
                return Ok((inserted.last_insert_id, Some(requested_path.to_owned())));
            }
            Err(err) if is_library_path_unique_violation(&err) => {
                sp.rollback().await.map_err(orm_err)?;
                match path_occupant_entity(tx, row.library_id, requested_path).await? {
                    Some(occupant) if occupant != entity_id => {
                        tracing::debug!(
                            library_id = row.library_id,
                            entity_id,
                            occupant_entity_id = occupant,
                            path = requested_path,
                            "Synthetic container path occupied by another entity; inserting without path"
                        );
                        let mut fallback = version_model(
                            row,
                            extracted,
                            presentation_id,
                            entity_id,
                            row.media_sources.clone(),
                        );
                        fallback.path = Set(None);
                        let inserted = MediaVersions::insert(fallback)
                            .exec(tx)
                            .await
                            .map_err(orm_err)?;
                        return Ok((inserted.last_insert_id, None));
                    }
                    None if attempt == 0 => continue,
                    _ => return Err(err),
                }
            }
            Err(err) => {
                sp.rollback().await.map_err(orm_err)?;
                return Err(err);
            }
        }
    }
    Err(DbError::Conflict(
        "Synthetic container path occupation changed repeatedly while inserting".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_parent_error_distinguishes_vanished_parents_from_validation_and_generic_errors() {
        let missing = DbError::MissingParent(42);
        assert_eq!(missing.missing_parent_id(), Some(42));
        assert_eq!(missing.to_string(), "Missing parent 42");
        assert!(!missing.is_retryable_db_error());

        for non_missing in [
            DbError::ValidationError("Parent 42 is outside library 1".into()),
            DbError::ValidationError("Inconsistent TV parents".into()),
            DbError::NotFound("Missing parent 42".into()),
            DbError::NotFound("Item 42 not found".into()),
            DbError::NotFound("Missing parent abc".into()),
            DbError::Conflict("Missing parent 42".into()),
        ] {
            assert_eq!(non_missing.missing_parent_id(), None, "{non_missing:?}");
        }
    }

    #[test]
    fn library_path_unique_violation_matches_only_exact_constraint() {
        assert!(is_library_path_unique_violation_parts(
            Some("23505"),
            Some("media_versions_library_path_unique")
        ));
        for (code, constraint) in [
            (
                Some("23505"),
                Some("media_versions_synthetic_entity_unique"),
            ),
            (Some("23505"), Some("media_entities_guid_key")),
            (Some("23505"), None),
            (Some("23503"), Some("media_versions_library_path_unique")),
            (None, Some("media_versions_library_path_unique")),
        ] {
            assert!(
                !is_library_path_unique_violation_parts(code, constraint),
                "code={code:?} constraint={constraint:?}"
            );
        }
        let unlabeled = DbError::from(crate::test_driver::sqlstate("23505"));
        assert!(!is_library_path_unique_violation(&unlabeled));
    }
}
