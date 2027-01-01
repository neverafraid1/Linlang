//! Archive-only entry point for the existing insertion primitives. The caller
//! owns the transaction through complete_arrival_job_in_tx.
use super::super::{MediaItemInsert, extract_insert_fields};
use super::*;
use crate::repo::user_data_key::{cross_library_key_lock_scope, lock_udk_scopes_advisory_orm};

pub struct Arrival {
    pub identity: IncumbentLookupQuery,
    pub expected_entity: Option<i64>,
    pub row: MediaItemInsert,
    pub hierarchy: Option<(MediaItemInsert, MediaItemInsert)>,
    pub media: ProbedMediaFields,
    pub archive_spec: Value,
}

async fn insert_row(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    entity: Option<i64>,
) -> DbResult<(i64, i64)> {
    let extracted = extract_insert_fields(row);
    let mode = insertion::InsertMode::Scan(None);
    if let Some(entity) = entity {
        return Ok((
            insertion::insert_singleton(tx, row, &extracted, mode, entity).await?,
            entity,
        ));
    }
    let series = insertion::series_providers(tx, row.series_id).await?;
    let keys = insertion::insert_keys(row, &row.provider_ids, series.as_ref());
    if row.is_synthetic {
        let bindings = provider_pairs(&row.provider_ids)?;
        let (version, entity, _) =
            insertion::insert_synthetic_in_tx(tx, row, &extracted, &keys, bindings).await?;
        return Ok((version, entity));
    }
    insertion::insert_new_entity(tx, row, &extracted, &row.provider_ids, &keys, mode).await
}

async fn container(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    entity: Option<i64>,
) -> DbResult<(i64, i64)> {
    let mut query = Query::select();
    query
        .column((MediaVersions, VerCol::Id))
        .column(VerCol::EntityId)
        .from(MediaVersions)
        .inner_join(
            MediaEntities,
            Expr::col(VerCol::EntityId).equals((MediaEntities, EntCol::Id)),
        )
        .and_where(VerCol::IsSynthetic.eq(true))
        .and_where(Expr::col((MediaVersions, VerCol::LibraryId)).eq(row.library_id))
        .and_where(EntCol::Type.eq(row.item_type.as_str()));
    if let Some(entity) = entity {
        if row.item_type == "Series" {
            query.and_where(VerCol::EntityId.eq(entity));
        } else {
            query
                .and_where(EntCol::TvParentId.eq(entity))
                .and_where(EntCol::IndexNumber.eq(row.index_number));
        }
        let matches: Vec<(i64, i64)> = fetch_values(tx, &query).await?;
        match matches.as_slice() {
            [pair] => return Ok(*pair),
            [] if row.item_type == "Season" => {}
            _ => return Err(target_changed()),
        }
    }
    insert_row(tx, row, None).await
}

async fn exact_entity(
    tx: &DatabaseTransaction,
    input: &Arrival,
    owner: Option<i64>,
) -> DbResult<Option<i64>> {
    let Some(owner) = owner else { return Ok(None) };
    let mut query = incumbent_query(input.row.library_id, owner, &input.identity);
    query
        .column(VerCol::EntityId)
        .columns([EntCol::IndexNumber, EntCol::IndexNumberEnd].map(|c| (MediaEntities, c)));
    let matches: Vec<(i64, Option<i32>, Option<i32>)> = fetch_values(tx, &query).await?;
    let mut found = None;
    for (id, start, end) in matches {
        if !input.identity.is_exact(start, end) || found.is_some_and(|old| old != id) {
            return Err(target_changed());
        }
        found = Some(id);
    }
    Ok(found)
}

async fn pin_destination(tx: &DatabaseTransaction, input: &Arrival) -> DbResult<Option<i64>> {
    let kind = input.identity.owner_type();
    let library = input.row.library_id;
    let ids = input.identity.identities()?;
    locks::lock_provider_identities(tx, library, kind, &ids).await?;
    let series = input.hierarchy.as_ref().map(|(show, _)| &show.provider_ids);
    let mut scopes = Vec::new();
    for row in std::iter::once(&input.row).chain(input.hierarchy.iter().flat_map(|(s, t)| [s, t])) {
        let keys = insertion::insert_keys(row, &row.provider_ids, series);
        scopes.extend(keys.confirmed().filter_map(cross_library_key_lock_scope));
    }
    lock_udk_scopes_advisory_orm(tx, &scopes).await?;
    locks::pin_library_key_share(tx, library).await?;
    let owner = resolve_owner(tx, library, kind, &ids).await?;
    let entities: Vec<_> = owner.into_iter().chain(input.expected_entity).collect();
    locks::lock_entities_ordered(tx, &entities).await?;
    if resolve_owner(tx, library, kind, &ids).await? != owner
        || exact_entity(tx, input, owner).await? != input.expected_entity
    {
        return Err(target_changed());
    }
    Ok(owner)
}

pub async fn insert_arrival_in_tx(
    tx: &DbTransaction,
    mut input: Arrival,
) -> DbResult<(i64, i64, i64)> {
    let tx = tx.conn();
    let owner = pin_destination(tx, &input).await?;
    let row = &mut input.row;
    let path = row.path.clone().ok_or_else(target_changed)?;
    if !valid_archive_spec(&input.archive_spec)
        || !valid_library_path(Path::new(&path))
        || row.is_synthetic
    {
        return Err(target_changed());
    }
    match (&input.identity, input.hierarchy) {
        (IncumbentLookupQuery::Movie { provider_ids }, None)
            if row.item_type == "Movie" && provider_ids == &row.provider_ids => {}
        (
            IncumbentLookupQuery::Episode {
                series_provider_ids,
                season_number,
                ..
            },
            Some((show, mut season)),
        ) if show.library_id == row.library_id
            && season.library_id == row.library_id
            && show.item_type == "Series"
            && season.item_type == "Season"
            && show.is_synthetic
            && season.is_synthetic
            && row.item_type == "Episode"
            && show.provider_ids == *series_provider_ids
            && season.index_number == Some(*season_number)
            && row.parent_index_number == Some(*season_number)
            && input
                .identity
                .is_exact(row.index_number, row.index_number_end) =>
        {
            let (series, entity) = container(tx, &show, owner).await?;
            season.series_id = Some(series);
            season.parent_id = Some(series);
            let (id, _) = container(tx, &season, Some(entity)).await?;
            row.series_id = Some(series);
            row.season_id = Some(id);
            row.parent_id = Some(id);
        }
        _ => return Err(target_changed()),
    }
    let media = &mut input.media;
    row.size = media.size;
    row.run_time_ticks = media.run_time_ticks;
    row.video_codec = media.video_codec.clone();
    row.audio_codec = media.audio_codec.clone();
    row.width = media.width;
    row.height = media.height;
    row.average_frame_rate = media.frame_rate;
    row.container = media.container.clone();
    row.media_streams = media.media_streams.clone();
    let (id, entity) = insert_row(tx, row, input.expected_entity).await?;
    prepare_sources(media, id, &path)?;
    let update = Query::update()
        .table(MediaVersions)
        .value(VerCol::MediaSources, media.media_sources.clone())
        .value(
            VerCol::ExtraData,
            serde_json::json!({"archive_spec":input.archive_spec}),
        )
        .and_where(VerCol::Id.eq(id))
        .returning_col(VerCol::ContentRevision)
        .take();
    let revision = tx
        .query_one(&update)
        .await?
        .ok_or_else(target_changed)?
        .try_get_by_index(0)?;
    Ok((id, entity, revision))
}
