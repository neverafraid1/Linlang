use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, ExprTrait, QueryFilter,
    QuerySelect, TransactionTrait,
    sea_query::{Expr, Func, LockType, Query, UpdateStatement},
};

use super::*;
use crate::entities::media_versions::{Column as VerCol, Entity as MediaVersions};
use crate::orm::{orm_db, orm_err};

/// Match the partial GIN index in 003_stream_path_references.sql verbatim.
pub(super) fn stream_path_matches(path: &str) -> Expr {
    Expr::cust_with_values(
        "media_streams @? '$[*].Path' AND
         jsonb_path_query_array(media_streams, 'strict $[*] ? (exists(@.Path)).Path') ? $1",
        [path],
    )
}

async fn has_stream_path_on(db: &impl ConnectionTrait, path: &str) -> DbResult<bool> {
    Ok(MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .filter(stream_path_matches(path))
        .into_tuple::<i64>()
        .one(db)
        .await
        .map_err(orm_err)?
        .is_some())
}

/// The streams column is authoritative, including for subtitles shared across
/// containers and across library roots. Do not rely on the selected version alone.
pub async fn has_stream_path(pool: &PgPool, path: &str) -> DbResult<bool> {
    has_stream_path_on(&orm_db(pool), path).await
}

enum StreamWrite<'a> {
    Edit,
    Probe(Option<&'a crate::models::MediaItemRow>),
}

async fn lock_media_streams(
    tx: &DatabaseTransaction,
    id: i64,
    write: StreamWrite<'_>,
) -> DbResult<Option<(JsonValue, Vec<JsonValue>, i64)>> {
    let query = MediaVersions::find_by_id(id)
        .select_only()
        .column(VerCol::MediaStreams);
    let query = match write {
        StreamWrite::Edit => query
            .column(VerCol::MediaSources)
            .lock(LockType::NoKeyUpdate),
        // Probes replace sources. Skip the wide stored JSON and permit FK
        // ownership checks on a concurrently promoted sibling.
        StreamWrite::Probe(observed) => {
            let mut query = query.column_as(Expr::cust("'[]'::jsonb"), "media_sources");
            if let Some(row) = observed {
                // Resolving the first STRM target and refreshing a signed URL
                // do not change the content revision. Check all three facts
                // under the same lock before merging the observed streams.
                query = query.filter(VerCol::ContentRevision.eq(row.content_revision));
                for (column, value) in [
                    (VerCol::Path, row.path.as_deref()),
                    (VerCol::StrmTarget, row.strm_target.as_deref()),
                ] {
                    query = query.filter(match value {
                        Some(value) => column.eq(value),
                        None => column.is_null(),
                    });
                }
            }
            query.lock(LockType::NoKeyUpdate)
        }
    };
    let current = query
        .column(VerCol::ContentRevision)
        .into_tuple::<(JsonValue, JsonValue, i64)>()
        .one(tx)
        .await
        .map_err(orm_err)?;
    Ok(current.map(|(streams, sources, revision)| {
        let streams = match streams {
            JsonValue::Array(streams) => streams,
            _ => Vec::new(),
        };
        (sources, streams, revision)
    }))
}

fn reserve_subtitle_index(used: &mut HashSet<i64>, last: &mut i64) -> i64 {
    loop {
        *last = last.checked_add(1).unwrap_or(0);
        if used.insert(*last) {
            return *last;
        }
    }
}

/// Probes retain even legacy path-only tracks. This broader preservation
/// rule must never be used to authorize a scanner deletion.
pub(super) fn is_external_subtitle(stream: &JsonValue) -> bool {
    stream
        .get("Type")
        .and_then(JsonValue::as_str)
        .is_some_and(|kind| kind.eq_ignore_ascii_case("Subtitle"))
        && emby_core::media_info::subtitle_is_external(stream) == Some(true)
}

pub fn merge_external_subtitles(probed: &JsonValue, existing: Vec<JsonValue>) -> JsonValue {
    let mut streams = probed.as_array().cloned().unwrap_or_default();
    let mut paths: HashSet<_> = streams
        .iter()
        .filter_map(|s| s.get("Path")?.as_str().map(str::to_owned))
        .collect();
    let mut indices: HashSet<_> = streams
        .iter()
        .filter_map(|s| s.get("Index")?.as_i64())
        .collect();
    let mut last = indices.iter().copied().max().unwrap_or(-1);
    for mut subtitle in existing.into_iter().filter(is_external_subtitle) {
        if let Some(path) = subtitle.get("Path").and_then(JsonValue::as_str)
            && !paths.insert(path.to_owned())
        {
            continue;
        }
        // Preserve a client-visible subtitle index unless the new probe uses it.
        if !subtitle
            .get("Index")
            .and_then(JsonValue::as_i64)
            .is_some_and(|index| indices.insert(index))
        {
            subtitle["Index"] = JsonValue::from(reserve_subtitle_index(&mut indices, &mut last));
        }
        streams.push(subtitle);
    }
    JsonValue::Array(streams)
}

pub(in crate::repo::items) fn sync_source_streams(sources: &mut JsonValue, streams: &JsonValue) {
    if let Some(sources) = sources.as_array_mut() {
        for source in sources.iter_mut().filter_map(JsonValue::as_object_mut) {
            source.insert("MediaStreams".into(), streams.clone());
        }
    }
}

pub fn is_managed_subtitle_path(path: &Path, managed_subtitles_dir: Option<&Path>) -> bool {
    match managed_subtitles_dir {
        Some(dir) => path.starts_with(dir),
        // Legacy callers without a configured data directory must conservatively
        // preserve potential uploads under any subtitles directory.
        None => path.ancestors().any(|parent| parent.ends_with("subtitles")),
    }
}

fn is_managed_subtitle_stream(stream: &JsonValue, managed_subtitles_dir: Option<&Path>) -> bool {
    if stream.get("LinlangManaged").and_then(JsonValue::as_bool) == Some(true) {
        return true;
    }
    let Some(path) = stream
        .get("Path")
        .and_then(JsonValue::as_str)
        .map(Path::new)
    else {
        return false;
    };
    is_managed_subtitle_path(path, managed_subtitles_dir)
}

fn is_scanner_subtitle_stream(stream: &JsonValue, managed_subtitles_dir: Option<&Path>) -> bool {
    stream.get("Type").and_then(JsonValue::as_str) == Some("Subtitle")
        && stream.get("IsExternal").and_then(JsonValue::as_bool) == Some(true)
        && !is_managed_subtitle_stream(stream, managed_subtitles_dir)
}

/// Compare the batch projection before taking a lock, then check the current
/// row again under FOR UPDATE. Uploads and probes can occur between the two.
pub(super) fn existing_external_subtitles_differ(
    existing: &[JsonValue],
    desired: &[JsonValue],
    managed_subtitles_dir: Option<&Path>,
) -> bool {
    let scanner_owned =
        |stream: &JsonValue| is_scanner_subtitle_stream(stream, managed_subtitles_dir);
    let mut missing: HashSet<_> = desired
        .iter()
        .filter(|stream| scanner_owned(stream))
        .filter_map(|stream| stream.get("Path")?.as_str())
        .collect();
    let mut siblings = existing.iter().filter(|stream| scanner_owned(stream));
    if missing.is_empty() {
        return siblings.next().is_some();
    }

    // A sibling may have inherited an index now occupied by a managed or
    // embedded stream. Only the sibling may be reassigned on this scan.
    let mut reserved: HashSet<_> = existing
        .iter()
        .filter(|stream| !scanner_owned(stream))
        .filter_map(|stream| stream.get("Index")?.as_i64())
        .collect();
    for stream in siblings {
        let (Some(path), Some(index)) = (stream["Path"].as_str(), stream["Index"].as_i64()) else {
            return true;
        };
        if !missing.remove(path) || !reserved.insert(index) {
            return true;
        }
    }
    !missing.is_empty()
}

pub(super) fn reconcile_external_subtitle_streams(
    existing: &[JsonValue],
    desired: &[JsonValue],
    managed_subtitles_dir: Option<&Path>,
) -> Option<Vec<JsonValue>> {
    if !existing_external_subtitles_differ(existing, desired, managed_subtitles_dir) {
        return None;
    }

    let mut result = Vec::with_capacity(existing.len());
    let mut previous_indices = HashMap::new();
    for stream in existing {
        if !is_scanner_subtitle_stream(stream, managed_subtitles_dir) {
            result.push(stream.clone());
            continue;
        }
        if let (Some(path), Some(index)) = (stream["Path"].as_str(), stream["Index"].as_i64()) {
            previous_indices.insert(path, index);
        }
    }

    // Reserve embedded and managed indices first, then stable sibling indices.
    let mut used: HashSet<_> = result.iter().filter_map(|s| s["Index"].as_i64()).collect();
    let mut seen = HashSet::new();
    let mut pending = Vec::new();
    for stream in desired
        .iter()
        .filter(|stream| is_scanner_subtitle_stream(stream, managed_subtitles_dir))
    {
        let Some(path) = stream["Path"].as_str().filter(|path| seen.insert(*path)) else {
            continue;
        };
        let Some(index) = previous_indices
            .get(path)
            .copied()
            .filter(|index| used.insert(*index))
        else {
            pending.push(stream.clone());
            continue;
        };
        let mut updated = stream.clone();
        updated["Index"] = JsonValue::from(index);
        result.push(updated);
    }

    let mut last = used.iter().copied().max().unwrap_or(-1);
    for mut stream in pending {
        stream["Index"] = JsonValue::from(reserve_subtitle_index(&mut used, &mut last));
        result.push(stream);
    }
    Some(result)
}

/// Compatibility entry point for callers without a scanner projection.
pub async fn sync_external_subtitles(
    pool: &PgPool,
    version_id: i64,
    desired: &[JsonValue],
) -> DbResult<bool> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let changed = sync_scanner_subtitles(&tx, version_id, desired, None).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(changed)
}

fn stream_update(id: i64, sources: JsonValue, streams: JsonValue) -> UpdateStatement {
    Query::update()
        .table(MediaVersions)
        .value(VerCol::MediaSources, sources)
        .value(VerCol::MediaStreams, streams)
        .value(VerCol::DateModified, Expr::current_timestamp())
        .and_where(VerCol::Id.eq(id))
        .take()
}

async fn save_stream_edit(
    tx: &DatabaseTransaction,
    id: i64,
    mut sources: JsonValue,
    streams: Vec<JsonValue>,
) -> DbResult<()> {
    let streams = JsonValue::Array(streams);
    sync_source_streams(&mut sources, &streams);
    tx.execute(&stream_update(id, sources, streams))
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// Run the edit against the current version row, serialized with probes.
pub async fn edit_media_streams<T, E: From<DbError>>(
    pool: &PgPool,
    observed: &crate::models::MediaItemRow,
    edit: impl FnOnce(&mut Vec<JsonValue>) -> Result<T, E>,
) -> Result<T, E> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let version_id = observed.id;
    let (sources, mut streams, revision) = lock_media_streams(&tx, version_id, StreamWrite::Edit)
        .await?
        .ok_or_else(|| DbError::NotFound(format!("Item {version_id} not found")))?;
    if revision != observed.content_revision {
        return Err(DbError::Conflict("Media content changed during stream edit".into()).into());
    }
    let result = edit(&mut streams)?;
    save_stream_edit(&tx, version_id, sources, streams).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(result)
}

/// Run a stream edit and check whether any of `stream_paths` remain referenced
/// anywhere in `media_versions.media_streams` within the same transaction.
///
/// Checking shared references before commit guarantees that a database error
/// rolls back the stream edit instead of leaving a committed deletion with an
/// unknown on-disk reference state.
pub async fn edit_media_streams_and_check_paths<T, E: From<DbError>>(
    pool: &PgPool,
    observed: &crate::models::MediaItemRow,
    stream_paths: &[&str],
    edit: impl FnOnce(&mut Vec<JsonValue>) -> Result<T, E>,
) -> Result<(T, bool), E> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let version_id = observed.id;
    let (sources, mut streams, revision) = lock_media_streams(&tx, version_id, StreamWrite::Edit)
        .await?
        .ok_or_else(|| DbError::NotFound(format!("Item {version_id} not found")))?;
    if revision != observed.content_revision {
        return Err(DbError::Conflict("Media content changed during stream edit".into()).into());
    }
    let result = edit(&mut streams)?;
    save_stream_edit(&tx, version_id, sources, streams).await?;
    let mut still_referenced = false;
    for path in stream_paths {
        if has_stream_path_on(&tx, path).await? {
            still_referenced = true;
            break;
        }
    }
    tx.commit().await.map_err(orm_err)?;
    Ok((result, still_referenced))
}

pub(super) async fn sync_scanner_subtitles(
    tx: &DatabaseTransaction,
    version_id: i64,
    desired: &[JsonValue],
    managed_subtitles_dir: Option<&Path>,
) -> DbResult<bool> {
    let Some((sources, existing, _)) =
        lock_media_streams(tx, version_id, StreamWrite::Edit).await?
    else {
        return Ok(false);
    };
    let Some(updated_streams) =
        reconcile_external_subtitle_streams(&existing, desired, managed_subtitles_dir)
    else {
        return Ok(false);
    };
    save_stream_edit(tx, version_id, sources, updated_streams).await?;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
pub async fn update_media_info(
    pool: &PgPool,
    id: i64,
    media_sources: &JsonValue,
    media_streams: &JsonValue,
    video_codec: Option<&str>,
    audio_codec: Option<&str>,
    width: Option<i32>,
    height: Option<i32>,
    average_frame_rate: Option<f32>,
    container: Option<&str>,
    size: Option<i64>,
    run_time_ticks: Option<i64>,
) -> DbResult<()> {
    write_media_info(
        pool,
        id,
        None,
        &emby_core::media_info::ProbedMediaFields {
            media_sources: media_sources.clone(),
            media_streams: media_streams.clone(),
            video_codec: video_codec.map(str::to_owned),
            audio_codec: audio_codec.map(str::to_owned),
            width,
            height,
            frame_rate: average_frame_rate,
            container: container.map(str::to_owned),
            size,
            run_time_ticks,
            bitrate: None,
            has_av_stream: false,
        },
    )
    .await?;
    Ok(())
}

/// Apply only facts obtained for the current content. The primary item and its
/// playable version are locked in the same order as moves and deletions.
pub async fn persist_probed_media(
    pool: &PgPool,
    observed: &crate::models::MediaItemRow,
    fields: &emby_core::media_info::ProbedMediaFields,
) -> DbResult<bool> {
    write_media_info(pool, observed.id, Some(observed), fields).await
}

async fn write_media_info(
    pool: &PgPool,
    id: i64,
    observed: Option<&crate::models::MediaItemRow>,
    fields: &emby_core::media_info::ProbedMediaFields,
) -> DbResult<bool> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_item_for_edit(&tx, id).await?;
    let mut update = Query::update();
    update.table(MediaVersions).and_where(VerCol::Id.eq(id));
    if !set_media_info(&tx, id, &mut update, fields, observed).await? {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(false);
    }
    require_changed_fields(&mut update);
    update.value(VerCol::DateModified, Expr::current_timestamp());
    tx.execute(&update).await.map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    // An identical, current probe may still need to publish its sidecar.
    Ok(true)
}

pub(super) async fn set_media_info(
    tx: &DatabaseTransaction,
    id: i64,
    update: &mut UpdateStatement,
    fields: &emby_core::media_info::ProbedMediaFields,
    observed: Option<&crate::models::MediaItemRow>,
) -> DbResult<bool> {
    let Some((_, existing, _)) = lock_media_streams(tx, id, StreamWrite::Probe(observed)).await?
    else {
        return if observed.is_some() {
            Ok(false)
        } else {
            Err(DbError::NotFound(format!("Item {id} not found")))
        };
    };
    let merged = merge_external_subtitles(&fields.media_streams, existing);
    let mut sources = fields.media_sources.clone();
    if merged != fields.media_streams {
        sync_source_streams(&mut sources, &merged);
    }
    update
        .value(VerCol::MediaSources, sources)
        .value(VerCol::MediaStreams, merged);
    update
        .value(VerCol::VideoCodec, fields.video_codec.as_deref())
        .value(VerCol::AudioCodec, fields.audio_codec.as_deref())
        .value(VerCol::Width, fields.width)
        .value(VerCol::Height, fields.height)
        .value(VerCol::AverageFrameRate, fields.frame_rate)
        .value(VerCol::Container, fields.container.as_deref())
        .value(VerCol::RunTimeTicks, fields.run_time_ticks);
    // A probe with no byte count cannot erase the scanner's size observation.
    if let Some(size) = fields.size.filter(|size| *size > 0) {
        update.value(VerCol::Size, size);
    }
    Ok(true)
}

/// Clear stored technical media info on a physical version (e.g. when a local
/// media file is replaced in-place with a different file size) so subsequent
/// scan or on-demand playback re-probes fresh codecs, dimensions, and streams.
pub async fn invalidate_media_info_for_version(pool: &PgPool, id: i64) -> DbResult<()> {
    replace_media_content(pool, id, None).await
}

/// Replace the target and invalidate facts about the old asset in one write.
/// A failed update leaves the old target in place for the next scan to retry.
pub async fn replace_media_content(
    pool: &PgPool,
    id: i64,
    new_target: Option<&str>,
) -> DbResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    lock_item_for_edit(&tx, id).await?;
    replace_media_content_tx(&tx, id, new_target, None).await?;
    tx.commit().await.map_err(orm_err)
}

pub(super) async fn replace_media_content_tx(
    tx: &DatabaseTransaction,
    id: i64,
    new_target: Option<&str>,
    replacement_size: Option<i64>,
) -> DbResult<()> {
    let (_, mut streams, _) = lock_media_streams(tx, id, StreamWrite::Probe(None))
        .await?
        .ok_or_else(|| DbError::NotFound(format!("Item {id} not found")))?;
    streams.retain(is_external_subtitle);
    let extra_data: Expr = Func::coalesce([
        Expr::col(VerCol::ExtraData),
        Expr::val(serde_json::json!({})),
    ])
    .into();
    let mut update = stream_update(id, serde_json::json!([]), JsonValue::Array(streams));
    update
        .value(
            VerCol::ContentRevision,
            Expr::col(VerCol::ContentRevision).add(1_i64),
        )
        // Chapter offsets and skip markers describe the old cut. Signed URL
        // rotation and an ordinary reprobe do not enter this replacement path.
        .value(VerCol::Chapters, serde_json::json!([]))
        .value(VerCol::IntroStartTicks, None::<i64>)
        .value(VerCol::IntroEndTicks, None::<i64>)
        .value(VerCol::CreditsStartTicks, None::<i64>)
        .value(VerCol::VideoCodec, None::<String>)
        .value(VerCol::AudioCodec, None::<String>)
        .value(VerCol::Width, None::<i32>)
        .value(VerCol::Height, None::<i32>)
        .value(VerCol::AverageFrameRate, None::<f32>)
        .value(VerCol::Container, None::<String>)
        .value(VerCol::Size, replacement_size)
        .value(VerCol::RunTimeTicks, None::<i64>)
        .value(
            VerCol::ExtraData,
            extra_data
                .sub(Expr::val("archive_spec").cast_as("text"))
                .sub(Expr::val("ChaptersProbedEmpty").cast_as("text"))
                .sub(Expr::val("SourceTypeSwitched").cast_as("text")),
        )
        // Explicitly clear `strm_target = NULL` when replacing with or switching
        // to a local source (`new_target == None`) so stale STRM URLs never survive.
        .value(VerCol::StrmTarget, new_target);
    tx.execute(&update).await.map_err(orm_err)?;
    Ok(())
}

/// A signed URL refresh changes only the typed target. Source JSON is a
/// probe snapshot, never the authority for a STRM item's current path.
pub async fn update_strm_target(pool: &PgPool, id: i64, strm_target: &str) -> DbResult<()> {
    update_strm_target_on(&orm_db(pool), id, strm_target).await
}

pub(super) async fn update_strm_target_on(
    db: &impl ConnectionTrait,
    id: i64,
    strm_target: &str,
) -> DbResult<()> {
    let update = Query::update()
        .table(MediaVersions)
        .value(VerCol::StrmTarget, strm_target)
        .value(VerCol::DateModified, Expr::current_timestamp())
        .and_where(VerCol::Id.eq(id))
        .take();
    let result = db.execute(&update).await.map_err(orm_err)?;
    if result.rows_affected() == 0 {
        return Err(DbError::NotFound(format!("Item {id} not found")));
    }
    Ok(())
}
