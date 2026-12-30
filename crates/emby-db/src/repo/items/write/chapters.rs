use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect,
    TransactionTrait,
    sea_query::{Expr, Func, LockType, Query, UpdateStatement, extension::postgres::PgExpr},
};

use super::{DbResult, JsonValue, PgPool};
use crate::{
    entities::media_versions::{Column as VerCol, Entity as MediaVersions},
    orm::{orm_db, orm_err},
};

pub(super) fn extract_skip_marker_ticks(
    chapters: &JsonValue,
) -> (Option<i64>, Option<i64>, Option<i64>) {
    let Some(entries) = chapters.as_array() else {
        return (None, None, None);
    };
    let mut intro_start: Option<i64> = None;
    let mut intro_end: Option<i64> = None;
    let mut credits_start: Option<i64> = None;
    for entry in entries {
        let Some(marker_type) = entry.get("MarkerType").and_then(JsonValue::as_str) else {
            continue;
        };
        let ticks = entry.get("StartPositionTicks").and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        });
        let Some(ticks) = ticks.filter(|t| *t >= 0) else {
            continue;
        };
        if marker_type.eq_ignore_ascii_case("IntroStart") {
            intro_start = Some(intro_start.map_or(ticks, |cur| cur.min(ticks)));
        } else if marker_type.eq_ignore_ascii_case("IntroEnd") {
            intro_end = Some(intro_end.map_or(ticks, |cur| cur.min(ticks)));
        } else if marker_type.eq_ignore_ascii_case("CreditsStart") {
            credits_start = Some(credits_start.map_or(ticks, |cur| cur.min(ticks)));
        }
    }
    (intro_start, intro_end, credits_start)
}

/// Replace chapter/marker information already extracted by another trusted
/// media server. This deliberately updates the physical version rather than
/// shared work metadata because chapter offsets may differ between versions,
/// while keeping typed skip-marker columns synchronized for indexed lookups.
pub async fn update_chapters(pool: &PgPool, id: i64, chapters: &JsonValue) -> DbResult<()> {
    let update = chapter_update(id, chapters.clone(), extract_skip_marker_ticks(chapters));
    orm_db(pool).execute(&update).await.map_err(orm_err)?;
    Ok(())
}

fn chapter_update(
    id: i64,
    chapters: JsonValue,
    markers: (Option<i64>, Option<i64>, Option<i64>),
) -> UpdateStatement {
    let mut update = Query::update();
    update.table(MediaVersions).and_where(VerCol::Id.eq(id));
    set_chapters(&mut update, chapters, markers);
    super::require_changed_fields(&mut update);
    update.value(VerCol::DateModified, Expr::current_timestamp());
    update
}

pub(super) fn set_chapters(
    update: &mut UpdateStatement,
    chapters: JsonValue,
    (intro_start, intro_end, credits_start): (Option<i64>, Option<i64>, Option<i64>),
) {
    update
        .value(VerCol::Chapters, chapters)
        .value(VerCol::IntroStartTicks, intro_start)
        .value(VerCol::IntroEndTicks, intro_end)
        .value(VerCol::CreditsStartTicks, credits_start);
}

// Serialize read-modify-write merges while allowing concurrent FK checks.
async fn lock_chapters(
    tx: &DatabaseTransaction,
    id: i64,
    content_revision: i64,
) -> DbResult<Option<Vec<JsonValue>>> {
    let value = MediaVersions::find_by_id(id)
        .filter(VerCol::ContentRevision.eq(content_revision))
        .select_only()
        .column(VerCol::Chapters)
        .lock(LockType::NoKeyUpdate)
        .into_tuple::<JsonValue>()
        .one(tx)
        .await
        .map_err(orm_err)?;
    match value {
        None => Ok(None),
        Some(JsonValue::Null) => Ok(Some(Vec::new())),
        Some(JsonValue::Array(entries)) => Ok(Some(entries)),
        Some(_) => Err(crate::error::DbError::InternalError(format!(
            "Corrupt chapters JSONB for item {id}; aborting chapter update"
        ))),
    }
}

fn version_extra_data() -> Expr {
    Func::coalesce([
        Expr::col(VerCol::ExtraData),
        Expr::val(serde_json::json!({})),
    ])
    .into()
}

pub(super) fn is_skip_marker_entry(entry: &JsonValue) -> bool {
    entry
        .get("MarkerType")
        .and_then(JsonValue::as_str)
        .is_some_and(|marker_type| {
            marker_type.eq_ignore_ascii_case("IntroStart")
                || marker_type.eq_ignore_ascii_case("IntroEnd")
                || marker_type.eq_ignore_ascii_case("CreditsStart")
        })
}

fn normalize_chapter_entries(entries: &mut [JsonValue]) -> DbResult<()> {
    emby_core::media_info::normalize_chapter_ticks(entries)
        .map_err(|error| crate::DbError::InternalError(error.into()))?;
    entries.sort_by_key(|entry| {
        entry
            .get("StartPositionTicks")
            .and_then(JsonValue::as_i64)
            .unwrap_or(0)
    });
    for (index, entry) in entries.iter_mut().enumerate() {
        if let Some(obj) = entry.as_object_mut() {
            obj.insert("ChapterIndex".into(), serde_json::json!(index as i32));
        }
    }
    Ok(())
}

/// Atomically replace ordinary `Chapter` entries (including `ImagePath`) on a
/// physical version while preserving existing `IntroStart` / `IntroEnd` /
/// `CreditsStart` skip markers. Discard results if the source changed during extraction.
pub async fn merge_chapter_images(
    pool: &PgPool,
    id: i64,
    content_revision: i64,
    chapter_entries: &[JsonValue],
) -> DbResult<bool> {
    use sea_orm::ExprTrait;

    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let Some(mut merged) = lock_chapters(&tx, id, content_revision).await? else {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(false);
    };

    merged.retain(is_skip_marker_entry);
    merged.extend(chapter_entries.iter().cloned());
    normalize_chapter_entries(&mut merged)?;

    let mut update = Query::update();
    update
        .table(MediaVersions)
        .value(VerCol::Chapters, JsonValue::Array(merged))
        .value(
            VerCol::ExtraData,
            version_extra_data().sub(Expr::val("ChaptersProbedEmpty").cast_as("text")),
        )
        .and_where(VerCol::Id.eq(id));
    super::require_changed_fields(&mut update);
    update.value(VerCol::DateModified, Expr::current_timestamp());
    let changed = tx.execute(&update).await.map_err(orm_err)?.rows_affected() != 0;
    tx.commit().await.map_err(orm_err)?;
    Ok(changed)
}

#[cfg(test)]
#[test]
fn legacy_chapter_text_offsets_sort_with_numeric_markers() {
    let mut entries = [
        serde_json::json!({"StartPositionTicks":"100","MarkerType":"CreditsStart"}),
        serde_json::json!({"StartPositionTicks":12,"MarkerType":"Chapter"}),
    ];
    normalize_chapter_entries(&mut entries).unwrap();
    assert_eq!(entries[0]["StartPositionTicks"], 12);
    assert_eq!(entries[1]["StartPositionTicks"], 100);
    assert_eq!(entries[1]["ChapterIndex"], 1);
    entries[0]["StartPositionTicks"] = serde_json::json!("invalid");
    assert!(normalize_chapter_entries(&mut entries).is_err());
}

/// Record that chapter extraction already ran for this physical version and
/// found no embedded chapters, so scheduled preview sweeps do not repeatedly
/// spawn FFmpeg on chapterless videos until the file itself changes.
pub async fn mark_chapters_probed_empty(
    pool: &PgPool,
    id: i64,
    content_revision: i64,
) -> DbResult<()> {
    let mut update = Query::update();
    update
        .table(MediaVersions)
        .value(
            VerCol::ExtraData,
            version_extra_data().concatenate(serde_json::json!({"ChaptersProbedEmpty": true})),
        )
        .and_where(VerCol::Id.eq(id))
        .and_where(VerCol::ContentRevision.eq(content_revision));
    super::require_changed_fields(&mut update);
    update.value(VerCol::DateModified, Expr::current_timestamp());
    orm_db(pool).execute(&update).await.map_err(orm_err)?;
    Ok(())
}

/// Atomically merge detected intro/credits markers into the version's chapters
/// and typed tick columns without dropping chapter images or copying entity data.
pub async fn merge_intro_markers(
    pool: &PgPool,
    id: i64,
    content_revision: i64,
    intro: Option<(i64, i64)>,
    credits_start: Option<i64>,
) -> DbResult<bool> {
    let valid_intro = intro.filter(|(start, end)| end > start);
    if valid_intro.is_none() && credits_start.is_none() {
        return Ok(false);
    }

    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let Some(mut chapters) = lock_chapters(&tx, id, content_revision).await? else {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(false);
    };

    // Each detector is independent. A missing result is not an instruction
    // to erase a previously detected or imported marker of the other kind.
    chapters.retain(|entry| {
        let Some(kind) = entry.get("MarkerType").and_then(JsonValue::as_str) else {
            return true;
        };
        if kind.eq_ignore_ascii_case("CreditsStart") {
            return credits_start.is_none();
        }
        valid_intro.is_none()
            || !(kind.eq_ignore_ascii_case("IntroStart") || kind.eq_ignore_ascii_case("IntroEnd"))
    });

    if let Some((start, end)) = valid_intro {
        chapters.push(serde_json::json!({
            "StartPositionTicks": start,
            "Name": "IntroStart",
            "MarkerType": "IntroStart",
        }));
        chapters.push(serde_json::json!({
            "StartPositionTicks": end,
            "Name": "IntroEnd",
            "MarkerType": "IntroEnd",
        }));
    }
    if let Some(start) = credits_start {
        chapters.push(serde_json::json!({
            "StartPositionTicks": start,
            "Name": "CreditsStart",
            "MarkerType": "CreditsStart",
        }));
    }
    normalize_chapter_entries(&mut chapters)?;

    let chapters = JsonValue::Array(chapters);
    let markers = extract_skip_marker_ticks(&chapters);
    let update = chapter_update(id, chapters, markers);
    let changed = tx.execute(&update).await.map_err(orm_err)?.rows_affected() != 0;
    tx.commit().await.map_err(orm_err)?;
    Ok(changed)
}
