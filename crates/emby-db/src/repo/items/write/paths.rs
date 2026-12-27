use std::collections::{HashMap, HashSet};
use std::path::Path;

use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend,
    DerivePartialModel, EntityTrait, ExprTrait, QueryFilter, QueryOrder, QuerySelect, Statement,
    TransactionTrait,
    sea_query::{Expr, LikeExpr, LockType},
};

use super::{AppError, AppResult, JsonValue, PgPool, Uuid};
use crate::{
    entities::{
        libraries::{Column as LibCol, Entity as Libraries},
        media_presentations::{Column as PresCol, Entity as MediaPresentations},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        metadata_scrape_queue::{Column as QueueCol, Entity as MetadataScrapeQueue},
    },
    orm::{col_eq_any, col_in_scope, col_ne_all, orm_db, orm_err},
    repo::{directory_like_pattern, locks},
};

const RENAME_BATCH_SIZE: usize = 256;

/// Result of an in-place same-library path migration for a renamed file or directory.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RenamedPathOutcome {
    pub migrated_count: usize,
    pub affected_ids: Vec<i64>,
    pub conflicted: bool,
}

impl RenamedPathOutcome {
    fn conflict() -> Self {
        Self {
            conflicted: true,
            ..Default::default()
        }
    }
}

#[derive(Clone, Copy)]
enum Rename<'a> {
    File { old: &'a str, new: &'a str },
    Directory { old: &'a str, new: &'a str },
}

impl Rename<'_> {
    fn rewrite(self, path: &str) -> Option<String> {
        match self {
            Self::File { old, new } => (path == old).then(|| new.to_owned()),
            Self::Directory { old, new } => rewrite_directory_child_path(path, old, new),
        }
    }

    fn rewrite_json_path(self, value: &mut JsonValue) {
        if let JsonValue::String(path) = value
            && let Some(updated) = self.rewrite(path)
        {
            *path = updated;
        }
    }

    fn rewrite_subtitles(self, streams: &mut JsonValue) {
        if let Some(streams) = streams.as_array_mut() {
            for stream in streams {
                if stream
                    .get("Type")
                    .and_then(JsonValue::as_str)
                    .is_some_and(|kind| kind.eq_ignore_ascii_case("Subtitle"))
                    && stream.get("IsExternal").and_then(JsonValue::as_bool) != Some(false)
                    && let Some(path) = stream.get_mut("Path")
                {
                    self.rewrite_json_path(path);
                }
            }
        }
    }

    fn rewrite_sources(self, sources: &mut JsonValue) {
        if let Some(sources) = sources.as_array_mut() {
            for source in sources {
                if let Some(path) = source.get_mut("Path") {
                    self.rewrite_json_path(path);
                }
                if let Some(streams) = source.get_mut("MediaStreams") {
                    self.rewrite_subtitles(streams);
                }
            }
        }
    }
}

pub(crate) fn rewrite_directory_child_path(
    current: &str,
    old_dir: &str,
    new_dir: &str,
) -> Option<String> {
    let old_trimmed = old_dir.trim_end_matches('/');
    let new_trimmed = new_dir.trim_end_matches('/');
    if current == old_trimmed || current == old_dir {
        return Some(new_trimmed.to_string());
    }
    let old_prefix = if old_trimmed.is_empty() {
        "/".to_string()
    } else {
        format!("{old_trimmed}/")
    };
    let suffix = current.strip_prefix(&old_prefix)?;
    if new_trimmed.is_empty() {
        Some(format!("/{suffix}"))
    } else {
        Some(format!("{new_trimmed}/{suffix}"))
    }
}

/// Update a single renamed media file's path in place, preserving its identity
/// and the user state associated with it.
pub async fn migrate_renamed_file_path(
    pool: &PgPool,
    library_id: i64,
    old_path: &str,
    new_path: &str,
) -> AppResult<RenamedPathOutcome> {
    if old_path == new_path {
        return Ok(RenamedPathOutcome::default());
    }
    let rename = Rename::File {
        old: old_path,
        new: new_path,
    };
    run_rename(&orm_db(pool), library_id, rename).await
}

/// Batch-update paths at or beneath the old directory within one library.
pub async fn migrate_renamed_directory_paths(
    pool: &PgPool,
    library_id: i64,
    old_dir: &str,
    new_dir: &str,
) -> AppResult<RenamedPathOutcome> {
    let old = old_dir.trim_end_matches('/');
    let new = new_dir.trim_end_matches('/');
    if old.is_empty() || new.is_empty() || old == new {
        return Ok(RenamedPathOutcome::default());
    }
    run_rename(&orm_db(pool), library_id, Rename::Directory { old, new }).await
}

async fn run_rename(
    db: &DatabaseConnection,
    library_id: i64,
    rename: Rename<'_>,
) -> AppResult<RenamedPathOutcome> {
    let tx = db.begin().await.map_err(orm_err)?;
    let outcome = apply_rename(&tx, library_id, rename).await?;
    if outcome.conflicted {
        tx.rollback().await.map_err(orm_err)?;
    } else {
        tx.commit().await.map_err(orm_err)?;
    }
    Ok(outcome)
}

fn in_directory(col: impl ColumnTrait, dir: &str) -> Condition {
    let pattern = LikeExpr::new(directory_like_pattern(dir)).escape('\\');
    Condition::all().add(col.is_not_null()).add(
        Condition::any()
            .add(col.eq(dir))
            .add(Expr::col(col.as_column_ref()).like(pattern)),
    )
}

#[derive(DerivePartialModel)]
#[sea_orm(entity = "MediaVersions")]
struct VersionPathQueryRow {
    id: i64,
    path: Option<String>,
    source_group: Option<String>,
}

async fn apply_rename(
    tx: &DatabaseTransaction,
    library_id: i64,
    rename: Rename<'_>,
) -> AppResult<RenamedPathOutcome> {
    // Pin the library before taking version and presentation locks so a
    // cascading library deletion cannot pass us in the opposite order.
    if !locks::lock_id_exists(tx, Libraries, LibCol::Id, library_id, LockType::KeyShare).await? {
        return Ok(RenamedPathOutcome::default());
    }

    let candidates = match rename {
        Rename::File { old, .. } => Condition::all().add(VerCol::Path.eq(old)),
        Rename::Directory { old, .. } => Condition::any()
            .add(in_directory(VerCol::Path, old))
            .add(in_directory(VerCol::SourceGroup, old)),
    };
    // Allow a batch enqueue holding a queue row to take KEY SHARE on
    // another version for its foreign key check.
    let versions = MediaVersions::find()
        .filter(VerCol::LibraryId.eq(library_id))
        .filter(candidates)
        .order_by_asc(VerCol::Id)
        .lock(LockType::NoKeyUpdate)
        .into_partial_model::<VersionPathQueryRow>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    if versions.is_empty() {
        return Ok(RenamedPathOutcome::default());
    }

    let mut affected_ids = Vec::new();
    let mut old_paths = HashSet::new();
    let mut new_paths = HashSet::new();
    for version in &versions {
        if let Some(old) = version.path.as_deref()
            && let Some(new) = rename.rewrite(old)
        {
            if !new_paths.insert(new) {
                return Ok(RenamedPathOutcome::conflict());
            }
            old_paths.insert(old);
            affected_ids.push(version.id);
        }
    }
    if !affected_ids.is_empty() {
        let overlap = new_paths
            .iter()
            .any(|path| old_paths.contains(path.as_str()));
        let conflict = MediaVersions::find()
            .select_only()
            .column(VerCol::Id)
            .filter(VerCol::LibraryId.eq(library_id))
            .filter(col_eq_any(
                VerCol::Path,
                new_paths.into_iter().collect::<Vec<_>>(),
            ))
            .filter(col_ne_all(VerCol::Id, affected_ids.clone()))
            .into_tuple::<i64>()
            .one(tx)
            .await
            .map_err(orm_err)?;
        if conflict.is_some() {
            return Ok(RenamedPathOutcome::conflict());
        }
        if overlap {
            // Release every overlapping path before writing the first chunk.
            // arch-guard: allow-raw-sql(Stage all overlapping unique paths with one PostgreSQL array update)
            let stage = Statement::from_sql_and_values(
                DbBackend::Postgres,
                "UPDATE media_versions SET path = 'rename:' || $1::text || ':' || id::text
                  WHERE id = ANY($2::bigint[])",
                [
                    Uuid::new_v4().to_string().into(),
                    affected_ids.clone().into(),
                ],
            );
            tx.execute_raw(stage).await.map_err(orm_err)?;
        }
    }

    for batch in versions.chunks(RENAME_BATCH_SIZE) {
        if let Err(err) = update_renamed_versions(tx, batch, rename).await {
            // A concurrent insert can claim a target after the preflight check.
            if err.sqlstate_code().as_deref() == Some("23505") {
                return Ok(RenamedPathOutcome::conflict());
            }
            return Err(err);
        }
    }
    if let Rename::Directory { old, new } = rename {
        rename_presentations(tx, library_id, old, new).await?;
    }
    if !affected_ids.is_empty() {
        rename_queued_paths(tx, library_id, &affected_ids, rename).await?;
    }
    Ok(RenamedPathOutcome {
        migrated_count: affected_ids.len(),
        affected_ids,
        conflicted: false,
    })
}

async fn update_renamed_versions(
    tx: &DatabaseTransaction,
    versions: &[VersionPathQueryRow],
    rename: Rename<'_>,
) -> AppResult<()> {
    // Keep the original paths from the lock pass even if staged. Read wide
    // JSON only for files whose paths change, never for group-only matches.
    let mut changes = Vec::with_capacity(versions.len());
    let mut path_rows = HashMap::new();
    for version in versions {
        let path = version.path.as_deref().and_then(|p| rename.rewrite(p));
        let group = match rename {
            Rename::File { .. } => None,
            Rename::Directory { .. } => version
                .source_group
                .as_deref()
                .and_then(|g| rename.rewrite(g)),
        };
        if path.is_some() {
            path_rows.insert(version.id, changes.len());
        }
        changes.push(serde_json::json!({"id": version.id, "path": path, "source_group": group}));
    }
    if !path_rows.is_empty() {
        let media = MediaVersions::find()
            .select_only()
            .columns([VerCol::Id, VerCol::MediaSources, VerCol::MediaStreams])
            .filter(col_in_scope(VerCol::Id, path_rows.keys().copied()))
            .into_tuple::<(i64, JsonValue, JsonValue)>()
            .all(tx)
            .await
            .map_err(orm_err)?;
        for (id, mut sources, mut streams) in media {
            rename.rewrite_sources(&mut sources);
            rename.rewrite_subtitles(&mut streams);
            let change = &mut changes[path_rows[&id]];
            change["media_sources"] = sources;
            change["media_streams"] = streams;
        }
    }
    let extension = match rename {
        Rename::File { new, .. } => Path::new(new)
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase),
        Rename::Directory { .. } => None,
    };
    // arch-guard: allow-raw-sql(PostgreSQL UPDATE FROM jsonb_to_recordset applies one chunk of locked version rewrites)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "UPDATE media_versions AS v
            SET path = COALESCE(r.path, v.path),
                source_group = COALESCE(r.source_group, v.source_group),
                media_sources = COALESCE(r.media_sources, v.media_sources),
                media_streams = COALESCE(r.media_streams, v.media_streams),
                container = CASE WHEN v.strm_target IS NULL THEN COALESCE($2::text, v.container)
                                 ELSE v.container END,
                date_modified = CURRENT_TIMESTAMP
           FROM jsonb_to_recordset($1::jsonb) AS r(
               id bigint, path text, source_group text, media_sources jsonb, media_streams jsonb
           )
          WHERE v.id = r.id",
        [JsonValue::Array(changes).into(), extension.into()],
    );
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    Ok(())
}

// Tier 2b: take presentation locks only after all Tier 2a version locks.
async fn rename_presentations(
    tx: &DatabaseTransaction,
    library_id: i64,
    old: &str,
    new: &str,
) -> AppResult<()> {
    let presentations = MediaPresentations::find()
        .select_only()
        .columns([PresCol::Id, PresCol::SourceGroup])
        .filter(PresCol::LibraryId.eq(library_id))
        .filter(in_directory(PresCol::SourceGroup, old))
        .order_by_asc(PresCol::Id)
        .lock(LockType::NoKeyUpdate)
        .into_tuple::<(i64, String)>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    for batch in presentations.chunks(RENAME_BATCH_SIZE) {
        let (ids, groups): (Vec<_>, Vec<_>) = batch
            .iter()
            .filter_map(|(id, group)| Some((*id, rewrite_directory_child_path(group, old, new)?)))
            .unzip();
        // arch-guard: allow-raw-sql(Paired UNNEST updates a chunk of locked presentation groups)
        let stmt = Statement::from_sql_and_values(
            DbBackend::Postgres,
            "UPDATE media_presentations AS p
                SET source_group = r.source_group, date_modified = CURRENT_TIMESTAMP
               FROM UNNEST($1::bigint[], $2::text[]) AS r(id, source_group)
              WHERE p.id = r.id",
            [ids.into(), groups.into()],
        );
        tx.execute_raw(stmt).await.map_err(orm_err)?;
    }
    Ok(())
}

#[derive(DerivePartialModel, serde::Serialize)]
#[sea_orm(entity = "MetadataScrapeQueue")]
struct QueuedPathQueryRow {
    item_id: i64,
    media_path: Option<String>,
    nfo_path: Option<String>,
    image_paths: JsonValue,
}

async fn rename_queued_paths(
    tx: &DatabaseTransaction,
    library_id: i64,
    ids: &[i64],
    rename: Rename<'_>,
) -> AppResult<()> {
    let queue = || {
        MetadataScrapeQueue::find()
            .filter(QueueCol::LibraryId.eq(library_id))
            .filter(col_eq_any(QueueCol::ItemId, ids.to_vec()))
            .order_by_asc(QueueCol::ItemId)
    };

    for _ in 0..8 {
        let sp = tx.begin().await.map_err(orm_err)?;
        let locked_ids = queue()
            .select_only()
            .column(QueueCol::ItemId)
            .lock(LockType::NoKeyUpdate)
            .into_tuple::<i64>()
            .all(&sp)
            .await
            .map_err(orm_err)?;

        // A mixed enqueue can commit new rows while the locking SELECT waits
        // on an existing row. Check membership in a fresh READ COMMITTED snapshot.
        let visible_ids = queue()
            .select_only()
            .column(QueueCol::ItemId)
            .into_tuple::<i64>()
            .all(&sp)
            .await
            .map_err(orm_err)?;
        if visible_ids != locked_ids {
            // Release all queue locks before retrying so a newly visible
            // lower ID is never locked after a higher one.
            sp.rollback().await.map_err(orm_err)?;
            continue;
        }

        for batch in locked_ids.chunks(RENAME_BATCH_SIZE) {
            let mut rows = MetadataScrapeQueue::find()
                .filter(col_in_scope(QueueCol::ItemId, batch.iter().copied()))
                .into_partial_model::<QueuedPathQueryRow>()
                .all(&sp)
                .await
                .map_err(orm_err)?;
            for row in &mut rows {
                rewrite_queued_paths(row, rename);
            }
            let payload = serde_json::to_value(rows)
                .map_err(|e| AppError::InternalError(format!("serialize renamed paths: {e}")))?;
            // arch-guard: allow-raw-sql(PostgreSQL UPDATE FROM jsonb_to_recordset rewrites locked scrape queue paths in batches)
            let stmt = Statement::from_sql_and_values(
                DbBackend::Postgres,
                "UPDATE metadata_scrape_queue AS q
                    SET media_path = r.media_path, nfo_path = r.nfo_path,
                        image_paths = COALESCE(r.image_paths, 'null'::jsonb),
                        updated_at = CURRENT_TIMESTAMP
                   FROM jsonb_to_recordset($1::jsonb) AS r(
                       item_id bigint, media_path text, nfo_path text, image_paths jsonb
                   )
                  WHERE q.item_id = r.item_id",
                [payload.into()],
            );
            sp.execute_raw(stmt).await.map_err(orm_err)?;
        }
        sp.commit().await.map_err(orm_err)?;
        return Ok(());
    }
    Err(AppError::InternalError(
        "Scrape queue membership changed repeatedly while renaming paths".into(),
    ))
}

fn rewrite_queued_paths(row: &mut QueuedPathQueryRow, rename: Rename<'_>) {
    for path in [&mut row.media_path, &mut row.nfo_path]
        .into_iter()
        .flatten()
    {
        if let Some(updated) = rename.rewrite(path) {
            *path = updated;
        }
    }
    if let Some(images) = row.image_paths.as_array_mut() {
        for image in images {
            rename.rewrite_json_path(image);
        }
    }
}

/// Update the stored path on a version row (e.g. binding a synthetic Series or
/// Season container to its canonical library folder path).
pub async fn update_version_path(pool: &PgPool, id: i64, path: &str) -> AppResult<()> {
    MediaVersions::update_many()
        .col_expr(VerCol::Path, Expr::val(path))
        .col_expr(VerCol::DateModified, Expr::current_timestamp())
        .filter(VerCol::Id.eq(id))
        .filter(
            Condition::any()
                .add(VerCol::Path.is_null())
                .add(VerCol::Path.ne(path)),
        )
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}
