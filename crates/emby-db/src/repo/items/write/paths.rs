use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use emby_core::library_options::{
    enable_multi_version_by_files,
    file_grouping::{automatic_source_group, movie_folder_context, strm_display_file_stem},
    physical_library_roots, valid_library_path,
};

use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend,
    DeleteMany, DerivePartialModel, EntityTrait, ExprTrait, QueryFilter, QueryOrder, QuerySelect,
    QueryTrait, Statement, TransactionTrait,
    sea_query::{Expr, LikeExpr, LockType, Query},
};

use super::{DbError, DbResult, JsonValue, PgPool, Uuid};
use crate::{
    entities::{
        images::{Column as ImgCol, Entity as Images},
        libraries::{Entity as Libraries, Model as Library},
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_presentations::{Column as PresCol, Entity as MediaPresentations},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        metadata_scrape_queue::{Column as QueueCol, Entity as MetadataScrapeQueue},
        user_track_selections::{Column as TrackCol, Entity as UserTrackSelections},
    },
    orm::{col_eq_any, col_in_scope, col_ne_all, orm_db, orm_err},
    repo::{directory_like_pattern, items::version_locks, lock_ordered_texts, locks},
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
                    && stream.get("LinlangManaged").and_then(JsonValue::as_bool) != Some(true)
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

#[derive(Clone, Copy)]
enum RootAuthorization {
    EnforceConfiguredRoots,
    Unchecked,
}

impl RootAuthorization {
    // Low-level catalog moves can refer to paths outside the current mounts.
    // Both modes use the same persisted grouping policy and transaction locks.
    fn policy(
        self,
        library: &Library,
        old: &str,
        new: &str,
    ) -> DbResult<Option<(Vec<PathBuf>, bool)>> {
        let roots = match self {
            Self::EnforceConfiguredRoots => {
                let Some(roots) = authorized_roots(library, old, new)? else {
                    return Ok(None);
                };
                roots
            }
            Self::Unchecked => {
                physical_library_roots(&library.paths).map_err(DbError::ValidationError)?
            }
        };
        let enabled =
            enable_multi_version_by_files(&library.options).map_err(DbError::ValidationError)?;
        Ok(Some((roots, enabled)))
    }
}

/// Move a catalog file without authorizing filesystem event endpoints.
pub async fn migrate_renamed_file_path(
    pool: &PgPool,
    library_id: i64,
    old: &str,
    new: &str,
) -> DbResult<RenamedPathOutcome> {
    run_rename(
        &orm_db(pool),
        library_id,
        Rename::File { old, new },
        RootAuthorization::Unchecked,
    )
    .await
}

/// Authorize both endpoints against the locked library for realtime migration.
pub async fn migrate_renamed_file_path_in_roots(
    pool: &PgPool,
    library_id: i64,
    old: &str,
    new: &str,
) -> DbResult<RenamedPathOutcome> {
    run_rename(
        &orm_db(pool),
        library_id,
        Rename::File { old, new },
        RootAuthorization::EnforceConfiguredRoots,
    )
    .await
}

/// Move a catalog subtree without authorizing filesystem event endpoints.
pub async fn migrate_renamed_directory_paths(
    pool: &PgPool,
    library_id: i64,
    old: &str,
    new: &str,
) -> DbResult<RenamedPathOutcome> {
    run_rename(
        &orm_db(pool),
        library_id,
        Rename::Directory { old, new },
        RootAuthorization::Unchecked,
    )
    .await
}

/// Authorize both endpoints before changing any directory assets or versions.
pub async fn migrate_renamed_directory_paths_in_roots(
    pool: &PgPool,
    library_id: i64,
    old: &str,
    new: &str,
) -> DbResult<RenamedPathOutcome> {
    run_rename(
        &orm_db(pool),
        library_id,
        Rename::Directory { old, new },
        RootAuthorization::EnforceConfiguredRoots,
    )
    .await
}

async fn run_rename(
    db: &DatabaseConnection,
    library_id: i64,
    rename: Rename<'_>,
    authorization: RootAuthorization,
) -> DbResult<RenamedPathOutcome> {
    let rename = match rename {
        Rename::File { old, new } if old == new => return Ok(RenamedPathOutcome::default()),
        Rename::Directory { old, new } => {
            let old = old.trim_end_matches('/');
            let new = new.trim_end_matches('/');
            if old.is_empty() || new.is_empty() || old == new {
                return Ok(RenamedPathOutcome::default());
            }
            Rename::Directory { old, new }
        }
        file => file,
    };
    let tx = db.begin().await.map_err(orm_err)?;
    let outcome = apply_rename(&tx, library_id, rename, authorization).await?;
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
}

// FOR KEY SHARE allows a paths update. FOR SHARE serializes with folder
// detachment while still allowing independent migrations in the same library.
async fn locked_library(tx: &DatabaseTransaction, id: i64) -> DbResult<Option<Library>> {
    Libraries::find_by_id(id)
        .lock_shared()
        .one(tx)
        .await
        .map_err(orm_err)
}

fn authorized_roots(library: &Library, old: &str, new: &str) -> DbResult<Option<Vec<PathBuf>>> {
    if library.kind != "physical" || library.r#type.trim().eq_ignore_ascii_case("boxsets") {
        return Ok(None);
    }
    let roots = physical_library_roots(&library.paths).map_err(DbError::ValidationError)?;
    let inside =
        |path: &Path| valid_library_path(path) && roots.iter().any(|root| path.starts_with(root));
    Ok((inside(Path::new(old)) && inside(Path::new(new))).then_some(roots))
}

#[derive(PartialEq, Eq, sea_orm::FromQueryResult)]
struct FileOwner {
    id: i64,
    entity_id: i64,
    presentation_id: i64,
    item_type: String,
    grouping_mode: String,
    source_group: Option<String>,
}

async fn file_owner(
    tx: &DatabaseTransaction,
    library: i64,
    old: &str,
) -> DbResult<Option<FileOwner>> {
    MediaVersions::find()
        .select_only()
        .columns([VerCol::Id, VerCol::EntityId, VerCol::PresentationId])
        .column_as(EntCol::Type, "item_type")
        .columns([PresCol::GroupingMode, PresCol::SourceGroup])
        .inner_join(MediaEntities)
        .inner_join(MediaPresentations)
        .filter(VerCol::LibraryId.eq(library))
        .filter(VerCol::Path.eq(old))
        .filter(VerCol::IsSynthetic.eq(false))
        .into_model::<FileOwner>()
        .one(tx)
        .await
        .map_err(orm_err)
}

impl FileOwner {
    fn destination_group(&self, roots: &[PathBuf], new: &Path, enabled: bool) -> Option<String> {
        if self.grouping_mode != "auto" || !matches!(self.item_type.as_str(), "Movie" | "Episode") {
            return self.source_group.clone();
        }
        if !enabled {
            return None;
        }
        let raw = new.file_stem()?.to_str()?;
        let stem = strm_display_file_stem(raw, emby_core::media_info::is_strm_file(new));
        let folder = (self.item_type == "Movie")
            .then(|| movie_folder_context(new, roots, &stem))
            .flatten();
        automatic_source_group(enabled, &self.item_type, new, &stem, folder)
    }

    async fn lock_groups(
        &self,
        tx: &DatabaseTransaction,
        library: i64,
        destination: Option<&str>,
    ) -> DbResult<()> {
        if self.source_group.as_deref() == destination {
            return Ok(());
        }
        let mut keys: Vec<_> = [self.source_group.as_deref(), destination]
            .into_iter()
            .flatten()
            .map(|group| version_locks::source_group_key(library, &self.item_type, group))
            .collect();
        keys.sort_unstable();
        lock_ordered_texts(tx, keys).await
    }

    async fn lock_membership(&self, tx: &DatabaseTransaction) -> DbResult<bool> {
        // Only membership writers holding this owner can add/remove siblings.
        // NO KEY UPDATE still permits the queue's foreign key checks.
        if !locks::lock_id_exists(
            tx,
            MediaEntities,
            EntCol::Id,
            self.entity_id,
            LockType::NoKeyUpdate,
        )
        .await?
            || !locks::lock_id_exists(
                tx,
                MediaPresentations,
                PresCol::Id,
                self.presentation_id,
                LockType::NoKeyUpdate,
            )
            .await?
        {
            return Ok(false);
        }
        locks::lock_id_exists(
            tx,
            MediaVersions,
            VerCol::Id,
            self.id,
            LockType::NoKeyUpdate,
        )
        .await
    }

    async fn regroup(
        &self,
        tx: &DatabaseTransaction,
        library: i64,
        destination: Option<String>,
    ) -> DbResult<()> {
        use sea_orm::ActiveValue::Set;
        if self.grouping_mode != "auto" || self.source_group == destination {
            return Ok(());
        }
        let sibling = MediaVersions::find()
            .select_only()
            .column(VerCol::Id)
            .filter(VerCol::PresentationId.eq(self.presentation_id))
            .filter(VerCol::Id.ne(self.id))
            .into_tuple::<i64>()
            .one(tx)
            .await
            .map_err(orm_err)?;
        if sibling.is_none() {
            MediaPresentations::update_many()
                .col_expr(PresCol::SourceGroup, Expr::val(destination))
                .col_expr(PresCol::DateModified, Expr::current_timestamp())
                .filter(PresCol::Id.eq(self.presentation_id))
                .exec(tx)
                .await
                .map_err(orm_err)?;
            return Ok(());
        }
        // source_group is a non-unique hint. Never transfer provider ownership
        // or content identity just because a destination release has that hint.
        // A new presentation under the same entity keeps the composite FK valid.
        let group = MediaPresentations::insert(crate::entities::media_presentations::ActiveModel {
            entity_id: Set(self.entity_id),
            library_id: Set(library),
            source_group: Set(destination),
            grouping_mode: Set("auto".to_owned()),
            ..Default::default()
        })
        .exec(tx)
        .await
        .map_err(orm_err)?
        .last_insert_id;
        MediaVersions::update_many()
            .col_expr(VerCol::PresentationId, Expr::val(group))
            .filter(VerCol::Id.eq(self.id))
            .exec(tx)
            .await
            .map_err(orm_err)?;
        Ok(())
    }
}

/// Plan the old/new advisory keys optimistically. Match insertion's lock
/// order, then re-read membership and policy before publishing either change.
async fn prepare_file_move(
    tx: &DatabaseTransaction,
    library_id: i64,
    old: &str,
    new: &str,
    authorization: RootAuthorization,
) -> DbResult<Option<Vec<VersionPathQueryRow>>> {
    let Some(observed) = Libraries::find_by_id(library_id)
        .one(tx)
        .await
        .map_err(orm_err)?
    else {
        return Ok(None);
    };
    let Some((roots, enabled)) = authorization.policy(&observed, old, new)? else {
        return Ok(None);
    };
    let Some(owner) = file_owner(tx, library_id, old).await? else {
        let Some(current) = locked_library(tx, library_id).await? else {
            return Ok(None);
        };
        return Ok(authorization
            .policy(&current, old, new)?
            .map(|_| Vec::new()));
    };
    let destination = owner.destination_group(&roots, Path::new(new), enabled);
    owner
        .lock_groups(tx, library_id, destination.as_deref())
        .await?;
    let Some(current) = locked_library(tx, library_id).await? else {
        return Ok(None);
    };
    // The first read determines the group locks. Authorize the move again
    // under FOR SHARE before using those locks to change membership.
    if authorization.policy(&current, old, new)? != Some((roots, enabled))
        || current.kind != observed.kind
        || current.r#type != observed.r#type
        || !owner.lock_membership(tx).await?
        || file_owner(tx, library_id, old).await?.as_ref() != Some(&owner)
    {
        return Ok(None);
    }
    owner.regroup(tx, library_id, destination).await?;
    Ok(Some(vec![VersionPathQueryRow {
        id: owner.id,
        path: Some(old.to_owned()),
    }]))
}

async fn apply_rename(
    tx: &DatabaseTransaction,
    library_id: i64,
    rename: Rename<'_>,
    authorization: RootAuthorization,
) -> DbResult<RenamedPathOutcome> {
    let versions = match rename {
        Rename::File { old, new } => {
            let Some(versions) = prepare_file_move(tx, library_id, old, new, authorization).await?
            else {
                return Ok(RenamedPathOutcome::conflict());
            };
            versions
        }
        Rename::Directory { old, new } => {
            let Some(library) = locked_library(tx, library_id).await? else {
                return Ok(RenamedPathOutcome::conflict());
            };
            if authorization.policy(&library, old, new)?.is_none() {
                return Ok(RenamedPathOutcome::conflict());
            }
            rename_directory_images(tx, library_id, old, new).await?;
            rename_presentations(tx, library_id, old, new).await?;
            // Permit concurrent scrape queue FK checks against these versions.
            MediaVersions::find()
                .filter(VerCol::LibraryId.eq(library_id))
                .filter(in_directory(VerCol::Path, old))
                .order_by_asc(VerCol::Id)
                .lock(LockType::NoKeyUpdate)
                .into_partial_model::<VersionPathQueryRow>()
                .all(tx)
                .await
                .map_err(orm_err)?
        }
    };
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
    let directory = match rename {
        Rename::File { .. } => None,
        Rename::Directory { old, .. } => Some(old),
    };
    edit_queued_paths(tx, library_id, &affected_ids, directory, |row| {
        rewrite_queued_paths(row, rename)
    })
    .await?;
    Ok(RenamedPathOutcome {
        migrated_count: affected_ids.len(),
        affected_ids,
        conflicted: false,
    })
}

fn rename_switches_source_type(rename: Rename<'_>) -> bool {
    match rename {
        Rename::File { old, new } => {
            emby_core::media_info::is_strm_file(Path::new(old))
                != emby_core::media_info::is_strm_file(Path::new(new))
        }
        Rename::Directory { .. } => false,
    }
}

fn prepare_renamed_media_payload(
    rename: Rename<'_>,
    source_type_switched: bool,
    sources: &mut JsonValue,
    streams: &mut JsonValue,
) {
    if source_type_switched {
        *sources = JsonValue::Array(Vec::new());
        if let Some(items) = streams.as_array_mut() {
            items.retain(super::streams::is_external_subtitle);
        } else {
            *streams = JsonValue::Array(Vec::new());
        }
        rename.rewrite_subtitles(streams);
    } else {
        rename.rewrite_sources(sources);
        rename.rewrite_subtitles(streams);
    }
}

fn build_renamed_versions_stmt(
    source_type_switched: bool,
    changes: Vec<JsonValue>,
    extension: Option<String>,
) -> Statement {
    if source_type_switched {
        // arch-guard: allow-raw-sql(PostgreSQL UPDATE FROM jsonb_to_recordset resets technical media state atomically on STRM/local source switch)
        Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"UPDATE media_versions AS v
                SET path = COALESCE(r.path, v.path),
                    media_sources = COALESCE(r.media_sources, '[]'::jsonb),
                    media_streams = COALESCE(r.media_streams, v.media_streams),
                    strm_target = NULL,
                    container = $2::text,
                    chapters = '[]'::jsonb,
                    intro_start_ticks = NULL,
                    intro_end_ticks = NULL,
                    credits_start_ticks = NULL,
                    video_codec = NULL,
                    audio_codec = NULL,
                    width = NULL,
                    height = NULL,
                    average_frame_rate = NULL,
                    size = NULL,
                    run_time_ticks = NULL,
                    extra_data = (COALESCE(v.extra_data, '{}'::jsonb)
                        - 'ChaptersProbedEmpty'::text
                        - 'archive_spec'::text
                        - 'CreditsEndTicks'::text
                        - 'credits_end_ticks'::text)
                        || '{"SourceTypeSwitched":true}'::jsonb,
                    content_revision = v.content_revision + 1,
                    date_modified = CURRENT_TIMESTAMP
               FROM jsonb_to_recordset($1::jsonb) AS r(
                   id bigint, path text, media_sources jsonb, media_streams jsonb
               )
              WHERE v.id = r.id"#,
            [JsonValue::Array(changes).into(), extension.into()],
        )
    } else {
        // arch-guard: allow-raw-sql(PostgreSQL UPDATE FROM jsonb_to_recordset applies one chunk of locked version rewrites)
        Statement::from_sql_and_values(
            DbBackend::Postgres,
            "UPDATE media_versions AS v
                SET path = COALESCE(r.path, v.path),
                    media_sources = COALESCE(r.media_sources, v.media_sources),
                    media_streams = COALESCE(r.media_streams, v.media_streams),
                    container = CASE WHEN v.strm_target IS NULL THEN COALESCE($2::text, v.container)
                                     ELSE v.container END,
                    date_modified = CURRENT_TIMESTAMP
               FROM jsonb_to_recordset($1::jsonb) AS r(
                   id bigint, path text, media_sources jsonb, media_streams jsonb
               )
              WHERE v.id = r.id",
            [JsonValue::Array(changes).into(), extension.into()],
        )
    }
}

fn stale_track_selections_delete(version_ids: Vec<i64>) -> DeleteMany<UserTrackSelections> {
    UserTrackSelections::delete_many().filter(TrackCol::VersionId.is_in(version_ids))
}

async fn update_renamed_versions(
    tx: &DatabaseTransaction,
    versions: &[VersionPathQueryRow],
    rename: Rename<'_>,
) -> DbResult<()> {
    // Keep the original paths from the lock pass even if staged. Read wide
    // JSON only for files whose paths change, never for group-only matches.
    let source_type_switched = rename_switches_source_type(rename);
    let mut changes = Vec::with_capacity(versions.len());
    let mut path_rows = HashMap::new();
    for version in versions {
        let path = version.path.as_deref().and_then(|p| rename.rewrite(p));
        if path.is_some() {
            path_rows.insert(version.id, changes.len());
        }
        changes.push(serde_json::json!({"id": version.id, "path": path}));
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
            prepare_renamed_media_payload(rename, source_type_switched, &mut sources, &mut streams);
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
    let stmt = build_renamed_versions_stmt(source_type_switched, changes, extension);
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    if source_type_switched && !versions.is_empty() {
        let switched_ids: Vec<i64> = versions.iter().map(|version| version.id).collect();
        stale_track_selections_delete(switched_ids)
            .exec(tx)
            .await
            .map_err(orm_err)?;
    }
    Ok(())
}

fn queued_directory_companions(library_id: i64, old: &str) -> sea_orm::Select<MetadataScrapeQueue> {
    // A synthetic season or series can collect companions from a second
    // root. Its primary version need not be in the renamed directory.
    let companion = Condition::any()
        .add(in_directory(QueueCol::MediaPath, old))
        .add(in_directory(QueueCol::NfoPath, old))
        .add(Expr::cust_with_values(
            "EXISTS (SELECT 1 FROM jsonb_array_elements_text(image_paths) AS img(path)
                  WHERE img.path = $1 OR starts_with(img.path, $2))",
            [old.to_owned(), format!("{}/", old.trim_end_matches('/'))],
        ))
        .add(Expr::cust_with_values(
            "EXISTS (SELECT 1 FROM jsonb_array_elements_text(replace_image_paths) AS img(path)
                  WHERE img.path = $1 OR starts_with(img.path, $2))",
            [old.to_owned(), format!("{}/", old.trim_end_matches('/'))],
        ));
    MetadataScrapeQueue::find()
        .select_only()
        .inner_join(MediaVersions)
        .filter(VerCol::LibraryId.eq(library_id))
        .filter(VerCol::IsSynthetic.eq(true))
        .filter(companion)
}

// A shared entity's poster may come from a secondary folder. Scope by the
// image's own path and library, independently of the representative version.
// Follow the same owner order as image edits before locking groups and files.
async fn lock_image_owners(
    tx: &DatabaseTransaction,
    library_id: i64,
    paths: &Condition,
    directory: &str,
) -> DbResult<Vec<i64>> {
    // Include pending first publications in this same sorted lock pass.
    // A publisher waiting here must see the rewritten queue when it resumes.
    let pending = queued_directory_companions(library_id, directory)
        .column(VerCol::EntityId)
        .into_query();
    let owners = Query::select()
        .column(ImgCol::EntityId)
        .from(Images)
        .cond_where(paths.clone())
        .take();
    MediaEntities::find()
        .select_only()
        .column(EntCol::Id)
        .filter(EntCol::LibraryId.eq(library_id))
        .filter(
            Condition::any()
                .add(EntCol::Id.in_subquery(owners))
                .add(EntCol::Id.in_subquery(pending)),
        )
        .order_by_asc(EntCol::Id)
        .lock(LockType::NoKeyUpdate)
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)
}

async fn rename_directory_images(
    tx: &DatabaseTransaction,
    library_id: i64,
    old: &str,
    new: &str,
) -> DbResult<()> {
    let paths = in_directory(ImgCol::Path, old);
    let ids = lock_image_owners(tx, library_id, &paths, old).await?;
    if !ids.is_empty() {
        Images::update_many()
            .col_expr(
                ImgCol::Path,
                Expr::cust_with_values(
                    "$1::text || substr(path, char_length($2::text) + 1)",
                    [new, old],
                ),
            )
            .filter(col_eq_any(ImgCol::EntityId, ids))
            .filter(paths)
            .exec(tx)
            .await
            .map_err(orm_err)?;
    }
    Ok(())
}

// A directory changes the matching hint once per group, before locking files.
async fn rename_presentations(
    tx: &DatabaseTransaction,
    library_id: i64,
    old: &str,
    new: &str,
) -> DbResult<()> {
    let presentations = MediaPresentations::find()
        .select_only()
        .columns([PresCol::Id, PresCol::SourceGroup])
        .filter(PresCol::LibraryId.eq(library_id))
        .filter(PresCol::GroupingMode.eq("auto"))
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
    version_id: i64,
    media_path: Option<String>,
    nfo_path: Option<String>,
    image_paths: JsonValue,
    replace_image_paths: JsonValue,
}

async fn edit_queued_paths(
    tx: &DatabaseTransaction,
    library_id: i64,
    ids: &[i64],
    directory: Option<&str>,
    edit: impl Fn(&mut QueuedPathQueryRow),
) -> DbResult<()> {
    let mut targets = ids.to_vec();
    if let Some(old) = directory {
        let folders = queued_directory_companions(library_id, old)
            .column(QueueCol::VersionId)
            .into_tuple::<i64>()
            .all(tx)
            .await
            .map_err(orm_err)?;
        targets.extend(folders);
    }
    if targets.is_empty() {
        return Ok(());
    }
    let queue = || {
        MetadataScrapeQueue::find()
            .filter(col_eq_any(QueueCol::VersionId, targets.clone()))
            .order_by_asc(QueueCol::VersionId)
    };

    for _ in 0..8 {
        let sp = tx.begin().await.map_err(orm_err)?;
        let locked_ids = queue()
            .select_only()
            .column(QueueCol::VersionId)
            .lock(LockType::NoKeyUpdate)
            .into_tuple::<i64>()
            .all(&sp)
            .await
            .map_err(orm_err)?;

        // A mixed enqueue can commit new rows while the locking SELECT waits
        // on an existing row. Check membership in a fresh READ COMMITTED snapshot.
        let visible_ids = queue()
            .select_only()
            .column(QueueCol::VersionId)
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
                .filter(col_in_scope(QueueCol::VersionId, batch.iter().copied()))
                .into_partial_model::<QueuedPathQueryRow>()
                .all(&sp)
                .await
                .map_err(orm_err)?;
            for row in &mut rows {
                edit(row);
            }
            let payload = serde_json::to_value(rows)
                .map_err(|e| DbError::InternalError(format!("serialize queued paths: {e}")))?;
            // arch-guard: allow-raw-sql(PostgreSQL UPDATE FROM jsonb_to_recordset rewrites locked scrape queue paths in batches)
            let stmt = Statement::from_sql_and_values(
                DbBackend::Postgres,
                "UPDATE metadata_scrape_queue AS q
                    SET media_path = r.media_path, nfo_path = r.nfo_path,
                        image_paths = r.image_paths,
                        replace_image_paths = r.replace_image_paths,
                        updated_at = CURRENT_TIMESTAMP
                   FROM jsonb_to_recordset($1::jsonb) AS r(
                       version_id bigint, media_path text, nfo_path text,
                       image_paths jsonb, replace_image_paths jsonb
                   )
                  WHERE q.version_id = r.version_id",
                [payload.into()],
            );
            sp.execute_raw(stmt).await.map_err(orm_err)?;
        }
        sp.commit().await.map_err(orm_err)?;
        return Ok(());
    }
    Err(DbError::InternalError(
        "Scrape queue membership changed repeatedly while editing paths".into(),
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
    if let Some(images) = row.replace_image_paths.as_array_mut() {
        for image in images {
            rename.rewrite_json_path(image);
        }
    }
}

/// A shared parent can still point at an old folder, image or queued sidecar.
/// Drop those references only. The next scan chooses a remaining folder.
pub(super) async fn detach_directory_links(
    tx: &DatabaseTransaction,
    library_id: i64,
    root: &str,
    retained: &[String],
) -> DbResult<()> {
    fn detached(col: impl ColumnTrait, root: &str, retained: &[String]) -> Condition {
        let mut paths = in_directory(col, root);
        for keep in retained
            .iter()
            .filter(|dir| Path::new(dir).starts_with(root))
        {
            paths = paths.add(in_directory(col, keep).not());
        }
        paths
    }
    let paths = detached(ImgCol::Path, root, retained);
    let owners = lock_image_owners(tx, library_id, &paths, root).await?;
    crate::repo::images::detach_local_images(tx, owners, paths).await?;
    let versions = MediaVersions::find()
        .select_only()
        .column(VerCol::Id)
        .filter(VerCol::LibraryId.eq(library_id))
        .filter(VerCol::IsSynthetic.eq(true))
        .filter(detached(VerCol::Path, root, retained))
        .order_by_asc(VerCol::Id)
        .lock(LockType::NoKeyUpdate)
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    if !versions.is_empty() {
        MediaVersions::update_many()
            .col_expr(VerCol::Path, Expr::val(Option::<String>::None))
            .col_expr(VerCol::DateModified, Expr::current_timestamp())
            .filter(col_eq_any(VerCol::Id, versions))
            .exec(tx)
            .await
            .map_err(orm_err)?;
    }

    let removed = |path: &str| {
        let path = Path::new(path);
        path.starts_with(root) && !retained.iter().any(|dir| path.starts_with(dir))
    };
    edit_queued_paths(tx, library_id, &[], Some(root), |row| {
        for path in [&mut row.media_path, &mut row.nfo_path] {
            if path.as_deref().is_some_and(removed) {
                *path = None;
            }
        }
        if let Some(images) = row.image_paths.as_array_mut() {
            images.retain(|entry| !entry.as_str().is_some_and(removed));
        }
        if let Some(images) = row.replace_image_paths.as_array_mut() {
            images.retain(|entry| !entry.as_str().is_some_and(removed));
        }
    })
    .await
}

/// Update the stored path on a version row (e.g. binding a synthetic Series or
/// Season container to its canonical library folder path).
pub async fn update_version_path(pool: &PgPool, id: i64, path: &str) -> DbResult<()> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn migrations_require_both_endpoints_in_current_physical_roots() -> DbResult<()> {
        let mut library = Library {
            id: 1,
            name: "Movies".into(),
            r#type: "Movies".into(),
            kind: "physical".into(),
            paths: json!(["/media/A", "/media/B"]),
            options: json!({}),
            created_at: chrono::Utc::now().fixed_offset(),
            last_scan_at: None,
        };
        let old = "/media/A/Film.mkv";
        let new = "/media/B/Film.mkv";
        assert!(authorized_roots(&library, old, new)?.is_some());
        library.paths = json!(["/media/A"]);
        assert!(authorized_roots(&library, old, new)?.is_none());
        assert!(authorized_roots(&library, new, old)?.is_none());
        assert!(authorized_roots(&library, old, "/media/A/../B")?.is_none());
        assert!(authorized_roots(&library, old, "/media/AB")?.is_none());
        assert!(
            RootAuthorization::Unchecked
                .policy(&library, "/before", "/after")?
                .is_some()
        );
        assert!(
            RootAuthorization::EnforceConfiguredRoots
                .policy(&library, "/before", "/after")?
                .is_none()
        );
        library.options = json!({"EnableMultiVersionByFiles": "bad"});
        assert!(
            RootAuthorization::EnforceConfiguredRoots
                .policy(&library, old, old)
                .is_err()
        );
        library.paths = json!(["/media/A", null]);
        assert!(authorized_roots(&library, old, old).is_err());
        Ok(())
    }

    #[test]
    fn file_moves_share_discovery_keys_and_respect_manual_groups() {
        let mut file = FileOwner {
            id: 1,
            entity_id: 2,
            presentation_id: 3,
            item_type: "Movie".into(),
            grouping_mode: "auto".into(),
            source_group: Some("/media/A/file:film".into()),
        };
        let roots = [PathBuf::from("/media")];
        let new = Path::new("/media/B/Film.mkv");
        assert_eq!(
            file.destination_group(&roots, new, true).as_deref(),
            Some("/media/B/file:film")
        );
        assert_eq!(file.destination_group(&roots, new, false), None);
        assert_eq!(
            file.destination_group(&roots, Path::new("/media/Film (2021)/Film.mkv"), true)
                .as_deref(),
            Some("/media/Film (2021)")
        );
        assert_eq!(
            file.destination_group(&roots, Path::new("/media/B/New%20Film.strm"), true)
                .as_deref(),
            Some("/media/B/file:new film")
        );
        file.grouping_mode = "manual".into();
        for enabled in [true, false] {
            assert_eq!(
                file.destination_group(&roots, new, enabled),
                file.source_group
            );
        }
    }

    #[test]
    fn cross_type_strm_local_rename_detection_and_payload_reset_preserve_external_subtitles() {
        assert!(rename_switches_source_type(Rename::File {
            old: "/lib/Movie.strm",
            new: "/lib/Movie.mkv",
        }));
        assert!(rename_switches_source_type(Rename::File {
            old: "/lib/Movie.mkv",
            new: "/lib/Movie.STRM",
        }));
        assert!(!rename_switches_source_type(Rename::File {
            old: "/lib/Movie.mkv",
            new: "/lib/Movie.mp4",
        }));
        assert!(!rename_switches_source_type(Rename::File {
            old: "/lib/Movie.strm",
            new: "/lib/Movie2.strm",
        }));
        assert!(!rename_switches_source_type(Rename::Directory {
            old: "/lib/Show",
            new: "/lib/Show2",
        }));

        let rename = Rename::File {
            old: "/lib/Movie.strm",
            new: "/lib/Movie.mkv",
        };
        let mut sources = json!([{"Path": "/lib/Movie.strm", "MediaStreams": [{"Type": "Video"}]}]);
        let mut streams = json!([
            {"Index": 0, "Type": "Video", "Codec": "h264"},
            {"Index": 1, "Type": "Audio", "Codec": "aac"},
            {"Index": 2, "Type": "Subtitle", "IsExternal": false, "Codec": "subrip"},
            {"Index": 3, "Type": "Subtitle", "IsExternal": true, "Path": "/lib/Movie.zh.srt"},
            {"Index": 4, "Type": "Subtitle", "IsExternal": true, "LinlangManaged": true, "Path": "/data/subtitles/1/u.srt"}
        ]);
        prepare_renamed_media_payload(rename, true, &mut sources, &mut streams);
        assert_eq!(sources, json!([]));
        assert_eq!(
            streams,
            json!([
                {"Index": 3, "Type": "Subtitle", "IsExternal": true, "Path": "/lib/Movie.zh.srt"},
                {"Index": 4, "Type": "Subtitle", "IsExternal": true, "LinlangManaged": true, "Path": "/data/subtitles/1/u.srt"}
            ])
        );

        let same_type = Rename::File {
            old: "/lib/Movie.mkv",
            new: "/lib/Movie.mp4",
        };
        let mut kept_sources = json!([{"Path": "/lib/Movie.mkv", "MediaStreams": []}]);
        let mut kept_streams = json!([{"Index": 0, "Type": "Video", "Codec": "hevc"}]);
        prepare_renamed_media_payload(same_type, false, &mut kept_sources, &mut kept_streams);
        assert_eq!(kept_sources[0]["Path"], "/lib/Movie.mp4");
        assert_eq!(
            kept_streams,
            json!([{"Index": 0, "Type": "Video", "Codec": "hevc"}])
        );

        let reset_stmt = build_renamed_versions_stmt(
            true,
            vec![json!({"id": 11, "path": "/lib/Movie.mkv"})],
            Some("mkv".into()),
        );
        for key in [
            "- 'ChaptersProbedEmpty'::text",
            "- 'archive_spec'::text",
            "- 'CreditsEndTicks'::text",
            "- 'credits_end_ticks'::text",
        ] {
            assert!(
                reset_stmt.sql.contains(key),
                "missing {key} in {}",
                reset_stmt.sql
            );
        }
        let track_delete_sql = stale_track_selections_delete(vec![11, 22])
            .build(DbBackend::Postgres)
            .to_string();
        assert_eq!(
            track_delete_sql,
            r#"DELETE FROM "user_track_selections" WHERE "user_track_selections"."version_id" IN (11, 22)"#
        );
    }
}
