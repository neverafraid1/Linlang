//! Bounded batch ingestion and metadata scheduling during a library scan.

use emby_db::repo::items::{self, MediaItemInsert, ScannerMediaItemRow};
use emby_scanner::scanner::DiscoveredItem;
use serde_json::json;
use tracing::{debug, info, warn};

use crate::{
    folders::{ResolvedTvHierarchy, TvScanHierarchyCache, resolve_tv_episode_hierarchy},
    hierarchy::*,
    mount::*,
    reconcile::{LibraryIndexer, MAX_LIBRARY_CHANGED_ITEM_IDS, ScanChanges},
    source::*,
    targets::discovery_options,
};
use emby_core::library_options::library_option_bool;
use emby_scanner::{
    naming::*,
    scanner::{ScanTarget, scan_targets_stream_with_options_cancelable},
};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::{mpsc, watch};
pub struct Folder<'a> {
    pub item: &'a HierarchyItem,
    pub kind: &'static str,
    pub name: &'a str,
    pub year: Option<i32>,
    pub path: Option<&'a Path>,
    pub nfo: Option<PathBuf>,
    pub images: Vec<PathBuf>,
}
pub struct Existing<'a> {
    pub existing: ScannerMediaItemRow,
    pub discovered: &'a DiscoveredItem,
    pub content_changed: bool,
    pub episode_identity_reset: bool,
    pub name: String,
    pub year: Option<i32>,
    pub item_type: String,
}
pub struct Added<'a> {
    pub id: i64,
    pub name: String,
    pub year: Option<i32>,
    pub item_type: String,
    pub discovered: &'a DiscoveredItem,
    pub observed_version_path: Option<String>,
    pub is_playable_media: bool,
}
/// Facts are delivered during the scan, without executing network enrichment.
pub trait IndexBatchSink: SourceResolverPort + Send + Sync {
    fn folder(&mut self, folder: Folder<'_>) -> impl Future<Output = anyhow::Result<()>> + Send;
    fn existing(&mut self, item: Existing<'_>)
    -> impl Future<Output = anyhow::Result<bool>> + Send;
    fn added(&mut self, item: Added<'_>) -> impl Future<Output = anyhow::Result<()>> + Send;
    fn importing(&self) -> bool;
    fn invalidated(&self, id: i64, path: &Path) -> impl Future<Output = ()> + Send;
    fn replaced(&self, cleanup: &items::DeletedMediaCleanup) -> impl Future<Output = ()> + Send;
}
enum ExistingScanOutcome {
    Deferred,
    Stale,
    Applied(items::ScanWrite),
}

struct NewFile {
    discovered: DiscoveredItem,
    row: MediaItemInsert,
    file_stem: String,
}

fn path_covered_by_pending_renames(moves: &[Arc<RenamePaths>], path: &Path) -> bool {
    moves.iter().any(|paths| paths.covers(path))
}

fn retain_unprotected_pending_files(pending: &mut Vec<NewFile>, moves: &[Arc<RenamePaths>]) {
    if !moves.is_empty() {
        pending.retain(|file| !path_covered_by_pending_renames(moves, &file.discovered.media_path));
    }
}

fn missing_tv_parent_id(
    error: &emby_db::DbError,
    series_id: Option<i64>,
    season_id: Option<i64>,
) -> Option<i64> {
    let missing = error.missing_parent_id()?;
    (series_id == Some(missing) || season_id == Some(missing)).then_some(missing)
}

pub struct ScanIngestion<S> {
    // A sorted vector avoids retaining an additional hash table for full scans.
    pub scanned_paths: Vec<String>,
    pub changes: ScanChanges,
    pub sink: S,
    pub errors: Vec<String>,
    skipped_roots: std::collections::HashSet<std::path::PathBuf>,
    tv_cache: TvScanHierarchyCache,
}

fn pending_batch_items<'a>(
    batch: &'a mut Vec<DiscoveredItem>,
    paths: &'a [String],
    cancel_rx: &'a Option<watch::Receiver<bool>>,
) -> impl Iterator<Item = (DiscoveredItem, &'a String)> {
    let mut seen = HashSet::with_capacity(batch.len());
    batch
        .drain(..)
        .zip(paths)
        .take_while(move |_| !scan_is_cancelled(cancel_rx))
        .filter(move |(_, path)| seen.insert(*path))
}

impl<S: IndexBatchSink> ScanIngestion<S> {
    fn new(sink: S) -> Self {
        Self {
            scanned_paths: Vec::new(),
            changes: ScanChanges::default(),
            sink,
            errors: Vec::new(),
            skipped_roots: std::collections::HashSet::new(),
            tv_cache: TvScanHierarchyCache::default(),
        }
    }

    async fn ingest_batch(
        &mut self,
        scan: &LibraryIndexer<'_>,
        discovered_batch: &mut Vec<DiscoveredItem>,
    ) -> anyhow::Result<()> {
        let batch_paths = discovered_batch
            .iter()
            .map(|item| item.media_path.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        let mut existing_by_path =
            items::get_scanner_items_by_paths(scan.db, scan.lib.id, &batch_paths)
                .await?
                .into_iter()
                .map(|item| (item.path.clone(), item))
                .collect::<std::collections::HashMap<_, _>>();
        let mut pending = Vec::new();
        for (discovered, path_str) in
            pending_batch_items(discovered_batch, &batch_paths, scan.cancel_rx)
        {
            let path = &discovered.media_path;
            if self.skipped_roots.iter().any(|root| path.starts_with(root)) {
                continue;
            }
            if path_backed_off(scan.protection, path) {
                let root = scan_root_for_path(scan.library_paths, path);
                self.skipped_roots.insert(root.to_path_buf());
                self.errors
                    .push(format!("Mount backoff during scan of {}", path.display()));
                continue;
            }
            self.scanned_paths.push(path_str.clone());
            let existing = existing_by_path.remove(path_str);
            if existing
                .as_ref()
                .is_some_and(|row| is_directory_container(&row.r#type))
            {
                self.errors
                    .push(format!("Media path conflicts with a container: {path_str}"));
                continue;
            }
            if existing.is_some() {
                self.flush_new(scan, &mut pending).await?;
            }
            if let Err(error) = self
                .ingest_item(scan, discovered, existing, &mut pending)
                .await
            {
                let Some(failure) = error.downcast_ref::<ScanReadError>() else {
                    return Err(error);
                };
                if failure.error.kind() == std::io::ErrorKind::TimedOut {
                    let root = scan_root_for_path(scan.library_paths, &failure.path);
                    record_mount_failure(scan.protection, root);
                    self.skipped_roots.insert(root.to_path_buf());
                }
                self.errors.push(failure.to_string());
            }
        }
        self.flush_new(scan, &mut pending).await
    }

    async fn refresh_new_file_tv_hierarchy(
        &mut self,
        scan: &LibraryIndexer<'_>,
        file: &mut NewFile,
    ) -> anyhow::Result<()> {
        if scan.lib.r#type != "tvshows" || file.row.item_type != "Episode" {
            return Ok(());
        }
        let tv = resolve_tv_episode_hierarchy(
            scan,
            &file.file_stem,
            &file.discovered.media_path,
            !scan.skip_enrichment,
            false,
            &mut self.tv_cache,
            &mut self.sink,
        )
        .await?;
        self.changes.hierarchy_changed |= tv.series.catalog_changed || tv.season.catalog_changed;
        file.row.parent_id = Some(tv.season.id);
        file.row.series_id = Some(tv.series.id);
        file.row.season_id = Some(tv.season.id);
        file.row.extra_data = tv_display_names(&tv.series_display_name, &tv.season_display_name);
        Ok(())
    }

    async fn insert_single_new_file(
        &mut self,
        scan: &LibraryIndexer<'_>,
        mut file: NewFile,
    ) -> anyhow::Result<()> {
        if path_covered_by_pending_renames(&scan.pending_renames(), &file.discovered.media_path) {
            return Ok(());
        }
        let result = match items::insert_with_status(scan.db, &file.row).await {
            Ok(result) => result,
            Err(error) => {
                let stale_id = (scan.lib.r#type == "tvshows")
                    .then(|| missing_tv_parent_id(&error, file.row.series_id, file.row.season_id))
                    .flatten();
                let Some(stale_id) = stale_id else {
                    return Err(error.into());
                };
                self.tv_cache.evict_parent(stale_id);
                self.refresh_new_file_tv_hierarchy(scan, &mut file).await?;
                if path_covered_by_pending_renames(
                    &scan.pending_renames(),
                    &file.discovered.media_path,
                ) {
                    return Ok(());
                }
                items::insert_with_status(scan.db, &file.row).await?
            }
        };
        self.record_insert(scan, file, result).await
    }

    async fn flush_new(
        &mut self,
        scan: &LibraryIndexer<'_>,
        pending: &mut Vec<NewFile>,
    ) -> anyhow::Result<()> {
        if pending.is_empty() || scan_is_cancelled(scan.cancel_rx) {
            pending.clear();
            return Ok(());
        }
        // Re-check pending renames right before DB commit after async I/O.
        retain_unprotected_pending_files(pending, &scan.pending_renames());
        if pending.is_empty() {
            return Ok(());
        }
        let batch_result = {
            let rows = pending.iter().map(|file| &file.row).collect::<Vec<_>>();
            items::insert_independent_scan_files(scan.db, &rows).await
        };
        let ids = match batch_result {
            Ok(ids) => ids,
            Err(error) => {
                let stale_id = (scan.lib.r#type == "tvshows")
                    .then(|| {
                        pending.first().and_then(|first| {
                            missing_tv_parent_id(&error, first.row.series_id, first.row.season_id)
                        })
                    })
                    .flatten();
                let Some(stale_id) = stale_id else {
                    return Err(error.into());
                };
                self.tv_cache.evict_parent(stale_id);
                for file in pending.iter_mut() {
                    self.refresh_new_file_tv_hierarchy(scan, file).await?;
                }
                retain_unprotected_pending_files(pending, &scan.pending_renames());
                if pending.is_empty() {
                    return Ok(());
                }
                let rows = pending.iter().map(|file| &file.row).collect::<Vec<_>>();
                items::insert_independent_scan_files(scan.db, &rows).await?
            }
        };
        if let Some(ids) = ids {
            for (file, (id, entity)) in pending.drain(..).zip(ids) {
                self.record_insert(scan, file, (id, entity, true)).await?;
            }
        } else {
            for file in pending.drain(..) {
                if scan_is_cancelled(scan.cancel_rx) {
                    break;
                }
                self.insert_single_new_file(scan, file).await?;
            }
        }
        Ok(())
    }

    async fn replace_existing_file(
        &mut self,
        scan: &LibraryIndexer<'_>,
        observed: &ScannerMediaItemRow,
        mut file: NewFile,
    ) -> anyhow::Result<()> {
        if path_covered_by_pending_renames(&scan.pending_renames(), &file.discovered.media_path) {
            return Ok(());
        }
        let (id, entity, created, cleanup) =
            match items::replace_scanned_version(scan.db, scan.lib, observed, &file.row).await {
                Ok(result) => result,
                Err(error) => {
                    let stale_id = (scan.lib.r#type == "tvshows")
                        .then(|| {
                            missing_tv_parent_id(&error, file.row.series_id, file.row.season_id)
                        })
                        .flatten();
                    let Some(stale_id) = stale_id else {
                        return Err(error.into());
                    };
                    self.tv_cache.evict_parent(stale_id);
                    self.refresh_new_file_tv_hierarchy(scan, &mut file).await?;
                    if path_covered_by_pending_renames(
                        &scan.pending_renames(),
                        &file.discovered.media_path,
                    ) {
                        return Ok(());
                    }
                    items::replace_scanned_version(scan.db, scan.lib, observed, &file.row).await?
                }
            };
        self.sink.replaced(&cleanup).await;
        self.record_insert(scan, file, (id, entity, created)).await
    }

    async fn ingest_item(
        &mut self,
        scan: &LibraryIndexer<'_>,
        discovered: DiscoveredItem,
        existing: Option<ScannerMediaItemRow>,
        pending: &mut Vec<NewFile>,
    ) -> anyhow::Result<()> {
        let raw_file_stem = discovered
            .media_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("Unknown");
        let is_strm = emby_scanner::formats::is_strm_file(&discovered.media_path);
        // A number of importers write URL-escaped remote filenames as the
        // `.strm` filename. Decode that *display* value before parsing it,
        // but keep the filesystem path and target URL entirely verbatim.
        let file_stem = strm_display_file_stem(raw_file_stem, is_strm);
        let resolved_strm_target = if is_strm {
            let Some(source) = self.sink.resolve(&discovered.media_path).await? else {
                return Ok(());
            };
            Some(source)
        } else {
            None
        };
        // Finish filesystem-dependent identity checks before changing streams,
        // invalidating a source or replacing a row with the wrong type.
        let tv = if scan.lib.r#type == "tvshows" {
            let indexed = existing.as_ref().is_some_and(|row| row.r#type == "Episode");
            let enqueue = if indexed {
                scan.refresh_metadata
            } else {
                !scan.skip_enrichment
            };
            Some(
                resolve_tv_episode_hierarchy(
                    scan,
                    &file_stem,
                    &discovered.media_path,
                    enqueue,
                    indexed,
                    &mut self.tv_cache,
                    &mut self.sink,
                )
                .await?,
            )
        } else {
            None
        };

        if let Some(tv) = &tv {
            self.changes.hierarchy_changed |=
                tv.series.catalog_changed || tv.season.catalog_changed;
        }
        let replacement = match existing {
            Some(existing) if tv.is_none() || existing.r#type == "Episode" => {
                return self
                    .update_existing(
                        scan,
                        &discovered,
                        existing,
                        &file_stem,
                        resolved_strm_target,
                        tv,
                    )
                    .await;
            }
            Some(existing) if !scan.delete_settings_ready => {
                warn!(
                    id = existing.id,
                    "Deferring TV item replacement until settings load"
                );
                return Ok(());
            }
            Some(existing) => {
                warn!(
                    "Rebuilding TV library item with wrong type: {} was {}",
                    existing.name, existing.r#type
                );
                Some(existing)
            }
            None => None,
        };
        let row = Self::new_row(scan, &discovered, &file_stem, tv, resolved_strm_target).await?;
        let file = NewFile {
            discovered,
            row,
            file_stem,
        };
        if let Some(observed) = replacement {
            return self.replace_existing_file(scan, &observed, file).await;
        }
        // Share parent validation within one season. Never span a discovery
        // page, existing-file mutation or a change of TV hierarchy.
        if pending
            .last()
            .is_some_and(|last| last.row.season_id != file.row.season_id)
        {
            self.flush_new(scan, pending).await?;
        }
        pending.push(file);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_existing_scan(
        &mut self,
        scan: &LibraryIndexer<'_>,
        discovered: &DiscoveredItem,
        existing: &mut ScannerMediaItemRow,
        file_stem: &str,
        tv: &mut Option<ResolvedTvHierarchy>,
        display_name: Option<String>,
        new_target: Option<String>,
        content_changed: bool,
        replacement_size: Option<i64>,
        siblings: &[serde_json::Value],
    ) -> anyhow::Result<ExistingScanOutcome> {
        let build_update = |current_tv: Option<&ResolvedTvHierarchy>| items::ScanUpdate {
            display_name: display_name.clone(),
            new_target: new_target.clone(),
            replace_content: content_changed,
            replacement_size,
            subtitles: Some((siblings, scan.managed_subtitles_dir)),
            episode: current_tv.map(|tv| items::ScannedEpisode {
                series_id: tv.series.id,
                season_id: tv.season.id,
                index_number: tv.episode.episode_number,
                index_number_end: tv.episode.episode_number_end,
                parent_index_number: tv.episode.season_number,
                managed_extra_patch: tv_display_names(
                    &tv.series_display_name,
                    &tv.season_display_name,
                ),
            }),
        };
        let applied = match existing
            .apply_scan(scan.db, build_update(tv.as_ref()))
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                let stale_id = tv.as_ref().and_then(|current_tv| {
                    missing_tv_parent_id(
                        &error,
                        Some(current_tv.series.id),
                        Some(current_tv.season.id),
                    )
                });
                let Some(stale_id) = stale_id else {
                    return Err(error.into());
                };
                self.tv_cache.evict_parent(stale_id);
                let refreshed = resolve_tv_episode_hierarchy(
                    scan,
                    file_stem,
                    &discovered.media_path,
                    scan.refresh_metadata,
                    true,
                    &mut self.tv_cache,
                    &mut self.sink,
                )
                .await?;
                self.changes.hierarchy_changed |=
                    refreshed.series.catalog_changed || refreshed.season.catalog_changed;
                *tv = Some(refreshed);
                if path_covered_by_pending_renames(&scan.pending_renames(), &discovered.media_path)
                {
                    return Ok(ExistingScanOutcome::Deferred);
                }
                existing
                    .apply_scan(scan.db, build_update(tv.as_ref()))
                    .await?
            }
        };
        Ok(match applied {
            Some(write) => ExistingScanOutcome::Applied(write),
            None => ExistingScanOutcome::Stale,
        })
    }

    async fn update_existing(
        &mut self,
        scan: &LibraryIndexer<'_>,
        discovered: &DiscoveredItem,
        mut existing: ScannerMediaItemRow,
        file_stem: &str,
        target: Option<String>,
        mut tv: Option<ResolvedTvHierarchy>,
    ) -> anyhow::Result<()> {
        // Finish all disk reads before reconciling this observation in the DB.
        let (strm_change, replacement_size) = match target.as_deref() {
            Some(url) => (
                SourceChange::for_strm(existing.strm_target.as_deref(), url),
                None,
            ),
            None => (
                SourceChange::Unchanged,
                local_replacement_size(&discovered.media_path, existing.size).await?,
            ),
        };
        if path_covered_by_pending_renames(&scan.pending_renames(), &discovered.media_path) {
            return Ok(());
        }
        let display_name = target
            .as_ref()
            .and_then(|_| decode_percent_encoded_display_text(&existing.name));
        let content_changed = strm_change == SourceChange::Replaced || replacement_size.is_some();
        let siblings = build_external_subtitle_streams(&discovered.subtitle_paths, file_stem);
        let new_target = target.filter(|_| strm_change != SourceChange::Unchanged);
        let write = match self
            .apply_existing_scan(
                scan,
                discovered,
                &mut existing,
                file_stem,
                &mut tv,
                display_name,
                new_target,
                content_changed,
                replacement_size,
                &siblings,
            )
            .await?
        {
            ExistingScanOutcome::Deferred => return Ok(()),
            ExistingScanOutcome::Stale => {
                // The file inventory is no longer authoritative for deletion.
                self.errors
                    .push(format!("File changed during discovery: {}", existing.path));
                return Ok(());
            }
            ExistingScanOutcome::Applied(write) => write,
        };
        if content_changed {
            self.sink
                .invalidated(existing.id, &discovered.media_path)
                .await;
        }
        let (series_id, requeue_name, requeue_year) = if let Some(tv) = tv {
            (
                Some(tv.series.id),
                tv.episode
                    .episode_title
                    .unwrap_or_else(|| file_stem.to_owned()),
                tv.episode.year,
            )
        } else {
            (None, existing.name.clone(), existing.production_year)
        };
        let requeue_type = existing.r#type.clone();
        let episode_identity_reset = write.episode == items::EpisodeStructureUpdate::IdentityReset;
        if write.changed {
            self.changes.updated_count += 1;
            if self.changes.updated_ids.len() < MAX_LIBRARY_CHANGED_ITEM_IDS {
                self.changes.updated_ids.push(existing.id);
            }
        }

        let scheduled = self
            .sink
            .existing(Existing {
                existing,
                discovered,
                content_changed,
                episode_identity_reset,
                name: requeue_name,
                year: requeue_year,
                item_type: requeue_type,
            })
            .await?;
        if let Some(series_id) = series_id
            && (write.episode != items::EpisodeStructureUpdate::Unchanged
                || content_changed
                || scheduled)
        {
            self.changes.touched_series_ids.insert(series_id);
        }
        Ok(())
    }

    async fn new_row(
        scan: &LibraryIndexer<'_>,
        discovered: &DiscoveredItem,
        file_stem: &str,
        tv: Option<ResolvedTvHierarchy>,
        resolved_strm_target: Option<String>,
    ) -> anyhow::Result<MediaItemInsert> {
        let lib = scan.lib;
        let parsed_file_name = parse_media_name(file_stem);
        let movie_folder = (lib.r#type == "movies")
            .then(|| movie_folder_context(&discovered.media_path, scan.library_paths, file_stem))
            .flatten();
        // Keep the STRM file path for reconciliation and the resolved target for playback.
        let (strm_target, container, size) = if let Some(real_path) = resolved_strm_target {
            // Emby treats a .strm item as a STRM container entry. It keeps
            // the target URL/path for playback, but does not derive the
            // item's media info from the target file.
            (Some(real_path), Some("strm".into()), Some(0))
        } else {
            let container = discovered
                .media_path
                .extension()
                .and_then(|e| e.to_str())
                .map(|e| e.to_lowercase());
            let size = probe_metadata(&discovered.media_path)
                .await
                .map_err(|error| ScanReadError::new(&discovered.media_path, error))?
                .len() as i64;
            (None, container, Some(size))
        };

        let mut parent_id = None;
        let mut series_id = None;
        let mut season_id = None;
        let mut index_number = None;
        let mut index_number_end = None;
        let mut parent_index_number = None;
        let (name, year, item_type, extra_data) = if let Some(tv) = tv {
            parent_id = Some(tv.season.id);
            series_id = Some(tv.series.id);
            season_id = Some(tv.season.id);
            index_number = tv.episode.episode_number;
            index_number_end = tv.episode.episode_number_end;
            parent_index_number = tv.episode.season_number;
            (
                tv.episode
                    .episode_title
                    .unwrap_or_else(|| file_stem.to_string()),
                tv.episode.year,
                "Episode".to_string(),
                tv_display_names(&tv.series_display_name, &tv.season_display_name),
            )
        } else {
            let item_type = match lib.r#type.as_str() {
                "movies" => "Movie",
                _ => "Video",
            };
            let (name, year) = movie_folder
                .as_ref()
                .map(|context| (context.name.clone(), context.year))
                .unwrap_or(parsed_file_name);
            (name, year, item_type.to_string(), json!({}))
        };

        let external_subtitle_streams =
            build_external_subtitle_streams(&discovered.subtitle_paths, file_stem);
        Ok(MediaItemInsert {
            sort_name: Some(name.to_lowercase()),
            name,
            item_type: item_type.to_string(),
            library_id: lib.id,
            parent_id,
            series_id,
            season_id,
            index_number,
            index_number_end,
            parent_index_number,
            // path 始终存文件系统路径（strm 文件路径 / 普通媒体文件路径）
            // 用于去重检测和删除检测，保证与 scanned_paths 一致
            path: Some(discovered.media_path.to_string_lossy().into_owned()),
            production_year: year,
            date_created: chrono::Utc::now(),
            container,
            size,
            is_folder: false,
            media_streams: serde_json::Value::Array(external_subtitle_streams),
            // strm 的真实路径/URL 存入强类型 strm_target 列，播放时读取
            strm_target,
            source_group: match (movie_folder, item_type.as_str()) {
                (Some(folder), "Movie") => Some(folder.source_group),
                (None, "Movie" | "Episode") => {
                    loose_release_group(&discovered.media_path, file_stem)
                }
                _ => None,
            },
            extra_data,
            ..MediaItemInsert::default()
        })
    }

    async fn record_insert(
        &mut self,
        scan: &LibraryIndexer<'_>,
        file: NewFile,
        (id, entity_id, created_new_entity): (i64, i64, bool),
    ) -> anyhow::Result<()> {
        let NewFile {
            discovered, row, ..
        } = file;
        let MediaItemInsert {
            name,
            item_type,
            production_year: year,
            series_id,
            ..
        } = row;
        self.changes.inserted += 1;
        if let Some(sid) = series_id {
            self.changes.touched_series_ids.insert(sid);
        }
        if self.changes.inserted_ids.len() < MAX_LIBRARY_CHANGED_ITEM_IDS {
            self.changes.inserted_ids.push(id);
        }
        let is_playable_media = matches!(item_type.as_str(), "Movie" | "Episode");
        if created_new_entity && is_playable_media {
            self.changes.new_entity_ids.insert(entity_id);
        }
        debug!("Added: {} ({})", name, id);
        if scan.skip_enrichment {
            if created_new_entity && is_playable_media && !self.sink.importing() {
                self.changes.skip_enrichment_new_ids.push(id);
            }
        } else {
            self.sink
                .added(Added {
                    id,
                    name,
                    year,
                    item_type,
                    discovered: &discovered,
                    observed_version_path: row.path,
                    is_playable_media,
                })
                .await?;
        }
        Ok(())
    }
}

async fn local_replacement_size(
    path: &Path,
    stored_size: Option<i64>,
) -> Result<Option<i64>, ScanReadError> {
    let Some(stored_size) = stored_size.filter(|size| *size > 0) else {
        return Ok(None);
    };
    let meta = probe_metadata(path)
        .await
        .map_err(|error| ScanReadError::new(path, error))?;
    if !meta.is_file() || meta.len() == 0 || meta.len() == stored_size as u64 {
        return Ok(None);
    }
    i64::try_from(meta.len()).map(Some).map_err(|error| {
        ScanReadError::new(
            path,
            std::io::Error::new(std::io::ErrorKind::InvalidData, error),
        )
    })
}

pub fn is_directory_container(item_type: &str) -> bool {
    matches!(item_type, "Series" | "Season" | "Folder" | "BoxSet")
}

fn build_external_subtitle_streams(
    subtitle_paths: &[PathBuf],
    video_stem: &str,
) -> Vec<serde_json::Value> {
    let mut streams = Vec::with_capacity(subtitle_paths.len());
    let video_stem_lower = video_stem.to_lowercase();
    for (idx, sub_path) in subtitle_paths.iter().enumerate() {
        let Some(ext) = sub_path
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .filter(|e| !e.is_empty())
        else {
            continue;
        };
        let codec = match ext.as_str() {
            "srt" => "subrip",
            "vtt" => "webvtt",
            other => other,
        };
        let is_text = matches!(ext.as_str(), "srt" | "ass" | "ssa" | "vtt");
        let stem = sub_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        let suffix = stem
            .to_lowercase()
            .strip_prefix(&video_stem_lower)
            .map(str::to_string)
            .unwrap_or_default();
        let tokens: Vec<&str> = suffix
            .split(['.', '_', '-'])
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .collect();
        let is_forced = tokens.iter().any(|t| matches!(*t, "forced" | "force"));
        let is_default = tokens.contains(&"default");
        let is_hi = tokens.iter().any(|t| matches!(*t, "sdh" | "hi" | "cc"));
        let language = tokens
            .iter()
            .copied()
            .find(|t| !matches!(*t, "forced" | "force" | "default" | "sdh" | "hi" | "cc"))
            .map(str::to_string);
        let display_title = sub_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("Subtitle")
            .to_string();
        streams.push(serde_json::json!({
            "Index": idx as i32,
            "Type": "Subtitle",
            "Codec": codec,
            "DisplayTitle": display_title,
            "Path": sub_path.to_string_lossy(),
            "IsExternal": true,
            "IsDefault": is_default,
            "IsForced": is_forced,
            "IsHearingImpaired": is_hi,
            "IsTextSubtitleStream": is_text,
            "SupportsExternalStream": true,
            "DeliveryMethod": "External",
            "Language": language,
        }));
    }
    streams
}

fn scan_is_cancelled(cancel_rx: &Option<watch::Receiver<bool>>) -> bool {
    cancel_rx.as_ref().is_some_and(|rx| *rx.borrow())
}

impl LibraryIndexer<'_> {
    pub async fn discover<S: IndexBatchSink>(
        &self,
        scan_targets: Vec<ScanTarget>,
        scan_semaphore: Arc<tokio::sync::Semaphore>,
        sink: S,
    ) -> anyhow::Result<ScanIngestion<S>> {
        let lib = self.lib;
        let opts = self.opts;
        if self.is_incremental_scan {
            info!(
                "Incrementally scanning library: {} ({}) across {} changed target(s)",
                lib.name,
                lib.id,
                scan_targets.len()
            );
        } else {
            info!("Scanning library: {} ({})", lib.name, lib.id);
        }

        let scan_opts = discovery_options(opts);

        // EnableRealtimeMonitor — 已在 watcher 里处理，这里只记录
        let realtime = library_option_bool(opts, "EnableRealtimeMonitor", false);
        if !realtime {
            debug!("Library {}: realtime monitor disabled", lib.name);
        }

        // Stream discovered entries into a bounded queue. This lets a large
        // library scan overlap directory traversal with database ingestion
        // without retaining every DiscoveredItem in memory.
        let (scan_tx, mut scan_rx) = mpsc::channel(512);

        let cancel_rx_for_walk = self.cancel_rx.clone();
        let roots = self.library_paths.to_vec();
        let protection = Arc::clone(self.protection);
        let scan_task = tokio::spawn(async move {
            let mut errors = Vec::new();
            let mut excluded_prefixes = Vec::new();
            let mut timed_out_roots = HashSet::new();
            for target in scan_targets {
                if scan_tx.is_closed() || scan_is_cancelled(&cancel_rx_for_walk) {
                    break;
                }
                let root = scan_root_for_path(&roots, target.path());
                if timed_out_roots.contains(root) || path_backed_off(&protection, target.path()) {
                    errors.push(format!(
                        "Skipping backed-off path {}",
                        target.path().display()
                    ));
                    continue;
                }
                let mut batch = scan_targets_stream_with_options_cancelable(
                    std::slice::from_ref(&target),
                    Arc::clone(&scan_semaphore),
                    &scan_opts,
                    &scan_tx,
                    cancel_rx_for_walk.clone(),
                )
                .await?;
                if !batch.timed_out_directories.is_empty() {
                    record_mount_failure(&protection, root);
                    timed_out_roots.insert(root.to_path_buf());
                }
                if batch.incomplete {
                    errors.push(format!(
                        "Incomplete directory discovery under {}",
                        target.path().display()
                    ));
                }
                excluded_prefixes.append(&mut batch.excluded_prefixes);
                errors.append(&mut batch.errors);
            }
            Ok::<_, emby_scanner::ScannerError>((errors, excluded_prefixes))
        });

        let mut ingestion = ScanIngestion::new(sink);
        let mut batch = Vec::with_capacity(256);
        while scan_rx.recv_many(&mut batch, 256).await > 0 {
            if scan_is_cancelled(self.cancel_rx) {
                break;
            }
            // The queued migration owns the destination and will rescan it.
            // Record it for inventory without creating a competing version.
            let moves = self.pending_renames();
            batch.retain(|item| {
                if path_covered_by_pending_renames(&moves, &item.media_path) {
                    ingestion
                        .scanned_paths
                        .push(item.media_path.to_string_lossy().into_owned());
                    return false;
                }
                true
            });
            if !batch.is_empty() {
                ingestion.ingest_batch(self, &mut batch).await?;
            }
        }
        drop(scan_rx);
        let (mut errors, mut excluded_prefixes) = scan_task
            .await
            .map_err(|error| anyhow::anyhow!("Scanner task failed: {error}"))??;
        excluded_prefixes.sort_unstable();
        excluded_prefixes.dedup();
        ingestion.changes.excluded_prefixes = excluded_prefixes;
        errors.append(&mut ingestion.errors);
        ingestion.errors = errors;
        Ok(ingestion)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_stops_between_items_without_processing_duplicates() {
        let (tx, rx) = watch::channel(false);
        let cancel = Some(rx);
        let paths = ["a", "a", "b", "c"].map(str::to_owned);
        let mut batch = paths
            .iter()
            .map(|path| DiscoveredItem {
                media_path: PathBuf::from(path),
                nfo_path: None,
                subtitle_paths: vec![],
                image_paths: vec![],
                mediainfo_sidecar_path: None,
            })
            .collect();
        let mut pending = pending_batch_items(&mut batch, &paths, &cancel);
        assert_eq!(pending.next().map(|(_, path)| path.as_str()), Some("a"));
        assert_eq!(pending.next().map(|(_, path)| path.as_str()), Some("b"));
        tx.send_replace(true);
        assert!(pending.next().is_none());
    }

    #[test]
    fn pre_commit_pending_rename_guard_filters_newly_protected_files() {
        let make_new_file = |path: &str| NewFile {
            discovered: DiscoveredItem {
                media_path: PathBuf::from(path),
                nfo_path: None,
                subtitle_paths: vec![],
                image_paths: vec![],
                mediainfo_sidecar_path: None,
            },
            row: MediaItemInsert::default(),
            file_stem: "ep".into(),
        };
        let mut pending = vec![
            make_new_file("/tv/Show/Season 1/S01E01.mkv"),
            make_new_file("/tv/Show/Season 10/S10E01.mkv"),
            make_new_file("/tv/Other/Season 1/S01E01.mkv"),
        ];
        let moves = vec![Arc::new(RenamePaths {
            from: PathBuf::from("/tv/Show/Season 1"),
            to: PathBuf::from("/tv/Show/Season 01"),
        })];
        retain_unprotected_pending_files(&mut pending, &moves);
        let remaining: Vec<_> = pending
            .iter()
            .map(|f| f.discovered.media_path.as_path())
            .collect();
        assert_eq!(
            remaining,
            vec![
                Path::new("/tv/Show/Season 10/S10E01.mkv"),
                Path::new("/tv/Other/Season 1/S01E01.mkv"),
            ]
        );
    }

    #[test]
    fn missing_tv_parent_id_matches_only_confirmed_missing_parent_of_item() {
        let missing_series = emby_db::DbError::NotFound("Missing parent 10".into());
        assert_eq!(
            missing_tv_parent_id(&missing_series, Some(10), Some(20)),
            Some(10)
        );
        assert_eq!(
            missing_tv_parent_id(&missing_series, Some(99), Some(20)),
            None
        );
        assert_eq!(missing_tv_parent_id(&missing_series, None, None), None);

        let cross_library =
            emby_db::DbError::ValidationError("Parent 10 is outside library 1".into());
        assert_eq!(
            missing_tv_parent_id(&cross_library, Some(10), Some(20)),
            None
        );

        let inconsistent = emby_db::DbError::ValidationError("Inconsistent TV parents".into());
        assert_eq!(
            missing_tv_parent_id(&inconsistent, Some(10), Some(20)),
            None
        );
    }
}
