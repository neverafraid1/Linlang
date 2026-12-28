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
pub struct ScanIngestion<S> {
    // A sorted vector avoids retaining an additional hash table for full scans.
    pub scanned_paths: Vec<String>,
    pub changes: ScanChanges,
    pub sink: S,
    pub errors: Vec<String>,
    skipped_roots: std::collections::HashSet<std::path::PathBuf>,
    tv_cache: TvScanHierarchyCache,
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
        let mut batch_seen = std::collections::HashSet::with_capacity(discovered_batch.len());
        for (discovered, path_str) in discovered_batch.drain(..).zip(&batch_paths) {
            if !batch_seen.insert(path_str) {
                continue;
            }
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
            if let Err(error) = self.ingest_item(scan, discovered, existing).await {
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
        Ok(())
    }

    async fn ingest_item(
        &mut self,
        scan: &LibraryIndexer<'_>,
        discovered: DiscoveredItem,
        existing: Option<ScannerMediaItemRow>,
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

        let replace_id = match existing {
            Some(mut existing) if tv.is_none() || existing.r#type == "Episode" => {
                let source_change = self
                    .refresh_source(
                        scan,
                        &discovered,
                        &mut existing,
                        resolved_strm_target.as_deref(),
                    )
                    .await?;
                return self
                    .update_existing(scan, &discovered, existing, &file_stem, source_change, tv)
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
                Some(existing.id)
            }
            None => None,
        };
        self.insert_new(
            scan,
            discovered,
            file_stem,
            tv,
            resolved_strm_target,
            replace_id,
        )
        .await
    }

    async fn refresh_source(
        &self,
        scan: &LibraryIndexer<'_>,
        discovered: &DiscoveredItem,
        existing: &mut ScannerMediaItemRow,
        resolved_strm_target: Option<&str>,
    ) -> anyhow::Result<SourceChange> {
        if let Some(strm_target) = resolved_strm_target {
            let change = SourceChange::for_strm(existing.strm_target.as_deref(), strm_target);
            if let Some(decoded_name) = decode_percent_encoded_display_text(&existing.name) {
                items::update_scanned_display_name(scan.db, existing.id, &decoded_name).await?;
                info!(
                    "Decoded URL-escaped STRM display name: '{}' -> '{}'",
                    existing.name, decoded_name
                );
                existing.name = decoded_name;
                if change == SourceChange::Unchanged {
                    return Ok(SourceChange::Updated);
                }
            }
            match change {
                SourceChange::Unchanged => return Ok(change),
                SourceChange::Updated => {
                    items::update_strm_target(scan.db, existing.id, strm_target).await?
                }
                SourceChange::Replaced => {
                    invalidate_version_media_info(
                        scan.db,
                        &self.sink,
                        existing.id,
                        &discovered.media_path,
                        Some(strm_target),
                    )
                    .await?;
                    existing.size = None;
                }
            }
            existing.strm_target = Some(strm_target.to_owned());
            info!(item_id = existing.id, ?change, "Updated STRM target");
            return Ok(change);
        }
        if media_streams_are_missing(&existing.media_streams) {
            return Ok(SourceChange::Unchanged);
        }
        self.refresh_local_size(scan, discovered, existing).await
    }

    // In-place upgrades at the same path invalidate technical streams and preview caches.
    async fn refresh_local_size(
        &self,
        scan: &LibraryIndexer<'_>,
        discovered: &DiscoveredItem,
        existing: &ScannerMediaItemRow,
    ) -> anyhow::Result<SourceChange> {
        let Some(stored_size) = existing.size.filter(|s| *s > 0) else {
            return Ok(SourceChange::Unchanged);
        };
        let meta = probe_metadata(&discovered.media_path)
            .await
            .map_err(|error| ScanReadError::new(&discovered.media_path, error))?;
        if !meta.is_file()
            || !i64::try_from(meta.len()).is_ok_and(|size| size > 0 && size != stored_size)
        {
            return Ok(SourceChange::Unchanged);
        }
        invalidate_version_media_info(
            scan.db,
            &self.sink,
            existing.id,
            &discovered.media_path,
            None,
        )
        .await?;
        info!(
            item_id = %existing.id,
            path = %discovered.media_path.display(),
            stored_size,
            disk_size = meta.len(),
            "Local media file size changed, invalidated stored media info and preview caches"
        );
        Ok(SourceChange::Replaced)
    }

    async fn update_existing(
        &mut self,
        scan: &LibraryIndexer<'_>,
        discovered: &DiscoveredItem,
        existing: ScannerMediaItemRow,
        file_stem: &str,
        source_change: SourceChange,
        tv: Option<ResolvedTvHierarchy>,
    ) -> anyhow::Result<()> {
        // Technical invalidation retains external streams in the database.
        // Compare the original projection even when the media content changed.
        let siblings = build_external_subtitle_streams(&discovered.subtitle_paths, file_stem);
        let content_changed = source_change == SourceChange::Replaced;
        let subtitles_changed = existing
            .sync_external_subtitles(scan.db, &siblings, scan.managed_subtitles_dir)
            .await?;
        let (episode_identity_reset, touched_tv_series, requeue_name, requeue_year, requeue_type) =
            if let Some(tv) = tv {
                let parsed_episode_name = tv
                    .episode
                    .episode_title
                    .clone()
                    .unwrap_or_else(|| file_stem.to_string());
                let managed_extra_patch =
                    tv_display_names(&tv.series_display_name, &tv.season_display_name);
                let extra_managed_differs = existing.extra_data.get("SeriesName")
                    != managed_extra_patch.get("SeriesName")
                    || existing.extra_data.get("SeasonName")
                        != managed_extra_patch.get("SeasonName");
                let needs_structure_update = existing.parent_id != Some(tv.season.id)
                    || existing.series_id != Some(tv.series.id)
                    || existing.season_id != Some(tv.season.id)
                    || existing.index_number != tv.episode.episode_number
                    || existing.parent_index_number != tv.episode.season_number
                    || extra_managed_differs;
                let structure_update = if needs_structure_update {
                    items::update_tv_episode_structure(
                        scan.db,
                        existing.id,
                        tv.season.id,
                        tv.series.id,
                        tv.season.id,
                        tv.episode.episode_number,
                        tv.episode.season_number,
                        &managed_extra_patch,
                    )
                    .await?
                } else {
                    items::EpisodeStructureUpdate::Unchanged
                };
                (
                    structure_update == items::EpisodeStructureUpdate::IdentityReset,
                    Some((tv.series.id, needs_structure_update)),
                    parsed_episode_name,
                    tv.episode.year,
                    "Episode".to_string(),
                )
            } else {
                (
                    false,
                    None,
                    existing.name.clone(),
                    existing.production_year,
                    existing.r#type.clone(),
                )
            };

        if subtitles_changed
            || source_change != SourceChange::Unchanged
            || touched_tv_series.is_some_and(|(_, changed)| changed)
        {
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
        if let Some((series_id, structure_changed)) = touched_tv_series
            && (structure_changed || content_changed || scheduled)
        {
            self.changes.touched_series_ids.insert(series_id);
        }
        Ok(())
    }

    async fn insert_new(
        &mut self,
        scan: &LibraryIndexer<'_>,
        discovered: DiscoveredItem,
        file_stem: String,
        tv: Option<ResolvedTvHierarchy>,
        resolved_strm_target: Option<String>,
        replace_id: Option<i64>,
    ) -> anyhow::Result<()> {
        let lib = scan.lib;
        let parsed_file_name = parse_media_name(&file_stem);
        let movie_folder = (lib.r#type == "movies")
            .then(|| movie_folder_context(&discovered.media_path, scan.library_paths, &file_stem))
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
        let mut parent_index_number = None;
        let (name, year, item_type, extra_data) = if let Some(tv) = tv {
            parent_id = Some(tv.season.id);
            series_id = Some(tv.series.id);
            season_id = Some(tv.season.id);
            index_number = tv.episode.episode_number;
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
            build_external_subtitle_streams(&discovered.subtitle_paths, &file_stem);
        let row = MediaItemInsert {
            name: name.clone(),
            sort_name: Some(name.to_lowercase()),
            item_type: item_type.to_string(),
            library_id: lib.id,
            parent_id,
            series_id,
            season_id,
            index_number,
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
                    loose_release_group(&discovered.media_path, &file_stem)
                }
                _ => None,
            },
            extra_data,
            ..MediaItemInsert::default()
        };

        let (id, entity_id, created_new_entity) = match replace_id {
            Some(old_id) => {
                let (id, entity_id, created, cleanup) =
                    items::replace_version_with_insert(scan.db, old_id, &row).await?;
                self.sink.replaced(&cleanup).await;
                (id, entity_id, created)
            }
            None => items::insert_with_status(scan.db, &row).await?,
        };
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

async fn invalidate_version_media_info(
    db: &emby_db::PgPool,
    sink: &impl IndexBatchSink,
    id: i64,
    path: &Path,
    target: Option<&str>,
) -> anyhow::Result<()> {
    items::replace_media_content(db, id, target).await?;
    sink.invalidated(id, path).await;
    Ok(())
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
                errors.append(&mut batch.errors);
            }
            Ok::<_, emby_scanner::ScannerError>(errors)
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
                if moves.iter().any(|paths| paths.covers(&item.media_path)) {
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
        let mut errors = scan_task
            .await
            .map_err(|error| anyhow::anyhow!("Scanner task failed: {error}"))??;
        errors.append(&mut ingestion.errors);
        ingestion.errors = errors;
        Ok(ingestion)
    }
}
