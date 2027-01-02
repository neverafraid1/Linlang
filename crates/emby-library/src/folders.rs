use crate::{
    hierarchy::*,
    ingestion::{Folder, IndexBatchSink},
    mount::*,
    reconcile::LibraryIndexer,
};
use emby_scanner::naming::*;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

type FolderLocalAssets = (Option<PathBuf>, Vec<PathBuf>);

#[derive(Default, Clone)]
struct DirCachedAssets {
    series: Option<FolderLocalAssets>,
    season: Option<FolderLocalAssets>,
}

impl DirCachedAssets {
    fn slot(&self, kind: &str) -> Option<&FolderLocalAssets> {
        if kind.eq_ignore_ascii_case("Series") {
            self.series.as_ref()
        } else if kind.eq_ignore_ascii_case("Season") {
            self.season.as_ref()
        } else {
            None
        }
    }

    fn set_slot(&mut self, kind: &str, assets: FolderLocalAssets) {
        if kind.eq_ignore_ascii_case("Series") {
            self.series = Some(assets);
        } else if kind.eq_ignore_ascii_case("Season") {
            self.season = Some(assets);
        }
    }
}

type FolderLocalAssetCache = std::collections::HashMap<PathBuf, DirCachedAssets>;

#[derive(Default)]
pub(super) struct TvScanHierarchyCache {
    series: std::collections::HashMap<SeriesScanKey, Arc<HierarchyItem>>,
    seasons: std::collections::HashMap<(i64, Option<i32>), Arc<HierarchyItem>>,
    attempted_season_dirs: std::collections::HashSet<(i64, Option<i32>, PathBuf)>,
    folder_local: FolderLocalAssetCache,
    submitted_folders: std::collections::HashSet<(i64, &'static str, Option<PathBuf>)>,
}

impl TvScanHierarchyCache {
    /// Populate folder-level TV assets directly from a complete scanner
    /// directory listing so Series/Season resolution avoids a second `read_dir`.
    pub(super) fn record_dir_assets(&mut self, assets: emby_scanner::scanner::ScannedDirAssets) {
        self.folder_local.insert(
            assets.dir,
            DirCachedAssets {
                series: Some((assets.series_nfo, assets.series_images)),
                season: Some((assets.season_nfo, assets.season_images)),
            },
        );
    }

    pub(super) fn should_submit_folder(
        &self,
        item_id: i64,
        kind: &'static str,
        dir_path: Option<&Path>,
    ) -> bool {
        !self
            .submitted_folders
            .contains(&(item_id, kind, dir_path.map(Path::to_path_buf)))
    }

    pub(super) fn mark_folder_submitted(
        &mut self,
        item_id: i64,
        kind: &'static str,
        dir_path: Option<&Path>,
    ) {
        self.submitted_folders
            .insert((item_id, kind, dir_path.map(Path::to_path_buf)));
    }

    /// Allow a cached synthetic Season (e.g. first created without a valid
    /// `season_dir`) to claim a matching directory supplied by a later episode
    /// in the same scan, while avoiding redundant DB probes for an already
    /// attempted colliding directory.
    pub(super) fn should_refresh_cached_season(
        &self,
        series_id: i64,
        season_number: Option<i32>,
        cached: &HierarchyItem,
        season_dir: Option<&PathBuf>,
    ) -> bool {
        let Some(dir) = season_dir else {
            return false;
        };
        let dir_str = dir.to_string_lossy();
        cached.version_path.as_deref() != Some(dir_str.as_ref())
            && !self
                .attempted_season_dirs
                .contains(&(series_id, season_number, dir.clone()))
    }

    /// Evict a vanished synthetic Series or Season (and any dependent Season
    /// entries / attempted-directory claims) after a confirmed `MissingParent`.
    pub(super) fn evict_parent(&mut self, missing_id: i64) -> bool {
        let before_series = self.series.len();
        self.series.retain(|_, item| item.id != missing_id);
        let before_seasons = self.seasons.len();
        let mut evicted_ids = std::collections::HashSet::from([missing_id]);
        self.seasons.retain(|(series_id, _), item| {
            let keep = *series_id != missing_id && item.id != missing_id;
            if !keep {
                evicted_ids.insert(item.id);
            }
            keep
        });
        self.attempted_season_dirs
            .retain(|(series_id, season_number, _)| {
                *series_id != missing_id && self.seasons.contains_key(&(*series_id, *season_number))
            });
        self.submitted_folders
            .retain(|(id, _, _)| !evicted_ids.contains(id));
        self.series.len() != before_series || self.seasons.len() != before_seasons
    }
}

pub(super) struct ResolvedTvHierarchy {
    pub(super) episode: ParsedEpisodeName,
    pub(super) series: Arc<HierarchyItem>,
    pub(super) season: Arc<HierarchyItem>,
    pub(super) series_display_name: String,
    pub(super) season_display_name: String,
}

/// Discover `tvshow.nfo` / `season.nfo` and folder-level artwork (`poster.*`,
/// `fanart.*`, `clearlogo.*`, `banner.*`, `thumb.*`, `landscape.*`, etc.) in a
/// TV Series or Season directory.
async fn discover_tv_folder_local_metadata(
    dir: &Path,
    item_type: &str,
) -> std::io::Result<FolderLocalAssets> {
    let expected_nfo = if item_type.eq_ignore_ascii_case("Series") {
        "tvshow.nfo"
    } else if item_type.eq_ignore_ascii_case("Season") {
        "season.nfo"
    } else {
        return Ok((None, Vec::new()));
    };
    let mut entries =
        run_mount_probe_with_timeout(MOUNT_PROBE_TIMEOUT, "TV folder", tokio::fs::read_dir(dir))
            .await?;
    let mut nfo_path = None;
    let mut image_paths = Vec::new();
    while let Some(entry) =
        run_mount_probe_with_timeout(MOUNT_PROBE_TIMEOUT, "TV folder entry", entries.next_entry())
            .await?
    {
        let path = entry.path();
        let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if nfo_path.is_none() && file_name.eq_ignore_ascii_case(expected_nfo) {
            nfo_path = Some(path);
            continue;
        }
        if emby_scanner::scanner::is_tv_folder_artwork(&path, item_type) {
            image_paths.push(path);
        }
    }
    image_paths.sort();
    Ok((nfo_path, image_paths))
}

async fn ensure_tv_folder_local_cached(
    cache: &mut TvScanHierarchyCache,
    dir: Option<&Path>,
    kind: &'static str,
) -> Result<(), ScanReadError> {
    let Some(dir) = dir else {
        return Ok(());
    };
    if cache
        .folder_local
        .get(dir)
        .and_then(|entry| entry.slot(kind))
        .is_some()
    {
        return Ok(());
    }
    let discovered = discover_tv_folder_local_metadata(dir, kind)
        .await
        .map_err(|error| ScanReadError::new(dir, error))?;
    cache
        .folder_local
        .entry(dir.to_path_buf())
        .or_default()
        .set_slot(kind, discovered);
    Ok(())
}

fn cached_tv_folder_assets(
    cache: &TvScanHierarchyCache,
    dir: Option<&Path>,
    kind: &'static str,
) -> FolderLocalAssets {
    dir.and_then(|path| cache.folder_local.get(path))
        .and_then(|entry| entry.slot(kind))
        .cloned()
        .unwrap_or_else(|| (None, Vec::new()))
}

fn cached_tv_folder_nfo(
    cache: &TvScanHierarchyCache,
    dir: Option<&Path>,
    kind: &'static str,
) -> Option<PathBuf> {
    dir.and_then(|path| cache.folder_local.get(path))
        .and_then(|entry| entry.slot(kind))
        .and_then(|(nfo, _)| nfo.clone())
}

async fn resolve_series_and_season(
    scan: &LibraryIndexer<'_>,
    episode: &ParsedEpisodeName,
    series_nfo: Option<&Path>,
    prefer_parsed_unscraped_name: bool,
    cache: &mut TvScanHierarchyCache,
) -> anyhow::Result<(Arc<HierarchyItem>, Arc<HierarchyItem>, String)> {
    let library_id = scan.lib.id;
    let series_key = series_scan_key(episode);
    let mut retried_stale_series = false;

    loop {
        let (series, series_from_cache) = if let Some(series) = cache.series.get(&series_key) {
            (Arc::clone(series), true)
        } else {
            let mut series = ensure_series_item(
                scan.db,
                library_id,
                &episode.series_name,
                &episode.series_search_name,
                episode.year,
                episode.series_dir.as_deref(),
                series_nfo,
                scan.read_series_local_metadata,
            )
            .await?;
            if prefer_parsed_unscraped_name
                && (!series.has_provider_ids || series.display_name.is_none())
            {
                series.display_name = Some(episode.series_name.clone());
            }
            let series = Arc::new(series);
            cache.series.insert(series_key.clone(), Arc::clone(&series));
            (series, false)
        };

        let series_display_name = series
            .display_name
            .clone()
            .unwrap_or_else(|| episode.series_name.clone());
        let season_key = (series.id, episode.season_number);
        let cached_season = cache.seasons.get(&season_key);
        let season = match cached_season {
            Some(season)
                if !cache.should_refresh_cached_season(
                    series.id,
                    episode.season_number,
                    season,
                    episode.season_dir.as_ref(),
                ) =>
            {
                Arc::clone(season)
            }
            _ => match ensure_season_item(
                scan.db,
                library_id,
                series.id,
                &series_display_name,
                episode.season_number,
                episode.season_dir.as_deref(),
            )
            .await
            {
                Ok(resolved) => {
                    if let Some(dir) = episode.season_dir.as_ref() {
                        cache.attempted_season_dirs.insert((
                            series.id,
                            episode.season_number,
                            dir.clone(),
                        ));
                    }
                    let resolved = Arc::new(resolved);
                    cache.seasons.insert(season_key, Arc::clone(&resolved));
                    resolved
                }
                Err(error)
                    if !retried_stale_series
                        && series_from_cache
                        && error
                            .downcast_ref::<emby_db::DbError>()
                            .and_then(emby_db::DbError::missing_parent_id)
                            == Some(series.id) =>
                {
                    tracing::info!(
                        library_id,
                        stale_series_id = series.id,
                        "Evicting stale cached series after concurrent merge/delete and retrying once"
                    );
                    cache.evict_parent(series.id);
                    retried_stale_series = true;
                    continue;
                }
                Err(error) => return Err(error),
            },
        };
        return Ok((series, season, series_display_name));
    }
}

pub(super) async fn resolve_tv_episode_hierarchy(
    scan: &LibraryIndexer<'_>,
    file_stem: &str,
    media_path: &Path,
    enqueue_metadata: bool,
    prefer_parsed_unscraped_name: bool,
    cache: &mut TvScanHierarchyCache,
    sink: &mut impl IndexBatchSink,
) -> anyhow::Result<ResolvedTvHierarchy> {
    let episode = parse_episode_name_for_path(file_stem, media_path, scan.library_paths);
    ensure_tv_folder_local_cached(cache, episode.series_dir.as_deref(), "Series").await?;
    ensure_tv_folder_local_cached(cache, episode.season_dir.as_deref(), "Season").await?;
    let series_nfo = cached_tv_folder_nfo(cache, episode.series_dir.as_deref(), "Series");

    let (series, season, series_display_name) = resolve_series_and_season(
        scan,
        &episode,
        series_nfo.as_deref(),
        prefer_parsed_unscraped_name,
        cache,
    )
    .await?;

    let season_display_name = season
        .display_name
        .clone()
        .unwrap_or_else(|| season_display_name(episode.season_number));
    if enqueue_metadata {
        let series_dir = episode.series_dir.as_deref();
        if cache.should_submit_folder(series.id, "Series", series_dir) {
            let (nfo, images) = cached_tv_folder_assets(cache, series_dir, "Series");
            sink.folder(Folder {
                item: &series,
                kind: "Series",
                name: &episode.series_search_name,
                year: episode.year,
                path: series_dir,
                nfo,
                images,
            })
            .await?;
            cache.mark_folder_submitted(series.id, "Series", series_dir);
        }
        let season_dir = episode.season_dir.as_deref();
        if cache.should_submit_folder(season.id, "Season", season_dir) {
            let (nfo, images) = cached_tv_folder_assets(cache, season_dir, "Season");
            sink.folder(Folder {
                item: &season,
                kind: "Season",
                name: &season_display_name,
                year: None,
                path: season_dir,
                nfo,
                images,
            })
            .await?;
            cache.mark_folder_submitted(season.id, "Season", season_dir);
        }
    }
    Ok(ResolvedTvHierarchy {
        episode,
        series,
        season,
        series_display_name,
        season_display_name,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn synthetic_item(id: i64, version_path: Option<&str>) -> HierarchyItem {
        HierarchyItem {
            id,
            version_path: version_path.map(str::to_owned),
            catalog_changed: false,
            needs_scrape: true,
            force_title_search: false,
            display_name: None,
            image_tags: serde_json::json!({}),
            backdrop_image_tags: serde_json::json!([]),
            has_provider_ids: false,
        }
    }

    #[test]
    fn season_cache_allows_claiming_directory_after_pathless_first_episode() {
        let mut cache = TvScanHierarchyCache::default();
        let pathless = synthetic_item(20, None);
        let specials_dir = PathBuf::from("/tv/Show/Specials");
        let alt_dir = PathBuf::from("/tv/Show/Season 0");

        assert!(!cache.should_refresh_cached_season(10, Some(0), &pathless, None));
        assert!(cache.should_refresh_cached_season(10, Some(0), &pathless, Some(&specials_dir)));

        // Once claimed, matching directory hits cache directly.
        let claimed = synthetic_item(20, Some("/tv/Show/Specials"));
        assert!(!cache.should_refresh_cached_season(10, Some(0), &claimed, Some(&specials_dir)));

        // If claiming a colliding dir left version_path = None, do not re-query the same dir repeatedly.
        cache
            .attempted_season_dirs
            .insert((10, Some(0), specials_dir.clone()));
        assert!(!cache.should_refresh_cached_season(10, Some(0), &pathless, Some(&specials_dir)));
        // A different valid directory can still claim the season.
        assert!(cache.should_refresh_cached_season(10, Some(0), &pathless, Some(&alt_dir)));
    }

    #[test]
    fn evict_parent_cascades_series_to_seasons_and_preserves_healthy_parents() {
        let mut cache = TvScanHierarchyCache::default();
        let key_a = SeriesScanKey::Directory(PathBuf::from("/tv/ShowA"));
        let key_b = SeriesScanKey::Directory(PathBuf::from("/tv/ShowB"));
        cache
            .series
            .insert(key_a.clone(), Arc::new(synthetic_item(10, None)));
        cache
            .series
            .insert(key_b.clone(), Arc::new(synthetic_item(20, None)));
        cache
            .seasons
            .insert((10, Some(1)), Arc::new(synthetic_item(11, None)));
        cache
            .seasons
            .insert((10, Some(2)), Arc::new(synthetic_item(12, None)));
        cache
            .seasons
            .insert((20, Some(1)), Arc::new(synthetic_item(21, None)));
        cache
            .attempted_season_dirs
            .insert((10, Some(1), PathBuf::from("/tv/ShowA/Season 1")));
        cache
            .attempted_season_dirs
            .insert((20, Some(1), PathBuf::from("/tv/ShowB/Season 1")));

        // Evicting a single season leaves its parent series and siblings intact.
        assert!(cache.evict_parent(11));
        assert!(cache.series.contains_key(&key_a));
        assert!(!cache.seasons.contains_key(&(10, Some(1))));
        assert!(cache.seasons.contains_key(&(10, Some(2))));
        assert!(!cache.attempted_season_dirs.contains(&(
            10,
            Some(1),
            PathBuf::from("/tv/ShowA/Season 1")
        )));

        // Evicting a series cascades to all remaining seasons under that series only.
        assert!(cache.evict_parent(10));
        assert!(!cache.series.contains_key(&key_a));
        assert!(!cache.seasons.contains_key(&(10, Some(2))));
        assert!(cache.series.contains_key(&key_b));
        assert!(cache.seasons.contains_key(&(20, Some(1))));
        assert!(!cache.evict_parent(999));
    }

    #[tokio::test]
    async fn recorded_dir_assets_avoid_second_read_dir_while_uncached_dirs_fall_back() {
        let mut cache = TvScanHierarchyCache::default();
        // A path that does not exist on disk proves no read_dir runs once recorded.
        let virtual_series = PathBuf::from("/nonexistent-virtual-mount/Show");
        let expected_nfo = virtual_series.join("tvshow.nfo");
        let expected_poster = virtual_series.join("poster.tbn");
        cache.record_dir_assets(emby_scanner::scanner::ScannedDirAssets {
            dir: virtual_series.clone(),
            series_nfo: Some(expected_nfo.clone()),
            series_images: vec![expected_poster.clone()],
            season_nfo: None,
            season_images: vec![],
        });
        ensure_tv_folder_local_cached(&mut cache, Some(virtual_series.as_path()), "Series")
            .await
            .unwrap();
        assert_eq!(
            cached_tv_folder_assets(&cache, Some(virtual_series.as_path()), "Series"),
            (Some(expected_nfo), vec![expected_poster])
        );

        // Uncached directory (e.g. parent Series dir during incremental Season scan)
        // still falls back to discover_tv_folder_local_metadata on disk.
        let temp = tempfile::tempdir().unwrap();
        let disk_dir = temp.path().join("Show");
        tokio::fs::create_dir_all(&disk_dir).await.unwrap();
        let nfo = disk_dir.join("tvshow.nfo");
        let poster = disk_dir.join("poster.tbn");
        let ignored_tiff = disk_dir.join("poster.tiff");
        tokio::fs::write(&nfo, "<tvshow/>").await.unwrap();
        tokio::fs::write(&poster, b"img").await.unwrap();
        tokio::fs::write(&ignored_tiff, b"img").await.unwrap();
        ensure_tv_folder_local_cached(&mut cache, Some(disk_dir.as_path()), "Series")
            .await
            .unwrap();
        assert_eq!(
            cached_tv_folder_assets(&cache, Some(disk_dir.as_path()), "Series"),
            (Some(nfo), vec![poster])
        );
    }

    #[test]
    fn folder_sink_dedup_keys_by_item_kind_and_dir_path_and_clears_on_eviction() {
        let mut cache = TvScanHierarchyCache::default();
        let dir_a = Path::new("/mnt/disk1/Show");
        let dir_b = Path::new("/mnt/disk2/Show");

        assert!(cache.should_submit_folder(10, "Series", Some(dir_a)));
        cache.mark_folder_submitted(10, "Series", Some(dir_a));
        // Duplicate (item_id, kind, dir_path) is suppressed.
        assert!(!cache.should_submit_folder(10, "Series", Some(dir_a)));
        // Second physical dir for the SAME synthetic container MUST still submit.
        assert!(cache.should_submit_folder(10, "Series", Some(dir_b)));
        // Different kind or None path is distinct.
        assert!(cache.should_submit_folder(10, "Series", None));
        assert!(cache.should_submit_folder(10, "Season", Some(dir_a)));

        // Evicting a Series also clears submitted folder entries for it and its Seasons.
        cache.series.insert(
            SeriesScanKey::Directory(dir_a.to_path_buf()),
            Arc::new(synthetic_item(10, None)),
        );
        cache
            .seasons
            .insert((10, Some(1)), Arc::new(synthetic_item(11, None)));
        cache.mark_folder_submitted(11, "Season", Some(Path::new("/mnt/disk1/Show/Season 1")));
        assert!(cache.evict_parent(10));
        assert!(cache.should_submit_folder(10, "Series", Some(dir_a)));
        assert!(cache.should_submit_folder(
            11,
            "Season",
            Some(Path::new("/mnt/disk1/Show/Season 1"))
        ));
    }
}
