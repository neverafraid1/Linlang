use crate::{
    hierarchy::*,
    ingestion::{Folder, IndexBatchSink},
    mount::*,
    reconcile::LibraryIndexer,
};
use emby_scanner::naming::*;
use std::path::{Path, PathBuf};
type FolderLocalAssets = (Option<PathBuf>, Vec<PathBuf>);
type FolderLocalAssetCache = std::collections::HashMap<(PathBuf, &'static str), FolderLocalAssets>;

#[derive(Default)]
pub(super) struct TvScanHierarchyCache {
    series: std::collections::HashMap<SeriesScanKey, HierarchyItem>,
    seasons: std::collections::HashMap<(i64, Option<i32>), HierarchyItem>,
    attempted_season_dirs: std::collections::HashSet<(i64, Option<i32>, PathBuf)>,
    folder_local: FolderLocalAssetCache,
}

impl TvScanHierarchyCache {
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
        self.seasons
            .retain(|(series_id, _), item| *series_id != missing_id && item.id != missing_id);
        self.attempted_season_dirs
            .retain(|(series_id, season_number, _)| {
                *series_id != missing_id && self.seasons.contains_key(&(*series_id, *season_number))
            });
        self.series.len() != before_series || self.seasons.len() != before_seasons
    }
}

pub(super) struct ResolvedTvHierarchy {
    pub(super) episode: ParsedEpisodeName,
    pub(super) series: HierarchyItem,
    pub(super) season: HierarchyItem,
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

async fn cached_tv_folder_local(
    cache: &mut TvScanHierarchyCache,
    dir: Option<&PathBuf>,
    kind: &'static str,
) -> Result<FolderLocalAssets, ScanReadError> {
    let Some(dir) = dir else {
        return Ok((None, Vec::new()));
    };
    let key = (dir.clone(), kind);
    if let Some(cached) = cache.folder_local.get(&key) {
        return Ok(cached.clone());
    }
    let discovered = discover_tv_folder_local_metadata(dir, kind)
        .await
        .map_err(|error| ScanReadError::new(dir, error))?;
    cache.folder_local.insert(key, discovered.clone());
    Ok(discovered)
}

async fn resolve_series_and_season(
    scan: &LibraryIndexer<'_>,
    episode: &ParsedEpisodeName,
    series_nfo: Option<&Path>,
    prefer_parsed_unscraped_name: bool,
    cache: &mut TvScanHierarchyCache,
) -> anyhow::Result<(HierarchyItem, HierarchyItem, String)> {
    let library_id = scan.lib.id;
    let series_key = series_scan_key(episode);
    let mut retried_stale_series = false;

    loop {
        let (series, series_from_cache) = if let Some(series) = cache.series.get(&series_key) {
            (series.clone(), true)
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
            cache.series.insert(series_key.clone(), series.clone());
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
                season.clone()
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
                    cache.seasons.insert(season_key, resolved.clone());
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
    let (series_nfo, series_images) =
        cached_tv_folder_local(cache, episode.series_dir.as_ref(), "Series").await?;
    let (season_nfo, season_images) =
        cached_tv_folder_local(cache, episode.season_dir.as_ref(), "Season").await?;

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
        sink.folder(Folder {
            item: &series,
            kind: "Series",
            name: &episode.series_search_name,
            year: episode.year,
            path: episode.series_dir.as_deref(),
            nfo: series_nfo,
            images: series_images,
        })
        .await?;
        sink.folder(Folder {
            item: &season,
            kind: "Season",
            name: &season_display_name,
            year: None,
            path: episode.season_dir.as_deref(),
            nfo: season_nfo,
            images: season_images,
        })
        .await?;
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
        cache.series.insert(key_a.clone(), synthetic_item(10, None));
        cache.series.insert(key_b.clone(), synthetic_item(20, None));
        cache
            .seasons
            .insert((10, Some(1)), synthetic_item(11, None));
        cache
            .seasons
            .insert((10, Some(2)), synthetic_item(12, None));
        cache
            .seasons
            .insert((20, Some(1)), synthetic_item(21, None));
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
}
