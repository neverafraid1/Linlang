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
    folder_local: FolderLocalAssetCache,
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

pub(super) async fn resolve_tv_episode_hierarchy(
    scan: &LibraryIndexer<'_>,
    file_stem: &str,
    media_path: &Path,
    enqueue_metadata: bool,
    prefer_parsed_unscraped_name: bool,
    cache: &mut TvScanHierarchyCache,
    sink: &mut impl IndexBatchSink,
) -> anyhow::Result<ResolvedTvHierarchy> {
    let library_id = scan.lib.id;

    let library_paths = scan.library_paths;
    let read_series_local_metadata = scan.read_series_local_metadata;

    let episode = parse_episode_name_for_path(file_stem, media_path, library_paths);
    let (series_nfo, series_images) =
        cached_tv_folder_local(cache, episode.series_dir.as_ref(), "Series").await?;
    let (season_nfo, season_images) =
        cached_tv_folder_local(cache, episode.season_dir.as_ref(), "Season").await?;

    let series_key = series_scan_key(&episode);
    let series = if let Some(series) = cache.series.get(&series_key) {
        series.clone()
    } else {
        let mut series = ensure_series_item(
            scan.db,
            library_id,
            &episode.series_name,
            &episode.series_search_name,
            episode.year,
            episode.series_dir.as_deref(),
            series_nfo.as_deref(),
            read_series_local_metadata,
        )
        .await?;
        if prefer_parsed_unscraped_name
            && (!series.has_provider_ids || series.display_name.is_none())
        {
            series.display_name = Some(episode.series_name.clone());
        }
        cache.series.insert(series_key, series.clone());
        series
    };

    let series_display_name = series
        .display_name
        .clone()
        .unwrap_or_else(|| episode.series_name.clone());
    let season_key = (series.id, episode.season_number);
    let season = if let Some(season) = cache.seasons.get(&season_key) {
        season.clone()
    } else {
        let resolved = ensure_season_item(
            scan.db,
            library_id,
            series.id,
            &series_display_name,
            episode.season_number,
            episode.season_dir.as_deref(),
        )
        .await?;
        let season = resolved;
        cache.seasons.insert(season_key, season.clone());
        season
    };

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
