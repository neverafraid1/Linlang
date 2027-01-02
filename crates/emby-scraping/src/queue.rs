//! Post-scan metadata work queue and artwork planning.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use emby_db::models::ScrapeQueueItem;
use emby_db::repo::scrape_tracking::enqueue_scan_scrapes;
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, AsyncWriteExt, BufReader};
use tokio::sync::watch;

// Each axis is ordered by the work required. A duplicate queue entry
// upgrades either axis independently. Both plans survive a spill to disk.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    serde::Serialize,
    serde::Deserialize,
)]
pub enum MetadataPlan {
    Skip,
    LocalSidecars,
    #[default]
    Scrape,
}

#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    serde::Serialize,
    serde::Deserialize,
)]
pub enum ProbePlan {
    Skip,
    #[default]
    Resolve,
    Live,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct QueuedMetadataItem {
    pub id: i64,
    pub name: String,
    pub year: Option<i32>,
    pub item_type: String,
    pub media_path: Option<PathBuf>,
    #[serde(default)]
    pub observed_version_path: Option<String>,
    pub nfo_path: Option<PathBuf>,
    pub image_paths: Vec<PathBuf>,
    #[serde(default)]
    pub mediainfo_sidecar_path: Option<PathBuf>,
    #[serde(default)]
    pub sibling_sidecar_checked: bool,
    #[serde(default)]
    pub probe: ProbePlan,
    #[serde(default)]
    pub force_title_search: bool,
    #[serde(default)]
    pub is_new: bool,
    #[serde(default)]
    pub metadata: MetadataPlan,
    /// Specific local artwork paths reported changed by Watcher; ONLY these
    /// slots may overwrite an existing slot when their content hash differs.
    #[serde(default)]
    pub replace_local_image_paths: Vec<PathBuf>,
}

pub const MAX_IN_MEMORY_METADATA_ITEMS: usize = 2_048;

/// First scans can enqueue hundreds of thousands of rich metadata work items.
/// Keep hierarchy work in memory for ordering, but spill media-bearing work to
/// an anonymous temporary file once the bounded hot batch is full.
pub struct MetadataWorkQueue {
    hierarchy_items: Vec<QueuedMetadataItem>,
    hierarchy_indices: std::collections::HashMap<i64, usize>,
    media_items: Vec<QueuedMetadataItem>,
    media_indices: std::collections::HashMap<i64, usize>,
    spool: Option<tokio::fs::File>,
    spooled_items: usize,
    captured_ids: Option<Vec<i64>>,
}

pub struct MetadataWork {
    pub hierarchy_items: Vec<QueuedMetadataItem>,
    pub media_items: Vec<QueuedMetadataItem>,
    pub spool: Option<tokio::fs::File>,
    pub captured_ids: Option<Vec<i64>>,
}

impl QueuedMetadataItem {
    pub fn needs_durable_scrape(&self, has_sources: bool) -> bool {
        self.metadata == MetadataPlan::Scrape
            && (has_sources
                || self.nfo_path.is_some()
                || !self.image_paths.is_empty()
                || !self.replace_local_image_paths.is_empty())
    }

    fn durable_scrape(&self, library_id: i64) -> ScrapeQueueItem {
        let mut image_paths: Vec<String> = self
            .image_paths
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        let replace_local_image_paths: Vec<String> = self
            .replace_local_image_paths
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        for path in &replace_local_image_paths {
            if !image_paths.contains(path) {
                image_paths.push(path.clone());
            }
        }
        ScrapeQueueItem {
            item_id: self.id,
            library_id,
            name: self.name.clone(),
            item_type: self.item_type.clone(),
            production_year: self.year,
            media_path: self
                .media_path
                .as_ref()
                .map(|p| p.to_string_lossy().into_owned()),
            observed_version_path: self.observed_version_path.clone(),
            nfo_path: self
                .nfo_path
                .as_ref()
                .map(|p| p.to_string_lossy().into_owned()),
            image_paths,
            replace_local_image_paths,
            force_title_search: self.force_title_search,
            is_new: self.is_new,
            ..Default::default()
        }
    }
}

const SCRAPE_BATCH_SIZE: usize = 256;

impl MetadataWork {
    fn batches(&self) -> impl Iterator<Item = &[QueuedMetadataItem]> {
        self.hierarchy_items
            .chunks(SCRAPE_BATCH_SIZE)
            .chain(self.media_items.chunks(SCRAPE_BATCH_SIZE))
    }

    /// A spill can hold multiple batches. Do not read the whole spool twice.
    pub fn has_multiple_scrape_batches(&self, has_sources: bool) -> bool {
        self.spool.is_some()
            || self
                .batches()
                .filter(|batch| {
                    batch
                        .iter()
                        .any(|item| item.needs_durable_scrape(has_sources))
                })
                .nth(1)
                .is_some()
    }

    /// Persist the whole scan before the first provider call, including the
    /// cold portion of large scans. Rewind for normal probe/notification work.
    pub async fn persist_scrapes(
        &mut self,
        pool: &emby_db::PgPool,
        library_id: i64,
        has_sources: bool,
        changed_sidecars: &HashSet<PathBuf>,
        cancel: Option<&watch::Receiver<bool>>,
    ) -> anyhow::Result<HashSet<i64>> {
        // Retain only watcher changes, including for work spooled to disk.
        let mut local_edits = HashSet::new();
        let mut enqueue = async |items: &[ScrapeQueueItem]| -> anyhow::Result<()> {
            let (_, deferred) = enqueue_scan_scrapes(pool, items).await?;
            for item in deferred {
                if item
                    .nfo_path
                    .iter()
                    .chain(&item.image_paths)
                    .chain(&item.replace_local_image_paths)
                    .any(|path| changed_sidecars.contains(Path::new(path)))
                {
                    local_edits.insert(item.item_id);
                }
            }
            Ok(())
        };
        let cancelled = || cancel.is_some_and(|rx| *rx.borrow());
        for chunk in self.batches() {
            if cancelled() {
                return Ok(local_edits);
            }
            let items: Vec<_> = chunk
                .iter()
                .filter(|item| item.needs_durable_scrape(has_sources))
                .map(|item| item.durable_scrape(library_id))
                .collect();
            enqueue(&items).await?;
        }
        if let Some(file) = &mut self.spool {
            let mut lines = BufReader::new(&mut *file).lines();
            let mut batch = Vec::with_capacity(SCRAPE_BATCH_SIZE);
            while let Some(line) = lines.next_line().await? {
                if cancelled() {
                    return Ok(local_edits);
                }
                let item: QueuedMetadataItem = serde_json::from_str(&line)?;
                if item.needs_durable_scrape(has_sources) {
                    batch.push(item.durable_scrape(library_id));
                }
                if batch.len() == SCRAPE_BATCH_SIZE {
                    enqueue(&batch).await?;
                    batch.clear();
                }
            }
            enqueue(&batch).await?;
            file.rewind().await?;
        }
        Ok(local_edits)
    }
}

impl MetadataWorkQueue {
    pub fn new(capture_ids: bool) -> Self {
        Self {
            hierarchy_items: Vec::new(),
            hierarchy_indices: std::collections::HashMap::new(),
            media_items: Vec::with_capacity(MAX_IN_MEMORY_METADATA_ITEMS),
            media_indices: std::collections::HashMap::new(),
            spool: None,
            spooled_items: 0,
            captured_ids: capture_ids.then(Vec::new),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.hierarchy_items.is_empty() && self.media_items.is_empty() && self.spooled_items == 0
    }

    pub async fn push(&mut self, item: QueuedMetadataItem) -> anyhow::Result<()> {
        if is_tv_hierarchy_metadata_item(&item) {
            if let Some(&index) = self.hierarchy_indices.get(&item.id) {
                merge_queued_metadata_item(&mut self.hierarchy_items[index], item);
                return Ok(());
            }
            self.hierarchy_indices
                .insert(item.id, self.hierarchy_items.len());
            if let Some(ids) = self.captured_ids.as_mut() {
                ids.push(item.id);
            }
            self.hierarchy_items.push(item);
            return Ok(());
        }
        if let Some(&index) = self.media_indices.get(&item.id) {
            merge_queued_metadata_item(&mut self.media_items[index], item);
            return Ok(());
        }
        // A full batch may still absorb duplicates. Spill only when the next
        // distinct media item would exceed the in-memory limit.
        if self.media_items.len() >= MAX_IN_MEMORY_METADATA_ITEMS {
            self.spill_media_items().await?;
        }
        self.media_indices.insert(item.id, self.media_items.len());
        if let Some(ids) = self.captured_ids.as_mut() {
            ids.push(item.id);
        }
        self.media_items.push(item);
        Ok(())
    }

    async fn spill_media_items(&mut self) -> anyhow::Result<()> {
        let spool = match &mut self.spool {
            Some(file) => file,
            None => {
                // runtime-guard: allow-blocking(spawn_blocking-metadata-spool)
                let file = tokio::task::spawn_blocking(tempfile::tempfile).await??;
                self.spool.insert(tokio::fs::File::from_std(file))
            }
        };
        let mut buffer = Vec::with_capacity(self.media_items.len().saturating_mul(256));
        for item in &self.media_items {
            serde_json::to_writer(&mut buffer, item)?;
            buffer.push(b'\n');
        }
        spool.write_all(&buffer).await?;
        self.spooled_items += self.media_items.len();
        self.media_items.clear();
        self.media_indices.clear();
        Ok(())
    }

    pub async fn finish(mut self) -> anyhow::Result<MetadataWork> {
        if let Some(spool) = &mut self.spool {
            spool.flush().await?;
            spool.rewind().await?;
        }
        Ok(MetadataWork {
            hierarchy_items: self.hierarchy_items,
            media_items: self.media_items,
            spool: self.spool,
            captured_ids: self.captured_ids,
        })
    }
}

pub fn merge_queued_metadata_item(existing: &mut QueuedMetadataItem, incoming: QueuedMetadataItem) {
    existing.force_title_search |= incoming.force_title_search;
    let observed_changed = match (
        existing.observed_version_path.as_deref(),
        incoming.observed_version_path.as_deref(),
    ) {
        (Some(old), Some(new)) => old != new,
        _ => false,
    };
    // A synthetic Series/Season can be discovered in multiple folders. Only
    // a change to the authoritative version path invalidates its companions.
    if observed_changed {
        // The version moved to a new path in the same batch: discard path-bound
        // pre-rename sidecar hints instead of mixing old and new locations.
        existing.media_path = incoming.media_path;
        existing.observed_version_path = incoming.observed_version_path;
        existing.nfo_path = incoming.nfo_path;
        existing.image_paths = incoming.image_paths;
        existing.replace_local_image_paths = Vec::new();
        for path in incoming.replace_local_image_paths {
            if !existing.image_paths.contains(&path) {
                existing.image_paths.push(path.clone());
            }
            if !existing.replace_local_image_paths.contains(&path) {
                existing.replace_local_image_paths.push(path);
            }
        }
        existing.mediainfo_sidecar_path = incoming.mediainfo_sidecar_path;
        existing.sibling_sidecar_checked = incoming.sibling_sidecar_checked;
    } else {
        if incoming.media_path.is_some() {
            existing.media_path = incoming.media_path;
        }
        if incoming.observed_version_path.is_some() {
            existing.observed_version_path = incoming.observed_version_path;
        }
        if incoming.nfo_path.is_some() {
            existing.nfo_path = incoming.nfo_path;
        }
        if existing.image_paths.is_empty() {
            existing.image_paths = incoming.image_paths;
        } else if !incoming.image_paths.is_empty() {
            for path in incoming.image_paths {
                if !existing.image_paths.contains(&path) {
                    existing.image_paths.push(path);
                }
            }
        }
        if existing.mediainfo_sidecar_path.is_none() {
            existing.mediainfo_sidecar_path = incoming.mediainfo_sidecar_path;
        }
        existing.sibling_sidecar_checked |= incoming.sibling_sidecar_checked;
        for path in incoming.replace_local_image_paths {
            if !existing.image_paths.contains(&path) {
                existing.image_paths.push(path.clone());
            }
            if !existing.replace_local_image_paths.contains(&path) {
                existing.replace_local_image_paths.push(path);
            }
        }
    }
    existing.probe = existing.probe.max(incoming.probe);
    existing.is_new |= incoming.is_new;
    existing.metadata = existing.metadata.max(incoming.metadata);
}

pub fn is_tv_hierarchy_metadata_item(item: &QueuedMetadataItem) -> bool {
    matches!(item.item_type.as_str(), "Series" | "Season")
}

fn media_type_for_item_type(item_type: &str) -> emby_metadata::provider::MediaType {
    match item_type {
        "Series" => emby_metadata::provider::MediaType::Series,
        "Season" => emby_metadata::provider::MediaType::Season,
        "Episode" => emby_metadata::provider::MediaType::Episode,
        _ => emby_metadata::provider::MediaType::Movie,
    }
}

/// Returns `true` if any local sidecar image maps to a known artwork slot
/// (`Primary`, `Backdrop`, `Logo`, `Thumb`, `Banner`, `Disc`, `Art`) that is
/// currently empty in the database. Existing slots are never overwritten here.
pub fn has_empty_local_artwork_slot(
    item_type: &str,
    media_path: Option<&Path>,
    image_tags: &serde_json::Value,
    backdrop_image_tags: &serde_json::Value,
    local_image_paths: &[PathBuf],
) -> bool {
    if local_image_paths.is_empty() {
        return false;
    }
    let media_type = media_type_for_item_type(item_type);
    let stored_backdrops = backdrop_image_tags.as_array().map_or(0, Vec::len);
    !crate::scraper::local_artwork_candidates(
        media_type,
        media_path,
        local_image_paths,
        &[],
        |kind| {
            image_tags
                .get(kind)
                .and_then(serde_json::Value::as_str)
                .is_some_and(|tag| !tag.is_empty())
        },
        stored_backdrops,
    )
    .is_empty()
}

fn remote_primary_image_enabled(
    has_matching_type_options: bool,
    opts: &crate::scraper::ScrapeOptions,
) -> bool {
    has_matching_type_options
        && opts.image_limit("Primary") > 0
        && (!opts.image_fetchers_configured || !opts.image_fetcher_order.is_empty())
}

fn movie_tvdb_metadata_enabled_from_options(lib_opts: &serde_json::Value) -> bool {
    let Some(type_options) = crate::scraper::matching_type_options(lib_opts, "Movie") else {
        return true;
    };
    let (fetchers, configured) = crate::scraper::configured_fetcher_order(
        type_options,
        "MetadataFetcherOrder",
        "MetadataFetchers",
    );
    !configured
        || fetchers
            .iter()
            .any(|fetcher| fetcher.eq_ignore_ascii_case("TheTvDb"))
}

fn needs_image_scrape_with_remote_flag(
    item_type: &str,
    media_path: Option<&Path>,
    image_tags: &serde_json::Value,
    backdrop_image_tags: &serde_json::Value,
    local_image_paths: &[PathBuf],
    remote_primary_enabled: impl FnOnce() -> bool,
) -> bool {
    let has_primary = image_tags
        .get("Primary")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|tag| !tag.is_empty());
    if has_primary {
        return has_empty_local_artwork_slot(
            item_type,
            media_path,
            image_tags,
            backdrop_image_tags,
            local_image_paths,
        );
    }
    if !local_image_paths.is_empty() {
        return true;
    }
    remote_primary_enabled()
}

fn needs_tvdb_crosswalk_with_flag(
    item_type: &str,
    provider_ids: &serde_json::Value,
    tvdb_available: bool,
    movie_tvdb_enabled: impl FnOnce() -> bool,
) -> bool {
    if !tvdb_available || !item_type.eq_ignore_ascii_case("Movie") {
        return false;
    }
    let Some(provider_ids) = provider_ids.as_object() else {
        return false;
    };
    if provider_ids
        .get("Tvdb")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|id| !id.trim().is_empty())
    {
        return false;
    }
    let has_stable_identity = ["Tmdb", "Imdb"].iter().any(|provider| {
        provider_ids
            .get(*provider)
            .and_then(serde_json::Value::as_str)
            .is_some_and(|id| !id.trim().is_empty())
    });
    if !has_stable_identity {
        return false;
    }
    movie_tvdb_enabled()
}

/// Library-scoped scrape plan validated once per scan/job, pre-building the
/// five canonical [`crate::scraper::ScrapeOptions`] variants and O(1) decision
/// flags used by scan planning and post-scan enrichment.
#[derive(Debug, Clone)]
pub struct LibraryScrapePlan {
    validated_opts: serde_json::Value,
    library_name: Option<String>,
    defer_movie_collection_sync: bool,
    movie: crate::scraper::ScrapeOptions,
    series: crate::scraper::ScrapeOptions,
    season: crate::scraper::ScrapeOptions,
    episode: crate::scraper::ScrapeOptions,
    video: crate::scraper::ScrapeOptions,
    movie_remote_primary: bool,
    series_remote_primary: bool,
    season_remote_primary: bool,
    episode_remote_primary: bool,
    video_remote_primary: bool,
    movie_tvdb_crosswalk: bool,
    series_reads_local_metadata: bool,
}

impl LibraryScrapePlan {
    /// Validate `lib_opts` exactly once and pre-compute per-type [`crate::scraper::ScrapeOptions`]
    /// together with O(1) planner predicates.
    pub fn from_library_options(
        lib_opts: &serde_json::Value,
    ) -> crate::execution::ScrapeResult<Self> {
        crate::scraper::validate_options(lib_opts)?;
        let build = |kind: &str| {
            let opts = crate::scraper::ScrapeOptions::from_validated_options(lib_opts, kind);
            let has_type_opts = crate::scraper::matching_type_options(lib_opts, kind).is_some();
            let remote_primary = remote_primary_image_enabled(has_type_opts, &opts);
            (opts, remote_primary)
        };
        let (movie, movie_remote_primary) = build("Movie");
        let (series, series_remote_primary) = build("Series");
        let (season, season_remote_primary) = build("Season");
        let (episode, episode_remote_primary) = build("Episode");
        let (video, video_remote_primary) = build("Video");
        let series_reads_local_metadata = series.read_local_metadata;
        let movie_tvdb_crosswalk = movie_tvdb_metadata_enabled_from_options(lib_opts);

        Ok(Self {
            validated_opts: lib_opts.clone(),
            library_name: None,
            defer_movie_collection_sync: false,
            movie,
            series,
            season,
            episode,
            video,
            movie_remote_primary,
            series_remote_primary,
            season_remote_primary,
            episode_remote_primary,
            video_remote_primary,
            movie_tvdb_crosswalk,
            series_reads_local_metadata,
        })
    }

    /// Attach scan-scoped context (`library_name` and movie collection-sync
    /// deferral) once across all pre-built [`crate::scraper::ScrapeOptions`].
    pub fn with_scan_context(
        mut self,
        library_name: impl Into<String>,
        defer_movie_collection_sync: bool,
    ) -> Self {
        let name = library_name.into();
        for opts in [
            &mut self.movie,
            &mut self.series,
            &mut self.season,
            &mut self.episode,
            &mut self.video,
        ] {
            opts.library_name = Some(name.clone());
        }
        self.movie.defer_collection_sync = defer_movie_collection_sync;
        self.library_name = Some(name);
        self.defer_movie_collection_sync = defer_movie_collection_sync;
        self
    }

    pub fn series_reads_local_metadata(&self) -> bool {
        self.series_reads_local_metadata
    }

    pub fn movie_tvdb_crosswalk_enabled(&self) -> bool {
        self.movie_tvdb_crosswalk
    }

    pub fn remote_primary_enabled(&self, item_type: &str) -> bool {
        if item_type.eq_ignore_ascii_case("Movie") {
            self.movie_remote_primary
        } else if item_type.eq_ignore_ascii_case("Series") {
            self.series_remote_primary
        } else if item_type.eq_ignore_ascii_case("Season") {
            self.season_remote_primary
        } else if item_type.eq_ignore_ascii_case("Episode") {
            self.episode_remote_primary
        } else if item_type.eq_ignore_ascii_case("Video") {
            self.video_remote_primary
        } else {
            let has_type_opts =
                crate::scraper::matching_type_options(&self.validated_opts, item_type).is_some();
            if !has_type_opts {
                return false;
            }
            let opts = crate::scraper::ScrapeOptions::from_validated_options(
                &self.validated_opts,
                item_type,
            );
            remote_primary_image_enabled(true, &opts)
        }
    }

    pub fn for_item_type(&self, item_type: &str) -> crate::scraper::ScrapeOptions {
        if item_type.eq_ignore_ascii_case("Movie") {
            self.movie.clone()
        } else if item_type.eq_ignore_ascii_case("Series") {
            self.series.clone()
        } else if item_type.eq_ignore_ascii_case("Season") {
            self.season.clone()
        } else if item_type.eq_ignore_ascii_case("Episode") {
            self.episode.clone()
        } else if item_type.eq_ignore_ascii_case("Video") {
            self.video.clone()
        } else {
            let mut opts = crate::scraper::ScrapeOptions::from_validated_options(
                &self.validated_opts,
                item_type,
            );
            opts.library_name.clone_from(&self.library_name);
            opts.defer_collection_sync =
                self.defer_movie_collection_sync && item_type.eq_ignore_ascii_case("Movie");
            opts
        }
    }

    pub fn item_needs_image_scrape(
        &self,
        item_type: &str,
        image_tags: &serde_json::Value,
        local_image_paths: &[PathBuf],
    ) -> bool {
        self.item_needs_image_scrape_with_backdrops(
            item_type,
            None,
            image_tags,
            &serde_json::Value::Null,
            local_image_paths,
        )
    }

    pub fn item_needs_image_scrape_with_backdrops(
        &self,
        item_type: &str,
        media_path: Option<&Path>,
        image_tags: &serde_json::Value,
        backdrop_image_tags: &serde_json::Value,
        local_image_paths: &[PathBuf],
    ) -> bool {
        needs_image_scrape_with_remote_flag(
            item_type,
            media_path,
            image_tags,
            backdrop_image_tags,
            local_image_paths,
            || self.remote_primary_enabled(item_type),
        )
    }

    pub fn item_needs_tvdb_crosswalk(
        &self,
        item_type: &str,
        provider_ids: &serde_json::Value,
        tvdb_available: bool,
    ) -> bool {
        needs_tvdb_crosswalk_with_flag(item_type, provider_ids, tvdb_available, || {
            self.movie_tvdb_crosswalk
        })
    }
}

#[cfg(test)]
pub fn item_needs_image_scrape(
    item_type: &str,
    image_tags: &serde_json::Value,
    lib_opts: &serde_json::Value,
    local_image_paths: &[PathBuf],
) -> bool {
    item_needs_image_scrape_with_backdrops(
        item_type,
        None,
        image_tags,
        &serde_json::Value::Null,
        lib_opts,
        local_image_paths,
    )
}

pub fn item_needs_image_scrape_with_backdrops(
    item_type: &str,
    media_path: Option<&Path>,
    image_tags: &serde_json::Value,
    backdrop_image_tags: &serde_json::Value,
    lib_opts: &serde_json::Value,
    local_image_paths: &[PathBuf],
) -> bool {
    needs_image_scrape_with_remote_flag(
        item_type,
        media_path,
        image_tags,
        backdrop_image_tags,
        local_image_paths,
        || {
            if crate::scraper::matching_type_options(lib_opts, item_type).is_none() {
                return false;
            }
            // Delegate directly to `ScrapeOptions` so partial `ImageOptions` overrides
            // (e.g. customizing only Backdrop limits) follow the exact same rule as
            // `scrape_item_full`: unlisted image types retain their Emby defaults, and
            // only an explicit `Primary` entry with `Limit: 0` disables poster scraping.
            let scrape_opts =
                crate::scraper::ScrapeOptions::from_library_options(lib_opts, item_type);
            remote_primary_image_enabled(true, &scrape_opts)
        },
    )
}

pub fn item_needs_tvdb_crosswalk(
    item_type: &str,
    provider_ids: &serde_json::Value,
    lib_opts: &serde_json::Value,
    tvdb_available: bool,
) -> bool {
    needs_tvdb_crosswalk_with_flag(item_type, provider_ids, tvdb_available, || {
        movie_tvdb_metadata_enabled_from_options(lib_opts)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn missing_configured_primary_image_is_requeued() {
        let options = serde_json::json!({
            "TypeOptions": [{
                "Type": "Movie",
                "ImageFetcherOrder": ["TheMovieDb"],
                "ImageFetchers": ["TheMovieDb"],
                "ImageOptions": [{"Type": "Primary", "Limit": 1}]
            }]
        });

        assert!(item_needs_image_scrape(
            "Movie",
            &serde_json::json!({}),
            &options,
            &[],
        ));
        assert!(!item_needs_image_scrape(
            "Movie",
            &serde_json::json!({"Primary": "existing-tag"}),
            &options,
            &[],
        ));
        // Even when Primary exists, a full scan notices missing non-Primary local
        // artwork slots (e.g. fanart.jpg / clearlogo.png) without overwriting existing slots.
        assert!(item_needs_image_scrape_with_backdrops(
            "Movie",
            Some(Path::new("/media/movies/Inception/Inception.mkv")),
            &serde_json::json!({"Primary": "existing-tag"}),
            &serde_json::json!([]),
            &options,
            &[PathBuf::from("/media/movies/Inception/fanart.jpg")],
        ));
        assert!(!item_needs_image_scrape_with_backdrops(
            "Movie",
            Some(Path::new("/media/movies/Inception/Inception.mkv")),
            &serde_json::json!({"Primary": "existing-tag", "Logo": "logo-tag"}),
            &serde_json::json!(["backdrop-tag"]),
            &options,
            &[
                PathBuf::from("/media/movies/Inception/fanart.jpg"),
                PathBuf::from("/media/movies/Inception/clearlogo.png"),
            ],
        ));
        assert!(item_needs_image_scrape_with_backdrops(
            "Movie",
            Some(Path::new("/media/movies/Inception/Inception.mkv")),
            &serde_json::json!({"Primary": "existing-tag"}),
            &serde_json::json!(["backdrop-tag"]),
            &options,
            &[
                PathBuf::from("/media/movies/Inception/fanart.jpg"),
                PathBuf::from("/media/movies/Inception/clearlogo.png"),
            ],
        ));
    }

    #[test]
    fn multiple_backdrops_are_queued_only_when_a_local_slot_is_missing() {
        let paths = ["Movie-fanart.jpg", "Movie-fanart1.jpg"].map(PathBuf::from);
        let missing = |tags| {
            has_empty_local_artwork_slot(
                "Movie",
                Some(Path::new("Movie.mkv")),
                &serde_json::json!({"Primary": "poster"}),
                &tags,
                &paths,
            )
        };
        assert!(missing(serde_json::json!(["first"])));
        assert!(!missing(serde_json::json!(["first", "second"])));
    }

    #[test]
    fn missing_default_primary_image_is_requeued() {
        // This is the exact default shape returned by Emby's
        // /Libraries/AvailableOptions endpoint.
        let options = serde_json::json!({
            "TypeOptions": [{
                "Type": "Movie",
                "ImageFetcherOrder": [],
                "ImageFetchers": ["TheMovieDb"],
                "ImageOptions": []
            }]
        });

        assert!(item_needs_image_scrape(
            "Movie",
            &serde_json::json!({}),
            &options,
            &[],
        ));
    }

    #[test]
    fn partial_image_options_for_backdrop_still_keeps_primary_enabled() {
        let options = serde_json::json!({
            "TypeOptions": [{
                "Type": "Movie",
                "ImageFetcherOrder": ["TheMovieDb"],
                "ImageFetchers": ["TheMovieDb"],
                "ImageOptions": [{"Type": "Backdrop", "Limit": 3}]
            }]
        });

        assert!(item_needs_image_scrape(
            "Movie",
            &serde_json::json!({}),
            &options,
            &[],
        ));
    }

    #[test]
    fn disabled_primary_image_is_not_requeued() {
        let options = serde_json::json!({
            "TypeOptions": [{
                "Type": "Movie",
                "ImageFetcherOrder": ["TheMovieDb"],
                "ImageOptions": [{"Type": "Primary", "Limit": 0}]
            }]
        });

        assert!(!item_needs_image_scrape(
            "Movie",
            &serde_json::json!({}),
            &options,
            &[],
        ));
    }

    #[test]
    fn explicit_empty_image_fetchers_do_not_requeue_remote_artwork() {
        let options = serde_json::json!({
            "TypeOptions": [{
                "Type": "Movie",
                "ImageFetchers": [],
                "ImageFetcherOrder": [],
                "ImageOptions": []
            }]
        });

        let scrape_options = crate::scraper::ScrapeOptions::from_library_options(&options, "Movie");
        assert!(scrape_options.image_fetchers_configured);
        assert!(scrape_options.image_fetcher_order.is_empty());
        assert!(!item_needs_image_scrape(
            "Movie",
            &serde_json::json!({}),
            &options,
            &[],
        ));
    }

    #[test]
    fn durable_scrape_keeps_the_observed_primary_path_separate_from_discovery() {
        let item = QueuedMetadataItem {
            item_type: "Season".into(),
            media_path: Some("/tv2/Show/S01".into()),
            observed_version_path: Some("/tv1/Show/S01".into()),
            ..Default::default()
        };
        let scrape = item.durable_scrape(1);
        assert_eq!(scrape.media_path.as_deref(), Some("/tv2/Show/S01"));
        assert_eq!(
            scrape.observed_version_path.as_deref(),
            Some("/tv1/Show/S01")
        );
        let payload = serde_json::to_value(scrape).unwrap();
        assert!(payload.get("observed_version_path").is_none());
    }

    #[test]
    fn durable_scrape_preserves_and_serializes_replace_local_image_paths() -> anyhow::Result<()> {
        let item = QueuedMetadataItem {
            id: 42,
            name: "Movie".into(),
            item_type: "Movie".into(),
            image_paths: vec![PathBuf::from("/movies/A/fanart.jpg")],
            replace_local_image_paths: vec![PathBuf::from("/movies/A/poster.jpg")],
            ..Default::default()
        };
        assert!(item.needs_durable_scrape(false));
        let scrape = item.durable_scrape(7);
        assert_eq!(
            scrape.replace_local_image_paths,
            vec!["/movies/A/poster.jpg".to_string()]
        );
        assert_eq!(
            scrape.image_paths,
            vec![
                "/movies/A/fanart.jpg".to_string(),
                "/movies/A/poster.jpg".to_string(),
            ]
        );
        let payload = serde_json::to_value(&scrape)?;
        assert_eq!(
            payload["replace_local_image_paths"],
            serde_json::json!(["/movies/A/poster.jpg"])
        );
        Ok(())
    }

    #[test]
    fn hierarchy_metadata_items_are_identified_before_episode_work() {
        let item = |item_type: &str| QueuedMetadataItem {
            id: 100,
            name: item_type.into(),
            year: None,
            item_type: item_type.into(),
            media_path: None,
            nfo_path: None,
            image_paths: Vec::new(),
            mediainfo_sidecar_path: None,
            sibling_sidecar_checked: false,
            force_title_search: false,
            is_new: false,
            ..Default::default()
        };

        assert!(is_tv_hierarchy_metadata_item(&item("Series")));
        assert!(is_tv_hierarchy_metadata_item(&item("Season")));
        assert!(!is_tv_hierarchy_metadata_item(&item("Episode")));
        assert!(!is_tv_hierarchy_metadata_item(&item("Movie")));
    }

    #[tokio::test]
    async fn metadata_queue_deduplicates_in_constant_time_and_keeps_local_context() {
        let id = 100_i64;
        let mut queue = MetadataWorkQueue::new(false);

        queue
            .push(QueuedMetadataItem {
                id,
                name: "Example".into(),
                metadata: MetadataPlan::Skip,
                probe: ProbePlan::Live,
                year: Some(2024),
                item_type: "Movie".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        queue
            .push(QueuedMetadataItem {
                id,
                name: "Ignored duplicate".into(),
                item_type: "Movie".into(),
                media_path: Some(PathBuf::from("/media/example.mkv")),
                observed_version_path: Some("/media/example.mkv".into()),
                sibling_sidecar_checked: true,
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(queue.media_items.len(), 1);
        assert_eq!(queue.media_indices.get(&id), Some(&0));
        assert_eq!(queue.media_items[0].name, "Example");
        assert!(queue.media_items[0].needs_durable_scrape(true));
        assert_eq!(queue.media_items[0].probe, ProbePlan::Live);
        assert_eq!(
            queue.media_items[0].media_path,
            Some(PathBuf::from("/media/example.mkv"))
        );
        assert_eq!(
            queue.media_items[0].observed_version_path.as_deref(),
            Some("/media/example.mkv")
        );
    }

    #[test]
    fn hierarchy_discovery_folders_share_sidecars_until_the_version_moves() {
        for item_type in ["Series", "Season"] {
            for observed in [Some("/tv1/show"), None] {
                let mut existing = QueuedMetadataItem {
                    item_type: item_type.into(),
                    observed_version_path: observed.map(str::to_owned),
                    media_path: Some("/tv1/show".into()),
                    nfo_path: Some("/tv1/show/tvshow.nfo".into()),
                    image_paths: vec!["/tv1/show/poster.jpg".into()],
                    replace_local_image_paths: vec!["/tv1/show/poster.jpg".into()],
                    ..Default::default()
                };
                merge_queued_metadata_item(
                    &mut existing,
                    QueuedMetadataItem {
                        item_type: item_type.into(),
                        observed_version_path: observed.map(str::to_owned),
                        media_path: Some("/tv2/show".into()),
                        replace_local_image_paths: vec!["/tv2/show/fanart.jpg".into()],
                        ..Default::default()
                    },
                );
                assert_eq!(existing.nfo_path, Some("/tv1/show/tvshow.nfo".into()));
                assert_eq!(
                    existing.image_paths,
                    [
                        PathBuf::from("/tv1/show/poster.jpg"),
                        PathBuf::from("/tv2/show/fanart.jpg"),
                    ]
                );
                assert_eq!(existing.replace_local_image_paths, existing.image_paths);
            }
        }
    }

    #[test]
    fn merge_queued_metadata_item_replaces_path_bound_sidecars_on_rename() {
        let mut existing = QueuedMetadataItem {
            id: 42,
            name: "Movie".into(),
            item_type: "Movie".into(),
            media_path: Some(PathBuf::from("/media/old/movie.mkv")),
            observed_version_path: Some("/media/old/movie.mkv".into()),
            nfo_path: Some(PathBuf::from("/media/old/movie.nfo")),
            image_paths: vec![PathBuf::from("/media/old/poster.jpg")],
            replace_local_image_paths: vec![PathBuf::from("/media/old/poster.jpg")],
            mediainfo_sidecar_path: Some(PathBuf::from("/media/old/movie.mediainfo.json")),
            sibling_sidecar_checked: true,
            force_title_search: true,
            probe: ProbePlan::Live,
            is_new: true,
            metadata: MetadataPlan::Scrape,
            ..Default::default()
        };
        merge_queued_metadata_item(
            &mut existing,
            QueuedMetadataItem {
                id: 42,
                name: "Movie".into(),
                item_type: "Movie".into(),
                media_path: Some(PathBuf::from("/media/new/movie.mkv")),
                observed_version_path: Some("/media/new/movie.mkv".into()),
                nfo_path: None,
                image_paths: vec![PathBuf::from("/media/new/fanart.jpg")],
                replace_local_image_paths: vec![PathBuf::from("/media/new/poster.jpg")],
                mediainfo_sidecar_path: None,
                sibling_sidecar_checked: false,
                force_title_search: false,
                probe: ProbePlan::Skip,
                is_new: false,
                metadata: MetadataPlan::Skip,
                ..Default::default()
            },
        );

        assert_eq!(
            existing.media_path,
            Some(PathBuf::from("/media/new/movie.mkv"))
        );
        assert_eq!(
            existing.observed_version_path.as_deref(),
            Some("/media/new/movie.mkv")
        );
        assert_eq!(existing.nfo_path, None);
        assert_eq!(
            existing.image_paths,
            vec![
                PathBuf::from("/media/new/fanart.jpg"),
                PathBuf::from("/media/new/poster.jpg"),
            ]
        );
        assert_eq!(
            existing.replace_local_image_paths,
            vec![PathBuf::from("/media/new/poster.jpg")]
        );
        assert_eq!(existing.mediainfo_sidecar_path, None);
        assert!(!existing.sibling_sidecar_checked);
        assert!(existing.force_title_search);
        assert_eq!(existing.probe, ProbePlan::Live);
        assert!(existing.is_new);
        assert_eq!(existing.metadata, MetadataPlan::Scrape);
    }

    #[tokio::test]
    async fn recovery_checkpoint_counts_only_batches_with_scrape_work() -> anyhow::Result<()> {
        let mut work = MetadataWorkQueue::new(false).finish().await?;
        work.media_items
            .resize_with(SCRAPE_BATCH_SIZE, Default::default);
        assert!(!work.has_multiple_scrape_batches(true));
        work.media_items.push(QueuedMetadataItem::default());
        assert!(work.has_multiple_scrape_batches(true));
        assert!(!work.has_multiple_scrape_batches(false));
        work.media_items[SCRAPE_BATCH_SIZE].metadata = MetadataPlan::Skip;
        assert!(!work.has_multiple_scrape_batches(true));
        work.hierarchy_items.push(QueuedMetadataItem::default());
        assert!(work.has_multiple_scrape_batches(true));
        Ok(())
    }

    #[tokio::test]
    async fn metadata_work_queue_creates_spool_lazily_only_on_spill() -> anyhow::Result<()> {
        let mut queue = MetadataWorkQueue::new(false);
        assert!(queue.spool.is_none());

        let movie = |index: usize| QueuedMetadataItem {
            id: index as i64 + 1,
            name: format!("Movie {index}"),
            item_type: "Movie".into(),
            ..Default::default()
        };
        for index in 0..MAX_IN_MEMORY_METADATA_ITEMS {
            queue.push(movie(index)).await?;
        }
        queue.push(movie(0)).await?;
        assert!(queue.spool.is_none());
        assert_eq!(queue.spooled_items, 0);

        queue.push(movie(MAX_IN_MEMORY_METADATA_ITEMS)).await?;
        assert!(queue.spool.is_some());
        assert_eq!(queue.spooled_items, MAX_IN_MEMORY_METADATA_ITEMS);
        assert_eq!(queue.media_items.len(), 1);
        assert!(queue.finish().await?.has_multiple_scrape_batches(true));
        Ok(())
    }

    #[tokio::test]
    async fn metadata_queue_spills_large_media_batches_to_anonymous_storage() {
        let mut queue = MetadataWorkQueue::new(true);
        for index in 0..=MAX_IN_MEMORY_METADATA_ITEMS {
            queue
                .push(QueuedMetadataItem {
                    id: index as i64 + 10,
                    name: format!("Movie {index}"),
                    item_type: "Movie".into(),
                    observed_version_path: Some(format!("/media/{index}.mkv")),
                    ..Default::default()
                })
                .await
                .unwrap();
        }

        assert_eq!(queue.spooled_items, MAX_IN_MEMORY_METADATA_ITEMS);
        assert_eq!(queue.media_items.len(), 1);
        let work = queue.finish().await.unwrap();
        assert_eq!(work.captured_ids.as_ref().map(Vec::len), Some(2_049));

        let mut lines = BufReader::new(work.spool.unwrap()).lines();
        let first: QueuedMetadataItem =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(first.name, "Movie 0");
        assert_eq!(first.observed_version_path.as_deref(), Some("/media/0.mkv"));
    }

    #[test]
    fn library_scrape_plan_validates_once_and_matches_per_item_predicates() {
        assert!(matches!(
            LibraryScrapePlan::from_library_options(&serde_json::json!({
                "TypeOptions": [{"Type": "Movie", "MetadataFetchers": ["UnknownProvider"]}]
            })),
            Err(crate::execution::ScrapeError::ValidationError(_))
        ));

        let opts = serde_json::json!({
            "DisabledLocalMetadataReaders": ["Nfo"],
            "TypeOptions": [
                {
                    "Type": "Movie",
                    "MetadataFetcherOrder": ["TheMovieDb", "TheTvDb"],
                    "MetadataFetchers": ["TheMovieDb"],
                    "ImageFetcherOrder": ["TheMovieDb", "Posterizarr"],
                    "ImageFetchers": ["TheMovieDb", "Posterizarr"],
                    "ImageOptions": [{"Type": "Primary", "Limit": 1}]
                },
                {
                    "Type": "Episode",
                    "ImageFetcherOrder": ["TheMovieDb"],
                    "ImageFetchers": ["TheMovieDb"],
                    "ImageOptions": [{"Type": "Primary", "Limit": 0}]
                }
            ]
        });

        let plan = LibraryScrapePlan::from_library_options(&opts)
            .unwrap()
            .with_scan_context("Movies & TV", true);
        assert!(!plan.series_reads_local_metadata());
        assert!(!plan.movie_tvdb_crosswalk_enabled());
        assert!(plan.remote_primary_enabled("Movie"));
        assert!(!plan.remote_primary_enabled("Episode"));

        let movie_opts = plan.for_item_type("Movie");
        assert_eq!(movie_opts.library_name.as_deref(), Some("Movies & TV"));
        assert!(movie_opts.defer_collection_sync);
        assert!(
            movie_opts
                .image_fetcher_order
                .contains(&"Posterizarr".to_string())
        );

        // Non-Movie types never inherit Movie's Posterizarr opt-in or movie collection deferral.
        let series_opts = plan.for_item_type("Series");
        assert_eq!(series_opts.library_name.as_deref(), Some("Movies & TV"));
        assert!(!series_opts.defer_collection_sync);
        assert!(
            !series_opts
                .image_fetcher_order
                .contains(&"Posterizarr".to_string())
        );

        // Uncommon fallback types (e.g. BoxSet) also preserve scan context without re-validating.
        let boxset_opts = plan.for_item_type("BoxSet");
        assert_eq!(boxset_opts.library_name.as_deref(), Some("Movies & TV"));
        assert!(!boxset_opts.defer_collection_sync);

        for kind in ["Movie", "Series", "Season", "Episode", "Video", "BoxSet"] {
            assert_eq!(
                plan.item_needs_image_scrape(kind, &serde_json::json!({}), &[]),
                item_needs_image_scrape(kind, &serde_json::json!({}), &opts, &[]),
                "image scrape mismatch for {kind}"
            );
        }
        assert_eq!(
            plan.item_needs_tvdb_crosswalk("Movie", &serde_json::json!({"Tmdb": "123"}), true,),
            item_needs_tvdb_crosswalk("Movie", &serde_json::json!({"Tmdb": "123"}), &opts, true,)
        );
    }
}
