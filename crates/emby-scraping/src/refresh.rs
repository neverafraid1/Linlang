use crate::execution::{ScrapeError, ScrapeService};
use crate::scraper::{ScrapeOptions, ScrapeRequest, ScrapeSources};
use emby_scanner::scanner::{CompanionIndex, ScanOptions, discovery_options};
use futures_util::{StreamExt, stream};
use serde_json::Value;
use std::{
    path::{Path as FsPath, PathBuf},
    sync::Arc,
};
type ScrapeResult<T> = Result<T, ScrapeError>;

/// Lightweight projection for scraping, manual refresh children, and
/// identification targets. Omits heavy playback-only JSONB columns
/// (`media_sources`, `media_streams`, `chapters`, `remote_trailers`) while
/// preserving every field needed for scraping, artwork, lock checks, and NFO.
pub const SCRAPE_ITEM_FIELDS: emby_db::repo::items::MediaItemFields =
    emby_db::repo::items::MediaItemFields {
        images: true,
        primary_image_only: false,
        overview: true,
        provider_ids: true,
        people: true,
        media_sources: false,
        media_streams: false,
        chapters: false,
        genres: true,
        studios: true,
        tags: true,
        external_urls: true,
        remote_trailers: false,
        locked_fields: true,
    };

/// Root-item refresh projection retains playback probe fields in addition to
/// [`SCRAPE_ITEM_FIELDS`] so `ManualProbePort` can inspect and persist probed
/// technical facts on the explicitly requested item.
const ROOT_REFRESH_ITEM_FIELDS: emby_db::repo::items::MediaItemFields =
    emby_db::repo::items::MediaItemFields {
        media_sources: true,
        media_streams: true,
        chapters: true,
        ..SCRAPE_ITEM_FIELDS
    };

#[async_trait::async_trait]
pub trait ManualProbePort: Send + Sync {
    async fn probe(
        &self,
        row: &emby_db::models::MediaItemRow,
        options: ProbeOptions,
    ) -> Result<bool, String>;
}
pub struct ProbeOptions {
    pub prefer_mediainfo_sidecar: bool,
    pub persist_media_info_mode: emby_core::settings::MediaInfoPersistMode,
    pub force_reprobe: bool,
}
pub struct RefreshPlan {
    pub item_id: i64,
    pub item_type: String,
    pub recursive: bool,
    pub replace_metadata: bool,
    pub replace_images: bool,
    pub provider_cfg: MetadataProviderConfig,
    pub lib_opts: Value,
}

pub async fn refresh(service: &ScrapeService, plan: RefreshPlan) -> ScrapeResult<()> {
    crate::scraper::validate_options(&plan.lib_opts)?;
    let RefreshPlan {
        item_id,
        item_type,
        recursive,
        replace_metadata,
        replace_images,
        provider_cfg,
        lib_opts,
    } = plan;
    let concurrency = service.gate.limit().clamp(1, 16);
    let targets = if recursive {
        emby_db::repo::items::get_recursive_refresh_version_ids(&service.db, item_id, &item_type)
            .await?
    } else {
        vec![(item_id, item_type)]
    };
    let mut error_message = None;
    let dir_cache = DirCompanionCache::new(&lib_opts);
    let mut stages = [Vec::new(), Vec::new(), Vec::new()];
    for (id, item_type) in targets {
        let stage = match item_type.as_str() {
            "Series" => 0,
            "Season" => 1,
            _ => 2,
        };
        stages[stage].push(id);
    }
    for stage_ids in stages {
        let mut results = stream::iter(stage_ids)
            .map(|target_id| {
                refresh_one_item_metadata(
                    service,
                    target_id,
                    &provider_cfg,
                    &lib_opts,
                    replace_metadata,
                    replace_images,
                    &dir_cache,
                    target_id == item_id,
                )
            })
            .buffer_unordered(concurrency);
        while let Some(result) = results.next().await {
            if let Err(error) = result {
                tracing::warn!(%item_id, %error, "Manual refresh failed");
                error_message.get_or_insert(error);
            }
        }
    }
    // A refresh is asynchronous; invalidate after all targets have
    // completed so subsequent reads cannot retain the old metadata.
    service.hooks.invalidate().await;

    match error_message {
        Some(error) => Err(error),
        None => Ok(()),
    }
}
#[allow(clippy::too_many_arguments)]
async fn refresh_one_item_metadata(
    service: &ScrapeService,
    item_id: i64,
    provider_cfg: &MetadataProviderConfig,
    lib_opts: &Value,
    replace_metadata: bool,
    replace_images: bool,
    dir_cache: &DirCompanionCache,
    refresh_media_info: bool,
) -> ScrapeResult<()> {
    let pool = &service.db;
    let fields = if refresh_media_info {
        ROOT_REFRESH_ITEM_FIELDS
    } else {
        SCRAPE_ITEM_FIELDS
    };
    let Some(row) = emby_db::repo::items::get_by_id_projected(pool, item_id, fields).await? else {
        return Ok(());
    };
    let name = row.name.clone();
    let year = row.production_year;
    let item_type = row.r#type.clone();

    // Only probe an explicitly requested file, never every episode of a show.
    if refresh_media_info {
        let options = ProbeOptions {
            force_reprobe: replace_metadata,
            prefer_mediainfo_sidecar: provider_cfg.prefer_mediainfo_sidecar,
            persist_media_info_mode: provider_cfg.persist_media_info_mode,
        };
        if let Err(e) = service.probe.probe(&row, options).await {
            tracing::warn!("Manual media probe failed for '{name}': {e}");
        }
    }

    if row.is_locked() {
        tracing::info!(
            item_id = %item_id,
            name = %name,
            "Skipping manual metadata refresh because LockData is enabled"
        );
        return Ok(());
    }

    let mut scrape_opts = ScrapeOptions::from_validated_options(lib_opts, &item_type);
    if replace_metadata {
        scrape_opts.read_local_metadata = false;
    }
    scrape_opts
        .library_name
        .clone_from(&provider_cfg.library_name);
    scrape_opts.replace_metadata = replace_metadata;
    scrape_opts.replace_images = replace_images;
    let has_effective_remote = provider_cfg
        .providers
        .has_effective_sources_for_options(&scrape_opts);
    let sources = if has_effective_remote {
        provider_cfg.providers.manual_sources()
    } else {
        Vec::new()
    };

    let mpath = row.path.as_deref().map(PathBuf::from);
    // Skip directory enumeration completely when neither local NFO nor local
    // artwork can be consumed (e.g. FullRefresh with ReplaceAllImages=true).
    let (nfo_path, image_paths) = if !scrape_opts.read_local_metadata && replace_images {
        (None, Vec::new())
    } else {
        let (nfo, imgs) =
            companion_metadata_files_cached(mpath.as_deref(), &item_type, dir_cache).await?;
        (
            scrape_opts.read_local_metadata.then_some(nfo).flatten(),
            if replace_images { Vec::new() } else { imgs },
        )
    };

    if sources.is_empty() && nfo_path.is_none() && image_paths.is_empty() {
        tracing::debug!("No metadata providers or local metadata configured for '{name}'");
        return Ok(());
    }

    let request = ScrapeRequest {
        item_id,
        name: &name,
        year,
        item_type: &item_type,
        sources: &sources,
        media_path: mpath.as_deref(),
        nfo_path: nfo_path.as_deref(),
        image_paths: &image_paths,
        language: &provider_cfg.language,
        proxy_url: provider_cfg.proxy_url.as_deref(),
        options: &scrape_opts,
    };
    let outcome = service.manual(request, None).await?;
    if matches!(
        outcome,
        crate::scraper::ScrapeOutcome::Updated { .. }
            | crate::scraper::ScrapeOutcome::ReusedExisting
    ) && matches!(item_type.as_str(), "Movie" | "Episode")
    {
        service
            .hooks
            .identified(row.library_id, vec![item_id], false);
    }
    Ok(())
}

pub struct MetadataProviderConfig {
    pub library_name: Option<String>,
    pub providers: emby_metadata::provider::ProviderBundle,
    pub proxy_url: Option<String>,
    pub language: String,
    prefer_mediainfo_sidecar: bool,
    persist_media_info_mode: emby_core::settings::MediaInfoPersistMode,
}

pub async fn refresh_library_config(
    service: &ScrapeService,
    library_id: i64,
) -> ScrapeResult<(Value, MetadataProviderConfig)> {
    let library = emby_db::repo::libraries::get_by_id(&service.db, library_id)
        .await?
        .ok_or_else(|| ScrapeError::NotFound("Library unavailable".into()))?;
    let options = crate::scraper::persisted_options(&library.options, &library.r#type)?;
    let mut cfg = metadata_provider_config(service, &options).await?;
    cfg.library_name = Some(library.name);
    Ok((options, cfg))
}

pub async fn metadata_provider_config(
    service: &ScrapeService,
    lib_opts: &Value,
) -> ScrapeResult<MetadataProviderConfig> {
    // Legacy collection and person callers pass Null when there is no
    // library. Stored documents go through persisted_options before this API.
    let empty;
    let lib_opts = if lib_opts.is_null() {
        empty = serde_json::json!({});
        &empty
    } else {
        lib_opts
    };
    let rt = service.hooks.settings().await;
    let (language, providers) =
        crate::resume::scan_providers(&rt, lib_opts, service.shutdown.clone())?;
    Ok(MetadataProviderConfig {
        library_name: None,
        providers,
        language,
        proxy_url: rt.http_proxy.clone(),
        prefer_mediainfo_sidecar: rt.enhancements.prefer_strm_mediainfo_sidecar,
        persist_media_info_mode: rt.enhancements.persist_media_info_mode,
    })
}

#[derive(Default)]
pub struct DirCompanionCache {
    options: ScanOptions,
    entries: tokio::sync::Mutex<
        std::collections::HashMap<PathBuf, Arc<tokio::sync::OnceCell<CompanionIndex>>>,
    >,
}

impl DirCompanionCache {
    pub fn new(options: &Value) -> Self {
        Self {
            options: discovery_options(options),
            ..Self::default()
        }
    }
}

/// Strictly item-type-aware companion metadata lookup with per-directory
/// caching so recursive TV refreshes never bind `tvshow.nfo` to individual
/// episodes or re-stat the same cloud-drive folder O(N^2) times.
pub async fn companion_metadata_files_cached(
    media_path: Option<&FsPath>,
    item_type: &str,
    cache: &DirCompanionCache,
) -> ScrapeResult<(Option<PathBuf>, Vec<PathBuf>)> {
    let Some(media_path) = media_path else {
        return Ok((None, Vec::new()));
    };
    let is_folder_item = matches!(item_type, "Series" | "Season");
    let (dir, media_stem) = if is_folder_item {
        let Some(dir) = CompanionIndex::folder_for(media_path)
            .await
            .map_err(ScrapeError::IoError)?
        else {
            return Ok((None, Vec::new()));
        };
        (dir, String::new())
    } else {
        let Some(parent) = media_path.parent() else {
            return Ok((None, Vec::new()));
        };
        let stem = media_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
            .to_owned();
        (parent, stem)
    };

    let slot = cache
        .entries
        .lock()
        .await
        .entry(dir.to_owned())
        .or_default()
        .clone();
    let listing = slot
        .get_or_try_init(|| CompanionIndex::read(dir, &cache.options))
        .await
        .map_err(ScrapeError::IoError)?;
    Ok(listing.refresh_metadata(&media_stem, item_type))
}

#[cfg(test)]
mod tests {
    use super::{ROOT_REFRESH_ITEM_FIELDS, SCRAPE_ITEM_FIELDS};

    #[test]
    fn scrape_projection_omits_heavy_playback_columns_and_preserves_metadata_fields() {
        const {
            assert!(!SCRAPE_ITEM_FIELDS.media_sources);
            assert!(!SCRAPE_ITEM_FIELDS.media_streams);
            assert!(!SCRAPE_ITEM_FIELDS.chapters);
            assert!(!SCRAPE_ITEM_FIELDS.remote_trailers);

            assert!(SCRAPE_ITEM_FIELDS.images);
            assert!(SCRAPE_ITEM_FIELDS.overview);
            assert!(SCRAPE_ITEM_FIELDS.provider_ids);
            assert!(SCRAPE_ITEM_FIELDS.people);
            assert!(SCRAPE_ITEM_FIELDS.genres);
            assert!(SCRAPE_ITEM_FIELDS.studios);
            assert!(SCRAPE_ITEM_FIELDS.tags);
            assert!(SCRAPE_ITEM_FIELDS.external_urls);
            assert!(SCRAPE_ITEM_FIELDS.locked_fields);

            assert!(ROOT_REFRESH_ITEM_FIELDS.media_sources);
            assert!(ROOT_REFRESH_ITEM_FIELDS.media_streams);
            assert!(ROOT_REFRESH_ITEM_FIELDS.chapters);
            assert!(!ROOT_REFRESH_ITEM_FIELDS.remote_trailers);
        }
    }
}
