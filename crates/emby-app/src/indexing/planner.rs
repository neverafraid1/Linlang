use super::scan::{LibraryScan, existing_item_needs_metadata_refresh, remove_deleted_media_cache};
use super::source::{
    media_info_requires_background_probe, media_target_for_log, read_resolved_strm_source,
};
use crate::artifacts::remove_version_caches;
use emby_db::repo::items;
use emby_library::hierarchy::HierarchyItem;
use emby_library::ingestion::{Added, Existing, Folder, IndexBatchSink};
use emby_library::mount::ScanReadError;
use emby_library::source::SourceResolverPort;
use emby_scraping::{
    LibraryScrapePlan,
    queue::{
        MetadataPlan, MetadataWorkQueue, ProbePlan, QueuedMetadataItem,
        item_needs_image_scrape_with_backdrops,
    },
};
use std::path::{Path, PathBuf};
use tracing::debug;

pub fn needs_metadata_or_artwork_with_plan(
    item: &HierarchyItem,
    item_type: &str,
    scrape_plan: &LibraryScrapePlan,
    local_images: &[PathBuf],
    is_incremental_scan: bool,
) -> bool {
    item.needs_scrape
        || ((!is_incremental_scan || !local_images.is_empty())
            && scrape_plan.item_needs_image_scrape_with_backdrops(
                item_type,
                None,
                &item.image_tags,
                &item.backdrop_image_tags,
                local_images,
            ))
}

pub fn needs_metadata_or_artwork(
    item: &HierarchyItem,
    item_type: &str,
    lib_opts: &serde_json::Value,
    local_images: &[PathBuf],
    is_incremental_scan: bool,
) -> bool {
    if let Ok(scrape_plan) = LibraryScrapePlan::from_library_options(lib_opts) {
        needs_metadata_or_artwork_with_plan(
            item,
            item_type,
            &scrape_plan,
            local_images,
            is_incremental_scan,
        )
    } else {
        item.needs_scrape
            || ((!is_incremental_scan || !local_images.is_empty())
                && item_needs_image_scrape_with_backdrops(
                    item_type,
                    None,
                    &item.image_tags,
                    &item.backdrop_image_tags,
                    lib_opts,
                    local_images,
                ))
    }
}

type FolderLocalAssets = (Option<PathBuf>, Vec<PathBuf>);
pub(super) fn changed_assets(
    scan: &LibraryScan,
    nfo: Option<&PathBuf>,
    images: &[PathBuf],
) -> FolderLocalAssets {
    let nfo = nfo
        .filter(|path| scan.changed_sidecars.contains(*path))
        .cloned();
    let images = images
        .iter()
        .filter(|path| scan.changed_sidecars.contains(*path))
        .cloned()
        .collect();
    (nfo, images)
}

async fn enqueue_folder(
    scan: &LibraryScan,
    queue: &mut MetadataWorkQueue,
    needs_scrape: bool,
    mut item: QueuedMetadataItem,
) -> anyhow::Result<()> {
    let (nfo, images) = changed_assets(scan, item.nfo_path.as_ref(), &item.image_paths);
    if !needs_scrape {
        if nfo.is_none() && images.is_empty() {
            return Ok(());
        }
        item.nfo_path = nfo;
        item.image_paths = images.clone();
        item.metadata = MetadataPlan::LocalSidecars;
        item.force_title_search = false;
    }
    item.replace_local_image_paths = images;
    queue.push(item).await?;
    Ok(())
}

fn existing_item_plan(
    scan: &LibraryScan,
    existing: &items::ScannerMediaItemRow,
    discovered: &emby_scanner::scanner::DiscoveredItem,
    content_changed: bool,
    episode_identity_reset: bool,
) -> (ProbePlan, bool) {
    let scrape_plan = &scan.scrape_plan;
    // 未刮削、未探测、集号/父剧变更拆分，或配置要求的封面仍缺失时重新入队。
    // ProviderIds 只能说明识别成功，不能说明图片下载也已完成。
    let has_sibling_sidecar = scan.enhancements.prefer_strm_mediainfo_sidecar
        && discovered.mediainfo_sidecar_path.is_some();
    let has_central_sidecar =
        scan.enhancements.prefer_strm_mediainfo_sidecar && scan.central_mediainfo_dir_exists;
    let has_offline_sidecar = has_sibling_sidecar || has_central_sidecar;
    let not_scraped = episode_identity_reset || existing.provider_ids == serde_json::json!({});
    let not_probed = media_info_requires_background_probe(
        &existing.media_streams,
        existing.strm_target.as_deref(),
        scan.enhancements.extract_remote_strm_media_info,
        has_offline_sidecar,
    );
    let missing_images = episode_identity_reset
        || scrape_plan.item_needs_image_scrape_with_backdrops(
            &existing.r#type,
            Some(discovered.media_path.as_path()),
            &existing.image_tags,
            &existing.backdrop_image_tags,
            &discovered.image_paths,
        );
    let missing_tvdb_crosswalk = scrape_plan.item_needs_tvdb_crosswalk(
        &existing.r#type,
        &existing.provider_ids,
        scan.tvdb_available,
    );
    // A replacement cannot reuse its old sidecar. For unchanged media,
    // both sibling and central offline mediainfo sidecars remain usable
    // under `ProbePlan::Resolve` even when live stream probing is disabled.
    let probe = match (content_changed, scan.extract_media_info) {
        (true, true) => ProbePlan::Live,
        (false, _) if not_probed && (scan.extract_media_info || has_offline_sidecar) => {
            ProbePlan::Resolve
        }
        _ => ProbePlan::Skip,
    };
    let needs_metadata = episode_identity_reset
        || existing_item_needs_metadata_refresh(
            scan.is_incremental_scan && !scan.manual_metadata_refresh,
            not_scraped,
            missing_images,
            missing_tvdb_crosswalk,
            discovered.nfo_path.is_some(),
            !discovered.image_paths.is_empty(),
        );
    (probe, needs_metadata)
}

pub struct Planner<'a> {
    pub scan: &'a LibraryScan,
    pub queue: MetadataWorkQueue,
}
impl SourceResolverPort for Planner<'_> {
    async fn resolve(&self, path: &Path) -> Result<Option<String>, ScanReadError> {
        let result = read_resolved_strm_source(path)
            .await?
            .map(|source| source.as_ffmpeg_input());
        if let Some(target) = &result {
            debug!(path=%path.display(),target=%media_target_for_log(target),"Resolved STRM");
        }
        Ok(result)
    }
}
impl IndexBatchSink for Planner<'_> {
    async fn folder(&mut self, folder: Folder<'_>) -> anyhow::Result<()> {
        let Folder {
            item,
            kind,
            name,
            year,
            path,
            nfo,
            images,
        } = folder;
        let needed = needs_metadata_or_artwork_with_plan(
            item,
            kind,
            &self.scan.scrape_plan,
            &images,
            self.scan.is_incremental_scan && !self.scan.manual_metadata_refresh,
        );
        enqueue_folder(
            self.scan,
            &mut self.queue,
            needed,
            QueuedMetadataItem {
                id: item.id,
                name: name.to_owned(),
                year,
                item_type: kind.into(),
                media_path: path.map(Path::to_owned),
                observed_version_path: item.version_path.clone(),
                nfo_path: nfo,
                image_paths: images,
                force_title_search: item.force_title_search,
                ..Default::default()
            },
        )
        .await
    }
    async fn existing(&mut self, facts: Existing<'_>) -> anyhow::Result<bool> {
        let Existing {
            existing,
            discovered,
            content_changed,
            episode_identity_reset,
            name: requeue_name,
            year: requeue_year,
            item_type: requeue_type,
        } = facts;
        let scan = self.scan;
        let (probe, needs_metadata) = existing_item_plan(
            scan,
            &existing,
            discovered,
            content_changed,
            episode_identity_reset,
        );
        let (changed_nfo, changed_images) =
            changed_assets(scan, discovered.nfo_path.as_ref(), &discovered.image_paths);
        let metadata = match (scan.refresh_metadata, needs_metadata) {
            (true, true) => MetadataPlan::Scrape,
            (true, false) if changed_nfo.is_some() || !changed_images.is_empty() => {
                MetadataPlan::LocalSidecars
            }
            _ => MetadataPlan::Skip,
        };
        if probe != ProbePlan::Skip || metadata != MetadataPlan::Skip {
            debug!(
                item_id = existing.id,
                ?metadata,
                ?probe,
                "Re-queuing existing item: {}",
                existing.name
            );
            let (nfo_path, image_paths) = match metadata {
                MetadataPlan::Skip => (None, Vec::new()),
                MetadataPlan::LocalSidecars => (changed_nfo, changed_images.clone()),
                MetadataPlan::Scrape => {
                    (discovered.nfo_path.clone(), discovered.image_paths.clone())
                }
            };
            self.queue
                .push(QueuedMetadataItem {
                    id: existing.id,
                    name: requeue_name,
                    year: requeue_year,
                    item_type: requeue_type,
                    media_path: Some(discovered.media_path.clone()),
                    observed_version_path: Some(existing.path),
                    nfo_path,
                    replace_local_image_paths: changed_images,
                    image_paths,
                    mediainfo_sidecar_path: discovered.mediainfo_sidecar_path.clone(),
                    sibling_sidecar_checked: true,
                    probe,
                    metadata,
                    ..Default::default()
                })
                .await?;
        }
        Ok(probe != ProbePlan::Skip)
    }

    async fn added(&mut self, added: Added<'_>) -> anyhow::Result<()> {
        let Added {
            id,
            name,
            year,
            item_type,
            discovered,
            observed_version_path,
            is_playable_media,
        } = added;
        self.queue
            .push(QueuedMetadataItem {
                id,
                name,
                year,
                item_type,
                media_path: Some(discovered.media_path.clone()),
                observed_version_path,
                nfo_path: discovered.nfo_path.clone(),
                image_paths: discovered.image_paths.clone(),
                mediainfo_sidecar_path: discovered.mediainfo_sidecar_path.clone(),
                sibling_sidecar_checked: true,
                is_new: is_playable_media,
                ..Default::default()
            })
            .await?;

        Ok(())
    }
    fn importing(&self) -> bool {
        self.scan
            .state
            .indexing
            .is_library_import_active(self.scan.lib.id)
    }
    async fn invalidated(&self, id: i64, path: &Path) {
        let config = &self.scan.state.config;
        remove_version_caches(&config.cache_dir, id).await;
        crate::media_probe::delete_central_mediainfo_sidecar(&config.data_dir, path).await;
    }
    async fn replaced(&self, cleanup: &items::DeletedMediaCleanup) {
        remove_deleted_media_cache(&self.scan.state, cleanup).await;
    }
}
