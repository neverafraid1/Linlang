use crate::AppResult;
use emby_media::strm::{MediaSource, resolve_strm_target};
use emby_scraping::refresh::{ManualProbePort, ProbeOptions};
use std::path::Path;
use std::sync::Arc;
pub async fn media_source_for_probe(
    row: &emby_db::models::MediaItemRow,
) -> crate::error::AppResult<Option<emby_media::strm::MediaSource>> {
    if let Some(target) = row.strm_target() {
        return Ok(Some(MediaSource::from_resolved_strm_target(target)));
    }

    let Some(path) = row
        .path
        .as_deref()
        .map(str::trim)
        .filter(|path| !path.is_empty())
    else {
        return Ok(None);
    };
    if emby_scanner::formats::is_strm_file(Path::new(path)) {
        let content = emby_media::strm::read_strm_file(Path::new(path))
            .await
            .map_err(|error| {
                crate::error::AppError::InternalError(format!(
                    "Failed to read STRM file '{path}': {error}"
                ))
            })?;
        return resolve_strm_target(Path::new(path), &content)
            .map(Some)
            .ok_or_else(|| crate::error::AppError::ValidationError("STRM file is empty".into()));
    }
    Ok(Some(MediaSource::from_resolved_strm_target(path)))
}

pub(crate) struct ManualProbe {
    pub db: emby_db::PgPool,
    pub data_dir: std::path::PathBuf,
    pub gate: Arc<emby_core::concurrency::DynamicGate>,
    pub probe_semaphore: Arc<tokio::sync::Semaphore>,
}
#[async_trait::async_trait]
impl ManualProbePort for ManualProbe {
    async fn probe(
        &self,
        row: &emby_db::models::MediaItemRow,
        options: ProbeOptions,
    ) -> Result<bool, String> {
        let _permit = self.gate.acquire().await;
        self.refresh_item_media_info(row, options)
            .await
            .map_err(|e| e.to_string())
    }
}
impl ManualProbe {
    async fn clouddrive_for_isolation(
        &self,
    ) -> AppResult<Option<Arc<emby_clouddrive::CloudDriveService>>> {
        let Some(raw) =
            emby_db::repo::settings::get(&self.db, emby_clouddrive::CLOUDDRIVE_SETTING_KEY).await?
        else {
            return Ok(None);
        };
        match emby_clouddrive::CloudDriveConfig::parse_persisted(Some(&raw)) {
            Ok(cfg) if cfg.is_configured() => {
                Ok(Some(emby_clouddrive::CloudDriveService::new(cfg)))
            }
            Ok(_) => Ok(None),
            // Malformed persisted CloudDrive config fails closed into subprocess isolation.
            Err(_) => Ok(Some(emby_clouddrive::CloudDriveService::new(
                emby_clouddrive::CloudDriveConfig {
                    cloud_drive_url: "http://127.0.0.1:1".into(),
                    ..Default::default()
                },
            ))),
        }
    }

    async fn refresh_item_media_info(
        &self,
        row: &emby_db::models::MediaItemRow,
        options: ProbeOptions,
    ) -> AppResult<bool> {
        if !matches!(row.r#type.as_str(), "Movie" | "Episode") {
            return Ok(false);
        }

        let Some(source) = media_source_for_probe(row).await? else {
            return Ok(false);
        };
        let cloud = if source.is_remote() {
            None
        } else {
            self.clouddrive_for_isolation().await?
        };
        let is_local_strm = !source.is_remote()
            && (row.strm_target().is_some()
                || row
                    .path
                    .as_deref()
                    .is_some_and(|p| emby_core::media_info::is_strm_file(Path::new(p))));
        if is_local_strm {
            crate::delivery::authorize_local_media_target(
                &self.db,
                cloud.as_deref(),
                None,
                row.library_id,
                true,
                &source.as_ffmpeg_input(),
            )
            .await?;
        }

        let Some(resolved) = crate::media_probe::resolve_media_probe_with_cloud(
            crate::media_probe::MediaProbeRequest {
                content: (row.id, row.content_revision),
                intent: if options.force_reprobe {
                    crate::media_probe::ProbeIntent::ForceRefresh
                } else {
                    crate::media_probe::ProbeIntent::ManualRefresh
                },
                source: &source,
                media_path: row.path.as_deref().map(Path::new),
                data_dir: &self.data_dir,
                prefer_sidecar: options.prefer_mediainfo_sidecar,
                persist_mode: options.persist_media_info_mode,
                allow_live_probe: true,
                allow_remote_strm_probe: true,
                remote_strm_interval_ms: 0,
                probe_semaphore: &self.probe_semaphore,
                background_cpu_budget: None,
                background_probe_gate: None,
                remote_strm_throttle: None,
                known_sibling_sidecar: None,
                check_central_sidecar: true,
                known_local_file_size: None,
            },
            cloud.as_deref(),
        )
        .await?
        else {
            return Ok(false);
        };
        if !resolved.has_av_stream() {
            return Err(crate::AppError::ValidationError("未探测到音视频流".into()));
        }
        if !resolved.persist(&self.db, row).await? {
            return Ok(false);
        }
        tracing::info!("Probed media info for '{}'", row.name);
        Ok(true)
    }
}
