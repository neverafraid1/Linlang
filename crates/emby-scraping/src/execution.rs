//! Per-version serialization and intake policy for all scrape entry points.
use crate::scraper::{ScrapeOutcome, ScrapeRequest, scrape_tracked};
use emby_core::concurrency::{DynamicGate, KeyedAsyncLocks, until_cancelled};
use emby_db::{
    PgPool,
    repo::{items, scrape_tracking},
};
use std::{
    borrow::Cow,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock},
};
use tokio::sync::{OwnedMutexGuard, watch};

#[derive(Debug, thiserror::Error)]
pub enum ScrapeError {
    #[error(transparent)]
    Database(#[from] emby_db::DbError),
    #[error("{0}")]
    Failed(String),
    #[error("Missing identification target")]
    MissingTarget,
    #[error("{0}")]
    ValidationError(String),
    #[error(transparent)]
    IoError(#[from] std::io::Error),
    #[error("{0}")]
    NotFound(String),
    #[error("Metadata refresh cancelled")]
    Cancelled,
    #[error(transparent)]
    Provider(#[from] emby_metadata::MetadataError),
}

use emby_core::posterizarr::PosterizarrDispatchEvent;

#[async_trait::async_trait]
pub trait ScrapeHooks: Send + Sync {
    async fn settings(&self) -> crate::settings::ScrapeSettings;
    async fn invalidate(&self);
    fn identified(&self, library_id: i64, ids: Vec<i64>, from_resume: bool);
}
#[derive(Clone)]
pub struct ScrapeService {
    pub db: PgPool,
    pub cache_dir: PathBuf,
    pub gate: Arc<DynamicGate>,
    pub notify: Arc<tokio::sync::Notify>,
    pub shutdown: watch::Receiver<bool>,
    pub artwork: &'static dyn crate::artwork::ArtworkPort,
    pub probe: Arc<dyn crate::refresh::ManualProbePort>,
    pub hooks: Arc<dyn ScrapeHooks>,
    pub dispatch: Option<tokio::sync::mpsc::Sender<PosterizarrDispatchEvent>>,
}

// Serialize an automatic attempt with a manual one for the same version,
// including the final queue acknowledgement, without holding a DB connection.
static VERSION_LOCKS: LazyLock<KeyedAsyncLocks<i64>> = LazyLock::new(KeyedAsyncLocks::default);

/// Acquire the per-version scrape serialization guard for `version_id` so an
/// in-flight background auto-scrape finishes before a manual Identify mutates
/// provider bindings and refreshes metadata.
pub async fn lock_version_scrape(version_id: i64) -> OwnedMutexGuard<()> {
    VERSION_LOCKS.lock_for(version_id).lock_owned().await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrapeMode {
    Queued,
    CatchUp,
    Manual,
    LocalSidecarOnly,
}

impl ScrapeService {
    fn emit_posterizarr_dispatch(&self, event: emby_core::posterizarr::PosterizarrDispatchEvent) {
        if let Some(tx) = &self.dispatch
            && let Err(error) = tx.try_send(event)
        {
            tracing::warn!(
                item_id = error.into_inner().item_id,
                "Posterizarr queue unavailable"
            );
        }
    }

    pub async fn emit_for_outcome(&self, item_id: i64, outcome: &ScrapeOutcome, force: bool) {
        if !matches!(
            outcome,
            ScrapeOutcome::Updated {
                posterizarr_dispatch_needed: true,
                ..
            }
        ) || self.dispatch.is_none()
        {
            return;
        }
        // A provider match can bind a new version to another entity.
        if let Ok(Some(row)) = scrape_tracking::scrape_target(&self.db, item_id).await {
            self.emit_posterizarr_dispatch(PosterizarrDispatchEvent {
                item_id,
                entity_id: row.entity_id,
                library_id: row.library_id,
                item_type: row.item_type,
                force,
            });
        }
    }

    pub async fn manual(
        &self,
        request: ScrapeRequest<'_>,
        guard: Option<OwnedMutexGuard<()>>,
    ) -> Result<ScrapeOutcome, ScrapeError> {
        self.execute(request, ScrapeMode::Manual, None, guard)
            .await?
            .ok_or(ScrapeError::Cancelled)
    }
    pub async fn run(
        &self,
        request: ScrapeRequest<'_>,
        mode: ScrapeMode,
        cancel: Option<&watch::Receiver<bool>>,
    ) -> Result<Option<ScrapeOutcome>, ScrapeError> {
        self.execute(request, mode, cancel, None).await
    }
    async fn execute(
        &self,
        request: ScrapeRequest<'_>,
        mode: ScrapeMode,
        cancel: Option<&watch::Receiver<bool>>,
        existing_guard: Option<OwnedMutexGuard<()>>,
    ) -> Result<Option<ScrapeOutcome>, ScrapeError> {
        let cancel = Some(cancel.unwrap_or(&self.shutdown));
        let _guard = match existing_guard {
            Some(guard) => guard,
            None => {
                let lock = VERSION_LOCKS.lock_for(request.item_id);
                let Some(guard) = until_cancelled(cancel, lock.lock_owned()).await else {
                    return Ok(None);
                };
                guard
            }
        };
        let Some(_permit) = until_cancelled(cancel, self.gate.acquire()).await else {
            return Ok(None);
        };
        let item_id = request.item_id;
        let mut options = Cow::Borrowed(request.options);
        let job;
        let images;
        let request = match mode {
            ScrapeMode::Queued => {
                let Some(current) =
                    scrape_tracking::due_scrape_queue_item(&self.db, item_id).await?
                else {
                    return Ok(None);
                };
                job = current;
                images = job
                    .image_paths
                    .iter()
                    .map(PathBuf::from)
                    .collect::<Vec<_>>();
                if options.force_title_search != job.force_title_search {
                    options.to_mut().force_title_search = job.force_title_search;
                }
                ScrapeRequest {
                    name: &job.name,
                    year: job.production_year,
                    item_type: &job.item_type,
                    media_path: job.media_path.as_deref().map(Path::new),
                    nfo_path: job.nfo_path.as_deref().map(Path::new),
                    image_paths: &images,
                    ..request
                }
            }
            ScrapeMode::CatchUp => {
                let Some(id) = items::entity_id_for_version(&self.db, item_id).await? else {
                    return Ok(None);
                };
                if scrape_tracking::is_scrape_in_backoff(&self.db, id).await? {
                    return Ok(None);
                }
                request
            }
            ScrapeMode::LocalSidecarOnly => {
                if !options.local_sidecar_only {
                    options.to_mut().local_sidecar_only = true;
                }
                request
            }
            ScrapeMode::Manual => request,
        };
        // Only admission and provider reads are cancellable. Once started, the
        // scrape retains its version guard until every DB write and acknowledgement
        // completes. Dropping this future could discard a commit acknowledgement.
        if cancel.is_some_and(|rx| *rx.borrow()) {
            return Ok(None);
        }
        let mut catalog_written = false;
        let result = scrape_tracked(
            &self.db,
            &self.cache_dir,
            self.artwork,
            ScrapeRequest {
                options: &options,
                ..request
            },
            &mut catalog_written,
        )
        .await;
        if result.is_err() && catalog_written {
            self.hooks.invalidate().await;
        }
        if cancel.is_some_and(|rx| *rx.borrow())
            && result.as_ref().is_err_and(|error| {
                error
                    .downcast_ref::<emby_metadata::MetadataError>()
                    .is_some_and(emby_metadata::MetadataError::is_cancelled)
            })
        {
            return Ok(None);
        }
        let outcome = result.map_err(|error| {
            ScrapeError::Failed(scrape_tracking::sanitize_scrape_error(&error.to_string()))
        })?;
        self.emit_for_outcome(item_id, &outcome, options.replace_images)
            .await;
        Ok(Some(outcome))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn lock_version_scrape_serializes_same_version_without_blocking_distinct_versions() {
        let guard = lock_version_scrape(-1).await;
        let mut other = std::pin::pin!(lock_version_scrape(-2));
        assert!(futures_util::poll!(&mut other).is_ready());
        let mut waiting = std::pin::pin!(lock_version_scrape(-1));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        drop(guard);
        assert!(futures_util::poll!(&mut waiting).is_ready());
    }
}
