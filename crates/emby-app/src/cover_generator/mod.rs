//! Application service for library and collection cover generation.
//!
//! Coordinates configuration persistence, target enumeration, local-only poster
//! collection, blocking render execution, manual-cover protection, batch/scheduled
//! refreshes, and custom font storage.

mod artwork;
mod batch;
mod candidates;
mod config;
mod delivery;
mod dto;
mod fonts;
mod render;
mod settings;
mod targets;
mod validation;

use artwork::*;
pub use batch::*;
pub use candidates::*;
pub use config::*;
use delivery::load_config_tx;
#[cfg(feature = "test-support")]
pub use delivery::viewer_can_read_primary_tx;
pub(crate) use delivery::{
    Delivery, browse_collections, check_cover_delivery, filter_admin_tags, filter_library_tags,
};
pub use dto::*;
pub use fonts::{CoverFontInfo, delete_custom_font, list_fonts, save_custom_font};
pub use render::*;
pub use settings::*;
pub use targets::*;
pub use validation::*;

use std::collections::{HashMap, HashSet};

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use crate::error::{AppError, AppResult};
use crate::image_store::ImageStore;
use chrono::Utc;
use emby_core::concurrency::{KeyedAsyncLocks, until_cancelled};
use emby_core::virtual_library::VirtualLibraryConfig;
pub use emby_cover_render::MAX_FONT_FILE_BYTES;
use emby_cover_render::{
    CoverAspectRatio, CoverColorMode, CoverFontScale, CoverImageFormat, CoverPosterInput,
    CoverRenderSpec, CoverTemplate, RenderedCover, artwork_requirements, normalize_hex_color,
    render_cover,
};
use emby_db::models::{CollectionRow, LibraryRow};
use emby_dto::admin::cover_generator::{
    CoverAspectRatioDto, CoverBatchGenerateResponse, CoverBatchItemResultDto,
    CoverBatchItemStatusDto, CoverColorModeDto, CoverFontInfoDto, CoverFontScaleDto,
    CoverGenerateRequest, CoverGenerateResponse, CoverGeneratorConfigResponse, CoverImageFormatDto,
    CoverPreviewRequest, CoverSelectionModeDto, CoverTargetConfigDto, CoverTargetConfigPatchDto,
    CoverTargetKindDto, CoverTargetSummaryDto, CoverTemplateDto, UpdateCoverGeneratorConfigRequest,
};
use tokio::sync::{Mutex as AsyncMutex, Semaphore, watch};
use tracing::{debug, warn};
use uuid::Uuid;

const MAX_POSTER_FILE_BYTES: usize = 32 * 1024 * 1024;
const MAX_CONCURRENT_COVER_RENDERS: usize = 2;
static FONT_SLOTS: Semaphore = Semaphore::const_new(2);
static CONFIG_LOCK: OnceLock<AsyncMutex<()>> = OnceLock::new();
static BATCH_LOCK: OnceLock<AsyncMutex<()>> = OnceLock::new();
static TARGET_COVER_LOCKS: OnceLock<KeyedAsyncLocks<String>> = OnceLock::new();
static COVER_RENDER_SEMAPHORE: OnceLock<Arc<Semaphore>> = OnceLock::new();

fn config_lock() -> &'static AsyncMutex<()> {
    CONFIG_LOCK.get_or_init(|| AsyncMutex::new(()))
}

fn batch_lock() -> &'static AsyncMutex<()> {
    BATCH_LOCK.get_or_init(|| AsyncMutex::new(()))
}

fn target_cover_lock(canonical_target_key: &str) -> Arc<AsyncMutex<()>> {
    TARGET_COVER_LOCKS
        .get_or_init(KeyedAsyncLocks::default)
        .lock_for(canonical_target_key.to_owned())
}

pub(super) fn is_cancelled(cancel_rx: Option<&watch::Receiver<bool>>) -> bool {
    cancel_rx.is_some_and(|rx| *rx.borrow())
}

pub(super) async fn acquire_target_cover_lock(
    canonical_target_key: &str,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Option<tokio::sync::OwnedMutexGuard<()>> {
    let lock = target_cover_lock(canonical_target_key);
    until_cancelled(cancel_rx, lock.lock_owned()).await
}

fn cover_render_semaphore() -> &'static Arc<Semaphore> {
    COVER_RENDER_SEMAPHORE.get_or_init(|| Arc::new(Semaphore::new(MAX_CONCURRENT_COVER_RENDERS)))
}

#[derive(Debug, Clone)]
pub enum TargetSource {
    PhysicalLibrary(LibraryRow),
    VirtualLibrary {
        library: LibraryRow,
        config: Box<VirtualLibraryConfig>,
    },
    Collection(CollectionRow),
}

#[derive(Debug, Clone)]
pub struct TargetDescriptor {
    pub target_key: String,
    pub kind: CoverTargetKind,
    pub target_id: i64,
    pub name: String,
    pub collection_type: Option<String>,
    pub is_virtual: bool,
    pub source: TargetSource,
}

#[derive(Debug, Clone)]
pub struct CoverTargetSummary {
    pub target_key: String,
    pub kind: CoverTargetKind,
    pub id: i64,
    pub name: String,
    pub collection_type: Option<String>,
    pub is_virtual: bool,
    pub default_aspect_ratio: CoverAspectRatio,
    pub default_subtitle: String,
    pub has_primary_image: bool,
    pub is_generated_cover: bool,
    pub has_manual_cover: bool,
    pub current_image_tag: Option<String>,
    pub config: CoverTargetConfig,
}

#[derive(Debug, Clone)]
pub struct CoverOverrideParams {
    pub target_key: String,
    pub template: Option<CoverTemplate>,
    pub aspect_ratio: Option<CoverAspectRatio>,
    pub title: Option<String>,
    pub subtitle: Option<String>,
    pub font: Option<String>,
    pub english_font: Option<String>,
    pub font_scale: Option<CoverFontScale>,
    pub selection_mode: Option<CoverSelectionMode>,
    pub color_mode: Option<CoverColorMode>,
    pub bg_color: Option<String>,
    pub output_format: Option<CoverImageFormat>,
    pub pinned_item_ids: Option<Vec<i64>>,
    pub excluded_item_ids: Option<Vec<i64>>,
    pub random_seed: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct GenerateCoverParams {
    pub overrides: CoverOverrideParams,
    pub save_config: bool,
}

#[derive(Debug, Clone)]
pub struct GeneratedCoverOutcome {
    pub target_key: String,
    pub image_tag: String,
    pub width: u32,
    pub height: u32,
    pub palette_hex: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchItemStatus {
    Generated,
    SkippedManual,
    SkippedExcluded,
    Failed,
}

#[derive(Debug, Clone)]
pub struct BatchItemOutcome {
    pub target_key: String,
    pub name: String,
    pub status: BatchItemStatus,
    pub image_tag: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct BatchGenerateOutcome {
    pub generated: u32,
    pub skipped_manual: u32,
    pub skipped_excluded: u32,
    pub failed: u32,
    pub results: Vec<BatchItemOutcome>,
}

#[cfg(test)]
pub(crate) mod test_support {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/cover_font.rs"
    ));
}

#[cfg(test)]
mod tests;
