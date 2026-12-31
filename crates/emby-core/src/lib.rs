#![recursion_limit = "256"]

pub mod chinese;
pub mod concurrency;
pub mod config;
pub mod episode_range;
pub mod error;
pub use error::{DomainError, DomainResult};
pub mod jobs;
pub mod library_options;
pub mod media_info;
pub mod media_name;
pub mod metadata_fields;
pub mod outbound;
pub mod path_protection;
pub mod playback_reporting;
pub mod posterizarr;
pub mod redaction;
pub mod scrobble;
pub mod settings;
pub mod state;
pub mod virtual_library;
pub mod webhook;

use std::sync::OnceLock;

static BUILD_VERSION: OnceLock<&'static str> = OnceLock::new();
static BUILD_REVISION: OnceLock<&'static str> = OnceLock::new();

/// Register compile-time release metadata from the top-level binary crate so
/// changing `LINLANG_VERSION` or `LINLANG_GIT_REVISION` does not cascade a
/// full workspace rebuild through `emby-core`.
pub fn register_build_identity(version: &'static str, revision: &'static str) {
    let _ = BUILD_VERSION.set(version);
    let _ = BUILD_REVISION.set(revision);
}

/// Version embedded by the Docker release build. Local developer images use
/// the explicit `dev` fallback instead of pretending to be a published tag.
pub fn linlang_version() -> &'static str {
    BUILD_VERSION.get().copied().unwrap_or("dev")
}

/// Source revision embedded by an image build. This is intentionally separate
/// from the public server version so Emby clients continue to receive a
/// conventional version string.
pub fn linlang_build_revision() -> &'static str {
    BUILD_REVISION.get().copied().unwrap_or("local")
}

pub mod timing;

pub mod hls;
