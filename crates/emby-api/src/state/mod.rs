//! HTTP-local image caches and WebSocket connection lifetimes.
mod sessions;
pub(crate) use sessions::*;
mod images;

pub(crate) use images::*;

use dashmap::{DashMap, mapref::entry::Entry};
use emby_app::artwork::assets::VersionArtwork as MediaVersionImageTarget;
pub use emby_app::http_client::{ProxyClientBuildError, ProxyHttpClientCache};
pub use emby_app::types::{BackupStatus, EMBY_COMPAT_VERSION, ServerControl, emby_date};
use emby_core::{
    concurrency::lock_unpoisoned,
    config::{MAX_RENDERED_IMAGE_MEM_ENTRY_BYTES, rendered_image_memory_cache_bytes},
};

use std::borrow::Cow;
use std::time::{Duration, Instant};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock},
};
use tokio::sync::watch;

pub(crate) use emby_app::subtitles::SubtitleState;
pub(crate) const DEFAULT_IMAGE_DIMENSION_CACHE_LIMIT: usize = 16_384;
pub(crate) const DEFAULT_IMAGE_TARGET_CACHE_LIMIT: usize = 16_384;
pub(crate) const DEFAULT_MISSING_IMAGE_TARGET_CACHE_LIMIT: usize = 2_048;
const IMAGE_TARGET_CACHE_TTL: Duration = Duration::from_secs(60);
const MISSING_IMAGE_TARGET_CACHE_TTL: Duration = Duration::from_secs(15);
const IMAGE_HEADER_PROBE_CONCURRENCY: usize = 8;
const MAX_INFLIGHT_RENDERS: usize = 512;
const RENDERED_IMAGE_DISK_WRITE_CONCURRENCY: usize = 8;
// Includes both active writers and renders waiting for a writer.
const RENDERED_IMAGE_DISK_WRITE_QUEUE_LIMIT: usize = 16;

#[cfg(test)]
mod tests;
