//! Application services shared by the server and protocol adapters.
#![recursion_limit = "256"]

pub mod error;
pub mod runtime;
pub use error::{AppError, AppResult};

pub use emby_catalog::access;
pub mod activity;
pub mod analysis;
pub mod archive;
mod artifacts;
pub mod artwork;
pub mod authentication;
pub mod backup;
pub mod bif;
pub mod branding;
pub mod browse;
pub mod clouddrive;
pub mod configuration;
pub mod cover_generator;
pub mod delivery;
pub mod discovery;
pub mod emby_migration;
pub mod encoder;
pub mod enhancements;
pub mod external_lists;
pub mod http_client;
pub mod image_store;
pub mod indexing;
pub mod library_admin;
pub mod library_helpers;
pub mod media_cleanup;
pub mod media_probe;
pub mod metadata;
pub mod opensubtitles;
pub mod playback;
pub mod playback_info;
pub mod playback_reporting;
pub mod posterizarr;
pub mod resource_ids;
pub mod scrobble;
pub mod sessions;
mod setup;
pub mod smart_collections;
pub mod streaming;
pub mod tasks;
pub mod temp_file;
pub mod types;
pub mod user_helpers;
pub mod webhooks;
pub mod workers;

pub mod subtitles;

pub mod assembly;

#[cfg(feature = "test-support")]
pub mod test_support;
