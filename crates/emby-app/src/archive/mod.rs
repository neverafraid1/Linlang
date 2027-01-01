//! Single-writer archive pipeline. HTTP callers only enqueue durable work.
mod catalog;
mod discovery;
mod executor;
mod probe;
mod recovery;
mod service;
mod storage;

pub use emby_archive::{config, import_sy, parser::EpisodeMatch, template};
pub use emby_db::repo::archive::{
    ArchiveConfigRow, ArchiveJobRow, ArchiveTaskConfig, ArchiveTaskRow,
};
pub(crate) use service::ArchiveRuntime;
pub use service::{ArchiveService, CategoryTarget, JobFilter, ResolveAction, ResolveRequest};

use crate::{AppError, AppResult};
use serde_json::Value;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationRetryJournal {
    pub observation_retries: u8,
}

fn invalid(e: impl std::fmt::Display) -> AppError {
    AppError::ValidationError(e.to_string())
}
fn conflict(e: impl std::fmt::Display) -> AppError {
    AppError::Conflict(e.to_string())
}
fn internal(e: impl std::fmt::Display) -> AppError {
    AppError::InternalError(e.to_string())
}
fn json(value: impl serde::Serialize) -> AppResult<Value> {
    serde_json::to_value(value).map_err(internal)
}
