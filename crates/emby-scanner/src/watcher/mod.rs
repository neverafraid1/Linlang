//! Filesystem watcher — detects media library changes in real time.
//!
//! Strategy:
//! - Uses the `notify` crate (inotify on Linux, FSEvents on macOS) for
//!   kernel-level native filesystem events.
//! - Network/remote filesystems without kernel event support rely on
//!   scheduled library scans or external push notifications (e.g., CloudDrive2
//!   or Webhook API) rather than full-tree directory polling.
//!
//! Events are debounced to avoid triggering multiple scans during
//! batch file operations (e.g., copying a large library).

mod backend;
mod debounce;
mod driver;
mod events;
#[cfg(test)]
mod tests;

pub use backend::{
    FailedWatchRoot, FsWatcherManager, RootWatchOutcome, WatchFailureKind, WatchRegistrationReport,
    WatchedRootHandle, classify_io_watch_error, classify_notify_error,
};
pub use driver::{run_debounce_loop, run_debounce_loop_until, run_debounce_loop_with_protection};

use emby_core::state::{FsEvent, FsEventKind, PathProtectionHandle};
use std::path::{Path, PathBuf};

const TEMP_DOWNLOAD_EXTENSIONS: &[&str] = &[
    "part",
    "!qb",
    "tmp",
    "crdownload",
    "aria2",
    "partial",
    "filepart",
    "download",
    "downloading",
    "opdownload",
    "!ut",
    "bc!",
    "ytdl",
];

/// Returns `true` if `path` has an explicit temporary download/transfer file
/// extension (case-insensitive). Extensionless directories and normal media or
/// sidecar paths always return `false`.
pub fn has_temp_download_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            TEMP_DOWNLOAD_EXTENSIONS
                .iter()
                .any(|candidate| ext.eq_ignore_ascii_case(candidate))
        })
}

/// Keep native rename cookies private to the watcher and its debounce queue.
/// Other producers (CloudDrive2, API, automatic library refreshes) already send FsEvents.
#[derive(Debug)]
pub struct WatcherEvent {
    event: FsEvent,
    tracker: Option<usize>,
    is_directory: bool,
    is_rename_half: bool,
    /// Set by the native `notify` callback via a pure in-memory lookup so the
    /// callback thread never executes blocking file I/O; verified asynchronously
    /// in the debounce worker before inserting into `DebounceState`.
    verify_self_write: bool,
    protection: Option<PathProtectionHandle>,
}

impl From<FsEvent> for WatcherEvent {
    fn from(event: FsEvent) -> Self {
        Self {
            event,
            tracker: None,
            is_directory: false,
            is_rename_half: false,
            verify_self_write: false,
            protection: None,
        }
    }
}

fn flush_priority(kind: &FsEventKind) -> u8 {
    match kind {
        FsEventKind::Deleted => 0,
        FsEventKind::Renamed { .. } => 1,
        FsEventKind::Created | FsEventKind::Modified => 2,
        FsEventKind::ManualDirectoryRefresh => 3,
        FsEventKind::ManualRefresh => 4,
    }
}

fn full_refresh_event(library_id: Option<i64>) -> FsEvent {
    FsEvent {
        library_id,
        path: PathBuf::from("/"),
        kind: FsEventKind::ManualRefresh,
    }
}
