//! Shared media identifiers and filesystem events.

pub use crate::path_protection::{
    PathProtectionGuard, PathProtectionHandle, PathProtectionRegistry,
};

/// Identifies which backing table owns an externally addressable Emby resource
/// ID allocated from the shared `emby_public_media_id_seq` sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MediaResourceKind {
    MediaVersion,
    Library,
    Playlist,
    Collection,
    Person,
    Genre,
    ExternalListItem,
}

/// 文件系统事件（用于触发扫描）
#[derive(Debug, Clone)]
pub struct FsEvent {
    pub library_id: Option<i64>,
    pub path: std::path::PathBuf,
    pub kind: FsEventKind,
}

#[derive(Debug, Clone)]
pub enum FsEventKind {
    Created,
    Modified,
    Deleted,
    Renamed {
        from: std::path::PathBuf,
    },
    /// Full library-wide manual/scheduled refresh.
    ManualRefresh,
    /// Scoped manual directory refresh (`POST /Library/Refresh?Directory=<subdir>`):
    /// traverses only the targeted subdirectory while preserving full manual
    /// metadata/artwork/TVDB refresh semantics for items inside that directory.
    ManualDirectoryRefresh,
}

/// Debounced filesystem event carrying any active RAII path-protection handle
/// registered during rename pairing so concurrent scans defer protected paths
/// across channel handoff and per-library queues until migration completes.
#[derive(Debug, Clone)]
pub struct DebouncedFsEvent {
    pub event: FsEvent,
    pub protection: Option<PathProtectionHandle>,
}

impl From<FsEvent> for DebouncedFsEvent {
    fn from(event: FsEvent) -> Self {
        Self {
            event,
            protection: None,
        }
    }
}
