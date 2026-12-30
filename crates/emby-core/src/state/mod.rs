//! Shared media identifiers and filesystem events.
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
    Renamed { from: std::path::PathBuf },
    ManualRefresh,
}
