pub mod error;
pub use error::{ScannerError, ScannerResult};

pub mod formats;
pub mod naming;
pub mod nfo;
pub mod nfo_writer;
pub mod provider_ids;
pub mod scanner;
pub mod watcher;

pub mod sidecar;

pub use sidecar::{
    atomic_write_bytes, create_sidecar_if_absent, has_recent_linlang_self_write_candidate,
    is_linlang_atomic_temp_path, is_recent_linlang_self_write_sync, sidecar_file_exists,
    was_recently_written_by_linlang,
};
