pub const EMBY_COMPAT_VERSION: &str = "4.10.3.0";

/// Process action requested by an authenticated system-management endpoint.
///
/// The API layer only asks for an action. The server binary owns the actual
/// signal handling and, on Unix, process replacement for a restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ServerControl {
    #[default]
    None,
    Shutdown,
    Restart,
}

/// Progress for the administrator-triggered full backup or restore operation.
/// Both operations are deliberately serialized: a database dump must describe
/// one coherent server state, and a restore must not race a new backup.
pub use emby_dto::admin::BackupStatus;

pub use emby_catalog::presentation::{emby_date, stable_tag};
