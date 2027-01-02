use std::io::Write;
use std::path::{Path, PathBuf};

pub const DEFAULT_SERVER_NAME: &str = "Linlang";
pub const DEFAULT_MAX_CONCURRENT_TRANSCODES: usize = 5;
pub const MAX_CONCURRENT_TRANSCODES_LIMIT: usize = 256;
pub const DEFAULT_DATABASE_MAX_CONNECTIONS: u32 = 20;
pub const MIN_DATABASE_MAX_CONNECTIONS: u32 = 2;
pub const MAX_DATABASE_MAX_CONNECTIONS: u32 = 200;
pub const DEFAULT_ITEM_DETAIL_CACHE_LIMIT: usize = 1024;
pub const MIN_ITEM_DETAIL_CACHE_LIMIT: usize = 256;
pub const MAX_ITEM_DETAIL_CACHE_LIMIT: usize = 65_536;
pub const MAX_IMAGE_RENDER_CONCURRENCY: usize = 32;
pub const DEFAULT_MEDIA_CACHE_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_MEDIA_ENTRY_BYTES: usize = 512 * 1024;

pub fn media_cache_byte_limits() -> Result<(usize, usize), String> {
    fn read(key: &str) -> Result<Option<String>, String> {
        match std::env::var(key) {
            Ok(raw) => Ok(Some(raw)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(_) => Err(format!("Invalid {key}")),
        }
    }
    parse_media_cache_limits(
        read("MEDIA_CACHE_MEMORY_MB")?.as_deref(),
        read("MEDIA_CACHE_ENTRY_KB")?.as_deref(),
    )
}

fn parse_media_cache_limits(
    total: Option<&str>,
    entry: Option<&str>,
) -> Result<(usize, usize), String> {
    fn bytes(raw: Option<&str>, unit: usize, fallback: usize, name: &str) -> Result<usize, String> {
        let Some(raw) = raw else {
            return Ok(fallback);
        };
        raw.trim()
            .parse::<usize>()
            .ok()
            .filter(|n| *n > 0)
            .and_then(|n| n.checked_mul(unit))
            .ok_or_else(|| format!("Invalid {name}"))
    }
    let total = bytes(
        total,
        1024 * 1024,
        DEFAULT_MEDIA_CACHE_BYTES,
        "MEDIA_CACHE_MEMORY_MB",
    )?;
    let entry = bytes(
        entry,
        1024,
        DEFAULT_MEDIA_ENTRY_BYTES,
        "MEDIA_CACHE_ENTRY_KB",
    )?;
    if entry > total {
        return Err("MEDIA_CACHE_ENTRY_KB exceeds media cache capacity".into());
    }
    Ok((total, entry))
}

#[test]
fn media_cache_capacity_checks_units_and_rejects_invalid_limits() {
    assert_eq!(
        parse_media_cache_limits(None, None).ok(),
        Some((64 * 1024 * 1024, 512 * 1024))
    );
    assert_eq!(
        parse_media_cache_limits(Some("2"), Some("2048")).ok(),
        Some((2097152, 2097152))
    );
    for raw in ["", "-1", "0", "x", "18446744073709551615"] {
        assert!(parse_media_cache_limits(Some(raw), None).is_err());
    }
    assert!(parse_media_cache_limits(Some("1"), Some("1025")).is_err());
}

pub const DEFAULT_RENDERED_IMAGE_MEM_CACHE_MB: usize = 64;
pub const MAX_RENDERED_IMAGE_MEM_CACHE_MB: usize = 512;
pub const DEFAULT_RENDERED_IMAGE_MEM_CACHE_BYTES: usize =
    DEFAULT_RENDERED_IMAGE_MEM_CACHE_MB * 1024 * 1024;
pub const MAX_RENDERED_IMAGE_MEM_ENTRY_BYTES: usize = 512 * 1024;
pub const MAX_ITEM_DTO_CONCURRENCY: usize = 64;
pub const MAX_PASSWORD_VERIFICATION_CONCURRENCY: usize = 32;
pub const DEFAULT_IO_SEMAPHORE_LIMIT: usize = 50;
pub const DEFAULT_FS_WATCHER_DEBOUNCE_SECS: u64 = 5;
pub const DEFAULT_FS_WATCHER_CHANNEL_BUFFER: usize = 1000;
pub const MAX_SCAN_DELETE_PROTECT_MIN_ITEMS: usize = 1_000_000;
pub const DEFAULT_SCAN_DELETE_PROTECT_MIN_ITEMS: usize = 50;
pub const DEFAULT_SCAN_DELETE_PROTECT_MAX_RATIO_PERCENT: u8 = 20;
pub const DEFAULT_DISCOVERY_BIND_ADDR: &str = "0.0.0.0:7359";

/// Process-startup infrastructure configuration loaded from environment variables.
///
/// Runtime and media-server preferences (hardware acceleration, transcode
/// limits, library scan behavior, LAN discovery, metadata credentials, etc.)
/// live in the database and are managed through the Web admin UI.
#[derive(Debug, Clone)]
pub struct AppConfig {
    /// PostgreSQL connection URL
    pub database_url: String,

    /// Maximum connections in the PostgreSQL pool
    pub database_max_connections: u32,

    /// HTTP listen host
    pub server_host: String,

    /// HTTP listen port
    pub server_port: u16,

    /// Default FFmpeg executable path
    pub ffmpeg_path: PathBuf,

    /// Default FFprobe executable path
    pub ffprobe_path: PathBuf,

    /// Temporary transcode output directory
    pub transcode_dir: PathBuf,

    /// Image and response cache directory
    pub cache_dir: PathBuf,

    /// Persistent configuration directory (stores `server-id`, etc.)
    pub config_dir: PathBuf,

    /// Persistent server data directory
    pub data_dir: PathBuf,

    /// Unique server ID (auto-generated and persisted to `config_dir/server-id` when unset)
    pub server_id: String,

    /// Static Web UI directory (disabled when unset)
    pub web_dir: Option<PathBuf>,
}

fn env_string(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn env_path_or_else(key: &str, fallback: impl FnOnce() -> PathBuf) -> PathBuf {
    env_string(key).map(PathBuf::from).unwrap_or_else(fallback)
}

fn env_parsed<T: std::str::FromStr>(key: &str, default: T) -> Result<T, String>
where
    T::Err: std::fmt::Display,
{
    match env_string(key) {
        Some(raw) => raw
            .parse::<T>()
            .map_err(|err| format!("invalid {key}={raw:?}: {err}")),
        None => Ok(default),
    }
}

fn percent_encode_uri_component(input: &str) -> String {
    let mut encoded = String::with_capacity(input.len());
    for byte in input.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(*byte as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

fn build_database_url(
    explicit_url: Option<String>,
    host: Option<String>,
    port: Option<String>,
    user: Option<String>,
    password: Option<String>,
    db: Option<String>,
) -> Result<String, String> {
    if let Some(url) = explicit_url {
        return Ok(url);
    }
    let password = password.ok_or_else(|| {
        "missing required environment variable DATABASE_URL (or POSTGRES_PASSWORD)".to_string()
    })?;
    let host = host.unwrap_or_else(|| "db".to_string());
    let port = port.unwrap_or_else(|| "5432".to_string());
    let user = user.unwrap_or_else(|| "linlang".to_string());
    let db = db.unwrap_or_else(|| "linlang".to_string());
    let encoded_user = percent_encode_uri_component(&user);
    let encoded_password = percent_encode_uri_component(&password);
    let encoded_db = percent_encode_uri_component(&db);
    Ok(format!(
        "postgres://{encoded_user}:{encoded_password}@{host}:{port}/{encoded_db}"
    ))
}

impl AppConfig {
    /// Load startup infrastructure configuration from environment variables.
    pub fn from_env() -> Result<Self, String> {
        Self::from_env_before_identity()?.initialize_identity()
    }

    /// Parse paths and the explicit override without modifying storage. The server
    /// checks the restore marker before finishing identity initialization.
    pub fn from_env_before_identity() -> Result<Self, String> {
        let _ = dotenvy::dotenv();

        let database_url = build_database_url(
            env_string("DATABASE_URL"),
            env_string("POSTGRES_HOST"),
            env_string("POSTGRES_PORT"),
            env_string("POSTGRES_USER"),
            env_string("POSTGRES_PASSWORD"),
            env_string("POSTGRES_DB"),
        )?;
        let database_max_connections =
            env_parsed("DATABASE_MAX_CONNECTIONS", DEFAULT_DATABASE_MAX_CONNECTIONS)?
                .clamp(MIN_DATABASE_MAX_CONNECTIONS, MAX_DATABASE_MAX_CONNECTIONS);
        let server_host = env_string("SERVER_HOST").unwrap_or_else(|| "0.0.0.0".into());
        let server_port = env_parsed("SERVER_PORT", 8096)?;
        let ffmpeg_path = env_path_or_else("FFMPEG_PATH", || resolve_default_binary("ffmpeg"));
        let ffprobe_path = env_path_or_else("FFPROBE_PATH", || resolve_default_binary("ffprobe"));
        let transcode_dir =
            env_path_or_else("TRANSCODE_DIR", || PathBuf::from("/tmp/linlang/transcodes"));
        let cache_dir = env_path_or_else("CACHE_DIR", || PathBuf::from("/tmp/linlang/cache"));
        let config_dir = env_path_or_else("CONFIG_DIR", || PathBuf::from("/tmp/linlang/config"));
        let data_dir = env_path_or_else("DATA_DIR", || PathBuf::from("/tmp/linlang/data"));
        let server_id = match std::env::var("SERVER_ID") {
            Ok(value) => value.trim().to_owned(),
            Err(std::env::VarError::NotPresent) => String::new(),
            Err(_) => return Err("Invalid SERVER_ID".into()),
        };
        let web_dir = env_string("WEB_DIR").map(PathBuf::from);

        Ok(Self {
            database_url,
            database_max_connections,
            server_host,
            server_port,
            ffmpeg_path,
            ffprobe_path,
            transcode_dir,
            cache_dir,
            config_dir,
            data_dir,
            server_id,
            web_dir,
        })
    }

    pub fn initialize_identity(mut self) -> Result<Self, String> {
        self.server_id = resolve_server_id(&self.config_dir, &self.server_id).map_err(|error| {
            format!(
                "Cannot initialize server-id in {}: {error}",
                self.config_dir.display()
            )
        })?;
        Ok(self)
    }
}

fn resolve_server_id(config_dir: &Path, explicit: &str) -> std::io::Result<String> {
    if explicit.is_empty() {
        load_or_create_server_id(config_dir)
    } else {
        Ok(canonical_server_id(explicit.to_owned()))
    }
}

// runtime-guard: allow-blocking(boot-server-id)
fn load_or_create_server_id(config_dir: &Path) -> std::io::Result<String> {
    let path = config_dir.join("server-id");
    if let Some(existing) = read_server_id(&path)? {
        return Ok(existing);
    }
    std::fs::create_dir_all(config_dir)?;
    let server_id = uuid::Uuid::new_v4().simple().to_string();
    // Publish a complete file without overwriting a concurrent first start.
    let temporary_path = config_dir.join(format!(".server-id-{server_id}.tmp"));
    let temporary = std::fs::File::create_new(&temporary_path)?;
    let result = publish_server_id(temporary, &temporary_path, &path, server_id);
    let cleanup = remove_temp_if_exists(&temporary_path);
    let id = result?;
    cleanup?;
    sync_parent_dir(&path)?;
    Ok(id)
}

// runtime-guard: allow-blocking(boot-server-id)
fn remove_temp_if_exists(temporary_path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(temporary_path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

// runtime-guard: allow-blocking(boot-server-id)
fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        std::fs::File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn hard_link_unsupported(error: &std::io::Error) -> bool {
    if matches!(
        error.kind(),
        std::io::ErrorKind::Unsupported
            | std::io::ErrorKind::PermissionDenied
            | std::io::ErrorKind::CrossesDevices
    ) {
        return true;
    }
    #[cfg(unix)]
    if let Some(code) = error.raw_os_error()
        && (code == libc::EOPNOTSUPP
            || code == libc::ENOTSUP
            || code == libc::EXDEV
            || code == libc::EPERM
            || code == libc::EACCES
            || code == libc::ENOSYS)
    {
        return true;
    }
    false
}

// runtime-guard: allow-blocking(boot-server-id)
fn publish_server_id(
    mut temporary: std::fs::File,
    temporary_path: &Path,
    path: &Path,
    server_id: String,
) -> std::io::Result<String> {
    temporary.write_all(server_id.as_bytes())?;
    temporary.sync_all()?;
    drop(temporary);
    match std::fs::hard_link(temporary_path, path) {
        Ok(()) => Ok(server_id),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => published_id(path),
        Err(error) if hard_link_unsupported(&error) => {
            // FUSE/CIFS/SMB mounts can forbid hard links. Publish the already
            // synced 32-byte temporary file atomically without ever exposing a
            // 0-byte window via File::create_new(path).
            publish_server_id_without_hard_link(temporary_path, path, server_id)
        }
        Err(error) => Err(error),
    }
}

fn publish_server_id_without_hard_link(
    temporary_path: &Path,
    path: &Path,
    server_id: String,
) -> std::io::Result<String> {
    #[cfg(target_os = "linux")]
    {
        publish_server_id_rename_noreplace(temporary_path, path, server_id)
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        publish_server_id_with_flock(temporary_path, path, server_id)
    }
    #[cfg(not(unix))]
    {
        let _ = (temporary_path, path, server_id);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "Atomic server-id fallback is only supported on Unix",
        ))
    }
}

#[cfg(target_os = "linux")]
fn path_to_cstring(path: &Path) -> std::io::Result<std::ffi::CString> {
    use std::os::unix::ffi::OsStrExt as _;
    std::ffi::CString::new(path.as_os_str().as_bytes()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "Path contains interior NUL byte",
        )
    })
}

#[cfg(target_os = "linux")]
fn rename_noreplace_unsupported(error: &std::io::Error) -> bool {
    if error.kind() == std::io::ErrorKind::Unsupported {
        return true;
    }
    if let Some(code) = error.raw_os_error() {
        return code == libc::EINVAL
            || code == libc::ENOSYS
            || code == libc::EOPNOTSUPP
            || code == libc::ENOTSUP;
    }
    false
}

#[cfg(target_os = "linux")]
// runtime-guard: allow-blocking(boot-server-id)
fn publish_server_id_rename_noreplace(
    temporary_path: &Path,
    path: &Path,
    server_id: String,
) -> std::io::Result<String> {
    let tmp_cstr = path_to_cstring(temporary_path)?;
    let dst_cstr = path_to_cstring(path)?;
    let rc = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            tmp_cstr.as_ptr(),
            libc::AT_FDCWD,
            dst_cstr.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if rc == 0 {
        sync_parent_dir(path)?;
        return Ok(server_id);
    }
    let error = std::io::Error::last_os_error();
    if error.kind() == std::io::ErrorKind::AlreadyExists
        || matches!(
            error.raw_os_error(),
            Some(libc::EEXIST) | Some(libc::ENOTEMPTY)
        )
    {
        remove_temp_if_exists(temporary_path)?;
        return published_id(path);
    }
    if rename_noreplace_unsupported(&error) {
        return publish_server_id_with_flock(temporary_path, path, server_id);
    }
    Err(error)
}

#[cfg(unix)]
struct FlockGuard(std::os::fd::OwnedFd);

#[cfg(unix)]
impl Drop for FlockGuard {
    fn drop(&mut self) {
        use std::os::fd::AsRawFd as _;
        let _ = unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
    }
}

#[cfg(unix)]
// runtime-guard: allow-blocking(boot-server-id)
fn acquire_exclusive_flock(lock_path: &Path) -> std::io::Result<FlockGuard> {
    use std::os::fd::AsRawFd as _;
    let lock_file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock_path)?;
    let lock_fd = std::os::fd::OwnedFd::from(lock_file);
    loop {
        let rc = unsafe { libc::flock(lock_fd.as_raw_fd(), libc::LOCK_EX) };
        if rc == 0 {
            return Ok(FlockGuard(lock_fd));
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[cfg(unix)]
// runtime-guard: allow-blocking(boot-server-id)
fn publish_server_id_with_flock(
    temporary_path: &Path,
    path: &Path,
    server_id: String,
) -> std::io::Result<String> {
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "server-id path has no parent directory",
        )
    })?;
    let lock_path = parent.join(".server-id.lock");
    let _guard = acquire_exclusive_flock(&lock_path)?;
    if let Some(existing) = read_server_id(path)? {
        remove_temp_if_exists(temporary_path)?;
        return Ok(existing);
    }
    std::fs::rename(temporary_path, path)?;
    sync_parent_dir(path)?;
    Ok(server_id)
}

fn published_id(path: &Path) -> std::io::Result<String> {
    read_server_id(path)?.ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "Concurrent server-id publication disappeared",
        )
    })
}

// runtime-guard: allow-blocking(boot-server-id)
fn read_server_id(path: &Path) -> std::io::Result<Option<String>> {
    use std::io::{Error, ErrorKind};
    let metadata = match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        result => result?,
    };
    if !metadata.is_file() || metadata.len() > 128 {
        return Err(Error::new(ErrorKind::InvalidData, "Invalid server-id file"));
    }
    let raw = std::fs::read_to_string(path)?;
    let id = uuid::Uuid::parse_str(raw.trim())
        .ok()
        .filter(|id| !id.is_nil())
        .ok_or_else(|| Error::new(ErrorKind::InvalidData, "Invalid persisted server-id UUID"))?;
    Ok(Some(id.simple().to_string()))
}

pub fn database_max_connections_env_override() -> Option<u32> {
    env_string("DATABASE_MAX_CONNECTIONS")
        .and_then(|raw| raw.parse::<u32>().ok())
        .map(|value| value.clamp(MIN_DATABASE_MAX_CONNECTIONS, MAX_DATABASE_MAX_CONNECTIONS))
}

pub fn default_image_render_concurrency() -> usize {
    available_logical_cpus().clamp(1, 2)
}

pub fn parse_rendered_image_memory_cache_bytes(raw: Option<&str>) -> usize {
    let Some(mb) = raw.and_then(|value| value.trim().parse::<i64>().ok()) else {
        return DEFAULT_RENDERED_IMAGE_MEM_CACHE_BYTES;
    };
    mb.clamp(0, MAX_RENDERED_IMAGE_MEM_CACHE_MB as i64) as usize * 1024 * 1024
}

pub fn rendered_image_memory_cache_bytes() -> usize {
    let raw = env_string("RENDERED_IMAGE_MEMORY_CACHE_MB");
    parse_rendered_image_memory_cache_bytes(raw.as_deref())
}

pub fn default_item_dto_concurrency() -> usize {
    available_logical_cpus().clamp(2, 8)
}

pub fn default_password_verification_concurrency() -> usize {
    available_logical_cpus().clamp(1, 4)
}

fn resolve_default_binary(name: &str) -> PathBuf {
    for dir in ["/usr/local/bin", "/opt/homebrew/bin", "/usr/bin"] {
        let candidate = Path::new(dir).join(name);
        // runtime-guard: allow-blocking(boot-ffmpeg-binary-lookup)
        if candidate.is_file() {
            return candidate;
        }
    }
    PathBuf::from(name)
}

/// Return the CPU capacity available to this process. `available_parallelism`
/// accounts for container CPU quotas where the platform exposes them.
pub fn available_logical_cpus() -> usize {
    std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
}

/// Default concurrency for CPU-heavy media probing and background pipelines:
/// half of the available logical CPUs so foreground browsing and playback
/// always retain headroom.
pub fn auto_worker_concurrency_for_cpus(available_cpus: usize) -> usize {
    (available_cpus.max(1) / 2).max(1)
}

pub fn auto_probe_concurrency() -> usize {
    auto_worker_concurrency_for_cpus(available_logical_cpus())
}

pub const HARDWARE_TOGGLE: &str = "configuration_section_Encoding_EnableHardwareEncoding";

/// Explicit backend preferences take precedence over the legacy Emby toggle.
/// Validate both stored fields so a malformed record cannot silently disable
/// hardware acceleration or be overwritten by an unrelated toggle.
pub fn resolved_hardware_acceleration_setting(
    settings: &std::collections::HashMap<String, String>,
) -> crate::DomainResult<&'static str> {
    let legacy = match settings.get(HARDWARE_TOGGLE).map(String::as_str) {
        None | Some("false") => "none",
        Some("true") => "auto",
        Some(_) => {
            return Err(crate::DomainError::InvalidConfiguration(
                "Invalid persisted hardware encoding toggle".into(),
            ));
        }
    };
    match settings.get("hardware_acceleration") {
        None => Ok(legacy),
        Some(raw) => parse_hardware_acceleration(raw),
    }
}

pub fn parse_hardware_acceleration(value: &str) -> crate::DomainResult<&'static str> {
    match value.trim().to_ascii_lowercase().as_str() {
        "none" => Ok("none"),
        "auto" => Ok("auto"),
        "vaapi" => Ok("vaapi"),
        "qsv" => Ok("qsv"),
        "nvenc" => Ok("nvenc"),
        "videotoolbox" => Ok("videotoolbox"),
        _ => Err(crate::DomainError::InvalidConfiguration(
            "Invalid hardware acceleration backend".into(),
        )),
    }
}

pub fn normalize_hardware_acceleration(value: &str) -> &'static str {
    parse_hardware_acceleration(value).unwrap_or("none")
}

fn canonical_server_id(value: String) -> String {
    value
        .parse::<uuid::Uuid>()
        .map(|uuid| uuid.simple().to_string())
        .unwrap_or(value)
}

#[cfg(test)]
mod tests {
    use super::{
        auto_worker_concurrency_for_cpus, build_database_url, load_or_create_server_id,
        normalize_hardware_acceleration, parse_rendered_image_memory_cache_bytes,
    };
    use std::sync::{Arc, Barrier};

    #[test]
    fn rendered_image_memory_cache_budget_parses_defaults_zero_and_clamps() {
        for (raw, expected_mb) in [
            (None, 64_usize),
            (Some(""), 64),
            (Some("   "), 64),
            (Some("invalid"), 64),
            (Some("-1"), 0),
            (Some("0"), 0),
            (Some("128"), 128),
            (Some(" 128 "), 128),
            (Some("9999"), 512),
        ] {
            assert_eq!(
                parse_rendered_image_memory_cache_bytes(raw),
                expected_mb * 1024 * 1024,
                "input = {raw:?}"
            );
        }
    }

    #[test]
    fn identity_requires_a_readable_regular_file_or_confirmed_absence() -> std::io::Result<()> {
        use super::{read_server_id, resolve_server_id};
        let dir = std::env::temp_dir().join(format!("linlang-id-{}", uuid::Uuid::new_v4()));
        let path = dir.join("server-id");
        assert!(read_server_id(&path)?.is_none());
        let created = resolve_server_id(&dir, "")?;
        assert_eq!(read_server_id(&path)?, Some(created.clone()));
        assert_eq!(resolve_server_id(&dir, "")?, created);
        for bad in [
            b"".as_slice(),
            b"   ",
            b"invalid",
            b"\xff",
            b"00000000000000000000000000000000",
        ] {
            std::fs::write(&path, bad)?;
            assert!(resolve_server_id(&dir, "").is_err());
            assert_eq!(resolve_server_id(&dir, "explicit-id")?, "explicit-id");
            assert_eq!(std::fs::read(&path)?, bad);
        }
        assert!(load_or_create_server_id(&path).is_err());
        std::fs::remove_file(&path)?;
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink("missing", &path)?;
            assert!(load_or_create_server_id(&dir).is_err());
            std::fs::remove_file(&path)?;
        }
        std::fs::create_dir(&path)?;
        assert!(load_or_create_server_id(&dir).is_err());
        std::fs::remove_dir_all(dir)
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn absent_id_on_unwritable_filesystem_fails_initialization() {
        // procfs cannot create a regular file, including for privileged test users.
        assert!(load_or_create_server_id(std::path::Path::new("/proc/self")).is_err());
    }

    #[test]
    fn concurrent_first_start_publishes_one_stable_server_id() {
        let directory = std::env::temp_dir().join(format!(
            "linlang-server-id-test-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let barrier = Arc::new(Barrier::new(16));
        let handles = (0..16)
            .map(|_| {
                let directory = directory.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    load_or_create_server_id(&directory).unwrap()
                })
            })
            .collect::<Vec<_>>();
        let ids = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();

        assert!(ids.iter().all(|id| id == &ids[0]));
        assert_eq!(
            std::fs::read_to_string(directory.join("server-id")).unwrap(),
            ids[0]
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rename_noreplace_fallback_publishes_atomically_and_preserves_winner() -> std::io::Result<()>
    {
        use super::{publish_server_id_rename_noreplace, read_server_id};
        use std::io::Write as _;

        let dir = std::env::temp_dir().join(format!(
            "linlang-server-id-noreplace-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("server-id");

        let first_id = uuid::Uuid::new_v4().simple().to_string();
        let first_tmp = dir.join(format!(".server-id-{first_id}.tmp"));
        {
            let mut f = std::fs::File::create_new(&first_tmp)?;
            f.write_all(first_id.as_bytes())?;
            f.sync_all()?;
        }
        let published = publish_server_id_rename_noreplace(&first_tmp, &path, first_id.clone())?;
        assert_eq!(published, first_id);
        assert!(!first_tmp.exists());
        assert_eq!(read_server_id(&path)?, Some(first_id.clone()));

        let second_id = uuid::Uuid::new_v4().simple().to_string();
        let second_tmp = dir.join(format!(".server-id-{second_id}.tmp"));
        {
            let mut f = std::fs::File::create_new(&second_tmp)?;
            f.write_all(second_id.as_bytes())?;
            f.sync_all()?;
        }
        let winner = publish_server_id_rename_noreplace(&second_tmp, &path, second_id)?;
        assert_eq!(winner, first_id);
        assert!(!second_tmp.exists());
        assert_eq!(read_server_id(&path)?, Some(first_id));

        std::fs::remove_dir_all(dir)
    }

    #[cfg(unix)]
    #[test]
    fn flock_rename_fallback_serializes_concurrent_publications_without_zero_byte_window()
    -> std::io::Result<()> {
        use super::{publish_server_id_with_flock, read_server_id};
        use std::io::Write as _;

        let directory = std::env::temp_dir().join(format!(
            "linlang-server-id-flock-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&directory)?;
        let barrier = Arc::new(Barrier::new(16));
        let handles = (0..16)
            .map(|_| {
                let directory = directory.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let id = uuid::Uuid::new_v4().simple().to_string();
                    let tmp = directory.join(format!(".server-id-{id}.tmp"));
                    let mut f = std::fs::File::create_new(&tmp).unwrap();
                    f.write_all(id.as_bytes()).unwrap();
                    f.sync_all().unwrap();
                    drop(f);
                    barrier.wait();
                    publish_server_id_with_flock(&tmp, &directory.join("server-id"), id).unwrap()
                })
            })
            .collect::<Vec<_>>();
        let ids = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        assert!(ids.iter().all(|id| id == &ids[0] && id.len() == 32));
        assert_eq!(
            read_server_id(&directory.join("server-id"))?,
            Some(ids[0].clone())
        );

        // Verify corrupt existing server-id is never overwritten by flock fallback.
        let corrupt_path = directory.join("server-id");
        std::fs::write(&corrupt_path, b"corrupt")?;
        let candidate_id = uuid::Uuid::new_v4().simple().to_string();
        let candidate_tmp = directory.join(format!(".server-id-{candidate_id}.tmp"));
        std::fs::write(&candidate_tmp, candidate_id.as_bytes())?;
        assert!(publish_server_id_with_flock(&candidate_tmp, &corrupt_path, candidate_id).is_err());
        assert_eq!(std::fs::read(&corrupt_path)?, b"corrupt");

        std::fs::remove_dir_all(directory)
    }

    #[test]
    fn auto_worker_concurrency_reserves_headroom() {
        assert_eq!(auto_worker_concurrency_for_cpus(1), 1);
        assert_eq!(auto_worker_concurrency_for_cpus(2), 1);
        assert_eq!(auto_worker_concurrency_for_cpus(4), 2);
        assert_eq!(auto_worker_concurrency_for_cpus(6), 3);
        assert_eq!(auto_worker_concurrency_for_cpus(8), 4);
    }

    #[test]
    fn hardware_acceleration_normalizes_known_modes() {
        assert_eq!(normalize_hardware_acceleration("unexpected"), "none");
        assert_eq!(normalize_hardware_acceleration("AUTO"), "auto");
        assert_eq!(normalize_hardware_acceleration("vaapi"), "vaapi");
        assert_eq!(normalize_hardware_acceleration("qsv"), "qsv");
        assert_eq!(normalize_hardware_acceleration("nvenc"), "nvenc");
        assert_eq!(
            normalize_hardware_acceleration("VideoToolbox"),
            "videotoolbox"
        );
    }

    #[test]
    fn build_database_url_prefers_explicit_url_and_encodes_postgres_parts() {
        assert_eq!(
            build_database_url(
                Some("postgres://custom@host/db".into()),
                None,
                None,
                None,
                Some("ignored".into()),
                None,
            )
            .unwrap(),
            "postgres://custom@host/db"
        );
        assert_eq!(
            build_database_url(
                None,
                Some("db".into()),
                None,
                Some("linlang".into()),
                Some("p@ss/w:rd#1%".into()),
                Some("linlang".into()),
            )
            .unwrap(),
            "postgres://linlang:p%40ss%2Fw%3Ard%231%25@db:5432/linlang"
        );
        assert!(build_database_url(None, None, None, None, None, None).is_err());
    }
}
