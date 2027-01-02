//! Publish NFO and artwork sidecars and suppress the matching watcher echoes.
use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use emby_core::concurrency::{KeyedAsyncLocks, lock_unpoisoned};

const RECENT_SELF_WRITE_TTL: Duration = Duration::from_secs(45);
const SIDECAR_PATH_TIMEOUT: Duration = Duration::from_secs(15);
const SELF_WRITE_CHECK_TIMEOUT: Duration = Duration::from_millis(500);
const FULL_DIGEST_MAX_BYTES: usize = 256 * 1024;
const SAMPLE_SLICE_BYTES: usize = 64 * 1024;
static NEXT_SELF_WRITE_ID: AtomicU64 = AtomicU64::new(1);
static SIDECAR_MUTATIONS: LazyLock<KeyedAsyncLocks<PathBuf>> =
    LazyLock::new(KeyedAsyncLocks::default);

#[derive(Clone, Copy)]
struct SelfWriteRecord {
    write_id: u64,
    byte_len: u64,
    digest: u64,
    recorded_at: Instant,
}

#[derive(Default)]
struct RecentWrites {
    records: HashMap<PathBuf, SelfWriteRecord>,
    next_sweep: Option<Instant>,
}

impl RecentWrites {
    fn active(&mut self, now: Instant) -> &mut HashMap<PathBuf, SelfWriteRecord> {
        // Avoid scanning the entire library's write burst on each new file.
        if self.next_sweep.is_none_or(|deadline| now >= deadline) {
            self.records.retain(|_, record| {
                now.duration_since(record.recorded_at) <= RECENT_SELF_WRITE_TTL
            });
            self.next_sweep = Some(now + RECENT_SELF_WRITE_TTL);
        }
        &mut self.records
    }
}

static RECENT_LINLANG_WRITES: LazyLock<Mutex<RecentWrites>> = LazyLock::new(Default::default);

/// Returns `true` for temporary atomic-write staging files created by
/// [`atomic_write_bytes`] (e.g. `.movie.nfo.linlang-<uuid>.tmp` or `.linlang-*.tmp`).
pub fn is_linlang_atomic_temp_path(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| {
            name.ends_with(".tmp")
                && (name.starts_with(".linlang-")
                    || (name.starts_with('.') && name.contains(".linlang-")))
        })
}

fn fnv1a_extend(mut hash: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn sample_bytes_digest(bytes: &[u8]) -> u64 {
    let mut hash = fnv1a_extend(0xcbf2_9ce4_8422_2325, &(bytes.len() as u64).to_le_bytes());
    if bytes.len() <= FULL_DIGEST_MAX_BYTES {
        return fnv1a_extend(hash, bytes);
    }
    let mid = bytes.len() / 2 - SAMPLE_SLICE_BYTES / 2;
    hash = fnv1a_extend(hash, &bytes[..SAMPLE_SLICE_BYTES]);
    hash = fnv1a_extend(hash, &bytes[mid..mid + SAMPLE_SLICE_BYTES]);
    fnv1a_extend(hash, &bytes[bytes.len() - SAMPLE_SLICE_BYTES..])
}

// runtime-guard: allow-blocking(notify-callback-and-spawn-blocking-self-write-check)
fn sample_file_digest_sync(path: &Path, expected_len: u64) -> Option<u64> {
    let mut file = std::fs::File::open(path).ok()?;
    if file.metadata().ok()?.len() != expected_len {
        return None;
    }
    let len = usize::try_from(expected_len).ok()?;
    let mut hash = fnv1a_extend(0xcbf2_9ce4_8422_2325, &expected_len.to_le_bytes());
    if len <= FULL_DIGEST_MAX_BYTES {
        let mut buf = Vec::with_capacity(len);
        (&mut file)
            .take(expected_len.saturating_add(1))
            .read_to_end(&mut buf)
            .ok()?;
        if buf.len() != len {
            return None;
        }
        return Some(fnv1a_extend(hash, &buf));
    }
    let mid = len / 2 - SAMPLE_SLICE_BYTES / 2;
    let mut slice = vec![0_u8; SAMPLE_SLICE_BYTES];
    for offset in [0, mid, len - SAMPLE_SLICE_BYTES] {
        file.seek(SeekFrom::Start(offset as u64)).ok()?;
        file.read_exact(&mut slice).ok()?;
        hash = fnv1a_extend(hash, &slice);
    }
    Some(hash)
}

fn lookup_recent_write_record(
    writes: &mut HashMap<PathBuf, SelfWriteRecord>,
    path: &Path,
    now: Instant,
) -> Option<SelfWriteRecord> {
    let record = *writes.get(path)?;
    if now.duration_since(record.recorded_at) <= RECENT_SELF_WRITE_TTL {
        Some(record)
    } else {
        writes.remove(path);
        None
    }
}

/// Pure in-memory lookup (zero syscalls) reporting whether `path` has an
/// unexpired Linlang self-write record. Used on the native `notify` callback
/// thread so neither cache misses nor cache hits perform blocking I/O.
pub fn has_recent_linlang_self_write_candidate(path: &Path) -> bool {
    let now = Instant::now();
    let mut registry = lock_unpoisoned(&RECENT_LINLANG_WRITES);
    let writes = registry.active(now);
    if writes.is_empty() {
        return false;
    }
    lookup_recent_write_record(writes, path, now).is_some()
}

/// Synchronous check used inside `spawn_blocking` and tests. Performs ZERO
/// syscalls on cache miss (relying on dual raw + canonical keys pre-registered
/// before publish), and verifies current file length + content digest on hit so
/// immediate external modifications are never suppressed.
// runtime-guard: allow-blocking(spawn_blocking-self-write-check)
pub fn is_recent_linlang_self_write_sync(path: &Path) -> bool {
    let now = Instant::now();
    let record = {
        let mut registry = lock_unpoisoned(&RECENT_LINLANG_WRITES);
        let writes = registry.active(now);
        if writes.is_empty() {
            return false;
        }
        lookup_recent_write_record(writes, path, now)
    };
    let Some(record) = record else {
        return false;
    };
    sample_file_digest_sync(path, record.byte_len) == Some(record.digest)
}

async fn was_recently_written_by_linlang_with<F>(path: &Path, timeout: Duration, check: F) -> bool
where
    F: FnOnce(&Path) -> bool + Send + 'static,
{
    if !has_recent_linlang_self_write_candidate(path) {
        return false;
    }
    let path = path.to_path_buf();
    tokio::time::timeout(timeout, tokio::task::spawn_blocking(move || check(&path)))
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or(false)
}

/// Async counterpart of [`is_recent_linlang_self_write_sync`] for Tokio tasks.
/// Performs zero syscalls and spawns no blocking task on cache miss, and bounds
/// digest verification to 500ms so stalled FUSE/NAS mounts return `false` and
/// preserve external events.
pub async fn was_recently_written_by_linlang(path: &Path) -> bool {
    was_recently_written_by_linlang_with(
        path,
        SELF_WRITE_CHECK_TIMEOUT,
        is_recent_linlang_self_write_sync,
    )
    .await
}

/// Replace a sidecar by renaming a fully written temporary file in the same directory.
pub async fn atomic_write_bytes(
    path: &Path,
    bytes: impl Into<Vec<u8>>,
    _fallback_name: &str,
) -> std::io::Result<()> {
    publish(path, bytes.into(), PublishMode::Replace).await
}

/// Publish only when no artwork exists. A pre-existing file remains untouched.
pub async fn create_sidecar_if_absent(
    path: &Path,
    bytes: impl Into<Vec<u8>>,
) -> std::io::Result<()> {
    publish(path, bytes.into(), PublishMode::Create).await
}

/// A directory or special file cannot satisfy an artwork export.
pub async fn sidecar_file_exists(path: &Path) -> std::io::Result<bool> {
    match tokio::fs::metadata(path).await {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("Expected a regular file at {}", path.display()),
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub(crate) enum PublishMode {
    Create,
    Replace,
}

fn lexical_normalize(path: &Path) -> std::io::Result<PathBuf> {
    let mut out = PathBuf::new();
    for component in std::path::absolute(path)?.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other),
        }
    }
    Ok(out)
}

// runtime-guard: allow-blocking(spawn_blocking-sidecar-ownership)
fn canonical_path_key_sync(target: &Path) -> std::io::Result<PathBuf> {
    let file_name = target.file_name().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("Sidecar path has no file name: {}", target.display()),
        )
    })?;
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let resolved_parent = match std::fs::canonicalize(parent) {
        Ok(canon) => canon,
        Err(_) => lexical_normalize(parent)?,
    };
    Ok(resolved_parent.join(file_name))
}

async fn canonical_path_key_with<F>(
    target: &Path,
    timeout: Duration,
    resolve: F,
) -> std::io::Result<PathBuf>
where
    F: FnOnce(&Path) -> std::io::Result<PathBuf> + Send + 'static,
{
    let target = target.to_path_buf();
    crate::scanner::traversal_io(timeout, async move {
        tokio::task::spawn_blocking(move || resolve(&target))
            .await
            .map_err(std::io::Error::other)?
    })
    .await
}

async fn canonical_path_key(target: &Path) -> std::io::Result<PathBuf> {
    canonical_path_key_with(target, SIDECAR_PATH_TIMEOUT, canonical_path_key_sync).await
}

/// Fixed 45-byte staging filename (`.linlang-{32hex}.tmp`) so long media titles
/// (>209 bytes) never trigger `ENAMETOOLONG` on 255-byte filesystems.
fn make_atomic_temp_path(path: &Path) -> PathBuf {
    path.with_file_name(format!(".linlang-{}.tmp", uuid::Uuid::new_v4().simple()))
}

struct TempFileGuard {
    path: Option<PathBuf>,
}

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for TempFileGuard {
    // runtime-guard: allow-blocking(spawn_blocking-sidecar-temp-guard)
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

struct SelfWriteRegistrationGuard {
    write_id: u64,
    record: SelfWriteRecord,
    entries: Vec<(PathBuf, Option<SelfWriteRecord>)>,
    committed: bool,
}

impl SelfWriteRegistrationGuard {
    fn register_before_publish(raw_path: &Path, canonical_key: &Path, bytes: &[u8]) -> Self {
        let now = Instant::now();
        let write_id = NEXT_SELF_WRITE_ID.fetch_add(1, Ordering::Relaxed);
        let record = SelfWriteRecord {
            write_id,
            byte_len: bytes.len() as u64,
            digest: sample_bytes_digest(bytes),
            recorded_at: now,
        };
        let mut entries = Vec::with_capacity(2);
        let mut registry = lock_unpoisoned(&RECENT_LINLANG_WRITES);
        let active = registry.active(now);
        let prev_raw = active.insert(raw_path.to_path_buf(), record);
        entries.push((raw_path.to_path_buf(), prev_raw));
        if canonical_key != raw_path {
            let prev_canon = active.insert(canonical_key.to_path_buf(), record);
            entries.push((canonical_key.to_path_buf(), prev_canon));
        }
        Self {
            write_id,
            record,
            entries,
            committed: false,
        }
    }

    fn commit(mut self) {
        let now = Instant::now();
        self.record.recorded_at = now;
        let mut registry = lock_unpoisoned(&RECENT_LINLANG_WRITES);
        let active = registry.active(now);
        for (key, _) in &self.entries {
            if active
                .get(key)
                .is_some_and(|current| current.write_id == self.write_id)
            {
                active.insert(key.clone(), self.record);
            }
        }
        self.committed = true;
    }
}

impl Drop for SelfWriteRegistrationGuard {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let mut registry = lock_unpoisoned(&RECENT_LINLANG_WRITES);
        for (key, previous) in self.entries.drain(..) {
            if registry
                .records
                .get(&key)
                .is_some_and(|current| current.write_id == self.write_id)
            {
                match previous {
                    Some(prev) => {
                        registry.records.insert(key, prev);
                    }
                    None => {
                        registry.records.remove(&key);
                    }
                }
            }
        }
    }
}

/// Owned per-canonical-path async mutex guard acquired before reading/patching
/// a sidecar and handed directly into [`publish_with_held_lock`] when a disk
/// write is needed.
pub(crate) struct SidecarPathLock {
    guard: tokio::sync::OwnedMutexGuard<()>,
    canonical_key: PathBuf,
}

/// Acquire the per-canonical-path async lock for `path` after a bounded 15s
/// parent canonicalization probe so a stalled mount cannot hang indefinitely.
pub(crate) async fn lock_sidecar_path(path: &Path) -> std::io::Result<SidecarPathLock> {
    let canonical_key = canonical_path_key(path).await?;
    let guard = SIDECAR_MUTATIONS.lock_owned(canonical_key.clone()).await;
    Ok(SidecarPathLock {
        guard,
        canonical_key,
    })
}

/// Hand an already-held [`SidecarPathLock`] into an owned blocking publish task
/// so cancelling/dropping the caller future after publish starts never releases
/// the path lock or abandons a staged temporary file mid-syscall.
pub(crate) async fn publish_with_held_lock(
    lock: SidecarPathLock,
    path: &Path,
    bytes: Vec<u8>,
    mode: PublishMode,
) -> std::io::Result<()> {
    let raw_path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let SidecarPathLock {
            guard: _guard,
            canonical_key,
        } = lock;
        publish_locked_sync(&raw_path, &canonical_key, &bytes, mode)
    })
    .await
    .map_err(std::io::Error::other)?
}

#[cfg(test)]
async fn run_with_sidecar_lock<T, E, F>(path: &Path, operation: F) -> Result<T, E>
where
    T: Send + 'static,
    E: From<std::io::Error> + Send + 'static,
    F: FnOnce(&Path, &Path) -> Result<T, E> + Send + 'static,
{
    let SidecarPathLock {
        guard,
        canonical_key,
    } = lock_sidecar_path(path).await?;
    let raw_path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        operation(&raw_path, &canonical_key)
    })
    .await
    .map_err(std::io::Error::other)?
}

// runtime-guard: allow-blocking(spawn_blocking-sidecar-ownership)
fn sidecar_file_exists_sync(path: &Path) -> std::io::Result<bool> {
    match std::fs::metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("Expected a regular file at {}", path.display()),
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

// runtime-guard: allow-blocking(spawn_blocking-sidecar-ownership)
fn write_new_sync(path: &Path, bytes: &[u8]) -> std::io::Result<TempFileGuard> {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?;
    // Arm cleanup only after `create_new` succeeds so a pre-existing file
    // owned by another writer can never be unlinked on failure.
    let guard = TempFileGuard::new(path.to_path_buf());
    file.write_all(bytes)?;
    file.flush()?;
    drop(file);
    Ok(guard)
}

// runtime-guard: allow-blocking(spawn_blocking-sidecar-ownership)
fn publish_new_sync(temp: &Path, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::ErrorKind;
    let linked = std::fs::hard_link(temp, path);
    if let Err(error) = &linked
        && matches!(
            error.kind(),
            ErrorKind::Unsupported
                | ErrorKind::PermissionDenied
                | ErrorKind::InvalidInput
                | ErrorKind::CrossesDevices
        )
    {
        // Network/union mounts may not implement links. `create_new` still
        // protects pre-existing user files while `TempFileGuard` removes only
        // an unfinished file created by this call.
        let mut created_guard = write_new_sync(path, bytes)?;
        created_guard.disarm();
        return Ok(());
    }
    linked
}

/// Publish bytes to `raw_path` while the caller ALREADY holds the path lock
/// for `canonical_key`.
// runtime-guard: allow-blocking(spawn_blocking-sidecar-ownership)
fn publish_locked_sync(
    raw_path: &Path,
    canonical_key: &Path,
    bytes: &[u8],
    mode: PublishMode,
) -> std::io::Result<()> {
    if matches!(mode, PublishMode::Create) && sidecar_file_exists_sync(raw_path)? {
        return Ok(());
    }
    let temp = make_atomic_temp_path(raw_path);
    let mut temp_guard = write_new_sync(&temp, bytes)?;

    let registration =
        SelfWriteRegistrationGuard::register_before_publish(raw_path, canonical_key, bytes);
    let result = match mode {
        PublishMode::Replace => {
            let res = std::fs::rename(&temp, raw_path);
            if res.is_ok() {
                temp_guard.disarm();
            }
            res
        }
        PublishMode::Create => publish_new_sync(&temp, raw_path, bytes),
    };
    drop(temp_guard);

    if let Err(error) = result {
        drop(registration);
        if matches!(mode, PublishMode::Create)
            && error.kind() == std::io::ErrorKind::AlreadyExists
            && sidecar_file_exists_sync(raw_path)?
        {
            return Ok(());
        }
        return Err(error);
    }
    registration.commit();
    Ok(())
}

async fn publish(path: &Path, bytes: Vec<u8>, mode: PublishMode) -> std::io::Result<()> {
    let lock = lock_sidecar_path(path).await?;
    publish_with_held_lock(lock, path, bytes, mode).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn existing_artwork_is_never_claimed_by_a_skipped_write() -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("poster.jpg");
        tokio::fs::write(&path, b"same").await?;
        create_sidecar_if_absent(&path, b"same").await?;
        assert!(!was_recently_written_by_linlang(&path).await);
        atomic_write_bytes(&path, b"ours", "poster").await?;
        create_sidecar_if_absent(&path, Vec::from(&b"skip"[..])).await?;
        assert!(was_recently_written_by_linlang(&path).await);
        atomic_write_bytes(&path, Vec::from(&b"owned-vec"[..]), "poster").await?;
        assert_eq!(tokio::fs::read(&path).await?, b"owned-vec");
        assert!(was_recently_written_by_linlang(&path).await);
        tokio::fs::write(&path, b"user").await?;
        assert!(!was_recently_written_by_linlang(&path).await);
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_create_sidecar_keeps_winning_self_write_record() -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        for idx in 0..16 {
            let path = dir.path().join(format!("race-{idx}.jpg"));
            let (r1, r2) = tokio::join!(
                create_sidecar_if_absent(&path, b"artwork-bytes-a"),
                create_sidecar_if_absent(&path, b"artwork-bytes-b"),
            );
            r1?;
            r2?;
            assert!(
                was_recently_written_by_linlang(&path).await,
                "losing AlreadyExists writer must never erase winning self-write echo record"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn long_filename_atomic_write_uses_compact_temp_name_without_enametoolong()
    -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let long_name = format!("{}.nfo", "a".repeat(216));
        assert_eq!(long_name.len(), 220);
        let target = dir.path().join(&long_name);

        let sample_temp = make_atomic_temp_path(&target);
        let temp_name = sample_temp
            .file_name()
            .and_then(|name| name.to_str())
            .expect("temp name should be UTF-8");
        assert_eq!(
            temp_name.len(),
            45,
            "temp filename must stay fixed 45 bytes"
        );
        assert!(is_linlang_atomic_temp_path(&sample_temp));

        let payload = b"<movie><title>Long Filename</title></movie>";
        atomic_write_bytes(&target, payload, "movie.nfo").await?;
        assert_eq!(tokio::fs::read(&target).await?, payload);
        let entries: Vec<_> = std::fs::read_dir(dir.path())?.collect::<Result<_, _>>()?;
        assert_eq!(entries.len(), 1, "no leftover staging temp files");
        Ok(())
    }

    #[tokio::test]
    async fn dropped_sidecar_writer_keeps_path_lock_across_symlink_alias_and_cleans_temp_file()
    -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let real_dir = dir.path().join("real");
        tokio::fs::create_dir_all(&real_dir).await?;
        let real_target = real_dir.join("movie.nfo");
        #[cfg(unix)]
        let alias_target = {
            let alias_dir = dir.path().join("alias");
            std::os::unix::fs::symlink(&real_dir, &alias_dir)?;
            alias_dir.join("movie.nfo")
        };
        #[cfg(not(unix))]
        let alias_target = real_target.clone();

        let expected_key = canonical_path_key(&real_target).await?;
        assert_eq!(canonical_path_key(&alias_target).await?, expected_key);

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let temp_path = real_dir.join(".linlang-0123456789abcdef0123456789abcdef.tmp");
        let temp_for_first = temp_path.clone();
        let real_for_first = real_target.clone();

        let first_task = tokio::spawn(async move {
            run_with_sidecar_lock::<(), std::io::Error, _>(&real_for_first, move |_, _| {
                let _guard = write_new_sync(&temp_for_first, b"staged")?;
                let _ = entered_tx.send(());
                let _ = release_rx.blocking_recv();
                Err(std::io::Error::other("simulated write failure"))
            })
            .await
        });

        entered_rx
            .await
            .expect("first writer entered locked region");
        assert!(std::fs::metadata(&temp_path).is_ok());

        // Cancel/drop the caller task mid-flight: the owned blocking task MUST keep
        // holding the canonical path lock and TempFileGuard until OS work completes.
        first_task.abort();
        let _ = first_task.await;
        assert!(
            SIDECAR_MUTATIONS
                .try_lock_owned(expected_key.clone())
                .is_none(),
            "dropping caller future must not release the path lock before blocking op finishes"
        );

        let (second_entered_tx, mut second_entered_rx) = tokio::sync::oneshot::channel();
        let alias_for_second = alias_target.clone();
        let temp_for_second = temp_path.clone();
        let second_task = tokio::spawn(async move {
            run_with_sidecar_lock::<bool, std::io::Error, _>(&alias_for_second, move |_, _| {
                let _ = second_entered_tx.send(());
                Ok(std::fs::metadata(&temp_for_second).is_err())
            })
            .await
        });

        // Wait until second_task has progressed to waiting on the lock without sleep.
        tokio::task::yield_now().await;
        assert!(
            second_entered_rx.try_recv().is_err(),
            "second writer on symlink alias must wait while cancelled owner still holds lock"
        );

        // Release first blocking task -> TempFileGuard unlinks temp_path BEFORE dropping path lock.
        let _ = release_tx.send(());
        let second_saw_clean_dir = tokio::time::timeout(Duration::from_secs(5), second_task)
            .await
            .expect("second writer should acquire lock once owner finishes")
            .expect("second writer task must not panic")?;
        assert!(
            second_saw_clean_dir,
            "TempFileGuard must unlink staged temp file before releasing path lock"
        );
        Ok(())
    }

    #[tokio::test]
    async fn dual_key_self_write_pre_registers_and_rolls_back_on_publish_failure()
    -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let real_dir = dir.path().join("real");
        tokio::fs::create_dir_all(&real_dir).await?;
        #[cfg(not(unix))]
        let alias_path = real_dir.join("poster.jpg");
        #[cfg(unix)]
        let alias_path = {
            let alias_dir = dir.path().join("alias");
            std::os::unix::fs::symlink(&real_dir, &alias_dir)?;
            alias_dir.join("poster.jpg")
        };

        // Cache miss performs zero syscalls and reports false immediately.
        assert!(!has_recent_linlang_self_write_candidate(&alias_path));
        assert!(!is_recent_linlang_self_write_sync(&alias_path));

        // Writing through the symlink alias registers BOTH alias and canonical keys.
        atomic_write_bytes(&alias_path, b"poster-v1", "poster.jpg").await?;
        let canon_path = canonical_path_key(&alias_path).await?;
        assert!(has_recent_linlang_self_write_candidate(&alias_path));
        assert!(has_recent_linlang_self_write_candidate(&canon_path));
        assert!(is_recent_linlang_self_write_sync(&alias_path));
        assert!(is_recent_linlang_self_write_sync(&canon_path));

        // Failed publish rolls back ONLY its own registration and restores prior state.
        let blocking_dir = real_dir.join("cannot-replace-dir.nfo");
        tokio::fs::create_dir_all(&blocking_dir).await?;
        #[cfg(unix)]
        let blocking_alias = dir.path().join("alias").join("cannot-replace-dir.nfo");
        #[cfg(not(unix))]
        let blocking_alias = blocking_dir.clone();
        let blocking_canon = canonical_path_key(&blocking_alias).await?;
        assert!(
            atomic_write_bytes(&blocking_alias, b"<movie/>", "movie.nfo")
                .await
                .is_err()
        );
        assert!(!has_recent_linlang_self_write_candidate(&blocking_alias));
        assert!(!has_recent_linlang_self_write_candidate(&blocking_canon));

        // Restoring previous registration when an uncommitted guard drops.
        let prior_guard =
            SelfWriteRegistrationGuard::register_before_publish(&alias_path, &canon_path, b"other");
        drop(prior_guard);
        assert!(
            is_recent_linlang_self_write_sync(&alias_path),
            "rolled-back guard must restore previous valid self-write record"
        );
        assert!(is_recent_linlang_self_write_sync(&canon_path));
        Ok(())
    }

    #[tokio::test]
    async fn was_recently_written_by_linlang_bounds_hung_io_and_canonical_key_times_out()
    -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("hung.nfo");
        atomic_write_bytes(&path, b"<movie/>", "hung.nfo").await?;
        assert!(has_recent_linlang_self_write_candidate(&path));

        // Cache miss never spawns or invokes the blocking checker.
        let miss_path = dir.path().join("never-written.nfo");
        let invoked = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let invoked_clone = std::sync::Arc::clone(&invoked);
        assert!(
            !was_recently_written_by_linlang_with(
                &miss_path,
                SELF_WRITE_CHECK_TIMEOUT,
                move |_| {
                    invoked_clone.store(true, Ordering::SeqCst);
                    true
                }
            )
            .await
        );
        assert!(!invoked.load(Ordering::SeqCst));

        assert_eq!(SELF_WRITE_CHECK_TIMEOUT, Duration::from_millis(500));
        assert_eq!(SIDECAR_PATH_TIMEOUT, Duration::from_secs(15));

        // 1. Hung digest verification hits the timeout bound and returns false so
        //    external events are preserved without blocking callers.
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let timed_out_result =
            was_recently_written_by_linlang_with(&path, Duration::from_millis(5), move |_| {
                let _ = release_rx.blocking_recv();
                true
            })
            .await;
        assert!(
            !timed_out_result,
            "hung self-write verification must time out as false"
        );
        let _ = release_tx.send(());

        // 2. Hung canonicalization hits the traversal_io timeout cleanly.
        let (canon_release_tx, canon_release_rx) = tokio::sync::oneshot::channel::<()>();
        let err = canonical_path_key_with(&path, Duration::from_millis(5), move |p| {
            let _ = canon_release_rx.blocking_recv();
            Ok(p.to_path_buf())
        })
        .await
        .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        let _ = canon_release_tx.send(());
        Ok(())
    }
}
