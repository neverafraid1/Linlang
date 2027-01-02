//! Rendered image publication, byte reservations and retention reconciliation.

use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::io::{self, Write};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex as StdMutex};
use std::time::{Duration, SystemTime};

use emby_core::concurrency::{KeyedAsyncLocks, lock_unpoisoned};
use tokio::sync::OnceCell;

/// Default real-time byte cap (512 MiB) for on-demand rendered image disk
/// variants when `RENDERED_IMAGE_DISK_CACHE_MB` is unset.
pub const DEFAULT_RENDERED_IMAGE_DISK_CACHE_BYTES: u64 = 512 * 1024 * 1024;
const DEFAULT_RENDERED_IMAGE_DISK_CACHE_NONZERO: NonZeroU64 =
    match NonZeroU64::new(DEFAULT_RENDERED_IMAGE_DISK_CACHE_BYTES) {
        Some(value) => value,
        None => panic!("DEFAULT_RENDERED_IMAGE_DISK_CACHE_BYTES must be non-zero"),
    };

/// A missing limit keeps age-only pruning in `rendered_image_disk_cache_bytes`.
/// Callers enforcing a bounded default cap apply `effective_rendered_image_disk_cache_budget`.
/// A malformed limit must never turn into a zero-byte budget or silently change
/// the deletion policy.
pub fn rendered_image_disk_cache_bytes(raw: Option<&OsStr>) -> io::Result<Option<NonZeroU64>> {
    let Some(raw) = raw else { return Ok(None) };
    raw.to_str()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .and_then(|mb| mb.checked_mul(1024 * 1024))
        .and_then(NonZeroU64::new)
        .map(Some)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "RENDERED_IMAGE_DISK_CACHE_MB must be a positive integer in MiB within the byte range",
            )
        })
}

/// Apply the bounded 512 MiB default cap when `RENDERED_IMAGE_DISK_CACHE_MB`
/// is unset while honoring any explicit valid operator limit.
pub fn effective_rendered_image_disk_cache_budget(configured: Option<NonZeroU64>) -> NonZeroU64 {
    configured.unwrap_or(DEFAULT_RENDERED_IMAGE_DISK_CACHE_NONZERO)
}

static RENDERED_IMAGE_MUTATIONS: LazyLock<KeyedAsyncLocks<PathBuf>> =
    LazyLock::new(KeyedAsyncLocks::default);

struct ReconcileToken;

#[derive(Default)]
struct ReconcileWindow {
    /// Latest committed byte length per rendered cache filename recorded while
    /// this enumeration pass was in flight.
    committed_files: HashMap<OsString, u64>,
}

#[derive(Default)]
struct RenderedDiskBudgetState {
    committed_bytes: u64,
    reserved_bytes: u64,
    /// Pre-persist byte length of files currently inside the rename/persist
    /// section under `RENDERED_IMAGE_MUTATIONS`, so a concurrent directory scan
    /// never double-counts an uncommitted write that is already visible on disk.
    active_writes: HashMap<OsString, u64>,
    reconcile_windows: Vec<(Arc<ReconcileToken>, ReconcileWindow)>,
}

struct RenderedDiskReconcileGuard {
    budget: Arc<RenderedDiskCacheBudget>,
    token: Arc<ReconcileToken>,
    finished: bool,
}

impl RenderedDiskReconcileGuard {
    fn finish(mut self, observed: &HashMap<OsString, u64>) {
        self.budget.finish_reconcile(&self.token, observed);
        self.finished = true;
    }
}

impl Drop for RenderedDiskReconcileGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.budget.cancel_reconcile(&self.token);
        }
    }
}

/// Real-time byte budget accounting for on-demand rendered variants written
/// under `images/rendered/`. Reservations are released automatically on write
/// failure or cancellation, and committed bytes reconcile with concurrent writes
/// folded in when the retention pruner scans and removes files.
pub struct RenderedDiskCacheBudget {
    budget_bytes: u64,
    initialized: OnceCell<()>,
    state: StdMutex<RenderedDiskBudgetState>,
}

struct RenderedDiskReservation {
    budget: Arc<RenderedDiskCacheBudget>,
    bytes: u64,
    file_name: OsString,
    active_write_registered: bool,
    committed: bool,
}

impl RenderedDiskReservation {
    fn begin_persist(&mut self, previous_len: u64) {
        let mut state = lock_unpoisoned(&self.budget.state);
        state
            .active_writes
            .insert(self.file_name.clone(), previous_len);
        self.active_write_registered = true;
    }

    fn commit(mut self, replaced_bytes: u64) {
        let mut state = lock_unpoisoned(&self.budget.state);
        state.reserved_bytes = state.reserved_bytes.saturating_sub(self.bytes);
        state.committed_bytes = state
            .committed_bytes
            .saturating_sub(replaced_bytes)
            .saturating_add(self.bytes);
        if self.active_write_registered {
            state.active_writes.remove(&self.file_name);
        }
        for (_, window) in &mut state.reconcile_windows {
            window
                .committed_files
                .insert(self.file_name.clone(), self.bytes);
        }
        self.committed = true;
    }
}

impl Drop for RenderedDiskReservation {
    fn drop(&mut self) {
        if !self.committed {
            let mut state = lock_unpoisoned(&self.budget.state);
            state.reserved_bytes = state.reserved_bytes.saturating_sub(self.bytes);
            if self.active_write_registered {
                state.active_writes.remove(&self.file_name);
            }
        }
    }
}

impl RenderedDiskCacheBudget {
    pub fn new(budget_bytes: u64) -> Self {
        Self {
            budget_bytes,
            initialized: OnceCell::new(),
            state: StdMutex::default(),
        }
    }

    pub fn budget_bytes(&self) -> u64 {
        self.budget_bytes
    }

    pub fn committed_bytes(&self) -> u64 {
        lock_unpoisoned(&self.state).committed_bytes
    }

    pub fn reserved_bytes(&self) -> u64 {
        lock_unpoisoned(&self.state).reserved_bytes
    }

    fn try_reserve_for_file(
        self: &Arc<Self>,
        file_name: OsString,
        bytes: u64,
    ) -> Option<RenderedDiskReservation> {
        if bytes == 0 || bytes > self.budget_bytes {
            return None;
        }
        let mut state = lock_unpoisoned(&self.state);
        let projected = state
            .committed_bytes
            .saturating_add(state.reserved_bytes)
            .checked_add(bytes)?;
        if projected > self.budget_bytes {
            return None;
        }
        state.reserved_bytes = state.reserved_bytes.saturating_add(bytes);
        Some(RenderedDiskReservation {
            budget: Arc::clone(self),
            bytes,
            file_name,
            active_write_registered: false,
            committed: false,
        })
    }

    fn begin_reconcile(self: &Arc<Self>) -> RenderedDiskReconcileGuard {
        let token = Arc::new(ReconcileToken);
        lock_unpoisoned(&self.state)
            .reconcile_windows
            .push((Arc::clone(&token), ReconcileWindow::default()));
        RenderedDiskReconcileGuard {
            budget: Arc::clone(self),
            token,
            finished: false,
        }
    }

    fn cancel_reconcile(&self, token: &Arc<ReconcileToken>) {
        let mut state = lock_unpoisoned(&self.state);
        if let Some(idx) = state
            .reconcile_windows
            .iter()
            .position(|(candidate, _)| Arc::ptr_eq(candidate, token))
        {
            state.reconcile_windows.swap_remove(idx);
        }
    }

    fn finish_reconcile(&self, token: &Arc<ReconcileToken>, observed: &HashMap<OsString, u64>) {
        let mut state = lock_unpoisoned(&self.state);
        let Some(idx) = state
            .reconcile_windows
            .iter()
            .position(|(candidate, _)| Arc::ptr_eq(candidate, token))
        else {
            return;
        };
        let (_, window) = state.reconcile_windows.swap_remove(idx);
        let mut total: i128 = observed.values().map(|&len| i128::from(len)).sum();
        for (name, &committed_len) in &window.committed_files {
            if state.active_writes.contains_key(name) {
                continue;
            }
            let observed_len = observed.get(name).copied().unwrap_or(0);
            total += i128::from(committed_len) - i128::from(observed_len);
        }
        for (name, &previous_len) in &state.active_writes {
            let observed_len = observed.get(name).copied().unwrap_or(0);
            total += i128::from(previous_len) - i128::from(observed_len);
        }
        state.committed_bytes = total.clamp(0, i128::from(u64::MAX)) as u64;
    }

    async fn ensure_seeded(self: &Arc<Self>, rendered_dir: &Path) -> io::Result<()> {
        let dir = rendered_dir.to_path_buf();
        self.initialized
            .get_or_try_init(|| async move {
                let reconcile = self.begin_reconcile();
                let observed = tokio::task::spawn_blocking(move || {
                    scan_rendered_image_cache_entries_blocking(&dir)
                })
                .await
                .map_err(io::Error::other)??;
                reconcile.finish(&observed);
                Ok::<(), io::Error>(())
            })
            .await?;
        Ok(())
    }
}

// runtime-guard: allow-blocking(spawn_blocking-rendered-image-budget-scan)
fn scan_rendered_image_cache_entries_blocking(
    directory: &Path,
) -> io::Result<HashMap<OsString, u64>> {
    let entries = match check_rendered_directory(directory, false)
        .and_then(|()| std::fs::read_dir(directory))
    {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(error) => return Err(error),
    };
    let mut observed = HashMap::new();
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let path = entry.path();
        if !matches!(
            path.extension().and_then(OsStr::to_str),
            Some("jpg" | "png" | "webp")
        ) {
            continue;
        }
        let metadata = match entry.metadata() {
            Ok(meta) => meta,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if metadata.is_file() {
            observed.insert(entry.file_name(), metadata.len());
        }
    }
    Ok(observed)
}

// The configured cache root may itself be a mount or link. Never follow a
// link below it from images/ or rendered/ into another tree.
// runtime-guard: allow-blocking(spawn_blocking-rendered-image-directory)
fn check_rendered_directory(directory: &Path, create: bool) -> io::Result<()> {
    let images = directory.parent().ok_or(io::ErrorKind::InvalidInput)?;
    for path in [images, directory] {
        if create {
            std::fs::create_dir_all(path)?;
        }
        super::require_cache_directory(path)?;
    }
    Ok(())
}

// runtime-guard: allow-blocking(spawn_blocking-rendered-image-publication)
fn write_rendered_image_with_hook_blocking(
    path: &Path,
    bytes: &[u8],
    before_persist: impl FnOnce(u64),
) -> io::Result<u64> {
    let directory = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    check_rendered_directory(directory, true)?;
    let previous_len = match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => meta.len(),
        Ok(_) => 0,
        Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
        Err(error) => return Err(error),
    };
    let mut temp = tempfile::Builder::new()
        .prefix(".render-")
        .suffix(".tmp")
        .tempfile_in(directory)?;
    temp.write_all(bytes)?;
    before_persist(previous_len);
    temp.persist(path).map_err(|error| error.error)?;
    Ok(previous_len)
}

/// Persist a rendered variant while enforcing real-time byte budget admission.
/// Returns `Ok(true)` when persisted, `Ok(false)` when skipped due to budget,
/// and releases its byte reservation automatically on any write failure.
pub async fn persist_rendered_image_with_budget(
    path: PathBuf,
    bytes: bytes::Bytes,
    budget: &Arc<RenderedDiskCacheBudget>,
) -> io::Result<bool> {
    if budget.budget_bytes() == 0 {
        return Ok(false);
    }
    let (Some(directory), Some(file_name)) = (path.parent(), path.file_name()) else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    budget.ensure_seeded(directory).await?;
    let Some(mut reservation) =
        budget.try_reserve_for_file(file_name.to_owned(), bytes.len() as u64)
    else {
        return Ok(false);
    };
    let guard = RENDERED_IMAGE_MUTATIONS.lock_owned(path.clone()).await;
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        let replaced_bytes =
            write_rendered_image_with_hook_blocking(&path, &bytes, |previous_len| {
                reservation.begin_persist(previous_len);
            })?;
        reservation.commit(replaced_bytes);
        Ok::<(), io::Error>(())
    })
    .await
    .map_err(io::Error::other)??;
    Ok(true)
}

// runtime-guard: allow-blocking(spawn_blocking-rendered-image-pruner)
fn remove_rendered_variant(path: &Path, modified: SystemTime, len: u64) -> io::Result<bool> {
    let Some(_guard) = RENDERED_IMAGE_MUTATIONS.try_lock_owned(path.to_owned()) else {
        return Ok(false);
    };
    // A replacement may have been published since the directory scan.
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if !metadata.is_file() || metadata.modified()? != modified || metadata.len() != len {
        return Ok(false);
    }
    match std::fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

struct RenderedScanOutcome {
    removed: usize,
    bytes: u128,
    retained: Vec<(SystemTime, PathBuf, u64)>,
    observed: HashMap<OsString, u64>,
}

// runtime-guard: allow-blocking(spawn_blocking-rendered-image-pruner)
fn scan_and_prune_expired_rendered_variants(
    cache_dir: &Path,
    cutoff: SystemTime,
    collect_retained: bool,
) -> io::Result<RenderedScanOutcome> {
    let mut removed = 0;
    let mut retained = Vec::new();
    let mut observed = HashMap::new();
    let mut bytes = 0u128;
    for entry in std::fs::read_dir(cache_dir)? {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let path = entry.path();
        if !matches!(
            path.extension().and_then(OsStr::to_str),
            Some("jpg" | "png" | "webp")
        ) {
            continue;
        }
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if !metadata.is_file() {
            continue;
        }
        let modified = metadata.modified()?;
        let len = metadata.len();
        if modified < cutoff && remove_rendered_variant(&path, modified, len)? {
            removed += 1;
        } else {
            // A busy expired file still consumes space. Do not try to delete
            // it a second time in the same pass.
            bytes += u128::from(len);
            observed.insert(entry.file_name(), len);
            if collect_retained && modified >= cutoff {
                retained.push((modified, path, len));
            }
        }
    }
    Ok(RenderedScanOutcome {
        removed,
        bytes,
        retained,
        observed,
    })
}

// runtime-guard: allow-blocking(spawn_blocking-rendered-image-pruner)
fn prune_rendered_image_cache_with_hooks(
    cache_dir: &Path,
    retention_days: u64,
    budget: Option<&Arc<RenderedDiskCacheBudget>>,
    before_scan_hook: impl FnOnce(),
    after_scan_hook: impl FnOnce(),
) -> io::Result<usize> {
    let Some(cutoff) = SystemTime::now().checked_sub(Duration::from_secs(retention_days * 86_400))
    else {
        return Ok(0);
    };
    check_rendered_directory(cache_dir, false)?;
    let reconcile_guard = budget.map(RenderedDiskCacheBudget::begin_reconcile);
    let byte_limit = budget.map(|b| u128::from(b.budget_bytes()));
    before_scan_hook();
    let mut scan =
        scan_and_prune_expired_rendered_variants(cache_dir, cutoff, byte_limit.is_some())?;
    if let Some(limit) = byte_limit
        && scan.bytes > limit
    {
        scan.retained.sort_unstable();
        for (modified, path, len) in scan.retained {
            if scan.bytes <= limit {
                break;
            }
            if remove_rendered_variant(&path, modified, len)? {
                scan.bytes -= u128::from(len);
                if let Some(name) = path.file_name() {
                    scan.observed.remove(name);
                }
                scan.removed += 1;
            }
        }
    }
    after_scan_hook();
    if let Some(guard) = reconcile_guard {
        guard.finish(&scan.observed);
    }
    Ok(scan.removed)
}

// runtime-guard: allow-blocking(spawn_blocking-rendered-image-pruner)
pub(crate) fn prune_rendered_image_cache(
    cache_dir: &Path,
    retention_days: u64,
    budget: Option<&Arc<RenderedDiskCacheBudget>>,
) -> io::Result<usize> {
    prune_rendered_image_cache_with_hooks(cache_dir, retention_days, budget, || {}, || {})
}

#[cfg(test)]
mod tests {
    use super::super::tests::set_file_mtime;
    use super::*;

    #[test]
    fn rendered_image_budget_defaults_only_on_absence_and_rejects_zero_and_overflow() {
        assert_eq!(rendered_image_disk_cache_bytes(None).unwrap(), None);
        assert_eq!(
            effective_rendered_image_disk_cache_budget(None).get(),
            DEFAULT_RENDERED_IMAGE_DISK_CACHE_BYTES
        );
        assert_eq!(
            rendered_image_disk_cache_bytes(Some(OsStr::new(" 2 "))).unwrap(),
            NonZeroU64::new(2 * 1024 * 1024)
        );
        assert_eq!(
            effective_rendered_image_disk_cache_budget(NonZeroU64::new(2 * 1024 * 1024)).get(),
            2 * 1024 * 1024
        );
        for invalid in ["", "0", "-1", "1.5", "2MB", "17592186044416"] {
            assert!(rendered_image_disk_cache_bytes(Some(OsStr::new(invalid))).is_err());
        }
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            assert!(rendered_image_disk_cache_bytes(Some(OsStr::from_bytes(&[0xff]))).is_err());
        }
    }

    #[tokio::test]
    async fn rendered_disk_cache_budget_tracks_admission_failure_release_and_eviction() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("images/rendered");
        std::fs::create_dir_all(&directory).unwrap();
        // Pre-existing file counts toward initial seeded bytes.
        let existing = directory.join("seeded.jpg");
        std::fs::write(&existing, b"1234").unwrap();
        set_file_mtime(&existing, SystemTime::UNIX_EPOCH);

        let budget = Arc::new(RenderedDiskCacheBudget::new(10));
        // 4 seeded + 5 new = 9 <= 10 -> admitted.
        let a = directory.join("a.jpg");
        assert!(
            persist_rendered_image_with_budget(
                a.clone(),
                bytes::Bytes::from_static(b"12345"),
                &budget
            )
            .await
            .unwrap()
        );
        assert_eq!(budget.committed_bytes(), 9);
        assert_eq!(budget.reserved_bytes(), 0);

        // 9 + 2 = 11 > 10 -> rejected without touching disk.
        let b = directory.join("b.jpg");
        assert!(
            !persist_rendered_image_with_budget(
                b.clone(),
                bytes::Bytes::from_static(b"xy"),
                &budget
            )
            .await
            .unwrap()
        );
        assert!(!b.exists());
        assert_eq!(budget.committed_bytes(), 9);

        // Dropping an uncommitted reservation (e.g. write failure) releases its bytes.
        let pending = budget
            .try_reserve_for_file(OsString::from("pending.jpg"), 1)
            .unwrap();
        assert_eq!(budget.reserved_bytes(), 1);
        assert!(
            budget
                .try_reserve_for_file(OsString::from("extra.jpg"), 1)
                .is_none()
        );
        drop(pending);
        assert_eq!(budget.reserved_bytes(), 0);

        // Pruning reconciles the live budget tracker so new writes are admitted again.
        assert_eq!(
            prune_rendered_image_cache(&directory, 30, Some(&budget)).unwrap(),
            1
        );
        assert_eq!(budget.committed_bytes(), 5);
        assert!(
            persist_rendered_image_with_budget(
                b.clone(),
                bytes::Bytes::from_static(b"xy"),
                &budget
            )
            .await
            .unwrap()
        );
        assert_eq!(budget.committed_bytes(), 7);
        assert_eq!(std::fs::read(&b).unwrap(), b"xy");

        // Write failure under an invalid directory releases reservation cleanly.
        let broken_root = tempfile::tempdir().unwrap();
        std::fs::write(broken_root.path().join("images"), b"not-a-dir").unwrap();
        let broken_budget = Arc::new(RenderedDiskCacheBudget::new(100));
        let broken_path = broken_root.path().join("images/rendered/fail.jpg");
        assert!(
            persist_rendered_image_with_budget(
                broken_path,
                bytes::Bytes::from_static(b"hello"),
                &broken_budget
            )
            .await
            .is_err()
        );
        assert_eq!(broken_budget.reserved_bytes(), 0);
        assert_eq!(broken_budget.committed_bytes(), 0);
    }

    #[tokio::test]
    async fn retention_reconciliation_preserves_concurrent_commits_without_loss_or_double_counting()
    {
        use tokio::sync::oneshot;

        // 1. Commit happens AFTER retention finishes enumerating (total = 4) and
        //    BEFORE retention publishes reconciliation -> final budget MUST stay 9
        //    (rejecting a second 5-byte write under a 10-byte budget).
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("images/rendered");
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("seeded.jpg"), b"1234").unwrap();

        let budget = Arc::new(RenderedDiskCacheBudget::new(10));
        budget.ensure_seeded(&directory).await.unwrap();
        assert_eq!(budget.committed_bytes(), 4);

        let (scan_done_tx, scan_done_rx) = oneshot::channel();
        let (publish_tx, publish_rx) = oneshot::channel();
        let prune_dir = directory.clone();
        let prune_budget = Arc::clone(&budget);
        let prune_task = tokio::task::spawn_blocking(move || {
            prune_rendered_image_cache_with_hooks(
                &prune_dir,
                30,
                Some(&prune_budget),
                || {},
                move || {
                    scan_done_tx.send(()).unwrap();
                    publish_rx.blocking_recv().unwrap();
                },
            )
        });

        scan_done_rx.await.unwrap();
        let a = directory.join("a.jpg");
        assert!(
            persist_rendered_image_with_budget(
                a.clone(),
                bytes::Bytes::from_static(b"12345"),
                &budget
            )
            .await
            .unwrap()
        );
        assert_eq!(budget.committed_bytes(), 9);

        publish_tx.send(()).unwrap();
        assert_eq!(prune_task.await.unwrap().unwrap(), 0);
        assert_eq!(
            budget.committed_bytes(),
            9,
            "retention reconciliation must fold in commits that occurred after scan"
        );
        let b = directory.join("b.jpg");
        assert!(
            !persist_rendered_image_with_budget(
                b.clone(),
                bytes::Bytes::from_static(b"12345"),
                &budget
            )
            .await
            .unwrap(),
            "budget must still reject a second 5-byte write (9 + 5 > 10)"
        );
        assert!(!b.exists());

        // 2. Commit happens BETWEEN reconcile start and directory scan (so scan
        //    also sees the newly written file) -> MUST NOT double-count (stays 9,
        //    so a 1-byte write is still admitted to reach exactly 10).
        let root2 = tempfile::tempdir().unwrap();
        let dir2 = root2.path().join("images/rendered");
        std::fs::create_dir_all(&dir2).unwrap();
        std::fs::write(dir2.join("seeded.jpg"), b"1234").unwrap();

        let budget2 = Arc::new(RenderedDiskCacheBudget::new(10));
        budget2.ensure_seeded(&dir2).await.unwrap();
        assert_eq!(budget2.committed_bytes(), 4);

        let (window_open_tx, window_open_rx) = oneshot::channel();
        let (scan_start_tx, scan_start_rx) = oneshot::channel();
        let prune_dir2 = dir2.clone();
        let prune_budget2 = Arc::clone(&budget2);
        let prune_task2 = tokio::task::spawn_blocking(move || {
            prune_rendered_image_cache_with_hooks(
                &prune_dir2,
                30,
                Some(&prune_budget2),
                move || {
                    window_open_tx.send(()).unwrap();
                    scan_start_rx.blocking_recv().unwrap();
                },
                || {},
            )
        });

        window_open_rx.await.unwrap();
        assert!(
            persist_rendered_image_with_budget(
                dir2.join("a.jpg"),
                bytes::Bytes::from_static(b"12345"),
                &budget2
            )
            .await
            .unwrap()
        );
        scan_start_tx.send(()).unwrap();
        assert_eq!(prune_task2.await.unwrap().unwrap(), 0);
        assert_eq!(
            budget2.committed_bytes(),
            9,
            "file committed after reconcile start and seen by scan must not be double-counted"
        );
        assert!(
            persist_rendered_image_with_budget(
                dir2.join("c.jpg"),
                bytes::Bytes::from_static(b"1"),
                &budget2
            )
            .await
            .unwrap()
        );
        assert_eq!(budget2.committed_bytes(), 10);

        // 3. Uncommitted persist visible to scan (between `temp.persist` and
        //    `reservation.commit`) -> reconciliation restores pre-persist baseline,
        //    then commit moves reservation to committed without double-counting.
        let root3 = tempfile::tempdir().unwrap();
        let dir3 = root3.path().join("images/rendered");
        std::fs::create_dir_all(&dir3).unwrap();
        std::fs::write(dir3.join("seeded.jpg"), b"1234").unwrap();

        let budget3 = Arc::new(RenderedDiskCacheBudget::new(10));
        budget3.ensure_seeded(&dir3).await.unwrap();
        let mut res = budget3
            .try_reserve_for_file(OsString::from("in_flight.jpg"), 5)
            .unwrap();
        let in_flight_path = dir3.join("in_flight.jpg");
        let replaced =
            write_rendered_image_with_hook_blocking(&in_flight_path, b"12345", |previous_len| {
                res.begin_persist(previous_len)
            })
            .unwrap();
        assert_eq!(replaced, 0);
        // Prune runs while `in_flight.jpg` is already on disk but uncommitted.
        assert_eq!(
            prune_rendered_image_cache(&dir3, 30, Some(&budget3)).unwrap(),
            0
        );
        assert_eq!(budget3.committed_bytes(), 4);
        assert_eq!(budget3.reserved_bytes(), 5);
        res.commit(replaced);
        assert_eq!(budget3.committed_bytes(), 9);
        assert_eq!(budget3.reserved_bytes(), 0);

        // 4. Shared budget seeded DURING an active prune pass must still
        //    observe subsequent evictions accurately without over- or under-counting.
        let root4 = tempfile::tempdir().unwrap();
        let dir4 = root4.path().join("images/rendered");
        std::fs::create_dir_all(&dir4).unwrap();
        let now = SystemTime::now();
        let oldest = dir4.join("oldest.jpg");
        let newest = dir4.join("newest.jpg");
        std::fs::write(&oldest, b"123456").unwrap();
        std::fs::write(&newest, b"1234").unwrap();
        set_file_mtime(&oldest, now - Duration::from_secs(5 * 86_400));
        set_file_mtime(&newest, now - Duration::from_secs(86_400));

        let late_budget = Arc::new(RenderedDiskCacheBudget::new(5));
        let (before_scan_tx, before_scan_rx) = oneshot::channel();
        let (resume_scan_tx, resume_scan_rx) = oneshot::channel();
        let prune_dir4 = dir4.clone();
        let prune_budget4 = Arc::clone(&late_budget);
        let prune_task4 = tokio::task::spawn_blocking(move || {
            prune_rendered_image_cache_with_hooks(
                &prune_dir4,
                30,
                Some(&prune_budget4),
                move || {
                    before_scan_tx.send(()).unwrap();
                    resume_scan_rx.blocking_recv().unwrap();
                },
                || {},
            )
        });

        before_scan_rx.await.unwrap();
        late_budget.ensure_seeded(&dir4).await.unwrap();
        assert_eq!(late_budget.committed_bytes(), 10);

        resume_scan_tx.send(()).unwrap();
        assert_eq!(prune_task4.await.unwrap().unwrap(), 1);
        assert!(!oldest.exists());
        assert!(newest.exists());
        assert_eq!(
            late_budget.committed_bytes(),
            4,
            "shared budget seeded mid-prune must account for evictions performed by the prune pass"
        );
    }

    #[test]
    fn rendered_image_budget_evicts_oldest_after_ttl_and_excludes_temporary_files() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("images/rendered");
        std::fs::create_dir_all(&directory).unwrap();
        let now = SystemTime::now();
        for (name, days) in [
            ("expired.jpg", 31),
            ("oldest.webp", 5),
            ("middle.png", 3),
            ("newest.jpg", 1),
            (".render.tmp", 32),
        ] {
            let path = directory.join(name);
            std::fs::write(&path, b"abc").unwrap();
            set_file_mtime(&path, now - Duration::from_secs(days * 86_400));
        }
        let prune = |limit: Option<u64>| {
            let budget = limit.map(|bytes| Arc::new(RenderedDiskCacheBudget::new(bytes)));
            prune_rendered_image_cache(&directory, 30, budget.as_ref()).unwrap()
        };
        assert_eq!(prune(None), 1);
        assert!(!directory.join("expired.jpg").exists());
        assert_eq!(prune(Some(6)), 1);
        assert!(!directory.join("oldest.webp").exists());
        assert!(directory.join("middle.png").exists());
        assert!(directory.join("newest.jpg").exists());
        assert!(directory.join(".render.tmp").exists());
        assert_eq!(prune(Some(6)), 0);
    }

    #[tokio::test]
    async fn busy_rendered_images_still_count_toward_the_budget() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("images/rendered");
        std::fs::create_dir_all(&directory).unwrap();
        let oldest = directory.join("busy.jpg");
        let other = directory.join("other.jpg");
        let newest = directory.join("newest.jpg");
        let now = SystemTime::now();
        let budget = Arc::new(RenderedDiskCacheBudget::new(6));
        for days in [5, 31] {
            for (path, age) in [(&oldest, days), (&other, 2), (&newest, 1)] {
                std::fs::write(path, b"abc").unwrap();
                set_file_mtime(path, now - Duration::from_secs(age * 86_400));
            }
            let _owner = RENDERED_IMAGE_MUTATIONS.lock_owned(oldest.clone()).await;
            assert_eq!(
                prune_rendered_image_cache(&directory, 30, Some(&budget)).unwrap(),
                1
            );
            assert!(oldest.exists());
            assert!(!other.exists());
            assert!(newest.exists());
        }
    }

    #[tokio::test]
    async fn rendered_image_pruning_respects_path_ownership_and_rechecks_replacements() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("images/rendered");
        let path = directory.join("variant.jpg");
        let budget = Arc::new(RenderedDiskCacheBudget::new(100));
        assert!(
            persist_rendered_image_with_budget(
                path.clone(),
                bytes::Bytes::from_static(b"old"),
                &budget,
            )
            .await
            .unwrap()
        );
        set_file_mtime(&path, SystemTime::UNIX_EPOCH);
        let owner = RENDERED_IMAGE_MUTATIONS.lock_owned(path.clone()).await;
        assert_eq!(
            prune_rendered_image_cache(&directory, 30, Some(&budget)).unwrap(),
            0
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"old");
        drop(owner);
        assert!(
            persist_rendered_image_with_budget(
                path.clone(),
                bytes::Bytes::from_static(b"new"),
                &budget,
            )
            .await
            .unwrap()
        );
        assert!(!remove_rendered_variant(&path, SystemTime::UNIX_EPOCH, 3).unwrap());
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
    }

    #[cfg(unix)]
    #[test]
    fn rendered_image_pruning_refuses_symlinks_below_the_cache_root() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("images/rendered");
        let outside = root.path().join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        let source = outside.join("source.jpg");
        std::fs::write(&source, b"original").unwrap();
        set_file_mtime(&source, SystemTime::UNIX_EPOCH);
        std::fs::create_dir_all(&directory).unwrap();
        let link = directory.join("link.jpg");
        symlink(&source, &link).unwrap();
        let budget = Arc::new(RenderedDiskCacheBudget::new(1));
        let prune = || prune_rendered_image_cache(&directory, 30, Some(&budget));
        assert_eq!(prune().unwrap(), 0);
        assert!(link.is_symlink());
        std::fs::remove_file(link).unwrap();
        std::fs::remove_dir(&directory).unwrap();
        symlink(&outside, &directory).unwrap();
        assert!(prune().is_err());
        assert_eq!(std::fs::read(source).unwrap(), b"original");
    }
}
