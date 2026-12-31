//! Mount anomaly protection and scan-time safety guards.

use std::collections::{HashMap, VecDeque};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::warn;

use emby_core::path_protection::PathProtectionRegistry;
use emby_scanner::scanner::{ScanOptions, ScanTarget, scan_targets_stream_with_options_cancelable};

pub const MOUNT_PROBE_TIMEOUT: Duration = Duration::from_secs(10);
pub const MOUNT_PROBE_FAILURE_BACKOFF: Duration = Duration::from_secs(30);
pub const REALTIME_DELETE_BURST_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const REALTIME_DELETE_CIRCUIT_COOLDOWN: Duration = Duration::from_secs(10 * 60);
const MAX_RECENT_DELETES: usize = 65_536;

/// Preserve the filesystem path across hierarchy lookup and ingestion, so
/// timeouts on an old hierarchy path back off the root actually probed.
#[derive(Debug)]
pub struct ScanReadError {
    pub path: PathBuf,
    pub error: io::Error,
}

impl ScanReadError {
    pub fn new(path: &Path, error: io::Error) -> Self {
        Self {
            path: path.to_path_buf(),
            error,
        }
    }
}

impl std::fmt::Display for ScanReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cannot read {}: {}", self.path.display(), self.error)
    }
}

impl std::error::Error for ScanReadError {}

pub struct RenamePaths {
    pub from: PathBuf,
    pub to: PathBuf,
}

impl RenamePaths {
    // A directory move protects its descendants too. Path::starts_with
    // compares whole components, so sibling names cannot match by accident.
    pub fn covers(&self, path: &Path) -> bool {
        path.starts_with(&self.from) || path.starts_with(&self.to)
    }
}

pub struct MountProbeBackoff {
    backoff: Duration,
    unhealthy_until: HashMap<PathBuf, Instant>,
}

impl MountProbeBackoff {
    pub fn new() -> Self {
        Self::with_backoff(MOUNT_PROBE_FAILURE_BACKOFF)
    }

    pub fn with_backoff(backoff: Duration) -> Self {
        Self {
            backoff,
            unhealthy_until: HashMap::new(),
        }
    }

    pub fn is_backed_off(&mut self, root: &Path, now: Instant) -> bool {
        match self.unhealthy_until.get(root) {
            Some(&until) if now < until => true,
            Some(_) => {
                self.reset_root(root);
                false
            }
            None => false,
        }
    }

    pub fn is_path_backed_off(&mut self, path: &Path, now: Instant) -> bool {
        self.unhealthy_until.retain(|_, until| now < *until);
        self.unhealthy_until
            .keys()
            .any(|root| path.starts_with(root))
    }

    pub fn record_failure(&mut self, root: &Path, now: Instant) {
        self.unhealthy_until
            .insert(root.to_path_buf(), now + self.backoff);
    }

    pub fn reset_root(&mut self, root: &Path) {
        self.unhealthy_until.remove(root);
    }
}

/// The same physical file may contribute to a parent and a nested mount.
/// The library budget still counts it only once.
#[derive(Debug)]
pub struct RootInventory {
    pub root: PathBuf,
    pub existing: usize,
    pub discovered: usize,
    pub missing: usize,
}

impl RootInventory {
    pub fn from_discovery(roots: &[PathBuf], paths: &[String]) -> Vec<Self> {
        roots
            .iter()
            .map(|root| Self {
                root: root.clone(),
                existing: 0,
                discovered: paths
                    .iter()
                    .filter(|path| Path::new(path).starts_with(root))
                    .count(),
                missing: 0,
            })
            .collect()
    }

    pub fn observe_indexed(roots: &mut [Self], path: &Path, missing: bool) {
        for counts in roots.iter_mut().filter(|r| path.starts_with(&r.root)) {
            counts.existing += 1;
            counts.missing += usize::from(missing);
        }
    }
}

fn record_losses(losses: &mut VecDeque<Instant>, deleted: usize, now: Instant) {
    let count = deleted.min(MAX_RECENT_DELETES);
    let excess = (losses.len() + count).saturating_sub(MAX_RECENT_DELETES);
    losses.drain(..excess);
    losses.extend(std::iter::repeat_n(now, count));
}

fn prune_losses(losses: &mut VecDeque<Instant>, now: Instant, window: Duration) {
    while losses
        .front()
        .is_some_and(|&deleted| now.saturating_duration_since(deleted) >= window)
    {
        losses.pop_front();
    }
}

#[derive(Default)]
struct LibraryDeleteWindow {
    committed_losses: VecDeque<Instant>,
    committed_by_root: HashMap<PathBuf, VecDeque<Instant>>,
    pending_reservations: usize,
    tripped_until: Option<Instant>,
    generation: u64,
    // A conflict with uncommitted work can go away if that work is cancelled.
    reservation_only_trip: bool,
}

impl LibraryDeleteWindow {
    fn settle(&mut self, reserved: usize, deleted: usize) {
        self.pending_reservations = self.pending_reservations.saturating_sub(reserved);
        if !self.reservation_only_trip {
            return;
        }
        // A cancelled or skipped write frees capacity. Re-evaluate the next
        // request against the remaining reservations and actual commits.
        if deleted < reserved {
            self.tripped_until = None;
            self.reservation_only_trip = false;
        } else if self.pending_reservations == 0 {
            self.reservation_only_trip = false;
        }
    }

    fn prune(&mut self, now: Instant, window: Duration) {
        prune_losses(&mut self.committed_losses, now, window);
        self.committed_by_root.retain(|_, losses| {
            prune_losses(losses, now, window);
            !losses.is_empty()
        });
        if self.tripped_until.is_some_and(|until| now >= until) {
            self.tripped_until = None;
            self.reservation_only_trip = false;
        }
    }
}

pub struct RealtimeDeleteCircuitBreaker {
    window: Duration,
    cooldown: Duration,
    libraries: HashMap<i64, LibraryDeleteWindow>,
}

impl RealtimeDeleteCircuitBreaker {
    pub fn new() -> Self {
        Self::with_durations(
            REALTIME_DELETE_BURST_WINDOW,
            REALTIME_DELETE_CIRCUIT_COOLDOWN,
        )
    }

    pub fn with_durations(window: Duration, cooldown: Duration) -> Self {
        Self {
            window,
            cooldown,
            libraries: HashMap::new(),
        }
    }

    pub fn is_tripped(&mut self, library_id: i64, now: Instant) -> bool {
        let Some(history) = self.libraries.get_mut(&library_id) else {
            return false;
        };
        history.prune(now, self.window);
        history.tripped_until.is_some()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn check_next_delete(
        &mut self,
        library_id: i64,
        current_existing_count: usize,
        additional_missing: usize,
        min_items: usize,
        max_ratio_percent: u8,
        allow_mass_delete: bool,
        now: Instant,
    ) -> Result<(), String> {
        self.evaluate_full_scan_reconcile(
            library_id,
            current_existing_count,
            current_existing_count.saturating_sub(additional_missing),
            additional_missing,
            min_items,
            max_ratio_percent,
            allow_mass_delete,
            now,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_full_scan_reconcile(
        &mut self,
        library_id: i64,
        current_existing_count: usize,
        discovered_count: usize,
        missing_count: usize,
        min_items: usize,
        max_ratio_percent: u8,
        allow_mass_delete: bool,
        now: Instant,
    ) -> Result<(), String> {
        let history = self.libraries.entry(library_id).or_default();
        history.prune(now, self.window);
        if allow_mass_delete || missing_count == 0 {
            return Ok(());
        }

        // PostgreSQL still counts pending reservations. Only committed
        // losses restore the historical baseline, while both consume budget.
        let committed = history.committed_losses.len();
        let baseline = current_existing_count.saturating_add(committed);
        let evaluate = |pending: usize| {
            evaluate_reconcile_delete_protection(
                baseline,
                discovered_count,
                committed
                    .saturating_add(pending)
                    .saturating_add(missing_count),
                min_items,
                max_ratio_percent,
                false,
            )
        };
        let result = if history.tripped_until.is_some() {
            Err("Realtime delete circuit breaker is in cooldown".into())
        } else if committed == MAX_RECENT_DELETES {
            Err("Realtime deletion history is at capacity".into())
        } else {
            evaluate(history.pending_reservations)
        };
        if result.is_err() {
            history.reservation_only_trip = history.pending_reservations > 0
                && (history.tripped_until.is_none() || history.reservation_only_trip)
                && committed < MAX_RECENT_DELETES
                && evaluate(0).is_ok();
            history.tripped_until = Some(now + self.cooldown);
            history.generation = history.generation.wrapping_add(1);
        }
        result
    }

    // The per-library async mutation lock covers the inventory, approval and
    // writes, so a root check sees all earlier batches as committed losses.
    pub fn check_roots(
        &mut self,
        library_id: i64,
        roots: &[RootInventory],
        min_items: usize,
        max_ratio_percent: u8,
        now: Instant,
    ) -> Result<(), String> {
        let history = self.libraries.entry(library_id).or_default();
        history.prune(now, self.window);
        for root in roots.iter().filter(|root| root.missing > 0) {
            let committed = history
                .committed_by_root
                .get(&root.root)
                .map_or(0, VecDeque::len);
            if let Err(reason) = evaluate_reconcile_delete_protection(
                root.existing.saturating_add(committed),
                root.discovered,
                root.missing.saturating_add(committed),
                min_items,
                max_ratio_percent,
                false,
            ) {
                history.tripped_until = Some(now + self.cooldown);
                history.generation = history.generation.wrapping_add(1);
                history.reservation_only_trip = false;
                return Err(format!("Root '{}': {reason}", root.root.display()));
            }
        }
        Ok(())
    }

    pub fn record_root_losses(
        &mut self,
        library_id: i64,
        losses: Vec<(PathBuf, usize)>,
        now: Instant,
    ) {
        let history = self.libraries.entry(library_id).or_default();
        for (root, count) in losses {
            record_losses(
                history.committed_by_root.entry(root).or_default(),
                count,
                now,
            );
        }
    }

    pub fn generation(&self, library_id: i64) -> u64 {
        self.libraries.get(&library_id).map_or(0, |h| h.generation)
    }

    pub fn reset_library_if_generation(
        &mut self,
        library_id: i64,
        expected_generation: u64,
    ) -> bool {
        if self.generation(library_id) != expected_generation {
            return false;
        }
        // Preserve the sequence number and any outstanding reservations.
        if let Some(history) = self.libraries.get_mut(&library_id) {
            history.committed_losses.clear();
            history.committed_by_root.clear();
            history.tripped_until = None;
            history.reservation_only_trip = false;
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    pub fn reserve_delete_budget(
        &mut self,
        library_id: i64,
        current_existing: usize,
        requested: usize,
        min_items: usize,
        max_ratio_percent: u8,
        allow_mass_delete: bool,
        now: Instant,
    ) -> Result<usize, String> {
        self.check_next_delete(
            library_id,
            current_existing,
            requested,
            min_items,
            max_ratio_percent,
            allow_mass_delete,
            now,
        )?;
        let history = self.libraries.entry(library_id).or_default();
        history.pending_reservations = history.pending_reservations.saturating_add(requested);
        Ok(requested)
    }

    pub fn commit_delete_budget(
        &mut self,
        library_id: i64,
        reserved_to_release: usize,
        actual_deleted: usize,
        now: Instant,
    ) {
        let history = self.libraries.entry(library_id).or_default();
        history.prune(now, self.window);
        history.settle(reserved_to_release, actual_deleted);
        if actual_deleted > 0 {
            history.generation = history.generation.wrapping_add(actual_deleted as u64);
            record_losses(&mut history.committed_losses, actual_deleted, now);
        }
    }

    #[cfg(test)]
    pub fn record_deleted(&mut self, library_id: i64, now: Instant) {
        self.commit_delete_budget(library_id, 0, 1, now);
    }

    pub fn release_delete_budget(&mut self, library_id: i64, reserved_to_release: usize) {
        if let Some(history) = self.libraries.get_mut(&library_id) {
            history.settle(reserved_to_release, 0);
        }
    }
}

use emby_core::library_options::library_option_bool;

pub fn should_extract_media_info_during_scan(
    skip_enrichment: bool,
    options: &serde_json::Value,
) -> bool {
    !skip_enrichment
        && library_option_bool(options, "LinlangExtractMediaInfoDuringLibraryScan", false)
}

/// Both watcher deletes and scan reconciliation use the persisted policy.
pub struct LibraryDeletePolicy {
    pub allow_mass_delete: bool,
    pub sentinel: Option<String>,
}

impl LibraryDeletePolicy {
    pub fn parse(options: &serde_json::Value, paths: &serde_json::Value) -> anyhow::Result<Self> {
        emby_core::library_options::enable_multi_version_by_files(options)
            .map_err(anyhow::Error::msg)?;
        let Some(options) = options.as_object() else {
            anyhow::bail!("Invalid library options");
        };
        emby_core::library_options::physical_library_roots(paths).map_err(anyhow::Error::msg)?;
        let allow_mass_delete = match options.get("LinlangAllowMassDelete") {
            None => false,
            Some(serde_json::Value::Bool(value)) => *value,
            _ => anyhow::bail!("Invalid LinlangAllowMassDelete"),
        };
        let sentinel = match options.get("LinlangMountSentinelFile") {
            None => None,
            Some(serde_json::Value::String(value)) if value.trim() == value => {
                validate_sentinel_file_name(value).map_err(anyhow::Error::msg)?;
                Some(value.clone())
            }
            _ => anyhow::bail!("Invalid LinlangMountSentinelFile"),
        };
        Ok(Self {
            allow_mass_delete,
            sentinel,
        })
    }
}

pub fn configured_library_root_paths(paths: &serde_json::Value) -> Vec<PathBuf> {
    let mut configured: Vec<PathBuf> = paths
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str())
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
                .collect()
        })
        .unwrap_or_default();
    configured.sort_by(|left, right| {
        left.components()
            .count()
            .cmp(&right.components().count())
            .then_with(|| left.cmp(right))
    });
    // Nested configured roots are independent mounts for health checks.
    configured.dedup();
    configured
}

pub fn validate_sentinel_file_name(name: &str) -> Result<&Path, String> {
    let path = Path::new(name);
    let mut components = path.components();
    match (components.next(), components.next()) {
        (Some(std::path::Component::Normal(file)), None)
            if file == name && name.trim() == name && !name.contains(['/', '\\', '\0']) =>
        {
            Ok(path)
        }
        _ => Err(format!(
            "Invalid LinlangMountSentinelFile '{name}': must be a single file name without path separators"
        )),
    }
}

pub async fn run_mount_probe_with_timeout<T, F>(
    timeout: Duration,
    description: &str,
    fut: F,
) -> io::Result<T>
where
    F: Future<Output = io::Result<T>>,
{
    tokio::time::timeout(timeout, fut).await.map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            format!("{description} timed out after {timeout:?}"),
        )
    })?
}

pub async fn check_library_mount_health(
    library_paths: &[PathBuf],
    sentinel_file: Option<&str>,
) -> Result<(), String> {
    check_library_mount_health_with_timeout(library_paths, sentinel_file, MOUNT_PROBE_TIMEOUT).await
}

pub async fn check_library_mount_health_with_timeout(
    library_paths: &[PathBuf],
    sentinel_file: Option<&str>,
    timeout: Duration,
) -> Result<(), String> {
    let sentinel_name = sentinel_file.map(validate_sentinel_file_name).transpose()?;
    for root in library_paths {
        let metadata =
            run_mount_probe_with_timeout(timeout, "root metadata", tokio::fs::metadata(root))
                .await
                .map_err(|error| {
                    format!("Library root '{}' is inaccessible: {error}", root.display())
                })?;
        if !metadata.is_dir() {
            return Err(format!(
                "Library root '{}' is not a directory",
                root.display()
            ));
        }
        if let Some(sentinel) = sentinel_name {
            let sentinel_path = root.join(sentinel);
            let metadata = probe_symlink_metadata_with_timeout(&sentinel_path, timeout)
                .await
                .map_err(|error| {
                    format!(
                        "Mount sentinel '{}' missing under library root '{}': {error}",
                        sentinel.display(),
                        root.display()
                    )
                })?;
            if !metadata.file_type().is_file() {
                return Err(format!(
                    "Mount sentinel '{}' is not a regular file",
                    sentinel_path.display()
                ));
            }
        }
    }
    Ok(())
}

/// Use the same traversal and file classifier as discovery. Race the first
/// eligible item against completion under one deadline, without spawning a
/// detached walker or collecting the library in memory.
pub async fn root_contains_media(root: &Path, options: &ScanOptions) -> io::Result<bool> {
    run_mount_probe_with_timeout(MOUNT_PROBE_TIMEOUT, "root media probe", async {
        let targets = [ScanTarget::RecursiveDir(root.to_owned())];
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let walk = scan_targets_stream_with_options_cancelable(
            &targets,
            Arc::new(tokio::sync::Semaphore::new(1)),
            options,
            &tx,
            None,
        );
        tokio::select! {
            item = rx.recv() => Ok(item.is_some()),
            result = walk => {
                let scan = result.map_err(io::Error::other)?;
                if let Some(error) = scan.errors.into_iter().next() {
                    return Err(io::Error::other(error));
                }
                // A single-item walk can send and finish in the same poll.
                Ok(!rx.is_empty())
            }
        }
    })
    .await
}

pub async fn probe_path_exists(path: &Path) -> io::Result<bool> {
    probe_path_exists_with_timeout(MOUNT_PROBE_TIMEOUT, tokio::fs::try_exists(path)).await
}

pub async fn probe_path_exists_with_timeout<F>(timeout: Duration, fut: F) -> io::Result<bool>
where
    F: Future<Output = io::Result<bool>>,
{
    run_mount_probe_with_timeout(timeout, "path existence check", fut).await
}

pub async fn probe_metadata(path: &Path) -> io::Result<std::fs::Metadata> {
    run_mount_probe_with_timeout(MOUNT_PROBE_TIMEOUT, "metadata", tokio::fs::metadata(path)).await
}

pub async fn probe_symlink_metadata(path: &Path) -> io::Result<std::fs::Metadata> {
    probe_symlink_metadata_with_timeout(path, MOUNT_PROBE_TIMEOUT).await
}

pub async fn probe_symlink_metadata_with_timeout(
    path: &Path,
    timeout: Duration,
) -> io::Result<std::fs::Metadata> {
    run_mount_probe_with_timeout(
        timeout,
        "symlink metadata",
        tokio::fs::symlink_metadata(path),
    )
    .await
}

pub use emby_db::repo::items::count_library_physical_versions;

/// Evaluates whether a full-library deletion pass should be blocked to guard
/// against detached FUSE/CD2/network mounts that appear as empty or truncated
/// directories without returning filesystem I/O errors.
pub fn evaluate_reconcile_delete_protection(
    existing_db_count: usize,
    discovered_count: usize,
    missing_count: usize,
    min_items: usize,
    max_ratio_percent: u8,
    allow_mass_delete: bool,
) -> Result<(), String> {
    if max_ratio_percent > 100 || min_items > emby_core::config::MAX_SCAN_DELETE_PROTECT_MIN_ITEMS {
        return Err("Invalid scanner deletion protection thresholds".into());
    }
    if allow_mass_delete || missing_count == 0 {
        return Ok(());
    }
    if existing_db_count > 0 && discovered_count == 0 {
        return Err(format!(
            "scan discovered 0 files for {existing_db_count} indexed items, likely detached mount"
        ));
    }
    if existing_db_count < min_items {
        return Ok(());
    }
    let max_ratio = usize::from(max_ratio_percent);
    if max_ratio < 100
        && missing_count.saturating_mul(100) > existing_db_count.saturating_mul(max_ratio)
    {
        return Err(format!(
            "reconcile would delete {missing_count}/{existing_db_count} items (exceeds {max_ratio}% safety ceiling; set LinlangAllowMassDelete=true or adjust SCAN_DELETE_PROTECT_MAX_RATIO_PERCENT to override)"
        ));
    }
    Ok(())
}
impl Default for MountProbeBackoff {
    fn default() -> Self {
        Self::new()
    }
}
impl Default for RealtimeDeleteCircuitBreaker {
    fn default() -> Self {
        Self::new()
    }
}
pub struct MountProtectionState {
    pub probe_backoff: MountProbeBackoff,
    pub delete_breaker: RealtimeDeleteCircuitBreaker,
    pub probe_recoveries: HashMap<(i64, PathBuf), Instant>,
    pub pending_renames: HashMap<i64, Vec<Arc<RenamePaths>>>,
    pub path_protection: PathProtectionRegistry,
}

impl MountProtectionState {
    pub fn new() -> Self {
        Self {
            probe_backoff: MountProbeBackoff::new(),
            delete_breaker: RealtimeDeleteCircuitBreaker::new(),
            probe_recoveries: HashMap::new(),
            pending_renames: HashMap::new(),
            path_protection: PathProtectionRegistry::new(),
        }
    }

    pub fn path_protection(&self) -> PathProtectionRegistry {
        self.path_protection.clone()
    }

    /// Return all rename path protections active for `library_id`, combining
    /// direct `pending_renames` registrations with early RAII guards held in
    /// the shared [`PathProtectionRegistry`] (including unresolved `None` entries).
    pub fn all_pending_renames(&self, library_id: i64) -> Vec<Arc<RenamePaths>> {
        let mut combined = self
            .pending_renames
            .get(&library_id)
            .cloned()
            .unwrap_or_default();
        for paths in self.path_protection.protected_paths_for_library(library_id) {
            for pair in paths.chunks(2) {
                match pair {
                    [from, to] => combined.push(Arc::new(RenamePaths {
                        from: from.clone(),
                        to: to.clone(),
                    })),
                    [only] => combined.push(Arc::new(RenamePaths {
                        from: only.clone(),
                        to: only.clone(),
                    })),
                    _ => {}
                }
            }
        }
        combined
    }

    /// Returns `true` if `path` is covered by either a direct `pending_renames`
    /// registration or an early RAII guard in [`PathProtectionRegistry`].
    pub fn is_path_rename_protected(&self, library_id: i64, path: &Path) -> bool {
        self.pending_renames
            .get(&library_id)
            .is_some_and(|moves| moves.iter().any(|paths| paths.covers(path)))
            || self.path_protection.is_protected(library_id, path)
    }

    pub fn has_pending_renames(&self, library_id: i64) -> bool {
        self.pending_renames
            .get(&library_id)
            .is_some_and(|moves| !moves.is_empty())
            || self.path_protection.has_any_for_library(library_id)
    }
}

pub type SharedMountProtection = Arc<std::sync::Mutex<MountProtectionState>>;

// Keep the guard local to a synchronous operation, including on poisoned locks.
pub fn with_mount_protection<T>(
    mount_protection: &SharedMountProtection,
    update: impl FnOnce(&mut MountProtectionState) -> T,
) -> T {
    let mut protection = mount_protection
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    update(&mut protection)
}

// Configured roots are sorted shallowest first. Backoff belongs to the
// most specific mount, including a nested root covered by a parent walk.
pub fn containing_library_root<'a>(roots: &'a [PathBuf], path: &Path) -> Option<&'a Path> {
    if !emby_core::library_options::valid_library_path(path) {
        return None;
    }
    roots
        .iter()
        .rev()
        .find(|root| path.starts_with(root))
        .map(PathBuf::as_path)
}

pub fn skip_backed_off_path(
    mount_protection: &SharedMountProtection,
    path: &Path,
    next_warning: &mut Instant,
) -> bool {
    let now = Instant::now();
    let backed_off = with_mount_protection(mount_protection, |guard| {
        guard.probe_backoff.is_path_backed_off(path, now)
    });
    if backed_off && now >= *next_warning {
        warn!(path = %path.display(), "Skipping filesystem events during mount probe backoff");
        *next_warning = now + MOUNT_PROBE_FAILURE_BACKOFF;
    }
    backed_off
}

pub fn path_backed_off(protection: &SharedMountProtection, path: &Path) -> bool {
    with_mount_protection(protection, |guard| {
        guard.probe_backoff.is_path_backed_off(path, Instant::now())
    })
}

pub async fn probe_with_backoff<T>(
    protection: &SharedMountProtection,
    root: &Path,
    path: &Path,
    operation: impl Future<Output = std::io::Result<T>>,
) -> std::io::Result<T> {
    if path_backed_off(protection, path) || (root != path && path_backed_off(protection, root)) {
        return Err(std::io::Error::new(
            ErrorKind::WouldBlock,
            "Mount probe backoff",
        ));
    }
    operation.await.inspect_err(|error| {
        if error.kind() == ErrorKind::TimedOut {
            record_mount_failure(protection, root);
        }
    })
}

pub fn scan_root_for_path<'a>(roots: &'a [PathBuf], path: &'a Path) -> &'a Path {
    containing_library_root(roots, path).unwrap_or(path)
}

pub fn record_mount_failure(mount_protection: &SharedMountProtection, root: &Path) {
    with_mount_protection(mount_protection, |guard| {
        guard.probe_backoff.record_failure(root, Instant::now());
    });
}

pub async fn check_probe_mount(
    roots: &[PathBuf],
    path: &Path,
    sentinel: Option<&str>,
    protection: &SharedMountProtection,
) {
    if let Some(root) = containing_library_root(roots, path)
        && let Err(reason) = check_scan_mounts(&[root.to_path_buf()], sentinel, protection).await
    {
        warn!(reason, "Probe timeout also failed the mount health check");
    }
}

pub async fn check_scan_mounts(
    roots: &[PathBuf],
    sentinel: Option<&str>,
    mount_protection: &SharedMountProtection,
) -> Result<(), String> {
    // A successful probe must never erase a concurrent failure. Check every
    // root before issuing I/O and once more after the final await.
    let check_backoff = || {
        with_mount_protection(mount_protection, |guard| {
            let now = Instant::now();
            for root in roots {
                if guard.probe_backoff.is_path_backed_off(root, now) {
                    return Err(format!("Mount probe backoff active for {}", root.display()));
                }
            }
            Ok(())
        })
    };
    check_backoff()?;
    for root in roots {
        if let Err(reason) = check_library_mount_health(std::slice::from_ref(root), sentinel).await
        {
            record_mount_failure(mount_protection, root);
            return Err(reason);
        }
    }
    check_backoff()
}

impl Default for MountProtectionState {
    fn default() -> Self {
        Self::new()
    }
}

use emby_db::repo::items;
#[derive(Clone, Copy)]
pub struct DeleteLimits {
    pub min_items: usize,
    pub max_ratio_percent: u8,
}
/// The caller holds the library's async scan lock from the inventory read
/// through commit. The shared synchronous mutex only protects memory updates.
pub struct DeleteBudgetGuard {
    protection: SharedMountProtection,
    library_id: i64,
    remaining: usize,
}

impl DeleteBudgetGuard {
    pub fn exhausted(&self) -> bool {
        self.remaining == 0
    }

    pub fn remaining(&self) -> usize {
        self.remaining
    }
    /// Transfer a reservation to a child. Whichever guard is dropped releases only its own slots.
    pub fn take_one(&mut self, library_id: i64) -> Option<Self> {
        if self.library_id != library_id || self.exhausted() {
            return None;
        }
        self.remaining -= 1;
        Some(Self {
            protection: self.protection.clone(),
            library_id,
            remaining: 1,
        })
    }

    pub fn reserve(
        protection: &SharedMountProtection,
        library_id: i64,
        existing: usize,
        requested: usize,
        limits: Option<DeleteLimits>,
        allow_mass_delete: bool,
        roots: &[RootInventory],
    ) -> Result<Self, String> {
        let remaining = with_mount_protection(protection, |guard| {
            let Some(limits) = limits else {
                return Err("Persisted deletion protection settings unavailable".into());
            };
            let now = Instant::now();
            if !allow_mass_delete {
                guard.delete_breaker.check_roots(
                    library_id,
                    roots,
                    limits.min_items,
                    limits.max_ratio_percent,
                    now,
                )?;
            }
            guard.delete_breaker.reserve_delete_budget(
                library_id,
                existing,
                requested,
                limits.min_items,
                limits.max_ratio_percent,
                allow_mass_delete,
                now,
            )
        })?;
        Ok(Self {
            protection: Arc::clone(protection),
            library_id,
            remaining,
        })
    }

    pub fn commit(
        &mut self,
        requested: usize,
        cleanup: &items::DeletedMediaCleanup,
        roots: &[PathBuf],
    ) {
        let release = requested.min(self.remaining);
        self.remaining -= release;
        let losses = roots
            .iter()
            .filter_map(|root| {
                let count = cleanup
                    .media_paths
                    .iter()
                    .filter(|path| Path::new(path).starts_with(root))
                    .count();
                (count > 0).then(|| (root.clone(), count))
            })
            .collect();
        with_mount_protection(&self.protection, |guard| {
            let now = Instant::now();
            guard.delete_breaker.commit_delete_budget(
                self.library_id,
                release,
                cleanup.version_ids.len(),
                now,
            );
            guard
                .delete_breaker
                .record_root_losses(self.library_id, losses, now);
        });
    }
}

impl Drop for DeleteBudgetGuard {
    fn drop(&mut self) {
        if self.remaining > 0 {
            with_mount_protection(&self.protection, |guard| {
                guard
                    .delete_breaker
                    .release_delete_budget(self.library_id, self.remaining);
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn realtime_delete_breaker_trips_at_ceiling_and_resets_after_window() {
        let mut breaker = RealtimeDeleteCircuitBreaker::new();
        let library_id = 1;
        let t0 = std::time::Instant::now();

        for existing in (81..=100).rev() {
            assert_eq!(
                breaker.check_next_delete(library_id, existing, 1, 50, 20, false, t0),
                Ok(())
            );
            breaker.record_deleted(library_id, t0);
        }
        assert!(!breaker.is_tripped(library_id, t0));
        assert!(
            breaker
                .check_next_delete(library_id, 80, 1, 50, 20, false, t0)
                .is_err()
        );

        let during = t0 + Duration::from_secs(60);
        assert!(breaker.is_tripped(library_id, during));
        assert_eq!(
            breaker.check_next_delete(library_id, 80, 1, 50, 20, true, during),
            Ok(())
        );

        let after = t0 + Duration::from_secs(601);
        assert!(!breaker.is_tripped(library_id, after));
        assert_eq!(
            breaker.check_next_delete(library_id, 80, 1, 50, 20, false, after),
            Ok(())
        );
    }

    #[test]
    fn full_scan_reconcile_accounts_for_rolling_realtime_deletes() {
        let mut breaker = RealtimeDeleteCircuitBreaker::new();
        let library_id = 1;
        let now = std::time::Instant::now();

        for existing in (49..=60).rev() {
            assert_eq!(
                breaker.check_next_delete(library_id, existing, 1, 50, 20, false, now),
                Ok(())
            );
            breaker.record_deleted(library_id, now);
        }
        assert!(!breaker.is_tripped(library_id, now));
        assert!(
            breaker
                .check_next_delete(library_id, 48, 1, 50, 20, false, now)
                .is_err()
        );
        assert!(breaker.is_tripped(library_id, now));

        // The 12 realtime deletes put the remaining count below the 50-item threshold.
        assert!(
            breaker
                .evaluate_full_scan_reconcile(library_id, 48, 1, 47, 50, 20, false, now)
                .is_err()
        );
        assert!(breaker.is_tripped(library_id, now));
    }

    #[test]
    fn full_scan_can_trip_on_combined_losses_before_realtime_cooldown() {
        let mut breaker = RealtimeDeleteCircuitBreaker::new();
        let now = std::time::Instant::now();
        for _ in 0..11 {
            breaker.record_deleted(1, now);
        }
        // Eleven of the original sixty are gone. One more is exactly 20%.
        assert!(
            breaker
                .evaluate_full_scan_reconcile(1, 49, 48, 1, 50, 20, false, now)
                .is_ok()
        );
        assert!(
            breaker
                .evaluate_full_scan_reconcile(1, 49, 47, 2, 50, 20, false, now)
                .is_err()
        );
        assert!(breaker.is_tripped(1, now));
        assert!(
            breaker
                .evaluate_full_scan_reconcile(1, 49, 48, 1, 50, 20, false, now)
                .is_err()
        );
        assert!(
            breaker
                .evaluate_full_scan_reconcile(1, 49, 47, 2, 50, 20, true, now)
                .is_ok()
        );
        assert!(breaker.is_tripped(1, now));
        let later = now + Duration::from_secs(601);
        assert!(
            breaker
                .evaluate_full_scan_reconcile(1, 49, 47, 2, 50, 20, false, later)
                .is_ok()
        );
    }

    #[test]
    fn delete_breaker_records_full_scan_deletions_and_resets_only_on_clean_recovery() {
        let mut breaker = RealtimeDeleteCircuitBreaker::new();
        let library_id = 1;
        let t0 = std::time::Instant::now();
        let next = t0 + Duration::from_secs(60);

        // The first full scan commits exactly 20% of the original catalog.
        breaker
            .evaluate_full_scan_reconcile(library_id, 60, 48, 12, 50, 20, false, t0)
            .unwrap();
        for _ in 0..12 {
            breaker.record_deleted(library_id, t0);
        }
        assert!(!breaker.is_tripped(library_id, next));

        // A clean scan that started before a new trip cannot clear that trip.
        let before_trip = breaker.generation(library_id);
        breaker
            .evaluate_full_scan_reconcile(library_id, 48, 48, 0, 50, 20, false, next)
            .unwrap();
        assert!(
            breaker
                .evaluate_full_scan_reconcile(library_id, 48, 1, 47, 50, 20, false, next)
                .is_err()
        );
        assert!(breaker.is_tripped(library_id, next));
        breaker.reset_library_if_generation(library_id, before_trip);
        assert!(breaker.is_tripped(library_id, next));

        // A previously approved delete can still finish during recovery.
        let before_delete = breaker.generation(library_id);
        breaker
            .evaluate_full_scan_reconcile(library_id, 48, 48, 0, 50, 20, false, next)
            .unwrap();
        breaker.record_deleted(library_id, next);
        breaker.reset_library_if_generation(library_id, before_delete);
        assert!(breaker.is_tripped(library_id, next));

        let recovery = breaker.generation(library_id);
        breaker
            .evaluate_full_scan_reconcile(library_id, 47, 47, 0, 50, 20, false, next)
            .unwrap();
        breaker.reset_library_if_generation(library_id, recovery);
        assert!(!breaker.is_tripped(library_id, next));
        assert_eq!(
            breaker.check_next_delete(library_id, 47, 1, 50, 20, false, next),
            Ok(())
        );
    }

    #[test]
    fn delete_breaker_atomic_reservations_prevent_concurrent_over_deletion() {
        let breaker = std::sync::Mutex::new(RealtimeDeleteCircuitBreaker::new());
        let library_id = 1;
        let t0 = std::time::Instant::now();
        let reserve = || {
            breaker
                .lock()
                .unwrap()
                .reserve_delete_budget(library_id, 100, 15, 50, 20, false, t0)
        };

        let first = reserve().expect("15 of 100 fits the 20% ceiling");
        // The second worker still sees 100 rows while the first write is in flight.
        std::thread::scope(|scope| {
            let second = scope.spawn(|| reserve().is_err());
            assert!(second.join().unwrap(), "30 of 100 exceeds the ceiling");
        });
        breaker
            .lock()
            .unwrap()
            .release_delete_budget(library_id, first);
        assert!(reserve().is_ok(), "released capacity must be reusable");
    }

    #[test]
    fn pending_deletes_never_inflate_the_baseline() {
        let now = std::time::Instant::now();
        for (reserved, next) in [(20, 1), (15, 6)] {
            let mut breaker = RealtimeDeleteCircuitBreaker::new();
            assert_eq!(
                breaker.reserve_delete_budget(1, 100, reserved, 50, 20, false, now),
                Ok(reserved)
            );
            assert!(
                breaker
                    .reserve_delete_budget(1, 100, next, 50, 20, false, now)
                    .is_err()
            );
            breaker.release_delete_budget(1, reserved);
            assert!(!breaker.is_tripped(1, now));
            assert_eq!(
                breaker.reserve_delete_budget(1, 100, 20, 50, 20, false, now),
                Ok(20)
            );
        }
    }

    #[test]
    fn partial_commit_charges_actual_losses_and_releases_skipped_paths() {
        let mut breaker = RealtimeDeleteCircuitBreaker::new();
        let now = std::time::Instant::now();
        assert_eq!(
            breaker.reserve_delete_budget(1, 100, 20, 50, 20, false, now),
            Ok(20)
        );
        // Five commits, three skips and twelve still pending. Baseline stays 100.
        breaker.commit_delete_budget(1, 8, 5, now);
        assert!(
            breaker
                .check_next_delete(1, 95, 3, 50, 20, false, now)
                .is_ok()
        );
        assert!(
            breaker
                .check_next_delete(1, 95, 4, 50, 20, false, now)
                .is_err()
        );
        breaker.commit_delete_budget(1, 2, 1, now);
        assert!(!breaker.is_tripped(1, now));
        assert!(
            breaker
                .check_next_delete(1, 94, 4, 50, 20, false, now)
                .is_ok()
        );
        breaker.release_delete_budget(1, 10);
        assert!(
            breaker
                .check_next_delete(1, 94, 14, 50, 20, false, now)
                .is_ok()
        );
        assert!(
            breaker
                .check_next_delete(1, 94, 15, 50, 20, false, now)
                .is_err()
        );
    }

    #[test]
    fn clean_recovery_preserves_active_reservations_and_cannot_erase_a_later_commit() {
        let mut breaker = RealtimeDeleteCircuitBreaker::new();
        let now = std::time::Instant::now();
        let before = breaker.generation(1);
        assert_eq!(
            breaker.reserve_delete_budget(1, 100, 15, 50, 20, false, now),
            Ok(15)
        );
        assert!(breaker.reset_library_if_generation(1, before));
        assert!(
            breaker
                .reserve_delete_budget(1, 100, 15, 50, 20, false, now)
                .is_err()
        );
        assert!(breaker.is_tripped(1, now));
        let trip = breaker.generation(1);
        assert_ne!(trip, before);
        breaker.commit_delete_budget(1, 15, 15, now);
        assert!(!breaker.reset_library_if_generation(1, trip));
        assert!(breaker.is_tripped(1, now));
        assert_eq!(
            breaker.reserve_delete_budget(1, 85, 10, 50, 20, true, now),
            Ok(10)
        );
        breaker.release_delete_budget(1, 10);
        assert!(breaker.is_tripped(1, now));
    }

    #[test]
    fn delete_breaker_catches_consecutive_directory_deletes() {
        let mut breaker = RealtimeDeleteCircuitBreaker::new();
        let library_id = 1;
        let t0 = std::time::Instant::now();

        assert_eq!(
            breaker.check_next_delete(library_id, 100, 15, 50, 20, false, t0),
            Ok(())
        );
        for _ in 0..15 {
            breaker.record_deleted(library_id, t0);
        }

        let next = t0 + Duration::from_secs(60);
        assert!(
            breaker
                .check_next_delete(library_id, 85, 10, 50, 20, false, next)
                .is_err()
        );
        assert!(breaker.is_tripped(library_id, next));
    }

    #[test]
    fn mount_protection_unifies_direct_pending_renames_and_early_path_registry() {
        let mut state = MountProtectionState::new();
        let registry = state.path_protection();

        let direct_from = PathBuf::from("/media/direct_old");
        let direct_to = PathBuf::from("/media/direct_new");
        state.pending_renames.insert(
            1,
            vec![Arc::new(RenamePaths {
                from: direct_from.clone(),
                to: direct_to.clone(),
            })],
        );

        let early_from = PathBuf::from("/media/early_old");
        let early_to = PathBuf::from("/media/early_new");
        let early_guard = registry.protect_pair(Some(1), early_from.clone(), early_to.clone());
        let half_guard = registry.protect_path(None, PathBuf::from("/media/half_dir"));

        assert!(state.has_pending_renames(1));
        assert!(state.has_pending_renames(2));
        assert!(state.is_path_rename_protected(1, &direct_from.join("a.mkv")));
        assert!(state.is_path_rename_protected(1, &direct_to.join("a.mkv")));
        assert!(state.is_path_rename_protected(1, &early_from.join("b.mkv")));
        assert!(state.is_path_rename_protected(1, &early_to.join("b.mkv")));
        assert!(state.is_path_rename_protected(1, Path::new("/media/half_dir/c.mkv")));
        assert!(state.is_path_rename_protected(2, Path::new("/media/half_dir/c.mkv")));
        assert!(!state.is_path_rename_protected(1, Path::new("/media/early_older/b.mkv")));
        assert!(!state.is_path_rename_protected(2, &early_from.join("b.mkv")));

        let all = state.all_pending_renames(1);
        assert_eq!(all.len(), 3);
        assert!(all.iter().any(|p| p.covers(&direct_from.join("a.mkv"))));
        assert!(all.iter().any(|p| p.covers(&early_to.join("b.mkv"))));
        assert!(
            all.iter()
                .any(|p| p.covers(Path::new("/media/half_dir/c.mkv")))
        );

        drop(early_guard);
        assert!(!state.is_path_rename_protected(1, &early_from.join("b.mkv")));
        assert!(state.is_path_rename_protected(1, &direct_from.join("a.mkv")));

        drop(half_guard);
        assert!(!state.has_pending_renames(2));
        assert_eq!(state.all_pending_renames(1).len(), 1);
    }
}
