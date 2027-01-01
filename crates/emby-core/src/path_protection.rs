//! RAII path-protection registry shared between filesystem debounce/pairing
//! and library scan/reconciliation guards.
//!
//! Registering a path (or rename pair) returns an owned [`PathProtectionGuard`]
//! that automatically unregisters only its own entry on drop, ensuring rename
//! protection stays active from debounce pairing through per-library migration
//! without leaking on cancellation or queue overflow.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::concurrency::lock_unpoisoned;

#[derive(Debug, Clone)]
struct ProtectedPathEntry {
    id: u64,
    paths: Vec<PathBuf>,
    source_paths: Vec<PathBuf>,
    expires_at: Option<Instant>,
}

impl ProtectedPathEntry {
    fn is_active_at(&self, now: Instant) -> bool {
        self.expires_at.is_none_or(|deadline| now < deadline)
    }

    fn covers_at(&self, path: &Path, now: Instant) -> bool {
        self.is_active_at(now) && self.paths.iter().any(|root| path.starts_with(root))
    }

    fn covers_source_at(&self, path: &Path, now: Instant) -> bool {
        self.is_active_at(now) && self.source_paths.iter().any(|root| path.starts_with(root))
    }
}

fn push_unique_non_empty(out: &mut Vec<PathBuf>, paths: impl IntoIterator<Item = PathBuf>) {
    for path in paths {
        if !path.as_os_str().is_empty() && !out.contains(&path) {
            out.push(path);
        }
    }
}

fn prune_expired_entries(
    entries: &mut HashMap<Option<i64>, Vec<ProtectedPathEntry>>,
    now: Instant,
) {
    entries.retain(|_, list| {
        list.retain(|entry| entry.is_active_at(now));
        !list.is_empty()
    });
}

#[derive(Default, Debug)]
struct PathProtectionInner {
    next_id: AtomicU64,
    entries: Mutex<HashMap<Option<i64>, Vec<ProtectedPathEntry>>>,
}

/// Shared, zero-dependency registry of paths currently protected from
/// destructive scan reconciliation or duplicate ingestion (for example,
/// in-flight native or CloudDrive2 renames).
#[derive(Clone, Default, Debug)]
pub struct PathProtectionRegistry {
    inner: Arc<PathProtectionInner>,
    additional: Vec<Arc<PathProtectionInner>>,
}

impl PathProtectionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Read live guards from both registries, keeping new registrations on
    /// this one. Rebinding a mount never duplicates a store or copies guards.
    pub fn with_protections_from(&self, other: &Self) -> Self {
        let mut view = self.clone();
        for store in other.stores() {
            if !view.stores().any(|existing| Arc::ptr_eq(existing, store)) {
                view.additional.push(Arc::clone(store));
            }
        }
        view
    }

    fn stores(&self) -> impl Iterator<Item = &Arc<PathProtectionInner>> {
        std::iter::once(&self.inner).chain(&self.additional)
    }

    /// Register one or more paths (files or directory subtrees) under
    /// `library_id` (`None` protects matching paths across all libraries).
    pub fn protect(
        &self,
        library_id: Option<i64>,
        paths: impl IntoIterator<Item = PathBuf>,
    ) -> PathProtectionGuard {
        let mut unique = Vec::new();
        push_unique_non_empty(&mut unique, paths);
        self.register_entry(library_id, unique.clone(), unique, None)
    }

    /// Register a rename protection distinguishing outgoing rename `sources`
    /// (`from` / `via` / unpaired `From` half-events) from destination `targets`
    /// (`to` / unpaired `To` half-events). Both protect against scan/reconcile,
    /// while only `sources` count as pending downstream rename sources.
    pub fn protect_rename(
        &self,
        library_id: Option<i64>,
        sources: impl IntoIterator<Item = PathBuf>,
        targets: impl IntoIterator<Item = PathBuf>,
    ) -> PathProtectionGuard {
        let mut source_paths = Vec::new();
        push_unique_non_empty(&mut source_paths, sources);
        let mut all_paths = source_paths.clone();
        push_unique_non_empty(&mut all_paths, targets);
        self.register_entry(library_id, all_paths, source_paths, None)
    }

    /// Register a non-source protection path with an explicit expiration
    /// deadline (used for bounded handoff guards so an unconsumed guard can
    /// never outlive its TTL even without subsequent renames).
    pub fn protect_path_until(
        &self,
        library_id: Option<i64>,
        path: PathBuf,
        expires_at: Instant,
    ) -> PathProtectionGuard {
        let mut all_paths = Vec::new();
        push_unique_non_empty(&mut all_paths, [path]);
        self.register_entry(library_id, all_paths, Vec::new(), Some(expires_at))
    }

    pub fn protect_path_with_ttl(
        &self,
        library_id: Option<i64>,
        path: PathBuf,
        ttl: Duration,
    ) -> PathProtectionGuard {
        self.protect_path_until(library_id, path, Instant::now() + ttl)
    }

    fn register_entry(
        &self,
        library_id: Option<i64>,
        paths: Vec<PathBuf>,
        source_paths: Vec<PathBuf>,
        expires_at: Option<Instant>,
    ) -> PathProtectionGuard {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        if !paths.is_empty() {
            let now = Instant::now();
            let mut entries = lock_unpoisoned(&self.inner.entries);
            prune_expired_entries(&mut entries, now);
            entries
                .entry(library_id)
                .or_default()
                .push(ProtectedPathEntry {
                    id,
                    paths,
                    source_paths,
                    expires_at,
                });
        }
        PathProtectionGuard {
            inner: Arc::clone(&self.inner),
            library_id,
            id,
        }
    }

    pub fn protect_path(&self, library_id: Option<i64>, path: PathBuf) -> PathProtectionGuard {
        self.protect(library_id, [path])
    }

    pub fn protect_pair(
        &self,
        library_id: Option<i64>,
        from: PathBuf,
        to: PathBuf,
    ) -> PathProtectionGuard {
        self.protect_rename(library_id, [from], [to])
    }

    /// Returns `true` if `path` matches or lies beneath any active protected
    /// path registered for `library_id` or for unresolved (`None`) libraries.
    /// Uses `Path::starts_with`, which compares whole path components so
    /// sibling names (e.g. `/media/old` vs `/media/older`) never collide.
    pub fn is_protected(&self, library_id: i64, path: &Path) -> bool {
        self.is_protected_at(library_id, path, Instant::now())
    }

    pub fn is_protected_at(&self, library_id: i64, path: &Path, now: Instant) -> bool {
        self.any_entry(Some(library_id), |_, entry| entry.covers_at(path, now))
    }

    /// Returns `true` if any active protection exists for `library_id` or
    /// unresolved (`None`) libraries.
    pub fn has_any_for_library(&self, library_id: i64) -> bool {
        let now = Instant::now();
        self.any_entry(Some(library_id), |_, entry| entry.is_active_at(now))
    }

    fn any_entry(
        &self,
        library_id: Option<i64>,
        matches: impl Fn(&Arc<PathProtectionInner>, &ProtectedPathEntry) -> bool,
    ) -> bool {
        self.stores().any(|store| {
            let entries = lock_unpoisoned(&store.entries);
            let has_match = |entry: &ProtectedPathEntry| matches(store, entry);
            match library_id {
                Some(_) => [library_id, None].into_iter().any(|scope| {
                    entries
                        .get(&scope)
                        .is_some_and(|list| list.iter().any(has_match))
                }),
                None => entries.values().flatten().any(has_match),
            }
        })
    }

    /// Snapshot all protected path sets active for `library_id` (including
    /// unresolved `None` library entries).
    pub fn protected_paths_for_library(&self, library_id: i64) -> Vec<Vec<PathBuf>> {
        self.protected_paths_for_library_at(library_id, Instant::now())
    }

    pub fn protected_paths_for_library_at(
        &self,
        library_id: i64,
        now: Instant,
    ) -> Vec<Vec<PathBuf>> {
        let mut result = Vec::new();
        for store in self.stores() {
            let entries = lock_unpoisoned(&store.entries);
            for scope in [Some(library_id), None] {
                if let Some(list) = entries.get(&scope) {
                    result.extend(
                        list.iter()
                            .filter(|entry| entry.is_active_at(now))
                            .map(|entry| entry.paths.clone()),
                    );
                }
            }
        }
        result
    }

    /// Returns `true` if `path` is covered by an active protection entry for
    /// `library_id` (or unresolved `None` scope) other than `exclude_handle`.
    pub fn has_other_protection_for(
        &self,
        library_id: Option<i64>,
        path: &Path,
        exclude_handle: Option<&PathProtectionHandle>,
    ) -> bool {
        self.has_other_protection_excluding(
            library_id,
            path,
            exclude_handle.map_or(&[], std::slice::from_ref),
        )
    }

    /// Returns `true` if `path` is covered by an active protection entry for
    /// `library_id` (or unresolved `None` scope) other than any handle in
    /// `exclude_handles`.
    pub fn has_other_protection_excluding(
        &self,
        library_id: Option<i64>,
        path: &Path,
        exclude_handles: &[PathProtectionHandle],
    ) -> bool {
        self.has_other_protection(library_id, path, exclude_handles, false, Instant::now())
    }

    /// Returns `true` if `path` is covered by another active rename **source**
    /// entry for `library_id` (or unresolved `None` scope), ignoring destination
    /// paths and non-source handoff guards.
    pub fn has_other_source_protection_excluding(
        &self,
        library_id: Option<i64>,
        path: &Path,
        exclude_handles: &[PathProtectionHandle],
    ) -> bool {
        self.has_other_source_protection_excluding_at(
            library_id,
            path,
            exclude_handles,
            Instant::now(),
        )
    }

    pub fn has_other_source_protection_excluding_at(
        &self,
        library_id: Option<i64>,
        path: &Path,
        exclude_handles: &[PathProtectionHandle],
        now: Instant,
    ) -> bool {
        self.has_other_protection(library_id, path, exclude_handles, true, now)
    }

    fn has_other_protection(
        &self,
        library_id: Option<i64>,
        path: &Path,
        exclude_handles: &[PathProtectionHandle],
        source_only: bool,
        now: Instant,
    ) -> bool {
        self.any_entry(library_id, |store, entry| {
            // IDs are unique only within a single store.
            !exclude_handles
                .iter()
                .any(|handle| handle.id() == entry.id && Arc::ptr_eq(&handle.guard.inner, store))
                && if source_only {
                    entry.covers_source_at(path, now)
                } else {
                    entry.covers_at(path, now)
                }
        })
    }

    /// Total number of active protection entries across all libraries.
    pub fn active_count(&self) -> usize {
        let now = Instant::now();
        self.stores()
            .map(|store| {
                lock_unpoisoned(&store.entries)
                    .values()
                    .flatten()
                    .filter(|entry| entry.is_active_at(now))
                    .count()
            })
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.active_count() == 0
    }
}

/// Owned RAII guard that removes its registration from
/// [`PathProtectionRegistry`] on drop.
#[derive(Debug)]
pub struct PathProtectionGuard {
    inner: Arc<PathProtectionInner>,
    library_id: Option<i64>,
    id: u64,
}

impl PathProtectionGuard {
    pub fn id(&self) -> u64 {
        self.id
    }
}

impl Drop for PathProtectionGuard {
    fn drop(&mut self) {
        let mut entries = lock_unpoisoned(&self.inner.entries);
        let Some(list) = entries.get_mut(&self.library_id) else {
            return;
        };
        list.retain(|entry| entry.id != self.id);
        if list.is_empty() {
            entries.remove(&self.library_id);
        }
    }
}

/// Cloneable RAII handle transferring ownership of a [`PathProtectionGuard`]
/// across bounded event channels and mutation queues. Protection is released
/// automatically when the last clone is dropped.
#[derive(Debug, Clone)]
pub struct PathProtectionHandle {
    guard: Arc<PathProtectionGuard>,
}

impl PathProtectionHandle {
    pub fn id(&self) -> u64 {
        self.guard.id
    }
}

impl From<PathProtectionGuard> for PathProtectionHandle {
    fn from(guard: PathProtectionGuard) -> Self {
        Self {
            guard: Arc::new(guard),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn composed_view_keeps_live_stores_distinct_even_with_equal_guard_ids() {
        let shared = PathProtectionRegistry::new();
        let caller = PathProtectionRegistry::new();
        let view = shared.with_protections_from(&caller);
        let view = shared.with_protections_from(&view);
        let path = PathBuf::from("/media/film.mkv");
        let own = PathProtectionHandle::from(view.protect_path(Some(1), path.clone()));
        let peer = PathProtectionHandle::from(caller.protect_rename(None, [], [path.clone()]));
        assert_eq!(own.id(), peer.id());
        assert!(shared.is_protected(1, &path));
        assert_eq!(view.active_count(), 2);
        assert!(view.has_other_protection_for(Some(1), &path, Some(&own)));
        assert!(!view.has_other_source_protection_excluding(
            Some(1),
            &path,
            std::slice::from_ref(&own)
        ));
        assert!(view.has_other_source_protection_excluding(
            None,
            &path,
            std::slice::from_ref(&peer)
        ));
        drop(own);
        assert!(view.has_any_for_library(1));
        assert_eq!(view.protected_paths_for_library(1), [vec![path]]);
        drop(peer);
        assert!(view.is_empty());
    }

    #[test]
    fn guard_protects_subtrees_without_matching_siblings_and_releases_on_drop() {
        let registry = PathProtectionRegistry::new();
        let from = PathBuf::from("/media/old");
        let to = PathBuf::from("/media/new");

        let first = registry.protect_pair(Some(1), from.clone(), to.clone());
        let second = registry.protect_pair(Some(1), from.clone(), to.clone());
        let other_lib = registry.protect_path(Some(2), from.clone());

        assert!(registry.is_protected(1, &from));
        assert!(registry.is_protected(1, &from.join("movie.mkv")));
        assert!(registry.is_protected(1, &to.join("sub/movie.mkv")));
        assert!(!registry.is_protected(1, Path::new("/media/older/movie.mkv")));
        assert!(registry.is_protected(2, &from.join("movie.mkv")));
        assert!(!registry.is_protected(2, &to.join("movie.mkv")));
        assert_eq!(registry.active_count(), 3);

        // Dropping only the first guard keeps the second guard intact.
        drop(first);
        assert!(registry.is_protected(1, &from.join("movie.mkv")));
        assert_eq!(registry.active_count(), 2);

        drop(second);
        assert!(!registry.is_protected(1, &from.join("movie.mkv")));
        assert!(!registry.has_any_for_library(1));
        assert!(registry.is_protected(2, &from.join("movie.mkv")));

        drop(other_lib);
        assert!(registry.is_empty());
    }

    #[test]
    fn unresolved_library_protection_covers_all_libraries_until_handle_drops() {
        let registry = PathProtectionRegistry::new();
        let path = PathBuf::from("/shared/Show/Season 01");
        let handle = PathProtectionHandle::from(registry.protect_path(None, path.clone()));
        let cloned = handle.clone();

        assert!(registry.is_protected(1, &path.join("S01E01.mkv")));
        assert!(registry.is_protected(99, &path.join("S01E01.mkv")));
        assert!(registry.has_any_for_library(42));

        drop(handle);
        assert!(registry.is_protected(1, &path.join("S01E01.mkv")));

        drop(cloned);
        assert!(!registry.is_protected(1, &path.join("S01E01.mkv")));
        assert!(registry.is_empty());
    }

    #[test]
    fn has_other_protection_excludes_own_handles_and_detects_peer_rename_handles() {
        let registry = PathProtectionRegistry::new();
        let other_registry = PathProtectionRegistry::new();
        let a = PathBuf::from("/media/a.mkv");
        let b = PathBuf::from("/media/b.mkv");
        let c = PathBuf::from("/media/c.mkv");

        let h1 = PathProtectionHandle::from(registry.protect_pair(Some(1), a, b.clone()));
        let foreign = PathProtectionHandle::from(other_registry.protect_path(Some(1), b.clone()));

        // Only h1 protects B -> excluding h1 returns false, while a foreign handle does not exclude h1.
        assert!(!registry.has_other_protection_for(Some(1), &b, Some(&h1)));
        assert!(registry.has_other_protection_for(Some(1), &b, Some(&foreign)));
        assert!(registry.has_other_protection_for(Some(1), &b, None));

        // Adding h2 (B -> C) makes has_other_protection_for(B, exclude h1) return true.
        let h2 = PathProtectionHandle::from(registry.protect_pair(Some(1), b.clone(), c));
        assert!(registry.has_other_protection_for(Some(1), &b, Some(&h1)));
        assert!(registry.has_other_protection_for(None, &b, Some(&h1)));
        assert!(!registry.has_other_protection_for(Some(2), &b, Some(&h1)));
        assert!(!registry.has_other_protection_excluding(Some(1), &b, &[h1.clone(), h2.clone()]));

        // Unresolved (None) protection also counts as another protection for any library.
        let unresolved = PathProtectionHandle::from(registry.protect_path(None, b.clone()));
        assert!(registry.has_other_protection_excluding(Some(1), &b, &[h1.clone(), h2.clone()]));
        assert!(registry.has_other_protection_for(Some(99), &b, None));

        drop(unresolved);
        drop(h2);
        assert!(!registry.has_other_protection_for(Some(1), &b, Some(&h1)));
        drop(h1);
        assert!(registry.is_empty());
    }

    #[test]
    fn source_protection_ignores_destination_only_and_ttl_expires_without_new_renames() {
        let registry = PathProtectionRegistry::new();
        let a = PathBuf::from("/media/a.mkv");
        let b = PathBuf::from("/media/b.mkv");
        let c = PathBuf::from("/media/c.mkv");
        let now = Instant::now();

        let h_ab = PathProtectionHandle::from(registry.protect_pair(Some(1), a.clone(), b.clone()));
        // C -> B protects B as a destination, NOT as an outgoing rename source.
        let h_cb = PathProtectionHandle::from(registry.protect_pair(Some(1), c.clone(), b.clone()));
        assert!(registry.is_protected_at(1, &b, now));
        assert!(
            !registry.has_other_source_protection_excluding_at(
                Some(1),
                &b,
                std::slice::from_ref(&h_ab),
                now,
            ),
            "destination-only B on C->B must not look like a downstream rename source for B"
        );
        assert!(registry.has_other_source_protection_excluding_at(
            Some(1),
            &c,
            std::slice::from_ref(&h_ab),
            now,
        ));

        // Handoff guard with TTL protects A before expiry, does NOT count as a
        // source, and automatically stops protecting A after expiry even if held.
        let deadline = now + Duration::from_secs(60);
        let handoff_guard =
            PathProtectionHandle::from(registry.protect_path_until(Some(1), a.clone(), deadline));
        drop(h_ab);
        drop(h_cb);
        assert!(registry.is_protected_at(1, &a, now + Duration::from_secs(59)));
        assert!(!registry.has_other_source_protection_excluding_at(Some(1), &a, &[], now));
        assert!(!registry.is_protected_at(1, &a, deadline));
        assert!(
            registry
                .protected_paths_for_library_at(1, deadline)
                .is_empty()
        );
        drop(handoff_guard);
    }
}
