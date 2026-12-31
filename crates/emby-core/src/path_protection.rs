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

use crate::concurrency::lock_unpoisoned;

#[derive(Debug, Clone)]
struct ProtectedPathEntry {
    id: u64,
    paths: Vec<PathBuf>,
}

impl ProtectedPathEntry {
    fn covers(&self, path: &Path) -> bool {
        self.paths.iter().any(|root| path.starts_with(root))
    }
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
}

impl PathProtectionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register one or more paths (files or directory subtrees) under
    /// `library_id` (`None` protects matching paths across all libraries).
    pub fn protect(
        &self,
        library_id: Option<i64>,
        paths: impl IntoIterator<Item = PathBuf>,
    ) -> PathProtectionGuard {
        let mut unique = Vec::new();
        for path in paths {
            if !path.as_os_str().is_empty() && !unique.contains(&path) {
                unique.push(path);
            }
        }
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        if !unique.is_empty() {
            let mut entries = lock_unpoisoned(&self.inner.entries);
            entries
                .entry(library_id)
                .or_default()
                .push(ProtectedPathEntry { id, paths: unique });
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
        self.protect(library_id, [from, to])
    }

    /// Returns `true` if `path` matches or lies beneath any active protected
    /// path registered for `library_id` or for unresolved (`None`) libraries.
    /// Uses `Path::starts_with`, which compares whole path components so
    /// sibling names (e.g. `/media/old` vs `/media/older`) never collide.
    pub fn is_protected(&self, library_id: i64, path: &Path) -> bool {
        let entries = lock_unpoisoned(&self.inner.entries);
        let matches_scope = |scope: Option<i64>| {
            entries
                .get(&scope)
                .is_some_and(|list| list.iter().any(|entry| entry.covers(path)))
        };
        matches_scope(Some(library_id)) || matches_scope(None)
    }

    /// Returns `true` if any active protection exists for `library_id` or
    /// unresolved (`None`) libraries.
    pub fn has_any_for_library(&self, library_id: i64) -> bool {
        let entries = lock_unpoisoned(&self.inner.entries);
        let has_scope = |scope: Option<i64>| entries.get(&scope).is_some_and(|v| !v.is_empty());
        has_scope(Some(library_id)) || has_scope(None)
    }

    /// Snapshot all protected path sets active for `library_id` (including
    /// unresolved `None` library entries).
    pub fn protected_paths_for_library(&self, library_id: i64) -> Vec<Vec<PathBuf>> {
        let entries = lock_unpoisoned(&self.inner.entries);
        let mut result = Vec::new();
        for scope in [Some(library_id), None] {
            if let Some(list) = entries.get(&scope) {
                result.extend(list.iter().map(|entry| entry.paths.clone()));
            }
        }
        result
    }

    /// Total number of active protection entries across all libraries.
    pub fn active_count(&self) -> usize {
        let entries = lock_unpoisoned(&self.inner.entries);
        entries.values().map(Vec::len).sum()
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
    _guard: Arc<PathProtectionGuard>,
}

impl From<PathProtectionGuard> for PathProtectionHandle {
    fn from(guard: PathProtectionGuard) -> Self {
        Self {
            _guard: Arc::new(guard),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
