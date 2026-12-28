//! Preserve original sidecars independently of the reduced discovery scope.
use crate::mount::*;
use emby_core::library_options::library_option_bool;
use emby_db::models::LibraryRow;
use emby_scanner::scanner::{ScanOptions, ScanTarget};
use std::{
    collections::HashSet,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::Arc,
};
use tracing::debug;
pub struct IncrementalRoot<'a> {
    path: &'a Path,
    canonical: Option<PathBuf>,
    exists: bool,
}

async fn incremental_root<'a>(
    root: &'a Path,
    protection: &SharedMountProtection,
) -> Option<IncrementalRoot<'a>> {
    let exists = match probe_with_backoff(protection, root, root, probe_metadata(root)).await {
        Ok(meta) => meta.is_dir(),
        Err(error) if error.kind() == ErrorKind::NotFound => false,
        Err(_) => return None,
    };
    let canonical = probe_with_backoff(protection, root, root, probe_canonical_path(root))
        .await
        .ok();
    (!path_backed_off(protection, root)).then_some(IncrementalRoot {
        path: root,
        canonical,
        exists,
    })
}

fn is_hidden_os_name(name: Option<&std::ffi::OsStr>) -> bool {
    name.is_some_and(|n| n.as_encoded_bytes().starts_with(b"."))
}

fn has_hidden_relative_component(library_root: &Path, target: &Path) -> bool {
    let Ok(relative) = target.strip_prefix(library_root) else {
        return false;
    };
    relative.components().any(|component| {
        matches!(
            component,
            std::path::Component::Normal(name) if name.as_encoded_bytes().starts_with(b".")
        )
    })
}

fn sidecar_is_hidden_under_roots(library_paths: &[PathBuf], sidecar: &Path) -> bool {
    let Some(root) = library_paths
        .iter()
        .filter(|root| sidecar.starts_with(root.as_path()))
        .max_by_key(|root| root.components().count())
    else {
        return false;
    };
    has_hidden_relative_component(root, sidecar)
}

async fn incremental_candidate(
    roots: &[IncrementalRoot<'_>],
    path: &Path,
    ignore_hidden: bool,
    protection: &SharedMountProtection,
) -> Option<ScanTarget> {
    // Watchers may deliver the canonical spelling of a configured symlink.
    let root = roots
        .iter()
        .filter(|r| {
            path.starts_with(r.path) || r.canonical.as_ref().is_some_and(|p| path.starts_with(p))
        })
        .max_by_key(|r| r.path.components().count())
        .map_or(path, |r| r.path);
    let parent = path.parent().unwrap_or(path);
    let (dir, vanished) =
        match probe_with_backoff(protection, root, path, probe_symlink_metadata(path)).await {
            Ok(meta) if meta.is_dir() => (path, false),
            Ok(_) => (parent, false),
            Err(error) if error.kind() == ErrorKind::NotFound => (parent, true),
            Err(_) => return None,
        };
    let canonical = canonicalize_existing_ancestor(dir, root, protection)
        .await
        .ok()?;
    let (matched, candidate) = roots
        .iter()
        .filter_map(|r| {
            rebase_watcher_directory_with_canonical(
                r.path,
                r.canonical.as_deref(),
                dir,
                canonical.as_deref(),
            )
            .map(|candidate| (r, candidate))
        })
        .max_by_key(|(r, _)| r.path.components().count())?;

    if ignore_hidden
        && (has_hidden_relative_component(matched.path, &candidate)
            || (dir != path && is_hidden_os_name(path.file_name())))
    {
        return None;
    }

    // Never climb from a vanished subdirectory to a recursive root scan.
    if vanished && matched.exists {
        if !is_sidecar_file(path) {
            return None;
        }
        let exists = probe_with_backoff(
            protection,
            matched.path,
            &candidate,
            probe_path_exists(&candidate),
        )
        .await
        .ok()?;
        if !exists {
            return None;
        }
    }
    if candidate == matched.path {
        Some(ScanTarget::ShallowDir(candidate))
    } else {
        Some(ScanTarget::RecursiveDir(candidate))
    }
}

/// Reduce filesystem changes to the smallest set of containing directories.
pub async fn incremental_scan_targets_async(
    library_paths: &[PathBuf],
    changed_paths: &HashSet<PathBuf>,
    protection: &SharedMountProtection,
) -> Vec<ScanTarget> {
    incremental_scan_targets_with_options_async(library_paths, changed_paths, false, protection)
        .await
}

pub async fn incremental_scan_targets_with_options_async(
    library_paths: &[PathBuf],
    changed_paths: &HashSet<PathBuf>,
    ignore_hidden: bool,
    protection: &SharedMountProtection,
) -> Vec<ScanTarget> {
    let roots = collect_incremental_roots(library_paths, protection).await;
    incremental_scan_targets_for_roots(&roots, changed_paths, ignore_hidden, protection).await
}

pub async fn collect_incremental_roots<'a>(
    library_paths: &'a [PathBuf],
    protection: &SharedMountProtection,
) -> Vec<IncrementalRoot<'a>> {
    let mut roots = Vec::with_capacity(library_paths.len());
    for root in library_paths {
        if let Some(root) = incremental_root(root, protection).await {
            roots.push(root);
        }
    }
    roots
}

async fn incremental_scan_targets_for_roots(
    roots: &[IncrementalRoot<'_>],
    changed_paths: &HashSet<PathBuf>,
    ignore_hidden: bool,
    protection: &SharedMountProtection,
) -> Vec<ScanTarget> {
    if roots.is_empty() {
        return Vec::new();
    }
    let mut recursive_candidates = std::collections::HashSet::new();
    let mut shallow_candidates = std::collections::HashSet::new();

    for path in changed_paths {
        match incremental_candidate(roots, path, ignore_hidden, protection).await {
            Some(ScanTarget::ShallowDir(dir)) => {
                shallow_candidates.insert(dir);
            }
            Some(ScanTarget::RecursiveDir(dir)) => {
                recursive_candidates.insert(dir);
            }
            None => {}
        }
    }

    let minimized_recursive = minimize_scan_candidates(recursive_candidates);
    let mut targets: Vec<ScanTarget> = minimized_recursive
        .iter()
        .cloned()
        .map(ScanTarget::RecursiveDir)
        .collect();

    let mut shallow_sorted: Vec<PathBuf> = shallow_candidates.into_iter().collect();
    shallow_sorted.sort();
    for dir in shallow_sorted {
        if minimized_recursive.iter().any(|rec| dir.starts_with(rec)) {
            continue;
        }
        targets.push(ScanTarget::ShallowDir(dir));
    }
    targets.retain(|target| !path_backed_off(protection, target.path()));
    targets.sort_by(|a, b| a.path().cmp(b.path()));
    targets
}

/// Rebase watcher-reported sidecar paths onto the configured library root spelling
/// so symlinked library roots match discovered local sidecar paths identically.
pub async fn rebase_changed_sidecars_for_roots(
    roots: &[IncrementalRoot<'_>],
    changed_sidecars: &HashSet<PathBuf>,
    protection: &SharedMountProtection,
) -> HashSet<PathBuf> {
    let mut rebased = HashSet::with_capacity(changed_sidecars.len());
    for path in changed_sidecars {
        if roots.iter().any(|r| path.starts_with(r.path)) {
            rebased.insert(path.clone());
            continue;
        }
        let Some(file_name) = path.file_name() else {
            rebased.insert(path.clone());
            continue;
        };
        let parent = path.parent().unwrap_or(path);
        let root = roots
            .iter()
            .filter(|r| {
                path.starts_with(r.path)
                    || r.canonical.as_ref().is_some_and(|p| path.starts_with(p))
            })
            .max_by_key(|r| r.path.components().count())
            .map_or(path.as_path(), |r| r.path);
        let canonical_parent = canonicalize_existing_ancestor(parent, root, protection)
            .await
            .ok()
            .flatten();
        if let Some(rebased_dir) = roots
            .iter()
            .filter_map(|r| {
                rebase_watcher_directory_with_canonical(
                    r.path,
                    r.canonical.as_deref(),
                    parent,
                    canonical_parent.as_deref(),
                )
                .map(|dir| (r, dir))
            })
            .max_by_key(|(r, _)| r.path.components().count())
            .map(|(_, dir)| dir)
        {
            rebased.insert(rebased_dir.join(file_name));
        } else {
            rebased.insert(path.clone());
        }
    }
    rebased
}

pub async fn incremental_scan_paths_async(
    library_paths: &[PathBuf],
    changed_paths: &std::collections::HashSet<PathBuf>,
) -> Vec<PathBuf> {
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    incremental_scan_targets_async(library_paths, changed_paths, &protection)
        .await
        .into_iter()
        .map(|target| target.path().to_path_buf())
        .collect()
}

async fn probe_canonical_path(path: &Path) -> std::io::Result<PathBuf> {
    run_mount_probe_with_timeout(
        MOUNT_PROBE_TIMEOUT,
        "canonical path",
        tokio::fs::canonicalize(path),
    )
    .await
}

async fn canonicalize_existing_ancestor(
    path: &Path,
    root: &Path,
    protection: &SharedMountProtection,
) -> std::io::Result<Option<PathBuf>> {
    let mut tail = Vec::new();
    for ancestor in path.ancestors() {
        match probe_with_backoff(protection, root, ancestor, probe_canonical_path(ancestor)).await {
            Ok(mut canonical) => {
                for component in tail.into_iter().rev() {
                    canonical.push(component);
                }
                return Ok(Some(canonical));
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        if let Some(name) = ancestor.file_name() {
            tail.push(name.to_os_string());
        } else {
            break;
        }
    }
    Ok(None)
}

fn rebase_watcher_directory_with_canonical(
    root: &Path,
    canonical_root: Option<&Path>,
    changed_directory: &Path,
    canonical_changed: Option<&Path>,
) -> Option<PathBuf> {
    if changed_directory.starts_with(root) {
        return Some(changed_directory.into());
    }

    #[cfg(target_os = "macos")]
    {
        let var_root = Path::new("/var");
        let private_var_root = Path::new("/private/var");
        let alias_root = if let Ok(relative_root) = root.strip_prefix(var_root) {
            private_var_root.join(relative_root)
        } else if let Ok(relative_root) = root.strip_prefix(private_var_root) {
            var_root.join(relative_root)
        } else {
            root.into()
        };

        if alias_root != root {
            if let Ok(relative) = changed_directory.strip_prefix(&alias_root) {
                return Some(root.join(relative));
            }
        }
    }

    let normalized_root = canonical_root?;
    let normalized_changed = canonical_changed?;
    normalized_changed
        .strip_prefix(normalized_root)
        .ok()
        .map(|relative| root.join(relative))
}

fn minimize_scan_candidates(candidates: std::collections::HashSet<PathBuf>) -> Vec<PathBuf> {
    let mut candidates: Vec<_> = candidates.into_iter().collect();
    candidates.sort_by(|left, right| {
        left.components()
            .count()
            .cmp(&right.components().count())
            .then_with(|| left.cmp(right))
    });

    let mut minimized = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        if minimized
            .iter()
            .any(|parent: &PathBuf| candidate.starts_with(parent))
        {
            continue;
        }
        minimized.push(candidate);
    }
    minimized
}

pub fn collapse_incremental_target_dir(path: &Path) -> PathBuf {
    let looks_like_media_or_sidecar = emby_scanner::formats::is_media_file(path)
        || emby_scanner::formats::is_nfo_file(path)
        || emby_scanner::formats::is_subtitle_file(path)
        || emby_scanner::formats::is_image_file(path);
    if looks_like_media_or_sidecar {
        path.parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| path.to_path_buf())
    } else {
        path.to_path_buf()
    }
}

pub fn discovery_options(options: &serde_json::Value) -> ScanOptions {
    ScanOptions {
        ignore_hidden: library_option_bool(options, "IgnoreHiddenFiles", false),
        ignore_extensions: options
            .get("IgnoreFileExtensions")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_str)
            .map(String::from)
            .collect(),
        sample_ignore_size: options
            .get("SampleIgnoreSize")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0),
    }
}

pub async fn resolve_library_scan_targets_and_sidecars(
    lib: &LibraryRow,
    library_paths: &[PathBuf],
    incremental_paths: Option<&HashSet<PathBuf>>,
    changed_sidecars: &HashSet<PathBuf>,
    ignore_hidden: bool,
    protection: &SharedMountProtection,
) -> Option<(Vec<ScanTarget>, HashSet<PathBuf>)> {
    let (targets, mut sidecars) = match incremental_paths {
        Some(paths) => {
            let roots = collect_incremental_roots(library_paths, protection).await;
            let resolved =
                incremental_scan_targets_for_roots(&roots, paths, ignore_hidden, protection).await;
            if resolved.is_empty() {
                debug!(
                    library = %lib.name,
                    library_id = %lib.id,
                    "Incremental scan had no surviving target paths; skipping without full-library fallback"
                );
                return None;
            }
            let sidecars = if changed_sidecars.is_empty() {
                HashSet::new()
            } else {
                rebase_changed_sidecars_for_roots(&roots, changed_sidecars, protection).await
            };
            (resolved, sidecars)
        }
        None => {
            let targets = minimize_scan_candidates(library_paths.iter().cloned().collect())
                .into_iter()
                .map(ScanTarget::RecursiveDir)
                .collect();
            let sidecars = if changed_sidecars.is_empty() {
                HashSet::new()
            } else {
                let roots = collect_incremental_roots(library_paths, protection).await;
                if roots.is_empty() {
                    changed_sidecars.clone()
                } else {
                    rebase_changed_sidecars_for_roots(&roots, changed_sidecars, protection).await
                }
            };
            (targets, sidecars)
        }
    };
    if ignore_hidden {
        sidecars.retain(|path| !sidecar_is_hidden_under_roots(library_paths, path));
    }
    Some((targets, sidecars))
}

pub fn is_sidecar_file(path: &Path) -> bool {
    emby_scanner::formats::is_nfo_file(path)
        || emby_scanner::formats::is_subtitle_file(path)
        || emby_scanner::formats::is_image_file(path)
}
