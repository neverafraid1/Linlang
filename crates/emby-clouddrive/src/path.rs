//! Canonical path formatting, boundary-safe prefix overrides, and bidirectional
//! CloudDrive <-> media-server mount path resolution.

use crate::proto::MountPoint;

/// Single canonical path format: forward slashes, collapsed duplicate slashes
/// (preserving leading `//` for UNC paths), no trailing slash except `/` and
/// Windows drive roots like `E:/`.
pub struct PathFormat;

impl PathFormat {
    /// Returns `true` if `path` contains a `.` or `..` traversal path segment
    /// under either POSIX (`/`) or Windows (`\`) separators. Filenames that
    /// merely start with or include dots (`.hidden`, `movie..v2.mkv`) are valid.
    pub fn has_dot_segment(path: &str) -> bool {
        path.split(['/', '\\'])
            .any(|segment| segment == "." || segment == "..")
    }

    pub fn canonical(path: &str) -> Option<String> {
        if path.is_empty() || Self::has_dot_segment(path) {
            return None;
        }
        let slashed = path.replace('\\', "/");
        // Only treat `\\host\...` (Windows UNC) or `//host/...` (non-slash 3rd
        // char) as a UNC prefix; POSIX triple-slash `///foo` collapses to `/foo`.
        let is_unc = path.starts_with(r"\\")
            || (slashed.starts_with("//") && slashed.as_bytes().get(2).is_some_and(|&b| b != b'/'));
        let unc_prefix_len = if is_unc { 2 } else { 0 };
        let mut collapsed = String::with_capacity(slashed.len());
        collapsed.push_str(&slashed[..unc_prefix_len]);
        let mut prev_slash = is_unc;
        for ch in slashed[unc_prefix_len..].chars() {
            if ch == '/' {
                if prev_slash {
                    continue;
                }
                prev_slash = true;
            } else {
                prev_slash = false;
            }
            collapsed.push(ch);
        }

        while collapsed.len() > 1 && collapsed.ends_with('/') && !collapsed.ends_with(":/") {
            collapsed.pop();
        }
        (!collapsed.is_empty()).then_some(collapsed)
    }

    /// Returns `Some(tail)` when `path` equals `prefix` or sits directly beneath
    /// it on a path-separator boundary. `tail` is empty on exact match or starts
    /// with `/`.
    pub fn is_under(path: &str, prefix: &str) -> Option<String> {
        let p = Self::canonical(path)?;
        let mut q = Self::canonical(prefix)?;
        if p == q {
            return Some(String::new());
        }
        if q == "/" {
            // Only match POSIX absolute paths under `/`; reject Windows drive
            // roots (`E:/...`), UNC paths (`//host/...`), and relative paths.
            if p.starts_with('/') && !p.starts_with("//") {
                return Some(p);
            }
            return None;
        }
        if q.ends_with('/') {
            q.pop();
            if q.is_empty() {
                return None;
            }
            if p == q {
                return Some(String::new());
            }
        }
        if p.len() <= q.len() || !p.starts_with(&q) {
            return None;
        }
        if p.as_bytes()[q.len()] != b'/' {
            return None;
        }
        Some(p[q.len()..].to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrefixOverride {
    pub from: String,
    pub to: String,
    pub(crate) from_is_unc: bool,
    pub(crate) to_is_unc: bool,
}

/// Storage backing a server path, independent of the target's existence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageRoute {
    Local,
    CloudDrive {
        cloud_path: String,
        /// Effective server-side root, including subdirectory overrides.
        mount_root: String,
        /// First component of the virtual CD2 path, or "/" for the virtual root.
        drive_key: String,
        read_only: bool,
        is_mounted: bool,
    },
    CloudDriveUnavailable {
        reason: String,
    },
}

impl StorageRoute {
    pub(crate) fn unavailable(reason: impl Into<String>) -> Self {
        Self::CloudDriveUnavailable {
            reason: reason.into(),
        }
    }
}

pub(crate) fn drive_key(cloud_path: &str) -> &str {
    cloud_path.split('/').find(|s| !s.is_empty()).unwrap_or("/")
}

/// Parse multi-line `cd2_prefix=>server_prefix` override rules.
/// Sorted by descending canonical `from` length so the most specific rule wins.
pub fn parse_prefix_overrides(raw: &str) -> Result<Vec<PrefixOverride>, String> {
    let mut rules = Vec::new();
    let mut sources = std::collections::HashSet::new();
    for (index, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let number = index + 1;
        let invalid = || {
            format!(
                "Invalid CloudDrive path mapping on line {number}, expected CD2 path=>server path"
            )
        };
        let (lhs, rhs) = trimmed.split_once("=>").ok_or_else(invalid)?;
        if rhs.contains("=>") {
            return Err(invalid());
        }
        let lhs_trimmed = lhs.trim();
        let rhs_trimmed = rhs.trim();
        let from_is_unc = lhs_trimmed.starts_with(r"\\");
        let to_is_unc = rhs_trimmed.starts_with(r"\\");
        let Some(from) = PathFormat::canonical(lhs_trimmed) else {
            return Err(invalid());
        };
        let Some(to) = PathFormat::canonical(rhs_trimmed) else {
            return Err(invalid());
        };
        if !sources.insert(from.clone()) {
            return Err(format!("Duplicate CloudDrive path prefix on line {number}"));
        }
        rules.push(PrefixOverride {
            from,
            to,
            from_is_unc,
            to_is_unc,
        });
    }
    rules.sort_by(|a, b| {
        b.from
            .len()
            .cmp(&a.from.len())
            .then_with(|| a.from.cmp(&b.from))
    });
    Ok(rules)
}

/// Apply the longest boundary-matching prefix override to `path`.
/// Returns `None` if `path` (or the matched override output) is empty or
/// contains invalid `.`/`..` traversal segments.
pub fn apply_prefix_overrides(path: &str, overrides: &[PrefixOverride]) -> Option<String> {
    let canon = PathFormat::canonical(path)?;
    for rule in overrides {
        if let Some(tail) = PathFormat::is_under(&canon, &rule.from) {
            return join_canonical(&rule.to, &tail);
        }
    }
    Some(canon)
}

/// Join a canonical base path and optional relative/leading-slash tail.
/// Fails closed with `None` if `base` is empty/invalid or if `tail` contains
/// invalid `.`/`..` traversal segments so an invalid base can never silently
/// collapse into a root-relative path.
pub fn join_canonical(base: &str, tail: &str) -> Option<String> {
    let base_canon = PathFormat::canonical(base)?;
    if tail.is_empty() {
        return Some(base_canon);
    }
    let tail_canon = PathFormat::canonical(tail)?;
    if base_canon == "/" {
        return Some(tail_canon);
    }
    if tail_canon == "/" {
        return Some(base_canon);
    }
    let sep = if base_canon.ends_with('/') || tail_canon.starts_with('/') {
        ""
    } else {
        "/"
    };
    PathFormat::canonical(&format!("{base_canon}{sep}{tail_canon}"))
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CloudRenameMapping {
    pub pairs: Vec<(String, String)>,
    pub old_paths: Vec<String>,
    pub new_paths: Vec<String>,
}

/// Shared bidirectional mount-table resolver (longest-prefix match everywhere).
pub struct PathResolver;

struct MountMatch<'a> {
    mount: &'a MountPoint,
    root: String,
    tail: String,
}

impl<'a> MountMatch<'a> {
    fn at_root(raw: &str, mount: &'a MountPoint, root: String) -> Option<Self> {
        let tail = PathFormat::is_under(raw, &root)?;
        Some(Self { mount, root, tail })
    }

    fn cloud_path(&self) -> Option<String> {
        join_canonical(&self.mount.source_dir, &self.tail)
    }
}

// Preserve Windows drive roots and backslash UNC paths. On Unix the OS
// resolves a leading // like /, even though the portable formatter retains
// // for UNC round trips.
fn canonical_write_path(path: &str) -> Option<String> {
    canonical_write_path_with_unc(path, path.starts_with(r"\\"))
}

fn canonical_write_path_with_unc(path: &str, preserve_unc: bool) -> Option<String> {
    let mut root = PathFormat::canonical(path)?;
    if root.contains('\0') || (path.starts_with('\\') && !root.starts_with("//")) {
        return None;
    }
    if cfg!(unix) && !preserve_unc && path.starts_with("//") && root.starts_with("//") {
        root.remove(0);
    }
    if let Some(unc) = root.strip_prefix("//") {
        let (host, share) = unc.split_once('/')?;
        return (!host.is_empty() && !share.is_empty()).then_some(root);
    }
    let drive = matches!(root.as_bytes(), [b'a'..=b'z' | b'A'..=b'Z', b':', b'/', ..]);
    (root.starts_with('/') || drive).then_some(root)
}

fn normalize_write_overrides(
    overrides: &[PrefixOverride],
) -> Result<Vec<PrefixOverride>, &'static str> {
    let mut normalized = Vec::with_capacity(overrides.len());
    let mut seen_from = std::collections::HashSet::with_capacity(overrides.len());
    let mut seen_to = std::collections::HashSet::with_capacity(overrides.len());
    for rule in overrides {
        let from_is_unc = rule.from_is_unc || rule.from.starts_with(r"\\");
        let to_is_unc = rule.to_is_unc || rule.to.starts_with(r"\\");
        let from = canonical_write_path_with_unc(&rule.from, from_is_unc)
            .ok_or("Invalid CloudDrive2 prefix override")?;
        let to = canonical_write_path_with_unc(&rule.to, to_is_unc)
            .ok_or("Invalid CloudDrive2 prefix override")?;
        if !seen_from.insert(from.clone()) || !seen_to.insert(to.clone()) {
            return Err("Ambiguous CloudDrive2 prefix override");
        }
        normalized.push(PrefixOverride {
            from,
            to,
            from_is_unc,
            to_is_unc,
        });
    }
    normalized.sort_by(|a, b| {
        b.from
            .len()
            .cmp(&a.from.len())
            .then_with(|| a.from.cmp(&b.from))
    });
    Ok(normalized)
}

fn write_mount_matches<'a>(
    raw: &str,
    mounts: &'a [MountPoint],
) -> Result<Vec<MountMatch<'a>>, &'static str> {
    let mut matches = Vec::new();
    for mount in mounts {
        // Validate every entry before excluding nonmatches. A malformed
        // nested root could otherwise expose its parent or a local route.
        let root =
            canonical_write_path(&mount.mount_path).ok_or("Invalid CloudDrive2 mount root")?;
        // CD2 can use either separator for its virtual root. A source must
        // still have a single root and no traversal segments.
        if !mount
            .source_dir
            .strip_prefix(['/', '\\'])
            .is_some_and(|tail| {
                !tail.starts_with(['/', '\\'])
                    && !tail.contains('\0')
                    && !PathFormat::has_dot_segment(tail)
            })
        {
            return Err("Invalid CloudDrive2 mount source");
        }
        if let Some(matched) = MountMatch::at_root(raw, mount, root) {
            matches.push(matched);
        }
    }
    Ok(matches)
}

fn override_candidate(
    server: &str,
    rule: &PrefixOverride,
    overrides: &[PrefixOverride],
) -> Option<String> {
    let tail = PathFormat::is_under(server, &rule.to)?;
    let raw = join_canonical(&rule.from, &tail)?;
    (apply_prefix_overrides(&raw, overrides)? == server).then_some(raw)
}

impl PathResolver {
    fn mount_cloud_to_server(
        cloud_path: &str,
        mount: &MountPoint,
        overrides: &[PrefixOverride],
    ) -> Option<String> {
        if !mount.is_mounted || mount.mount_path.is_empty() || mount.source_dir.is_empty() {
            return None;
        }
        let tail = PathFormat::is_under(cloud_path, &mount.source_dir)?;
        let raw_mounted = join_canonical(&mount.mount_path, &tail)?;
        apply_prefix_overrides(&raw_mounted, overrides)
    }

    /// Resolve a media-server path to its CloudDrive virtual path using the
    /// longest matching mounted prefix (supporting both mount-root and
    /// subdirectory `overrides`).
    pub fn server_path_to_cloud_path(
        server_path: &str,
        mounts: &[MountPoint],
        overrides: &[PrefixOverride],
    ) -> Option<String> {
        let canon_server = PathFormat::canonical(server_path)?;

        // Collect candidate un-overridden CD2 mount paths ordered by descending
        // specificity of the matched override target (`rule.to`), plus raw
        // `canon_server` for mounts without an override. Every candidate must
        // round-trip through `apply_prefix_overrides` back to `canon_server`
        // so shadowed raw mount paths never bypass configured overrides.
        let mut candidates: Vec<(usize, String)> = Vec::new();
        for rule in overrides {
            if let Some(cd2_path) = override_candidate(&canon_server, rule, overrides) {
                candidates.push((rule.to.len(), cd2_path));
            }
        }
        candidates.sort_by_key(|a| std::cmp::Reverse(a.0));
        if apply_prefix_overrides(&canon_server, overrides).as_deref()
            == Some(canon_server.as_str())
        {
            candidates.push((0, canon_server.clone()));
        }

        let mut best = None;
        let mut best_rank = None;
        for (override_len, cd2_path) in candidates {
            for matched in mounts.iter().filter_map(|mount| {
                let root = PathFormat::canonical(&mount.mount_path)?;
                MountMatch::at_root(&cd2_path, mount, root)
            }) {
                let rank = (override_len, matched.root.len());
                if matched.mount.is_mounted
                    && best_rank.is_none_or(|prev| rank > prev)
                    && let Some(path) = matched.cloud_path()
                {
                    best = Some(path);
                    best_rank = Some(rank);
                }
            }
        }
        best
    }

    /// For writes, a malformed table blocks classification and a more specific
    /// disabled mount shadows its parent. Playback skips disabled mounts.
    pub fn classify_route(
        server: &str,
        mounts: &[MountPoint],
        overrides: &[PrefixOverride],
    ) -> StorageRoute {
        let Some(server) = canonical_write_path(server) else {
            return StorageRoute::unavailable("Invalid server path");
        };
        let overrides = match normalize_write_overrides(overrides) {
            Ok(rules) => rules,
            Err(reason) => return StorageRoute::unavailable(reason),
        };
        let rule = overrides
            .iter()
            .filter(|r| PathFormat::is_under(&server, &r.to).is_some())
            .max_by_key(|r| r.to.len());
        let raw = match rule {
            Some(rule) => override_candidate(&server, rule, &overrides),
            None => apply_prefix_overrides(&server, &overrides).filter(|raw| raw == &server),
        };
        let Some(raw) = raw else {
            return StorageRoute::unavailable("Server path is shadowed by a CloudDrive2 override");
        };
        let mut matches = match write_mount_matches(&raw, mounts) {
            Ok(matches) => matches,
            Err(reason) => return StorageRoute::unavailable(reason),
        };
        matches.sort_by_key(|m| std::cmp::Reverse(m.root.len()));
        let Some(best) = matches.first() else {
            return if rule.is_some() {
                StorageRoute::unavailable("No CloudDrive2 mount covers the configured override")
            } else {
                StorageRoute::Local
            };
        };
        if matches.get(1).is_some_and(|other| best.root == other.root) {
            return StorageRoute::unavailable("Ambiguous CloudDrive2 mount root");
        }
        let Some(cloud_path) = best
            .cloud_path()
            .filter(|p| p.starts_with('/') && !p.starts_with("//") && !p.contains('\0'))
        else {
            return StorageRoute::unavailable("Invalid CloudDrive2 mount source");
        };
        let mount_root = match rule {
            Some(r) if PathFormat::is_under(&r.from, &best.root).is_some() => r.to.clone(),
            _ => match apply_prefix_overrides(&best.root, &overrides) {
                Some(root) => root,
                None => return StorageRoute::unavailable("Invalid CloudDrive2 mount prefix"),
            },
        };
        let drive_key = drive_key(&cloud_path).to_owned();
        StorageRoute::CloudDrive {
            cloud_path,
            mount_root,
            drive_key,
            read_only: best.mount.read_only,
            is_mounted: best.mount.is_mounted,
        }
    }

    /// Map a CloudDrive virtual path to all matching media-server paths across
    /// active mounts (applying both mount-root and subdirectory `overrides`).
    pub fn cloud_path_to_server_paths(
        cloud_path: &str,
        mounts: &[MountPoint],
        overrides: &[PrefixOverride],
    ) -> Vec<String> {
        let mut out = Vec::new();
        for mount in mounts {
            if let Some(mapped) = Self::mount_cloud_to_server(cloud_path, mount, overrides)
                && !out.contains(&mapped)
            {
                out.push(mapped);
            }
        }
        out
    }

    /// Map a CloudDrive rename `(old_cloud_path -> new_cloud_path)` per mount so
    /// mounts covering both endpoints keep atomic `(old_server, new_server)`
    /// pairs without ever cross-pairing unrelated mounts.
    pub fn cloud_rename_to_server_mapping(
        old_cloud_path: &str,
        new_cloud_path: &str,
        mounts: &[MountPoint],
        overrides: &[PrefixOverride],
    ) -> CloudRenameMapping {
        let mut mapping = CloudRenameMapping::default();
        for mount in mounts {
            let old_mapped = Self::mount_cloud_to_server(old_cloud_path, mount, overrides);
            let new_mapped = Self::mount_cloud_to_server(new_cloud_path, mount, overrides);
            if let Some(ref old_p) = old_mapped
                && !mapping.old_paths.contains(old_p)
            {
                mapping.old_paths.push(old_p.clone());
            }
            if let Some(ref new_p) = new_mapped
                && !mapping.new_paths.contains(new_p)
            {
                mapping.new_paths.push(new_p.clone());
            }
            if let (Some(old_p), Some(new_p)) = (old_mapped, new_mapped) {
                let pair = (old_p, new_p);
                if !mapping.pairs.contains(&pair) {
                    mapping.pairs.push(pair);
                }
            }
        }
        mapping
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mount(mount_path: &str, source_dir: &str, is_mounted: bool) -> MountPoint {
        MountPoint {
            mount_path: mount_path.into(),
            source_dir: source_dir.into(),
            local_mount: true,
            read_only: false,
            is_mounted,
        }
    }

    #[test]
    fn classification_retains_nested_unmounted_mount_and_subdirectory_override() {
        let mounts = [
            mount("/cd", "/", true),
            mount("/cd/115/old", "/other/base", false),
        ];
        let rules = parse_prefix_overrides("/cd=>/media\n/cd/115=>/movies").unwrap();
        assert_eq!(
            PathResolver::classify_route("/movies/old/new.mkv", &mounts, &rules),
            StorageRoute::CloudDrive {
                cloud_path: "/other/base/new.mkv".into(),
                mount_root: "/movies/old".into(),
                drive_key: "other".into(),
                read_only: false,
                is_mounted: false,
            }
        );
        assert_eq!(
            PathResolver::classify_route("/movies/new.mkv", &mounts, &rules),
            StorageRoute::CloudDrive {
                cloud_path: "/115/new.mkv".into(),
                mount_root: "/movies".into(),
                drive_key: "115".into(),
                read_only: false,
                is_mounted: true,
            }
        );
        assert_eq!(
            PathResolver::classify_route("/movies2/new.mkv", &mounts, &rules),
            StorageRoute::Local
        );
        for path in ["/media/115/new.mkv", "/cd/115/new.mkv", "/movies/../local"] {
            assert!(matches!(
                PathResolver::classify_route(path, &mounts, &rules),
                StorageRoute::CloudDriveUnavailable { .. }
            ));
        }
    }

    #[test]
    fn broken_or_conflicting_mapping_never_authorizes_a_write() {
        let rules = parse_prefix_overrides("/cd=>/media").unwrap();
        for mounts in [
            vec![],
            vec![mount("/cd", "/", true), mount("/cd/nested", "", true)],
            vec![mount("/cd", "/one", true), mount("/cd", "/two", true)],
        ] {
            assert!(matches!(
                PathResolver::classify_route("/media/nested/a", &mounts, &rules),
                StorageRoute::CloudDriveUnavailable { .. }
            ));
        }
        let rules = parse_prefix_overrides("/cd=>/media\n/offline=>/media/nested").unwrap();
        assert!(matches!(
            PathResolver::classify_route("/media/nested/a", &[mount("/cd", "/", true)], &rules),
            StorageRoute::CloudDriveUnavailable { .. }
        ));
    }

    #[test]
    fn malformed_mount_entries_block_local_and_parent_fallback() {
        for invalid in [
            mount("", "/drive", true),
            mount("/cd/nested/..", "/drive", false),
            mount("/cd/./nested", "/drive", true),
            mount("/cd/nested\0", "/drive", true),
            mount("relative", "/drive", true),
            mount(r"\\server", "/drive", true),
            mount(r"\\", "/drive", true),
            mount("/cd/nested", "/drive/../bad", true),
            mount("/cd/nested", "/drive\0", true),
            mount("/cd/nested", "//drive/a", true),
            mount("/cd/nested", "relative", true),
            mount("/cd/nested", "", true),
        ] {
            let mounts = [mount("/cd", "/parent", true), invalid];
            for path in ["/local/a", "/cd/nested/a"] {
                assert!(
                    matches!(
                        PathResolver::classify_route(path, &mounts, &[]),
                        StorageRoute::CloudDriveUnavailable { .. }
                    ),
                    "{path} with {mounts:?}"
                );
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn duplicate_leading_slashes_cannot_bypass_unix_mounts() -> Result<(), String> {
        let rules = parse_prefix_overrides("/cd=>/media")?;
        let mounts = [mount("/cd", "/drive", true)];
        for path in ["//media/new.mkv", "///media/new.mkv"] {
            assert_eq!(
                PathResolver::classify_route(path, &mounts, &rules),
                PathResolver::classify_route("/media/new.mkv", &mounts, &rules)
            );
            assert!(matches!(
                PathResolver::classify_route(path, &[], &rules),
                StorageRoute::CloudDriveUnavailable { .. }
            ));
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn double_leading_slash_override_targets_normalize_consistently_for_writes()
    -> Result<(), String> {
        let rules = parse_prefix_overrides("/cd=>//media")?;
        let mounts = [mount("/cd", "/drive", true)];
        for path in ["/media/new.mkv", "//media/new.mkv", "///media/new.mkv"] {
            assert_eq!(
                PathResolver::classify_route(path, &mounts, &rules),
                StorageRoute::CloudDrive {
                    cloud_path: "/drive/new.mkv".into(),
                    mount_root: "/media".into(),
                    drive_key: "drive".into(),
                    read_only: false,
                    is_mounted: true,
                }
            );
            assert!(matches!(
                PathResolver::classify_route(path, &[], &rules),
                StorageRoute::CloudDriveUnavailable { .. }
            ));
        }

        // Duplicate or invalid normalized override rules must fail closed instead of falling back to Local.
        for bad_rules in [
            parse_prefix_overrides("/cd1=>/media\n/cd2=>//media")?,
            parse_prefix_overrides("/cd=>/media\n//cd=>/movies")?,
            vec![PrefixOverride {
                from: "relative".into(),
                to: "/media".into(),
                from_is_unc: false,
                to_is_unc: false,
            }],
        ] {
            for path in ["/media/new.mkv", "//media/new.mkv", "/local/new.mkv"] {
                assert!(
                    matches!(
                        PathResolver::classify_route(path, &mounts, &bad_rules),
                        StorageRoute::CloudDriveUnavailable { .. }
                    ),
                    "{path} with {bad_rules:?}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn classification_preserves_windows_drive_and_unc_mounts() {
        for root in [r"\\server\share", r"E:\"] {
            let mounts = [mount(root, r"\drive", true)];
            assert!(matches!(
                PathResolver::classify_route(&format!(r"{root}\new.mkv"), &mounts, &[]),
                StorageRoute::CloudDrive { cloud_path, .. } if cloud_path == "/drive/new.mkv"
            ));
        }
    }

    #[test]
    fn classification_preserves_unc_override_targets_without_falling_back_to_local()
    -> Result<(), String> {
        let rules = parse_prefix_overrides(r"/cd=>\\nas\share")?;
        let mounts = [mount("/cd", "/drive", true)];
        assert_eq!(
            PathResolver::classify_route(r"\\nas\share\new.mkv", &mounts, &rules),
            StorageRoute::CloudDrive {
                cloud_path: "/drive/new.mkv".into(),
                mount_root: "//nas/share".into(),
                drive_key: "drive".into(),
                read_only: false,
                is_mounted: true,
            }
        );
        assert!(matches!(
            PathResolver::classify_route(r"\\nas\share\new.mkv", &[], &rules),
            StorageRoute::CloudDriveUnavailable { .. }
        ));
        Ok(())
    }

    #[test]
    fn backslash_cloud_root_routes_to_an_absolute_virtual_path() {
        let mounts = [mount("/cd", r"\", true)];
        assert!(matches!(
            PathResolver::classify_route("/cd/drive/new.mkv", &mounts, &[]),
            StorageRoute::CloudDrive { cloud_path, .. } if cloud_path == "/drive/new.mkv"
        ));
    }

    #[test]
    fn canonical_handles_posix_windows_unc_and_trailing_slashes() {
        assert_eq!(PathFormat::canonical(""), None);
        assert_eq!(PathFormat::canonical("/"), Some("/".into()));
        assert_eq!(
            PathFormat::canonical("/CloudNAS//115///Movies/"),
            Some("/CloudNAS/115/Movies".into())
        );
        assert_eq!(PathFormat::canonical(r"E:\"), Some("E:/".into()));
        assert_eq!(
            PathFormat::canonical(r"E:\123云盘\Movies\"),
            Some("E:/123云盘/Movies".into())
        );
        assert_eq!(
            PathFormat::canonical(r"\\nas\share\Movies\"),
            Some("//nas/share/Movies".into())
        );
    }

    #[test]
    fn is_under_enforces_directory_boundary_and_drive_roots() {
        assert_eq!(
            PathFormat::is_under("/mnt/media/Movies/a.mkv", "/mnt/media"),
            Some("/Movies/a.mkv".into())
        );
        assert_eq!(
            PathFormat::is_under("/mnt/media", "/mnt/media"),
            Some(String::new())
        );
        // Must NOT swallow sibling prefix!
        assert_eq!(
            PathFormat::is_under("/mnt/mediaserver/a.mkv", "/mnt/media"),
            None
        );
        // Windows drive root
        assert_eq!(
            PathFormat::is_under(r"E:\123云盘\Movies\a.mkv", r"E:\"),
            Some("/123云盘/Movies/a.mkv".into())
        );
        assert_eq!(PathFormat::is_under(r"E:\", r"E:\"), Some(String::new()));
        // POSIX root
        assert_eq!(
            PathFormat::is_under("/115/Movies", "/"),
            Some("/115/Movies".into())
        );
    }

    #[test]
    fn prefix_overrides_reject_invalid_lines_and_duplicate_sources() -> Result<(), String> {
        let valid = "# maps\n\n/CloudNAS=>/media";
        assert_eq!(parse_prefix_overrides(valid)?.len(), 1);
        for line in [
            "bad",
            "=>/media",
            "/src=>",
            "/src=>/dst=>/other",
            "/CloudNAS/=>/other",
        ] {
            let result = parse_prefix_overrides(&format!("{valid}\n{line}"));
            assert!(matches!(result, Err(ref error) if error.contains("line 4")));
        }
        Ok(())
    }

    #[test]
    fn prefix_overrides_use_longest_match_and_directory_boundary() -> Result<(), String> {
        // Shorter rule listed first MUST NOT shadow more specific nested rule.
        let rules = parse_prefix_overrides("/mnt/cd=>/media\n/mnt/cd/115=>/media/fast115\n")?;
        assert_eq!(
            apply_prefix_overrides("/mnt/cd/115/Movies/a.mkv", &rules),
            Some("/media/fast115/Movies/a.mkv".into())
        );
        // Must NOT corrupt `/mnt/cd2/Movies` into `/media2/Movies`!
        assert_eq!(
            apply_prefix_overrides("/mnt/cd2/Movies/a.mkv", &rules),
            Some("/mnt/cd2/Movies/a.mkv".into())
        );
        assert_eq!(
            apply_prefix_overrides("/mnt/cd/Movies/a.mkv", &rules),
            Some("/media/Movies/a.mkv".into())
        );
        assert_eq!(
            apply_prefix_overrides("/mnt/cd", &rules),
            Some("/media".into())
        );
        assert_eq!(apply_prefix_overrides("/mnt/cd/../etc", &rules), None);
        Ok(())
    }

    #[test]
    fn server_to_cloud_picks_longest_matching_nested_mount() -> Result<(), String> {
        let mounts = vec![
            mount("/CloudNAS", "/", true),
            mount("/CloudNAS/115", "/115open/Media", true),
            mount("/CloudNAS/disabled", "/disabled", false),
        ];
        let overrides = parse_prefix_overrides("/CloudNAS=>/media")?;

        // Nested mount wins even though `/CloudNAS` appeared first!
        assert_eq!(
            PathResolver::server_path_to_cloud_path("/media/115/Movies/a.mkv", &mounts, &overrides),
            Some("/115open/Media/Movies/a.mkv".into())
        );
        // Root mount handles other paths
        assert_eq!(
            PathResolver::server_path_to_cloud_path("/media/ali/Show/e1.mkv", &mounts, &overrides),
            Some("/ali/Show/e1.mkv".into())
        );
        // Exact mount root resolves to source_dir (or "/")
        assert_eq!(
            PathResolver::server_path_to_cloud_path("/media", &mounts, &overrides),
            Some("/".into())
        );
        // Unmounted entry is ignored
        assert_eq!(
            PathResolver::server_path_to_cloud_path("/media/disabled/a.mkv", &mounts, &overrides),
            Some("/disabled/a.mkv".into()) // falls through to mounted `/`
        );
        Ok(())
    }

    #[test]
    fn cloud_to_server_maps_all_matching_mounted_paths() -> Result<(), String> {
        let mounts = vec![
            mount("/CloudNAS", "/", true),
            mount("/mnt/movies", "/115/Movies", true),
            mount("/mnt/unmounted", "/115/Movies", false),
        ];
        let overrides = parse_prefix_overrides("/CloudNAS=>/volume1/CloudNAS")?;

        let paths = PathResolver::cloud_path_to_server_paths(
            "/115/Movies/Inception (2010)/Inception.mkv",
            &mounts,
            &overrides,
        );
        assert_eq!(
            paths,
            vec![
                "/volume1/CloudNAS/115/Movies/Inception (2010)/Inception.mkv",
                "/mnt/movies/Inception (2010)/Inception.mkv",
            ]
        );
        Ok(())
    }

    #[test]
    fn canonical_and_is_under_handle_triple_slash_and_non_posix_paths_safely() {
        assert_eq!(
            PathFormat::canonical("///CloudNAS/115"),
            Some("/CloudNAS/115".into())
        );
        assert_eq!(
            PathFormat::canonical(r"\\\nas\share\Movies\"),
            Some("//nas/share/Movies".into())
        );
        assert_eq!(PathFormat::is_under("E:/Movies/a.mkv", "/"), None);
        assert_eq!(PathFormat::is_under("//nas/share/a.mkv", "/"), None);
        assert_eq!(PathFormat::is_under("foo/bar", "/"), None);
    }

    #[test]
    fn subdirectory_prefix_overrides_work_bidirectionally_under_root_mount() -> Result<(), String> {
        let mounts = vec![mount("/CloudNAS", "/", true)];
        let overrides = parse_prefix_overrides("/CloudNAS/115=>/media/115")?;
        assert_eq!(
            PathResolver::cloud_path_to_server_paths("/115/Movies/a.mkv", &mounts, &overrides),
            vec!["/media/115/Movies/a.mkv"]
        );
        assert_eq!(
            PathResolver::server_path_to_cloud_path("/media/115/Movies/a.mkv", &mounts, &overrides),
            Some("/115/Movies/a.mkv".into())
        );

        let nested_mounts = vec![mount("/mnt/cd", "/", true)];
        let nested_overrides =
            parse_prefix_overrides("/mnt/cd=>/media\n/mnt/cd/115=>/media/fast115\n")?;
        assert_eq!(
            PathResolver::cloud_path_to_server_paths(
                "/115/Movies/a.mkv",
                &nested_mounts,
                &nested_overrides,
            ),
            vec!["/media/fast115/Movies/a.mkv"]
        );
        assert_eq!(
            PathResolver::server_path_to_cloud_path(
                "/media/fast115/Movies/a.mkv",
                &nested_mounts,
                &nested_overrides,
            ),
            Some("/115/Movies/a.mkv".into())
        );
        Ok(())
    }

    #[test]
    fn cloud_rename_to_server_mapping_pairs_same_mount_only() {
        let mounts = vec![
            mount("/media/m1", "/115/inbox", true),
            mount("/media/m2", "/115/archive", true),
            mount("/media/all", "/115", true),
        ];

        // Cross-mount move: `/115/inbox/a.mkv` -> `/115/archive/a.mkv`.
        // `m1` only sees old, `m2` only sees new, `all` sees both!
        // `old_paths` and `new_paths` both have length 2, so naive zipping would
        // mispair `/media/m1/a.mkv -> /media/m2/a.mkv`. Per-mount pairing must
        // only pair `/media/all/inbox/a.mkv -> /media/all/archive/a.mkv`.
        let mapped = PathResolver::cloud_rename_to_server_mapping(
            "/115/inbox/a.mkv",
            "/115/archive/a.mkv",
            &mounts,
            &[],
        );
        assert_eq!(
            mapped.pairs,
            vec![(
                "/media/all/inbox/a.mkv".to_string(),
                "/media/all/archive/a.mkv".to_string()
            )]
        );
        assert_eq!(
            mapped.old_paths,
            vec![
                "/media/m1/a.mkv".to_string(),
                "/media/all/inbox/a.mkv".to_string()
            ]
        );
        assert_eq!(
            mapped.new_paths,
            vec![
                "/media/m2/a.mkv".to_string(),
                "/media/all/archive/a.mkv".to_string()
            ]
        );
    }

    #[test]
    fn path_format_and_resolver_fail_closed_on_dot_traversal_segments() {
        let mounts = vec![mount("/CloudNAS", "/115/Movies", true)];
        let overrides = parse_prefix_overrides("/CloudNAS=>/media").unwrap();

        for bad in [
            ".",
            "..",
            "/media/../etc/passwd",
            "/media/./movie.mkv",
            "/media/sub/..",
            r"E:\Movies\..\secret.mkv",
            r"\\nas\share\..\secret.mkv",
            r"\CloudNAS\115\.\movie.mkv",
        ] {
            assert!(PathFormat::has_dot_segment(bad), "{bad}");
            assert_eq!(PathFormat::canonical(bad), None, "{bad}");
            assert_eq!(PathFormat::is_under(bad, "/media"), None, "{bad}");
            assert_eq!(
                PathResolver::server_path_to_cloud_path(bad, &mounts, &overrides),
                None,
                "{bad}"
            );
        }

        // Invalid or empty base in join_canonical MUST return None instead of
        // silently collapsing into a valid root-relative path like "/Movies".
        assert_eq!(join_canonical("/cloud/../bad", "/Movies"), None);
        assert_eq!(join_canonical("", "/Movies"), None);
        assert_eq!(join_canonical("/cloud/.", "/Movies"), None);
        assert_eq!(join_canonical("/cloud", "/Movies/../etc"), None);
        assert_eq!(
            join_canonical("/cloud", "/Movies"),
            Some("/cloud/Movies".into())
        );
        assert_eq!(join_canonical("/", "/Movies"), Some("/Movies".into()));
        assert_eq!(join_canonical("/cloud", ""), Some("/cloud".into()));

        // Malformed mount entries fail closed instead of re-rooting paths.
        let bad_mounts = vec![
            mount("/CloudNAS/../evil", "/115/Movies", true),
            mount("/CloudNAS", "/115/../evil", true),
        ];
        assert!(
            PathResolver::cloud_path_to_server_paths("/115/Movies/a.mkv", &bad_mounts, &overrides)
                .is_empty()
        );
        assert_eq!(
            PathResolver::server_path_to_cloud_path("/media/a.mkv", &bad_mounts, &overrides),
            None
        );

        // Legitimate filenames containing dots (hidden files, double-dots in names) remain allowed.
        for ok in [
            "/media/.hidden/movie.mkv",
            "/media/..strange/movie..v2.mkv",
            r"E:\123云盘\Movie.2024.mkv",
            r"\\nas\share\Show.S01E01.mkv",
        ] {
            assert!(!PathFormat::has_dot_segment(ok), "{ok}");
            assert!(PathFormat::canonical(ok).is_some(), "{ok}");
        }
        assert!(parse_prefix_overrides("/CloudNAS/../etc=>/media").is_err());
        assert!(parse_prefix_overrides("/CloudNAS=>/media/../etc").is_err());
    }
}
