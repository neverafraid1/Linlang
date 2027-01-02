use std::path::PathBuf;

use emby_core::library_options::default_library_options;
use emby_db::repo::items::MigrationSeasonTarget;

use super::*;
use crate::library_helpers::{options_with_path_infos, stored_path_info, updated_library_options};

mod hierarchy;
mod media_info;
mod metadata;

pub(super) use hierarchy::*;
pub(super) use media_info::*;
pub(super) use metadata::*;

// These are read-only probes. The blocking owner holds both permits until
// the syscall returns, even if the request times out or is cancelled.
pub(super) async fn mount_probe<T: Send + 'static>(
    root: &Path,
    read: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T> {
    use emby_core::concurrency::KeyedAsyncLocks;
    use std::io::{Error, ErrorKind};
    static ROOTS: LazyLock<KeyedAsyncLocks<PathBuf>> =
        LazyLock::new(|| KeyedAsyncLocks::with_prune_threshold(256));
    static PROBES: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(16)));
    let busy = || {
        Error::new(
            ErrorKind::WouldBlock,
            "Migration mount probe already in flight",
        )
    };
    let root_guard = ROOTS.try_lock_owned(root.to_owned()).ok_or_else(busy)?;
    let permit = PROBES.clone().try_acquire_owned().map_err(|_| busy())?;
    let owner = tokio::task::spawn_blocking(move || {
        let _ownership = (root_guard, permit);
        read()
    });
    tokio::time::timeout(emby_library::mount::MOUNT_PROBE_TIMEOUT, owner)
        .await
        .map_err(|_| Error::new(ErrorKind::TimedOut, "Migration mount probe timed out"))?
        .map_err(Error::other)?
}

// runtime-guard: allow-blocking(spawn_blocking-migration-mount-probe)
fn stat_file(path: &Path) -> std::io::Result<std::fs::Metadata> {
    std::fs::metadata(path)
}

pub(super) async fn probe_metadata(path: &Path) -> std::io::Result<std::fs::Metadata> {
    let owned = path.to_owned();
    mount_probe(path, move || stat_file(&owned)).await
}

// runtime-guard: allow-blocking(spawn_blocking-migration-file-reader)
pub(super) fn read_regular_file(path: &Path, max: u64) -> std::io::Result<Vec<u8>> {
    use std::io::{Error, ErrorKind, Read};
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > max {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "Invalid migration file type or size",
        ));
    }
    let mut bytes = Vec::new();
    file.take(max + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "Oversized migration file",
        ));
    }
    Ok(bytes)
}

// Check from the filesystem root on every probe. A previous directory
// listing says nothing about a component replaced since the last item.
// runtime-guard: allow-blocking(spawn_blocking-migration-directory-check)
pub(super) fn real_directory(path: &Path) -> std::io::Result<bool> {
    if !path.is_absolute() {
        return Ok(false);
    }
    let mut dir = PathBuf::new();
    for part in path.components() {
        if matches!(part, std::path::Component::ParentDir) {
            return Ok(false);
        }
        dir.push(part);
        if !std::fs::symlink_metadata(&dir)?.is_dir() {
            return Ok(false);
        }
    }
    Ok(true)
}

// runtime-guard: allow-blocking(spawn_blocking-migration-file-probe)
fn media_file_present(file: &Path) -> std::io::Result<bool> {
    let Some(parent) = file.parent() else {
        return Ok(false);
    };
    // Follow a symlink only at the leaf, and only to a regular file.
    Ok(real_directory(parent)? && stat_file(file)?.is_file())
}

pub(super) async fn probe_media_file(path: &Path, roots: &[PathBuf]) -> std::io::Result<bool> {
    if !path_is_within_roots(path, roots) {
        return Ok(false);
    }
    let Some(root) = emby_library::mount::containing_library_root(roots, path) else {
        return Ok(false);
    };
    let file = path.to_owned();
    let result = mount_probe(root, move || media_file_present(&file)).await;
    match result {
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(false)
        }
        other => other,
    }
}

pub fn path_is_within_roots(path: &Path, allowed_roots: &[PathBuf]) -> bool {
    if !path.is_absolute()
        || path
            .components()
            .any(|component| matches!(component, std::path::Component::ParentDir))
    {
        return false;
    }
    allowed_roots
        .iter()
        .any(|root| path != root && path.starts_with(root))
}

/// Strict variant for migration pagination endpoints: requires either a JSON
/// array or an object containing an `"Items"` array so malformed/error payloads
/// are never silently treated as empty lists.
pub fn strict_value_items<'a>(value: &'a Value, operation: &str) -> AppResult<&'a [Value]> {
    value
        .as_array()
        .or_else(|| value.get("Items").and_then(Value::as_array))
        .map(Vec::as_slice)
        .ok_or_else(|| {
            AppError::BadGateway(format!(
                "源 Emby {operation} 响应缺少 Items 数组，请确认源服务器接口正常"
            ))
        })
}

pub(super) fn string_field(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

pub(super) fn take_field(value: &mut Value, key: &str) -> Option<Value> {
    value.as_object_mut()?.remove(key)
}

pub(super) fn take_string_field(value: &mut Value, key: &str) -> Option<String> {
    let raw = match value.as_object_mut()?.get_mut(key)? {
        Value::String(s) => std::mem::take(s),
        _ => return None,
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.len() == raw.len() {
        return Some(raw);
    }
    Some(trimmed.to_owned())
}

pub(super) fn usize_field(value: &Value, key: &str) -> Option<usize> {
    value
        .get(key)
        .and_then(|value| value.as_u64().or_else(|| value.as_str()?.parse().ok()))
        .and_then(|value| usize::try_from(value).ok())
}

pub fn source_library(value: &Value) -> Option<SourceLibrary> {
    let id = string_field(value, "Id")?;
    for key in ["ItemId", "Guid", "PrimaryImageItemId"] {
        if value.get(key).is_some_and(|v| !v.is_null()) && string_field(value, key).is_none() {
            return None;
        }
    }
    if let Some(locations) = value.get("Locations").filter(|v| !v.is_null())
        && !locations.as_array()?.iter().all(Value::is_string)
    {
        return None;
    }
    let item_id = string_field(value, "ItemId").unwrap_or_else(|| id.clone());
    let collection_type = string_field(value, "CollectionType")
        .unwrap_or_else(|| "mixed".into())
        .to_ascii_lowercase();
    Some(SourceLibrary {
        id,
        guid: string_field(value, "Guid"),
        item_id,
        primary_image_item_id: string_field(value, "PrimaryImageItemId"),
        primary_image_tag: string_field(value, "PrimaryImageTag").or_else(|| {
            value
                .get("ImageTags")
                .and_then(|tags| string_field(tags, "Primary"))
        }),
        primary_image_data_url: None,
        name: string_field(value, "Name").unwrap_or_else(|| "Emby 媒体库".into()),
        collection_type: collection_type.clone(),
        locations: value
            .get("Locations")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        missing_locations: Vec::new(),
        library_options: value
            .get("LibraryOptions")
            .filter(|v| !v.is_null())
            .cloned()
            .unwrap_or_else(|| json!({})),
        supported: matches!(collection_type.as_str(), "movies" | "tvshows" | "boxsets"),
    })
}

pub(super) fn source_user(value: &Value) -> Option<SourceUser> {
    Some(SourceUser {
        id: string_field(value, "Id")?,
        name: string_field(value, "Name")?,
        has_password: value
            .get("HasPassword")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        primary_image_tag: string_field(value, "PrimaryImageTag").or_else(|| {
            value
                .get("ImageTags")
                .and_then(|tags| string_field(tags, "Primary"))
        }),
        policy: value
            .get("Policy")
            .filter(|v| !v.is_null())
            .cloned()
            .unwrap_or_else(|| json!({})),
        configuration: value
            .get("Configuration")
            .filter(|v| !v.is_null())
            .cloned()
            .unwrap_or_else(|| json!({})),
    })
}

pub fn select_libraries<'a>(
    preview: &'a MigrationPreview,
    request: &MigrationRequest,
) -> Vec<&'a SourceLibrary> {
    let selected: HashSet<&str> = request.library_ids.iter().map(String::as_str).collect();
    preview
        .libraries
        .iter()
        .filter(|library| {
            library.supported
                && (request.import_all_libraries || selected.contains(library.id.as_str()))
        })
        .collect()
}

pub fn select_users<'a>(
    preview: &'a MigrationPreview,
    request: &MigrationRequest,
) -> Vec<&'a SourceUser> {
    let selected: HashSet<&str> = request.user_ids.iter().map(|id| id.trim()).collect();
    preview
        .users
        .iter()
        .filter(|user| request.import_all_users || selected.contains(user.id.as_str()))
        .collect()
}

pub fn validate_selection(
    preview: &MigrationPreview,
    request: &MigrationRequest,
    libraries: &[&SourceLibrary],
    users: &[&SourceUser],
) -> AppResult<()> {
    if !request.import_all_libraries {
        let known: HashSet<&str> = preview
            .libraries
            .iter()
            .map(|item| item.id.as_str())
            .collect();
        if request
            .library_ids
            .iter()
            .any(|id| !known.contains(id.as_str()))
        {
            return Err(AppError::ValidationError(
                "A selected source library no longer exists".into(),
            ));
        }
        if request.library_ids.iter().any(|id| {
            preview
                .libraries
                .iter()
                .find(|item| item.id == *id)
                .is_some_and(|item| !item.supported)
        }) {
            return Err(AppError::ValidationError(
                "Only movie, TV, and collection libraries are currently supported".into(),
            ));
        }
    }
    let known: HashSet<&str> = preview.users.iter().map(|item| item.id.as_str()).collect();
    if request
        .user_mappings
        .iter()
        .any(|mapping| !known.contains(mapping.source_user_id.trim()))
    {
        return Err(AppError::ValidationError(
            "UserMappings references an unknown source user".into(),
        ));
    }
    if !request.import_all_users && request.user_ids.iter().any(|id| !known.contains(id.trim())) {
        return Err(AppError::ValidationError(
            "A selected source user no longer exists".into(),
        ));
    }
    if libraries.is_empty() && users.is_empty() {
        return Err(AppError::ValidationError(
            "No supported library or user was selected".into(),
        ));
    }
    Ok(())
}

pub fn validate_path_mappings(mut mappings: Vec<PathMapping>) -> AppResult<Vec<PathMapping>> {
    for mapping in &mut mappings {
        let from = mapping.from.trim();
        mapping.from = if matches!(from, "/" | "\\") {
            from.to_owned()
        } else {
            from.trim_end_matches(['/', '\\']).to_owned()
        };
        let to = mapping.to.trim();
        mapping.to = if to == "/" {
            to.to_owned()
        } else {
            to.trim_end_matches('/').to_owned()
        };
        if mapping.from.is_empty() || mapping.to.is_empty() {
            return Err(AppError::ValidationError(
                "PathMappings values must not be empty".into(),
            ));
        }
        if !Path::new(&mapping.to).is_absolute()
            || Path::new(&mapping.to)
                .components()
                .any(|part| part == std::path::Component::ParentDir)
        {
            return Err(AppError::ValidationError(
                "PathMappings.To must be an absolute Linlang path".into(),
            ));
        }
    }
    let mut seen_from: HashMap<String, String> = HashMap::new();
    for mapping in &mappings {
        let key = mapping.from.to_ascii_lowercase();
        if let Some(prev_to) = seen_from.get(&key)
            && prev_to != &mapping.to
        {
            return Err(AppError::ValidationError(format!(
                "Conflicting PathMappings for source prefix '{}': '{}' vs '{}'",
                mapping.from, prev_to, mapping.to
            )));
        }
        seen_from.insert(key, mapping.to.clone());
    }
    mappings.sort_by_key(|mapping| std::cmp::Reverse(mapping.from.len()));
    Ok(mappings)
}

pub fn remap_path(source: &str, mappings: &[PathMapping]) -> String {
    for mapping in mappings {
        if let Some(remainder) = path_mapping_remainder(source, &mapping.from) {
            if remainder.is_empty() {
                return mapping.to.clone();
            }
            return format!(
                "{}/{}",
                mapping.to.trim_end_matches('/'),
                remainder.trim_start_matches(['/', '\\']).replace('\\', "/")
            );
        }
    }
    source.to_owned()
}

pub(super) fn path_mapping_remainder<'a>(source: &'a str, prefix: &str) -> Option<&'a str> {
    let prefix_len = prefix.len();
    if source.len() < prefix_len
        || !source
            .get(..prefix_len)
            .is_some_and(|candidate| candidate.eq_ignore_ascii_case(prefix))
    {
        return None;
    }
    let remainder = source.get(prefix_len..)?;
    (remainder.is_empty() || prefix.ends_with(['/', '\\']) || remainder.starts_with(['/', '\\']))
        .then_some(remainder)
}

pub fn imported_library_options(
    source: &SourceLibrary,
    paths: &[String],
    server_id: &str,
) -> Value {
    let supported = default_library_options(&source.collection_type);
    let mut filtered = Map::new();
    if let (Some(source_options), Some(supported_options)) =
        (source.library_options.as_object(), supported.as_object())
    {
        for (key, value) in source_options {
            if supported_options.contains_key(key)
                && !matches!(
                    key.as_str(),
                    "LinlangMountSentinelFile" | "LinlangAllowMassDelete"
                )
            {
                filtered.insert(key.clone(), value.clone());
            }
        }
    }
    let mut options = updated_library_options(&Value::Object(filtered), &source.collection_type);
    let path_infos = paths
        .iter()
        .map(|path| stored_path_info(path, None))
        .collect();
    options = options_with_path_infos(&options, path_infos);
    if let Some(options) = options.as_object_mut() {
        options.insert(
            "LinlangEmbyImport".into(),
            json!({
                "ServerId": server_id,
                "LibraryId": source.id,
                "LibraryGuid": source.guid,
                "ItemId": source.item_id,
            }),
        );
    }
    options
}

fn find_existing_library_for_import<'a>(
    existing_libraries: &'a [emby_db::models::LibraryRow],
    source: &SourceLibrary,
    path_value: &Value,
    server_id: &str,
) -> Option<&'a emby_db::models::LibraryRow> {
    if let Some(matched) = existing_libraries.iter().find(|library| {
        if library.is_virtual() {
            return false;
        }
        let marker = library.options.get("LinlangEmbyImport");
        marker
            .and_then(|value| value.get("ServerId"))
            .and_then(Value::as_str)
            == Some(server_id)
            && marker
                .and_then(|value| value.get("LibraryId"))
                .and_then(Value::as_str)
                .is_some_and(|lib_id| {
                    lib_id == source.id
                        || normalize_source_library_key(lib_id)
                            == normalize_source_library_key(&source.id)
                })
    }) {
        return Some(matched);
    }

    existing_libraries.iter().find(|library| {
        !library.is_virtual()
            && !emby_db::repo::libraries::is_system_boxsets_library(library)
            && library.options.get("LinlangEmbyImport").is_none()
            && library.r#type == source.collection_type
            && library.paths == *path_value
    })
}

fn merge_import_options(
    row: &emby_db::models::LibraryRow,
    paths: &[String],
    incoming: &Value,
    supplied: &Value,
) -> AppResult<Value> {
    use crate::library_helpers::{library_paths, stored_path_infos};
    emby_library::mount::LibraryDeletePolicy::parse(&row.options, &row.paths)
        .map_err(|err| AppError::ValidationError(err.to_string()))?;
    crate::enhancements::validate_library_enhancements(&row.options)?;
    let original = library_paths(row)?;
    let infos = stored_path_infos(&original, &row.options)
        .ok_or_else(|| AppError::ValidationError("Invalid stored PathInfos".into()))?;
    let original_len = original.len();
    let mut by_path: HashMap<_, _> = original.into_iter().zip(infos).collect();
    if by_path.len() != original_len || paths.iter().collect::<HashSet<_>>().len() != paths.len() {
        return Err(AppError::ValidationError("Duplicate library roots".into()));
    }
    let descriptors = paths
        .iter()
        .map(|path| {
            by_path
                .remove(path)
                .unwrap_or_else(|| stored_path_info(path, None))
        })
        .collect();
    if !by_path.is_empty() {
        return Err(AppError::Conflict(
            "Remove old library roots explicitly before re-import".into(),
        ));
    }
    let mut merged = options_with_path_infos(incoming, descriptors);
    for (key, value) in row
        .options
        .as_object()
        .ok_or_else(|| AppError::ValidationError("Invalid stored options".into()))?
    {
        if matches!(key.as_str(), "LinlangEmbyImport" | "PathInfos") {
            continue;
        }
        // An omitted source preference is not a request to reset a local
        // setting to the defaults used for a newly created library.
        if supplied.get(key).is_none()
            || merged.get(key).is_none()
            || key.starts_with("Linlang")
            || matches!(
                key.as_str(),
                "EnableMarkerDetection"
                    | "EnableMarkerDetectionDuringLibraryScan"
                    | "IntroDetectionFingerprintLength"
                    | "EnableChapterImageExtraction"
                    | "ExtractChapterImagesDuringLibraryScan"
                    | "ThumbnailImagesIntervalSeconds"
            )
        {
            merged[key] = value.clone();
        }
    }
    crate::enhancements::validate_library_enhancements(&merged)?;
    emby_library::mount::LibraryDeletePolicy::parse(&merged, &json!(paths))
        .map_err(|err| AppError::ValidationError(err.to_string()))?;
    Ok(merged)
}

fn claim_library(
    state: &MigrationService,
    id: i64,
) -> AppResult<crate::runtime::LibraryImportGuard> {
    if state.indexing.is_library_import_active(id) {
        return Err(AppError::Conflict("Library already claimed".into()));
    }
    // The service's migration permit serializes import registrations.
    Ok(state.indexing.begin_library_import(id))
}

fn admit_existing_library(
    state: &MigrationService,
    id: i64,
) -> AppResult<(
    crate::runtime::LibraryImportGuard,
    tokio::sync::OwnedMutexGuard<()>,
)> {
    let gate = state.indexing.library_scan_lock(id);
    let busy = || AppError::Conflict("Library scan or enrichment still in progress".into());
    let mutation = gate.try_lock_owned().map_err(|_| busy())?;
    // scan_single_library_inner owns its Arc through LibraryScan::run (including
    // enrich), even after dropping both mutation and active_scan. Fail closed
    // on any other holder, including a queued realtime writer. New scans see
    // the import registration under this same gate.
    // Only the registry and our owned guard may retain the scan handle.
    if state.indexing.is_library_scan_active(id)
        || Arc::strong_count(tokio::sync::OwnedMutexGuard::mutex(&mutation)) != 2
    {
        return Err(busy());
    }
    Ok((claim_library(state, id)?, mutation))
}

pub(super) async fn upsert_imported_library(
    state: &MigrationService,
    source: &SourceLibrary,
    paths: &[String],
    options: &Value,
    server_id: &str,
) -> AppResult<(i64, crate::runtime::LibraryImportGuard)> {
    crate::enhancements::validate_library_enhancements(&source.library_options)?;
    let libraries = emby_db::repo::libraries::get_all(&state.db).await?;
    let path_value = json!(paths);
    let existing = find_existing_library_for_import(&libraries, source, &path_value, server_id);
    let (guard, mutation) = match existing {
        Some(row) => {
            let (guard, mutation) = admit_existing_library(state, row.id)?;
            (Some(guard), Some(mutation))
        }
        None => (None, None),
    };
    drop(mutation);
    let (id, changed, import_guard) = emby_db::repo::libraries::upsert_imported_with(
        &state.db,
        emby_db::repo::libraries::ImportedLibrary {
            expected: existing,
            name: &source.name,
            library_type: &source.collection_type,
            paths: &path_value,
            options,
        },
        |row| merge_import_options(row, paths, options, &source.library_options),
        |id| match guard {
            Some(guard) => Ok(guard),
            None => claim_library(state, id),
        },
    )
    .await?;
    if changed {
        state.invalidate_all_visible_library_ids().await;
        state.indexing.notify_library_watchers();
    }
    Ok((id, import_guard))
}

pub(super) fn normalize_source_library_key(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Ok(uuid) = Uuid::parse_str(trimmed) {
        uuid.simple().to_string()
    } else {
        trimmed.to_owned()
    }
}

pub(super) fn register_source_library_target(
    mappings: &mut HashMap<String, i64>,
    source_id: &str,
    library_id: i64,
) -> AppResult<()> {
    let key = normalize_source_library_key(source_id);
    if key.is_empty() || mappings.get(&key).is_some_and(|&id| id != library_id) {
        return Err(AppError::ValidationError(
            "Ambiguous source library alias".into(),
        ));
    }
    mappings.insert(key, library_id);
    Ok(())
}

pub(super) fn register_library_aliases(
    map: &mut HashMap<String, i64>,
    library: &SourceLibrary,
    id: i64,
) -> AppResult<()> {
    for alias in [
        Some(&library.id),
        Some(&library.item_id),
        library.guid.as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        register_source_library_target(map, alias, id)?;
    }
    Ok(())
}

pub(super) fn validate_library_aliases(libraries: &[SourceLibrary]) -> AppResult<()> {
    let mut aliases = HashMap::new();
    for (position, library) in libraries.iter().enumerate() {
        register_library_aliases(&mut aliases, library, position as i64)
            .map_err(|err| AppError::BadGateway(err.to_string()))?;
    }
    Ok(())
}

pub(super) fn lookup_source_library_target(
    mappings: &HashMap<String, i64>,
    source_id: &str,
) -> Option<i64> {
    let trimmed = source_id.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(&id) = mappings.get(trimmed) {
        return Some(id);
    }
    let normalized = normalize_source_library_key(trimmed);
    if let Some(&id) = mappings.get(&normalized) {
        return Some(id);
    }
    if let Ok(uuid) = Uuid::parse_str(trimmed) {
        for (key, &target) in mappings {
            if Uuid::parse_str(key.trim()).is_ok_and(|k| k == uuid) {
                return Some(target);
            }
        }
    }
    None
}

pub(super) fn bind_preview_aliases(
    map: &mut HashMap<String, i64>,
    libraries: &[SourceLibrary],
) -> AppResult<()> {
    let mut claimed = HashSet::new();
    for library in libraries {
        let target = lookup_source_library_target(map, &library.id);
        for alias in [Some(&library.item_id), library.guid.as_ref()]
            .into_iter()
            .flatten()
        {
            if let Some(existing) = lookup_source_library_target(map, alias)
                && Some(existing) != target
            {
                return Err(AppError::ValidationError(
                    "Ambiguous persisted library alias".into(),
                ));
            }
        }
        if let Some(id) = target {
            if !claimed.insert(id) {
                return Err(AppError::ValidationError(
                    "Duplicate persisted library target".into(),
                ));
            }
            register_library_aliases(map, library, id)?;
        }
    }
    Ok(())
}

pub(super) async fn imported_library_id_map(
    state: &MigrationService,
    preview: &MigrationPreview,
) -> AppResult<HashMap<String, i64>> {
    let mut result = HashMap::new();
    let mut primary = HashSet::new();
    for library in emby_db::repo::libraries::get_all(&state.db).await? {
        if library.is_virtual() {
            continue;
        }
        let Some(marker) = library.options.get("LinlangEmbyImport") else {
            continue;
        };
        let stored_server = string_field(marker, "ServerId")
            .ok_or_else(|| AppError::ValidationError("Invalid stored import server ID".into()))?;
        if stored_server != preview.server_id {
            continue;
        }
        for key in ["LibraryId", "LibraryGuid", "ItemId"] {
            if key == "LibraryId" || marker.get(key).is_some_and(|v| !v.is_null()) {
                let source_id = string_field(marker, key).ok_or_else(|| {
                    AppError::ValidationError("Invalid stored library alias".into())
                })?;
                register_source_library_target(&mut result, &source_id, library.id)?;
                if key == "LibraryId" {
                    primary.insert(normalize_source_library_key(&source_id));
                }
            }
        }
    }
    for library in &preview.libraries {
        let id = normalize_source_library_key(&library.id);
        if result.contains_key(&id) && !primary.contains(&id) {
            return Err(AppError::ValidationError(
                "Library ID collides with a persisted alias".into(),
            ));
        }
    }
    bind_preview_aliases(&mut result, &preview.libraries)?;
    Ok(result)
}

pub(super) fn i64_field(value: &Value, key: &str) -> Option<i64> {
    value
        .get(key)
        .and_then(|value| value.as_i64().or_else(|| value.as_str()?.parse().ok()))
}

pub(super) fn i32_field(value: &Value, key: &str) -> Option<i32> {
    i64_field(value, key).and_then(|value| i32::try_from(value).ok())
}

pub(super) fn f32_field(value: &Value, key: &str) -> Option<f32> {
    value
        .get(key)
        .and_then(|value| {
            value
                .as_f64()
                .map(|value| value as f32)
                .or_else(|| value.as_str()?.parse().ok())
        })
        .filter(|value| value.is_finite())
}

pub(super) fn date_field(value: &Value, key: &str) -> Option<DateTime<Utc>> {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.with_timezone(&Utc))
}

pub(super) fn stable_identity(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    hex::encode(&digest[..12])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn import_admission_rejects_active_scan_and_post_scan_owner() -> AppResult<()> {
        let state = crate::runtime::tests::test_state().migration_service(Default::default());
        let scan = state.indexing.begin_library_scan(42);
        assert!(admit_existing_library(&state, 42).is_err());
        drop(scan);
        let enrichment = state.indexing.library_scan_lock(42);
        drop(enrichment.lock().await);
        assert!(admit_existing_library(&state, 42).is_err());
        assert!(!state.indexing.is_library_import_active(42));
        drop(enrichment);
        let (claim, gate) = admit_existing_library(&state, 42)?;
        drop(gate);
        assert!(admit_existing_library(&state, 42).is_err());
        drop(claim);
        assert!(!state.indexing.is_library_import_active(42));
        Ok(())
    }

    #[test]
    fn incomplete_media_uses_fallbacks_only_for_inserts() {
        let mut item = json!({"Size": 42, "RunTimeTicks": 1000, "Width": 640});
        assert!(prepare_media_info(&mut item.clone(), Some(1), &[]).is_none());

        let file = media_info_for_insert(&mut item.clone(), Path::new("video.MKV"), &[]);
        assert_eq!(file.container.as_deref(), Some("mkv"));
        assert_eq!(file.size, Some(42));
        assert_eq!(file.run_time_ticks, Some(1000));
        assert_eq!(file.width, Some(640));
        assert_eq!(file.sources, json!([]));
        assert_eq!(file.streams, json!([]));

        item["Container"] = json!("mp4");
        let path = Path::new("video.strm");
        let placeholder = media_info_for_insert(&mut item.clone(), path, &[]);
        assert_eq!(placeholder.container.as_deref(), Some("strm"));
        assert_eq!(placeholder.size, Some(0));

        item["Bitrate"] = json!(2000);
        item["MediaStreams"] = json!([{"Type": "Video"}]);
        let probed = media_info_for_insert(&mut item, path, &[]);
        assert_eq!(probed.container.as_deref(), Some("mp4"));
        assert_eq!(probed.size, Some(42));
    }

    #[test]
    fn preview_normalizes_explicit_null_settings_to_objects()
    -> Result<(), Box<dyn std::error::Error>> {
        let library = source_library(&json!({"Id": "library", "LibraryOptions": null}))
            .ok_or("missing fixture value")?;
        let user = source_user(&json!({
            "Id": "user",
            "Name": "Example",
            "Policy": null,
            "Configuration": null
        }))
        .ok_or("missing fixture value")?;
        assert_eq!(library.library_options, json!({}));
        assert_eq!(user.policy, json!({}));
        assert_eq!(user.configuration, json!({}));
        Ok(())
    }

    #[tokio::test]
    async fn invalid_imported_enhancements_are_rejected_before_target_lookup()
    -> Result<(), Box<dyn std::error::Error>> {
        let state = crate::runtime::tests::test_state().migration_service(Default::default());
        state.db.close().await;
        for options in [
            json!({"ThumbnailImagesIntervalSeconds": 30}),
            json!({"ThumbnailImagesIntervalSeconds": "10"}),
            json!({"LinlangExtractMediaInfoDuringLibraryScan": 1}),
            json!({"LinlangRefreshMetadataDuringLibraryScan": null}),
            json!({"EnableMarkerDetection": "false"}),
            json!({"EnableMarkerDetectionDuringLibraryScan": []}),
            json!({"EnableChapterImageExtraction": 0}),
            json!({"ExtractChapterImagesDuringLibraryScan": {}}),
            json!([]),
        ] {
            let source = source_library(&json!({
                "Id": "movies",
                "CollectionType": "movies",
                "LibraryOptions": options
            }))
            .ok_or("missing fixture value")?;
            let imported = imported_library_options(&source, &[], "server");
            assert!(matches!(
                upsert_imported_library(&state, &source, &[], &imported, "server").await,
                Err(AppError::ValidationError(_))
            ));
        }
        let source = source_library(&json!({
            "Id": "other",
            "CollectionType": "movies",
            "LibraryOptions": {
                "EnableChapterImageExtraction": true,
                "ThumbnailImagesIntervalSeconds": 10
            }
        }))
        .ok_or("missing fixture value")?;
        let imported = imported_library_options(&source, &[], "server");
        assert_eq!(imported["EnableChapterImageExtraction"], true);
        assert_eq!(imported["ThumbnailImagesIntervalSeconds"], 10);
        assert!(matches!(
            upsert_imported_library(&state, &source, &[], &imported, "server").await,
            Err(AppError::Db(_))
        ));
        Ok(())
    }

    #[test]
    fn find_existing_library_for_import_prefers_exact_import_marker_before_unmarked_paths()
    -> Result<(), Box<dyn std::error::Error>> {
        let now = chrono::Utc::now();
        let unmarked_first = emby_db::models::LibraryRow {
            kind: "physical".into(),
            external_list_id: None,
            id: 10,
            name: "A Unmarked Movies".into(),
            r#type: "movies".into(),
            paths: json!(["/media/movies"]),
            options: json!({}),
            created_at: now,
            last_scan_at: None,
        };
        let marked_second = emby_db::models::LibraryRow {
            kind: "physical".into(),
            external_list_id: None,
            id: 20,
            name: "Z Imported Movies".into(),
            r#type: "movies".into(),
            paths: json!(["/old/movies"]),
            options: json!({
                "LinlangEmbyImport": {
                    "ServerId": "srv-1",
                    "LibraryId": "lib-1"
                }
            }),
            created_at: now,
            last_scan_at: None,
        };
        let mut local = unmarked_first.clone();
        local.options = json!({
            "PathInfos":[{"Path":"/media/movies","Username":"reader"}],
            "LinlangAllowMassDelete":false,
            "EnableMarkerDetection":true
        });
        let reordered = ["/more".to_owned(), "/media/movies".to_owned()];
        let merged = merge_import_options(
            &local,
            &reordered,
            &json!({"LinlangEmbyImport":{"LibraryId":"lib-1"}}),
            &json!({"EnableMarkerDetection":false}),
        )?;
        assert_eq!(merged["PathInfos"][1]["Username"], "reader");
        assert!(
            merged["PathInfos"][0]
                .get("Username")
                .is_none_or(Value::is_null)
        );
        assert_eq!(merged["LinlangAllowMassDelete"], false);
        assert_eq!(merged["EnableMarkerDetection"], true);
        assert!(merge_import_options(&local, &reordered[..1], &json!({}), &json!({})).is_err());
        local.options["PathInfos"][0]["Path"] = json!("/other");
        assert!(merge_import_options(&local, &reordered, &json!({}), &json!({})).is_err());
        local.options = json!({"LinlangAllowMassDelete":"false"});
        assert!(merge_import_options(&local, &reordered, &json!({}), &json!({})).is_err());
        let libraries = vec![unmarked_first, marked_second];

        let source_reimport =
            source_library(&json!({"Id": "lib-1", "Name": "Movies", "CollectionType": "movies"}))
                .ok_or("missing fixture value")?;
        let matched = find_existing_library_for_import(
            &libraries,
            &source_reimport,
            &json!(["/media/movies"]),
            "srv-1",
        );
        assert_eq!(
            matched.map(|row| row.id),
            Some(20),
            "exact (ServerId, LibraryId) marker must win over an earlier unmarked library with matching paths"
        );

        let source_fallback =
            source_library(&json!({"Id": "lib-2", "Name": "Movies 2", "CollectionType": "movies"}))
                .ok_or("missing fixture value")?;
        let fallback = find_existing_library_for_import(
            &libraries,
            &source_fallback,
            &json!(["/media/movies"]),
            "srv-1",
        );
        assert_eq!(
            fallback.map(|row| row.id),
            Some(10),
            "unmarked path match applies only when no library carries the exact import marker"
        );

        let no_steal_marked = find_existing_library_for_import(
            &libraries,
            &source_fallback,
            &json!(["/old/movies"]),
            "srv-1",
        );
        assert_eq!(
            no_steal_marked.map(|row| row.id),
            None,
            "path fallback must never overwrite a library already marked for a different source LibraryId"
        );
        Ok(())
    }
}
