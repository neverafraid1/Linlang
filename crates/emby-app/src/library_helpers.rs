//! Library options and path validation shared by virtual folders and imports.

use crate::error::{AppError, AppResult};
use emby_core::library_options::effective_library_options;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::path::{Path, PathBuf};

/// The options persisted by a newly-created virtual folder have a subtly
/// different public shape from `Libraries/AvailableOptions` defaults.  In
/// particular, Emby leaves provider type options empty until a client submits
/// them, while its internal scanner still uses the provider defaults.
pub fn create_library_options(options: Option<&Value>, collection_type: &str) -> Value {
    let empty_options = Value::Null;
    let supplied = options.unwrap_or(&empty_options);
    let mut persisted = effective_library_options(supplied, collection_type);
    let supplied_object = supplied.as_object();

    let Some(persisted_object) = persisted.as_object_mut() else {
        return persisted;
    };
    // The importer assigns this after normalizing the public options.
    persisted_object.remove("LinlangEmbyImport");
    persisted_object.remove(emby_db::repo::libraries::SYSTEM_BOXSETS_OPTION_KEY);
    persisted_object.remove(emby_core::virtual_library::VIRTUAL_LIBRARY_OPTION_KEY);
    if supplied_object
        .and_then(|object| object.get("TypeOptions"))
        .is_none()
    {
        persisted_object.insert("TypeOptions".into(), json!([]));
    }
    if supplied_object
        .and_then(|object| object.get("DisabledSubtitleFetchers"))
        .is_none()
    {
        persisted_object.insert("DisabledSubtitleFetchers".into(), json!([]));
    }
    if supplied_object
        .and_then(|object| object.get("PreferredMetadataLanguage"))
        .and_then(Value::as_str)
        .is_none()
    {
        persisted_object.remove("PreferredMetadataLanguage");
    }
    persisted
}

fn create_path_error(path: &str) -> AppError {
    AppError::LibraryPathMissing(path.into())
}

fn added_path_not_found_error(path: &str) -> AppError {
    AppError::AddedPathMissing(path.into())
}

pub(crate) fn library_paths(library: &emby_db::models::LibraryRow) -> AppResult<Vec<String>> {
    decode_library_paths(library.id, &library.paths)
}

pub(crate) fn decode_library_paths(id: i64, raw: &Value) -> AppResult<Vec<String>> {
    use serde::Deserialize;
    let invalid = || AppError::InternalError(format!("Invalid stored paths for library {id}"));
    let paths = Vec::<String>::deserialize(raw).map_err(|_| invalid())?;
    // Preserve distinct stored spellings so an older alias can be removed by its exact key.
    let mut seen = HashSet::new();
    if paths
        .iter()
        .any(|path| path.trim().is_empty() || !seen.insert(path))
    {
        return Err(invalid());
    }
    Ok(paths)
}

pub(crate) async fn physical_library_paths(
    db: &emby_db::PgPool,
    visible: Option<&[i64]>,
) -> AppResult<Vec<(i64, Vec<String>)>> {
    emby_db::repo::libraries::physical_paths(db, visible)
        .await?
        .into_iter()
        .map(|(id, raw)| Ok((id, decode_library_paths(id, &raw)?)))
        .collect()
}

pub(crate) fn libraries_for_media_path(
    libraries: &[(i64, Vec<String>)],
    media_path: &Path,
) -> Vec<i64> {
    if media_path
        .components()
        .any(|c| c == std::path::Component::ParentDir)
    {
        return Vec::new();
    }
    let mut matches = libraries
        .iter()
        .filter(|(_, paths)| paths.iter().any(|root| media_path.starts_with(root)))
        .map(|(id, _)| *id)
        .collect::<Vec<_>>();
    matches.sort_unstable();
    matches
}

/// One snapshot of the roots that authorize and limit directory pruning.
#[derive(Default)]
pub struct LibraryRoots {
    owner: Vec<PathBuf>,
    configured: HashSet<PathBuf>,
}

impl LibraryRoots {
    pub async fn load(pool: &emby_db::PgPool, library_id: i64) -> AppResult<Self> {
        let mut roots = Self::default();
        for (id, paths) in physical_library_paths(pool, None).await? {
            for path in paths {
                let root = match tokio::fs::canonicalize(path).await {
                    Ok(root) => root,
                    // An absent root cannot be the existing directory being pruned.
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(AppError::IoError(error)),
                };
                if id == library_id {
                    roots.owner.push(root.clone());
                }
                roots.configured.insert(root);
            }
        }
        Ok(roots)
    }

    pub fn is_prunable_subdir(&self, canon_dir: &Path) -> bool {
        // A nested root takes precedence over any enclosing owner root.
        !self.configured.contains(canon_dir)
            && self.owner.iter().any(|root| canon_dir.starts_with(root))
    }

    pub async fn prune_empty_parent_dirs(&self, deleted_files: &[PathBuf]) {
        let mut parents: Vec<PathBuf> = deleted_files
            .iter()
            .filter_map(|path| path.parent().map(Path::to_path_buf))
            .collect();
        parents.sort();
        parents.dedup();

        for parent in parents {
            let Ok(canon_parent) = tokio::fs::canonicalize(&parent).await else {
                continue;
            };
            if !self.is_prunable_subdir(&canon_parent) {
                continue;
            }
            // Non-recursive `rmdir`: removes the folder only when completely empty.
            let _ = tokio::fs::remove_dir(&canon_parent).await;
        }
    }
}

pub fn stored_path_info(path: &str, supplied: Option<&Value>) -> Value {
    let mut info = json!({ "Path": path });
    if let Some(supplied) = supplied {
        update_path_info(&mut info, supplied);
    }
    info
}

pub(crate) fn valid_mount_fields(info: &Value) -> bool {
    info.is_object()
        && ["Username", "Password", "NetworkPath"]
            .iter()
            .all(|key| info.get(*key).is_none_or(|v| v.is_string() || v.is_null()))
}

/// PathInfos are positional. A different path at any index could send
/// credentials to the wrong mount. Empty metadata is the Emby default.
pub(crate) fn stored_path_infos(paths: &[String], options: &Value) -> Option<Vec<Value>> {
    let infos = match options.as_object()?.get("PathInfos") {
        None => &[][..],
        Some(raw) => raw.as_array()?.as_slice(),
    };
    if infos.is_empty() {
        return Some(
            paths
                .iter()
                .map(|path| stored_path_info(path, None))
                .collect(),
        );
    }
    (infos.len() == paths.len()
        && infos.iter().zip(paths).all(|(info, path)| {
            info.get("Path").and_then(Value::as_str) == Some(path.as_str())
                && valid_mount_fields(info)
        }))
    .then(|| infos.to_vec())
}

pub fn update_path_info(existing: &mut Value, patch: &Value) {
    // Public PathInfos omit credentials. Only an explicit null or empty
    // credential clears a stored value, and either one can be rotated alone.
    let Some(info) = existing.as_object_mut() else {
        return;
    };
    for key in ["NetworkPath", "Username", "Password"] {
        match patch.get(key) {
            Some(Value::Null) => {
                info.remove(key);
            }
            Some(Value::String(value)) if key != "NetworkPath" && value.is_empty() => {
                info.remove(key);
            }
            Some(value @ Value::String(_)) => {
                info.insert(key.into(), value.clone());
            }
            _ => {}
        }
    }
}

fn public_path_infos(infos: &[Value]) -> Vec<Value> {
    infos
        .iter()
        .map(|info| {
            let mut public = serde_json::Map::new();
            public.insert("Path".into(), info["Path"].clone());
            if let Some(network_path) = info.get("NetworkPath").filter(|value| value.is_string()) {
                public.insert("NetworkPath".into(), network_path.clone());
            }
            Value::Object(public)
        })
        .collect()
}

pub fn options_with_path_infos(options: &Value, path_infos: Vec<Value>) -> Value {
    let mut updated = options.clone();
    if let Some(object) = updated.as_object_mut() {
        object.insert("PathInfos".into(), Value::Array(path_infos));
    }
    updated
}

pub async fn validate_library_paths(paths: &[String]) -> AppResult<()> {
    // Match the scanner's Path equality without resolving symlinks or touching NetworkPath.
    let mut seen = HashSet::new();
    if paths.iter().any(|path| !seen.insert(Path::new(path))) {
        return Err(AppError::ValidationError("Duplicate library path".into()));
    }
    for path in paths {
        validate_library_directory(path, create_path_error).await?;
    }
    Ok(())
}

pub async fn validate_added_library_path(path: &str) -> AppResult<()> {
    validate_library_directory(path, added_path_not_found_error).await
}

async fn validate_library_directory(path: &str, not_found: fn(&str) -> AppError) -> AppResult<()> {
    match tokio::fs::metadata(path).await {
        Ok(metadata) if metadata.is_dir() => Ok(()),
        Ok(_) => Err(not_found(path)),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            Err(not_found(path))
        }
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
            Err(AppError::LibraryPermissionDenied(path.into()))
        }
        Err(error) => {
            tracing::warn!(path, kind = ?error.kind(), %error, "Filesystem error while validating media library path");
            Err(AppError::IoError(error))
        }
    }
}

/// Emby's update endpoint binds the request body to a fresh options object;
/// unlike virtual-folder creation, an omitted content type does not get
/// reinserted into the persisted public configuration.
pub fn updated_library_options(options: &Value, collection_type: &str) -> Value {
    let mut persisted = create_library_options(Some(options), collection_type);
    let supplied_content_type = options
        .as_object()
        .and_then(|object| object.get("ContentType"))
        .and_then(Value::as_str);
    if let Some(object) = persisted.as_object_mut() {
        // Paths are rebuilt from the locked row or supplied by the importer.
        object.remove("PathInfos");
        if supplied_content_type.is_none() {
            object.remove("ContentType");
        }
    }
    persisted
}

/// Preserve the exact virtual-folder response shape without leaking internal
/// defaults that the scanner must still use when no provider choices were
/// explicitly saved by the caller.
pub fn virtual_folder_library_options(
    options: &Value,
    collection_type: &str,
    infos: &[Value],
) -> Value {
    let mut response = effective_library_options(options, collection_type);
    let Some(response_object) = response.as_object_mut() else {
        return response;
    };
    let configured = options.as_object();
    if configured
        .and_then(|object| object.get("TypeOptions"))
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty)
    {
        response_object.insert("TypeOptions".into(), json!([]));
    }
    if configured
        .and_then(|object| object.get("PreferredMetadataLanguage"))
        .and_then(Value::as_str)
        .is_none()
    {
        response_object.remove("PreferredMetadataLanguage");
    }
    if configured
        .and_then(|object| object.get("ContentType"))
        .and_then(Value::as_str)
        .is_none()
    {
        response_object.remove("ContentType");
    }
    response_object.insert("PathInfos".into(), Value::Array(public_path_infos(infos)));
    response
}

pub async fn ensure_system_boxsets_library_for_state(
    state: &crate::library_admin::LibraryAdmin,
) -> AppResult<Option<emby_db::models::LibraryRow>> {
    let (row, created) = emby_db::repo::libraries::ensure_system_boxsets_library(&state.db).await?;
    if let Some(ref lib) = row
        && created
    {
        state
            .media_cache
            .cache_media_resource_kind(lib.id, emby_core::state::MediaResourceKind::Library);
        state.invalidate_all_visible_library_ids().await;
        state.indexing.notify_library_watchers();
    }
    Ok(row)
}

pub async fn load_visible_libraries(
    state: &crate::library_admin::LibraryAdmin,
    user_id: uuid::Uuid,
) -> AppResult<Vec<emby_db::models::LibraryRow>> {
    let _ = ensure_system_boxsets_library_for_state(state).await?;
    Ok(emby_catalog::libraries::visible_libraries(state.catalog_access(), user_id).await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use emby_db::repo::libraries::merge_library_options;

    #[tokio::test]
    async fn prune_empty_parent_dirs_removes_only_empty_subfolders_below_library_root() {
        let tmp = tempfile::tempdir().unwrap();
        let lib_root = tmp.path().join("movies");
        let empty_movie_dir = lib_root.join("Movie A (1994)");
        let nonempty_movie_dir = lib_root.join("Movie B (1995)");
        let nested_root = lib_root.join("Other library");
        tokio::fs::create_dir_all(&nested_root).await.unwrap();
        tokio::fs::create_dir_all(&empty_movie_dir).await.unwrap();
        tokio::fs::create_dir_all(&nonempty_movie_dir)
            .await
            .unwrap();
        tokio::fs::write(nonempty_movie_dir.join("movie.nfo"), b"<movie/>")
            .await
            .unwrap();

        let canon_root = tokio::fs::canonicalize(&lib_root).await.unwrap();
        let canon_nested = tokio::fs::canonicalize(&nested_root).await.unwrap();
        let deleted = vec![
            empty_movie_dir.join("Movie A.mkv"),
            nonempty_movie_dir.join("Movie B.mkv"),
            nested_root.join("LastMovie.mkv"),
            lib_root.join("FlatRootMovie.mkv"),
        ];

        let roots = LibraryRoots {
            owner: vec![canon_root.clone()],
            configured: HashSet::from([canon_root, canon_nested]),
        };
        roots.prune_empty_parent_dirs(&deleted).await;

        assert!(!tokio::fs::try_exists(&empty_movie_dir).await.unwrap());
        assert!(tokio::fs::try_exists(&nonempty_movie_dir).await.unwrap());
        assert!(tokio::fs::try_exists(&nested_root).await.unwrap());
        assert!(tokio::fs::try_exists(&lib_root).await.unwrap());
    }

    #[test]
    fn pruning_protects_nested_roots_in_the_same_library() {
        let owner = vec![PathBuf::from("/media"), PathBuf::from("/media/movies")];
        let roots = LibraryRoots {
            configured: owner.iter().cloned().collect(),
            owner,
        };
        assert!(!roots.is_prunable_subdir(Path::new("/media")));
        assert!(!roots.is_prunable_subdir(Path::new("/media/movies")));
        assert!(roots.is_prunable_subdir(Path::new("/media/movies/Film")));
    }

    #[test]
    fn pruning_protects_other_libraries_without_granting_access_to_their_roots() {
        let roots = LibraryRoots {
            owner: vec!["/media".into()],
            configured: HashSet::from(["/media".into(), "/media/movies".into(), "/media2".into()]),
        };
        assert!(!roots.is_prunable_subdir(Path::new("/media/movies")));
        assert!(!roots.is_prunable_subdir(Path::new("/media2/Film")));
        assert!(roots.is_prunable_subdir(Path::new("/media/Film")));
    }

    #[test]
    fn public_update_preserves_import_identity_and_stored_paths() {
        let previous = json!({
            "LinlangEmbyImport": {"ServerId": "source", "LibraryId": "42"},
            "PathInfos": [{"Path": "/media", "Username": "reader"}],
            "EnableRealtimeMonitor": true,
            "PreferredMetadataLanguage": "zh"
        });
        let submitted = json!({
            "EnableRealtimeMonitor": false,
            "LinlangEmbyImport": {"ServerId": "client"}
        });
        let options = updated_library_options(&submitted, "movies");
        assert!(options.get("LinlangEmbyImport").is_none());
        let merged = merge_library_options(&previous, options);
        assert_eq!(merged["LinlangEmbyImport"], previous["LinlangEmbyImport"]);
        assert_eq!(merged["PathInfos"], previous["PathInfos"]);
        assert_eq!(merged["EnableRealtimeMonitor"], false);
        assert!(merged.get("PreferredMetadataLanguage").is_none());
    }

    #[test]
    fn public_update_preserves_virtual_library_config_and_rejects_client_injection() {
        let virtual_key = emby_core::virtual_library::VIRTUAL_LIBRARY_OPTION_KEY;
        let previous_virtual = json!({
            virtual_key: {"Mode": "taste_recommend", "MaxItems": 20},
            "EnableRealtimeMonitor": false
        });
        let submitted = json!({
            "EnableRealtimeMonitor": true,
            virtual_key: {"Mode": "rules", "MaxItems": 1}
        });
        let options = updated_library_options(&submitted, "mixed");
        assert!(options.get(virtual_key).is_none());
        let merged = merge_library_options(&previous_virtual, options.clone());
        assert_eq!(merged[virtual_key], previous_virtual[virtual_key]);

        let previous_physical = json!({
            "PathInfos": [{"Path": "/media/movies"}],
            "EnableRealtimeMonitor": true
        });
        let merged_physical = merge_library_options(&previous_physical, options);
        assert!(merged_physical.get(virtual_key).is_none());
    }
}
