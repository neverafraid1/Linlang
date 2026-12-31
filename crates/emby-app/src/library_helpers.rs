//! Library options and path validation shared by virtual folders and imports.

use crate::error::{AppError, AppResult};
use emby_core::library_options::effective_library_options;
use emby_library::mount::{
    MOUNT_PROBE_TIMEOUT, run_mount_probe_with_timeout, validate_sentinel_file_name,
};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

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

async fn canonicalize_root(path: PathBuf) -> std::io::Result<PathBuf> {
    tokio::fs::canonicalize(path).await
}

/// One snapshot of the roots that authorize and limit directory pruning.
#[derive(Default)]
pub struct LibraryRoots {
    owner: Vec<PathBuf>,
    configured: HashSet<PathBuf>,
    unverified: Vec<PathBuf>,
}

impl LibraryRoots {
    pub async fn load(pool: &emby_db::PgPool, library_id: i64) -> AppResult<Self> {
        let libraries = physical_library_paths(pool, None).await?;
        Ok(Self::from_library_paths(
            library_id,
            libraries,
            MOUNT_PROBE_TIMEOUT,
            canonicalize_root,
        )
        .await)
    }

    async fn from_library_paths<F, Fut>(
        library_id: i64,
        libraries: Vec<(i64, Vec<String>)>,
        timeout: Duration,
        probe: F,
    ) -> Self
    where
        F: Fn(PathBuf) -> Fut,
        Fut: Future<Output = std::io::Result<PathBuf>>,
    {
        let probes = libraries
            .into_iter()
            .flat_map(|(id, paths)| paths.into_iter().map(move |path| (id, PathBuf::from(path))))
            .map(|(id, path)| {
                let fut = probe(path.clone());
                async move {
                    let result =
                        run_mount_probe_with_timeout(timeout, "library root canonicalize", fut)
                            .await;
                    (id, path, result)
                }
            });
        let mut roots = Self::default();
        for (id, path, result) in futures_util::future::join_all(probes).await {
            match result {
                Ok(root) => {
                    if id == library_id {
                        roots.owner.push(root.clone());
                    }
                    roots.configured.insert(root);
                }
                // An absent root cannot be the existing directory being pruned.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    tracing::warn!(
                        library_id,
                        root_library_id = id,
                        path = %path.display(),
                        kind = ?error.kind(),
                        %error,
                        "Cannot verify library root during directory cleanup; skipping empty directory pruning"
                    );
                    roots.unverified.push(path);
                }
            }
        }
        roots
    }

    pub fn unverified_roots(&self) -> &[PathBuf] {
        &self.unverified
    }

    pub fn is_prunable_subdir(&self, canon_dir: &Path) -> bool {
        // Never prune when another library root could not be canonicalized: it may
        // resolve via symlink or nesting to `canon_dir`.
        self.unverified.is_empty()
            // A nested root takes precedence over any enclosing owner root.
            && !self.configured.contains(canon_dir)
            && self.owner.iter().any(|root| canon_dir.starts_with(root))
    }

    pub async fn prune_empty_parent_dirs(&self, deleted_files: &[PathBuf]) {
        if !self.unverified.is_empty() || self.owner.is_empty() {
            return;
        }
        let mut parents: Vec<PathBuf> = deleted_files
            .iter()
            .filter_map(|path| path.parent().map(Path::to_path_buf))
            .collect();
        parents.sort();
        parents.dedup();

        for parent in parents {
            let Ok(canon_parent) = run_mount_probe_with_timeout(
                MOUNT_PROBE_TIMEOUT,
                "parent directory canonicalize",
                tokio::fs::canonicalize(&parent),
            )
            .await
            else {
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

pub fn validate_physical_library_path(path: &str) -> AppResult<()> {
    if path.is_empty() {
        return Err(AppError::ValidationError(
            "Library path must not be empty".into(),
        ));
    }
    if path.trim() != path {
        return Err(AppError::ValidationError(format!(
            "Library path must not contain leading or trailing whitespace: {path}"
        )));
    }
    if path.contains('\0') {
        return Err(AppError::ValidationError(
            "Library path must not contain NUL bytes".into(),
        ));
    }
    let candidate = Path::new(path);
    if !candidate.is_absolute() {
        return Err(AppError::ValidationError(format!(
            "Library path must be an absolute path: {path}"
        )));
    }
    if candidate
        .components()
        .any(|component| component == Component::ParentDir)
    {
        return Err(AppError::ValidationError(format!(
            "Library path must not contain '..': {path}"
        )));
    }
    Ok(())
}

/// Validate and normalize API write payloads for `LibraryDeletePolicy` fields.
///
/// Explicit `null` clears `LinlangAllowMassDelete`; explicit `null` or `""` clears
/// `LinlangMountSentinelFile`. Persisted DB reads via `LibraryDeletePolicy::parse`
/// remain strictly fail-closed.
pub fn normalize_and_validate_delete_policy_options(options: &mut Value) -> AppResult<()> {
    let opts = options
        .as_object_mut()
        .ok_or_else(|| AppError::ValidationError("LibraryOptions must be an object".into()))?;
    emby_core::library_options::validate_library_option_keys(opts)
        .map_err(AppError::ValidationError)?;
    for key in [
        "LinlangAllowMassDelete",
        "EnableMultiVersionByFiles",
        "enableMultiVersionByFiles",
    ] {
        if opts
            .get(key)
            .is_some_and(|v| !v.is_boolean() && !v.is_null())
        {
            return Err(AppError::ValidationError(format!(
                "{key} must be a boolean or null"
            )));
        }
    }
    match opts.get("LinlangMountSentinelFile") {
        None | Some(Value::Null) => {}
        Some(Value::String(value)) if value.is_empty() => {}
        Some(Value::String(value)) => {
            validate_sentinel_file_name(value).map_err(AppError::ValidationError)?;
        }
        Some(_) => {
            return Err(AppError::ValidationError(
                "LinlangMountSentinelFile must be a string or null".into(),
            ));
        }
    }
    // Apply explicit clears only after the whole policy has passed validation.
    for key in [
        "LinlangAllowMassDelete",
        "EnableMultiVersionByFiles",
        "enableMultiVersionByFiles",
        "LinlangMountSentinelFile",
    ] {
        if opts
            .get(key)
            .is_some_and(|v| v.is_null() || v.as_str() == Some(""))
        {
            opts.remove(key);
        }
    }
    Ok(())
}

pub(crate) fn validate_library_root_paths(paths: &[String]) -> AppResult<()> {
    for path in paths {
        validate_physical_library_path(path)?;
    }
    // Match the scanner's Path equality without resolving symlinks or touching NetworkPath.
    let mut seen = HashSet::new();
    if paths.iter().any(|path| !seen.insert(Path::new(path))) {
        return Err(AppError::ValidationError("Duplicate library path".into()));
    }
    Ok(())
}

pub async fn validate_library_paths(paths: &[String]) -> AppResult<()> {
    validate_library_root_paths(paths)?;
    for path in paths {
        validate_library_directory(path, create_path_error).await?;
    }
    Ok(())
}

pub async fn validate_added_library_path(path: &str) -> AppResult<()> {
    validate_physical_library_path(path)?;
    validate_library_directory(path, added_path_not_found_error).await
}

async fn validate_library_directory(path: &str, not_found: fn(&str) -> AppError) -> AppResult<()> {
    match run_mount_probe_with_timeout(
        MOUNT_PROBE_TIMEOUT,
        "library path metadata",
        tokio::fs::metadata(path),
    )
    .await
    {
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
            ..Default::default()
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
            ..Default::default()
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
            ..Default::default()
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

    #[test]
    fn physical_library_path_validation_enforces_trimmed_absolute_without_parent_dir() {
        for valid in ["/media/movies", "/media/movies/.", "/media/Show..2020"] {
            assert!(
                validate_physical_library_path(valid).is_ok(),
                "expected valid path: {valid}"
            );
        }
        for invalid in [
            "",
            "   ",
            " /media/movies",
            "/media/movies ",
            "media/movies",
            "smb://user:pass@host/share",
            "/media/../etc",
            "/media/movies/..",
            "/media/movies\0bad",
        ] {
            let err = validate_physical_library_path(invalid).unwrap_err();
            assert!(
                matches!(err, AppError::ValidationError(_)),
                "expected ValidationError for {invalid:?}, got {err:?}"
            );
        }
    }

    #[test]
    fn library_policy_keys_are_strict_on_write_and_read() -> AppResult<()> {
        use emby_library::mount::LibraryDeletePolicy;
        let paths = json!(["/media"]);
        for key in [
            "LinlangMountSentinelFile ",
            "linlangmountsentinelfile",
            "LinlangMountSentinel",
            "LinlangMountSentinellFile",
            "LinlangAllowMassDelete ",
            "linlangallowmassdelete",
            "LinlangAllowMassDelet",
            "AllowMassDelete",
            "MountSentinelFile",
            "DeepDelete",
            " mount_sentinel-file ",
            "Lin-lang_AllowMassDelete",
            "LinlangUnknown",
            "LinlangSystemBoxSets",
            "AllowMassDeletionOnScan",
        ] {
            let mut value = json!({"LinlangAllowMassDelete": true, (key): false});
            assert!(LibraryDeletePolicy::parse(&value, &paths).is_err(), "{key}");
            assert!(
                normalize_and_validate_delete_policy_options(&mut value).is_err(),
                "{key}"
            );
        }
        let mut valid = json!({
            "LinlangAllowMassDelete": true, "LinlangMountSentinelFile": ".mounted",
            "LinlangEmbyImport": {}, "LinlangSystemBoxsets": true, "LinlangVirtualLibrary": {},
            "LinlangDeepDelete": false, "LinlangExtractMediaInfoDuringLibraryScan": false,
            "LinlangRefreshMetadataDuringLibraryScan": true, "EnablePhotos": true, "Plugin": 7,
            "EnableMultiVersionByFiles": false
        });
        let original = valid.clone();
        normalize_and_validate_delete_policy_options(&mut valid)?;
        assert_eq!(original, valid);
        assert!(LibraryDeletePolicy::parse(&valid, &paths).is_ok());
        let mut clear = json!({"EnableMultiVersionByFiles": null});
        assert!(LibraryDeletePolicy::parse(&clear, &paths).is_err());
        normalize_and_validate_delete_policy_options(&mut clear)?;
        assert_eq!(clear, json!({}));
        let mut corrupt =
            json!({"EnableMultiVersionByFiles": "true", "LinlangAllowMassDelete": null});
        assert!(normalize_and_validate_delete_policy_options(&mut corrupt).is_err());
        assert!(corrupt.get("LinlangAllowMassDelete").is_some());
        Ok(())
    }

    #[test]
    fn camel_case_grouping_option_survives_create_update_and_read() -> AppResult<()> {
        use emby_core::library_options::enable_multi_version_by_files;
        use emby_library::mount::LibraryDeletePolicy;

        let mut options = json!({
            "enableMultiVersionByFiles": false,
            "enablePhotos": true,
            "PluginSetting": "kept"
        });
        normalize_and_validate_delete_policy_options(&mut options)?;
        for persisted in [
            create_library_options(Some(&options), "movies"),
            updated_library_options(&options, "movies"),
        ] {
            assert_eq!(enable_multi_version_by_files(&persisted), Ok(false));
            assert!(LibraryDeletePolicy::parse(&persisted, &json!(["/movies"])).is_ok());
            assert_eq!(persisted["enableMultiVersionByFiles"], false);
            assert_eq!(persisted["enablePhotos"], true);
            assert_eq!(persisted["PluginSetting"], "kept");
        }
        options["EnableMultiVersionByFiles"] = json!(true);
        assert!(normalize_and_validate_delete_policy_options(&mut options).is_err());
        assert!(LibraryDeletePolicy::parse(&options, &json!([])).is_err());
        Ok(())
    }

    #[test]
    fn delete_policy_options_normalize_clears_and_reject_invalid_values() {
        let mut cleared = json!({
            "LinlangAllowMassDelete": null,
            "LinlangMountSentinelFile": null,
            "EnableRealtimeMonitor": true
        });
        normalize_and_validate_delete_policy_options(&mut cleared).unwrap();
        assert!(cleared.get("LinlangAllowMassDelete").is_none());
        assert!(cleared.get("LinlangMountSentinelFile").is_none());
        assert_eq!(cleared["EnableRealtimeMonitor"], json!(true));

        let mut empty_sentinel = json!({
            "LinlangAllowMassDelete": true,
            "LinlangMountSentinelFile": ""
        });
        normalize_and_validate_delete_policy_options(&mut empty_sentinel).unwrap();
        assert_eq!(empty_sentinel["LinlangAllowMassDelete"], json!(true));
        assert!(empty_sentinel.get("LinlangMountSentinelFile").is_none());

        let mut valid = json!({
            "LinlangAllowMassDelete": false,
            "LinlangMountSentinelFile": ".mounted"
        });
        normalize_and_validate_delete_policy_options(&mut valid).unwrap();
        assert_eq!(valid["LinlangAllowMassDelete"], json!(false));
        assert_eq!(valid["LinlangMountSentinelFile"], json!(".mounted"));
        let parsed =
            emby_library::mount::LibraryDeletePolicy::parse(&valid, &json!(["/media"])).unwrap();
        assert!(!parsed.allow_mass_delete);
        assert_eq!(parsed.sentinel.as_deref(), Some(".mounted"));

        for bad in [
            json!({"LinlangAllowMassDelete": "true"}),
            json!({"LinlangAllowMassDelete": 1}),
            json!({"LinlangMountSentinelFile": 123}),
            json!({"LinlangMountSentinelFile": "   "}),
            json!({"LinlangMountSentinelFile": " .mounted"}),
            json!({"LinlangMountSentinelFile": ".mounted "}),
            json!({"LinlangMountSentinelFile": "sub/.mounted"}),
            json!({"LinlangMountSentinelFile": "sub\\.mounted"}),
            json!({"LinlangMountSentinelFile": "/.mounted"}),
            json!({"LinlangMountSentinelFile": "."}),
            json!({"LinlangMountSentinelFile": ".."}),
            json!({"LinlangMountSentinelFile": "a\0b"}),
        ] {
            let mut value = bad.clone();
            let err = normalize_and_validate_delete_policy_options(&mut value).unwrap_err();
            assert!(
                matches!(err, AppError::ValidationError(_)),
                "expected ValidationError for {bad}, got {err:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn library_roots_bounds_hung_unrelated_mounts_and_skips_unsafe_pruning() {
        let tmp = tempfile::tempdir().unwrap();
        let healthy_root = tmp.path().join("healthy");
        let empty_movie_dir = healthy_root.join("Movie A (2024)");
        tokio::fs::create_dir_all(&empty_movie_dir).await.unwrap();
        let canon_healthy = tokio::fs::canonicalize(&healthy_root).await.unwrap();
        let canon_empty_dir = tokio::fs::canonicalize(&empty_movie_dir).await.unwrap();
        let missing_root = tmp.path().join("missing");
        let hung_root = PathBuf::from("/mnt/hung-fuse-library");

        let libraries = vec![
            (1_i64, vec![healthy_root.to_string_lossy().into_owned()]),
            (2_i64, vec![missing_root.to_string_lossy().into_owned()]),
            (3_i64, vec![hung_root.to_string_lossy().into_owned()]),
        ];
        let healthy_key = healthy_root.clone();
        let missing_key = missing_root.clone();
        let hung_key = hung_root.clone();
        let resolved_healthy = canon_healthy.clone();

        let started = tokio::time::Instant::now();
        let roots = LibraryRoots::from_library_paths(
            1,
            libraries,
            Duration::from_secs(5),
            move |path: PathBuf| {
                let healthy_key = healthy_key.clone();
                let missing_key = missing_key.clone();
                let hung_key = hung_key.clone();
                let resolved_healthy = resolved_healthy.clone();
                async move {
                    if path == healthy_key {
                        Ok(resolved_healthy)
                    } else if path == missing_key {
                        Err(std::io::Error::new(
                            std::io::ErrorKind::NotFound,
                            "not found",
                        ))
                    } else if path == hung_key {
                        std::future::pending::<std::io::Result<PathBuf>>().await
                    } else {
                        Err(std::io::Error::other("unexpected path"))
                    }
                }
            },
        )
        .await;

        assert_eq!(started.elapsed(), Duration::from_secs(5));
        assert_eq!(roots.unverified_roots(), std::slice::from_ref(&hung_root));
        assert!(!roots.is_prunable_subdir(&canon_empty_dir));

        roots
            .prune_empty_parent_dirs(&[empty_movie_dir.join("movie.mkv")])
            .await;
        assert!(tokio::fs::try_exists(&empty_movie_dir).await.unwrap());
    }
}
