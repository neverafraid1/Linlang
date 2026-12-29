//! LibraryService + LibraryStructureService route handlers.

use crate::error::{AppError, AppResult};
use emby_core::state::{FsEvent, FsEventKind};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::library_helpers::{
    create_library_options, duplicate_locations, options_with_path_infos, stored_path_info,
    updated_library_options, validate_library_paths,
};
use crate::library_helpers::{
    update_path_info, validate_added_library_path, virtual_folder_library_options,
};
#[cfg(test)]
use emby_catalog::presentation::emby_date;

use super::LibraryAdmin;
use crate::library_helpers::{ensure_system_boxsets_library_for_state, load_visible_libraries};
use emby_catalog::libraries::{collection_folder_items, library_primary_image_tags};

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct RefreshLibraryQuery {
    directory: Option<String>,
    // Clients receive a library's stable public numeric ID. Accept UUIDs too
    // for internal callers, then resolve both forms through the shared lookup.
    // Deserializing directly as UUID used to silently discard a numeric ID and
    // turn a single-library refresh into an accidental full refresh.
    library_id: Option<String>,
}

pub async fn refresh_library(state: &LibraryAdmin, query: RefreshLibraryQuery) -> AppResult<()> {
    let directory = query
        .directory
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(std::path::PathBuf::from);
    if let Some(library_id) = query.library_id.as_deref() {
        let library = virtual_folder_by_id(state, library_id).await?;
        if library.is_virtual() || emby_db::repo::libraries::is_boxsets_library(&library) {
            return Ok(());
        }
        enqueue_library_refresh(
            state,
            Some(library.id),
            directory.unwrap_or_else(|| std::path::PathBuf::from("/")),
        )
        .await?;
    } else if let Some(directory) = directory {
        let libraries = emby_db::repo::libraries::get_all(&state.db).await?;
        for library_id in libraries_for_media_path(&libraries, &directory) {
            enqueue_library_refresh(state, Some(library_id), directory.clone()).await?;
        }
    } else {
        enqueue_library_refresh(state, None, std::path::PathBuf::from("/")).await?;
    }
    Ok(())
}

async fn enqueue_library_refresh(
    state: &LibraryAdmin,
    library_id: Option<i64>,
    path: impl Into<std::path::PathBuf>,
) -> AppResult<()> {
    state
        .indexing
        .fs_event_tx
        .send(FsEvent {
            library_id,
            path: path.into(),
            kind: FsEventKind::ManualRefresh,
        })
        .await
        .map_err(|_| AppError::ServiceUnavailable("媒体库扫描队列暂不可用".into()))
}

fn refresh_requested(query_value: Option<bool>, body: &Value) -> bool {
    query_value.unwrap_or_else(|| {
        body.get("RefreshLibrary")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    })
}

pub async fn media_updated(
    state: &LibraryAdmin,
    user_id: uuid::Uuid,
    body: Value,
) -> AppResult<()> {
    let libraries = load_visible_libraries(state, user_id).await?;

    if let Some(updates) = body.get("Updates").and_then(|v| v.as_array()) {
        for update in updates {
            let Some(path_str) = update
                .get("Path")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|path| !path.is_empty())
            else {
                continue;
            };
            let kind = media_update_kind(update.get("UpdateType").and_then(Value::as_str));
            for library_id in libraries_for_media_path(&libraries, std::path::Path::new(path_str)) {
                state
                    .indexing
                    .fs_event_tx
                    .send(FsEvent {
                        library_id: Some(library_id),
                        path: std::path::PathBuf::from(path_str),
                        kind: kind.clone(),
                    })
                    .await
                    .map_err(|_| AppError::ServiceUnavailable("媒体库扫描队列暂不可用".into()))?;
            }
        }
    }
    Ok(())
}

fn media_update_kind(update_type: Option<&str>) -> FsEventKind {
    match update_type
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "created" | "added" => FsEventKind::Created,
        "deleted" | "removed" => FsEventKind::Deleted,
        _ => FsEventKind::Modified,
    }
}

fn libraries_for_media_path(
    libraries: &[emby_db::models::LibraryRow],
    media_path: &std::path::Path,
) -> Vec<i64> {
    let mut matches = std::collections::HashSet::new();
    for library in libraries {
        let Some(paths) = library.paths.as_array() else {
            continue;
        };
        if paths.iter().filter_map(Value::as_str).any(|root| {
            let root = root.trim();
            !root.is_empty() && media_path.starts_with(std::path::Path::new(root))
        }) {
            matches.insert(library.id);
        }
    }
    let mut matches: Vec<_> = matches.into_iter().collect();
    matches.sort_unstable();
    matches
}

pub async fn get_media_folders(state: &LibraryAdmin, user_id: uuid::Uuid) -> AppResult<Value> {
    let libs = load_visible_libraries(state, user_id).await?;
    let items = collection_folder_items(&state.db, &state.server_id, &libs, false).await?;
    let total = items.len();
    Ok(json!({ "Items": items, "TotalRecordCount": total }))
}

pub async fn get_physical_paths(state: &LibraryAdmin) -> AppResult<Vec<String>> {
    let libs = emby_db::repo::libraries::get_all(&state.db).await?;
    let mut paths: Vec<String> = Vec::new();
    for lib in &libs {
        if let Some(arr) = lib.paths.as_array() {
            for p in arr {
                if let Some(s) = p.as_str() {
                    paths.push(s.to_string());
                }
            }
        }
    }
    Ok(paths)
}

pub async fn get_selectable_folders(state: &LibraryAdmin) -> AppResult<Vec<Value>> {
    let libs = emby_db::repo::libraries::get_all(&state.db).await?;
    let items: Vec<Value> = libs
        .iter()
        .map(|lib| {
            let sub_folders: Vec<Value> = lib
                .paths
                .as_array()
                .map(|paths| {
                    paths
                        .iter()
                        .enumerate()
                        .filter_map(|(idx, path)| {
                            let path = path.as_str()?;
                            Some(json!({
                                "Name": std::path::Path::new(path)
                                    .file_name()
                                    .and_then(|v| v.to_str())
                                    .unwrap_or(path),
                                "Id": format!("{}:{idx}", lib.id),
                                "Path": path,
                                "IsUserAccessConfigurable": true,
                            }))
                        })
                        .collect()
                })
                .unwrap_or_default();
            json!({
                "Name": lib.name,
                "Id": lib.id.to_string(),
                "Guid": lib.id.to_string(),
                "SubFolders": sub_folders,
                "IsUserAccessConfigurable": true,
            })
        })
        .collect();
    Ok(items)
}

async fn build_virtual_folder_items(state: &LibraryAdmin) -> AppResult<Vec<Value>> {
    let _ = ensure_system_boxsets_library_for_state(state).await?;
    let mut libs = emby_db::repo::libraries::get_all(&state.db).await?;
    if libs
        .iter()
        .any(emby_db::repo::libraries::is_system_boxsets_library)
        && !emby_db::repo::collections::exists_any(&state.db).await?
    {
        libs.retain(|lib| !emby_db::repo::libraries::is_system_boxsets_library(lib));
    }
    let primary_image_tags = library_primary_image_tags(
        &state.db,
        &libs.iter().map(|library| library.id).collect::<Vec<_>>(),
    )
    .await?;
    let mut items = Vec::with_capacity(libs.len());
    for lib in &libs {
        let primary_image = primary_image_tags
            .get(&lib.id)
            .map(|tag| (lib.id.to_string(), tag.clone()));
        let mut folder = serde_json::Map::new();
        folder.insert("Name".into(), json!(lib.name));
        folder.insert("Id".into(), json!(lib.id.to_string()));
        folder.insert("Guid".into(), json!(lib.id.to_string()));
        folder.insert("CollectionType".into(), json!(lib.r#type));
        folder.insert(
            "Locations".into(),
            json!(
                lib.paths
                    .as_array()
                    .map(|a| a.iter().filter_map(|v| v.as_str()).collect::<Vec<_>>())
                    .unwrap_or_default()
            ),
        );
        folder.insert(
            "LibraryOptions".into(),
            virtual_folder_library_options(&lib.options, &lib.r#type, &lib.paths),
        );
        folder.insert("ItemId".into(), json!(lib.id.to_string()));
        if lib.is_virtual() || emby_db::repo::libraries::is_boxsets_library(lib) {
            folder.insert("IsVirtual".into(), json!(true));
            if let Some(cfg) = lib.virtual_library_config()? {
                folder.insert(
                    "VirtualLibraryConfig".into(),
                    json!(super::rules::config_to_dto(&cfg)),
                );
            }
        }
        if let Some((primary_item_id, primary_tag)) = primary_image {
            folder.insert("PrimaryImageItemId".into(), json!(primary_item_id));
            folder.insert("PrimaryImageTag".into(), json!(primary_tag));
        }
        items.push(Value::Object(folder));
    }
    Ok(items)
}

pub async fn get_virtual_folders(state: &LibraryAdmin) -> AppResult<Vec<Value>> {
    build_virtual_folder_items(state).await
}

pub async fn query_virtual_folders(state: &LibraryAdmin) -> AppResult<Value> {
    let items = build_virtual_folder_items(state).await?;
    let total = items.len() as i64;
    Ok(json!({ "Items": items, "TotalRecordCount": total }))
}

fn required_path_error(parameter: &str) -> AppError {
    AppError::MissingParameter(parameter.to_owned())
}

async fn virtual_folder_by_id(
    state: &LibraryAdmin,
    id_str: &str,
) -> AppResult<emby_db::models::LibraryRow> {
    let trimmed = id_str.trim();
    let id = trimmed
        .parse::<i64>()
        .map_err(|_| AppError::InvalidMediaId)?;
    let library = if crate::resource_ids::parse_media_id(trimmed).is_some() {
        emby_db::repo::libraries::get_by_id(&state.db, id).await?
    } else {
        None
    };
    library.ok_or(AppError::MissingObject)
}

fn body_id_string(body: &Value) -> Option<String> {
    match body.get("Id") {
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Number(n)) => n.as_i64().map(|id| id.to_string()),
        _ => None,
    }
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct CreateVirtualFolderQuery {
    name: Option<String>,
    collection_type: Option<String>,
    refresh_library: Option<bool>,
}

pub async fn create_virtual_folder(
    state: &LibraryAdmin,
    q: CreateVirtualFolderQuery,
    body: Value,
) -> AppResult<()> {
    let name = q
        .name
        .or_else(|| body.get("Name").and_then(|v| v.as_str()).map(String::from))
        .ok_or_else(|| AppError::ValidationError("Name is required".into()))?;
    let collection_type = q
        .collection_type
        .or_else(|| {
            body.get("CollectionType")
                .and_then(|v| v.as_str())
                .map(String::from)
        })
        .unwrap_or_else(|| "movies".into());
    let paths: Vec<String> = match body.get("Paths") {
        None | Some(Value::Null) => Vec::new(),
        Some(raw) => serde_json::from_value(raw.clone())
            .map_err(|_| AppError::ValidationError("Paths must be a list of directories".into()))?,
    };
    if collection_type.eq_ignore_ascii_case("boxsets") && !paths.is_empty() {
        return Err(AppError::ValidationError(
            "合集媒体库不支持管理物理目录".into(),
        ));
    }
    validate_library_paths(&paths).await?;
    let options = options_with_path_infos(
        &create_library_options(body.get("LibraryOptions"), &collection_type),
        paths
            .iter()
            .map(|path| stored_path_info(path, None))
            .collect(),
    );
    let refresh_library = refresh_requested(q.refresh_library, &body);
    let id = emby_db::repo::libraries::insert(
        &state.db,
        &name,
        &collection_type,
        &json!(paths),
        &options,
    )
    .await?;
    state.invalidate_all_visible_library_ids().await;
    state.indexing.notify_library_watchers();
    if refresh_library {
        enqueue_library_refresh(state, Some(id), std::path::PathBuf::from("/")).await?;
    }
    Ok(())
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct DeleteVirtualFolderQuery {
    name: Option<String>,
    id: Option<String>,
    refresh_library: Option<bool>,
}

pub async fn delete_virtual_folder(
    state: &LibraryAdmin,
    q: DeleteVirtualFolderQuery,
) -> AppResult<()> {
    let id_str = q.id.as_deref().ok_or(AppError::MissingObject)?;
    let library = virtual_folder_by_id(state, id_str).await?;
    use emby_catalog::library_admin::{LibraryAdminService, LibraryDeleteIntent};
    let deleted = LibraryAdminService::new(&state.db)
        .delete(library.id, LibraryDeleteIntent::Administrator)
        .await?;
    state.library_removed(deleted).await;
    Ok(())
}

pub async fn rename_virtual_folder(state: &LibraryAdmin, body: Value) -> AppResult<()> {
    let id_str = body_id_string(&body).ok_or(AppError::InvalidMediaId)?;
    let library = virtual_folder_by_id(state, &id_str).await?;
    if let Some(new_name) = body.get("NewName").and_then(Value::as_str) {
        if let Some(id) = library
            .virtual_library_config()?
            .and_then(|config| config.external_list_id)
        {
            use crate::external_lists::{ListAction, execute};
            execute(
                state,
                ListAction::RenameLibrary {
                    id,
                    library_id: library.id,
                    name: new_name,
                },
            )
            .await?;
        } else {
            emby_db::repo::libraries::update(&state.db, library.id, Some(new_name), None, None)
                .await?;
            state.media_cache.invalidate_media_read_cache().await;
            state.indexing.notify_library_watchers();
        }
    }
    Ok(())
}

enum PathAction {
    Add(Option<Value>),
    Remove,
    Update(Value),
}

/// PathInfos are positional. Never filter a malformed entry and shift its
/// credentials to a different mount during a read-modify-write.
fn locked_locations(library: &emby_db::models::LibraryRow) -> AppResult<(Vec<String>, Vec<Value>)> {
    let invalid =
        || AppError::InternalError(format!("Invalid stored paths for library {}", library.id));
    let paths: Vec<String> =
        serde_json::from_value(library.paths.clone()).map_err(|_| invalid())?;
    if duplicate_locations(&paths) {
        return Err(invalid());
    }
    let options = library.options.as_object().ok_or_else(invalid)?;
    let infos = match options.get("PathInfos") {
        Some(value) => value.as_array().ok_or_else(invalid)?.as_slice(),
        None => &[],
    };
    // Empty PathInfos is the Emby default for libraries without mount metadata.
    if infos.is_empty() {
        let infos = paths.iter().map(|p| stored_path_info(p, None)).collect();
        return Ok((paths, infos));
    }
    if infos.len() != paths.len()
        || infos.iter().zip(&paths).any(|(info, path)| {
            info.get("Path").and_then(Value::as_str) != Some(path.as_str())
                || ["Username", "Password", "NetworkPath"].iter().any(|key| {
                    info.get(*key)
                        .is_some_and(|v| !v.is_string() && !v.is_null())
                })
        })
    {
        return Err(invalid());
    }
    Ok((paths, infos.to_vec()))
}

type LocationEdit = Option<(Option<Value>, Option<Value>)>;

impl PathAction {
    fn validate_library(library: &emby_db::models::LibraryRow) -> AppResult<()> {
        if library.is_virtual() {
            return Err(AppError::ValidationError(
                "虚拟媒体库不支持管理物理目录".into(),
            ));
        }
        if emby_db::repo::libraries::is_boxsets_library(library) {
            return Err(AppError::ValidationError(
                "合集媒体库不支持管理物理目录".into(),
            ));
        }
        Ok(())
    }
    fn apply(&self, library: &emby_db::models::LibraryRow, path: &str) -> AppResult<LocationEdit> {
        Self::validate_library(library)?;
        let (mut paths, mut infos) = locked_locations(library)?;
        match self {
            Self::Add(info) => {
                if paths.iter().any(|p| p == path) {
                    return Err(AppError::ValidationError("Duplicate library path".into()));
                }
                paths.push(path.to_owned());
                infos.push(stored_path_info(path, info.as_ref()));
            }
            Self::Remove => {
                paths.retain(|existing| existing != path);
                infos.retain(|info| info["Path"] != path);
            }
            Self::Update(patch) => {
                let Some(index) = paths.iter().position(|p| p == path) else {
                    return Ok(None);
                };
                update_path_info(&mut infos[index], patch);
            }
        }
        let new_paths = (!matches!(self, Self::Update(_))).then(|| json!(paths));
        Ok(Some((
            new_paths,
            Some(options_with_path_infos(&library.options, infos)),
        )))
    }
}

async fn change_path(
    state: &LibraryAdmin,
    id: &str,
    path: String,
    action: PathAction,
    refresh: bool,
) -> AppResult<()> {
    let library = virtual_folder_by_id(state, id).await?;
    if matches!(action, PathAction::Add(_)) {
        PathAction::validate_library(&library)?;
        validate_added_library_path(&path).await?;
    }
    let scan = refresh.then(|| path.clone());
    commit_locations(state, library.id, scan, move |locked| {
        action.apply(locked, &path)
    })
    .await
}

async fn commit_locations(
    state: &LibraryAdmin,
    id: i64,
    refresh_path: Option<String>,
    edit: impl FnOnce(&emby_db::models::LibraryRow) -> AppResult<LocationEdit> + Send + 'static,
) -> AppResult<()> {
    let owner = state.clone();
    state
        .jobs
        .run_owned(async move {
            let tx = emby_db::begin_tx(&owner.db).await?;
            let changed = emby_db::repo::libraries::update_locked_with_tx(&tx, id, edit)
                .await?
                .ok_or(AppError::MissingObject)?;
            tx.commit().await?;
            if changed {
                owner.indexing.notify_library_watchers();
                owner.media_cache.invalidate_media_read_cache().await;
                if let Some(path) = refresh_path {
                    enqueue_library_refresh(&owner, Some(id), path).await?;
                }
            }
            Ok(())
        })
        .await
}

pub async fn add_virtual_folder_path(state: &LibraryAdmin, body: Value) -> AppResult<()> {
    let id = body_id_string(&body).ok_or(AppError::InvalidMediaId)?;
    let info = body.get("PathInfo").filter(|value| !value.is_null());
    let path = info
        .unwrap_or(&body)
        .get("Path")
        .and_then(Value::as_str)
        .ok_or_else(|| required_path_error("path"))?;
    change_path(
        state,
        &id,
        path.to_owned(),
        PathAction::Add(info.cloned()),
        refresh_requested(None, &body),
    )
    .await
}

pub async fn remove_virtual_folder_path(
    state: &LibraryAdmin,
    q: RemovePathQuery,
    body: Option<Value>,
) -> AppResult<()> {
    // openapi.json: DELETE /Library/VirtualFolders/Paths — params in query or body
    let refresh_library = body
        .as_ref()
        .map(|body| refresh_requested(q.refresh_library, body))
        .unwrap_or_else(|| q.refresh_library.unwrap_or(false));
    let id_str =
        q.id.clone()
            .or_else(|| body.as_ref().and_then(body_id_string));
    let path_str = q.path.as_deref().or_else(|| {
        body.as_ref()
            .and_then(|b| b.get("Path").and_then(|v| v.as_str()))
    });

    let id_str = id_str.ok_or(AppError::MissingObject)?;
    let path = path_str.ok_or_else(|| required_path_error("mediaPath"))?;
    change_path(
        state,
        &id_str,
        path.to_owned(),
        PathAction::Remove,
        refresh_library,
    )
    .await
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct RemovePathQuery {
    id: Option<String>,
    path: Option<String>,
    refresh_library: Option<bool>,
}

pub async fn update_virtual_folder_path(state: &LibraryAdmin, body: Value) -> AppResult<()> {
    let id = body_id_string(&body).ok_or(AppError::MissingObject)?;
    let info = body
        .get("PathInfo")
        .ok_or_else(|| required_path_error("path"))?;
    let Some(path) = info.get("Path").and_then(Value::as_str) else {
        return Ok(());
    };
    change_path(
        state,
        &id,
        path.to_owned(),
        PathAction::Update(info.clone()),
        false,
    )
    .await
}

pub async fn update_library_options(state: &LibraryAdmin, body: Value) -> AppResult<()> {
    let id_str = body_id_string(&body).ok_or(AppError::InvalidMediaId)?;
    let library = virtual_folder_by_id(state, &id_str).await?;
    let Some(options) = body.get("LibraryOptions").cloned() else {
        return Ok(());
    };
    commit_locations(state, library.id, None, move |locked| {
        let persisted_options = updated_library_options(&options, &locked.r#type);
        let (_, infos) = locked_locations(locked)?;
        Ok(Some((
            None,
            Some(options_with_path_infos(&persisted_options, infos)),
        )))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::{
        PathAction, RefreshLibraryQuery, create_library_options, emby_date,
        libraries_for_media_path, media_update_kind, options_with_path_infos, refresh_requested,
        update_path_info, updated_library_options, virtual_folder_library_options,
    };
    use crate::library_helpers::{public_path_infos, stored_path_infos};
    use chrono::{TimeZone, Timelike, Utc};
    use emby_core::state::FsEventKind;
    use emby_db::models::LibraryRow;
    use serde_json::json;

    fn library(id: i64, paths: serde_json::Value) -> LibraryRow {
        LibraryRow {
            kind: "physical".into(),
            external_list_id: None,
            id,
            name: "test".into(),
            r#type: "movies".into(),
            paths,
            options: json!({}),
            created_at: Utc::now(),
            last_scan_at: None,
        }
    }

    #[test]
    fn fresh_library_options_use_embys_empty_provider_response_shape() {
        let persisted = create_library_options(None, "movies");
        let response = virtual_folder_library_options(&persisted, "movies", &json!([]));
        let internal = emby_core::library_options::effective_library_options(&persisted, "movies");

        assert_eq!(response["TypeOptions"], json!([]));
        assert_eq!(response["DisabledSubtitleFetchers"], json!([]));
        assert!(response.get("PreferredMetadataLanguage").is_none());
        assert_eq!(internal["TypeOptions"][0]["Type"], json!("Movie"));
    }

    #[test]
    fn partial_library_options_update_uses_embys_fresh_option_shape() {
        let persisted =
            updated_library_options(&json!({ "EnableRealtimeMonitor": false }), "movies");
        let response = virtual_folder_library_options(&persisted, "movies", &json!([]));

        assert_eq!(response["EnableRealtimeMonitor"], json!(false));
        assert_eq!(response["TypeOptions"], json!([]));
        assert_eq!(response["DisabledSubtitleFetchers"], json!([]));
        assert!(response.get("PreferredMetadataLanguage").is_none());
        assert!(response.get("ContentType").is_none());
    }

    #[test]
    fn path_actions_keep_mount_credentials_and_reject_ambiguous_rows() -> crate::AppResult<()> {
        let mut row = library(1, json!(["/a", "/b"]));
        let secret = json!({"Path":"/b","Password":"secret","Extra":1});
        row.options = json!({"PathInfos":[{"Path":"/a"},secret]});
        let removed = PathAction::Remove.apply(&row, "/a")?;
        assert_eq!(
            removed,
            Some((Some(json!(["/b"])), Some(json!({"PathInfos":[secret]}))))
        );
        let renamed = PathAction::Update(json!({"NetworkPath":"mapped"})).apply(&row, "/b")?;
        let opts = renamed
            .and_then(|(_, opts)| opts)
            .ok_or(crate::AppError::MissingObject)?;
        assert_eq!(opts["PathInfos"][1]["Password"], "secret");
        assert_eq!(opts["PathInfos"][1]["Extra"], 1);
        assert!(PathAction::Add(None).apply(&row, "/b").is_err());
        let duplicate = library(2, json!(["/a", "/a"]));
        assert!(PathAction::Remove.apply(&duplicate, "/a").is_err());
        assert!(
            PathAction::Update(json!({}))
                .apply(&duplicate, "/a")
                .is_err()
        );
        row.paths = json!([null, "/b"]);
        assert!(PathAction::Add(None).apply(&row, "/c").is_err());
        row.paths = json!(["/b", "/a"]);
        assert!(PathAction::Remove.apply(&row, "/a").is_err());
        Ok(())
    }

    #[test]
    fn media_path_infos_follow_locations_and_redact_credentials() {
        let paths = vec!["/tmp".to_owned(), "/tmp".to_owned(), "/var".to_owned()];
        let options = json!({
            "PathInfos": [
                { "Path": "/wrong", "NetworkPath": "//first", "Username": "user", "Password": "secret" },
                { "Path": "/wrong" },
                { "Path": "/wrong", "NetworkPath": "" }
            ]
        });

        let stored = stored_path_infos(&paths, &options);
        assert_eq!(stored[0]["Path"], json!("/tmp"));
        assert_eq!(stored[0]["Username"], json!("user"));
        assert_eq!(stored[2]["NetworkPath"], json!(""));
        assert_eq!(
            json!(public_path_infos(&paths, &options)),
            json!([
                { "Path": "/tmp", "NetworkPath": "//first" },
                { "Path": "/tmp" },
                { "Path": "/var", "NetworkPath": "" }
            ])
        );

        let persisted = options_with_path_infos(&json!({ "Other": true }), stored);
        assert_eq!(persisted["PathInfos"][1]["Path"], json!("/tmp"));
        assert_eq!(persisted["Other"], json!(true));
    }

    #[test]
    fn media_path_edits_preserve_omitted_credentials_and_allow_explicit_changes() {
        let mut info = json!({
            "Path": "/media", "NetworkPath": "//old", "Username": "user", "Password": "secret"
        });
        update_path_info(
            &mut info,
            &json!({ "Path": "/media", "NetworkPath": "//new" }),
        );
        assert_eq!(info["NetworkPath"], "//new");
        assert_eq!(info["Username"], "user");
        assert_eq!(info["Password"], "secret");

        update_path_info(&mut info, &json!({ "Password": "replacement" }));
        assert_eq!(info["Username"], "user");
        assert_eq!(info["Password"], "replacement");
        update_path_info(&mut info, &json!({ "Username": "other" }));
        assert_eq!(info["Username"], "other");
        assert_eq!(info["Password"], "replacement");

        update_path_info(&mut info, &json!({ "Username": "", "Password": null }));
        assert_eq!(info, json!({ "Path": "/media", "NetworkPath": "//new" }));
    }

    #[test]
    fn media_update_path_targets_only_containing_libraries() {
        let movies = 10_i64;
        let shows = 11_i64;
        let duplicate_root = 12_i64;
        let libraries = vec![
            library(movies, json!(["/media/movies"])),
            library(shows, json!(["/media/shows"])),
            library(
                duplicate_root,
                json!(["/media/movies", "/media/movies/duplicates"]),
            ),
        ];

        assert_eq!(
            libraries_for_media_path(
                &libraries,
                std::path::Path::new("/media/movies/Fight Club (1999).mkv")
            ),
            vec![movies, duplicate_root]
        );
        assert!(
            libraries_for_media_path(&libraries, std::path::Path::new("/media/movie-trailers"))
                .is_empty()
        );
        assert!(
            libraries_for_media_path(&libraries, std::path::Path::new("/unknown/file.mkv"))
                .is_empty()
        );
    }

    #[test]
    fn media_update_type_maps_to_filesystem_event() {
        assert!(matches!(
            media_update_kind(Some("Created")),
            FsEventKind::Created
        ));
        assert!(matches!(
            media_update_kind(Some("Modified")),
            FsEventKind::Modified
        ));
        assert!(matches!(
            media_update_kind(Some("Deleted")),
            FsEventKind::Deleted
        ));
        assert!(matches!(media_update_kind(None), FsEventKind::Modified));
    }

    #[test]
    fn refresh_library_accepts_body_and_query_forms() {
        assert!(refresh_requested(None, &json!({ "RefreshLibrary": true })));
        assert!(refresh_requested(Some(true), &json!({})));
        assert!(!refresh_requested(None, &json!({})));
        assert!(!refresh_requested(
            Some(false),
            &json!({ "RefreshLibrary": true })
        ));
    }

    #[test]
    fn refresh_library_query_accepts_an_explicit_library_id() {
        let query: RefreshLibraryQuery =
            serde_urlencoded::from_str("LibraryId=42&Directory=%2Fmedia%2Ftv").unwrap();

        assert_eq!(query.library_id.as_deref(), Some("42"));
        assert_eq!(query.directory.as_deref(), Some("/media/tv"));
    }

    #[test]
    fn refresh_library_query_preserves_public_library_id() {
        let query: RefreshLibraryQuery = serde_urlencoded::from_str("LibraryId=106070").unwrap();

        assert_eq!(query.library_id.as_deref(), Some("106070"));
    }

    #[test]
    fn emby_date_uses_reference_tick_precision() {
        let midnight = Utc.with_ymd_and_hms(2026, 4, 1, 0, 0, 0).unwrap();
        assert_eq!(emby_date(midnight), "2026-04-01T00:00:00.0000000Z");

        let with_fraction = Utc
            .with_ymd_and_hms(2026, 7, 11, 0, 54, 5)
            .unwrap()
            .with_nanosecond(57_224_100)
            .unwrap();
        assert_eq!(emby_date(with_fraction), "2026-07-11T00:54:05.0572241Z");
    }
}
