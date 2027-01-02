//! LibraryService + LibraryStructureService route handlers.

use crate::error::{AppError, AppResult};
use emby_core::state::{FsEvent, FsEventKind};
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::Path;

use crate::library_helpers::{
    create_library_options, libraries_for_media_path, library_paths,
    normalize_and_validate_delete_policy_options, options_with_path_infos, physical_library_paths,
    stored_path_info, stored_path_infos, update_path_info, updated_library_options,
    valid_mount_fields, validate_added_library_path, validate_library_paths,
    validate_physical_library_path, virtual_folder_library_options,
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
    // Keep the original input so an invalid ID cannot turn a targeted
    // refresh into an accidental full refresh.
    library_id: Option<String>,
}

/// Returns `true` iff `dir` is strictly inside at least one configured physical
/// root of the library and does NOT equal or enclose any configured root.
fn is_strict_library_subdir(roots: &[String], dir: &Path) -> bool {
    if !dir.is_absolute()
        || dir
            .components()
            .any(|component| component == std::path::Component::ParentDir)
    {
        return false;
    }
    let contained = roots.iter().any(|root| dir.starts_with(Path::new(root)));
    let equals_or_encloses_root = roots.iter().any(|root| Path::new(root).starts_with(dir));
    contained && !equals_or_encloses_root
}

fn plan_refresh_event(
    roots: &[String],
    directory: Option<&Path>,
) -> (std::path::PathBuf, FsEventKind) {
    match directory {
        Some(dir) if is_strict_library_subdir(roots, dir) => {
            (dir.to_path_buf(), FsEventKind::ManualDirectoryRefresh)
        }
        Some(dir) => (dir.to_path_buf(), FsEventKind::ManualRefresh),
        None => (std::path::PathBuf::from("/"), FsEventKind::ManualRefresh),
    }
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
        let roots = library_paths(&library)?;
        let (path, kind) = plan_refresh_event(&roots, directory.as_deref());
        enqueue_library_refresh(state, Some(library.id), path, kind).await?;
    } else if let Some(directory) = directory {
        let libraries = physical_library_paths(&state.db, None).await?;
        for library_id in libraries_for_media_path(&libraries, &directory) {
            let roots = libraries
                .iter()
                .find(|(id, _)| *id == library_id)
                .map(|(_, paths)| paths.as_slice())
                .unwrap_or(&[]);
            let (path, kind) = plan_refresh_event(roots, Some(&directory));
            enqueue_library_refresh(state, Some(library_id), path, kind).await?;
        }
    } else {
        enqueue_library_refresh(
            state,
            None,
            std::path::PathBuf::from("/"),
            FsEventKind::ManualRefresh,
        )
        .await?;
    }
    Ok(())
}

async fn enqueue_library_refresh(
    state: &LibraryAdmin,
    library_id: Option<i64>,
    path: impl Into<std::path::PathBuf>,
    kind: FsEventKind,
) -> AppResult<()> {
    state
        .indexing
        .fs_event_tx
        .send(FsEvent {
            library_id,
            path: path.into(),
            kind,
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
    if let Some(updates) = body
        .get("Updates")
        .and_then(Value::as_array)
        .filter(|items| !items.is_empty())
    {
        let access =
            emby_catalog::access::UserAccessContext::load(state.catalog_access(), user_id).await?;
        let libraries =
            physical_library_paths(&state.db, Some(&access.visible_library_ids)).await?;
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

pub async fn get_media_folders(state: &LibraryAdmin, user_id: uuid::Uuid) -> AppResult<Value> {
    let libs = load_visible_libraries(state, user_id).await?;
    let mut items =
        collection_folder_items(&state.db, &state.server_id, &libs, false, true).await?;
    crate::cover_generator::filter_library_tags(&state.db, user_id, &mut items).await?;
    let total = items.len();
    Ok(json!({ "Items": items, "TotalRecordCount": total }))
}

pub async fn get_physical_paths(state: &LibraryAdmin) -> AppResult<Vec<String>> {
    Ok(physical_library_paths(&state.db, None)
        .await?
        .into_iter()
        .flat_map(|(_, paths)| paths)
        .collect())
}

pub async fn get_selectable_folders(state: &LibraryAdmin) -> AppResult<Vec<Value>> {
    let libs = emby_db::repo::libraries::get_all(&state.db).await?;
    libs.iter()
        .map(|lib| {
            let paths = library_paths(lib)?;
            let sub_folders: Vec<_> = paths.iter().enumerate().map(|(idx,path)| json!({
            "Name": std::path::Path::new(path).file_name().and_then(|v| v.to_str()).unwrap_or(path),
            "Id": format!("{}:{idx}", lib.id),
            "Path": path,
            "IsUserAccessConfigurable": true,
        })).collect();
            Ok(json!({
                "Name": lib.name,
                "Id": lib.id.to_string(),
                "Guid": lib.id.to_string(),
                "SubFolders": sub_folders,
                "IsUserAccessConfigurable": true,
            }))
        })
        .collect()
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
        let (paths, infos) = library_locations(lib)?;
        folder.insert("Locations".into(), json!(paths));
        folder.insert(
            "LibraryOptions".into(),
            virtual_folder_library_options(&lib.options, &lib.r#type, &infos),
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
    crate::cover_generator::filter_library_tags(&state.db, uuid::Uuid::nil(), &mut items).await?;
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

fn virtual_folder_id(raw: &str) -> AppResult<i64> {
    if !crate::resource_ids::is_well_formed_media_id(raw) {
        return Err(AppError::InvalidMediaId);
    }
    crate::resource_ids::parse_media_id(raw).ok_or(AppError::MissingObject)
}

async fn virtual_folder_by_id(
    state: &LibraryAdmin,
    id_str: &str,
) -> AppResult<emby_db::models::LibraryRow> {
    emby_db::repo::libraries::get_by_id(&state.db, virtual_folder_id(id_str)?)
        .await?
        .ok_or(AppError::MissingObject)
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

fn folder_name(value: Option<&str>) -> AppResult<&str> {
    value
        .filter(|name| !name.trim().is_empty())
        .ok_or_else(|| AppError::ValidationError("Name is required".into()))
}

fn library_options(body: &Value) -> AppResult<Option<Value>> {
    let Some(value) = body.get("LibraryOptions") else {
        return Ok(None);
    };
    crate::enhancements::validate_library_enhancements(value)?;
    let mut normalized = value.clone();
    normalize_and_validate_delete_policy_options(&mut normalized)?;
    Ok(Some(normalized))
}

pub async fn create_virtual_folder(
    state: &LibraryAdmin,
    q: CreateVirtualFolderQuery,
    body: Value,
) -> AppResult<()> {
    let name = folder_name(q.name.as_deref().or_else(|| body.get("Name")?.as_str()))?;
    let collection_type = q
        .collection_type
        .or_else(|| {
            body.get("CollectionType")
                .and_then(|v| v.as_str())
                .map(String::from)
        })
        .unwrap_or_else(|| "movies".into());
    let collection_type =
        emby_core::library_options::canonicalize_collection_type(&collection_type);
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
    let supplied = library_options(&body)?;
    let options = create_library_options(supplied.as_ref(), &collection_type);
    let infos = stored_path_infos(&paths, &options)
        .ok_or_else(|| AppError::ValidationError("PathInfos must match Paths".into()))?;
    validate_library_paths(&paths).await?;
    let options = options_with_path_infos(&options, infos);
    let refresh_library = refresh_requested(q.refresh_library, &body);
    let id = emby_db::repo::libraries::insert(
        &state.db,
        name,
        &collection_type,
        &json!(paths),
        &options,
    )
    .await?;
    state.invalidate_all_visible_library_ids().await;
    state.indexing.notify_library_watchers();
    if refresh_library {
        enqueue_library_refresh(
            state,
            Some(id),
            std::path::PathBuf::from("/"),
            FsEventKind::ManualRefresh,
        )
        .await?;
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

async fn run_library_delete_owned<F, Fut>(
    state: &LibraryAdmin,
    library_id: i64,
    delete_op: F,
) -> AppResult<()>
where
    F: FnOnce(emby_db::PgPool) -> Fut + Send + 'static,
    Fut: Future<Output = AppResult<emby_catalog::library_admin::DeletedLibrary>> + Send,
{
    let owner = state.clone();
    state
        .jobs
        .run_owned(async move {
            let gate = owner.indexing.library_scan_lock(library_id);
            let mutation = gate.lock_owned().await;
            if owner.indexing.is_library_import_active(library_id) {
                return Err(AppError::Conflict("Library import in progress".into()));
            }
            let deleted = delete_op(owner.db.clone()).await?;
            drop(mutation);
            owner.library_removed(deleted).await;
            Ok(())
        })
        .await
}

pub async fn delete_virtual_folder(
    state: &LibraryAdmin,
    q: DeleteVirtualFolderQuery,
) -> AppResult<()> {
    let id_str = q.id.as_deref().ok_or(AppError::MissingObject)?;
    let library = virtual_folder_by_id(state, id_str).await?;
    let library_id = library.id;
    run_library_delete_owned(state, library_id, move |db| async move {
        use emby_catalog::library_admin::{LibraryAdminService, LibraryDeleteIntent};
        LibraryAdminService::new(&db)
            .delete(library_id, LibraryDeleteIntent::Administrator)
            .await
            .map_err(crate::error::reference_error)
    })
    .await
}

pub async fn rename_virtual_folder(state: &LibraryAdmin, body: Value) -> AppResult<()> {
    let id_str = body_id_string(&body).ok_or(AppError::InvalidMediaId)?;
    let new_name = folder_name(body.get("NewName").and_then(Value::as_str))?;
    let library = virtual_folder_by_id(state, &id_str).await?;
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
    } else if emby_db::repo::libraries::update(&state.db, library.id, Some(new_name), None, None)
        .await?
    {
        state.media_cache.invalidate_media_read_cache().await;
    }
    Ok(())
}

enum PathAction {
    Add(Option<Value>),
    Remove,
    Update(Value),
}

fn library_locations(
    library: &emby_db::models::LibraryRow,
) -> AppResult<(Vec<String>, Vec<Value>)> {
    let paths = library_paths(library)?;
    let infos = stored_path_infos(&paths, &library.options).ok_or_else(|| {
        AppError::InternalError(format!(
            "Invalid stored PathInfos for library {}",
            library.id
        ))
    })?;
    Ok((paths, infos))
}

type LocationEdit = Option<(Option<Vec<String>>, Value)>;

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
        let (mut paths, mut infos) = library_locations(library)?;
        if let Self::Add(Some(patch)) | Self::Update(patch) = self
            && !valid_mount_fields(patch)
        {
            return Err(AppError::ValidationError("Invalid PathInfo field".into()));
        }
        match self {
            Self::Add(info) => {
                validate_physical_library_path(path)?;
                if paths.iter().any(|p| Path::new(p) == Path::new(path)) {
                    return Err(AppError::ValidationError("Duplicate library path".into()));
                }
                paths.push(path.to_owned());
                infos.push(stored_path_info(path, info.as_ref()));
            }
            Self::Remove => {
                let Some(index) = paths.iter().position(|p| p == path) else {
                    return Ok(None);
                };
                paths.remove(index);
                infos.remove(index);
            }
            Self::Update(patch) => {
                let Some(index) = paths.iter().position(|p| p == path) else {
                    return Ok(None);
                };
                update_path_info(&mut infos[index], patch);
            }
        }
        // Path-only edits retain the stored policy. Check it before publishing
        // the new roots, while still allowing removal of a legacy path alias.
        emby_library::mount::LibraryDeletePolicy::parse(&library.options, &json!(paths))
            .map_err(|error| AppError::ValidationError(error.to_string()))?;
        Ok(Some((
            (!matches!(self, Self::Update(_))).then_some(paths),
            options_with_path_infos(&library.options, infos),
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
    let library_id = if matches!(action, PathAction::Add(_)) {
        let library = virtual_folder_by_id(state, id).await?;
        PathAction::validate_library(&library)?;
        validate_added_library_path(&path).await?;
        library.id
    } else {
        virtual_folder_id(id)?
    };
    let removed = matches!(action, PathAction::Remove).then(|| path.clone());
    commit_locations(state, library_id, removed, refresh, move |locked| {
        action.apply(locked, &path)
    })
    .await
}

async fn commit_locations(
    state: &LibraryAdmin,
    id: i64,
    removed: Option<String>,
    refresh: bool,
    edit: impl FnOnce(&emby_db::models::LibraryRow) -> AppResult<LocationEdit> + Send + 'static,
) -> AppResult<()> {
    let owner = state.clone();
    state
        .jobs
        .run_owned(async move {
            // An earlier discovery can still insert files from its snapshot. Finish it
            // before opening a transaction, in the same order as a scan or rename.
            let mutation = if removed.is_some() {
                Some(owner.indexing.library_scan_lock(id).lock_owned().await)
            } else {
                None
            };
            let tx = emby_db::begin_tx(&owner.db).await?;
            let mut updated_paths = None;
            let changed = emby_db::repo::libraries::update_locked_with_tx(&tx, id, |locked| {
                let Some((paths, options)) = edit(locked)? else {
                    return Ok::<_, AppError>(None);
                };
                if removed.is_some() && owner.indexing.is_library_import_active(id) {
                    return Err(AppError::Conflict(
                        "媒体库正在导入，请在导入完成后移除目录".into(),
                    ));
                }
                updated_paths = paths;
                Ok(Some((
                    updated_paths.as_ref().map(|paths| json!(paths)),
                    Some(options),
                )))
            })
            .await?
            .ok_or(AppError::MissingObject)?;
            let detached = if let (Some(root), Some(retained)) = (&removed, &updated_paths) {
                Some(
                    emby_db::repo::items::detach_library_root(
                        &tx,
                        id,
                        root,
                        retained,
                        owner.removals.events.has_deleted_webhook_subscribers(),
                    )
                    .await?,
                )
            } else {
                None
            };
            tx.commit().await?;
            drop(mutation);
            if changed {
                owner.indexing.notify_library_watchers();
                if let Some((cleanup, summaries)) = detached {
                    owner
                        .removals
                        .publish(&owner.db, &owner.media_cache, id, &cleanup, summaries)
                        .await;
                } else {
                    owner.media_cache.invalidate_media_read_cache().await;
                }
                if refresh && let Some(path) = updated_paths.as_ref().and_then(|paths| paths.last())
                {
                    enqueue_library_refresh(&owner, Some(id), path, FsEventKind::ManualRefresh)
                        .await?;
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
    let path = info
        .get("Path")
        .and_then(Value::as_str)
        .ok_or_else(|| required_path_error("path"))?;
    change_path(
        state,
        &id,
        path.to_owned(),
        PathAction::Update(info.clone()),
        false,
    )
    .await
}

fn expected_library_options(body: &Value) -> AppResult<Option<Value>> {
    let Some(raw) = body.get("ExpectedLibraryOptions") else {
        return Ok(None);
    };
    let Some(map) = raw.as_object() else {
        return Err(AppError::ValidationError(
            "ExpectedLibraryOptions must be an object".into(),
        ));
    };
    let mut snapshot = map.clone();
    snapshot.remove("PathInfos");
    Ok(Some(Value::Object(snapshot)))
}

fn exact_json_int(n: &serde_json::Number) -> Option<i128> {
    n.as_i64()
        .map(i128::from)
        .or_else(|| n.as_u64().map(i128::from))
}

fn json_numbers_equal(left: &serde_json::Number, right: &serde_json::Number) -> bool {
    if left == right {
        return true;
    }
    match (exact_json_int(left), exact_json_int(right)) {
        (Some(a), Some(b)) => a == b,
        (Some(i), None) | (None, Some(i)) => {
            const MAX_EXACT_F64_INT: i128 = 1_i128 << 53;
            (-MAX_EXACT_F64_INT..=MAX_EXACT_F64_INT).contains(&i)
                && left
                    .as_f64()
                    .zip(right.as_f64())
                    .is_some_and(|(x, y)| x.is_finite() && y.is_finite() && x == y)
        }
        (None, None) => left
            .as_f64()
            .zip(right.as_f64())
            .is_some_and(|(x, y)| x.is_finite() && y.is_finite() && x == y),
    }
}

fn json_values_equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::String(a), Value::String(b)) => a == b,
        (Value::Number(a), Value::Number(b)) => json_numbers_equal(a, b),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| json_values_equal(x, y))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(k, v)| b.get(k).is_some_and(|other| json_values_equal(v, other)))
        }
        _ => false,
    }
}

fn library_options_snapshot_matches(
    locked: &emby_db::models::LibraryRow,
    expected: &Value,
) -> bool {
    let mut current = virtual_folder_library_options(&locked.options, &locked.r#type, &[]);
    if let Some(obj) = current.as_object_mut() {
        obj.remove("PathInfos");
    }
    json_values_equal(&current, expected)
}

pub async fn update_library_options(state: &LibraryAdmin, body: Value) -> AppResult<()> {
    let id_str = body_id_string(&body).ok_or(AppError::InvalidMediaId)?;
    let library_id = virtual_folder_id(&id_str)?;
    let expected = expected_library_options(&body)?;
    let Some(options) = library_options(&body)? else {
        return if emby_db::repo::libraries::exists(&state.db, library_id).await? {
            Ok(())
        } else {
            Err(AppError::MissingObject)
        };
    };
    commit_locations(state, library_id, None, false, move |locked| {
        if let Some(ref expected_snapshot) = expected
            && !library_options_snapshot_matches(locked, expected_snapshot)
        {
            return Err(AppError::Conflict(
                "媒体库设置已被其他操作修改，请刷新后重试".into(),
            ));
        }
        let persisted_options = updated_library_options(&options, &locked.r#type);
        let (_, infos) = library_locations(locked)?;
        Ok(Some((
            None,
            options_with_path_infos(&persisted_options, infos),
        )))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::{
        PathAction, RefreshLibraryQuery, create_library_options, emby_date,
        expected_library_options, libraries_for_media_path, library_options_snapshot_matches,
        media_update_kind, options_with_path_infos, refresh_requested, update_path_info,
        updated_library_options, virtual_folder_library_options,
    };
    use crate::library_helpers::stored_path_infos;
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
        let response = virtual_folder_library_options(&persisted, "movies", &[]);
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
        let response = virtual_folder_library_options(&persisted, "movies", &[]);

        assert_eq!(response["EnableRealtimeMonitor"], json!(false));
        assert_eq!(response["TypeOptions"], json!([]));
        assert_eq!(response["DisabledSubtitleFetchers"], json!([]));
        assert!(response.get("PreferredMetadataLanguage").is_none());
        assert!(response.get("ContentType").is_none());
    }

    #[test]
    fn expected_library_options_detects_concurrent_safeguard_changes() -> crate::AppResult<()> {
        assert!(expected_library_options(&json!({ "Id": "1" }))?.is_none());
        assert!(expected_library_options(&json!({ "ExpectedLibraryOptions": null })).is_err());
        assert!(expected_library_options(&json!({ "ExpectedLibraryOptions": [] })).is_err());

        let mut row = library(1, json!(["/media/movies"]));
        row.options = create_library_options(
            Some(&json!({
                "EnableRealtimeMonitor": true,
                "LinlangAllowMassDelete": true,
            })),
            "movies",
        );
        let initial_view = virtual_folder_library_options(
            &row.options,
            &row.r#type,
            &[json!({ "Path": "/media/movies" })],
        );
        let expected = expected_library_options(&json!({
            "ExpectedLibraryOptions": initial_view,
        }))?
        .ok_or(crate::AppError::MissingObject)?;

        // Unrelated path info updates do not conflict with option snapshots.
        assert!(library_options_snapshot_matches(&row, &expected));

        // Concurrent administrator installing a sentinel or disabling mass deletion conflicts.
        let mut with_sentinel = row.clone();
        with_sentinel.options = updated_library_options(
            &json!({
                "EnableRealtimeMonitor": true,
                "LinlangAllowMassDelete": false,
                "LinlangMountSentinelFile": ".mounted",
            }),
            "movies",
        );
        assert!(!library_options_snapshot_matches(&with_sentinel, &expected));

        // Concurrent corrupt null protection field conflicts fail-closed.
        let mut with_null = row.clone();
        if let Some(obj) = with_null.options.as_object_mut() {
            obj.insert("LinlangAllowMassDelete".into(), serde_json::Value::Null);
        }
        assert!(!library_options_snapshot_matches(&with_null, &expected));
        Ok(())
    }

    #[test]
    fn path_edits_do_not_republish_corrupt_safety_options() {
        let mut row = library(1, json!(["/a", "/b"]));
        row.options = json!({"LinlangMountSentinelFile ": ".mounted"});
        assert!(PathAction::Remove.apply(&row, "/a").is_err());
        row.options = json!({"EnableMultiVersionByFiles": null});
        assert!(PathAction::Add(None).apply(&row, "/c").is_err());
    }

    #[test]
    fn path_actions_keep_mount_credentials_and_reject_ambiguous_rows() -> crate::AppResult<()> {
        let mut row = library(1, json!(["/a", "/b"]));
        let secret = json!({"Path":"/b","Password":"secret","Extra":1});
        row.options = json!({"PathInfos":[{"Path":"/a"},secret]});
        let removed = PathAction::Remove.apply(&row, "/a")?;
        assert_eq!(
            removed,
            Some((Some(vec!["/b".to_owned()]), json!({"PathInfos":[secret]})))
        );
        let renamed = PathAction::Update(json!({"NetworkPath":"mapped"})).apply(&row, "/b")?;
        let opts = renamed
            .map(|(_, opts)| opts)
            .ok_or(crate::AppError::MissingObject)?;
        assert_eq!(opts["PathInfos"][1]["Password"], "secret");
        assert_eq!(opts["PathInfos"][1]["Extra"], 1);
        assert!(PathAction::Add(None).apply(&row, "/b").is_err());
        assert!(PathAction::Add(None).apply(&row, "/b/.").is_err());
        let legacy = library(2, json!(["/a", "/a/"]));
        assert_eq!(
            PathAction::Remove.apply(&legacy, "/a/")?,
            Some((
                Some(vec!["/a".to_owned()]),
                json!({"PathInfos":[{"Path":"/a"}]})
            ))
        );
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
    fn media_path_infos_follow_locations_and_redact_credentials() -> crate::AppResult<()> {
        let paths = vec!["/tmp".to_owned(), "/var".to_owned()];
        let options = json!({
            "PathInfos": [
                { "Path": "/tmp", "NetworkPath": "//first", "Username": "user", "Password": "secret" },
                { "Path": "/var", "NetworkPath": "" }
            ]
        });
        let stored = stored_path_infos(&paths, &options).ok_or(crate::AppError::MissingObject)?;
        assert_eq!(stored[0]["Username"], "user");
        assert_eq!(
            virtual_folder_library_options(&options, "movies", &stored)["PathInfos"],
            json!([
                { "Path": "/tmp", "NetworkPath": "//first" },
                { "Path": "/var", "NetworkPath": "" }
            ])
        );
        let persisted = options_with_path_infos(&json!({ "Other": true }), stored);
        assert_eq!(persisted["PathInfos"], options["PathInfos"]);
        assert_eq!(persisted["Other"], json!(true));
        Ok(())
    }

    #[test]
    fn path_updates_reject_bad_credentials_and_never_reassign_them() -> crate::AppResult<()> {
        let paths = vec!["/one".to_owned(), "/two".to_owned()];
        let mut row = library(1, json!(paths));
        assert!(PathAction::Remove.apply(&row, "/unknown")?.is_none());
        for bad in [
            json!({"Username": 42}),
            json!({"Password": []}),
            json!({"NetworkPath": false}),
        ] {
            assert!(
                PathAction::Add(Some(bad.clone()))
                    .apply(&row, "/three")
                    .is_err()
            );
            assert!(PathAction::Update(bad).apply(&row, "/one").is_err());
        }
        for infos in [
            json!([{"Path":"/two","Password":"secret"},{"Path":"/one"}]),
            json!([{"Path":"/one"}]),
            json!([{"Path":"/one","Password":42},{"Path":"/two"}]),
            json!(null),
        ] {
            row.options = json!({"PathInfos": infos});
            assert!(stored_path_infos(&paths, &row.options).is_none());
            assert!(PathAction::Remove.apply(&row, "/two").is_err());
        }
        Ok(())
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
    fn media_update_path_targets_only_containing_libraries() -> crate::AppResult<()> {
        let movies = 10_i64;
        let shows = 11_i64;
        let duplicate_root = 12_i64;
        let libraries = [
            library(movies, json!(["/media/movies"])),
            library(shows, json!(["/media/shows"])),
            library(
                duplicate_root,
                json!(["/media/movies", "/media/movies/duplicates"]),
            ),
        ]
        .into_iter()
        .map(|row| Ok((row.id, super::library_paths(&row)?)))
        .collect::<crate::AppResult<Vec<_>>>()?;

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
        assert!(
            libraries_for_media_path(
                &libraries,
                std::path::Path::new("/media/movies/../shows/x.mkv")
            )
            .is_empty()
        );
        assert!(super::library_paths(&library(movies, json!(["/media", 42]))).is_err());
        Ok(())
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
    fn refresh_library_query_accepts_an_explicit_library_id() -> anyhow::Result<()> {
        let query: RefreshLibraryQuery =
            serde_urlencoded::from_str("LibraryId=42&Directory=%2Fmedia%2Ftv")?;

        assert_eq!(query.library_id.as_deref(), Some("42"));
        assert_eq!(query.directory.as_deref(), Some("/media/tv"));
        Ok(())
    }

    #[test]
    fn refresh_library_query_preserves_public_library_id() -> anyhow::Result<()> {
        let query: RefreshLibraryQuery = serde_urlencoded::from_str("LibraryId=106070")?;

        assert_eq!(query.library_id.as_deref(), Some("106070"));
        Ok(())
    }

    #[test]
    fn emby_date_uses_reference_tick_precision() -> anyhow::Result<()> {
        let midnight = Utc
            .with_ymd_and_hms(2026, 4, 1, 0, 0, 0)
            .single()
            .ok_or_else(|| anyhow::anyhow!("invalid date"))?;
        assert_eq!(emby_date(midnight), "2026-04-01T00:00:00.0000000Z");

        let with_fraction = Utc
            .with_ymd_and_hms(2026, 7, 11, 0, 54, 5)
            .single()
            .ok_or_else(|| anyhow::anyhow!("invalid date"))?
            .with_nanosecond(57_224_100)
            .ok_or_else(|| anyhow::anyhow!("invalid time"))?;
        assert_eq!(emby_date(with_fraction), "2026-07-11T00:54:05.0572241Z");
        Ok(())
    }

    #[test]
    fn library_options_normalizes_and_validates_delete_policy_fields() -> crate::AppResult<()> {
        let cleared = super::library_options(&json!({
            "LibraryOptions": {
                "LinlangAllowMassDelete": null,
                "LinlangMountSentinelFile": "",
                "EnableRealtimeMonitor": false
            }
        }))?
        .ok_or(crate::error::AppError::MissingObject)?;
        assert!(cleared.get("LinlangAllowMassDelete").is_none());
        assert!(cleared.get("LinlangMountSentinelFile").is_none());
        assert_eq!(cleared["EnableRealtimeMonitor"], json!(false));

        let persisted = updated_library_options(&cleared, "movies");
        assert!(persisted.get("LinlangAllowMassDelete").is_none());
        assert!(persisted.get("LinlangMountSentinelFile").is_none());

        let with_policy = super::library_options(&json!({
            "LibraryOptions": {
                "LinlangAllowMassDelete": true,
                "LinlangMountSentinelFile": ".ready"
            }
        }))?
        .ok_or(crate::error::AppError::MissingObject)?;
        let created = create_library_options(Some(&with_policy), "movies");
        assert_eq!(created["LinlangAllowMassDelete"], json!(true));
        assert_eq!(created["LinlangMountSentinelFile"], json!(".ready"));

        for bad in [
            json!({"LibraryOptions": {"LinlangAllowMassDelete": "yes"}}),
            json!({"LibraryOptions": {"LinlangMountSentinelFile": "../escape"}}),
            json!({"LibraryOptions": {"LinlangMountSentinelFile": "dir/.ready"}}),
        ] {
            assert!(matches!(
                super::library_options(&bad),
                Err(crate::AppError::ValidationError(_))
            ));
        }
        Ok(())
    }

    #[test]
    fn add_path_rejects_invalid_physical_paths_without_tightening_network_path()
    -> crate::AppResult<()> {
        let row = library(1, json!(["/media/a"]));
        for bad in [
            "",
            "relative/path",
            " /media/b",
            "/media/b ",
            "/media/../etc",
        ] {
            assert!(matches!(
                PathAction::Add(None).apply(&row, bad),
                Err(crate::AppError::ValidationError(_))
            ));
        }
        let added = PathAction::Add(Some(json!({
            "Path": "/media/b",
            "NetworkPath": "smb://nas/share/movies"
        })))
        .apply(&row, "/media/b")?
        .ok_or(crate::error::AppError::MissingObject)?;
        assert_eq!(added.0, Some(vec!["/media/a".into(), "/media/b".into()]));
        assert_eq!(
            added.1["PathInfos"][1]["NetworkPath"],
            json!("smb://nas/share/movies")
        );
        Ok(())
    }

    #[test]
    fn refresh_library_scopes_only_strict_subdirectories_and_keeps_roots_full() {
        let roots = vec![
            "/media/movies".to_owned(),
            "/media/archive/nested".to_owned(),
        ];

        // Strict subdirectories emit ManualDirectoryRefresh.
        let (path, kind) = super::plan_refresh_event(
            &roots,
            Some(std::path::Path::new("/media/movies/Action (2024)")),
        );
        assert_eq!(path, std::path::Path::new("/media/movies/Action (2024)"));
        assert!(matches!(kind, FsEventKind::ManualDirectoryRefresh));

        let (nested_sub, nested_kind) = super::plan_refresh_event(
            &roots,
            Some(std::path::Path::new("/media/archive/nested/Classic")),
        );
        assert_eq!(
            nested_sub,
            std::path::Path::new("/media/archive/nested/Classic")
        );
        assert!(matches!(nested_kind, FsEventKind::ManualDirectoryRefresh));

        // Exact root (with or without trailing slash), ancestor enclosing a root,
        // parent-dir traversal, relative path, outside path, or None -> full ManualRefresh.
        for full_case in [
            None,
            Some("/media/movies"),
            Some("/media/movies/"),
            Some("/media/movies/."),
            Some("/media/archive/nested"),
            Some("/media/archive"),
            Some("/media/movies/../shows"),
            Some("relative/Action"),
            Some("/media/movies-extra/Action"),
        ] {
            let (_, kind) = super::plan_refresh_event(&roots, full_case.map(std::path::Path::new));
            assert!(
                matches!(kind, FsEventKind::ManualRefresh),
                "expected ManualRefresh for {full_case:?}, got {kind:?}"
            );
        }
    }

    #[tokio::test]
    async fn delete_virtual_folder_holds_scan_lock_through_commit_and_outlives_caller_abort() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;

        let factory = crate::runtime::tests::test_state();
        let admin = factory.library_admin();
        let library_id = 77_i64;

        // Active import must be rejected while holding the scan lock without invoking delete_op.
        let import_guard = admin.indexing.begin_library_import(library_id);
        let invoked = Arc::new(AtomicBool::new(false));
        let invoked_flag = Arc::clone(&invoked);
        let err = super::run_library_delete_owned(&admin, library_id, move |_| async move {
            invoked_flag.store(true, Ordering::SeqCst);
            Ok(emby_catalog::library_admin::DeletedLibrary {
                id: library_id,
                image_paths: Vec::new(),
            })
        })
        .await
        .unwrap_err();
        assert!(matches!(err, crate::AppError::Conflict(_)));
        assert!(!invoked.load(Ordering::SeqCst));
        drop(import_guard);

        // Caller abort must not drop the owned deletion mid-flight; scan lock remains held
        // throughout delete_op and is released once committed.
        let gate = admin.indexing.library_scan_lock(library_id);
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let admin_for_req = admin.clone();
        let gate_in_op = Arc::clone(&gate);
        let request = tokio::spawn(async move {
            super::run_library_delete_owned(&admin_for_req, library_id, move |_| async move {
                assert!(gate_in_op.try_lock().is_err());
                entered_tx.send(()).unwrap();
                release_rx.await.unwrap();
                assert!(gate_in_op.try_lock().is_err());
                Ok(emby_catalog::library_admin::DeletedLibrary {
                    id: library_id,
                    image_paths: Vec::new(),
                })
            })
            .await
        });

        entered_rx.await.unwrap();
        assert!(gate.try_lock().is_err());
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());

        // Owned task keeps running and holding the scan lock after request cancellation.
        assert!(gate.try_lock().is_err());
        factory
            .jobs
            .cancel_all_jobs(emby_core::jobs::CancelReason::ServerShutdown);
        assert!(!factory.jobs.wait_for_active_jobs(Duration::ZERO).await);

        let watcher_wait = admin.indexing.library_watchers_notify.notified();
        tokio::pin!(watcher_wait);
        watcher_wait.as_mut().enable();

        release_tx.send(()).unwrap();
        assert!(
            factory
                .jobs
                .wait_for_active_jobs(Duration::from_secs(1))
                .await
        );
        assert!(gate.try_lock().is_ok());
        assert!(futures_util::poll!(&mut watcher_wait).is_ready());
    }
}
