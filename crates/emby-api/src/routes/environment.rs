//! EnvironmentService route handlers.

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    extract::{Extension, Query, Request},
    http::{StatusCode, header},
    middleware::{Next, from_fn},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::access::require_admin;
use crate::middleware::auth::AuthenticatedUser;

pub fn router<S: Clone + Send + Sync + 'static>() -> Router<S> {
    Router::new()
        .route("/Environment/ValidatePath", post(validate_path))
        .route(
            "/Environment/DefaultDirectoryBrowser",
            get(get_default_browser),
        )
        .route(
            "/Environment/DirectoryContents",
            get(list_directory).post(list_directory_post),
        )
        .route("/Environment/NetworkShares", get(list_network_shares))
        .route("/Environment/Drives", get(list_drives))
        .route("/Environment/ParentPath", get(get_parent_path))
        .route("/Environment/NetworkDevices", get(list_network_devices))
        .route_layer(from_fn(environment_admin))
}

// Enforce access before Axum parses a directory query or a JSON body.
async fn environment_admin(
    Extension(auth): Extension<AuthenticatedUser>,
    request: Request,
    next: Next,
) -> ApiResult<Response> {
    require_admin(&auth)?;
    Ok(next.run(request).await)
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct ValidatePathBody {
    path: Option<String>,
    is_file: Option<bool>,
    validate_writable: Option<bool>,
}

async fn validate_path(Json(body): Json<ValidatePathBody>) -> ApiResult<Response> {
    let Some(path) = body.path.as_deref() else {
        return Ok(object_reference_not_set_response());
    };
    let expects_file = body.is_file.unwrap_or(false);
    let not_found = || {
        if expects_file {
            file_not_found_response(path)
        } else {
            directory_not_found_response(path)
        }
    };
    if path.is_empty() {
        return Ok(not_found());
    }
    let metadata = match tokio::fs::metadata(path).await {
        Ok(metadata) => metadata,
        Err(error) if is_missing(&error) => return Ok(not_found()),
        Err(error) => return Err(path_error(path, error)),
    };
    let matches_kind = if expects_file {
        metadata.is_file()
    } else {
        metadata.is_dir()
    };
    if !matches_kind {
        return Ok(not_found());
    }
    if body.validate_writable == Some(true) {
        verify_path_writable(path, expects_file, &metadata).await?;
    }
    Ok(StatusCode::NO_CONTENT.into_response())
}

fn is_missing(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

fn path_error(path: &str, error: std::io::Error) -> ApiError {
    if error.kind() == std::io::ErrorKind::InvalidInput {
        return ApiError::ValidationError("Invalid filesystem path".into());
    }
    if error.kind() == std::io::ErrorKind::PermissionDenied {
        return ApiError::PlainText {
            status: StatusCode::FORBIDDEN,
            message: format!(
                "Permission denied while accessing path: {path}. Check the container MEDIA_GID/group_add setting."
            ),
        };
    }
    tracing::warn!(path, kind = ?error.kind(), %error, "Filesystem operation failed");
    ApiError::IoError(error)
}

async fn verify_path_writable(
    path: &str,
    expects_file: bool,
    metadata: &std::fs::Metadata,
) -> ApiResult<()> {
    let forbidden = || ApiError::PlainText {
        status: StatusCode::FORBIDDEN,
        message: format!("Path is not writable: {path}"),
    };
    if metadata.permissions().readonly() {
        return Err(forbidden());
    }
    let result = if expects_file {
        let mut options = tokio::fs::OpenOptions::new();
        options.write(true);
        #[cfg(unix)]
        options.custom_flags(libc::O_NONBLOCK);
        options.open(path).await.map(drop)
    } else {
        // The blocking owner creates and removes its unique file in a single
        // operation. Disconnecting the HTTP client cannot abandon the probe.
        let directory = std::path::PathBuf::from(path);
        tokio::task::spawn_blocking(move || tempfile::NamedTempFile::new_in(directory)?.close())
            .await
            .map_err(|error| ApiError::InternalError(format!("Write probe failed: {error}")))?
    };
    result.map_err(|error| match error.kind() {
        std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::ReadOnlyFilesystem => {
            forbidden()
        }
        _ => ApiError::IoError(error),
    })
}

async fn get_default_browser() -> Response {
    json_text_response("{}")
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct DirectoryQuery {
    path: Option<String>,
    include_files: Option<bool>,
    include_directories: Option<bool>,
}

async fn list_directory(Query(q): Query<DirectoryQuery>) -> ApiResult<impl IntoResponse> {
    let Some(path) = q.path.as_deref() else {
        return Ok(missing_path_response());
    };
    list_directory_entries(
        path,
        q.include_files.unwrap_or(true),
        q.include_directories.unwrap_or(true),
    )
    .await
}

async fn list_directory_post(
    Query(q): Query<DirectoryQuery>,
    Json(body): Json<DirectoryQuery>,
) -> ApiResult<impl IntoResponse> {
    let Some(path) = q.path.as_deref().or(body.path.as_deref()) else {
        return Ok(missing_path_response());
    };
    list_directory_entries(
        path,
        q.include_files.or(body.include_files).unwrap_or(false),
        q.include_directories
            .or(body.include_directories)
            .unwrap_or(false),
    )
    .await
}

async fn list_directory_entries(
    path: &str,
    include_files: bool,
    include_dirs: bool,
) -> ApiResult<Response> {
    static LISTINGS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);
    let permit = LISTINGS
        .try_acquire()
        .map_err(|_| ApiError::ServiceUnavailable("Directory listing capacity reached".into()))?;
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        read_directory_entries(&path, include_files, include_dirs)
    })
    .await
    .map_err(|error| ApiError::InternalError(format!("Directory listing failed: {error}")))?
}

// runtime-guard: allow-blocking(spawn_blocking-directory-listing)
fn read_directory_entries(
    path: &str,
    include_files: bool,
    include_dirs: bool,
) -> ApiResult<Response> {
    let dir = match std::fs::read_dir(path) {
        Ok(directory) => directory,
        Err(error) if is_missing(&error) => return Ok(directory_not_found_response(path)),
        Err(error) => return Err(path_error(path, error)),
    };
    if !include_files && !include_dirs {
        return Ok(json_text_response("[]"));
    }
    let mut entries = Vec::new();
    for entry in dir {
        let entry = entry.map_err(|error| path_error(path, error))?;
        let Ok(name) = entry.file_name().into_string() else {
            // A lossy path can point at another, unrelated filename.
            continue;
        };
        // Ordinary directory entries already carry their type. Only links
        // require a target lookup, including links to media mounts.
        let kind = match entry.file_type() {
            Ok(kind) if kind.is_symlink() => std::fs::metadata(entry.path()).map(|m| m.file_type()),
            other => other,
        };
        let kind: std::fs::FileType = match kind {
            Ok(kind) => kind,
            Err(error) => {
                tracing::debug!(path, %name, %error, "Skipping unreadable or dangling directory entry");
                continue;
            }
        };
        if (kind.is_dir() && include_dirs) || (kind.is_file() && include_files) {
            entries.push((kind.is_file(), name.to_ascii_lowercase(), name));
        }
    }
    entries.sort_unstable();
    let root = std::path::Path::new(path);
    let entries = entries
        .into_iter()
        .map(|(file, _, name)| {
            json!({
                "Path": root.join(&name),
                "Name": name,
                "Type": if file { "File" } else { "Directory" },
            })
        })
        .collect();
    Ok(json_text_response(Value::Array(entries).to_string()))
}

async fn list_network_shares(Query(q): Query<ParentPathQuery>) -> ApiResult<Response> {
    let Some(path) = q.path.as_deref() else {
        return Ok(object_reference_not_set_response());
    };
    if path == "/" {
        return Ok((
            StatusCode::BAD_REQUEST,
            [(header::CONTENT_TYPE, "text/plain")],
            "Required fullPath.",
        )
            .into_response());
    }
    Ok(Json(json!([])).into_response())
}

async fn list_drives() -> Response {
    // Return root on Unix, common drives on Windows
    let drives = if cfg!(windows) {
        vec![
            json!({ "Name": "C:\\", "Path": "C:\\", "Type": "Directory" }),
            json!({ "Name": "D:\\", "Path": "D:\\", "Type": "Directory" }),
        ]
    } else {
        vec![json!({ "Name": "/", "Path": "/", "Type": "Directory" })]
    };
    json_text_response(Value::Array(drives).to_string())
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct ParentPathQuery {
    path: Option<String>,
}

async fn get_parent_path(Query(q): Query<ParentPathQuery>) -> ApiResult<Response> {
    let Some(path) = q.path.as_deref() else {
        return Ok(object_reference_not_set_response());
    };
    let Some(parent) = std::path::Path::new(path).parent() else {
        return Ok(StatusCode::NO_CONTENT.into_response());
    };
    Ok(Json(parent).into_response())
}

async fn list_network_devices() -> Response {
    json_text_response("[]")
}

fn json_text_response(body: impl Into<String>) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json; charset=utf-8")],
        body.into(),
    )
        .into_response()
}

fn object_reference_not_set_response() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        [(header::CONTENT_TYPE, "text/plain")],
        "Object reference not set to an instance of an object.",
    )
        .into_response()
}

fn missing_path_response() -> Response {
    (
        StatusCode::BAD_REQUEST,
        [(header::CONTENT_TYPE, "text/plain")],
        "Value cannot be null. (Parameter 'Path')",
    )
        .into_response()
}

fn directory_not_found_response(path: &str) -> Response {
    let message = if path.is_empty() {
        "Directory not found: ".into()
    } else {
        format!("找不到目录 “{path}” 。")
    };
    (
        StatusCode::NOT_FOUND,
        [(header::CONTENT_TYPE, "text/plain")],
        message,
    )
        .into_response()
}

fn file_not_found_response(path: &str) -> Response {
    let message = if path.is_empty() {
        "File not found: ".into()
    } else {
        format!("找不到文件 “{path}” 。")
    };
    (
        StatusCode::NOT_FOUND,
        [(header::CONTENT_TYPE, "text/plain")],
        message,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use axum::{
        Extension, Router,
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use serde_json::{Value, json};
    use tower::ServiceExt;

    use super::{AuthenticatedUser, directory_not_found_response, file_not_found_response};

    fn routes(admin: bool) -> Router {
        super::router().layer(Extension(AuthenticatedUser {
            user_id: uuid::Uuid::new_v4(),
            user_name: None,
            is_admin: admin,
            is_api_key: false,
            device_id: String::new(),
            client_name: None,
            token: String::new(),
            session_id: String::new(),
        }))
    }

    fn post(uri: &str, value: Value) -> Request<Body> {
        Request::post(uri)
            .header("Content-Type", "application/json")
            .body(Body::from(value.to_string()))
            .unwrap()
    }

    #[tokio::test]
    async fn environment_checks_admin_before_parsing_path_or_body() {
        let app = routes(false);
        for (method, path) in [
            ("POST", "ValidatePath"),
            ("GET", "DirectoryContents?IncludeFiles=bad"),
            ("POST", "DirectoryContents"),
            ("GET", "DefaultDirectoryBrowser"),
            ("GET", "ParentPath"),
            ("GET", "NetworkShares"),
            ("GET", "NetworkDevices"),
            ("GET", "Drives"),
        ] {
            let req = Request::builder()
                .method(method)
                .uri(format!("/Environment/{path}"))
                .header("Content-Type", "application/json")
                .body(Body::from("{"))
                .unwrap();
            assert_eq!(
                app.clone().oneshot(req).await.unwrap().status(),
                StatusCode::FORBIDDEN,
                "{path}"
            );
        }
    }

    async fn list(req: Request<Body>) -> Vec<Value> {
        let response = routes(true).oneshot(req).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()["content-type"],
            "application/json; charset=utf-8"
        );
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap()
    }

    #[tokio::test]
    async fn directory_filters_keep_get_and_post_defaults_and_query_precedence() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path();
        tokio::fs::create_dir(path.join("Films")).await.unwrap();
        for file in ["Z.mkv", "a.mkv"] {
            tokio::fs::write(path.join(file), b"video").await.unwrap();
        }
        let encoded = urlencoding::encode(path.to_str().unwrap());
        let get = format!("/Environment/DirectoryContents?Path={encoded}");
        let all = list(Request::get(get.as_str()).body(Body::empty()).unwrap()).await;
        assert_eq!(all.len(), 3);
        assert_eq!(
            all[0],
            json!({"Name":"Films","Path":path.join("Films"),"Type":"Directory"})
        );
        assert_eq!(all[1]["Name"], "a.mkv");
        assert_eq!(all[2]["Name"], "Z.mkv");
        let directories = list(
            Request::get(format!("{get}&IncludeFiles=false"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(directories, all[..1]);
        let empty = list(post("/Environment/DirectoryContents", json!({"Path":path}))).await;
        assert!(empty.is_empty());
        let files = list(post(
            &format!("{get}&IncludeDirectories=false"),
            json!({"Path":path.join("missing"),"IncludeFiles":true,"IncludeDirectories":true}),
        ))
        .await;
        assert_eq!(files, all[1..]);
    }

    #[tokio::test]
    async fn malformed_filesystem_paths_are_client_errors() {
        for request in [
            Request::get("/Environment/DirectoryContents?Path=%00")
                .body(Body::empty())
                .unwrap(),
            post("/Environment/DirectoryContents", json!({"Path":"\0"})),
            post("/Environment/ValidatePath", json!({"Path":"\0"})),
        ] {
            assert_eq!(
                routes(true).oneshot(request).await.unwrap().status(),
                StatusCode::BAD_REQUEST
            );
        }
    }

    #[tokio::test]
    async fn parent_path_stops_at_the_filesystem_root() {
        for path in ["/", "///", "/./"] {
            let request = Request::get(format!("/Environment/ParentPath?Path={path}"))
                .body(Body::empty())
                .unwrap();
            assert_eq!(
                routes(true).oneshot(request).await.unwrap().status(),
                StatusCode::NO_CONTENT
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn directory_listing_follows_mount_links_without_lossy_filename_aliases() {
        use std::os::unix::ffi::OsStrExt;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path();
        let mount = path.join("library");
        tokio::fs::symlink(path, &mount).await.unwrap();
        tokio::fs::symlink(path.join("missing"), path.join("dangling"))
            .await
            .unwrap();
        tokio::fs::write(path.join(std::ffi::OsStr::from_bytes(b"file-\xff")), b"a")
            .await
            .unwrap();
        tokio::fs::write(path.join("file-\u{fffd}"), b"b")
            .await
            .unwrap();
        let entries = list(post(
            "/Environment/DirectoryContents",
            json!({
                "Path":path,"IncludeFiles":true,"IncludeDirectories":true
            }),
        ))
        .await;
        assert_eq!(entries.len(), 2);
        assert_eq!(
            entries[0],
            json!({"Name":"library","Path":mount,"Type":"Directory"})
        );
        assert_eq!(entries[1]["Name"], "file-\u{fffd}");

        let link = path.join("video");
        tokio::fs::symlink("file-\u{fffd}", &link).await.unwrap();
        for (target, is_file, status) in [
            (mount, false, StatusCode::NO_CONTENT),
            (link, true, StatusCode::NO_CONTENT),
            (path.join("dangling"), true, StatusCode::NOT_FOUND),
        ] {
            let request = post(
                "/Environment/ValidatePath",
                json!({"Path":target,"IsFile":is_file,"ValidateWritable":true}),
            );
            assert_eq!(
                routes(true).oneshot(request).await.unwrap().status(),
                status
            );
        }
        assert_eq!(
            tokio::fs::read(path.join("file-\u{fffd}")).await.unwrap(),
            b"b"
        );
    }

    #[tokio::test]
    async fn writable_probe_leaves_media_and_directory_intact() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let file = root.join("movie");
        tokio::fs::write(&file, b"keep").await.unwrap();
        for (path, is_file, status) in [
            (root, false, StatusCode::NO_CONTENT),
            (file.as_path(), true, StatusCode::NO_CONTENT),
            (file.as_path(), false, StatusCode::NOT_FOUND),
            (root, true, StatusCode::NOT_FOUND),
        ] {
            let body = json!({"Path":path, "IsFile":is_file,"ValidateWritable":true});
            let request = post("/Environment/ValidatePath", body);
            assert_eq!(
                routes(true).oneshot(request).await.unwrap().status(),
                status
            );
        }
        let mut entries = tokio::fs::read_dir(root).await.unwrap();
        assert_eq!(entries.next_entry().await.unwrap().unwrap().path(), file);
        assert!(entries.next_entry().await.unwrap().is_none());
        assert_eq!(tokio::fs::read(file).await.unwrap(), b"keep");
    }

    #[tokio::test]
    async fn not_found_responses_match_emby_literals() {
        let directory = directory_not_found_response("/missing");
        assert_eq!(directory.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            directory.headers().get("content-type").unwrap(),
            "text/plain"
        );
        assert_eq!(
            std::str::from_utf8(&to_bytes(directory.into_body(), usize::MAX).await.unwrap())
                .unwrap(),
            "找不到目录 “/missing” 。"
        );

        let file = file_not_found_response("/missing");
        assert_eq!(
            std::str::from_utf8(&to_bytes(file.into_body(), usize::MAX).await.unwrap()).unwrap(),
            "找不到文件 “/missing” 。"
        );
        let empty_file = file_not_found_response("");
        assert_eq!(
            std::str::from_utf8(&to_bytes(empty_file.into_body(), usize::MAX).await.unwrap())
                .unwrap(),
            "File not found: "
        );
    }
}
