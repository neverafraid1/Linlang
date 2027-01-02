//! In-process Axum mock gRPC-Web server for `clouddrive.CloudDriveFileSrv` tests.

use std::collections::VecDeque;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering},
};

use axum::{
    Router,
    body::Body,
    extract::State,
    http::{HeaderMap, StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::post,
};
use bytes::Bytes;
use tokio::sync::{Notify, mpsc};

use crate::{
    grpc_web::{TRAILER_FRAME_FLAG, encode_data_frame},
    proto::{
        ByteRange, CancelFilePrefetchRequest, CloudDriveFile, CreateFolderRequest,
        CreateFolderResult, FileOperationResult, FileRequest, FileSystemChangeType,
        FindFileByPathRequest, ListSubFileRequest, MountPoint, MoveFileRequest,
        PrefetchFileRangesRequest, ProtoDecode, ProtoEncode, ProtoReader, ProtoWriter,
        RenameFileRequest, WireMoveFileConflictPolicy, WireType,
    },
};

#[derive(Debug, Clone)]
pub(crate) struct MockCloudFile {
    pub name: String,
    pub full_path: String,
    pub size: i64,
    pub is_dir: bool,
    pub cloud_api: Option<(String, String, String)>,
}

#[derive(Debug)]
pub(crate) enum RecordedWrite {
    Create(CreateFolderRequest),
    Move(MoveFileRequest),
    Rename(RenameFileRequest),
    Delete(FileRequest),
}

#[derive(Debug, Clone)]
pub(crate) struct RecordedPrefetch {
    pub path: String,
    pub ranges: Vec<ByteRange>,
    pub priority: u32,
    pub ttl_seconds: u32,
    pub replace_existing: bool,
}

/// Hold a single mock request until the test explicitly releases it.
#[derive(Default)]
pub(crate) struct RpcPause {
    armed: AtomicBool,
    entered: Notify,
    release: Notify,
}

impl RpcPause {
    pub fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    async fn pause_if_armed(&self) {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }

    pub async fn wait_for_call(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(3), self.entered.notified())
            .await
            .unwrap();
    }

    pub fn resume(&self) {
        self.release.notify_one();
    }
}

#[derive(Default)]
pub(crate) struct MockState {
    pub user_name: Mutex<String>,
    pub valid_tokens: Mutex<Vec<String>>,
    pub minted_tokens: Mutex<Vec<String>>,
    pub mounts: Mutex<Vec<MountPoint>>,
    pub files: Mutex<Vec<MockCloudFile>>,
    pub subfiles: Mutex<std::collections::HashMap<String, Vec<MockCloudFile>>>,
    /// Mutable entries with stable IDs shared by stat, list and write RPCs.
    pub remote_files: Mutex<Vec<CloudDriveFile>>,
    pub write_calls: Mutex<Vec<RecordedWrite>>,
    pub write_pause: RpcPause,
    pub truncate_write_reply: AtomicBool,
    pub write_trailer_status: AtomicI32,
    pub stat_trailer_status: AtomicI32,
    pub truncated_listings: AtomicUsize,
    pub stat_paths: Mutex<Vec<String>>,
    pub find_failures: Mutex<VecDeque<i32>>,
    pub get_mount_points_calls: AtomicUsize,
    pub get_token_calls: AtomicUsize,
    pub find_file_calls: AtomicUsize,
    pub push_stream_calls: AtomicUsize,
    pub force_refreshed_folders: Mutex<Vec<String>>,
    pub prefetches: Mutex<Vec<RecordedPrefetch>>,
    pub cancelled_prefetches: Mutex<Vec<String>>,
    pub closed_readers: Mutex<Vec<String>>,
    /// Push stream queued frames per connection (each item is a vec of raw gRPC-Web frames
    /// or `None` to hold the stream open until dropped / channel closed).
    pub push_tx: Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>,
    pub push_fail_auth_count: AtomicUsize,
    pub push_unavailable_count: AtomicUsize,
    pub push_fail_auth_via_trailer_count: AtomicUsize,
    pub push_header_pause: RpcPause,
    pub get_mount_points_pause: RpcPause,
    pub get_mount_points_fail_count: AtomicUsize,
    pub get_sub_files_empty_no_trailer: std::sync::atomic::AtomicBool,
    pub find_file_pause: RpcPause,
    pub cancel_pause: RpcPause,
    pub event_notify: Notify,
}

impl MockState {
    pub(crate) async fn wait_until(
        &self,
        timeout: std::time::Duration,
        predicate: impl Fn(&Self) -> bool,
    ) {
        tokio::time::timeout(timeout, async {
            loop {
                let notified = self.event_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if predicate(self) {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("timed out waiting for MockState condition");
    }

    pub(crate) fn file(path: &str) -> CloudDriveFile {
        CloudDriveFile {
            id: format!("id-{path}"),
            name: path.rsplit('/').next().unwrap().into(),
            full_path_name: path.into(),
            size: 123,
            write_time_unix_secs: Some(1_700_000_000),
            ..Default::default()
        }
    }

    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            user_name: Mutex::new("cd2-user".into()),
            valid_tokens: Mutex::new(vec!["valid-api-token".into()]),
            ..Default::default()
        })
    }

    pub(crate) fn encode_fs_change_frame(
        change_type: FileSystemChangeType,
        is_dir: bool,
        path: &str,
        new_path: Option<&str>,
    ) -> Vec<u8> {
        let mut change = ProtoWriter::new();
        change.write_varint(1, change_type as u64);
        change.write_bool(2, is_dir);
        change.write_string(3, path);
        if let Some(np) = new_path {
            change.write_string(4, np);
        }
        let mut msg = ProtoWriter::new();
        msg.write_varint(1, 4);
        msg.write_bytes(5, &change.into_bytes());
        encode_data_frame(&msg.into_bytes())
    }
}

pub(crate) struct MockServer {
    pub url: String,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl MockServer {
    pub(crate) async fn start(state: Arc<MockState>) -> Self {
        let app = Router::new()
            .route(
                "/clouddrive.CloudDriveFileSrv/GetSystemInfo",
                post(handle_get_system_info),
            )
            .route(
                "/clouddrive.CloudDriveFileSrv/GetToken",
                post(handle_get_token),
            )
            .route(
                "/clouddrive.CloudDriveFileSrv/GetMountPoints",
                post(handle_get_mount_points),
            )
            .route(
                "/clouddrive.CloudDriveFileSrv/FindFileByPath",
                post(handle_find_file_by_path),
            )
            .route(
                "/clouddrive.CloudDriveFileSrv/GetSubFiles",
                post(handle_get_sub_files),
            )
            .route(
                "/clouddrive.CloudDriveFileSrv/CreateFolder",
                post(handle_write),
            )
            .route("/clouddrive.CloudDriveFileSrv/MoveFile", post(handle_write))
            .route(
                "/clouddrive.CloudDriveFileSrv/RenameFile",
                post(handle_write),
            )
            .route(
                "/clouddrive.CloudDriveFileSrv/DeleteFile",
                post(handle_write),
            )
            .route(
                "/clouddrive.CloudDriveFileSrv/PushMessage",
                post(handle_push_message),
            )
            .route(
                "/clouddrive.CloudDriveFileSrv/PrefetchFileRanges",
                post(handle_prefetch),
            )
            .route(
                "/clouddrive.CloudDriveFileSrv/CancelFilePrefetch",
                post(handle_cancel_prefetch),
            )
            .route(
                "/clouddrive.CloudDriveFileSrv/CloseFileReader",
                post(handle_close_reader),
            )
            .with_state(Arc::clone(&state));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            url: format!("http://{addr}"),
            handle,
        }
    }
}

fn trailer_frame(status: i32, message: &str) -> Vec<u8> {
    let block = if message.is_empty() {
        format!("grpc-status:{status}\r\n")
    } else {
        format!(
            "grpc-status:{status}\r\ngrpc-message:{}\r\n",
            urlencoding::encode(message)
        )
    };
    let bytes = block.as_bytes();
    let mut out = Vec::with_capacity(5 + bytes.len());
    out.push(TRAILER_FRAME_FLAG);
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
    out
}

fn grpc_ok_response(payloads: &[Vec<u8>]) -> Response {
    grpc_reply(payloads, 0, false)
}

fn grpc_reply(payloads: &[Vec<u8>], status: i32, truncate: bool) -> Response {
    let mut body = Vec::new();
    for payload in payloads {
        body.extend_from_slice(&encode_data_frame(payload));
    }
    body.extend_from_slice(&trailer_frame(status, ""));
    if truncate {
        body.pop();
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/grpc-web+proto")],
        body,
    )
        .into_response()
}

fn grpc_error_header_response(status: i32, message: &str) -> Response {
    (
        StatusCode::OK,
        [
            (
                header::CONTENT_TYPE,
                "application/grpc-web+proto".to_string(),
            ),
            (
                header::HeaderName::from_static("grpc-status"),
                status.to_string(),
            ),
            (
                header::HeaderName::from_static("grpc-message"),
                urlencoding::encode(message).into_owned(),
            ),
        ],
        Vec::<u8>::new(),
    )
        .into_response()
}

#[allow(clippy::result_large_err)]
fn check_auth(state: &MockState, headers: &HeaderMap) -> Result<(), Response> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    let valid = state.valid_tokens.lock().unwrap();
    if valid.iter().any(|t| t == token) {
        Ok(())
    } else {
        Err(grpc_error_header_response(16, "Unauthenticated"))
    }
}

fn unwrap_request_frame(body: &Bytes) -> &[u8] {
    if body.len() >= 5 {
        let len = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
        &body[5..(5 + len).min(body.len())]
    } else {
        &[]
    }
}

async fn handle_get_system_info(State(state): State<Arc<MockState>>) -> Response {
    let mut w = ProtoWriter::new();
    w.write_bool(1, true);
    w.write_string(2, &state.user_name.lock().unwrap());
    w.write_bool(3, true);
    grpc_ok_response(&[w.into_bytes()])
}

async fn handle_get_token(State(state): State<Arc<MockState>>, body: Bytes) -> Response {
    let idx = state.get_token_calls.fetch_add(1, Ordering::SeqCst);
    let slice = unwrap_request_frame(&body);
    let mut r = ProtoReader::new(slice);
    let mut user = String::new();
    let mut pass = String::new();
    while let Ok(Some((f, wt))) = r.read_tag() {
        match (f, wt) {
            (1, WireType::LengthDelimited) => user = r.read_string().unwrap_or_default(),
            (2, WireType::LengthDelimited) => pass = r.read_string().unwrap_or_default(),
            _ => {
                let _ = r.skip_field(wt);
            }
        }
    }
    let mut w = ProtoWriter::new();
    if user == "alice" && pass == "secret" {
        let minted = {
            let queue = state.minted_tokens.lock().unwrap();
            queue
                .get(idx)
                .cloned()
                .unwrap_or_else(|| format!("jwt-token-{}", idx + 1))
        };
        {
            let mut valid = state.valid_tokens.lock().unwrap();
            if !valid.contains(&minted) {
                valid.push(minted.clone());
            }
        }
        w.write_bool(1, true);
        w.write_string(3, &minted);
    } else {
        w.write_bool(1, false);
        w.write_string(2, "Bad credentials");
    }
    state.event_notify.notify_waiters();
    grpc_ok_response(&[w.into_bytes()])
}

async fn handle_get_mount_points(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = check_auth(&state, &headers) {
        return resp;
    }
    state.get_mount_points_calls.fetch_add(1, Ordering::SeqCst);
    state.event_notify.notify_waiters();
    state.get_mount_points_pause.pause_if_armed().await;
    let fail_left = state.get_mount_points_fail_count.load(Ordering::SeqCst);
    if fail_left > 0 {
        state
            .get_mount_points_fail_count
            .fetch_sub(1, Ordering::SeqCst);
        return grpc_error_header_response(14, "Mount service unavailable");
    }
    let mounts = state.mounts.lock().unwrap().clone();
    let mut w = ProtoWriter::new();
    for m in mounts {
        let mut mw = ProtoWriter::new();
        mw.write_string(1, &m.mount_path);
        mw.write_string(2, &m.source_dir);
        mw.write_bool(3, m.local_mount);
        mw.write_bool(4, m.read_only);
        mw.write_bool(9, m.is_mounted);
        w.write_bytes(1, &mw.into_bytes());
    }
    grpc_ok_response(&[w.into_bytes()])
}

fn encode_cloud_file(file: &MockCloudFile) -> Vec<u8> {
    let mut fw = ProtoWriter::new();
    fw.write_string(2, &file.name);
    fw.write_string(3, &file.full_path);
    fw.write_varint(4, file.size.max(0) as u64);
    if let Some((api_name, user_name, nick_name)) = &file.cloud_api {
        let mut aw = ProtoWriter::new();
        aw.write_string(1, api_name);
        aw.write_string(2, user_name);
        aw.write_string(3, nick_name);
        fw.write_bytes(9, &aw.into_bytes());
    }
    fw.write_bool(30, file.is_dir);
    fw.into_bytes()
}

async fn handle_find_file_by_path(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_auth(&state, &headers) {
        return resp;
    }
    state.find_file_calls.fetch_add(1, Ordering::SeqCst);
    state.event_notify.notify_waiters();
    state.find_file_pause.pause_if_armed().await;
    let slice = unwrap_request_frame(&body);
    let mut r = ProtoReader::new(slice);
    let mut req = FindFileByPathRequest::default();
    while let Ok(Some((f, wt))) = r.read_tag() {
        match (f, wt) {
            (1, WireType::LengthDelimited) => req.parent_path = r.read_string().unwrap_or_default(),
            (2, WireType::LengthDelimited) => req.path = r.read_string().unwrap_or_default(),
            _ => {
                let _ = r.skip_field(wt);
            }
        }
    }
    state.stat_paths.lock().unwrap().push(req.path.clone());
    if let Some(status) = state.find_failures.lock().unwrap().pop_front() {
        return grpc_error_header_response(status, "Injected stat failure");
    }
    if let Some(file) = state
        .remote_files
        .lock()
        .unwrap()
        .iter()
        .find(|file| file.full_path_name == req.path)
    {
        return grpc_reply(
            &[file.encode()],
            state.stat_trailer_status.load(Ordering::SeqCst),
            false,
        );
    }
    let found = state
        .files
        .lock()
        .unwrap()
        .iter()
        .find(|f| f.full_path == req.path)
        .cloned();
    match found {
        Some(file) => grpc_ok_response(&[encode_cloud_file(&file)]),
        None => grpc_error_header_response(5, "File not found"),
    }
}

async fn handle_get_sub_files(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_auth(&state, &headers) {
        return resp;
    }
    let slice = unwrap_request_frame(&body);
    let mut r = ProtoReader::new(slice);
    let mut req = ListSubFileRequest::default();
    while let Ok(Some((f, wt))) = r.read_tag() {
        match (f, wt) {
            (1, WireType::LengthDelimited) => req.path = r.read_string().unwrap_or_default(),
            (2, WireType::Varint) => req.force_refresh = r.read_bool().unwrap_or(false),
            _ => {
                let _ = r.skip_field(wt);
            }
        }
    }
    if req.force_refresh {
        state
            .force_refreshed_folders
            .lock()
            .unwrap()
            .push(req.path.clone());
        state.event_notify.notify_waiters();
    }
    if state.get_sub_files_empty_no_trailer.load(Ordering::SeqCst) {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/grpc-web+proto")],
            Body::empty(),
        )
            .into_response();
    }
    let list = state
        .subfiles
        .lock()
        .unwrap()
        .get(&req.path)
        .cloned()
        .unwrap_or_default();
    let mut reply = ProtoWriter::new();
    for file in list {
        reply.write_bytes(1, &encode_cloud_file(&file));
    }
    for file in state.remote_files.lock().unwrap().iter() {
        if file
            .full_path_name
            .rsplit_once('/')
            .is_some_and(|(parent, _)| parent == req.path.trim_end_matches('/'))
        {
            reply.write_bytes(1, &file.encode());
        }
    }
    let truncate = state
        .truncated_listings
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |count| {
            count.checked_sub(1)
        })
        .is_ok();
    grpc_reply(&[reply.into_bytes()], 0, truncate)
}

async fn handle_write(
    State(state): State<Arc<MockState>>,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_auth(&state, &headers) {
        return resp;
    }
    let payload = unwrap_request_frame(&body);
    let write = match uri.path().rsplit('/').next() {
        Some("CreateFolder") => {
            RecordedWrite::Create(CreateFolderRequest::decode(payload).unwrap())
        }
        Some("MoveFile") => RecordedWrite::Move(MoveFileRequest::decode(payload).unwrap()),
        Some("RenameFile") => RecordedWrite::Rename(RenameFileRequest::decode(payload).unwrap()),
        Some("DeleteFile") => RecordedWrite::Delete(FileRequest::decode(payload).unwrap()),
        _ => unreachable!(),
    };
    state.write_pause.pause_if_armed().await;
    let reply = write.apply(&mut state.remote_files.lock().unwrap());
    state.write_calls.lock().unwrap().push(write);
    state.event_notify.notify_waiters();
    grpc_reply(
        &[reply],
        state.write_trailer_status.load(Ordering::SeqCst),
        state.truncate_write_reply.load(Ordering::SeqCst),
    )
}

fn operation(path: &str) -> FileOperationResult {
    FileOperationResult {
        success: true,
        result_file_paths: vec![path.into()],
        ..Default::default()
    }
}

fn rejected(reason: &str) -> FileOperationResult {
    FileOperationResult {
        error_message: reason.into(),
        ..Default::default()
    }
}

impl RecordedWrite {
    fn apply(&self, files: &mut Vec<CloudDriveFile>) -> Vec<u8> {
        match self {
            Self::Create(request) => {
                let path = format!(
                    "{}/{}",
                    request.parent_path.trim_end_matches('/'),
                    request.folder_name
                );
                let folder = CloudDriveFile {
                    is_directory: true,
                    size: 0,
                    ..MockState::file(&path)
                };
                files.push(folder.clone());
                CreateFolderResult {
                    folder_created: Some(folder),
                    result: Some(operation(&path)),
                }
                .encode()
            }
            Self::Move(request) => {
                assert_eq!(request.the_file_paths.len(), 1);
                let src = &request.the_file_paths[0];
                let name = src.rsplit('/').next().unwrap();
                let dst = format!("{}/{name}", request.dest_path.trim_end_matches('/'));
                if request.conflict_policy == WireMoveFileConflictPolicy::Skip
                    && files.iter().any(|f| f.full_path_name == dst)
                {
                    return FileOperationResult {
                        success: true,
                        ..Default::default()
                    }
                    .encode();
                }
                relocate(files, src, &dst).encode()
            }
            Self::Rename(request) => {
                let (parent, _) = request.the_file_path.rsplit_once('/').unwrap();
                relocate(
                    files,
                    &request.the_file_path,
                    &format!("{parent}/{}", request.new_name),
                )
                .encode()
            }
            Self::Delete(request) => {
                if let Some(index) = files.iter().position(|f| f.full_path_name == request.path) {
                    files.remove(index);
                    operation(&request.path).encode()
                } else {
                    rejected("Missing file").encode()
                }
            }
        }
    }
}

fn relocate(files: &mut [CloudDriveFile], src: &str, dst: &str) -> FileOperationResult {
    let Some(file) = files.iter_mut().find(|file| file.full_path_name == src) else {
        return rejected("Missing file");
    };
    file.full_path_name = dst.into();
    file.name = dst.rsplit('/').next().unwrap().into();
    operation(dst)
}

async fn handle_push_message(State(state): State<Arc<MockState>>, headers: HeaderMap) -> Response {
    state.push_stream_calls.fetch_add(1, Ordering::SeqCst);
    state.event_notify.notify_waiters();
    state.push_header_pause.pause_if_armed().await;
    if state
        .push_unavailable_count
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
        .is_ok()
    {
        return grpc_error_header_response(14, "Service unavailable");
    }
    let fail_left = state.push_fail_auth_count.load(Ordering::SeqCst);
    if fail_left > 0 {
        state.push_fail_auth_count.fetch_sub(1, Ordering::SeqCst);
        return grpc_error_header_response(16, "Expired token");
    }
    let trailer_fail_left = state
        .push_fail_auth_via_trailer_count
        .load(Ordering::SeqCst);
    if trailer_fail_left > 0 {
        state
            .push_fail_auth_via_trailer_count
            .fetch_sub(1, Ordering::SeqCst);
        let body = trailer_frame(16, "Expired trailer token");
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/grpc-web+proto")],
            body,
        )
            .into_response();
    }
    if let Err(resp) = check_auth(&state, &headers) {
        return resp;
    }
    let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
    *state.push_tx.lock().unwrap() = Some(tx);
    state.event_notify.notify_waiters();

    let stream = async_stream::stream! {
        while let Some(frame) = rx.recv().await {
            yield Ok::<Bytes, std::io::Error>(Bytes::from(frame));
        }
        yield Ok(Bytes::from(trailer_frame(0, "")));
    };

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/grpc-web+proto")],
        Body::from_stream(stream),
    )
        .into_response()
}

async fn handle_prefetch(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_auth(&state, &headers) {
        return resp;
    }
    let slice = unwrap_request_frame(&body);
    let mut r = ProtoReader::new(slice);
    let mut req = PrefetchFileRangesRequest::default();
    while let Ok(Some((f, wt))) = r.read_tag() {
        match (f, wt) {
            (1, WireType::LengthDelimited) => req.path = r.read_string().unwrap_or_default(),
            (2, WireType::LengthDelimited) => {
                if let Ok(nested) = r.read_bytes() {
                    let mut nr = ProtoReader::new(nested);
                    let mut range = ByteRange::default();
                    while let Ok(Some((nf, nwt))) = nr.read_tag() {
                        match (nf, nwt) {
                            (1, WireType::Varint) => range.start = nr.read_varint().unwrap_or(0),
                            (2, WireType::Varint) => range.length = nr.read_varint().unwrap_or(0),
                            _ => {
                                let _ = nr.skip_field(nwt);
                            }
                        }
                    }
                    req.ranges.push(range);
                }
            }
            (3, WireType::Varint) => req.priority = r.read_varint().unwrap_or(0) as u32,
            (5, WireType::Varint) => req.ttl_seconds = r.read_varint().unwrap_or(0) as u32,
            (6, WireType::Varint) => req.replace_existing = r.read_bool().unwrap_or(false),
            _ => {
                let _ = r.skip_field(wt);
            }
        }
    }
    let accepted = req.ranges.len() as u32;
    state.prefetches.lock().unwrap().push(RecordedPrefetch {
        path: req.path,
        ranges: req.ranges,
        priority: req.priority,
        ttl_seconds: req.ttl_seconds,
        replace_existing: req.replace_existing,
    });
    state.event_notify.notify_waiters();
    let mut reply = ProtoWriter::new();
    reply.write_varint(1, 1);
    reply.write_varint(2, u64::from(accepted));
    grpc_ok_response(&[reply.into_bytes()])
}

async fn handle_cancel_prefetch(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_auth(&state, &headers) {
        return resp;
    }
    let slice = unwrap_request_frame(&body);
    let mut r = ProtoReader::new(slice);
    let mut req = CancelFilePrefetchRequest::default();
    while let Ok(Some((f, wt))) = r.read_tag() {
        match (f, wt) {
            (1, WireType::LengthDelimited) => req.path = r.read_string().unwrap_or_default(),
            _ => {
                let _ = r.skip_field(wt);
            }
        }
    }
    state.cancel_pause.pause_if_armed().await;
    state.cancelled_prefetches.lock().unwrap().push(req.path);
    state.event_notify.notify_waiters();
    grpc_ok_response(&[Vec::new()])
}

async fn handle_close_reader(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(resp) = check_auth(&state, &headers) {
        return resp;
    }
    let slice = unwrap_request_frame(&body);
    let mut r = ProtoReader::new(slice);
    let mut req = FileRequest::default();
    while let Ok(Some((f, wt))) = r.read_tag() {
        match (f, wt) {
            (1, WireType::LengthDelimited) => req.path = r.read_string().unwrap_or_default(),
            _ => {
                let _ = r.skip_field(wt);
            }
        }
    }
    state.closed_readers.lock().unwrap().push(req.path);
    state.event_notify.notify_waiters();
    grpc_ok_response(&[Vec::new()])
}

#[tokio::test]
async fn successful_move_path_cannot_confirm_a_replaced_object() -> Result<(), crate::GrpcWebError>
{
    let state = MockState::new();
    let server = MockServer::start(state.clone()).await;
    let client = crate::CloudDriveClient::new(crate::CloudDriveConfig {
        cloud_drive_url: server.url.clone(),
        api_token: "valid-api-token".into(),
        ..Default::default()
    })?;
    let before = MockState::file("/drive/in/a");
    state.remote_files.lock().unwrap().push(before.clone());
    // An independent writer replaces the source after preflight. CD2 still
    // reports the expected path for the object it actually moved.
    state.write_pause.arm();
    let (result, ()) = tokio::join!(
        client.move_file(&before.full_path_name, "/drive/out", Default::default()),
        async {
            state.write_pause.wait_for_call().await;
            state.remote_files.lock().unwrap()[0].id = "replacement".into();
            state.write_pause.resume();
        }
    );
    let result = result?;
    assert!(result.success);
    assert_eq!(result.result_file_paths, ["/drive/out/a"]);
    assert_eq!(
        client
            .reconcile_uncertain_move(&before, "/drive/out/a")
            .await?,
        crate::Reconciliation::Ambiguous
    );
    assert_eq!(state.write_calls.lock().unwrap().len(), 1);
    Ok(())
}
