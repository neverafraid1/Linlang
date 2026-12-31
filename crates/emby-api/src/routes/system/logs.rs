use super::*;

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct LogFilesQuery {
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    start_index: Option<i64>,
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    limit: Option<i64>,
}

fn is_log_name(name: &str) -> bool {
    name.ends_with(".log") || name.ends_with(".txt") || name.starts_with("linlangserver.log.")
}

async fn collect_log_files(state: &SystemRoutes) -> ApiResult<Vec<Value>> {
    let log_dir = state.config.data_dir.join("logs");
    let mut files: Vec<Value> = Vec::new();
    let mut entries = match tokio::fs::read_dir(&log_dir).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(files),
        Err(error) => {
            return Err(ApiError::InternalError(format!(
                "Cannot read log directory: {error}"
            )));
        }
    };
    while let Some(entry) = entries.next_entry().await.map_err(|error| {
        ApiError::InternalError(format!("Cannot enumerate log directory: {error}"))
    })? {
        if let Some(name) = entry.file_name().to_str()
            && is_log_name(name)
        {
            let meta = match entry.metadata().await {
                Ok(meta) if meta.is_file() => meta,
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(ApiError::InternalError(format!(
                        "Cannot inspect log file '{name}': {error}"
                    )));
                }
            };
            let size = meta.len();
            let modified = meta
                .modified()
                .ok()
                .map(|t| chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339());
            let created = meta
                .created()
                .ok()
                .map(|t| chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339());
            files.push(json!({
                "Name": name,
                "Size": size,
                "DateCreated": created,
                "DateModified": modified,
            }));
        }
    }
    // 按修改时间倒序
    files.sort_by(|a, b| {
        let ta = a["DateModified"].as_str().unwrap_or("");
        let tb = b["DateModified"].as_str().unwrap_or("");
        tb.cmp(ta)
            .then_with(|| a["Name"].as_str().cmp(&b["Name"].as_str()))
    });
    Ok(files)
}

/// GET /System/Logs — 返回日志文件数组（符合 Emby 4.10 契约）
pub(super) async fn list_log_files(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    let files = collect_log_files(&state).await?;
    Ok(Json(files))
}

pub(super) async fn query_log_files(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<LogFilesQuery>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    let files = collect_log_files(&state).await?;
    let total = files.len() as i64;
    let start = query.start_index.unwrap_or(0).max(0) as usize;
    let items = if let Some(limit) = query.limit {
        files
            .into_iter()
            .skip(start)
            .take(limit.max(0) as usize)
            .collect::<Vec<_>>()
    } else {
        files.into_iter().skip(start).collect::<Vec<_>>()
    };
    Ok(Json(json!({ "Items": items, "TotalRecordCount": total })))
}

async fn open_log_file(
    state: &SystemRoutes,
    auth: &AuthenticatedUser,
    name: &str,
) -> ApiResult<tokio::fs::File> {
    require_server_feature(&state.accounts, auth, "ManageServer").await?;
    let safe_name = validate_log_name(name)?;
    let missing = || ApiError::NotFound(format!("Log file '{safe_name}' not found"));
    if !is_log_name(safe_name) {
        return Err(missing());
    }
    let path = state.config.data_dir.join("logs").join(safe_name);
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    #[cfg(not(unix))]
    {
        let metadata = tokio::fs::symlink_metadata(&path)
            .await
            .map_err(|_| missing())?;
        if !metadata.is_file() {
            return Err(missing());
        }
    }
    let file = options.open(path).await.map_err(|error| {
        #[cfg(unix)]
        if error.raw_os_error() == Some(libc::ELOOP) {
            return missing();
        }
        if error.kind() == std::io::ErrorKind::NotFound {
            missing()
        } else {
            ApiError::InternalError(format!("Cannot read log file '{safe_name}': {error}"))
        }
    })?;
    let metadata = file.metadata().await.map_err(|error| {
        ApiError::InternalError(format!("Cannot inspect log file '{safe_name}': {error}"))
    })?;
    if !metadata.is_file() {
        return Err(missing());
    }
    Ok(file)
}

/// GET /System/Logs/{Name} — 返回日志文件内容（纯文本）
pub(super) async fn get_log_by_name(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> ApiResult<impl IntoResponse> {
    let file = open_log_file(&state, &auth, &name).await?;
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        axum::body::Body::from_stream(ReaderStream::new(file)),
    )
        .into_response())
}

/// Streams appended log lines after the client has loaded its initial history.
/// Subscribes to the in-process tracing broadcast channel (no disk polling) and
/// registers in `ws_connections` so session logout, user disable, device removal,
/// or admin demotion immediately terminates the stream.
pub(super) async fn stream_log_lines(
    ws: WebSocketUpgrade,
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(name): Path<String>,
) -> ApiResult<Response> {
    // The same event goes to the rolling file and the broadcast channel.
    // Subscribe before checking the file and use only one live source.
    let log_rx = state.log_broadcast_tx.subscribe();
    open_log_file(&state, &auth, &name).await?;
    let permit = state
        .session_cache
        .try_admit_ws_connection(auth.user_id, emby_app::runtime::WsConnectionKind::LogStream)
        .map_err(crate::state::ws_admission_error)?;
    // tracing_appender::rolling::daily names files by UTC date, not mtime.
    let active = name == "linlangserver.log"
        || name
            == chrono::Utc::now()
                .format("linlangserver.log.%Y-%m-%d")
                .to_string();
    Ok(crate::state::configure_ws_upgrade(ws)
        .on_upgrade(move |socket| stream_log_file(socket, state, auth, log_rx, active, permit))
        .into_response())
}

async fn send_log_lines(socket: &mut WebSocket, lines: Vec<String>) -> bool {
    if lines.is_empty() {
        return true;
    }
    let payload = json!({
        "MessageType": "LogLines",
        "Data": { "Lines": lines },
    });
    let Ok(payload) = serde_json::to_string(&payload) else {
        return true;
    };
    crate::state::send_ws_message(socket, Message::Text(payload.into())).await
}

async fn handle_log_stream_client_msg(
    socket: &mut WebSocket,
    liveness: &mut emby_app::runtime::WsLiveness,
    message: Option<Result<Message, axum::Error>>,
) -> bool {
    match message {
        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => false,
        Some(Ok(Message::Ping(payload))) => {
            liveness.record_activity();
            crate::state::send_ws_message(socket, Message::Pong(payload)).await
        }
        Some(Ok(Message::Text(_) | Message::Binary(_) | Message::Pong(_))) => {
            liveness.record_activity();
            true
        }
    }
}

async fn forward_log_stream_event(
    socket: &mut WebSocket,
    log_rx: &mut tokio::sync::broadcast::Receiver<String>,
    received: Result<String, tokio::sync::broadcast::error::RecvError>,
) -> bool {
    match received {
        Ok(first_line) => {
            // Drain any immediately queued lines into one WebSocket frame.
            let mut lines = vec![first_line];
            while lines.len() < 64 {
                match log_rx.try_recv() {
                    Ok(line) => lines.push(line),
                    Err(_) => break,
                }
            }
            send_log_lines(socket, lines).await
        }
        Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
            let notice = format!("[linlang] log stream lagged; skipped {skipped} lines");
            send_log_lines(socket, vec![notice]).await
        }
        Err(tokio::sync::broadcast::error::RecvError::Closed) => false,
    }
}

async fn stream_log_file(
    mut socket: WebSocket,
    state: SystemRoutes,
    auth: AuthenticatedUser,
    mut log_rx: tokio::sync::broadcast::Receiver<String>,
    is_active_log: bool,
    mut permit: emby_app::runtime::WsAdmissionPermit,
) {
    let session_key = format!("log-stream:{}:{}", auth.session_id, uuid::Uuid::new_v4());
    let Some(mut revocation_rx) = permit.register(session_key, &auth, &auth.device_id) else {
        crate::state::send_ws_close(&mut socket).await;
        return;
    };

    if !crate::access::is_ws_auth_still_active(&state.accounts, &auth, &auth.device_id).await {
        crate::state::send_ws_close(&mut socket).await;
        return;
    }

    let mut liveness =
        emby_app::runtime::WsLiveness::new(emby_app::runtime::WS_IDLE_LIVENESS_TIMEOUT);
    let mut ping_interval = tokio::time::interval(emby_app::runtime::WS_PING_INTERVAL);
    ping_interval.tick().await;

    loop {
        tokio::select! {
            message = socket.recv() => {
                if !handle_log_stream_client_msg(&mut socket, &mut liveness, message).await {
                    break;
                }
            }
            revoked = revocation_rx.recv() => {
                if matches!(revoked, Err(tokio::sync::broadcast::error::RecvError::Closed)) {
                    crate::state::send_ws_close(&mut socket).await;
                    break;
                }
            }
            _ = ping_interval.tick() => {
                if liveness.is_expired() {
                    crate::state::send_ws_close(&mut socket).await;
                    break;
                }
                if !crate::state::send_ws_message(
                    &mut socket,
                    Message::Ping(axum::body::Bytes::new()),
                )
                .await
                {
                    break;
                }
            }
            received = log_rx.recv(), if is_active_log => {
                if !forward_log_stream_event(&mut socket, &mut log_rx, received).await {
                    break;
                }
            }
        }
    }
}

fn validate_log_name(name: &str) -> ApiResult<&str> {
    if !matches!(std::path::Path::new(name).components().next(),
        Some(std::path::Component::Normal(component)) if component == name
    ) {
        return Err(ApiError::ValidationError("Invalid log file name".into()));
    }
    Ok(name)
}

/// 兼容旧路径 GET /System/Logs/Log?name=xxx
#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct LogCompatQuery {
    name: Option<String>,
}

pub(super) async fn get_log_compat(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<LogCompatQuery>,
) -> ApiResult<impl IntoResponse> {
    let name = q.name.unwrap_or_else(|| "linlangserver.log".into());
    get_log_by_name(State(state), Extension(auth), axum::extract::Path(name)).await
}

/// GET /System/Logs/{Name}/Lines — 分页读取日志行（符合 openapi.json）
#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct LogLinesQuery {
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    start_index: Option<i64>,
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    limit: Option<i64>,
    #[allow(dead_code)]
    sanitize: Option<bool>,
}

pub(super) async fn scan_log_lines_from_reader<R: tokio::io::AsyncRead + Unpin>(
    reader: R,
    log_name: &str,
    start: usize,
    limit: usize,
) -> ApiResult<(Vec<String>, i64)> {
    let mut lines = Vec::with_capacity(limit.min(1_024));
    let mut total = 0_usize;
    let mut reader = BufReader::new(reader);
    let mut buf = Vec::with_capacity(512);
    loop {
        buf.clear();
        let bytes_read = reader.read_until(b'\n', &mut buf).await.map_err(|error| {
            ApiError::InternalError(format!("Cannot read log file '{log_name}': {error}"))
        })?;
        if bytes_read == 0 {
            break;
        }
        if total >= start && lines.len() < limit {
            let mut slice = buf.as_slice();
            if let Some(without_lf) = slice.strip_suffix(b"\n") {
                slice = without_lf.strip_suffix(b"\r").unwrap_or(without_lf);
            }
            lines.push(String::from_utf8_lossy(slice).into_owned());
        }
        total += 1;
    }
    Ok((lines, total as i64))
}

pub(super) async fn get_log_lines(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    axum::extract::Path(name): axum::extract::Path<String>,
    Query(q): Query<LogLinesQuery>,
) -> ApiResult<impl IntoResponse> {
    let file = open_log_file(&state, &auth, &name).await?;
    let start = q.start_index.unwrap_or(0).max(0) as usize;
    // Emby reports the total line count by default but returns no line bodies
    // until the caller explicitly asks for a Limit.
    let limit = q.limit.unwrap_or(0).max(0) as usize;
    let (lines, total) = scan_log_lines_from_reader(file, &name, start, limit).await?;

    Ok(Json(serde_json::json!({
        "Items": lines,
        "TotalRecordCount": total
    })))
}
