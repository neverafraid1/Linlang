//! SystemService + ConfigurationService + ScheduledTaskService route handlers.

mod logs;
use crate::access::require_server_feature;
use logs::*;
mod configuration;
use configuration::*;
mod tasks;
use tasks::*;
mod library_options;
pub use library_options::*;

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    extract::{
        ConnectInfo, Extension, Path, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use emby_core::{config::DEFAULT_SERVER_NAME, linlang_version};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::access::{is_in_endpoint_network, network_settings, resolve_client_ip_with_networks};
use crate::middleware::auth::AuthenticatedUser;
use crate::state::ServerControl;
use std::sync::Arc;
#[derive(Clone)]
pub(crate) struct SystemRoutes {
    pub(crate) config: Arc<emby_core::config::AppConfig>,
    pub(crate) runtime_config: Arc<emby_app::runtime::RuntimeConfigStore>,
    pub(crate) accounts: emby_app::authentication::Accounts,
    pub(crate) configuration: emby_app::configuration::Configuration,
    pub(crate) tasks: Option<emby_app::tasks::TaskService>,
    pub(crate) server_control_tx: Option<tokio::sync::watch::Sender<ServerControl>>,
    pub(crate) session_cache: emby_app::runtime::SessionRegistry,
    pub(crate) log_broadcast_tx: Arc<tokio::sync::broadcast::Sender<String>>,
}
impl SystemRoutes {
    fn task_service(&self) -> ApiResult<&emby_app::tasks::TaskService> {
        self.tasks.as_ref().ok_or_else(|| {
            ApiError::ServiceUnavailable("Scheduled task service is unavailable".into())
        })
    }
}

use std::{
    collections::BTreeSet,
    net::{IpAddr, SocketAddr},
    sync::OnceLock,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;
use tokio_util::io::ReaderStream;

const WAKE_ON_LAN_INFO_TTL: Duration = Duration::from_secs(30);

#[derive(Default)]
struct WakeOnLanInfoSnapshot {
    refreshed_at: Option<Instant>,
    targets: Vec<Value>,
}

#[derive(Default)]
struct WakeOnLanCache {
    snapshot: RwLock<WakeOnLanInfoSnapshot>,
    refresh: Arc<tokio::sync::Mutex<()>>,
}

impl WakeOnLanCache {
    async fn cached(&self) -> Option<Vec<Value>> {
        let snapshot = self.snapshot.read().await;
        snapshot
            .refreshed_at
            .is_some_and(|time| time.elapsed() < WAKE_ON_LAN_INFO_TTL)
            .then(|| snapshot.targets.clone())
    }

    async fn get(
        self: &Arc<Self>,
        probe: impl Future<Output = std::io::Result<Vec<String>>> + Send + 'static,
    ) -> Vec<Value> {
        if let Some(cached) = self.cached().await {
            return cached;
        }
        // The owner retains the refresh permit even if the HTTP client leaves
        // or its read budget expires while a sysfs read is still running.
        let refresh = async {
            let permit = self.refresh.clone().lock_owned().await;
            if let Some(cached) = self.cached().await {
                return Ok(cached);
            }
            let cache = Arc::clone(self);
            tokio::spawn(async move {
                let _permit = permit;
                let targets = probe
                    .await?
                    .into_iter()
                    .map(|mac_address| {
                        json!({
                            "BroadcastAddress": "255.255.255.255",
                            "MacAddress": mac_address,
                            "Port": 9
                        })
                    })
                    .collect::<Vec<_>>();
                *cache.snapshot.write().await = WakeOnLanInfoSnapshot {
                    refreshed_at: Some(Instant::now()),
                    targets: targets.clone(),
                };
                Ok::<_, std::io::Error>(targets)
            })
            .await
            .map_err(std::io::Error::other)?
        };
        match tokio::time::timeout(Duration::from_secs(3), refresh).await {
            Ok(Ok(targets)) => return targets,
            Ok(Err(error)) => tracing::warn!(%error, "Wake-on-LAN discovery failed"),
            Err(_) => tracing::warn!("Wake-on-LAN discovery timed out"),
        }
        self.snapshot.read().await.targets.clone()
    }
}

#[derive(Clone)]
struct PublicSystemState {
    server_id: String,
    runtime_config: std::sync::Arc<emby_app::runtime::RuntimeConfigStore>,
}

impl axum::extract::FromRef<SystemRoutes> for PublicSystemState {
    fn from_ref(state: &SystemRoutes) -> Self {
        Self {
            server_id: state.config.server_id.clone(),
            runtime_config: state.runtime_config.clone(),
        }
    }
}

fn public_router<S>() -> Router<S>
where
    S: Clone + Send + Sync + 'static,
    PublicSystemState: axum::extract::FromRef<S>,
{
    Router::new()
        .route(
            "/System/Info/Public",
            get(get_public_system_info).head(get_public_system_info_head),
        )
        .route("/System/Ping", get(ping).post(ping))
}

pub(crate) fn router() -> Router<SystemRoutes> {
    Router::new()
        .route("/System/Info", get(get_system_info))
        .route("/Linlang/System/Health", get(get_system_health))
        .merge(public_router())
        // 日志 — `/System/Logs` 返回数组，`/System/Logs/Query` 返回分页 QueryResult
        .route("/System/Logs/Query", get(query_log_files))
        .route("/System/Logs/{name}/Stream", get(stream_log_lines))
        .route("/System/Logs/{name}", get(get_log_by_name))
        .route("/System/Logs/{name}/Lines", get(get_log_lines))
        .route("/System/Logs", get(list_log_files))
        .route("/System/Logs/Log", get(get_log_compat))
        .route("/System/ActivityLog/Entries", get(get_activity_log))
        .route(
            "/System/Restart",
            post(|s, a| control_server(s, a, ServerControl::Restart)),
        )
        .route(
            "/System/Shutdown",
            post(|s, a| control_server(s, a, ServerControl::Shutdown)),
        )
        .route("/System/Endpoint", get(get_endpoint_info))
        .route("/System/WakeOnLanInfo", get(get_wol_info))
        .route(
            "/Linlang/MetadataProviders",
            get(get_metadata_provider_settings),
        )
        .route(
            "/System/Configuration",
            get(get_configuration).post(update_configuration),
        )
        .route("/System/Configuration/Partial", post(update_configuration))
        .route(
            "/System/Configuration/{key}",
            get(get_config_section).post(update_config_section),
        )
        .route("/ScheduledTasks", get(list_scheduled_tasks))
        .route("/ScheduledTasks/{id}", get(get_scheduled_task))
        .route("/ScheduledTasks/{id}/Triggers", post(update_task_triggers))
        .route(
            "/ScheduledTasks/Running/{id}",
            post(start_task).delete(stop_task),
        )
        .route("/ScheduledTasks/Running/{id}/Delete", post(stop_task))
        // 发行说明（stub）
        .route("/System/ReleaseNotes", get(get_release_notes))
        .route(
            "/System/ReleaseNotes/Versions",
            get(get_release_notes_versions),
        )
        // 媒体库可用选项
        .route(
            "/Libraries/AvailableOptions",
            get(get_available_library_options),
        )
}

fn parse_os_release_field(raw: &str, key: &str) -> Option<String> {
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let Some((k, v)) = trimmed.split_once('=') else {
            continue;
        };
        if k.trim() != key {
            continue;
        }
        let mut value = v.trim();
        if ((value.starts_with('"') && value.ends_with('"'))
            || (value.starts_with('\'') && value.ends_with('\'')))
            && value.len() >= 2
        {
            value = &value[1..value.len() - 1];
        }
        let unescaped = value.replace("\\\"", "\"").replace("\\\\", "\\");
        let cleaned = unescaped.trim();
        if !cleaned.is_empty() {
            return Some(cleaned.to_string());
        }
    }
    None
}

fn format_linux_os_display_name(
    os_release: Option<&str>,
    debian_version: Option<&str>,
    kernel_release: Option<&str>,
) -> String {
    let distro = os_release.and_then(|raw| {
        let mut pretty = parse_os_release_field(raw, "PRETTY_NAME").or_else(|| {
            let name = parse_os_release_field(raw, "NAME")?;
            match parse_os_release_field(raw, "VERSION")
                .or_else(|| parse_os_release_field(raw, "VERSION_ID"))
            {
                Some(ver) => Some(format!("{name} {ver}")),
                None => Some(name),
            }
        })?;

        // Debian's PRETTY_NAME omits the point release (e.g. "13" instead of "13.8"),
        // whereas DEBIAN_VERSION_FULL or /etc/debian_version carries the full version.
        let full_ver = parse_os_release_field(raw, "DEBIAN_VERSION_FULL").or_else(|| {
            debian_version
                .map(str::trim)
                .filter(|v| !v.is_empty() && v.chars().next().is_some_and(|c| c.is_ascii_digit()))
                .map(str::to_string)
        });
        let major_ver = parse_os_release_field(raw, "VERSION_ID");
        if let (Some(full), Some(major)) = (full_ver, major_ver)
            && full != major
            && full.starts_with(&format!("{major}."))
        {
            let target = format!(" {major} ");
            if pretty.contains(&target) {
                pretty = pretty.replacen(&target, &format!(" {full} "), 1);
            } else if pretty.ends_with(&format!(" {major}")) {
                let prefix_len = pretty.len() - major.len();
                pretty.replace_range(prefix_len.., &full);
            }
        }
        Some(pretty)
    });

    let kernel = kernel_release
        .map(str::trim)
        .filter(|value| !value.is_empty());

    match (kernel, distro) {
        (Some(k), Some(d)) => format!("Linux {k} · {d}"),
        (Some(k), None) => format!("Linux {k}"),
        (None, Some(d)) if d.to_ascii_lowercase().contains("linux") => d,
        (None, Some(d)) => format!("Linux · {d}"),
        (None, None) => "Linux".to_string(),
    }
}

async fn operating_system_display_name() -> &'static str {
    static DISPLAY_NAME: tokio::sync::OnceCell<String> = tokio::sync::OnceCell::const_new();
    DISPLAY_NAME
        .get_or_init(|| async {
            match std::env::consts::OS {
                "linux" => {
                    let os_release = match tokio::fs::read_to_string("/etc/os-release").await {
                        Ok(content) => Some(content),
                        Err(_) => tokio::fs::read_to_string("/usr/lib/os-release").await.ok(),
                    };
                    let debian_version =
                        tokio::fs::read_to_string("/etc/debian_version").await.ok();
                    let kernel_release = tokio::fs::read_to_string("/proc/sys/kernel/osrelease")
                        .await
                        .ok();
                    format_linux_os_display_name(
                        os_release.as_deref(),
                        debian_version.as_deref(),
                        kernel_release.as_deref(),
                    )
                }
                "macos" => "MacOS".to_string(),
                "windows" => "Windows".to_string(),
                other => other.to_string(),
            }
        })
        .await
        .as_str()
}

fn operating_system_name() -> &'static str {
    match std::env::consts::OS {
        "linux" => "Linux",
        "macos" => "MacOS",
        "windows" => "Windows",
        other => other,
    }
}

async fn build_system_info(state: &SystemRoutes) -> Value {
    let wake_on_lan_info = collect_wake_on_lan_info().await;
    json!({
        "SystemUpdateLevel": "Release",
        "OperatingSystemDisplayName": operating_system_display_name().await,
        "HasPendingRestart": false,
        "IsShuttingDown": state.session_cache.is_ws_shutting_down()
            || state.server_control_tx.as_ref().is_some_and(|tx| *tx.borrow() != ServerControl::None),
        "HasImageEnhancers": false,
        "OperatingSystem": operating_system_name(),
        "SupportsLibraryMonitor": true,
        "SupportsLocalPortConfiguration": true,
        "SupportsWakeServer": false,
        "WebSocketPortNumber": state.config.server_port as i32,
        "CompletedInstallations": [],
        "CanSelfRestart": state.server_control_tx.as_ref().is_some_and(|tx| !tx.is_closed()),
        "CanSelfUpdate": false,
        "CanLaunchWebBrowser": false,
        "HttpServerPortNumber": state.config.server_port as i32,
        "SupportsHttps": false,
        "HttpsPortNumber": 8920,
        "HasUpdateAvailable": false,
        "SupportsAutoRunAtStartup": false,
        "HardwareAccelerationRequiresPremiere": true,
        "WakeOnLanInfo": wake_on_lan_info,
        "IsInMaintenanceMode": false,
        "LocalAddresses": [],
        "RemoteAddresses": [],
        "ServerName": DEFAULT_SERVER_NAME,
        "Version": linlang_version(),
        "Id": state.config.server_id.clone()
    })
}

async fn get_system_info(
    State(state): State<SystemRoutes>,
    Extension(_auth): Extension<AuthenticatedUser>,
) -> impl IntoResponse {
    let mut info = build_system_info(&state).await;
    if let Some(server_name) = state.runtime_config.read().await.server_name.clone() {
        info["ServerName"] = json!(server_name);
    }
    Json(info)
}

async fn get_public_system_info(State(state): State<PublicSystemState>) -> impl IntoResponse {
    let server_name = state
        .runtime_config
        .read()
        .await
        .server_name
        .clone()
        .unwrap_or_else(|| DEFAULT_SERVER_NAME.to_string());
    Json(json!({
        "LocalAddresses": [],
        "RemoteAddresses": [],
        "ServerName": server_name,
        "Version": linlang_version(),
        "Id": state.server_id
    }))
}

// Emby does not expose a HEAD representation for the public server-info route.
// Avoid Axum's default HEAD-to-GET behavior, which otherwise returned a 200 here.
async fn get_public_system_info_head() -> Response {
    // Emby intentionally rejects HEAD on this public GET endpoint. Its response
    // advertises a 38-byte representation (rather than deriving the generic
    // fallback message from the request path), so preserve that wire contract.
    let mut response = crate::router::emby_file_not_found_head_response("");
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        axum::http::HeaderValue::from_static("38"),
    );
    response
}

async fn ping() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain")],
        "Emby Server",
    )
}

/// GET /System/ActivityLog/Entries
#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct ActivityLogQuery {
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    start_index: Option<i64>,
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    limit: Option<i64>,
    min_date: Option<String>,
}

fn activity_min_date_error(value: &str) -> ApiError {
    let normalized = if value.ends_with('Z') {
        value.to_owned()
    } else {
        format!("{value}Z")
    };
    ApiError::PlainText {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: if value.chars().next().is_some_and(char::is_alphabetic) {
            format!(
                "The string '{normalized}' was not recognized as a valid DateTime. There is an unknown word starting at index '0'."
            )
        } else {
            format!("String '{normalized}' was not recognized as a valid DateTime.")
        },
    }
}

fn parse_activity_min_date(value: &str) -> ApiResult<chrono::DateTime<chrono::Utc>> {
    if let Ok(value) = chrono::DateTime::parse_from_rfc3339(value) {
        return Ok(value.with_timezone(&chrono::Utc));
    }
    if let Ok(value) = chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d") {
        return Ok(value.and_time(chrono::NaiveTime::MIN).and_utc());
    }
    for format in [
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M:%S%.f",
        "%m/%d/%Y",
        "%m/%d/%Y %H:%M",
        "%m/%d/%Y %H:%M:%S",
        "%m/%d/%Y %H:%M:%S%.f",
    ] {
        if let Ok(value) = chrono::NaiveDateTime::parse_from_str(value, format) {
            return Ok(value.and_utc());
        }
        if let Ok(value) = chrono::NaiveDate::parse_from_str(value, format) {
            return Ok(value.and_time(chrono::NaiveTime::MIN).and_utc());
        }
    }

    // .NET's ISO parser reports a more specific Gregorian-calendar failure
    // for an otherwise valid date prefix with an invalid day in a time value.
    let date_prefix = value.get(..10).unwrap_or_default();
    let has_iso_time = value
        .as_bytes()
        .get(10)
        .is_some_and(|separator| *separator == b'T' || *separator == b' ');
    let date_has_valid_month = date_prefix
        .get(5..7)
        .and_then(|month| month.parse::<u32>().ok())
        .is_some_and(|month| (1..=12).contains(&month));
    if has_iso_time
        && date_has_valid_month
        && date_prefix.len() == 10
        && chrono::NaiveDate::parse_from_str(date_prefix, "%Y-%m-%d").is_err()
    {
        return Err(ApiError::PlainText {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: format!(
                "The DateTime represented by the string '{normalized}' is not supported in calendar 'System.Globalization.GregorianCalendar'.",
                normalized = if value.ends_with('Z') {
                    value.to_owned()
                } else {
                    format!("{value}Z")
                },
            ),
        });
    }
    Err(activity_min_date_error(value))
}

async fn get_activity_log(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<ActivityLogQuery>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    let start = q.start_index.unwrap_or(0).max(0);
    let limit = Some(q.limit.unwrap_or(2_000).clamp(0, 2_000));
    let min_date = q
        .min_date
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .map(parse_activity_min_date)
        .transpose()?;
    Ok(Json(
        state
            .accounts
            .activity_log()
            .entries(start, limit, min_date, q.limit.is_some())
            .await?,
    ))
}

async fn control_server(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    action: ServerControl,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    if !state
        .server_control_tx
        .as_ref()
        .is_some_and(|sender| sender.send(action).is_ok())
    {
        return Err(ApiError::PlainText {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: "Server process control is unavailable.".into(),
        });
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn get_endpoint_info(
    State(state): State<SystemRoutes>,
    Extension(_auth): Extension<AuthenticatedUser>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let (is_behind_proxy, local_networks) = network_settings(&state.accounts).await?;
    let peer_ip = connect_info.map(|Extension(ConnectInfo(addr))| addr.ip());
    let client_ip =
        resolve_client_ip_with_networks(&headers, peer_ip, is_behind_proxy, &local_networks);

    Ok(Json(endpoint_info(client_ip, &local_networks)))
}

async fn get_wol_info(Extension(_auth): Extension<AuthenticatedUser>) -> impl IntoResponse {
    Json(collect_wake_on_lan_info().await)
}

async fn collect_wake_on_lan_info() -> Vec<Value> {
    static CACHE: OnceLock<Arc<WakeOnLanCache>> = OnceLock::new();
    CACHE
        .get_or_init(Arc::default)
        .get(discover_interfaces())
        .await
}

#[cfg(not(target_os = "macos"))]
async fn discover_interfaces() -> std::io::Result<Vec<String>> {
    tokio::task::spawn_blocking(interface_mac_addresses)
        .await
        .map_err(std::io::Error::other)?
}

#[cfg(target_os = "linux")]
// runtime-guard: allow-blocking(spawn_blocking-wol-discovery)
fn interface_mac_addresses() -> std::io::Result<Vec<String>> {
    let mut macs = BTreeSet::new();
    let entries = std::fs::read_dir("/sys/class/net")?;
    for entry in entries.flatten() {
        let interface_name = entry.file_name();
        if interface_name == "lo" {
            continue;
        }
        let Ok(raw) = std::fs::read_to_string(entry.path().join("address")) else {
            continue;
        };
        if let Some(mac) = normalize_mac_address(&raw) {
            macs.insert(mac);
        }
    }
    Ok(macs.into_iter().collect())
}

#[cfg(target_os = "macos")]
async fn discover_interfaces() -> std::io::Result<Vec<String>> {
    use tokio::io::AsyncReadExt;
    let mut child = tokio::process::Command::new("ifconfig")
        .arg("-a")
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut output = Vec::new();
    let inspect = async {
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| std::io::Error::other("Missing ifconfig output"))?;
        stdout.take(1_048_577).read_to_end(&mut output).await?;
        if output.len() > 1_048_576 {
            return Err(std::io::Error::other("Oversized ifconfig output"));
        }
        child.wait().await
    };
    let result = tokio::time::timeout(Duration::from_secs(2), inspect)
        .await
        .map_err(std::io::Error::other)
        .and_then(std::convert::identity);
    match result {
        Ok(status) if status.success() => {}
        Ok(status) => {
            return Err(std::io::Error::other(format!(
                "ifconfig exited with {status}"
            )));
        }
        Err(cause) => {
            if let Err(error) = child.start_kill() {
                tracing::warn!(%error, "Could not stop ifconfig");
            }
            child.wait().await?;
            return Err(cause);
        }
    }
    let mut macs = BTreeSet::new();
    for line in String::from_utf8_lossy(&output).lines() {
        let mut fields = line.split_whitespace();
        if fields.next() != Some("ether") {
            continue;
        }
        if let Some(mac) = fields.next().and_then(normalize_mac_address) {
            macs.insert(mac);
        }
    }
    Ok(macs.into_iter().collect())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn interface_mac_addresses() -> std::io::Result<Vec<String>> {
    Ok(Vec::new())
}

fn normalize_mac_address(value: &str) -> Option<String> {
    let normalized: String = value
        .chars()
        .filter(|character| character.is_ascii_hexdigit())
        .collect();
    if normalized.len() != 12
        || normalized == "000000000000"
        || !normalized.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return None;
    }
    Some(normalized.to_ascii_uppercase())
}

/// GET /System/ReleaseNotes
async fn get_release_notes(Extension(_auth): Extension<AuthenticatedUser>) -> impl IntoResponse {
    StatusCode::NO_CONTENT
}

/// GET /System/ReleaseNotes/Versions
async fn get_release_notes_versions(
    Extension(_auth): Extension<AuthenticatedUser>,
) -> impl IntoResponse {
    // A standalone Linlang installation has no Emby update feed.  Expose the
    // running compatible release using the exact PackageVersionInfo fields
    // returned by Emby instead of inventing a historical release record.
    Json(json!([{
        "name": linlang_version(),
        "versionStr": linlang_version(),
        "classification": "Release",
    }]))
}

fn endpoint_info(client_ip: Option<IpAddr>, local_networks: &[String]) -> Value {
    let is_local = client_ip.is_some_and(|ip| ip.is_loopback());
    let is_in_network = is_in_endpoint_network(client_ip, local_networks);

    // `Net.EndPointInfo` deliberately contains only these two booleans.
    json!({
        "IsLocal": is_local,
        "IsInNetwork": is_in_network,
    })
}

#[cfg(test)]
mod tests;
