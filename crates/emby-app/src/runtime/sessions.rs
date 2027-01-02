use super::*;
use crate::authentication::AuthenticatedUser;
use std::collections::HashSet;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::AtomicUsize;

pub const MAX_GLOBAL_WS_CONNECTIONS: usize = 1024;
pub const MAX_USER_WS_CONNECTIONS: usize = 32;
pub const MAX_SESSION_WS_CONNECTIONS: usize = 8;
pub const MAX_LOG_STREAM_CONNECTIONS: usize = 8;
pub const WS_PING_INTERVAL: Duration = Duration::from_secs(30);
pub const WS_IDLE_LIVENESS_TIMEOUT: Duration = Duration::from_secs(90);

fn session_ws_routing_key(session_id: &str, connection_id: u64) -> String {
    format!("session:{session_id}:{connection_id}")
}

fn is_session_routing_key(routing_key: &str, session_id: &str) -> bool {
    routing_key == session_id
        || routing_key
            .strip_prefix("session:")
            .and_then(|rest| rest.rsplit_once(':'))
            .is_some_and(|(sid, _)| sid == session_id)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WsConnectionKind {
    Session,
    LogStream,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WsAdmissionError {
    ShuttingDown,
    GlobalLimitReached,
    UserLimitReached,
    LogStreamLimitReached,
}

/// Tracks inbound peer activity (`Text`, `Binary`, `Ping`, `Pong`) using
/// monotonic Tokio time so half-open WebSocket connections time out reliably.
#[derive(Debug, Clone, Copy)]
pub struct WsLiveness {
    last_peer_activity: tokio::time::Instant,
    timeout: Duration,
}

impl WsLiveness {
    pub fn new(timeout: Duration) -> Self {
        Self {
            last_peer_activity: tokio::time::Instant::now(),
            timeout,
        }
    }

    pub fn record_activity(&mut self) {
        self.last_peer_activity = tokio::time::Instant::now();
    }

    pub fn is_expired(&self) -> bool {
        self.last_peer_activity.elapsed() >= self.timeout
    }
}

struct WsRuntimeLimits {
    shutting_down: bool,
    global: usize,
    log_streams: usize,
    per_user: HashMap<Uuid, usize>,
}

// The HTTP handler admits the socket before spawning its upgrade task.
// Transfer the classifier with that exact permit. Only the API knows how to
// interpret the original forwarding headers, while the app owns live policy.
type NetworkClassifier =
    Arc<dyn Fn(&ClientNetworkPolicy) -> Option<std::net::IpAddr> + Send + Sync>;
tokio::task_local! {
    static WS_NETWORK: NetworkClassifier;
}

pub async fn with_ws_network<T>(
    classify: impl Fn(&ClientNetworkPolicy) -> Option<std::net::IpAddr> + Send + Sync + 'static,
    handler: impl Future<Output = T>,
) -> T {
    WS_NETWORK.scope(Arc::new(classify), handler).await
}

pub(crate) struct RegisteredUpgrade {
    routing_key: String,
    connection_id: u64,
    classify: NetworkClassifier,
}

impl RegisteredUpgrade {
    pub(crate) fn client_ip(&self, settings: &ClientNetworkPolicy) -> Option<std::net::IpAddr> {
        (self.classify)(settings)
    }

    pub(crate) fn still_registered(&self, registry: &SessionRegistry) -> bool {
        registry
            .ws_connections
            .get(&self.routing_key)
            .is_some_and(|connection| connection.connection_id == self.connection_id)
    }
}

struct WsRuntimeState {
    // One outstanding post-registration check per upgrade task. Session IDs
    // alone cannot distinguish two overlapping upgrades of the same session.
    pending: DashMap<tokio::task::Id, RegisteredUpgrade>,
    limits: StdMutex<WsRuntimeLimits>,
    ws_shutdown: watch::Sender<bool>,
    active_ws_count: AtomicUsize,
    ws_drained_notify: Notify,
}

impl Default for WsRuntimeState {
    fn default() -> Self {
        Self {
            pending: DashMap::new(),
            limits: StdMutex::new(WsRuntimeLimits {
                shutting_down: false,
                global: 0,
                log_streams: 0,
                per_user: HashMap::new(),
            }),
            ws_shutdown: watch::channel(false).0,
            active_ws_count: AtomicUsize::new(0),
            ws_drained_notify: Notify::new(),
        }
    }
}

#[derive(Default)]
pub(super) struct SessionRuntimeCoordinator {
    token_loads: emby_core::concurrency::KeyedAsyncLocks<([u8; 32], String)>,
    ws: WsRuntimeState,
}

/// RAII admission and registration guard for a live WebSocket connection.
/// Dropping the guard unregisters its `ws_connections` entry (if still active),
/// releases its global/per-user/log-stream admission quota, and notifies
/// `shutdown_websockets` when the last connection drains.
pub struct WsAdmissionPermit {
    registry: SessionRegistry,
    user_id: Uuid,
    kind: WsConnectionKind,
    registration: Option<(String, u64)>,
    classify: Option<NetworkClassifier>,
    upgrade_task: Option<tokio::task::Id>,
}

impl WsAdmissionPermit {
    /// An eviction or replacement during async authorization invalidates
    /// this particular registration, even if a sender clone still exists.
    pub fn is_registered(&self) -> bool {
        self.registration.as_ref().is_some_and(|(key, id)| {
            self.registry
                .ws_connections
                .get(key)
                .is_some_and(|entry| entry.connection_id == *id)
        })
    }

    /// Register the admitted socket in `ws_connections`. Returns `None` if
    /// graceful shutdown started between HTTP admission and socket upgrade.
    pub fn register(
        &mut self,
        routing_key: String,
        auth: &AuthenticatedUser,
        device_id: &str,
    ) -> Option<broadcast::Receiver<String>> {
        self.finish_register(|registry| {
            let (id, rx) = registry.register_ws_connection(routing_key.clone(), auth, device_id);
            (routing_key, id, rx)
        })
    }

    pub fn register_session(
        &mut self,
        session_id: String,
        auth: &AuthenticatedUser,
        device_id: &str,
    ) -> Option<broadcast::Receiver<String>> {
        self.finish_register(|registry| {
            registry.register_session_ws_connection(&session_id, auth, device_id)
        })
    }

    fn finish_register(
        &mut self,
        register: impl FnOnce(&SessionRegistry) -> (String, u64, broadcast::Receiver<String>),
    ) -> Option<broadcast::Receiver<String>> {
        let ws = &self.registry.token_loads.ws;
        let limits = ws.limits.lock().unwrap_or_else(|e| e.into_inner());
        if limits.shutting_down {
            return None;
        }
        // Serialize the per-session count, eviction and insertion with shutdown.
        let (routing_key, connection_id, rx) = register(&self.registry);
        drop(limits);
        self.registration = Some((routing_key.clone(), connection_id));
        if let Some(classify) = self.classify.take() {
            let task = tokio::task::try_id()?;
            let dashmap::mapref::entry::Entry::Vacant(slot) = ws.pending.entry(task) else {
                return None;
            };
            slot.insert(RegisteredUpgrade {
                routing_key,
                connection_id,
                classify,
            });
            self.upgrade_task = Some(task);
        }
        Some(rx)
    }
}

impl Drop for WsAdmissionPermit {
    fn drop(&mut self) {
        if let Some((routing_key, connection_id)) = self.registration.take() {
            if let Some(task) = self.upgrade_task.take() {
                self.registry
                    .token_loads
                    .ws
                    .pending
                    .remove_if(&task, |_, pending| pending.connection_id == connection_id);
            }
            self.registry
                .unregister_ws_connection(&routing_key, connection_id);
        }
        let ws = &self.registry.token_loads.ws;
        {
            let mut limits = ws.limits.lock().unwrap_or_else(|e| e.into_inner());
            limits.global = limits.global.saturating_sub(1);
            if self.kind == WsConnectionKind::LogStream {
                limits.log_streams = limits.log_streams.saturating_sub(1);
            }
            if let Some(count) = limits.per_user.get_mut(&self.user_id) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    limits.per_user.remove(&self.user_id);
                }
            }
        }
        if ws.active_ws_count.fetch_sub(1, Ordering::AcqRel) == 1 {
            ws.ws_drained_notify.notify_waiters();
        }
    }
}

pub(super) struct TimedSession {
    pub(super) session: SessionCache,
    pub(super) expires_at: Instant,
}

#[derive(Clone)]
pub struct SessionRegistry {
    pub(crate) streams: crate::streaming::StreamSlots,
    pub(super) sessions: Arc<DashMap<String, TimedSession>>,
    pub(super) api_key_sessions: Arc<DashMap<String, HashMap<String, TimedSession>>>,
    pub(super) token_loads: Arc<SessionRuntimeCoordinator>,

    /// Monotonic epoch bumped at the start of any authorization or device-ban
    /// invalidation so racing cache fills never publish stale policy/device state.
    pub(super) auth_cache_epoch: Arc<AtomicU64>,

    /// 设备禁用状态缓存: device_id -> is_disabled
    pub(super) device_disabled: Arc<DashMap<String, bool>>,

    /// 活跃会话上报通道：auth 中间件每次命中缓存时尝试发送 session id，
    /// 后台任务批量更新 last_activity_date，避免每次请求都写数据库。
    /// It is deliberately bounded: a dropped duplicate activity report is
    /// harmless, while an unbounded queue can grow with every media segment.
    pub activity_tx: mpsc::Sender<String>,

    /// WebSocket 连接管理：routing_key -> live connection record
    /// 用于向特定会话推送消息并在会话/用户/设备失效时立即断开连接
    pub ws_connections: Arc<DashMap<String, WsSessionConnection>>,
    pub(super) ws_connection_seq: Arc<AtomicU64>,
}

/// 活跃会话信息（内存缓存）
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SessionCache {
    pub session_id: String,
    pub user_id: Uuid,
    #[serde(default)]
    pub user_name: Option<String>,
    pub device_id: String,
    pub is_admin: bool,
    pub is_api_key: bool,
    pub client_name: Option<String>,
    pub device_name: Option<String>,
}

pub type CachedSession = SessionCache;

impl SessionRegistry {
    pub(crate) async fn lock_token_load(
        &self,
        token: &str,
        device_id: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        self.token_loads
            .token_loads
            .lock_owned((
                Sha256::digest(token.as_bytes()).into(),
                device_id.to_owned(),
            ))
            .await
    }

    pub(crate) fn take_registered_upgrade(&self) -> Option<RegisteredUpgrade> {
        self.token_loads
            .ws
            .pending
            .remove(&tokio::task::try_id()?)
            .map(|(_, upgrade)| upgrade)
    }

    /// Admit a new WebSocket connection before HTTP 101 upgrade, enforcing
    /// shutdown state plus global, per-user, and log-stream concurrency caps.
    pub fn try_admit_ws_connection(
        &self,
        user_id: Uuid,
        kind: WsConnectionKind,
    ) -> Result<WsAdmissionPermit, WsAdmissionError> {
        let ws = &self.token_loads.ws;
        let mut limits = ws.limits.lock().unwrap_or_else(|e| e.into_inner());
        if limits.shutting_down {
            return Err(WsAdmissionError::ShuttingDown);
        }
        if limits.global >= MAX_GLOBAL_WS_CONNECTIONS {
            return Err(WsAdmissionError::GlobalLimitReached);
        }
        if kind == WsConnectionKind::LogStream && limits.log_streams >= MAX_LOG_STREAM_CONNECTIONS {
            return Err(WsAdmissionError::LogStreamLimitReached);
        }
        let user_count = limits.per_user.get(&user_id).copied().unwrap_or(0);
        if user_count >= MAX_USER_WS_CONNECTIONS {
            return Err(WsAdmissionError::UserLimitReached);
        }
        limits.global += 1;
        if kind == WsConnectionKind::LogStream {
            limits.log_streams += 1;
        }
        limits.per_user.insert(user_id, user_count + 1);
        ws.active_ws_count.fetch_add(1, Ordering::AcqRel);
        drop(limits);
        Ok(WsAdmissionPermit {
            registry: self.clone(),
            user_id,
            kind,
            registration: None,
            classify: WS_NETWORK.try_with(Arc::clone).ok(),
            upgrade_task: None,
        })
    }

    pub fn is_ws_shutting_down(&self) -> bool {
        *self.token_loads.ws.ws_shutdown.borrow()
    }

    pub fn active_ws_count(&self) -> usize {
        self.token_loads.ws.active_ws_count.load(Ordering::Acquire)
    }

    /// Reject new WebSocket upgrades, close every registered socket channel so
    /// active tasks send RFC 6455 Close frames and exit, and wait up to `timeout`
    /// for all admitted WebSocket guards to drop. Returns remaining active count.
    pub async fn shutdown_websockets(&self, timeout: Duration) -> usize {
        let ws = &self.token_loads.ws;
        {
            let mut limits = ws.limits.lock().unwrap_or_else(|e| e.into_inner());
            limits.shutting_down = true;
        }
        ws.ws_shutdown.send_replace(true);
        self.ws_connections.clear();
        let drain = async {
            loop {
                let notified = ws.ws_drained_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if ws.active_ws_count.load(Ordering::Acquire) == 0 {
                    break;
                }
                notified.await;
            }
        };
        let _ = tokio::time::timeout(timeout, drain).await;
        ws.active_ws_count.load(Ordering::Acquire)
    }

    pub fn evict_session_streams(&self, user_id: Uuid, session_id: &str) {
        self.streams.evict_session(user_id, session_id);
    }

    /// The database revocation may omit stale local tokens. Retain only the
    /// current user's explicitly exempted session and its socket channels.
    pub async fn evict_user_sessions_except(&self, user_id: Uuid, keep_session_id: Option<&str>) {
        self.revoke_sessions(
            |session, _| {
                session.user_id == user_id
                    && !session.is_api_key
                    && keep_session_id != Some(session.session_id.as_str())
            },
            |conn| conn.user_id == user_id && keep_session_id != Some(conn.session_id.as_str()),
        );
        self.streams.evict_user_except(user_id, keep_session_id);
    }

    /// The session and its expiry are always published and evicted together.
    fn publish_session<K: Clone + Eq + std::hash::Hash>(
        &self,
        sessions: &DashMap<K, TimedSession>,
        key: K,
        session: SessionCache,
        expected_epoch: u64,
    ) {
        if self.auth_cache_epoch() != expected_epoch {
            return;
        }
        if !sessions.contains_key(&key) && sessions.len() >= LOCAL_SESSION_CACHE_LIMIT {
            prune_local_session_cache(sessions);
        }
        // Check under the key's shard lock. Revocation first advances the epoch
        // and then removes the key under the same lock, closing the fill race.
        let entry = sessions.entry(key);
        if self.auth_cache_epoch() == expected_epoch {
            entry.insert(TimedSession {
                session,
                expires_at: Instant::now() + LOCAL_SESSION_TTL,
            });
        }
    }

    pub async fn cache_session(&self, token: String, session: SessionCache) {
        self.publish_session(&self.sessions, token, session, self.auth_cache_epoch());
    }

    pub async fn cache_session_if_current(
        &self,
        token: &str,
        session: SessionCache,
        expected_epoch: u64,
    ) {
        self.publish_session(&self.sessions, token.to_owned(), session, expected_epoch);
    }

    pub async fn cached_session(&self, token: &str) -> Option<SessionCache> {
        live_session(&self.sessions, token)
    }

    fn publish_api_key_session(
        &self,
        token: impl Into<String> + AsRef<str>,
        device_id: impl Into<String> + AsRef<str>,
        session: SessionCache,
        expected_epoch: u64,
    ) {
        if self.auth_cache_epoch() != expected_epoch {
            return;
        }
        let token_ref = token.as_ref();
        if let Some(mut devices) = self.api_key_sessions.get_mut(token_ref) {
            if self.auth_cache_epoch() == expected_epoch {
                insert_timed_device_session(&mut devices, device_id.into(), session);
            }
            return;
        }
        if self.api_key_sessions.len() >= LOCAL_SESSION_CACHE_LIMIT {
            prune_api_key_session_cache(&self.api_key_sessions);
        }
        let entry = self.api_key_sessions.entry(token.into());
        if self.auth_cache_epoch() == expected_epoch {
            insert_timed_device_session(entry.or_default().value_mut(), device_id.into(), session);
        }
    }

    pub async fn cache_api_key_session(
        &self,
        token: String,
        device_id: String,
        session: CachedSession,
    ) {
        self.publish_api_key_session(token, device_id, session, self.auth_cache_epoch());
    }

    pub async fn cache_api_key_session_if_current(
        &self,
        token: &str,
        device_id: &str,
        session: SessionCache,
        expected_epoch: u64,
    ) {
        self.publish_api_key_session(token, device_id, session, expected_epoch);
    }

    pub async fn cached_api_key_session(
        &self,
        token: &str,
        device_id: &str,
    ) -> Option<CachedSession> {
        let now = Instant::now();
        {
            let devices = self.api_key_sessions.get(token)?;
            let entry = devices.get(device_id)?;
            if entry.expires_at > now {
                return Some(entry.session.clone());
            }
        }
        let should_prune_outer = if let Some(mut devices) = self.api_key_sessions.get_mut(token) {
            if devices
                .get(device_id)
                .is_some_and(|current| current.expires_at <= Instant::now())
            {
                devices.remove(device_id);
            }
            devices.is_empty()
        } else {
            false
        };
        if should_prune_outer {
            self.api_key_sessions
                .remove_if(token, |_, devices| devices.is_empty());
        }
        None
    }

    /// The key routes messages. Revocation follows the authenticated owner,
    /// even if the token has already expired from the local cache.
    pub fn register_ws_connection(
        &self,
        routing_key: String,
        auth: &AuthenticatedUser,
        device_id: &str,
    ) -> (u64, broadcast::Receiver<String>) {
        let connection_id = self.ws_connection_seq.fetch_add(1, Ordering::Relaxed);
        let rx = self.insert_ws_connection(routing_key, connection_id, auth, device_id);
        (connection_id, rx)
    }

    // Called with ws.limits held by the admission permit. Collect first so
    // removal never tries to write a DashMap shard still held by the iterator.
    fn register_session_ws_connection(
        &self,
        session_id: &str,
        auth: &AuthenticatedUser,
        device_id: &str,
    ) -> (String, u64, broadcast::Receiver<String>) {
        let connection_id = self.ws_connection_seq.fetch_add(1, Ordering::Relaxed);
        let routing_key = session_ws_routing_key(session_id, connection_id);
        let mut existing: Vec<_> = self
            .ws_connections
            .iter()
            .filter(|entry| is_session_routing_key(entry.key(), session_id))
            .map(|entry| (entry.key().clone(), entry.connection_id))
            .collect();
        existing.sort_unstable_by_key(|(_, id)| *id);
        let evict = existing
            .len()
            .saturating_sub(MAX_SESSION_WS_CONNECTIONS - 1);
        for (key, id) in existing.into_iter().take(evict) {
            self.unregister_ws_connection(&key, id);
        }
        let rx = self.insert_ws_connection(routing_key.clone(), connection_id, auth, device_id);
        (routing_key, connection_id, rx)
    }

    fn insert_ws_connection(
        &self,
        routing_key: String,
        connection_id: u64,
        auth: &AuthenticatedUser,
        device_id: &str,
    ) -> broadcast::Receiver<String> {
        let (tx, rx) = broadcast::channel(64);
        let token_hash = Sha256::digest(auth.token.as_bytes()).into();
        self.ws_connections.insert(
            routing_key,
            WsSessionConnection {
                connection_id,
                session_id: auth.session_id.clone(),
                session_device_id: auth.device_id.clone(),
                user_id: auth.user_id,
                device_id: device_id.into(),
                token_hash,
                tx,
            },
        );
        rx
    }

    pub fn has_live_session_ws(&self, session_id: &str) -> bool {
        self.ws_connections.iter().any(|entry| {
            is_session_routing_key(entry.key(), session_id) && entry.tx.receiver_count() > 0
        })
    }

    /// Collects all session IDs that currently have at least one active
    /// WebSocket receiver in a single `O(M)` pass so `/Sessions` projection
    /// avoids `O(N × M)` repeated scans.
    pub fn live_ws_session_ids(&self) -> HashSet<String> {
        let mut live = HashSet::new();
        for entry in self.ws_connections.iter() {
            if entry.tx.receiver_count() == 0 {
                continue;
            }
            let key = entry.key().as_str();
            if let Some((sid, _)) = key
                .strip_prefix("session:")
                .and_then(|rest| rest.rsplit_once(':'))
            {
                live.insert(sid.to_owned());
            } else if !key.starts_with("log-stream:") {
                live.insert(key.to_owned());
            }
        }
        live
    }

    pub fn send_session_ws_message(&self, session_id: &str, message: &str) -> usize {
        let senders: Vec<_> = self
            .ws_connections
            .iter()
            .filter(|entry| is_session_routing_key(entry.key(), session_id))
            .map(|entry| entry.tx.clone())
            .collect();
        senders
            .into_iter()
            .filter(|tx| tx.send(message.to_owned()).is_ok_and(|count| count > 0))
            .count()
    }

    /// Unregisters a WebSocket only if `connection_id` is still the active
    /// connection for `session_id`.
    pub fn unregister_ws_connection(&self, session_id: &str, connection_id: u64) {
        self.ws_connections
            .remove_if(session_id, |_, conn| conn.connection_id == connection_id);
    }

    pub async fn remove_cached_session(&self, token: &str) {
        let _ = self.remove_cached_session_returning_ids(token).await;
    }

    /// Evict cached credentials, live WebSockets, and active stream/download
    /// permits associated with `token`, returning every observed session ID so
    /// callers can also cancel transcodes and evict session capability caches.
    pub async fn remove_cached_session_returning_ids(&self, token: &str) -> Vec<String> {
        self.advance_auth_cache_epoch();
        let mut session_ids = HashSet::new();
        if let Some((_, entry)) = self.sessions.remove(token)
            && !entry.session.session_id.is_empty()
        {
            session_ids.insert(entry.session.session_id);
        }
        if let Some((_, devices)) = self.api_key_sessions.remove(token) {
            for (_, entry) in devices {
                if !entry.session.session_id.is_empty() {
                    session_ids.insert(entry.session.session_id);
                }
            }
        }
        let token_hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        self.ws_connections.retain(|_, conn| {
            if conn.token_hash == token_hash {
                if !conn.session_id.is_empty() {
                    session_ids.insert(conn.session_id.clone());
                }
                return false;
            }
            true
        });
        for sid in self.streams.evict_token_hash(&token_hash) {
            session_ids.insert(sid);
        }
        for sid in &session_ids {
            self.streams.evict_session_id(sid);
        }
        session_ids.into_iter().collect()
    }

    // An upgrade registers its receiver before revalidating the token. By the
    // time the socket sweep starts, no fresh registration can reuse the revoked
    // cached identity. An earlier registration is covered by the sweep.
    fn revoke_sessions(
        &self,
        revoked: impl Fn(&SessionCache, &str) -> bool,
        close: impl Fn(&WsSessionConnection) -> bool,
    ) -> Vec<String> {
        self.advance_auth_cache_epoch();
        let mut evicted_ids = HashSet::new();
        self.sessions.retain(|_, entry| {
            if revoked(&entry.session, &entry.session.device_id) {
                if !entry.session.session_id.is_empty() {
                    evicted_ids.insert(entry.session.session_id.clone());
                }
                return false;
            }
            true
        });
        self.api_key_sessions.retain(|_, devices| {
            devices.retain(|lookup_id, entry| {
                if revoked(&entry.session, lookup_id) {
                    if !entry.session.session_id.is_empty() {
                        evicted_ids.insert(entry.session.session_id.clone());
                    }
                    return false;
                }
                true
            });
            !devices.is_empty()
        });
        self.ws_connections.retain(|_, conn| {
            if close(conn) {
                if !conn.session_id.is_empty() {
                    evicted_ids.insert(conn.session_id.clone());
                }
                return false;
            }
            true
        });
        evicted_ids.into_iter().collect()
    }

    /// Session inactivity is settled in PostgreSQL before local eviction.
    pub async fn evict_cached_sessions_by_ids(&self, session_ids: &[String]) {
        if session_ids.is_empty() {
            return;
        }
        let id_set: HashSet<&str> = session_ids.iter().map(String::as_str).collect();
        self.revoke_sessions(
            |session, _| id_set.contains(session.session_id.as_str()),
            |conn| id_set.contains(conn.session_id.as_str()),
        );
        self.streams.evict_session_ids(&id_set);
    }

    fn clear_local(&self) {
        self.advance_auth_cache_epoch();
        self.sessions.clear();
        self.api_key_sessions.clear();
        self.ws_connections.clear();
        self.device_disabled.clear();
        self.streams.clear();
    }

    pub async fn refresh_cached_user_name(&self, user_id: Uuid, user_name: &str) {
        self.advance_auth_cache_epoch();
        let rename = |entry: &mut TimedSession| {
            if entry.session.user_id == user_id {
                entry.session.user_name = Some(user_name.to_owned());
            }
        };
        for mut entry in self.sessions.iter_mut() {
            rename(entry.value_mut());
        }
        for mut devices in self.api_key_sessions.iter_mut() {
            for entry in devices.value_mut().values_mut() {
                rename(entry);
            }
        }
    }

    pub fn remove_cached_device_sessions(&self, device_id: &str) {
        let _ = self.remove_cached_device_sessions_returning_ids(device_id);
    }

    pub fn remove_cached_device_sessions_returning_ids(&self, device_id: &str) -> Vec<String> {
        let evicted = self.revoke_sessions(
            |session, lookup| session.device_id == device_id || lookup == device_id,
            |conn| conn.session_device_id == device_id || conn.device_id == device_id,
        );
        self.streams.evict_device(device_id);
        if !evicted.is_empty() {
            let id_set: HashSet<&str> = evicted.iter().map(String::as_str).collect();
            self.streams.evict_session_ids(&id_set);
        }
        evicted
    }

    pub fn remove_cached_user_sessions(&self, user_id: Uuid) {
        self.revoke_sessions(
            |session, _| session.user_id == user_id,
            |conn| conn.user_id == user_id,
        );
        self.streams.evict_user(user_id);
    }

    pub async fn cached_device_disabled(&self, device_id: &str) -> Option<bool> {
        self.device_disabled.get(device_id).map(|value| *value)
    }

    pub async fn cache_device_disabled(&self, device_id: String, disabled: bool) {
        self.cache_device_disabled_if_current(device_id, disabled, self.auth_cache_epoch())
            .await;
    }

    pub async fn cache_device_disabled_if_current(
        &self,
        device_id: String,
        disabled: bool,
        expected_epoch: u64,
    ) {
        if self.auth_cache_epoch() != expected_epoch {
            return;
        }
        if !self.device_disabled.contains_key(&device_id)
            && self.device_disabled.len() >= LOCAL_DEVICE_DISABLED_CACHE_LIMIT
        {
            self.device_disabled.clear();
        }
        let entry = self.device_disabled.entry(device_id);
        if self.auth_cache_epoch() == expected_epoch {
            entry.insert(disabled);
        }
    }

    pub async fn remove_cached_device_disabled(&self, device_id: &str) {
        self.advance_auth_cache_epoch();
        self.device_disabled.remove(device_id);
    }

    pub fn auth_cache_epoch(&self) -> u64 {
        self.auth_cache_epoch.load(Ordering::Acquire)
    }

    pub(super) fn advance_auth_cache_epoch(&self) -> u64 {
        self.auth_cache_epoch.fetch_add(1, Ordering::AcqRel) + 1
    }
}

fn live_session<K, Q>(sessions: &DashMap<K, TimedSession>, key: &Q) -> Option<SessionCache>
where
    K: Eq + std::hash::Hash + std::borrow::Borrow<Q>,
    Q: Eq + std::hash::Hash + ?Sized,
{
    let entry = sessions.get(key)?;
    if entry.expires_at > Instant::now() {
        return Some(entry.session.clone());
    }
    drop(entry);
    sessions.remove_if(key, |_, current| current.expires_at <= Instant::now());
    None
}

pub(super) fn prune_local_session_cache<K: Eq + std::hash::Hash>(
    sessions: &DashMap<K, TimedSession>,
) {
    let now = Instant::now();
    sessions.retain(|_, entry| entry.expires_at > now);
    if sessions.len() >= LOCAL_SESSION_CACHE_LIMIT {
        sessions.clear();
    }
}

fn insert_timed_device_session(
    devices: &mut HashMap<String, TimedSession>,
    device_id: String,
    session: SessionCache,
) {
    if !devices.contains_key(&device_id) && devices.len() >= LOCAL_SESSION_CACHE_LIMIT {
        let now = Instant::now();
        devices.retain(|_, entry| entry.expires_at > now);
        if devices.len() >= LOCAL_SESSION_CACHE_LIMIT {
            devices.clear();
        }
    }
    devices.insert(
        device_id,
        TimedSession {
            session,
            expires_at: Instant::now() + LOCAL_SESSION_TTL,
        },
    );
}

fn prune_api_key_session_cache(sessions: &DashMap<String, HashMap<String, TimedSession>>) {
    let now = Instant::now();
    let mut total_entries = 0usize;
    sessions.retain(|_, devices| {
        devices.retain(|_, entry| entry.expires_at > now);
        total_entries = total_entries.saturating_add(devices.len());
        !devices.is_empty()
    });
    if sessions.len() >= LOCAL_SESSION_CACHE_LIMIT || total_entries >= LOCAL_SESSION_CACHE_LIMIT {
        sessions.clear();
    }
}

impl ServiceFactory {
    pub fn caches(&self) -> CacheInvalidation {
        CacheInvalidation {
            session_cache: self.session_cache.clone(),
            authorization: self.authorization.clone(),
            media_cache: self.media_cache.clone(),
            runtime_config: self.runtime_config.clone(),
        }
    }
}
#[derive(Clone)]
pub struct CacheInvalidation {
    session_cache: SessionRegistry,
    authorization: emby_catalog::AuthorizationCache,
    media_cache: emby_catalog::MediaReadCache,
    runtime_config: Arc<RuntimeConfigStore>,
}
impl CacheInvalidation {
    pub async fn invalidate_all_caches(&self) {
        let _update = self.runtime_config.lock_updates().await;
        self.session_cache.clear_local();
        self.authorization.invalidate_all();
        self.media_cache.clear_local();
        let mut rt = self.runtime_config.write().await;
        self.runtime_config.bump_generation();
        rt.client_network = None;
        rt.remote_client_bitrate_limit = None;
        rt.enable_remote_access = None;
        rt.ui_culture = None;
    }
}

#[cfg(test)]
mod ws_and_revocation_tests {
    use super::*;
    use crate::runtime::tests::{socket_auth, test_state};
    use tokio::sync::broadcast::error::TryRecvError;

    fn open_tab(
        cache: &SessionRegistry,
        auth: &AuthenticatedUser,
    ) -> anyhow::Result<(WsAdmissionPermit, broadcast::Receiver<String>)> {
        let mut permit = cache
            .try_admit_ws_connection(auth.user_id, WsConnectionKind::Session)
            .map_err(|error| anyhow::anyhow!("admission failed: {error:?}"))?;
        let rx = permit
            .register_session(auth.session_id.clone(), auth, &auth.device_id)
            .ok_or_else(|| anyhow::anyhow!("registration failed"))?;
        Ok((permit, rx))
    }

    #[tokio::test]
    async fn session_commands_reach_sibling_tabs_but_never_logs_or_other_sessions()
    -> anyhow::Result<()> {
        let cache = test_state().session_cache;
        let auth = socket_auth(Uuid::new_v4(), "s:tv", "tv");
        let other = socket_auth(auth.user_id, "s", "phone");
        let (_other, mut phone) = open_tab(&cache, &other)?;
        let (_, mut logs) = cache.register_ws_connection("log-stream:s:tv:1".into(), &auth, "tv");
        assert!(!cache.has_live_session_ws("s:tv"));
        let (first, mut a) = open_tab(&cache, &auth)?;
        let (second, mut b) = open_tab(&cache, &auth)?;
        assert!(first.is_registered() && second.is_registered());
        assert!(cache.has_live_session_ws("s:tv"));
        assert_eq!(cache.send_session_ws_message("s:tv", "play"), 2);
        assert_eq!(a.try_recv()?, "play");
        assert_eq!(b.try_recv()?, "play");
        assert_eq!(logs.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(phone.try_recv(), Err(TryRecvError::Empty));
        drop(first);
        assert!(second.is_registered());
        assert_eq!(a.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(cache.send_session_ws_message("s:tv", "stop"), 1);
        assert_eq!(b.try_recv()?, "stop");
        drop(b);
        assert!(!cache.has_live_session_ws("s:tv"));
        assert_eq!(cache.send_session_ws_message("s:tv", "idle"), 0);
        Ok(())
    }

    #[tokio::test]
    async fn ninth_tab_only_displaces_oldest_registration() -> anyhow::Result<()> {
        let cache = test_state().session_cache;
        let auth = socket_auth(Uuid::new_v4(), "s", "phone");
        let mut tabs = (0..9)
            .map(|_| open_tab(&cache, &auth))
            .collect::<anyhow::Result<Vec<_>>>()?;
        assert!(!tabs[0].0.is_registered());
        assert_eq!(tabs[0].1.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(cache.send_session_ws_message("s", "play"), 8);
        for (permit, rx) in &mut tabs[1..] {
            assert!(permit.is_registered());
            assert_eq!(rx.try_recv()?, "play");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn simultaneous_upgrades_share_the_session_limit() -> anyhow::Result<()> {
        let cache = test_state().session_cache;
        let user = Uuid::new_v4();
        let count = MAX_SESSION_WS_CONNECTIONS + 4;
        let ready = Arc::new(tokio::sync::Barrier::new(count));
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..count {
            let cache = cache.clone();
            let ready = ready.clone();
            tasks.spawn(async move {
                let auth = socket_auth(user, "s", "tv");
                ready.wait().await;
                open_tab(&cache, &auth)
            });
        }
        let mut tabs = Vec::with_capacity(count);
        while let Some(result) = tasks.join_next().await {
            tabs.push(result??);
        }
        let live = tabs
            .iter()
            .filter(|(permit, _)| permit.is_registered())
            .count();
        assert_eq!(live, MAX_SESSION_WS_CONNECTIONS);
        assert_eq!(cache.send_session_ws_message("s", "play"), live);
        Ok(())
    }

    #[tokio::test]
    async fn token_session_and_device_revocation_each_close_every_tab() -> anyhow::Result<()> {
        let cache = test_state().session_cache;
        let auth = socket_auth(Uuid::new_v4(), "sid", "tv");
        for kind in ["token", "session", "device"] {
            let (first, mut a) = open_tab(&cache, &auth)?;
            let (second, mut b) = open_tab(&cache, &auth)?;
            match kind {
                "token" => cache.remove_cached_session(&auth.token).await,
                "session" => {
                    cache
                        .evict_cached_sessions_by_ids(std::slice::from_ref(&auth.session_id))
                        .await
                }
                _ => assert_eq!(
                    cache.remove_cached_device_sessions_returning_ids("tv"),
                    ["sid"]
                ),
            }
            assert!(!first.is_registered() && !second.is_registered());
            assert_eq!(a.try_recv(), Err(TryRecvError::Closed));
            assert_eq!(b.try_recv(), Err(TryRecvError::Closed));
            assert!(!cache.has_live_session_ws("sid"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn revocation_removes_credentials_before_visiting_registered_sockets() {
        let cache = test_state().session_cache;
        let user = Uuid::new_v4();
        let auth = socket_auth(user, "sid", "phone");
        let mut session = SessionCache {
            session_id: auth.session_id.clone(),
            user_id: user,
            user_name: None,
            device_id: auth.device_id.clone(),
            is_admin: true,
            is_api_key: false,
            client_name: None,
            device_name: None,
        };
        cache
            .cache_session(auth.token.clone(), session.clone())
            .await;
        session.is_api_key = true;
        cache
            .cache_api_key_session("key".into(), "tv".into(), session)
            .await;
        let (_, mut rx) = cache.register_ws_connection("sid".into(), &auth, "phone");
        cache.revoke_sessions(
            |_, _| true,
            |_| {
                // A connection registering after this point rechecks against PostgreSQL.
                assert!(cache.sessions.is_empty());
                assert!(cache.api_key_sessions.is_empty());
                true
            },
        );
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Closed)));
    }

    #[tokio::test]
    async fn session_revocations_abort_active_streams_while_cache_expiry_preserves_them() {
        let state = test_state();
        let cache = &state.session_cache;
        let delivery = state.delivery(
            Arc::new(emby_playback::direct_link::DirectLinkService::new()),
            emby_clouddrive::CloudDriveService::new(emby_clouddrive::CloudDriveConfig::default()),
        );
        let user = Uuid::new_v4();
        let auth_a = socket_auth(user, "s-a", "dev-a");
        let auth_b = socket_auth(user, "s-b", "dev-b");

        let mut permit_a = delivery
            .reserve_download_transfer(&auth_a, 1)
            .unwrap()
            .unwrap();
        let mut permit_b = delivery
            .reserve_download_transfer(&auth_b, 2)
            .unwrap()
            .unwrap();
        assert!(permit_a.deliver());
        assert!(permit_b.deliver());

        // Expiring a local session cache entry must NOT sever live transfers.
        cache.sessions.insert(
            auth_a.token.clone(),
            TimedSession {
                session: SessionCache {
                    session_id: auth_a.session_id.clone(),
                    user_id: user,
                    user_name: None,
                    device_id: auth_a.device_id.clone(),
                    is_admin: false,
                    is_api_key: false,
                    client_name: None,
                    device_name: None,
                },
                expires_at: Instant::now(),
            },
        );
        assert!(cache.cached_session(&auth_a.token).await.is_none());
        assert!(permit_a.deliver());

        // Explicit token revocation aborts matching transfer immediately, even after cache expiry.
        let evicted = cache
            .remove_cached_session_returning_ids(&auth_a.token)
            .await;
        assert_eq!(evicted, vec!["s-a"]);
        assert!(!permit_a.deliver());
        assert!(permit_b.deliver());

        // Device revocation aborts remaining matching device transfer.
        cache.remove_cached_device_sessions("dev-b");
        assert!(!permit_b.deliver());
    }

    #[tokio::test]
    async fn ws_admission_enforces_user_log_stream_and_global_limits_and_releases_on_drop() {
        let cache = test_state().session_cache;
        let user = Uuid::new_v4();

        // Log-stream cap (8).
        let mut log_permits = Vec::new();
        for _ in 0..MAX_LOG_STREAM_CONNECTIONS {
            log_permits.push(
                cache
                    .try_admit_ws_connection(user, WsConnectionKind::LogStream)
                    .unwrap(),
            );
        }
        assert_eq!(
            cache
                .try_admit_ws_connection(user, WsConnectionKind::LogStream)
                .err(),
            Some(WsAdmissionError::LogStreamLimitReached)
        );
        log_permits.pop();
        let reopened = cache
            .try_admit_ws_connection(user, WsConnectionKind::LogStream)
            .unwrap();
        drop(reopened);
        drop(log_permits);
        assert_eq!(cache.active_ws_count(), 0);

        // Per-user cap (32).
        let mut user_permits = Vec::new();
        for _ in 0..MAX_USER_WS_CONNECTIONS {
            user_permits.push(
                cache
                    .try_admit_ws_connection(user, WsConnectionKind::Session)
                    .unwrap(),
            );
        }
        assert_eq!(
            cache
                .try_admit_ws_connection(user, WsConnectionKind::Session)
                .err(),
            Some(WsAdmissionError::UserLimitReached)
        );
        drop(user_permits);
        assert_eq!(cache.active_ws_count(), 0);

        // Global cap (1024) across multiple users.
        let mut global_permits = Vec::with_capacity(MAX_GLOBAL_WS_CONNECTIONS);
        let users_needed = MAX_GLOBAL_WS_CONNECTIONS / MAX_USER_WS_CONNECTIONS;
        for _ in 0..users_needed {
            let uid = Uuid::new_v4();
            for _ in 0..MAX_USER_WS_CONNECTIONS {
                global_permits.push(
                    cache
                        .try_admit_ws_connection(uid, WsConnectionKind::Session)
                        .unwrap(),
                );
            }
        }
        assert_eq!(cache.active_ws_count(), MAX_GLOBAL_WS_CONNECTIONS);
        assert_eq!(
            cache
                .try_admit_ws_connection(Uuid::new_v4(), WsConnectionKind::Session)
                .err(),
            Some(WsAdmissionError::GlobalLimitReached)
        );
        global_permits.pop();
        assert!(
            cache
                .try_admit_ws_connection(Uuid::new_v4(), WsConnectionKind::Session)
                .is_ok()
        );
        drop(global_permits);
        assert_eq!(cache.active_ws_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn ws_liveness_resets_on_activity_and_expires_after_timeout() {
        let mut liveness = WsLiveness::new(WS_IDLE_LIVENESS_TIMEOUT);
        assert!(!liveness.is_expired());
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(!liveness.is_expired());
        liveness.record_activity();
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(
            !liveness.is_expired(),
            "activity/Pong must reset the liveness deadline"
        );
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(
            liveness.is_expired(),
            "unresponsive peer must expire after 90s without activity"
        );
    }

    #[tokio::test]
    async fn shutdown_websockets_closes_active_channels_rejects_new_upgrades_and_drains() {
        let cache = test_state().session_cache;
        let user = Uuid::new_v4();
        let auth_a = socket_auth(user, "s1", "dev1");
        let auth_b = socket_auth(user, "s2", "dev2");

        let mut permit_a = cache
            .try_admit_ws_connection(user, WsConnectionKind::Session)
            .unwrap();
        let mut rx_a = permit_a.register("s1".into(), &auth_a, "dev1").unwrap();
        let mut permit_b = cache
            .try_admit_ws_connection(user, WsConnectionKind::LogStream)
            .unwrap();
        let mut rx_b = permit_b
            .register("log-stream:s2:1".into(), &auth_b, "dev2")
            .unwrap();
        assert_eq!(cache.active_ws_count(), 2);

        let shutdown_cache = cache.clone();
        let worker_a = tokio::spawn(async move {
            let _permit = permit_a;
            assert!(matches!(
                rx_a.recv().await,
                Err(tokio::sync::broadcast::error::RecvError::Closed)
            ));
        });
        let worker_b = tokio::spawn(async move {
            let _permit = permit_b;
            assert!(matches!(
                rx_b.recv().await,
                Err(tokio::sync::broadcast::error::RecvError::Closed)
            ));
        });

        let remaining = shutdown_cache
            .shutdown_websockets(Duration::from_secs(3))
            .await;
        assert_eq!(remaining, 0);
        assert!(cache.is_ws_shutting_down());
        assert_eq!(cache.active_ws_count(), 0);
        assert_eq!(
            cache
                .try_admit_ws_connection(user, WsConnectionKind::Session)
                .err(),
            Some(WsAdmissionError::ShuttingDown)
        );
        worker_a.await.unwrap();
        worker_b.await.unwrap();
    }

    #[tokio::test]
    async fn invalidate_all_caches_serializes_with_update_lock_bumps_generation_and_clears_ui_culture()
     {
        let state = test_state();
        {
            let mut rt = state.runtime_config.write().await;
            rt.client_network = Some(ClientNetworkConfig::default());
            rt.remote_client_bitrate_limit = Some(Ok(4_000_000));
            rt.enable_remote_access = Some(Ok(true));
            rt.ui_culture = Some("en-US".into());
        }
        let gen_before = state.runtime_config.generation();
        let update_guard = state.runtime_config.lock_updates().await;
        let caches = state.caches();
        let mut inv = std::pin::pin!(caches.invalidate_all_caches());
        assert!(
            futures_util::poll!(&mut inv).is_pending(),
            "invalidate_all_caches must wait for active runtime_config update lock"
        );
        drop(update_guard);
        inv.await;

        assert!(state.runtime_config.generation() > gen_before);
        let rt = state.runtime_config.read().await;
        assert!(rt.client_network.is_none());
        assert!(rt.remote_client_bitrate_limit.is_none());
        assert!(rt.enable_remote_access.is_none());
        assert!(rt.ui_culture.is_none());
    }
}
