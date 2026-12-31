use super::*;

pub(super) struct TimedSession {
    pub(super) session: SessionCache,
    pub(super) expires_at: Instant,
}

#[derive(Clone)]
pub struct SessionRegistry {
    pub(crate) streams: crate::streaming::StreamSlots,
    pub(super) sessions: Arc<DashMap<String, TimedSession>>,
    pub(super) api_key_sessions: Arc<DashMap<(String, String), TimedSession>>,
    pub(super) token_loads: Arc<emby_core::concurrency::KeyedAsyncLocks<([u8; 32], String)>>,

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

    /// WebSocket 连接管理：session_id -> live connection record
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
            .lock_owned((
                Sha256::digest(token.as_bytes()).into(),
                device_id.to_owned(),
            ))
            .await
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

    pub async fn cache_api_key_session(
        &self,
        token: String,
        device_id: String,
        session: CachedSession,
    ) {
        self.publish_session(
            &self.api_key_sessions,
            (token, device_id),
            session,
            self.auth_cache_epoch(),
        );
    }

    pub async fn cache_api_key_session_if_current(
        &self,
        token: &str,
        device_id: &str,
        session: SessionCache,
        expected_epoch: u64,
    ) {
        self.publish_session(
            &self.api_key_sessions,
            (token.to_owned(), device_id.to_owned()),
            session,
            expected_epoch,
        );
    }

    pub async fn cached_api_key_session(
        &self,
        token: &str,
        device_id: &str,
    ) -> Option<CachedSession> {
        live_session(
            &self.api_key_sessions,
            &(token.to_owned(), device_id.to_owned()),
        )
    }

    /// The key routes messages. Revocation follows the authenticated owner,
    /// even if the token has already expired from the local cache.
    pub fn register_ws_connection(
        &self,
        routing_key: String,
        auth: &crate::authentication::AuthenticatedUser,
        device_id: &str,
    ) -> (u64, broadcast::Receiver<String>) {
        let connection_id = self.ws_connection_seq.fetch_add(1, Ordering::Relaxed);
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
        (connection_id, rx)
    }

    /// Unregisters a WebSocket only if `connection_id` is still the active
    /// connection for `session_id`.
    pub fn unregister_ws_connection(&self, session_id: &str, connection_id: u64) {
        self.ws_connections
            .remove_if(session_id, |_, conn| conn.connection_id == connection_id);
    }

    pub async fn remove_cached_session(&self, token: &str) {
        self.advance_auth_cache_epoch();
        self.sessions.remove(token);
        self.api_key_sessions.retain(|(key, _), _| key != token);
        let token_hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        self.ws_connections
            .retain(|_, conn| conn.token_hash != token_hash);
    }

    // An upgrade registers its receiver before revalidating the token. By the
    // time the socket sweep starts, no fresh registration can reuse the revoked
    // cached identity. An earlier registration is covered by the sweep.
    fn revoke_sessions(
        &self,
        revoked: impl Fn(&SessionCache, &str) -> bool,
        close: impl Fn(&WsSessionConnection) -> bool,
    ) {
        self.advance_auth_cache_epoch();
        self.sessions
            .retain(|_, entry| !revoked(&entry.session, &entry.session.device_id));
        self.api_key_sessions
            .retain(|(_, lookup_id), entry| !revoked(&entry.session, lookup_id));
        self.ws_connections.retain(|_, conn| !close(conn));
    }

    /// Session inactivity is settled in PostgreSQL before local eviction.
    pub async fn evict_cached_sessions_by_ids(&self, session_ids: &[String]) {
        if session_ids.is_empty() {
            return;
        }
        let id_set: std::collections::HashSet<&str> =
            session_ids.iter().map(String::as_str).collect();
        self.revoke_sessions(
            |session, _| id_set.contains(session.session_id.as_str()),
            |conn| id_set.contains(conn.session_id.as_str()),
        );
    }

    fn clear_local(&self) {
        self.advance_auth_cache_epoch();
        self.sessions.clear();
        self.api_key_sessions.clear();
        self.ws_connections.clear();
        self.device_disabled.clear();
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
        for mut entry in self.api_key_sessions.iter_mut() {
            rename(entry.value_mut());
        }
    }

    pub fn remove_cached_device_sessions(&self, device_id: &str) {
        self.revoke_sessions(
            |session, lookup| session.device_id == device_id || lookup == device_id,
            |conn| conn.session_device_id == device_id || conn.device_id == device_id,
        );
    }

    pub fn remove_cached_user_sessions(&self, user_id: Uuid) {
        self.revoke_sessions(
            |session, _| session.user_id == user_id,
            |conn| conn.user_id == user_id,
        );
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
        self.session_cache.clear_local();
        self.authorization.invalidate_all();
        self.media_cache.clear_local();
        let mut rt = self.runtime_config.write().await;
        rt.client_network = None;
        rt.remote_client_bitrate_limit = None;
    }
}

#[cfg(test)]
#[tokio::test]
async fn revocation_removes_credentials_before_visiting_registered_sockets() {
    use super::tests::{socket_auth, test_state};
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
    assert!(matches!(
        rx.try_recv(),
        Err(broadcast::error::TryRecvError::Closed)
    ));
}
