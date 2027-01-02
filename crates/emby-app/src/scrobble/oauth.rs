//! Device authorization, polling backoff, and revocation.
use super::ScrobbleContext;
use dashmap::mapref::entry::Entry;
use emby_dto::admin::ScrobbleDevicePollStatus as PollStatus;
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::Instant;
use tracing::{debug, warn};
use uuid::Uuid;

use super::client::{
    DeviceCodeStartDto, DevicePollResultDto, OAUTH_LIMIT, ScrobbleClient, ScrobbleClientError,
    UpstreamOAuthError, is_cancelled, parse_oauth_token, parse_retry_after, receive,
    sleep_cancellable,
};
use super::provider::ScrobbleProvider;

const DEVICE_CODE_REUSE_WINDOW: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct PendingDeviceFlow {
    /// Local ownership survives a provider reissuing an identical device code.
    id: Uuid,
    pub device_code: String,
    pub user_code: String,
    pub verification_url: String,
    pub activate_url: String,
    pub created_at: Instant,
    pub expires_at: Instant,
    pub interval_secs: u64,
    pub next_poll_at: Instant,
}

#[derive(Debug, Deserialize)]
struct UpstreamDeviceCodeResponse {
    device_code: String,
    user_code: String,
    verification_url: String,
    expires_in: u64,
    #[serde(default = "default_poll_interval")]
    interval: u64,
}

fn default_poll_interval() -> u64 {
    5
}

struct DeviceStart<'a> {
    client: &'a ScrobbleClient,
    key: super::state::AccountKey,
    id: Uuid,
}

impl DeviceStart<'_> {
    fn current(&self) -> Result<(), ScrobbleClientError> {
        if self
            .client
            .starts
            .get(&self.key)
            .is_some_and(|entry| *entry == self.id)
        {
            Ok(())
        } else {
            Err(ScrobbleClientError::Cancelled)
        }
    }
}

impl Drop for DeviceStart<'_> {
    fn drop(&mut self) {
        self.client
            .starts
            .remove_if(&self.key, |_, id| *id == self.id);
    }
}

impl ScrobbleClient {
    fn claim_start(
        &self,
        key: super::state::AccountKey,
    ) -> Result<DeviceStart<'_>, ScrobbleClientError> {
        let Entry::Vacant(entry) = self.starts.entry(key) else {
            return Err(ScrobbleClientError::RateLimited {
                retry_after: Duration::from_secs(1),
            });
        };
        let id = Uuid::new_v4();
        entry.insert(id);
        Ok(DeviceStart {
            client: self,
            key,
            id,
        })
    }

    // ── Device Code OAuth Flow ───────────────────────────────────

    pub async fn start_device_flow(
        &self,
        state: &ScrobbleContext,
        user_id: Uuid,
        provider: ScrobbleProvider,
    ) -> Result<DeviceCodeStartDto, ScrobbleClientError> {
        let start = self.claim_start((user_id, provider))?;
        let now = Instant::now();
        if let Some(existing) = self.pending_flows.get(&(user_id, provider))
            && existing.expires_at > now
            && now.saturating_duration_since(existing.created_at) < DEVICE_CODE_REUSE_WINDOW
        {
            return Ok(DeviceCodeStartDto {
                user_code: existing.user_code.clone(),
                verification_url: existing.verification_url.clone(),
                activate_url: existing.activate_url.clone(),
                expires_in: existing.expires_at.saturating_duration_since(now).as_secs(),
                interval: existing.interval_secs,
            });
        }

        let client_id = self.require_client_id(provider)?;
        let mut shutdown = state.jobs.subscribe_job_shutdown();
        let deadline = now + Duration::from_secs(6);
        let request = self
            .http_client(state)
            .await?
            .post(format!(
                "{}/oauth/device/code",
                self.auth_base_url(provider)
            ))
            .json(&json!({ "client_id": client_id }));
        let permit = loop {
            // Budget includes permit contention. Leave room for the default
            // five-second provider spacing and never time out a dispatched POST.
            let permit = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => {
                    return Err(ScrobbleClientError::RateLimited { retry_after: Duration::from_secs(1) });
                }
                permit = self.permit(Some(&shutdown)) => permit?,
            };
            start.current()?;
            let Some(delay) = self.rate_limiter.try_device_code(provider, deadline)? else {
                break permit;
            };
            drop(permit);
            sleep_cancellable(delay, Some(&mut shutdown)).await?;
        };
        let (status, headers, text) = receive(request, OAUTH_LIMIT).await?;
        drop(permit);
        if status == StatusCode::TOO_MANY_REQUESTS {
            let retry_after = parse_retry_after(&headers)?;
            self.rate_limiter
                .record_device_code_retry_after(provider, retry_after);
            return Err(ScrobbleClientError::RateLimited { retry_after });
        }
        if !status.is_success() {
            return Err(ScrobbleClientError::http_failure(
                status,
                "Device code request rejected",
            ));
        }

        let invalid = || ScrobbleClientError::http_failure(status, "Invalid device code response");
        let parsed: UpstreamDeviceCodeResponse =
            serde_json::from_str(&text).map_err(|_| invalid())?;
        let interval_secs = parsed.interval.max(1);
        let (verification_url, activate_url) = provider
            .verification_urls(
                &parsed.verification_url,
                &parsed.user_code,
                self.overrides.endpoints.contains_key(&provider),
            )
            .ok_or_else(invalid)?;
        let created_at = Instant::now();
        if parsed.device_code.trim().is_empty()
            || parsed.user_code.trim().is_empty()
            || parsed.expires_in == 0
        {
            return Err(invalid());
        }
        let expires_at = created_at
            .checked_add(Duration::from_secs(parsed.expires_in))
            .ok_or_else(invalid)?;
        let flow = PendingDeviceFlow {
            id: Uuid::new_v4(),
            device_code: parsed.device_code,
            user_code: parsed.user_code.clone(),
            verification_url: verification_url.clone(),
            activate_url: activate_url.clone(),
            created_at,
            expires_at,
            interval_secs,
            next_poll_at: created_at
                .checked_add(Duration::from_secs(interval_secs))
                .ok_or_else(invalid)?,
        };
        // Serialize replacement with the success path's check and token write.
        let lock = self.account_locks.lock_for((user_id, provider));
        let _guard = lock.lock().await;
        start.current()?;
        self.publish_device_flow((user_id, provider), flow)?;

        Ok(DeviceCodeStartDto {
            user_code: parsed.user_code,
            verification_url,
            activate_url,
            expires_in: parsed.expires_in,
            interval: interval_secs,
        })
    }

    fn publish_device_flow(
        &self,
        key: super::state::AccountKey,
        flow: PendingDeviceFlow,
    ) -> Result<(), ScrobbleClientError> {
        // A new code request may finish after another poll claimed the old
        // code. Check and replace under the same shard lock as claim_poll.
        match self.pending_flows.entry(key) {
            Entry::Occupied(mut slot) => {
                if self.polls.is_claimed(&slot.get().id) {
                    return Err(ScrobbleClientError::RateLimited {
                        retry_after: Duration::from_secs(slot.get().interval_secs),
                    });
                }
                slot.insert(flow);
            }
            Entry::Vacant(slot) => {
                slot.insert(flow);
            }
        }
        Ok(())
    }

    fn claim_poll(
        &self,
        key: super::state::AccountKey,
        now: Instant,
    ) -> Result<
        (
            PendingDeviceFlow,
            emby_core::concurrency::InflightGuard<Uuid>,
        ),
        DevicePollResultDto,
    > {
        // Reserve ownership before expiry can retire the flow. A provider
        // response (or its optional username lookup) may outlive the code.
        let Entry::Occupied(mut slot) = self.pending_flows.entry(key) else {
            return Err(DevicePollResultDto {
                status: PollStatus::NotFound,
                interval: 5,
                remote_username: None,
                error: Some("设备码会话不存在，请重新发起授权".into()),
            });
        };
        let interval = slot.get().interval_secs;
        let pending = || DevicePollResultDto {
            status: PollStatus::Pending,
            interval,
            remote_username: None,
            error: None,
        };
        let claim = self.polls.try_claim(slot.get().id).ok_or_else(pending)?;
        if now >= slot.get().expires_at {
            slot.remove();
            return Err(DevicePollResultDto {
                status: PollStatus::Expired,
                interval,
                remote_username: None,
                error: Some("设备码已过期，请重新获取".into()),
            });
        }
        let entry = slot.get_mut();
        if now < entry.next_poll_at {
            return Err(pending());
        }
        entry.next_poll_at = now
            .checked_add(Duration::from_secs(interval))
            .unwrap_or(entry.expires_at);
        Ok((entry.clone(), claim))
    }

    pub(super) async fn poll_device_flow(
        &self,
        state: &ScrobbleContext,
        scrobble: &super::ScrobbleState,
        user_id: Uuid,
        provider: ScrobbleProvider,
    ) -> Result<DevicePollResultDto, ScrobbleClientError> {
        let (flow, _claim) = match self.claim_poll((user_id, provider), Instant::now()) {
            Ok(claimed) => claimed,
            Err(status) => return Ok(status),
        };

        let client_id = self.require_client_id(provider)?;
        let client = self.http_client(state).await?;
        let url = format!("{}/oauth/device/token", self.auth_base_url(provider));
        let shutdown = state.jobs.subscribe_job_shutdown();
        let permit = self.permit(Some(&shutdown)).await?;
        if is_cancelled(Some(&shutdown))
            || !self
                .pending_flows
                .get(&(user_id, provider))
                .is_some_and(|cur| cur.id == flow.id)
        {
            return Err(ScrobbleClientError::Cancelled);
        }
        let request = client.post(&url).json(&json!({
            "code": flow.device_code,
            "client_id": client_id,
        }));
        let Some(_exchange_guard) = state.jobs.try_begin_critical_exchange() else {
            return Err(ScrobbleClientError::Cancelled);
        };
        let (status, headers, body_text) = receive(request, OAUTH_LIMIT).await?;
        drop(permit);

        if status != StatusCode::OK {
            return self.apply_device_poll_error(
                (user_id, provider),
                &flow,
                status,
                &headers,
                &body_text,
            );
        }

        let (token, expires_at) = parse_oauth_token(&body_text, status)?;
        let remote_username = match self
            .fetch_username_with_token(state, provider, &token.access_token)
            .await
        {
            Ok(name) => name,
            Err(_) => {
                warn!("Optional account name lookup failed, storing issued credentials");
                None
            }
        };

        // Acquire the per-account mutex and re-verify that the same
        // `device_code` is still active so a concurrent Disconnect or
        // newer DeviceCode session cannot be overwritten by a stale poll.
        let lock = self.account_locks.lock_for((user_id, provider));
        let guard = lock.lock().await;
        let still_matching = self
            .pending_flows
            .get(&(user_id, provider))
            .is_some_and(|cur| cur.id == flow.id);
        if !still_matching {
            drop(guard);
            self.revoke_token_best_effort(state, provider, &token.access_token)
                .await;
            return Ok(DevicePollResultDto {
                status: PollStatus::NotFound,
                interval: flow.interval_secs,
                remote_username: None,
                error: Some("设备码会话已取消或被新会话替代".into()),
            });
        }
        let saved = emby_db::repo::scrobble::upsert_tokens(
            &state.db,
            user_id,
            provider.as_str(),
            remote_username.as_deref(),
            &token.access_token,
            &token.refresh_token,
            expires_at,
        )
        .await;
        // A lost commit acknowledgement can also change the binding. Keep
        // both the poll claim and exchange alive until its policy is known.
        let publication = scrobble.reload_user(state, user_id).await;
        if publication.is_err() {
            scrobble.remove_account(state, user_id, provider).await;
        }
        self.pending_flows
            .remove_if(&(user_id, provider), |_, cur| cur.id == flow.id);
        drop(guard);
        if let Err(err) = saved {
            self.revoke_token_best_effort(state, provider, &token.access_token)
                .await;
            return Err(err.into());
        }
        publication?;

        Ok(DevicePollResultDto {
            status: PollStatus::Authorized,
            interval: flow.interval_secs,
            remote_username,
            error: None,
        })
    }

    /// Match and modify the same entry under one shard lock. The HTTP
    /// response may belong to a device code that has already been replaced.
    fn apply_device_poll_error(
        &self,
        key: (Uuid, ScrobbleProvider),
        flow: &PendingDeviceFlow,
        status: StatusCode,
        headers: &reqwest::header::HeaderMap,
        body: &str,
    ) -> Result<DevicePollResultDto, ScrobbleClientError> {
        let mut slot = match self.pending_flows.entry(key) {
            Entry::Occupied(slot) if slot.get().id == flow.id => slot,
            _ => {
                return Ok(DevicePollResultDto {
                    status: PollStatus::NotFound,
                    interval: flow.interval_secs,
                    remote_username: None,
                    error: Some("设备码会话已取消或被新会话替代".into()),
                });
            }
        };
        let (result, error) = match status {
            StatusCode::BAD_REQUEST => {
                let code = if body.trim().is_empty() {
                    String::new()
                } else {
                    serde_json::from_str::<UpstreamOAuthError>(body)
                        .map_err(|_| {
                            ScrobbleClientError::http_failure(
                                status,
                                "Malformed OAuth poll response",
                            )
                        })?
                        .error
                };
                match code.as_str() {
                    "" | "authorization_pending" => (PollStatus::Pending, None),
                    "slow_down" => {
                        slot.get_mut().interval_secs = slot.get().interval_secs.saturating_add(5);
                        (PollStatus::Pending, None)
                    }
                    "access_denied" => (PollStatus::Denied, Some("用户已拒绝授权".into())),
                    "expired_token" => {
                        (PollStatus::Expired, Some("设备码已过期，请重新获取".into()))
                    }
                    _ => (PollStatus::Error, Some("授权失败，请重新获取设备码".into())),
                }
            }
            StatusCode::TOO_MANY_REQUESTS => {
                let interval = slot.get().interval_secs.saturating_add(5);
                slot.get_mut().interval_secs = interval.max(parse_retry_after(headers)?.as_secs());
                (PollStatus::Pending, None)
            }
            StatusCode::GONE => (PollStatus::Expired, Some("设备码已过期，请重新获取".into())),
            StatusCode::IM_A_TEAPOT => (PollStatus::Denied, Some("用户已拒绝授权".into())),
            StatusCode::NOT_FOUND | StatusCode::CONFLICT => (
                PollStatus::NotFound,
                Some("设备码无效或已被领取，请重新获取".into()),
            ),
            _ => {
                return Err(ScrobbleClientError::http_failure(
                    status,
                    "OAuth poll failed",
                ));
            }
        };
        let interval = slot.get().interval_secs;
        if result == PollStatus::Pending {
            let entry = slot.get_mut();
            entry.next_poll_at = Instant::now()
                .checked_add(Duration::from_secs(interval))
                .unwrap_or(entry.expires_at);
        } else {
            slot.remove();
        }
        Ok(DevicePollResultDto {
            status: result,
            interval,
            remote_username: None,
            error,
        })
    }

    /// Best-effort token revocation on disconnect (errors are logged, never block disconnect).
    pub async fn revoke_token_best_effort(
        &self,
        state: &ScrobbleContext,
        provider: ScrobbleProvider,
        access_token: &str,
    ) {
        let Some(client_id) = self.overrides.client_id(provider) else {
            return;
        };
        let Ok(client) = self.http_client(state).await else {
            return;
        };
        let url = format!("{}/oauth/revoke", self.auth_base_url(provider));
        let Ok(_permit) = self.http_semaphore.acquire().await else {
            return;
        };
        match client
            .post(&url)
            .header("Content-Type", "application/json")
            .json(&json!({
                "token": access_token,
                "client_id": client_id,
            }))
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                debug!(provider = %provider, "Revoked remote scrobble token");
            }
            Ok(resp) => {
                warn!(
                    provider = %provider,
                    status = resp.status().as_u16(),
                    "Remote token revocation returned non-success; continuing local disconnect"
                );
            }
            Err(err) => {
                warn!(
                    provider = %provider,
                    error = %err.without_url(),
                    "Remote token revocation failed; continuing local disconnect"
                );
            }
        }
    }

    async fn fetch_username_with_token(
        &self,
        state: &ScrobbleContext,
        provider: ScrobbleProvider,
        access_token: &str,
    ) -> Result<Option<String>, ScrobbleClientError> {
        let client_id = self.require_client_id(provider)?;
        let client = self.http_client(state).await?;
        let url = format!("{}/users/me?extended=full", self.api_base_url(provider));
        let shutdown = state.jobs.subscribe_job_shutdown();
        let _permit = self.permit(Some(&shutdown)).await?;
        let request = client
            .get(&url)
            .header("trakt-api-key", client_id)
            .header("trakt-api-version", "2")
            .bearer_auth(access_token);
        let (status, _, text) =
            super::client::interruptible(Some(&shutdown), receive(request, OAUTH_LIMIT)).await??;
        if !status.is_success() {
            return Ok(None);
        }
        let body: Value = serde_json::from_str(&text)
            .map_err(|_| ScrobbleClientError::http_failure(status, "Malformed user profile"))?;
        let name = body
            .get("username")
            .and_then(Value::as_str)
            .or_else(|| body.get("name").and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        Ok(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scrobble::provider::ScrobbleRuntimeOverrides;

    #[test]
    fn disconnect_retires_start_without_reviving_or_removing_successor()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let client = ScrobbleClient::new(ScrobbleRuntimeOverrides::default());
        let key = (Uuid::new_v4(), ScrobbleProvider::Trakt);
        let start = client.claim_start(key)?;
        assert!(client.claim_start(key).is_err());
        client.clear_pending_flow(key.0, key.1);
        let next = client.claim_start(key)?;
        assert!(start.current().is_err());
        drop(start);
        assert!(next.current().is_ok());
        Ok(())
    }

    #[test]
    fn expiry_cannot_retire_a_flow_owned_by_an_inflight_poll() {
        let client = ScrobbleClient::new(ScrobbleRuntimeOverrides::default());
        let key = (Uuid::new_v4(), ScrobbleProvider::Trakt);
        let now = Instant::now();
        let expires_at = now + Duration::from_secs(1);
        client.pending_flows.insert(
            key,
            PendingDeviceFlow {
                id: Uuid::new_v4(),
                device_code: "owned".into(),
                user_code: "abc".into(),
                verification_url: String::new(),
                activate_url: String::new(),
                created_at: now,
                expires_at,
                interval_secs: 5,
                next_poll_at: now,
            },
        );
        let Ok((flow, owner)) = client.claim_poll(key, now) else {
            panic!("first poll must acquire the flow");
        };
        assert!(
            matches!(client.claim_poll(key, expires_at), Err(r) if r.status == PollStatus::Pending)
        );
        let replacement = PendingDeviceFlow {
            id: Uuid::new_v4(),
            ..flow.clone()
        };
        assert!(matches!(
            client.publish_device_flow(key, replacement),
            Err(ScrobbleClientError::RateLimited { .. })
        ));
        assert!(
            client
                .pending_flows
                .get(&key)
                .is_some_and(|entry| entry.id == flow.id)
        );
        drop(owner);
        assert!(
            matches!(client.claim_poll(key, expires_at), Err(r) if r.status == PollStatus::Expired)
        );
        assert!(!client.pending_flows.contains_key(&key));
    }

    #[test]
    fn delayed_poll_errors_do_not_mutate_the_replacement_device_flow()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let client = ScrobbleClient::new(ScrobbleRuntimeOverrides::default());
        let key = (Uuid::new_v4(), ScrobbleProvider::Trakt);
        let now = Instant::now();
        let old = PendingDeviceFlow {
            id: Uuid::new_v4(),
            device_code: "old".into(),
            user_code: "abc".into(),
            verification_url: String::new(),
            activate_url: String::new(),
            created_at: now,
            expires_at: now + Duration::from_secs(60),
            interval_secs: 5,
            next_poll_at: now,
        };
        let current = PendingDeviceFlow {
            id: Uuid::new_v4(),
            ..old.clone()
        };
        client.pending_flows.insert(key, current.clone());
        for (status, body) in [
            (StatusCode::BAD_REQUEST, r#"{"error":"expired_token"}"#),
            (
                StatusCode::BAD_REQUEST,
                r#"{"error":"authorization_pending"}"#,
            ),
            (StatusCode::BAD_REQUEST, r#"{"error":"access_denied"}"#),
            (StatusCode::TOO_MANY_REQUESTS, ""),
            (StatusCode::GONE, ""),
            (StatusCode::IM_A_TEAPOT, ""),
            (StatusCode::NOT_FOUND, ""),
            (StatusCode::CONFLICT, ""),
        ] {
            let result =
                client.apply_device_poll_error(key, &old, status, &Default::default(), body)?;
            assert_eq!(result.status, PollStatus::NotFound);
            let Some(unchanged) = client.pending_flows.get(&key) else {
                panic!("lost current flow")
            };
            assert_eq!(unchanged.id, current.id);
            assert_eq!(unchanged.next_poll_at, current.next_poll_at);
            assert_eq!(unchanged.interval_secs, current.interval_secs);
        }
        let poll = |body| {
            client.apply_device_poll_error(
                key,
                &current,
                StatusCode::BAD_REQUEST,
                &Default::default(),
                body,
            )
        };
        assert!(poll("not json").is_err());
        let delayed = poll(r#"{"error":"slow_down"}"#)?;
        assert_eq!(delayed.status, PollStatus::Pending);
        assert_eq!(delayed.interval, 10);
        assert_eq!(
            poll(r#"{"error":"access_denied"}"#)?.status,
            PollStatus::Denied
        );
        assert!(!client.pending_flows.contains_key(&key));
        Ok(())
    }

    async fn read_mock_http_request(
        stream: &mut tokio::net::TcpStream,
    ) -> std::io::Result<(String, Vec<u8>)> {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
        let mut reader = BufReader::new(stream);
        let mut request_line = String::new();
        reader.read_line(&mut request_line).await?;
        let mut content_length = 0usize;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).await?;
            if line.is_empty() || line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                content_length = value.trim().parse().unwrap_or(0);
            }
        }
        let mut body = vec![0u8; content_length];
        if content_length > 0 {
            reader.read_exact(&mut body).await?;
        }
        Ok((request_line, body))
    }

    async fn write_mock_json_response(
        stream: &mut tokio::net::TcpStream,
        body: &str,
    ) -> std::io::Result<()> {
        use tokio::io::AsyncWriteExt;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await?;
        stream.shutdown().await
    }

    fn mock_scrobble_state(
        addr: std::net::SocketAddr,
    ) -> std::sync::Arc<crate::scrobble::ScrobbleState> {
        let mut overrides = ScrobbleRuntimeOverrides::default();
        overrides.endpoints.insert(
            ScrobbleProvider::Trakt,
            crate::scrobble::ScrobbleEndpointOverride {
                api_base_url: format!("http://{addr}"),
                auth_base_url: format!("http://{addr}"),
                client_id: Some("mock-client".into()),
            },
        );
        std::sync::Arc::new(crate::scrobble::ScrobbleState::new_with_overrides(
            overrides,
        ))
    }

    fn insert_ready_flow(client: &ScrobbleClient, user_id: Uuid, provider: ScrobbleProvider) {
        let now = Instant::now();
        client.pending_flows.insert(
            (user_id, provider),
            PendingDeviceFlow {
                id: Uuid::new_v4(),
                device_code: "dev-code".into(),
                user_code: "USER-123".into(),
                verification_url: "https://trakt.tv/activate".into(),
                activate_url: "https://trakt.tv/activate?code=USER-123".into(),
                created_at: now,
                expires_at: now + Duration::from_secs(60),
                interval_secs: 5,
                next_poll_at: now,
            },
        );
    }

    #[tokio::test]
    async fn poll_device_flow_revokes_orphan_token_when_flow_is_cleared_concurrently()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let scrobble = mock_scrobble_state(listener.local_addr()?);
        let state = crate::runtime::tests::test_state().scrobble_context();
        let user_id = Uuid::new_v4();
        let provider = ScrobbleProvider::Trakt;
        insert_ready_flow(&scrobble.client, user_id, provider);

        let (token_issued_tx, token_issued_rx) = tokio::sync::oneshot::channel();
        let (proceed_tx, proceed_rx) = tokio::sync::oneshot::channel();
        let scrobble_server = std::sync::Arc::clone(&scrobble);
        let server = tokio::spawn(async move {
            let (mut s1, _) = listener.accept().await?;
            let (line, _) = read_mock_http_request(&mut s1).await?;
            assert!(line.starts_with("POST /oauth/device/token "));
            write_mock_json_response(
                &mut s1,
                r#"{"access_token":"orphan-disconnected-tok","refresh_token":"ref-1","expires_in":3600}"#,
            )
            .await?;

            let (mut s2, _) = listener.accept().await?;
            let (line, _) = read_mock_http_request(&mut s2).await?;
            assert!(line.starts_with("GET /users/me"));
            let _ = token_issued_tx.send(());
            let _ = proceed_rx.await;
            write_mock_json_response(&mut s2, r#"{"username":"alice"}"#).await?;

            let (mut s3, _) = listener.accept().await?;
            let (line, body) = read_mock_http_request(&mut s3).await?;
            assert!(line.starts_with("POST /oauth/revoke "));
            // Must never hold `account_locks` across the remote revocation I/O.
            assert!(
                scrobble_server
                    .client
                    .account_locks
                    .lock_for((user_id, provider))
                    .try_lock()
                    .is_ok()
            );
            let payload: Value = serde_json::from_slice(&body)?;
            assert_eq!(payload["token"], "orphan-disconnected-tok");
            assert_eq!(payload["client_id"], "mock-client");
            write_mock_json_response(&mut s3, "{}").await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        });

        let scrobble_poll = std::sync::Arc::clone(&scrobble);
        let poll_task = tokio::spawn(async move {
            scrobble_poll
                .client
                .poll_device_flow(&state, &scrobble_poll, user_id, provider)
                .await
        });

        token_issued_rx.await?;
        scrobble.client.clear_pending_flow(user_id, provider);
        let _ = proceed_tx.send(());

        let result = poll_task.await??;
        assert_eq!(result.status, PollStatus::NotFound);
        server
            .await?
            .map_err(|err| std::io::Error::other(err.to_string()))?;
        Ok(())
    }

    #[tokio::test]
    async fn poll_device_flow_revokes_orphan_token_when_upsert_fails()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let scrobble = mock_scrobble_state(listener.local_addr()?);
        let state = crate::runtime::tests::test_state().scrobble_context();
        state.db.close().await;
        let user_id = Uuid::new_v4();
        let provider = ScrobbleProvider::Trakt;
        insert_ready_flow(&scrobble.client, user_id, provider);

        let scrobble_server = std::sync::Arc::clone(&scrobble);
        let server = tokio::spawn(async move {
            let (mut s1, _) = listener.accept().await?;
            let (line, _) = read_mock_http_request(&mut s1).await?;
            assert!(line.starts_with("POST /oauth/device/token "));
            write_mock_json_response(
                &mut s1,
                r#"{"access_token":"orphan-upsert-fail-tok","refresh_token":"ref-2","expires_in":3600}"#,
            )
            .await?;

            let (mut s2, _) = listener.accept().await?;
            let (line, _) = read_mock_http_request(&mut s2).await?;
            assert!(line.starts_with("GET /users/me"));
            write_mock_json_response(&mut s2, r#"{"username":"alice"}"#).await?;

            let (mut s3, _) = listener.accept().await?;
            let (line, body) = read_mock_http_request(&mut s3).await?;
            assert!(line.starts_with("POST /oauth/revoke "));
            assert!(
                scrobble_server
                    .client
                    .account_locks
                    .lock_for((user_id, provider))
                    .try_lock()
                    .is_ok()
            );
            let payload: Value = serde_json::from_slice(&body)?;
            assert_eq!(payload["token"], "orphan-upsert-fail-tok");
            assert_eq!(payload["client_id"], "mock-client");
            write_mock_json_response(&mut s3, "{}").await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        });

        let result = scrobble
            .client
            .poll_device_flow(&state, &scrobble, user_id, provider)
            .await;
        assert!(result.is_err());
        assert!(
            !scrobble
                .client
                .pending_flows
                .contains_key(&(user_id, provider))
        );
        server
            .await?
            .map_err(|err| std::io::Error::other(err.to_string()))?;
        Ok(())
    }
}
