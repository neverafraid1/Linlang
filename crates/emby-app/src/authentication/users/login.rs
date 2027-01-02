use super::*;
use crate::authentication::{
    self, LoginDeviceInfo, LoginError, LoginIdentity, limits::effective_rate_limit_ip,
};
use crate::sessions::{
    additional_user_ids, load_now_playing_items, projection::session_row_to_emby_json,
};

pub async fn login(
    state: Users,
    identity: LoginIdentity,
    password: String,
    device: LoginDeviceInfo,
    client_ip: Option<std::net::IpAddr>,
    is_lan: bool,
) -> Result<Value, LoginError> {
    let initial_account_key = match &identity {
        LoginIdentity::Name(name) => name.to_lowercase(),
        LoginIdentity::Id(id, _) => id.simple().to_string(),
    };
    let rate_limit_ip = effective_rate_limit_ip(client_ip, is_lan);
    let mut attempt_guard = match rate_limit_ip {
        Some(ip) => Some(
            LoginRateLimiter::try_acquire(&state.login_rate_limiter, ip, &initial_account_key)
                .map_err(LoginError::Limited)?,
        ),
        None => None,
    };
    let permit = state.password_gate.acquire().await;
    // A WAN policy can change while a login waits for a password permit.
    // Always evaluate `permits_ip` against the real resolved `client_ip`
    // (preserving `None` for malformed proxy headers so blacklist mode fails closed).
    if !is_lan
        && !state
            .accounts
            .network_settings()
            .await?
            .permits_ip(client_ip)
    {
        return Err(LoginError::RemoteAccessDenied);
    }
    state.accounts.jobs.clone().run_owned(async move {
        let result = authentication::authenticate(
            &state.accounts,
            identity,
            password,
            &device,
            is_lan,
            permit,
            |key| match attempt_guard.as_mut() {
                Some(guard) => guard.bind_account(key),
                None => Ok(()),
            },
        )
        .await;
        if let Some(guard) = attempt_guard {
            match &result {
                Ok(_) => guard.record_success(),
                Err(LoginError::Service(_) | LoginError::Limited(_)) => drop(guard),
                Err(_) => guard.record_failure(),
            }
        }
        let login = result?;
        state.updates.invalidate();
        let row = login.session.row;
        let item = if let Some(item_id) = row.now_playing_item_id {
            // Only a reused, playing session needs a visibility check. Login is
            // already committed, so omit protected playback data on read failure.
            match load_now_playing_items(
                &state.accounts.db,
                std::slice::from_ref(&row),
                Some((&state.accounts.authorization, login.user.id)),
                &state.accounts.server_id,
            ).await {
                Ok(mut items) => items.remove(&item_id),
                Err(error) => {
                    tracing::warn!(%error, "Cannot check now-playing item at login");
                    None
                }
            }
        } else {
            None
        };
        let members = additional_user_ids(&row.capabilities).collect::<Vec<_>>();
        let member_names = match emby_db::repo::users::get_names_by_ids(&state.accounts.db, &members).await {
            Ok(names) => names.into_iter().collect(),
            Err(error) => {
                tracing::warn!(%error, "Cannot load additional users at login");
                std::collections::HashMap::new()
            }
        };
        let has_active_ws = state.accounts.session_cache.has_live_session_ws(&row.id);
        let session = session_row_to_emby_json(
            &state.accounts.server_id,
            &row,
            &login.user.name,
            &member_names,
            login.session.internal_device_id,
            item.as_ref(),
            has_active_ws,
        );
        let image = login.primary_image.map(UserPrimaryImage::from);
        Ok(json!({
            "User": user_row_to_emby_json(&login.user, &state.accounts.server_id, &login.subtitle_mode, image.as_ref())?,
            "SessionInfo": session,
            "AccessToken": login.session.token,
            "ServerId": state.accounts.server_id.clone()
        }))
    }).await
}
pub async fn logout(state: Users, auth: crate::authentication::AuthenticatedUser) -> AppResult<()> {
    let token = auth.token;
    state
        .accounts
        .jobs
        .clone()
        .run_owned(async move {
            let result =
                emby_db::repo::sessions::logout_by_access_token(&state.accounts.db, &token).await;
            let evicted_ids = state
                .accounts
                .session_cache
                .remove_cached_session_returning_ids(&token)
                .await;
            state
                .accounts
                .session_cache
                .streams
                .evict_session(auth.user_id, &auth.session_id);
            revoke_sessions(
                &state.accounts.session_cache,
                &state.updates,
                &state.transcode_manager,
                evicted_ids.into_iter().chain([auth.session_id]),
                None,
            )
            .await;
            result?;
            Ok(())
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn locked_out_login_rejects_before_acquiring_password_gate() {
        let factory = crate::runtime::tests::test_state();
        factory.db.close().await;
        let password_gate = Arc::new(DynamicGate::new(1));
        let limiter = Arc::new(LoginRateLimiter::default());
        let users = factory.users(
            Arc::new(SessionUpdates::default()),
            Arc::new(emby_media::transcode::TranscodeManager::new(
                "ffmpeg",
                factory.config.cache_dir.join("transcodes"),
            )),
            Arc::clone(&password_gate),
            Arc::clone(&limiter),
            Arc::new(ScrobbleState::new()),
            Arc::new(factory.webhooks()),
        );
        let wan_ip: std::net::IpAddr = "203.0.113.50".parse().unwrap();
        for _ in 0..5 {
            limiter.record_failure(wan_ip, "alice");
        }
        // Exhaust the sole password verification permit so any attempt to acquire
        // `password_gate` before rate-limit rejection would return `Poll::Pending`.
        let _held_permit = password_gate.acquire().await;
        let device = LoginDeviceInfo {
            device_id: "dev-1".into(),
            device_name: None,
            client_name: None,
            version: None,
            remote_end_point: Some(wan_ip.to_string()),
        };
        let mut fut = std::pin::pin!(login(
            users,
            LoginIdentity::Name("Alice".into()),
            "wrong".into(),
            device,
            Some(wan_ip),
            false,
        ));
        assert!(matches!(
            futures_util::poll!(&mut fut),
            std::task::Poll::Ready(Err(LoginError::Limited(_)))
        ));
    }

    #[tokio::test]
    async fn unresolved_non_lan_login_uses_sentinel_rate_limit_bucket() {
        use crate::authentication::limits::UNKNOWN_REMOTE_RATE_LIMIT_IP;

        let factory = crate::runtime::tests::test_state();
        factory.db.close().await;
        let password_gate = Arc::new(DynamicGate::new(1));
        let limiter = Arc::new(LoginRateLimiter::default());
        let users = factory.users(
            Arc::new(SessionUpdates::default()),
            Arc::new(emby_media::transcode::TranscodeManager::new(
                "ffmpeg",
                factory.config.cache_dir.join("transcodes"),
            )),
            Arc::clone(&password_gate),
            Arc::clone(&limiter),
            Arc::new(ScrobbleState::new()),
            Arc::new(factory.webhooks()),
        );
        for _ in 0..5 {
            limiter.record_failure(UNKNOWN_REMOTE_RATE_LIMIT_IP, "alice");
        }
        let _held_permit = password_gate.acquire().await;
        let device = LoginDeviceInfo {
            device_id: "dev-malformed-xff".into(),
            device_name: None,
            client_name: None,
            version: None,
            remote_end_point: None,
        };
        let mut fut = std::pin::pin!(login(
            users,
            LoginIdentity::Name("Alice".into()),
            "wrong".into(),
            device,
            None,
            false,
        ));
        assert!(matches!(
            futures_util::poll!(&mut fut),
            std::task::Poll::Ready(Err(LoginError::Limited(_)))
        ));
    }
}
