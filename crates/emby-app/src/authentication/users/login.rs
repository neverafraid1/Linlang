use super::*;
use crate::authentication::{self, LoginDeviceInfo, LoginError, LoginIdentity};
pub(super) fn stable_internal_device_id(value: &str) -> i64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    (hasher.finish() & 0x7fff_ffff) as i64
}

pub(super) fn login_session_info_json(
    state: &Users,
    row: &emby_db::models::UserRow,
    session_id: &str,
    internal_device_id: i64,
    device: &LoginDeviceInfo,
) -> Value {
    let device_name = device
        .device_name
        .clone()
        .or_else(|| device.client_name.clone())
        .unwrap_or_default();
    json!({
        "PlayState": {
            "CanSeek": false,
            "IsPaused": false,
            "IsMuted": false,
            "RepeatMode": "RepeatNone",
            "SleepTimerMode": "None",
            "SubtitleOffset": 0,
            "Shuffle": false,
            "PlaybackRate": 1
        },
        "AdditionalUsers": [],
        "RemoteEndPoint": device.remote_end_point.clone().unwrap_or_default(),
        "Protocol": "HTTP/1.1",
        "PlayableMediaTypes": [],
        "PlaylistIndex": 0,
        "PlaylistLength": 0,
        "Id": session_id,
        "ServerId": state.accounts.server_id.clone(),
        "UserId": row.id.simple().to_string(),
        "UserName": row.name,
        "Client": device.client_name.clone().unwrap_or_default(),
        "LastActivityDate": emby_date(chrono::Utc::now()),
        "DeviceName": device_name,
        "InternalDeviceId": internal_device_id,
        "DeviceId": device.device_id,
        "ApplicationVersion": device.version.clone().unwrap_or_default(),
        "SupportedCommands": [],
        "SupportsRemoteControl": false
    })
}

pub async fn login(
    state: Users,
    identity: LoginIdentity,
    password: String,
    device: LoginDeviceInfo,
    rate_limit_ip: Option<std::net::IpAddr>,
) -> Result<Value, LoginError> {
    let permit = state.password_gate.acquire().await;
    state.jobs.clone().run_owned(async move {
        let mut account_key = String::new();
        let result = authentication::authenticate(
            &state.accounts, identity, password, &device, permit,
            |key| {
                key.clone_into(&mut account_key);
                rate_limit_ip.map_or(Ok(()), |ip| state.login_rate_limiter.check(ip, key))
            },
        ).await;
        if let Some(ip) = rate_limit_ip {
            match &result {
                Ok(_) => state.login_rate_limiter.record_success(ip, &account_key),
                Err(LoginError::Service(_) | LoginError::Limited(_)) => {}
                Err(_) => state.login_rate_limiter.record_failure(ip, &account_key),
            }
        }
        let login = result?;
        state.updates.invalidate();
        let internal_device_id = login.session.internal_device_id
            .unwrap_or_else(|| stable_internal_device_id(&device.device_id));
        let fields = UserFields::Private { subtitle_mode: login.subtitle_mode };
        let image = login.primary_image.map(UserPrimaryImage::from);
        Ok(json!({
            "User": user_row_to_emby_json(&login.user, &state.accounts.server_id, &fields, image.as_ref()),
            "SessionInfo": login_session_info_json(&state, &login.user, &login.session.session_id, internal_device_id, &device),
            "AccessToken": login.session.token,
            "ServerId": state.accounts.server_id.clone()
        }))
    }).await
}
pub async fn logout(state: Users, token: String) -> AppResult<()> {
    state
        .jobs
        .clone()
        .run_owned(async move {
            let result =
                emby_db::repo::sessions::logout_by_access_token(&state.accounts.db, &token).await;
            state.updates.invalidate();
            state
                .accounts
                .session_cache
                .remove_cached_session(&token)
                .await;
            result?;
            Ok(())
        })
        .await
}
