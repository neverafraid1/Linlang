use super::*;
use crate::authentication::{self, LoginDeviceInfo, LoginError, LoginIdentity};
use crate::sessions::{
    additional_user_ids, load_now_playing_items, projection::session_row_to_emby_json,
};

pub async fn login(
    state: Users,
    identity: LoginIdentity,
    password: String,
    device: LoginDeviceInfo,
    rate_limit_ip: Option<std::net::IpAddr>,
) -> Result<Value, LoginError> {
    let permit = state.password_gate.acquire().await;
    state.accounts.jobs.clone().run_owned(async move {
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
        let session = session_row_to_emby_json(
            &state.accounts.server_id,
            row,
            &login.user.name,
            &member_names,
            login.session.internal_device_id,
            item.as_ref(),
        );
        let image = login.primary_image.map(UserPrimaryImage::from);
        Ok(json!({
            "User": user_row_to_emby_json(&login.user, &state.accounts.server_id, &login.subtitle_mode, image.as_ref()),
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
            state.updates.invalidate();
            state
                .accounts
                .session_cache
                .remove_cached_session(&token)
                .await;
            result?;
            state.accounts.session_cache.streams.report(
                auth.user_id,
                &auth.session_id,
                None,
                None,
                true,
            );
            Ok(())
        })
        .await
}
