use super::*;
use std::net::IpAddr;
#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct ForgotPasswordBody {
    entered_username: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct ForgotPasswordPinBody {
    pin: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct StoredPasswordResetPin {
    pin: String,
    user_ids: [Uuid; 1],
    expiration_date: chrono::DateTime<chrono::Utc>,
    #[serde(default)]
    failed_attempts: u8,
}

// Exceeds a single IP's 5-attempt lockout threshold (`LOGIN_ACCOUNT_MAX_FAILURES`)
// so one brute-forcing remote IP receives `429 Too Many Requests` without burning
// the legitimate user's active `passwordreset.txt` PIN file, while still bounding
// distributed multi-IP guesses against the 6-digit PIN.
const PASSWORD_RESET_MAX_ATTEMPTS: u8 = 10;
const FORGOT_PASSWORD_RATE_LIMIT_BUCKET: &str = "forgot-password-pin";

fn password_reset_pin_matches(expected: &str, entered: &str) -> bool {
    if expected.len() != entered.len() {
        return false;
    }
    expected
        .as_bytes()
        .iter()
        .zip(entered.as_bytes())
        .fold(0_u8, |difference, (left, right)| {
            difference | (left ^ right)
        })
        == 0
}

fn parse_stored(raw: &str) -> AppResult<StoredPasswordResetPin> {
    let entry: StoredPasswordResetPin = serde_json::from_str(raw)
        .map_err(|_| AppError::InternalError("Invalid password reset record".into()))?;
    if entry.pin.len() != 6
        || !entry.pin.bytes().all(|b| b.is_ascii_digit())
        || entry.user_ids[0].is_nil()
        || entry.failed_attempts >= PASSWORD_RESET_MAX_ATTEMPTS
    {
        return Err(AppError::InternalError(
            "Invalid password reset record".into(),
        ));
    }
    Ok(entry)
}

enum ResetAction {
    Issue(ForgotPasswordBody),
    Redeem(ForgotPasswordPinBody),
}
pub async fn forgot_password(
    state: Users,
    ip: Option<IpAddr>,
    body: ForgotPasswordBody,
) -> AppResult<Value> {
    run(state, ip, ResetAction::Issue(body)).await
}
pub async fn redeem_forgot_password_pin(
    state: Users,
    ip: Option<IpAddr>,
    body: ForgotPasswordPinBody,
) -> AppResult<Value> {
    run(state, ip, ResetAction::Redeem(body)).await
}
async fn run(state: Users, rate_limit_ip: Option<IpAddr>, action: ResetAction) -> AppResult<Value> {
    state
        .jobs
        .clone()
        .run_owned(async move {
            // The service has one reset record and one corresponding file. Keep their
            // mutation order identical, including after an HTTP disconnect.
            let _owner =
                state.reset_owner.acquire().await.map_err(|_| {
                    AppError::ServiceUnavailable("Password reset unavailable".into())
                })?;
            if let Some(ip) = rate_limit_ip {
                state
                    .login_rate_limiter
                    .check(ip, FORGOT_PASSWORD_RATE_LIMIT_BUCKET)
                    .map_err(AppError::ResetLimited)?;
                if matches!(action, ResetAction::Issue(_)) {
                    state
                        .login_rate_limiter
                        .record_failure(ip, FORGOT_PASSWORD_RATE_LIMIT_BUCKET);
                }
            }
            match action {
                ResetAction::Issue(body) => issue(&state, body).await,
                ResetAction::Redeem(body) => redeem(&state, rate_limit_ip, body).await,
            }
        })
        .await
}
async fn issue(state: &Users, body: ForgotPasswordBody) -> AppResult<Value> {
    let username = body
        .entered_username
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty());
    let account = match username {
        Some(name) => emby_db::repo::users::get_by_name(&state.accounts.db, name).await?,
        None => None,
    };
    // Do not reveal whether a supplied account exists. Unknown accounts get
    // the same public response, but cannot create a reset credential.
    let fake_expiration = chrono::Utc::now() + chrono::Duration::minutes(10);
    let Some(user) = account else {
        return Ok(json!({
            "Action": "PinCode",
            "PinFile": "passwordreset.txt",
            "PinExpirationDate": emby_date(fake_expiration)
        }));
    };
    let user_ids = [user.id];
    let now = chrono::Utc::now();
    let mut stored_pin: Option<StoredPasswordResetPin> = None;
    emby_db::repo::users::update_password_reset_pin_state(
        &state.accounts.db,
        |existing| -> AppResult<_> {
            let active = existing
                .as_deref()
                .map(parse_stored)
                .transpose()?
                .filter(|stored| {
                    stored.user_ids == user_ids
                        && stored.failed_attempts < PASSWORD_RESET_MAX_ATTEMPTS
                        && stored.expiration_date > now
                });
            let stored = active.unwrap_or_else(|| {
                let expiration = now + chrono::Duration::minutes(10);
                StoredPasswordResetPin {
                    pin: generate_password_reset_pin(),
                    user_ids,
                    expiration_date: expiration,
                    failed_attempts: 0,
                }
            });
            let encoded = serde_json::to_string(&stored).map_err(|e| {
                AppError::InternalError(format!("Password reset state failed: {e}"))
            })?;
            stored_pin = Some(stored);
            Ok(encoded)
        },
    )
    .await?;
    let stored =
        stored_pin.ok_or_else(|| AppError::InternalError("Password reset state missing".into()))?;

    let pin = &stored.pin;
    let expiration = stored.expiration_date;
    let pin_file = state.data_dir.join("passwordreset.txt");
    if let Some(parent) = pin_file.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(|e| {
            AppError::InternalError(format!("Create password reset dir failed: {e}"))
        })?;
    }
    let contents = format!(
        "Linlang password reset PIN: {pin}\nExpires: {}\n",
        emby_date(expiration)
    );
    tokio::fs::write(&pin_file, contents)
        .await
        .map_err(|e| AppError::InternalError(format!("Write password reset PIN failed: {e}")))?;

    Ok(json!({
        "Action": "PinCode",
        "PinFile": "passwordreset.txt",
        "PinExpirationDate": emby_date(expiration)
    }))
}
async fn redeem(
    state: &Users,
    rate_limit_ip: Option<IpAddr>,
    body: ForgotPasswordPinBody,
) -> AppResult<Value> {
    let entered_pin = body.pin.as_deref().map(str::trim).unwrap_or_default();
    let mut reset_user_ids: Vec<Uuid> = Vec::new();
    let result = emby_db::repo::users::redeem_password_reset_pin_state(
        &state.accounts.db,
        |raw| -> AppResult<_> {
            let mut stored = parse_stored(&raw)?;
            let expired = stored.expiration_date <= chrono::Utc::now();
            if entered_pin.is_empty()
                || !password_reset_pin_matches(&stored.pin, entered_pin)
                || expired
            {
                stored.failed_attempts = stored.failed_attempts.saturating_add(1);
                if expired || stored.failed_attempts >= PASSWORD_RESET_MAX_ATTEMPTS {
                    return Ok(emby_db::repo::users::PasswordResetRedeemDecision::InvalidDelete);
                }
                let encoded = serde_json::to_string(&stored).map_err(|error| {
                    AppError::InternalError(format!("Password reset state failed: {error}"))
                })?;
                return Ok(
                    emby_db::repo::users::PasswordResetRedeemDecision::FailedUpdate(encoded),
                );
            }
            let target_ids = stored.user_ids.to_vec();
            reset_user_ids = target_ids.clone();
            Ok(emby_db::repo::users::PasswordResetRedeemDecision::ClearPasswords(target_ids))
        },
    )
    .await;
    // A lost commit acknowledgement also requires cache eviction.
    for user_id in reset_user_ids {
        evict_cached_user_sessions(state, user_id).await;
    }
    match result? {
        emby_db::repo::users::PasswordResetRedeemResult::NoActivePin
        | emby_db::repo::users::PasswordResetRedeemResult::FailedAttemptRecorded => {
            if let Some(ip) = rate_limit_ip {
                state
                    .login_rate_limiter
                    .record_failure(ip, FORGOT_PASSWORD_RATE_LIMIT_BUCKET);
            }
            Ok(json!({ "Success": false, "UsersReset": [] }))
        }
        emby_db::repo::users::PasswordResetRedeemResult::DeletedInvalidOrExhausted => {
            if let Some(ip) = rate_limit_ip {
                state
                    .login_rate_limiter
                    .record_failure(ip, FORGOT_PASSWORD_RATE_LIMIT_BUCKET);
            }
            remove_password_reset_file(state).await;
            Ok(json!({ "Success": false, "UsersReset": [] }))
        }
        emby_db::repo::users::PasswordResetRedeemResult::ResetUsers(users_reset) => {
            if let Some(ip) = rate_limit_ip {
                state
                    .login_rate_limiter
                    .record_success(ip, FORGOT_PASSWORD_RATE_LIMIT_BUCKET);
            }
            remove_password_reset_file(state).await;
            Ok(json!({
                "Success": true,
                "UsersReset": users_reset
            }))
        }
    }
}
async fn remove_password_reset_file(state: &Users) {
    let path = state.data_dir.join("passwordreset.txt");
    if let Err(error) = tokio::fs::remove_file(&path).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(path = %path.display(), %error, "Failed to delete password reset file");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn malformed_reset_record_never_partially_selects_accounts() {
        let good = json!({"Pin":"001234","UserIds":[Uuid::new_v4()],"ExpirationDate":chrono::Utc::now().to_rfc3339()});
        assert!(parse_stored(&good.to_string()).is_ok());
        for (field, bad) in [
            ("Pin", json!("")),
            ("Extra", json!(true)),
            ("ExpirationDate", json!("bad")),
            ("UserIds", json!([Uuid::new_v4(), "bad"])),
        ] {
            let mut broken = good.clone();
            broken[field] = bad;
            assert!(parse_stored(&broken.to_string()).is_err());
        }
    }
}

#[cfg(test)]
#[test]
fn password_reset_pin_comparison_requires_the_whole_pin() {
    assert!(password_reset_pin_matches("012345", "012345"));
    assert!(!password_reset_pin_matches("012345", "012346"));
    assert!(!password_reset_pin_matches("012345", "01234"));
}
