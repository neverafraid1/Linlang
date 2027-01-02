use super::*;
use crate::authentication::limits::effective_rate_limit_ip;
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

use emby_db::repo::users::StoredPasswordResetPin;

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
    let entry = StoredPasswordResetPin::decode(raw)?;
    if entry.failed_attempts >= PASSWORD_RESET_MAX_ATTEMPTS {
        return Err(AppError::InternalError(
            "Invalid password reset record".into(),
        ));
    }
    Ok(entry)
}

fn isomorphic_issue_response(now: chrono::DateTime<chrono::Utc>) -> Value {
    json!({
        "Action": "PinCode",
        "PinFile": "passwordreset.txt",
        "PinExpirationDate": emby_date(now + chrono::Duration::minutes(10))
    })
}

fn target_allows_password_reset(policy: &Value, is_lan: bool) -> AppResult<bool> {
    if is_lan {
        return Ok(true);
    }
    Ok(emby_catalog::user_policy::enable_remote_access(policy)?)
}

enum IssuePinDecision {
    PersistNew(StoredPasswordResetPin),
    ReuseSameUser(StoredPasswordResetPin),
    KeepOtherUserActive,
}

fn evaluate_issue_pin(
    existing: Option<&str>,
    user_id: Uuid,
    now: chrono::DateTime<chrono::Utc>,
) -> AppResult<IssuePinDecision> {
    let user_ids = [user_id];
    if let Some(stored) = existing.map(parse_stored).transpose()?
        && stored.failed_attempts < PASSWORD_RESET_MAX_ATTEMPTS
        && stored.expiration_date > now
    {
        if stored.user_ids == user_ids {
            return Ok(IssuePinDecision::ReuseSameUser(stored));
        }
        return Ok(IssuePinDecision::KeepOtherUserActive);
    }
    Ok(IssuePinDecision::PersistNew(StoredPasswordResetPin {
        pin: generate_password_reset_pin(),
        user_ids,
        expiration_date: now + chrono::Duration::minutes(10),
        failed_attempts: 0,
    }))
}

#[derive(Debug, PartialEq, Eq)]
enum RedeemPinDecision {
    InvalidDelete,
    FailedUpdate(String),
    RemoteAccessDenied,
    NeedsRemotePolicyCheck(Uuid),
    ClearPassword(Uuid),
}

fn evaluate_redeem_pin(
    raw: &str,
    entered_pin: &str,
    now: chrono::DateTime<chrono::Utc>,
    is_lan: bool,
    checked_remote_access: Option<(Uuid, bool)>,
) -> AppResult<RedeemPinDecision> {
    let mut stored = parse_stored(raw)?;
    let expired = stored.expiration_date <= now;
    if entered_pin.is_empty() || !password_reset_pin_matches(&stored.pin, entered_pin) || expired {
        stored.failed_attempts = stored.failed_attempts.saturating_add(1);
        if expired || stored.failed_attempts >= PASSWORD_RESET_MAX_ATTEMPTS {
            return Ok(RedeemPinDecision::InvalidDelete);
        }
        let encoded = serde_json::to_string(&stored).map_err(|error| {
            AppError::InternalError(format!("Password reset state failed: {error}"))
        })?;
        return Ok(RedeemPinDecision::FailedUpdate(encoded));
    }
    let [target] = stored.user_ids;
    if !is_lan {
        match checked_remote_access {
            Some((checked_id, true)) if checked_id == target => {}
            Some((checked_id, false)) if checked_id == target => {
                return Ok(RedeemPinDecision::RemoteAccessDenied);
            }
            _ => return Ok(RedeemPinDecision::NeedsRemotePolicyCheck(target)),
        }
    }
    Ok(RedeemPinDecision::ClearPassword(target))
}

enum ResetAction {
    Issue(ForgotPasswordBody),
    Redeem(ForgotPasswordPinBody),
}
pub async fn forgot_password(
    state: Users,
    client_ip: Option<IpAddr>,
    is_lan: bool,
    body: ForgotPasswordBody,
) -> AppResult<Value> {
    run(state, client_ip, is_lan, ResetAction::Issue(body)).await
}
pub async fn redeem_forgot_password_pin(
    state: Users,
    client_ip: Option<IpAddr>,
    is_lan: bool,
    body: ForgotPasswordPinBody,
) -> AppResult<Value> {
    run(state, client_ip, is_lan, ResetAction::Redeem(body)).await
}
pub(super) async fn owner(state: &Users) -> AppResult<tokio::sync::SemaphorePermit<'_>> {
    state
        .reset_owner
        .acquire()
        .await
        .map_err(|_| AppError::ServiceUnavailable("Password reset unavailable".into()))
}

async fn run(
    state: Users,
    client_ip: Option<IpAddr>,
    is_lan: bool,
    action: ResetAction,
) -> AppResult<Value> {
    let rate_limit_ip = effective_rate_limit_ip(client_ip, is_lan);
    state
        .accounts
        .jobs
        .clone()
        .run_owned(async move {
            // The service has one reset record and one corresponding file. Keep their
            // mutation order identical, including after an HTTP disconnect.
            let _owner = owner(&state).await?;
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
                ResetAction::Issue(body) => issue(&state, is_lan, body).await,
                ResetAction::Redeem(body) => redeem(&state, rate_limit_ip, is_lan, body).await,
            }
        })
        .await
}

enum IssueUpdateError {
    KeepOtherUserActive,
    ReuseSameUser(StoredPasswordResetPin),
    App(AppError),
}

impl From<emby_db::DbError> for IssueUpdateError {
    fn from(err: emby_db::DbError) -> Self {
        Self::App(err.into())
    }
}

async fn write_password_reset_file(
    state: &Users,
    stored: &StoredPasswordResetPin,
) -> AppResult<()> {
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
    // Publish one complete, private file; never follow an existing symlink.
    let dir = state.data_dir.clone();
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        use std::io::Write;
        let mut temp = tempfile::NamedTempFile::new_in(dir)?;
        temp.write_all(contents.as_bytes())?;
        temp.persist(pin_file)?;
        Ok(())
    })
    .await
    .map_err(|e| AppError::InternalError(format!("Password reset file task failed: {e}")))?
    .map_err(|e| AppError::InternalError(format!("Write password reset PIN failed: {e}")))?;
    Ok(())
}

async fn issue(state: &Users, is_lan: bool, body: ForgotPasswordBody) -> AppResult<Value> {
    let username = body
        .entered_username
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty());
    let account = match username {
        Some(name) => emby_db::repo::users::get_by_name(&state.accounts.db, name).await?,
        None => None,
    };
    // Do not reveal whether a supplied account exists or whether it allows
    // remote access. Always return an isomorphic sliding expiration.
    let Some(user) = account else {
        return Ok(isomorphic_issue_response(chrono::Utc::now()));
    };
    if !target_allows_password_reset(&user.policy, is_lan)? {
        return Ok(isomorphic_issue_response(chrono::Utc::now()));
    }
    let now = chrono::Utc::now();
    let mut stored_pin: Option<StoredPasswordResetPin> = None;
    let update_result = emby_db::repo::users::update_password_reset_pin_state(
        &state.accounts.db,
        |existing| -> Result<String, IssueUpdateError> {
            match evaluate_issue_pin(existing.as_deref(), user.id, now)
                .map_err(IssueUpdateError::App)?
            {
                IssuePinDecision::KeepOtherUserActive => Err(IssueUpdateError::KeepOtherUserActive),
                IssuePinDecision::ReuseSameUser(stored) => {
                    Err(IssueUpdateError::ReuseSameUser(stored))
                }
                IssuePinDecision::PersistNew(stored) => {
                    let encoded = serde_json::to_string(&stored).map_err(|e| {
                        IssueUpdateError::App(AppError::InternalError(format!(
                            "Password reset state failed: {e}"
                        )))
                    })?;
                    stored_pin = Some(stored);
                    Ok(encoded)
                }
            }
        },
    )
    .await;
    let stored = match update_result {
        Ok(_) => stored_pin
            .ok_or_else(|| AppError::InternalError("Password reset state missing".into()))?,
        Err(IssueUpdateError::ReuseSameUser(stored)) => stored,
        Err(IssueUpdateError::KeepOtherUserActive) => {
            return Ok(isomorphic_issue_response(chrono::Utc::now()));
        }
        Err(IssueUpdateError::App(err)) => return Err(err),
    };

    write_password_reset_file(state, &stored).await?;
    Ok(isomorphic_issue_response(chrono::Utc::now()))
}

enum RedeemEvalError {
    NeedsRemotePolicyCheck(Uuid),
    RemoteAccessDenied,
    App(AppError),
}

impl From<emby_db::DbError> for RedeemEvalError {
    fn from(err: emby_db::DbError) -> Self {
        Self::App(err.into())
    }
}

fn record_reset_failure(state: &Users, rate_limit_ip: Option<IpAddr>) {
    if let Some(ip) = rate_limit_ip {
        state
            .login_rate_limiter
            .record_failure(ip, FORGOT_PASSWORD_RATE_LIMIT_BUCKET);
    }
}

async fn redeem(
    state: &Users,
    rate_limit_ip: Option<IpAddr>,
    is_lan: bool,
    body: ForgotPasswordPinBody,
) -> AppResult<Value> {
    let entered_pin = body.pin.as_deref().map(str::trim).unwrap_or_default();
    let mut checked_remote_access: Option<(Uuid, bool)> = None;
    let outcome = 'retry: {
        for attempt in 0..2 {
            let mut reset_user = None;
            let result =
                emby_db::repo::users::redeem_password_reset_pin_state(
                    &state.accounts.db,
                    |raw| -> Result<
                        emby_db::repo::users::PasswordResetRedeemDecision,
                        RedeemEvalError,
                    > {
                        match evaluate_redeem_pin(
                            &raw,
                            entered_pin,
                            chrono::Utc::now(),
                            is_lan,
                            checked_remote_access,
                        )
                        .map_err(RedeemEvalError::App)?
                        {
                            RedeemPinDecision::InvalidDelete => Ok(
                                emby_db::repo::users::PasswordResetRedeemDecision::InvalidDelete,
                            ),
                            RedeemPinDecision::FailedUpdate(encoded) => Ok(
                                emby_db::repo::users::PasswordResetRedeemDecision::FailedUpdate(
                                    encoded,
                                ),
                            ),
                            RedeemPinDecision::RemoteAccessDenied => {
                                Err(RedeemEvalError::RemoteAccessDenied)
                            }
                            RedeemPinDecision::NeedsRemotePolicyCheck(target) => {
                                Err(RedeemEvalError::NeedsRemotePolicyCheck(target))
                            }
                            RedeemPinDecision::ClearPassword(target) => {
                                reset_user = Some(target);
                                Ok(
                                emby_db::repo::users::PasswordResetRedeemDecision::ClearPassword(
                                    target,
                                ),
                            )
                            }
                        }
                    },
                )
                .await;
            // A lost commit acknowledgement also requires cache eviction.
            if let Some(user_id) = reset_user {
                evict_cached_user_sessions(state, user_id).await;
            }
            match result {
                Ok(redeem_result) => break 'retry redeem_result,
                Err(RedeemEvalError::NeedsRemotePolicyCheck(target)) if attempt == 0 => {
                    if let Some(policy) =
                        emby_db::repo::users::get_policy(&state.accounts.db, target).await?
                        && !target_allows_password_reset(&policy, false)?
                    {
                        record_reset_failure(state, rate_limit_ip);
                        return Err(AppError::Forbidden(
                            "Remote access is disabled for this user".into(),
                        ));
                    }
                    checked_remote_access = Some((target, true));
                }
                Err(RedeemEvalError::NeedsRemotePolicyCheck(_)) => {
                    return Err(AppError::Conflict(
                        "Password reset state changed; please retry".into(),
                    ));
                }
                Err(RedeemEvalError::RemoteAccessDenied) => {
                    record_reset_failure(state, rate_limit_ip);
                    return Err(AppError::Forbidden(
                        "Remote access is disabled for this user".into(),
                    ));
                }
                Err(RedeemEvalError::App(err)) => return Err(err),
            }
        }
        return Err(AppError::Conflict(
            "Password reset state changed; please retry".into(),
        ));
    };

    match outcome {
        emby_db::repo::users::PasswordResetRedeemResult::NoActivePin
        | emby_db::repo::users::PasswordResetRedeemResult::FailedAttemptRecorded => {
            record_reset_failure(state, rate_limit_ip);
            Ok(json!({ "Success": false, "UsersReset": [] }))
        }
        emby_db::repo::users::PasswordResetRedeemResult::DeletedInvalidOrExhausted => {
            record_reset_failure(state, rate_limit_ip);
            remove_password_reset_file(state).await;
            Ok(json!({ "Success": false, "UsersReset": [] }))
        }
        emby_db::repo::users::PasswordResetRedeemResult::ResetUser(name) => {
            if let Some(ip) = rate_limit_ip {
                state
                    .login_rate_limiter
                    .record_success(ip, FORGOT_PASSWORD_RATE_LIMIT_BUCKET);
            }
            remove_password_reset_file(state).await;
            Ok(json!({
                "Success": true,
                "UsersReset": [name]
            }))
        }
    }
}
pub(super) async fn remove_password_reset_file(state: &Users) {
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

    #[test]
    fn issue_preserves_other_user_active_pin_and_decouples_response_expiration() {
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let t0 = chrono::Utc::now();
        let t1 = t0 + chrono::Duration::seconds(30);
        let expired_at = t0 + chrono::Duration::minutes(11);

        let initial = match evaluate_issue_pin(None, first, t0).unwrap() {
            IssuePinDecision::PersistNew(stored) => stored,
            _ => panic!("expected fresh PIN for first user"),
        };
        let encoded = serde_json::to_string(&initial).unwrap();

        // Repeated request for the same user reuses the stored PIN without changing it,
        // while the external response uses a decoupled sliding expiration (`now + 10m`).
        match evaluate_issue_pin(Some(&encoded), first, t1).unwrap() {
            IssuePinDecision::ReuseSameUser(reused) => {
                assert_eq!(reused.pin, initial.pin);
                assert_eq!(reused.expiration_date, initial.expiration_date);
            }
            _ => panic!("expected same-user reuse"),
        }
        let resp_t0 = isomorphic_issue_response(t0);
        let resp_t1 = isomorphic_issue_response(t1);
        assert_ne!(resp_t0["PinExpirationDate"], resp_t1["PinExpirationDate"]);

        // Another user cannot overwrite an active unexpired PIN.
        assert!(matches!(
            evaluate_issue_pin(Some(&encoded), second, t1).unwrap(),
            IssuePinDecision::KeepOtherUserActive
        ));

        // Once expired, another user may issue a new PIN.
        match evaluate_issue_pin(Some(&encoded), second, expired_at).unwrap() {
            IssuePinDecision::PersistNew(replaced) => {
                assert_eq!(replaced.user_ids, [second]);
            }
            _ => panic!("expected expired PIN to be replaced"),
        }
    }

    #[test]
    fn remote_password_reset_enforces_target_user_remote_access_policy() {
        let target = Uuid::new_v4();
        let now = chrono::Utc::now();
        let stored = StoredPasswordResetPin {
            pin: "123456".into(),
            user_ids: [target],
            expiration_date: now + chrono::Duration::minutes(5),
            failed_attempts: 0,
        };
        let raw = serde_json::to_string(&stored).unwrap();

        // LAN always permits password reset even if EnableRemoteAccess is false.
        assert!(target_allows_password_reset(&json!({"EnableRemoteAccess": false}), true).unwrap());
        // WAN forbids when EnableRemoteAccess is false and fails closed when corrupt.
        assert!(
            !target_allows_password_reset(&json!({"EnableRemoteAccess": false}), false).unwrap()
        );
        assert!(target_allows_password_reset(&json!({"EnableRemoteAccess": true}), false).unwrap());
        assert!(
            target_allows_password_reset(&json!({"EnableRemoteAccess": "yes"}), false).is_err()
        );

        // Redeem on LAN clears password immediately without extra remote policy check.
        assert_eq!(
            evaluate_redeem_pin(&raw, "123456", now, true, None).unwrap(),
            RedeemPinDecision::ClearPassword(target)
        );
        // Redeem on WAN with wrong PIN fails as normal attempt without leaking policy state.
        assert!(matches!(
            evaluate_redeem_pin(&raw, "000000", now, false, None).unwrap(),
            RedeemPinDecision::FailedUpdate(_)
        ));
        // Redeem on WAN with matching PIN requires policy check, denies when disabled, allows when enabled.
        assert_eq!(
            evaluate_redeem_pin(&raw, "123456", now, false, None).unwrap(),
            RedeemPinDecision::NeedsRemotePolicyCheck(target)
        );
        assert_eq!(
            evaluate_redeem_pin(&raw, "123456", now, false, Some((target, false))).unwrap(),
            RedeemPinDecision::RemoteAccessDenied
        );
        assert_eq!(
            evaluate_redeem_pin(&raw, "123456", now, false, Some((target, true))).unwrap(),
            RedeemPinDecision::ClearPassword(target)
        );
    }

    #[tokio::test]
    async fn unresolved_non_lan_password_reset_hits_sentinel_rate_limiter() {
        use crate::authentication::limits::UNKNOWN_REMOTE_RATE_LIMIT_IP;

        let factory = crate::runtime::tests::test_state();
        factory.db.close().await;
        let limiter = Arc::new(LoginRateLimiter::default());
        let users = factory.users(
            Arc::new(SessionUpdates::default()),
            Arc::new(emby_media::transcode::TranscodeManager::new(
                "ffmpeg",
                factory.config.cache_dir.join("transcodes"),
            )),
            Arc::new(DynamicGate::new(1)),
            Arc::clone(&limiter),
            Arc::new(ScrobbleState::new()),
            Arc::new(factory.webhooks()),
        );
        for _ in 0..5 {
            limiter.record_failure(
                UNKNOWN_REMOTE_RATE_LIMIT_IP,
                FORGOT_PASSWORD_RATE_LIMIT_BUCKET,
            );
        }
        assert!(matches!(
            forgot_password(
                users.clone(),
                None,
                false,
                ForgotPasswordBody {
                    entered_username: Some("alice".into()),
                },
            )
            .await,
            Err(AppError::ResetLimited(_))
        ));
        assert!(matches!(
            redeem_forgot_password_pin(
                users,
                None,
                false,
                ForgotPasswordPinBody {
                    pin: Some("123456".into()),
                },
            )
            .await,
            Err(AppError::ResetLimited(_))
        ));
    }
}

#[cfg(test)]
#[test]
fn password_reset_pin_comparison_requires_the_whole_pin() {
    assert!(password_reset_pin_matches("012345", "012345"));
    assert!(!password_reset_pin_matches("012345", "012346"));
    assert!(!password_reset_pin_matches("012345", "01234"));
}
