//! First-run administrator creation and audit.
use crate::{
    AppError, AppResult,
    authentication::Accounts,
    user_helpers::{default_user_configuration, default_user_policy, password_hash_for},
};
use emby_core::webhook::UserWebhookKind;
use emby_db::repo::users::InitialAdminCreateResult;
use serde_json::Value;
use tracing::{info, warn};
impl Accounts {
    pub async fn needs_initial_admin(&self) -> AppResult<bool> {
        Ok(!emby_db::repo::users::exists_any(&self.db).await?)
    }
    pub async fn create_initial_admin(&self, username: &str, password: &str) -> AppResult<bool> {
        let password_hash = password_hash_for(password)?;
        let policy = default_user_policy();
        let mut policy = policy.as_object().cloned().unwrap_or_default();
        policy.insert("IsAdministrator".into(), Value::Bool(true));
        policy.insert("EnableContentDownloading".into(), Value::Bool(true));
        let policy = Value::Object(policy);
        let configuration = default_user_configuration();

        let user_id = match emby_db::repo::users::create_initial_admin(
            &self.db,
            username,
            &password_hash,
            &policy,
            &configuration,
        )
        .await?
        {
            InitialAdminCreateResult::Created(id) => id,
            InitialAdminCreateResult::AlreadyInitialized => {
                return Ok(false);
            }
            InitialAdminCreateResult::DuplicateUsername => {
                return Err(AppError::ValidationError(format!(
                    "User '{username}' already exists"
                )));
            }
        };

        if let Err(error) = self
            .activity_log()
            .record_user_created(user_id, username)
            .await
        {
            warn!(%error, "Initial administrator was created, but the activity event could not be recorded");
        }
        self.emit_user_change(UserWebhookKind::Created, user_id, username.to_string());
        info!(username, "Created initial Linlang administrator");
        Ok(true)
    }
}
