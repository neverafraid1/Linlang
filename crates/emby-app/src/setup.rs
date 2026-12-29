//! First-run administrator creation and audit.
use crate::{
    AppResult,
    authentication::users::{Users, hash_password_off_thread},
    user_helpers::{default_user_configuration, default_user_policy},
};
use emby_core::webhook::UserWebhookKind;
use serde_json::Value;
use tracing::{info, warn};

impl Users {
    pub async fn needs_initial_admin(&self) -> AppResult<bool> {
        Ok(!emby_db::repo::users::exists_any(&self.accounts.db).await?)
    }
    pub async fn create_initial_admin(&self, username: &str, password: &str) -> AppResult<bool> {
        // Avoid running the password hasher for a closed public endpoint.
        // The authoritative check is repeated inside the creation transaction.
        if !self.needs_initial_admin().await? {
            return Ok(false);
        }
        let password_hash = hash_password_off_thread(self, password).await?;
        let mut policy = default_user_policy();
        policy["IsAdministrator"] = Value::Bool(true);
        policy["EnableContentDownloading"] = Value::Bool(true);
        let configuration = default_user_configuration();

        let Some(user_id) = emby_db::repo::users::create_initial_admin(
            &self.accounts.db,
            username,
            &password_hash,
            &policy,
            &configuration,
        )
        .await?
        else {
            return Ok(false);
        };

        if let Err(error) = self
            .accounts
            .activity_log()
            .record_user_created(user_id, username)
            .await
        {
            warn!(%error, "Initial administrator was created, but the activity event could not be recorded");
        }
        self.accounts
            .emit_user_change(UserWebhookKind::Created, user_id, username.to_string());
        info!(username, "Created initial Linlang administrator");
        Ok(true)
    }
}
