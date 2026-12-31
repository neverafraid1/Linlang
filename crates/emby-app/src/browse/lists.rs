#[derive(Clone)]
pub struct ListState {
    db: emby_db::PgPool,
    runtime_config: std::sync::Arc<crate::runtime::RuntimeConfigStore>,
    access: emby_catalog::access::CatalogAccess,
    media_cache: emby_catalog::MediaReadCache,
    pub server_id: String,
}
impl crate::runtime::ServiceFactory {
    pub fn lists(&self) -> ListState {
        ListState {
            db: self.db.clone(),
            runtime_config: self.runtime_config.clone(),
            access: emby_catalog::access::CatalogAccess::new(
                self.db.clone(),
                self.authorization.clone(),
            ),
            media_cache: self.media_cache.clone(),
            server_id: self.config.server_id.clone(),
        }
    }
}
impl ListState {
    pub async fn network_settings(&self) -> crate::AppResult<crate::runtime::ClientNetworkConfig> {
        self.runtime_config.client_network(&self.db).await
    }

    pub async fn remote_bitrate_cap_for_user(
        &self,
        user_id: uuid::Uuid,
        is_remote: bool,
    ) -> crate::AppResult<Option<u64>> {
        if !is_remote {
            return Ok(None);
        }
        let access =
            emby_catalog::access::UserAccessContext::load(self.access.service(), user_id).await?;
        let global_limit = self
            .runtime_config
            .remote_client_bitrate_limit(&self.db)
            .await?;
        Ok(emby_core::media_info::effective_remote_bitrate_cap(
            access.remote_client_bitrate_limit,
            global_limit,
        ))
    }

    pub fn actor(
        &self,
        auth: &crate::authentication::AuthenticatedUser,
    ) -> emby_catalog::lists::ListActor<'_> {
        emby_catalog::lists::ListActor {
            service: self.access.service(),
            media_cache: &self.media_cache,
            user_id: auth.user_id,
            is_admin: auth.is_admin,
        }
    }
}
