#[derive(Clone)]
pub struct ListState {
    access: emby_catalog::access::CatalogAccess,
    media_cache: emby_catalog::MediaReadCache,
    pub server_id: String,
}
impl crate::runtime::ServiceFactory {
    pub fn lists(&self) -> ListState {
        ListState {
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
