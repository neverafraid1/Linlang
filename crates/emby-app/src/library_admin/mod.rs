//! Administration of physical libraries, virtual rules and external list targets.
pub mod edits;
pub mod folders;
pub mod lists;
mod rules;
pub mod virtual_libraries;

#[derive(Clone)]
pub struct LibraryAdmin {
    pub(crate) jobs: crate::runtime::JobRuntime,
    pub(crate) db: emby_db::PgPool,
    pub(crate) authorization: emby_catalog::AuthorizationCache,
    pub(crate) media_cache: emby_catalog::MediaReadCache,
    pub(crate) images: crate::image_store::ImageStore,
    pub(crate) removals: crate::media_cleanup::RemovalEffects,
    pub(crate) indexing: crate::runtime::IndexingState,
    pub(crate) runtime_config: std::sync::Arc<crate::runtime::RuntimeConfigStore>,
    pub(crate) providers: emby_metadata::provider::ProviderResources,
    pub(crate) server_id: String,
}
impl LibraryAdmin {
    pub fn attach_transcode_manager(
        &self,
        tm: std::sync::Arc<emby_media::transcode::TranscodeManager>,
    ) {
        self.removals.attach_transcode_manager(tm);
    }
    pub(crate) fn catalog_access(&self) -> emby_catalog::access::AccessService<'_> {
        emby_catalog::access::AccessService {
            db: &self.db,
            authorization: &self.authorization,
        }
    }
    pub(crate) async fn invalidate_all_visible_library_ids(&self) {
        self.media_cache
            .invalidate_library_membership(&self.authorization)
            .await;
    }
    /// Publish deletion only after the catalog transaction has committed.
    pub async fn library_removed(&self, removed: emby_catalog::library_admin::DeletedLibrary) {
        self.media_cache.clear_media_resource_kinds();
        self.invalidate_all_visible_library_ids().await;
        self.removals.evict_missing_items(&self.db).await;
        self.indexing.notify_library_watchers();
        crate::image_store::remove_unreferenced_image_paths(&self.images, &removed.image_paths)
            .await;
    }
}
