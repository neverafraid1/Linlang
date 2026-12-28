use std::path::Path;
#[async_trait::async_trait]
pub trait ArtworkPort: Send + Sync {
    async fn remove_unreferenced(
        &self,
        pool: &emby_db::PgPool,
        cache_dir: &Path,
        paths: &[String],
    ) -> emby_db::DbResult<u64>;
}
