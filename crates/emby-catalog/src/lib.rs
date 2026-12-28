//! Shared authorization and media caches. The application supplies the optional shared store.
use std::time::Duration;

pub mod access;
pub mod detail;
pub mod item_dto;
pub mod library_admin;
pub mod lists;
pub mod media;
pub mod people;
pub mod presentation;
pub mod projection;
pub mod resource_ids;
pub mod taxonomy;
pub mod tv_metadata;
pub mod user_data;

pub use access::AuthorizationCache;
pub use media::MediaReadCache;

#[derive(Debug, thiserror::Error)]
#[error("catalog cache invalidation failed")]
pub struct CatalogCacheError(#[source] pub Box<dyn std::error::Error + Send + Sync>);

#[async_trait::async_trait]
pub trait CatalogCacheStore: Send + Sync {
    async fn visible_libraries(&self, key: &str) -> Option<Vec<i64>>;
    async fn get_json(&self, key: &str) -> Option<serde_json::Value>;
    async fn get_encoded_json(&self, key: &str) -> Option<bytes::Bytes>;
    async fn set_json(&self, key: &str, value: &serde_json::Value, ttl: Duration);
    async fn set_json_indexed(
        &self,
        key: &str,
        value: &[i64],
        ttl: Duration,
        indexes: &[(&str, Duration)],
    );
    async fn set_encoded_indexed(
        &self,
        key: &str,
        value: &[u8],
        ttl: Duration,
        indexes: &[(&str, Duration)],
    );
    async fn remove_from_set_critical(
        &self,
        key: &str,
        member: &str,
    ) -> Result<(), CatalogCacheError>;
    async fn delete_critical(&self, key: &str) -> Result<(), CatalogCacheError>;
    async fn delete_indexed_members_critical(
        &self,
        key: &str,
        parents: &[&str],
    ) -> Result<(), CatalogCacheError>;
    async fn delete_indexed_members(&self, key: &str, parents: &[&str]);
    async fn delete_indexed_members_batch(&self, keys: &[String], parents: &[&str]);
}
