//! Catalog reads, projections, permissions and media caches.
// The default Emby user policy expands more than 128 nested json! tokens.
#![recursion_limit = "256"]
use std::time::Duration;

pub mod access;
mod authorization_cache;
pub mod charts;
pub mod collections;
pub mod covers;
pub mod detail;
pub mod feeds;
pub mod item_dto;
pub mod libraries;
pub mod library_admin;
pub mod lists;
pub mod media;
pub mod metadata;
pub mod ordering;
pub mod people;
pub mod playlists;
pub mod presentation;
pub mod projection;
pub mod removal;
pub mod resource_ids;
pub mod taxonomy;
pub mod tv_metadata;
pub mod user_data;
pub mod user_policy;
pub mod virtual_libraries;

pub use authorization_cache::AuthorizationCache;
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

#[derive(Clone, Copy, Debug)]
pub struct SearchSortFlags {
    pub enable_chinese_search: bool,
    pub enable_pinyin_sort: bool,
}
