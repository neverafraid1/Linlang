//! Catalog reads, projections, permissions and media caches.
// The default Emby user policy expands more than 128 nested json! tokens.
#![recursion_limit = "256"]
use std::time::Duration;

pub mod access;
mod authorization_cache;
mod cache_transitions;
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
    async fn get_encoded_json(&self, key: &str) -> Option<bytes::Bytes>;
    async fn set_encoded(&self, key: &str, bytes: &[u8], ttl: Duration);
    async fn unlink_many(&self, keys: &[String]) -> Result<(), CatalogCacheError>;
}

#[derive(Clone, Copy, Debug)]
pub struct SearchSortFlags {
    pub enable_chinese_search: bool,
    pub enable_pinyin_sort: bool,
}
