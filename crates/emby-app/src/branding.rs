//! Public branding is cached per running server. A detached read cannot
//! republish a stale snapshot after configuration changes.
use emby_core::concurrency::lock_unpoisoned;
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::OnceCell;

type Snapshot = Arc<OnceCell<(String, String)>>;
#[derive(Default, Clone)]
struct BrandingCache(Arc<Mutex<Option<Entry>>>);
struct Entry {
    epochs: (u64, u64),
    expires_at: Instant,
    value: Snapshot,
}
impl BrandingCache {
    fn snapshot(&self, epochs: (u64, u64), now: Instant) -> Snapshot {
        let mut current = lock_unpoisoned(&self.0);
        if let Some(entry) = current.as_ref()
            && entry.epochs == epochs
            && entry.expires_at > now
        {
            return entry.value.clone();
        }
        let value = Arc::new(OnceCell::new());
        *current = Some(Entry {
            epochs,
            expires_at: now + Duration::from_secs(60),
            value: value.clone(),
        });
        value
    }
    fn invalidate(&self) {
        *lock_unpoisoned(&self.0) = None;
    }
}
#[derive(Clone)]
pub struct Branding {
    db: emby_db::PgPool,
    authorization: emby_catalog::AuthorizationCache,
    media_cache: emby_catalog::MediaReadCache,
    cache: BrandingCache,
}
impl crate::runtime::ServiceFactory {
    pub fn branding(&self) -> Branding {
        Branding {
            db: self.db.clone(),
            authorization: self.authorization.clone(),
            media_cache: self.media_cache.clone(),
            cache: BrandingCache::default(),
        }
    }
}
impl Branding {
    pub(crate) fn invalidate(&self) {
        self.cache.invalidate();
    }
    pub async fn load(&self) -> crate::AppResult<(String, String)> {
        let epochs = (
            self.authorization.global_cache_epoch(),
            self.media_cache.catalog_media_cache_epoch(),
        );
        let snapshot = self.cache.snapshot(epochs, Instant::now());
        let pair = snapshot
            .get_or_try_init(|| async {
                let mut settings = emby_db::repo::settings::get_values(
                    &self.db,
                    &["login_disclaimer", "custom_css"],
                )
                .await?;
                Ok::<_, crate::AppError>((
                    settings.remove("login_disclaimer").unwrap_or_default(),
                    settings.remove("custom_css").unwrap_or_default(),
                ))
            })
            .await?;
        Ok(pair.clone())
    }
}
#[test]
fn branding_invalidation_detaches_pending_reads_and_respects_epochs_and_expiry() {
    let cache = BrandingCache::default();
    let now = Instant::now();
    let read = cache.snapshot((1, 1), now);
    assert!(Arc::ptr_eq(
        &read,
        &cache.snapshot((1, 1), now + Duration::from_secs(59))
    ));
    cache.invalidate();
    let current = cache.snapshot((1, 1), now);
    assert!(read.set(("stale".into(), String::new())).is_ok());
    assert!(current.get().is_none());
    let expired = cache.snapshot((1, 1), now + Duration::from_secs(60));
    assert!(!Arc::ptr_eq(&current, &expired));
    let next = cache.snapshot((1, 2), now + Duration::from_secs(60));
    assert!(!Arc::ptr_eq(&expired, &next));
    assert!(!Arc::ptr_eq(
        &next,
        &cache.snapshot((2, 2), now + Duration::from_secs(60))
    ));
}
