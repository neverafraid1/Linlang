use crate::execution::ScrapeService;
use emby_db::{
    DbResult,
    models::{EntityScrapeState, MediaItemRow},
    repo::{items, scrape_tracking},
};

pub struct IssuePage {
    pub items: Vec<(MediaItemRow, EntityScrapeState)>,
    pub total: i64,
    pub pending: i64,
    pub failed: i64,
    pub no_match: i64,
}
impl ScrapeService {
    pub async fn issues(&self, query: items::ItemQuery) -> DbResult<IssuePage> {
        let (page, counts) = tokio::join!(
            items::query_items(&self.db, &query),
            scrape_tracking::scrape_counts(&self.db, query.library_id),
        );

        let page = page?;
        let (pending, failed, no_match) = counts?;
        let ids: Vec<_> = page.items.iter().map(|item| item.entity_id).collect();
        let mut states = scrape_tracking::get_entity_scrape_states(&self.db, &ids).await?;
        let items = page
            .items
            .into_iter()
            .map(|row| {
                let scrape = states.remove(&row.entity_id).unwrap_or_default();
                (row, scrape)
            })
            .collect();

        Ok(IssuePage {
            items,
            total: page.total_count,
            pending,
            failed,
            no_match,
        })
    }
    pub async fn retry_failed(
        &self,
        library_id: Option<i64>,
        status: Option<&str>,
    ) -> DbResult<u64> {
        let count = scrape_tracking::retry_failed_scrapes(&self.db, library_id, status).await?;
        if count > 0 {
            self.notify.notify_one();
        }
        Ok(count)
    }
}
