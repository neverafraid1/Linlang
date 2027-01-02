//! Metadata acquisition, reconciliation and durable scrape work.
pub mod artwork;
pub mod catch_up;
pub mod execution;
pub mod governance;
pub mod identify;
pub mod pre_identify;
pub mod queue;
pub mod refresh;
pub mod resume;
pub mod scraper;
pub mod search;
pub mod settings;

pub use catch_up::LibraryCatchUpContext;
pub use execution::SingleScrapeDisposition;
pub use queue::LibraryScrapePlan;
pub use scraper::json_has_locked_field;
