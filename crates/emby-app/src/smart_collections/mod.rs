//! Smart collection materialization.
mod sync;

pub use sync::{
    evaluate_smart_collection_matched_ids, lock_smart_collection_sync,
    parse_smart_collection_config, refresh_all_smart_collections,
    sync_smart_collection_members_locked,
};
