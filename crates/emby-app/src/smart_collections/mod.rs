//! Rule-based virtual libraries and smart collection materialization.
mod service;
mod sync;

pub use service::{
    RuleAction, RuleInput, RuleOutput, RuleSyncGuard, RuleTarget, execute, load, lock_and_load,
};
pub use sync::{
    AffectedPhysicalLibrary, parse_smart_collection_config, refresh_all_smart_collections,
    refresh_smart_collections_for_libraries,
};
