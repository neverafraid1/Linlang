//! Rule-based virtual libraries and smart collection materialization.
mod service;
mod sync;

pub use service::{RuleAction, RuleInput, RuleOutput, RuleTarget, execute, load};
pub use sync::{parse_smart_collection_config, refresh_all_smart_collections};
