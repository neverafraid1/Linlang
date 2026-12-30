//! Repository for `user_item_data` keyed by content-addressed `content_id`.
//! Cross-table coordinators retain transaction ownership. The write helpers
//! below accept an existing transaction after the coordinator locks parents.

pub(super) mod copy;
mod import;
mod local;
mod read;
pub(super) mod rekey;
pub(super) mod remote;
mod report;

pub use import::{
    ImportedUserItemData, MergeImportedUserDataStats, WatchStateSnapshot,
    merge_imported_user_data_batch, merge_watch_snapshot,
};
#[cfg(test)]
pub(crate) use local::seed_content_progress;
pub use local::{
    PlaybackProgressUpdate, is_played_to_completion, mark_played, mark_unplayed,
    record_playback_progress, record_playback_progress_batch, record_playback_started,
    set_favorite, set_hide_from_resume, set_played_many, update_from_user_data,
};
pub use read::{
    count_resume_items, count_resume_items_with_policy, get, get_by_content_id, get_by_content_ids,
    get_for_user_and_ids, get_recently_played_item_ids_for_user, get_resume_item_page,
    get_resume_item_page_projected, get_resume_item_page_with_policy, get_with_runtime,
};
pub use remote::{RemoteResumeUpdate, RemoteUnwatchedUpdate, RemoteWatchedUpdate};
pub use report::{HistoryWrite, NowPlaying, PlaybackActivity, ReportWrite, commit_report};
