//! Built-in Playback Reporting engine: live session duration/pause tracker,
//! configuration state, and background PostgreSQL persistence worker.

mod queue;
pub mod reports;
pub use queue::{PlaybackReportingEvent, PlaybackReportingQueue};
pub mod tracker;

pub use tracker::{
    ActivePlaybackTracker, PlaybackReportingState, load_config, start_playback_reporting_worker,
};
