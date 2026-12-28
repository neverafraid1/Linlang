use tokio::sync::mpsc;
use uuid::Uuid;

/// Latest position reported by a playback client. Progress reports are
/// lossy-by-design: only the newest position for a session needs persistence.
#[derive(Debug, Clone)]
pub struct PlaybackProgressUpdate {
    pub session_id: String,
    pub user_id: Uuid,
    pub item_id: i64,
    pub position_ticks: i64,
    pub run_time_ticks: Option<i64>,
    pub played_to_completion: Option<bool>,
    pub reported_at: chrono::DateTime<chrono::Utc>,
}

pub fn channel() -> (
    mpsc::Sender<PlaybackProgressUpdate>,
    mpsc::Receiver<PlaybackProgressUpdate>,
) {
    mpsc::channel(4096)
}
