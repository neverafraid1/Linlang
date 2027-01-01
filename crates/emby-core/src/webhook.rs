//! Lightweight strongly-typed events published to the asynchronous Webhook
//! dispatcher via `ServiceFactory::emit_webhook`.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlaybackWebhookKind {
    Start,
    Pause,
    Unpause,
    Stop,
}

impl PlaybackWebhookKind {
    pub fn event_id(self) -> &'static str {
        match self {
            Self::Start => "playback.start",
            Self::Pause => "playback.pause",
            Self::Unpause => "playback.unpause",
            Self::Stop => "playback.stop",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ItemUserDataWebhookKind {
    MarkPlayed,
    MarkUnplayed,
    Rate,
}

impl ItemUserDataWebhookKind {
    pub fn event_id(self) -> &'static str {
        match self {
            Self::MarkPlayed => "item.markplayed",
            Self::MarkUnplayed => "item.markunplayed",
            Self::Rate => "item.rate",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserWebhookKind {
    Authenticated,
    AuthenticationFailed,
    Created,
    Deleted,
    PasswordChanged,
    PolicyUpdated,
}

impl UserWebhookKind {
    pub fn event_id(self) -> &'static str {
        match self {
            Self::Authenticated => "user.authenticated",
            Self::AuthenticationFailed => "user.authenticationfailed",
            Self::Created => "user.created",
            Self::Deleted => "user.deleted",
            Self::PasswordChanged => "user.passwordchanged",
            Self::PolicyUpdated => "user.policyupdated",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskWebhookKind {
    Completed,
    Failed,
    Cancelled,
}

impl TaskWebhookKind {
    pub fn event_id(self) -> &'static str {
        match self {
            Self::Completed => "scheduledtasks.completed",
            Self::Failed => "scheduledtasks.failed",
            Self::Cancelled => "scheduledtasks.cancelled",
        }
    }
}

/// Snapshot captured before deleting a catalog row so `library.deleted`
/// payloads retain full Emby/MoviePilot item identity after removal.
#[derive(Debug, Clone)]
pub struct DeletedItemSummary {
    pub id: i64,
    pub name: String,
    pub item_type: String,
    pub path: Option<String>,
    pub series_id: Option<i64>,
    pub season_id: Option<i64>,
    pub series_name: Option<String>,
    pub parent_index_number: Option<i32>,
    pub index_number: Option<i32>,
    pub production_year: Option<i32>,
    pub run_time_ticks: Option<i64>,
    pub provider_ids: Value,
}

/// Display-only snapshot from the committed wash plan. Keep immutable labels
/// compact in the bounded event channel, without paths or delivery credentials.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ArchiveWashNotification {
    /// Post-commit media version revision. In-place washes keep the same item ID.
    pub committed_content_revision: i64,
    pub title: Box<str>,
    pub original_title: Option<Box<str>>,
    pub year: Option<i32>,
    pub media_type: Box<str>,
    /// For example `S01E03` or `S01E03-E04`.
    pub season_episode: Option<Box<str>>,
    pub rating: Option<f32>,
    pub genres: Vec<String>,
    pub runtime_minutes: Option<i64>,
    pub overview: Option<Box<str>>,
    pub library_name: Box<str>,
    pub edition_bucket: Option<Box<str>>,
    pub old_quality_label: Box<str>,
    pub new_quality_label: Box<str>,
    pub old_score: f64,
    pub new_score: f64,
    pub audio_label: Option<Box<str>>,
    pub old_size_bytes: Option<u64>,
    pub new_size_bytes: Option<u64>,
    pub release_group: Option<Box<str>>,
    pub tmdb_id: Option<Box<str>>,
    pub imdb_id: Option<Box<str>>,
}

#[derive(Debug, Clone)]
pub enum WebhookEvent {
    /// Public item/version and parent series IDs, as on the committed item.
    ArchiveWashed {
        library_id: i64,
        item_id: i64,
        series_id: Option<i64>,
        summary: ArchiveWashNotification,
    },
    /// Counts of newly pending files in this publication, grouped by reason.
    ArchiveNeedsConfirmation {
        library_id: i64,
        task_id: Uuid,
        task_name: String,
        pending_count: usize,
        reason_counts: Vec<(String, usize)>,
    },
    LibraryNew {
        library_id: i64,
        item_ids: Vec<i64>,
    },
    LibraryDeleted {
        library_id: i64,
        items: Vec<DeletedItemSummary>,
    },
    Playback {
        kind: PlaybackWebhookKind,
        user_id: Option<Uuid>,
        item_id: i64,
        library_id: Option<i64>,
        session_id: String,
        device_id: String,
        position_ticks: Option<i64>,
        played_to_completion: bool,
        play_session_id: Option<String>,
        media_source_id: Option<String>,
    },
    ItemUserData {
        kind: ItemUserDataWebhookKind,
        user_id: Uuid,
        item_id: i64,
        library_id: Option<i64>,
        device_id: String,
        is_favorite: Option<bool>,
    },
    User {
        kind: UserWebhookKind,
        user_id: Option<Uuid>,
        user_name: String,
        device_name: Option<String>,
        client_name: Option<String>,
        device_id: Option<String>,
        remote_end_point: Option<String>,
    },
    ScheduledTask {
        kind: TaskWebhookKind,
        task_id: String,
        task_name: String,
        task_key: String,
        error_message: Option<String>,
    },
    AdminNotification {
        name: String,
        description: String,
        image_url: Option<String>,
        url: Option<String>,
        level: String,
    },
    SystemStartup,
}

impl WebhookEvent {
    pub fn library_id(&self) -> Option<i64> {
        match self {
            Self::ArchiveWashed { library_id, .. }
            | Self::ArchiveNeedsConfirmation { library_id, .. }
            | Self::LibraryNew { library_id, .. }
            | Self::LibraryDeleted { library_id, .. } => Some(*library_id),
            Self::Playback { library_id, .. } | Self::ItemUserData { library_id, .. } => {
                *library_id
            }
            Self::User { .. }
            | Self::ScheduledTask { .. }
            | Self::AdminNotification { .. }
            | Self::SystemStartup => None,
        }
    }

    pub fn event_id(&self) -> &'static str {
        match self {
            Self::ArchiveWashed { .. } => "archive.washed",
            Self::ArchiveNeedsConfirmation { .. } => "archive.needs_confirmation",
            Self::LibraryNew { .. } => "library.new",
            Self::LibraryDeleted { .. } => "library.deleted",
            Self::Playback { kind, .. } => kind.event_id(),
            Self::ItemUserData { kind, .. } => kind.event_id(),
            Self::User { kind, .. } => kind.event_id(),
            Self::ScheduledTask { kind, .. } => kind.event_id(),
            Self::AdminNotification { .. } => "notifications.admin",
            Self::SystemStartup => "system.serverstartup",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_event_ids_and_committed_summary_round_trip() -> serde_json::Result<()> {
        let summary = ArchiveWashNotification {
            committed_content_revision: 7,
            title: "盗梦空间".into(),
            media_type: "Movie".into(),
            library_name: "外语电影".into(),
            old_quality_label: "1080p".into(),
            new_quality_label: "4K".into(),
            old_score: 18.2,
            new_score: 46.8,
            ..Default::default()
        };
        let mut json = serde_json::to_value(&summary)?;
        assert_eq!(json["committed_content_revision"], 7);
        assert_eq!(
            serde_json::from_value::<ArchiveWashNotification>(json.clone())?,
            summary
        );
        json["source_path"] = "/private/file".into();
        assert!(serde_json::from_value::<ArchiveWashNotification>(json).is_err());
        let washed = WebhookEvent::ArchiveWashed {
            library_id: 1,
            item_id: 2,
            series_id: None,
            summary,
        };
        let review = WebhookEvent::ArchiveNeedsConfirmation {
            library_id: 3,
            task_id: Uuid::nil(),
            task_name: "Archive".into(),
            pending_count: 2,
            reason_counts: vec![("平局".into(), 2)],
        };
        assert_eq!(washed.event_id(), "archive.washed");
        assert_eq!(review.event_id(), "archive.needs_confirmation");
        assert_eq!(washed.library_id(), Some(1));
        assert_eq!(review.library_id(), Some(3));
        Ok(())
    }
}
