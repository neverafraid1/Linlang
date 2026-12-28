//! Explicit edits supersede deferred positions and cached observations together.
use super::*;

pub enum UserDataChange {
    Mark(bool),
    Update {
        position: i64,
        played: Option<bool>,
        play_count: Option<i32>,
    },
}

impl PlaybackService {
    pub async fn user_data(&self, user_id: Uuid, item_id: i64) -> AppResult<serde_json::Value> {
        Ok(emby_catalog::user_data::build_user_item_data_json(&self.db, user_id, item_id).await?)
    }

    pub async fn change_user_data(
        self,
        auth: PlaybackCaller,
        user_id: Uuid,
        item_id: i64,
        change: UserDataChange,
    ) -> AppResult<()> {
        let item = require_item_access(self.catalog_access(), user_id, item_id).await?;
        let pool = &self.db;
        let target_ids = if matches!(change, UserDataChange::Mark(_))
            && matches!(item.r#type.as_str(), "Series" | "Season")
        {
            let mut ids = emby_db::repo::items::get_item_tree_ids(pool, item_id).await?;
            if !ids.contains(&item_id) {
                ids.push(item_id);
            }
            ids
        } else {
            vec![item_id]
        };

        let mut sessions = self.playback.sessions_for_items(user_id, &target_ids);
        sessions.push(auth.session_id);
        // Match the progress batch writer's ordering for multi-device edits.
        sessions.sort_unstable();
        sessions.dedup();
        let mut guards = Vec::with_capacity(sessions.len());
        for session_id in &sessions {
            guards.push(self.playback.lifecycle_lock(session_id).lock_owned().await);
        }
        let jobs = self.jobs.clone();
        jobs.run_owned(async move {
            let pool = &self.db;
            let now = Utc::now();
            let (played, notify) = match change {
                UserDataChange::Mark(played) => {
                    if played {
                        playstate::mark_played_many(pool, user_id, &target_ids, now).await?;
                    } else {
                        playstate::mark_unplayed_many(pool, user_id, &target_ids).await?;
                    }
                    (played, true)
                }
                UserDataChange::Update {
                    position,
                    played,
                    play_count,
                } => {
                    let notify = if let Some(explicit) = played
                        && self.events.has_active_scrobble_user(user_id)
                    {
                        playstate::get(pool, user_id, item_id)
                            .await?
                            .is_some_and(|row| row.played)
                            != explicit
                    } else {
                        false
                    };
                    let played = played.unwrap_or(false);
                    playstate::update_from_user_data(
                        pool, user_id, item_id, position, played, play_count,
                    )
                    .await?;
                    (played, notify)
                }
            };
            for id in sessions {
                sync_cached_session_played_state(&self, &id, user_id, &target_ids, played);
            }
            self.media_cache
                .invalidate_user_media_read_cache(user_id)
                .await;
            if matches!(change, UserDataChange::Mark(_)) {
                self.events
                    .emit_webhook(emby_core::webhook::WebhookEvent::ItemUserData {
                        kind: if played {
                            emby_core::webhook::ItemUserDataWebhookKind::MarkPlayed
                        } else {
                            emby_core::webhook::ItemUserDataWebhookKind::MarkUnplayed
                        },
                        user_id,
                        item_id,
                        library_id: Some(item.library_id),
                        device_id: auth.device_id,
                        is_favorite: None,
                    });
            }
            if notify {
                self.events
                    .emit_scrobble(emby_core::scrobble::ScrobbleEvent::PlaystateChanged {
                        user_id,
                        item_ids: target_ids,
                        library_id: Some(item.library_id),
                        played,
                        occurred_at: now,
                    });
            }
            drop(guards);
            Ok(())
        })
        .await
    }
}

pub(super) fn sync_snapshot_played_state(
    snapshot: &mut PlaybackRuntimeSnapshot,
    user_id: Uuid,
    target_ids: &[i64],
    played: bool,
) -> bool {
    if snapshot.playback_user() != Some(user_id) {
        return false;
    }
    if !target_ids.contains(&snapshot.item_id) && !target_ids.contains(&snapshot.resolved_item_id) {
        return false;
    }
    if played {
        snapshot.clock.complete();
    } else {
        snapshot.clock.reset();
    }
    true
}

fn sync_cached_session_played_state(
    state: &PlaybackService,
    session_id: &str,
    user_id: Uuid,
    target_ids: &[i64],
    played: bool,
) {
    if let Some(PlaybackTarget {
        cached: Some(mut active),
        ..
    }) = state
        .playback
        .target(session_id, PlaybackReportKind::Progress, None, None)
        && sync_snapshot_played_state(&mut active, user_id, target_ids, played)
    {
        state.playback.supersede_progress(session_id);
        state.playback.activate(session_id, active);
    }
}
