//! Explicit edits supersede deferred positions and cached observations together.
use super::*;
use emby_catalog::access::{UserAccessContext, require_item_row_access_with_context};
use std::collections::HashSet;

pub enum UserDataChange {
    Mark(bool),
    Update {
        position: Option<i64>,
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
        let pool = &self.db;
        let service = self.catalog_access();
        let item = emby_db::repo::items::get_by_id_projected(
            pool,
            item_id,
            emby_db::repo::items::MediaItemFields::ACCESS,
        )
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Item {item_id} not found")))?;
        let access = UserAccessContext::load(service, user_id).await?;
        require_item_row_access_with_context(service, &access, &item).await?;
        let (target_ids, content_ids): (Vec<_>, HashSet<_>) =
            if matches!(change, UserDataChange::Mark(_))
                && matches!(item.r#type.as_str(), "Series" | "Season")
            {
                let ids = emby_db::repo::items::get_item_tree_ids(
                    pool,
                    item_id,
                    access.visibility_policy(),
                )
                .await?;
                if !ids.iter().any(|(version, _)| *version == item_id) {
                    return Err(AppError::NotFound(format!("Item {item_id} not found")));
                }
                ids.into_iter().unzip()
            } else {
                (vec![item_id], HashSet::from([item.content_id]))
            };

        if matches!(
            change,
            UserDataChange::Update {
                position: None,
                played: None,
                play_count: None
            }
        ) {
            return Ok(());
        }
        let count_only = matches!(
            change,
            UserDataChange::Update {
                position: None,
                played: None,
                ..
            }
        );
        let mut sessions = Vec::new();
        if !count_only {
            sessions = self.playback.sessions_for_content(user_id, &content_ids);
            sessions.push(auth.session_id);
        }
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
                    if !playstate::set_played_many(
                        pool,
                        user_id,
                        &target_ids,
                        played.then_some(now),
                    )
                    .await?
                    {
                        return Err(AppError::NotFound(format!("User {user_id} not found")));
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
                    let changed = playstate::update_from_user_data(
                        pool, user_id, item_id, position, played, play_count,
                    )
                    .await?;
                    if !changed {
                        return Ok(());
                    }
                    (played == Some(true), notify)
                }
            };
            for id in sessions {
                sync_cached_session_played_state(&self, &id, user_id, &content_ids, played);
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
    content_ids: &HashSet<i64>,
    played: bool,
) -> bool {
    if !snapshot.matches_content(user_id, content_ids) {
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
    content_ids: &HashSet<i64>,
    played: bool,
) {
    if let Some(PlaybackTarget {
        cached: Some(mut active),
        ..
    }) = state
        .playback
        .target(session_id, PlaybackReportKind::Progress, None, None)
        && sync_snapshot_played_state(&mut active, user_id, content_ids, played)
    {
        state.playback.supersede_progress(session_id);
        state.playback.activate(session_id, active);
    }
}
