//! Commit the synchronous effects of a single accepted playback report.
use super::local::{
    normalized_playback_state, record_playback_progress_on, record_playback_started_on,
};
use crate::{
    DbError, DbResult, PgPool, begin_tx,
    entities::sessions::{Column, Entity as Sessions},
    orm::{orm_db, orm_err},
    repo::{
        activity, locks::pin_users_ordered, track_selections::TrackSelectionWrite,
        user_data_key::resolve_version_content_ids_locked_orm,
    },
};
use chrono::{DateTime, Utc};
use sea_orm::{ColumnTrait, Condition, ConnectionTrait, EntityTrait, QueryFilter, sea_query::Expr};
use serde_json::Value;
use uuid::Uuid;

pub struct ReportWrite<'a> {
    pub session_id: &'a str,
    pub item_id: i64,
    pub now_playing: NowPlaying<'a>,
    /// The previous item's deferred resume, if this report switches content.
    pub previous: Option<(i64, HistoryWrite)>,
    pub history: Option<HistoryWrite>,
    pub activity: Option<PlaybackActivity>,
    pub tracks: Option<TrackSelectionWrite>,
}

pub enum NowPlaying<'a> {
    Start {
        position: Option<i64>,
        capabilities: Option<&'a Value>,
    },
    Stop {
        capabilities: Option<&'a Value>,
    },
    Progress {
        /// None preserves both fields. Some(None) assigns the item without a position.
        replace: Option<Option<i64>>,
        capabilities: Option<&'a Value>,
    },
}

pub enum HistoryWrite {
    Start {
        user_id: Uuid,
        at: DateTime<Utc>,
    },
    Progress {
        user_id: Uuid,
        version_id: i64,
        position: i64,
        duration: Option<i64>,
        completed: Option<bool>,
        at: DateTime<Utc>,
    },
}

pub struct PlaybackActivity {
    pub name: String,
    pub log_type: &'static str,
    pub user_id: Uuid,
}

struct HistoryChange {
    user_id: Uuid,
    version_id: i64,
    at: DateTime<Utc>,
    // Only a Start increments play count. Progress carries the normalized
    // (position, played) pair used by both single and batch persistence.
    progress: Option<(i64, bool)>,
}

impl HistoryWrite {
    fn prepare(self, item_id: i64) -> Option<HistoryChange> {
        let (user_id, version_id, at, progress) = match self {
            Self::Start { user_id, at } => (user_id, item_id, at, None),
            Self::Progress {
                user_id,
                version_id,
                position,
                duration,
                completed,
                at,
            } => (
                user_id,
                version_id,
                at,
                Some(normalized_playback_state(position, duration, completed)?),
            ),
        };
        Some(HistoryChange {
            user_id,
            version_id,
            at,
            progress,
        })
    }
}

impl NowPlaying<'_> {
    fn is_empty(&self) -> bool {
        matches!(
            self,
            Self::Progress {
                replace: None,
                capabilities: None
            }
        )
    }

    async fn apply(
        self,
        db: &impl ConnectionTrait,
        session_id: &str,
        item_id: i64,
    ) -> DbResult<bool> {
        if self.is_empty() {
            return Ok(false);
        }
        let mut update = Sessions::update_many().filter(Column::Id.eq(session_id));
        let (replacement, capabilities) = match self {
            Self::Start {
                position,
                capabilities,
            } => (Some((Some(item_id), position)), capabilities),
            Self::Progress {
                replace,
                capabilities,
            } => (
                replace.map(|position| (Some(item_id), position)),
                capabilities,
            ),
            Self::Stop { capabilities } => {
                // A delayed stop must never clear the next item's queue or player state.
                update = update.filter(
                    Condition::any()
                        .add(Column::NowPlayingItemId.is_null())
                        .add(Column::NowPlayingItemId.eq(item_id)),
                );
                (Some((None, None)), capabilities)
            }
        };
        if let Some((item, position)) = replacement {
            update = update
                .col_expr(Column::NowPlayingItemId, Expr::val(item))
                .col_expr(Column::NowPlayingPositionTicks, Expr::val(position))
                .col_expr(Column::LastActivityDate, Expr::current_timestamp());
        }
        if let Some(caps) = capabilities {
            update = update.col_expr(Column::Capabilities, Expr::val(caps.clone()));
        }
        Ok(update.exec(db).await.map_err(orm_err)?.rows_affected > 0)
    }
}

/// Returns whether the session row changed. API keys may have no session row,
/// and a delegated history owner need not be the authenticated session owner.
pub async fn commit_report(pool: &PgPool, report: ReportWrite<'_>) -> DbResult<bool> {
    let ReportWrite {
        session_id,
        item_id,
        now_playing,
        previous,
        history,
        activity,
        tracks,
    } = report;
    let observations: Vec<_> = previous
        .into_iter()
        .chain(history.map(|change| (item_id, change)))
        .filter_map(|(item, change)| Some((item, change.prepare(item)?)))
        .collect();
    if observations.is_empty() && activity.is_none() {
        // A pause or player-state change needs only the guarded session UPDATE.
        let Some(tracks) = &tracks else {
            return now_playing.apply(&orm_db(pool), session_id, item_id).await;
        };
        if now_playing.is_empty() {
            tracks.save(pool).await?;
            return Ok(false);
        }
    }
    let tx = begin_tx(pool).await?;
    // Follow the batch writer's lock order: version, entity, users, history.
    // Pin activity owners before touching sessions to avoid inverting login
    // and user-deletion transactions, which take the user lock first.
    let mut ids = Vec::new();
    for (item, change) in &observations {
        ids.push(*item);
        if change.version_id != *item {
            ids.push(change.version_id);
        }
    }
    if let Some(tracks) = &tracks {
        ids.push(tracks.version_id);
        ids.extend(tracks.series_id);
    }
    let keys = resolve_version_content_ids_locked_orm(tx.conn(), &ids).await?;
    let mut history: Vec<_> = observations
        .into_iter()
        .filter_map(|(item, change)| {
            let key = keys.get(&item)?;
            (keys.get(&change.version_id) == Some(key)).then_some((*key, change))
        })
        .collect();
    history.sort_by_key(|(key, change)| (change.user_id, *key));
    let users: Vec<_> = history
        .iter()
        .map(|(_, change)| change.user_id)
        .chain(activity.iter().map(|event| event.user_id))
        .chain(tracks.iter().map(|tracks| tracks.user_id))
        .collect();
    let pinned = pin_users_ordered(tx.conn(), &users).await?;
    if let Some(missing) = users.iter().find(|user| !pinned.contains(user)) {
        return Err(DbError::NotFound(format!("User {missing} not found")));
    }
    for (key, change) in history {
        match change.progress {
            Some((position, played)) => {
                record_playback_progress_on(
                    tx.conn(),
                    change.user_id,
                    key,
                    change.version_id,
                    position,
                    played,
                    change.at,
                )
                .await?;
            }
            None => record_playback_started_on(tx.conn(), change.user_id, key, change.at).await?,
        }
    }
    let updated = now_playing.apply(tx.conn(), session_id, item_id).await?;
    if let Some(tracks) = tracks {
        tracks.write(tx.conn()).await?;
    }
    if let Some(event) = activity {
        activity::insert_tx(
            &tx,
            &event.name,
            event.log_type,
            Some(event.user_id),
            Some(item_id),
            "Info",
            None,
            None,
        )
        .await?;
    }
    tx.commit().await?;
    Ok(updated)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn empty_or_non_resumable_heartbeats_never_open_a_transaction() {
        let pool = PgPool::connect_lazy("postgres://localhost/unused").unwrap();
        pool.close().await;
        for history in [
            None,
            Some(HistoryWrite::Progress {
                user_id: Uuid::new_v4(),
                version_id: 7,
                position: 1,
                duration: Some(72_000_000_000),
                completed: None,
                at: DateTime::UNIX_EPOCH,
            }),
        ] {
            let report = ReportWrite {
                session_id: "session",
                item_id: 7,
                now_playing: NowPlaying::Progress {
                    replace: None,
                    capabilities: None,
                },
                history,
                previous: None,
                activity: None,
                tracks: None,
            };
            assert!(!commit_report(&pool, report).await.unwrap());
        }
    }
}
