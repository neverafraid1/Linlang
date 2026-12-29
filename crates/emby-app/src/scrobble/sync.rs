//! Bidirectional Pull / Push synchronization engine for Trakt & DuckLog.
//!
//! Guarantees:
//! - Respects `UserAccessContext` (visible libraries, excluded libraries,
//!   parental rating limit, tag visibility policy) for the target user.
//! - Uses explicit pagination (including `extended=progress` on Trakt
//!   `/sync/watched/shows`) and aborts reverse-unmark / push-diff on any
//!   incomplete snapshot.
//! - Preserves per-item `last_watched_at` and newer local rewatch resume
//!   positions via conditional UPSERTs.
//! - Advances only the `last_activities` / `ETag` entries for categories that
//!   actually succeeded, and omits `If-None-Match` on `force_full = true` and
//!   on Push Diff reads.

use super::ScrobbleContext;
use chrono::{DateTime, Utc};
use emby_core::concurrency::InflightGuard;
use emby_db::DbResult;
use emby_db::models::UserScrobbleAccountRow;
use emby_db::repo::scrobble::{
    BindingWriteError, RemoteResumeUpdate, RemoteUnwatchedUpdate, SyncableEpisodeRow,
    SyncableMovieRow,
};
pub use emby_dto::admin::{
    ScrobbleExportReport as ExportSyncReport, ScrobbleImportReport as ImportSyncReport,
};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::sync::watch;
use tracing::{debug, info, warn};
use uuid::Uuid;

use super::history::build_history_payload_chunks;
use super::matching::*;
use super::provider::{ExternalMediaIds, ScrobbleProvider};
use super::state::ScrobbleState;
use crate::access::UserAccessContext;
use crate::scrobble::client::{
    ConditionalFetch, LastActivitiesSnapshot, RemotePlaybackItem, ScrobbleClientError,
    ScrobbleRequestContext, WatchedSnapshot, is_cancelled, load_enabled_account,
};

const SYNC_RATE_WAIT_BUDGET: Duration = Duration::from_secs(60);
const PUSH_BATCH_CHUNK_SIZE: usize = 100;

fn claim_sync(
    state: &ScrobbleState,
    user_id: Uuid,
    provider: ScrobbleProvider,
) -> Result<InflightGuard<(Uuid, ScrobbleProvider)>, ScrobbleClientError> {
    state
        .sync_inflight
        .try_claim((user_id, provider))
        .ok_or_else(|| ScrobbleClientError::Upstream {
            status: Some(409),
            message: "该账号已有同步任务正在进行中，请稍候".into(),
        })
}

fn sync_request<'a>(
    state: &'a ScrobbleContext,
    scrobble: &'a ScrobbleState,
    provider: ScrobbleProvider,
    account: &UserScrobbleAccountRow,
) -> ScrobbleRequestContext<'a> {
    ScrobbleRequestContext {
        state,
        scrobble,
        user_id: account.user_id,
        provider,
        expected_binding_version: account.binding_version,
        rate_wait_budget: SYNC_RATE_WAIT_BUDGET,
    }
}

async fn sync_access(
    ctx: ScrobbleRequestContext<'_>,
    account: &UserScrobbleAccountRow,
) -> Result<UserAccessContext, ScrobbleClientError> {
    let mut access = UserAccessContext::load(ctx.state.catalog_access(), ctx.user_id).await?;
    let excluded: HashSet<i64> = account.excluded_library_ids.iter().copied().collect();
    access
        .visible_library_ids
        .retain(|id| !excluded.contains(id));
    Ok(access)
}

/// Imports watched states and resume progress for one `(user_id, provider)`.
pub async fn import_user(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    user_id: Uuid,
    provider: ScrobbleProvider,
    force_full: bool,
    mut cancel_rx: Option<&mut watch::Receiver<bool>>,
) -> Result<ImportSyncReport, ScrobbleClientError> {
    let _inflight = claim_sync(scrobble_state, user_id, provider)?;
    let account = load_enabled_account(app_state, user_id, provider).await?;
    let ctx = sync_request(app_state, scrobble_state, provider, &account);
    let binding_version = account.binding_version;

    if !account.import_watched_enabled && !account.import_playback_progress {
        return Ok(ImportSyncReport {
            skipped_unchanged: true,
            ..Default::default()
        });
    }

    if is_cancelled(cancel_rx.as_deref()) {
        return Err(ScrobbleClientError::Cancelled);
    }

    let access = sync_access(ctx, &account).await?;
    if access.visible_library_ids.is_empty() {
        return Ok(ImportSyncReport {
            skipped_unchanged: true,
            ..Default::default()
        });
    }

    let next_activities = saved_activities(&account.last_activities)?;
    let saved_etags = saved_etags(&account.last_etags)?;
    let saved_etags_for_cond = (!force_full).then_some(saved_etags);
    let next_etags = saved_etags.clone();

    // Always capture the current `last_activities` snapshot (even on
    // `force_full = true`) so every category that succeeds advances the
    // incremental cursor and avoids a redundant full re-fetch on the next sync.
    let remote_activities: Option<LastActivitiesSnapshot> = scrobble_state
        .client
        .get_last_activities(ctx, cancel_rx.as_deref_mut())
        .await?;

    let movies_watched_changed = account.import_watched_enabled
        && should_fetch_category(
            force_full,
            remote_activities
                .as_ref()
                .and_then(|a| a.movies_watched_at.as_deref()),
            saved_activity(&next_activities, "movies", "watched_at"),
        );
    let episodes_watched_changed = account.import_watched_enabled
        && should_fetch_category(
            force_full,
            remote_activities
                .as_ref()
                .and_then(|a| a.episodes_watched_at.as_deref()),
            saved_activity(&next_activities, "episodes", "watched_at"),
        );
    let movies_paused_changed = account.import_playback_progress
        && should_fetch_category(
            force_full,
            remote_activities
                .as_ref()
                .and_then(|a| a.movies_paused_at.as_deref()),
            saved_activity(&next_activities, "movies", "paused_at"),
        );
    let episodes_paused_changed = account.import_playback_progress
        && should_fetch_category(
            force_full,
            remote_activities
                .as_ref()
                .and_then(|a| a.episodes_paused_at.as_deref()),
            saved_activity(&next_activities, "episodes", "paused_at"),
        );

    if !movies_watched_changed
        && !episodes_watched_changed
        && !movies_paused_changed
        && !episodes_paused_changed
    {
        emby_db::repo::scrobble::update_sync_state(
            &app_state.db,
            user_id,
            provider.as_str(),
            binding_version,
            &json!(next_activities),
            &Value::Object(next_etags),
            Utc::now(),
            None,
        )
        .await?;
        scrobble_state.push_log(
            user_id,
            provider,
            "sync.import",
            true,
            "远端活动时间未变化，已跳过拉取",
        );
        return Ok(ImportSyncReport {
            skipped_unchanged: true,
            ..Default::default()
        });
    }

    let local_movies = if movies_watched_changed || movies_paused_changed {
        emby_db::repo::scrobble::list_syncable_movies(
            &app_state.db,
            user_id,
            &access.visible_library_ids,
            access.parental_rating_limit,
            access.policy_tags(),
            access.policy_inclusive(),
        )
        .await?
    } else {
        Vec::new()
    };

    let local_episodes = if episodes_watched_changed || episodes_paused_changed {
        emby_db::repo::scrobble::list_syncable_episodes(
            &app_state.db,
            user_id,
            &access.visible_library_ids,
            access.parental_rating_limit,
            access.policy_tags(),
            access.policy_inclusive(),
        )
        .await?
    } else {
        Vec::new()
    };

    let mut run = ImportRun {
        ctx,
        skip_unwatched_import: account.skip_unwatched_import,
        next_activities,
        next_etags,
        saved_etags: saved_etags_for_cond,
        watched_at_by_content_id: HashMap::new(),
        report: ImportSyncReport {
            skipped_unchanged: true,
            ..Default::default()
        },
    };
    let outcome = async {
        run.import_watched(
            &local_movies,
            &local_episodes,
            movies_watched_changed,
            episodes_watched_changed,
            remote_activities.as_ref(),
            cancel_rx.as_deref_mut(),
        )
        .await?;
        if movies_paused_changed {
            run.import_resume(
                "movies",
                remote_activities
                    .as_ref()
                    .and_then(|a| a.movies_paused_at.as_deref()),
                cancel_rx.as_deref_mut(),
                |items, watched| match_resume_movies(&local_movies, items, watched),
            )
            .await?;
        }
        if episodes_paused_changed {
            run.import_resume(
                "episodes",
                remote_activities
                    .as_ref()
                    .and_then(|a| a.episodes_paused_at.as_deref()),
                cancel_rx,
                |items, watched| match_resume_episodes(&local_episodes, items, watched),
            )
            .await?;
        }
        Ok::<_, ScrobbleClientError>(())
    }
    .await;

    let ImportRun {
        report,
        next_activities,
        next_etags,
        ..
    } = run;
    if report.movies_marked > 0
        || report.episodes_marked > 0
        || report.unmarked > 0
        || report.progress_updated > 0
    {
        app_state
            .media_cache
            .invalidate_user_media_read_cache(user_id)
            .await;
    }

    let error = match outcome {
        Err(err @ ScrobbleClientError::ReauthRequired(_))
        | Err(err @ ScrobbleClientError::StaleBinding)
        | Err(err @ ScrobbleClientError::AccountDisconnected) => return Err(err),
        Err(err) => Some(err),
        Ok(()) => None,
    };
    let message = error.as_ref().map(ToString::to_string);
    emby_db::repo::scrobble::update_sync_state(
        &app_state.db,
        user_id,
        provider.as_str(),
        binding_version,
        &json!(next_activities),
        &Value::Object(next_etags),
        Utc::now(),
        message.as_deref(),
    )
    .await?;
    if let Some((err, message)) = error.zip(message) {
        scrobble_state.push_log(user_id, provider, "sync.import", false, message);
        return Err(err);
    }

    let summary = if report.skipped_unchanged {
        "远端内容无变化（304 Not Modified）".into()
    } else {
        format!(
            "导入已看电影 {} / 剧集 {}，续播进度 {}，取消已看 {}",
            report.movies_marked, report.episodes_marked, report.progress_updated, report.unmarked
        )
    };
    scrobble_state.push_log(user_id, provider, "sync.import", true, summary);
    Ok(report)
}

/// Only completed categories advance their cursors. Resume matching uses the
/// watched timestamps collected during this same import.
struct ImportRun<'a> {
    ctx: ScrobbleRequestContext<'a>,
    skip_unwatched_import: bool,
    next_activities: SavedActivities,
    next_etags: Map<String, Value>,
    saved_etags: Option<&'a Map<String, Value>>,
    watched_at_by_content_id: HashMap<i64, DateTime<Utc>>,
    report: ImportSyncReport,
}

struct WatchedCursor<'a> {
    section: &'static str,
    prefix: &'static str,
    activity: Option<&'a str>,
    etags: Option<Vec<(String, String)>>,
}

#[derive(Default)]
struct PendingWatched<'a> {
    cursors: Vec<WatchedCursor<'a>>,
    unwatched: Vec<RemoteUnwatchedUpdate>,
    incomplete: bool,
}

impl ImportRun<'_> {
    async fn import_watched(
        &mut self,
        local_movies: &[SyncableMovieRow],
        local_episodes: &[SyncableEpisodeRow],
        movies_watched_changed: bool,
        episodes_watched_changed: bool,
        remote_activities: Option<&LastActivitiesSnapshot>,
        mut cancel_rx: Option<&mut watch::Receiver<bool>>,
    ) -> Result<(), ScrobbleClientError> {
        let ctx = self.ctx;
        let scrobble_state = self.ctx.scrobble;
        let mut pending = PendingWatched::default();
        if movies_watched_changed {
            let fetched = scrobble_state
                .client
                .get_watched_movies(ctx, self.saved_etags, cancel_rx.as_deref_mut())
                .await?;
            let cursor = WatchedCursor {
                section: "movies",
                prefix: "/sync/watched/movies?",
                activity: remote_activities.and_then(|a| a.movies_watched_at.as_deref()),
                etags: None,
            };
            self.report.movies_marked = self
                .stage_watched(
                    fetched,
                    cursor,
                    &mut pending,
                    cancel_rx.as_deref(),
                    |items, reverse| match_watched_movies(local_movies, items, reverse),
                )
                .await?;
        }
        if episodes_watched_changed {
            let fetched = scrobble_state
                .client
                .get_watched_shows(ctx, self.saved_etags, cancel_rx.as_deref_mut())
                .await?;
            let cursor = WatchedCursor {
                section: "episodes",
                prefix: "/sync/watched/shows?",
                activity: remote_activities.and_then(|a| a.episodes_watched_at.as_deref()),
                etags: None,
            };
            self.report.episodes_marked = self
                .stage_watched(
                    fetched,
                    cursor,
                    &mut pending,
                    cancel_rx.as_deref(),
                    |items, reverse| match_watched_episodes(local_episodes, items, reverse),
                )
                .await?;
        }

        // Only a complete set of requested snapshots can establish absence.
        // Until the guarded UPDATE commits, neither cursor nor ETags are visible
        // to the error path that persists partially completed imports.
        if is_cancelled(cancel_rx.as_deref()) {
            return Err(ScrobbleClientError::Cancelled);
        }
        if pending.incomplete && !self.skip_unwatched_import {
            return Err(ScrobbleClientError::IncompleteSnapshot(
                "已看记录不完整或存在重复条目，已跳过取消已看".into(),
            ));
        }
        self.report.unmarked = emby_db::repo::scrobble::apply_remote_unwatched_batch(
            &ctx.state.db,
            ctx.user_id,
            ctx.provider.as_str(),
            ctx.expected_binding_version,
            &pending.unwatched,
        )
        .await?;
        for cursor in pending.cursors {
            self.publish_watched_cursor(cursor);
        }
        Ok(())
    }

    async fn stage_watched<'a, T>(
        &mut self,
        fetched: ConditionalFetch<WatchedSnapshot<T>>,
        mut cursor: WatchedCursor<'a>,
        pending: &mut PendingWatched<'a>,
        cancel_rx: Option<&watch::Receiver<bool>>,
        match_items: impl FnOnce(&[T], bool) -> WatchedChanges,
    ) -> Result<usize, ScrobbleClientError> {
        if is_cancelled(cancel_rx) {
            return Err(ScrobbleClientError::Cancelled);
        }
        let ConditionalFetch::Data { items, etags } = fetched else {
            self.publish_watched_cursor(cursor);
            return Ok(0);
        };
        self.report.skipped_unchanged = false;
        let reverse = !self.skip_unwatched_import;
        let changes = match_items(&items.records, reverse && items.complete);
        let count = emby_db::repo::scrobble::apply_remote_watched_batch(
            &self.ctx.state.db,
            self.ctx.user_id,
            self.ctx.provider.as_str(),
            self.ctx.expected_binding_version,
            &changes.watched,
        )
        .await?;
        for update in changes.watched {
            if let Some(ts) = update.watched_at {
                self.watched_at_by_content_id
                    .insert(update.expected_content_id, ts);
            }
        }
        if !items.complete {
            pending.incomplete = true;
            return Ok(count);
        }
        cursor.etags = Some(etags);
        if reverse {
            pending.unwatched.extend(changes.unwatched);
            pending.cursors.push(cursor);
        } else {
            self.publish_watched_cursor(cursor);
        }
        Ok(count)
    }

    fn publish_watched_cursor(&mut self, cursor: WatchedCursor<'_>) {
        if let Some(etags) = cursor.etags {
            replace_etags_for_prefix(&mut self.next_etags, cursor.prefix, etags);
        }
        set_saved_activity(
            &mut self.next_activities,
            cursor.section,
            "watched_at",
            cursor.activity,
        );
    }

    async fn import_resume(
        &mut self,
        category: &str,
        remote_ts: Option<&str>,
        mut cancel_rx: Option<&mut watch::Receiver<bool>>,
        match_items: impl FnOnce(
            &[RemotePlaybackItem],
            &HashMap<i64, DateTime<Utc>>,
        ) -> Vec<RemoteResumeUpdate>,
    ) -> Result<(), ScrobbleClientError> {
        let ctx = self.ctx;
        let fetched = ctx
            .scrobble
            .client
            .get_playback_items(ctx, category, self.saved_etags, cancel_rx.as_deref_mut())
            .await?;
        if is_cancelled(cancel_rx.as_deref()) {
            return Err(ScrobbleClientError::Cancelled);
        }
        if let ConditionalFetch::Data { items, etags } = fetched {
            self.report.skipped_unchanged = false;
            let updates = match_items(&items, &self.watched_at_by_content_id);
            self.report.progress_updated += emby_db::repo::scrobble::apply_remote_resume_batch(
                &ctx.state.db,
                ctx.user_id,
                ctx.provider.as_str(),
                ctx.expected_binding_version,
                &updates,
            )
            .await?;
            let prefix = format!("/sync/playback/{category}?");
            replace_etags_for_prefix(&mut self.next_etags, &prefix, etags);
        }
        set_saved_activity(&mut self.next_activities, category, "paused_at", remote_ts);
        Ok(())
    }
}

/// Exports missing local watched movies/episodes (and optional Trakt Collection)
/// to the remote provider via Diff + rate-limited 100-item chunks.
pub async fn export_user(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    user_id: Uuid,
    provider: ScrobbleProvider,
    mut cancel_rx: Option<&mut watch::Receiver<bool>>,
) -> Result<ExportSyncReport, ScrobbleClientError> {
    let _inflight = claim_sync(scrobble_state, user_id, provider)?;
    let account = load_enabled_account(app_state, user_id, provider).await?;
    let ctx = sync_request(app_state, scrobble_state, provider, &account);
    let binding_version = account.binding_version;

    let access = sync_access(ctx, &account).await?;
    if access.visible_library_ids.is_empty() {
        return Ok(ExportSyncReport::default());
    }

    let local_movies = emby_db::repo::scrobble::list_syncable_movies(
        &app_state.db,
        user_id,
        &access.visible_library_ids,
        access.parental_rating_limit,
        access.policy_tags(),
        access.policy_inclusive(),
    )
    .await?;
    let local_episodes = emby_db::repo::scrobble::list_syncable_episodes(
        &app_state.db,
        user_id,
        &access.visible_library_ids,
        access.parental_rating_limit,
        access.policy_tags(),
        access.policy_inclusive(),
    )
    .await?;

    // Fetch complete remote watched snapshots WITHOUT ETag so Diff is always
    // computed against full authoritative remote state.
    let remote_movies = unwrap_full_snapshot(
        scrobble_state
            .client
            .get_watched_movies(ctx, None, cancel_rx.as_deref_mut())
            .await?,
    )?;

    let remote_episodes = unwrap_full_snapshot(
        scrobble_state
            .client
            .get_watched_shows(ctx, None, cancel_rx.as_deref_mut())
            .await?,
    )?;

    let missing_movies = missing_movie_history(&local_movies, remote_movies);
    let missing_episodes = missing_episode_history(&local_episodes, remote_episodes);
    let mut report = ExportSyncReport::default();
    let chunks = build_history_payload_chunks(
        &missing_movies,
        &missing_episodes,
        true,
        PUSH_BATCH_CHUNK_SIZE,
    );
    for payload in chunks {
        if is_cancelled(cancel_rx.as_deref()) {
            return Err(ScrobbleClientError::Cancelled);
        }
        let counts = scrobble_state
            .client
            .sync_history(ctx, false, &payload, cancel_rx.as_deref_mut())
            .await?;
        report.movies_exported += counts.added_movies as usize;
        report.episodes_exported += counts.added_episodes as usize;
    }

    // Optional Trakt Collection sync (never executed for DuckLog).
    if provider.supports_collection() && account.sync_collection {
        let local_series = emby_db::repo::scrobble::list_syncable_series(
            &app_state.db,
            &access.visible_library_ids,
            access.parental_rating_limit,
            access.policy_tags(),
            access.policy_inclusive(),
        )
        .await?;
        let remote_col_movies = scrobble_state
            .client
            .get_collection_movies(ctx, cancel_rx.as_deref_mut())
            .await?;
        let remote_col_shows = scrobble_state
            .client
            .get_collection_shows(ctx, cancel_rx.as_deref_mut())
            .await?;

        let missing_candidates = select_missing_collection_movies(&local_movies, remote_col_movies);
        let missing_version_ids: Vec<i64> = missing_candidates
            .iter()
            .map(|(m, _)| m.version_id)
            .collect();
        let media_by_version = emby_db::repo::scrobble::get_movie_collection_media_by_versions(
            &app_state.db,
            &missing_version_ids,
        )
        .await?;
        let col_movies =
            build_missing_collection_movie_payloads(&missing_candidates, &media_by_version);
        let col_shows = missing_collection_items(
            local_series
                .iter()
                .map(|s| (&s.provider_ids, s.name.as_str(), s.production_year)),
            remote_col_shows,
        );

        for chunk in col_movies.chunks(PUSH_BATCH_CHUNK_SIZE) {
            if is_cancelled(cancel_rx.as_deref()) {
                return Err(ScrobbleClientError::Cancelled);
            }
            let counts = scrobble_state
                .client
                .sync_collection_add(ctx, &json!({ "movies": chunk }), cancel_rx.as_deref_mut())
                .await?;
            report.collection_exported += counts.added_movies as usize;
        }

        for chunk in col_shows.chunks(PUSH_BATCH_CHUNK_SIZE) {
            if is_cancelled(cancel_rx.as_deref()) {
                return Err(ScrobbleClientError::Cancelled);
            }
            let counts = scrobble_state
                .client
                .sync_collection_add(ctx, &json!({ "shows": chunk }), cancel_rx.as_deref_mut())
                .await?;
            let added = if counts.added_shows > 0 {
                counts.added_shows
            } else if counts.added_episodes > 0 {
                counts.added_episodes
            } else {
                chunk.len().saturating_sub(counts.not_found_shows as usize) as u64
            };
            report.collection_exported += added as usize;
        }
    }

    emby_db::repo::scrobble::update_sync_state(
        &app_state.db,
        user_id,
        provider.as_str(),
        binding_version,
        &account.last_activities,
        &account.last_etags,
        Utc::now(),
        None,
    )
    .await?;

    let summary = if provider.supports_collection() && account.sync_collection {
        format!(
            "导出已看电影 {} / 剧集 {}，片库 Collection {}",
            report.movies_exported, report.episodes_exported, report.collection_exported
        )
    } else {
        format!(
            "导出已看电影 {} / 剧集 {}",
            report.movies_exported, report.episodes_exported
        )
    };
    scrobble_state.push_log(user_id, provider, "sync.export", true, summary);
    Ok(report)
}

/// A retry belongs to the exact binding that observed the failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct LibraryAccount {
    user_id: Uuid,
    provider: ScrobbleProvider,
    binding_version: i64,
}

impl LibraryAccount {
    fn eligible(row: UserScrobbleAccountRow) -> Option<Self> {
        if !row.import_watched_enabled && !row.import_playback_progress {
            return None;
        }
        Some(Self {
            user_id: row.user_id,
            provider: ScrobbleProvider::parse(&row.provider)?,
            binding_version: row.binding_version,
        })
    }
}

/// Fresh events apply to all eligible accounts. Retries never widen their
/// scope, even if another account is enabled before the next debounce.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct LibrarySyncBatch {
    all: HashSet<i64>,
    scoped: HashMap<LibraryAccount, HashSet<i64>>,
    len: usize,
}

impl From<Vec<i64>> for LibrarySyncBatch {
    fn from(ids: Vec<i64>) -> Self {
        let mut batch = Self::default();
        batch.add(None, ids);
        batch
    }
}

impl LibrarySyncBatch {
    // Count every queued (scope, version) against one shared memory budget.
    const LIMIT: usize = 50_000;

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(super) fn is_full(&self) -> bool {
        self.len == Self::LIMIT
    }

    fn add(&mut self, account: Option<LibraryAccount>, ids: impl IntoIterator<Item = i64>) {
        for id in ids {
            if self.is_full() {
                warn!("Scrobble library sync queue full, dropping excess items");
                break;
            }
            let target = match account {
                None => &mut self.all,
                Some(key) => self.scoped.entry(key).or_default(),
            };
            if target.insert(id) {
                self.len += 1;
            }
        }
    }

    pub(super) fn merge(&mut self, batch: Self) {
        if self.is_empty() {
            *self = batch;
            return;
        }
        self.add(None, batch.all);
        for (account, ids) in batch.scoped {
            self.add(Some(account), ids);
        }
    }

    fn for_account(&self, account: LibraryAccount) -> Vec<i64> {
        match self.scoped.get(&account) {
            Some(ids) => self.all.union(ids).copied().collect(),
            None => self.all.iter().copied().collect(),
        }
    }
}

/// Pull only categories needed by newly identified versions. No incremental
/// cursors, conditional fetches or reverse unmarks. Return only unfinished work.
pub async fn import_newly_identified_items(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    batch: impl Into<LibrarySyncBatch>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<LibrarySyncBatch, ScrobbleClientError> {
    let batch = batch.into();
    if batch.is_empty() || is_cancelled(Some(shutdown_rx)) {
        return Ok(LibrarySyncBatch::default());
    }
    let accounts = emby_db::repo::scrobble::list_enabled_active(&app_state.db)
        .await
        .map(|rows| rows.into_iter().filter_map(LibraryAccount::eligible));
    import_for_accounts(
        scrobble_state,
        batch,
        accounts,
        shutdown_rx,
        &mut PostScrapeImporter {
            app: app_state,
            scrobble: scrobble_state,
        },
    )
    .await
}

// The dispatcher spawns the whole batch. Each account's future must be Send
// even while it borrows that account's pending IDs and the shutdown receiver.
trait LibraryImporter: Send {
    fn import(
        &mut self,
        account: LibraryAccount,
        pending: &mut Vec<i64>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> impl Future<Output = Result<(), ScrobbleClientError>> + Send;
}

struct PostScrapeImporter<'a> {
    app: &'a ScrobbleContext,
    scrobble: &'a ScrobbleState,
}

impl LibraryImporter for PostScrapeImporter<'_> {
    async fn import(
        &mut self,
        account: LibraryAccount,
        pending: &mut Vec<i64>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<(), ScrobbleClientError> {
        import_newly_identified_for_account(self.app, self.scrobble, account, pending, shutdown)
            .await
    }
}

async fn import_for_accounts(
    state: &ScrobbleState,
    batch: LibrarySyncBatch,
    accounts: DbResult<impl IntoIterator<Item = LibraryAccount>>,
    shutdown_rx: &mut watch::Receiver<bool>,
    importer: &mut impl LibraryImporter,
) -> Result<LibrarySyncBatch, ScrobbleClientError> {
    let accounts = match accounts {
        Ok(accounts) => accounts,
        Err(error) if error.is_retryable_db_error() => {
            warn!(
                %error,
                sqlstate = error.sqlstate_code().as_deref(),
                "Transient failure loading scrobble accounts, retrying pending items"
            );
            return Ok(batch);
        }
        Err(error) => return Err(error.into()),
    };

    let mut retry = LibrarySyncBatch::default();
    for account in accounts {
        import_for_single_account(state, &batch, account, &mut retry, shutdown_rx, importer)
            .await?;
    }
    Ok(retry)
}

async fn import_for_single_account(
    state: &ScrobbleState,
    batch: &LibrarySyncBatch,
    account: LibraryAccount,
    retry: &mut LibrarySyncBatch,
    shutdown_rx: &mut watch::Receiver<bool>,
    importer: &mut impl LibraryImporter,
) -> Result<(), ScrobbleClientError> {
    if is_cancelled(Some(shutdown_rx)) {
        return Err(ScrobbleClientError::Cancelled);
    }
    let mut pending = batch.for_account(account);
    if pending.is_empty() {
        return Ok(());
    }
    let LibraryAccount {
        user_id, provider, ..
    } = account;
    let Some(_inflight) = state.sync_inflight.try_claim((user_id, provider)) else {
        debug!(%user_id, %provider, "Deferring busy scrobble account until the next debounce");
        retry.add(Some(account), pending);
        return Ok(());
    };
    match importer.import(account, &mut pending, shutdown_rx).await {
        Ok(()) => {}
        Err(ScrobbleClientError::Cancelled) => return Err(ScrobbleClientError::Cancelled),
        Err(ScrobbleClientError::Database(error)) if error.is_retryable_db_error() => {
            warn!(
                %user_id, %provider, %error,
                sqlstate = error.sqlstate_code().as_deref(),
                count = pending.len(),
                "Retrying unfinished post-scrape items after transient database failure"
            );
            retry.add(Some(account), pending);
        }
        Err(ScrobbleClientError::Database(error)) => {
            warn!(
                %user_id, %provider, %error,
                sqlstate = error.sqlstate_code().as_deref(),
                "Permanent database failure in post-scrape sync, skipping account without retry"
            );
            state.push_log(
                user_id,
                provider,
                "sync.library_scan",
                false,
                "新入库自动同步遇到不可重试的数据库错误，已跳过本次同步",
            );
        }
        Err(error) => {
            warn!(%user_id, %provider, %error, "Post-scrape scrobble sync failed for account")
        }
    }
    Ok(())
}

async fn import_newly_identified_for_account(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    binding: LibraryAccount,
    version_ids: &mut Vec<i64>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), ScrobbleClientError> {
    let LibraryAccount {
        user_id,
        provider,
        binding_version,
    } = binding;
    let account = load_enabled_account(app_state, user_id, provider).await?;
    if account.binding_version != binding_version {
        return Err(ScrobbleClientError::StaleBinding);
    }
    if !account.import_watched_enabled && !account.import_playback_progress {
        return Ok(());
    }
    let ctx = sync_request(app_state, scrobble_state, provider, &account);
    let access = sync_access(ctx, &account).await?;
    if access.visible_library_ids.is_empty() {
        return Ok(());
    }

    let db = &app_state.db;
    let mut local_movies = emby_db::repo::scrobble::list_syncable_movies_by_versions(
        db,
        user_id,
        &access.visible_library_ids,
        access.parental_rating_limit,
        access.policy_tags(),
        access.policy_inclusive(),
        version_ids,
    )
    .await?;
    local_movies.retain(|m| !ExternalMediaIds::from_provider_ids_json(&m.provider_ids).is_empty());

    let mut local_episodes = emby_db::repo::scrobble::list_syncable_episodes_by_versions(
        db,
        user_id,
        &access.visible_library_ids,
        access.parental_rating_limit,
        access.policy_tags(),
        access.policy_inclusive(),
        version_ids,
    )
    .await?;
    local_episodes.retain(|ep| ResolvedEpisode::local(ep).is_some());

    // The queries resolve sibling versions to the primary ID and filter out
    // inaccessible items. From here on, retry only outstanding primary IDs.
    let mut movies: Vec<_> = local_movies.iter().map(|row| row.version_id).collect();
    let mut episodes: Vec<_> = local_episodes.iter().map(|row| row.version_id).collect();
    let mut movies_marked = 0;
    let mut episodes_marked = 0;
    let mut progress_updated = 0;
    let mut watched_at = HashMap::new();

    let outcome: Result<(), ScrobbleClientError> = async {
        if !movies.is_empty()
            && account.import_watched_enabled
            && let ConditionalFetch::Data { items, .. } = scrobble_state
                .client
                .get_watched_movies(ctx, None, Some(shutdown_rx))
                .await?
        {
            let changes = match_watched_movies(&local_movies, &items.records, false);
            movies_marked = apply_library_watched(
                db,
                binding,
                changes,
                &mut movies,
                account.import_playback_progress,
                &mut watched_at,
            )
            .await?;
        } else if !account.import_playback_progress {
            movies.clear();
        }

        if !episodes.is_empty()
            && account.import_watched_enabled
            && let ConditionalFetch::Data { items, .. } = scrobble_state
                .client
                .get_watched_shows(ctx, None, Some(shutdown_rx))
                .await?
        {
            let changes = match_watched_episodes(&local_episodes, &items.records, false);
            episodes_marked = apply_library_watched(
                db,
                binding,
                changes,
                &mut episodes,
                account.import_playback_progress,
                &mut watched_at,
            )
            .await?;
        }
        if !account.import_playback_progress {
            return Ok(());
        }

        if !movies.is_empty()
            && let ConditionalFetch::Data { items, .. } = scrobble_state
                .client
                .get_playback_items(ctx, "movies", None, Some(shutdown_rx))
                .await?
        {
            let updates = match_resume_movies(&local_movies, &items, &watched_at);
            progress_updated += apply_library_resume(db, binding, &updates, &mut movies).await?;
        } else {
            movies.clear();
        }

        if !episodes.is_empty()
            && let ConditionalFetch::Data { items, .. } = scrobble_state
                .client
                .get_playback_items(ctx, "episodes", None, Some(shutdown_rx))
                .await?
        {
            let updates = match_resume_episodes(&local_episodes, &items, &watched_at);
            progress_updated += apply_library_resume(db, binding, &updates, &mut episodes).await?;
        }
        Ok(())
    }
    .await;

    // Earlier writes commit independently. Invalidate them even when a later
    // category failed and will be retried separately.
    if movies_marked + episodes_marked + progress_updated > 0 {
        app_state
            .media_cache
            .invalidate_user_media_read_cache(user_id)
            .await;
        scrobble_state.push_log(
            user_id,
            provider,
            "sync.library_scan",
            outcome.is_ok(),
            format!(
                "新入库自动同步：已看电影 {movies_marked} / 剧集 {episodes_marked}，续播进度 {progress_updated}"
            ),
        );
    }
    if outcome.is_err() {
        *version_ids = movies;
        version_ids.extend(episodes);
    }
    outcome
}

// Each batch write is transactional. Once the final remote snapshot for a
// category has matched, only the IDs in the write can still need a retry.
async fn finish_library_items(
    pending: &mut Vec<i64>,
    matched: impl Iterator<Item = i64>,
    write: impl Future<Output = Result<usize, BindingWriteError>>,
) -> Result<usize, ScrobbleClientError> {
    match write.await {
        Ok(count) => {
            pending.clear();
            Ok(count)
        }
        Err(error) => {
            *pending = matched.collect();
            Err(error.into())
        }
    }
}

async fn apply_library_watched(
    db: &emby_db::PgPool,
    binding: LibraryAccount,
    changes: WatchedChanges,
    pending: &mut Vec<i64>,
    needs_progress: bool,
    watched_at: &mut HashMap<i64, DateTime<Utc>>,
) -> Result<usize, ScrobbleClientError> {
    let write = emby_db::repo::scrobble::apply_remote_watched_batch(
        db,
        binding.user_id,
        binding.provider.as_str(),
        binding.binding_version,
        &changes.watched,
    );
    if !needs_progress {
        let matched = changes.watched.iter().map(|update| update.version_id);
        return finish_library_items(pending, matched, write).await;
    }
    let count = write.await?;
    for update in changes.watched {
        if let Some(ts) = update.watched_at {
            watched_at.insert(update.expected_content_id, ts);
        }
    }
    Ok(count)
}

async fn apply_library_resume(
    db: &emby_db::PgPool,
    binding: LibraryAccount,
    updates: &[RemoteResumeUpdate],
    pending: &mut Vec<i64>,
) -> Result<usize, ScrobbleClientError> {
    let write = emby_db::repo::scrobble::apply_remote_resume_batch(
        db,
        binding.user_id,
        binding.provider.as_str(),
        binding.binding_version,
        updates,
    );
    finish_library_items(
        pending,
        updates.iter().map(|update| update.version_id),
        write,
    )
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncDirection {
    Import,
    Export,
}

pub async fn run_scheduled_provider_sync(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    provider: ScrobbleProvider,
    task_key: &str,
    sync_direction: SyncDirection,
    cancel_rx: &mut watch::Receiver<bool>,
) -> Result<(), String> {
    let accounts =
        emby_db::repo::scrobble::list_enabled_active_by_provider(&app_state.db, provider.as_str())
            .await
            .map_err(|e| e.to_string())?;
    let total = accounts.len();
    if total == 0 {
        return Ok(());
    }
    let direction = if sync_direction == SyncDirection::Export {
        "export"
    } else {
        "import"
    };
    let mut failures = Vec::new();
    for (idx, account) in accounts.into_iter().enumerate() {
        if *cancel_rx.borrow() {
            return Err("Cancelled".into());
        }
        let outcome = if sync_direction == SyncDirection::Export {
            export_user(
                app_state,
                scrobble_state,
                account.user_id,
                provider,
                Some(cancel_rx),
            )
            .await
            .map(|report| {
                info!(
                    user_id = %account.user_id,
                    %provider,
                    movies = report.movies_exported,
                    episodes = report.episodes_exported,
                    collection = report.collection_exported,
                    "Scheduled scrobble export completed for account"
                );
            })
        } else {
            import_user(
                app_state,
                scrobble_state,
                account.user_id,
                provider,
                false,
                Some(cancel_rx),
            )
            .await
            .map(|report| {
                info!(
                    user_id = %account.user_id,
                    %provider,
                    movies = report.movies_marked,
                    episodes = report.episodes_marked,
                    progress = report.progress_updated,
                    skipped = report.skipped_unchanged,
                    "Scheduled scrobble import completed for account"
                );
            })
        };
        match outcome {
            Ok(()) => {}
            Err(ScrobbleClientError::Cancelled) => return Err("Cancelled".into()),
            Err(err) => {
                warn!(
                    user_id = %account.user_id,
                    %provider,
                    direction,
                    error = %err,
                    "Scheduled scrobble {direction} failed for account"
                );
                failures.push(format!("{}({}): {}", account.user_id, provider, err));
            }
        }
        let progress = (((idx + 1) as f32) / (total as f32)) * 100.0;
        let _ = emby_db::repo::tasks::set_progress_by_key(&app_state.db, task_key, progress).await;
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

fn unwrap_full_snapshot<T>(
    fetched: ConditionalFetch<WatchedSnapshot<T>>,
) -> Result<Vec<T>, ScrobbleClientError> {
    match fetched {
        ConditionalFetch::Data { items, .. } if items.complete => Ok(items.records),
        _ => Err(ScrobbleClientError::IncompleteSnapshot(
            "导出对比需要完整的远端已看记录".into(),
        )),
    }
}

// ── Matching & Incremental Cursor Helpers ────────────────────

fn should_fetch_category(
    force_full: bool,
    remote_ts: Option<&str>,
    saved_ts: Option<&str>,
) -> bool {
    if force_full {
        return true;
    }
    match (remote_ts, saved_ts) {
        (Some(remote), Some(saved)) => remote != saved,
        _ => true,
    }
}

type SavedActivities = HashMap<String, HashMap<String, String>>;

fn invalid_cursor(field: &str) -> ScrobbleClientError {
    crate::AppError::InternalError(format!("Invalid persisted scrobble {field}")).into()
}

fn saved_activities(raw: &Value) -> Result<SavedActivities, ScrobbleClientError> {
    let activities = <SavedActivities as serde::Deserialize>::deserialize(raw)
        .map_err(|_| invalid_cursor("last_activities"))?;
    for (section, values) in &activities {
        if !matches!(section.as_str(), "movies" | "episodes")
            || values.iter().any(|(key, timestamp)| {
                !matches!(key.as_str(), "watched_at" | "paused_at") || timestamp.trim().is_empty()
            })
        {
            return Err(invalid_cursor("last_activities"));
        }
    }
    Ok(activities)
}

fn saved_etags(raw: &Value) -> Result<&Map<String, Value>, ScrobbleClientError> {
    let etags = raw
        .as_object()
        .ok_or_else(|| invalid_cursor("last_etags"))?;
    for (path, value) in etags {
        if path.trim().is_empty()
            || value.as_str().is_none_or(|tag| {
                tag.trim().is_empty() || reqwest::header::HeaderValue::from_str(tag).is_err()
            })
        {
            return Err(invalid_cursor("last_etags"));
        }
    }
    Ok(etags)
}

fn saved_activity<'a>(
    activities: &'a SavedActivities,
    section: &str,
    field: &str,
) -> Option<&'a str> {
    activities.get(section)?.get(field).map(String::as_str)
}

fn set_saved_activity(
    activities: &mut SavedActivities,
    section: &str,
    field: &str,
    value: Option<&str>,
) {
    if let Some(ts) = value.filter(|s| !s.is_empty()) {
        activities
            .entry(section.to_owned())
            .or_default()
            .insert(field.to_owned(), ts.to_owned());
    }
}

fn replace_etags_for_prefix(
    etags_map: &mut Map<String, Value>,
    prefix: &str,
    new_entries: Vec<(String, String)>,
) {
    etags_map.retain(|k, _| !k.starts_with(prefix));
    for (path, etag) in new_entries {
        etags_map.insert(path, json!(etag));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn damaged_cursors_never_get_replaced_by_a_fresh_sync() {
        let raw = json!({"movies": {"watched_at": "2026-12-21T03:00:00Z"}});
        assert_eq!(json!(saved_activities(&raw).unwrap()), raw);
        for invalid in [
            json!([]),
            json!({"movies":null}),
            json!({"movies":{"paused_at":true}}),
            json!({"shows":{}}),
            json!({"episodes":{"unknown":"opaque"}}),
        ] {
            assert!(saved_activities(&invalid).is_err());
        }
        for invalid in [
            json!(null),
            json!({"path":false}),
            json!({"path":"a\nb"}),
            json!({"path":""}),
        ] {
            assert!(saved_etags(&invalid).is_err());
        }
    }

    #[test]
    fn incremental_category_check_respects_force_full_and_activity_changes() {
        assert!(!should_fetch_category(
            false,
            Some("2026-01-01T00:00:00Z"),
            Some("2026-01-01T00:00:00Z")
        ));
        assert!(should_fetch_category(
            true,
            Some("2026-01-01T00:00:00Z"),
            Some("2026-01-01T00:00:00Z")
        ));
        assert!(should_fetch_category(
            false,
            Some("2026-01-02T00:00:00Z"),
            Some("2026-01-01T00:00:00Z")
        ));
        assert!(should_fetch_category(
            false,
            None,
            Some("2026-01-01T00:00:00Z")
        ));
    }

    fn account(id: u128) -> LibraryAccount {
        LibraryAccount {
            user_id: Uuid::from_u128(id),
            provider: ScrobbleProvider::Trakt,
            binding_version: 1,
        }
    }

    fn database_error(code: &str) -> emby_db::DbError {
        emby_db::DbError::test_sqlstate(code)
    }

    #[derive(Default)]
    struct RecordingImporter {
        calls: Vec<(LibraryAccount, Vec<i64>)>,
        failures: HashMap<LibraryAccount, ImportFailure>,
    }

    enum ImportFailure {
        Account(ScrobbleClientError),
        Episodes(BindingWriteError),
    }

    impl LibraryImporter for RecordingImporter {
        async fn import(
            &mut self,
            account: LibraryAccount,
            ids: &mut Vec<i64>,
            _shutdown: &mut watch::Receiver<bool>,
        ) -> Result<(), ScrobbleClientError> {
            ids.sort_unstable();
            self.calls.push((account, ids.clone()));
            match self.failures.remove(&account) {
                None => Ok(()),
                Some(ImportFailure::Account(error)) => Err(error),
                Some(ImportFailure::Episodes(error)) => {
                    // The movie committed. Only one of the two episodes matched.
                    let mut episodes = ids.split_off(1);
                    finish_library_items(ids, [10].into_iter(), std::future::ready(Ok(1))).await?;
                    let result = finish_library_items(
                        &mut episodes,
                        [20].into_iter(),
                        std::future::ready(Err(error)),
                    )
                    .await;
                    ids.extend(episodes);
                    result.map(|_| ())
                }
            }
        }
    }

    #[tokio::test]
    async fn post_scrape_retries_only_unfinished_account_items() -> Result<(), ScrobbleClientError>
    {
        let state = ScrobbleState::new();
        let (_tx, mut shutdown) = watch::channel(false);
        let (a, b) = (account(1), account(2));
        let mut importer = RecordingImporter::default();
        importer
            .failures
            .insert(b, ImportFailure::Episodes(database_error("40001").into()));
        let retry = import_for_accounts(
            &state,
            vec![10, 20, 30].into(),
            Ok([a, b]),
            &mut shutdown,
            &mut importer,
        )
        .await?;

        let done =
            import_for_accounts(&state, retry, Ok([a, b]), &mut shutdown, &mut importer).await?;
        assert!(done.is_empty());
        assert_eq!(
            importer.calls,
            [(a, vec![10, 20, 30]), (b, vec![10, 20, 30]), (b, vec![20])]
        );
        Ok(())
    }

    #[tokio::test]
    async fn post_scrape_logs_and_drops_permanent_account_errors() -> Result<(), ScrobbleClientError>
    {
        let state = ScrobbleState::new();
        let (_tx, mut shutdown) = watch::channel(false);
        let (a, b) = (account(1), account(2));
        let mut importer = RecordingImporter::default();
        importer
            .failures
            .insert(a, ImportFailure::Account(database_error("23514").into()));
        let retry = import_for_accounts(
            &state,
            vec![10].into(),
            Ok([a, b]),
            &mut shutdown,
            &mut importer,
        )
        .await?;
        assert_eq!(importer.calls, [(a, vec![10]), (b, vec![10])]);
        assert!(retry.is_empty());
        let logs = state.get_logs(a.user_id, a.provider);
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].action, "sync.library_scan");
        assert!(!logs[0].success);
        Ok(())
    }

    #[tokio::test]
    async fn post_scrape_retries_only_transient_load_errors() -> Result<(), ScrobbleClientError> {
        let state = ScrobbleState::new();
        let (_tx, mut shutdown) = watch::channel(false);
        let mut importer = RecordingImporter::default();
        let mut mixed = LibrarySyncBatch::from(vec![10]);
        mixed.add(Some(account(2)), [20]);
        for code in ["08006", "40003", "55P03"] {
            mixed = import_for_accounts(
                &state,
                mixed,
                Err::<Vec<LibraryAccount>, _>(database_error(code)),
                &mut shutdown,
                &mut importer,
            )
            .await?;
            assert_eq!(mixed.for_account(account(1)), [10]);
            let mut second = mixed.for_account(account(2));
            second.sort_unstable();
            assert_eq!(second, [10, 20]);
        }

        for code in ["42P01", "08P01", "53400", "57014", "57P04"] {
            let failed = import_for_accounts(
                &state,
                vec![10].into(),
                Err::<Vec<LibraryAccount>, _>(database_error(code)),
                &mut shutdown,
                &mut importer,
            )
            .await;
            assert!(matches!(failed, Err(ScrobbleClientError::Database(error))
                if error.sqlstate_code().as_deref() == Some(code)));
        }
        assert!(importer.calls.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn post_scrape_busy_retry_stays_with_its_binding() -> Result<(), ScrobbleClientError> {
        let state = ScrobbleState::new();
        let (_tx, mut shutdown) = watch::channel(false);
        let (a, b) = (account(1), account(2));
        let _held = claim_sync(&state, b.user_id, b.provider)?;
        let mut importer = RecordingImporter::default();
        let retry = import_for_accounts(
            &state,
            vec![10, 20].into(),
            Ok([a, b]),
            &mut shutdown,
            &mut importer,
        )
        .await?;
        assert_eq!(importer.calls, [(a, vec![10, 20])]);
        let mut pending = LibrarySyncBatch::from(vec![20, 30, 30]);
        pending.merge(retry);
        let rebound = LibraryAccount {
            binding_version: 2,
            ..b
        };
        for key in [
            a,
            rebound,
            LibraryAccount {
                provider: ScrobbleProvider::DuckLog,
                ..b
            },
        ] {
            let mut ids = pending.for_account(key);
            ids.sort_unstable();
            assert_eq!(ids, [20, 30]);
        }
        let mut ids = pending.for_account(b);
        ids.sort_unstable();
        assert_eq!(ids, [10, 20, 30]);
        Ok(())
    }

    #[test]
    fn post_scrape_pending_limit_is_shared_across_scopes() {
        let mut pending = LibrarySyncBatch::from(vec![0, 0]);
        pending.add(Some(account(1)), 1..=LibrarySyncBatch::LIMIT as i64);
        pending.merge(vec![-1].into());
        assert!(pending.is_full());
        assert_eq!(
            pending.for_account(account(1)).len(),
            LibrarySyncBatch::LIMIT
        );
        assert_eq!(pending.for_account(account(2)), [0]);
    }
}
