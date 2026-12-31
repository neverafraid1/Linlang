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
use super::client::{RemoteWatchedEpisode, RemoteWatchedMovie};
use chrono::{DateTime, Utc};
use emby_core::concurrency::InflightGuard;
use emby_core::concurrency::lock_unpoisoned;
use emby_db::DbResult;
use emby_db::models::UserScrobbleAccountRow;
use emby_db::repo::scrobble::{
    BindingWriteError, RemoteBatch, RemoteResumeUpdate, RemoteUnwatchedUpdate, SyncScope,
    SyncableEpisodeRow, SyncableMovieRow,
};
pub use emby_dto::admin::{
    ScrobbleExportReport as ExportSyncReport, ScrobbleImportReport as ImportSyncReport,
};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;
use tracing::{debug, info, warn};
use uuid::Uuid;

use super::history::build_history_payload_chunks;
use super::matching::*;
use super::provider::{ExternalMediaIds, ScrobbleProvider};
use super::state::ScrobbleState;
use crate::access::UserAccessContext;
use crate::scrobble::client::{
    ConditionalFetch, LastActivitiesSnapshot, ScrobbleClientError, ScrobbleRequestContext,
    WatchedSnapshot, is_cancelled, load_enabled_account,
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
        delivery_stop: None,
    }
}

// Manual and post-scrape imports must write under the binding that fetched the snapshot.
async fn apply_batch(
    ctx: ScrobbleRequestContext<'_>,
    batch: RemoteBatch<'_>,
) -> Result<usize, BindingWriteError> {
    emby_db::repo::scrobble::apply_remote_batch(
        &ctx.state.db,
        ctx.user_id,
        ctx.provider.as_str(),
        ctx.expected_binding_version,
        batch,
    )
    .await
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

fn should_diagnose(error: &ScrobbleClientError) -> bool {
    !matches!(
        error,
        ScrobbleClientError::ReauthRequired(_)
            | ScrobbleClientError::StaleBinding
            | ScrobbleClientError::AccountDisconnected
            | ScrobbleClientError::Cancelled
    )
}

struct ImportCursors {
    activities: Value,
    etags: Value,
}

async fn finalize_sync<T>(
    ctx: ScrobbleRequestContext<'_>,
    action: &str,
    partial: Option<ImportCursors>,
    outcome: Result<T, ScrobbleClientError>,
) -> Result<T, ScrobbleClientError> {
    if let Err(error) = &outcome
        && should_diagnose(error)
    {
        let message = emby_core::redaction::redact_log_text(&error.to_string()).into_owned();
        // A partial import commits only completed categories in the same
        // guarded write as its diagnostic. Exports never change cursors on error.
        let saved = if let Some(cursors) = partial {
            emby_db::repo::scrobble::update_sync_state(
                &ctx.state.db,
                ctx.user_id,
                ctx.provider.as_str(),
                ctx.expected_binding_version,
                &cursors.activities,
                &cursors.etags,
                Utc::now(),
                Some(&message),
            )
            .await
        } else {
            emby_db::repo::scrobble::record_error(
                &ctx.state.db,
                ctx.user_id,
                ctx.provider.as_str(),
                ctx.expected_binding_version,
                Some(&message),
            )
            .await
        };
        match saved {
            Ok(()) => ctx
                .scrobble
                .push_log(ctx.user_id, ctx.provider, action, false, message),
            Err(BindingWriteError::StaleBinding) => {
                debug!("Scrobble binding changed before diagnostic publication")
            }
            Err(BindingWriteError::Database(cause)) => {
                warn!(%cause, action, "Cannot persist scrobble failure")
            }
        }
    }
    outcome
}

#[derive(Default)]
struct LocalCatalog {
    movies: Option<Vec<SyncableMovieRow>>,
    episodes: Option<Vec<SyncableEpisodeRow>>,
}

impl LocalCatalog {
    async fn load(
        &mut self,
        ctx: ScrobbleRequestContext<'_>,
        access: &UserAccessContext,
        movies: bool,
        episodes: bool,
    ) -> Result<(), ScrobbleClientError> {
        if movies && self.movies.is_none() {
            self.movies = Some(
                emby_db::repo::scrobble::list_syncable_movies(
                    &ctx.state.db,
                    ctx.user_id,
                    &access.visible_library_ids,
                    access.visibility_policy(),
                    SyncScope::All,
                )
                .await?,
            );
        }
        if episodes && self.episodes.is_none() {
            self.episodes = Some(
                emby_db::repo::scrobble::list_syncable_episodes(
                    &ctx.state.db,
                    ctx.user_id,
                    &access.visible_library_ids,
                    access.visibility_policy(),
                    SyncScope::All,
                )
                .await?,
            );
        }
        Ok(())
    }
}

/// Imports watched states and resume progress for one `(user_id, provider)`.
pub async fn import_user(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    user_id: Uuid,
    provider: ScrobbleProvider,
    force_full: bool,
    cancel_rx: Option<&mut watch::Receiver<bool>>,
) -> Result<ImportSyncReport, ScrobbleClientError> {
    let _inflight = claim_sync(scrobble_state, user_id, provider)?;
    let account = load_enabled_account(app_state, user_id, provider).await?;
    let ctx = sync_request(app_state, scrobble_state, provider, &account);
    let mut partial = None;
    let result = import_bound(ctx, &account, force_full, cancel_rx, &mut partial).await;
    finalize_sync(ctx, "sync.import", partial, result).await
}

async fn import_bound(
    ctx: ScrobbleRequestContext<'_>,
    account: &UserScrobbleAccountRow,
    force_full: bool,
    mut cancel_rx: Option<&mut watch::Receiver<bool>>,
    partial: &mut Option<ImportCursors>,
) -> Result<ImportSyncReport, ScrobbleClientError> {
    let ScrobbleRequestContext {
        state: app_state,
        scrobble: scrobble_state,
        user_id,
        provider,
        ..
    } = ctx;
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

    let access = sync_access(ctx, account).await?;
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

    // Reverse unmarks compare this pre-fetch observation against the locked
    // row. A rewatch during either remote fetch must remain visible.
    let mut catalog = LocalCatalog::default();
    if !account.skip_unwatched_import {
        catalog
            .load(
                ctx,
                &access,
                movies_watched_changed,
                episodes_watched_changed,
            )
            .await?;
    }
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
            &mut catalog,
            &access,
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
                &mut catalog,
                &access,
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
                &mut catalog,
                &access,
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

    if let Err(error) = outcome {
        if should_diagnose(&error) {
            *partial = Some(ImportCursors {
                activities: json!(next_activities),
                etags: Value::Object(next_etags),
            });
        }
        return Err(error);
    }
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
        catalog: &mut LocalCatalog,
        access: &UserAccessContext,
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
            if matches!(&fetched, ConditionalFetch::Data {items,..} if !items.records.is_empty()) {
                catalog.load(ctx, access, true, false).await?;
            }
            let local_movies = catalog.movies.as_deref().unwrap_or_default();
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
            if matches!(&fetched, ConditionalFetch::Data {items,..} if !items.records.is_empty()) {
                catalog.load(ctx, access, false, true).await?;
            }
            let local_episodes = catalog.episodes.as_deref().unwrap_or_default();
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
        self.report.unmarked = apply_batch(ctx, RemoteBatch::Unwatched(&pending.unwatched)).await?;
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
        let count = apply_batch(self.ctx, RemoteBatch::Watched(&changes.watched)).await?;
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
        catalog: &mut LocalCatalog,
        access: &UserAccessContext,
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
            let movies = category == "movies";
            if !items.is_empty() {
                catalog.load(ctx, access, movies, !movies).await?;
            }
            if is_cancelled(cancel_rx.as_deref()) {
                return Err(ScrobbleClientError::Cancelled);
            }
            let updates = if movies {
                match_resume_movies(
                    catalog.movies.as_deref().unwrap_or_default(),
                    &items,
                    &self.watched_at_by_content_id,
                )
            } else {
                match_resume_episodes(
                    catalog.episodes.as_deref().unwrap_or_default(),
                    &items,
                    &self.watched_at_by_content_id,
                )
            };
            self.report.progress_updated += apply_batch(ctx, RemoteBatch::Resume(&updates)).await?;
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
    cancel_rx: Option<&mut watch::Receiver<bool>>,
) -> Result<ExportSyncReport, ScrobbleClientError> {
    let _inflight = claim_sync(scrobble_state, user_id, provider)?;
    let account = load_enabled_account(app_state, user_id, provider).await?;
    let ctx = sync_request(app_state, scrobble_state, provider, &account);
    let result = export_bound(ctx, &account, cancel_rx).await;
    finalize_sync(ctx, "sync.export", None, result).await
}

async fn export_bound(
    ctx: ScrobbleRequestContext<'_>,
    account: &UserScrobbleAccountRow,
    mut cancel_rx: Option<&mut watch::Receiver<bool>>,
) -> Result<ExportSyncReport, ScrobbleClientError> {
    let ScrobbleRequestContext {
        state: app_state,
        scrobble: scrobble_state,
        user_id,
        provider,
        ..
    } = ctx;
    let binding_version = account.binding_version;

    if is_cancelled(cancel_rx.as_deref()) {
        return Err(ScrobbleClientError::Cancelled);
    }
    let access = sync_access(ctx, account).await?;
    if access.visible_library_ids.is_empty() {
        return Ok(ExportSyncReport::default());
    }

    let sync_collection = provider.supports_collection() && account.sync_collection;
    let local_movies = emby_db::repo::scrobble::list_syncable_movies(
        &app_state.db,
        user_id,
        &access.visible_library_ids,
        access.visibility_policy(),
        if sync_collection {
            SyncScope::All
        } else {
            SyncScope::Watched
        },
    )
    .await?;
    let local_episodes = emby_db::repo::scrobble::list_syncable_episodes(
        &app_state.db,
        user_id,
        &access.visible_library_ids,
        access.visibility_policy(),
        SyncScope::Watched,
    )
    .await?;

    // Fetch complete remote watched snapshots WITHOUT ETag so Diff is always
    // computed against full authoritative remote state.
    let remote_movies = if local_movies.iter().any(|movie| movie.played) {
        unwrap_full_snapshot(
            scrobble_state
                .client
                .get_watched_movies(ctx, None, cancel_rx.as_deref_mut())
                .await?,
        )?
    } else {
        Vec::new()
    };

    let remote_episodes = if !local_episodes.is_empty() {
        unwrap_full_snapshot(
            scrobble_state
                .client
                .get_watched_shows(ctx, None, cancel_rx.as_deref_mut())
                .await?,
        )?
    } else {
        Vec::new()
    };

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
    if sync_collection {
        let local_series = emby_db::repo::scrobble::list_syncable_series(
            &app_state.db,
            &access.visible_library_ids,
            access.visibility_policy(),
        )
        .await?;
        let remote_col_movies = if !local_movies.is_empty() {
            scrobble_state
                .client
                .get_collection_movies(ctx, cancel_rx.as_deref_mut())
                .await?
        } else {
            Vec::new()
        };
        let remote_col_shows = if !local_series.is_empty() {
            scrobble_state
                .client
                .get_collection_shows(ctx, cancel_rx.as_deref_mut())
                .await?
        } else {
            Vec::new()
        };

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
            report.collection_exported += counts.added_series_or_episodes() as usize;
        }
    }

    if is_cancelled(cancel_rx.as_deref()) {
        return Err(ScrobbleClientError::Cancelled);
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
    fn from_binding((user_id, provider, binding_version): (Uuid, String, i64)) -> Option<Self> {
        Some(Self {
            user_id,
            provider: ScrobbleProvider::parse(&provider)?,
            binding_version,
        })
    }
}

// The dispatcher serializes scan batches. Coalesce events received during
// an outstanding fetch only. A later event always makes a fresh unconditional
// request. Cache raw remote facts only, never local access or match results.
struct ScanSnapshot<T> {
    finished: Instant,
    records: Arc<[T]>,
}

pub(super) struct ScanSnapshots<T>(Mutex<HashMap<LibraryAccount, ScanSnapshot<T>>>);

impl<T> Default for ScanSnapshots<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<T> ScanSnapshots<T> {
    const TTL: Duration = Duration::from_secs(30);
    fn lookup(&self, binding: LibraryAccount, received: Option<Instant>) -> Option<Arc<[T]>> {
        let received = received?;
        let cache = lock_unpoisoned(&self.0);
        let saved = cache.get(&binding)?;
        (saved.finished >= received && saved.finished.elapsed() < Self::TTL)
            .then(|| saved.records.clone())
    }

    fn publish(&self, binding: LibraryAccount, snapshot: WatchedSnapshot<T>, eligible: bool) {
        let mut cache = lock_unpoisoned(&self.0);
        cache.remove(&binding);
        if !eligible
            || !snapshot.complete
            || snapshot.records.is_empty()
            || snapshot.records.len() > 4096
        {
            return;
        }
        cache.retain(|_, v| v.finished.elapsed() < Self::TTL);
        if cache.len() >= 4
            && let Some(oldest) = cache
                .iter()
                .min_by_key(|(_, v)| v.finished)
                .map(|(key, _)| *key)
        {
            cache.remove(&oldest);
        }
        cache.insert(
            binding,
            ScanSnapshot {
                finished: Instant::now(),
                records: snapshot.records.into(),
            },
        );
    }

    async fn match_fresh(
        &self,
        binding: LibraryAccount,
        received: Option<Instant>,
        needed: usize,
        fetch: impl Future<Output = Result<ConditionalFetch<WatchedSnapshot<T>>, ScrobbleClientError>>,
        match_rows: impl Fn(&[T]) -> WatchedChanges,
        bounded: impl Fn(&T) -> bool,
    ) -> Result<WatchedChanges, ScrobbleClientError> {
        if let Some(records) = self.lookup(binding, received) {
            let matched = match_rows(&records);
            if matched.watched.len() == needed {
                return Ok(matched);
            }
        }
        let ConditionalFetch::Data { items, .. } = fetch.await? else {
            return Err(ScrobbleClientError::IncompleteSnapshot(
                "Unconditional backfill returned 304".into(),
            ));
        };
        let matched = match_rows(&items.records);
        let eligible = received.is_some() && items.records.iter().all(bounded);
        self.publish(binding, items, eligible);
        Ok(matched)
    }
}

fn bounded_remote_id(ids: &ExternalMediaIds) -> bool {
    ids.imdb.as_ref().is_none_or(|v| v.capacity() <= 128)
}

#[derive(Default)]
pub(super) struct LibrarySnapshots {
    movies: ScanSnapshots<RemoteWatchedMovie>,
    episodes: ScanSnapshots<RemoteWatchedEpisode>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Category {
    Movie,
    Episode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PendingItem {
    // Unresolved events can refer to a sibling of the primary version.
    target: Option<(Category, i64)>,
    watched: bool,
    resume: bool,
    watched_at: Option<DateTime<Utc>>,
}

impl PendingItem {
    const FRESH: Self = Self {
        target: None,
        watched: true,
        resume: true,
        watched_at: None,
    };

    fn merge(&mut self, other: Self) {
        if self.target != other.target {
            *self = Self::FRESH;
            return;
        }
        self.watched |= other.watched;
        self.resume |= other.resume;
        self.watched_at = self.watched_at.max(other.watched_at);
    }
}

type PendingItems = HashMap<i64, PendingItem>;

/// Fresh events apply to all eligible accounts. Retries never widen their
/// scope, even if another account is enabled before the next debounce.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct LibrarySyncBatch {
    latest_event: Option<Instant>,
    all: HashSet<i64>,
    libraries: HashMap<i64, i64>,
    scoped: HashMap<LibraryAccount, PendingItems>,
    len: usize,
}

impl From<Vec<i64>> for LibrarySyncBatch {
    fn from(ids: Vec<i64>) -> Self {
        let mut batch = Self::default();
        batch.add_fresh(ids);
        batch
    }
}

impl LibrarySyncBatch {
    pub(super) fn in_library(library: i64, ids: Vec<i64>) -> Self {
        let mut batch = Self::from(ids);
        batch.latest_event = Some(Instant::now());
        batch.libraries = batch.all.iter().map(|&id| (id, library)).collect();
        batch
    }

    fn retry(&mut self, account: LibraryAccount, pending: PendingItems, source: &Self) {
        for (id, work) in pending {
            if !self.add_scoped(account, id, work) {
                break;
            }
            if let Some(&library) = source.libraries.get(&id) {
                self.libraries.insert(id, library);
            }
        }
    }

    // One slot per binding/version, including its two independent operations.
    const LIMIT: usize = 50_000;

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(super) fn is_full(&self) -> bool {
        self.len == Self::LIMIT
    }

    fn add_fresh(&mut self, ids: impl IntoIterator<Item = i64>) {
        for id in ids {
            if self.is_full() {
                warn!("Scrobble library sync queue full, dropping excess items");
                break;
            }
            if self.all.insert(id) {
                self.len += 1;
            }
        }
    }

    fn add_scoped(&mut self, account: LibraryAccount, id: i64, work: PendingItem) -> bool {
        if let Some(existing) = self
            .scoped
            .get_mut(&account)
            .and_then(|items| items.get_mut(&id))
        {
            existing.merge(work);
        } else if self.is_full() {
            warn!("Scrobble library sync queue full, dropping excess items");
            return false;
        } else {
            self.scoped.entry(account).or_default().insert(id, work);
            self.len += 1;
        }
        true
    }

    pub(super) fn merge(&mut self, batch: Self) {
        if self.is_empty() {
            *self = batch;
            return;
        }
        self.latest_event = self.latest_event.max(batch.latest_event);
        for (id, lib) in batch.libraries {
            if self.is_full() {
                break;
            }
            self.libraries.insert(id, lib);
        }
        self.add_fresh(batch.all);
        for (account, items) in batch.scoped {
            for (id, work) in items {
                if !self.add_scoped(account, id, work) {
                    break;
                }
            }
        }
        if self.is_full() {
            let retained: HashSet<_> = self
                .all
                .iter()
                .chain(self.scoped.values().flat_map(HashMap::keys))
                .copied()
                .collect();
            self.libraries.retain(|id, _| retained.contains(id));
        }
    }

    fn for_account(&self, account: LibraryAccount) -> PendingItems {
        let mut pending = self.scoped.get(&account).cloned().unwrap_or_default();
        // A duplicate scan event can arrive while the previous batch is in
        // flight. Keep its completed phases for this binding only.
        for &id in &self.all {
            pending.entry(id).or_insert(PendingItem::FRESH);
        }
        pending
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
    let accounts = emby_db::repo::scrobble::library_import_bindings(&app_state.db)
        .await
        .map(|rows| rows.into_iter().filter_map(LibraryAccount::from_binding));
    let received = batch.latest_event;
    import_for_accounts(
        scrobble_state,
        batch,
        accounts,
        shutdown_rx,
        &mut PostScrapeImporter {
            received,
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
        pending: &mut PendingItems,
        libraries: &HashMap<i64, i64>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> impl Future<Output = Result<(), ScrobbleClientError>> + Send;
}

struct PostScrapeImporter<'a> {
    received: Option<Instant>,
    app: &'a ScrobbleContext,
    scrobble: &'a ScrobbleState,
}

impl LibraryImporter for PostScrapeImporter<'_> {
    async fn import(
        &mut self,
        account: LibraryAccount,
        pending: &mut PendingItems,
        libraries: &HashMap<i64, i64>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<(), ScrobbleClientError> {
        import_newly_identified_for_account(
            self.app,
            self.scrobble,
            account,
            pending,
            libraries,
            shutdown,
            self.received,
        )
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
        retry.retry(account, pending, batch);
        return Ok(());
    };
    match importer
        .import(account, &mut pending, &batch.libraries, shutdown_rx)
        .await
    {
        Ok(()) => {}
        Err(ScrobbleClientError::Cancelled) => return Err(ScrobbleClientError::Cancelled),
        Err(ScrobbleClientError::Database(error)) if error.is_retryable_db_error() => {
            warn!(
                %user_id, %provider, %error,
                sqlstate = error.sqlstate_code().as_deref(),
                count = pending.len(),
                "Retrying unfinished post-scrape items after transient database failure"
            );
            retry.retry(account, pending, batch);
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
    pending: &mut PendingItems,
    libraries: &HashMap<i64, i64>,
    shutdown_rx: &mut watch::Receiver<bool>,
    received: Option<Instant>,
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

    pending.retain(|id, _| {
        libraries
            .get(id)
            .is_none_or(|library| access.visible_library_ids.contains(library))
    });
    if pending.is_empty() {
        return Ok(());
    }
    let ids_for = |category| {
        pending
            .iter()
            .filter_map(|(&id, item)| {
                item.target
                    .is_none_or(|(kind, _)| kind == category)
                    .then_some(id)
            })
            .collect::<Vec<_>>()
    };
    let db = &app_state.db;
    let mut local_movies = emby_db::repo::scrobble::list_syncable_movies(
        db,
        user_id,
        &access.visible_library_ids,
        access.visibility_policy(),
        SyncScope::Versions(&ids_for(Category::Movie)),
    )
    .await?;
    local_movies.retain(|m| !ExternalMediaIds::from_provider_ids_json(&m.provider_ids).is_empty());

    let mut local_episodes = emby_db::repo::scrobble::list_syncable_episodes(
        db,
        user_id,
        &access.visible_library_ids,
        access.visibility_policy(),
        SyncScope::Versions(&ids_for(Category::Episode)),
    )
    .await?;
    local_episodes.retain(|ep| ResolvedEpisode::local(ep).is_some());

    // The queries resolve sibling versions to the primary ID and filter out
    // inaccessible items. From here on, retry only outstanding primary IDs.
    let targets = local_movies
        .iter()
        .map(|row| (row.version_id, Category::Movie, row.content_id))
        .chain(
            local_episodes
                .iter()
                .map(|row| (row.version_id, Category::Episode, row.content_id)),
        );
    resolve_pending(
        pending,
        targets,
        account.import_watched_enabled,
        account.import_playback_progress,
    );
    let mut movies = CategoryWork::new(pending, Category::Movie);
    let mut episodes = CategoryWork::new(pending, Category::Episode);
    let mut movies_marked = 0;
    let mut episodes_marked = 0;
    let mut progress_updated = 0;
    let outcome: Result<(), ScrobbleClientError> = async {
        if !movies.watched.is_empty() {
            let changes = scrobble_state
                .snapshots
                .movies
                .match_fresh(
                    binding,
                    received,
                    movies.watched.len(),
                    scrobble_state
                        .client
                        .get_watched_movies(ctx, None, Some(shutdown_rx)),
                    |records| {
                        movies.outstanding_matches(match_watched_movies(
                            &local_movies,
                            records,
                            false,
                        ))
                    },
                    |r| bounded_remote_id(&r.ids),
                )
                .await?;
            if is_cancelled(Some(shutdown_rx)) {
                return Err(ScrobbleClientError::Cancelled);
            }
            movies_marked = apply_library_watched(ctx, changes, &mut movies).await?;
        }

        if !episodes.watched.is_empty() {
            let changes = scrobble_state
                .snapshots
                .episodes
                .match_fresh(
                    binding,
                    received,
                    episodes.watched.len(),
                    scrobble_state
                        .client
                        .get_watched_shows(ctx, None, Some(shutdown_rx)),
                    |records| {
                        episodes.outstanding_matches(match_watched_episodes(
                            &local_episodes,
                            records,
                            false,
                        ))
                    },
                    |r| bounded_remote_id(&r.show_ids) && bounded_remote_id(&r.episode_ids),
                )
                .await?;
            if is_cancelled(Some(shutdown_rx)) {
                return Err(ScrobbleClientError::Cancelled);
            }
            episodes_marked = apply_library_watched(ctx, changes, &mut episodes).await?;
        }
        if !account.import_playback_progress {
            return Ok(());
        }

        if !movies.resume.is_empty()
            && let ConditionalFetch::Data { items, .. } = scrobble_state
                .client
                .get_playback_items(ctx, "movies", None, Some(shutdown_rx))
                .await?
        {
            let mut updates = match_resume_movies(&local_movies, &items, &movies.watched_at);
            updates.retain(|update| movies.resume.contains(&update.version_id));
            progress_updated += apply_library_resume(ctx, &updates, &mut movies.resume).await?;
        } else {
            movies.resume.clear();
        }

        if !episodes.resume.is_empty()
            && let ConditionalFetch::Data { items, .. } = scrobble_state
                .client
                .get_playback_items(ctx, "episodes", None, Some(shutdown_rx))
                .await?
        {
            let mut updates = match_resume_episodes(&local_episodes, &items, &episodes.watched_at);
            updates.retain(|update| episodes.resume.contains(&update.version_id));
            progress_updated += apply_library_resume(ctx, &updates, &mut episodes.resume).await?;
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
        movies.save(pending, Category::Movie);
        episodes.save(pending, Category::Episode);
    }
    outcome
}

fn resolve_pending(
    pending: &mut PendingItems,
    targets: impl Iterator<Item = (i64, Category, i64)>,
    watched: bool,
    resume: bool,
) {
    // Preserve progress across a change of primary version for the same content.
    let resolved: HashMap<_, _> = pending
        .values()
        .filter_map(|item| item.target.map(|key| (key, *item)))
        .collect();
    let mut next = PendingItems::new();
    for (id, kind, content) in targets {
        let key = (kind, content);
        // A fresh sibling can resolve to the same primary as a resume-only
        // retry, including when the primary has changed since the write.
        let mut work = resolved.get(&key).copied().unwrap_or(PendingItem::FRESH);
        work.target = Some(key);
        work.watched &= watched;
        work.resume &= resume;
        if work.watched || work.resume {
            next.insert(id, work);
        }
    }
    *pending = next;
}

#[derive(Default)]
struct CategoryWork {
    watched: HashSet<i64>,
    resume: HashSet<i64>,
    watched_at: HashMap<i64, DateTime<Utc>>,
}

impl CategoryWork {
    fn new(pending: &PendingItems, category: Category) -> Self {
        let mut work = Self::default();
        for (&id, item) in pending {
            let Some((_, content)) = item.target.filter(|(kind, _)| *kind == category) else {
                continue;
            };
            if item.watched {
                work.watched.insert(id);
            }
            if item.resume {
                work.resume.insert(id);
                if let Some(ts) = item.watched_at {
                    work.watched_at.insert(content, ts);
                }
            }
        }
        work
    }

    fn outstanding_matches(&self, mut changes: WatchedChanges) -> WatchedChanges {
        changes
            .watched
            .retain(|row| self.watched.contains(&row.version_id));
        changes
    }

    fn save(self, pending: &mut PendingItems, category: Category) {
        pending.retain(|id, item| {
            if let Some((kind, content)) = item.target
                && kind == category
            {
                item.watched = self.watched.contains(id);
                item.resume = self.resume.contains(id);
                item.watched_at = self.watched_at.get(&content).copied();
            }
            item.watched || item.resume
        });
    }
}

// Each batch write is transactional. Once the final remote snapshot for a
// category has matched, only the IDs in the write can still need a retry.
async fn finish_library_items(
    pending: &mut HashSet<i64>,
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
    ctx: ScrobbleRequestContext<'_>,
    changes: WatchedChanges,
    work: &mut CategoryWork,
) -> Result<usize, ScrobbleClientError> {
    let write = apply_batch(ctx, RemoteBatch::Watched(&changes.watched));
    let matched = changes.watched.iter().map(|update| update.version_id);
    let count = finish_library_items(&mut work.watched, matched, write).await?;
    for update in changes.watched {
        if let Some(ts) = update.watched_at {
            work.watched_at.insert(update.expected_content_id, ts);
        }
    }
    Ok(count)
}

async fn apply_library_resume(
    ctx: ScrobbleRequestContext<'_>,
    updates: &[RemoteResumeUpdate],
    pending: &mut HashSet<i64>,
) -> Result<usize, ScrobbleClientError> {
    let write = apply_batch(ctx, RemoteBatch::Resume(updates));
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
    let user_ids = emby_db::repo::scrobble::list_active_user_ids(&app_state.db, provider.as_str())
        .await
        .map_err(|e| e.to_string())?;
    let total = user_ids.len();
    if total == 0 {
        return Ok(());
    }
    let direction = if sync_direction == SyncDirection::Export {
        "export"
    } else {
        "import"
    };
    let mut failures = Vec::new();
    for (idx, user_id) in user_ids.into_iter().enumerate() {
        if *cancel_rx.borrow() {
            return Err("Cancelled".into());
        }
        let outcome = if sync_direction == SyncDirection::Export {
            export_user(
                app_state,
                scrobble_state,
                user_id,
                provider,
                Some(cancel_rx),
            )
            .await
            .map(|report| {
                info!(
                    %user_id,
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
                user_id,
                provider,
                false,
                Some(cancel_rx),
            )
            .await
            .map(|report| {
                info!(
                    %user_id,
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
                    %user_id,
                    %provider,
                    direction,
                    error = %err,
                    "Scheduled scrobble {direction} failed for account"
                );
                failures.push(format!("{user_id}({provider}): {err}"));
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
    fn damaged_cursors_never_get_replaced_by_a_fresh_sync() -> Result<(), ScrobbleClientError> {
        let raw = json!({"movies": {"watched_at": "2026-12-21T03:00:00Z"}});
        assert_eq!(json!(saved_activities(&raw)?), raw);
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
        Ok(())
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

    #[tokio::test(start_paused = true)]
    async fn only_complete_overlapping_scan_snapshots_can_supply_positive_matches() {
        let cache = ScanSnapshots::default();
        let before = Some(Instant::now());
        let key = account(1);
        let snapshot = |complete| WatchedSnapshot {
            records: vec![1_i64],
            complete,
        };
        cache.publish(key, snapshot(false), true);
        assert!(cache.lookup(key, before).is_none());
        cache.publish(key, snapshot(true), true);
        assert!(cache.lookup(key, before).is_some());
        assert!(
            cache
                .lookup(
                    LibraryAccount {
                        binding_version: key.binding_version + 1,
                        ..key
                    },
                    before
                )
                .is_none()
        );
        let missing = cache
            .match_fresh(
                key,
                before,
                1,
                async { Err(ScrobbleClientError::Cancelled) },
                |_| WatchedChanges::default(),
                |_| true,
            )
            .await;
        assert!(matches!(missing, Err(ScrobbleClientError::Cancelled)));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(cache.lookup(key, Some(Instant::now())).is_none());
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(cache.lookup(key, before).is_none());
    }

    fn database_error(code: &str) -> emby_db::DbError {
        emby_db::DbError::test_sqlstate(code)
    }

    #[derive(Default)]
    struct RecordingImporter {
        calls: Vec<(LibraryAccount, Vec<i64>)>,
        failures: HashMap<LibraryAccount, ImportFailure>,
        watched: Vec<i64>,
        resumed: Vec<i64>,
    }

    enum ImportFailure {
        Account(ScrobbleClientError),
        Episodes(BindingWriteError),
        Resume(Category, BindingWriteError),
    }

    impl LibraryImporter for RecordingImporter {
        async fn import(
            &mut self,
            account: LibraryAccount,
            pending: &mut PendingItems,
            _libraries: &HashMap<i64, i64>,
            _shutdown: &mut watch::Receiver<bool>,
        ) -> Result<(), ScrobbleClientError> {
            let mut ids: Vec<_> = pending.keys().copied().collect();
            ids.sort_unstable();
            self.calls.push((account, ids.clone()));
            let failure = self.failures.remove(&account);
            if let Some(ImportFailure::Account(error)) = failure {
                return Err(error);
            }
            let targets = ids.into_iter().map(|id| {
                let kind = if id == 10 {
                    Category::Movie
                } else {
                    Category::Episode
                };
                (id, kind, id)
            });
            resolve_pending(
                pending,
                targets,
                true,
                !matches!(failure, Some(ImportFailure::Episodes(_))),
            );
            let mut movies = CategoryWork::new(pending, Category::Movie);
            let mut episodes = CategoryWork::new(pending, Category::Episode);
            let (mut watched_error, mut resume_error) = match failure {
                Some(ImportFailure::Episodes(error)) => (Some(error), None),
                Some(ImportFailure::Resume(kind, error)) => (None, Some((kind, error))),
                _ => (None, None),
            };
            let result = async {
                for work in [&mut movies, &mut episodes] {
                    self.watched.extend(work.watched.iter().copied());
                    let write = if work.watched.contains(&20) {
                        watched_error.take().map_or(Ok(1), Err)
                    } else {
                        Ok(1)
                    };
                    // Only episode 20 matched the remote snapshot.
                    finish_library_items(
                        &mut work.watched,
                        [20].into_iter(),
                        std::future::ready(write),
                    )
                    .await?;
                }
                for (kind, work) in [
                    (Category::Movie, &mut movies),
                    (Category::Episode, &mut episodes),
                ] {
                    self.resumed.extend(work.resume.iter().copied());
                    let write = resume_error
                        .take_if(|(category, _)| *category == kind)
                        .map_or(Ok(1), |(_, error)| Err(error));
                    let matched = work.resume.clone();
                    finish_library_items(
                        &mut work.resume,
                        matched.into_iter(),
                        std::future::ready(write),
                    )
                    .await?;
                }
                Ok(())
            }
            .await;
            movies.save(pending, Category::Movie);
            episodes.save(pending, Category::Episode);
            result
        }
    }

    #[tokio::test]
    async fn failed_resume_never_requeues_committed_watched_writes()
    -> Result<(), ScrobbleClientError> {
        let state = ScrobbleState::new();
        let (_tx, mut shutdown) = watch::channel(false);
        let binding = account(1);
        for kind in [Category::Movie, Category::Episode] {
            let mut importer = RecordingImporter::default();
            importer.failures.insert(
                binding,
                ImportFailure::Resume(kind, database_error("40001").into()),
            );
            let retry = import_for_accounts(
                &state,
                vec![10, 20].into(),
                Ok([binding]),
                &mut shutdown,
                &mut importer,
            )
            .await?;
            let outstanding = retry.for_account(binding);
            assert!(
                outstanding
                    .values()
                    .all(|item| item.resume && !item.watched)
            );
            assert_eq!(outstanding.contains_key(&10), kind == Category::Movie);
            assert!(outstanding.contains_key(&20));
            let done =
                import_for_accounts(&state, retry, Ok([binding]), &mut shutdown, &mut importer)
                    .await?;
            assert!(done.is_empty());
            assert_eq!(importer.watched, [10, 20]);
            let expected = match kind {
                Category::Movie => [10, 10, 20],
                Category::Episode => [10, 20, 20],
            };
            assert_eq!(importer.resumed, expected);
        }
        Ok(())
    }

    #[test]
    fn resume_retry_retains_watched_time_when_the_primary_version_changes() {
        let binding = account(1);
        let batch = LibrarySyncBatch::from(vec![10]);
        let mut pending = batch.for_account(binding);
        resolve_pending(
            &mut pending,
            [(10, Category::Movie, 7)].into_iter(),
            true,
            true,
        );
        let stamp = Utc::now();
        let mut movies = CategoryWork::new(&pending, Category::Movie);
        movies.watched.clear();
        movies.watched_at.insert(7, stamp);
        movies.save(&mut pending, Category::Movie);
        let mut retries = LibrarySyncBatch::default();
        retries.retry(binding, pending, &batch);
        retries.merge(LibrarySyncBatch::in_library(1, vec![10, 11]));
        assert_eq!(retries.for_account(account(2))[&10], PendingItem::FRESH);
        let mut next = retries.for_account(binding);
        assert!(!next[&10].watched);
        resolve_pending(
            &mut next,
            [(11, Category::Movie, 7)].into_iter(),
            true,
            true,
        );
        let movies = CategoryWork::new(&next, Category::Movie);
        assert!(movies.watched.is_empty());
        assert!(movies.resume.contains(&11));
        assert_eq!(movies.watched_at.get(&7), Some(&stamp));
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
        mixed.add_scoped(account(2), 20, PendingItem::FRESH);
        for code in ["08006", "40003", "55P03"] {
            mixed = import_for_accounts(
                &state,
                mixed,
                Err::<Vec<LibraryAccount>, _>(database_error(code)),
                &mut shutdown,
                &mut importer,
            )
            .await?;
            assert_eq!(
                mixed
                    .for_account(account(1))
                    .into_keys()
                    .collect::<Vec<_>>(),
                [10]
            );
            let mut second = mixed
                .for_account(account(2))
                .into_keys()
                .collect::<Vec<_>>();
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
            let mut ids = pending.for_account(key).into_keys().collect::<Vec<_>>();
            ids.sort_unstable();
            assert_eq!(ids, [20, 30]);
        }
        let mut ids = pending.for_account(b).into_keys().collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, [10, 20, 30]);
        Ok(())
    }

    #[test]
    fn post_scrape_pending_limit_is_shared_across_scopes() {
        let mut pending = LibrarySyncBatch::from(vec![0, 0]);
        for id in 1..=LibrarySyncBatch::LIMIT as i64 {
            pending.add_scoped(account(1), id, PendingItem::FRESH);
        }
        pending.merge(vec![-1].into());
        assert!(pending.is_full());
        assert_eq!(
            pending.for_account(account(1)).len(),
            LibrarySyncBatch::LIMIT
        );
        assert_eq!(
            pending
                .for_account(account(2))
                .into_keys()
                .collect::<Vec<_>>(),
            [0]
        );
    }
}
