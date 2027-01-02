use super::probe::{cached_probe, context, has_video, incumbents, notification, spec_for, streams};
use super::{
    config::*,
    discovery::{eligibility, paths_to_scan},
    recovery::Winner,
    service::{CategoryTarget, Task},
    storage::{Stamp, Storage, name, text},
    *,
};
use emby_archive::{
    category::{CategoryInput, resolve_category},
    eligibility::FileEligibility,
    parser::{EpisodeMatch, MediaKindHint, ParsedMediaName, parse_media_name},
    scoring::{self, ArchiveDecision, DecisionReport},
    spec::PersistedArchiveSpec,
};
use emby_core::{
    episode_range::EpisodeSpan,
    library_options::{effective_library_options, physical_library_roots},
    media_info::ProbedMediaFields,
    webhook::{ArchiveWashNotification, WebhookEvent},
};
use emby_db::{
    models::{LibraryRow, MediaItemRow},
    repo::{
        archive::{self as db, JobPatch},
        items::archive::{self as catalog, IncumbentLookupQuery},
    },
};
use emby_scraping::pre_identify::{
    IdentifiedWork, PreIdentifyOutcome, PreIdentifyQuery, ProviderRegistry, pre_identify_media,
};
use serde_json::json;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::sync::watch;
use tracing::error;
use uuid::Uuid;

const REVIEW_DEBOUNCE_WINDOW: Duration = Duration::from_secs(60);
const CONTENDED_CLAIM_BACKOFF: Duration = Duration::from_millis(50);

async fn sleep_until_opt(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending::<()>().await,
    }
}

fn arm_review_flush_if_needed(
    pending: &Reviews,
    review_flush_at: &mut Option<tokio::time::Instant>,
) {
    if !pending.is_empty() && review_flush_at.is_none() {
        *review_flush_at = Some(tokio::time::Instant::now() + REVIEW_DEBOUNCE_WINDOW);
    }
}

impl ArchiveService {
    pub async fn dry_run_task(
        &self,
        task_id: Uuid,
        subpaths: &[String],
        limit: usize,
    ) -> AppResult<Vec<Value>> {
        let _lease = self.jobs.maintenance.admit()?;
        if !(1..=200).contains(&limit) || subpaths.len() > 200 {
            return Err(invalid("Dry-run limit must be 1..=200"));
        }
        let task = self.task(task_id).await?;
        let storage = self.storage();
        let explicit_subpaths = !subpaths.is_empty();
        let mut paths: Vec<(PathBuf, bool)> = paths_to_scan(&task, &storage, subpaths)
            .await?
            .into_iter()
            .map(|p| (p, explicit_subpaths))
            .collect();
        let mut results = Vec::new();
        while let Some((p, required)) = paths.pop() {
            let Some(stamp) = stat_dry_run_entry(&storage, &p, required).await? else {
                continue;
            };
            match eligibility(&task, &p, &stamp)? {
                FileEligibility::InsideDiscPackage => continue,
                FileEligibility::Ignored => {
                    if stamp.dir && !name(&p)?.eq_ignore_ascii_case("bdmv") {
                        paths.extend(
                            storage
                                .list(&p, false)
                                .await?
                                .into_iter()
                                .map(|child| (child, false)),
                        );
                    }
                    continue;
                }
                _ => {}
            }
            let result = Candidate {
                service: self,
                task: &task,
                storage: &storage,
                stamp: &stamp,
                job: None,
                manual: None,
            }
            .evaluate()
            .await?
            .patch;
            results.push(json!({
                "source_path": p,
                "decision": result.decision,
                "target_path": result.target_path,
                "score_report": result.score_report,
                "candidate_matches": result.candidate_matches
            }));
            if results.len() == limit {
                break;
            }
        }
        Ok(results)
    }

    pub(super) async fn writer_loop(&self, mut stop: watch::Receiver<bool>) {
        let mut pending = HashMap::new();
        let mut review_flush_at: Option<tokio::time::Instant> = None;
        let mut contended_retry_at: Option<tokio::time::Instant> = None;
        let mut has_deferred = false;
        let mut deferred_recheck_at: Option<tokio::time::Instant> = None;
        let mut recheck_due = true;
        let playback_ended = self.playback.subscribe_playback_ended();
        let stream_idle = self.streams.subscribe_stream_idle();
        self.runtime.wake.notify_one();

        while !*stop.borrow() {
            let pb = playback_ended.notified();
            let st = stream_idle.notified();
            let tc_arc = self
                .runtime
                .transcode_manager()
                .map(|tm| tm.subscribe_transcode_ended());
            tokio::pin!(pb, st);
            let tc_fut = async {
                match &tc_arc {
                    Some(n) => n.notified().await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::pin!(tc_fut);
            if recheck_due || has_deferred {
                pb.as_mut().enable();
                st.as_mut().enable();
                let _ = futures_util::poll!(&mut tc_fut);
            }
            if recheck_due {
                recheck_due = false;
                let (still_deferred, next_at) = self.recheck_deferred().await;
                has_deferred = still_deferred;
                deferred_recheck_at = next_at;
            }

            tokio::select! {
                biased;
                _ = stop.changed() => break,
                _ = self.runtime.deferred_wake.notified() => {
                    recheck_due = true;
                }
                _ = &mut pb, if has_deferred => {
                    recheck_due = true;
                }
                _ = &mut st, if has_deferred => {
                    recheck_due = true;
                }
                _ = &mut tc_fut, if has_deferred => {
                    recheck_due = true;
                }
                _ = sleep_until_opt(deferred_recheck_at) => {
                    deferred_recheck_at = None;
                    recheck_due = true;
                }
                _ = self.runtime.retention.notified() => {
                    if let Err(error) = self.sweep().await {
                        error!(%error, "Archive recycle sweep failed");
                    }
                }
                _ = sleep_until_opt(review_flush_at) => {
                    review_flush_at = None;
                    self.publish_reviews(&mut pending);
                }
                _ = self.runtime.wake.notified() => {
                    contended_retry_at = self.dispatch_next(&mut pending, &mut review_flush_at).await;
                }
                _ = sleep_until_opt(contended_retry_at) => {
                    contended_retry_at = self.dispatch_next(&mut pending, &mut review_flush_at).await;
                }
            }
        }
        self.publish_reviews(&mut pending);
    }

    async fn recheck_deferred(&self) -> (bool, Option<tokio::time::Instant>) {
        match self.resume_idle().await {
            Ok(outcome) => outcome,
            Err(error) => {
                error!(%error, "Archive playback recheck failed");
                (
                    true,
                    Some(tokio::time::Instant::now() + Duration::from_secs(5)),
                )
            }
        }
    }

    async fn dispatch_next(
        &self,
        pending: &mut Reviews,
        review_flush_at: &mut Option<tokio::time::Instant>,
    ) -> Option<tokio::time::Instant> {
        let result = self.run_next(pending).await;
        arm_review_flush_if_needed(pending, review_flush_at);
        match result {
            Ok(retry_at) => retry_at,
            Err(error) => {
                error!(%error, "Archive dispatch failed");
                Some(tokio::time::Instant::now() + Duration::from_secs(2))
            }
        }
    }

    async fn run_next(&self, pending: &mut Reviews) -> AppResult<Option<tokio::time::Instant>> {
        match db::claim_next_queued_job_outcome(&self.db).await? {
            db::ClaimArchiveJobOutcome::Empty => Ok(None),
            db::ClaimArchiveJobOutcome::Contended => {
                Ok(Some(tokio::time::Instant::now() + CONTENDED_CLAIM_BACKOFF))
            }
            db::ClaimArchiveJobOutcome::Claimed(job) => {
                self.runtime.bump_progress();
                self.runtime.wake.notify_one();
                // The dispatcher owns the lease through reconciliation and the final CAS.
                let mut lease = None;
                if let Err(error) = self.execute(&job, pending, &mut lease).await {
                    error!(job=%job.id,%error,"Archive execution failed");
                    self.settle_error(&job, &error, pending, lease.as_ref())
                        .await?;
                }
                Ok(None)
            }
        }
    }

    async fn execute(
        &self,
        job: &ArchiveJobRow,
        pending: &mut Reviews,
        lease: &mut Option<storage::Lease>,
    ) -> AppResult<()> {
        let task = self
            .task(job.task_id.ok_or_else(|| conflict("Missing task"))?)
            .await?;
        if !task.enabled {
            return self.transition(job, "queued", JobPatch::default()).await;
        }
        let storage = self.storage();
        let path = Path::new(&job.source_path);
        task.relative(path)?;
        let Some(stamp) = storage
            .stat(path)
            .await?
            .filter(|s| s.fp() == job.source_fingerprint)
        else {
            return self
                .transition(
                    job,
                    "failed_needs_review",
                    JobPatch {
                        error_message: Some(
                            "Staging file changed or disappeared after observation".into(),
                        ),
                        ..Default::default()
                    },
                )
                .await;
        };
        let manual: Option<ResolveRequest> = job
            .operation_plan
            .as_ref()
            .map(<ResolveRequest as serde::Deserialize>::deserialize)
            .transpose()
            .map_err(invalid)?;
        if let Some(req) = &manual {
            req.validate()?;
        }
        let manual_discard = manual
            .as_ref()
            .is_some_and(|r| r.action == ResolveAction::DiscardSource);
        let Evaluation { action, mut patch } = Candidate {
            service: self,
            task: &task,
            storage: &storage,
            stamp: &stamp,
            job: Some(job),
            manual,
        }
        .evaluate()
        .await?;
        storage.verify(path, &job.source_fingerprint).await?;

        let current_task = self
            .task(job.task_id.ok_or_else(|| conflict("Missing task"))?)
            .await?;
        if !current_task.enabled {
            return self.transition(job, "queued", JobPatch::default()).await;
        }
        if current_task.updated_at != task.updated_at {
            self.transition(job, "queued", JobPatch::default()).await?;
            self.runtime.wake.notify_one();
            return Ok(());
        }

        match action {
            Action::Skip => self.transition(job, "skipped", patch).await,
            Action::Confirm => {
                let reason = patch
                    .decision
                    .clone()
                    .ok_or_else(|| internal("Missing confirmation reason"))?;
                let library = patch
                    .target_library_id
                    .unwrap_or(current_task.default_library_id);
                self.transition(job, "needs_confirmation", patch).await?;
                review(pending, job, library, reason)
            }
            Action::Defer => self.transition(job, "deferred_in_use", patch).await,
            Action::Operate(op) => {
                if manual_discard && matches!(op, Operation::Reject { .. }) {
                    self.validate_paths(&current_task, &storage).await?;
                }
                self.operate(job, &current_task, &storage, &mut patch, op, lease)
                    .await
            }
        }
    }
    async fn settle_error(
        &self,
        job: &ArchiveJobRow,
        e: &AppError,
        pending: &mut Reviews,
        lease: Option<&storage::Lease>,
    ) -> AppResult<()> {
        // A lost commit response cannot authorize rollback or a second move.
        let Some(current) = db::get_job_for_settlement(&self.db, job.id).await? else {
            return Ok(());
        };
        if current.execution_id != job.execution_id {
            return Err(conflict("Lost archive owner"));
        }
        let patch = JobPatch {
            error_message: Some(e.to_string()),
            ..Default::default()
        };
        match current.status.as_str() {
            "evaluating" => {
                self.transition(&current, "needs_confirmation", patch)
                    .await?;
                if !should_notify_evaluation_error(current.decision.as_deref()) {
                    return Ok(());
                }
                let task = self
                    .task(current.task_id.ok_or_else(|| conflict("Missing task"))?)
                    .await?;
                review(
                    pending,
                    job,
                    task.default_library_id,
                    "evaluation_error".into(),
                )
            }
            "moving" => self.recover_operation(&current, lease).await,
            "disposing_old" | "rejecting_source" => {
                if current.status == "disposing_old"
                    && let Err(error) = self.reconcile_publication(&current).await
                {
                    return self.quarantine(&current, error).await;
                }
                self.transition(&current, "failed_needs_review", patch)
                    .await
            }
            _ => Ok(()),
        }
    }
    pub(super) fn is_version_in_use_in_memory(&self, id: i64) -> bool {
        self.playback
            .is_version_active_at(id, std::time::Instant::now())
            || self
                .streams
                .is_version_streaming_at(id, tokio::time::Instant::now())
            || self
                .runtime
                .transcode_manager()
                .is_some_and(|tm| tm.is_version_transcoding(id))
    }

    pub(super) async fn in_use(&self, id: i64) -> AppResult<bool> {
        Ok(self.is_version_in_use_in_memory(id)
            || catalog::is_version_actively_playing(&self.db, id).await?)
    }

    async fn version_in_use_recheck(&self, id: i64) -> AppResult<Option<Option<Duration>>> {
        let std_now = std::time::Instant::now();
        let tokio_now = tokio::time::Instant::now();
        let pb_rem = self.playback.version_active_remaining_at(id, std_now);
        let stream_active = self.streams.is_version_streaming_at(id, tokio_now);
        let stream_ttl_rem = self.streams.version_stream_remaining_at(id, tokio_now);
        let (transcode_active, transcode_live_proc) = match self.runtime.transcode_manager() {
            Some(tm) => {
                let active = tm.is_version_transcoding(id);
                let live_proc = active
                    && tm
                        .active_tasks
                        .iter()
                        .any(|entry| entry.value().item_id.trim().parse::<i64>() == Ok(id));
                (active, live_proc)
            }
            None => (false, false),
        };
        if pb_rem.is_none() && !stream_active && !transcode_active {
            if catalog::is_version_actively_playing(&self.db, id).await? {
                return Ok(Some(Some(Duration::from_secs(30))));
            }
            return Ok(None);
        }
        let has_open_permit = stream_active && stream_ttl_rem.is_none();
        if has_open_permit || transcode_live_proc {
            return Ok(Some(None));
        }
        let mut wait: Option<Duration> = None;
        for rem in [
            pb_rem,
            stream_ttl_rem,
            transcode_active.then_some(Duration::from_secs(30)),
        ]
        .into_iter()
        .flatten()
        {
            wait = Some(wait.map_or(rem, |cur| cur.max(rem)));
        }
        Ok(Some(Some(
            wait.unwrap_or(Duration::from_secs(1))
                .max(Duration::from_millis(10)),
        )))
    }

    async fn resume_idle(&self) -> AppResult<(bool, Option<tokio::time::Instant>)> {
        let mut cursor = None;
        let mut has_deferred = false;
        let mut earliest_recheck: Option<tokio::time::Instant> = None;
        loop {
            let page = db::list_deferred_in_use_jobs_after(&self.db, cursor, 200).await?;
            let page_len = page.len();
            if let Some(last) = page.last() {
                cursor = Some((last.created_at, last.id));
            }
            for job in page {
                let id = job
                    .target_version_id
                    .ok_or_else(|| conflict("Missing deferred version"))?;
                match self.version_in_use_recheck(id).await? {
                    None => {
                        self.transition(&job, "queued", JobPatch::default()).await?;
                        self.runtime.wake.notify_one();
                    }
                    Some(recheck_after) => {
                        has_deferred = true;
                        if let Some(wait) = recheck_after {
                            let at = tokio::time::Instant::now() + wait;
                            earliest_recheck = Some(earliest_recheck.map_or(at, |cur| cur.min(at)));
                        }
                    }
                }
            }
            if page_len < 200 {
                break;
            }
        }
        Ok((has_deferred, earliest_recheck))
    }
    fn publish_reviews(&self, pending: &mut Reviews) {
        for ((task_id, library_id, task_name), reasons) in pending.drain() {
            self.events
                .emit_webhook(WebhookEvent::ArchiveNeedsConfirmation {
                    task_id,
                    library_id,
                    task_name,
                    pending_count: reasons.values().sum(),
                    reason_counts: reasons.into_iter().collect(),
                });
        }
    }
}
fn should_notify_evaluation_error(decision: Option<&str>) -> bool {
    decision != Some("manual")
}

async fn stat_dry_run_entry(
    storage: &Storage,
    path: &Path,
    required: bool,
) -> AppResult<Option<Stamp>> {
    if required {
        storage.require(path).await.map(Some)
    } else {
        storage.stat(path).await
    }
}

fn handle_episode_overlap(
    manual: Option<&ResolveRequest>,
    patch: JobPatch,
) -> AppResult<Evaluation> {
    if manual.is_some() {
        return Err(conflict(
            "Episode span still partially overlaps existing library item; adjust episode coordinates or abandon",
        ));
    }
    Ok(Evaluation::new(
        Action::Confirm,
        "partial_episode_overlap",
        patch,
    ))
}

type Reviews = HashMap<(Uuid, i64, String), HashMap<String, usize>>;
fn review(
    pending: &mut Reviews,
    job: &ArchiveJobRow,
    library: i64,
    reason: String,
) -> AppResult<()> {
    let key = (
        job.task_id.ok_or_else(|| conflict("Missing task"))?,
        library,
        job.task_name_snapshot.clone(),
    );
    *pending.entry(key).or_default().entry(reason).or_default() += 1;
    Ok(())
}

pub(super) struct Placement {
    pub old: Option<MediaItemRow>,
    pub media: ProbedMediaFields,
    pub identity: IncumbentLookupQuery,
    pub spec: Value,
    pub summary: Option<ArchiveWashNotification>,
    pub work: IdentifiedWork,
    pub library: LibraryRow,
}
enum Action {
    Skip,
    Confirm,
    Defer,
    Operate(Operation),
}
pub(super) enum Operation {
    Reject {
        policy: DisposalPolicy,
        comparison: Option<(Winner, Vec<Stamp>)>,
    },
    Place(Box<Placement>, Vec<Stamp>),
}
struct Evaluation {
    action: Action,
    patch: JobPatch,
}
impl Evaluation {
    fn new(action: Action, reason: &str, mut patch: JobPatch) -> Self {
        patch.decision = Some(reason.into());
        Self { action, patch }
    }
    fn reject(
        reason: &str,
        policy: &SourceDisposalPolicy,
        patch: JobPatch,
        comparison: Option<(Winner, Vec<Stamp>)>,
    ) -> Self {
        let policy = match policy {
            SourceDisposalPolicy::KeepInPlace => return Self::new(Action::Skip, reason, patch),
            SourceDisposalPolicy::Delete => DisposalPolicy::Delete,
            SourceDisposalPolicy::RecycleDir {
                path,
                retention_days,
            } => DisposalPolicy::RecycleDir {
                path: path.clone(),
                retention_days: *retention_days,
            },
        };
        Self::new(
            Action::Operate(Operation::Reject { policy, comparison }),
            reason,
            patch,
        )
    }
}

async fn identified<T, F: Future<Output = AppResult<T>>>(
    outcome: PreIdentifyOutcome,
    policy: IdentityPolicy,
    proceed: impl FnOnce(IdentifiedWork) -> F,
) -> AppResult<Option<T>> {
    let work = match outcome {
        PreIdentifyOutcome::VerifiedProviderId(w) => w,
        PreIdentifyOutcome::UniqueStrongMatch(w) if policy == IdentityPolicy::UniqueStrongMatch => {
            w
        }
        _ => return Ok(None),
    };
    proceed(work).await.map(Some)
}

fn ids(work: &IdentifiedWork) -> Value {
    let mut ids = json!({});
    if let Some(id) = work.tmdb_id {
        ids["Tmdb"] = id.to_string().into()
    }
    if let Some(id) = work.tvdb_id {
        ids["Tvdb"] = id.to_string().into()
    }
    if let Some(id) = &work.imdb_id {
        ids["Imdb"] = id.clone().into()
    }
    ids
}
fn candidate(work: &IdentifiedWork) -> Value {
    json!({"title":work.title,"year":work.year,"provider_ids":ids(work),"original_title":work.original_title,"overview":work.overview,"backdrop_url":work.backdrop_url})
}
fn apply_override(parsed: &mut ParsedMediaName, req: &ResolveRequest) -> AppResult<()> {
    if let Some(ids) = &req.provider_ids {
        parsed.provider_ids = ids.clone();
        parsed.conflicting_provider_ids = false;
    }
    if req.media_type.as_deref() == Some("Movie") {
        parsed.kind_hint = MediaKindHint::Movie;
        parsed.episode = None;
    }
    if let (Some(season), Some(start)) = (req.season_number, req.episode_start) {
        parsed.episode = Some(EpisodeMatch {
            season,
            span: EpisodeSpan::new(start, req.episode_end),
        });
        parsed.kind_hint = MediaKindHint::Tv;
    }
    if req.media_type.as_deref() == Some("Episode") && parsed.episode.is_none() {
        return Err(invalid("Missing episode coordinates"));
    }
    Ok(())
}

struct Candidate<'a> {
    service: &'a ArchiveService,
    task: &'a Task,
    storage: &'a Storage,
    stamp: &'a Stamp,
    job: Option<&'a ArchiveJobRow>,
    manual: Option<ResolveRequest>,
}
impl Candidate<'_> {
    fn path(&self) -> &Path {
        Path::new(&self.stamp.source.source_path)
    }
    async fn evaluate(&self) -> AppResult<Evaluation> {
        match eligibility(self.task, self.path(), self.stamp)? {
            FileEligibility::Video => {}
            FileEligibility::DiscPackage => {
                if self.manual.is_some() {
                    return Err(conflict(
                        "Disc packages cannot be archived automatically; use Abandon",
                    ));
                }
                return Ok(Evaluation::new(
                    Action::Confirm,
                    "disc_package",
                    JobPatch::default(),
                ));
            }
            _ => {
                return Ok(Evaluation::new(
                    Action::Skip,
                    "ignored",
                    JobPatch::default(),
                ));
            }
        }
        if self
            .manual
            .as_ref()
            .is_some_and(|r| r.action == ResolveAction::DiscardSource)
        {
            let policy = &self.task.disposal.lower_quality_source_disposal;
            if matches!(policy, SourceDisposalPolicy::KeepInPlace) {
                return Err(invalid(
                    "Discard requires a configured disposal destination",
                ));
            }
            return Ok(Evaluation::reject(
                "discard_source",
                policy,
                JobPatch::default(),
                None,
            ));
        }
        let naming = self
            .service
            .load_naming_rule_config(self.task.naming_rule_id)
            .await?;
        let mut parsed = parse_media_name(
            self.task.relative(self.path())?,
            &naming.rewrite_rules,
            &naming.custom_release_groups,
        )
        .map_err(invalid)?;
        if let Some(req) = &self.manual {
            apply_override(&mut parsed, req)?;
        }
        let outcome = self.identify(&parsed).await?;
        let candidates = match &outcome {
            PreIdentifyOutcome::Ambiguous(items) => items.iter().map(candidate).collect(),
            PreIdentifyOutcome::UniqueStrongMatch(w) => vec![candidate(w)],
            _ => vec![],
        };
        let evaluation = identified(outcome, self.task.wash.identity_policy, |work| {
            self.assess(work, parsed, naming)
        })
        .await?;
        Ok(evaluation.unwrap_or_else(|| {
            Evaluation::new(
                Action::Confirm,
                "unidentified",
                JobPatch {
                    clear_probed_facts: true,
                    candidate_matches: Some(Value::Array(candidates)),
                    ..Default::default()
                },
            )
        }))
    }

    async fn identify(&self, parsed: &ParsedMediaName) -> AppResult<PreIdentifyOutcome> {
        if parsed.conflicting_provider_ids
            || (parsed.kind_hint == MediaKindHint::Tv && parsed.episode.is_none())
        {
            return Ok(PreIdentifyOutcome::Ambiguous(vec![]));
        }
        use emby_metadata::provider::MediaType;
        let kind = if parsed.episode.is_some() {
            MediaType::Series
        } else {
            MediaType::Movie
        };
        let mut query = PreIdentifyQuery::new(kind, &parsed.title);
        query.year = parsed.year;
        query.explicit_provider_ids = parsed.provider_ids.clone();
        #[cfg(feature = "test-support")]
        if let Some(tmdb) = self.service.test_tmdb.as_deref() {
            return pre_identify_media(
                &ProviderRegistry {
                    tmdb: Some(tmdb),
                    tvdb: None,
                },
                &query,
            )
            .await
            .map_err(internal);
        }
        let settings = self
            .service
            .settings
            .read()
            .await
            .scrape_settings(&self.service.providers);
        let (_, providers) = emby_scraping::resume::scan_providers(
            &settings,
            &json!({}),
            self.service.jobs.subscribe_job_shutdown(),
        )
        .map_err(internal)?;
        pre_identify_media(&ProviderRegistry::from(&providers), &query)
            .await
            .map_err(internal)
    }

    async fn assess(
        &self,
        work: IdentifiedWork,
        parsed: ParsedMediaName,
        naming: ArchiveNamingRuleConfig,
    ) -> AppResult<Evaluation> {
        let task = self.task;
        let tv = parsed.episode.is_some();
        let profile_id = if tv {
            task.tv_profile_id
        } else {
            task.movie_profile_id
        };
        let profile = if let Some(id) = profile_id {
            self.service.load_quality_profile_config(id).await?
        } else {
            ArchiveQualityProfileConfig::default()
        };
        let input = CategoryInput {
            genre_ids: work.genre_ids.clone(),
            original_language: work.original_language.clone(),
            origin_country: work.origin_countries.clone(),
        };
        let rules = if tv {
            &naming.categories.tv
        } else {
            &naming.categories.movie
        };
        let category =
            resolve_category(&input, rules).ok_or_else(|| invalid("Missing fallback category"))?;
        let target = task
            .targets
            .get(&category)
            .cloned()
            .unwrap_or_else(|| task.default_target());
        let libraries = self.service.validate_paths(task, self.storage).await?;
        let library = libraries
            .into_iter()
            .find(|l| l.id == target.library_id)
            .ok_or_else(|| invalid("Unknown target library"))?;
        let kind = library.r#type.to_ascii_lowercase();
        if kind != "mixed" && kind != if tv { "tvshows" } else { "movies" } {
            return Err(invalid("Incompatible target library"));
        }
        let mut patch = JobPatch {
            provider_ids: Some(ids(&work)),
            target_library_id: Some(library.id),
            media_type: Some(if tv { "Episode" } else { "Movie" }.into()),
            ..Default::default()
        };
        let identity = identity(&work, parsed.episode, &mut patch);
        if let Some(result) = self
            .before_probe(&naming, &parsed, &profile, &library, &identity, &patch)
            .await?
        {
            return Ok(result);
        }
        let media = self.incoming().await?;
        if media.size != Some(self.stamp.source.source_size) {
            return Err(conflict("Probed size does not match observed source"));
        }
        let mut tracks = streams(&media.media_streams)?;
        if !has_video(&tracks) {
            return Ok(Evaluation::new(Action::Confirm, "missing_video", patch));
        }
        let subtitles = self
            .service
            .owned_subtitles(
                self.storage,
                self.path(),
                None,
                task.filter.sync_sidecar_subtitles,
            )
            .await?;
        let paths: Vec<_> = subtitles
            .iter()
            .map(|s| PathBuf::from(&s.source.source_path))
            .collect();
        tracks.extend(streams(&Value::Array(super::probe::subtitle_streams(
            self.path(),
            &paths,
        )?))?);
        let incoming = spec_for(
            &parsed,
            self.path(),
            self.stamp.source.source_size,
            &tracks,
            None,
        )?;
        let lookup =
            catalog::find_incumbents_for_entity_or_episode(&self.service.db, library.id, &identity)
                .await?;
        if !lookup.overlapping_spans.is_empty() {
            return handle_episode_overlap(self.manual.as_ref(), patch);
        }
        let mut rows = lookup.exact_matches;
        for row in &mut rows {
            self.refill(row, &library).await?;
        }
        let old = incumbents(&rows, &parsed, &naming)?;
        let decision =
            scoring::evaluate_decision(&incoming, &old, &task.wash, &task.disposal, &profile);
        patch.score_report = Some(json(&decision)?);
        let report = report_of(&decision)?;
        patch.edition_bucket = Some(report.incoming.edition_bucket.clone());
        let replace = match choose(&decision, self.manual.as_ref(), &rows)? {
            Choice::Finish(action, why) => return Ok(Evaluation::new(action, why, patch)),
            Choice::Reject(why, policy, winner) => {
                let comparison = if let Some(id) = winner
                    && *policy != SourceDisposalPolicy::KeepInPlace
                {
                    let row = rows
                        .iter()
                        .find(|r| r.id == id)
                        .ok_or_else(|| conflict("Missing winning version"))?;
                    patch.target_version_id = Some(id);
                    patch.target_entity_id = Some(row.entity_id);
                    Some((Winner::capture(row, self.storage).await?, subtitles))
                } else {
                    None
                };
                return Ok(Evaluation::reject(why, policy, patch, comparison));
            }
            Choice::Place(id) => id,
        };
        patch.target_entity_id = rows.first().map(|row| row.entity_id);
        let mut summary = None;
        let mut incumbent = None;
        if let Some(id) = replace {
            let row = rows
                .iter()
                .find(|r| r.id == id)
                .ok_or_else(|| conflict("Target is not an exact incumbent"))?;
            let old = old
                .iter()
                .find(|c| c.version_id == id)
                .ok_or_else(|| conflict("Missing comparison"))?;
            patch.target_version_id = Some(id);
            patch.target_entity_id = Some(row.entity_id);
            if self.service.in_use(id).await? {
                return Ok(Evaluation::new(Action::Defer, "deferred_in_use", patch));
            }
            summary = Some(notification(&work, &library, report, &incoming, old)?);
            incumbent = Some(row.clone());
        }
        let ctx = context(&incoming, &work, category);
        let template = if tv {
            &naming.tv_template
        } else {
            &naming.movie_template
        };
        let Some(destination) = self.render(&library, &target, &ctx, template).await? else {
            return Ok(Evaluation::new(Action::Confirm, "name_collision", patch));
        };
        patch.target_path = Some(text(&destination)?.to_owned());
        let reason = if replace.is_some() {
            "wash_upgrade"
        } else if rows.is_empty() {
            "new_arrival"
        } else {
            "keep_multi_version"
        };
        let placement = Placement {
            old: incumbent,
            media,
            identity,
            spec: json(PersistedArchiveSpec::from(&incoming))?,
            summary,
            work,
            library,
        };
        Ok(Evaluation::new(
            Action::Operate(Operation::Place(Box::new(placement), subtitles)),
            reason,
            patch,
        ))
    }

    async fn before_probe(
        &self,
        naming: &ArchiveNamingRuleConfig,
        parsed: &ParsedMediaName,
        profile: &ArchiveQualityProfileConfig,
        library: &LibraryRow,
        identity: &IncumbentLookupQuery,
        patch: &JobPatch,
    ) -> AppResult<Option<Evaluation>> {
        let task = self.task;
        let before = spec_for(
            parsed,
            self.path(),
            self.stamp.source.source_size,
            &[],
            None,
        )?;
        let hard = scoring::hard_reject(&before, &profile.hard_reject_tags)
            .map_err(invalid)?
            .is_some();
        let early = hard || task.wash.wash_mode == WashMode::SkipExisting;
        let lookup = if early {
            Some(
                catalog::find_incumbents_for_entity_or_episode(
                    &self.service.db,
                    library.id,
                    identity,
                )
                .await?,
            )
        } else {
            None
        };
        if lookup
            .as_ref()
            .is_some_and(|l| !l.overlapping_spans.is_empty())
        {
            return handle_episode_overlap(self.manual.as_ref(), patch.clone()).map(Some);
        }
        let forced = self.manual.as_ref().is_some_and(|r| {
            matches!(
                r.action,
                ResolveAction::KeepMultiVersion | ResolveAction::WashReplace
            )
        });
        if hard && !forced {
            let mut patch = patch.clone();
            patch.score_report = Some(json(scoring::evaluate_decision(
                &before,
                &[],
                &task.wash,
                &task.disposal,
                profile,
            ))?);
            return Ok(Some(Evaluation::reject(
                "hard_reject",
                &task.disposal.hard_reject_source_disposal,
                patch,
                None,
            )));
        }
        if !forced && let Some(ref lookup) = lookup {
            let old = incumbents(&lookup.exact_matches, parsed, naming)?;
            match scoring::evaluate_decision(&before, &old, &task.wash, &task.disposal, profile) {
                d @ ArchiveDecision::SkipExisting { .. } => {
                    let mut patch = patch.clone();
                    patch.score_report = Some(json(d)?);
                    return Ok(Some(Evaluation::new(Action::Skip, "skip_existing", patch)));
                }
                ArchiveDecision::NeedsConfirmation {
                    reason: scoring::ConfirmationReason::MultipleIncumbents,
                    ..
                } => {
                    return Ok(Some(Evaluation::new(
                        Action::Confirm,
                        "multiple_incumbents",
                        patch.clone(),
                    )));
                }
                _ => {}
            }
        }
        Ok(None)
    }
    async fn render(
        &self,
        lib: &LibraryRow,
        target: &CategoryTarget,
        ctx: &template::TemplateContext,
        tpl: &TemplateSet,
    ) -> AppResult<Option<PathBuf>> {
        let mut collisions = vec![];
        let options = effective_library_options(&lib.options, &lib.r#type);
        let scan = emby_scanner::scanner::discovery_options(&options);
        let roots = physical_library_roots(&lib.paths).map_err(invalid)?;
        loop {
            let rendered = match template::render_target_path(
                ctx,
                tpl,
                &collisions,
                self.task.wash.same_name_policy,
            ) {
                Ok(r) => r,
                Err(template::TemplateError::SameNameCollision) => return Ok(None),
                Err(e) => return Err(invalid(e)),
            };
            let path = Path::new(&target.dest_root).join(&rendered.relative_path);
            if !roots.iter().any(|root| scan.covers_media_path(root, &path)) {
                return Err(invalid("Scanner excludes rendered target"));
            }
            if self.storage.stat(&path).await?.is_none()
                && !catalog::is_path_referenced_elsewhere(&self.service.db, None, text(&path)?)
                    .await?
            {
                return Ok(Some(path));
            }
            if collisions.len() >= 200 {
                return Ok(None);
            }
            collisions.push(rendered.relative_path);
        }
    }
    async fn incoming(&self) -> AppResult<ProbedMediaFields> {
        if let Some(saved) = self.job.and_then(|job| job.probed_facts.as_ref()) {
            return cached_probe(saved, self.stamp.fp(), self.path());
        }
        let result = self
            .service
            .probe(
                self.path(),
                vec![self.task.source().into()],
                self.stamp.source.source_size,
            )
            .await?;
        self.storage.verify(self.path(), self.stamp.fp()).await?;
        if let Some(job) = self.job {
            let facts = json!({"fingerprint":self.stamp.fp(),"source":result.source_info});
            self.service
                .transition(
                    job,
                    "evaluating",
                    JobPatch {
                        probed_facts: Some(facts),
                        ..Default::default()
                    },
                )
                .await?;
        }
        result.to_db_fields().map_err(internal)
    }
    async fn refill(&self, row: &mut MediaItemRow, lib: &LibraryRow) -> AppResult<()> {
        let p = Path::new(
            row.path
                .as_deref()
                .ok_or_else(|| invalid("Unmapped incumbent"))?,
        );
        if !storage::standalone_video(p) {
            return Err(invalid("Unsupported incumbent format"));
        }
        let missing = crate::indexing::source::media_info_requires_background_probe(
            &row.media_streams,
            row.strm_target(),
            false,
            false,
        );
        if !missing && has_video(&streams(&row.media_streams)?) {
            return Ok(());
        }
        let source = self.storage.require(p).await?;
        let result = self
            .service
            .probe(
                p,
                physical_library_roots(&lib.paths).map_err(invalid)?,
                source.source.source_size,
            )
            .await?;
        self.storage.verify(p, source.fp()).await?;
        if !has_video(&result.source_info.media_streams) {
            return Err(conflict("Incumbent video is unconfirmed"));
        }
        if self.job.is_some() && !result.persist(&self.service.db, row).await? {
            return Err(conflict("Incumbent changed during probe"));
        }
        // Project the same external tracks that probe persistence retains,
        // including during dry runs where the refreshed row is never written.
        let existing = row
            .media_streams
            .as_array()
            .ok_or_else(|| invalid("Invalid incumbent stream list"))?;
        row.media_streams = emby_db::repo::items::merge_external_subtitles(
            &json(result.source_info.media_streams)?,
            existing.clone(),
        );
        row.size = Some(source.source.source_size);
        Ok(())
    }
}

fn identity(
    work: &IdentifiedWork,
    episode: Option<EpisodeMatch>,
    patch: &mut JobPatch,
) -> IncumbentLookupQuery {
    if let Some(e) = episode {
        let start = e.span.start();
        let end = e.span.end().unwrap_or(start);
        patch.season_number = Some(e.season);
        patch.episode_start = Some(start);
        patch.episode_end = Some(end);
        IncumbentLookupQuery::Episode {
            series_provider_ids: ids(work),
            season_number: e.season,
            episode_start: start,
            episode_end: end,
        }
    } else {
        IncumbentLookupQuery::Movie {
            provider_ids: ids(work),
        }
    }
}

fn report_of(d: &ArchiveDecision) -> AppResult<&DecisionReport> {
    use ArchiveDecision::*;
    match d {
        InvalidConfig { error } => Err(invalid(error)),
        HardReject { report, .. }
        | NewArrival { report }
        | KeepMultiVersion { report }
        | NeedsConfirmation { report, .. }
        | SkipExisting { report }
        | WashUpgrade { report, .. }
        | SkipBelowMargin { report }
        | RejectLowerQuality { report, .. } => Ok(report),
    }
}
enum Choice<'a> {
    Finish(Action, &'static str),
    Reject(&'static str, &'a SourceDisposalPolicy, Option<i64>),
    Place(Option<i64>),
}
fn choose<'a>(
    decision: &'a ArchiveDecision,
    manual: Option<&ResolveRequest>,
    rows: &[MediaItemRow],
) -> AppResult<Choice<'a>> {
    use ArchiveDecision::*;
    use Choice::*;
    if let Some(req) = manual {
        match req.action {
            ResolveAction::KeepMultiVersion => return Ok(Place(None)),
            ResolveAction::WashReplace => {
                let target = req
                    .target_version_id
                    .or(match rows {
                        [one] => Some(one.id),
                        _ => None,
                    })
                    .ok_or_else(|| invalid("Specify one incumbent"))?;
                return Ok(Place(Some(target)));
            }
            _ => {}
        }
    }
    Ok(match decision {
        InvalidConfig { error } => return Err(invalid(error)),
        HardReject { disposal, .. } => Reject("hard_reject", disposal, None),
        RejectLowerQuality {
            disposal,
            version_id,
            ..
        } => Reject("reject_lower_quality", disposal, Some(*version_id)),
        NeedsConfirmation { .. } => Finish(Action::Confirm, "needs_confirmation"),
        SkipExisting { .. } => Finish(Action::Skip, "skip_existing"),
        SkipBelowMargin { .. } => Finish(Action::Skip, "skip_below_margin"),
        NewArrival { .. } | KeepMultiVersion { .. } => Place(None),
        WashUpgrade { version_id, .. } => Place(Some(*version_id)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn archive_idle_timers_stay_quiescent_until_armed_and_stream_transcode_block_wash()
    -> AppResult<()> {
        // 1. `sleep_until_opt(None)` and unarmed `arm_review_flush_if_needed` incur 0 wakeups.
        let mut flush_at = None;
        let mut pending = Reviews::new();
        arm_review_flush_if_needed(&pending, &mut flush_at);
        assert!(flush_at.is_none());
        let mut idle_wait = std::pin::pin!(sleep_until_opt(flush_at));
        tokio::time::advance(Duration::from_secs(86_400)).await;
        assert!(futures_util::poll!(&mut idle_wait).is_pending());

        // First review arms a one-shot 60s flush deadline.
        let start = tokio::time::Instant::now();
        pending
            .entry((Uuid::new_v4(), 1, "Task".into()))
            .or_default()
            .insert("unidentified".into(), 1);
        arm_review_flush_if_needed(&pending, &mut flush_at);
        assert_eq!(flush_at, Some(start + REVIEW_DEBOUNCE_WINDOW));

        // 2. Transport `StreamSlots` and `TranscodeManager` block `is_version_in_use_in_memory`.
        let state = crate::runtime::tests::test_state();
        let tm = std::sync::Arc::new(emby_media::transcode::TranscodeManager::new(
            &state.config.ffmpeg_path,
            &state.config.transcode_dir,
        ));
        let service = state.archive();
        service.attach_transcode_manager(tm.clone());
        assert!(!service.is_version_in_use_in_memory(77));

        let auth = crate::authentication::AuthenticatedUser {
            user_id: Uuid::new_v4(),
            user_name: None,
            is_admin: false,
            is_api_key: false,
            device_id: "tv".into(),
            client_name: None,
            token: "tok".into(),
            session_id: "sess-77".into(),
        };
        let mut permit = state
            .session_cache
            .streams
            .reserve(&auth, 0, 77, None)?
            .expect("revocation permit");
        assert!(permit.deliver());
        assert!(service.is_version_in_use_in_memory(77));
        drop(permit);
        assert!(!service.is_version_in_use_in_memory(77));
        Ok(())
    }

    #[tokio::test]
    async fn archive_runtime_only_playback_blocks_the_resolved_version() -> AppResult<()> {
        let state = crate::runtime::tests::test_state();
        let service = state.archive();
        let report = state.playback.admit_version(42).await;
        let mut wash = std::pin::pin!(service.playback.admit_version(42));
        assert!(futures_util::poll!(&mut wash).is_pending());
        state.playback.activate(
            "api-key",
            emby_playback::PlaybackRuntimeSnapshot {
                item_id: 10,
                resolved_item_id: 42,
                ..Default::default()
            },
        );
        drop(report);
        let _admission = wash.await;
        assert!(service.in_use(42).await?);
        let now = std::time::Instant::now();
        assert!(!service.playback.is_version_active_at(10, now));
        assert!(
            !service
                .playback
                .is_version_active_at(42, now + emby_playback::PLAYBACK_ACTIVE_RUNTIME_TTL)
        );
        state.playback.finish("api-key", 10, None);
        assert!(!service.playback.is_version_active_at(42, now));
        Ok(())
    }

    #[tokio::test]
    async fn archive_identity_gate_precedes_any_probe() -> AppResult<()> {
        let mut calls = 0;
        for outcome in [
            PreIdentifyOutcome::Ambiguous(vec![]),
            PreIdentifyOutcome::Missing,
        ] {
            let result = identified(outcome, IdentityPolicy::UniqueStrongMatch, |_| {
                calls += 1;
                std::future::ready(Ok(()))
            })
            .await?;
            assert!(result.is_none());
        }
        assert_eq!(calls, 0);
        Ok(())
    }

    #[tokio::test]
    async fn dry_run_stat_requires_explicit_subpaths_and_skips_missing_enumerated_files()
    -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = std::fs::canonicalize(tmp.path())?;
        let existing = root.join("film.mkv");
        let vanished = root.join("download.part");
        std::fs::write(&existing, b"video")?;

        let state = crate::runtime::tests::test_state();
        let storage = Storage::new(&state.indexing);

        assert!(
            stat_dry_run_entry(&storage, &existing, true)
                .await?
                .is_some()
        );
        assert!(
            stat_dry_run_entry(&storage, &existing, false)
                .await?
                .is_some()
        );
        assert!(matches!(
            stat_dry_run_entry(&storage, &vanished, true).await,
            Err(AppError::Conflict(_))
        ));
        assert!(
            stat_dry_run_entry(&storage, &vanished, false)
                .await?
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn manual_episode_overlap_errors_and_suppresses_repeat_notification() -> AppResult<()> {
        let automatic = handle_episode_overlap(None, JobPatch::default())?;
        assert!(matches!(automatic.action, Action::Confirm));
        assert_eq!(
            automatic.patch.decision.as_deref(),
            Some("partial_episode_overlap")
        );

        let manual = ResolveRequest {
            action: ResolveAction::Retry,
            target_version_id: None,
            provider_ids: None,
            media_type: Some("Episode".into()),
            season_number: Some(1),
            episode_start: Some(2),
            episode_end: Some(2),
        };
        let err = handle_episode_overlap(Some(&manual), JobPatch::default())
            .err()
            .expect("manual overlap must return conflict error");
        assert!(matches!(err, AppError::Conflict(_)));
        assert!(
            err.to_string()
                .contains("Episode span still partially overlaps")
        );

        assert!(!should_notify_evaluation_error(Some("manual")));
        assert!(should_notify_evaluation_error(None));
        assert!(should_notify_evaluation_error(Some("new_arrival")));
        Ok(())
    }
}
