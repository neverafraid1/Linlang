//! PG19 archive contracts. Each case owns its database, staging tree and workers.
//! Offline provider fixtures keep identification deterministic. Discovery,
//! validation, transactions, recovery, scanning and delivery use real services.

use crate::common::{self, TestApp};
use anyhow::{Context, Result, ensure};
use axum::{Json, Router, body::Bytes, http::StatusCode, routing::post};
use emby_api::routes::archive::ArchiveJobPage;
use emby_app::{
    archive::{ArchiveJobRow, ArchiveTaskConfig, ArchiveTaskRow, ResolveAction, ResolveRequest},
    indexing::{self, source::media_info_requires_background_probe},
    media_probe::parse_mediainfo_sidecar,
};
use emby_archive::{
    config::{
        ArchiveDisposalConfig, ArchiveFilterConfig, ArchiveNamingRuleConfig,
        ArchiveQualityProfileConfig, ArchiveWashConfig, TemplateSet,
    },
    parser::parse_media_name,
    scoring::{ArchiveDecision, ConfirmationReason, IncumbentCandidate, evaluate_decision},
    spec::{CanonicalMediaSpec, ContainerFactsInput, PersistedArchiveSpec, TriState, merge_spec},
    template::{TemplateContext, render_target_path},
};
use emby_core::{
    media_info::ProbedMediaFields,
    webhook::{ArchiveWashNotification, WebhookEvent},
};
use emby_db::{
    PgPool,
    models::MediaItemRow,
    repo::{
        archive::{self as jobs, JobPatch},
        items::{
            self,
            archive::{self as catalog, ArchiveWashCommitInput, IncumbentLookupQuery},
        },
        libraries, playstate,
    },
};
use emby_metadata::{
    MetadataError, ProviderResult,
    provider::{
        MediaType, MetadataProvider, MetadataResult, MetadataSearchQuery, MetadataSearchResult,
        RemoteImageResult, WorkProvider,
    },
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    fs,
    sync::{mpsc, watch},
    task::JoinHandle,
};
use uuid::Uuid;

const SECRET: &str = "archive-fixture";
const ORIGINAL: &[u8] = b"incumbent";
const UPGRADE: &[u8] = b"replacement UHD";
const MOVIE: &str = "Orbit {tmdb-421}.mkv";
const NEW: &str = "Orbit {tmdb-421}.2160p.Remux.mkv";

struct Case {
    app: TestApp,
    db: PgPool,
    task: ArchiveTaskRow,
    staging: PathBuf,
    library: PathBuf,
    recycle: PathBuf,
    events: mpsc::Receiver<WebhookEvent>,
    _tree: tempfile::TempDir,
}

async fn isolated<F: Future<Output = Result<()>> + Send + 'static>(
    run: impl FnOnce(Case) -> F + Send + 'static,
) {
    common::with_isolated_app(|app, db| async move {
        let result = async { run(Case::new(app, db).await?).await }.await;
        result.unwrap_or_else(|error| panic!("{error:#}"));
    })
    .await;
}

fn text(path: &Path) -> Result<String> {
    Ok(path.to_str().context("non UTF-8 fixture path")?.to_owned())
}

fn movie() -> IncumbentLookupQuery {
    IncumbentLookupQuery::Movie {
        provider_ids: json!({"Tmdb":"421"}),
    }
}

fn episode(start: i32) -> IncumbentLookupQuery {
    IncumbentLookupQuery::Episode {
        series_provider_ids: json!({"Tmdb":"422"}),
        season_number: 1,
        episode_start: start,
        episode_end: 2,
    }
}

fn media(path: &Path, height: i32, size: i64) -> Result<ProbedMediaFields> {
    let source = json!({"Container":"mkv","Size":size,"RunTimeTicks":50_000_000_000_i64,
        "MediaStreams":[{"Type":"Video","Index":0,"Codec":"hevc","Width":height*16/9,"Height":height}]});
    let probe = parse_mediainfo_sidecar(&serde_json::to_vec(&source)?, &text(path)?)
        .map_err(anyhow::Error::msg)?;
    Ok(probe.to_db_fields()?)
}

fn spec(filename: &str, height: Option<i32>) -> Result<CanonicalMediaSpec> {
    let parsed = parse_media_name(filename, &[], &[])?;
    let facts = ContainerFactsInput {
        filename: filename.into(),
        has_video_track: height.is_some(),
        video_format: height.map_or(TriState::Unknown, |h| TriState::Known(format!("{h}p"))),
        ..Default::default()
    };
    Ok(merge_spec(Some(&facts), &parsed, None))
}

fn profile() -> ArchiveQualityProfileConfig {
    // Isolate resolution from unrelated unknown tracks in these small fixtures.
    let mut profile = ArchiveQualityProfileConfig::default();
    for dim in &mut profile.dimensions {
        if dim.name != "video_format" {
            dim.weight = 0.0;
        }
    }
    profile.size_weight = 0.0;
    profile
}

fn decision(incoming: &str, height: i32, old: &MediaItemRow) -> Result<ArchiveDecision> {
    let incumbent = IncumbentCandidate {
        version_id: old.id,
        spec: spec(
            old.path.as_deref().context("missing incumbent")?,
            old.height,
        )?,
    };
    Ok(evaluate_decision(
        &spec(incoming, Some(height))?,
        &[incumbent],
        &ArchiveWashConfig::default(),
        &ArchiveDisposalConfig::recycle_dir("/recycle"),
        &profile(),
    ))
}

impl Case {
    async fn new(mut app: TestApp, db: PgPool) -> Result<Self> {
        let (tx, events) = mpsc::channel(16);
        app.state = app.state.with_webhook_sender(tx);
        let tree = tempfile::tempdir()?;
        let root = fs::canonicalize(tree.path()).await?;
        let staging = root.join("staging");
        let library = root.join("library");
        let recycle = root.join("recycle");
        for dir in [&staging, &library, &recycle] {
            fs::create_dir(dir).await?;
        }
        let library_id =
            libraries::insert(&db, "Cinema", "mixed", &json!([library]), &json!({})).await?;
        let service = app.state.archive();
        let rule = service
            .create_naming_rule(
                "Stable names",
                ArchiveNamingRuleConfig {
                    movie_template: TemplateSet {
                        directory: "{{title}}".into(),
                        filename: "{{title}}.{{ext}}".into(),
                    },
                    ..Default::default()
                },
            )
            .await?;
        let movie_profile = service.create_quality_profile("Movies", profile()).await?;
        let tv_profile = service.create_quality_profile("TV", profile()).await?;
        let filter = ArchiveFilterConfig {
            min_filesize_mb: 0,
            fallback_poll_enabled: false,
            stability_window_secs: 600,
            ..Default::default()
        };
        let config = ArchiveTaskConfig {
            name: "Orbit archive".into(),
            enabled: true,
            source_path: text(&staging)?,
            default_library_id: library_id,
            default_dest_root: text(&library)?,
            category_library_map: json!({}),
            naming_rule_id: rule.id,
            movie_profile_id: Some(movie_profile.id),
            tv_profile_id: Some(tv_profile.id),
            fallback_poll_enabled: filter.fallback_poll_enabled,
            fallback_poll_interval_secs: filter.fallback_poll_interval_secs.try_into()?,
            stability_window_secs: filter.stability_window_secs.try_into()?,
            filter_config: json!(filter),
            wash_config: json!(ArchiveWashConfig::default()),
            disposal_config: json!(ArchiveDisposalConfig::recycle_dir(&text(&recycle)?)),
        };
        let task = service.create_task(config, Some(SECRET)).await?;
        Ok(Self {
            app,
            db,
            task,
            staging,
            library,
            recycle,
            events,
            _tree: tree,
        })
    }

    fn library_id(&self) -> i64 {
        self.task.config.default_library_id
    }

    async fn job(&self, id: Uuid) -> Result<ArchiveJobRow> {
        jobs::get_job(&self.db, id)
            .await?
            .context("archive job disappeared")
    }

    async fn item(&self, id: i64) -> Result<MediaItemRow> {
        items::get_by_id(&self.db, id)
            .await?
            .context("catalog version disappeared")
    }

    async fn observe(&self, name: &str, bytes: &[u8]) -> Result<ArchiveJobRow> {
        fs::write(self.staging.join(name), bytes).await?;
        self.observe_existing(name).await
    }

    async fn observe_existing(&self, name: &str) -> Result<ArchiveJobRow> {
        let n = self
            .app
            .state
            .archive()
            .trigger_webhook_paths(self.task.id, SECRET, &[name.into()])
            .await?;
        ensure!(n == 1, "expected one discovery for {name}, got {n}");
        let id = sqlx::query_scalar(
            "SELECT id FROM archive_jobs WHERE source_path=$1 AND status='observing'",
        )
        .bind(text(&self.staging.join(name))?)
        .fetch_one(&self.db)
        .await?;
        self.job(id).await
    }

    // Move the business deadline into the past. Never advance Tokio's SQLx timers.
    async fn due(&self, id: Uuid) -> Result<chrono::DateTime<chrono::Utc>> {
        let at = sqlx::query_scalar(
            "UPDATE archive_jobs SET observe_after_at=now()
                 WHERE id=$1 AND status='observing' RETURNING observe_after_at",
        )
        .bind(id)
        .fetch_one(&self.db)
        .await?;
        self.app.state.archive().notify_observations_changed();
        Ok(at)
    }

    async fn claim(&self, name: &str, bytes: &[u8]) -> Result<ArchiveJobRow> {
        let job = self.observe(name, bytes).await?;
        let check = jobs::VerifiedObservation {
            id: job.id,
            source_fingerprint: job.source_fingerprint,
            observe_after_at: self.due(job.id).await?,
        };
        assert_eq!(jobs::promote_due_observations(&self.db, &[check]).await?, 1);
        let jobs::ClaimArchiveJobOutcome::Claimed(claimed) =
            jobs::claim_next_queued_job(&self.db).await?
        else {
            anyhow::bail!("missing claim");
        };
        let claimed = *claimed;
        assert_eq!(claimed.id, job.id);
        Ok(claimed)
    }

    async fn transition(&self, job: &ArchiveJobRow, next: &str, patch: JobPatch) -> Result<()> {
        ensure!(
            jobs::transition_job_cas(&self.db, job.id, owner(job)?, &job.status, next, patch)
                .await?,
            "lost {} -> {next} ownership",
            job.status
        );
        Ok(())
    }

    async fn wait_status(&self, id: Uuid, expected: &str) -> Result<ArchiveJobRow> {
        let mut progress = self.app.state.archive().subscribe_progress();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let _ = *progress.borrow_and_update();
            let row = self.job(id).await?;
            if row.status == expected {
                return Ok(row);
            }
            ensure!(
                matches!(
                    row.status.as_str(),
                    "observing"
                        | "queued"
                        | "evaluating"
                        | "deferred_in_use"
                        | "rejecting_source"
                        | "moving"
                        | "disposing_old"
                ) && tokio::time::Instant::now() < deadline,
                "expected {expected}, got {row:?}"
            );
            tokio::select! {
                changed = progress.changed() => {
                    changed.context("archive progress channel closed")?;
                }
                _ = tokio::time::sleep_until(deadline) => {
                    let latest = self.job(id).await?;
                    if latest.status == expected {
                        return Ok(latest);
                    }
                    anyhow::bail!("timed out waiting for {expected}, got {latest:?}");
                }
            }
        }
    }

    async fn stop(&self, worker: JoinHandle<()>) -> Result<()> {
        self.app.state.jobs.maintenance.stop_workers();
        worker.await?;
        self.app.state.jobs.maintenance.drain_leases().await;
        Ok(())
    }

    async fn arrival(
        &self,
        filename: &str,
        relative: &str,
        expected: Option<i64>,
    ) -> Result<MediaItemRow> {
        let job = self.claim(filename, ORIGINAL).await?;
        let target = self.library.join(relative);
        fs::create_dir_all(target.parent().context("missing library parent")?).await?;
        let path = text(&target)?;
        let mut row = common::empty_media_insert("Orbit".into(), "Movie", self.library_id());
        row.path = Some(path.clone());
        let (identity, hierarchy) = if let Some(span) = spec(filename, Some(1080))?.episode {
            let mut show = common::empty_media_insert("Orbit".into(), "Series", self.library_id());
            show.is_folder = true;
            show.is_synthetic = true;
            show.path = Some(text(&self.library.join("Orbit"))?);
            show.provider_ids = json!({"Tmdb":"422"});
            let mut season =
                common::empty_media_insert("Season 01".into(), "Season", self.library_id());
            season.is_folder = true;
            season.is_synthetic = true;
            season.path = Some(text(&self.library.join("Orbit/Season 01"))?);
            season.index_number = Some(span.season);
            row.item_type = "Episode".into();
            row.index_number = Some(span.span.start());
            row.index_number_end = span.span.end();
            row.parent_index_number = Some(span.season);
            (episode(span.span.start()), Some((show, season)))
        } else {
            row.provider_ids = json!({"Tmdb":"421"});
            (movie(), None)
        };
        let arrival = catalog::Arrival {
            identity,
            hierarchy,
            expected_entity: expected,
            row,
            media: media(Path::new(&job.source_path), 1080, job.source_size)?,
            archive_spec: json!(PersistedArchiveSpec::from(&spec(filename, Some(1080))?)),
        };
        self.transition(
            &job,
            "moving",
            JobPatch {
                target_library_id: Some(self.library_id()),
                target_path: Some(path.clone()),
                operation_plan: Some(json!({"files":[primary(&job,&target)]})),
                ..Default::default()
            },
        )
        .await?;
        fs::rename(&job.source_path, &target).await?;
        let tx = emby_db::begin_tx(&self.db).await?;
        let (version, entity, revision) = catalog::insert_arrival_in_tx(&tx, arrival).await?;
        ensure!(
            catalog::complete_arrival_job_in_tx(
                &tx,
                job.id,
                owner(&job)?,
                self.library_id(),
                entity,
                version,
                &path,
                revision
            )
            .await?
        );
        tx.commit().await?;
        let saved = self.job(job.id).await?;
        assert_eq!(saved.status, "completed");
        assert_eq!(saved.target_version_id, Some(version));
        self.item(version).await
    }

    async fn original(&self) -> Result<MediaItemRow> {
        self.arrival(MOVIE, "Orbit/Orbit.mkv", None).await
    }

    async fn rendered(&self, old: &MediaItemRow) -> Result<PathBuf> {
        let rule = self
            .app
            .state
            .archive()
            .get_naming_rule(self.task.config.naming_rule_id)
            .await?;
        let config: ArchiveNamingRuleConfig = serde_json::from_value(rule.config)?;
        let context = TemplateContext {
            title: old.name.clone(),
            ext: "mkv".into(),
            ..Default::default()
        };
        let existing = Path::new(old.path.as_deref().context("missing incumbent")?)
            .strip_prefix(&self.library)?;
        let rendered = render_target_path(
            &context,
            &config.movie_template,
            &[text(existing)?],
            ArchiveWashConfig::default().same_name_policy,
        )?;
        assert_eq!(rendered.disambiguator, Some(2));
        Ok(self.library.join(rendered.relative_path))
    }
}

fn owner(job: &ArchiveJobRow) -> Result<Uuid> {
    job.execution_id.context("no execution identity")
}

fn primary(job: &ArchiveJobRow, target: &Path) -> Value {
    json!({"role":"primary","src_path":job.source_path,"dst_path":target,
        "expected_size":job.source_size,"expected_fingerprint":job.source_fingerprint,"done":false})
}

// Freeze an interrupted operation in the persisted wire format consumed by
// recover_on_startup. Use the actual inode and mtime, including for sidecars.
async fn fingerprint(path: &Path) -> Result<(u64, String)> {
    let meta = fs::metadata(path).await?;
    let modified: chrono::DateTime<chrono::Utc> = meta.modified()?.into();
    Ok((
        meta.len(),
        format!(
            "local:{}:{}:{}:{}",
            meta.dev(),
            meta.ino(),
            meta.len(),
            modified.to_rfc3339()
        ),
    ))
}

impl Case {
    async fn prepare_wash(
        &self,
        old: &MediaItemRow,
        name: &str,
        target: &Path,
        identity: IncumbentLookupQuery,
    ) -> Result<ArchiveWashCommitInput> {
        let decision = decision(name, 2160, old)?;
        let ArchiveDecision::WashUpgrade {
            version_id,
            ref report,
            ..
        } = decision
        else {
            anyhow::bail!("unexpected decision {decision:?}");
        };
        assert_eq!(version_id, old.id);
        let job = self.claim(name, UPGRADE).await?;
        let owner = owner(&job)?;
        let source = Path::new(&job.source_path);
        let old_path = old.path.as_deref().context("incumbent path")?;
        let mut files = vec![primary(&job, target)];
        let mut fields = media(source, 2160, job.source_size)?;
        let sub = source.with_extension("zh.srt");
        if fs::try_exists(&sub).await? {
            let dest = target.with_extension("zh.srt");
            let (size, fp) = fingerprint(&sub).await?;
            files.push(json!({"role":"subtitle","src_path":sub,"dst_path":dest,
                "expected_size":size,"expected_fingerprint":fp,"done":false}));
            fields
                .media_streams
                .as_array_mut()
                .context("streams")?
                .push(json!({"Type":"Subtitle","Index":1,"IsExternal":true,"Path":dest,"Language":"zh"}));
        }
        let expires = chrono::Utc::now().timestamp() + 30 * 86400;
        let mut recycle_paths = vec![];
        for (role, src) in [
            ("incumbent", PathBuf::from(old_path)),
            (
                "incumbent_subtitle",
                Path::new(old_path).with_extension("zh.srt"),
            ),
        ] {
            if !fs::try_exists(&src).await? {
                continue;
            }
            let (size, fp) = fingerprint(&src).await?;
            let digest = hex::encode(Sha256::digest(&fp));
            let recycle = self
                .recycle
                .join(".linlang-archive")
                .join(self.task.id.to_string())
                .join(format!("{expires}_{owner}_{digest}"))
                .join(src.file_name().context("filename")?);
            recycle_paths.push(text(&recycle)?);
            files.push(json!({"role":role,"src_path":src,"dst_path":recycle,
                "expected_size":size,"expected_fingerprint":fp,"done":false}));
        }
        let summary = ArchiveWashNotification {
            title: old.name.clone().into(),
            library_name: "Cinema".into(),
            media_type: old.r#type.clone().into(),
            old_quality_label: "1080p WEB-DL".into(),
            new_quality_label: "2160p Remux".into(),
            old_score: report.incumbents[0].score.bounds.max_possible,
            new_score: report.incoming.bounds.min_possible,
            edition_bucket: Some(report.incoming.edition_bucket.clone().into()),
            ..Default::default()
        };
        let plan = json!({"execution_id":owner,"task_id":self.task.id,
            "backend":{"Local":fs::metadata(source).await?.dev()},"source_root":self.staging,
            "cleanup":true,"policy":self.task.config.disposal_config["replaced_old_disposal"],
            "expires_at":expires,"files":files,"version_id":old.id,
            "expected_content_revision":old.content_revision,"summary":summary});
        let input = ArchiveWashCommitInput {
            job_id: job.id,
            execution_id: owner,
            library_id: self.library_id(),
            target_entity_id: old.entity_id,
            target_version_id: old.id,
            expected_content_revision: old.content_revision,
            expected_path: old_path.into(),
            new_path: text(target)?,
            identity,
            media: fields,
            archive_spec: json!(PersistedArchiveSpec::from(&spec(name, Some(2160))?)),
            operation_plan: plan,
            recycle_paths,
        };
        self.transition(
            &job,
            "moving",
            JobPatch {
                operation_plan: Some(input.operation_plan.clone()),
                recycle_paths: Some(input.recycle_paths.clone()),
                decision: Some("wash_upgrade".into()),
                score_report: Some(json!(decision)),
                target_version_id: Some(old.id),
                target_entity_id: Some(old.entity_id),
                target_path: Some(input.new_path.clone()),
                target_library_id: Some(self.library_id()),
                ..Default::default()
            },
        )
        .await?;
        Ok(input)
    }

    async fn staged(&self, old: &MediaItemRow) -> Result<ArchiveWashCommitInput> {
        let target = self.rendered(old).await?;
        let input = self.prepare_wash(old, NEW, &target, movie()).await?;
        fs::rename(self.staging.join(NEW), target).await?;
        Ok(input)
    }

    async fn commit(&self, input: &ArchiveWashCommitInput) -> Result<()> {
        let revision = input.expected_content_revision + 1;
        let result = catalog::commit_archive_wash_tx(&self.db, input.clone()).await?;
        assert_eq!(
            result,
            catalog::ArchiveWashCommitOutcome::Committed {
                target_entity_id: input.target_entity_id,
                target_version_id: input.target_version_id,
                committed_content_revision: revision,
            }
        );
        let checkpoint = self.job(input.job_id).await?;
        assert_eq!(checkpoint.status, "disposing_old");
        assert_eq!(checkpoint.committed_content_revision, Some(revision));
        assert_eq!(checkpoint.target_version_id, Some(input.target_version_id));
        assert_eq!(fs::read(&input.expected_path).await?, ORIGINAL);
        Ok(())
    }

    async fn recover(&self, input: &ArchiveWashCommitInput) -> Result<()> {
        let service = self.app.state.archive();
        service.recover_on_startup().await?;
        let committed = self.job(input.job_id).await?;
        assert_eq!(
            committed.status, "completed",
            "{:?}",
            committed.error_message
        );
        assert_eq!(committed.recycle_paths, input.recycle_paths);
        assert_eq!(fs::read(&input.recycle_paths[0]).await?, ORIGINAL);
        assert!(!fs::try_exists(&input.expected_path).await?);
        assert_eq!(fs::read(&input.new_path).await?, UPGRADE);
        service.recover_on_startup().await?;
        assert_eq!(self.job(input.job_id).await?, committed);
        Ok(())
    }
}

async fn check_jobs_page(
    c: &Case,
    token: &str,
    id: Uuid,
    status: &str,
    count: usize,
) -> Result<()> {
    let response = c
        .app
        .get_auth("/Linlang/Archive/Jobs", token)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::OK, "{status}");
    let page: ArchiveJobPage = response.json().await?;
    assert_eq!(page.total_record_count, i64::try_from(page.items.len())?);
    let job = page
        .items
        .iter()
        .find(|j| j.id == id)
        .context("job omitted from history")?;
    assert_eq!(json!(job.status), status);
    assert_eq!(job.operations.len(), count);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PG19"]
async fn archive_jobs_decode_retry_resolution_and_operation_journals() {
    isolated(|c| async move {
        let (_, token, _) = c.app.create_and_login_user(&c.db, "admin", true).await;
        let service = c.app.state.archive();
        let retry = c.observe("Unstable.mkv", ORIGINAL).await?;
        for attempt in 1..=4 {
            let check = jobs::VerifiedObservation {
                id: retry.id,
                source_fingerprint: retry.source_fingerprint.clone(),
                observe_after_at: c.due(retry.id).await?,
            };
            let failure = if attempt == 4 {
                jobs::ObservationFailure::Review
            } else {
                jobs::ObservationFailure::Retry {
                    attempt,
                    delay_secs: 5,
                }
            };
            jobs::record_observation_failure(&c.db, &check, failure, "timed out").await?;
            if attempt == 1 {
                assert_eq!(
                    c.job(retry.id).await?.operation_plan,
                    Some(json!({"observation_retries":1}))
                );
                check_jobs_page(&c, &token, retry.id, "observing", 0).await?;
            }
        }
        let journal = Some(json!({"observation_retries":3}));
        assert_eq!(c.job(retry.id).await?.operation_plan, journal);
        check_jobs_page(&c, &token, retry.id, "failed_needs_review", 0).await?;
        service
            .resolve_job(
                retry.id,
                serde_json::from_value(json!({"action":"abandon"}))?,
            )
            .await?;
        assert_eq!(c.job(retry.id).await?.operation_plan, journal);
        check_jobs_page(&c, &token, retry.id, "skipped", 0).await?;

        let old = c.original().await?;
        let wash = c.staged(&old).await?;
        check_jobs_page(&c, &token, wash.job_id, "moving", 2).await?;
        c.commit(&wash).await?;
        check_jobs_page(&c, &token, wash.job_id, "disposing_old", 2).await?;
        c.recover(&wash).await?;
        check_jobs_page(&c, &token, wash.job_id, "completed", 2).await?;

        let manual = c.claim("Manual.mkv", UPGRADE).await?;
        c.transition(&manual, "needs_confirmation", JobPatch::default())
            .await?;
        let request: ResolveRequest = serde_json::from_value(json!({
            "action":"wash_replace","target_version_id":old.id
        }))?;
        service.resolve_job(manual.id, request.clone()).await?;
        check_jobs_page(&c, &token, manual.id, "queued", 0).await?;
        let jobs::ClaimArchiveJobOutcome::Claimed(claimed) =
            jobs::claim_next_queued_job(&c.db).await?
        else {
            anyhow::bail!("manual job");
        };
        let claimed = *claimed;
        assert_eq!(claimed.operation_plan, Some(json!(request)));
        c.transition(
            &claimed,
            "deferred_in_use",
            JobPatch {
                target_version_id: Some(old.id),
                ..Default::default()
            },
        )
        .await?;
        assert_eq!(c.job(manual.id).await?.operation_plan, Some(json!(request)));
        check_jobs_page(&c, &token, manual.id, "deferred_in_use", 0).await?;
        Ok(())
    })
    .await;
}

#[tokio::test]
#[ignore = "requires disposable PG19"]
async fn archive_same_name_disambiguation_and_tx_rollback_never_disposes_incumbent() {
    isolated(|c| async move {
        let old = c.original().await?;
        let sub = c.staging.join(NEW).with_extension("zh.srt");
        fs::write(&sub, b"new subtitle").await?;
        let input = c.staged(&old).await?;
        assert_eq!(
            Path::new(&input.new_path),
            c.library.join("Orbit/Orbit [2].mkv")
        );
        let moved = Path::new(&input.new_path).with_extension("zh.srt");
        fs::rename(&sub, &moved).await?;
        assert_eq!(fs::read(&input.expected_path).await?, ORIGINAL);
        assert_eq!(fs::read(&input.new_path).await?, UPGRADE);

        // Fire at COMMIT, after the revision and the disposal CAS both succeeded.
        sqlx::raw_sql(
            "CREATE FUNCTION fail_wash() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              IF EXISTS (SELECT FROM media_versions WHERE id=NEW.target_version_id
                 AND path=NEW.target_path AND content_revision=NEW.committed_content_revision) THEN
                RAISE EXCEPTION 'injected wash commit failure' USING ERRCODE='P1201';
              END IF;
              RETURN NEW;
            END $$;
            CREATE CONSTRAINT TRIGGER fail_wash AFTER UPDATE ON archive_jobs
              DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.status='disposing_old')
              EXECUTE FUNCTION fail_wash()",
        )
        .execute(&c.db)
        .await?;
        let error = catalog::commit_archive_wash_tx(&c.db, input.clone())
            .await
            .err()
            .context("fault not reached")?;
        assert_eq!(error.sqlstate_code().as_deref(), Some("P1201"));
        let job = c.job(input.job_id).await?;
        assert_eq!(job.status, "moving");
        assert_eq!(job.committed_content_revision, None);
        let unchanged = c.item(old.id).await?;
        assert_eq!(unchanged.path, old.path);
        assert_eq!(unchanged.content_revision, old.content_revision);
        c.app.state.archive().recover_on_startup().await?;
        let restored = c.job(job.id).await?;
        assert_eq!(restored.status, "failed_needs_review");
        assert_eq!(
            restored.error_message.as_deref(),
            Some("Uncommitted move restored to staging")
        );
        assert_eq!(fs::read(sub).await?, b"new subtitle");
        assert_eq!(fs::read(job.source_path).await?, UPGRADE);
        assert_eq!(fs::read(input.expected_path).await?, ORIGINAL);
        assert!(!fs::try_exists(input.new_path).await?);
        assert!(!fs::try_exists(&input.recycle_paths[0]).await?);
        assert!(c.events.is_empty());
        Ok(())
    })
    .await;
}

async fn preferences(db: &PgPool, user: Uuid, entity: i64) -> Result<Value> {
    Ok(sqlx::query_scalar(
        "SELECT jsonb_build_object('data',to_jsonb(d),'art',to_jsonb(i),
        'primary',e.primary_version_id,'locks',e.locked_fields) FROM user_item_data d
        JOIN media_entities e USING(content_id) JOIN images i ON i.entity_id=e.id
        WHERE d.user_id=$1 AND e.id=$2 AND i.image_type='Primary'",
    )
    .bind(user)
    .bind(entity)
    .fetch_one(db)
    .await?)
}

#[tokio::test]
#[ignore = "requires disposable PG19"]
async fn archive_single_version_wash_preserves_entity_version_id_userdata_and_locked_artwork() {
    isolated(|mut c| async move {
        let old = c.original().await?;
        let (user, _, _) = c.app.create_and_login_user(&c.db, "reader", false).await;
        common::set_artwork(&c.db, old.id, &[("Primary", "locked-poster")]).await;
        sqlx::query(r#"UPDATE media_entities SET locked_fields='["Images"]' WHERE id=$1"#)
            .bind(old.entity_id)
            .execute(&c.db)
            .await?;
        playstate::record_playback_progress(
            &c.db,
            user,
            old.id,
            10_000_000_000,
            Some(50_000_000_000),
            Some(false),
            chrono::Utc::now(),
        )
        .await?;
        sqlx::query("UPDATE user_item_data SET is_favorite=true WHERE user_id=$1")
            .bind(user)
            .execute(&c.db)
            .await?;
        sqlx::query(
            "UPDATE media_versions SET intro_start_ticks=1,intro_end_ticks=2,credits_start_ticks=3,
            chapters='[{}]' WHERE id=$1",
        )
        .bind(old.id)
        .execute(&c.db)
        .await?;
        let before = preferences(&c.db, user, old.entity_id).await?;
        assert_eq!(before["primary"], old.id);
        assert_eq!(before["data"]["resume_version_id"], old.id);
        assert_eq!(
            before["data"]["playback_position_ticks"],
            10_000_000_000_i64
        );
        assert_eq!(before["data"]["is_favorite"], true);
        assert_eq!(before["art"]["tag"], "locked-poster");
        assert_eq!(before["locks"], json!(["Images"]));
        let input = c.staged(&old).await?;
        c.commit(&input).await?;
        // A caller which lost the commit response still holds the old revision.
        let checkpoint = c.job(input.job_id).await?;
        assert!(matches!(
            catalog::commit_archive_wash_tx(&c.db, input.clone()).await,
            Err(emby_db::DbError::Conflict(_))
        ));
        assert_eq!(c.job(input.job_id).await?, checkpoint);
        c.recover(&input).await?;
        let new = c.item(old.id).await?;
        assert_eq!(
            (new.entity_id, new.content_id, new.presentation_id),
            (old.entity_id, old.content_id, old.presentation_id)
        );
        assert_eq!(new.content_revision, old.content_revision + 1);
        assert_eq!(new.height, Some(2160));
        assert_eq!(
            new.media_sources[0]["Id"],
            format!("mediasource_{}", old.id)
        );
        assert_eq!(new.media_sources[0]["Path"], input.new_path);
        assert_eq!(new.extra_data["archive_spec"], input.archive_spec);
        assert_eq!(new.chapters, json!([]));
        assert_eq!(
            (
                new.intro_start_ticks,
                new.intro_end_ticks,
                new.credits_start_ticks
            ),
            (None, None, None)
        );
        assert_eq!(preferences(&c.db, user, old.entity_id).await?, before);
        let WebhookEvent::ArchiveWashed {
            item_id, summary, ..
        } = c.events.try_recv()?
        else {
            anyhow::bail!("expected a wash")
        };
        assert_eq!(item_id, old.id);
        assert_eq!(summary.committed_content_revision, new.content_revision);
        assert!(c.events.is_empty());
        Ok(())
    })
    .await;
}

#[tokio::test]
#[ignore = "requires disposable PG19"]
async fn archive_edition_buckets_coexist_and_active_playback_defers_wash() {
    isolated(|c| async move {
        let best = c.original().await?;
        let imax = "Orbit {tmdb-421}.IMAX.Enhanced.mkv";
        let ArchiveDecision::KeepMultiVersion { report } = decision(imax, 1080, &best)? else {
            anyhow::bail!("IMAX must coexist");
        };
        assert_eq!(report.incoming.edition_bucket, "IMAX Enhanced");
        assert_eq!(report.incumbents[0].score.edition_bucket, "Best");
        let alt = c
            .arrival(imax, "Orbit/Orbit.IMAX.Enhanced.mkv", Some(best.entity_id))
            .await?;
        assert_ne!(alt.id, best.id);
        assert_eq!(
            (alt.entity_id, alt.content_id),
            (best.entity_id, best.content_id)
        );
        assert_eq!(alt.extra_data["archive_spec"]["edition"], "IMAX Enhanced");
        let primary: i64 =
            sqlx::query_scalar("SELECT primary_version_id FROM media_entities WHERE id=$1")
                .bind(best.entity_id)
                .fetch_one(&c.db)
                .await?;
        assert_eq!(primary, best.id);
        let input = c.staged(&best).await?;
        let (_, _, session) = c.app.create_and_login_user(&c.db, "player", false).await;
        playstate::commit_report(
            &c.db,
            playstate::ReportWrite {
                session_id: &session,
                item_id: best.id,
                now_playing: playstate::NowPlaying::Start {
                    position: Some(123),
                    capabilities: None,
                },
                previous: None,
                history: None,
                activity: None,
                tracks: None,
            },
        )
        .await?;
        sqlx::query("UPDATE sessions SET capabilities=$1 WHERE id=$2")
            .bind(json!({"LinlangSessionState": {
                "PlayerState": {"MediaSourceId": format!("mediasource_{}", best.id)}
            }}))
            .bind(&session)
            .execute(&c.db)
            .await?;
        assert!(catalog::is_version_actively_playing(&c.db, best.id).await?);
        assert!(!catalog::is_version_actively_playing(&c.db, alt.id).await?);
        let failed = catalog::commit_archive_wash_tx(&c.db, input.clone()).await;
        assert!(
            matches!(
                &failed,
                Ok(catalog::ArchiveWashCommitOutcome::ActivePlayback)
            ),
            "{failed:?}"
        );
        let moving = c.job(input.job_id).await?;
        assert_eq!(moving.status, "moving");
        // Crash after checkpointing the playback outcome but before restoring staging.
        let manual = json!({"action":"wash_replace", "target_version_id":best.id});
        let mut plan = input.operation_plan.clone();
        plan["defer_for_playback"] = true.into();
        plan["manual"] = manual.clone();
        let facts =
            json!({"fingerprint":moving.source_fingerprint, "source":input.media.media_sources[0]});
        c.transition(
            &moving,
            "moving",
            JobPatch {
                operation_plan: Some(plan),
                probed_facts: Some(facts.clone()),
                ..Default::default()
            },
        )
        .await?;
        c.app.state.archive().recover_on_startup().await?;
        let restored = c.job(moving.id).await?;
        assert_eq!(restored.status, "deferred_in_use");
        assert_eq!(restored.probed_facts, Some(facts));
        let resolution: ResolveRequest =
            serde_json::from_value(restored.operation_plan.context("missing resolution")?)?;
        assert_eq!(resolution.action, ResolveAction::WashReplace);
        assert_eq!(resolution.target_version_id, Some(best.id));
        assert_eq!(fs::read(restored.source_path).await?, UPGRADE);
        assert!(!fs::try_exists(&input.new_path).await?);
        assert_eq!(
            c.item(best.id).await?.content_revision,
            best.content_revision
        );

        // The writer rechecks all deferred jobs on its initial pass. The idle
        // sibling reaching evaluation proves that pass actually ran.
        let mut deferred = Vec::new();
        for (file, id) in [("Idle.mkv", alt.id), ("Playing.mkv", best.id)] {
            let job = c.claim(file, UPGRADE).await?;
            c.transition(
                &job,
                "deferred_in_use",
                JobPatch {
                    target_version_id: Some(id),
                    ..Default::default()
                },
            )
            .await?;
            deferred.push(job.id);
        }
        let worker = c.app.state.archive().start_background_workers()?;
        c.wait_status(deferred[0], "needs_confirmation").await?;
        c.stop(worker).await?;
        assert_eq!(c.job(deferred[1]).await?.status, "deferred_in_use");
        assert_eq!(fs::read(c.staging.join("Playing.mkv")).await?, UPGRADE);
        assert_eq!(fs::read(input.expected_path).await?, ORIGINAL);
        Ok(())
    })
    .await;
}

#[tokio::test]
#[ignore = "requires disposable PG19"]
async fn archive_episode_partial_overlap_routes_to_review_and_exact_span_washes() {
    isolated(|c| async move {
        let old = c
            .arrival(
                "Orbit {tmdb-422}.S01E01-E02.mkv",
                "Orbit/Season 01/Orbit.S01E01-E02.mkv",
                None,
            )
            .await?;
        let partial = "Orbit {tmdb-422}.S01E02.2160p.mkv";
        let job = c.claim(partial, UPGRADE).await?;
        let lookup =
            catalog::find_incumbents_for_entity_or_episode(&c.db, c.library_id(), &episode(2))
                .await?;
        assert!(lookup.exact_matches.is_empty());
        let [overlap] = lookup.overlapping_spans.as_slice() else {
            anyhow::bail!("expected one overlap")
        };
        assert_eq!(overlap.id, old.id);
        let result = decision(partial, 2160, overlap)?;
        assert!(
            matches!(
                result,
                ArchiveDecision::NeedsConfirmation {
                    reason: ConfirmationReason::PartialEpisodeOverlap,
                    ..
                }
            ),
            "{result:?}"
        );
        c.transition(
            &job,
            "needs_confirmation",
            JobPatch {
                decision: Some("partial_episode_overlap".into()),
                score_report: Some(json!(result)),
                season_number: Some(1),
                episode_start: Some(2),
                episode_end: Some(2),
                ..Default::default()
            },
        )
        .await?;
        let exact =
            catalog::find_incumbents_for_entity_or_episode(&c.db, c.library_id(), &episode(1))
                .await?;
        assert!(exact.overlapping_spans.is_empty());
        let [incumbent] = exact.exact_matches.as_slice() else {
            anyhow::bail!("expected an exact span")
        };
        let name = "Orbit {tmdb-422}.S01E01-E02.2160p.mkv";
        let path = c.library.join("Orbit/Season 01/Orbit.S01E01-E02.2160p.mkv");
        let input = c.prepare_wash(incumbent, name, &path, episode(1)).await?;
        fs::rename(c.staging.join(name), &path).await?;
        // The transaction also rejects a caller that bypasses the scorer.
        let mut wrong = input.clone();
        wrong.identity = episode(2);
        assert!(matches!(
            catalog::commit_archive_wash_tx(&c.db, wrong).await,
            Err(emby_db::DbError::Conflict(_))
        ));
        c.commit(&input).await?;
        c.recover(&input).await?;
        let new = c.item(old.id).await?;
        assert_eq!(
            (new.series_id, new.season_id, new.entity_id),
            (old.series_id, old.season_id, old.entity_id)
        );
        assert_eq!(
            (
                new.parent_index_number,
                new.index_number,
                new.index_number_end
            ),
            (Some(1), Some(1), Some(2))
        );
        assert_eq!(new.height, Some(2160));
        assert_eq!(c.job(job.id).await?.status, "needs_confirmation");
        assert_eq!(fs::read(job.source_path).await?, UPGRADE);
        Ok(())
    })
    .await;
}

// Explicit provider IDs go through the real verifier. Only the remote lookup
// is replaced, so no credentials or Internet access are required.
struct OfflineTmdb;

impl WorkProvider for OfflineTmdb {}

#[async_trait::async_trait]
impl MetadataProvider for OfflineTmdb {
    fn name(&self) -> &str {
        "TheMovieDb"
    }
    fn priority(&self) -> u32 {
        2
    }
    fn supports(&self, kind: MediaType) -> bool {
        matches!(kind, MediaType::Movie | MediaType::Series)
    }
    async fn search(&self, _: &MetadataSearchQuery) -> ProviderResult<Vec<MetadataSearchResult>> {
        unreachable!("explicit IDs require no title search")
    }
    async fn get_metadata(
        &self,
        id: &str,
        kind: MediaType,
        _: Option<&str>,
    ) -> ProviderResult<MetadataResult> {
        let title = match (kind, id) {
            (MediaType::Movie, "421") | (MediaType::Series, "422") => "Orbit",
            (MediaType::Series, "423") => "Beacon",
            _ => return Err(MetadataError::NotFound(id.into())),
        };
        Ok(MetadataResult {
            title: Some(title.into()),
            provider_ids: [("Tmdb".into(), id.into())].into(),
            ..Default::default()
        })
    }
    async fn get_images(&self, _: &str, _: MediaType) -> ProviderResult<Vec<RemoteImageResult>> {
        Ok(vec![])
    }
}

// One 1920x1080 I420 frame in Matroska, probed by the live archive worker.
fn archive_video() -> Vec<u8> {
    let mut bytes = b"\x1a\x45\xdf\xa3\xa3\x42\x86\x81\x01\x42\xf7\x81\x01\x42\xf2\x81\x04\
        \x42\xf3\x81\x08\x42\x82\x88matroska\x42\x87\x81\x02\x42\x85\x81\x02\
        \x18\x53\x80\x67\xff\x15\x49\xa9\x66\x9c\x2a\xd7\xb1\x83\x0f\x42\x40\
        \x4d\x80\x84test\x57\x41\x84test\x44\x89\x84\x44\x7a\x00\x00\
        \x16\x54\xae\x6b\xb9\xae\xb7\xd7\x81\x01\x73\xc5\x81\x01\x83\x81\x01\
        \x9c\x81\x00\x23\xe3\x83\x84\x3b\x9a\xca\x00\x86\x8eV_UNCOMPRESSED\
        \xe0\x90\xb0\x82\x07\x80\xba\x82\x04\x38\x2e\xb5\x24\x84I420\
        \x1f\x43\xb6\x75"
        .to_vec();
    let frame_size = 1920 * 1080 * 3 / 2;
    // Four-byte EBML sizes for Cluster and SimpleBlock.
    bytes.extend((0x1000_0000u32 + frame_size + 12).to_be_bytes());
    bytes.extend(b"\xe7\x81\x00\xa3");
    bytes.extend((0x1000_0000u32 + frame_size + 4).to_be_bytes());
    bytes.extend(b"\x81\x00\x00\x80");
    bytes.resize(bytes.len() + frame_size as usize, 128);
    bytes
}

#[tokio::test]
#[ignore = "requires disposable PG19"]
async fn archive_flat_tv_template_keeps_shared_category_unclaimed() {
    isolated(|c| async move {
        let service = c.app.state.archive().with_test_tmdb(OfflineTmdb);
        let mut rule = ArchiveNamingRuleConfig {
            tv_template: TemplateSet {
                directory: "{{category}}".into(),
                filename: "{{title}}.{{season_episode}}.{{ext}}".into(),
            },
            ..Default::default()
        };
        rule.categories.tv.last_mut().context("TV fallback")?.name = "Shows".into();
        service
            .update_naming_rule(c.task.config.naming_rule_id, "Flat TV", rule)
            .await?;
        let video = archive_video();
        let mut expected = Vec::new();
        for (show, id) in [("Orbit", 422), ("Beacon", 423)] {
            for season in [1, 2] {
                let name = format!("{show} {{tmdb-{id}}}.S{season:02}E01.mkv");
                let job = c.observe(&name, &video).await?;
                c.due(job.id).await?;
                expected.push((job.id, show, id, season));
            }
        }
        let worker = service.start_background_workers()?;
        let mut series = std::collections::HashMap::new();
        let mut seasons = std::collections::HashSet::new();
        for (id, show, tmdb, season) in expected {
            let job = c.wait_status(id, "completed").await?;
            assert_eq!(job.decision.as_deref(), Some("new_arrival"));
            let target = c.library.join(format!("Shows/{show}.S{season:02}E01.mkv"));
            assert_eq!(job.target_path, Some(text(&target)?));
            assert!(fs::read(&target).await? == video);
            let episode = c
                .item(job.target_version_id.context("episode version")?)
                .await?;
            let parent = c.item(episode.series_id.context("series version")?).await?;
            let folder = c.item(episode.season_id.context("season version")?).await?;
            assert_eq!(parent.r#type, "Series");
            assert_eq!(parent.provider_ids["Tmdb"], tmdb.to_string());
            assert_eq!(folder.r#type, "Season");
            assert_eq!(folder.index_number, Some(season));
            assert!(parent.path.is_none() && folder.path.is_none());
            assert_eq!(*series.entry(show).or_insert(parent.id), parent.id);
            assert!(seasons.insert(folder.id));
        }
        c.stop(worker).await?;
        assert_ne!(series["Orbit"], series["Beacon"]);
        let synthetic: (i64, i64) = sqlx::query_as(
            "SELECT count(*), count(path) FROM media_versions WHERE library_id=$1 AND is_synthetic",
        )
        .bind(c.library_id())
        .fetch_one(&c.db)
        .await?;
        assert_eq!(synthetic, (6, 0));
        Ok(())
    })
    .await;
}

async fn archive_snapshot(c: &Case) -> Result<Value> {
    Ok(sqlx::query_scalar(
        "SELECT jsonb_build_object(
            'tasks', (SELECT jsonb_agg(t ORDER BY id) FROM archive_tasks t),
            'jobs', (SELECT jsonb_agg(j ORDER BY id) FROM archive_jobs j),
            'entities', (SELECT jsonb_agg(e ORDER BY id) FROM media_entities e),
            'versions', (SELECT jsonb_agg(v ORDER BY id) FROM media_versions v))",
    )
    .fetch_one(&c.db)
    .await?)
}

#[tokio::test]
#[ignore = "requires disposable PG19"]
async fn archive_automatic_wash_scores_companions_before_moving_and_dry_run_is_read_only() {
    isolated(|mut c| async move {
        let service = c.app.state.archive().with_test_tmdb(OfflineTmdb);
        let old = c.original().await?;
        let old_path = old.path.as_deref().context("incumbent path")?;
        // Both videos are 1080p. Only the matching Chinese subtitle can
        // move this comparison from the tie band above the upgrade margin.
        let mut weights = profile();
        let subtitles = weights
            .dimensions
            .iter_mut()
            .find(|d| d.name == "subtitle")
            .context("subtitle dimension")?;
        subtitles.weight = 0.35;
        let profile_id = c.task.config.movie_profile_id.context("movie profile")?;
        service
            .update_quality_profile(profile_id, "Movies", weights)
            .await?;
        let name = "Orbit {tmdb-421}.1080p.WEB-DL.mkv";
        let source = c.staging.join(name);
        let sub = source.with_extension("zh.srt");
        let video = archive_video();
        fs::write(&source, &video).await?;
        let original_video = fingerprint(&source).await?;
        let before = archive_snapshot(&c).await?;
        let preview = service.dry_run_task(c.task.id, &[name.into()], 1).await?;
        assert_eq!(preview[0]["score_report"]["reason"], "tie_band");
        let subtitle = b"1\n00:00:00,000 --> 00:00:01,000\nOrbit\n";
        fs::write(&sub, subtitle).await?;
        let original_sub = fingerprint(&sub).await?;
        let preview = service.dry_run_task(c.task.id, &[name.into()], 1).await?;
        let [item] = preview.as_slice() else {
            anyhow::bail!("missing preview")
        };
        assert_eq!(item["decision"], "wash_upgrade");
        let report = &item["score_report"];
        assert_eq!(report["version_id"], old.id);
        let dimension = report["report"]["incoming"]["dimensions"]
            .as_array()
            .context("scores")?
            .iter()
            .find(|d| d["name"] == "subtitle")
            .context("subtitle score")?;
        assert_eq!(dimension["evidence"], json!({"known":"zh"}));
        assert_eq!(dimension["points"], 1.4);
        let target = Path::new(item["target_path"].as_str().context("target")?);
        assert_eq!(archive_snapshot(&c).await?, before);
        assert_eq!(fingerprint(&source).await?, original_video);
        assert_eq!(fingerprint(&sub).await?, original_sub);
        assert_eq!(fs::read(old_path).await?, ORIGINAL);
        assert!(!fs::try_exists(target).await?);
        assert!(!fs::try_exists(target.with_extension("zh.srt")).await?);
        assert!(
            fs::read_dir(&c.recycle)
                .await?
                .next_entry()
                .await?
                .is_none()
        );
        assert!(c.events.is_empty());

        let job = c.observe_existing(name).await?;
        c.due(job.id).await?;
        let worker = service.start_background_workers()?;
        let completed = c.wait_status(job.id, "completed").await?;
        c.stop(worker).await?;
        assert_eq!(completed.decision.as_deref(), Some("wash_upgrade"));
        assert_eq!(completed.score_report.as_ref(), Some(report));
        assert_eq!(completed.target_version_id, Some(old.id));
        assert_eq!(completed.target_path.as_deref(), target.to_str());
        assert_eq!(
            completed.committed_content_revision,
            Some(old.content_revision + 1)
        );
        assert_eq!(fingerprint(target).await?, original_video);
        let target_sub = target.with_extension("zh.srt");
        assert_eq!(fingerprint(&target_sub).await?, original_sub);
        assert!(!fs::try_exists(&source).await? && !fs::try_exists(&sub).await?);
        assert!(!fs::try_exists(old_path).await?);
        assert_eq!(fs::read(&completed.recycle_paths[0]).await?, ORIGINAL);
        let saved = c.item(old.id).await?;
        assert_eq!(saved.entity_id, old.entity_id);
        let streams = saved.media_streams.as_array().context("saved streams")?;
        assert!(streams.iter().any(|s| {
            s["Type"] == "Subtitle"
                && s["Language"] == "zh"
                && s["IsExternal"] == true
                && s["Path"] == json!(target_sub)
        }));
        assert!(matches!(
            c.events.try_recv()?,
            WebhookEvent::ArchiveWashed { item_id, .. } if item_id == old.id
        ));
        Ok(())
    })
    .await;
}

async fn refill(c: &Case, row: &MediaItemRow) -> Result<()> {
    use emby_app::media_probe::{
        LocalProbeAuth, MediaProbeRequest, ProbeIntent, resolve_media_probe_authorized,
    };
    let path = Path::new(row.path.as_deref().context("no incumbent file")?);
    let source = emby_media::strm::MediaSource::local(path);
    let budget = &c.app.state.budget;
    let request = MediaProbeRequest {
        intent: ProbeIntent::Scan,
        content: (row.id, row.content_revision),
        source: &source,
        media_path: Some(path),
        data_dir: &c.app.state.config.data_dir,
        prefer_sidecar: false,
        persist_mode: emby_core::settings::MediaInfoPersistMode::Off,
        allow_live_probe: true,
        allow_remote_strm_probe: false,
        remote_strm_interval_ms: 0,
        probe_semaphore: &budget.probe_semaphore,
        background_cpu_budget: Some(&budget.background_cpu_budget),
        background_probe_gate: Some(&budget.background_probe_gate),
        remote_strm_throttle: None,
        known_sibling_sidecar: Some(None),
        check_central_sidecar: false,
        known_local_file_size: row.size,
    };
    let auth = LocalProbeAuth::Policy {
        policy: emby_media::probe::LocalProbeRootPolicy::direct_only(vec![c.library.clone()]),
        cloud: None,
    };
    let result = resolve_media_probe_authorized(request, auth)
        .await?
        .context("missing refill")?;
    ensure!(result.persist(&c.db, row).await?);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PG19"]
async fn archive_subtitle_only_incumbent_refills_or_reviews_never_zero_scores() {
    isolated(|c| async move {
        let old = c.original().await?;
        let path = Path::new(old.path.as_deref().context("missing file")?);
        // IVF header and one VP8 keyframe header. Both report 3840x2160
        // (little-endian). Probing needs no external encoder or decoder.
        let mut ivf = b"DKIF\0\0\x20\0VP80\0\x0f\x70\x08".to_vec();
        for n in [24u32, 1, 1, 0, 10, 0, 0] {
            ivf.extend(n.to_le_bytes());
        }
        ivf.extend(b"\x10\0\0\x9d\x01\x2a\0\x0f\x70\x08");
        let size = ivf.len();
        fs::write(path, ivf).await?;
        let sub = json!([{
            "Type":"Subtitle", "Index":1, "IsExternal":true, "Path":path.with_extension("zh.srt")
        }]);
        sqlx::query(
            "UPDATE media_versions SET media_streams=$1,media_sources='[]',height=NULL,width=NULL,
            video_codec=NULL,size=$2 WHERE id=$3",
        )
        .bind(sub)
        .bind(i64::try_from(size)?)
        .bind(old.id)
        .execute(&c.db)
        .await?;
        let pending = c.item(old.id).await?;
        assert!(media_info_requires_background_probe(
            &pending.media_streams,
            None,
            false,
            false
        ));
        let result = decision("Orbit.1080p.mkv", 1080, &pending)?;
        let ArchiveDecision::NeedsConfirmation {
            reason: ConfirmationReason::IncompleteEvidence,
            report,
        } = result
        else {
            anyhow::bail!("missing video must block a wash: {result:?}");
        };
        let score = &report.incumbents[0].score;
        assert!(score.total.is_none());
        assert!(score.bounds.max_possible > report.incoming.bounds.max_possible);
        refill(&c, &pending).await?;
        let probed = c.item(old.id).await?;
        assert_eq!(probed.height, Some(2160));
        assert!(!media_info_requires_background_probe(
            &probed.media_streams,
            None,
            false,
            false
        ));
        assert!(matches!(
            decision("Orbit.1080p.mkv", 1080, &probed)?,
            ArchiveDecision::RejectLowerQuality { .. }
        ));
        assert_eq!(probed.path, old.path);
        assert_eq!(probed.content_revision, old.content_revision);
        rejection_recovery(&c, &probed).await?;
        Ok(())
    })
    .await;
}

async fn rejection_recovery(c: &Case, winner: &MediaItemRow) -> Result<()> {
    let path = Path::new(winner.path.as_deref().context("missing winner")?);
    let fp = fingerprint(path).await?.1;
    let service = c.app.state.archive();
    for case in ["valid", "stale_revision", "changed_file", "missing"] {
        let job = c.claim(&format!("Lower-{case}.mkv"), ORIGINAL).await?;
        let mut primary = primary(&job, path);
        primary["dst_path"] = Value::Null;
        let revision = winner.content_revision + i64::from(case == "stale_revision");
        let plan = json!({
            "execution_id":owner(&job)?, "task_id":c.task.id, "source_root":c.staging,
            "backend":{"Local":fs::metadata(&c.staging).await?.dev()},
            "cleanup":false, "policy":"delete", "files":[primary],
            "winner":{"path":path, "version_id":winner.id, "content_revision":revision, "fingerprint":fp}
        });
        c.transition(
            &job,
            "rejecting_source",
            JobPatch {
                operation_plan: Some(plan),
                target_version_id: Some(winner.id),
                target_entity_id: Some(winner.entity_id),
                target_library_id: Some(winner.library_id),
                decision: Some("reject_lower_quality".into()),
                ..Default::default()
            },
        )
        .await?;
        match case {
            "changed_file" => fs::write(path, b"replacement").await?,
            "missing" => fs::remove_file(path).await?,
            _ => {}
        }
        service.recover_on_startup().await?;
        let after = c.job(job.id).await?;
        if case == "valid" {
            assert_eq!(after.status, "completed", "{:?}", after.error_message);
            assert!(!fs::try_exists(&job.source_path).await?);
        } else {
            assert_eq!(
                after.status, "needs_confirmation",
                "{:?}",
                after.error_message
            );
            assert_eq!(fs::read(&job.source_path).await?, ORIGINAL);
        }
    }
    Ok(())
}

// Exercise the worker's own companion selection on an authorized disposal.
async fn discard_one_movie(c: &Case) -> Result<JoinHandle<()>> {
    let service = c.app.state.archive();
    let owned = c.staging.join("Film.zh.srt");
    let sibling = c.staging.join("Film.2.mkv");
    let sibling_sub = c.staging.join("Film.2.en.srt");
    fs::write(&owned, b"first subtitle").await?;
    fs::write(&sibling, b"second movie").await?;
    fs::write(&sibling_sub, b"second subtitle").await?;
    let job = c.observe("Film.mkv", ORIGINAL).await?;
    c.due(job.id).await?;
    // Install inotify only after all fixture writes and the single discovery.
    let worker = service.start_background_workers()?;
    c.wait_status(job.id, "needs_confirmation").await?;
    service
        .resolve_job(
            job.id,
            ResolveRequest {
                action: ResolveAction::DiscardSource,
                target_version_id: None,
                provider_ids: None,
                media_type: None,
                season_number: None,
                episode_start: None,
                episode_end: None,
            },
        )
        .await?;
    let done = c.wait_status(job.id, "completed").await?;
    let [movie, subtitle] = done.recycle_paths.as_slice() else {
        anyhow::bail!("unexpected disposal plan {:?}", done.recycle_paths)
    };
    assert_eq!(fs::read(movie).await?, ORIGINAL);
    assert_eq!(fs::read(subtitle).await?, b"first subtitle");
    assert!(!fs::try_exists(owned).await?);
    assert!(!fs::try_exists(job.source_path).await?);
    assert_eq!(fs::read(sibling).await?, b"second movie");
    assert_eq!(fs::read(sibling_sub).await?, b"second subtitle");
    Ok(worker)
}

#[tokio::test]
#[ignore = "requires disposable PG19"]
async fn archive_bdmv_package_and_shared_companion_subtitle_safety() {
    isolated(|mut c| async move {
        let service = c.app.state.archive();
        let package = c.staging.join("Disc/BDMV");
        fs::create_dir_all(package.join("STREAM")).await?;
        let stream = package.join("STREAM/00001.m2ts");
        fs::write(&stream, b"disc").await?;
        assert_eq!(service.trigger_manual_run(c.task.id).await?, 1);
        assert_eq!(
            service
                .trigger_webhook_paths(c.task.id, SECRET, &["Disc/BDMV/STREAM/00001.m2ts".into()])
                .await?,
            0
        );
        let found = jobs::list_jobs_paginated(&c.db, Some(c.task.id), None, 0, 10).await?;
        assert_eq!(found.total_count, 1);
        let disc = &found.items[0];
        assert_eq!(Path::new(&disc.source_path), package);
        let old = c.original().await?;
        let shared = c.library.join("Orbit/Orbit.zh.srt");
        let sibling = c.library.join("Orbit/Orbit.Returns.mkv");
        fs::write(&shared, b"shared").await?;
        // A second movie gains a reference after the disposal plan is frozen.
        let input = c.staged(&old).await?;
        assert_eq!(input.recycle_paths.len(), 2);
        fs::write(&sibling, b"other movie").await?;
        let mut other = common::empty_media_insert("Orbit Returns".into(), "Movie", c.library_id());
        other.path = Some(text(&sibling)?);
        other.media_streams =
            json!([{"Type":"Subtitle","Index":1,"Path":shared,"IsExternal":true}]);
        let sibling_id = items::insert(&c.db, &other).await?;
        assert!(catalog::is_path_referenced_elsewhere(&c.db, Some(old.id), &text(&shared)?).await?);
        assert!(
            !catalog::is_path_referenced_elsewhere(&c.db, Some(sibling_id), &text(&shared)?)
                .await?
        );
        // Recovery must recheck every reference before the first rename.
        c.commit(&input).await?;
        service.recover_on_startup().await?;
        let failed = c.job(input.job_id).await?;
        assert_eq!(failed.status, "failed_needs_review");
        assert_eq!(failed.operation_plan.as_ref().context("missing journal")?["published_revision"],
            old.content_revision + 1);
        assert!(matches!(c.events.try_recv()?, WebhookEvent::ArchiveWashed { item_id, .. } if item_id == old.id));
        service.recover_on_startup().await?;
        assert!(c.events.is_empty());
        ensure!(
            failed
                .error_message
                .as_deref()
                .is_some_and(|s| s.contains("referenced")),
            "{failed:?}"
        );
        assert_eq!(fs::read(&shared).await?, b"shared");
        assert_eq!(fs::read(&sibling).await?, b"other movie");
        assert_eq!(fs::read(&input.expected_path).await?, ORIGINAL);
        assert!(!fs::try_exists(&input.recycle_paths[1]).await?);
        let abandon: ResolveRequest = serde_json::from_value(json!({"action":"abandon"}))?;
        service.resolve_job(failed.id, abandon).await?;
        assert_eq!(c.job(failed.id).await?.status, "skipped");
        assert_eq!(fs::read(&input.expected_path).await?, ORIGINAL);
        c.due(disc.id).await?;
        let worker = discard_one_movie(&c).await?;
        let review = c.wait_status(disc.id, "needs_confirmation").await?;
        c.stop(worker).await?;
        assert_eq!(review.decision.as_deref(), Some("disc_package"));
        assert!(review.probed_facts.is_none());
        assert_eq!(fs::read(stream).await?, b"disc");
        Ok(())
    })
    .await;
}

#[tokio::test]
#[ignore = "requires disposable PG19"]
async fn archive_one_shot_event_stability_timer_identify_before_probe_and_crash_recovery() {
    isolated(|c| async move {
        let service = c.app.state.archive();
        let old = c.original().await?;
        let stale = c.staged(&old).await?;
        // A restore left different bytes at the authorized destination.
        fs::write(&stale.new_path, b"unrelated restored file").await?;
        let interrupted = c.claim("Interrupted.mkv", b"unchanged").await?;
        let cached = json!({
            "fingerprint": interrupted.source_fingerprint,
            "source": {"Size":9,"MediaStreams":[{"Type":"Video","Height":2160}]}
        });
        c.transition(
            &interrupted,
            "evaluating",
            JobPatch {
                probed_facts: Some(cached.clone()),
                ..Default::default()
            },
        )
        .await?;
        service.recover_on_startup().await?;
        let quarantined = c.job(stale.job_id).await?;
        assert_eq!(quarantined.status, "failed_needs_review");
        assert_eq!(quarantined.committed_content_revision, None);
        assert_eq!(fs::read(stale.new_path).await?, b"unrelated restored file");
        assert_eq!(fs::read(stale.expected_path).await?, ORIGINAL);
        let queued = c.job(interrupted.id).await?;
        assert_eq!(queued.status, "queued");
        assert!(queued.execution_id.is_none());
        assert_eq!(queued.probed_facts, Some(cached));
        service.recover_on_startup().await?;
        assert_eq!(c.job(queued.id).await?, queued);
        assert_eq!(c.job(stale.job_id).await?, quarantined);

        let ambiguous = "Film.[IDs {tmdb-123} {tmdb-456}].mkv";
        assert!(parse_media_name(ambiguous, &[], &[])?.conflicting_provider_ids);
        let missing = "Unknown.Movie.2024.mkv";
        let settings = c.app.state.runtime_config.read().await;
        assert!(settings.tmdb_api_key.is_none() && settings.tvdb_api_key.is_none());
        drop(settings);
        let observations = [
            c.observe(ambiguous, ORIGINAL).await?,
            c.observe(missing, ORIGINAL).await?,
        ];
        for job in &observations {
            assert_eq!(
                job.observe_after_at,
                Some(job.first_seen_at + chrono::TimeDelta::seconds(600))
            );
        }
        assert!(jobs::list_due_observations(&c.db, 10).await?.is_empty());
        let first = &observations[0];
        let check = jobs::VerifiedObservation {
            id: first.id,
            source_fingerprint: first.source_fingerprint.clone(),
            observe_after_at: c.due(first.id).await?,
        };
        jobs::record_observation_failure(
            &c.db,
            &check,
            jobs::ObservationFailure::Retry {
                attempt: 1,
                delay_secs: 5,
            },
            "timed out",
        )
        .await?;
        let retried = c.job(first.id).await?;
        assert_eq!(retried.status, "observing");
        assert!(retried.observe_after_at > Some(check.observe_after_at));
        assert_eq!(
            retried.operation_plan,
            Some(json!({"observation_retries":1}))
        );
        assert_eq!(jobs::promote_due_observations(&c.db, &[check]).await?, 0);

        // Hold every live FFmpeg permit through the terminal assertions. A
        // single attempted probe would stall evaluation before publication.
        let gate = &c.app.state.budget.probe_semaphore;
        let count = u32::try_from(gate.available_permits())?;
        ensure!(count > 0);
        let permits = gate.acquire_many(count).await?;
        let worker = service.start_background_workers()?;
        // The recovered item is a barrier for the writer. No second discovery
        // event is sent, and there is no fallback poll.
        let restarted = c.wait_status(interrupted.id, "needs_confirmation").await?;
        assert_ne!(restarted.execution_id, interrupted.execution_id);
        assert!(restarted.probed_facts.is_none());
        for job in &observations {
            c.due(job.id).await?;
        }
        for job in observations {
            let review = c.wait_status(job.id, "needs_confirmation").await?;
            assert_eq!(review.decision.as_deref(), Some("unidentified"));
            assert_eq!(review.candidate_matches, Some(json!([])));
            assert_eq!(review.error_message, None);
            assert!(review.observe_after_at.is_none() && review.probed_facts.is_none());
            assert!(review.operation_plan.is_none() && review.target_path.is_none());
            let path = Path::new(&job.source_path);
            assert_eq!(fs::read(path).await?, ORIGINAL);
            assert_eq!(fingerprint(path).await?.1, job.source_fingerprint);
            fs::remove_file(path).await?;
            for action in [
                "wash_replace",
                "keep_multi_version",
                "discard_source",
                "retry",
            ] {
                let req = serde_json::from_value(json!({"action":action}))?;
                assert!(service.resolve_job(job.id, req).await.is_err());
            }
            let req = serde_json::from_value(json!({"action":"abandon"}))?;
            service.resolve_job(job.id, req).await?;
            assert_eq!(c.job(job.id).await?.status, "skipped");
        }
        c.stop(worker).await?;
        drop(permits);
        assert!(matches!(
            service.trigger_manual_run(c.task.id).await,
            Err(emby_app::AppError::ServiceUnavailable(_))
        ));
        Ok(())
    })
    .await;
}

async fn serve(router: Router) -> Result<(String, JoinHandle<std::io::Result<()>>)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    Ok((
        url,
        tokio::spawn(async move { axum::serve(listener, router).await }),
    ))
}

async fn restrict_library(db: &PgPool, id: i64, expected: &str) -> Result<()> {
    let error = sqlx::query("DELETE FROM libraries WHERE id=$1")
        .bind(id)
        .execute(db)
        .await
        .err()
        .context("deleted referenced library")?;
    let detail = error
        .as_database_error()
        .context("expected PostgreSQL rejection")?;
    assert_eq!(detail.code().as_deref(), Some("23001"));
    assert_eq!(detail.constraint(), Some(expected));
    Ok(())
}

async fn restrict_config(c: &Case) -> Result<()> {
    let cfg = &c.task.config;
    let service = c.app.state.archive();
    for result in [
        service.delete_naming_rule(cfg.naming_rule_id).await,
        service
            .delete_quality_profile(cfg.movie_profile_id.context("movie profile")?)
            .await,
    ] {
        assert!(matches!(result, Err(emby_app::AppError::Conflict(_))));
    }
    for result in [
        jobs::delete_naming_rule(&c.db, cfg.naming_rule_id).await,
        jobs::delete_quality_profile(&c.db, cfg.movie_profile_id.context("movie profile")?).await,
        jobs::delete_quality_profile(&c.db, cfg.tv_profile_id.context("series profile")?).await,
    ] {
        let error = result.err().context("deleted an in-use configuration")?;
        assert_eq!(error.sqlstate_code().as_deref(), Some("23001"));
    }
    restrict_library(
        &c.db,
        c.library_id(),
        "archive_tasks_default_library_id_fkey",
    )
    .await
}

async fn trigger_contract(c: &Case, admin: &str) -> Result<Uuid> {
    let task = format!("/Linlang/Archive/Tasks/{}", c.task.id);
    let url = format!("{task}/Trigger");
    let request = |path: &str| c.app.post(&url).json(&json!({"Paths":[path]}));
    let file = "Webhook.mkv";
    fs::write(c.staging.join(file), ORIGINAL).await?;
    let service = c.app.state.archive();
    let mut config = c.task.config.clone();
    config.enabled = false;
    service.update_task(c.task.id, config, None).await?;
    assert_eq!(request(file).send().await?.status(), 401);
    assert_eq!(
        request(file).bearer_auth("wrong").send().await?.status(),
        401
    );
    assert_eq!(
        request(file).bearer_auth(SECRET).send().await?.status(),
        409
    );
    service
        .update_task(c.task.id, c.task.config.clone(), None)
        .await?;
    for path in ["/outside.mkv", "../outside.mkv", "folder/../Webhook.mkv"] {
        assert_eq!(
            request(path)
                .header("X-Linlang-Archive-Secret", SECRET)
                .send()
                .await?
                .status(),
            400
        );
    }
    assert_eq!(
        c.app
            .post(&format!("{task}/Run"))
            .header("X-Linlang-Archive-Secret", SECRET)
            .send()
            .await?
            .status(),
        401
    );
    assert_eq!(
        jobs::list_jobs_paginated(&c.db, None, None, 0, 1)
            .await?
            .total_count,
        0
    );
    let accepted = request(file)
        .header("X-Linlang-Archive-Secret", SECRET)
        .send()
        .await?;
    assert_eq!(accepted.status(), 202);
    assert_eq!(accepted.json::<Value>().await?["DiscoveredCount"], 1);
    let found = jobs::list_jobs_paginated(&c.db, None, None, 0, 10).await?;
    assert_eq!(found.items.len(), 1);
    let row = &found.items[0];
    assert_eq!(row.status, "observing");
    assert_eq!(row.source_path, text(&c.staging.join(file))?);
    assert_eq!(c.app.delete_auth(&task, admin).send().await?.status(), 409);
    assert!(jobs::get_task(&c.db, c.task.id).await?.is_some());
    Ok(row.id)
}

async fn clear_history(
    c: &Case,
    token: &str,
    active: Uuid,
    review: Uuid,
) -> Result<JoinHandle<()>> {
    let blocked = libraries::insert(
        &c.db,
        "BlockedByFailed",
        "movies",
        &json!([c.library.with_file_name("blocked")]),
        &json!({}),
    )
    .await?;
    let failed = c.claim("Failed.mkv", ORIGINAL).await?;
    c.transition(
        &failed,
        "failed_needs_review",
        JobPatch {
            target_library_id: Some(blocked),
            ..Default::default()
        },
    )
    .await?;
    assert!(matches!(
        libraries::delete(&c.db, blocked).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    let skipped = c.claim("Skipped.mkv", ORIGINAL).await?;
    let alternate = libraries::insert(
        &c.db,
        "Secondary",
        "movies",
        &json!([c.library.with_file_name("other")]),
        &json!({}),
    )
    .await?;
    c.transition(
        &skipped,
        "skipped",
        JobPatch {
            target_library_id: Some(alternate),
            ..Default::default()
        },
    )
    .await?;
    // Terminal archive history must not block deleting a library; FK sets target_library_id NULL.
    libraries::delete(&c.db, alternate).await?;
    assert_eq!(c.job(skipped.id).await?.target_library_id, None);
    let pending = c.claim("Evaluating.mkv", ORIGINAL).await?;
    c.due(review).await?;
    let worker = c.app.state.archive().start_background_workers()?;
    c.wait_status(review, "needs_confirmation").await?;
    let url = "/Linlang/Archive/Jobs";
    assert_eq!(c.app.delete(url).send().await?.status(), 401);
    let before = jobs::list_jobs_paginated(&c.db, None, None, 0, 50).await?;
    let completed: Vec<_> = before
        .items
        .iter()
        .filter(|j| j.status == "completed")
        .collect();
    assert_eq!(completed.len(), 2);
    for (suffix, count) in [("", 3), ("?include_failed=true", 1), ("", 0)] {
        let response = c
            .app
            .delete_auth(&format!("{url}{suffix}"), token)
            .send()
            .await?;
        assert_eq!(response.status(), 200);
        assert_eq!(response.json::<Value>().await?["DeletedCount"], count);
        for id in [active, review, pending.id] {
            let prior = before
                .items
                .iter()
                .find(|j| j.id == id)
                .context("missing active job")?;
            assert_eq!(&c.job(id).await?, prior);
        }
        assert_eq!(jobs::get_job(&c.db, failed.id).await?.is_some(), count == 3);
        assert!(jobs::get_job(&c.db, skipped.id).await?.is_none());
        for job in &completed {
            assert!(jobs::get_job(&c.db, job.id).await?.is_none());
        }
    }
    Ok(worker)
}

async fn telegram(
    c: &Case,
    token: &str,
) -> Result<(mpsc::Receiver<Value>, JoinHandle<std::io::Result<()>>)> {
    let (tx, rx) = mpsc::channel(4);
    let router = Router::new().route(
        "/{bot}/sendMessage",
        post(move |Json(body): Json<Value>| {
            let tx = tx.clone();
            async move {
                tx.send(body)
                    .await
                    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
                Ok::<_, StatusCode>(Json(json!({"ok":true,"result":{"message_id":51}})))
            }
        }),
    );
    let (url, server) = serve(router).await?;
    c.app.allow_loopback_telegram_for_tests();
    let config = json!({"NotifierKey":"telegram","FriendlyName":"Archive cards","Enabled":true,
        "BotToken":"123456789:AAH_test_token_value_1234567890","GroupItems":true,
        "LibraryIds":[c.library_id().to_string()],"EventIds":["archive.washed","archive.needs_confirmation"],
        "Options":{"ApiBaseUrl":url,"ChatId":"123456789","ImageMode":"text_only"}});
    c.app
        .post_auth("/Notifications/Services/Configured", token)
        .json(&config)
        .send()
        .await?
        .error_for_status()?;
    Ok((rx, server))
}

async fn cards(mut rx: mpsc::Receiver<Value>) -> Result<()> {
    let mut received = Vec::new();
    for _ in 0..2 {
        let body = tokio::time::timeout(Duration::from_secs(20), rx.recv())
            .await?
            .context("Telegram closed")?;
        assert_eq!(body["parse_mode"], "HTML");
        let text = body["text"].as_str().context("missing Telegram text")?;
        ensure!(!text.contains("/staging/") && !text.contains(SECRET));
        received.push(text.to_owned());
    }
    let wash = received
        .iter()
        .find(|s| s.contains("洗版升级"))
        .context("missing wash card")?;
    for label in [
        "<blockquote>",
        "Orbit",
        "1080p WEB-DL",
        "2160p Remux",
        "Cinema",
    ] {
        ensure!(wash.contains(label), "missing {label} in {wash}");
    }
    assert!(
        received
            .iter()
            .any(|s| s.contains("需要人工确认") && s.contains("待确认"))
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PG19"]
async fn archive_fk_restrict_webhook_trigger_auth_manual_clear_and_telegram_wash_card_delivery() {
    isolated(|mut c| async move {
        restrict_config(&c).await?;
        let (_, token, _) = c.app.create_and_login_user(&c.db, "admin", true).await;
        let active = trigger_contract(&c, &token).await?;
        let (rx, server) = telegram(&c, &token).await?;
        let (shutdown, stop) = watch::channel(false);
        let (tx, events) = mpsc::channel(16);
        c.app.state = c.app.state.with_webhook_sender(tx);
        let dispatcher = Arc::clone(&c.app.webhooks).spawn_dispatcher(events, stop);
        let old = c.original().await?;
        let input = c.staged(&old).await?;
        c.commit(&input).await?;
        c.recover(&input).await?;
        let needs = c.observe("Unidentified.mkv", ORIGINAL).await?;
        let worker = clear_history(&c, &token, active, needs.id).await?;
        assert_eq!(fs::read(&input.new_path).await?, UPGRADE);
        assert_eq!(fs::read(&input.recycle_paths[0]).await?, ORIGINAL);
        // Flush pending review counts on the archive writer's shutdown, while
        // keeping the independent webhook dispatcher alive for delivery.
        c.stop(worker).await?;
        cards(rx).await?;
        shutdown.send_replace(true);
        dispatcher.await?;
        server.abort();
        let _ = server.await;
        Ok(())
    })
    .await;
}

mod cd2 {
    use super::*;
    use axum::response::{IntoResponse, Response};
    use emby_clouddrive::{
        CloudDriveConfig, CloudDriveService, GrpcWebError, Reconciliation,
        grpc_web::{TRAILER_FRAME_FLAG, encode_data_frame},
        proto::{
            CloudDriveFile, MoveFileConflictPolicy, MoveFileRequest, ProtoDecode, ProtoEncode,
            ProtoReader, ProtoWriter, WireMoveFileConflictPolicy,
        },
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    const SRC: &str = "/drive/staging/Orbit [2].mkv";
    const DST: &str = "/drive/Orbit/Orbit [2].mkv";
    const MIME: (&str, &str) = ("content-type", "application/grpc-web+proto");

    fn grpc(payload: &[u8]) -> Response {
        let mut bytes = encode_data_frame(payload);
        let mut trailer = encode_data_frame(b"grpc-status:0\r\n");
        trailer[0] = TRAILER_FRAME_FLAG;
        bytes.extend(trailer);
        ([MIME], bytes).into_response()
    }

    fn metadata(body: &[u8], moved: bool) -> Result<Response> {
        let mut reader = ProtoReader::new(body.get(5..).context("missing request")?);
        let (field, _) = reader.read_tag()?.context("missing path")?;
        ensure!(field == 2);
        let path = reader.read_string()?;
        if path != if moved { DST } else { SRC } {
            return Ok(([MIME, ("grpc-status", "5")], Bytes::new()).into_response());
        }
        Ok(grpc(
            &CloudDriveFile {
                id: "stable-id".into(),
                name: "Orbit [2].mkv".into(),
                full_path_name: path,
                size: UPGRADE.len().try_into()?,
                write_time_unix_secs: Some(1700000000),
                ..Default::default()
            }
            .encode(),
        ))
    }

    fn router(writes: Arc<AtomicUsize>) -> Router {
        let state = writes.clone();
        let rpc = Router::new()
            .route(
                "/GetMountPoints",
                post(|| async {
                    let mut mount = ProtoWriter::new();
                    mount.write_string(1, "/CloudNAS");
                    mount.write_string(2, "/drive");
                    mount.write_bool(3, true);
                    mount.write_bool(9, true);
                    let mut response = ProtoWriter::new();
                    response.write_bytes(1, &mount.into_bytes());
                    grpc(&response.into_bytes())
                }),
            )
            .route(
                "/FindFileByPath",
                post(move |body: Bytes| {
                    let moved = state.load(Ordering::SeqCst) > 0;
                    async move { metadata(&body, moved).map_err(|_| StatusCode::BAD_REQUEST) }
                }),
            )
            .route(
                "/MoveFile",
                post(move |body: Bytes| {
                    let count = writes.clone();
                    async move {
                        let request = MoveFileRequest::decode(&body[5..])
                            .map_err(|_| StatusCode::BAD_REQUEST)?;
                        assert_eq!(request.the_file_paths, [SRC]);
                        assert_eq!(request.dest_path, "/drive/Orbit");
                        assert_eq!(request.conflict_policy, WireMoveFileConflictPolicy::Skip);
                        count.fetch_add(1, Ordering::SeqCst);
                        // A truncated frame after applying the request loses the reply.
                        Ok::<_, StatusCode>(([MIME], vec![0_u8, 0, 0, 0, 5, 1]))
                    }
                }),
            )
            .route(
                "/PushMessage",
                post(|| async {
                    let mut change = ProtoWriter::new();
                    change.write_string(3, DST);
                    let mut message = ProtoWriter::new();
                    message.write_varint(1, 4);
                    message.write_bytes(5, &change.into_bytes());
                    // Keep the subscription open so the client cannot reconnect
                    // and receive this same event a second time.
                    use futures_util::{StreamExt, stream};
                    let frame = encode_data_frame(&message.into_bytes());
                    let pushes =
                        stream::iter([Ok::<_, std::io::Error>(frame)]).chain(stream::pending());
                    ([MIME], axum::body::Body::from_stream(pushes))
                }),
            );
        Router::new().nest("/clouddrive.CloudDriveFileSrv", rpc)
    }

    pub(super) async fn late_event(c: &mut Case) -> Result<PathBuf> {
        let writes = Arc::new(AtomicUsize::new(0));
        let (url, server) = serve(router(writes.clone())).await?;
        let cloud = CloudDriveService::new(CloudDriveConfig {
            cloud_drive_url: url,
            api_token: "test-token".into(),
            enable_library_refresh: true,
            path_prefix_overrides: format!("/CloudNAS=>{}", c.library.display()),
            ..Default::default()
        });
        let session = cloud.open_write_session();
        let before = session
            .stat_cloud_file(SRC)
            .await?
            .context("remote source")?;
        let result = session
            .move_file(SRC, "/drive/Orbit", MoveFileConflictPolicy::Abort)
            .await;
        assert!(
            matches!(
                result,
                Err(GrpcWebError::StreamTruncated(_) | GrpcWebError::Framing(_))
            ),
            "{result:?}"
        );
        assert_eq!(
            session.reconcile_uncertain_move(&before, DST).await?,
            Reconciliation::Applied
        );
        assert_eq!(writes.load(Ordering::SeqCst), 1);

        let mut events = c.app.take_fs_events();
        let (tx, stop) = watch::channel(false);
        let bridge = indexing::cloud::start_clouddrive_bridge(
            c.db.clone(),
            c.app.state.indexing.clone(),
            Arc::clone(&cloud),
            stop,
        );
        let event = tokio::time::timeout(Duration::from_secs(10), events.recv()).await;
        tx.send_replace(true);
        bridge.await?;
        server.abort();
        let _ = server.await;
        let event = event
            .with_context(|| format!("CD2 monitor: {:?}", cloud.monitor_status()))?
            .context("missing CD2 push")?;
        assert_eq!(cloud.monitor_status().changes_received, 1);
        assert_eq!(event.library_id, Some(c.library_id()));
        assert!(matches!(event.kind, emby_core::state::FsEventKind::Created));
        Ok(event.path)
    }
}

async fn scan_during_recovery(c: &Case, input: &ArchiveWashCommitInput) -> Result<()> {
    let mut barrier = c.db.begin().await?;
    let pid: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM archive_jobs WHERE id=$1 FOR UPDATE")
            .bind(input.job_id)
            .fetch_one(&mut *barrier)
            .await?;
    let archive = c.app.state.archive();
    let recovery = tokio::spawn(async move { archive.recover_on_startup().await });
    common::wait_for_blocked_query(&mut barrier, pid).await?;
    assert_eq!(fs::read(&input.new_path).await?, UPGRADE);
    let protection = &c.app.state.indexing.path_protection;
    for path in [
        &input.expected_path,
        &input.new_path,
        &input.recycle_paths[0],
    ] {
        assert!(protection.is_protected(c.library_id(), Path::new(path)));
    }
    indexing::run_library_scan(
        &c.app.state.indexer(),
        Some(c.library_id()),
        None,
        true,
        false,
        None,
        None,
    )
    .await?;
    let paths: Vec<String> = sqlx::query_scalar(
        "SELECT path FROM media_versions WHERE library_id=$1 AND NOT is_synthetic",
    )
    .bind(c.library_id())
    .fetch_all(&mut *barrier)
    .await?;
    assert_eq!(paths, [input.expected_path.as_str()]);
    barrier.rollback().await?;
    recovery.await??;
    assert!(!protection.has_any_for_library(c.library_id()));
    assert_eq!(c.job(input.job_id).await?.status, "failed_needs_review");
    assert!(!fs::try_exists(&input.new_path).await?);
    assert_eq!(fs::read(c.staging.join(NEW)).await?, UPGRADE);
    Ok(())
}

async fn reconcile_echo(c: &Case, path: PathBuf) -> Result<()> {
    let paths = std::collections::HashSet::from([path]);
    let index = c.app.state.indexer();
    let budget = &c.app.state.budget;
    let gate = &budget.probe_semaphore;
    let permits = gate
        .acquire_many(gate.available_permits().try_into()?)
        .await?;
    // Scan probes take the background gate before the FFmpeg permit. Holding
    // all permits makes any unexpected read observable until we release them.
    let scans = async {
        for _ in 0..2 {
            indexing::run_library_scan(
                &index,
                Some(c.library_id()),
                Some(&paths),
                false,
                false,
                None,
                None,
            )
            .await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::pin!(scans);
    tokio::select! {
        result = &mut scans => result,
        _ = budget.background_probe_gate.wait_until_active() => {
            drop(permits);
            scans.await?;
            anyhow::bail!("late CD2 event started a second media probe")
        }
    }
}

#[tokio::test]
#[ignore = "requires disposable PG19"]
async fn archive_path_protection_blocks_concurrent_scan_and_late_cd2_event_reconciles_once() {
    isolated(|mut c| async move {
        let old = c.original().await?;
        // Interrupt the group after moving the primary, before its subtitle.
        let subtitle = c.staging.join(NEW).with_extension("zh.srt");
        fs::write(&subtitle, b"not moved").await?;
        let interrupted = c.staged(&old).await?;
        scan_during_recovery(&c, &interrupted).await?;
        assert_eq!(fs::read(subtitle).await?, b"not moved");
        assert!(!fs::try_exists(Path::new(&interrupted.new_path).with_extension("zh.srt")).await?);
        let other = "Orbit {tmdb-421}.2160p.WEB-DL.mkv";
        let target = Path::new(&interrupted.new_path);
        let wash = c.prepare_wash(&old, other, target, movie()).await?;
        fs::rename(c.staging.join(other), target).await?;
        c.commit(&wash).await?;
        c.recover(&wash).await?;

        let path = cd2::late_event(&mut c).await?;
        assert_eq!(path, target);
        let committed = c.item(old.id).await?;
        reconcile_echo(&c, path).await?;
        let catalog =
            catalog::find_incumbents_for_entity_or_episode(&c.db, c.library_id(), &movie()).await?;
        let [after] = catalog.exact_matches.as_slice() else {
            anyhow::bail!("duplicate discovery")
        };
        assert_eq!(
            (after.id, after.content_revision),
            (old.id, old.content_revision + 1)
        );
        assert_eq!(after.media_streams, committed.media_streams);
        assert_eq!(after.path, committed.path);
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM media_versions WHERE library_id=$1 AND NOT is_synthetic",
        )
        .bind(c.library_id())
        .fetch_one(&c.db)
        .await?;
        assert_eq!(count, 1);
        assert!(matches!(
            c.events.try_recv()?,
            WebhookEvent::ArchiveWashed { item_id, .. } if item_id == old.id
        ));
        assert!(c.events.is_empty());
        Ok(())
    })
    .await;
}
