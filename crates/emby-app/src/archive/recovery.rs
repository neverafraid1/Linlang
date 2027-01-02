//! Recovery and execution share the same typed operation journal. Only a
//! committed catalog checkpoint permits disposal of an incumbent.
use super::{
    config::DisposalPolicy,
    executor::Operation,
    service::Task,
    storage::{self, Backend, Lease, Stamp, Storage, name, parent, text},
    *,
};
use chrono::Utc;
use emby_core::{library_options::physical_library_roots, webhook::ArchiveWashNotification};
use emby_db::repo::{
    archive::{self as db, JobPatch},
    items::{self, archive::is_path_referenced_elsewhere},
    libraries,
};
use emby_db::{models::MediaItemRow, repo::items::archive::ArchiveWashCommitOutcome};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use tracing::{error, warn};
use uuid::Uuid;

#[derive(PartialEq, Eq, Debug)]
enum Step {
    Requeue,
    RestoreSource,
    DisposeOld,
    Reject,
    Wait,
}
fn recovery_step(status: &str) -> Step {
    match status {
        "evaluating" => Step::Requeue,
        "moving" => Step::RestoreSource,
        "disposing_old" => Step::DisposeOld,
        "rejecting_source" => Step::Reject,
        _ => Step::Wait,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Role {
    Primary,
    Subtitle,
    Incumbent,
    IncumbentSubtitle,
}
impl Role {
    fn old(self) -> bool {
        matches!(self, Self::Incumbent | Self::IncumbentSubtitle)
    }
    fn subtitle(self) -> bool {
        matches!(self, Self::Subtitle | Self::IncumbentSubtitle)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileOp {
    role: Role,
    src_path: PathBuf,
    dst_path: Option<PathBuf>,
    via: Option<PathBuf>,
    expected_size: i64,
    expected_fingerprint: String,
    done: bool,
}
/// Evidence for rejecting an incoming copy. This is a read-only witness,
/// never a member of the files eligible for disposal.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Winner {
    version_id: i64,
    path: PathBuf,
    content_revision: i64,
    fingerprint: String,
}

impl Winner {
    pub async fn capture(row: &MediaItemRow, store: &Storage) -> AppResult<Self> {
        let path = PathBuf::from(
            row.path
                .as_ref()
                .ok_or_else(|| conflict("Unmapped winning version"))?,
        );
        let stamp = store.require(&path).await?;
        if stamp.dir
            || row
                .size
                .is_some_and(|size| size != stamp.source.source_size)
        {
            return Err(conflict("Winning version differs from catalog"));
        }
        Ok(Self {
            version_id: row.id,
            path,
            content_revision: row.content_revision,
            fingerprint: stamp.source.source_fingerprint,
        })
    }

    async fn verify(
        &self,
        service: &ArchiveService,
        job: &ArchiveJobRow,
        store: &Storage,
    ) -> AppResult<()> {
        let row = items::get_by_id(&service.db, self.version_id)
            .await?
            .ok_or_else(|| conflict("Missing winning version"))?;
        if job.target_version_id != Some(self.version_id)
            || job.target_entity_id != Some(row.entity_id)
            || job.target_library_id != Some(row.library_id)
            || row.path.as_deref().map(Path::new) != Some(&self.path)
            || row.content_revision != self.content_revision
            || !storage::standalone_video(&self.path)
        {
            return Err(conflict("Winning version changed in catalog"));
        }
        let stamp = store.require(&self.path).await?;
        if stamp.dir || stamp.fp() != self.fingerprint {
            return Err(conflict("Winning version changed on disk"));
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    execution_id: Uuid,
    task_id: Uuid,
    backend: Backend,
    source_root: PathBuf,
    cleanup: bool,
    policy: Option<DisposalPolicy>,
    expires_at: Option<i64>,
    files: Vec<FileOp>,
    version_id: Option<i64>,
    expected_content_revision: Option<i64>,
    pub summary: Option<ArchiveWashNotification>,
    winner: Option<Winner>,
    published_revision: Option<i64>,
    manual: Option<ResolveRequest>,
    #[serde(default)]
    defer_for_playback: bool,
}
fn owner(job: &ArchiveJobRow) -> AppResult<Uuid> {
    job.execution_id
        .ok_or_else(|| conflict("Missing execution ID"))
}
fn from_job(job: &ArchiveJobRow) -> AppResult<Plan> {
    let plan: Plan = serde_json::from_value(
        job.operation_plan
            .clone()
            .ok_or_else(|| conflict("Missing operation plan"))?,
    )
    .map_err(invalid)?;
    if plan.execution_id != owner(job)? || Some(plan.task_id) != job.task_id {
        return Err(conflict("Wrong archive execution"));
    }
    Ok(plan)
}
fn digest(s: &str) -> String {
    hex::encode(Sha256::digest(s.as_bytes()))
}
fn bucket(task: Uuid, bin: &Path) -> PathBuf {
    bin.join(".linlang-archive").join(task.to_string())
}
fn stem(p: &Path) -> AppResult<&str> {
    p.file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| invalid("Invalid media stem"))
}
fn renamed_subtitle(src: &Path, sub: &Path, target: &Path) -> AppResult<PathBuf> {
    let base = stem(src)?;
    let sub = name(sub)?;
    let suffix = sub
        .get(base.len()..)
        .filter(|_| sub[..base.len()].eq_ignore_ascii_case(base))
        .filter(|s| s.starts_with('.'))
        .ok_or_else(|| invalid("Ambiguous subtitle"))?;
    Ok(target.with_file_name(format!("{}{suffix}", stem(target)?)))
}
fn via(backend: &Backend, src: &Path, dst: Option<&Path>) -> Option<PathBuf> {
    let dst = dst?;
    if matches!(backend, Backend::Cloud(_))
        && src.parent() != dst.parent()
        && src.file_name() != dst.file_name()
    {
        Some(src.with_file_name(dst.file_name()?))
    } else {
        None
    }
}
impl Plan {
    fn lock_paths(&self) -> Vec<PathBuf> {
        let mut paths = self.paths();
        paths.extend(self.winner.iter().map(|winner| winner.path.clone()));
        if self.cleanup
            && let Some(dir) = self.files.first().and_then(|f| f.src_path.parent())
        {
            paths.extend(
                dir.ancestors()
                    .take_while(|p| *p != self.source_root && p.starts_with(&self.source_root))
                    .map(Path::to_path_buf),
            );
        }
        paths
    }

    fn paths(&self) -> Vec<PathBuf> {
        self.files
            .iter()
            .flat_map(|f| {
                std::iter::once(&f.src_path)
                    .chain(f.via.iter())
                    .chain(f.dst_path.iter())
            })
            .cloned()
            .collect()
    }
    pub fn recycle_paths(&self) -> AppResult<Vec<String>> {
        self.files
            .iter()
            .filter(|f| f.role.old() || self.summary.is_none() && self.policy.is_some())
            .filter_map(|f| f.dst_path.as_deref())
            .map(|p| text(p).map(String::from))
            .collect()
    }
    pub fn subtitles(&self) -> Vec<PathBuf> {
        self.files
            .iter()
            .filter(|f| f.role == Role::Subtitle)
            .filter_map(|f| f.dst_path.clone())
            .collect()
    }
    fn recycle(&self, src: &Path, fp: &str) -> AppResult<Option<PathBuf>> {
        match &self.policy {
            Some(DisposalPolicy::Delete) => Ok(None),
            Some(DisposalPolicy::RecycleDir { path, .. }) => {
                let expiry = self
                    .expires_at
                    .ok_or_else(|| invalid("Missing recycle deadline"))?;
                let dir = format!("{expiry}_{}_{}", self.execution_id, digest(fp));
                Ok(Some(
                    bucket(self.task_id, Path::new(path))
                        .join(dir)
                        .join(name(src)?),
                ))
            }
            None => Err(invalid("Missing frozen disposal policy")),
        }
    }

    async fn add_group(
        &mut self,
        store: &Storage,
        src: &Path,
        target: Option<&Path>,
        old: bool,
        subs: Vec<Stamp>,
    ) -> AppResult<()> {
        let primary = store.require(src).await?;
        for (i, stamp) in std::iter::once(primary).chain(subs).enumerate() {
            let p = PathBuf::from(&stamp.source.source_path);
            let role = match (old, i == 0) {
                (false, true) => Role::Primary,
                (false, false) => Role::Subtitle,
                (true, true) => Role::Incumbent,
                (true, false) => Role::IncumbentSubtitle,
            };
            if stamp.dir {
                return Err(conflict("Refusing directory mutation"));
            }
            let dst = match target {
                Some(path) if i == 0 => Some(path.to_owned()),
                Some(path) => Some(renamed_subtitle(src, &p, path)?),
                None => self.recycle(&p, stamp.fp())?,
            };
            let via = via(&self.backend, &p, dst.as_deref());
            self.files.push(FileOp {
                role,
                src_path: p,
                dst_path: dst,
                via,
                expected_size: stamp.source.source_size,
                expected_fingerprint: stamp.source.source_fingerprint,
                done: false,
            });
        }
        Ok(())
    }
    fn primary(&self) -> AppResult<&FileOp> {
        self.files
            .first()
            .filter(|f| f.role == Role::Primary)
            .ok_or_else(|| conflict("Missing primary operation"))
    }
    async fn validate(
        &self,
        service: &ArchiveService,
        job: &ArchiveJobRow,
        store: &Storage,
    ) -> AppResult<()> {
        let primary = self.primary()?;
        let reject = job.status == "rejecting_source";
        if primary.src_path != Path::new(&job.source_path)
            || primary.expected_fingerprint != job.source_fingerprint
            || primary.expected_size != job.source_size
            || !primary.src_path.starts_with(&self.source_root)
            || !storage::standalone_video(&primary.src_path)
            || store.locate(&self.source_root).await?.backend != self.backend
        {
            return Err(conflict("Plan does not match the observed source"));
        }
        if let Some(policy) = &self.policy {
            policy.validate().map_err(invalid)?
        }
        let libs = libraries::get_all(&service.db).await?;
        let mut roots = vec![];
        let source = store.locate(&self.source_root).await?;
        let bin = match &self.policy {
            Some(DisposalPolicy::RecycleDir { path, .. }) => {
                let recycle = store.locate(Path::new(path)).await?;
                source.same_backend(&recycle)?;
                if recycle.overlaps(&source) {
                    return Err(conflict("Unsafe recycle root"));
                }
                Some(recycle)
            }
            _ => None,
        };
        for lib in libs.iter().filter(|l| !l.is_virtual()) {
            for path in physical_library_roots(&lib.paths).map_err(invalid)? {
                let location = store.library_root(&path).await?;
                if location.overlaps(&source) {
                    return Err(conflict("Source now overlaps library"));
                }
                if Some(lib.id) == job.target_library_id {
                    roots.push(path)
                }
                if bin.as_ref().is_some_and(|b| b.overlaps(&location)) {
                    return Err(conflict("Unsafe recycle root"));
                }
            }
        }
        let incumbent = self.files.iter().find(|f| f.role == Role::Incumbent);
        if incumbent.is_some() != self.version_id.is_some()
            || incumbent.is_some() != self.expected_content_revision.is_some()
            || (reject && incumbent.is_some())
            || (!reject && primary.dst_path.as_deref() != job.target_path.as_deref().map(Path::new))
        {
            return Err(conflict("Inconsistent plan roles"));
        }
        let mut paths = std::collections::HashSet::new();
        for path in self.paths() {
            let loc = store.locate(&path).await?;
            if !paths.insert(loc.path) || loc.backend != self.backend {
                return Err(conflict("Aliased or changed operation route"));
            }
        }
        for file in &self.files {
            let src = &file.src_path;
            let base = if file.role.old() {
                incumbent.ok_or_else(|| conflict("Missing incumbent"))?
            } else {
                primary
            };
            if file.role.subtitle() {
                if !emby_scanner::formats::is_subtitle_file(src)
                    || parent(src)? != parent(&base.src_path)?
                {
                    return Err(conflict("Unexpected companion path"));
                }
                renamed_subtitle(&base.src_path, src, &base.src_path)?;
            } else if src != &base.src_path || !storage::standalone_video(src) {
                return Err(conflict("Invalid primary operation"));
            }
            let expected = if reject || file.role.old() {
                if file.role.old() && !roots.iter().any(|p| src.starts_with(p)) {
                    return Err(conflict("Incumbent outside physical library"));
                }
                self.recycle(src, &file.expected_fingerprint)?
            } else {
                let dst = primary
                    .dst_path
                    .as_deref()
                    .ok_or_else(|| conflict("Missing target"))?;
                if !storage::standalone_video(dst)
                    || !roots.iter().any(|root| dst.starts_with(root))
                {
                    return Err(conflict("Target outside physical library"));
                }
                Some(if file.role.subtitle() {
                    renamed_subtitle(&primary.src_path, src, dst)?
                } else {
                    dst.into()
                })
            };
            if file.dst_path != expected || file.via != via(&self.backend, src, expected.as_deref())
            {
                return Err(conflict("Operation path differs from authorization"));
            }
        }
        Ok(())
    }
}

fn verify_disposal(
    expected: &str,
    source: Option<&str>,
    target: Option<&str>,
    referenced: bool,
) -> Result<bool, &'static str> {
    match (source, target, referenced) {
        (Some(fp), None, false) if fp == expected => Ok(true),
        (None, Some(fp), false) if fp == expected => Ok(false),
        _ => Err("Disposal is referenced, incomplete or has an unexpected fingerprint"),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum DisposalClassification {
    AlreadyComplete,
    Pending {
        pending: Vec<usize>,
        disposed: Vec<usize>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RejectionDecision {
    CompleteWithoutWinnerCheck,
    ProceedDisposal,
    ReturnToConfirmation,
    RollbackRecycledThenConfirm,
    QuarantineFailedReview,
}

fn decide_rejection_step(
    pending_empty: bool,
    any_disposed: bool,
    winner_valid: bool,
    policy: Option<&DisposalPolicy>,
) -> RejectionDecision {
    if pending_empty {
        return RejectionDecision::CompleteWithoutWinnerCheck;
    }
    if winner_valid {
        return RejectionDecision::ProceedDisposal;
    }
    if !any_disposed {
        return RejectionDecision::ReturnToConfirmation;
    }
    match policy {
        Some(DisposalPolicy::RecycleDir { .. }) => RejectionDecision::RollbackRecycledThenConfirm,
        _ => RejectionDecision::QuarantineFailedReview,
    }
}

async fn classify_disposal_with<F, Fut>(
    plan: &mut Plan,
    old: bool,
    store: &Storage,
    mut is_referenced: F,
) -> AppResult<DisposalClassification>
where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = AppResult<bool>>,
{
    let mut pending = vec![];
    let mut disposed = vec![];
    for (i, f) in plan
        .files
        .iter_mut()
        .enumerate()
        .filter(|(_, f)| f.role.old() == old)
    {
        let referenced = is_referenced(text(&f.src_path)?.to_owned()).await?;
        let src = store.stat(&f.src_path).await?;
        let target = if let Some(p) = &f.dst_path {
            store.stat(p).await?
        } else {
            None
        };
        if f.done && src.is_none() && f.dst_path.is_none() && !referenced {
            disposed.push(i);
            continue;
        }
        let apply = verify_disposal(
            &f.expected_fingerprint,
            src.as_ref().map(|s| s.fp()),
            target.as_ref().map(|s| s.fp()),
            referenced,
        )
        .map_err(conflict)?;
        if apply && f.done {
            return Err(conflict("Disposed source reappeared"));
        }
        if apply {
            pending.push(i);
        } else {
            // A crash after rename, before persisting the checkpoint.
            f.done = true;
            disposed.push(i);
        }
    }
    if pending.is_empty() {
        Ok(DisposalClassification::AlreadyComplete)
    } else {
        Ok(DisposalClassification::Pending { pending, disposed })
    }
}

async fn rollback_recycled_files<F, Fut>(
    plan: &mut Plan,
    disposed: &[usize],
    store: &Storage,
    lease: &Lease,
    mut is_referenced: F,
) -> AppResult<()>
where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = AppResult<bool>>,
{
    let Some(DisposalPolicy::RecycleDir { path: bin, .. }) = &plan.policy else {
        return Err(conflict("Irreversible disposal cannot be rolled back"));
    };
    let recycle_root = bucket(plan.task_id, Path::new(bin));
    for &idx in disposed {
        let f = &plan.files[idx];
        let dst = f
            .dst_path
            .as_deref()
            .ok_or_else(|| conflict("Missing recycle destination for rollback"))?;
        if store.stat(&f.src_path).await?.is_some() {
            return Err(conflict(
                "Cannot roll back rejection: staging path is occupied",
            ));
        }
        store.verify(dst, &f.expected_fingerprint).await?;
        if is_referenced(text(dst)?.to_owned()).await?
            || is_referenced(text(&f.src_path)?.to_owned()).await?
        {
            return Err(conflict("Cannot roll back a catalogued file"));
        }
    }
    for &idx in disposed.iter().rev() {
        let f = &plan.files[idx];
        let dst = f
            .dst_path
            .as_deref()
            .ok_or_else(|| conflict("Missing recycle destination for rollback"))?;
        let mut current = dst;
        if let Some(via) = f.via.as_deref() {
            store
                .change(
                    lease,
                    current,
                    Some(via),
                    &f.expected_fingerprint,
                    &plan.backend,
                )
                .await?;
            current = via;
        }
        store
            .change(
                lease,
                current,
                Some(&f.src_path),
                &f.expected_fingerprint,
                &plan.backend,
            )
            .await?;
        if let Some(dir) = dst.parent()
            && let Err(error) = store.cleanup(lease, dir, &recycle_root).await
        {
            warn!(
                %error,
                dir = %dir.display(),
                "Failed to remove empty recycle directory after rejection rollback"
            );
        }
        plan.files[idx].done = false;
    }
    Ok(())
}

impl ArchiveService {
    pub(super) async fn owned_subtitles(
        &self,
        store: &Storage,
        src: &Path,
        exclude: Option<i64>,
        enabled: bool,
    ) -> AppResult<Vec<Stamp>> {
        let mut result = Vec::new();
        if enabled {
            let siblings = store.list(parent(src)?, false).await?;
            let mut paths = storage::companions(src, &siblings);
            paths.sort();
            for path in paths {
                if !is_path_referenced_elsewhere(&self.db, exclude, text(&path)?).await? {
                    let stamp = store.require(&path).await?;
                    if stamp.dir {
                        return Err(conflict("Companion is a directory"));
                    }
                    result.push(stamp);
                }
            }
        }
        Ok(result)
    }

    pub async fn recover_on_startup(&self) -> AppResult<()> {
        let _lease = self.jobs.maintenance.admit()?;
        let jobs = db::list_unfinished_jobs_for_recovery(&self.db).await?;
        // Protect the entire set before inspecting the first physical path.
        let _guards: Vec<_> = jobs
            .iter()
            .map(|job| {
                let mut paths = vec![PathBuf::from(&job.source_path)];
                paths.extend(job.target_path.iter().map(PathBuf::from));
                paths.extend(job.recycle_paths.iter().map(PathBuf::from));
                if let Ok(plan) = from_job(job) {
                    paths.extend(plan.lock_paths())
                }
                self.index.indexing.path_protection.protect(None, paths)
            })
            .collect();
        for job in jobs {
            match recovery_step(&job.status) {
                Step::Wait => {}
                Step::Requeue => self.transition(&job, "queued", JobPatch::default()).await?,
                _ => self.recover_operation(&job, None).await?,
            }
        }
        Ok(())
    }
    async fn recovery_lease(&self, active: Option<&Lease>, plan: &Plan) -> Lease {
        match active {
            Some(lease) => lease.clone(),
            None => storage::own(&self.index.indexing, &plan.lock_paths()).await,
        }
    }

    pub(super) async fn recover_operation(
        &self,
        job: &ArchiveJobRow,
        active: Option<&Lease>,
    ) -> AppResult<()> {
        let mut plan = match from_job(job) {
            Ok(plan) => plan,
            Err(error) => return self.quarantine(job, error).await,
        };
        let lease = self.recovery_lease(active, &plan).await;
        if let Err(error) = self.replay(job, &mut plan, &lease).await {
            return self.quarantine(job, error).await;
        }
        Ok(())
    }

    pub(super) async fn quarantine(&self, job: &ArchiveJobRow, error: AppError) -> AppResult<()> {
        error!(%error,id=%job.id,"Quarantining unverified archive operation");
        self.transition(
            job,
            "failed_needs_review",
            JobPatch {
                error_message: Some(error.to_string()),
                ..Default::default()
            },
        )
        .await
    }

    async fn replay(&self, job: &ArchiveJobRow, plan: &mut Plan, lease: &Lease) -> AppResult<()> {
        // Serialize with any pending catalog commit before authorizing mutation.
        self.transition(job, &job.status, JobPatch::default())
            .await?;
        let store = self.storage();
        if job.status == "disposing_old" {
            self.publish_wash(job, plan).await?;
        }
        plan.validate(self, job, &store).await?;
        match recovery_step(&job.status) {
            Step::RestoreSource => self.restore(job, plan, &store, lease).await,
            Step::DisposeOld | Step::Reject => self.finish_disposal(job, plan, &store, lease).await,
            _ => Err(conflict("Invalid recovery step")),
        }
    }

    async fn restore(
        &self,
        job: &ArchiveJobRow,
        plan: &Plan,
        store: &Storage,
        lease: &Lease,
    ) -> AppResult<()> {
        if job.committed_content_revision.is_some() {
            return Err(conflict("Unexpected commit in moving"));
        }
        self.rollback_moves(plan, store, lease).await?;
        if plan.defer_for_playback {
            if plan.version_id.is_none() || plan.version_id != job.target_version_id {
                return Err(conflict("Missing deferred version"));
            }
            if let Some(manual) = &plan.manual {
                manual.validate()?;
            }
            return self
                .transition(
                    job,
                    "deferred_in_use",
                    JobPatch {
                        decision: Some("deferred_in_use".into()),
                        operation_plan: plan.manual.as_ref().map(json).transpose()?,
                        recycle_paths: Some(vec![]),
                        ..Default::default()
                    },
                )
                .await;
        }
        self.transition(
            job,
            "failed_needs_review",
            JobPatch {
                error_message: Some("Uncommitted move restored to staging".into()),
                ..Default::default()
            },
        )
        .await
    }

    async fn rollback_moves(&self, plan: &Plan, store: &Storage, lease: &Lease) -> AppResult<()> {
        let mut restore = vec![];
        for file in plan.files.iter().filter(|f| !f.role.old()) {
            let path = locate_move(file, store).await?;
            if is_path_referenced_elsewhere(&self.db, None, text(path)?).await?
                || (path != &file.src_path
                    && is_path_referenced_elsewhere(&self.db, None, text(&file.src_path)?).await?)
            {
                return Err(conflict("Cannot roll back a catalogued file"));
            }
            restore.push((file, path));
        }
        for (f, current) in restore.into_iter().rev() {
            let mut path = current;
            if let Some(via) = &f.via
                && Some(path) == f.dst_path.as_ref()
            {
                store
                    .change(
                        lease,
                        path,
                        Some(via),
                        &f.expected_fingerprint,
                        &plan.backend,
                    )
                    .await?;
                path = via;
            }
            if path != &f.src_path {
                store
                    .change(
                        lease,
                        path,
                        Some(&f.src_path),
                        &f.expected_fingerprint,
                        &plan.backend,
                    )
                    .await?
            }
        }
        Ok(())
    }

    pub(super) async fn operate(
        &self,
        job: &ArchiveJobRow,
        task: &Task,
        store: &Storage,
        patch: &mut JobPatch,
        operation: Operation,
        active: &mut Option<Lease>,
    ) -> AppResult<()> {
        let (mut plan, place) = self.build_plan(job, task, store, patch, operation).await?;
        let lease = active.insert(storage::own(&self.index.indexing, &plan.lock_paths()).await);
        let mut current = job.clone();
        current.decision = patch.decision.clone();
        current.status = if place.is_some() {
            "moving"
        } else {
            "rejecting_source"
        }
        .into();
        current.target_path = patch.target_path.clone();
        current.target_library_id = patch.target_library_id;
        current.target_version_id = patch.target_version_id;
        current.target_entity_id = patch.target_entity_id;
        self.preflight(&plan, &current, store, task.filter.sync_sidecar_subtitles)
            .await?;
        patch.recycle_paths = Some(plan.recycle_paths()?);
        patch.operation_plan = Some(json(&plan)?);
        self.transition(job, &current.status, patch.clone()).await?;
        if let Some(place) = place {
            self.move_incoming(&current, &mut plan, store, lease)
                .await?;
            let committed = self.commit(&current, *place, &plan).await?;
            let ArchiveWashCommitOutcome::Committed {
                target_version_id,
                target_entity_id,
                committed_content_revision,
            } = committed
            else {
                // Journal why the move is being restored before the first inverse rename.
                plan.defer_for_playback = true;
                self.save_plan(&current, &plan).await?;
                return match self.restore(&current, &plan, store, lease).await {
                    Ok(()) => Ok(()),
                    Err(error) => self.quarantine(&current, error).await,
                };
            };
            current.target_entity_id = Some(target_entity_id);
            current.target_version_id = Some(target_version_id);
            current.committed_content_revision = Some(committed_content_revision);
            if plan.version_id.is_none() {
                self.publish(&current, &mut plan).await?;
                cleanup(&plan, store, lease).await;
                return Ok(());
            }
            current.status = "disposing_old".into();
            if let Err(error) = self.publish_wash(&current, &mut plan).await {
                return self.quarantine(&current, error).await;
            }
        }
        self.finish_disposal(&current, &mut plan, store, lease)
            .await
    }

    async fn build_plan(
        &self,
        job: &ArchiveJobRow,
        task: &Task,
        store: &Storage,
        patch: &JobPatch,
        operation: Operation,
    ) -> AppResult<(Plan, Option<Box<super::executor::Placement>>)> {
        let source = Path::new(&job.source_path);
        let sync = task.filter.sync_sidecar_subtitles;
        let (place, policy, winner, subtitles) = match operation {
            Operation::Place(place, subtitles) => {
                let policy = place
                    .old
                    .as_ref()
                    .map(|_| task.disposal.replaced_old_disposal.clone());
                (Some(place), policy, None, subtitles)
            }
            Operation::Reject { policy, comparison } => {
                let (winner, subtitles) = match comparison {
                    Some((winner, subtitles)) => (Some(winner), subtitles),
                    None => (None, self.owned_subtitles(store, source, None, sync).await?),
                };
                (None, Some(policy), winner, subtitles)
            }
        };
        let old = place.as_ref().and_then(|p| p.old.as_ref());
        let expires_at = if let Some(DisposalPolicy::RecycleDir { retention_days, .. }) = &policy {
            Some(Utc::now().timestamp() + i64::from(*retention_days) * 86400)
        } else {
            None
        };
        let mut plan = Plan {
            execution_id: owner(job)?,
            task_id: task.id,
            backend: store.locate(task.source()).await?.backend,
            source_root: task.source().into(),
            cleanup: task.filter.cleanup_empty_source_dirs,
            policy,
            expires_at,
            files: vec![],
            version_id: old.map(|r| r.id),
            expected_content_revision: old.map(|r| r.content_revision),
            summary: place.as_ref().and_then(|p| p.summary.clone()),
            winner,
            published_revision: None,
            manual: job
                .operation_plan
                .clone()
                .map(serde_json::from_value)
                .transpose()
                .map_err(invalid)?,
            defer_for_playback: false,
        };
        plan.add_group(
            store,
            Path::new(&job.source_path),
            patch.target_path.as_deref().map(Path::new),
            false,
            subtitles,
        )
        .await?;
        if let Some(row) = old {
            let path = row
                .path
                .as_deref()
                .ok_or_else(|| conflict("Missing incumbent"))?;
            let path = Path::new(path);
            let subs = self
                .owned_subtitles(store, path, Some(row.id), sync)
                .await?;
            plan.add_group(store, path, None, true, subs).await?;
            let stamped = plan
                .files
                .iter()
                .find(|f| f.role == Role::Incumbent)
                .ok_or_else(|| conflict("Missing incumbent identity"))?;
            if row.size.is_some_and(|size| size != stamped.expected_size) {
                return Err(conflict("Incumbent differs from catalog"));
            }
        }
        Ok((plan, place))
    }

    async fn preflight(
        &self,
        plan: &Plan,
        current: &ArchiveJobRow,
        store: &Storage,
        sync: bool,
    ) -> AppResult<()> {
        plan.validate(self, current, store).await?;
        self.revalidate_groups(plan, store, sync).await?;
        for f in &plan.files {
            store.verify(&f.src_path, &f.expected_fingerprint).await?;
            for dst in f.dst_path.iter().chain(f.via.iter()) {
                if store.stat(dst).await?.is_some()
                    || is_path_referenced_elsewhere(&self.db, None, text(dst)?).await?
                {
                    return Err(conflict("Archive file collision"));
                }
            }
        }
        Ok(())
    }

    async fn revalidate_groups(&self, plan: &Plan, store: &Storage, sync: bool) -> AppResult<()> {
        for primary in plan.files.iter().filter(|f| !f.role.subtitle()) {
            let old = primary.role.old();
            let exclude = plan.version_id.filter(|_| old);
            if is_path_referenced_elsewhere(&self.db, exclude, text(&primary.src_path)?).await? {
                return Err(conflict("Media acquired a new reference"));
            }
            let actual = self
                .owned_subtitles(store, &primary.src_path, exclude, sync)
                .await?;
            let expected = plan
                .files
                .iter()
                .filter(|f| f.role.subtitle() && f.role.old() == old)
                .map(|f| (f.src_path.as_path(), f.expected_fingerprint.as_str()));
            if !expected.eq(actual
                .iter()
                .map(|s| (Path::new(&s.source.source_path), s.fp())))
            {
                return Err(conflict(
                    "Subtitle ownership or fingerprint changed after scoring",
                ));
            }
        }
        Ok(())
    }

    async fn move_incoming(
        &self,
        job: &ArchiveJobRow,
        plan: &mut Plan,
        store: &Storage,
        lease: &Lease,
    ) -> AppResult<()> {
        for index in 0..plan.files.len() {
            let f = &plan.files[index];
            if f.role.old() {
                continue;
            }
            let mut src = &f.src_path;
            if let Some(via) = &f.via {
                store
                    .change(
                        lease,
                        src,
                        Some(via),
                        &f.expected_fingerprint,
                        &plan.backend,
                    )
                    .await?;
                src = via;
            }
            let dst = f
                .dst_path
                .as_deref()
                .ok_or_else(|| invalid("Missing move target"))?;
            store
                .change(
                    lease,
                    src,
                    Some(dst),
                    &f.expected_fingerprint,
                    &plan.backend,
                )
                .await?;
            self.checkpoint(job, plan, index).await?;
        }
        Ok(())
    }
    async fn checkpoint(
        &self,
        job: &ArchiveJobRow,
        plan: &mut Plan,
        index: usize,
    ) -> AppResult<()> {
        plan.files[index].done = true;
        self.save_plan(job, plan).await
    }

    async fn save_plan(&self, job: &ArchiveJobRow, plan: &Plan) -> AppResult<()> {
        self.transition(
            job,
            &job.status,
            JobPatch {
                operation_plan: Some(json(plan)?),
                ..Default::default()
            },
        )
        .await
    }

    pub(super) async fn reconcile_publication(&self, job: &ArchiveJobRow) -> AppResult<()> {
        let mut plan = from_job(job)?;
        self.publish_wash(job, &mut plan).await
    }

    async fn publish_wash(&self, job: &ArchiveJobRow, plan: &mut Plan) -> AppResult<()> {
        let revision = job
            .committed_content_revision
            .ok_or_else(|| conflict("No committed revision"))?;
        if job.status != "disposing_old"
            || plan.summary.is_none()
            || plan.version_id != job.target_version_id
            || plan
                .expected_content_revision
                .and_then(|v| v.checked_add(1))
                != Some(revision)
        {
            return Err(conflict("Invalid wash publication checkpoint"));
        }
        match plan.published_revision {
            Some(previous) if previous == revision => return Ok(()),
            Some(_) => return Err(conflict("Unexpected published revision")),
            None => {}
        }
        self.publish(job, plan).await
    }

    pub(super) async fn mark_published(
        &self,
        job: &ArchiveJobRow,
        plan: &mut Plan,
    ) -> AppResult<()> {
        plan.published_revision = job.committed_content_revision;
        self.save_plan(job, plan).await
    }

    async fn verify_commit(
        &self,
        job: &ArchiveJobRow,
        plan: &Plan,
        store: &Storage,
    ) -> AppResult<()> {
        let id = plan
            .version_id
            .ok_or_else(|| conflict("No incumbent version"))?;
        let row = items::get_by_id(&self.db, id)
            .await?
            .ok_or_else(|| conflict("Missing committed version"))?;
        if job.target_version_id != Some(id)
            || job.target_entity_id != Some(row.entity_id)
            || job.target_library_id != Some(row.library_id)
            || job.target_path != row.path
            || job.committed_content_revision != Some(row.content_revision)
            || plan
                .expected_content_revision
                .and_then(|r| r.checked_add(1))
                != Some(row.content_revision)
        {
            return Err(conflict("Catalog no longer matches committed wash"));
        }
        for f in plan.files.iter().filter(|f| !f.role.old()) {
            let dst = f
                .dst_path
                .as_ref()
                .ok_or_else(|| conflict("Missing committed destination"))?;
            store.verify(dst, &f.expected_fingerprint).await?;
        }
        Ok(())
    }

    async fn verify_rejection_evidence(
        &self,
        job: &ArchiveJobRow,
        plan: &Plan,
        store: &Storage,
    ) -> AppResult<()> {
        match (job.decision.as_deref(), &plan.winner) {
            (Some("hard_reject" | "discard_source"), None) => Ok(()),
            (Some("reject_lower_quality"), Some(winner)) => winner.verify(self, job, store).await,
            _ => Err(conflict("Missing or inconsistent rejection evidence")),
        }
    }

    async fn return_rejection_to_confirmation(
        &self,
        job: &ArchiveJobRow,
        plan: &Plan,
        error: &AppError,
    ) -> AppResult<()> {
        self.transition(
            job,
            "needs_confirmation",
            JobPatch {
                error_message: Some(error.to_string()),
                recycle_paths: Some(vec![]),
                operation_plan: Some(json(plan)?),
                ..Default::default()
            },
        )
        .await
    }

    async fn handle_rejection_winner_loss(
        &self,
        job: &ArchiveJobRow,
        plan: &mut Plan,
        disposed: &[usize],
        store: &Storage,
        lease: &Lease,
        error: AppError,
    ) -> AppResult<()> {
        match decide_rejection_step(false, !disposed.is_empty(), false, plan.policy.as_ref()) {
            RejectionDecision::ReturnToConfirmation => {
                self.return_rejection_to_confirmation(job, plan, &error)
                    .await
            }
            RejectionDecision::RollbackRecycledThenConfirm => {
                let db = &self.db;
                rollback_recycled_files(plan, disposed, store, lease, |path| async move {
                    Ok(is_path_referenced_elsewhere(db, None, &path).await?)
                })
                .await
                .map_err(|rollback_err| {
                    conflict(format!(
                        "Winning version changed after partial disposal ({error}); rollback failed: {rollback_err}"
                    ))
                })?;
                self.return_rejection_to_confirmation(job, plan, &error)
                    .await
            }
            RejectionDecision::QuarantineFailedReview
            | RejectionDecision::CompleteWithoutWinnerCheck
            | RejectionDecision::ProceedDisposal => Err(conflict(format!(
                "Winning version changed after partial irreversible disposal: {error}"
            ))),
        }
    }

    async fn complete_disposal(
        &self,
        job: &ArchiveJobRow,
        plan: &Plan,
        store: &Storage,
        lease: &Lease,
    ) -> AppResult<()> {
        self.transition(
            job,
            "completed",
            JobPatch {
                operation_plan: Some(json(plan)?),
                ..Default::default()
            },
        )
        .await?;
        cleanup(plan, store, lease).await;
        Ok(())
    }

    async fn finish_disposal(
        &self,
        job: &ArchiveJobRow,
        plan: &mut Plan,
        store: &Storage,
        lease: &Lease,
    ) -> AppResult<()> {
        let old = job.status == "disposing_old";
        if old {
            self.verify_commit(job, plan, store).await?;
        } else if job.status != "rejecting_source" || job.committed_content_revision.is_some() {
            return Err(conflict("Unauthorized disposal"));
        }
        let db = &self.db;
        let (pending, mut disposed) =
            match classify_disposal_with(plan, old, store, |path| async move {
                Ok(is_path_referenced_elsewhere(db, None, &path).await?)
            })
            .await?
            {
                DisposalClassification::AlreadyComplete => {
                    return self.complete_disposal(job, plan, store, lease).await;
                }
                DisposalClassification::Pending { pending, disposed } => (pending, disposed),
            };
        if !old && let Err(error) = self.verify_rejection_evidence(job, plan, store).await {
            return self
                .handle_rejection_winner_loss(job, plan, &disposed, store, lease, error)
                .await;
        }
        for index in pending {
            let src_path = plan.files[index].src_path.clone();
            if is_path_referenced_elsewhere(&self.db, None, text(&src_path)?).await? {
                return Err(conflict("Disposal target acquired a reference"));
            }
            if !old && let Err(error) = self.verify_rejection_evidence(job, plan, store).await {
                return self
                    .handle_rejection_winner_loss(job, plan, &disposed, store, lease, error)
                    .await;
            }
            let f = &plan.files[index];
            store
                .change(
                    lease,
                    &f.src_path,
                    f.dst_path.as_deref(),
                    &f.expected_fingerprint,
                    &plan.backend,
                )
                .await?;
            self.checkpoint(job, plan, index).await?;
            disposed.push(index);
        }
        self.complete_disposal(job, plan, store, lease).await
    }
}

async fn locate_move<'a>(file: &'a FileOp, store: &Storage) -> AppResult<&'a PathBuf> {
    let dst = file
        .dst_path
        .as_ref()
        .ok_or_else(|| invalid("Missing move target"))?;
    let mut located = None;
    for path in [&file.src_path, dst].into_iter().chain(file.via.iter()) {
        if let Some(stamp) = store.stat(path).await? {
            if stamp.dir
                || stamp.fp() != file.expected_fingerprint
                || stamp.source.source_size != file.expected_size
                || located.is_some()
            {
                return Err(conflict("Ambiguous move state"));
            }
            located = Some(path);
        }
    }
    located.ok_or_else(|| conflict("Missing moved file"))
}

async fn cleanup(plan: &Plan, store: &Storage, lease: &Lease) {
    if plan.cleanup
        && let Some(dir) = plan.files.first().and_then(|f| f.src_path.parent())
        && let Err(error) = store.cleanup(lease, dir, &plan.source_root).await
    {
        warn!(%error,"Archive source directory cleanup failed")
    }
}

impl ArchiveService {
    // Deadlines travel with the recycled file. Clearing history never changes
    // retention, and an unrelated file dropped into the bin is never eligible.
    pub(super) async fn sweep(&self) -> AppResult<()> {
        let store = self.storage();
        for row in db::list_tasks(&self.db).await? {
            let task = Task::decode(row.id, row.config)?;
            let bins: std::collections::BTreeSet<_> =
                task.bins().into_iter().map(|(p, _)| p).collect();
            if bins.is_empty() {
                continue;
            }
            if let Err(error) = self.validate_paths(&task, &store).await {
                warn!(%error,id=%task.id,"Cannot validate archive retention roots");
                continue;
            }
            for bin in bins {
                let root = bucket(task.id, bin);
                if store.stat(&root).await?.is_none() {
                    continue;
                }
                for dir in store.list(&root, false).await? {
                    if let Err(error) = self.sweep_entry(&store, &root, &dir).await {
                        warn!(%error,dir=%dir.display(),"Recycle entry retained")
                    }
                }
            }
        }
        Ok(())
    }
    async fn sweep_entry(&self, store: &Storage, root: &Path, dir: &Path) -> AppResult<()> {
        let fields: Vec<_> = name(dir)?.split('_').collect();
        let [until, execution, fp] = fields.as_slice() else {
            return Ok(());
        };
        if until.parse::<i64>().map_err(invalid)? > Utc::now().timestamp()
            || Uuid::parse_str(execution).is_err()
        {
            return Ok(());
        }
        let backend = store.locate(root).await?.backend;
        let files = store.list(dir, false).await?;
        let [path] = files.as_slice() else {
            return Ok(());
        };
        let lease = storage::own(&self.index.indexing, &[path.clone(), dir.into()]).await;
        let stamp = store.require(path).await?;
        if stamp.dir
            || digest(stamp.fp()) != *fp
            || is_path_referenced_elsewhere(&self.db, None, text(path)?).await?
        {
            return Err(conflict("Recycle file changed or referenced"));
        }
        store
            .change(&lease, path, None, stamp.fp(), &backend)
            .await?;
        store.cleanup(&lease, dir, root).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn archive_reconciliation_keeps_the_original_lease_and_winner_protection() -> AppResult<()>
    {
        let state = crate::runtime::tests::test_state();
        let service = state.archive();
        let winner = PathBuf::from("/movies/Film.mkv");
        let plan: Plan = serde_json::from_value(serde_json::json!({
            "execution_id":Uuid::new_v4(), "task_id":Uuid::new_v4(),
            "backend":{"Local":1}, "source_root":"/incoming", "cleanup":false,
            "policy":"delete", "files":[{"role":"primary","src_path":"/incoming/Film.mkv",
                "expected_size":123,"expected_fingerprint":"new","done":false}],
            "winner":{"version_id":7,"path":winner,"content_revision":2,"fingerprint":"old"}
        }))
        .map_err(invalid)?;
        let paths = plan.lock_paths();
        let lease = storage::own(&state.indexing, &paths).await;
        let guard = &state.indexing.path_protection;
        assert!(guard.is_protected(1, &winner));
        let mut waiting = std::pin::pin!(crate::media_cleanup::lock_removals(
            &state.indexing,
            &paths,
            &[]
        ));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        let std::task::Poll::Ready(recovery) =
            futures_util::poll!(std::pin::pin!(service.recovery_lease(Some(&lease), &plan)))
        else {
            return Err(internal("recovery attempted to reacquire its own locks"));
        };
        assert!(std::sync::Arc::ptr_eq(&lease, &recovery));
        drop(lease);
        assert!(guard.is_protected(1, &winner));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        drop(recovery);
        assert!(!guard.is_protected(1, &winner));
        assert!(futures_util::poll!(&mut waiting).is_ready());
        Ok(())
    }

    #[tokio::test]
    async fn archive_move_recovery_requires_one_matching_file() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("staging.mkv");
        let dst = tmp.path().join("library/movie.mkv");
        let old = tmp.path().join("library/incumbent.mkv");
        std::fs::write(&src, "incoming")?;
        let state = crate::runtime::tests::test_state();
        let store = Storage::new(&state.indexing);
        let lease = storage::own(&state.indexing, &[src.clone(), dst.clone()]).await;
        let backend = store.locate(&src).await?.backend;
        let source = store.require(&src).await?.source;
        let file = FileOp {
            role: Role::Primary,
            src_path: src.clone(),
            dst_path: Some(dst.clone()),
            via: None,
            expected_size: source.source_size,
            expected_fingerprint: source.source_fingerprint,
            done: false,
        };
        assert_eq!(locate_move(&file, &store).await?, &src);
        store
            .change(
                &lease,
                &src,
                Some(&dst),
                &file.expected_fingerprint,
                &backend,
            )
            .await?;
        // An interruption before the checkpoint still leaves one verifiable copy.
        std::fs::write(&old, "incumbent")?;
        assert_eq!(locate_move(&file, &store).await?, &dst);
        std::fs::write(&src, "restored staging file")?;
        assert!(locate_move(&file, &store).await.is_err());
        std::fs::remove_file(&src)?;
        std::fs::write(&dst, "unexpected backup")?;
        assert!(locate_move(&file, &store).await.is_err());
        assert!(
            store
                .change(&lease, &dst, None, &file.expected_fingerprint, &backend)
                .await
                .is_err()
        );
        assert_eq!(std::fs::read(&old)?, b"incumbent");
        assert_eq!(std::fs::read(&dst)?, b"unexpected backup");
        Ok(())
    }

    #[test]
    fn archive_plan_rejects_unrelated_subtitles_and_disc_contents() -> AppResult<()> {
        let movie = Path::new("Film.mkv");
        assert_eq!(
            renamed_subtitle(movie, Path::new("film.en.srt"), Path::new("New.mkv"))?,
            Path::new("New.en.srt")
        );
        assert!(renamed_subtitle(movie, Path::new("Else.en.srt"), movie).is_err());
        assert!(!storage::standalone_video(Path::new(
            "/movie/BDMV/STREAM/00001.m2ts"
        )));
        assert!(!storage::standalone_video(Path::new("/movie/BluRay.iso")));
        assert!(storage::standalone_video(movie));
        Ok(())
    }

    #[test]
    fn archive_restart_never_authorizes_old_disposal_from_moving() {
        assert_eq!(recovery_step("evaluating"), Step::Requeue);
        assert_eq!(recovery_step("moving"), Step::RestoreSource);
        assert_eq!(recovery_step("disposing_old"), Step::DisposeOld);
        assert_eq!(recovery_step("rejecting_source"), Step::Reject);
        assert!(verify_disposal("old", Some("restored"), None, false).is_err());
        assert!(verify_disposal("old", Some("old"), None, true).is_err());
        assert_eq!(verify_disposal("old", Some("old"), None, false), Ok(true));
        assert_eq!(verify_disposal("old", None, Some("old"), false), Ok(false));
    }

    #[tokio::test]
    async fn archive_rejection_already_disposed_completes_even_if_winner_changed()
    -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = std::fs::canonicalize(tmp.path())?;
        let staging = root.join("staging");
        let recycle = root.join("recycle");
        std::fs::create_dir_all(&staging)?;
        std::fs::create_dir_all(&recycle)?;
        let video = staging.join("Lower.mkv");
        let sub = staging.join("Lower.zh.srt");
        std::fs::write(&video, b"lower-video")?;
        std::fs::write(&sub, b"lower-subtitle")?;

        let state = crate::runtime::tests::test_state();
        let store = Storage::new(&state.indexing);
        let backend = store.locate(&staging).await?.backend;
        let task_id = Uuid::new_v4();
        let execution_id = Uuid::new_v4();
        let policy = DisposalPolicy::RecycleDir {
            path: recycle.to_string_lossy().into_owned(),
            retention_days: 7,
        };
        let mut plan = Plan {
            execution_id,
            task_id,
            backend: backend.clone(),
            source_root: staging.clone(),
            cleanup: false,
            policy: Some(policy),
            expires_at: Some(Utc::now().timestamp() + 86_400),
            files: vec![],
            version_id: None,
            expected_content_revision: None,
            summary: None,
            winner: None,
            published_revision: None,
            manual: None,
            defer_for_playback: false,
        };
        let sub_stamp = store.require(&sub).await?;
        plan.add_group(&store, &video, None, false, vec![sub_stamp])
            .await?;
        let lease = storage::own(&state.indexing, &plan.lock_paths()).await;

        // Simulate a crash after every file was moved to recycle, before checkpoint/completed CAS.
        for f in &plan.files {
            store
                .change(
                    &lease,
                    &f.src_path,
                    f.dst_path.as_deref(),
                    &f.expected_fingerprint,
                    &backend,
                )
                .await?;
        }

        let classified =
            classify_disposal_with(&mut plan, false, &store, |_| async { Ok(false) }).await?;
        assert_eq!(classified, DisposalClassification::AlreadyComplete);
        assert!(plan.files.iter().all(|f| f.done));
        assert_eq!(
            decide_rejection_step(true, true, false, plan.policy.as_ref()),
            RejectionDecision::CompleteWithoutWinnerCheck
        );
        Ok(())
    }

    #[tokio::test]
    async fn archive_partial_rejection_winner_loss_rolls_back_recycle_or_quarantines()
    -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = std::fs::canonicalize(tmp.path())?;
        let staging = root.join("staging");
        let recycle = root.join("recycle");
        std::fs::create_dir_all(&staging)?;
        std::fs::create_dir_all(&recycle)?;
        let video = staging.join("Lower.mkv");
        let sub = staging.join("Lower.zh.srt");
        std::fs::write(&video, b"lower-video")?;
        std::fs::write(&sub, b"lower-subtitle")?;

        let state = crate::runtime::tests::test_state();
        let store = Storage::new(&state.indexing);
        let backend = store.locate(&staging).await?.backend;
        let task_id = Uuid::new_v4();
        let execution_id = Uuid::new_v4();
        let policy = DisposalPolicy::RecycleDir {
            path: recycle.to_string_lossy().into_owned(),
            retention_days: 7,
        };
        let mut plan = Plan {
            execution_id,
            task_id,
            backend: backend.clone(),
            source_root: staging.clone(),
            cleanup: false,
            policy: Some(policy),
            expires_at: Some(Utc::now().timestamp() + 86_400),
            files: vec![],
            version_id: None,
            expected_content_revision: None,
            summary: None,
            winner: None,
            published_revision: None,
            manual: None,
            defer_for_playback: false,
        };
        let sub_stamp = store.require(&sub).await?;
        plan.add_group(&store, &video, None, false, vec![sub_stamp])
            .await?;
        let lease = storage::own(&state.indexing, &plan.lock_paths()).await;

        // Dispose primary video into recycle, leave subtitle still in staging.
        let primary_dst = plan.files[0].dst_path.clone().unwrap();
        store
            .change(
                &lease,
                &plan.files[0].src_path,
                Some(&primary_dst),
                &plan.files[0].expected_fingerprint,
                &backend,
            )
            .await?;
        assert!(!video.exists() && primary_dst.exists() && sub.exists());

        // Classification must report partial disposal, and winner loss must roll back the
        // recycled primary file instead of leaving it in RecycleDir for sweep_entry to delete.
        let classified =
            classify_disposal_with(&mut plan, false, &store, |_| async { Ok(false) }).await?;
        let DisposalClassification::Pending { pending, disposed } = classified else {
            panic!("expected partial disposal classification");
        };
        assert_eq!(pending, vec![1]);
        assert_eq!(disposed, vec![0]);
        assert_eq!(
            decide_rejection_step(false, true, false, plan.policy.as_ref()),
            RejectionDecision::RollbackRecycledThenConfirm
        );

        rollback_recycled_files(&mut plan, &disposed, &store, &lease, |_| async {
            Ok(false)
        })
        .await?;
        assert_eq!(std::fs::read(&video)?, b"lower-video");
        assert!(!primary_dst.exists());
        assert!(!primary_dst.parent().unwrap().exists());
        assert!(!plan.files[0].done);

        // If rollback is blocked (staging occupied), fail closed so recover_operation quarantines.
        store
            .change(
                &lease,
                &plan.files[0].src_path,
                Some(&primary_dst),
                &plan.files[0].expected_fingerprint,
                &backend,
            )
            .await?;
        std::fs::write(&video, b"unrelated-new-file")?;
        assert!(matches!(
            rollback_recycled_files(&mut plan, &disposed, &store, &lease, |_| async {
                Ok(false)
            })
            .await,
            Err(AppError::Conflict(_))
        ));

        // Irreversible Delete policy with partial disposal must quarantine into failed_needs_review.
        plan.policy = Some(DisposalPolicy::Delete);
        assert_eq!(
            decide_rejection_step(false, true, false, plan.policy.as_ref()),
            RejectionDecision::QuarantineFailedReview
        );
        assert!(matches!(
            rollback_recycled_files(&mut plan, &disposed, &store, &lease, |_| async {
                Ok(false)
            })
            .await,
            Err(AppError::Conflict(_))
        ));
        Ok(())
    }
}
