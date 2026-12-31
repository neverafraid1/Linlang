//! Identity-preserving moves, linear rename chains and cross-window handoffs.

use super::deletion::{
    BatchMutationEffects, DeleteContext, PendingDeleteRetry, delete_single_path_locked,
    flush_single_delete_effects, sidecar_parent_exists,
};
use super::dispatcher::InterruptedScans;
use super::event_router::{ClassifiedLibraryBatch, LibraryMutation, back_off_event_root};
use super::{IndexingService, PendingScanQueue};
use crate::workers::{DeletedMediaEvent, MAX_LIBRARY_CHANGED_ITEM_IDS, broadcast_library_changed};
use emby_core::concurrency::lock_unpoisoned;
use emby_core::state::PathProtectionHandle;
use emby_db::{models::LibraryRow, repo::libraries};
use emby_library::mount::{
    SharedMountProtection, probe_metadata, skip_backed_off_path, with_mount_protection,
};
use emby_library::realtime::{PendingRename, RenameAction, RenameScope, classify_rename};
use std::collections::{HashMap, VecDeque};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tracing::{debug, warn};

const MAX_RENAME_HANDOFFS_PER_LIBRARY: usize = 256;
const RENAME_HANDOFF_TTL: Duration = Duration::from_secs(60);

struct RenameHandoffEntry {
    original_from: PathBuf,
    recorded_at: Instant,
    source_protection: Option<PathProtectionHandle>,
}

#[derive(Default)]
struct LibraryRenameHandoffs {
    entries: HashMap<PathBuf, RenameHandoffEntry>,
    order: VecDeque<PathBuf>,
}

impl LibraryRenameHandoffs {
    fn prune_expired(&mut self, now: Instant, ttl: Duration) {
        self.entries
            .retain(|_, entry| now.saturating_duration_since(entry.recorded_at) < ttl);
        self.order.retain(|key| self.entries.contains_key(key));
    }

    fn record(
        &mut self,
        pending_to: PathBuf,
        original_from: PathBuf,
        source_protection: Option<PathProtectionHandle>,
        now: Instant,
        ttl: Duration,
        max_entries: usize,
    ) {
        self.prune_expired(now, ttl);
        if self.entries.contains_key(&pending_to) {
            self.order.retain(|key| key != &pending_to);
        }
        while self.entries.len() >= max_entries {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.order.push_back(pending_to.clone());
        self.entries.insert(
            pending_to,
            RenameHandoffEntry {
                original_from,
                recorded_at: now,
                source_protection,
            },
        );
    }

    fn take(&mut self, from: &Path, now: Instant, ttl: Duration) -> Option<RenameHandoffEntry> {
        self.prune_expired(now, ttl);
        let entry = self.entries.remove(from)?;
        self.order.retain(|key| key != from);
        Some(entry)
    }

    fn take_descendants(
        &mut self,
        dir_from: &Path,
        now: Instant,
        ttl: Duration,
    ) -> Vec<(PathBuf, RenameHandoffEntry)> {
        self.prune_expired(now, ttl);
        let mut keys: Vec<PathBuf> = self
            .entries
            .keys()
            .filter(|key| key.starts_with(dir_from) && key.as_path() != dir_from)
            .cloned()
            .collect();
        keys.sort();
        let mut taken = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(entry) = self.entries.remove(&key) {
                self.order.retain(|queued| queued != &key);
                taken.push((key, entry));
            }
        }
        taken
    }
}

#[derive(Default)]
pub(super) struct RenameHandoffStore {
    per_library: HashMap<i64, LibraryRenameHandoffs>,
}

impl RenameHandoffStore {
    #[allow(clippy::too_many_arguments)]
    fn record_at(
        &mut self,
        library_id: i64,
        pending_to: PathBuf,
        original_from: PathBuf,
        source_protection: Option<PathProtectionHandle>,
        now: Instant,
        ttl: Duration,
        max_entries: usize,
    ) {
        self.per_library.entry(library_id).or_default().record(
            pending_to,
            original_from,
            source_protection,
            now,
            ttl,
            max_entries,
        );
    }

    fn take_at(
        &mut self,
        library_id: i64,
        from: &Path,
        now: Instant,
        ttl: Duration,
    ) -> Option<RenameHandoffEntry> {
        let bucket = self.per_library.get_mut(&library_id)?;
        let entry = bucket.take(from, now, ttl);
        if bucket.entries.is_empty() {
            self.per_library.remove(&library_id);
        }
        entry
    }

    fn take_descendants_at(
        &mut self,
        library_id: i64,
        dir_from: &Path,
        now: Instant,
        ttl: Duration,
    ) -> Vec<(PathBuf, RenameHandoffEntry)> {
        let Some(bucket) = self.per_library.get_mut(&library_id) else {
            return Vec::new();
        };
        let entries = bucket.take_descendants(dir_from, now, ttl);
        if bucket.entries.is_empty() {
            self.per_library.remove(&library_id);
        }
        entries
    }
}

fn paths_overlap(left: &Path, right: &Path) -> bool {
    left == right || left.starts_with(right) || right.starts_with(left)
}

fn mutation_touches_path(mutation: &LibraryMutation, path: &Path) -> bool {
    match mutation {
        LibraryMutation::Delete { path: target, .. } => paths_overlap(target, path),
        LibraryMutation::Rename { from, to, .. } => {
            paths_overlap(from, path) || paths_overlap(to, path)
        }
    }
}

impl ClassifiedLibraryBatch {
    /// Fold intra-batch linear rename chains (`A -> B` followed by `B -> C`
    /// with no intervening mutation touching `A` or `B`) into `A -> C`,
    /// preserving all protection handles until commit.
    pub(super) fn fold_linear_rename_chains(&mut self) {
        let original = std::mem::take(&mut self.mutations);
        let mut folded: Vec<LibraryMutation> = Vec::with_capacity(original.len());
        for mutation in original {
            let LibraryMutation::Rename {
                from,
                to,
                mut protections,
            } = mutation
            else {
                folded.push(mutation);
                continue;
            };
            let chain_idx = find_foldable_rename_chain(&folded, &from);
            if let Some(idx) = chain_idx
                && let LibraryMutation::Rename {
                    from: chain_from,
                    protections: mut prev_protections,
                    ..
                } = folded.remove(idx)
            {
                prev_protections.append(&mut protections);
                folded.push(LibraryMutation::Rename {
                    from: chain_from,
                    to,
                    protections: prev_protections,
                });
            } else {
                folded.push(LibraryMutation::Rename {
                    from,
                    to,
                    protections,
                });
            }
        }
        self.mutations = folded;
    }
}

fn find_foldable_rename_chain(folded: &[LibraryMutation], from: &Path) -> Option<usize> {
    for idx in (0..folded.len()).rev() {
        if let LibraryMutation::Rename {
            from: prev_from,
            to: prev_to,
            ..
        } = &folded[idx]
            && prev_to == from
        {
            let safe_to_move = folded[idx + 1..]
                .iter()
                .all(|mid| !mutation_touches_path(mid, prev_from));
            return safe_to_move.then_some(idx);
        }
        if mutation_touches_path(&folded[idx], from) {
            break;
        }
    }
    None
}

fn remaining_batch_covers_rename_dest(
    remaining_mutations: &[LibraryMutation],
    dest: &Path,
) -> bool {
    remaining_mutations.iter().any(|mutation| match mutation {
        LibraryMutation::Rename { from, .. } => dest.starts_with(from),
        LibraryMutation::Delete { .. } => false,
    })
}

fn resolve_rename_source(
    rename_handoffs: Option<&Arc<std::sync::Mutex<RenameHandoffStore>>>,
    library_id: i64,
    from: PathBuf,
    now: Instant,
) -> (PathBuf, Option<PathProtectionHandle>) {
    match rename_handoffs.and_then(|store| {
        lock_unpoisoned(store).take_at(library_id, &from, now, RENAME_HANDOFF_TTL)
    }) {
        Some(entry) => (entry.original_from, entry.source_protection),
        None => (from, None),
    }
}

#[allow(clippy::too_many_arguments)]
fn resolve_missing_rename_destination(
    library_id: i64,
    effective_from: &Path,
    to: &Path,
    mount_protection: &SharedMountProtection,
    excluded_protections: &[PathProtectionHandle],
    remaining_mutations: &[LibraryMutation],
    rename_handoffs: Option<&Arc<std::sync::Mutex<RenameHandoffStore>>>,
    now: Instant,
) -> RenameAction {
    let path_protection = with_mount_protection(mount_protection, |g| g.path_protection());
    let mut all_excluded =
        Vec::with_capacity(excluded_protections.len() + remaining_mutations.len());
    all_excluded.extend_from_slice(excluded_protections);
    for mutation in remaining_mutations {
        if let LibraryMutation::Rename { protections, .. } = mutation {
            all_excluded.extend(protections.iter().cloned());
        }
    }
    let covered = remaining_batch_covers_rename_dest(remaining_mutations, to)
        || path_protection.has_other_source_protection_excluding_at(
            Some(library_id),
            to,
            &all_excluded,
            now,
        );
    if !covered {
        return RenameAction::DeleteSource;
    }
    if let Some(handoffs) = rename_handoffs {
        let source_guard = PathProtectionHandle::from(path_protection.protect_path_until(
            Some(library_id),
            effective_from.to_path_buf(),
            now + RENAME_HANDOFF_TTL,
        ));
        lock_unpoisoned(handoffs).record_at(
            library_id,
            to.to_path_buf(),
            effective_from.to_path_buf(),
            Some(source_guard),
            now,
            RENAME_HANDOFF_TTL,
            MAX_RENAME_HANDOFFS_PER_LIBRARY,
        );
    }
    debug!(
        library_id,
        from = %effective_from.display(),
        to = %to.display(),
        "Deferring rename source deletion because destination is covered by a chained rename"
    );
    RenameAction::Skip
}

/// A routing decision made by the cloud bridge or native watcher is only
/// provisional. Re-evaluate the resolved pair under the library mutation gate.
fn scoped_action(
    library: &LibraryRow,
    from: &Path,
    to: &Path,
) -> anyhow::Result<Option<RenameAction>> {
    Ok(match classify_rename(library, from, to)? {
        RenameScope::SameLibrary => None,
        RenameScope::MoveOut => Some(RenameAction::DeleteSource),
        RenameScope::MoveIn => Some(RenameAction::RescanDestination),
        RenameScope::Outside => Some(RenameAction::Skip),
    })
}

pub(super) struct RenameExecution<'a> {
    pub(super) state: &'a IndexingService,
    pub(super) library: &'a LibraryRow,
    pub(super) mount: &'a SharedMountProtection,
    pub(super) remaining: &'a [LibraryMutation],
    pub(super) handoffs: Option<&'a Arc<std::sync::Mutex<RenameHandoffStore>>>,
    pub(super) next_warning: &'a mut Instant,
    pub(super) effects: &'a mut BatchMutationEffects,
    pub(super) migrated_ids: &'a mut Vec<i64>,
    pub(super) shutdown: Option<&'a watch::Receiver<bool>>,
    pub(super) jobs_shutdown: Option<&'a watch::Receiver<bool>>,
    pub(super) interrupted: Option<&'a mut InterruptedScans>,
}

impl RenameExecution<'_> {
    async fn prepare_rename_locked(
        &mut self,
        from: &Path,
        to: &Path,
        handles: &[PathProtectionHandle],
    ) -> RenameAction {
        let library_id = self.library.id;
        let to_meta = match probe_metadata(to).await {
            Ok(meta) => meta,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return resolve_missing_rename_destination(
                    library_id,
                    from,
                    to,
                    self.mount,
                    handles,
                    self.remaining,
                    self.handoffs,
                    Instant::now(),
                );
            }
            Err(error) => {
                if error.kind() == ErrorKind::TimedOut {
                    back_off_event_root(self.state, self.mount, Some(library_id), to).await;
                }
                warn!(library_id, to = %to.display(), %error, "Cannot inspect rename destination");
                return RenameAction::Skip;
            }
        };
        if from == to {
            return RenameAction::RescanDestination;
        }
        match emby_library::realtime::migrate(
            &self.state.db,
            library_id,
            from,
            to,
            to_meta.is_dir(),
        )
        .await
        {
            RenameAction::Migrated(ids) => {
                self.migrated_ids.extend(ids);
                RenameAction::RescanDestination
            }
            RenameAction::RescanBoth => {
                match sidecar_parent_exists(self.state, library_id, from, self.mount).await {
                    Ok(true) => self.effects.rescan_paths.push(from.to_path_buf()),
                    Ok(false) => {}
                    Err(_) => return RenameAction::Skip,
                }
                RenameAction::RescanDestination
            }
            action => action,
        }
    }

    pub(super) async fn handle_single_rename_locked(
        &mut self,
        from: PathBuf,
        to: PathBuf,
        pending: &PendingRename<'_>,
        protections: &mut Vec<PathProtectionHandle>,
    ) {
        let id = self.library.id;
        let now = Instant::now();
        let raw_from = from.clone();
        let (source, guard) = resolve_rename_source(self.handoffs, id, from, now);
        let original_handles = protections.len();
        protections.extend(guard);
        // A handoff owns an earlier catalog source. Authorize fallback only
        // against that source and the guards belonging to this particular move.
        let resolved =
            (source != raw_from).then(|| PendingRename::register(self.mount, id, &source, &to));
        self.execute_resolved_rename_locked(
            &source,
            &to,
            resolved.as_ref().unwrap_or(pending),
            protections,
        )
        .await;

        let Some(store) = self.handoffs else {
            return;
        };
        let descendants =
            lock_unpoisoned(store).take_descendants_at(id, &raw_from, now, RENAME_HANDOFF_TTL);
        for (pending_to, entry) in descendants {
            let Ok(rel) = pending_to.strip_prefix(&raw_from) else {
                continue;
            };
            let destination = to.join(rel);
            let own = PendingRename::register(self.mount, id, &entry.original_from, &destination);
            let mut handles = protections[..original_handles].to_vec();
            handles.extend(entry.source_protection);
            self.execute_resolved_rename_locked(&entry.original_from, &destination, &own, &handles)
                .await;
            protections.extend(handles.into_iter().skip(original_handles));
        }
    }

    async fn execute_resolved_rename_locked(
        &mut self,
        from: &Path,
        to: &Path,
        own: &PendingRename<'_>,
        handles: &[PathProtectionHandle],
    ) {
        if let Err(error) = self.apply_resolved_move(from, to, own, handles).await {
            warn!(library_id=self.library.id, %error, "Cannot authorize queued rename, preserving catalog");
        }
    }

    async fn apply_resolved_move(
        &mut self,
        from: &Path,
        to: &Path,
        own: &PendingRename<'_>,
        handles: &[PathProtectionHandle],
    ) -> anyhow::Result<()> {
        let id = self.library.id;
        let mut action = match scoped_action(self.library, from, to)? {
            Some(action) => action,
            None => {
                if skip_backed_off_path(self.mount, from, self.next_warning)
                    || skip_backed_off_path(self.mount, to, self.next_warning)
                {
                    return Ok(());
                }
                self.prepare_rename_locked(from, to, handles).await
            }
        };
        // The transaction may have lost a race to folder detachment. A
        // destination collision inside the same roots never authorizes deletion.
        let fresh;
        let library = if action == RenameAction::Conflict {
            let Some(current) = libraries::get_by_id(&self.state.db, id).await? else {
                return Ok(());
            };
            fresh = current;
            action = scoped_action(&fresh, from, to)?.unwrap_or(RenameAction::Skip);
            &fresh
        } else {
            self.library
        };
        if matches!(
            action,
            RenameAction::DeleteSource | RenameAction::DeleteAndRescan
        ) {
            let context = DeleteContext {
                mount: self.mount,
                own: Some(own),
                handles,
                shutdown: self.shutdown,
                jobs_shutdown: self.jobs_shutdown,
            };
            delete_single_path_locked(
                self.state,
                library,
                from,
                0,
                context,
                self.effects,
                self.interrupted.as_deref_mut(),
            )
            .await;
        }
        if matches!(
            action,
            RenameAction::RescanDestination | RenameAction::DeleteAndRescan
        ) {
            self.state.indexing.unmark_recently_deleted_path(id, to);
            self.effects.rescan_paths.push(to.to_path_buf());
        }
        Ok(())
    }
}

pub(super) async fn notify_renamed_items(state: &IndexingService, affected_ids: &[i64]) {
    state.media_cache.invalidate_media_read_cache().await;
    let updated_ids: Vec<String> = affected_ids
        .iter()
        .take(MAX_LIBRARY_CHANGED_ITEM_IDS)
        .map(ToString::to_string)
        .collect();
    broadcast_library_changed(state, &[], &[], &updated_ids, &[]);
}

/// Handle a same-library `Renamed { from -> to }` event atomically by updating
/// stored `path` values in PostgreSQL inside one transaction (preserving version
/// IDs, `user_item_data`, playlists, and collections), then triggering an
/// incremental scan on the destination for any sidecar/metadata updates.
#[allow(clippy::too_many_arguments)]
pub async fn handle_renamed_fs_event(
    state: &IndexingService,
    library_id: i64,
    from: &Path,
    to: &Path,
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    scan_notify: &tokio::sync::Notify,
    deleted_media_tx: &mpsc::Sender<DeletedMediaEvent>,
    delete_retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    mount_protection: &SharedMountProtection,
    next_backoff_warning: &mut Instant,
) {
    let mut effects = BatchMutationEffects::default();
    let mut migrated_ids = Vec::new();
    {
        let pending = PendingRename::register(mount_protection, library_id, from, to);
        let scan_lock = state.indexing.library_scan_lock(library_id);
        let _mutation = scan_lock.lock().await;
        let own = pending;
        let library = match libraries::get_by_id(&state.db, library_id).await {
            Ok(Some(library)) if !library.is_virtual() => library,
            Ok(_) => return,
            Err(error) => {
                warn!(library_id, %error, "Failed to load library for rename, preserving catalog");
                return;
            }
        };
        RenameExecution {
            state,
            library: &library,
            mount: mount_protection,
            remaining: &[],
            handoffs: None,
            next_warning: next_backoff_warning,
            effects: &mut effects,
            migrated_ids: &mut migrated_ids,
            shutdown: None,
            jobs_shutdown: None,
            interrupted: None,
        }
        .execute_resolved_rename_locked(from, to, &own, &[])
        .await;
        if !migrated_ids.is_empty() {
            notify_renamed_items(state, &migrated_ids).await;
        }
    }
    flush_single_delete_effects(
        state,
        library_id,
        pending_scans,
        scan_notify,
        deleted_media_tx,
        delete_retries,
        effects,
    )
    .await;
}

#[cfg(test)]
#[path = "tests/rename.rs"]
mod tests;
