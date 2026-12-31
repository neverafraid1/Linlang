//! Pure debounce state and path protection transfers.
#[cfg(test)]
use super::flush_priority;
use super::{
    FsEvent, FsEventKind, Path, PathBuf, PathProtectionHandle, WatcherEvent, full_refresh_event,
    has_temp_download_extension,
};
use emby_core::state::{DebouncedFsEvent, PathProtectionRegistry};
use std::{collections::HashMap, time::Duration};
use tokio::time::Instant;

struct PendingStructural {
    event: FsEvent,
    // In A -> B -> C the catalog source is A, but the native Both echo
    // for the last leg still names B.
    via: Option<PathBuf>,
    tracker: Option<usize>,
    is_directory: bool,
    is_rename_half: bool,
    protection: Option<PathProtectionHandle>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ManualIntent {
    None,
    DirectoryRefresh,
    FullRefresh,
}

impl ManualIntent {
    fn from_kind(kind: &FsEventKind) -> Option<Self> {
        match kind {
            FsEventKind::ManualDirectoryRefresh => Some(Self::DirectoryRefresh),
            FsEventKind::ManualRefresh => Some(Self::FullRefresh),
            _ => None,
        }
    }

    fn upgrade(&mut self, incoming: Self) {
        match (*self, incoming) {
            (Self::FullRefresh, _) | (_, Self::FullRefresh) => *self = Self::FullRefresh,
            (Self::DirectoryRefresh, _) | (_, Self::DirectoryRefresh) => {
                *self = Self::DirectoryRefresh;
            }
            (Self::None, Self::None) => {}
        }
    }

    fn into_kind(self) -> Option<FsEventKind> {
        match self {
            Self::None => None,
            Self::DirectoryRefresh => Some(FsEventKind::ManualDirectoryRefresh),
            Self::FullRefresh => Some(FsEventKind::ManualRefresh),
        }
    }
}

struct PendingEntry {
    structural: Option<PendingStructural>,
    manual: ManualIntent,
    first_seen: Instant,
    due_at: Instant,
}

impl PendingEntry {
    fn new_manual(manual: ManualIntent, now: Instant, quiet: Duration) -> Self {
        Self {
            structural: None,
            manual,
            first_seen: now,
            due_at: now + quiet,
        }
    }

    fn new_structural(structural: PendingStructural, now: Instant, quiet: Duration) -> Self {
        Self {
            structural: Some(structural),
            manual: ManualIntent::None,
            first_seen: now,
            due_at: now + quiet,
        }
    }

    fn touch(&mut self, due_at: Instant, max_wait: Duration) {
        self.due_at = due_at.min(self.first_seen + max_wait);
    }

    fn merge_manual(&mut self, incoming: ManualIntent, due_at: Instant, max_wait: Duration) {
        self.touch(due_at, max_wait);
        self.manual.upgrade(incoming);
    }

    fn merge_structural(
        &mut self,
        key_path: &Path,
        incoming: PendingStructural,
        due_at: Instant,
        max_wait: Duration,
        registry: Option<&PathProtectionRegistry>,
    ) -> Option<DisplacedDelete> {
        self.touch(due_at, max_wait);
        match self.structural.as_mut() {
            Some(existing) => existing.merge(key_path, incoming, registry),
            None => {
                self.structural = Some(incoming);
                None
            }
        }
    }

    fn push_drained_into(
        self,
        library_id: Option<i64>,
        key_path: PathBuf,
        out: &mut Vec<PendingFsEvent>,
    ) {
        let manual_kind = self.manual.into_kind();
        if let Some(structural) = self.structural {
            let preserve_with_manual = matches!(
                structural.event.kind,
                FsEventKind::Deleted | FsEventKind::Renamed { .. }
            );
            if manual_kind.is_none() || preserve_with_manual {
                out.push(PendingFsEvent {
                    event: structural.event,
                    is_directory: structural.is_directory,
                    protection: structural.protection,
                });
            }
        }
        if let Some(kind) = manual_kind {
            out.push(PendingFsEvent {
                event: FsEvent {
                    library_id,
                    path: key_path,
                    kind,
                },
                is_directory: false,
                protection: None,
            });
        }
    }
}

pub(super) struct PendingFsEvent {
    pub(super) event: FsEvent,
    pub(super) is_directory: bool,
    protection: Option<PathProtectionHandle>,
}

struct DisplacedDelete {
    path: PathBuf,
    tracker: Option<usize>,
    is_rename_half: bool,
    protection: Option<PathProtectionHandle>,
}

struct ConsumedSource {
    is_directory: bool,
    protection: Option<PathProtectionHandle>,
}

/// A half-rename is a normal pending create/delete with a cookie. Its lifetime
/// and memory budget are exactly those of the path it represents.
pub(super) struct DebounceState {
    pending: HashMap<(Option<i64>, PathBuf), PendingEntry>,
    overflowed: HashMap<Option<i64>, (Instant, Instant)>,
    path_protection: Option<PathProtectionRegistry>,
    quiet: Duration,
    max_wait: Duration,
    limit: usize,
}

impl DebounceState {
    pub(super) fn new(
        quiet: Duration,
        max_wait: Duration,
        limit: usize,
        path_protection: Option<PathProtectionRegistry>,
    ) -> Self {
        let quiet = quiet.max(Duration::from_millis(1));
        Self {
            pending: HashMap::new(),
            overflowed: HashMap::new(),
            path_protection,
            quiet,
            max_wait: max_wait.max(quiet),
            limit: limit.max(1),
        }
    }

    fn protect_pending_paths(
        &self,
        library_id: Option<i64>,
        event: &FsEvent,
        via: Option<&Path>,
        is_rename_half: bool,
    ) -> Option<PathProtectionHandle> {
        let registry = self.path_protection.as_ref()?;
        match &event.kind {
            FsEventKind::Renamed { from } => {
                let mut sources = Vec::with_capacity(2);
                sources.push(from.clone());
                if let Some(via_path) = via {
                    sources.push(via_path.to_path_buf());
                }
                Some(PathProtectionHandle::from(registry.protect_rename(
                    library_id,
                    sources,
                    [event.path.clone()],
                )))
            }
            FsEventKind::Deleted if is_rename_half => Some(PathProtectionHandle::from(
                registry.protect_rename(library_id, [event.path.clone()], std::iter::empty()),
            )),
            FsEventKind::Created if is_rename_half => Some(PathProtectionHandle::from(
                registry.protect_rename(library_id, std::iter::empty(), [event.path.clone()]),
            )),
            _ => None,
        }
    }

    pub(super) fn paired_rename(&self, incoming: &WatcherEvent, now: Instant) -> Option<FsEvent> {
        let tracker = incoming.tracker?;
        let event = &incoming.event;
        let library_id = event.library_id;
        self.pending.iter().find_map(|((_, path), entry)| {
            if entry.due_at <= now {
                return None;
            }
            let other = entry.structural.as_ref()?;
            if other.event.library_id != library_id || other.tracker != Some(tracker) {
                return None;
            }
            let (from, to) = match (&other.event.kind, &event.kind) {
                (FsEventKind::Deleted, FsEventKind::Created) => (path, &event.path),
                (FsEventKind::Created | FsEventKind::Renamed { .. }, FsEventKind::Deleted) => {
                    (&event.path, path)
                }
                _ => return None,
            };
            Some(FsEvent {
                library_id,
                path: to.clone(),
                kind: FsEventKind::Renamed { from: from.clone() },
            })
        })
    }

    fn is_rename_echo(&self, event: &FsEvent) -> bool {
        // A missing source reported as Modified is also treated as a deletion
        // by the scanner. Never dispatch either echo ahead of the migration.
        matches!(event.kind, FsEventKind::Deleted | FsEventKind::Modified)
            && self.pending.values().any(|entry| {
                entry.structural.as_ref().is_some_and(|pending| {
                    pending.event.library_id == event.library_id
                        && matches!(
                            &pending.event.kind,
                            FsEventKind::Renamed { from }
                                if from == &event.path || pending.via.as_ref() == Some(&event.path)
                        )
                })
            })
    }

    pub(super) fn push(&mut self, incoming: WatcherEvent, now: Instant) {
        let library_id = incoming.event.library_id;
        if let Some((first_seen, due)) = self.overflowed.get_mut(&library_id) {
            *due = (now + self.quiet).min(*first_seen + self.max_wait);
            // A parent delete can schedule recovery while a child move is
            // still pairing. Its matching half completes an existing entry.
            if self.paired_rename(&incoming, now).is_none() {
                return;
            }
        }
        if let Some(intent) = ManualIntent::from_kind(&incoming.event.kind) {
            self.push_manual(incoming.event, intent, now);
        } else if !self.is_rename_echo(&incoming.event) {
            let structural = self.pair_structural(incoming, now);
            self.push_structural(structural, now);
        }
    }

    fn push_manual(&mut self, event: FsEvent, intent: ManualIntent, now: Instant) {
        let key = (event.library_id, event.path);
        if let Some(existing) = self.pending.get_mut(&key) {
            existing.merge_manual(intent, now + self.quiet, self.max_wait);
        } else {
            self.insert_bounded(key, PendingEntry::new_manual(intent, now, self.quiet), now);
        }
    }

    fn pair_structural(&mut self, incoming: WatcherEvent, now: Instant) -> PendingStructural {
        let library_id = incoming.event.library_id;
        let paired = self.paired_rename(&incoming, now);
        let was_paired = paired.is_some();
        let incoming_guard = incoming.protection.clone();
        let incoming_is_directory = incoming.is_directory;
        let mut change = match paired {
            Some(paired_event) => WatcherEvent {
                event: paired_event,
                tracker: None,
                is_directory: incoming_is_directory,
                is_rename_half: false,
                verify_self_write: false,
                protection: None,
            },
            None => incoming,
        };
        let mut source_guard = None;
        let mut source_is_directory = false;
        let via = if let FsEventKind::Renamed { from } = &mut change.event.kind {
            let reported = from.clone();
            if let Some(consumed) = self.consume_source(library_id, from) {
                source_guard = consumed.protection;
                source_is_directory = consumed.is_directory;
            }
            (*from != reported).then_some(reported)
        } else {
            None
        };
        let protection = if was_paired || via.is_some() || change.protection.is_none() {
            self.protect_pending_paths(
                library_id,
                &change.event,
                via.as_deref(),
                change.is_rename_half,
            )
            .or(change.protection)
        } else {
            change.protection
        };
        // Release prior half-event / chain guards only after the combined guard
        // is active in the registry so concurrent scans never observe a gap.
        drop(source_guard);
        drop(incoming_guard);

        PendingStructural {
            event: change.event,
            via,
            tracker: change.tracker,
            is_directory: change.is_directory || source_is_directory,
            is_rename_half: change.is_rename_half,
            protection,
        }
    }

    fn push_structural(&mut self, structural: PendingStructural, now: Instant) {
        let library_id = structural.event.library_id;
        let key = (library_id, structural.event.path.clone());
        let due_at = now + self.quiet;
        if let Some(previous) = self.pending.get_mut(&key) {
            if let Some(displaced) = previous.merge_structural(
                &key.1,
                structural,
                due_at,
                self.max_wait,
                self.path_protection.as_ref(),
            ) {
                self.relocate_displaced_delete(library_id, displaced, now);
            }
            return;
        }
        self.insert_bounded(
            key,
            PendingEntry::new_structural(structural, now, self.quiet),
            now,
        );
    }

    fn relocate_displaced_delete(
        &mut self,
        library_id: Option<i64>,
        displaced: DisplacedDelete,
        now: Instant,
    ) {
        let deleted = FsEvent {
            library_id,
            path: displaced.path,
            kind: FsEventKind::Deleted,
        };
        if self.is_rename_echo(&deleted) {
            return;
        }
        let key = (library_id, deleted.path.clone());
        let protection = displaced.protection.or_else(|| {
            self.protect_pending_paths(library_id, &deleted, None, displaced.is_rename_half)
        });
        let structural = PendingStructural {
            event: deleted,
            via: None,
            tracker: displaced.tracker,
            is_directory: false,
            is_rename_half: displaced.is_rename_half,
            protection,
        };
        if let Some(existing) = self.pending.get_mut(&key) {
            match existing.structural.as_mut() {
                Some(previous) if matches!(previous.event.kind, FsEventKind::Deleted) => {
                    previous.merge_delete(structural);
                }
                // A newer live event at the original source takes precedence.
                Some(_) => {}
                None => {
                    existing.structural = Some(structural);
                    existing.touch(now + self.quiet, self.max_wait);
                }
            }
            return;
        }
        self.insert_bounded(
            key,
            PendingEntry::new_structural(structural, now, self.quiet),
            now,
        );
    }

    fn encloses_pending_rename(&self, deleted: &FsEvent) -> bool {
        matches!(deleted.kind, FsEventKind::Deleted)
            && self
                .pending
                .values()
                .filter_map(|entry| entry.structural.as_ref())
                .any(|pending| {
                    pending.event.library_id == deleted.library_id
                        && match &pending.event.kind {
                            FsEventKind::Renamed { from } => {
                                from.starts_with(&deleted.path)
                                    || pending.event.path.starts_with(&deleted.path)
                                    || pending
                                        .via
                                        .as_ref()
                                        .is_some_and(|via| via.starts_with(&deleted.path))
                            }
                            _ => {
                                pending.is_rename_half
                                    && pending.event.path.starts_with(&deleted.path)
                            }
                        }
                })
    }

    fn insert_bounded(&mut self, key: (Option<i64>, PathBuf), entry: PendingEntry, now: Instant) {
        let library_id = key.0;
        // A burst may exceed the raw queue size even when it drains promptly.
        // Collapse the noisiest library currently occupying `pending` to one
        // bounded full refresh so an innocent sibling library is never penalized.
        if self.pending.len() >= self.limit {
            // A parent removal must not evict the very move that owns its
            // descendants. Keep that move and coalesce the parent into recovery.
            if entry
                .structural
                .as_ref()
                .is_some_and(|s| self.encloses_pending_rename(&s.event))
            {
                self.overflowed.insert(library_id, (now, now + self.quiet));
                return;
            }
            let mut counts_by_lib = HashMap::<Option<i64>, (usize, Instant)>::new();
            for ((id, _), item) in &self.pending {
                counts_by_lib
                    .entry(*id)
                    .and_modify(|(count, earliest)| {
                        *count += 1;
                        if item.first_seen < *earliest {
                            *earliest = item.first_seen;
                        }
                    })
                    .or_insert((1, item.first_seen));
            }
            let (victim_lib_id, victim_first_seen) = counts_by_lib
                .into_iter()
                .max_by_key(|(id, (count, _))| (*count, *id == library_id))
                .map_or((library_id, now), |(id, (_, earliest))| (id, earliest));
            self.pending.retain(|(id, _), _| *id != victim_lib_id);
            let victim_due = (now + self.quiet).min(victim_first_seen + self.max_wait);
            self.overflowed
                .insert(victim_lib_id, (victim_first_seen, victim_due));
            if victim_lib_id == library_id {
                return;
            }
        }
        self.pending.insert(key, entry);
    }

    fn consume_source(
        &mut self,
        library_id: Option<i64>,
        from: &mut PathBuf,
    ) -> Option<ConsumedSource> {
        let key = (library_id, from.clone());
        let (source, remove_entry) = {
            let entry = self.pending.get_mut(&key)?;
            let source = entry.structural.take();
            let remove_entry = entry.manual == ManualIntent::None;
            (source, remove_entry)
        };
        if remove_entry {
            self.pending.remove(&key);
        }
        let source = source?;
        // Multiple moves in one quiet period still refer to the first row.
        match source.event.kind {
            FsEventKind::Renamed { from: original } => *from = original,
            FsEventKind::Deleted => *from = source.event.path,
            _ => {}
        }
        Some(ConsumedSource {
            is_directory: source.is_directory,
            protection: source.protection,
        })
    }

    #[cfg(test)]
    pub(super) fn pending_len(&self) -> usize {
        self.pending.len()
    }

    pub(super) fn next_due(&self) -> Option<Instant> {
        self.pending
            .values()
            .map(|p| p.due_at)
            .chain(self.overflowed.values().map(|(_, due)| *due))
            .min()
    }

    pub(super) fn drain_due_pending(&mut self, now: Option<Instant>) -> Vec<PendingFsEvent> {
        let mut drained = Vec::new();
        for ((library_id, key_path), entry) in self
            .pending
            .extract_if(|_, p| now.is_none_or(|t| p.due_at <= t))
        {
            entry.push_drained_into(library_id, key_path, &mut drained);
        }
        drained.extend(
            self.overflowed
                .extract_if(|_, (_, due)| now.is_none_or(|t| *due <= t))
                .map(|(id, _)| PendingFsEvent {
                    event: full_refresh_event(id),
                    is_directory: false,
                    protection: None,
                }),
        );
        drained
    }

    #[cfg(test)]
    pub(super) fn drain_due(&mut self, now: Option<Instant>) -> Vec<FsEvent> {
        self.drain_due_protected(now)
            .into_iter()
            .map(|debounced| debounced.event)
            .collect()
    }

    #[cfg(test)]
    pub(super) fn drain_due_protected(&mut self, now: Option<Instant>) -> Vec<DebouncedFsEvent> {
        let mut events: Vec<DebouncedFsEvent> = self
            .drain_due_pending(now)
            .into_iter()
            .filter_map(|pending| filter_pending_event(pending, false, false))
            .collect();
        events.sort_by_key(|debounced| flush_priority(&debounced.event.kind));
        events
    }
}

impl PendingStructural {
    fn merge_delete(&mut self, incoming: Self) {
        self.tracker = self.tracker.or(incoming.tracker);
        self.is_rename_half |= incoming.is_rename_half;
        self.is_directory |= incoming.is_directory;
        if self.protection.is_none() {
            self.protection = incoming.protection;
        }
    }

    fn redirect_delete(
        &mut self,
        from: &Path,
        key_path: &Path,
        registry: Option<&PathProtectionRegistry>,
        previous: Option<&PathProtectionHandle>,
    ) {
        let origin = from.to_owned();
        self.event.path = origin.clone();
        if let Some(reg) = registry.filter(|_| self.is_rename_half || self.tracker.is_some()) {
            self.protection = Some(PathProtectionHandle::from(reg.protect_pair(
                self.event.library_id,
                origin,
                key_path.to_path_buf(),
            )));
        } else if !self.is_rename_half && self.tracker.is_none() {
            self.protection = previous.cloned();
        }
    }

    fn merge(
        &mut self,
        key_path: &Path,
        mut incoming: Self,
        registry: Option<&PathProtectionRegistry>,
    ) -> Option<DisplacedDelete> {
        let mut displaced = None;
        // Keep the strongest event and its cookie through writes to the same
        // destination. Inotify may deliver Both before or after its two halves.
        match (&self.event.kind, &incoming.event.kind) {
            (FsEventKind::Renamed { .. }, FsEventKind::Modified) => return None,
            (FsEventKind::Renamed { .. }, FsEventKind::Created) => {
                // A second move may report To before From.
                self.tracker = incoming.tracker.or(self.tracker);
                self.is_rename_half |= incoming.is_rename_half;
                self.is_directory |= incoming.is_directory;
                return None;
            }
            (FsEventKind::Renamed { from }, FsEventKind::Renamed { from: next }) => {
                if from == next || self.via.as_ref() == Some(next) {
                    return None;
                }
                // A -> B, C -> B leaves C at B and removes A.
                displaced = Some(DisplacedDelete {
                    path: from.clone(),
                    tracker: None,
                    is_rename_half: false,
                    protection: None,
                });
            }
            (FsEventKind::Renamed { from }, FsEventKind::Deleted) => {
                // A -> B followed by From(B) or Delete(B) still refers to the
                // catalog at A. Keep B as the pending key for matching the next move.
                incoming.redirect_delete(from, key_path, registry, self.protection.as_ref());
            }
            (FsEventKind::Deleted, FsEventKind::Deleted) => {
                // A newer half event can supply a more recent tracker cookie.
                self.tracker = incoming.tracker.or(self.tracker);
                self.merge_delete(incoming);
                return None;
            }
            (_, FsEventKind::Modified) if self.tracker.is_some() => return None,
            (FsEventKind::Created, FsEventKind::Created)
                if self.tracker.is_some() && incoming.tracker.is_none() =>
            {
                self.is_directory |= incoming.is_directory;
                return None;
            }
            (FsEventKind::Deleted, _) if self.event.path != key_path => {
                // Key B currently holds Deleted(A) from Rename(A -> B) + Delete(B).
                // Relocate Deleted(A) back to key A so a subsequent event for B
                // never clobbers the pending deletion of A (preserving any tracker
                // cookie so an in-flight A -> B -> C chain still pairs).
                displaced = Some(DisplacedDelete {
                    path: self.event.path.clone(),
                    tracker: self.tracker,
                    is_rename_half: self.is_rename_half,
                    protection: self.protection.clone(),
                });
            }
            _ => {}
        }
        let preserve_dir = self.is_directory
            && self.event.path == incoming.event.path
            && matches!(incoming.event.kind, FsEventKind::Modified);
        self.event = incoming.event;
        self.via = incoming.via;
        self.tracker = incoming.tracker;
        self.is_directory = incoming.is_directory || preserve_dir;
        self.is_rename_half = incoming.is_rename_half;
        self.protection = incoming.protection;
        displaced
    }
}

pub(super) fn filter_pending_event(
    pending: PendingFsEvent,
    target_exists_as_dir: bool,
    from_exists_as_dir: bool,
) -> Option<DebouncedFsEvent> {
    let PendingFsEvent {
        event,
        is_directory,
        protection,
    } = pending;
    let target_is_dir = is_directory || target_exists_as_dir;
    match event.kind {
        FsEventKind::ManualRefresh | FsEventKind::ManualDirectoryRefresh => {
            Some(DebouncedFsEvent {
                event,
                protection: None,
            })
        }
        FsEventKind::Renamed { from } => {
            let from_is_temp =
                !from_exists_as_dir && !target_is_dir && has_temp_download_extension(&from);
            let to_is_temp = !target_is_dir && has_temp_download_extension(&event.path);
            if from == event.path {
                return (!to_is_temp).then_some(DebouncedFsEvent {
                    event: FsEvent {
                        library_id: event.library_id,
                        path: event.path,
                        kind: FsEventKind::Modified,
                    },
                    protection: None,
                });
            }
            match (from_is_temp, to_is_temp) {
                (true, true) => None,
                (true, false) => Some(DebouncedFsEvent {
                    event: FsEvent {
                        library_id: event.library_id,
                        path: event.path,
                        kind: FsEventKind::Created,
                    },
                    protection: None,
                }),
                (false, true) => Some(DebouncedFsEvent {
                    event: FsEvent {
                        library_id: event.library_id,
                        path: from,
                        kind: FsEventKind::Deleted,
                    },
                    protection: None,
                }),
                (false, false) => Some(DebouncedFsEvent {
                    event: FsEvent {
                        library_id: event.library_id,
                        path: event.path,
                        kind: FsEventKind::Renamed { from },
                    },
                    protection,
                }),
            }
        }
        FsEventKind::Created | FsEventKind::Modified | FsEventKind::Deleted => {
            if !target_is_dir && has_temp_download_extension(&event.path) {
                None
            } else {
                Some(DebouncedFsEvent {
                    event,
                    protection: None,
                })
            }
        }
    }
}
