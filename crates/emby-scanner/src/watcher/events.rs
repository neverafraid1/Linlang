//! Native event translation and early rename ownership.
use super::{
    FsEvent, FsEventKind, Path, PathBuf, PathProtectionHandle, WatcherEvent, full_refresh_event,
};
use emby_core::state::PathProtectionRegistry;
use notify::{
    Event as NotifyEvent, EventKind,
    event::{CreateKind, ModifyKind, RemoveKind, RenameMode},
};

/// Pure in-memory check (zero syscalls) on the native `notify` callback thread
/// and on raw external push channels before debounce insertion.
pub(super) fn is_self_write_candidate(path: &Path, kind: &FsEventKind) -> bool {
    matches!(kind, FsEventKind::Created | FsEventKind::Modified)
        && (crate::formats::is_nfo_file(path)
            || crate::formats::is_image_file(path)
            || crate::formats::is_subtitle_file(path)
            || crate::formats::is_mediainfo_sidecar_file(path))
        && crate::has_recent_linlang_self_write_candidate(path)
}

#[cfg(test)]
pub(super) fn map_notify_event(
    library_id: i64,
    roots: &[PathBuf],
    event: NotifyEvent,
) -> Vec<WatcherEvent> {
    map_notify_event_with_protection(library_id, roots, event, None)
}

fn map_native_both_rename(
    library_id: i64,
    roots: &[PathBuf],
    from: &Path,
    to: &Path,
    path_protection: Option<&PathProtectionRegistry>,
) -> Option<WatcherEvent> {
    let local = |path: &Path| roots.iter().any(|root| path.starts_with(root));
    let from_is_temp = crate::is_linlang_atomic_temp_path(from);
    let to_is_temp = crate::is_linlang_atomic_temp_path(to);
    if from_is_temp && to_is_temp {
        return None;
    }
    let (path, kind, protection) = if from_is_temp {
        if !local(to) {
            return None;
        }
        (to, FsEventKind::Modified, None)
    } else if to_is_temp {
        if !local(from) {
            return None;
        }
        (from, FsEventKind::Deleted, None)
    } else {
        match (local(from), local(to)) {
            (true, true) => {
                let protection = path_protection.map(|reg| {
                    PathProtectionHandle::from(reg.protect_pair(
                        Some(library_id),
                        from.to_path_buf(),
                        to.to_path_buf(),
                    ))
                });
                (
                    to,
                    FsEventKind::Renamed {
                        from: from.to_path_buf(),
                    },
                    protection,
                )
            }
            (true, false) => (from, FsEventKind::Deleted, None),
            (false, true) => (to, FsEventKind::Created, None),
            (false, false) => return None,
        }
    };
    let verify_self_write = is_self_write_candidate(path, &kind);
    Some(WatcherEvent {
        event: FsEvent {
            library_id: Some(library_id),
            path: path.to_path_buf(),
            kind,
        },
        tracker: None,
        is_directory: false,
        is_rename_half: false,
        verify_self_write,
        protection,
    })
}

/// One native watcher covers all roots of a single library. A backend reporting
/// both endpoints across a boundary contributes only the locally owned half.
pub(super) fn map_notify_event_with_protection(
    library_id: i64,
    roots: &[PathBuf],
    event: NotifyEvent,
    path_protection: Option<&PathProtectionRegistry>,
) -> Vec<WatcherEvent> {
    // Kernel queue overflow may have neither a path nor a useful event kind.
    // Use the same per-library debounce key as a raw channel overflow.
    if event.need_rescan() {
        return vec![full_refresh_event(Some(library_id)).into()];
    }
    let is_directory = matches!(
        event.kind,
        EventKind::Create(CreateKind::Folder) | EventKind::Remove(RemoveKind::Folder)
    );
    let (kind, tracker, is_rename_half) = match event.kind {
        EventKind::Modify(ModifyKind::Name(RenameMode::Both)) if event.paths.len() == 2 => {
            return map_native_both_rename(
                library_id,
                roots,
                &event.paths[0],
                &event.paths[1],
                path_protection,
            )
            .into_iter()
            .collect();
        }
        EventKind::Modify(ModifyKind::Name(RenameMode::From)) => {
            (FsEventKind::Deleted, event.tracker(), true)
        }
        EventKind::Modify(ModifyKind::Name(RenameMode::To)) => {
            (FsEventKind::Created, event.tracker(), true)
        }
        other => match map_event_kind(&other) {
            Some(kind) => (kind, None, false),
            None => return Vec::new(),
        },
    };
    event
        .paths
        .into_iter()
        .filter(|path| !crate::is_linlang_atomic_temp_path(path))
        .map(|path| {
            let verify_self_write = is_self_write_candidate(&path, &kind);
            let protection = if is_rename_half {
                path_protection.map(|reg| {
                    PathProtectionHandle::from(reg.protect_path(Some(library_id), path.clone()))
                })
            } else {
                None
            };
            WatcherEvent {
                event: FsEvent {
                    library_id: Some(library_id),
                    path,
                    kind: kind.clone(),
                },
                tracker,
                is_directory,
                is_rename_half,
                verify_self_write,
                protection,
            }
        })
        .collect()
}

/// Map notify event kinds to our internal FsEventKind.
pub(super) fn map_event_kind(kind: &EventKind) -> Option<FsEventKind> {
    match kind {
        EventKind::Create(_) => Some(FsEventKind::Created),
        EventKind::Modify(_) => Some(FsEventKind::Modified),
        EventKind::Remove(_) => Some(FsEventKind::Deleted),
        // Reading or playing a media file must not trigger a library rescan.
        EventKind::Access(_) => None,
        _ => Some(FsEventKind::Modified),
    }
}
