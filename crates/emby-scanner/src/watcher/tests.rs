use super::debounce::DebounceState;
use super::events::{map_event_kind, map_notify_event_with_protection};
use super::*;
use emby_core::state::PathProtectionRegistry;
use notify::{
    Event as NotifyEvent, EventKind,
    event::{CreateKind, ModifyKind, RemoveKind, RenameMode},
};
use std::{collections::HashSet, time::Duration};
use tokio::{sync::mpsc, time::Instant};

#[test]
fn access_events_do_not_schedule_scans() {
    assert!(map_event_kind(&EventKind::Access(notify::event::AccessKind::Any)).is_none());
}

const OLD: &str = "/media/one/old.mkv";
const NEW: &str = "/media/two/new.mkv";
const QUIET: Duration = Duration::from_secs(1);

fn native_move(mode: RenameMode, paths: &[&str], tracker: usize) -> NotifyEvent {
    let event = NotifyEvent::new(EventKind::Modify(ModifyKind::Name(mode))).set_tracker(tracker);
    paths
        .iter()
        .fold(event, |event, path| event.add_path(PathBuf::from(*path)))
}

fn native_burst(events: impl IntoIterator<Item = NotifyEvent>) -> Vec<FsEvent> {
    let now = Instant::now();
    let mut state = DebounceState::new(QUIET, QUIET * 4, 16, None);
    let roots = [PathBuf::from("/media/one"), PathBuf::from("/media/two")];
    for event in events {
        for change in map_notify_event_with_protection(10, &roots, event, None) {
            state.push(change, now);
        }
    }
    assert!(state.drain_due(Some(now)).is_empty());
    state.drain_due(Some(now + QUIET))
}

#[test]
fn native_rescan_flags_coalesce_even_without_paths() {
    let overflow = NotifyEvent::new(EventKind::Other).set_flag(notify::event::Flag::Rescan);
    let events = native_burst([overflow.clone(), overflow.add_path(PathBuf::from(OLD))]);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].library_id, Some(10));
    assert!(matches!(events[0].kind, FsEventKind::ManualRefresh));
}

fn assert_one_rename(events: &[FsEvent]) {
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].library_id, Some(10));
    assert_eq!(events[0].path, Path::new(NEW));
    assert!(matches!(
        &events[0].kind,
        FsEventKind::Renamed { from } if from == Path::new(OLD)
    ));
}

#[test]
fn native_both_suppresses_duplicate_from_and_to_in_either_order() {
    let from = native_move(RenameMode::From, &[OLD], 7);
    let to = native_move(RenameMode::To, &[NEW], 7);
    let both = native_move(RenameMode::Both, &[OLD, NEW], 7);
    assert_one_rename(&native_burst([both.clone()]));
    assert_one_rename(&native_burst([from.clone(), to.clone(), both.clone()]));
    assert_one_rename(&native_burst([both.clone(), from.clone(), to.clone()]));
    assert_one_rename(&native_burst([from, both, to]));
}

#[test]
fn native_second_rename_onto_same_destination_retires_first_source() {
    let other = "/media/one/other.mkv";
    let first = native_move(RenameMode::Both, &[OLD, NEW], 7);
    let second = native_move(RenameMode::Both, &[other, NEW], 8);
    let from = native_move(RenameMode::From, &[other], 8);
    let to = native_move(RenameMode::To, &[NEW], 8);
    for events in [
        native_burst([first.clone(), second]),
        native_burst([first.clone(), from.clone(), to.clone()]),
        native_burst([first, to, from]),
    ] {
        assert_eq!(events.len(), 2, "{events:?}");
        assert_eq!(events[0].path, Path::new(OLD));
        assert!(matches!(events[0].kind, FsEventKind::Deleted));
        assert_eq!(events[1].path, Path::new(NEW));
        assert!(matches!(
            &events[1].kind,
            FsEventKind::Renamed { from } if from == Path::new(other)
        ));
    }
}

#[test]
fn native_both_consumes_untracked_source_and_destination_echoes() {
    let removed = NotifyEvent::new(EventKind::Remove(notify::event::RemoveKind::Any))
        .add_path(PathBuf::from(OLD));
    let created = NotifyEvent::new(EventKind::Create(notify::event::CreateKind::Any))
        .add_path(PathBuf::from(NEW));
    let both = native_move(RenameMode::Both, &[OLD, NEW], 5);
    assert_one_rename(&native_burst([
        removed.clone(),
        created.clone(),
        both.clone(),
    ]));
    assert_one_rename(&native_burst([both, created, removed]));
}

#[test]
fn native_matching_tracker_pairs_halves_in_either_order() {
    let from = native_move(RenameMode::From, &[OLD], 19);
    let to = native_move(RenameMode::To, &[NEW], 19);
    assert_one_rename(&native_burst([from.clone(), to.clone()]));
    assert_one_rename(&native_burst([to, from]));
}

#[test]
fn native_unpaired_halves_expire_as_delete_and_create() {
    let events = native_burst([
        native_move(RenameMode::From, &[OLD], 1),
        native_move(RenameMode::To, &[NEW], 2),
    ]);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].path, Path::new(OLD));
    assert!(matches!(events[0].kind, FsEventKind::Deleted));
    assert_eq!(events[1].path, Path::new(NEW));
    assert!(matches!(events[1].kind, FsEventKind::Created));
}

#[test]
fn native_moves_across_libraries_split_even_with_the_same_cookie() {
    let now = Instant::now();
    let both = native_move(RenameMode::Both, &[OLD, NEW], 42);
    for (source, target) in [
        (both.clone(), both),
        (
            native_move(RenameMode::From, &[OLD], 42),
            native_move(RenameMode::To, &[NEW], 42),
        ),
    ] {
        let mut state = DebounceState::new(QUIET, QUIET * 4, 16, None);
        for change in
            map_notify_event_with_protection(10, &[PathBuf::from("/media/one")], source, None)
                .into_iter()
                .chain(map_notify_event_with_protection(
                    20,
                    &[PathBuf::from("/media/two")],
                    target,
                    None,
                ))
        {
            state.push(change, now);
        }
        let events = state.drain_due(Some(now + QUIET));
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].library_id, Some(10));
        assert_eq!(events[0].path, Path::new(OLD));
        assert!(matches!(events[0].kind, FsEventKind::Deleted));
        assert_eq!(events[1].library_id, Some(20));
        assert_eq!(events[1].path, Path::new(NEW));
        assert!(matches!(events[1].kind, FsEventKind::Created));
    }
}

#[test]
fn native_rename_chain_keeps_original_catalog_path() {
    let middle = "/media/one/middle.mkv";
    assert_one_rename(&native_burst([
        native_move(RenameMode::Both, &[OLD, middle], 7),
        native_move(RenameMode::From, &[middle], 8),
        native_move(RenameMode::To, &[NEW], 8),
        native_move(RenameMode::Both, &[middle, NEW], 8),
    ]));
}

fn closed_watcher_rx() -> mpsc::Receiver<WatcherEvent> {
    let (_tx, rx) = mpsc::channel(1);
    rx
}

#[tokio::test]
async fn debounce_flushes_pending_event_when_input_closes() {
    let (raw_tx, raw_rx) = mpsc::channel(2);
    let (debounced_tx, mut debounced_rx) = mpsc::channel(2);
    let library_id = 10_i64;
    raw_tx
        .send(FsEvent {
            library_id: Some(library_id),
            path: PathBuf::from("/media/movie.mkv"),
            kind: FsEventKind::Created,
        })
        .await
        .unwrap();
    drop(raw_tx);

    run_debounce_loop_with_protection(
        raw_rx,
        closed_watcher_rx(),
        debounced_tx,
        Duration::from_secs(60),
        Duration::from_secs(240),
        2,
        PathProtectionRegistry::new(),
        std::future::pending(),
    )
    .await;
    let debounced = debounced_rx.recv().await.unwrap();
    assert_eq!(debounced.event.library_id, Some(library_id));
    assert_eq!(debounced.event.path, PathBuf::from("/media/movie.mkv"));
    assert!(debounced_rx.recv().await.is_none());
}

#[tokio::test]
async fn shutdown_drains_both_inputs_even_with_live_senders() {
    let (raw_tx, raw_rx) = mpsc::channel(2);
    let (native_tx, native_rx) = mpsc::channel(2);
    let (tx, mut rx) = mpsc::channel(2);
    let event = |id| FsEvent {
        library_id: Some(id),
        path: PathBuf::from("/media/movie.mkv"),
        kind: FsEventKind::Created,
    };
    raw_tx.send(event(1)).await.unwrap();
    native_tx.send(WatcherEvent::from(event(2))).await.unwrap();
    run_debounce_loop_until(
        raw_rx,
        native_rx,
        tx,
        Duration::from_secs(30),
        Duration::from_secs(120),
        2,
        std::future::ready(()),
    )
    .await;
    assert!(raw_tx.is_closed() && native_tx.is_closed());
    let mut ids = Vec::new();
    while let Some(event) = rx.recv().await {
        ids.push(event.library_id);
    }
    ids.sort_unstable();
    assert_eq!(ids, vec![Some(1), Some(2)]);
}

#[test]
fn debounce_waits_for_the_latest_event_for_a_path() {
    let now = Instant::now();
    let mut state = DebounceState::new(QUIET, QUIET * 4, 4, None);
    let path = PathBuf::from("/media/movie.mkv");
    for (kind, at) in [
        (FsEventKind::Created, now),
        (FsEventKind::Modified, now + QUIET / 2),
    ] {
        state.push(
            FsEvent {
                library_id: None,
                path: path.clone(),
                kind,
            }
            .into(),
            at,
        );
    }
    assert!(state.drain_due(Some(now + QUIET)).is_empty());
    let events = state.drain_due(Some(now + QUIET + QUIET / 2));
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].path, path);
    assert!(matches!(events[0].kind, FsEventKind::Modified));
}

#[tokio::test]
async fn debounce_overflow_coalesces_a_library_to_one_full_refresh() {
    let (raw_tx, raw_rx) = mpsc::channel(8);
    let (debounced_tx, mut debounced_rx) = mpsc::channel(4);
    let task = tokio::spawn(run_debounce_loop_with_protection(
        raw_rx,
        closed_watcher_rx(),
        debounced_tx,
        Duration::from_millis(20),
        Duration::from_millis(80),
        1,
        PathProtectionRegistry::new(),
        std::future::pending(),
    ));
    let library_id = 10_i64;
    for path in ["/media/one.mkv", "/media/two.mkv", "/media/three.mkv"] {
        raw_tx
            .send(FsEvent {
                library_id: Some(library_id),
                path: PathBuf::from(path),
                kind: FsEventKind::Deleted,
            })
            .await
            .unwrap();
    }

    let debounced = tokio::time::timeout(Duration::from_millis(100), debounced_rx.recv())
        .await
        .expect("overflow should schedule one refresh")
        .expect("refresh event should be delivered");
    assert_eq!(debounced.event.library_id, Some(library_id));
    assert_eq!(debounced.event.path, PathBuf::from("/"));
    assert!(matches!(debounced.event.kind, FsEventKind::ManualRefresh));
    assert!(
        tokio::time::timeout(Duration::from_millis(30), debounced_rx.recv())
            .await
            .is_err()
    );

    drop(raw_tx);
    task.await.unwrap();
}

#[test]
fn debounce_flushes_at_max_wait_under_continuous_burst() {
    let now = Instant::now();
    let mut state = DebounceState::new(QUIET, QUIET * 2, 32, None);
    let dir = PathBuf::from("/media/TV/ShowA/Season 01");
    for step in 0..4 {
        let at = now + QUIET * step / 2;
        assert!(state.drain_due(Some(at)).is_empty());
        state.push(
            FsEvent {
                library_id: Some(10),
                path: dir.clone(),
                kind: FsEventKind::Created,
            }
            .into(),
            at,
        );
    }
    let events = state.drain_due(Some(now + QUIET * 2));
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].path, dir);
}

#[test]
fn enclosing_removal_keeps_the_child_rename_guard_even_at_capacity() {
    for limit in [1, 2] {
        let now = Instant::now();
        let registry = PathProtectionRegistry::new();
        let mut state = DebounceState::new(QUIET, QUIET * 4, limit, Some(registry.clone()));
        let from = PathBuf::from(OLD);
        state.push(
            FsEvent {
                library_id: Some(10),
                path: PathBuf::from(NEW),
                kind: FsEventKind::Renamed { from: from.clone() },
            }
            .into(),
            now,
        );
        state.push(
            FsEvent {
                library_id: Some(10),
                path: PathBuf::from("/media/one"),
                kind: FsEventKind::Deleted,
            }
            .into(),
            now,
        );
        assert!(registry.is_protected(10, &from));
        let events = state.drain_due_protected(None);
        assert_eq!(events.len(), 2);
        assert!(
            events
                .iter()
                .any(|e| matches!(e.event.kind, FsEventKind::Renamed { .. })
                    && e.protection.is_some())
        );
        assert!(registry.is_protected(10, &from));
        drop(events);
        assert!(registry.is_empty());
    }
}

#[test]
fn enclosing_removal_does_not_separate_rename_halves_at_capacity() {
    let now = Instant::now();
    let roots = [PathBuf::from("/media")];
    for (first, last) in [
        (
            native_move(RenameMode::From, &[OLD], 7),
            native_move(RenameMode::To, &[NEW], 7),
        ),
        (
            native_move(RenameMode::To, &[NEW], 7),
            native_move(RenameMode::From, &[OLD], 7),
        ),
    ] {
        let registry = PathProtectionRegistry::new();
        let mut state = DebounceState::new(QUIET, QUIET * 4, 1, Some(registry.clone()));
        let parent = NotifyEvent::new(EventKind::Remove(RemoveKind::Folder))
            .add_path(PathBuf::from("/media"));
        for native in [first, parent, last] {
            for change in map_notify_event_with_protection(10, &roots, native, Some(&registry)) {
                state.push(change, now);
            }
        }
        let events = state.drain_due_protected(None);
        assert_eq!(events.len(), 2);
        assert!(
            matches!(&events[0].event.kind, FsEventKind::Renamed { from } if from == Path::new(OLD))
        );
        assert!(matches!(events[1].event.kind, FsEventKind::ManualRefresh));
        assert!(registry.is_protected(10, Path::new(OLD)));
        assert!(registry.is_protected(10, Path::new(NEW)));
    }
}

#[tokio::test]
async fn debounce_flushes_deletes_before_creates_on_rename_burst() {
    // Run multiple iterations to overcome HashMap random iteration order.
    for _ in 0..8 {
        let (raw_tx, raw_rx) = mpsc::channel(8);
        let (debounced_tx, mut debounced_rx) = mpsc::channel(8);
        let library_id = 10_i64;

        raw_tx
            .send(FsEvent {
                library_id: Some(library_id),
                path: PathBuf::from("/media/Movies/NewDir"),
                kind: FsEventKind::Created,
            })
            .await
            .unwrap();
        raw_tx
            .send(FsEvent {
                library_id: Some(library_id),
                path: PathBuf::from("/media/Movies/OldDir/movie.mkv"),
                kind: FsEventKind::Deleted,
            })
            .await
            .unwrap();
        drop(raw_tx);

        run_debounce_loop_until(
            raw_rx,
            closed_watcher_rx(),
            debounced_tx,
            Duration::from_millis(20),
            Duration::from_millis(100),
            16,
            std::future::pending(),
        )
        .await;

        let first = debounced_rx.recv().await.unwrap();
        let second = debounced_rx.recv().await.unwrap();
        assert!(
            matches!(first.kind, FsEventKind::Deleted),
            "expected Deleted before Created on rename burst, got {:?} then {:?}",
            first.kind,
            second.kind
        );
        assert!(matches!(second.kind, FsEventKind::Created));
    }
}

#[tokio::test]
async fn debounce_preserves_renamed_source_when_modified_follows() {
    let (raw_tx, raw_rx) = mpsc::channel(8);
    let (debounced_tx, mut debounced_rx) = mpsc::channel(8);
    let library_id = 10_i64;

    raw_tx
        .send(FsEvent {
            library_id: Some(library_id),
            path: PathBuf::from("/media/Movies/New.mkv"),
            kind: FsEventKind::Renamed {
                from: PathBuf::from("/media/Movies/Old.mkv"),
            },
        })
        .await
        .unwrap();
    raw_tx
        .send(FsEvent {
            library_id: Some(library_id),
            path: PathBuf::from("/media/Movies/New.mkv"),
            kind: FsEventKind::Modified,
        })
        .await
        .unwrap();
    drop(raw_tx);

    run_debounce_loop_until(
        raw_rx,
        closed_watcher_rx(),
        debounced_tx,
        Duration::from_millis(20),
        Duration::from_millis(100),
        16,
        std::future::pending(),
    )
    .await;

    let flushed = debounced_rx.recv().await.unwrap();
    assert_eq!(flushed.path, PathBuf::from("/media/Movies/New.mkv"));
    assert!(matches!(
        flushed.kind,
        FsEventKind::Renamed { from } if from == *"/media/Movies/Old.mkv"
    ));
}

#[tokio::test]
async fn debounce_preserves_manual_refresh_when_modified_follows() {
    let (raw_tx, raw_rx) = mpsc::channel(8);
    let (debounced_tx, mut debounced_rx) = mpsc::channel(8);
    let library_id = 10_i64;

    raw_tx
        .send(FsEvent {
            library_id: Some(library_id),
            path: PathBuf::from("/media/Movies"),
            kind: FsEventKind::ManualRefresh,
        })
        .await
        .unwrap();
    raw_tx
        .send(FsEvent {
            library_id: Some(library_id),
            path: PathBuf::from("/media/Movies"),
            kind: FsEventKind::Modified,
        })
        .await
        .unwrap();
    drop(raw_tx);

    run_debounce_loop_until(
        raw_rx,
        closed_watcher_rx(),
        debounced_tx,
        Duration::from_millis(20),
        Duration::from_millis(100),
        16,
        std::future::pending(),
    )
    .await;

    let flushed = debounced_rx.recv().await.unwrap();
    assert_eq!(flushed.path, PathBuf::from("/media/Movies"));
    assert!(
        matches!(flushed.kind, FsEventKind::ManualRefresh),
        "ManualRefresh must not be downgraded to {:?} by a follow-up Modified event",
        flushed.kind
    );
}

#[test]
fn noisy_library_overflow_never_forces_innocent_library_into_full_rescan() {
    let now = Instant::now();
    let mut state = DebounceState::new(QUIET, QUIET * 4, 4, None);

    // Library 1 fills the entire debounce capacity (4 distinct paths).
    for idx in 0..4 {
        state.push(
            FsEvent {
                library_id: Some(1),
                path: PathBuf::from(format!("/media/lib1/ep{idx}.mkv")),
                kind: FsEventKind::Created,
            }
            .into(),
            now,
        );
    }
    assert_eq!(state.pending_len(), 4);

    // Innocent Library 2 emits a single incremental event.
    let lib2_path = PathBuf::from("/media/lib2/Inception (2010)/Inception.mkv");
    state.push(
        FsEvent {
            library_id: Some(2),
            path: lib2_path.clone(),
            kind: FsEventKind::Created,
        }
        .into(),
        now,
    );

    let drained = state.drain_due(Some(now + QUIET));
    assert_eq!(drained.len(), 2, "{drained:?}");

    let lib1_event = drained
        .iter()
        .find(|ev| ev.library_id == Some(1))
        .expect("noisy library 1 should coalesce to full refresh");
    assert_eq!(lib1_event.path, Path::new("/"));
    assert!(matches!(lib1_event.kind, FsEventKind::ManualRefresh));

    let lib2_event = drained
        .iter()
        .find(|ev| ev.library_id == Some(2))
        .expect("innocent library 2 must retain its exact incremental event");
    assert_eq!(lib2_event.path, lib2_path);
    assert!(matches!(lib2_event.kind, FsEventKind::Created));
}

#[tokio::test]
async fn ignores_linlang_atomic_temp_files_and_suppresses_self_writes_without_hiding_external_edits()
 {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    let roots = std::slice::from_ref(&root);
    let temp_path = root.join(".linlang-0123456789abcdef0123456789abcdef.tmp");
    let nfo_path = root.join("movie.nfo");

    // 1. Atomic temp file create / modify / rename-from events are ignored synchronously.
    let create_temp = NotifyEvent::new(EventKind::Create(notify::event::CreateKind::Any))
        .add_path(temp_path.clone());
    assert!(map_notify_event_with_protection(10, roots, create_temp, None).is_empty());
    let from_temp = native_move(RenameMode::From, &[temp_path.to_str().unwrap()], 99);
    assert!(map_notify_event_with_protection(10, roots, from_temp, None).is_empty());

    // 2. Self-written NFO via atomic_write_bytes is flagged non-blockingly on the callback
    //    thread (verify_self_write = true) and suppressed asynchronously in the debounce loop
    //    BEFORE inserting into DebounceState (even with capacity = 1!).
    let self_xml = b"<movie><year>2008</year></movie>";
    crate::atomic_write_bytes(&nfo_path, self_xml, "movie.nfo")
        .await
        .unwrap();

    let both_atomic = NotifyEvent::new(EventKind::Modify(ModifyKind::Name(RenameMode::Both)))
        .add_path(temp_path.clone())
        .add_path(nfo_path.clone());
    let mapped_both = map_notify_event_with_protection(10, roots, both_atomic, None);
    assert_eq!(mapped_both.len(), 1);
    assert!(
        mapped_both[0].verify_self_write,
        "callback must defer file digest verification without blocking"
    );
    let modify_echo =
        NotifyEvent::new(EventKind::Modify(ModifyKind::Any)).add_path(nfo_path.clone());
    let mapped_modify = map_notify_event_with_protection(10, roots, modify_echo, None);
    assert_eq!(mapped_modify.len(), 1);
    assert!(mapped_modify[0].verify_self_write);

    let (_raw_tx, raw_rx) = mpsc::channel(4);
    let (watcher_tx, watcher_rx) = mpsc::channel(8);
    let (debounced_tx, mut debounced_rx) = mpsc::channel(8);
    for ev in mapped_both.into_iter().chain(mapped_modify) {
        watcher_tx.send(ev).await.unwrap();
    }
    drop(watcher_tx);
    drop(_raw_tx);
    run_debounce_loop_until(
        raw_rx,
        watcher_rx,
        debounced_tx,
        Duration::from_secs(60),
        Duration::from_secs(120),
        1,
        std::future::pending(),
    )
    .await;
    assert!(
        debounced_rx.recv().await.is_none(),
        "self-write echoes must be suppressed asynchronously without overflowing DebounceState"
    );

    // 3. Immediate external edit via tokio::fs::write with IDENTICAL byte length is NEVER suppressed!
    let external_same_len = b"<movie><year>2009</year></movie>";
    assert_eq!(external_same_len.len(), self_xml.len());
    tokio::fs::write(&nfo_path, external_same_len)
        .await
        .unwrap();
    let external_modify =
        NotifyEvent::new(EventKind::Modify(ModifyKind::Any)).add_path(nfo_path.clone());
    let mapped = map_notify_event_with_protection(10, roots, external_modify, None);
    assert_eq!(mapped.len(), 1);
    assert!(mapped[0].verify_self_write);

    let (_raw_tx, raw_rx) = mpsc::channel(4);
    let (watcher_tx, watcher_rx) = mpsc::channel(4);
    let (debounced_tx, mut debounced_rx) = mpsc::channel(4);
    for ev in mapped {
        watcher_tx.send(ev).await.unwrap();
    }
    drop(watcher_tx);
    drop(_raw_tx);
    run_debounce_loop_until(
        raw_rx,
        watcher_rx,
        debounced_tx,
        Duration::from_secs(60),
        Duration::from_secs(120),
        4,
        std::future::pending(),
    )
    .await;
    let delivered = debounced_rx
        .recv()
        .await
        .expect("external edit with identical byte length must NOT be suppressed");
    assert_eq!(delivered.path, nfo_path);
    assert!(matches!(delivered.kind, FsEventKind::Modified));
}

#[test]
fn early_rename_protection_spans_debounce_pairing_and_transfers_on_drain() {
    let now = Instant::now();
    let registry = PathProtectionRegistry::new();
    let mut state = DebounceState::new(QUIET, QUIET * 4, 16, Some(registry.clone()));
    let roots = [PathBuf::from("/media/one"), PathBuf::from("/media/two")];

    // 1. Unpaired RenameMode::From registers early protection immediately.
    let from_dir = "/media/one/OldShow";
    let to_dir = "/media/two/NewShow";
    for ev in map_notify_event_with_protection(
        10,
        &roots,
        native_move(RenameMode::From, &[from_dir], 55),
        Some(&registry),
    ) {
        state.push(ev, now);
    }
    assert!(registry.is_protected(10, Path::new("/media/one/OldShow/Season 01/S01E01.mkv")));
    assert!(!registry.is_protected(10, Path::new("/media/one/OldShow2/S01E01.mkv")));

    // 2. Pairing with RenameMode::To keeps BOTH subtrees protected with zero gap.
    for ev in map_notify_event_with_protection(
        10,
        &roots,
        native_move(RenameMode::To, &[to_dir], 55),
        Some(&registry),
    ) {
        state.push(ev, now);
    }
    assert!(registry.is_protected(10, Path::new("/media/one/OldShow/S01E01.mkv")));
    assert!(registry.is_protected(10, Path::new("/media/two/NewShow/S01E01.mkv")));

    // 3. Drain transfers RAII guard onto DebouncedFsEvent so protection stays active
    //    across channel handoff until the guard is dropped.
    let drained = state.drain_due_protected(Some(now + QUIET));
    assert_eq!(drained.len(), 1);
    assert!(drained[0].protection.is_some());
    assert!(registry.is_protected(10, Path::new("/media/one/OldShow/S01E01.mkv")));
    assert!(registry.is_protected(10, Path::new("/media/two/NewShow/S01E01.mkv")));

    drop(drained);
    assert!(registry.is_empty());

    // 4. Unpaired half-rename protects while pending in debounce, then releases
    //    on flush as Deleted/Created so normal scanning/deletion is never blocked.
    for ev in map_notify_event_with_protection(
        10,
        &roots,
        native_move(RenameMode::To, &[NEW], 77),
        Some(&registry),
    ) {
        state.push(ev, now);
    }
    assert!(registry.is_protected(10, Path::new(NEW)));
    let drained = state.drain_due_protected(Some(now + QUIET));
    assert_eq!(drained.len(), 1);
    assert!(matches!(drained[0].event.kind, FsEventKind::Created));
    assert!(drained[0].protection.is_none());
    assert!(registry.is_empty());
}

#[test]
fn rename_then_delete_then_subsequent_event_relocates_deleted_source_without_clobbering() {
    let now = Instant::now();
    let a = "/media/one/a.mkv";
    let b = "/media/one/b.mkv";
    let c = "/media/one/c.mkv";

    // 1. Rename(A -> B) + Delete(B) + Create(B) must emit BOTH Deleted(A) AND Created(B).
    let events = native_burst([
        native_move(RenameMode::Both, &[a, b], 1),
        NotifyEvent::new(EventKind::Remove(RemoveKind::Any)).add_path(PathBuf::from(b)),
        NotifyEvent::new(EventKind::Create(CreateKind::Any)).add_path(PathBuf::from(b)),
    ]);
    assert_eq!(events.len(), 2, "{events:?}");
    assert_eq!(events[0].path, Path::new(a));
    assert!(matches!(events[0].kind, FsEventKind::Deleted));
    assert_eq!(events[1].path, Path::new(b));
    assert!(matches!(events[1].kind, FsEventKind::Created));

    // 2. Rename(A -> B) + Delete(B) + duplicate Delete(B) preserves Deleted(A).
    let events = native_burst([
        native_move(RenameMode::Both, &[a, b], 2),
        NotifyEvent::new(EventKind::Remove(RemoveKind::Any)).add_path(PathBuf::from(b)),
        NotifyEvent::new(EventKind::Remove(RemoveKind::Any)).add_path(PathBuf::from(b)),
    ]);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].path, Path::new(a));
    assert!(matches!(events[0].kind, FsEventKind::Deleted));

    // 3. Rename(A -> B) + Delete(B) + Rename(C -> B) emits Deleted(A) and Renamed(C -> B).
    let events = native_burst([
        native_move(RenameMode::Both, &[a, b], 3),
        NotifyEvent::new(EventKind::Remove(RemoveKind::Any)).add_path(PathBuf::from(b)),
        native_move(RenameMode::Both, &[c, b], 4),
    ]);
    assert_eq!(events.len(), 2, "{events:?}");
    assert_eq!(events[0].path, Path::new(a));
    assert!(matches!(events[0].kind, FsEventKind::Deleted));
    assert_eq!(events[1].path, Path::new(b));
    assert!(matches!(
        &events[1].kind,
        FsEventKind::Renamed { from } if from == Path::new(c)
    ));

    // 4. Rename(A -> B) + From(B, t) + intervening Create(B) + To(C, t)
    //    preserves A -> C chain AND keeps Created(B).
    let events = native_burst([
        native_move(RenameMode::Both, &[a, b], 5),
        native_move(RenameMode::From, &[b], 6),
        NotifyEvent::new(EventKind::Create(CreateKind::Any)).add_path(PathBuf::from(b)),
        native_move(RenameMode::To, &[c], 6),
    ]);
    assert_eq!(events.len(), 2, "{events:?}");
    assert_eq!(events[0].path, Path::new(c));
    assert!(matches!(
        &events[0].kind,
        FsEventKind::Renamed { from } if from == Path::new(a)
    ));
    assert_eq!(events[1].path, Path::new(b));
    assert!(matches!(events[1].kind, FsEventKind::Created));

    // 5. Rename(A -> B) + Delete(B) + newer Created(A) + Created(B) must not
    //    let the older displaced Deleted(A) overwrite the newer Created(A).
    let mut state = DebounceState::new(QUIET, QUIET * 4, 16, None);
    let roots = [PathBuf::from("/media/one")];
    for ev in [
        native_move(RenameMode::Both, &[a, b], 7),
        NotifyEvent::new(EventKind::Remove(RemoveKind::Any)).add_path(PathBuf::from(b)),
        NotifyEvent::new(EventKind::Create(CreateKind::Any)).add_path(PathBuf::from(a)),
        NotifyEvent::new(EventKind::Create(CreateKind::Any)).add_path(PathBuf::from(b)),
    ] {
        for change in map_notify_event_with_protection(10, &roots, ev, None) {
            state.push(change, now);
        }
    }
    let events = state.drain_due(Some(now + QUIET));
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(
        events
            .iter()
            .all(|ev| matches!(ev.kind, FsEventKind::Created))
    );
    let paths: HashSet<&Path> = events.iter().map(|ev| ev.path.as_path()).collect();
    assert!(paths.contains(Path::new(a)) && paths.contains(Path::new(b)));
}

#[test]
fn temp_download_filter_runs_after_rename_pairing_and_preserves_directories() {
    let temp_part = "/media/one/movie.mkv.part";
    let temp_qb = "/media/one/movie.mkv.!qB";
    let temp_cr = "/media/one/movie.mkv.crdownload";
    let temp_aria = "/media/one/movie.mkv.aria2";
    let media = "/media/one/movie.mkv";
    let other_media = "/media/two/movie_final.mkv";

    // 1. Standalone temp file events are suppressed.
    for temp_path in [temp_part, temp_qb, temp_cr, temp_aria] {
        let events = native_burst([
            NotifyEvent::new(EventKind::Create(CreateKind::File))
                .add_path(PathBuf::from(temp_path)),
            NotifyEvent::new(EventKind::Modify(ModifyKind::Any)).add_path(PathBuf::from(temp_path)),
        ]);
        assert!(
            events.is_empty(),
            "temp file {temp_path} should be filtered"
        );
    }

    // 2. temp -> media (Both, From+To, out-of-order To+From) becomes Created(media).
    for burst in [
        vec![native_move(RenameMode::Both, &[temp_part, media], 1)],
        vec![
            native_move(RenameMode::From, &[temp_qb], 2),
            native_move(RenameMode::To, &[media], 2),
        ],
        vec![
            native_move(RenameMode::To, &[media], 3),
            native_move(RenameMode::From, &[temp_cr], 3),
        ],
    ] {
        let events = native_burst(burst);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].path, Path::new(media));
        assert!(matches!(events[0].kind, FsEventKind::Created));
    }

    // 3. media -> temp (Both, From+To, To+From) becomes Deleted(media).
    for burst in [
        vec![native_move(RenameMode::Both, &[media, temp_part], 4)],
        vec![
            native_move(RenameMode::From, &[media], 5),
            native_move(RenameMode::To, &[temp_qb], 5),
        ],
        vec![
            native_move(RenameMode::To, &[temp_aria], 6),
            native_move(RenameMode::From, &[media], 6),
        ],
    ] {
        let events = native_burst(burst);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].path, Path::new(media));
        assert!(matches!(events[0].kind, FsEventKind::Deleted));
    }

    // 4. media -> temp -> media (same path) normalizes cleanly to Modified(media).
    let events = native_burst([
        native_move(RenameMode::Both, &[media, temp_part], 7),
        native_move(RenameMode::Both, &[temp_part, media], 8),
    ]);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].path, Path::new(media));
    assert!(matches!(events[0].kind, FsEventKind::Modified));

    // 5. media -> temp -> other_media collapses into atomic Renamed(media -> other_media).
    let events = native_burst([
        native_move(RenameMode::Both, &[media, temp_part], 9),
        native_move(RenameMode::Both, &[temp_part, other_media], 10),
    ]);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].path, Path::new(other_media));
    assert!(matches!(
        &events[0].kind,
        FsEventKind::Renamed { from } if from == Path::new(media)
    ));

    // 6. Extensionless directories and explicit Folder events ending in `.tmp` are NEVER stripped.
    let folder_events = native_burst([
        NotifyEvent::new(EventKind::Create(CreateKind::Folder))
            .add_path(PathBuf::from("/media/one/ShowDir")),
        NotifyEvent::new(EventKind::Create(CreateKind::Folder))
            .add_path(PathBuf::from("/media/one/RealFolder.tmp")),
    ]);
    assert_eq!(folder_events.len(), 2, "{folder_events:?}");
}

#[tokio::test]
async fn debounce_loop_preserves_real_directory_ending_in_tmp() {
    let dir = tempfile::tempdir().unwrap();
    let real_tmp_dir = dir.path().join("Show.tmp");
    tokio::fs::create_dir_all(&real_tmp_dir).await.unwrap();
    let fake_tmp_file = dir.path().join("download.mkv.tmp");
    tokio::fs::write(&fake_tmp_file, b"partial").await.unwrap();

    let (raw_tx, raw_rx) = mpsc::channel(4);
    let (debounced_tx, mut debounced_rx) = mpsc::channel(4);
    let registry = PathProtectionRegistry::new();

    raw_tx
        .send(FsEvent {
            library_id: Some(10),
            path: real_tmp_dir.clone(),
            kind: FsEventKind::Created,
        })
        .await
        .unwrap();
    raw_tx
        .send(FsEvent {
            library_id: Some(10),
            path: fake_tmp_file,
            kind: FsEventKind::Created,
        })
        .await
        .unwrap();
    drop(raw_tx);

    run_debounce_loop_with_protection(
        raw_rx,
        closed_watcher_rx(),
        debounced_tx,
        Duration::from_secs(60),
        Duration::from_secs(120),
        16,
        registry,
        std::future::pending(),
    )
    .await;

    let delivered = debounced_rx
        .recv()
        .await
        .expect("real .tmp directory must not be stripped");
    assert_eq!(delivered.event.path, real_tmp_dir);
    assert!(matches!(delivered.event.kind, FsEventKind::Created));
    assert!(
        debounced_rx.recv().await.is_none(),
        "regular .tmp file must be filtered"
    );
}

#[test]
fn debounce_preserves_manual_directory_refresh_and_upgrades_on_full_manual_refresh() {
    let now = Instant::now();
    let mut state = DebounceState::new(QUIET, QUIET * 4, 16, None);
    let dir = PathBuf::from("/media/Movies/Action");

    // ManualDirectoryRefresh is NOT downgraded by follow-up Modified/Created/Deleted.
    state.push(
        FsEvent {
            library_id: Some(10),
            path: dir.clone(),
            kind: FsEventKind::ManualDirectoryRefresh,
        }
        .into(),
        now,
    );
    state.push(
        FsEvent {
            library_id: Some(10),
            path: dir.clone(),
            kind: FsEventKind::Modified,
        }
        .into(),
        now,
    );
    let drained = state.drain_due(Some(now + QUIET));
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].path, dir);
    assert!(matches!(
        drained[0].kind,
        FsEventKind::ManualDirectoryRefresh
    ));

    // Full ManualRefresh on same path upgrades ManualDirectoryRefresh, and reverse does not downgrade.
    state.push(
        FsEvent {
            library_id: Some(10),
            path: dir.clone(),
            kind: FsEventKind::ManualDirectoryRefresh,
        }
        .into(),
        now,
    );
    state.push(
        FsEvent {
            library_id: Some(10),
            path: dir.clone(),
            kind: FsEventKind::ManualRefresh,
        }
        .into(),
        now,
    );
    state.push(
        FsEvent {
            library_id: Some(10),
            path: dir.clone(),
            kind: FsEventKind::ManualDirectoryRefresh,
        }
        .into(),
        now,
    );
    let upgraded = state.drain_due(Some(now + QUIET));
    assert_eq!(upgraded.len(), 1);
    assert!(matches!(upgraded[0].kind, FsEventKind::ManualRefresh));
}

#[test]
fn manual_directory_refresh_preserves_renamed_and_protection_handle_in_both_orders() {
    let now = Instant::now();
    let dir_a = PathBuf::from("/media/one/ShowA");
    let dir_b = PathBuf::from("/media/one/ShowB");
    let roots = [PathBuf::from("/media/one")];

    for rename_first in [true, false] {
        let registry = PathProtectionRegistry::new();
        let mut state = DebounceState::new(QUIET, QUIET * 4, 16, Some(registry.clone()));
        let rename_ev = map_notify_event_with_protection(
            10,
            &roots,
            native_move(
                RenameMode::Both,
                &[dir_a.to_str().unwrap(), dir_b.to_str().unwrap()],
                31,
            ),
            Some(&registry),
        );
        let manual_ev = WatcherEvent::from(FsEvent {
            library_id: Some(10),
            path: dir_b.clone(),
            kind: FsEventKind::ManualDirectoryRefresh,
        });
        if rename_first {
            for ev in rename_ev {
                state.push(ev, now);
            }
            state.push(manual_ev, now);
        } else {
            state.push(manual_ev, now);
            for ev in rename_ev {
                state.push(ev, now);
            }
        }
        assert!(
            registry.is_protected(10, &dir_a.join("S01E01.mkv"))
                && registry.is_protected(10, &dir_b.join("S01E01.mkv")),
            "rename protection must remain active while debounced (rename_first={rename_first})"
        );

        let drained = state.drain_due_protected(Some(now + QUIET));
        assert_eq!(
            drained.len(),
            2,
            "expected Renamed + ManualDirectoryRefresh (rename_first={rename_first}): {drained:?}"
        );
        assert_eq!(drained[0].event.path, dir_b);
        assert!(matches!(
            &drained[0].event.kind,
            FsEventKind::Renamed { from } if from == &dir_a
        ));
        assert!(
            drained[0].protection.is_some(),
            "PathProtectionHandle must transfer on Renamed event (rename_first={rename_first})"
        );
        assert!(
            registry.is_protected(10, &dir_a.join("S01E01.mkv"))
                && registry.is_protected(10, &dir_b.join("S01E01.mkv"))
        );
        assert_eq!(drained[1].event.path, dir_b);
        assert!(matches!(
            drained[1].event.kind,
            FsEventKind::ManualDirectoryRefresh
        ));
        assert!(drained[1].protection.is_none());
        drop(drained);
        assert!(registry.is_empty());
    }
}

#[test]
fn manual_directory_refresh_preserves_deleted_and_collapses_created_in_both_orders() {
    let now = Instant::now();
    let dir_b = PathBuf::from("/media/one/ShowB");
    let dir_d = PathBuf::from("/media/one/RemovedDir");

    // 1. ManualDirectoryRefresh(D) + Deleted(D) AND reverse order MUST flush BOTH
    //    with Deleted(0) < ManualDirectoryRefresh(3).
    for manual_first in [true, false] {
        let mut state = DebounceState::new(QUIET, QUIET * 4, 16, None);
        let manual_ev = WatcherEvent::from(FsEvent {
            library_id: Some(10),
            path: dir_d.clone(),
            kind: FsEventKind::ManualDirectoryRefresh,
        });
        let delete_ev = WatcherEvent::from(FsEvent {
            library_id: Some(10),
            path: dir_d.clone(),
            kind: FsEventKind::Deleted,
        });
        if manual_first {
            state.push(manual_ev, now);
            state.push(delete_ev, now);
        } else {
            state.push(delete_ev, now);
            state.push(manual_ev, now);
        }

        let drained = state.drain_due(Some(now + QUIET));
        assert_eq!(
            drained.len(),
            2,
            "expected Deleted + ManualDirectoryRefresh (manual_first={manual_first}): {drained:?}"
        );
        assert_eq!(drained[0].path, dir_d);
        assert!(matches!(drained[0].kind, FsEventKind::Deleted));
        assert_eq!(drained[1].path, dir_d);
        assert!(matches!(
            drained[1].kind,
            FsEventKind::ManualDirectoryRefresh
        ));
    }

    // 2. Created + ManualDirectoryRefresh collapses to 1 ManualDirectoryRefresh in either order.
    for created_first in [true, false] {
        let mut state = DebounceState::new(QUIET, QUIET * 4, 16, None);
        let created = WatcherEvent::from(FsEvent {
            library_id: Some(10),
            path: dir_b.clone(),
            kind: FsEventKind::Created,
        });
        let manual = WatcherEvent::from(FsEvent {
            library_id: Some(10),
            path: dir_b.clone(),
            kind: FsEventKind::ManualDirectoryRefresh,
        });
        if created_first {
            state.push(created, now);
            state.push(manual, now);
        } else {
            state.push(manual, now);
            state.push(created, now);
        }
        let drained = state.drain_due(Some(now + QUIET));
        assert_eq!(drained.len(), 1, "{drained:?}");
        assert!(matches!(
            drained[0].kind,
            FsEventKind::ManualDirectoryRefresh
        ));
    }
}

#[tokio::test]
async fn suppresses_self_written_mediainfo_sidecars_without_hiding_external_edits() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    let roots = std::slice::from_ref(&root);
    let temp_path = root.join(".linlang-0123456789abcdef0123456789abcdef.tmp");
    let dash_sidecar = root.join("Movie-mediainfo.json");
    let dot_sidecar = root.join("Movie.mediainfo.json");
    let plain_json = root.join("notes.json");

    let payload = br#"{"streams":[{"codec":"hevc"}]}"#;
    for path in [&dash_sidecar, &dot_sidecar, &plain_json] {
        crate::atomic_write_bytes(path, payload, "mediainfo.json")
            .await
            .unwrap();
    }

    // Ordinary JSON files are not mediainfo sidecars and never trigger self-write verification.
    let plain_event =
        NotifyEvent::new(EventKind::Modify(ModifyKind::Any)).add_path(plain_json.clone());
    let plain_mapped = map_notify_event_with_protection(10, roots, plain_event, None);
    assert_eq!(plain_mapped.len(), 1);
    assert!(!plain_mapped[0].verify_self_write);

    // Both `<stem>-mediainfo.json` and `<stem>.mediainfo.json` are flagged as self-write
    // candidates on rename/modify and suppressed asynchronously in the debounce loop.
    let (_raw_tx, raw_rx) = mpsc::channel(4);
    let (watcher_tx, watcher_rx) = mpsc::channel(8);
    let (debounced_tx, mut debounced_rx) = mpsc::channel(8);
    for sidecar in [&dash_sidecar, &dot_sidecar] {
        let rename_both = NotifyEvent::new(EventKind::Modify(ModifyKind::Name(RenameMode::Both)))
            .add_path(temp_path.clone())
            .add_path(sidecar.clone());
        let mapped_both = map_notify_event_with_protection(10, roots, rename_both, None);
        assert_eq!(mapped_both.len(), 1);
        assert!(mapped_both[0].verify_self_write, "{}", sidecar.display());

        let modify = NotifyEvent::new(EventKind::Modify(ModifyKind::Any)).add_path(sidecar.clone());
        let mapped_modify = map_notify_event_with_protection(10, roots, modify, None);
        assert_eq!(mapped_modify.len(), 1);
        assert!(mapped_modify[0].verify_self_write, "{}", sidecar.display());

        for ev in mapped_both.into_iter().chain(mapped_modify) {
            watcher_tx.send(ev).await.unwrap();
        }
    }
    drop(watcher_tx);
    drop(_raw_tx);
    run_debounce_loop_until(
        raw_rx,
        watcher_rx,
        debounced_tx,
        Duration::from_secs(60),
        Duration::from_secs(120),
        2,
        std::future::pending(),
    )
    .await;
    assert!(
        debounced_rx.recv().await.is_none(),
        "self-written mediainfo sidecar echoes must be suppressed"
    );

    // External modification with identical byte length must NOT be suppressed.
    let external_payload = br#"{"streams":[{"codec":"h264"}]}"#;
    assert_eq!(external_payload.len(), payload.len());
    tokio::fs::write(&dash_sidecar, external_payload)
        .await
        .unwrap();
    let external_event =
        NotifyEvent::new(EventKind::Modify(ModifyKind::Any)).add_path(dash_sidecar.clone());
    let mapped = map_notify_event_with_protection(10, roots, external_event, None);
    assert_eq!(mapped.len(), 1);
    assert!(mapped[0].verify_self_write);

    let (_raw_tx, raw_rx) = mpsc::channel(4);
    let (watcher_tx, watcher_rx) = mpsc::channel(4);
    let (debounced_tx, mut debounced_rx) = mpsc::channel(4);
    for ev in mapped {
        watcher_tx.send(ev).await.unwrap();
    }
    drop(watcher_tx);
    drop(_raw_tx);
    run_debounce_loop_until(
        raw_rx,
        watcher_rx,
        debounced_tx,
        Duration::from_secs(60),
        Duration::from_secs(120),
        4,
        std::future::pending(),
    )
    .await;
    let delivered = debounced_rx
        .recv()
        .await
        .expect("external edit to mediainfo sidecar must not be suppressed");
    assert_eq!(delivered.path, dash_sidecar);
    assert!(matches!(delivered.kind, FsEventKind::Modified));
}

#[tokio::test]
async fn raw_rx_suppresses_over_1000_self_written_sidecars_before_debounce_without_full_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    let library_id = 42_i64;
    let sidecar_count = 1_100_usize;

    let (raw_tx, raw_rx) = mpsc::channel(4_096);
    let (debounced_tx, mut debounced_rx) = mpsc::channel(16);

    for idx in 0..sidecar_count {
        let path = match idx % 3 {
            0 => root.join(format!("movie-{idx}.nfo")),
            1 => root.join(format!("movie-{idx}-poster.jpg")),
            _ => root.join(format!("movie-{idx}.zh.srt")),
        };
        let payload = format!("linlang-sidecar-payload-{idx}");
        crate::atomic_write_bytes(&path, payload.as_bytes(), "sidecar")
            .await
            .unwrap();

        let temp_path = root.join(format!(".linlang-{idx:032x}.tmp"));
        // Simulate CloudDrive2 push burst: temp staging write + atomic rename + modified echo.
        raw_tx
            .send(FsEvent {
                library_id: Some(library_id),
                path: temp_path.clone(),
                kind: FsEventKind::Created,
            })
            .await
            .unwrap();
        raw_tx
            .send(FsEvent {
                library_id: Some(library_id),
                path: path.clone(),
                kind: FsEventKind::Renamed { from: temp_path },
            })
            .await
            .unwrap();
        raw_tx
            .send(FsEvent {
                library_id: Some(library_id),
                path,
                kind: FsEventKind::Modified,
            })
            .await
            .unwrap();
    }
    drop(raw_tx);

    run_debounce_loop_until(
        raw_rx,
        closed_watcher_rx(),
        debounced_tx,
        Duration::from_secs(60),
        Duration::from_secs(120),
        1_000,
        std::future::pending(),
    )
    .await;

    assert!(
        debounced_rx.recv().await.is_none(),
        "over 1,000 CD2 raw_rx self-write sidecar events must be dropped before DebounceState without triggering ManualRefresh"
    );

    // An immediate external edit on one of those sidecars via raw_rx must still be delivered.
    let edited_nfo = root.join("movie-0.nfo");
    tokio::fs::write(&edited_nfo, b"<movie><title>User Edited</title></movie>")
        .await
        .unwrap();
    let (raw_tx2, raw_rx2) = mpsc::channel(4);
    let (debounced_tx2, mut debounced_rx2) = mpsc::channel(4);
    raw_tx2
        .send(FsEvent {
            library_id: Some(library_id),
            path: edited_nfo.clone(),
            kind: FsEventKind::Modified,
        })
        .await
        .unwrap();
    drop(raw_tx2);

    run_debounce_loop_until(
        raw_rx2,
        closed_watcher_rx(),
        debounced_tx2,
        Duration::from_secs(60),
        Duration::from_secs(120),
        1_000,
        std::future::pending(),
    )
    .await;
    let delivered = debounced_rx2
        .recv()
        .await
        .expect("external edit over raw_rx must not be suppressed");
    assert_eq!(delivered.path, edited_nfo);
    assert!(matches!(delivered.kind, FsEventKind::Modified));
    assert!(debounced_rx2.recv().await.is_none());
}
