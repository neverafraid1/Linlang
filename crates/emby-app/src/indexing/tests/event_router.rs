use super::*;
use crate::indexing::{
    dispatcher::close_scan_queue, existing_item_needs_metadata_refresh, planner, take_scan_request,
};
use emby_core::library_options::effective_library_options;
use emby_core::state::FsEvent;
use emby_library::hierarchy::HierarchyItem;
use emby_library::mount::{MountProtectionState, with_mount_protection};
use std::time::Duration;

#[tokio::test]
async fn per_library_event_router_never_blocks_library_b_when_library_a_holds_scan_lock()
-> anyhow::Result<()> {
    let state = crate::runtime::tests::test_state();
    let indexer = state.indexer();
    let pending_scans = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
    let scan_notify = Arc::new(tokio::sync::Notify::new());
    let (deleted_tx, _deleted_rx) = mpsc::channel(16);
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (_jobs_tx, jobs_shutdown_rx) = watch::channel(false);
    let (debounced_tx, debounced_rx) = mpsc::channel(16);
    let (events_done, events_drained) = oneshot::channel();

    let lib_a = 101_i64;
    let lib_b = 202_i64;

    // Hold Library A's scan lock to simulate an active scan stalling A's mutation worker.
    let lock_a = state.indexing.library_scan_lock(lib_a);
    let _held_a = lock_a.lock().await;

    let ctx = EventRouterContext {
        state: indexer,
        pending_scans: Arc::clone(&pending_scans),
        scan_notify: Arc::clone(&scan_notify),
        deleted_media_tx: deleted_tx,
        mount_protection: Arc::clone(&protection),
        rename_handoffs: Arc::new(std::sync::Mutex::new(RenameHandoffStore::default())),
        shutdown_rx,
        jobs_shutdown_rx,
    };
    let router = tokio::spawn(run_fs_event_router(debounced_rx, ctx, events_done));

    // Send a Rename for blocked Library A (acquires lock_a -> parks Library A's worker),
    // followed by a Created event for healthy Library B!
    let path_protection = with_mount_protection(&protection, |g| g.path_protection());
    let a_guard = PathProtectionHandle::from(path_protection.protect_pair(
        Some(lib_a),
        PathBuf::from("/media/a/old.mkv"),
        PathBuf::from("/media/a/new.mkv"),
    ));
    debounced_tx
        .send(DebouncedFsEvent {
            event: FsEvent {
                library_id: Some(lib_a),
                path: PathBuf::from("/media/a/new.mkv"),
                kind: FsEventKind::Renamed {
                    from: PathBuf::from("/media/a/old.mkv"),
                },
            },
            protection: Some(a_guard),
        })
        .await?;
    let lib_b_path = PathBuf::from("/media/b/fresh.mkv");
    debounced_tx
        .send(DebouncedFsEvent::from(FsEvent {
            library_id: Some(lib_b),
            path: lib_b_path.clone(),
            kind: FsEventKind::Created,
        }))
        .await?;

    // Library B MUST wake `scan_notify` and enqueue its scan promptly while Library A
    // is STILL holding `lock_a`!
    let req = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let notified = scan_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(req) = take_scan_request(&pending_scans).await {
                return req;
            }
            notified.await;
        }
    })
    .await?;
    assert_eq!(req.library_id, Some(lib_b));
    assert_eq!(req.incremental_paths, Some(HashSet::from([lib_b_path])));

    // Shut down cleanly while Library A's worker is still parked on `lock_a`:
    // shutdown wakes Library A's lock wait, releases protection, and records interrupted work.
    shutdown_tx.send_replace(true);
    drop(debounced_tx);
    tokio::time::timeout(Duration::from_secs(2), router).await??;
    let interrupted = tokio::time::timeout(Duration::from_secs(2), events_drained).await??;
    assert!(interrupted.contains_key(&Some(lib_a)));
    assert!(path_protection.is_empty());
    Ok(())
}

#[tokio::test]
async fn manual_directory_refresh_preserves_scoped_metadata_refresh_without_full_scan_or_mixing()
-> anyhow::Result<()> {
    let state = crate::runtime::tests::test_state();
    let indexer = state.indexer();
    let pending_scans = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
    let scan_notify = Arc::new(tokio::sync::Notify::new());
    let (deleted_tx, _deleted_rx) = mpsc::channel(16);
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (_jobs_tx, jobs_shutdown_rx) = watch::channel(false);
    let (debounced_tx, debounced_rx) = mpsc::channel(16);
    let (events_done, _events_drained) = oneshot::channel();

    let ctx = EventRouterContext {
        state: indexer,
        pending_scans: Arc::clone(&pending_scans),
        scan_notify: Arc::clone(&scan_notify),
        deleted_media_tx: deleted_tx,
        mount_protection: protection,
        rename_handoffs: Arc::new(std::sync::Mutex::new(RenameHandoffStore::default())),
        shutdown_rx,
        jobs_shutdown_rx,
    };
    let router = tokio::spawn(run_fs_event_router(debounced_rx, ctx, events_done));

    let lib_id = 77_i64;
    let scoped_dir = PathBuf::from("/media/movies/Action");
    let unrelated_file = PathBuf::from("/media/movies/Drama/film.mkv");

    debounced_tx
        .send(DebouncedFsEvent::from(FsEvent {
            library_id: Some(lib_id),
            path: scoped_dir.clone(),
            kind: FsEventKind::ManualDirectoryRefresh,
        }))
        .await?;
    debounced_tx
        .send(DebouncedFsEvent::from(FsEvent {
            library_id: Some(lib_id),
            path: unrelated_file.clone(),
            kind: FsEventKind::Created,
        }))
        .await?;
    drop(debounced_tx);
    tokio::time::timeout(Duration::from_secs(2), router).await??;
    shutdown_tx.send_replace(true);

    let mut drained = Vec::new();
    while let Some(req) = take_scan_request(&pending_scans).await {
        drained.push(req);
    }
    assert_eq!(
        drained.len(),
        2,
        "scoped manual directory refresh must stay separate from unrelated normal incremental events"
    );

    let manual_req = drained
        .iter()
        .find(|req| req.manual_metadata_refresh)
        .ok_or_else(|| anyhow::anyhow!("expected scoped manual directory refresh request"))?;
    assert_eq!(manual_req.library_id, Some(lib_id));
    assert!(!manual_req.collapsed);
    assert_eq!(
        manual_req.incremental_paths,
        Some(HashSet::from([scoped_dir]))
    );

    let normal_req = drained
        .iter()
        .find(|req| !req.manual_metadata_refresh)
        .ok_or_else(|| anyhow::anyhow!("expected normal incremental request for unrelated file"))?;
    assert_eq!(normal_req.library_id, Some(lib_id));
    assert_eq!(
        normal_req.incremental_paths,
        Some(HashSet::from([unrelated_file]))
    );

    // Verify planner metadata policy: scoped manual refresh passes
    // `is_incremental_scan && !manual_metadata_refresh == false`, preserving full
    // remote scrape, missing art backfill, and TVDB crosswalk backfill without
    // requiring local sidecars.
    let is_incremental = true;
    let scoped_incremental_flag = is_incremental && !manual_req.manual_metadata_refresh;
    let normal_incremental_flag = is_incremental && !normal_req.manual_metadata_refresh;
    assert!(!scoped_incremental_flag);
    assert!(normal_incremental_flag);
    assert!(existing_item_needs_metadata_refresh(
        scoped_incremental_flag,
        true,
        false,
        false,
        false,
        false
    ));
    assert!(existing_item_needs_metadata_refresh(
        scoped_incremental_flag,
        false,
        true,
        false,
        false,
        false
    ));
    assert!(existing_item_needs_metadata_refresh(
        scoped_incremental_flag,
        false,
        false,
        true,
        false,
        false
    ));
    assert!(!existing_item_needs_metadata_refresh(
        normal_incremental_flag,
        true,
        true,
        true,
        false,
        false
    ));
    let folder_missing_art = HierarchyItem {
        id: 1,
        version_path: None,
        catalog_changed: false,
        needs_scrape: false,
        force_title_search: false,
        display_name: None,
        image_tags: serde_json::json!({}),
        backdrop_image_tags: serde_json::json!([]),
        has_provider_ids: true,
    };
    let opts = effective_library_options(&serde_json::json!({}), "tvshows");
    let scrape_plan = emby_scraping::LibraryScrapePlan::from_library_options(&opts)?;
    assert!(planner::needs_metadata_or_artwork_with_plan(
        &folder_missing_art,
        "Series",
        &scrape_plan,
        &[],
        scoped_incremental_flag,
    ));
    assert!(!planner::needs_metadata_or_artwork_with_plan(
        &folder_missing_art,
        "Series",
        &scrape_plan,
        &[],
        normal_incremental_flag,
    ));
    Ok(())
}

#[tokio::test]
async fn shutdown_recovery_closes_mutation_batch_modified_probe_and_closed_handoff_gaps()
-> anyhow::Result<()> {
    let state = crate::runtime::tests::test_state();
    let indexer = state.indexer();
    let pending_scans = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
    let scan_notify = Arc::new(tokio::sync::Notify::new());
    let (deleted_tx, _deleted_rx) = mpsc::channel(16);
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let rename_handoffs = Arc::new(std::sync::Mutex::new(RenameHandoffStore::default()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (_jobs_tx, jobs_shutdown_rx) = watch::channel(false);

    let lib_id = 403_i64;
    let path_protection = with_mount_protection(&protection, |g| g.path_protection());

    // Gap 1: execute_library_mutation_batch_locked stops on shutdown and records every
    // unexecuted mutation (including sidecar paths) in InterruptedScans while preserving handles.
    let rename_sidecar = PathBuf::from("/media/movies/renamed.nfo");
    let deleted_sidecar = PathBuf::from("/media/movies/deleted.nfo");
    let handle = PathProtectionHandle::from(path_protection.protect_pair(
        Some(lib_id),
        PathBuf::from("/media/movies/old.nfo"),
        rename_sidecar.clone(),
    ));
    shutdown_tx.send_replace(true);
    let mut effects = BatchMutationEffects::default();
    let mut interrupted_gap1 = InterruptedScans::new();
    let mut next_warn = Instant::now();
    let returned_handles = execute_library_mutation_batch_locked(
        &indexer,
        lib_id,
        vec![
            LibraryMutation::Delete {
                path: deleted_sidecar.clone(),
                attempt: 0,
            },
            LibraryMutation::Rename {
                from: PathBuf::from("/media/movies/old.nfo"),
                to: rename_sidecar.clone(),
                protections: vec![handle],
            },
        ],
        &[],
        &protection,
        &rename_handoffs,
        &mut next_warn,
        &mut effects,
        &shutdown_rx,
        &jobs_shutdown_rx,
        &mut interrupted_gap1,
    )
    .await;
    assert_eq!(returned_handles.len(), 1);
    drop(returned_handles);
    assert!(path_protection.is_empty());
    let recorded_gap1 = interrupted_gap1.get(&Some(lib_id)).ok_or_else(|| {
        anyhow::anyhow!("unexecuted mutations must record library in InterruptedScans")
    })?;
    assert!(recorded_gap1.contains(&rename_sidecar));
    assert!(recorded_gap1.contains(&deleted_sidecar));

    // Gap 2: probe_modified_is_missing_with interrupted by shutdown returns
    // InterruptedByShutdown, and classify_library_batch records the Modified sidecar.
    let (shutdown2_tx, shutdown2_rx) = watch::channel(false);
    let (_jobs2_tx, jobs2_rx) = watch::channel(false);
    let mut ctx = EventRouterContext {
        state: indexer,
        pending_scans: Arc::clone(&pending_scans),
        scan_notify: Arc::clone(&scan_notify),
        deleted_media_tx: deleted_tx,
        mount_protection: Arc::clone(&protection),
        rename_handoffs: Arc::clone(&rename_handoffs),
        shutdown_rx: shutdown2_rx,
        jobs_shutdown_rx: jobs2_rx,
    };
    let modified_nfo = PathBuf::from("/media/movies/edited.nfo");
    let (probe_started_tx, probe_started_rx) = oneshot::channel();
    {
        let mut probe_fut = std::pin::pin!(probe_modified_is_missing_with(
            &mut ctx,
            Some(lib_id),
            &modified_nfo,
            &mut next_warn,
            async move {
                let _ = probe_started_tx.send(());
                std::future::pending::<std::io::Result<()>>().await
            },
        ));
        assert!(futures_util::poll!(&mut probe_fut).is_pending());
        probe_started_rx.await?;
        shutdown2_tx.send_replace(true);
        assert_eq!(probe_fut.await, ModifiedProbeOutcome::InterruptedByShutdown);
    }

    // Verify classify interruption helper records the current Modified sidecar,
    // remaining queued events, and previously classified mutations together.
    let remaining_nfo = PathBuf::from("/media/movies/remaining.nfo");
    let prev_classified_poster = PathBuf::from("/media/movies/prev.jpg");
    let mut interrupted_gap2 = InterruptedScans::new();
    record_classify_interrupted(
        lib_id,
        Some(&modified_nfo),
        VecDeque::from([QueuedLibraryEvent::Fs(DebouncedFsEvent::from(FsEvent {
            library_id: Some(lib_id),
            path: remaining_nfo.clone(),
            kind: FsEventKind::Created,
        }))]),
        ClassifiedLibraryBatch {
            incremental_paths: vec![prev_classified_poster.clone()],
            ..ClassifiedLibraryBatch::default()
        },
        &mut interrupted_gap2,
    );
    let recorded_gap2 = interrupted_gap2.get(&Some(lib_id)).ok_or_else(|| {
        anyhow::anyhow!("interrupted Modified probe must record library in InterruptedScans")
    })?;
    assert!(recorded_gap2.contains(&modified_nfo));
    assert!(recorded_gap2.contains(&remaining_nfo));
    assert!(recorded_gap2.contains(&prev_classified_poster));

    let batch = DrainedLibraryBatch {
        events: VecDeque::from([QueuedLibraryEvent::Fs(DebouncedFsEvent::from(FsEvent {
            library_id: Some(lib_id),
            path: modified_nfo.clone(),
            kind: FsEventKind::Modified,
        }))]),
        manual_refresh: false,
        manual_refresh_dirs: Vec::new(),
        overflowed_sidecars: HashSet::new(),
    };
    let mut interrupted_classify = InterruptedScans::new();
    assert!(
        classify_library_batch(
            lib_id,
            batch,
            &mut ctx,
            &mut next_warn,
            &mut interrupted_classify,
        )
        .await
        .is_none()
    );
    assert!(
        interrupted_classify
            .get(&Some(lib_id))
            .is_some_and(|paths| paths.contains(&modified_nfo)),
        "interrupted Modified batch must preserve sidecar in InterruptedScans"
    );

    // Gap 3: handoff_library_batch_scans against a closed PendingScanQueue records
    // manual_refresh, manual_refresh_dirs, rescan_paths, incremental_paths, and overflowed_sidecars.
    let _ = close_scan_queue(&pending_scans).await;
    let rescan_nfo = PathBuf::from("/media/movies/rescan.nfo");
    let inc_poster = PathBuf::from("/media/movies/poster.jpg");
    let overflow_nfo = PathBuf::from("/media/movies/overflow.nfo");
    let mut interrupted_gap3 = InterruptedScans::new();
    handoff_library_batch_scans(
        &ctx,
        lib_id,
        ClassifiedLibraryBatch {
            mutations: Vec::new(),
            incremental_paths: vec![inc_poster.clone(), PathBuf::from("/media/movies/a.mkv")],
            manual_refresh: false,
            manual_refresh_dirs: vec![PathBuf::from("/media/movies/Action")],
            overflowed_sidecars: HashSet::from([overflow_nfo.clone()]),
        },
        vec![rescan_nfo.clone()],
        &mut interrupted_gap3,
    )
    .await;
    let recorded_gap3 = interrupted_gap3.get(&Some(lib_id)).ok_or_else(|| {
        anyhow::anyhow!("closed scan queue handoff must record library in InterruptedScans")
    })?;
    assert!(recorded_gap3.contains(&rescan_nfo));
    assert!(recorded_gap3.contains(&inc_poster));
    assert!(recorded_gap3.contains(&overflow_nfo));

    let mut interrupted_manual = InterruptedScans::new();
    handoff_library_batch_scans(
        &ctx,
        lib_id + 1,
        ClassifiedLibraryBatch {
            manual_refresh: true,
            ..ClassifiedLibraryBatch::default()
        },
        Vec::new(),
        &mut interrupted_manual,
    )
    .await;
    assert!(interrupted_manual.contains_key(&Some(lib_id + 1)));
    Ok(())
}

fn router_context() -> EventRouterContext {
    let (deleted_media_tx, _rx) = mpsc::channel(1);
    EventRouterContext {
        state: crate::runtime::tests::test_state().indexer(),
        pending_scans: Arc::default(),
        scan_notify: Arc::default(),
        deleted_media_tx,
        mount_protection: Arc::default(),
        rename_handoffs: Arc::default(),
        shutdown_rx: watch::channel(false).1,
        jobs_shutdown_rx: watch::channel(false).1,
    }
}

fn scoped_event(path: &str, kind: FsEventKind) -> DebouncedFsEvent {
    FsEvent {
        library_id: Some(41),
        path: path.into(),
        kind,
    }
    .into()
}

#[tokio::test]
async fn saturated_mutation_bucket_recovers_every_kind_only_for_its_library() -> anyhow::Result<()>
{
    let mut ctx = router_context();
    let registry = with_mount_protection(&ctx.mount_protection, |state| state.path_protection());
    let source = PathBuf::from("/media/staging/film.mkv");
    for kind in [
        FsEventKind::Created,
        FsEventKind::Modified,
        FsEventKind::Deleted,
        FsEventKind::Renamed {
            from: source.clone(),
        },
    ] {
        let mut queues = LibraryEventQueues::default();
        for _ in 0..MAX_PER_LIBRARY_MUTATION_QUEUE {
            queues.enqueue_fs(scoped_event("/media/other.mkv", FsEventKind::Created));
        }
        let mut event = scoped_event("/media/new/film.mkv", kind);
        let renamed = matches!(event.event.kind, FsEventKind::Renamed { .. });
        if renamed {
            event.protection = Some(
                registry
                    .protect_pair(Some(41), source.clone(), event.event.path.clone())
                    .into(),
            );
        }
        assert!(matches!(queues.enqueue_fs(event), EventAdmission::Accepted));
        let batch = queues
            .drain_bucket(Some(41))
            .ok_or_else(|| anyhow::anyhow!("missing saturated bucket"))?;
        assert_eq!(batch.events.len(), MAX_PER_LIBRARY_MUTATION_QUEUE);
        assert!(batch.manual_refresh);
        let mut interrupted = InterruptedScans::new();
        let mut classified =
            classify_library_batch(41, batch, &mut ctx, &mut Instant::now(), &mut interrupted)
                .await
                .ok_or_else(|| anyhow::anyhow!("missing classification"))?;
        if renamed {
            assert!(registry.is_protected(41, &source));
            assert!(
                matches!(classified.mutations.as_slice(), [LibraryMutation::Rename { from, .. }] if from == &source)
            );
        }
        // Model successful completion of the guarded mutation before handoff.
        classified.mutations.clear();
        assert!(registry.is_empty());
        handoff_library_batch_scans(&ctx, 41, classified, Vec::new(), &mut interrupted).await;
        let request = take_scan_request(&ctx.pending_scans)
            .await
            .ok_or_else(|| anyhow::anyhow!("lost recovery"))?;
        assert_eq!(request.library_id, Some(41));
        assert!(request.incremental_paths.is_none());
        assert!(take_scan_request(&ctx.pending_scans).await.is_none());
        assert!(interrupted.is_empty());
    }
    Ok(())
}

#[test]
fn saturated_rename_bucket_retains_guards_and_displaced_sidecar_hints() {
    let mut bucket = LibraryEventBucket::default();
    let registry = emby_core::state::PathProtectionRegistry::new();
    let make_rename = |path: &str| {
        let from = PathBuf::from(path);
        let mut event = scoped_event(
            "/media/dest.mkv",
            FsEventKind::Renamed { from: from.clone() },
        );
        event.protection = Some(
            registry
                .protect_pair(Some(41), from, event.event.path.clone())
                .into(),
        );
        event
    };
    assert!(
        bucket
            .push_fs(scoped_event("/media/movie.nfo", FsEventKind::Modified), 1)
            .is_ok()
    );
    assert!(bucket.push_fs(make_rename("/media/a.mkv"), 1).is_ok());
    let Err(waiting) = bucket.push_fs(make_rename("/media/b.mkv"), 1) else {
        panic!("an all-rename bucket must apply backpressure");
    };
    assert_eq!(registry.active_count(), 2);
    let drained = bucket.drain_batch();
    assert!(drained.manual_refresh);
    assert!(
        drained
            .overflowed_sidecars
            .contains(Path::new("/media/movie.nfo"))
    );
    assert!(bucket.push_fs(waiting, 1).is_ok());
    drop(drained);
    assert!(registry.is_protected(41, Path::new("/media/b.mkv")));
    drop(bucket);
    assert!(registry.is_empty());
}

#[tokio::test]
async fn saturated_rename_admission_releases_the_queue_and_observes_both_shutdowns() {
    for stop_jobs in [false, true] {
        let mut ctx = router_context();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (jobs, jobs_rx) = watch::channel(false);
        ctx.shutdown_rx = shutdown_rx;
        ctx.jobs_shutdown_rx = jobs_rx;
        let rename = || {
            scoped_event(
                "/media/new.nfo",
                FsEventKind::Renamed {
                    from: "/media/old.nfo".into(),
                },
            )
        };
        let mut full = LibraryEventQueues::default();
        for _ in 0..MAX_PER_LIBRARY_MUTATION_QUEUE {
            full.enqueue_fs(rename());
        }
        let queues = std::sync::Mutex::new(full);
        let mut interrupted = InterruptedScans::new();
        {
            let mut admission =
                std::pin::pin!(admit_fs_event(&queues, rename(), &ctx, &mut interrupted));
            assert!(futures_util::poll!(&mut admission).is_pending());
            assert!(queues.try_lock().is_ok());
            let signal = if stop_jobs { &jobs } else { &shutdown };
            signal.send_replace(true);
            assert_eq!(
                futures_util::poll!(&mut admission),
                std::task::Poll::Ready(None)
            );
        }
        assert!(interrupted[&Some(41)].contains(Path::new("/media/new.nfo")));
    }
}

#[tokio::test]
async fn enclosing_delete_is_deferred_before_a_later_rename_in_the_same_batch() {
    let ctx = router_context();
    let library = LibraryRow {
        id: 41,
        name: "Movies".into(),
        r#type: "Movies".into(),
        kind: "physical".into(),
        external_list_id: None,
        paths: serde_json::json!(["/media"]),
        options: serde_json::json!({}),
        created_at: chrono::Utc::now(),
        last_scan_at: None,
    };
    let parent = PathBuf::from("/media/staging");
    let source = parent.join("film.mkv");
    let mutations = vec![
        LibraryMutation::Delete {
            path: parent.clone(),
            attempt: 0,
        },
        LibraryMutation::Rename {
            from: source.clone(),
            to: "/media/film.mkv".into(),
            protections: Vec::new(),
        },
    ];
    let pending = register_batch_renames(&ctx.mount_protection, library.id, &mutations);
    let mut effects = BatchMutationEffects::default();
    delete_file_batch_locked(
        &ctx.state,
        &library,
        vec![(parent.clone(), 0), (source.clone(), 0)],
        &ctx.mount_protection,
        &mut effects,
        None,
        None,
        None,
    )
    .await;
    assert!(effects.needs_reconciliation);
    assert!(effects.failed_retries.is_empty() && effects.deleted_events.is_empty());
    with_mount_protection(&ctx.mount_protection, |state| {
        assert!(!state.delete_breaker.is_tripped(library.id, Instant::now()));
        assert!(state.rename_blocks_deletion(library.id, &parent, None, &[]));
        assert!(state.rename_blocks_deletion(library.id, &source, None, &[]));
    });
    drop(pending);
    with_mount_protection(&ctx.mount_protection, |state| {
        assert!(!state.rename_blocks_deletion(library.id, &parent, None, &[]));
    });
}

#[tokio::test(start_paused = true)]
async fn delete_retry_queue_notifies_router_and_routes_due_entries_without_periodic_polling() {
    let ctx = router_context();
    let queues = Arc::new(std::sync::Mutex::new(LibraryEventQueues::default()));
    let retries = DeleteRetryQueue::default();
    let mut workers = tokio::task::JoinSet::new();
    assert!(retries.next_retry_at().is_none());

    let notified = retries.notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    let mut effects = BatchMutationEffects::default();
    effects.failed(
        55,
        PathBuf::from("/media/movies/transient.mkv"),
        0,
        &emby_db::DbError::test_sqlstate("40001"),
    );
    retries.flush_effects(&mut effects);

    assert!(
        futures_util::poll!(&mut notified).is_ready(),
        "pushing a delete retry must wake the router immediately"
    );
    let due_at = retries
        .next_retry_at()
        .expect("transient DB error must schedule retry deadline");

    // Before deadline: retry remains deferred.
    route_due_delete_retries(&queues, &retries, &ctx, &mut workers, None);
    assert!(retries.next_retry_at().is_some());
    assert!(workers.is_empty());

    // Advance virtual time to the retry deadline: entry routes and clears the retry queue.
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    route_due_delete_retries(&queues, &retries, &ctx, &mut workers, Some(due_at));
    assert!(retries.next_retry_at().is_none());
    while workers.join_next().await.is_some() {}
}
