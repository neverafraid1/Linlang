use super::*;
use crate::indexing::{ServerScanHandle, dispatcher::close_scan_queue};
use emby_library::mount::MountProtectionState;
use emby_library::targets::incremental_scan_targets_async;
#[cfg(unix)]
use emby_library::targets::{collect_incremental_roots, rebase_changed_sidecars_for_roots};
use emby_scanner::scanner::ScanTarget;
use std::time::Duration;

#[tokio::test]
async fn pending_scan_queue_preserves_fifo_fairness_and_concurrent_per_library_dispatch()
-> Result<(), Box<dyn std::error::Error>> {
    let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
    for lib_id in [30_i64, 10, 50, 20, 40] {
        queue_scan_request(&pending, Some(lib_id), None).await;
    }

    // Library 30 is first in FIFO order. Mark 30 active and enqueue a follow-up event on 30.
    let mut active = HashMap::new();
    let first = take_next_runnable_scan_request(&pending, &active)
        .await
        .ok_or("missing scan request")?;
    assert_eq!(first.library_id, Some(30));
    active.insert(Some(30), tokio::spawn(async {}).id());

    queue_incremental_scan_request(&pending, 30, PathBuf::from("/media/lib30/new.mkv")).await;

    // While library 30 is active, libraries 10, 50, 20, 40 dequeue in exact FIFO order
    // without blocking behind library 30!
    let mut concurrent_order = Vec::new();
    while let Some(req) = take_next_runnable_scan_request(&pending, &active).await {
        let id = req.library_id.ok_or("missing library id")?;
        concurrent_order.push(id);
        active.insert(Some(id), tokio::spawn(async {}).id());
    }
    assert_eq!(concurrent_order, vec![10, 50, 20, 40]);

    // Once library 30 finishes, its queued follow-up incremental scan becomes runnable.
    assert!(
        take_next_runnable_scan_request(&pending, &active)
            .await
            .is_none()
    );
    active.remove(&Some(30));
    let follow_up = take_next_runnable_scan_request(&pending, &active)
        .await
        .ok_or("follow-up scan for library 30 must run after initial scan completes")?;
    assert_eq!(follow_up.library_id, Some(30));
    assert!(follow_up.incremental_paths.is_some());
    Ok(())
}

#[tokio::test]
async fn bulk_sidecar_edits_over_64_are_preserved_and_partitioned_across_split_chunks()
-> Result<(), Box<dyn std::error::Error>> {
    let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
    let library_id = 77_i64;

    // 1. >64 sidecars inside a SINGLE season directory (collapses to 1 dir, keeps all 90 sidecars).
    for ep in 1..=90 {
        queue_incremental_scan_request(
            &pending,
            library_id,
            PathBuf::from(format!("/media/TV/Show/Season 01/S01E{ep:03}.nfo")),
        )
        .await;
    }
    let single_dir_req = take_scan_request(&pending)
        .await
        .ok_or("missing scan request")?;
    assert_eq!(single_dir_req.changed_sidecars.len(), 90);

    // 2. 100 sidecars across 100 distinct movie folders -> splits into 2 chunks,
    //    each chunk carrying its own matching `changed_sidecars` with 0 dropped!
    let mut expected_sidecars = HashSet::new();
    for idx in 0..100 {
        let nfo = PathBuf::from(format!("/media/Movies/Film{idx:03}/movie.nfo"));
        expected_sidecars.insert(nfo.clone());
        queue_incremental_scan_request(&pending, library_id, nfo).await;
    }

    let mut observed_sidecars = HashSet::new();
    let mut chunk_count = 0usize;
    while let Some(req) = take_scan_request(&pending).await {
        assert!(req.collapsed);
        let chunk_dirs = req.incremental_paths.ok_or("must stay incremental")?;
        assert!(chunk_dirs.len() <= MAX_INCREMENTAL_SCAN_PATHS);
        assert_eq!(
            req.changed_sidecars.len(),
            chunk_dirs.len(),
            "every split chunk must carry its own partitioned sidecars"
        );
        for sidecar in &req.changed_sidecars {
            assert!(
                chunk_dirs.iter().any(|dir| sidecar.starts_with(dir)),
                "sidecar {} was placed in wrong chunk {:?}",
                sidecar.display(),
                chunk_dirs
            );
        }
        observed_sidecars.extend(req.changed_sidecars);
        chunk_count += 1;
    }
    assert_eq!(chunk_count, 2);
    assert_eq!(observed_sidecars, expected_sidecars);
    Ok(())
}

#[tokio::test]
async fn root_file_plus_over_64_subdirs_preserves_all_nested_targets_across_chunks()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("Movies");
    tokio::fs::create_dir_all(&root).await?;
    let root_file = root.join("LooseRoot.mkv");
    let root_poster = root.join("poster.jpg");
    tokio::fs::write(&root_file, b"video").await?;
    tokio::fs::write(&root_poster, b"poster").await?;

    let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
    let library_id = 88_i64;
    queue_incremental_scan_request(&pending, library_id, root_file).await;
    queue_incremental_scan_request(&pending, library_id, root_poster.clone()).await;

    let mut expected_recursive = HashSet::new();
    let mut expected_sidecars = HashSet::from([root_poster]);
    for idx in 0..70 {
        let sub = root.join(format!("Film{idx:03}"));
        tokio::fs::create_dir_all(&sub).await?;
        let mkv = sub.join(format!("Film{idx:03}.mkv"));
        tokio::fs::write(&mkv, b"video").await?;
        queue_incremental_scan_request(&pending, library_id, mkv).await;
        if idx == 68 {
            let nfo = sub.join("movie.nfo");
            tokio::fs::write(&nfo, b"<movie/>").await?;
            expected_sidecars.insert(nfo.clone());
            queue_incremental_scan_request(&pending, library_id, nfo).await;
        }
        expected_recursive.insert(ScanTarget::RecursiveDir(sub));
    }

    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let mut observed_targets = HashSet::new();
    let mut observed_sidecars = HashSet::new();
    let mut chunks = 0usize;
    while let Some(req) = take_scan_request(&pending).await {
        let paths = req.incremental_paths.ok_or("must stay incremental")?;
        assert!(paths.len() <= MAX_INCREMENTAL_SCAN_PATHS);
        let targets =
            incremental_scan_targets_async(std::slice::from_ref(&root), &paths, &protection).await;
        observed_targets.extend(targets);
        observed_sidecars.extend(req.changed_sidecars);
        chunks += 1;
    }
    assert_eq!(chunks, 2);
    assert!(observed_targets.contains(&ScanTarget::ShallowDir(root.clone())));
    for expected in &expected_recursive {
        assert!(
            observed_targets.contains(expected),
            "missing nested recursive target {expected:?} after root-file collapse"
        );
    }
    assert_eq!(observed_sidecars, expected_sidecars);
    Ok(())
}

#[tokio::test]
async fn full_scan_coalescing_preserves_and_rebases_changed_sidecars_and_closed_queue_fails_late_callers()
-> Result<(), Box<dyn std::error::Error>> {
    let pending = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
    let library_id = 42_i64;
    let nfo_before = PathBuf::from("/real/Movies/FilmA/movie.nfo");
    let poster_before = PathBuf::from("/real/Movies/FilmB/poster.jpg");
    let nfo_after = PathBuf::from("/real/Movies/FilmC/movie.nfo");

    queue_incremental_scan_request(&pending, library_id, nfo_before.clone()).await;
    queue_incremental_scan_request(&pending, library_id, poster_before.clone()).await;
    // Coalesce pending incremental requests into a per-library full scan.
    queue_scan_request(&pending, Some(library_id), None).await;
    // An incremental sidecar arriving while the full scan is queued must also be retained.
    queue_incremental_scan_request(&pending, library_id, nfo_after.clone()).await;

    let full_req = take_next_runnable_scan_request(&pending, &HashMap::new())
        .await
        .ok_or("full scan request must be runnable")?;
    assert_eq!(full_req.library_id, Some(library_id));
    assert!(full_req.incremental_paths.is_none());
    assert_eq!(
        full_req.changed_sidecars,
        HashSet::from([nfo_before, poster_before, nfo_after])
    );

    #[cfg(unix)]
    {
        let temp = tempfile::tempdir()?;
        let real_root = temp.path().join("real_movies");
        let symlink_root = temp.path().join("configured_link");
        let film_dir = real_root.join("FilmA");
        tokio::fs::create_dir_all(&film_dir).await?;
        tokio::fs::symlink(&real_root, &symlink_root).await?;
        let watcher_nfo = film_dir.join("movie.nfo");
        tokio::fs::write(&watcher_nfo, b"<movie/>").await?;

        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let configured = [symlink_root.clone()];
        let roots = collect_incremental_roots(&configured, &protection).await;
        let rebased =
            rebase_changed_sidecars_for_roots(&roots, &HashSet::from([watcher_nfo]), &protection)
                .await;
        assert_eq!(
            rebased,
            HashSet::from([symlink_root.join("FilmA/movie.nfo")])
        );
    }

    // Shutdown closes the queue and fails both queued and late completion requests.
    let (queued_tx, queued_rx) = oneshot::channel();
    queue_scan_request(
        &pending,
        Some(library_id),
        Some(ScheduledRefresh {
            cancel_rx: watch::channel(false).1,
            completion: queued_tx,
        }),
    )
    .await;
    queue_scan_request(&pending, Some(library_id + 1), None).await;
    assert_eq!(
        close_scan_queue(&pending).await,
        HashMap::from([(Some(library_id + 1), HashSet::new())])
    );
    assert_eq!(
        queued_rx.await?,
        Err(SHUTDOWN_SCAN_WORKER_STOPPED_ERR.to_string())
    );

    let (late_refresh_tx, late_refresh_rx) = oneshot::channel();
    queue_scan_request(
        &pending,
        Some(library_id),
        Some(ScheduledRefresh {
            cancel_rx: watch::channel(false).1,
            completion: late_refresh_tx,
        }),
    )
    .await;
    assert_eq!(
        late_refresh_rx.await?,
        Err(SHUTDOWN_SCAN_WORKER_STOPPED_ERR.to_string())
    );
    assert!(take_scan_request(&pending).await.is_none());
    Ok(())
}

#[tokio::test]
async fn cancelled_queued_refresh_handles_exclusive_coalesced_and_pre_cancelled_contracts()
-> anyhow::Result<()> {
    use crate::tasks::ScanHandle;

    let handle = ServerScanHandle {
        pending: Arc::default(),
        notify: Arc::default(),
    };

    // 1. Pre-cancelled before calling refresh_library returns Ok(()) without queuing.
    let (_cancel_tx, pre_cancelled) = watch::channel(true);
    assert_eq!(handle.refresh_library(pre_cancelled).await, Ok(()));
    assert!(take_scan_request(&handle.pending).await.is_none());

    // 2. Queued exclusive RefreshLibrary (not yet taken): cancelling atomically
    //    removes it from the queue and returns Ok(()) promptly.
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let mut refresh = handle.refresh_library(cancel_rx);
    assert!(futures_util::poll!(&mut refresh).is_pending());
    cancel_tx.send_replace(true);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), refresh).await?,
        Ok(())
    );
    assert!(
        take_scan_request(&handle.pending).await.is_none(),
        "cancelled exclusive queued refresh must be removed from PendingScanQueue"
    );

    // 3. Queued RefreshLibrary coalesced with non-scheduled FS work: cancelling
    //    detaches the scheduled waiter and returns Ok(()) promptly while keeping
    //    the shared scan intact.
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let mut refresh = handle.refresh_library(cancel_rx);
    assert!(futures_util::poll!(&mut refresh).is_pending());
    queue_incremental_scan_request(&handle.pending, 7, PathBuf::from("/media/a.nfo")).await;
    cancel_tx.send_replace(true);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), refresh).await?,
        Ok(())
    );
    let shared = take_scan_request(&handle.pending).await.ok_or_else(|| {
        anyhow::anyhow!("coalesced non-scheduled FS work must remain queued after refresh cancel")
    })?;
    assert!(shared.refresh.is_none());
    assert!(shared.has_non_scheduled_work);
    assert!(shared.changed_sidecars.contains(Path::new("/media/a.nfo")));
    Ok(())
}

#[tokio::test]
async fn pending_scan_queue_deduplicates_then_promotes_only_the_saturated_library()
-> Result<(), Box<dyn std::error::Error>> {
    let pending = tokio::sync::Mutex::new(PendingScanQueue::with_limits(2, 3));
    let lib1 = 10_i64;
    let lib2 = 20_i64;

    // Fill 2 batches (128 distinct dirs) for lib1.
    for idx in 0..128 {
        queue_incremental_scan_request(
            &pending,
            lib1,
            PathBuf::from(format!("/media/lib1/Film{idx:03}/Film{idx:03}.mkv")),
        )
        .await;
    }
    // Duplicate events targeting directories in Batch 0 (NOT the tail Batch 1!)
    // must deduplicate into Batch 0 and attach their sidecars to Batch 0.
    let batch0_nfo = PathBuf::from("/media/lib1/Film000/movie.nfo");
    queue_incremental_scan_request(&pending, lib1, batch0_nfo.clone()).await;
    queue_incremental_scan_request(
        &pending,
        lib1,
        PathBuf::from("/media/lib1/Film005/Film005.mkv"),
    )
    .await;
    {
        let queue = pending.lock().await;
        let batches = &queue.requests[&Some(lib1)];
        assert_eq!(batches.len(), 2);
        assert!(batches[0].changed_sidecars.contains(&batch0_nfo));
        assert!(batches[1].changed_sidecars.is_empty());
    }
    let last = PathBuf::from("/media/lib1/Film128/poster.jpg");
    queue_incremental_scan_request(&pending, lib1, last.clone()).await;
    for idx in 0..80 {
        queue_incremental_scan_request(
            &pending,
            lib2,
            PathBuf::from(format!("/media/lib2/Show{idx:03}/S01E01.mkv")),
        )
        .await;
    }
    assert_eq!(pending.lock().await.total_incremental_batches(), 2);
    let full = take_scan_request(&pending)
        .await
        .ok_or("missing promoted request")?;
    assert_eq!(full.library_id, Some(lib1));
    assert!(full.incremental_paths.is_none());
    assert_eq!(full.changed_sidecars, HashSet::from([batch0_nfo, last]));
    for _ in 0..2 {
        let req = take_scan_request(&pending)
            .await
            .ok_or("missing sibling batch")?;
        assert_eq!(req.library_id, Some(lib2));
        assert!(req.collapsed);
        assert!(
            req.incremental_paths
                .is_some_and(|paths| paths.len() <= MAX_INCREMENTAL_SCAN_PATHS)
        );
    }
    assert!(take_scan_request(&pending).await.is_none());
    Ok(())
}

#[tokio::test]
async fn pending_scan_queue_shallow_root_does_not_swallow_new_subdirectory_creation()
-> Result<(), Box<dyn std::error::Error>> {
    let pending = tokio::sync::Mutex::new(PendingScanQueue::with_limits(4, 8));
    let lib_id = 402_i64;
    let root_dir = PathBuf::from("/movies");
    let new_subdir = PathBuf::from("/movies/NewFilm");

    // 1. Uncollapsed batch containing library root `/movies` MUST NOT swallow `/movies/NewFilm`.
    queue_incremental_scan_request(&pending, lib_id, root_dir.clone()).await;
    queue_incremental_scan_request(&pending, lib_id, new_subdir.clone()).await;
    let req = take_scan_request(&pending)
        .await
        .ok_or("expected incremental scan request")?;
    let paths = req.incremental_paths.ok_or("expected incremental paths")?;
    assert!(paths.contains(&root_dir));
    assert!(
        paths.contains(&new_subdir),
        "uncollapsed library root must not swallow newly moved-in populated subdirectory"
    );

    // 2. Collapsed batch containing library root `/movies` MUST ALSO NOT swallow `/movies/NewFilm`.
    let pending_collapsed = tokio::sync::Mutex::new(PendingScanQueue::with_limits(4, 8));
    queue_incremental_scan_request(
        &pending_collapsed,
        lib_id,
        PathBuf::from("/movies/root_file.mkv"),
    )
    .await;
    for idx in 0..MAX_INCREMENTAL_SCAN_PATHS {
        queue_incremental_scan_request(
            &pending_collapsed,
            lib_id,
            PathBuf::from(format!("/movies/Existing{idx:03}/movie.mkv")),
        )
        .await;
    }
    // Now Batch 0 is collapsed and contains `/movies` as one of its collapsed dirs.
    queue_incremental_scan_request(&pending_collapsed, lib_id, new_subdir.clone()).await;
    let mut collected = HashSet::new();
    while let Some(batch) = take_scan_request(&pending_collapsed).await {
        if let Some(batch_paths) = batch.incremental_paths {
            collected.extend(batch_paths);
        }
    }
    assert!(collected.contains(&root_dir));
    assert!(
        collected.contains(&new_subdir),
        "collapsed library root must not swallow newly moved-in populated subdirectory"
    );
    Ok(())
}

#[tokio::test]
async fn total_capacity_and_first_split_preserve_overflow_sidecars() -> anyhow::Result<()> {
    let pending = tokio::sync::Mutex::new(PendingScanQueue::with_limits(1, 1));
    for i in 0..MAX_INCREMENTAL_SCAN_PATHS {
        queue_incremental_scan_request(&pending, 1, format!("/one/{i}/x.mkv").into()).await;
    }
    for (id, path) in [(2, "/two/poster.jpg"), (1, "/one/new/movie.nfo")] {
        queue_incremental_scan_request(&pending, id, path.into()).await;
    }
    for (id, path) in [(1, "/one/new/movie.nfo"), (2, "/two/poster.jpg")] {
        let req = take_scan_request(&pending)
            .await
            .ok_or_else(|| anyhow::anyhow!("lost library {id}"))?;
        assert_eq!(req.library_id, Some(id));
        assert!(req.incremental_paths.is_none());
        assert!(req.changed_sidecars.contains(Path::new(path)));
    }
    Ok(())
}
