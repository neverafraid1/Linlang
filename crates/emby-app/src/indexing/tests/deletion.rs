use super::*;
use crate::indexing::recover_delete_settings;
use crate::runtime::RuntimeConfig;
use emby_library::mount::{MountProtectionState, RootInventory, check_probe_mount};
use std::time::Instant;
use tokio::sync::oneshot;

#[tokio::test]
async fn shutdown_recovers_a_delete_waiting_for_the_library_gate() -> anyhow::Result<()> {
    let state = crate::runtime::tests::test_state().indexer();
    let mount = SharedMountProtection::default();
    let gate = state.indexing.library_scan_lock(41);
    let _held = gate.lock().await;
    for stop_jobs in [false, true] {
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (jobs, jobs_rx) = watch::channel(false);
        let context = DeleteContext {
            shutdown: Some(&shutdown_rx),
            jobs_shutdown: Some(&jobs_rx),
            ..DeleteContext::ordinary(&mount)
        };
        let mut retries = std::collections::VecDeque::new();
        let mut pending = std::pin::pin!(process_deleted_fs_event(
            &state,
            Some(41),
            Path::new("/media/gone.mkv"),
            &mut retries,
            0,
            context,
        ));
        assert!(futures_util::poll!(&mut pending).is_pending());
        let signal = if stop_jobs { &jobs } else { &shutdown };
        signal.send_replace(true);
        let std::task::Poll::Ready(Some((41, effects))) = futures_util::poll!(&mut pending) else {
            anyhow::bail!("shutdown failed to interrupt the pending delete");
        };
        assert!(effects.needs_reconciliation);
        assert!(effects.deleted_events.is_empty());
    }
    Ok(())
}

#[test]
fn realtime_deletion_retries_only_transient_failures() {
    let mut retries = std::collections::VecDeque::new();
    let path = Path::new("/lib/gone.mkv");
    for code in ["23505", "42501", "57014", "08P01"] {
        enqueue_delete_retry(
            emby_db::DbError::test_sqlstate(code),
            &mut retries,
            Some(1),
            path.into(),
            1,
        );
    }
    enqueue_delete_retry(
        emby_db::DbError::Conflict("stale permission".into()),
        &mut retries,
        Some(1),
        path.into(),
        1,
    );
    assert!(retries.is_empty());
    enqueue_delete_retry(
        emby_db::DbError::test_sqlstate("40001"),
        &mut retries,
        Some(1),
        path.into(),
        1,
    );
    enqueue_delete_retry(
        emby_db::DbError::test_sqlstate("40001"),
        &mut retries,
        Some(1),
        path.into(),
        MAX_DELETE_RETRY_ATTEMPTS + 1,
    );
    assert_eq!(retries.len(), 1);
    assert_eq!(retries[0].path, path);
}

#[test]
fn failed_settings_read_blocks_even_an_override_but_absent_rows_use_defaults() -> anyhow::Result<()>
{
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let mut rt = RuntimeConfig::default();
    for allow in [false, true] {
        assert!(
            DeleteBudgetGuard::reserve(&protection, 1, 100, 1, rt.delete_limits(), allow, &[])
                .is_err()
        );
    }
    rt.scan_delete_protect_min_items = 1;
    rt.scan_delete_protect_max_ratio_percent = 0;
    rt.load_settings(&Default::default())?;
    assert!(rt.delete_settings_ready);
    assert_eq!(rt.scan_delete_protect_min_items, 50);
    assert_eq!(rt.scan_delete_protect_max_ratio_percent, 20);
    Ok(())
}

#[tokio::test]
async fn recovery_allows_readers_and_waiting_retries_recheck_readiness() -> anyhow::Result<()> {
    let state = crate::runtime::tests::test_state();
    let runtime = &state.runtime_config;
    let (release, pending) = oneshot::channel();
    let recovery = recover_delete_settings(runtime, async {
        pending
            .await
            .map_err(|_| emby_db::DbError::InternalError("read cancelled".into()))?;
        Ok(HashMap::from([
            ("scan_delete_protect_min_items".to_owned(), "7".to_owned()),
            (
                "scan_delete_protect_max_ratio_percent".to_owned(),
                "0".to_owned(),
            ),
        ]))
    });
    tokio::pin!(recovery);
    assert!(futures_util::poll!(&mut recovery).is_pending());
    assert!(futures_util::poll!(std::pin::pin!(state.runtime_config.lock_updates())).is_pending());
    assert!(!runtime.try_read()?.delete_settings_ready);
    let retry = recover_delete_settings(runtime, async { panic!("duplicate settings read") });
    tokio::pin!(retry);
    assert!(futures_util::poll!(&mut retry).is_pending());
    assert!(release.send(()).is_ok());
    assert!(recovery.await);
    assert!(retry.await);
    // A ready policy must not need the update mutex or a database connection.
    let _admin = state.runtime_config.lock_updates().await;
    let indexer = state.indexer();
    let fast_path = ensure_delete_settings(&indexer);
    tokio::pin!(fast_path);
    assert!(matches!(
        futures_util::poll!(&mut fast_path),
        std::task::Poll::Ready(true)
    ));
    let rt = runtime.read().await;
    assert!(rt.delete_settings_ready);
    assert_eq!(rt.scan_delete_protect_min_items, 7);
    assert_eq!(rt.scan_delete_protect_max_ratio_percent, 0);
    Ok(())
}

#[test]
fn root_budget_survives_a_partial_commit_below_the_size_threshold()
-> Result<(), Box<dyn std::error::Error>> {
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let rt = RuntimeConfig {
        delete_settings_ready: true,
        ..RuntimeConfig::default()
    };
    let root = PathBuf::from("/cloud");
    let inventory = |existing, missing| RootInventory {
        root: root.clone(),
        existing,
        discovered: existing - missing,
        missing,
    };
    let reserve = |local: usize, missing| {
        DeleteBudgetGuard::reserve(
            &protection,
            1,
            local + 50,
            missing,
            rt.delete_limits(),
            false,
            &[inventory(local, missing)],
        )
    };
    let mut budget = reserve(50, 10)?;
    let cleanup = items::DeletedMediaCleanup {
        version_ids: (1..=9).collect(),
        media_paths: (1..=9).map(|i| format!("/cloud/{i}.mkv")).collect(),
        ..Default::default()
    };
    budget.commit(10, &cleanup, std::slice::from_ref(&root));
    assert!(reserve(41, 1).is_ok());
    assert!(reserve(41, 2).is_err());
    Ok(())
}

#[test]
fn dropped_budget_releases_unwritten_slots_and_keeps_actual_deletions()
-> Result<(), Box<dyn std::error::Error>> {
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let rt = RuntimeConfig {
        delete_settings_ready: true,
        scan_delete_protect_min_items: 50,
        scan_delete_protect_max_ratio_percent: 20,
        ..RuntimeConfig::default()
    };
    let mut budget =
        DeleteBudgetGuard::reserve(&protection, 1, 100, 20, rt.delete_limits(), false, &[])?;
    // Three IDs vanished concurrently and twelve slots were never used.
    let cleanup = items::DeletedMediaCleanup {
        version_ids: vec![1, 2, 3, 4, 5],
        ..Default::default()
    };
    budget.commit(8, &cleanup, &[]);
    drop(budget);
    assert!(
        DeleteBudgetGuard::reserve(&protection, 1, 95, 15, rt.delete_limits(), false, &[]).is_ok()
    );
    assert!(
        DeleteBudgetGuard::reserve(&protection, 1, 95, 16, rt.delete_limits(), false, &[]).is_err()
    );
    assert!(
        DeleteBudgetGuard::reserve(&protection, 2, 100, 20, rt.delete_limits(), false, &[]).is_ok()
    );
    Ok(())
}

#[tokio::test]
async fn file_timeout_only_backs_off_a_failed_mount() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().to_owned();
    let file = root.join("bad.mkv");
    let sibling = root.join("healthy.mkv");
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let roots = std::slice::from_ref(&root);
    check_probe_mount(roots, &file, None, &protection).await;
    assert!(!path_backed_off(&protection, &sibling));
    check_probe_mount(roots, &file, Some("offline"), &protection).await;
    assert!(path_backed_off(&protection, &sibling));
    Ok(())
}

#[tokio::test]
async fn multi_root_batch_delete_probe_isolates_root_timeout_drops_uncommitted_and_spares_breaker_on_present_files()
-> anyhow::Result<()> {
    let state = crate::runtime::tests::test_state();
    let temp = tempfile::tempdir()?;
    let root_a = temp.path().join("RootA");
    let root_b = temp.path().join("RootB");
    tokio::fs::create_dir_all(&root_a).await?;
    tokio::fs::create_dir_all(&root_b).await?;
    tokio::fs::write(root_a.join("witness_a.mkv"), b"a").await?;
    tokio::fs::write(root_b.join("witness_b.mkv"), b"b").await?;

    let library = LibraryRow {
        id: 401,
        name: "MultiRoot".into(),
        r#type: "movies".into(),
        kind: "physical".into(),
        external_list_id: None,
        paths: serde_json::json!([root_a, root_b]),
        options: serde_json::json!({}),
        created_at: chrono::Utc::now(),
        last_scan_at: None,
    };
    let protection_state = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let make_row = |id: i64, path: PathBuf| items::DeleteCandidateRow {
        id,
        path: path.to_string_lossy().into_owned(),
        item_type: "Movie".into(),
        season_id: None,
        series_id: None,
    };

    // 1. Stale delete events on still-present files: probe confirms 0 missing, so
    //    reserve_batch is never called and the 10-minute circuit breaker is never tripped.
    let present_rows: Vec<items::DeleteCandidateRow> = (0..60)
        .map(|idx| make_row(idx + 1, root_a.join(format!("present_{idx}.mkv"))))
        .collect();
    let present_refs: Vec<&Path> = present_rows.iter().map(|r| Path::new(&r.path)).collect();
    let guard =
        RealtimeDeleteProtection::for_library_paths(&protection_state, &library, &present_refs)
            .await
            .ok_or_else(|| anyhow::anyhow!("healthy roots initialize protection"))?;
    let guard_ref = &guard;
    let stale_probed = probe_delete_candidates_with(
        present_rows,
        guard_ref,
        library.id,
        &state.indexing,
        None,
        None,
        |row| (Path::new(&row.path), &row.item_type),
        |path| async move {
            guard_ref
                .probe_path_missing_with(&path, async { Ok::<_, std::io::Error>(()) })
                .await
        },
    )
    .await;
    assert!(stale_probed.confirmed.is_empty());
    assert!(!stale_probed.interrupted);
    assert!(
        with_mount_protection(&protection_state, |g| {
            !g.delete_breaker.is_tripped(library.id, Instant::now())
        }),
        "stale delete events on still-present files must never trip the circuit breaker"
    );

    // 2. Multi-root batch where Root B times out mid-way:
    //    - Root B backoff is recorded ONLY on Root B (NOT Root A)
    //    - Remaining Root B candidates after timeout are NOT probed
    //    - Already-collected uncommitted Root B candidates are DROPPED
    //    - Root A candidates remain intact
    let a_missing_1 = root_a.join("a_missing_1.mkv");
    let b_missing_before_timeout = root_b.join("b_missing_1.mkv");
    let b_timeout = root_b.join("b_timeout_2.mkv");
    let b_unprobed_after_timeout = root_b.join("b_after_3.mkv");
    let a_present = root_a.join("a_present.mkv");
    let a_missing_2 = root_a.join("a_missing_2.mkv");
    let mixed_rows = vec![
        make_row(1, a_missing_1.clone()),
        make_row(2, b_missing_before_timeout),
        make_row(3, b_timeout.clone()),
        make_row(4, b_unprobed_after_timeout.clone()),
        make_row(5, a_present.clone()),
        make_row(6, a_missing_2),
    ];
    let probed_paths = Arc::new(std::sync::Mutex::new(Vec::<PathBuf>::new()));
    let probed_log = Arc::clone(&probed_paths);
    let probed = probe_delete_candidates_with(
        mixed_rows,
        guard_ref,
        library.id,
        &state.indexing,
        None,
        None,
        |row| (Path::new(&row.path), &row.item_type),
        |path_buf| {
            let probed_log = Arc::clone(&probed_log);
            let b_timeout_ref = b_timeout.clone();
            let a_present_ref = a_present.clone();
            async move {
                guard_ref
                    .probe_path_missing_with(&path_buf, async {
                        lock_unpoisoned(&probed_log).push(path_buf.clone());
                        if path_buf == b_timeout_ref {
                            Err::<(), _>(std::io::Error::new(ErrorKind::TimedOut, "fuse stall"))
                        } else if path_buf == a_present_ref {
                            Ok(())
                        } else {
                            Err(std::io::Error::new(ErrorKind::NotFound, "gone"))
                        }
                    })
                    .await
            }
        },
    )
    .await;

    assert!(guard.is_root_backed_off(&root_b));
    assert!(!guard.is_root_backed_off(&root_a));
    assert_eq!(probed.timed_out_roots, HashSet::from([root_b]));
    let probed_list = lock_unpoisoned(&probed_paths).clone();
    assert!(
        !probed_list.contains(&b_unprobed_after_timeout),
        "candidates on Root B after a timeout must not be probed"
    );
    let confirmed_ids: Vec<i64> = probed.confirmed.iter().map(|r| r.id).collect();
    assert_eq!(
        confirmed_ids,
        vec![1, 6],
        "uncommitted Root B candidate (id 2) must be dropped while Root A candidates survive"
    );

    // 3. Shutdown firing mid-probe aborts immediately and marks interrupted.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (started_tx, started_rx) = oneshot::channel();
    let started_slot = Arc::new(std::sync::Mutex::new(Some(started_tx)));
    let rows_for_cancel = vec![make_row(10, a_missing_1)];
    let mut cancel_fut = std::pin::pin!(probe_delete_candidates_with(
        rows_for_cancel,
        &guard,
        library.id,
        &state.indexing,
        Some(&shutdown_rx),
        None,
        |row| (Path::new(&row.path), &row.item_type),
        |_| {
            let started_slot = Arc::clone(&started_slot);
            async move {
                if let Some(tx) = lock_unpoisoned(&started_slot).take() {
                    let _ = tx.send(());
                }
                std::future::pending::<PathMissingOutcome>().await
            }
        },
    ));
    assert!(futures_util::poll!(&mut cancel_fut).is_pending());
    started_rx.await?;
    shutdown_tx.send_replace(true);
    let cancelled = cancel_fut.await;
    assert!(cancelled.interrupted);
    assert!(cancelled.confirmed.is_empty());
    Ok(())
}

#[tokio::test]
async fn directory_and_file_deletes_defer_without_charging_a_pending_rename() -> anyhow::Result<()>
{
    let state = crate::runtime::tests::test_state().indexer();
    let mount = SharedMountProtection::default();
    let library = LibraryRow {
        id: 4,
        name: "Movies".into(),
        r#type: "movies".into(),
        kind: "physical".into(),
        external_list_id: None,
        paths: serde_json::json!(["/media"]),
        options: serde_json::json!({}),
        created_at: chrono::Utc::now(),
        last_scan_at: None,
    };
    let dir = Path::new("/media/staging");
    let from = dir.join("film.mkv");
    let to = Path::new("/media/movies/film.mkv");
    let own = PendingRename::register(&mount, 4, &from, to);
    let registry = with_mount_protection(&mount, |state| state.path_protection());
    let handles = [PathProtectionHandle::from(registry.protect_pair(
        Some(4),
        from.clone(),
        to.to_owned(),
    ))];
    let ordinary = DeleteContext::ordinary(&mount);
    let mut effects = BatchMutationEffects::default();
    assert!(
        !delete_directory_descendants_locked(&state, &library, dir, ordinary, &mut effects).await?
    );
    assert!(effects.needs_reconciliation);
    effects.needs_reconciliation = false;
    delete_file_batch_locked(
        &state,
        &library,
        vec![(from.clone(), 0)],
        ordinary,
        &mut effects,
        None,
    )
    .await;
    assert!(effects.needs_reconciliation);
    assert!(effects.deleted_events.is_empty() && effects.failed_retries.is_empty());
    let fallback = DeleteContext {
        own: Some(&own),
        handles: &handles,
        ..ordinary
    };
    assert!(!fallback.defer(4, &from, &mut effects));
    assert!(fallback.defer(4, dir, &mut effects));
    let other = PendingRename::register(&mount, 4, &from, Path::new("/media/other.mkv"));
    assert!(fallback.defer(4, &from, &mut effects));
    drop(other);
    let competing = registry.protect_path(Some(4), from.clone());
    assert!(fallback.defer(4, &from, &mut effects));
    drop(competing);
    assert!(!fallback.defer(4, &from, &mut effects));
    with_mount_protection(&mount, |g| {
        assert!(!g.delete_breaker.is_tripped(4, Instant::now()))
    });
    Ok(())
}

#[tokio::test]
async fn rename_arriving_after_budget_approval_filters_the_write_and_releases_budget()
-> anyhow::Result<()> {
    let state = crate::runtime::tests::test_state().indexer();
    let root = tempfile::tempdir()?;
    let from = root.path().join("old.mkv");
    let to = root.path().join("new.mkv");
    tokio::fs::write(&to, b"video").await?;
    let library = LibraryRow {
        id: 4,
        name: "Movies".into(),
        r#type: "movies".into(),
        kind: "physical".into(),
        external_list_id: None,
        paths: serde_json::json!([root.path()]),
        options: serde_json::json!({}),
        created_at: chrono::Utc::now(),
        last_scan_at: None,
    };
    let mount = SharedMountProtection::default();
    let protection = RealtimeDeleteProtection::for_path(&mount, &library, &from)
        .await
        .ok_or_else(|| anyhow::anyhow!("missing healthy test mount"))?;
    let rt = RuntimeConfig {
        delete_settings_ready: true,
        ..RuntimeConfig::default()
    };
    let mut budget = DeleteBudgetGuard::reserve(&mount, 4, 100, 1, rt.delete_limits(), false, &[])
        .map_err(anyhow::Error::msg)?;
    let row = items::DeleteCandidateRow {
        id: 9,
        path: from.to_string_lossy().into_owned(),
        item_type: "Movie".into(),
        season_id: None,
        series_id: None,
    };
    let _pending = PendingRename::register(&mount, 4, &from, &to);
    let mut deferred = false;
    let outcome = execute_deleted_media_chunk_locked(
        &state,
        &library,
        &protection,
        &mut budget,
        &[&row],
        1,
        true,
        DeleteContext::ordinary(&mount),
        &mut deferred,
    )
    .await?;
    assert!(deferred && outcome.events.is_empty() && !outcome.interrupted);
    assert!(budget.exhausted());
    assert!(DeleteBudgetGuard::reserve(&mount, 4, 100, 20, rt.delete_limits(), false, &[]).is_ok());
    Ok(())
}
