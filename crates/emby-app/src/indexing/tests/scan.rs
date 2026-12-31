use super::*;
use emby_library::targets::incremental_scan_targets_with_options_async;
use std::time::Duration;

#[tokio::test]
async fn incremental_ignore_hidden_filters_hidden_ancestors_strictly_below_library_root()
-> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    // Ancestor above library root AND library root name itself start with `.` —
    // neither must ever cause visible library content below root to be rejected!
    let library_root = temp.path().join(".dot_mount").join(".movies_root");
    let visible_film_dir = library_root.join("Inception (2010)");
    let visible_film = visible_film_dir.join("Inception.mkv");
    let root_loose_film = library_root.join("Loose.mkv");
    let root_hidden_file = library_root.join(".DS_Store");
    let nested_hidden_file = visible_film_dir.join(".smbdelete123");
    let hidden_leaf_dir = library_root.join(".SynologyWorkingDirectory");
    let hidden_ancestor_film_dir = library_root.join(".Trash-1000").join("Avatar (2009)");
    let hidden_ancestor_film = hidden_ancestor_film_dir.join("Avatar.mkv");

    tokio::fs::create_dir_all(&visible_film_dir).await?;
    tokio::fs::create_dir_all(&hidden_leaf_dir).await?;
    tokio::fs::create_dir_all(&hidden_ancestor_film_dir).await?;
    tokio::fs::write(&visible_film, b"video").await?;
    tokio::fs::write(&root_loose_film, b"video").await?;
    tokio::fs::write(&root_hidden_file, b"meta").await?;
    tokio::fs::write(&nested_hidden_file, b"temp").await?;
    tokio::fs::write(&hidden_ancestor_film, b"video").await?;

    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let hidden_changes = HashSet::from([
        root_hidden_file,
        nested_hidden_file,
        hidden_leaf_dir.clone(),
        hidden_ancestor_film,
    ]);

    // With IgnoreHiddenFiles = true, every hidden leaf or hidden intermediate
    // ancestor strictly below `library_root` is rejected.
    let filtered = incremental_scan_targets_with_options_async(
        std::slice::from_ref(&library_root),
        &hidden_changes,
        true,
        &protection,
    )
    .await;
    assert!(
        filtered.is_empty(),
        "hidden relative paths under library root must be ignored: {filtered:?}"
    );

    // Visible items inside `.dot_mount/.movies_root` are preserved even though
    // ancestors at/above the library root start with `.`.
    let visible_changes = HashSet::from([visible_film, root_loose_film]);
    let allowed = incremental_scan_targets_with_options_async(
        std::slice::from_ref(&library_root),
        &visible_changes,
        true,
        &protection,
    )
    .await;
    assert_eq!(
        allowed,
        vec![
            ScanTarget::ShallowDir(library_root.clone()),
            ScanTarget::RecursiveDir(visible_film_dir),
        ]
    );

    // With IgnoreHiddenFiles = false, hidden directories below root remain scannable.
    let unfiltered = incremental_scan_targets_with_options_async(
        std::slice::from_ref(&library_root),
        &hidden_changes,
        false,
        &protection,
    )
    .await;
    assert!(unfiltered.contains(&ScanTarget::RecursiveDir(hidden_leaf_dir)));
    assert!(unfiltered.contains(&ScanTarget::RecursiveDir(hidden_ancestor_film_dir)));
    Ok(())
}

#[tokio::test]
async fn acquire_scan_lock_cancelable_unblocks_promptly_when_cancelled() -> anyhow::Result<()> {
    let lock = tokio::sync::Mutex::new(());
    let _held = lock.lock().await;
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let cancel_opt = Some(cancel_rx);

    let mut waiter = std::pin::pin!(acquire_scan_lock_cancelable(&lock, &cancel_opt));
    assert!(futures_util::poll!(&mut waiter).is_pending());

    cancel_tx.send_replace(true);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn global_scan_isolates_per_library_policy_and_mount_errors_while_single_library_fails_fast()
{
    let mut visited = Vec::new();
    let global_err = run_library_scan_targets(vec![1, 2, 3], true, &None, |id| {
        visited.push(id);
        async move {
            match id {
                1 => anyhow::bail!("Invalid LinlangMountSentinelFile"),
                2 => anyhow::bail!("Library 'Cloud': mount offline"),
                _ => Ok(LibraryScanOutcome::Complete),
            }
        }
    })
    .await
    .expect_err("global scan must report aggregated per-library failures at the end");
    assert_eq!(
        visited,
        vec![1, 2, 3],
        "global scan must continue scanning healthy library 3 after policy/mount errors on 1 and 2"
    );
    let msg = global_err.to_string();
    assert!(msg.contains("Invalid LinlangMountSentinelFile"), "{msg}");
    assert!(msg.contains("mount offline"), "{msg}");

    // Single-library scan returns the error immediately without continuing.
    let mut single_visited = Vec::new();
    let single_err = run_library_scan_targets(vec![1, 2], false, &None, |id| {
        single_visited.push(id);
        async move { anyhow::bail!("Invalid LinlangAllowMassDelete") }
    })
    .await
    .expect_err("single-library scan must fail immediately");
    assert_eq!(single_visited, vec![1]);
    assert!(
        single_err
            .to_string()
            .contains("Invalid LinlangAllowMassDelete")
    );
}

#[tokio::test]
async fn global_scan_summary_preserves_incomplete_and_hard_failures() {
    let result = run_library_scan_targets(vec![11, 12, 13], true, &None, |id| async move {
        match id {
            11 => Ok(LibraryScanOutcome::Incomplete(
                "incomplete traversal".into(),
            )),
            12 => anyhow::bail!("database offline"),
            _ => Ok(LibraryScanOutcome::Complete),
        }
    })
    .await;
    let Err(error) = result else {
        panic!("global scan did not report a hard failure");
    };
    let summary = error.to_string();
    assert!(summary.contains("Library 11: incomplete traversal"));
    assert!(summary.contains("Library 12: database offline"));
}
