use super::*;
use emby_library::mount::MountProtectionState;

#[test]
fn dropping_a_pending_rename_removes_only_its_own_registration() {
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let from = Path::new("/media/old");
    let to = Path::new("/media/new");
    let first = PendingRename::register(&protection, 1, from, to);
    let second = PendingRename::register(&protection, 1, from, to);
    let other = PendingRename::register(&protection, 2, from, to);
    drop(first);
    with_mount_protection(&protection, |guard| {
        let moves = &guard.pending_renames[&1];
        assert_eq!(moves.len(), 1);
        assert!(moves[0].covers(&from.join("movie.mkv")));
        assert!(moves[0].covers(&to.join("movie.mkv")));
        assert!(!moves[0].covers(Path::new("/media/older/movie.mkv")));
    });
    drop(second);
    with_mount_protection(&protection, |guard| {
        assert!(!guard.pending_renames.contains_key(&1));
        assert_eq!(guard.pending_renames[&2].len(), 1);
    });
    drop(other);
    with_mount_protection(&protection, |guard| {
        assert!(guard.pending_renames.is_empty())
    });
}

#[test]
fn chained_rename_folds_intra_batch_and_hands_off_cross_window_without_breaking_rename_delete() {
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let path_protection = with_mount_protection(&protection, |g| g.path_protection());
    let handoffs = Arc::new(std::sync::Mutex::new(RenameHandoffStore::default()));
    let lib_id = 404_i64;

    let a = PathBuf::from("/media/movies/a.mkv");
    let b = PathBuf::from("/media/movies/b.mkv");
    let c = PathBuf::from("/media/movies/c.mkv");
    let d = PathBuf::from("/media/movies/d.mkv");

    // 1. Intra-batch folding: A -> B, Delete(C), B -> C, C -> D folds into
    //    Delete(C), Rename(A -> D) carrying all 3 handles until commit.
    let h1 = PathProtectionHandle::from(path_protection.protect_pair(
        Some(lib_id),
        a.clone(),
        b.clone(),
    ));
    let h2 = PathProtectionHandle::from(path_protection.protect_pair(
        Some(lib_id),
        b.clone(),
        c.clone(),
    ));
    let h3 = PathProtectionHandle::from(path_protection.protect_pair(
        Some(lib_id),
        c.clone(),
        d.clone(),
    ));
    let mut batch = ClassifiedLibraryBatch {
        mutations: vec![
            LibraryMutation::Rename {
                from: a.clone(),
                to: b.clone(),
                protections: vec![h1],
            },
            LibraryMutation::Delete {
                path: c.clone(),
                attempt: 0,
            },
            LibraryMutation::Rename {
                from: b.clone(),
                to: c.clone(),
                protections: vec![h2],
            },
            LibraryMutation::Rename {
                from: c.clone(),
                to: d.clone(),
                protections: vec![h3],
            },
        ],
        ..ClassifiedLibraryBatch::default()
    };
    batch.fold_linear_rename_chains();
    assert_eq!(batch.mutations.len(), 2);
    assert!(matches!(
        &batch.mutations[0],
        LibraryMutation::Delete { path, .. } if path == &c
    ));
    match &batch.mutations[1] {
        LibraryMutation::Rename {
            from,
            to,
            protections,
        } => {
            assert_eq!(from, &a);
            assert_eq!(to, &d);
            assert_eq!(protections.len(), 3);
        }
        LibraryMutation::Delete { .. } => panic!("expected folded Rename(A -> D)"),
    }
    // Intervening Delete(B) breaks folding.
    let mut blocked_batch = ClassifiedLibraryBatch {
        mutations: vec![
            LibraryMutation::Rename {
                from: a.clone(),
                to: b.clone(),
                protections: Vec::new(),
            },
            LibraryMutation::Delete {
                path: b.clone(),
                attempt: 0,
            },
            LibraryMutation::Rename {
                from: b.clone(),
                to: c.clone(),
                protections: Vec::new(),
            },
        ],
        ..ClassifiedLibraryBatch::default()
    };
    blocked_batch.fold_linear_rename_chains();
    assert_eq!(blocked_batch.mutations.len(), 3);
    drop(batch);
    assert!(path_protection.is_empty());

    // 2. Cross-window chained rename: Window 1 processes A -> B while Window 2's
    //    B -> C holds h2 in PathProtectionRegistry. B is NotFound on disk.
    let now = Instant::now();
    let w1_handle = PathProtectionHandle::from(path_protection.protect_pair(
        Some(lib_id),
        a.clone(),
        b.clone(),
    ));
    let w2_handle =
        PathProtectionHandle::from(path_protection.protect_pair(Some(lib_id), b.clone(), c));
    let action_w1 = resolve_missing_rename_destination(
        lib_id,
        &a,
        &b,
        &protection,
        std::slice::from_ref(&w1_handle),
        &[],
        Some(&handoffs),
        now,
    );
    assert_eq!(
        action_w1,
        RenameAction::Skip,
        "A -> B must NOT delete A while B -> C holds another protection handle"
    );
    // Dropping Window 1's handle still keeps A protected via the handoff guard!
    drop(w1_handle);
    assert!(path_protection.is_protected(lib_id, &a));

    // Window 2 arrives with B -> C: resolves handoff B -> A so it migrates A -> C directly.
    let (effective_from, handoff_guard) =
        resolve_rename_source(Some(&handoffs), lib_id, b.clone(), now);
    assert_eq!(effective_from, a);
    assert!(handoff_guard.is_some());
    drop(handoff_guard);
    drop(w2_handle);
    assert!(path_protection.is_empty());

    // 3. Genuine Rename(A -> B) followed by Delete(B) where NO other rename protects B:
    //    MUST still return RenameAction::DeleteSource so A is cleaned up!
    let solo_handle = PathProtectionHandle::from(path_protection.protect_pair(
        Some(lib_id),
        a.clone(),
        b.clone(),
    ));
    let genuine_delete_action = resolve_missing_rename_destination(
        lib_id,
        &a,
        &b,
        &protection,
        std::slice::from_ref(&solo_handle),
        &[LibraryMutation::Delete {
            path: b.clone(),
            attempt: 0,
        }],
        Some(&handoffs),
        now,
    );
    assert_eq!(
        genuine_delete_action,
        RenameAction::DeleteSource,
        "genuine Rename(A -> B) + Delete(B) must still delete source A"
    );
    drop(solo_handle);
    assert!(path_protection.is_empty());

    // 4. Handoff store enforces per-library bound (256) and TTL expiration cleanly.
    let mut bounded = RenameHandoffStore::default();
    for idx in 0..(MAX_RENAME_HANDOFFS_PER_LIBRARY + 10) {
        let guard = PathProtectionHandle::from(path_protection.protect_path(
            Some(lib_id),
            PathBuf::from(format!("/media/movies/src_{idx}.mkv")),
        ));
        bounded.record_at(
            lib_id,
            PathBuf::from(format!("/media/movies/dst_{idx}.mkv")),
            PathBuf::from(format!("/media/movies/src_{idx}.mkv")),
            Some(guard),
            now,
            RENAME_HANDOFF_TTL,
            MAX_RENAME_HANDOFFS_PER_LIBRARY,
        );
    }
    assert_eq!(
        path_protection.active_count(),
        MAX_RENAME_HANDOFFS_PER_LIBRARY
    );
    assert!(
        bounded
            .take_at(
                lib_id,
                Path::new("/media/movies/dst_0.mkv"),
                now,
                RENAME_HANDOFF_TTL
            )
            .is_none(),
        "oldest entry beyond 256 cap must be evicted"
    );
    // After TTL expires, entries are pruned and all source protections released.
    assert!(
        bounded
            .take_at(
                lib_id,
                Path::new("/media/movies/dst_260.mkv"),
                now + RENAME_HANDOFF_TTL + Duration::from_secs(1),
                RENAME_HANDOFF_TTL
            )
            .is_none()
    );
    assert!(path_protection.is_empty());
}

#[test]
fn rename_handoff_ttl_descendant_dir_rewrite_and_destination_only_isolation()
-> Result<(), Box<dyn std::error::Error>> {
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let registry = with_mount_protection(&protection, |g| g.path_protection());
    let handoffs = Arc::new(std::sync::Mutex::new(RenameHandoffStore::default()));
    let now = Instant::now();

    // 1. Destination-only collision (`A -> B`, `C -> B` in remaining batch or next window):
    //    neither remaining's `h_cb` nor `C -> B`'s target B may suppress DeleteSource(A).
    let a = PathBuf::from("/media/a.mkv");
    let b = PathBuf::from("/media/b.mkv");
    let c = PathBuf::from("/media/c.mkv");
    let h_ab = PathProtectionHandle::from(registry.protect_pair(Some(1), a.clone(), b.clone()));
    let h_cb = PathProtectionHandle::from(registry.protect_pair(Some(1), c.clone(), b.clone()));
    let remaining_cb = vec![LibraryMutation::Rename {
        from: c.clone(),
        to: b.clone(),
        protections: vec![h_cb.clone()],
    }];
    assert!(
        matches!(
            resolve_missing_rename_destination(
                1,
                &a,
                &b,
                &protection,
                std::slice::from_ref(&h_ab),
                &remaining_cb,
                Some(&handoffs),
                now,
            ),
            RenameAction::DeleteSource
        ),
        "Rename(C->B) in remaining batch must not masquerade as downstream B->?"
    );
    // Same across debounce windows (remaining empty, h_cb live in registry):
    assert!(
        matches!(
            resolve_missing_rename_destination(
                1,
                &a,
                &b,
                &protection,
                std::slice::from_ref(&h_ab),
                &[],
                Some(&handoffs),
                now,
            ),
            RenameAction::DeleteSource
        ),
        "Cross-window Rename(C->B) target B must not suppress DeleteSource(A)"
    );
    drop(h_ab);
    drop(h_cb);

    // 2. Child moved into dir (`ShowA/ep1 -> ShowB/ep1`) followed by parent dir rename
    //    (`ShowB -> ShowC`): descendant handoff is extracted & rewritten to `ShowC/ep1`,
    //    and its TTL-bounded source guard expires cleanly without leaking after 60s.
    let src_ep = PathBuf::from("/media/ShowA/ep1.mkv");
    let mid_ep = PathBuf::from("/media/ShowB/ep1.mkv");
    let dir_b = PathBuf::from("/media/ShowB");
    let dir_c = PathBuf::from("/media/ShowC");
    let h_ep =
        PathProtectionHandle::from(registry.protect_pair(Some(1), src_ep.clone(), mid_ep.clone()));
    let h_dir =
        PathProtectionHandle::from(registry.protect_pair(Some(1), dir_b.clone(), dir_c.clone()));
    assert!(matches!(
        resolve_missing_rename_destination(
            1,
            &src_ep,
            &mid_ep,
            &protection,
            std::slice::from_ref(&h_ep),
            &[],
            Some(&handoffs),
            now,
        ),
        RenameAction::Skip
    ));
    drop(h_ep);
    drop(h_dir);

    // Before TTL expires, source_ep is protected; after TTL expires (even with NO further
    // renames to trigger prune_expired!), registry stops treating source_ep as protected.
    assert!(registry.is_protected_at(1, &src_ep, now + Duration::from_secs(30)));
    assert!(!registry.is_protected_at(1, &src_ep, now + RENAME_HANDOFF_TTL));

    // Directory rename `ShowB -> ShowC` before TTL extracts descendant handoff and rewrites dest.
    let descendants = lock_unpoisoned(&handoffs).take_descendants_at(
        1,
        &dir_b,
        now + Duration::from_secs(1),
        RENAME_HANDOFF_TTL,
    );
    assert_eq!(descendants.len(), 1);
    let (pending_to, entry) = &descendants[0];
    assert_eq!(pending_to, &mid_ep);
    assert_eq!(entry.original_from, src_ep);
    let rewritten = dir_c.join(pending_to.strip_prefix(&dir_b)?);
    assert_eq!(rewritten, PathBuf::from("/media/ShowC/ep1.mkv"));
    Ok(())
}

#[test]
fn queued_cloud_rename_reclassifies_both_endpoints_after_folder_detach() -> anyhow::Result<()> {
    let mut library = LibraryRow {
        id: 21,
        name: "Cloud".into(),
        r#type: "Movies".into(),
        kind: "physical".into(),
        external_list_id: None,
        paths: serde_json::json!(["/cloud/A", "/cloud/B", "/cloud/C"]),
        options: serde_json::json!({}),
        created_at: chrono::Utc::now(),
        last_scan_at: None,
    };
    let from = Path::new("/cloud/A/film.mkv");
    let to = Path::new("/cloud/B/film.mkv");
    assert_eq!(scoped_action(&library, from, to)?, None);
    for (attached, expected) in [
        (vec!["/cloud/A", "/cloud/B"], None),
        (vec!["/cloud/A"], Some(RenameAction::DeleteSource)),
        (vec!["/cloud/B"], Some(RenameAction::RescanDestination)),
        (vec!["/cloud/C"], Some(RenameAction::Skip)),
    ] {
        library.paths = serde_json::json!(attached);
        assert_eq!(scoped_action(&library, from, to)?, expected);
    }
    library.paths = serde_json::json!(["/cloud/A", null]);
    assert!(scoped_action(&library, from, to).is_err());
    Ok(())
}

#[test]
fn resolved_handoff_uses_original_catalog_source_for_root_authorization() -> anyhow::Result<()> {
    let library = LibraryRow {
        id: 21,
        name: "Cloud".into(),
        r#type: "Movies".into(),
        kind: "physical".into(),
        external_list_id: None,
        paths: serde_json::json!(["/cloud/B"]),
        options: serde_json::json!({}),
        created_at: chrono::Utc::now(),
        last_scan_at: None,
    };
    let store = Arc::new(std::sync::Mutex::new(RenameHandoffStore::default()));
    let now = Instant::now();
    let intermediate = PathBuf::from("/cloud/B/intermediate.mkv");
    lock_unpoisoned(&store).record_at(
        21,
        intermediate.clone(),
        "/cloud/A/film.mkv".into(),
        None,
        now,
        RENAME_HANDOFF_TTL,
        MAX_RENAME_HANDOFFS_PER_LIBRARY,
    );
    let (source, _) = resolve_rename_source(Some(&store), 21, intermediate, now);
    assert_eq!(
        scoped_action(&library, &source, Path::new("/cloud/B/final.mkv"))?,
        Some(RenameAction::RescanDestination)
    );
    Ok(())
}
