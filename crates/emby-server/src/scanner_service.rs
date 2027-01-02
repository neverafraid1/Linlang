//! PostgreSQL acceptance tests for the assembled indexer.
#[cfg(test)]
mod tests {
    use super::super::*;
    use crate::tests::{mount_movie_paths, mount_test_state, seed_mount_test_library_and_movies};
    use emby_app::indexing::*;
    use emby_db::repo::{items, libraries};
    use emby_library::mount::*;
    use emby_library::realtime::PendingRename;
    use emby_scanner::scanner::ScanTarget;
    use std::{
        collections::{HashMap, HashSet},
        path::Path,
    };
    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn settings_retry_recovers_strict_limits_before_enabling_deletions() -> anyhow::Result<()>
    {
        let (_temp, mut state) = mount_test_state().await?;
        state.db = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&state.config.database_url)
            .await?;
        // Shadow the settings table on this connection only. The first read fails.
        sqlx::query("CREATE TEMP TABLE server_settings (key text)")
            .execute(&state.db)
            .await?;
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        assert!(!ensure_delete_settings(&state.indexer()).await);
        assert!(!state.runtime_config.read().await.delete_settings_ready);
        sqlx::query("ALTER TABLE pg_temp.server_settings ADD COLUMN value text")
            .execute(&state.db)
            .await?;
        sqlx::query(
            "INSERT INTO pg_temp.server_settings VALUES
             ('unrelated', NULL),
             ('scan_delete_protect_min_items', '1'),
             ('scan_delete_protect_max_ratio_percent', 'abc')",
        )
        .execute(&state.db)
        .await?;
        assert!(!ensure_delete_settings(&state.indexer()).await);
        assert!(!state.runtime_config.read().await.delete_settings_ready);
        sqlx::query("UPDATE pg_temp.server_settings SET value = '5' WHERE key = 'scan_delete_protect_max_ratio_percent'")
            .execute(&state.db)
            .await?;
        // An unfiltered read would try to decode the unrelated NULL.
        assert!(ensure_delete_settings(&state.indexer()).await);
        let rt = state.runtime_config.read().await;
        assert!(
            DeleteBudgetGuard::reserve(&protection, 1, 20, 1, rt.delete_limits(), false, &[])
                .is_ok()
        );
        assert!(
            DeleteBudgetGuard::reserve(&protection, 1, 20, 2, rt.delete_limits(), false, &[])
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL test database"]
    async fn full_scan_reconcile_aborts_when_mount_backoff_recorded_even_with_mass_delete()
    -> anyhow::Result<()> {
        let (temp, state) = mount_test_state().await?;
        let root = temp.path().join("Movies");
        let paths = mount_movie_paths(&root, 60);
        let options = serde_json::json!({ "LinlangAllowMassDelete": true });
        let library_id =
            seed_mount_test_library_and_movies(&state.db, &root, &options, &paths).await?;
        for path in &paths[..30] {
            tokio::fs::remove_file(path).await?;
        }

        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let roots = vec![root.clone()];
        check_scan_mounts(&roots, None, &protection)
            .await
            .map_err(anyhow::Error::msg)?;
        let lib = libraries::get_by_id(&state.db, library_id).await?.unwrap();
        let rt = state.runtime_config.read().await.clone();
        let scan = LibraryScan::new(
            &state.indexer(),
            lib,
            roots,
            options,
            &rt,
            true,
            None,
            false,
            HashSet::new(),
            &protection,
        )
        .await?;
        let mut ingestion = scan
            .discover(vec![ScanTarget::RecursiveDir(root.clone())])
            .await?;
        assert!(ingestion.errors.is_empty(), "{:?}", ingestion.errors);
        assert_eq!(ingestion.scanned_paths.len(), 30);
        ingestion.scanned_paths.sort_unstable();

        // A concurrent probe fails after the opening health check and discovery.
        record_mount_failure(&protection, &root);
        for traversal_failed in [false, true] {
            let failure = scan
                .finish_catalog(
                    &ingestion.scanned_paths,
                    &mut ingestion.changes,
                    traversal_failed,
                )
                .await
                .unwrap_err();
            assert!(failure.is::<emby_library::reconcile::MountUnavailable>());
            assert!(failure.to_string().contains("backoff"), "{failure}");
        }
        assert!(
            libraries::get_by_id(&state.db, library_id)
                .await?
                .unwrap()
                .last_scan_at
                .is_none()
        );
        let remaining = count_library_physical_versions(&state.db, library_id).await?;
        libraries::delete(&state.db, library_id).await?;
        assert_eq!(remaining, 60);
        assert_eq!(ingestion.changes.removed_count, 0);
        assert_scoped_reconciliation(&state, &temp.path().join("Scoped")).await
    }

    async fn assert_scoped_reconciliation(
        state: &ServiceFactory,
        root: &Path,
    ) -> anyhow::Result<()> {
        let target = root.join("Action%_1");
        let sibling = root.join("ActionAA1");
        let paths = [
            target.join("Moved (2024).mkv"),
            target.join("Kept (2023).mkv"),
            target.join("Renaming (2022).mkv"),
            sibling.join("Other (2021).mkv"),
            root.join("Root (2020).mkv"),
        ];
        let options = serde_json::json!({"LinlangRefreshMetadataDuringLibraryScan": false});
        let id = seed_mount_test_library_and_movies(&state.db, root, &options, &paths).await?;
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let epoch = state.media_cache.media_read_cache_epoch();
        run_library_scan(
            &state.indexer(),
            Some(id),
            None,
            true,
            false,
            None,
            Some(&protection),
        )
        .await?;
        assert!(
            libraries::get_by_id(&state.db, id)
                .await?
                .unwrap()
                .last_scan_at
                .is_some()
        );
        assert_eq!(state.media_cache.media_read_cache_epoch(), epoch);
        let stamp = || {
            sqlx::query_scalar::<_, i64>("SELECT xmin::text::bigint FROM libraries WHERE id=$1")
                .bind(id)
                .fetch_one(&state.db)
        };
        let full_scan_stamp = stamp().await?;
        let unchanged = HashSet::from([target.clone()]);
        run_library_scan(
            &state.indexer(),
            Some(id),
            Some(&unchanged),
            true,
            false,
            None,
            Some(&protection),
        )
        .await?;
        assert_eq!(stamp().await?, full_scan_stamp);
        assert_eq!(state.media_cache.media_read_cache_epoch(), epoch);
        let _rename = PendingRename::register(&protection, id, &paths[2], &target.join("Next.mkv"));
        for index in [0, 2, 3, 4] {
            tokio::fs::remove_file(&paths[index]).await?;
        }
        for event in [root, paths[1].as_path()] {
            let batch = HashSet::from([event.to_owned()]);
            run_library_scan(
                &state.indexer(),
                Some(id),
                Some(&batch),
                true,
                false,
                None,
                Some(&protection),
            )
            .await?;
            assert_eq!(
                count_library_physical_versions(&state.db, id).await?,
                paths.len()
            );
            assert_eq!(stamp().await?, full_scan_stamp);
            assert_eq!(state.media_cache.media_read_cache_epoch(), epoch);
        }
        let new = target.join("Final (2024).mkv");
        tokio::fs::write(&new, b"fake-video").await?;
        let batch = HashSet::from([target]);
        run_library_scan(
            &state.indexer(),
            Some(id),
            Some(&batch),
            true,
            false,
            None,
            Some(&protection),
        )
        .await?;
        for path in paths.iter().chain([&new]) {
            let row = items::get_by_path_projected(
                &state.db,
                Some(id),
                &path.to_string_lossy(),
                Default::default(),
            )
            .await?;
            assert_eq!(row.is_some(), path != &paths[0], "{}", path.display());
        }
        assert_eq!(stamp().await?, full_scan_stamp);
        assert_ne!(state.media_cache.media_read_cache_epoch(), epoch);
        libraries::delete(&state.db, id).await?;
        Ok(())
    }

    #[tokio::test]
    async fn invalid_policy_blocks_startup_and_retry_without_partial_publication()
    -> anyhow::Result<()> {
        let state = crate::tests::shutdown_test_state()?;
        let settings = HashMap::from([
            ("scan_delete_protect_min_items".to_owned(), "1".to_owned()),
            (
                "scan_delete_protect_max_ratio_percent".to_owned(),
                "999".to_owned(),
            ),
        ]);
        crate::load_runtime_config(&state.runtime_config, &state.budget, &settings, true).await;
        let runtime = &state.runtime_config;
        assert!(!runtime.read().await.delete_settings_ready);
        assert!(!recover_delete_settings(runtime, async { Ok(settings) }).await);
        let rt = runtime.read().await;
        assert!(!rt.delete_settings_ready);
        assert_eq!(rt.scan_delete_protect_min_items, 50);
        Ok(())
    }
}
