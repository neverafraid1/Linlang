//! Exercise pg_dump and pg_restore only between two disposable application instances.
//! CI installs the same PostgreSQL client major version as the server.

use std::time::Duration;

use emby_app::types::ServerControl;
use emby_db::repo::users;
use serde_json::Value;

use crate::common::{TestApp, with_isolated_app};

const BACKUPS: &str = "/Linlang/Backups";

async fn start_operation(app: &TestApp, path: &str, token: &str, operation: &str) {
    let response = app.post_auth(path, token).send().await.unwrap();
    assert_eq!(response.status(), 202);
    let status: Value = response.json().await.unwrap();
    assert_eq!(status["Running"], true);
    assert_eq!(status["Operation"], operation);
    assert!(
        app.state
            .jobs
            .wait_for_active_jobs(Duration::from_secs(60))
            .await
    );
}

#[tokio::test]
#[ignore = "需要两个隔离 PostgreSQL 19 测试库和配套客户端"]
async fn backup_download_upload_restore_roundtrip() {
    with_isolated_app(|source, pool| async move {
        let (source_id, token, _) = source
            .create_and_login_user(&pool, "backup-admin", true)
            .await;
        let source_config = &source.state.config;
        std::fs::create_dir_all(&source_config.config_dir).unwrap();
        let marker = source_config.config_dir.join("backup-test.txt");
        std::fs::write(&marker, "snapshot").unwrap();

        start_operation(&source, BACKUPS, &token, "backup").await;
        let list: Value = source
            .get_auth(BACKUPS, &token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list["Status"]["Running"], false);
        let name = list["Status"]["BackupName"]
            .as_str()
            .unwrap_or_else(|| panic!("Backup failed: {}", list["Status"]["Message"]));
        assert_eq!(list["Backups"][0]["Name"], name);
        let download = source
            .get_auth(&format!("{BACKUPS}/{name}"), &token)
            .send()
            .await
            .unwrap();
        assert_eq!(download.status(), 200);
        assert_eq!(download.headers()["content-type"], "application/gzip");
        let archive = download.bytes().await.unwrap();
        assert_eq!(list["Backups"][0]["Size"], archive.len());
        std::fs::write(&marker, "source after backup").unwrap();

        let source_root = source_config.data_dir.clone();
        let source_db = pool.connect_options().get_database().unwrap().to_owned();
        with_isolated_app(move |target, target_pool| async move {
            let config = &target.state.config;
            assert_ne!(config.data_dir, source_root);
            let options = target_pool.connect_options();
            let database = options.get_database().unwrap();
            assert_ne!(database, source_db);
            assert!(database.starts_with("linlang_contract_") && database.ends_with("_test"));
            assert_eq!(
                target.state.db.connect_options().get_database(),
                Some(database)
            );
            let (old_id, token, _) = target
                .create_and_login_user(&target_pool, "restore-admin", true)
                .await;
            assert!(
                users::get_by_id(&target_pool, source_id)
                    .await
                    .unwrap()
                    .is_none()
            );
            std::fs::create_dir_all(&config.config_dir).unwrap();
            let restored_marker = config.config_dir.join("backup-test.txt");
            std::fs::write(&restored_marker, "target before restore").unwrap();

            let size = archive.len();
            let upload = target
                .post_auth(&format!("{BACKUPS}/Upload"), &token)
                .header("Content-Type", "application/gzip")
                .body(archive)
                .send()
                .await
                .unwrap();
            assert_eq!(upload.status(), 201);
            let uploaded: Value = upload.json().await.unwrap();
            assert_eq!(uploaded["Size"], size);
            let name = uploaded["Name"].as_str().unwrap();
            assert!(name.starts_with("uploaded-") && name.ends_with(".tar.gz"));

            // The restore closes the service pool and replaces the schema.
            // Reconnect only after the worker has handed off to supervision.
            target_pool.close().await;
            let path = format!("{BACKUPS}/{name}/Restore");
            start_operation(&target, &path, &token, "restore").await;
            assert_eq!(*target.control_rx.borrow(), ServerControl::Restart);
            assert!(target.state.db.is_closed());
            let restored = emby_db::pool::create_pool(&config.database_url, 2)
                .await
                .unwrap();
            assert!(
                users::get_by_id(&restored, source_id)
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(users::get_by_id(&restored, old_id).await.unwrap().is_none());
            assert_eq!(
                std::fs::read_to_string(restored_marker).unwrap(),
                "snapshot"
            );
            restored.close().await;
        })
        .await;

        assert_eq!(
            std::fs::read_to_string(marker).unwrap(),
            "source after backup"
        );
        assert!(users::get_by_id(&pool, source_id).await.unwrap().is_some());
    })
    .await;
}
