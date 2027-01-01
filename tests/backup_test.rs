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
        let endpoint = match emby_db::pool::BackupEndpoint::verify(&source.state.db).await {
            Ok(endpoint) => endpoint,
            Err(error) => panic!("live endpoint verification failed: {error}"),
        };
        let probe = match endpoint.open_pool().await {
            Ok(probe) => probe,
            Err(error) => panic!("pinned database reconnect failed: {error}"),
        };
        let live = source.state.db.connect_options();
        let pinned = probe.connect_options();
        assert_eq!(live.get_host(), pinned.get_host());
        assert_eq!(live.get_port(), pinned.get_port());
        assert_eq!(live.get_socket(), pinned.get_socket());
        let Ok(transport) = emby_db::pool::backup_transport(&probe) else {
            panic!("could not inspect pinned TLS options");
        };
        assert_eq!(transport["PGSSLMODE"], endpoint.ssl_mode);
        if let Some(ip) = endpoint.address {
            assert_eq!(transport["PGHOSTADDR"], ip.to_string());
        } else {
            assert!(live.get_socket().is_some() || live.get_host().starts_with('/'));
        }
        probe.close().await;

        // Also prove verification works through TCP port-forwarding / NAT where
        // the client dial address and port differ from `inet_server_addr()` /
        // `inet_server_port()`, pinning the client-reachable loopback address.
        if live.get_socket().is_none() && !live.get_host().starts_with('/') {
            let upstream_host = live.get_host().to_owned();
            let upstream_port = live.get_port();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let proxy_addr = listener.local_addr().unwrap();
            let forwarder = tokio::spawn(async move {
                loop {
                    let Ok((mut inbound, _)) = listener.accept().await else {
                        break;
                    };
                    let target = (upstream_host.clone(), upstream_port);
                    tokio::spawn(async move {
                        if let Ok(mut outbound) = tokio::net::TcpStream::connect(target).await {
                            let _ =
                                tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                        }
                    });
                }
            });
            let proxied_options = (*live).clone().host("127.0.0.1").port(proxy_addr.port());
            let proxied_pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(2)
                .connect_with(proxied_options)
                .await
                .unwrap();
            let proxied_endpoint = emby_db::pool::BackupEndpoint::verify(&proxied_pool)
                .await
                .expect("NAT/port-forwarded backup endpoint verification should succeed");
            assert_eq!(
                proxied_endpoint.address,
                Some(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST))
            );
            let proxied_probe = proxied_endpoint.open_pool().await.unwrap();
            proxied_probe.close().await;
            proxied_pool.close().await;
            forwarder.abort();
        }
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
            let (stopping, stopped) = tokio::sync::oneshot::channel();
            let (release, held) = tokio::sync::oneshot::channel();
            let admission = &target.state.jobs.maintenance;
            let Ok(worker) = admission.start_worker(|mut stop| {
                tokio::spawn(async move {
                    assert!(stop.wait_for(|stop| *stop).await.is_ok());
                    assert!(stopping.send(()).is_ok());
                    assert!(held.await.is_ok());
                })
            }) else {
                panic!("maintenance worker rejected")
            };
            let restore = start_operation(&target, &path, &token, "restore");
            tokio::pin!(restore);
            tokio::select! {
                _ = &mut restore => panic!("restore bypassed the maintenance drain"),
                result = stopped => assert!(result.is_ok()),
            }
            assert!(admission.admit().is_err());
            assert!(!target.state.db.is_closed());
            assert_eq!(*target.control_rx.borrow(), ServerControl::None);
            assert!(
                std::fs::read_to_string(&restored_marker)
                    .is_ok_and(|v| v == "target before restore")
            );
            assert!(release.send(()).is_ok());
            assert!(worker.await.is_ok());
            restore.await;
            assert!(admission.admit().is_err());
            assert!(!*target.state.jobs.subscribe_job_shutdown().borrow());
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
