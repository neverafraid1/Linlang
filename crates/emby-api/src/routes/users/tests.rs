use super::*;
use emby_app::user_helpers::effective_user_policy;
use emby_app::user_helpers::verify_password;
use emby_app::user_helpers::{effective_user_configuration, preserve_private_user_configuration};

#[tokio::test]
async fn client_disconnect_does_not_abandon_committed_authorization_changes() {
    let (committed, ready) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    let (evicted, done) = tokio::sync::oneshot::channel();
    let jobs = emby_app::runtime::JobRuntime::default();
    let owner = jobs.clone();
    let request = tokio::spawn(async move {
        owner
            .run_owned(async move {
                committed.send(()).unwrap();
                resume.await.unwrap();
                evicted.send(()).unwrap();
                Ok::<_, ApiError>(StatusCode::NO_CONTENT)
            })
            .await
    });
    ready.await.unwrap();
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert!(!jobs.wait_for_active_jobs(std::time::Duration::ZERO).await);
    release.send(()).unwrap();
    done.await.unwrap();
    assert!(
        jobs.wait_for_active_jobs(std::time::Duration::from_secs(1))
            .await
    );
}

#[test]
fn empty_password_represents_an_unconfigured_emby_password() {
    assert_eq!(password_hash_for("").unwrap(), "");
    assert!(verify_password("", ""));
    assert!(!verify_password("not-empty", ""));
}

#[test]
fn create_user_ignores_non_contract_password_field() {
    let request: CreateUserBody = serde_json::from_value(json!({
        "Name": "compat-user",
        "Password": "must-not-be-applied"
    }))
    .unwrap();

    assert_eq!(request.name.as_deref(), Some("compat-user"));
}

#[test]
fn linlang_create_user_accepts_optional_password_in_pascal_or_camel_case() {
    let pascal: CreateLinlangUserBody = serde_json::from_value(json!({
        "Name": "admin-created",
        "Password": "strong-password"
    }))
    .unwrap();
    assert_eq!(pascal.name.as_deref(), Some("admin-created"));
    assert_eq!(pascal.password.as_deref(), Some("strong-password"));

    let lower: CreateLinlangUserBody = serde_json::from_value(json!({
        "name": "no-pw-user"
    }))
    .unwrap();
    assert_eq!(lower.name.as_deref(), Some("no-pw-user"));
    assert_eq!(lower.password, None);

    let defaults = default_user_policy();
    assert_eq!(defaults["EnableContentDownloading"], json!(false));
}

#[test]
fn user_defaults_follow_reference_emby_and_hide_legacy_fields() {
    let policy = effective_user_policy(&json!({
        "IsHidden": true,
        "EnableLiveTvManagement": true,
        "EnableLiveTvAccess": true,
        "BlockedFolders": ["legacy-folder"],
        "AuthenticationProviderId": null,
    }));
    let configuration = effective_user_configuration(&json!({
        "AudioLanguagePreference": null,
        "EnableNextEpisodeAutoPlay": false,
    }));

    assert_eq!(policy["IsHidden"], true);
    assert_eq!(policy["IsHiddenRemotely"], true);
    assert_eq!(policy["EnableSubtitleManagement"], false);
    assert_eq!(policy["EnableLiveTvManagement"], false);
    assert_eq!(policy["EnableLiveTvAccess"], false);
    assert!(policy.get("BlockedFolders").is_none());
    assert!(policy.get("AuthenticationProviderId").is_none());
    assert_eq!(configuration["SubtitleMode"], "Smart");
    assert_eq!(configuration["EnableNextEpisodeAutoPlay"], false);
    assert!(configuration.get("AudioLanguagePreference").is_none());
}

#[test]
fn full_configuration_updates_cannot_undo_library_display_preferences() {
    let existing = json!({
        "OrderedViews": ["first", "second"],
        "LinlangLibraryDisplayConfigured": true,
        "LinlangLibraryDisplayOrder": ["first", "hidden", "second"],
        "DisplayPreferences": { "home": "grid" },
    });
    let replacement = json!({
        "OrderedViews": [],
        "EnableNextEpisodeAutoPlay": false,
    });

    let preserved = preserve_private_user_configuration(&existing, &replacement);
    assert_eq!(preserved["OrderedViews"], json!(["first", "second"]));
    assert_eq!(preserved["LinlangLibraryDisplayConfigured"], true);
    assert_eq!(
        preserved["LinlangLibraryDisplayOrder"],
        json!(["first", "hidden", "second"])
    );
    assert_eq!(preserved["DisplayPreferences"]["home"], "grid");
    assert_eq!(preserved["EnableNextEpisodeAutoPlay"], false);
}

#[tokio::test]
async fn cross_user_avatar_reads_and_uploads_reject_before_db_or_body_buffering()
-> Result<(), Box<dyn std::error::Error>> {
    use axum::{
        extract::DefaultBodyLimit,
        http::{Method, Request},
    };
    use tower::ServiceExt;

    let root = tempfile::tempdir()?;
    let factory = crate::test_state(root.path());
    factory.db.close().await;
    let users = factory.isolated_wiring().finish().users;
    let own_id = Uuid::new_v4();
    let other_id = Uuid::new_v4();
    let auth = AuthenticatedUser {
        user_id: own_id,
        user_name: Some("viewer".into()),
        is_admin: false,
        is_api_key: false,
        device_id: "dev".into(),
        client_name: None,
        token: "tok".into(),
        session_id: "sid".into(),
    };
    let app = router()
        .with_state(users)
        .layer(Extension(auth))
        .layer(DefaultBodyLimit::max(4));

    // Cross-user GET/HEAD must return 403 before touching the closed DB.
    for (method, path) in [
        (Method::GET, format!("/Users/{other_id}/Images/Primary")),
        (Method::HEAD, format!("/Users/{other_id}/Images/Primary/0")),
    ] {
        let req = Request::builder()
            .method(method)
            .uri(&path)
            .body(Body::empty())?;
        let resp = app.clone().oneshot(req).await?;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "{path}");
    }

    // Cross-user POST with a body exceeding DefaultBodyLimit must return 403 (not 413),
    // proving the compatibility stub no longer buffers discarded bytes.
    let upload = Request::post(format!("/Users/{other_id}/Images/Primary"))
        .body(Body::from(vec![b'x'; 128]))?;
    let resp = app.oneshot(upload).await?;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    Ok(())
}

#[tokio::test]
async fn wan_public_users_and_login_enforce_global_remote_access_fail_closed()
-> Result<(), Box<dyn std::error::Error>> {
    use axum::{
        extract::ConnectInfo,
        http::{Request, header},
    };
    use emby_app::runtime::ClientNetworkConfig;
    use std::net::SocketAddr;
    use tower::ServiceExt;

    let root = tempfile::tempdir()?;
    let factory = crate::test_state(root.path());
    factory.db.close().await;
    factory.runtime_config.write().await.client_network = Some(ClientNetworkConfig::default());
    factory.runtime_config.write().await.enable_remote_access = Some(Ok(false));
    let users = factory.isolated_wiring().finish().users;
    let app = router().with_state(users);

    let wan: SocketAddr = "203.0.113.5:55555".parse()?;

    let mut public_req = Request::get("/Users/Public").body(Body::empty())?;
    public_req.extensions_mut().insert(ConnectInfo(wan));
    assert_eq!(
        app.clone().oneshot(public_req).await?.status(),
        StatusCode::FORBIDDEN
    );

    let mut login_req = Request::post("/Users/AuthenticateByName")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"Username":"alice","Pw":"secret"}"#))?;
    login_req.extensions_mut().insert(ConnectInfo(wan));
    assert_eq!(
        app.clone().oneshot(login_req).await?.status(),
        StatusCode::FORBIDDEN
    );

    factory.runtime_config.write().await.enable_remote_access = Some(Ok(true));
    factory.runtime_config.write().await.client_network = Some(ClientNetworkConfig {
        remote_ip_filter: vec!["203.0.113.0/24".into()],
        is_remote_ip_filter_blacklist: true,
        ..Default::default()
    });
    let mut blocked = Request::post("/Users/AuthenticateByName")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"Username":"alice","Pw":"secret"}"#))?;
    blocked.extensions_mut().insert(ConnectInfo(wan));
    assert_eq!(
        app.clone().oneshot(blocked).await?.status(),
        StatusCode::FORBIDDEN
    );
    factory.runtime_config.write().await.client_network = Some(ClientNetworkConfig::default());

    // Corrupt persisted enable_remote_access must fail closed (500), never default to true.
    factory.runtime_config.write().await.enable_remote_access = Some(Err(
        emby_core::DomainError::InvalidConfiguration("corrupt".into()),
    ));
    let mut corrupt_public = Request::get("/Users/Public").body(Body::empty())?;
    corrupt_public.extensions_mut().insert(ConnectInfo(wan));
    assert_eq!(
        app.clone().oneshot(corrupt_public).await?.status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );

    let mut corrupt_login = Request::post("/Users/AuthenticateByName")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"Username":"alice","Pw":"secret"}"#))?;
    corrupt_login.extensions_mut().insert(ConnectInfo(wan));
    assert_eq!(
        app.oneshot(corrupt_login).await?.status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    Ok(())
}

#[tokio::test]
async fn malformed_forwarded_header_still_enters_login_and_reset_rate_limiter()
-> Result<(), Box<dyn std::error::Error>> {
    use axum::{
        extract::ConnectInfo,
        http::{Request, header},
    };
    use emby_app::runtime::ClientNetworkConfig;
    use std::net::SocketAddr;
    use tower::ServiceExt;

    let root = tempfile::tempdir()?;
    let factory = crate::test_state(root.path());
    factory.db.close().await;
    factory.runtime_config.write().await.client_network = Some(ClientNetworkConfig {
        is_behind_proxy: true,
        ..Default::default()
    });
    factory.runtime_config.write().await.enable_remote_access = Some(Ok(true));

    let users = factory.isolated_wiring().finish().users;
    let app = router().with_state(users);
    let proxy_peer: SocketAddr = "127.0.0.1:44444".parse()?;

    // Even with a closed DB, 5 attempts on ForgotPassword with `X-Forwarded-For: unknown`
    // record failures against UNKNOWN_REMOTE_RATE_LIMIT_IP (0.0.0.0) and the 6th hits 429.
    for _ in 0..5 {
        let mut req = Request::post("/Users/ForgotPassword")
            .header(header::CONTENT_TYPE, "application/json")
            .header("X-Forwarded-For", "unknown")
            .body(Body::from(r#"{"EnteredUsername":""}"#))?;
        req.extensions_mut().insert(ConnectInfo(proxy_peer));
        assert_eq!(app.clone().oneshot(req).await?.status(), StatusCode::OK);
    }
    let mut blocked_reset = Request::post("/Users/ForgotPassword")
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Forwarded-For", "unknown")
        .body(Body::from(r#"{"EnteredUsername":""}"#))?;
    blocked_reset
        .extensions_mut()
        .insert(ConnectInfo(proxy_peer));
    assert_eq!(
        app.clone().oneshot(blocked_reset).await?.status(),
        StatusCode::TOO_MANY_REQUESTS
    );

    // Redeem with malformed X-Forwarded-For also shares the sentinel bucket -> 429.
    let mut blocked_redeem = Request::post("/Users/ForgotPassword/Pin")
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Forwarded-For", "unknown")
        .body(Body::from(r#"{"Pin":"123456"}"#))?;
    blocked_redeem
        .extensions_mut()
        .insert(ConnectInfo(proxy_peer));
    assert_eq!(
        app.oneshot(blocked_redeem).await?.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    Ok(())
}

#[tokio::test]
async fn oversized_typed_setting_and_configuration_patch_reject_before_db()
-> Result<(), Box<dyn std::error::Error>> {
    use axum::http::{Request, header};
    use emby_app::user_helpers::{MAX_TYPED_SETTING_VALUE_BYTES, MAX_USER_CONFIGURATION_BYTES};
    use tower::ServiceExt;

    let root = tempfile::tempdir()?;
    let factory = crate::test_state(root.path());
    factory.db.close().await;
    let users = factory.isolated_wiring().finish().users;
    let uid = Uuid::new_v4();
    let auth = AuthenticatedUser {
        user_id: uid,
        user_name: Some("viewer".into()),
        is_admin: false,
        is_api_key: false,
        device_id: "dev".into(),
        client_name: None,
        token: "tok".into(),
        session_id: "sid".into(),
    };
    let app = router().with_state(users).layer(Extension(auth));

    let big_typed = Request::post(format!("/Users/{uid}/TypedSettings/playback"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!("x".repeat(MAX_TYPED_SETTING_VALUE_BYTES)).to_string(),
        ))?;
    assert_eq!(
        app.clone().oneshot(big_typed).await?.status(),
        StatusCode::BAD_REQUEST
    );

    let big_partial = Request::post(format!("/Users/{uid}/Configuration/Partial"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"blob": "x".repeat(MAX_USER_CONFIGURATION_BYTES)}).to_string(),
        ))?;
    assert_eq!(
        app.oneshot(big_partial).await?.status(),
        StatusCode::BAD_REQUEST
    );
    Ok(())
}
