//! Emby redirect and subtitle delivery adapters shared by downloads and streaming.
use crate::{
    ApiError, ApiResult,
    access::{resolve_client_ip, resolve_client_network, resolve_client_network_checked},
    middleware::auth::{AuthenticatedUser, header_value},
};
use axum::{
    body::Body,
    extract::{ConnectInfo, Extension},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use emby_app::delivery::{Delivery, DeliverySource};

#[cfg(test)]
use emby_app::delivery::{CONTEXT_UNAVAILABLE, NETWORK_UNAVAILABLE};
#[cfg(test)]
use emby_dto::admin::DirectLinkNetworkPolicy;
#[cfg(test)]
use emby_playback::direct_link::CONFIG_UNAVAILABLE;
use emby_playback::{
    delivery::DeliveryPlan,
    direct_link::{DirectLinkContext, DirectLinkRequestType, ResolvedDirectLink},
};
use std::net::{IpAddr, SocketAddr};

pub(crate) async fn diagnostic_context(
    state: &Delivery,
    auth: &AuthenticatedUser,
    item: Option<&DeliverySource>,
    path: &str,
    request: DirectLinkRequest<'_>,
) -> ApiResult<DirectLinkContext> {
    let network = resolve_client_network(&state.accounts, request.headers, request.peer_ip()).await;
    let mut ctx = build_context(auth, item, path, &request, network);
    ctx.username = state.username(auth).await?.ok_or_else(missing_user)?;
    Ok(ctx)
}

pub(crate) struct DirectLinkRequest<'a> {
    pub request_type: DirectLinkRequestType,
    pub headers: &'a HeaderMap,
    pub connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    pub play_session_id: Option<&'a str>,
}

impl DirectLinkRequest<'_> {
    fn peer_ip(&self) -> Option<IpAddr> {
        self.connect_info
            .as_ref()
            .map(|Extension(ConnectInfo(addr))| addr.ip())
    }
}

fn missing_user() -> ApiError {
    ApiError::Unauthorized("User no longer exists".into())
}

fn build_context(
    auth: &AuthenticatedUser,
    item: Option<&DeliverySource>,
    path: &str,
    request: &DirectLinkRequest<'_>,
    (client_ip, is_lan): (Option<IpAddr>, bool),
) -> DirectLinkContext {
    DirectLinkContext {
        request_type: request.request_type,
        item_id: item.map(|row| row.id),
        item_name: item.map(|row| row.name.clone()),
        library_id: item.map(|row| row.library_id),
        user_id: auth.user_id,
        username: String::new(),
        path: path.to_owned(),
        raw_path: item.and_then(|row| row.path.clone()),
        size: item.and_then(|row| row.size),
        container: item.and_then(|row| row.container.clone()),
        etag: item.and_then(|row| row.etag.clone()),
        client_ip,
        is_lan,
        user_agent: header_value(request.headers, &["User-Agent"]),
        device_id: auth.device_id.clone(),
        play_session_id: request.play_session_id.map(str::to_owned),
        range: header_value(request.headers, &["Range"]),
    }
}

/// Call only after authorizing access to the selected media source and operation.
pub(crate) async fn try_direct_link_redirect(
    state: &Delivery,
    auth: &AuthenticatedUser,
    item: &DeliverySource,
    path: &str,
    request: DirectLinkRequest<'_>,
) -> Option<Response> {
    let read = state.load();
    redirect_with_setting(state, auth, item, path, request, read).await
}

async fn redirect_with_setting(
    state: &Delivery,
    auth: &AuthenticatedUser,
    item: &DeliverySource,
    path: &str,
    request: DirectLinkRequest<'_>,
    read: impl Future<Output = emby_playback::PlaybackResult<()>>,
) -> Option<Response> {
    let peer = request.peer_ip();
    let socket = resolve_client_ip(request.headers, peer, false).map(|ip| ip.to_canonical());
    let context = build_context(auth, Some(item), path, &request, (socket, false));
    let network = resolve_client_network_checked(&state.accounts, request.headers, peer);
    plan_response(state.decide(auth, context, read, network).await)
}
fn plan_response(plan: emby_app::AppResult<DeliveryPlan<ResolvedDirectLink>>) -> Option<Response> {
    match plan {
        Ok(plan) => resolution_response(plan),
        Err(error) => Some(ApiError::from(error).into_response()),
    }
}

fn resolution_response(resolution: DeliveryPlan<ResolvedDirectLink>) -> Option<Response> {
    let (status, message) = match resolution {
        DeliveryPlan::Redirect(resolved) => return Some(redirect_response(resolved)),
        DeliveryPlan::Rejected { status, message } => (status, message),
        DeliveryPlan::Continue => return None,
    };
    Some(
        (
            StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
            [(header::CONTENT_TYPE, "text/plain")],
            message,
        )
            .into_response(),
    )
}

fn redirect_response(resolved: ResolvedDirectLink) -> Response {
    let (location, mut headers) = resolved.into_headers();
    headers.insert(header::LOCATION, location);
    headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("private, no-store"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        header::HeaderValue::from_static("no-referrer"),
    );
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::FOUND;
    *response.headers_mut() = headers;
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::middleware::path_normalizer::canonicalize_emby_path;
    use crate::routes::direct_link::{parse_request_type, router};
    struct TestDelivery {
        delivery: emby_app::delivery::Delivery,
        direct_link: Arc<emby_playback::direct_link::DirectLinkService>,
        runtime_config: Arc<emby_app::runtime::RuntimeConfigStore>,
    }
    use axum::{Json, Router, routing::post};
    use axum::{
        body::to_bytes,
        http::{Method, Request},
    };
    use emby_app::runtime::ServiceFactory;
    use emby_core::config::AppConfig;
    use emby_dto::admin::DirectLinkTestRequest;

    use emby_playback::direct_link::{DirectLinkConfig, DirectLinkLoadFailure};
    use serde_json::{Value, json};
    use std::{collections::HashMap, sync::Arc};
    use tower::ServiceExt;
    use uuid::Uuid;

    #[test]
    fn invalid_redirect_headers_are_rejected_before_response_construction()
    -> Result<(), Box<dyn std::error::Error>> {
        for (url, name, value) in [
            ("https://cdn.example/file\r\n", "X-Test", "ok"),
            ("https://cdn.example/file", "bad name", "ok"),
            ("https://cdn.example/file", "X-Test", "bad\nvalue"),
            ("https://cdn.example/file", "Location", "override"),
        ] {
            let headers = HashMap::from([(name.into(), value.into())]);
            let error = ResolvedDirectLink::new(url, &headers).unwrap_err();
            let resolution = emby_playback::direct_link::DirectLinkResolution::Rejected {
                status: 502,
                message: error,
            };
            let blocked =
                resolution_response(resolution.into_plan(DirectLinkRequestType::Stream, None))
                    .ok_or("expected rejection")?;
            assert_eq!(blocked.status(), StatusCode::BAD_GATEWAY);
            assert_eq!(blocked.headers()[header::CONTENT_TYPE], "text/plain");
            assert!(!blocked.headers().contains_key(header::LOCATION));
        }
        Ok(())
    }

    async fn test_router(is_admin: bool) -> ApiResult<(Router, TestDelivery)> {
        let config = AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            redis_url: None,
            redis_key_prefix: "test".into(),
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: "ffmpeg".into(),
            ffprobe_path: "ffprobe".into(),
            transcode_dir: std::env::temp_dir(),
            cache_dir: std::env::temp_dir(),
            config_dir: std::env::temp_dir(),
            data_dir: std::env::temp_dir(),
            server_id: "direct-link-test".into(),
            web_dir: None,
        };
        // A closed pool makes unexpected database access fail immediately.
        let app = ServiceFactory::isolated(config).unwrap();
        app.db.close().await;
        let state = {
            let wiring = app.isolated_wiring();
            TestDelivery {
                direct_link: wiring.direct_link.clone(),
                delivery: wiring.finish().delivery,
                runtime_config: app.runtime_config.clone(),
            }
        };
        let routes = router()
            .with_state(state.delivery.clone())
            .layer(Extension(test_user(is_admin)));
        Ok((routes, state))
    }

    fn test_user(is_admin: bool) -> AuthenticatedUser {
        AuthenticatedUser {
            user_id: Uuid::new_v4(),
            user_name: None,
            is_admin,
            is_api_key: false,
            device_id: "test".into(),
            client_name: None,
            token: String::new(),
            session_id: String::new(),
        }
    }

    fn test_item(library_id: i64) -> DeliverySource {
        DeliverySource {
            id: 1,
            name: "Example".into(),
            library_id,
            path: Some("/media/example.mkv".into()),
            ..Default::default()
        }
    }

    fn stream_request(headers: &HeaderMap) -> DirectLinkRequest<'_> {
        DirectLinkRequest {
            request_type: DirectLinkRequestType::Stream,
            headers,
            connect_info: None,
            play_session_id: None,
        }
    }

    async fn assert_blocked(
        response: Option<Response>,
        message: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let response = response.ok_or("unexpected server passthrough")?;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "text/plain");
        assert_eq!(to_bytes(response.into_body(), 4096).await?, message);
        Ok(())
    }

    async fn assert_policy_error(
        state: &TestDelivery,
        response: Option<Response>,
        allow_fallback: bool,
        message: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let log = &state.direct_link.logs()[0];
        assert_eq!(log.error.as_deref(), Some(message));
        assert_eq!(log.client_ip.as_deref(), Some("192.168.1.50"));
        assert!(!log.is_lan);
        if allow_fallback {
            assert!(response.is_none());
            assert_eq!(log.outcome, "error");
        } else {
            assert_blocked(response, message).await?;
            assert_eq!(log.outcome, "fallback_blocked");
        }
        Ok(())
    }

    #[tokio::test]
    async fn wan_only_settings_failure_behind_proxy() -> Result<(), Box<dyn std::error::Error>> {
        let (_, state) = test_router(false).await?;
        let auth = test_user(false);
        let item = test_item(7);
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", "203.0.113.9".parse()?);
        let proxy = "[::ffff:192.168.1.50]:1234".parse::<SocketAddr>()?;
        for allow_fallback in [false, true] {
            state.direct_link.apply_config(DirectLinkConfig {
                enabled: true,
                network_policy: DirectLinkNetworkPolicy::WanOnly,
                allow_fallback,
                ..Default::default()
            });
            let request = DirectLinkRequest {
                connect_info: Some(Extension(ConnectInfo(proxy))),
                ..stream_request(&headers)
            };
            let result =
                try_direct_link_redirect(&state.delivery, &auth, &item, "/media/a", request).await;
            assert_policy_error(&state, result, allow_fallback, NETWORK_UNAVAILABLE).await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn redirect_checks_scope_before_user_lookup() -> Result<(), Box<dyn std::error::Error>> {
        let (_, state) = test_router(false).await?;
        let auth = test_user(false);
        let headers = HeaderMap::new();
        let path = "/media/example.mkv";
        let config = DirectLinkConfig {
            enabled: true,
            network_policy: DirectLinkNetworkPolicy::All,
            allow_fallback: false,
            library_ids: vec![7],
            path_prefixes: vec!["/media".into()],
            ..Default::default()
        };
        state.direct_link.apply_config(config.clone());
        for (library_id, path) in [(8, path), (7, "/media2/a.mkv")] {
            let item = test_item(library_id);
            let request = stream_request(&headers);
            let result =
                try_direct_link_redirect(&state.delivery, &auth, &item, path, request).await;
            assert!(result.is_none(), "library {library_id} {path}");
        }
        assert!(state.direct_link.logs().is_empty());

        let item = test_item(7);
        let peer = "[::ffff:192.168.1.50]:1234".parse::<SocketAddr>()?;
        for allow_fallback in [true, false] {
            state.direct_link.apply_config(DirectLinkConfig {
                allow_fallback,
                ..config.clone()
            });
            let request = DirectLinkRequest {
                connect_info: Some(Extension(ConnectInfo(peer))),
                ..stream_request(&headers)
            };
            let result =
                try_direct_link_redirect(&state.delivery, &auth, &item, path, request).await;
            assert_policy_error(&state, result, allow_fallback, CONTEXT_UNAVAILABLE).await?;

            let request = stream_request(&headers);
            let context = build_context(&auth, Some(&item), path, &request, (None, false));
            let response = plan_response(
                state
                    .delivery
                    .resolve(&auth.session_id, context, Ok(None), allow_fallback)
                    .await,
            )
            .ok_or("expected missing user rejection")?;
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            let body = to_bytes(response.into_body(), 4096).await?;
            let error: Value = serde_json::from_slice(&body)?;
            assert_eq!(error["error_code"], "Unauthorized");
            assert_eq!(
                error["message"],
                ApiError::Unauthorized("User no longer exists".into()).to_string()
            );
        }
        assert_eq!(state.direct_link.logs().len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn failed_policy_retries_before_playback() -> Result<(), Box<dyn std::error::Error>> {
        let (routes, state) = test_router(true).await?;
        let auth = AuthenticatedUser {
            user_id: Uuid::nil(),
            is_api_key: true,
            ..test_user(true)
        };
        let item = test_item(7);
        let headers = HeaderMap::new();
        let path = "https://media.example/a?opaque=source-secret";
        let unavailable = DirectLinkLoadFailure::DatabaseUnavailable;
        state.direct_link.mark_load_failed(unavailable);
        let request = stream_request(&headers);
        let response = try_direct_link_redirect(&state.delivery, &auth, &item, path, request).await;
        assert_blocked(response, CONFIG_UNAVAILABLE).await?;
        assert_eq!(state.direct_link.load_failure(), Some(unavailable));
        for method in [Method::GET, Method::POST] {
            let request = Request::builder()
                .method(method)
                .uri("/Linlang/DirectLink/Config")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"Enabled":false}"#))?;
            let response = routes.clone().oneshot(request).await?;
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        }

        // Only replace the setting read. The closed pool still exercises the All
        // policy's socket fallback, and the admin API key needs no user row.
        let delivery = state.delivery.clone();
        let retry = |raw| {
            let read = state
                .direct_link
                .ensure_loaded_with(std::future::ready(Ok(raw)));
            redirect_with_setting(
                &delivery,
                &auth,
                &item,
                path,
                stream_request(&headers),
                read,
            )
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let strict = serde_json::to_string(&DirectLinkConfig {
            enabled: true,
            allow_fallback: false,
            network_policy: DirectLinkNetworkPolicy::All,
            resolver_url: format!("http://{}/resolve", listener.local_addr()?),
            ..Default::default()
        })?;
        let target = "https://cdn.example/a";
        let resolver = Router::new().route(
            "/resolve",
            post(move || async move { Json(json!({"url": target})) }),
        );
        let task = tokio::spawn(async move { axum::serve(listener, resolver).await });
        let recovered = retry(Some(strict)).await.ok_or("missing redirect")?;
        task.abort();
        assert_eq!(recovered.status(), StatusCode::FOUND);
        assert_eq!(recovered.headers()[header::LOCATION], target);
        assert_eq!(state.direct_link.load_failure(), None);
        assert!(!state.direct_link.config().allow_fallback);

        let malformed = DirectLinkLoadFailure::MalformedJson;
        state.direct_link.mark_load_failed(malformed);
        let response = retry(Some("{malformed-secret".into())).await;
        assert_blocked(response, CONFIG_UNAVAILABLE).await?;
        assert_eq!(state.direct_link.load_failure(), Some(malformed));
        let logs = state.direct_link.logs();
        assert_eq!(logs.len(), 3);
        assert!(!format!("{logs:?}").contains("secret"));
        for log in [&logs[0], &logs[2]] {
            assert_eq!(log.error.as_deref(), Some(CONFIG_UNAVAILABLE));
            assert_eq!(log.outcome, "fallback_blocked");
        }
        assert!(retry(None).await.is_none());
        assert_eq!(state.direct_link.load_failure(), None);
        assert!(!state.direct_link.config().enabled);
        Ok(())
    }

    #[tokio::test]
    async fn routes_are_indexed_and_admin_only() -> Result<(), Box<dyn std::error::Error>> {
        let (routes, _) = test_router(false).await?;
        for (method, path) in [
            (Method::GET, "/Linlang/DirectLink/Config"),
            (Method::POST, "/Linlang/DirectLink/Config"),
            (Method::POST, "/Linlang/DirectLink/Test"),
            (Method::GET, "/Linlang/DirectLink/Logs"),
            (Method::POST, "/Linlang/DirectLink/Cache/Clear"),
        ] {
            let lower = format!("{}/", path.to_ascii_lowercase());
            assert_eq!(canonicalize_emby_path(&lower), path);
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from("{}"))?;
            let response = routes.clone().oneshot(request).await?;
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
        Ok(())
    }

    #[tokio::test]
    async fn invalid_input_fails_before_db_access() -> Result<(), Box<dyn std::error::Error>> {
        let (routes, _) = test_router(true).await?;
        for (endpoint, payload) in [
            ("Config", json!({"LibraryIds": ["bad"]})),
            ("Config", json!({"LibraryIds": [0]})),
            (
                "Config",
                json!({"Enabled": true, "ResolverUrl": "file:///bad"}),
            ),
            ("Test", json!({})),
            ("Test", json!({"Path": "   "})),
            ("Test", json!({"ItemId": "bad", "Path": "/media/video.mkv"})),
            ("Test", json!({"RequestType": "other", "ItemId": 42})),
        ] {
            let request = Request::post(format!("/Linlang/DirectLink/{endpoint}"))
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))?;
            let response = routes.clone().oneshot(request).await?;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
        Ok(())
    }

    #[tokio::test]
    async fn failed_save_keeps_the_redacted_live_view() -> Result<(), Box<dyn std::error::Error>> {
        let (routes, state) = test_router(true).await?;
        state.direct_link.apply_config(DirectLinkConfig {
            resolver_url: "https://resolver.example/resolve?opaque=query-secret".into(),
            auth_token: "token-secret".into(),
            custom_headers: HashMap::from([("X-Extra".into(), "header-secret".into())]),
            ..Default::default()
        });
        let request = Request::post("/Linlang/DirectLink/Config")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"ResolverUrl":"https://other.example/"}"#))?;
        let response = routes.clone().oneshot(request).await?;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

        let request = Request::get("/Linlang/DirectLink/Config").body(Body::empty())?;
        let response = routes.oneshot(request).await?;
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 4096).await?;
        let view: Value = serde_json::from_slice(&body)?;
        assert_eq!(view["ResolverUrl"], "https://resolver.example/resolve");
        assert_eq!(view["HasAuthToken"], true);
        assert_eq!(view["HasCustomHeaders"], true);
        assert!(!view.to_string().contains("secret"));
        Ok(())
    }

    #[tokio::test]
    async fn ad_hoc_path_and_network_fallback() -> Result<(), Box<dyn std::error::Error>> {
        let (_, state) = test_router(true).await?;
        let req = DirectLinkTestRequest {
            path: Some("  /media/video.mkv  ".into()),
            ..Default::default()
        };
        let (path, item) = state.delivery.test_source(&req).await?;
        assert_eq!(path, "/media/video.mkv");
        assert!(item.is_none());
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", "203.0.113.9".parse()?);
        let peer = Some("::ffff:192.168.1.50".parse()?);
        assert_eq!(
            resolve_client_network(&state.delivery.accounts, &headers, peer).await,
            (Some(IpAddr::from([192, 168, 1, 50])), true)
        );
        Ok(())
    }

    #[test]
    fn test_request_types_default_to_stream() -> ApiResult<()> {
        for value in [None, Some(""), Some("stream")] {
            assert_eq!(parse_request_type(value)?, DirectLinkRequestType::Stream);
        }
        assert_eq!(
            parse_request_type(Some("download"))?,
            DirectLinkRequestType::Download
        );
        assert_eq!(
            parse_request_type(Some("test"))?,
            DirectLinkRequestType::Test
        );
        Ok(())
    }

    #[tokio::test]
    async fn cached_client_network_and_username_avoid_db_queries_on_direct_link_hot_path()
    -> Result<(), Box<dyn std::error::Error>> {
        // `test_router` uses a closed PgPool so any accidental DB query fails immediately.
        let (_, state) = test_router(false).await?;
        state.runtime_config.write().await.client_network =
            Some(emby_app::runtime::ClientNetworkConfig {
                is_behind_proxy: true,
                local_networks: vec!["10.99.0.0/16".into()],
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let resolver = Router::new().route(
            "/resolve",
            post(|| async { Json(json!({"url": "https://cdn.example/hot-path.mkv"})) }),
        );
        let task = tokio::spawn(async move { axum::serve(listener, resolver).await });
        state.direct_link.apply_config(DirectLinkConfig {
            enabled: true,
            allow_fallback: false,
            network_policy: DirectLinkNetworkPolicy::WanOnly,
            resolver_url: format!("http://{addr}/resolve"),
            ..Default::default()
        });

        let mut auth = test_user(false);
        auth.user_name = Some("cached-alice".into());
        let item = test_item(7);
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", "203.0.113.42".parse()?);
        let response = try_direct_link_redirect(
            &state.delivery,
            &auth,
            &item,
            "/media/example.mkv",
            stream_request(&headers),
        )
        .await
        .ok_or("expected 302 redirect without DB access")?;
        task.abort();
        assert_eq!(response.status(), StatusCode::FOUND);
        assert_eq!(
            response.headers()[header::LOCATION],
            "https://cdn.example/hot-path.mkv"
        );
        Ok(())
    }
}
