//! Top-level router assembly for emby-api.

use axum::{
    Router,
    body::Body,
    extract::OriginalUri,
    http::{HeaderValue, Method, StatusCode, header},
    middleware,
    response::{Redirect, Response},
};
use emby_core::redaction::is_embedded_sensitive_key;
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::classify::ServerErrorsFailureClass;
use tower_http::compression::{CompressionLayer, Predicate};
use tower_http::services::{ServeDir, ServeFile};
use tower_http::trace::TraceLayer;
use tracing::Span;

use std::borrow::Cow;

use crate::middleware::path_normalizer::NormalizeEmbyPath;
use crate::routes;
use emby_app::assembly::HttpServices;

fn redact_query_pair(pair: &str) -> Option<Cow<'_, str>> {
    let Some((key, value)) = pair.split_once('=') else {
        let decoded_key = urlencoding::decode(pair).unwrap_or(Cow::Borrowed(pair));
        return is_embedded_sensitive_key(&decoded_key).then_some(Cow::Borrowed("***"));
    };
    let decoded_key = urlencoding::decode(key).unwrap_or(Cow::Borrowed(key));
    if is_embedded_sensitive_key(&decoded_key) {
        return Some(Cow::Owned(format!("{key}=***")));
    }
    if !value.bytes().any(|b| matches!(b, b'=' | b':' | b'%')) {
        return None;
    }
    let decoded_value = urlencoding::decode(value).unwrap_or(Cow::Borrowed(value));
    contains_sensitive_assignment(&decoded_value).then(|| Cow::Owned(format!("{key}=***")))
}

fn redact_query(query: &str) -> Cow<'_, str> {
    if query.is_empty() {
        return Cow::Borrowed(query);
    }

    let mut offset = 0usize;
    let mut redacted: Option<String> = None;
    for pair in query.split('&') {
        if let Some(replacement) = redact_query_pair(pair) {
            let out = redacted.get_or_insert_with(|| {
                let mut prefix = String::with_capacity(query.len());
                prefix.push_str(&query[..offset]);
                prefix
            });
            if !out.is_empty() {
                out.push('&');
            }
            out.push_str(&replacement);
        } else if let Some(out) = redacted.as_mut() {
            out.push('&');
            out.push_str(pair);
        }
        offset += pair.len() + 1;
    }
    match redacted {
        Some(owned) => Cow::Owned(owned),
        None => Cow::Borrowed(query),
    }
}

/// Query parameters can themselves contain a copied URL or a serialized
/// authentication response (for example an invalid `UserId` value).  Redact
/// the complete parameter when it embeds a credential assignment too, instead
/// of relying only on the outer query key.
fn contains_sensitive_assignment(value: &str) -> bool {
    value.match_indices(['=', ':']).any(|(index, _)| {
        let prefix = value[..index]
            .trim_end_matches(|c: char| c.is_ascii_whitespace() || matches!(c, '\'' | '"' | '\\'));
        let key = prefix
            .rsplit(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '-' | '_'))
            .next()
            .unwrap_or_default();
        is_embedded_sensitive_key(key)
    })
}

fn is_telegram_bot_segment(segment: &str) -> bool {
    let Some((prefix, rest)) = segment.split_at_checked(3) else {
        return false;
    };
    if !prefix.eq_ignore_ascii_case("bot") {
        return false;
    }
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    if !(5..=20).contains(&digits) {
        return false;
    }
    let suffix = &rest[digits..];
    let token = suffix
        .strip_prefix(':')
        .or_else(|| suffix.strip_prefix("%3A"))
        .or_else(|| suffix.strip_prefix("%3a"));
    token.is_some_and(|value| {
        value.len() >= 10
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'%' | b'-'))
    })
}

fn path_needs_redaction(path: &str) -> bool {
    let mut prev_auth = false;
    let mut prev_auth_keys = false;
    for segment in path.split('/') {
        if (prev_auth_keys && !segment.is_empty()) || is_telegram_bot_segment(segment) {
            return true;
        }
        prev_auth_keys = prev_auth && segment.eq_ignore_ascii_case("keys");
        prev_auth = segment.eq_ignore_ascii_case("auth");
    }
    false
}

fn redact_path(path: &str) -> Cow<'_, str> {
    if !path_needs_redaction(path) {
        return Cow::Borrowed(path);
    }
    let mut segments: Vec<&str> = path.split('/').collect();
    for index in 0..segments.len().saturating_sub(2) {
        if segments[index].eq_ignore_ascii_case("auth")
            && segments[index + 1].eq_ignore_ascii_case("keys")
            && !segments[index + 2].is_empty()
        {
            segments[index + 2] = "***";
        }
    }
    for segment in &mut segments {
        if is_telegram_bot_segment(segment) {
            *segment = "bot***";
        }
    }
    Cow::Owned(segments.join("/"))
}

const MIN_GZIP_RESPONSE_BYTES: u64 = 512;

/// Strict allowlist for API response compression: compress structured JSON/text
/// payloads above 512 bytes, while guaranteeing video/audio streams, images,
/// BIF/binary downloads, partial ranges, and SSE streams are never compressed.
#[derive(Clone, Copy, Default)]
struct ApiCompressionPredicate;

impl Predicate for ApiCompressionPredicate {
    fn should_compress<B>(&self, response: &axum::http::Response<B>) -> bool
    where
        B: axum::body::HttpBody,
    {
        if response.status() != StatusCode::OK
            || response.headers().contains_key(header::CONTENT_ENCODING)
            || response.headers().contains_key(header::CONTENT_RANGE)
        {
            return false;
        }
        if let Some(exact) = response.body().size_hint().exact()
            && exact < MIN_GZIP_RESPONSE_BYTES
        {
            return false;
        }
        let Some(content_type) = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
        else {
            return false;
        };
        let mime = content_type.split(';').next().map(str::trim).unwrap_or("");
        if mime.eq_ignore_ascii_case("text/event-stream") {
            return false;
        }
        mime.eq_ignore_ascii_case("application/json")
            || mime.eq_ignore_ascii_case("application/javascript")
            || mime.eq_ignore_ascii_case("application/xml")
            || mime.eq_ignore_ascii_case("application/vnd.apple.mpegurl")
            || mime.eq_ignore_ascii_case("application/x-mpegurl")
            || mime.eq_ignore_ascii_case("image/svg+xml")
            || (mime.len() >= 5 && mime[..5].eq_ignore_ascii_case("text/"))
    }
}

pub(crate) async fn normalize_json_content_type(mut response: Response) -> Response {
    if response
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|value| value == "application/json")
    {
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        );
    }
    response
}

fn build_api_routes(state: HttpServices) -> Router {
    let artwork = crate::state::ArtworkRoutes::new(state.artwork, state.browse.clone());
    let streams = routes::streaming::StreamingRoutes {
        streams: state.streams,
        segments: state.segments,
        subtitles: state.subtitles.clone(),
        previews: state.previews.clone(),
    };
    Router::new()
        .merge(
            routes::users::router()
                .merge(routes::setup::router())
                .with_state(state.users),
        )
        .merge(
            routes::sessions::router().with_state(routes::sessions::SessionRoutes {
                sessions: state.sessions.clone(),
                accounts: state.accounts.clone(),
                auth_keys: state.auth_keys,
                resources: state.resources,
                playback: state.playback,
            }),
        )
        .merge(
            routes::items::router().with_state(routes::items::ItemRoutes {
                browse: state.browse.clone(),
                deletion: state.deletion,
                delivery: state.delivery.clone(),
                libraries: state.libraries.clone(),
            }),
        )
        .merge(routes::library::router().with_state(state.libraries.clone()))
        .merge(routes::virtual_libraries::router().with_state(state.libraries.clone()))
        .merge(routes::external_lists::router().with_state(state.libraries.clone()))
        .merge(routes::cover_generator::router().with_state(artwork.assets.store.clone()))
        .merge(routes::browse::router(state.previews).with_state(state.browse.clone()))
        .merge(routes::taxonomy::router().with_state(artwork.clone()))
        .merge(routes::streaming::router().with_state(streams))
        .merge(routes::videos::router().with_state(state.libraries))
        .merge(routes::images::router().with_state(artwork))
        .merge(routes::subtitles::router().with_state(state.subtitles))
        .merge(routes::metadata::router().with_state(state.metadata))
        .merge(
            routes::system::router().with_state(routes::system::SystemRoutes {
                config: state.config,
                runtime_config: state.runtime_config,
                accounts: state.accounts.clone(),
                tasks: state.tasks.clone(),
                configuration: state.configuration,
                server_control_tx: state.server_control_tx,
                session_cache: state.session_cache,
                log_broadcast_tx: state.log_broadcast_tx,
            }),
        )
        .merge(routes::encoding::router().with_state(state.encoders))
        .merge(
            routes::enhancements::router().with_state(routes::enhancements::EnhancementRoutes {
                service: state.enhancements,
                tasks: state.tasks,
            }),
        )
        .merge(routes::clouddrive::router().with_state(state.cloud))
        .merge(routes::direct_link::router().with_state(state.delivery))
        .merge(routes::posterizarr::router().with_state(state.posterizarr))
        .merge(routes::emby_migration::router().with_state(state.migration))
        .merge(routes::backup::router().with_state(state.backups))
        .merge(routes::playlists::router().with_state(state.lists.clone()))
        .merge(routes::collections::router().with_state(state.lists))
        .merge(routes::devices::router().with_state(state.devices))
        .merge(routes::display::router().with_state(state.accounts.clone()))
        .merge(routes::views::router().with_state(state.browse.clone()))
        .merge(routes::media_info::router().with_state(state.playback_info))
        .merge(routes::environment::router())
        .merge(routes::notifications::router().with_state(state.webhooks))
        .merge(routes::archive::router().with_state(state.archive))
        .merge(routes::scrobble::router().with_state(state.scrobble))
        .merge(routes::playback_reporting::router().with_state(state.reports))
        .merge(routes::misc::router().with_state(routes::misc::MiscRoutes {
            branding: state.branding,
            browse: state.browse,
        }))
        .merge(
            routes::websocket::router().with_state(routes::websocket::Sockets {
                accounts: state.accounts,
                sessions: state.sessions,
                ws_broadcast_tx: state.ws_broadcast_tx,
                ws_admin_broadcast_tx: state.ws_admin_broadcast_tx,
            }),
        )
}
/// Build the full Emby HTTP service including pre-routing case-insensitive and
/// trailing-slash path canonicalization.
pub fn build_service(state: HttpServices) -> NormalizeEmbyPath<Router> {
    NormalizeEmbyPath::new(build_router(state))
}

pub fn build_router(state: HttpServices) -> Router {
    // ── API 路由（带认证中间件和 state）─────────────────────────────
    let config = state.config.clone();
    let accounts = state.accounts.clone();
    let admission = state.maintenance.clone();
    let api_routes = build_api_routes(state);

    let mut api_router: Router = Router::new()
        .merge(api_routes.clone())
        .nest("/emby", api_routes)
        // 根路径重定向到 /web/
        .route(
            "/",
            axum::routing::get(|| async { Redirect::permanent("/web/") }),
        );

    // ── Web UI 静态文件（挂载在认证与远程访问中间件内）───────────────
    if let Some(web_dir) = &config.web_dir {
        // runtime-guard: allow-blocking(boot-web-directory-check)
        if web_dir.exists() {
            let index = web_dir.join("index.html");
            let serve = ServeDir::new(web_dir).fallback(ServeFile::new(&index));
            // nest_service 只处理 /web/ 前缀，不影响已注册的精确 API 路由
            api_router = api_router.nest_service("/web", serve);
            tracing::info!("Web UI 已启用，目录: {}", web_dir.display());
        } else {
            tracing::warn!(
                "web_dir 配置了但目录不存在: {}，Web UI 已禁用",
                web_dir.display()
            );
        }
    }

    // Normalize Emby query parameters only after authentication succeeds
    // (and inside TraceLayer/CatchPanicLayer) so unauthenticated malformed
    // queries still receive 401 and every middleware stage has tracing &
    // panic protection.
    let api_router = api_router
        .layer(middleware::from_fn(
            crate::query::omit_empty_query_parameters,
        ))
        .layer(middleware::from_fn_with_state(
            accounts,
            crate::middleware::auth::auth_middleware,
        ))
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(|request: &axum::http::Request<_>| {
                    // Keep request identity on server failures even when production logging is
                    // restricted to warn. The span itself must be enabled at warn for the fields
                    // to reach the failure event below.
                    tracing::warn_span!(
                        "http_request",
                        method = %request.method(),
                        path = %redact_path(request.uri().path()),
                        query = %redact_query(request.uri().query().unwrap_or(""))
                    )
                })
                .on_request(|request: &axum::http::Request<_>, _span: &Span| {
                    // Per-request INFO events become a major source of disk
                    // I/O during playback because every HLS segment and image
                    // is a separate HTTP request. Detailed request timing is
                    // still available at DEBUG; failures remain WARN below.
                    tracing::debug!(
                        method = %request.method(),
                        path = %redact_path(request.uri().path()),
                        query = %redact_query(request.uri().query().unwrap_or("")),
                        "request started"
                    );
                })
                .on_response(
                    |response: &axum::http::Response<_>,
                     latency: std::time::Duration,
                     _span: &Span| {
                        tracing::debug!(
                            status = response.status().as_u16(),
                            latency_ms = latency.as_millis() as u64,
                            "request completed"
                        );
                    },
                )
                .on_failure(
                    |failure_class: ServerErrorsFailureClass,
                     latency: std::time::Duration,
                     _span: &Span| {
                        tracing::warn!(
                            ?failure_class,
                            latency_ms = latency.as_millis() as u64,
                            "request failed"
                        );
                    },
                ),
        )
        .layer(CatchPanicLayer::custom(
            crate::middleware::catch_panic::handle_panic,
        ))
        .layer(middleware::map_response(normalize_json_content_type))
        .layer(middleware::from_fn(
            crate::middleware::etag::json_etag_middleware,
        ))
        .layer(
            CompressionLayer::new()
                .gzip(true)
                .compress_when(ApiCompressionPredicate),
        )
        .layer(tower::util::MapResponseLayer::new(
            crate::middleware::etag::finish_json_response,
        ));

    // Outermost, including static files and both API prefixes. Track the
    // final body after delivery permits, range selection and compression.
    api_router
        .fallback(fallback_handler)
        .layer(middleware::from_fn_with_state(
            admission,
            crate::middleware::maintenance::admit_request,
        ))
}
pub(crate) fn plain_text_response(
    status: StatusCode,
    message: impl Into<String>,
    include_body: bool,
) -> Response {
    let message = message.into();
    let content_length = message.len();
    let body = if include_body {
        Body::from(message)
    } else {
        Body::empty()
    };
    build_plain_text_response(status, content_length, body)
}

pub(crate) fn plain_text_for_method(
    status: StatusCode,
    method: &Method,
    message: impl Into<String>,
) -> Response {
    plain_text_response(status, message, *method != Method::HEAD)
}

pub(crate) fn plain_text_head_response(status: StatusCode, content_length: usize) -> Response {
    build_plain_text_response(status, content_length, Body::empty())
}

fn build_plain_text_response(status: StatusCode, content_length: usize, body: Body) -> Response {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
    // Emby preserves the byte length of the corresponding textual GET
    // response while omitting the body for HEAD.
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(content_length));
    response
}

pub(crate) fn emby_file_not_found_response(path: &str) -> Response {
    emby_file_not_found_response_for_method(path, false)
}

pub(crate) fn emby_file_not_found_head_response(path: &str) -> Response {
    emby_file_not_found_response_for_method(path, true)
}

fn emby_file_not_found_response_for_method(path: &str, is_head: bool) -> Response {
    let path = urlencoding::decode(path).unwrap_or(Cow::Borrowed(path));
    plain_text_response(
        StatusCode::NOT_FOUND,
        format!("找不到文件 “{path}” 。"),
        !is_head,
    )
}

pub(crate) async fn fallback_handler(OriginalUri(uri): OriginalUri, method: Method) -> Response {
    emby_file_not_found_response_for_method(uri.path(), method == Method::HEAD)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn api_routes_build_without_conflicts() {
        let root = tempfile::tempdir().unwrap();
        let state = crate::test_state(root.path());
        let _routes = build_api_routes(state.isolated_wiring().finish());
    }

    #[tokio::test]
    async fn fallback_matches_emby_plain_text_not_found_shape() {
        use axum::{body::to_bytes, http::StatusCode};

        let response = fallback_handler(
            OriginalUri("/Playlists/not-a-real-id".parse().unwrap()),
            Method::GET,
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/plain"
        );
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            std::str::from_utf8(&body).unwrap(),
            "找不到文件 “/Playlists/not-a-real-id” 。"
        );
    }

    #[tokio::test]
    async fn file_not_found_message_decodes_request_paths_like_emby() {
        let response = emby_file_not_found_response("/Items/no%20such%20id");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body is readable");
        assert_eq!(
            std::str::from_utf8(&body).unwrap(),
            "找不到文件 “/Items/no such id” 。"
        );
    }

    #[tokio::test]
    async fn fallback_head_keeps_the_get_response_length() {
        let get_response = emby_file_not_found_response("/NoSuchPath");
        let get_body = axum::body::to_bytes(get_response.into_body(), usize::MAX)
            .await
            .expect("response body is readable");
        let response = emby_file_not_found_head_response("/NoSuchPath");
        assert_eq!(
            response.headers().get(header::CONTENT_LENGTH),
            Some(
                &axum::http::HeaderValue::from_bytes(get_body.len().to_string().as_bytes())
                    .unwrap()
            )
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body is readable");
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn json_responses_include_embys_utf8_charset() {
        let response = Response::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::empty())
            .unwrap();
        let response = normalize_json_content_type(response).await;
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/json; charset=utf-8"
        );
    }

    #[test]
    fn query_redaction_covers_misplaced_archive_credentials() {
        assert_eq!(
            redact_query("WebhookSecret=x&X-Linlang-Archive-Secret=y&Authorization=Bearer%20z"),
            "WebhookSecret=***&X-Linlang-Archive-Secret=***&Authorization=***"
        );
    }

    #[test]
    fn query_redaction_handles_encoded_sensitive_keys() {
        assert_eq!(
            redact_query("api%5Fkey=secret&name=value&Password=hunter2&Pw=old&NewPw=new&Pin=1234"),
            "api%5Fkey=***&name=value&Password=***&Pw=***&NewPw=***&Pin=***"
        );
    }

    #[test]
    fn query_redaction_covers_all_shared_sensitive_keys() {
        assert_eq!(
            redact_query("refresh_token=s1&X-Amz-Signature=s2&client_secret=s3&limit=10"),
            "refresh_token=***&X-Amz-Signature=***&client_secret=***&limit=10"
        );
    }

    #[test]
    fn query_redaction_handles_credentials_embedded_in_another_value() {
        assert_eq!(
            redact_query(
                "UserId=%7B%27AccessToken%27%3A%27private%27%7D&SearchTerm=TokenRing&Limit=50"
            ),
            "UserId=***&SearchTerm=TokenRing&Limit=50"
        );
    }

    #[test]
    fn query_redaction_masks_embedded_tmdb_and_webhook_secrets_in_encoded_json() {
        for payload in [
            r#"{"TmdbApiKey":"tmdbSample"}"#,
            r#"{"WebhookSecret":"webhookSample"}"#,
            r#"{"nested":{"external_api_key":"example","limit":3}}"#,
            r#"{"nested":{"custom_password":"example"}}"#,
            r#"{"TmdbApiKey":"tmdbSample","WebhookSecret":"webhookSample"}"#,
        ] {
            let query = format!("options={}&limit=5", urlencoding::encode(payload));
            assert_eq!(redact_query(&query), "options=***&limit=5");
        }
    }

    #[test]
    fn telegram_bot_token_path_redaction_masks_raw_and_encoded_tokens() {
        assert_eq!(
            redact_path("/bot123456789:AAH_secret_token_123456/sendPhoto"),
            "/bot***/sendPhoto"
        );
        assert_eq!(
            redact_path("/bot123456789%3AAAH_secret_token_123456/sendMessage"),
            "/bot***/sendMessage"
        );
        assert_eq!(redact_path("/proxy/BoT12345%3aabc%2D-def"), "/proxy/bot***");
        for path in [
            "/bot/status",
            "/Items/123",
            "/bot1234:abcdefghij",
            "/bot12345:abcdefghi",
        ] {
            assert_eq!(redact_path(path), path);
        }
    }

    #[test]
    fn api_key_path_redaction_preserves_route_shape() {
        assert_eq!(
            redact_path("/Auth/Keys/top-secret/Delete"),
            "/Auth/Keys/***/Delete"
        );
        assert_eq!(
            redact_path("/emby/Auth/Keys/top-secret"),
            "/emby/Auth/Keys/***"
        );
        assert_eq!(redact_path("/Items/not-secret"), "/Items/not-secret");
        assert!(matches!(
            redact_path("/Items/not-secret"),
            Cow::Borrowed("/Items/not-secret")
        ));
        assert!(matches!(
            redact_query("StartIndex=0&Limit=20&Fields=Overview%2CGenres"),
            Cow::Borrowed("StartIndex=0&Limit=20&Fields=Overview%2CGenres")
        ));
    }

    #[test]
    fn compression_predicate_allows_only_compressible_api_payloads() {
        let large = "x".repeat(1024);
        let small = "x".repeat(64);

        let json_ok = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
            .body(Body::from(large.clone()))
            .unwrap();
        assert!(ApiCompressionPredicate.should_compress(&json_ok));

        let json_tiny = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
            .body(Body::from(small))
            .unwrap();
        assert!(!ApiCompressionPredicate.should_compress(&json_tiny));

        let jpeg = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "image/jpeg")
            .body(Body::from(large.clone()))
            .unwrap();
        assert!(!ApiCompressionPredicate.should_compress(&jpeg));

        let video = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "video/x-matroska")
            .body(Body::from(large.clone()))
            .unwrap();
        assert!(!ApiCompressionPredicate.should_compress(&video));

        let sse = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from(large.clone()))
            .unwrap();
        assert!(!ApiCompressionPredicate.should_compress(&sse));

        let partial = Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONTENT_RANGE, "bytes 0-1023/2048")
            .body(Body::from(large))
            .unwrap();
        assert!(!ApiCompressionPredicate.should_compress(&partial));
    }

    #[tokio::test]
    async fn web_static_routes_enforce_remote_access_controls_through_auth_middleware()
    -> Result<(), Box<dyn std::error::Error>> {
        use axum::{extract::ConnectInfo, http::Request};
        use emby_app::runtime::{ClientNetworkConfig, ServiceFactory};
        use emby_core::config::AppConfig;
        use std::net::SocketAddr;
        use tower::ServiceExt;

        let root = tempfile::tempdir()?;
        let web_dir = root.path().join("web");
        std::fs::create_dir_all(&web_dir)?;
        std::fs::write(web_dir.join("index.html"), "<html>linlang</html>")?;

        let config = AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: "ffmpeg".into(),
            ffprobe_path: "ffprobe".into(),
            transcode_dir: root.path().into(),
            cache_dir: root.path().into(),
            config_dir: root.path().into(),
            data_dir: root.path().into(),
            server_id: "web-remote-access-test".into(),
            web_dir: Some(web_dir),
        };
        let state = ServiceFactory::isolated(config)?;
        state.db.close().await;
        state.runtime_config.write().await.client_network = Some(ClientNetworkConfig::default());
        state.runtime_config.write().await.enable_remote_access = Some(Ok(false));

        let app = build_router(state.isolated_wiring().finish());
        let lan: SocketAddr = "127.0.0.1:12345".parse()?;
        let wan: SocketAddr = "203.0.113.5:54321".parse()?;

        let send = |uri: &str, peer: SocketAddr| {
            let app = app.clone();
            let req = Request::get(uri)
                .extension(ConnectInfo(peer))
                .body(Body::empty());
            async move { Ok::<_, Box<dyn std::error::Error>>(app.oneshot(req?).await?.status()) }
        };

        // EnableRemoteAccess=false -> LAN serves /web/ and /System/Ping without token, WAN is 403.
        assert_eq!(send("/web/index.html", lan).await?, StatusCode::OK);
        assert_eq!(send("/System/Ping", lan).await?, StatusCode::OK);
        assert_eq!(send("/web/index.html", wan).await?, StatusCode::FORBIDDEN);
        assert_eq!(send("/web/", wan).await?, StatusCode::FORBIDDEN);
        assert_eq!(send("/System/Ping", wan).await?, StatusCode::FORBIDDEN);
        assert_eq!(send("/", wan).await?, StatusCode::FORBIDDEN);

        // Authenticated /web/* API endpoints still require auth even from LAN.
        assert_eq!(
            send("/web/ConfigurationPages", lan).await?,
            StatusCode::UNAUTHORIZED
        );

        // EnableRemoteAccess=true with RemoteIPFilter blocking WAN -> WAN 403, LAN 200.
        state.runtime_config.write().await.enable_remote_access = Some(Ok(true));
        state.runtime_config.write().await.client_network = Some(ClientNetworkConfig {
            remote_ip_filter: vec!["198.51.100.0/24".into()],
            ..Default::default()
        });
        assert_eq!(send("/web/index.html", wan).await?, StatusCode::FORBIDDEN);
        assert_eq!(send("/web/index.html", lan).await?, StatusCode::OK);

        // EnableRemoteAccess=true with no filter -> WAN 200.
        state.runtime_config.write().await.client_network = Some(ClientNetworkConfig::default());
        assert_eq!(send("/web/index.html", wan).await?, StatusCode::OK);

        // Corrupt EnableRemoteAccess fails closed on WAN (500), allows LAN (200).
        state.runtime_config.write().await.enable_remote_access = Some(Err(
            emby_core::DomainError::InvalidConfiguration("corrupt".into()),
        ));
        assert_eq!(
            send("/web/index.html", wan).await?,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(send("/web/index.html", lan).await?, StatusCode::OK);
        Ok(())
    }
}
