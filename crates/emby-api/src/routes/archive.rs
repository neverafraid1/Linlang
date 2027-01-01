//! Admin-only archive management and a single task-authenticated discovery route.
mod mapping;

use crate::{ApiError, ApiResult, access::require_admin, middleware::auth::AuthenticatedUser};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Extension, FromRequestParts, OriginalUri, Path, Query, Request, State},
    http::{StatusCode, Uri, header::AUTHORIZATION, request::Parts},
    middleware::{Next, from_fn},
    response::Response,
    routing::{get, post},
};
use emby_app::archive::{ArchiveService, JobFilter, import_sy::SymediaImportInput};
pub use emby_dto::archive::ArchiveJobPage;
use emby_dto::archive::*;
use mapping::{convert, decode, job_view, naming_rule, quality_profile, task_config, task_view};
use serde::{Serialize, de::DeserializeOwned};
use uuid::Uuid;

pub(crate) fn router() -> Router<ArchiveService> {
    let management = Router::new()
        .route("/Linlang/Archive/Tasks", get(list_tasks).post(create_task))
        .route(
            "/Linlang/Archive/Tasks/{id}",
            get(get_task).put(update_task).delete(delete_task),
        )
        .route("/Linlang/Archive/Tasks/{id}/DryRun", post(dry_run))
        .route("/Linlang/Archive/Tasks/{id}/Run", post(run))
        .route(
            "/Linlang/Archive/QualityProfiles",
            get(list_quality_profiles).post(create_quality_profile),
        )
        .route(
            "/Linlang/Archive/QualityProfiles/{id}",
            get(get_quality_profile)
                .put(update_quality_profile)
                .delete(delete_quality_profile),
        )
        .route(
            "/Linlang/Archive/NamingRules",
            get(list_naming_rules).post(create_naming_rule),
        )
        .route(
            "/Linlang/Archive/NamingRules/{id}",
            get(get_naming_rule)
                .put(update_naming_rule)
                .delete(delete_naming_rule),
        )
        .route("/Linlang/Archive/NamingRules/Preview", post(preview))
        .route("/Linlang/Archive/ImportSymedia", post(import_symedia))
        .route("/Linlang/Archive/Jobs", get(list_jobs).delete(clear_jobs))
        .route("/Linlang/Archive/Jobs/{id}/Resolve", post(resolve))
        .route_layer(from_fn(archive_admin));

    management.route("/Linlang/Archive/Tasks/{id}/Trigger", post(trigger))
}

// Check access before path, query and body extraction, including malformed writes.
async fn archive_admin(
    Extension(auth): Extension<AuthenticatedUser>,
    request: Request,
    next: Next,
) -> ApiResult<Response> {
    require_admin(&auth)?;
    Ok(next.run(request).await)
}

// Never include raw Serde diagnostics in errors. The input can contain credentials.
fn parse<T: DeserializeOwned>(body: &[u8]) -> ApiResult<T> {
    if !body.trim_ascii_start().starts_with(b"{") {
        return Err(ApiError::ValidationError(
            "Expected an archive request object".into(),
        ));
    }
    serde_json::from_slice(body).map_err(|error| {
        ApiError::ValidationError(format!(
            "Invalid archive request at line {}, column {}",
            error.line(),
            error.column()
        ))
    })
}

fn parse_config<T: DeserializeOwned + Serialize>(body: &[u8], fields: &[&str]) -> ApiResult<T> {
    let request = parse(body)?;
    let raw = std::str::from_utf8(body)
        .map_err(|_| ApiError::ValidationError("Expected UTF-8 JSON".into()))?;
    emby_app::archive::config::validate_config_fields(raw, &request, fields).map_err(|_| {
        ApiError::ValidationError("Incomplete or lossy archive configuration".into())
    })?;
    Ok(request)
}

fn parse_task(body: &[u8]) -> ApiResult<UpsertArchiveTaskRequest> {
    parse_config(
        body,
        &[
            "FilterConfig",
            "WashConfig",
            "DisposalConfig",
            "CategoryLibraryMap",
        ],
    )
}

async fn list_tasks(State(service): State<ArchiveService>) -> ApiResult<Json<Vec<ArchiveTask>>> {
    service
        .list_tasks()
        .await?
        .into_iter()
        .map(task_view)
        .collect::<ApiResult<_>>()
        .map(Json)
}

async fn get_task(
    State(service): State<ArchiveService>,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<ArchiveTask>> {
    Ok(Json(task_view(service.get_task(id).await?)?))
}

async fn create_task(
    State(service): State<ArchiveService>,
    body: Bytes,
) -> ApiResult<(StatusCode, Json<ArchiveTask>)> {
    let request = parse_task(&body)?;
    let row = service
        .create_task(
            task_config(request.settings)?,
            request.webhook_secret.as_deref(),
        )
        .await?;
    Ok((StatusCode::CREATED, Json(task_view(row)?)))
}

async fn update_task(
    State(service): State<ArchiveService>,
    Path(id): Path<Uuid>,
    body: Bytes,
) -> ApiResult<Json<ArchiveTask>> {
    let request = parse_task(&body)?;
    let row = service
        .update_task(
            id,
            task_config(request.settings)?,
            request.webhook_secret.as_deref(),
        )
        .await?;
    Ok(Json(task_view(row)?))
}

fn deleted(id: Uuid, removed: bool) -> ApiResult<StatusCode> {
    if removed {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound(id.to_string()))
    }
}

async fn delete_task(
    State(service): State<ArchiveService>,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    deleted(id, service.delete_task(id).await?)
}

async fn dry_run(
    State(service): State<ArchiveService>,
    Path(id): Path<Uuid>,
    body: Bytes,
) -> ApiResult<Json<Vec<ArchiveDryRunItem>>> {
    let input: ArchiveDryRunRequest = if body.is_empty() {
        Default::default()
    } else {
        parse(&body)?
    };
    let items = service
        .dry_run_task(
            id,
            input.paths.as_deref().unwrap_or_default(),
            input.limit.unwrap_or(50) as usize,
        )
        .await?;
    items
        .into_iter()
        .map(decode)
        .collect::<ApiResult<_>>()
        .map(Json)
}

async fn run(
    State(service): State<ArchiveService>,
    Path(id): Path<Uuid>,
) -> ApiResult<(StatusCode, Json<ArchiveDiscoveryResult>)> {
    let discovered_count = service.trigger_manual_run(id).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(ArchiveDiscoveryResult { discovered_count }),
    ))
}

struct TaskSecret(String);

impl std::fmt::Debug for TaskSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TaskSecret([REDACTED])")
    }
}

impl<S: Send + Sync> FromRequestParts<S> for TaskSecret {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> ApiResult<Self> {
        const HEADER: &str = "x-linlang-archive-secret";
        let denied = || ApiError::Unauthorized("Invalid archive webhook secret".into());
        let mut custom = parts.headers.get_all(HEADER).iter();
        let mut auth = parts.headers.get_all(AUTHORIZATION).iter();
        let secret = match (custom.next(), auth.next()) {
            (Some(value), None) if custom.next().is_none() => {
                value.to_str().map_err(|_| denied())?
            }
            (None, Some(value)) if auth.next().is_none() => {
                let (scheme, token) = value
                    .to_str()
                    .ok()
                    .and_then(|s| s.split_once(' '))
                    .ok_or_else(denied)?;
                if !scheme.eq_ignore_ascii_case("bearer") || token.contains(char::is_whitespace) {
                    return Err(denied());
                }
                token
            }
            _ => return Err(denied()),
        };
        if secret.trim().is_empty() {
            return Err(denied());
        }
        Ok(Self(secret.to_owned()))
    }
}

async fn trigger(
    State(service): State<ArchiveService>,
    Path(id): Path<Uuid>,
    secret: TaskSecret,
    body: Bytes,
) -> ApiResult<(StatusCode, Json<ArchiveDiscoveryResult>)> {
    let input: ArchiveTriggerRequest = parse(&body)?;
    let discovered_count = service
        .trigger_webhook_paths(id, &secret.0, &input.paths)
        .await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(ArchiveDiscoveryResult { discovered_count }),
    ))
}

// Both named configuration resources use the same CRUD contract.
macro_rules! document_handlers {
    ($view:ident, $input:ty, $map:ident, $list:ident, $get:ident, $create:ident, $update:ident, $delete:ident) => {
        async fn $list(State(service): State<ArchiveService>) -> ApiResult<Json<Vec<$view>>> {
            service
                .$list()
                .await?
                .into_iter()
                .map($map)
                .collect::<ApiResult<_>>()
                .map(Json)
        }
        async fn $get(
            State(service): State<ArchiveService>,
            Path(id): Path<Uuid>,
        ) -> ApiResult<Json<$view>> {
            Ok(Json($map(service.$get(id).await?)?))
        }
        async fn $create(
            State(service): State<ArchiveService>,
            body: Bytes,
        ) -> ApiResult<(StatusCode, Json<$view>)> {
            let input: $input = parse_config(&body, &["Config"])?;
            let row = service.$create(&input.name, convert(input.config)?).await?;
            Ok((StatusCode::CREATED, Json($map(row)?)))
        }
        async fn $update(
            State(service): State<ArchiveService>,
            Path(id): Path<Uuid>,
            body: Bytes,
        ) -> ApiResult<Json<$view>> {
            let input: $input = parse_config(&body, &["Config"])?;
            let row = service
                .$update(id, &input.name, convert(input.config)?)
                .await?;
            Ok(Json($map(row)?))
        }
        async fn $delete(
            State(service): State<ArchiveService>,
            Path(id): Path<Uuid>,
        ) -> ApiResult<StatusCode> {
            deleted(id, service.$delete(id).await?)
        }
    };
}

document_handlers!(
    ArchiveQualityProfile,
    UpsertArchiveQualityProfileRequest,
    quality_profile,
    list_quality_profiles,
    get_quality_profile,
    create_quality_profile,
    update_quality_profile,
    delete_quality_profile
);
document_handlers!(
    ArchiveNamingRule,
    UpsertArchiveNamingRuleRequest,
    naming_rule,
    list_naming_rules,
    get_naming_rule,
    create_naming_rule,
    update_naming_rule,
    delete_naming_rule
);

async fn preview(
    State(service): State<ArchiveService>,
    body: Bytes,
) -> ApiResult<Json<ArchiveNamingPreview>> {
    let input: ArchiveNamingPreviewRequest = parse_config(&body, &["Config"])?;
    let result =
        service.preview_naming_rule(&convert(input.config)?, &mapping::context(input.context)?)?;
    Ok(Json(ArchiveNamingPreview {
        relative_path: result.relative_path,
        disambiguator: result.disambiguator,
    }))
}

async fn import_symedia(
    State(service): State<ArchiveService>,
    body: Bytes,
) -> ApiResult<Json<ArchiveSymediaImportReport>> {
    let input: ArchiveSymediaImportRequest = parse(&body)?;
    let report = service.import_symedia(&SymediaImportInput {
        meta_weight: input.meta_weight,
        category_yaml: input.category_yaml,
        custom_keywords: input.custom_keywords,
    })?;
    Ok(Json(ArchiveSymediaImportReport {
        profile: convert(report.profile)?,
        naming: convert(report.naming)?,
        matchers: convert(report.matchers)?,
        diagnostics: convert(report.diagnostics)?,
    }))
}

// Emby permits query-string credentials. Exclude only the fields consumed
// by auth and validate every job parameter against the original query. In
// particular, Emby's empty-value normalization must not widen a DELETE.
fn jobs_query<T: DeserializeOwned>(uri: &Uri) -> ApiResult<T> {
    let invalid = || ApiError::ValidationError("Invalid archive jobs query".into());
    let params = uri
        .query()
        .unwrap_or_default()
        .split('&')
        .filter(|pair| {
            !pair
                .split_once('=')
                .is_some_and(|(key, _)| crate::middleware::auth::is_token_query_key(key))
        })
        .collect::<Vec<_>>()
        .join("&");
    let filtered = format!("/?{params}").parse().map_err(|_| invalid())?;
    let Query(query) = Query::try_from_uri(&filtered).map_err(|_| invalid())?;
    Ok(query)
}

async fn list_jobs(
    State(service): State<ArchiveService>,
    OriginalUri(uri): OriginalUri,
) -> ApiResult<Json<ArchiveJobPage>> {
    let query: ArchiveJobsQuery = jobs_query(&uri)?;
    let limit = query.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(ApiError::ValidationError("Limit must be in 1..=200".into()));
    }
    let filter = JobFilter {
        task_id: query.task_id,
        status: query.status.map(convert).transpose()?,
    };
    let page = service
        .list_jobs(filter, limit.into(), query.offset.unwrap_or(0).into())
        .await?;
    Ok(Json(ArchiveJobPage {
        items: page
            .items
            .into_iter()
            .map(job_view)
            .collect::<ApiResult<_>>()?,
        total_record_count: page.total_count,
    }))
}

async fn clear_jobs(
    State(service): State<ArchiveService>,
    OriginalUri(uri): OriginalUri,
) -> ApiResult<Json<ArchiveClearJobsResult>> {
    let query: ArchiveClearJobsQuery = jobs_query(&uri)?;
    let deleted_count = service
        .clear_terminal_jobs(query.include_failed.unwrap_or(false))
        .await?;
    Ok(Json(ArchiveClearJobsResult { deleted_count }))
}

async fn resolve(
    State(service): State<ArchiveService>,
    Path(id): Path<Uuid>,
    body: Bytes,
) -> ApiResult<StatusCode> {
    let input: ArchiveResolveRequest = parse(&body)?;
    service.resolve_job(id, mapping::resolution(input)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use axum::{
        body::{Body, to_bytes},
        extract::ConnectInfo,
        http::{Request, StatusCode},
        response::Response,
    };
    use emby_app::{
        archive::{ArchiveTaskConfig, ArchiveTaskRow, config},
        runtime::SessionCache,
    };
    use serde_json::{Value, json};
    use std::net::SocketAddr;
    use tower::ServiceExt;
    use uuid::Uuid;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    #[tokio::test]
    async fn archive_management_checks_admin_before_reading_request_bodies() -> TestResult {
        let root = tempfile::tempdir()?;
        let state = crate::test_state(root.path());
        state.db.close().await;
        state.runtime_config.write().await.client_network = Some(Default::default());
        state
            .session_cache
            .cache_device_disabled("device".into(), false)
            .await;
        state
            .session_cache
            .cache_session(
                "viewer".into(),
                SessionCache {
                    session_id: "archive".into(),
                    user_id: Uuid::new_v4(),
                    user_name: None,
                    device_id: "device".into(),
                    is_admin: false,
                    is_api_key: false,
                    client_name: None,
                    device_name: None,
                },
            )
            .await;
        let app = crate::router::build_service(state.isolated_wiring().finish());
        let lan: SocketAddr = "127.0.0.1:1234".parse()?;
        let id = Uuid::new_v4();
        for (suffix, methods) in [
            ("Tasks", "GET POST"),
            ("Tasks/{id}", "GET PUT DELETE"),
            ("Tasks/{id}/DryRun", "POST"),
            ("Tasks/{id}/Run", "POST"),
            ("QualityProfiles", "GET POST"),
            ("QualityProfiles/{id}", "GET PUT DELETE"),
            ("NamingRules", "GET POST"),
            ("NamingRules/{id}", "GET PUT DELETE"),
            ("NamingRules/Preview", "POST"),
            ("ImportSymedia", "POST"),
            ("Jobs", "GET DELETE"),
            ("Jobs/{id}/Resolve", "POST"),
        ] {
            let path = format!(
                "/Linlang/Archive/{}",
                suffix.replace("{id}", &id.to_string())
            );
            for method in methods.split_whitespace() {
                let request = Request::builder()
                    .method(method)
                    .uri(&path)
                    .extension(ConnectInfo(lan))
                    .header("X-Emby-Token", "viewer")
                    .body(Body::empty())?;
                assert_eq!(
                    app.clone().oneshot(request).await?.status(),
                    StatusCode::FORBIDDEN,
                    "{method} {path}"
                );
            }
        }
        let run = Request::post(format!("/Linlang/Archive/Tasks/{id}/Run"))
            .header("X-Linlang-Archive-Secret", "only-for-trigger")
            .body(Body::empty())?;
        assert_eq!(app.oneshot(run).await?.status(), StatusCode::UNAUTHORIZED);
        Ok(())
    }

    const SECRET: &str = "fixture-credential";
    const SECRET_HEADER: &str = "X-Linlang-Archive-Secret";

    fn task(root: &std::path::Path, enabled: bool) -> serde_json::Result<ArchiveTaskRow> {
        let now = chrono::Utc::now();
        Ok(ArchiveTaskRow {
            id: Uuid::new_v4(),
            config: ArchiveTaskConfig {
                name: "Movies".into(),
                enabled,
                source_path: root.display().to_string(),
                default_library_id: 7,
                default_dest_root: "/movies".into(),
                category_library_map: json!({"films":{"library_id":7,"dest_root":"/movies"}}),
                naming_rule_id: Uuid::new_v4(),
                movie_profile_id: None,
                tv_profile_id: None,
                fallback_poll_enabled: true,
                fallback_poll_interval_secs: 300,
                stability_window_secs: 15,
                filter_config: serde_json::to_value(config::ArchiveFilterConfig::default())?,
                wash_config: serde_json::to_value(config::ArchiveWashConfig::default())?,
                disposal_config: serde_json::to_value(config::ArchiveDisposalConfig::recycle_dir(
                    "/recycle",
                ))?,
            },
            has_webhook_secret: true,
            last_run_at: None,
            created_at: now,
            updated_at: now,
        })
    }

    fn admin_router(service: emby_app::archive::ArchiveService) -> axum::Router {
        super::router().with_state(service).layer(axum::Extension(
            crate::middleware::auth::AuthenticatedUser {
                user_id: Uuid::new_v4(),
                user_name: None,
                is_admin: true,
                is_api_key: false,
                device_id: "admin".into(),
                client_name: None,
                token: String::new(),
                session_id: "a".into(),
            },
        ))
    }

    async fn response_body(response: Response) -> Result<Value, Box<dyn std::error::Error>> {
        Ok(serde_json::from_slice(
            &to_bytes(response.into_body(), 2_000_000).await?,
        )?)
    }

    #[tokio::test]
    async fn archive_trigger_uses_real_authorization_and_bounded_discovery() -> TestResult {
        let root = tempfile::tempdir()?;
        let state = crate::test_state(root.path());
        state.db.close().await;
        state.runtime_config.write().await.client_network = Some(Default::default());
        let lan: SocketAddr = "127.0.0.1:1234".parse()?;
        let valid = json!({"paths":["season/episode.mkv"]});
        for enabled in [true, false] {
            let task = task(root.path(), enabled)?;
            let path = format!("/emby/linlang/archive/tasks/{}/trigger/", task.id);
            let mut services = state.isolated_wiring().finish();
            services.archive = services.archive.with_test_task(task, SECRET)?;
            let maintenance = services.maintenance.clone();
            let app = crate::router::build_service(services);
            let send = |headers: &[(&str, &str)], body: &Value| {
                let app = app.clone();
                let mut request = Request::post(&path)
                    .extension(ConnectInfo(lan))
                    .header("Content-Type", "application/json");
                for &(key, value) in headers {
                    request = request.header(key, value);
                }
                let request = request.body(Body::from(body.to_string()));
                async move { Ok::<_, Box<dyn std::error::Error>>(app.oneshot(request?).await?) }
            };
            let good = [(SECRET_HEADER, SECRET)];
            let bearer = [("Authorization", "Bearer fixture-credential")];
            for headers in [
                &[][..],
                &[(SECRET_HEADER, "wrong")],
                &[("Authorization", "Basic fixture-credential")],
                &[("Authorization", "Bearer wrong")],
                &[(SECRET_HEADER, SECRET), (SECRET_HEADER, "wrong")],
                &[(SECRET_HEADER, SECRET), ("Authorization", "Bearer wrong")],
            ] {
                let response = send(headers, &valid).await?;
                assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
                assert!(!response_body(response).await?.to_string().contains(SECRET));
            }
            if !enabled {
                assert_eq!(send(&good, &valid).await?.status(), StatusCode::CONFLICT);
                maintenance.stop_workers();
                assert_eq!(
                    send(&good, &valid).await?.status(),
                    StatusCode::SERVICE_UNAVAILABLE
                );
                continue;
            }
            for paths in [
                json!([]),
                json!(["../movie.mkv"]),
                json!(["movie.mkv", "/abs"]),
                json!(["dir\\..\\movie.mkv"]),
                json!(vec!["file"; 201]),
            ] {
                assert_eq!(
                    send(&good, &json!({"Paths":paths})).await?.status(),
                    StatusCode::BAD_REQUEST
                );
            }
            // A valid event for a file already removed by the downloader still succeeds.
            for headers in [good, bearer] {
                let response = send(&headers, &valid).await?;
                assert_eq!(response.status(), StatusCode::ACCEPTED);
                assert_eq!(response_body(response).await?, json!({"DiscoveredCount":0}));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn archive_get_tasks_and_debug_never_expose_credentials() -> TestResult {
        use emby_dto::archive::UpsertArchiveTaskRequest;
        use sha2::{Digest, Sha256};
        let root = tempfile::tempdir()?;
        let state = crate::test_state(root.path());
        state.db.close().await;
        let row = task(root.path(), true)?;
        let service = state.archive().with_test_task(row.clone(), SECRET)?;
        let app = admin_router(service);
        let response = app
            .oneshot(Request::get("/Linlang/Archive/Tasks").body(Body::empty())?)
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        let body = response_body(response).await?;
        assert_eq!(body[0]["HasWebhookSecret"], true);
        let text = body.to_string();
        for key in [
            "\"WebhookSecret\"",
            "WebhookSecretHash",
            "webhook_secret",
            SECRET,
            &hex::encode(Sha256::digest(SECRET)),
        ] {
            assert!(!text.contains(key));
        }
        let mut edit = body[0].clone();
        let fields = edit.as_object_mut().ok_or("expected task object")?;
        for key in [
            "Id",
            "HasWebhookSecret",
            "LastRunAt",
            "CreatedAt",
            "UpdatedAt",
        ] {
            fields.remove(key);
        }
        assert!(
            super::parse_task(&serde_json::to_vec(&edit)?)?
                .webhook_secret
                .is_none()
        );
        edit["WebhookSecret"] = Value::Null;
        assert!(super::parse_task(&serde_json::to_vec(&edit)?).is_err());
        edit["WebhookSecret"] = json!("");
        assert_eq!(
            super::parse_task(&serde_json::to_vec(&edit)?)?
                .webhook_secret
                .as_deref(),
            Some("")
        );
        edit["WebhookSecret"] = json!(SECRET);
        let request = super::parse_task(&serde_json::to_vec(&edit)?)?;
        assert_eq!(request.webhook_secret.as_deref(), Some(SECRET));
        assert_eq!(
            format!("{:?}", super::TaskSecret(SECRET.into())),
            "TaskSecret([REDACTED])"
        );
        assert!(format!("{request:?}").contains("[REDACTED]"));
        assert!(!format!("{request:?}").contains(SECRET));
        assert!(
            serde_json::to_value(&request)?
                .get("WebhookSecret")
                .is_none()
        );
        assert_eq!(super::task_config(request.settings)?, row.config);
        let rounded = edit
            .to_string()
            .replace("\"tie_band\":0.5", "\"tie_band\":0.50000000000000001");
        assert!(super::parse_task(rounded.as_bytes()).is_err());
        let mut malformed = edit.clone();
        malformed["DisposalConfig"]["replaced_old_disposal"] = json!({"recycle_dir":["/bin",30]});
        assert!(super::parse_task(&serde_json::to_vec(&malformed)?).is_err());
        edit["Other"] = json!(true);
        assert!(serde_json::from_value::<UpsertArchiveTaskRequest>(edit).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn archive_import_round_trips_into_typed_rules_and_preview() -> TestResult {
        use emby_dto::archive::{ArchiveSymediaImportReport, UpsertArchiveQualityProfileRequest};
        let root = tempfile::tempdir()?;
        let state = crate::test_state(root.path());
        state.db.close().await;
        let app = admin_router(state.archive());
        let weights = json!({"resourceType": {"weight":1.1,"items":[
            {"name":"bad","regex":"(?<=Blu)Ray","score":15},
            {"name":"Remux","score":24}
        ]}});
        let request = Request::post("/Linlang/Archive/ImportSymedia").body(Body::from(
            json!({"MetaWeight":weights.to_string()}).to_string(),
        ))?;
        let response = app.clone().oneshot(request).await?;
        assert_eq!(response.status(), StatusCode::OK);
        let report: ArchiveSymediaImportReport =
            serde_json::from_value(response_body(response).await?)?;
        assert!(!report.diagnostics.is_empty());
        let profile = serde_json::to_vec(&json!({"Name":"Imported", "Config": report.profile}))?;
        let input: UpsertArchiveQualityProfileRequest = super::parse_config(&profile, &["Config"])?;
        let config: config::ArchiveQualityProfileConfig = super::convert(input.config)?;
        config.validate()?;
        let request = Request::post("/Linlang/Archive/NamingRules/Preview").body(Body::from(
            json!({
                "Config":report.naming, "Context":{"Category":"Shows","Title":"Test","Year":2026,
                    "TmdbId":"42","Episode":{"Season":1,"Start":2,"End":3},"Ext":"mkv"}
            })
            .to_string(),
        ))?;
        let response = app.oneshot(request).await?;
        assert_eq!(response.status(), StatusCode::OK);
        let result = response_body(response).await?;
        let path = result["RelativePath"]
            .as_str()
            .ok_or("missing preview path")?;
        assert!(path.contains("S01E02") && path.ends_with(".mkv"), "{path}");
        Ok(())
    }

    #[tokio::test]
    async fn archive_clear_requires_an_unambiguous_opt_in() -> TestResult {
        use emby_dto::archive::{ArchiveClearJobsQuery, ArchiveClearJobsResult};
        for (query, expected) in [
            ("", None),
            ("?include_failed=false", Some(false)),
            ("?include_failed=true", Some(true)),
            ("?api_key=test&include_failed=true", Some(true)),
        ] {
            let uri = format!("/Linlang/Archive/Jobs{query}").parse()?;
            let parsed: ArchiveClearJobsQuery = super::jobs_query(&uri)?;
            assert_eq!(parsed.include_failed, expected);
        }
        let uri =
            "/Linlang/Archive/Jobs?X-Emby-Token=t&status=needs_confirmation&Limit=25".parse()?;
        let jobs: super::ArchiveJobsQuery = super::jobs_query(&uri)?;
        assert!(matches!(
            jobs.status,
            Some(super::ArchiveJobStatus::NeedsConfirmation)
        ));
        assert_eq!(jobs.limit, Some(25));
        assert_eq!(
            serde_json::to_value(ArchiveClearJobsResult { deleted_count: 4 })?,
            json!({"DeletedCount":4})
        );
        let root = tempfile::tempdir()?;
        let state = crate::test_state(root.path());
        state.db.close().await;
        let app = admin_router(state.archive()).layer(axum::middleware::from_fn(
            crate::query::omit_empty_query_parameters,
        ));
        for query in [
            "include_failed=",
            "include_failed=maybe",
            "include_failed=true&include_failed=false",
            "status=queued",
        ] {
            let request =
                Request::delete(format!("/Linlang/Archive/Jobs?{query}")).body(Body::empty())?;
            assert_eq!(
                app.clone().oneshot(request).await?.status(),
                StatusCode::BAD_REQUEST,
                "{query}"
            );
        }
        Ok(())
    }

    #[test]
    fn archive_jobs_project_only_valid_operation_journals() -> TestResult {
        use super::mapping::operations;
        assert!(operations(None)?.is_empty());
        for journal in [
            json!({"observation_retries":1}),
            json!({"observation_retries":3}),
            json!({"action":"retry"}),
            json!({"action":"wash_replace","target_version_id":42}),
        ] {
            assert!(operations(Some(journal))?.is_empty());
        }
        for done in [false, true] {
            let files = operations(Some(json!({"execution_id":Uuid::new_v4(),"files":[{
                "role":"primary","src_path":"/in/a.mkv","dst_path":"/out/a.mkv",
                "expected_size":100,"expected_fingerprint":"private","done":done
            }]})))?;
            assert_eq!(files.len(), 1);
            assert_eq!(files[0].done, done);
            assert!(
                serde_json::to_value(files)?[0]
                    .get("expected_fingerprint")
                    .is_none()
            );
        }
        for bad in [
            Value::Null,
            json!({}),
            json!([1]),
            json!(["retry"]),
            json!({"observation_retries":-1}),
            json!({"observation_retries":256}),
            json!({"observation_retries":"1"}),
            json!({"observation_retries":null}),
            json!({"observation_retries":1,"extra":0}),
            json!({"observation_retries":1,"files":[]}),
            json!({"action":"retry","observation_retries":1}),
            json!({"action":"retry","extra":0}),
            json!({"action":"bad"}),
            json!({"action":"retry","target_version_id":"bad"}),
            json!({"files":null}),
            json!({"files":[{}]}),
        ] {
            assert!(operations(Some(bad.clone())).is_err(), "{bad}");
        }
        Ok(())
    }

    #[test]
    fn archive_resolution_maps_every_override_and_refuses_unknown_actions() -> TestResult {
        let input = super::parse(br#"{"action":"wash_replace","target_version_id":91,"provider_ids":{"Tmdb":"3"},"media_type":"Episode","season_number":0,"episode_start":1,"episode_end":3}"#)?;
        let request = super::mapping::resolution(input)?;
        assert_eq!(
            request.action,
            emby_app::archive::ResolveAction::WashReplace
        );
        assert_eq!(request.target_version_id, Some(91));
        assert_eq!(request.media_type.as_deref(), Some("Episode"));
        assert_eq!(
            request
                .provider_ids
                .as_ref()
                .and_then(|ids| ids.get("Tmdb"))
                .map(String::as_str),
            Some("3")
        );
        assert_eq!(
            (
                request.season_number,
                request.episode_start,
                request.episode_end
            ),
            (Some(0), Some(1), Some(3))
        );
        for invalid in [
            r#"{"Action":"undo"}"#,
            r#"{"Action":"retry","ProviderIds":{"Tmdb":"1","Tmdb":"2"}}"#,
            r#"{"Action":"abandon","extra":true}"#,
            r#"["discard_source"]"#,
        ] {
            assert!(super::parse::<super::ArchiveResolveRequest>(invalid.as_bytes()).is_err());
        }
        Ok(())
    }
}
