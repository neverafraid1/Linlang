//! Emby-compatible `/Notifications/*`, `/Webhooks/*`, and Linlang admin
//! `/Linlang/Webhooks/*` route handlers.

use crate::access::{AdminUser, require_admin_layer};
use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Extension, Query, State},
    http::StatusCode,
    middleware::from_fn,
    response::IntoResponse,
    routing::{get, post},
};
use emby_core::webhook::WebhookEvent;
use emby_dto::admin::{WebhookDeliveryRecord, WebhookTestResult};
use serde::Deserialize;
use std::sync::Arc;
use uuid::Uuid;

use crate::middleware::auth::AuthenticatedUser;
use emby_app::webhooks::{
    UserNotificationInfo, WebhookService, default_notification_info_for, notification_categories,
    notification_services,
};

pub fn router() -> Router<Arc<WebhookService>> {
    let admin = Router::new()
        .route(
            "/Notifications/Services/Configured",
            get(list_configured_notifications)
                .post(save_configured_notification)
                .delete(delete_configured_notification),
        )
        .route(
            "/Notifications/Services/Test",
            post(test_notification_service),
        )
        .route("/Notifications/Admin", post(send_admin_notification))
        .route("/Webhooks/Sample", get(get_webhook_sample))
        .route("/Webhooks/Test", post(receive_webhook_test))
        .route("/Linlang/Webhooks/Test", post(admin_test_webhook))
        .route(
            "/Linlang/Webhooks/Deliveries",
            get(list_webhook_deliveries).delete(clear_webhook_deliveries),
        )
        .route_layer(from_fn(require_admin_layer));

    Router::new()
        .route("/Notifications/Types", get(get_notification_types))
        .route("/Notifications/Services", get(get_notification_services))
        .route(
            "/Notifications/Services/Defaults",
            get(get_notification_defaults),
        )
        .merge(admin)
}

async fn get_notification_types(
    Extension(_auth): Extension<AuthenticatedUser>,
) -> impl IntoResponse {
    Json(notification_categories())
}

async fn get_notification_services(
    Extension(_auth): Extension<AuthenticatedUser>,
) -> impl IntoResponse {
    Json(notification_services())
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct NotifierKeyQuery {
    #[serde(alias = "notifierKey", alias = "notifier_key")]
    notifier_key: Option<String>,
}

async fn get_notification_defaults(
    Extension(_auth): Extension<AuthenticatedUser>,
    Query(query): Query<NotifierKeyQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(default_notification_info_for(
        query.notifier_key.as_deref(),
    )?))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ConfiguredQuery {
    user_id: Option<String>,
}

async fn list_configured_notifications(
    State(state): State<Arc<WebhookService>>,
    _admin: AdminUser,
    Query(query): Query<ConfiguredQuery>,
) -> ApiResult<impl IntoResponse> {
    let user = query
        .user_id
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(Uuid::parse_str)
        .transpose()
        .map_err(|_| ApiError::ValidationError("Invalid UserId".into()))?;
    let infos = state.configured(user).await?;
    Ok(Json(infos))
}

async fn save_configured_notification(
    State(state): State<Arc<WebhookService>>,
    AdminUser(auth): AdminUser,
    Json(body): Json<UserNotificationInfo>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(state.save(auth.user_id, &body).await?))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DeleteConfiguredQuery {
    id: Option<String>,
}

async fn delete_configured_notification(
    State(state): State<Arc<WebhookService>>,
    _admin: AdminUser,
    Query(query): Query<DeleteConfiguredQuery>,
) -> ApiResult<impl IntoResponse> {
    let raw_id = query
        .id
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| ApiError::ValidationError("Id query parameter is required".into()))?;
    let id = Uuid::parse_str(raw_id)
        .map_err(|_| ApiError::ValidationError("Invalid notification Id".into()))?;
    state.delete(id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn test_notification_service(
    State(state): State<Arc<WebhookService>>,
    AdminUser(auth): AdminUser,
    Json(body): Json<UserNotificationInfo>,
) -> ApiResult<impl IntoResponse> {
    let result = state.test(auth.user_id, &body).await?;
    if !result.ok {
        return Err(ApiError::ValidationError(
            result
                .error
                .unwrap_or_else(|| "Webhook test delivery failed".into()),
        ));
    }
    // OpenAPI specifies 200 OK with empty response body for /Notifications/Services/Test.
    Ok(StatusCode::OK)
}

async fn admin_test_webhook(
    State(state): State<Arc<WebhookService>>,
    AdminUser(auth): AdminUser,
    Json(body): Json<UserNotificationInfo>,
) -> ApiResult<Json<WebhookTestResult>> {
    let result = state.test(auth.user_id, &body).await?;
    Ok(Json(result))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AdminNotificationInput {
    name: Option<String>,
    description: Option<String>,
    image_url: Option<String>,
    url: Option<String>,
    level: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    display_date_time: Option<bool>,
}

async fn send_admin_notification(
    State(state): State<Arc<WebhookService>>,
    _admin: AdminUser,
    Query(query): Query<AdminNotificationInput>,
    body: Bytes,
) -> ApiResult<impl IntoResponse> {
    let body_input: AdminNotificationInput = if body.is_empty() {
        AdminNotificationInput::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|_| ApiError::ValidationError("Invalid JSON request body".into()))?
    };

    let name = query
        .name
        .or(body_input.name)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| ApiError::ValidationError("Name is required".into()))?;
    let description = query
        .description
        .or(body_input.description)
        .map(|v| v.trim().to_string())
        .unwrap_or_default();
    let image_url = query.image_url.or(body_input.image_url);
    let url = query.url.or(body_input.url);
    let level = query
        .level
        .or(body_input.level)
        .unwrap_or_else(|| "Normal".to_string());

    state.notify_admin(WebhookEvent::AdminNotification {
        name,
        description,
        image_url,
        url,
        level,
    });
    // OpenAPI specifies 200 OK with empty response body for /Notifications/Admin.
    Ok(StatusCode::OK)
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct WebhookSampleQuery {
    enable_multipart_form_data: Option<bool>,
}

async fn get_webhook_sample(
    State(state): State<Arc<WebhookService>>,
    _admin: AdminUser,
    Query(query): Query<WebhookSampleQuery>,
) -> ApiResult<impl IntoResponse> {
    let enable_multipart = query.enable_multipart_form_data.unwrap_or(true);
    Ok(Json(state.sample(enable_multipart).await))
}

async fn receive_webhook_test(_admin: AdminUser, body: Bytes) -> impl IntoResponse {
    tracing::info!(bytes = body.len(), "Received webhook test request");
    StatusCode::NO_CONTENT
}

async fn list_webhook_deliveries(
    State(state): State<Arc<WebhookService>>,
    _admin: AdminUser,
) -> ApiResult<Json<Vec<WebhookDeliveryRecord>>> {
    Ok(Json(state.deliveries()))
}

async fn clear_webhook_deliveries(
    State(state): State<Arc<WebhookService>>,
    _admin: AdminUser,
) -> ApiResult<impl IntoResponse> {
    state.clear_deliveries();
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::Body,
        extract::DefaultBodyLimit,
        http::{Request, header},
    };
    use tower::ServiceExt;

    #[tokio::test]
    async fn notification_admin_routes_authorize_before_body_and_preserve_user_discovery()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let state = crate::test_state(root.path());
        state.db.close().await;
        let webhooks = Arc::new(state.webhooks());
        let app = router()
            .with_state(webhooks)
            .layer(DefaultBodyLimit::max(16));

        let user = AuthenticatedUser {
            user_id: Uuid::new_v4(),
            user_name: Some("viewer".into()),
            is_admin: false,
            is_api_key: false,
            device_id: "dev".into(),
            client_name: None,
            token: "tok".into(),
            session_id: "sid".into(),
        };
        let admin = AuthenticatedUser {
            is_admin: true,
            ..user.clone()
        };

        // Regular users retain access to the 3 discovery endpoints.
        for path in [
            "/Notifications/Types",
            "/Notifications/Services",
            "/Notifications/Services/Defaults",
        ] {
            let mut req = Request::get(path).body(Body::empty())?;
            req.extensions_mut().insert(user.clone());
            assert_eq!(
                app.clone().oneshot(req).await?.status(),
                StatusCode::OK,
                "{path}"
            );
        }

        // Non-admins receive 403 before JSON parsing or body-limit checks.
        for path in [
            "/Notifications/Services/Configured",
            "/Notifications/Services/Test",
            "/Notifications/Admin",
            "/Webhooks/Test",
            "/Linlang/Webhooks/Test",
        ] {
            let mut req = Request::post(path)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{invalid-json-exceeding-limit"))?;
            req.extensions_mut().insert(user.clone());
            assert_eq!(
                app.clone().oneshot(req).await?.status(),
                StatusCode::FORBIDDEN,
                "{path}"
            );
        }
        for path in ["/Webhooks/Sample", "/Linlang/Webhooks/Deliveries"] {
            let mut req = Request::get(path).body(Body::empty())?;
            req.extensions_mut().insert(user.clone());
            assert_eq!(
                app.clone().oneshot(req).await?.status(),
                StatusCode::FORBIDDEN,
                "{path}"
            );
        }

        // Admins reach receive_webhook_test directly and get 204 No Content.
        let mut webhook_test = Request::post("/Webhooks/Test")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"ok":1}"#))?;
        webhook_test.extensions_mut().insert(admin);
        assert_eq!(
            app.oneshot(webhook_test).await?.status(),
            StatusCode::NO_CONTENT
        );
        Ok(())
    }
}
