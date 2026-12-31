//! Display preferences and the legacy `UserSettings` string dictionary.
//!
//! These values are not part of `UserConfiguration`.  They live in private
//! configuration keys so a normal `/Users/{id}` response never exposes them.

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::access::{authorized_item_path_user_id, parse_emby_path_user_id};
use crate::middleware::auth::AuthenticatedUser;
use emby_app::authentication::{
    Accounts,
    preferences::{
        DisplayPreferences, MAX_DISPLAY_PREF_KEY_BYTES, MAX_DISPLAY_PREF_KEYS_PER_RECORD,
        MAX_DISPLAY_PREF_VALUE_BYTES, SortOrder, validate_display_key_lengths,
        validate_display_preferences,
    },
};

pub fn router() -> Router<Accounts> {
    Router::new()
        .route(
            "/DisplayPreferences/{id}",
            get(get_display_preferences).post(update_display_preferences),
        )
        .route(
            "/UserSettings/{user_id}",
            get(get_user_settings).post(update_user_settings),
        )
        .route(
            "/UserSettings/{user_id}/Partial",
            post(partial_update_user_settings),
        )
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct DisplayPrefsQuery {
    user_id: Option<String>,
    client: Option<String>,
}

fn query_client(query: &DisplayPrefsQuery) -> Option<&str> {
    query.client.as_deref().filter(|value| !value.is_empty())
}

fn display_client_for_update<'a>(
    query: &'a DisplayPrefsQuery,
    body: &'a Value,
) -> ApiResult<&'a str> {
    if let Some(client) = query_client(query) {
        return Ok(client);
    }
    match body.get("Client") {
        None | Some(Value::Null) => Ok("emby"),
        Some(Value::String(s)) if s.is_empty() => Ok("emby"),
        Some(Value::String(s)) => Ok(s),
        _ => Err(ApiError::ValidationError("Client must be a string".into())),
    }
}

fn display_response_id(state: &Accounts, id: &str, client: Option<&str>) -> String {
    // Emby Web keeps one server-wide preferences record.  It deliberately
    // reports that opaque record id for every requested item. Other clients
    // keep the requested display-preference id unchanged.
    if client.is_some_and(|value| value.eq_ignore_ascii_case("emby")) {
        Uuid::new_v5(
            &Uuid::NAMESPACE_OID,
            format!("linlang:display-preferences:emby:{}", state.server_id()).as_bytes(),
        )
        .simple()
        .to_string()
    } else {
        id.to_string()
    }
}

fn request_user_id(auth: &AuthenticatedUser, requested_user_id: Option<&str>) -> ApiResult<Uuid> {
    // DisplayPreferencesService uses the authenticated user. Its UserId
    // parameter is ignored for regular client tokens by Emby.
    if auth.user_id != Uuid::nil() {
        return Ok(auth.user_id);
    }
    requested_user_id
        .ok_or_else(|| ApiError::ValidationError("Invalid user ID".into()))
        .and_then(parse_emby_path_user_id)
}

fn user_settings_target_user_id(
    auth: &AuthenticatedUser,
    requested_user_id: &str,
) -> ApiResult<Uuid> {
    authorized_item_path_user_id(auth, requested_user_id)
}

fn display_preferences_user_id(
    auth: &AuthenticatedUser,
    requested_user_id: Option<&str>,
) -> ApiResult<Option<Uuid>> {
    // An unbound API key may read the server-wide defaults without a UserId.
    // A supplied nonempty value is still parsed by Emby's Guid path parser.
    if auth.user_id != Uuid::nil() {
        return Ok(Some(auth.user_id));
    }
    requested_user_id
        .filter(|value| !value.is_empty())
        .map(parse_emby_path_user_id)
        .transpose()
}

async fn get_display_preferences(
    State(state): State<Accounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(query): Query<DisplayPrefsQuery>,
) -> ApiResult<impl IntoResponse> {
    let client = query_client(&query);
    let mut prefs = match display_preferences_user_id(&auth, query.user_id.as_deref())? {
        Some(user_id) => state.display_preferences(user_id, &id, client).await?,
        None => DisplayPreferences::default(),
    };
    if client.is_some_and(|key| key.eq_ignore_ascii_case("emby")) {
        prefs.sort_by = None;
        prefs.sort_order = SortOrder::Ascending;
    }
    let mut response = json!(prefs);
    response["Id"] = json!(display_response_id(&state, &id, client));
    if let Some(client) = client {
        response["Client"] = json!(client);
    }
    Ok(Json(response))
}

async fn update_display_preferences(
    State(state): State<Accounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(query): Query<DisplayPrefsQuery>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    let user_id = request_user_id(&auth, query.user_id.as_deref())?;
    if !body.is_object() {
        return Err(ApiError::ValidationError(
            "Display preferences must be a JSON object".into(),
        ));
    }
    let client = display_client_for_update(&query, &body)?;
    let mut prefs = DisplayPreferences::default();
    if let Some(custom) = body.get("CustomPrefs") {
        prefs.custom_prefs = serde_json::from_value(custom.clone()).map_err(|_| {
            ApiError::ValidationError("CustomPrefs must be a string dictionary".into())
        })?;
    }
    // Stock Emby Web stores only CustomPrefs. Other clients keep their sort.
    if !client.eq_ignore_ascii_case("emby") {
        prefs.sort_by = match body.get("SortBy") {
            None | Some(Value::Null) => None,
            Some(Value::String(key)) => (!key.is_empty()).then(|| key.clone()),
            _ => return Err(ApiError::ValidationError("SortBy must be a string".into())),
        };
        if let Some(order) = body.get("SortOrder") {
            prefs.sort_order = serde_json::from_value(order.clone())
                .map_err(|_| ApiError::ValidationError("Invalid SortOrder".into()))?;
        }
    }
    validate_display_key_lengths(&id, client)?;
    validate_display_preferences(&prefs)?;
    state
        .edit_display_preferences(user_id, &id, client, |stored| *stored = prefs)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_user_settings(
    State(state): State<Accounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    let user_id = user_settings_target_user_id(&auth, &user_id)?;
    let stored = state
        .display_preferences(user_id, "usersettings", Some("emby"))
        .await?;
    Ok(Json(stored.custom_prefs))
}

async fn update_user_settings(
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id): Path<String>,
    _body: Bytes,
) -> ApiResult<StatusCode> {
    let _ = user_settings_target_user_id(&auth, &user_id)?;
    // The reference only accepts its internal serialized UserSettings type.
    // JSON and arbitrary binary streams receive this plain-text 400 response.
    Err(ApiError::PlainText {
        status: StatusCode::BAD_REQUEST,
        message: "Expected configuration type is UserSettings".into(),
    })
}

fn user_setting_value(value: &Value) -> String {
    value
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| value.to_string())
}

async fn partial_update_user_settings(
    State(state): State<Accounts>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id): Path<String>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    let user_id = user_settings_target_user_id(&auth, &user_id)?;
    let patch = body.as_object().ok_or_else(|| ApiError::PlainText {
        status: StatusCode::BAD_REQUEST,
        message: "Expected configuration type is UserSettings".into(),
    })?;
    if patch.len() > MAX_DISPLAY_PREF_KEYS_PER_RECORD {
        return Err(ApiError::ValidationError(format!(
            "CustomPrefs cannot exceed {MAX_DISPLAY_PREF_KEYS_PER_RECORD} keys"
        )));
    }
    let mut entries = Vec::with_capacity(patch.len());
    for (key, value) in patch {
        if key.len() > MAX_DISPLAY_PREF_KEY_BYTES {
            return Err(ApiError::ValidationError(format!(
                "CustomPrefs key cannot exceed {MAX_DISPLAY_PREF_KEY_BYTES} bytes"
            )));
        }
        let encoded = user_setting_value(value);
        if encoded.len() > MAX_DISPLAY_PREF_VALUE_BYTES {
            return Err(ApiError::ValidationError(format!(
                "CustomPrefs value cannot exceed {MAX_DISPLAY_PREF_VALUE_BYTES} bytes"
            )));
        }
        entries.push((key.clone(), encoded));
    }
    state
        .edit_display_preferences(user_id, "usersettings", "emby", |prefs| {
            for (key, value) in entries {
                prefs.custom_prefs.insert(key, value);
            }
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_settings_values_are_serialized_as_strings() {
        assert_eq!(user_setting_value(&json!(1)), "1");
        assert_eq!(user_setting_value(&json!(true)), "true");
        assert_eq!(user_setting_value(&json!({})), "{}");
    }

    #[test]
    fn unbound_api_key_display_preferences_allow_empty_user_id() {
        let auth = AuthenticatedUser {
            user_id: Uuid::nil(),
            user_name: None,
            is_admin: true,
            is_api_key: true,
            device_id: "test".into(),
            client_name: None,
            token: "test".into(),
            session_id: "test".into(),
        };

        assert_eq!(display_preferences_user_id(&auth, None).unwrap(), None);
        assert_eq!(display_preferences_user_id(&auth, Some("")).unwrap(), None);
        assert!(matches!(
            display_preferences_user_id(&auth, Some("not-an-id")),
            Err(ApiError::PlainText { .. })
        ));
    }

    #[test]
    fn user_settings_target_user_id_validates_uuid_and_forbids_cross_user_access() {
        let own_id = Uuid::new_v4();
        let other_id = Uuid::new_v4();
        let mut auth = AuthenticatedUser {
            user_id: own_id,
            user_name: Some("member".into()),
            is_admin: false,
            is_api_key: false,
            device_id: "dev".into(),
            client_name: None,
            token: "tok".into(),
            session_id: "sess".into(),
        };

        assert_eq!(
            user_settings_target_user_id(&auth, &own_id.to_string()).unwrap(),
            own_id
        );
        assert_eq!(
            user_settings_target_user_id(&auth, &own_id.simple().to_string()).unwrap(),
            own_id
        );
        assert!(matches!(
            user_settings_target_user_id(&auth, &other_id.to_string()),
            Err(ApiError::Forbidden(_))
        ));
        assert!(matches!(
            user_settings_target_user_id(&auth, "not-a-valid-guid"),
            Err(ApiError::PlainText {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                ..
            })
        ));

        auth.is_admin = true;
        assert_eq!(
            user_settings_target_user_id(&auth, &other_id.to_string()).unwrap(),
            other_id
        );
    }
}
