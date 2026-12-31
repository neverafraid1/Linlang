use super::*;

pub(crate) use crate::user_helpers::{
    default_user_configuration, default_user_policy, effective_user_configuration_with_global,
    effective_user_policy, generate_password_reset_pin, password_hash_for,
};

/// Project only the selected grants. Never clone the source account or its
/// entire policy, which also contains identity, device and management fields.
pub(super) fn initial_policy(source: &Value, groups: &[String]) -> AppResult<Value> {
    if !source.is_object() || source.get("IsAdministrator").is_some_and(|v| v != false) {
        return Err(AppError::ValidationError("只能沿用普通用户的权限".into()));
    }
    let mut policy = default_user_policy();
    for group in groups {
        let fields: &[&str] = match group.as_str() {
            "Libraries" => &["EnableAllFolders", "EnabledFolders"],
            "ParentalControl" => &[
                "MaxParentalRating",
                "BlockedTags",
                "IsTagBlockingModeInclusive",
                "BlockUnratedItems",
            ],
            "Playback" => {
                emby_catalog::user_policy::stream_limit(source)?;
                &[
                    "EnableMediaPlayback",
                    "EnableAudioPlaybackTranscoding",
                    "EnableVideoPlaybackTranscoding",
                    "EnablePlaybackRemuxing",
                    "RemoteClientBitrateLimit",
                    "SimultaneousStreamLimit",
                ]
            }
            _ => return Err(AppError::ValidationError("未知权限组".into())),
        };
        for &field in fields {
            let Some(value) = source.get(field) else {
                continue;
            };
            if !valid_permission(field, value) {
                return Err(AppError::ValidationError(format!("来源权限 {field} 无效")));
            }
            policy[field] = value.clone();
        }
    }
    emby_catalog::user_policy::ParsedUserPolicy::parse(&policy)?;
    Ok(policy)
}

fn valid_permission(field: &str, value: &Value) -> bool {
    match field {
        "EnabledFolders" => value.as_array().is_some_and(|ids| {
            ids.iter().all(|id| {
                id.as_i64().is_some_and(|n| n > 3)
                    || id
                        .as_str()
                        .and_then(crate::resource_ids::parse_media_id)
                        .is_some()
            })
        }),
        "MaxParentalRating" => {
            value.is_null() || value.as_i64().is_some_and(|n| i32::try_from(n).is_ok())
        }
        "BlockUnratedItems" if value.is_boolean() => true,
        "BlockedTags" => value.as_array().is_some_and(|tags| {
            tags.iter()
                .all(|tag| tag.as_str().is_some_and(|text| !text.trim().is_empty()))
        }),
        "BlockUnratedItems" => value
            .as_array()
            .is_some_and(|tags| tags.iter().all(Value::is_string)),
        "RemoteClientBitrateLimit" | "SimultaneousStreamLimit" => value.is_u64(),
        _ => value.is_boolean(),
    }
}

pub(super) async fn verify_password_off_thread(
    state: &Users,
    password: &str,
    hash: &str,
) -> AppResult<bool> {
    let permit = state.password_gate.acquire().await;
    crate::authentication::verify_password_off_thread(
        permit,
        password.to_owned(),
        Some(hash.to_owned()),
    )
    .await
}

pub(super) fn user_prefix(name: &str) -> Option<String> {
    name.chars().next().map(|c| c.to_uppercase().to_string())
}

#[derive(Clone)]
pub(super) struct UserPrimaryImage {
    pub(super) tag: String,
    pub(super) aspect_ratio: Option<f64>,
}

impl From<emby_db::repo::images::UserPrimaryImageRow> for UserPrimaryImage {
    fn from(row: emby_db::repo::images::UserPrimaryImageRow) -> Self {
        let aspect_ratio = match (row.width, row.height) {
            (Some(width), Some(height)) if width > 0 && height > 0 => {
                Some(f64::from(width) / f64::from(height))
            }
            _ => None,
        };
        Self {
            tag: row.tag,
            aspect_ratio,
        }
    }
}

// Validate the response configuration before provisioning a user. Keep
// the same snapshot through response rendering.
pub(super) async fn subtitle_mode(state: &Users) -> AppResult<String> {
    Ok(state
        .accounts
        .runtime_config
        .read()
        .await
        .playback_track_preferences
        .as_ref()
        .map_err(Clone::clone)?
        .subtitle_mode
        .clone())
}

fn user_summary(
    id: Uuid,
    name: &str,
    server_id: &str,
    has_password: bool,
    primary_image: Option<&UserPrimaryImage>,
) -> serde_json::Map<String, Value> {
    let mut item = serde_json::Map::new();
    item.insert("Name".into(), json!(name));
    item.insert("ServerId".into(), json!(server_id));
    item.insert("Id".into(), json!(id.simple().to_string()));
    if let Some(prefix) = user_prefix(name) {
        item.insert("Prefix".into(), json!(prefix));
    }
    if let Some(image) = primary_image {
        item.insert("PrimaryImageTag".into(), json!(image.tag));
        if let Some(aspect_ratio) = image.aspect_ratio {
            item.insert("PrimaryImageAspectRatio".into(), json!(aspect_ratio));
        }
    }
    item.insert("HasPassword".into(), json!(has_password));
    item.insert("HasConfiguredPassword".into(), json!(has_password));
    item
}

pub(super) fn public_user_to_emby_json(
    row: &user_repo::PublicUser,
    server_id: &str,
    primary_image: Option<&UserPrimaryImage>,
) -> Value {
    let mut item = user_summary(
        row.id,
        &row.name,
        server_id,
        row.has_password,
        primary_image,
    );
    item.insert(
        "LastLoginDate".into(),
        json!(emby_date(row.last_login_at.unwrap_or(row.created_at))),
    );
    item.insert(
        "LastActivityDate".into(),
        json!(emby_date(row.last_activity_at.unwrap_or(row.created_at))),
    );
    Value::Object(item)
}

pub(super) fn user_row_to_emby_json(
    row: &emby_db::models::UserRow,
    server_id: &str,
    subtitle_mode: &str,
    primary_image: Option<&UserPrimaryImage>,
) -> AppResult<Value> {
    let mut item = user_summary(
        row.id,
        &row.name,
        server_id,
        !row.password_hash.is_empty(),
        primary_image,
    );
    item.insert("DateCreated".into(), json!(emby_date(row.created_at)));
    if let Some(last_login) = row.last_login_at {
        item.insert("LastLoginDate".into(), json!(emby_date(last_login)));
    }
    if let Some(last_activity) = row.last_activity_at {
        item.insert("LastActivityDate".into(), json!(emby_date(last_activity)));
    }
    item.insert(
        "Configuration".into(),
        effective_user_configuration_with_global(&row.configuration, subtitle_mode)?,
    );
    item.insert("Policy".into(), effective_user_policy(&row.policy));
    Ok(Value::Object(item))
}

pub(super) async fn user_primary_images(
    state: &Users,
    user_ids: &[Uuid],
) -> AppResult<HashMap<Uuid, UserPrimaryImage>> {
    let rows =
        emby_db::repo::images::list_user_primary_images(&state.accounts.db, user_ids).await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.user_id, UserPrimaryImage::from(row)))
        .collect())
}

pub(super) async fn user_rows_to_emby_json(
    state: &Users,
    rows: &[emby_db::models::UserRow],
) -> AppResult<Vec<Value>> {
    let user_ids: Vec<Uuid> = rows.iter().map(|row| row.id).collect();
    let primary_images = user_primary_images(state, &user_ids).await?;
    let mode = subtitle_mode(state).await?;
    rows.iter()
        .map(|row| {
            user_row_to_emby_json(
                row,
                &state.accounts.server_id,
                &mode,
                primary_images.get(&row.id),
            )
        })
        .collect()
}
