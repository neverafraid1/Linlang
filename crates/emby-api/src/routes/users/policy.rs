use super::*;

pub(crate) use emby_app::user_helpers::{
    default_user_configuration, default_user_policy, effective_user_configuration_with_global,
    effective_user_policy, generate_password_reset_pin, password_hash_for,
};

pub(super) async fn verify_password_off_thread(
    state: &ApiState,
    password: &str,
    hash: &str,
) -> ApiResult<bool> {
    let permit = state.acquire_password_verification_permit().await?;
    emby_app::authentication::verify_password_off_thread(
        permit,
        password.to_owned(),
        Some(hash.to_owned()),
    )
    .await
    .map_err(Into::into)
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

pub(super) enum UserFields {
    Public,
    Private { subtitle_mode: String },
}

impl UserFields {
    // Validate the response configuration before provisioning a user or
    // issuing a session. Keep the same snapshot through response rendering.
    pub(super) async fn private(state: &ApiState) -> ApiResult<Self> {
        let subtitle_mode = state
            .runtime_config
            .read()
            .await
            .playback_track_preferences
            .as_ref()
            .map_err(Clone::clone)?
            .subtitle_mode
            .clone();
        Ok(Self::Private { subtitle_mode })
    }
}

pub(super) fn user_row_to_emby_json(
    row: &emby_db::models::UserRow,
    server_id: &str,
    fields: &UserFields,
    primary_image: Option<&UserPrimaryImage>,
) -> Value {
    let prefix = row
        .name
        .chars()
        .next()
        .map(|c| c.to_uppercase().to_string());
    let mut item = serde_json::Map::new();
    item.insert("Name".into(), json!(row.name));
    item.insert("ServerId".into(), json!(server_id));
    if let Some(prefix) = prefix {
        item.insert("Prefix".into(), json!(prefix));
    }
    if matches!(fields, UserFields::Private { .. }) {
        item.insert("DateCreated".into(), json!(emby_date(row.created_at)));
    }
    item.insert("Id".into(), json!(row.id.simple().to_string()));
    if let Some(image) = primary_image {
        item.insert("PrimaryImageTag".into(), json!(image.tag));
        if let Some(aspect_ratio) = image.aspect_ratio {
            item.insert("PrimaryImageAspectRatio".into(), json!(aspect_ratio));
        }
    }
    item.insert("HasPassword".into(), json!(!row.password_hash.is_empty()));
    item.insert(
        "HasConfiguredPassword".into(),
        json!(!row.password_hash.is_empty()),
    );
    if matches!(fields, UserFields::Public) {
        item.insert(
            "LastLoginDate".into(),
            json!(emby_date(row.last_login_at.unwrap_or(row.created_at))),
        );
        item.insert(
            "LastActivityDate".into(),
            json!(emby_date(row.last_activity_at.unwrap_or(row.created_at))),
        );
    }
    if let UserFields::Private { subtitle_mode } = fields {
        if let Some(last_login) = row.last_login_at {
            item.insert("LastLoginDate".into(), json!(emby_date(last_login)));
        }
        if let Some(last_activity) = row.last_activity_at {
            item.insert("LastActivityDate".into(), json!(emby_date(last_activity)));
        }
        item.insert(
            "Configuration".into(),
            effective_user_configuration_with_global(&row.configuration, subtitle_mode),
        );
        item.insert("Policy".into(), effective_user_policy(&row.policy));
    }
    Value::Object(item)
}

pub(super) async fn user_primary_images(
    state: &ApiState,
    user_ids: &[Uuid],
) -> ApiResult<HashMap<Uuid, UserPrimaryImage>> {
    let rows = emby_db::repo::images::list_user_primary_images(&state.db, user_ids).await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.user_id, UserPrimaryImage::from(row)))
        .collect())
}

pub(super) async fn user_rows_to_emby_json(
    state: &ApiState,
    rows: &[emby_db::models::UserRow],
    include_private_fields: bool,
) -> ApiResult<Vec<Value>> {
    let user_ids: Vec<Uuid> = rows.iter().map(|row| row.id).collect();
    let primary_images = user_primary_images(state, &user_ids).await?;
    let fields = if include_private_fields {
        UserFields::private(state).await?
    } else {
        UserFields::Public
    };
    Ok(rows
        .iter()
        .map(|row| {
            user_row_to_emby_json(
                row,
                &state.config.server_id,
                &fields,
                primary_images.get(&row.id),
            )
        })
        .collect())
}
