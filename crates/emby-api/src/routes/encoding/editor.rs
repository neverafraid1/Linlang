use super::*;

pub(super) fn edit_object_container(
    type_name: &str,
    object: Value,
    default_object: Value,
    editor_root: Value,
) -> Value {
    json!({
        "Object": object,
        "DefaultObject": default_object,
        "TypeName": type_name,
        "EditorRoot": editor_root,
    })
}

pub(super) fn editor_root(id: &str, display_name: &str) -> Value {
    json!({
        "AllowEmpty": false,
        "Description": "",
        "DisplayName": display_name,
        "EditorItems": [],
        "EditorType": "Group",
        "FeatureRequiresPremiere": false,
        "Id": id,
        "IsAdvanced": false,
        "IsReadOnly": true,
        "Name": id,
        "PostbackActions": [],
        "PropertyConditions": []
    })
}

pub(super) async fn saved_encoding_options(
    state: &CodecState,
    setting_key: &str,
    defaults: &Value,
) -> ApiResult<Value> {
    Ok(state.options(setting_key, defaults).await?)
}

pub(super) fn parse_encoding_json_object(
    body: &[u8],
    type_name: &str,
) -> ApiResult<serde_json::Map<String, Value>> {
    let value: Value =
        serde_json::from_slice(body).map_err(|_| encoding_type_error(type_name, body))?;
    match value {
        Value::Object(object) => Ok(object),
        other => {
            let serialized = other.to_string();
            Err(encoding_type_error(type_name, serialized.as_bytes()))
        }
    }
}

pub(super) async fn save_encoding_options(
    state: &CodecState,
    auth: &AuthenticatedUser,
    setting_key: &'static str,
    defaults: &Value,
    type_name: &str,
    parameter_name: &str,
    body: &[u8],
) -> ApiResult<()> {
    require_admin(auth)?;
    persist_encoding_options(
        state,
        setting_key,
        defaults,
        type_name,
        parameter_name,
        body,
    )
    .await
}

pub(super) async fn persist_encoding_options(
    state: &CodecState,
    setting_key: &'static str,
    defaults: &Value,
    type_name: &str,
    parameter_name: &str,
    body: &[u8],
) -> ApiResult<()> {
    if body.is_empty() {
        return Err(ApiError::PlainText {
            status: StatusCode::BAD_REQUEST,
            message: format!("SetOptions (Parameter '{parameter_name}')"),
        });
    }
    let object = parse_encoding_json_object(body, type_name)?;
    let allowed_keys = defaults
        .as_object()
        .into_iter()
        .flat_map(|fields| fields.keys().map(String::as_str));
    let mut fields = filtered_encoding_fields(allowed_keys, &object);
    strip_editor_capabilities(&mut fields);
    state.save_options(setting_key, defaults, &fields).await?;
    Ok(())
}

// Nested editor objects also carry server capabilities. Do not persist or
// subsequently trust an echoed list of detected models or backend flags.
pub(super) fn strip_editor_capabilities(value: &mut Value) {
    if let Some(fields) = value.as_object_mut() {
        fields.remove("OptionsVisibility");
        fields.remove("OcrModels");
        for nested in fields.values_mut() {
            strip_editor_capabilities(nested);
        }
    }
}

fn encoding_type_error(type_name: &str, body: &[u8]) -> ApiError {
    let body = String::from_utf8_lossy(body);
    let mut preview = body.chars().take(256).collect::<String>();
    if body.chars().count() > 256 {
        preview.push('…');
    }
    ApiError::PlainText {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: format!(
            "Type definitions should start with a '{{', expecting serialized type '{type_name}', got string starting with: {preview}"
        ),
    }
}
