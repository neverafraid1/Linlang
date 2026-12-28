use super::*;

pub(super) fn normalize_control_command_ids(command: &mut Value) {
    let Some(root) = command.as_object_mut() else {
        return;
    };
    if let Some(Value::Array(values)) = root.remove("ItemIds") {
        let normalized = values
            .into_iter()
            .map(|value| match value {
                Value::String(text) => text
                    .parse::<i64>()
                    .map(serde_json::Number::from)
                    .map(Value::Number)
                    .unwrap_or(Value::String(text)),
                other => other,
            })
            .collect();
        root.insert("ItemIds".to_string(), Value::Array(normalized));
    }
}

pub(super) fn comma_list(value: Option<&str>) -> Option<Vec<String>> {
    value.map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .map(str::to_string)
            .collect()
    })
}

pub(super) fn actor(auth: &AuthenticatedUser) -> SessionActor<'_> {
    SessionActor {
        user_id: auth.user_id,
        session_id: &auth.session_id,
        is_admin: auth.is_admin,
    }
}

pub(super) async fn require_session_control(
    state: &SessionRoutes,
    auth: &AuthenticatedUser,
    session_id: &str,
) -> ApiResult<()> {
    state
        .sessions
        .require_control(actor(auth), session_id)
        .await?;
    Ok(())
}

pub(super) fn send_session_ws_message(
    state: &SessionRoutes,
    session_id: &str,
    message_type: &str,
    data: Value,
) {
    let message = WsMessage {
        message_type: message_type.into(),
        data,
        message_id: Uuid::new_v4().simple().to_string(),
    };
    let Ok(message) = serde_json::to_string(&message) else {
        return;
    };
    if let Some(connection) = state.sessions.session_cache.ws_connections.get(session_id) {
        let _ = connection.tx.send(message);
    }
}

pub(super) fn broadcast_general_command(
    state: &SessionRoutes,
    session_id: &str,
    controlling_user_id: Uuid,
    name: &str,
    arguments: Value,
) {
    send_session_ws_message(
        state,
        session_id,
        "GeneralCommand",
        json!({
            "Id": session_id,
            "ControllingUserId": controlling_user_id.simple().to_string(),
            "Name": name,
            "Arguments": arguments,
        }),
    );
}

pub(super) fn send_direct_general_command(
    state: &SessionRoutes,
    session_id: &str,
    name: &str,
    arguments: Value,
) {
    send_session_ws_message(
        state,
        session_id,
        "GeneralCommand",
        json!({
            "Name": name,
            "Arguments": arguments,
        }),
    );
}

pub(super) fn send_control_general_command(
    state: &SessionRoutes,
    session_id: &str,
    controlling_user_id: Uuid,
    name: &str,
) {
    send_session_ws_message(
        state,
        session_id,
        "GeneralCommand",
        json!({
            "Name": name,
            "Arguments": {},
            "ControllingUserId": controlling_user_id.simple().to_string(),
        }),
    );
}

pub(super) fn send_playstate_command(
    state: &SessionRoutes,
    session_id: &str,
    controlling_user_id: Uuid,
    command: &str,
    mut data: Value,
) {
    let root = ensure_json_object(&mut data);
    root.insert("Id".into(), json!(session_id));
    root.insert("Command".into(), json!(command));
    root.insert(
        "ControllingUserId".into(),
        json!(controlling_user_id.simple().to_string()),
    );
    send_session_ws_message(state, session_id, "Playstate", data);
}

pub(super) fn send_play_command(
    state: &SessionRoutes,
    session_id: &str,
    controlling_user_id: Uuid,
    mut data: Value,
) {
    let root = ensure_json_object(&mut data);
    root.insert("Id".into(), json!(session_id));
    root.insert(
        "ControllingUserId".into(),
        json!(controlling_user_id.simple().to_string()),
    );
    send_session_ws_message(state, session_id, "Play", data);
}
