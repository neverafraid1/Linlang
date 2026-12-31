use super::*;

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

pub(super) struct AuthorizedControlTarget {
    session_id: String,
    controlling_user_id: Uuid,
}

pub(super) async fn authorize_session_control(
    state: &SessionRoutes,
    auth: &AuthenticatedUser,
    raw_id: &str,
) -> ApiResult<AuthorizedControlTarget> {
    let session_id = canonical_session_id(raw_id);
    state
        .sessions
        .require_control(actor(auth), &session_id)
        .await?;
    Ok(AuthorizedControlTarget {
        session_id,
        controlling_user_id: auth.user_id,
    })
}

impl AuthorizedControlTarget {
    pub(super) fn session_id(&self) -> &str {
        &self.session_id
    }

    fn send_session_ws_message(
        &self,
        state: &SessionRoutes,
        message_type: &str,
        data: Value,
    ) -> usize {
        let message = WsMessage {
            message_type: message_type.into(),
            data,
            message_id: Uuid::new_v4().simple().to_string(),
        };
        let message = match serde_json::to_string(&message) {
            Ok(json) => json,
            Err(error) => {
                tracing::error!(%error, message_type, "Cannot serialize remote-control command");
                return 0;
            }
        };
        state
            .sessions
            .session_cache
            .send_session_ws_message(self.session_id(), &message)
    }

    pub(super) fn broadcast_general_command(
        &self,
        state: &SessionRoutes,
        name: &str,
        arguments: Value,
    ) -> usize {
        self.send_session_ws_message(
            state,
            "GeneralCommand",
            json!({
                "Id": self.session_id,
                "ControllingUserId": self.controlling_user_id.simple().to_string(),
                "Name": name,
                "Arguments": arguments,
            }),
        )
    }

    pub(super) fn send_direct_general_command(
        &self,
        state: &SessionRoutes,
        name: &str,
        arguments: Value,
    ) -> usize {
        self.send_session_ws_message(
            state,
            "GeneralCommand",
            json!({
                "Name": name,
                "Arguments": arguments,
            }),
        )
    }

    pub(super) fn send_control_general_command(&self, state: &SessionRoutes, name: &str) -> usize {
        self.send_session_ws_message(
            state,
            "GeneralCommand",
            json!({
                "Name": name,
                "Arguments": {},
                "ControllingUserId": self.controlling_user_id.simple().to_string(),
            }),
        )
    }

    fn set_control_identity(&self, root: &mut Map<String, Value>) {
        root.insert("Id".into(), json!(self.session_id));
        root.insert(
            "ControllingUserId".into(),
            json!(self.controlling_user_id.simple().to_string()),
        );
    }

    pub(super) fn send_playstate_command(
        &self,
        state: &SessionRoutes,
        command: &str,
        mut root: Map<String, Value>,
    ) -> usize {
        self.set_control_identity(&mut root);
        root.insert("Command".into(), json!(command));
        self.send_session_ws_message(state, "Playstate", Value::Object(root))
    }

    pub(super) fn send_play_command(
        &self,
        state: &SessionRoutes,
        mut root: Map<String, Value>,
    ) -> usize {
        self.set_control_identity(&mut root);
        self.send_session_ws_message(state, "Play", Value::Object(root))
    }
}
