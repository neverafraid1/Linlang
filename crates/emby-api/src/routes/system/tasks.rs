use super::*;
use emby_app::tasks::{CancelTaskResult, ScheduledTaskRow, StartTaskResult};

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase")]
pub(super) struct ScheduledTasksQuery {
    is_hidden: Option<bool>,
    is_enabled: Option<bool>,
}

fn scheduled_task_json(task: ScheduledTaskRow) -> Value {
    let mut result = json!({
        "Name": task.name,
        "State": task.state,
        "Id": task.id,
        "LastExecutionResult": task.last_execution_result,
        "Triggers": task.triggers,
        "Description": task.description.unwrap_or_default(),
        "Category": task.category.unwrap_or_default(),
        "IsHidden": task.is_hidden,
        "Key": task.key,
    });
    if let Some(progress) = task.current_progress {
        result["CurrentProgressPercentage"] = json!(progress);
    }
    result
}

fn task_not_found() -> ApiError {
    ApiError::PlainText {
        status: StatusCode::NOT_FOUND,
        message: "Task not found".into(),
    }
}

pub(super) async fn list_scheduled_tasks(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<ScheduledTasksQuery>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    let tasks = state.task_service()?;
    let tasks = tasks
        .list(query.is_hidden, query.is_enabled)
        .await?
        .into_iter()
        .map(scheduled_task_json)
        .collect::<Vec<_>>();
    Ok(Json(tasks))
}

pub(super) async fn get_scheduled_task(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    let tasks = state.task_service()?;
    let task = tasks.get(&id).await?.ok_or_else(task_not_found)?;
    Ok(Json(scheduled_task_json(task)))
}

pub(super) async fn update_task_triggers(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    let tasks = state.task_service()?;
    if !tasks.update_triggers(&id, body).await? {
        return Err(task_not_found());
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn start_task(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    let tasks = state.task_service()?;
    match tasks.dispatch_by_id(&id).await? {
        StartTaskResult::NotFound => Err(task_not_found()),
        StartTaskResult::NotIdle => Err(ApiError::PlainText {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "Cannot run a Task unless it is in the Idle state.".into(),
        }),
        StartTaskResult::Started => Ok(StatusCode::NO_CONTENT),
    }
}

pub(super) async fn stop_task(
    State(state): State<SystemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    require_server_feature(&state.accounts, &auth, "ManageServer").await?;
    let tasks = state.task_service()?;
    match tasks.request_cancel(&id).await? {
        CancelTaskResult::NotFound => Err(task_not_found()),
        CancelTaskResult::CancelRequested(_) | CancelTaskResult::NotRunning => {
            Ok(StatusCode::NO_CONTENT)
        }
    }
}
