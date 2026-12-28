use emby_app::runtime::AppState;
use emby_app::tasks::{DEFAULT_TASK_QUEUE_CAPACITY, TaskCommand, TaskService};
use tokio::sync::mpsc;

pub struct TaskWiring {
    pub service: TaskService,
    pub commands: mpsc::Receiver<TaskCommand>,
}

pub fn build_task_wiring(state: &AppState) -> TaskWiring {
    let (service, commands) =
        TaskService::channel(state.task_context(), DEFAULT_TASK_QUEUE_CAPACITY);
    TaskWiring { service, commands }
}
