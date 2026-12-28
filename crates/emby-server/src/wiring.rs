use emby_app::tasks::TaskContext;
use emby_app::tasks::{DEFAULT_TASK_QUEUE_CAPACITY, TaskCommand, TaskService};
use tokio::sync::mpsc;

pub struct TaskWiring {
    pub service: TaskService,
    pub commands: mpsc::Receiver<TaskCommand>,
}

pub fn build_task_wiring(context: TaskContext) -> TaskWiring {
    let (service, commands) = TaskService::channel(context, DEFAULT_TASK_QUEUE_CAPACITY);
    TaskWiring { service, commands }
}
