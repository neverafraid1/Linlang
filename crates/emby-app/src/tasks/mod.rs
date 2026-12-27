mod execution;
mod scheduler;
mod service;
mod supervisor;

#[cfg(test)]
mod pg18;
#[cfg(test)]
mod tests;

pub use emby_db::repo::tasks::{
    CancelTaskResult, ScheduledTaskRow, TaskCompletion, TaskCompletionStatus,
};
pub use execution::{ScanHandle, ServerTaskHooks};
pub use scheduler::TaskScheduler;
pub use service::{DEFAULT_TASK_QUEUE_CAPACITY, StartTaskResult, TaskCommand, TaskService};
pub use supervisor::TaskSupervisor;

pub async fn finish_by_key(
    pool: &emby_db::PgPool,
    key: &str,
    error: Option<&str>,
) -> emby_core::error::AppResult<Option<TaskCompletion>> {
    emby_db::repo::tasks::finish_by_key(pool, key, error).await
}
