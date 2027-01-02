mod catalog;
#[derive(Clone)]
pub struct TaskContext {
    db: emby_db::PgPool,
    jobs: crate::runtime::JobRuntime,
    events: crate::runtime::LibraryEvents,
    library: crate::library_admin::LibraryAdmin,
    scrobble: crate::scrobble::ScrobbleContext,
}
impl crate::runtime::ServiceFactory {
    pub fn task_context(&self) -> TaskContext {
        TaskContext {
            db: self.db.clone(),
            jobs: self.jobs.clone(),
            events: self.library_events(),
            library: self.library_admin(),
            scrobble: self.scrobble_context(),
        }
    }
}

mod execution;
mod scheduler;
mod service;
mod supervisor;
mod triggers;

#[cfg(test)]
mod pg19;
#[cfg(test)]
pub(crate) mod tests;

pub use catalog::{
    CLEAN_PLAYBACK_REPORTING_TASK_KEY, DUCKLOG_EXPORT_TASK_KEY, DUCKLOG_IMPORT_TASK_KEY,
    INTRO_MARKERS_TASK_KEY, REFRESH_CHAPTER_IMAGES_TASK_KEY, REFRESH_EXTERNAL_LISTS_TASK_KEY,
    REFRESH_LIBRARY_COVERS_TASK_KEY, REFRESH_LIBRARY_TASK_KEY, REFRESH_RECENT_EPISODES_TASK_ID,
    REFRESH_RECENT_EPISODES_TASK_KEY, TRAKT_EXPORT_TASK_KEY, TRAKT_IMPORT_TASK_KEY,
    ensure_builtin_tasks, sync_catch_up_default_trigger_tx,
};
pub use emby_db::repo::tasks::{
    CancelTaskResult, ClaimedTaskRun, ScheduledTaskRow, TaskCompletion, TaskCompletionStatus,
};
pub use execution::{BackgroundTaskHooks, RunScopedBackgroundJobs, ScanHandle};
pub use scheduler::TaskScheduler;
pub use service::{DEFAULT_TASK_QUEUE_CAPACITY, StartTaskResult, TaskCommand, TaskService};
pub use supervisor::TaskSupervisor;
pub use triggers::{next_run_after, validate_triggers};

/// Validate persisted schedules without registering tasks or changing run state.
pub(crate) async fn list_scheduled_tasks(
    pool: &emby_db::PgPool,
    hidden: Option<bool>,
) -> crate::error::AppResult<Vec<ScheduledTaskRow>> {
    let rows = emby_db::repo::tasks::list(pool, hidden).await?;
    for task in &rows {
        validate_triggers(&task.triggers).map_err(|error| {
            crate::error::AppError::InternalError(format!(
                "Invalid triggers for scheduled task {} ({}): {error}",
                task.id, task.key
            ))
        })?;
    }
    Ok(rows)
}

pub(crate) fn validate_restored_schedule(
    schedule: &emby_db::repo::tasks::TaskSchedule,
) -> crate::error::AppResult<()> {
    let task = &schedule.task;
    validate_triggers(&task.triggers).map_err(|error| {
        crate::error::AppError::ValidationError(format!(
            "Invalid triggers for scheduled task {} ({}): {error}",
            task.id, task.key
        ))
    })?;
    schedule.validate_occurrence()?;
    Ok(())
}

pub async fn initialize_scheduled_tasks(pool: &emby_db::PgPool) -> crate::error::AppResult<()> {
    catalog::ensure_builtin_tasks(pool).await?;
    emby_db::repo::tasks::recover_interrupted_tasks_with(pool, triggers::next_occurrence).await?;
    emby_db::repo::tasks::initialize_next_runs_with(pool, triggers::initial_occurrence)
        .await
        .map_err(Into::into)
}

pub async fn finish_by_key(
    pool: &emby_db::PgPool,
    key: &str,
    error: Option<&str>,
) -> crate::error::AppResult<Option<TaskCompletion>> {
    emby_db::repo::tasks::finish_task(
        pool,
        key,
        emby_db::repo::tasks::TaskFinish::WorkerExit(error),
        triggers::next_occurrence,
    )
    .await
    .map_err(Into::into)
}
