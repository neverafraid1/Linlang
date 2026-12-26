//! Persistent status for detached Emby import operations.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use emby_core::error::AppResult;
use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, TransactionTrait,
    prelude::DateTimeWithTimeZone,
    sea_query::{Expr, OnConflict},
};
use serde::Serialize;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        emby_import_job_libraries::{
            ActiveModel as JobLibActiveModel, Column as LibCol, Entity as EmbyImportJobLibraries,
            Model as JobLibModel,
        },
        emby_import_jobs::{
            ActiveModel as JobActiveModel, Column as JobCol, Entity as EmbyImportJobs,
            Model as JobModel,
        },
    },
    orm::{col_eq_any, orm_db, orm_err},
};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct EmbyImportJobRow {
    pub id: Uuid,
    pub scope: String,
    pub source_url: String,
    pub state: String,
    pub phase: String,
    pub current_name: Option<String>,
    pub current_type: Option<String>,
    pub processed: i64,
    pub total: i64,
    pub imported: i64,
    pub skipped: i64,
    pub failed: i64,
    pub message: String,
    pub error: Option<String>,
    pub summary_json: Value,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
}

impl From<JobModel> for EmbyImportJobRow {
    fn from(m: JobModel) -> Self {
        Self {
            id: m.id,
            scope: m.scope,
            source_url: m.source_url,
            state: m.state,
            phase: m.phase,
            current_name: m.current_name,
            current_type: m.current_type,
            processed: m.processed,
            total: m.total,
            imported: m.imported,
            skipped: m.skipped,
            failed: m.failed,
            message: m.message,
            error: m.error,
            summary_json: m.summary_json,
            created_at: m.created_at.with_timezone(&Utc),
            started_at: m.started_at.map(|dt| dt.with_timezone(&Utc)),
            completed_at: m.completed_at.map(|dt| dt.with_timezone(&Utc)),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct EmbyImportJobLibraryRow {
    pub job_id: Uuid,
    pub source_library_id: String,
    pub name: String,
    pub collection_type: String,
    pub state: String,
    pub error: Option<String>,
}

impl From<JobLibModel> for EmbyImportJobLibraryRow {
    fn from(m: JobLibModel) -> Self {
        Self {
            job_id: m.job_id,
            source_library_id: m.source_library_id,
            name: m.name,
            collection_type: m.collection_type,
            state: m.state,
            error: m.error,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ImportLibrary<'a> {
    pub source_library_id: &'a str,
    pub name: &'a str,
    pub collection_type: &'a str,
}

#[derive(Debug, Clone)]
pub struct ProgressUpdate<'a> {
    pub phase: &'a str,
    pub current_name: Option<&'a str>,
    pub current_type: Option<&'a str>,
    pub processed: usize,
    pub total: usize,
    pub imported: usize,
    pub skipped: usize,
    pub failed: usize,
    pub message: &'a str,
    pub done: bool,
    pub cancelled: bool,
    pub error: Option<&'a str>,
    pub summary_json: Option<&'a Value>,
}

pub async fn create_with_id(
    pool: &PgPool,
    id: Uuid,
    scope: &str,
    source_url: &str,
) -> AppResult<EmbyImportJobRow> {
    let db = orm_db(pool);
    let inserted = EmbyImportJobs::insert(JobActiveModel {
        id: Set(id),
        scope: Set(scope.to_owned()),
        source_url: Set(source_url.to_owned()),
        message: Set("等待后台任务启动".to_owned()),
        state: NotSet,
        phase: NotSet,
        current_name: NotSet,
        current_type: NotSet,
        processed: NotSet,
        total: NotSet,
        imported: NotSet,
        skipped: NotSet,
        failed: NotSet,
        error: NotSet,
        created_at: NotSet,
        started_at: NotSet,
        completed_at: NotSet,
        summary_json: NotSet,
    })
    .exec_with_returning(&db)
    .await
    .map_err(orm_err)?;
    Ok(inserted.into())
}

pub async fn mark_running(pool: &PgPool, id: Uuid) -> AppResult<bool> {
    let db = orm_db(pool);
    let res = EmbyImportJobs::update_many()
        .col_expr(JobCol::State, Expr::val("Running"))
        .col_expr(JobCol::StartedAt, Expr::current_timestamp())
        .col_expr(JobCol::Message, Expr::val("后台导入正在启动"))
        .filter(JobCol::Id.eq(id))
        .filter(JobCol::State.eq("Queued"))
        .exec(&db)
        .await
        .map_err(orm_err)?;
    Ok(res.rows_affected > 0)
}

pub async fn mark_failed(pool: &PgPool, id: Uuid, error: &str) -> AppResult<()> {
    let db = orm_db(pool);
    EmbyImportJobs::update_many()
        .col_expr(JobCol::State, Expr::val("Failed"))
        .col_expr(JobCol::Error, Expr::val(Some(error.to_owned())))
        .col_expr(JobCol::Message, Expr::val(error.to_owned()))
        .col_expr(JobCol::CompletedAt, Expr::current_timestamp())
        .filter(JobCol::Id.eq(id))
        .filter(JobCol::State.is_in(["Queued", "Running"]))
        .exec(&db)
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn mark_cancelled(pool: &PgPool, id: Uuid, message: &str) -> AppResult<bool> {
    Ok(cancel_jobs(pool, Some(id), None, message, None).await? > 0)
}

/// Persist the worker's final snapshot and settle its unfinished libraries together.
pub async fn finish_cancelled_with_progress(
    pool: &PgPool,
    id: Uuid,
    progress: &ProgressUpdate<'_>,
) -> AppResult<bool> {
    let affected = cancel_jobs(
        pool,
        Some(id),
        progress.error,
        progress.message,
        Some(progress),
    )
    .await?;
    Ok(affected > 0)
}

/// Startup recovery passes no id and also reconciles orphaned pending library
/// states. A targeted cancellation must never change a finished job.
async fn cancel_jobs(
    pool: &PgPool,
    id: Option<Uuid>,
    error: Option<&str>,
    message: &str,
    progress: Option<&ProgressUpdate<'_>>,
) -> AppResult<u64> {
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;

    let mut job_upd = EmbyImportJobs::update_many()
        .col_expr(JobCol::State, Expr::val("Cancelled"))
        .col_expr(JobCol::Phase, Expr::val("cancelled"))
        .col_expr(JobCol::CurrentName, Expr::val(Option::<String>::None))
        .col_expr(JobCol::CurrentType, Expr::val(Option::<String>::None))
        .col_expr(JobCol::Message, Expr::val(message.to_owned()))
        .col_expr(JobCol::Error, Expr::val(error.map(str::to_owned)))
        .col_expr(JobCol::CompletedAt, Expr::current_timestamp())
        .filter(JobCol::State.is_in(["Queued", "Running"]));

    if let Some(p) = progress {
        job_upd = job_upd
            .col_expr(JobCol::Processed, Expr::val(progress_count(p.processed)))
            .col_expr(JobCol::Total, Expr::val(progress_count(p.total)))
            .col_expr(JobCol::Imported, Expr::val(progress_count(p.imported)))
            .col_expr(JobCol::Skipped, Expr::val(progress_count(p.skipped)))
            .col_expr(JobCol::Failed, Expr::val(progress_count(p.failed)));
        if let Some(summary) = p.summary_json {
            job_upd = job_upd.col_expr(JobCol::SummaryJson, Expr::val(summary.clone()));
        }
    }
    if let Some(job_id) = id {
        job_upd = job_upd.filter(JobCol::Id.eq(job_id));
    }

    let affected = job_upd.exec(&tx).await.map_err(orm_err)?.rows_affected;
    if id.is_none() || affected > 0 {
        let mut lib_upd = EmbyImportJobLibraries::update_many()
            .col_expr(LibCol::State, Expr::val("Cancelled"))
            .col_expr(
                LibCol::Error,
                Expr::val(Some(error.unwrap_or(message).to_owned())),
            )
            .filter(LibCol::State.is_in(["Pending", "Running"]));
        if let Some(job_id) = id {
            lib_upd = lib_upd.filter(LibCol::JobId.eq(job_id));
        }
        lib_upd.exec(&tx).await.map_err(orm_err)?;
    }

    tx.commit().await.map_err(orm_err)?;
    Ok(affected)
}

fn progress_count(count: usize) -> i64 {
    i64::try_from(count).unwrap_or(i64::MAX)
}

pub async fn update(pool: &PgPool, id: Uuid, progress: ProgressUpdate<'_>) -> AppResult<()> {
    let state = if progress.done {
        if progress.cancelled {
            "Cancelled"
        } else if progress.error.is_some() {
            "Failed"
        } else {
            "Completed"
        }
    } else {
        "Running"
    };
    let completed_expr = if progress.done {
        Expr::current_timestamp()
    } else {
        Expr::val(Option::<DateTimeWithTimeZone>::None)
    };

    let db = orm_db(pool);
    let mut upd = EmbyImportJobs::update_many()
        .col_expr(JobCol::State, Expr::val(state))
        .col_expr(JobCol::Phase, Expr::val(progress.phase.to_owned()))
        .col_expr(
            JobCol::CurrentName,
            Expr::val(progress.current_name.map(str::to_owned)),
        )
        .col_expr(
            JobCol::CurrentType,
            Expr::val(progress.current_type.map(str::to_owned)),
        )
        .col_expr(
            JobCol::Processed,
            Expr::val(progress_count(progress.processed)),
        )
        .col_expr(JobCol::Total, Expr::val(progress_count(progress.total)))
        .col_expr(
            JobCol::Imported,
            Expr::val(progress_count(progress.imported)),
        )
        .col_expr(JobCol::Skipped, Expr::val(progress_count(progress.skipped)))
        .col_expr(JobCol::Failed, Expr::val(progress_count(progress.failed)))
        .col_expr(JobCol::Message, Expr::val(progress.message.to_owned()))
        .col_expr(JobCol::Error, Expr::val(progress.error.map(str::to_owned)))
        .col_expr(JobCol::CompletedAt, completed_expr)
        .filter(JobCol::Id.eq(id))
        .filter(JobCol::State.is_in(["Queued", "Running"]));

    if let Some(summary) = progress.summary_json {
        upd = upd.col_expr(JobCol::SummaryJson, Expr::val(summary.clone()));
    }
    upd.exec(&db).await.map_err(orm_err)?;
    Ok(())
}

pub async fn list(pool: &PgPool) -> AppResult<Vec<EmbyImportJobRow>> {
    let db = orm_db(pool);
    let rows = EmbyImportJobs::find()
        .order_by_desc(JobCol::CreatedAt)
        .all(&db)
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(Into::into).collect())
}

pub async fn register_libraries(
    pool: &PgPool,
    job_id: Uuid,
    libraries: &[ImportLibrary<'_>],
) -> AppResult<()> {
    if libraries.is_empty() {
        return Ok(());
    }
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    let active_job = EmbyImportJobs::find_by_id(job_id)
        .filter(JobCol::State.is_in(["Queued", "Running"]))
        .lock_exclusive()
        .select_only()
        .column(JobCol::Id)
        .into_tuple::<Uuid>()
        .one(&tx)
        .await
        .map_err(orm_err)?;

    if active_job.is_some() {
        let mut seen = HashSet::with_capacity(libraries.len());
        let models: Vec<JobLibActiveModel> = libraries
            .iter()
            .filter(|lib| seen.insert(lib.source_library_id))
            .map(|lib| JobLibActiveModel {
                job_id: Set(job_id),
                source_library_id: Set(lib.source_library_id.to_owned()),
                name: Set(lib.name.to_owned()),
                collection_type: Set(lib.collection_type.to_owned()),
                state: NotSet,
                error: NotSet,
            })
            .collect();
        if !models.is_empty() {
            EmbyImportJobLibraries::insert_many(models)
                .on_conflict(
                    OnConflict::columns([LibCol::JobId, LibCol::SourceLibraryId])
                        .do_nothing()
                        .to_owned(),
                )
                .exec_without_returning(&tx)
                .await
                .map_err(orm_err)?;
        }
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

pub async fn mark_library_running(
    pool: &PgPool,
    job_id: Uuid,
    source_library_id: &str,
) -> AppResult<()> {
    update_library_state(pool, job_id, source_library_id, "Running", None).await
}

pub async fn mark_library_completed(
    pool: &PgPool,
    job_id: Uuid,
    source_library_id: &str,
) -> AppResult<()> {
    update_library_state(pool, job_id, source_library_id, "Completed", None).await
}

pub async fn mark_library_failed(
    pool: &PgPool,
    job_id: Uuid,
    source_library_id: &str,
    error: &str,
) -> AppResult<()> {
    update_library_state(pool, job_id, source_library_id, "Failed", Some(error)).await
}

async fn update_library_state(
    pool: &PgPool,
    job_id: Uuid,
    source_library_id: &str,
    state: &str,
    error: Option<&str>,
) -> AppResult<()> {
    let db = orm_db(pool);
    EmbyImportJobLibraries::update_many()
        .col_expr(LibCol::State, Expr::val(state.to_owned()))
        .col_expr(LibCol::Error, Expr::val(error.map(str::to_owned)))
        .filter(LibCol::JobId.eq(job_id))
        .filter(LibCol::SourceLibraryId.eq(source_library_id))
        .filter(LibCol::State.is_in(["Pending", "Running"]))
        .exec(&db)
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn list_libraries(
    pool: &PgPool,
    job_ids: &[Uuid],
) -> AppResult<Vec<EmbyImportJobLibraryRow>> {
    if job_ids.is_empty() {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
    let rows = EmbyImportJobLibraries::find()
        .filter(col_eq_any(LibCol::JobId, job_ids.to_vec()))
        .order_by_asc(LibCol::Name)
        .all(&db)
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(Into::into).collect())
}

/// A detached job cannot safely resume because its API key intentionally is
/// never persisted.  Make the interruption explicit after a process restart.
pub async fn cancel_interrupted(pool: &PgPool) -> AppResult<u64> {
    cancel_jobs(
        pool,
        None,
        Some("SERVER_SHUTDOWN: Linlang restarted before this import finished"),
        "服务重启导致导入中断",
        None,
    )
    .await
}

pub async fn delete_finished(pool: &PgPool, job_id: Uuid) -> AppResult<bool> {
    let db = orm_db(pool);
    let res = EmbyImportJobs::delete_many()
        .filter(JobCol::Id.eq(job_id))
        .filter(JobCol::State.is_in(["Completed", "Failed", "Cancelled"]))
        .exec(&db)
        .await
        .map_err(orm_err)?;
    Ok(res.rows_affected > 0)
}
