//! Persistent status for detached Emby import operations.

use std::collections::HashSet;

use crate::error::DbResult;
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, EntityTrait, ExprTrait, Order, QueryFilter, QueryOrder, QuerySelect,
    TransactionTrait,
    prelude::DateTimeWithTimeZone,
    sea_query::{Expr, OnConflict},
};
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

#[derive(Debug, Clone)]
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

#[derive(Debug, Clone)]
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

impl ProgressUpdate<'_> {
    pub fn state(&self) -> &'static str {
        if !self.done {
            "Running"
        } else if self.cancelled {
            "Cancelled"
        } else if self.error.is_some() {
            "Failed"
        } else {
            "Completed"
        }
    }
}

fn verify_creation(
    stored_scope: &str,
    stored_url: &str,
    scope: &str,
    source_url: &str,
) -> DbResult<()> {
    if stored_scope != scope || stored_url != source_url {
        return Err(crate::DbError::Conflict(
            "Emby import job ID already belongs to another request".into(),
        ));
    }
    Ok(())
}

/// A retry after a lost acknowledgement must never reset a running or
/// terminal row. A separate read also sees a concurrent INSERT that won.
pub async fn create_with_id(
    pool: &PgPool,
    id: Uuid,
    scope: &str,
    source_url: &str,
) -> DbResult<EmbyImportJobRow> {
    let db = orm_db(pool);
    let inserted = EmbyImportJobs::insert(JobActiveModel {
        id: Set(id),
        scope: Set(scope.to_owned()),
        source_url: Set(source_url.to_owned()),
        message: Set("等待后台任务启动".to_owned()),
        ..Default::default()
    })
    .on_conflict(OnConflict::column(JobCol::Id).do_nothing().to_owned())
    .exec_with_returning_many(&db)
    .await
    .map_err(orm_err)?;
    if let Some(row) = inserted.into_iter().next() {
        return Ok(row.into());
    }
    let row = get(pool, id)
        .await?
        .ok_or_else(|| crate::DbError::Conflict("Emby import job disappeared".into()))?;
    verify_creation(&row.scope, &row.source_url, scope, source_url)?;
    Ok(row)
}

pub async fn mark_running(pool: &PgPool, id: Uuid) -> DbResult<bool> {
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

pub async fn mark_failed(pool: &PgPool, id: Uuid, error: &str) -> DbResult<bool> {
    Ok(stop_jobs(pool, Some(id), "Failed", Some(error), error, None).await? > 0)
}

pub async fn mark_cancelled(pool: &PgPool, id: Uuid, message: &str) -> DbResult<bool> {
    Ok(stop_jobs(pool, Some(id), "Cancelled", None, message, None).await? > 0)
}

/// Settle a failed or cancelled job and its pending libraries together.
/// Only startup recovery (no id) also reconciles orphaned library states.
async fn stop_jobs(
    pool: &PgPool,
    id: Option<Uuid>,
    state: &'static str,
    error: Option<&str>,
    message: &str,
    progress: Option<&ProgressUpdate<'_>>,
) -> DbResult<u64> {
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;

    let mut job_upd = EmbyImportJobs::update_many()
        .col_expr(JobCol::State, Expr::val(state))
        .col_expr(
            JobCol::Phase,
            Expr::val(if state == "Failed" {
                "error"
            } else {
                "cancelled"
            }),
        )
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
            .col_expr(LibCol::State, Expr::val(state))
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

/// Returns true only when this snapshot won the state transition.
pub async fn update(pool: &PgPool, id: Uuid, progress: &ProgressUpdate<'_>) -> DbResult<bool> {
    let state = progress.state();
    if matches!(state, "Cancelled" | "Failed") {
        return Ok(stop_jobs(
            pool,
            Some(id),
            state,
            progress.error,
            progress.message,
            Some(progress),
        )
        .await?
            > 0);
    }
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
        .filter(JobCol::State.eq("Running"));

    if let Some(summary) = progress.summary_json {
        upd = upd.col_expr(JobCol::SummaryJson, Expr::val(summary.clone()));
    }
    Ok(upd.exec(&db).await.map_err(orm_err)?.rows_affected > 0)
}

pub async fn list(pool: &PgPool) -> DbResult<Vec<EmbyImportJobRow>> {
    list_page(pool, None, 100).await
}

pub async fn get(pool: &PgPool, id: Uuid) -> DbResult<Option<EmbyImportJobRow>> {
    Ok(EmbyImportJobs::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?
        .map(Into::into))
}

/// Use the last returned UUID as the exclusive cursor. Active jobs lead
/// the first page even when their creation date predates the history window.
pub async fn list_page(
    pool: &PgPool,
    cursor: Option<Uuid>,
    limit: u64,
) -> DbResult<Vec<EmbyImportJobRow>> {
    let db = orm_db(pool);
    let active = JobCol::State.is_in(["Queued", "Running"]);
    let mut query = EmbyImportJobs::find();
    if let Some(id) = cursor {
        let (date, state) = EmbyImportJobs::find_by_id(id)
            .select_only()
            .columns([JobCol::CreatedAt, JobCol::State])
            .into_tuple::<(DateTimeWithTimeZone, String)>()
            .one(&db)
            .await
            .map_err(orm_err)?
            .ok_or_else(|| {
                crate::DbError::ValidationError("Invalid import history cursor".into())
            })?;
        let older = JobCol::CreatedAt
            .lt(date)
            .or(JobCol::CreatedAt.eq(date).and(JobCol::Id.lt(id)));
        query = query.filter(if matches!(state.as_str(), "Running" | "Queued") {
            active.clone().not().or(older)
        } else {
            active.clone().not().and(older)
        });
    }
    let rows = query
        .order_by(active, Order::Desc)
        .order_by_desc(JobCol::CreatedAt)
        .order_by_desc(JobCol::Id)
        .limit(limit.clamp(1, 100))
        .all(&db)
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(Into::into).collect())
}

pub async fn register_libraries(
    pool: &PgPool,
    job_id: Uuid,
    libraries: &[ImportLibrary<'_>],
) -> DbResult<()> {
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
                ..Default::default()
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
) -> DbResult<bool> {
    update_library_state(pool, job_id, source_library_id, "Running", None).await
}

pub async fn mark_library_completed(
    pool: &PgPool,
    job_id: Uuid,
    source_library_id: &str,
) -> DbResult<bool> {
    update_library_state(pool, job_id, source_library_id, "Completed", None).await
}

pub async fn mark_library_failed(
    pool: &PgPool,
    job_id: Uuid,
    source_library_id: &str,
    error: &str,
) -> DbResult<bool> {
    update_library_state(pool, job_id, source_library_id, "Failed", Some(error)).await
}

async fn update_library_state(
    pool: &PgPool,
    job_id: Uuid,
    source_library_id: &str,
    state: &str,
    error: Option<&str>,
) -> DbResult<bool> {
    let db = orm_db(pool);
    let updated = EmbyImportJobLibraries::update_many()
        .col_expr(LibCol::State, Expr::val(state.to_owned()))
        .col_expr(LibCol::Error, Expr::val(error.map(str::to_owned)))
        .filter(LibCol::JobId.eq(job_id))
        .filter(LibCol::SourceLibraryId.eq(source_library_id))
        .filter(LibCol::State.is_in(["Pending", "Running"]))
        .exec(&db)
        .await
        .map_err(orm_err)?;
    Ok(updated.rows_affected == 1)
}

pub async fn list_libraries(
    pool: &PgPool,
    job_ids: &[Uuid],
) -> DbResult<Vec<EmbyImportJobLibraryRow>> {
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
pub async fn cancel_interrupted(pool: &PgPool) -> DbResult<u64> {
    stop_jobs(
        pool,
        None,
        "Cancelled",
        Some("SERVER_SHUTDOWN: Linlang restarted before this import finished"),
        "服务重启导致导入中断",
        None,
    )
    .await
}

pub async fn delete_finished(pool: &PgPool, job_id: Uuid) -> DbResult<bool> {
    let db = orm_db(pool);
    let res = EmbyImportJobs::delete_many()
        .filter(JobCol::Id.eq(job_id))
        .filter(JobCol::State.is_in(["Completed", "Failed", "Cancelled"]))
        .exec(&db)
        .await
        .map_err(orm_err)?;
    Ok(res.rows_affected > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_reconciliation_requires_both_scope_and_source() {
        let url = "https://source.example/";
        assert!(verify_creation("Users", url, "Users", url).is_ok());
        for (scope, source) in [("Libraries", url), ("Users", "https://elsewhere.example/")] {
            assert!(matches!(
                verify_creation("Users", url, scope, source),
                Err(crate::DbError::Conflict(_))
            ));
        }
    }
}
