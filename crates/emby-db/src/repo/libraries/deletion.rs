//! Library row first, then the binding check. A PostgreSQL foreign-key
//! insertion needs KEY SHARE on this row, so no new reference can slip
//! between the check and the cascading delete.
use super::*;
use crate::{
    DbError,
    entities::{archive_jobs, archive_tasks, external_lists},
};
use emby_core::virtual_library::{VirtualLibraryConfig, VirtualLibraryMode};
use sea_orm::{DatabaseTransaction, Select};
use uuid::Uuid;

const MANAGED: &str = "外部榜单驱动的虚拟媒体库请通过 /Linlang/ExternalLists 接口管理";
const SYSTEM: &str = "系统合集媒体库不支持手动删除";

pub(in crate::repo) async fn lock_library(
    tx: &DatabaseTransaction,
    id: i64,
) -> DbResult<Option<LibraryRow>> {
    let Some(model) = Libraries::find_by_id(id)
        .lock_exclusive()
        .one(tx)
        .await
        .map_err(orm_err)?
    else {
        return Ok(None);
    };
    let mut row = model_to_row(model);
    if row.kind == "external" {
        row.external_list_id = external_lists::Entity::find()
            .select_only()
            .column(external_lists::Column::Id)
            .filter(external_lists::Column::TargetLibraryId.eq(id))
            .into_tuple::<i64>()
            .one(tx)
            .await
            .map_err(orm_err)?;
    }
    Ok(Some(row))
}

fn virtual_policy(library: &LibraryRow) -> DbResult<Option<VirtualLibraryConfig>> {
    let invalid = || DbError::ValidationError("媒体库托管配置无效，请先修复配置".into());
    let options = library.options.as_object().ok_or_else(invalid)?;
    if let Some(marker) = options.get(SYSTEM_BOXSETS_OPTION_KEY) {
        match marker.as_bool() {
            Some(true) => return Err(DbError::ValidationError(SYSTEM.into())),
            Some(false) => {}
            None => return Err(invalid()),
        }
    }
    library.virtual_library_config().map_err(|_| invalid())
}

async fn is_managed(tx: &DatabaseTransaction, id: i64, configured: Option<i64>) -> DbResult<bool> {
    use external_lists::{Column as List, Entity as Lists};
    // All real bindings count, including disabled lists and non-unique targets.
    let mut condition = sea_orm::Condition::any().add(List::TargetLibraryId.eq(id));
    if let Some(list_id) = configured {
        condition = condition.add(List::Id.eq(list_id));
    }
    Ok(Lists::find()
        .select_only()
        .column(List::Id)
        .filter(condition)
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .is_some())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LibraryDeleteScope {
    Administrator,
    VirtualLibrary,
    RuleConversion,
}

fn valid_virtual_target(row: &LibraryRow) -> bool {
    row.paths.as_array().is_some_and(Vec::is_empty)
        && VirtualLibraryConfig::is_valid_collection_type(&row.r#type)
}

fn archive_task_reference_query(library_id: i64) -> Select<archive_tasks::Entity> {
    use archive_tasks::{Column as Task, Entity as Tasks};

    Tasks::find()
        .select_only()
        .column(Task::Id)
        .filter(
            Condition::any()
                .add(Task::DefaultLibraryId.eq(library_id))
                .add(Expr::cust_with_values(
                    "EXISTS (SELECT 1 FROM jsonb_each(archive_tasks.category_library_map) AS entry(category, target) \
                     WHERE CASE WHEN jsonb_typeof(entry.target) = 'object' \
                                 AND pg_input_is_valid(entry.target->>'library_id', 'bigint') \
                                THEN (entry.target->>'library_id')::bigint END = $1)",
                    [library_id],
                )),
        )
}

fn active_archive_job_reference_query(library_id: i64) -> Select<archive_jobs::Entity> {
    use archive_jobs::{Column as Job, Entity as Jobs};

    Jobs::find()
        .select_only()
        .column(Job::Id)
        .filter(Job::TargetLibraryId.eq(library_id))
        .filter(Job::Status.is_not_in(["completed", "skipped"]))
}

async fn check_archive_references(tx: &DatabaseTransaction, library_id: i64) -> DbResult<()> {
    if archive_task_reference_query(library_id)
        .into_tuple::<Uuid>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .is_some()
    {
        return Err(DbError::Conflict("请先将媒体库从归档任务中移除".into()));
    }
    if active_archive_job_reference_query(library_id)
        .into_tuple::<Uuid>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .is_some()
    {
        return Err(DbError::Conflict(
            "请先等待或清理指向该媒体库的未完成归档作业".into(),
        ));
    }
    Ok(())
}

pub(super) async fn check_scope(
    tx: &DatabaseTransaction,
    row: &LibraryRow,
    scope: LibraryDeleteScope,
) -> DbResult<()> {
    let config = virtual_policy(row)?;
    if (scope != LibraryDeleteScope::Administrator && config.is_none())
        || (config.is_some() && !valid_virtual_target(row))
    {
        return Err(DbError::ValidationError("目标已不是虚拟媒体库".into()));
    }
    use crate::entities::external_list_sources as sources;
    if sources::Entity::find()
        .filter(sources::Column::LibraryId.eq(row.id))
        .one(tx)
        .await
        .map_err(orm_err)?
        .is_some()
    {
        return Err(DbError::Conflict("请先将媒体库从外部榜单来源中移除".into()));
    }
    let configured = config.as_ref().and_then(|cfg| cfg.external_list_id);
    if (scope == LibraryDeleteScope::RuleConversion && row.kind == "external")
        || is_managed(tx, row.id, configured).await?
    {
        return Err(DbError::ValidationError(MANAGED.into()));
    }
    check_archive_references(tx, row.id).await
}

impl LibraryRow {
    pub fn require_current_virtual_source(&self, current: Option<&Self>) -> DbResult<()> {
        if self.kind != "virtual" || self.external_list_id.is_some() || current != Some(self) {
            return Err(DbError::Conflict(
                "虚拟媒体库已被并发修改，请刷新后重试".into(),
            ));
        }
        Ok(())
    }
}

pub async fn delete_checked(
    pool: &PgPool,
    id: i64,
    scope: LibraryDeleteScope,
) -> DbResult<Vec<String>> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let removed = delete_checked_on(&tx, id, scope, None).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(removed)
}

pub(in crate::repo) async fn delete_checked_on(
    tx: &DatabaseTransaction,
    id: i64,
    scope: LibraryDeleteScope,
    expected: Option<&LibraryRow>,
) -> DbResult<Vec<String>> {
    let locked = lock_library(tx, id).await?;
    if let Some(expected) = expected {
        expected.require_current_virtual_source(locked.as_ref())?;
    }
    let row = locked.ok_or_else(|| DbError::NotFound(format!("Library {id} not found")))?;
    check_scope(tx, &row, scope).await?;
    delete_rows(tx, id).await
}

pub async fn delete(pool: &PgPool, id: i64) -> DbResult<Vec<String>> {
    delete_checked(pool, id, LibraryDeleteScope::Administrator).await
}

pub(in crate::repo) fn owns_target(row: &LibraryRow, list_id: i64) -> DbResult<bool> {
    Ok(virtual_policy(row)?.is_some_and(|cfg| {
        cfg.mode == VirtualLibraryMode::ExternalList
            && cfg.external_list_id == Some(list_id)
            && valid_virtual_target(row)
    }))
}

/// Only the external-list transaction calls this after deleting the list row.
/// Neither a physical library nor a library with another binding is disposable.
pub(in crate::repo) async fn delete_unbound_target(
    tx: &DatabaseTransaction,
    row: &LibraryRow,
    list_id: i64,
) -> DbResult<Option<Vec<String>>> {
    if !owns_target(row, list_id)? || is_managed(tx, row.id, Some(list_id)).await? {
        return Ok(None);
    }
    delete_rows(tx, row.id).await.map(Some)
}

async fn delete_rows(tx: &DatabaseTransaction, id: i64) -> DbResult<Vec<String>> {
    let entity_ids = media_entities::Entity::find()
        .select_only()
        .column(media_entities::Column::Id)
        .filter(media_entities::Column::LibraryId.eq(id))
        .order_by_asc(media_entities::Column::Id)
        .lock_exclusive()
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)?;

    let mut removed_images = images::delete_owner_image_paths_on(tx, "Library", &[id]).await?;
    removed_images.extend(images::entity_image_paths_on(tx, &entity_ids).await?);
    Libraries::delete_many()
        .filter(Column::Id.eq(id))
        .exec(tx)
        .await
        .map_err(orm_err)?;

    images::unreferenced_paths_on(tx, &removed_images).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use emby_core::virtual_library::VIRTUAL_LIBRARY_OPTION_KEY;
    use serde_json::json;

    fn target() -> LibraryRow {
        let options = json!({});
        LibraryRow {
            kind: "external".into(),
            external_list_id: Some(7),
            id: 42,
            name: "Top".into(),
            r#type: "movies".into(),
            options,
            paths: json!([]),
            created_at: chrono::DateTime::UNIX_EPOCH,
            last_scan_at: None,
        }
    }

    #[test]
    fn list_cannot_remove_a_foreign_physical_or_special_library() {
        let row = target();
        assert!(owns_target(&row, 7).unwrap());
        assert!(!owns_target(&row, 8).unwrap());
        assert!(
            !owns_target(
                &LibraryRow {
                    paths: json!(["/media"]),
                    ..target()
                },
                7
            )
            .unwrap()
        );
        assert!(
            !owns_target(
                &LibraryRow {
                    r#type: "boxsets".into(),
                    ..target()
                },
                7
            )
            .unwrap()
        );
        assert!(
            !owns_target(
                &LibraryRow {
                    kind: "physical".into(),
                    external_list_id: None,
                    options: json!({}),
                    ..target()
                },
                7
            )
            .unwrap()
        );
    }

    #[test]
    fn malformed_ownership_must_never_look_like_an_unmanaged_library() {
        for raw in [
            json!(null),
            json!({}),
            json!({"Mode":"external_list"}),
            json!({"Mode":"external_list","ExternalListId":0}),
            json!({"Mode":"external_list","ExternalListID":7}),
            json!({"Mode":"rules","MaxItems":900}),
            json!({"Mode":"unknown"}),
        ] {
            let mut row = target();
            row.options[VIRTUAL_LIBRARY_OPTION_KEY] = raw;
            assert!(virtual_policy(&row).is_err());
        }
        for marker in [json!(true), json!("true"), json!(null)] {
            let mut row = target();
            row.options[SYSTEM_BOXSETS_OPTION_KEY] = marker;
            assert!(virtual_policy(&row).is_err());
        }
    }

    #[test]
    fn archive_reference_guards_cover_task_category_map_and_unfinished_jobs() {
        use sea_orm::{DbBackend, QueryTrait};

        let task_sql = archive_task_reference_query(42)
            .build(DbBackend::Postgres)
            .to_string();
        assert!(
            task_sql.contains(r#""archive_tasks"."default_library_id" = 42"#),
            "{task_sql}"
        );
        assert!(
            task_sql.contains("jsonb_each(archive_tasks.category_library_map)")
                && task_sql.contains("pg_input_is_valid(entry.target->>'library_id', 'bigint')")
                && task_sql.contains("= 42"),
            "{task_sql}"
        );

        let job_sql = active_archive_job_reference_query(42)
            .build(DbBackend::Postgres)
            .to_string();
        assert!(
            job_sql.contains(r#""archive_jobs"."target_library_id" = 42"#),
            "{job_sql}"
        );
        assert!(
            job_sql.contains(r#""archive_jobs"."status" NOT IN ('completed', 'skipped')"#),
            "{job_sql}"
        );
    }
}

#[cfg(test)]
mod conversion_tests {
    use super::*;

    #[test]
    fn conversion_requires_the_same_complete_source() {
        let expected = LibraryRow {
            kind: "virtual".into(),
            external_list_id: None,
            id: 4,
            name: "A".into(),
            r#type: "movies".into(),
            paths: serde_json::json!([]),
            options: serde_json::json!({}),
            created_at: chrono::Utc::now(),
            last_scan_at: None,
        };
        assert!(
            expected
                .require_current_virtual_source(Some(&expected))
                .is_ok()
        );
        let mut edited = expected.clone();
        edited.options = serde_json::json!({"MaxItems": 12});
        for current in [None, Some(&edited)] {
            assert!(matches!(
                expected.require_current_virtual_source(current),
                Err(DbError::Conflict(_))
            ));
        }
    }
}
