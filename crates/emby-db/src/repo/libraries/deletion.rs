//! Library row first, then the binding check. A PostgreSQL foreign-key
//! insertion needs KEY SHARE on this row, so no new reference can slip
//! between the check and the cascading delete.
use super::*;
use crate::{DbError, entities::external_lists};
use emby_core::virtual_library::{
    VIRTUAL_LIBRARY_OPTION_KEY, VirtualLibraryConfig, VirtualLibraryMode,
};
use sea_orm::DatabaseTransaction;

const MANAGED: &str = "外部榜单驱动的虚拟媒体库请通过 /Linlang/ExternalLists 接口管理";
const SYSTEM: &str = "系统合集媒体库不支持手动删除";

pub(in crate::repo) async fn lock_library(
    tx: &DatabaseTransaction,
    id: i64,
) -> DbResult<Option<LibraryRow>> {
    Libraries::find_by_id(id)
        .lock_exclusive()
        .one(tx)
        .await
        .map(|row| row.map(model_to_row))
        .map_err(orm_err)
}

// The ordinary read path supports legacy normalization. A destructive
// operation must reject unknown or lossy options before inferring ownership.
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
    let Some(raw) = options.get(VIRTUAL_LIBRARY_OPTION_KEY) else {
        return Ok(None);
    };
    let fields = raw.as_object().ok_or_else(invalid)?;
    let config: VirtualLibraryConfig =
        serde_json::from_value(raw.clone()).map_err(|_| invalid())?;
    let canonical = serde_json::to_value(config.clone().normalized()).map_err(|_| invalid())?;
    if fields.is_empty()
        || fields
            .iter()
            .any(|(key, value)| canonical.get(key) != Some(value))
        || (config.mode == VirtualLibraryMode::ExternalList && config.external_list_id.is_none())
    {
        return Err(invalid());
    }
    Ok(Some(config))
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

async fn check_scope(
    tx: &DatabaseTransaction,
    row: &LibraryRow,
    scope: LibraryDeleteScope,
) -> DbResult<()> {
    let config = virtual_policy(row)?;
    if scope != LibraryDeleteScope::Administrator && config.is_none() {
        return Err(DbError::ValidationError("目标已不是虚拟媒体库".into()));
    }
    let configured = config.as_ref().and_then(|cfg| cfg.external_list_id);
    if (scope == LibraryDeleteScope::RuleConversion && configured.is_some())
        || is_managed(tx, row.id, configured).await?
    {
        return Err(DbError::ValidationError(MANAGED.into()));
    }
    Ok(())
}

pub async fn delete_checked(
    pool: &PgPool,
    id: i64,
    scope: LibraryDeleteScope,
) -> DbResult<Vec<String>> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let removed = delete_checked_on(&tx, id, scope).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(removed)
}

pub(in crate::repo) async fn delete_checked_on(
    tx: &DatabaseTransaction,
    id: i64,
    scope: LibraryDeleteScope,
) -> DbResult<Vec<String>> {
    let row = lock_library(tx, id)
        .await?
        .ok_or_else(|| DbError::NotFound(format!("Library {id} not found")))?;
    check_scope(tx, &row, scope).await?;
    delete_rows(tx, id).await
}

pub async fn delete(pool: &PgPool, id: i64) -> DbResult<Vec<String>> {
    delete_checked(pool, id, LibraryDeleteScope::Administrator).await
}

fn owns_target(row: &LibraryRow, list_id: i64) -> DbResult<bool> {
    Ok(virtual_policy(row)?.is_some_and(|cfg| {
        cfg.mode == VirtualLibraryMode::ExternalList
            && cfg.external_list_id == Some(list_id)
            && row.paths.as_array().is_some_and(Vec::is_empty)
            && VirtualLibraryConfig::is_valid_collection_type(&row.r#type)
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
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)?;

    // Delete library first (cascading media_entities) before deleting polymorphic
    // `images` rows so the global `media_entities -> images` lock order holds.
    Libraries::delete_many()
        .filter(Column::Id.eq(id))
        .exec(tx)
        .await
        .map_err(orm_err)?;

    let mut removed_images = images::delete_owner_image_paths_on(tx, "Library", &[id]).await?;
    removed_images.extend(images::delete_entity_image_paths_on(tx, &entity_ids).await?);

    Ok(removed_images)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn target() -> LibraryRow {
        let mut options = json!({});
        VirtualLibraryConfig::write_into_library_options(
            &mut options,
            &VirtualLibraryConfig {
                mode: VirtualLibraryMode::ExternalList,
                external_list_id: Some(7),
                ..Default::default()
            },
        );
        LibraryRow {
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
}
