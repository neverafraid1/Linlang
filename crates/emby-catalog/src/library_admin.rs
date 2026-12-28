//! Library and external-list mutations. Only committed deletions are
//! returned to the application for cache, watcher and artwork cleanup.
use emby_core::virtual_library::{
    VIRTUAL_LIBRARY_OPTION_KEY, VirtualLibraryConfig, VirtualLibraryMode,
};
use emby_db::{
    DbError, DbResult, PgPool,
    models::ExternalListRow,
    repo::{
        external_lists::{self, NewExternalList},
        libraries, smart_collections,
    },
};
use serde_json::Value;

pub use emby_db::repo::smart_collections::{CollectionDestination, CollectionRule};

pub enum LibraryDeleteIntent {
    Administrator,
    VirtualLibrary,
}

pub struct DeletedLibrary {
    pub id: i64,
    pub image_paths: Vec<String>,
}

pub struct LibraryAdminService<'a> {
    pool: &'a PgPool,
}

impl<'a> LibraryAdminService<'a> {
    pub fn new(pool: &'a PgPool) -> Self {
        Self { pool }
    }

    pub async fn delete(&self, id: i64, intent: LibraryDeleteIntent) -> DbResult<DeletedLibrary> {
        let scope = match intent {
            LibraryDeleteIntent::Administrator => libraries::LibraryDeleteScope::Administrator,
            LibraryDeleteIntent::VirtualLibrary => libraries::LibraryDeleteScope::VirtualLibrary,
        };
        let image_paths = libraries::delete_checked(self.pool, id, scope).await?;
        Ok(DeletedLibrary { id, image_paths })
    }

    pub async fn convert(
        &self,
        id: i64,
        destination: CollectionDestination,
        rule: CollectionRule<'_>,
    ) -> DbResult<DeletedLibrary> {
        let image_paths =
            smart_collections::convert_virtual_library(self.pool, id, destination, rule).await?;
        Ok(DeletedLibrary { id, image_paths })
    }

    pub async fn create_managed_library(
        &self,
        input: &NewExternalList<'_>,
    ) -> DbResult<(ExternalListRow, i64)> {
        external_lists::insert_with_library(self.pool, input, |list_id| {
            let mut options = serde_json::json!({});
            set_backing_rule(
                &mut options,
                list_id,
                input.source_library_ids,
                input.pinned_item_ids,
                input.max_items,
            )?;
            Ok(options)
        })
        .await
    }

    pub async fn remove_external_list(
        &self,
        id: i64,
        delete_target: bool,
    ) -> DbResult<Option<external_lists::DeletedExternalList>> {
        external_lists::delete_with_targets(self.pool, id, delete_target).await
    }
}

pub fn set_backing_rule(
    options: &mut Value,
    list_id: i64,
    sources: &[i64],
    pins: &[i64],
    max_items: Option<i32>,
) -> DbResult<()> {
    let fields = options
        .as_object_mut()
        .ok_or_else(|| DbError::ValidationError("Invalid library options".into()))?;
    let rule = VirtualLibraryConfig {
        mode: VirtualLibraryMode::ExternalList,
        external_list_id: Some(list_id),
        source_library_ids: sources.to_vec(),
        pinned_item_ids: pins.to_vec(),
        max_items: max_items.map(i64::from),
        ..Default::default()
    }
    .normalized();
    let value =
        serde_json::to_value(rule).map_err(|error| DbError::InternalError(error.to_string()))?;
    fields.insert(VIRTUAL_LIBRARY_OPTION_KEY.into(), value);
    Ok(())
}

pub async fn validate_source_libraries(pool: &PgPool, source_ids: &[i64]) -> DbResult<()> {
    if source_ids.is_empty() {
        return Ok(());
    }
    let libraries = emby_db::repo::libraries::get_all(pool).await?;
    let by_id: std::collections::HashMap<i64, &emby_db::models::LibraryRow> =
        libraries.iter().map(|lib| (lib.id, lib)).collect();
    for &source_id in source_ids {
        let Some(target) = by_id.get(&source_id) else {
            return Err(DbError::ValidationError(format!(
                "来源媒体库 {source_id} 不存在"
            )));
        };
        if target.is_virtual() {
            return Err(DbError::ValidationError(format!(
                "来源媒体库不能引用虚拟媒体库 ({source_id})"
            )));
        }
    }
    Ok(())
}
