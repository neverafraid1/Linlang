//! Library and external-list mutations. Only committed deletions are
//! returned to the application for cache, watcher and artwork cleanup.
use emby_db::{
    DbError, DbResult, PgPool,
    models::ExternalListRow,
    repo::{
        external_lists::{self, NewExternalList},
        libraries, smart_collections,
    },
};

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
        external_lists::insert_with_library(self.pool, input).await
    }

    pub async fn remove_external_list(
        &self,
        id: i64,
        delete_target: bool,
    ) -> DbResult<Option<external_lists::DeletedExternalList>> {
        external_lists::delete_with_targets(self.pool, id, delete_target).await
    }
}

pub async fn validate_source_libraries(pool: &PgPool, source_ids: &[i64]) -> DbResult<()> {
    if source_ids.is_empty() {
        return Ok(());
    }
    let kinds = libraries::kinds_by_ids(pool, source_ids).await?;
    for &source_id in source_ids {
        let Some(kind) = kinds.get(&source_id) else {
            return Err(DbError::ValidationError(format!(
                "来源媒体库 {source_id} 不存在"
            )));
        };
        if kind != "physical" {
            return Err(DbError::ValidationError(format!(
                "来源媒体库不能引用虚拟媒体库 ({source_id})"
            )));
        }
    }
    Ok(())
}
