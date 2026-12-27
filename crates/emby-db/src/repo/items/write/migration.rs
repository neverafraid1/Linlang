use sea_orm::{
    ColumnTrait, Condition, DatabaseConnection, DatabaseTransaction, EntityTrait, ExprTrait,
    QueryFilter, QuerySelect, Set, TransactionTrait,
};

use super::*;
use crate::entities::media_entity_provider_ids::{
    ActiveModel as ProviderBinding, Column as ProviderCol, Entity as Providers,
};
use crate::orm::{orm_db, orm_err};
use crate::repo::items::version_locks::{lock_provider_identities, lock_versions_ordered_mixed};
use crate::repo::user_data_key::{lock_udk_scopes_advisory_orm, merge_content_keys_in_tx_orm};

fn migration_scopes(row: &MediaItemInsert, keys: &EntityUserDataKeys) -> Vec<String> {
    if keys.alias_keys.is_empty() {
        return Vec::new();
    }
    let mut scopes =
        user_data_key::cross_library_scopes_for_provider_ids(&row.item_type, &row.provider_ids);
    scopes.extend(
        std::iter::once(&keys.canonical_key)
            .chain(&keys.alias_keys)
            .filter_map(|key| user_data_key::cross_library_key_lock_scope(key)),
    );
    scopes.sort();
    scopes.dedup();
    scopes
}

/// Any existing binding requires canonical resolution, including an identity
/// owned by another series. It must be filtered out before inserting bindings.
async fn migration_owner_exists(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    identities: &[(String, String)],
) -> AppResult<bool> {
    if identities.is_empty() {
        return Ok(false);
    }
    let mut matches = Condition::any();
    for (provider, external_id) in identities {
        matches = matches.add(
            ProviderCol::Provider
                .eq(provider.as_str())
                .and(ProviderCol::ExternalId.eq(external_id.as_str())),
        );
    }
    let owner = Providers::find()
        .select_only()
        .column(ProviderCol::EntityId)
        .filter(ProviderCol::LibraryId.eq(row.library_id))
        .filter(ProviderCol::MediaType.eq(row.item_type.as_str()))
        .filter(matches)
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)?;
    Ok(owner.is_some())
}

/// Identifies the survivor of a migration write. Only a newly created version
/// belongs to the caller for the purpose of rolling back an empty hierarchy.
#[derive(Debug, Clone, Copy)]
pub struct MigrationWrite {
    pub version_id: i64,
    pub entity_id: i64,
    pub created: bool,
    pub preserved_locked_target: bool,
}

impl MigrationWrite {
    pub fn preserved(version_id: i64, entity_id: i64) -> Self {
        Self {
            version_id,
            entity_id,
            created: false,
            preserved_locked_target: true,
        }
    }

    fn created(version_id: i64, entity_id: i64) -> Self {
        Self {
            version_id,
            entity_id,
            created: true,
            preserved_locked_target: false,
        }
    }
}

pub async fn insert_migrated_item(pool: &PgPool, row: &MediaItemInsert) -> AppResult<(i64, i64)> {
    let result = row.insert_migrated_with_status(pool).await?;
    Ok((result.version_id, result.entity_id))
}

impl MediaItemInsert {
    pub async fn insert_migrated_with_status(&self, pool: &PgPool) -> AppResult<MigrationWrite> {
        let db = orm_db(pool);
        let extracted = extract_insert_fields(self);
        if let Some(write) = insert_migrated_with_locks(&db, self, &extracted).await? {
            return Ok(write);
        }

        // The provider already belongs to an entity. Resolve the provisional
        // version through the same canonical merge path as a metadata update.
        let version_id = insert_migrated_sibling(&db, self, &extracted).await?;
        let merge_update = MediaItemUpdate {
            provider_ids: Some(self.provider_ids.clone()),
            index_number: self.index_number,
            parent_index_number: self.parent_index_number,
            ..Default::default()
        };
        let result = update_metadata_with_status(pool, version_id, &merge_update, false).await;
        match result {
            Ok(mut outcome) => {
                outcome.created = outcome.version_id == version_id;
                Ok(outcome)
            }
            Err(error) => {
                // The provisional version was committed before canonical locking.
                // Failed resolution must not strand an empty synthetic container.
                if self.is_synthetic
                    && let Err(cleanup) = delete_orphaned_synthetic_tv_containers(
                        pool,
                        self.library_id,
                        &self.item_type,
                        Some(&[version_id]),
                    )
                    .await
                {
                    tracing::warn!(version_id, %cleanup, "Cannot remove provisional TV container");
                }
                Err(error)
            }
        }
    }
}

/// Probe only to plan advisory locks. Both the key written to the entity and
/// every alias used for migration must come from the locked series snapshot.
async fn insert_migrated_with_locks(
    db: &DatabaseConnection,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
) -> AppResult<Option<MigrationWrite>> {
    let identities = user_data_key::trusted_provider_pairs_from_json(&row.provider_ids);
    let parents = parent_versions(row);
    let mut scopes: Option<Vec<String>> = None;
    for _ in 0..4 {
        let tx = db.begin().await.map_err(orm_err)?;
        lock_provider_identities(&tx, row.library_id, &row.item_type, &identities).await?;
        if migration_owner_exists(&tx, row, &identities).await? {
            tx.rollback().await.map_err(orm_err)?;
            return Ok(None);
        }
        let planned = if let Some(scopes) = scopes.take() {
            scopes
        } else {
            let probe = if let Some(series_id) = series_version(row) {
                series_provider_query(series_id)
                    .into_tuple::<JsonValue>()
                    .one(&tx)
                    .await
                    .map_err(orm_err)?
            } else {
                None
            };
            migration_scopes(row, &insert_keys(row, &row.provider_ids, probe.as_ref()))
        };
        lock_udk_scopes_advisory_orm(&tx, &planned).await?;
        lock_versions_ordered_mixed(&tx, &[], &parents).await?;
        let series = locked_series_providers(&tx, row).await?;
        let keys = insert_keys(row, &row.provider_ids, series.as_ref());
        let required = migration_scopes(row, &keys);
        if required != planned {
            tx.rollback().await.map_err(orm_err)?;
            scopes = Some(required);
            continue;
        }

        let (version_id, entity_id) = insert_new_entity(
            &tx,
            row,
            extracted,
            &row.provider_ids,
            &keys.canonical_key,
            InsertMode::Migration,
        )
        .await?;
        if !identities.is_empty() {
            let bindings = identities
                .iter()
                .map(|(provider, external_id)| ProviderBinding {
                    entity_id: Set(entity_id),
                    library_id: Set(row.library_id),
                    media_type: Set(row.item_type.clone()),
                    provider: Set(provider.clone()),
                    external_id: Set(external_id.clone()),
                });
            Providers::insert_many(bindings)
                .exec_without_returning(&tx)
                .await
                .map_err(orm_err)?;
        }
        if !keys.alias_keys.is_empty() {
            let targets = vec![keys.canonical_key; keys.alias_keys.len()];
            merge_content_keys_in_tx_orm(&tx, &keys.alias_keys, &targets).await?;
        }
        tx.commit().await.map_err(orm_err)?;
        return Ok(Some(MigrationWrite::created(version_id, entity_id)));
    }

    Err(AppError::InternalError(
        "Series identity changed repeatedly while planning migrated item locks".into(),
    ))
}

/// A provider collision goes through the regular canonical merge path. The
/// provisional version has no trusted providers and does not migrate aliases.
async fn insert_migrated_sibling(
    db: &DatabaseConnection,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
) -> AppResult<i64> {
    let tx = db.begin().await.map_err(orm_err)?;
    lock_versions_ordered_mixed(&tx, &[], &parent_versions(row)).await?;
    let series = locked_series_providers(&tx, row).await?;
    let empty_providers = serde_json::json!({});
    let keys = insert_keys(row, &empty_providers, series.as_ref());
    let (version_id, _) = insert_new_entity(
        &tx,
        row,
        extracted,
        &empty_providers,
        &keys.canonical_key,
        InsertMode::Migration,
    )
    .await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(version_id)
}
