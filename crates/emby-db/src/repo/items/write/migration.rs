use std::collections::BTreeSet;

use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, FromQueryResult, QueryFilter, QuerySelect,
    TransactionTrait,
};

use super::*;
use crate::orm::fetch_optional_row;
use crate::repo::items::{provider_bindings, version_locks as locks, versions};
use crate::repo::user_data_key::{
    cross_library_scopes_for_provider_ids, merge_content_keys_in_tx_orm,
};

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
        let identities = user_data_key::trusted_provider_pairs_from_json(&self.provider_ids);
        for _ in 0..4 {
            let tx = db.begin().await.map_err(orm_err)?;
            if let Some(group) = self
                .source_group
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                locks::lock_source_group(&tx, self.library_id, &self.item_type, group).await?;
            }
            locks::lock_provider_identities(&tx, self.library_id, &self.item_type, &identities)
                .await?;
            let series = series_providers(&tx, series_version(self)).await?;
            let plan = MigrationPlan::read(&tx, self, &identities, series).await?;
            lock_udk_scopes_advisory_orm(&tx, &plan.scopes).await?;
            locks::pin_library_key_share(&tx, self.library_id).await?;
            let Some(live) = plan.lock_and_verify(&tx, self, &identities).await? else {
                tx.rollback().await.map_err(orm_err)?;
                continue;
            };
            let write = live.apply(&tx, self, &extracted, &identities).await?;
            tx.commit().await.map_err(orm_err)?;
            return Ok(write);
        }
        Err(AppError::Conflict(
            "Migration identity changed repeatedly while acquiring locks".into(),
        ))
    }
}

#[derive(FromQueryResult)]
struct ProviderOwner {
    id: i64,
    series_id: Option<i64>,
    is_locked: bool,
    primary_version_id: Option<i64>,
    provider_ids: JsonValue,
    user_data_key: String,
    series_provider_ids: Option<JsonValue>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
}

impl ProviderOwner {
    fn added_aliases(&self, row: &MediaItemInsert, accepted: Option<&JsonValue>) -> Vec<String> {
        // Mirror the JSON object merge and optional coordinate updates in
        // write_entity_metadata, using only providers that survived binding.
        let before = user_data_key::derive_entity_user_data_keys(
            self.id,
            &row.item_type,
            &self.provider_ids,
            self.series_provider_ids.as_ref(),
            self.parent_index_number,
            self.index_number,
        );
        let mut after = user_data_key::derive_entity_user_data_keys(
            self.id,
            &row.item_type,
            &merge_entity_extra_data(&self.provider_ids, accepted, &[]),
            self.series_provider_ids.as_ref(),
            row.parent_index_number.or(self.parent_index_number),
            row.index_number.or(self.index_number),
        );
        after
            .alias_keys
            .retain(|key| !before.alias_keys.contains(key));
        after.alias_keys
    }
}

struct MigrationPlan {
    owner: Option<ProviderOwner>,
    series: Option<JsonValue>,
    descendants: Vec<i64>,
    scopes: Vec<String>,
}

async fn series_providers(
    tx: &DatabaseTransaction,
    id: Option<i64>,
) -> AppResult<Option<JsonValue>> {
    let Some(id) = id else { return Ok(None) };
    series_provider_query(id)
        .into_tuple::<JsonValue>()
        .one(tx)
        .await
        .map_err(orm_err)
}

impl MigrationPlan {
    async fn read(
        tx: &DatabaseTransaction,
        row: &MediaItemInsert,
        identities: &[(String, String)],
        series: Option<JsonValue>,
    ) -> AppResult<Self> {
        let owner_id = provider_bindings::matching_provider_owner(
            tx,
            row.library_id,
            &row.item_type,
            provider_bindings::ProviderSource::Incoming {
                series_id: row.series_id,
            },
            identities,
        )
        .await?;
        let owner = if let Some(id) = owner_id {
            let mut query = user_data_key::entity_identity_query();
            query
                .columns(
                    [
                        EntCol::Id,
                        EntCol::SeriesId,
                        EntCol::IsLocked,
                        EntCol::PrimaryVersionId,
                    ]
                    .map(|col| (MediaEntities, col)),
                )
                .and_where(EntCol::Id.eq(id));
            fetch_optional_row::<ProviderOwner>(tx, &query).await?
        } else {
            None
        };
        let mut scopes = cross_library_scopes_for_provider_ids(&row.item_type, &row.provider_ids);
        if let Some(ids) = &series {
            scopes.extend(cross_library_scopes_for_provider_ids("Series", ids));
        }
        let mut descendants = Vec::new();
        if let Some(target) = &owner {
            scopes.extend(cross_library_key_lock_scope(&target.user_data_key));
            scopes.extend(cross_library_scopes_for_provider_ids(
                &row.item_type,
                &target.provider_ids,
            ));
            if target.series_id != series_version(row)
                && let Some(ids) = &target.series_provider_ids
            {
                scopes.extend(cross_library_scopes_for_provider_ids("Series", ids));
            }
            if row.item_type == "Series" {
                // Enriching the show can promote keys of existing children.
                let versions = Query::select()
                    .column(VerCol::Id)
                    .from(MediaVersions)
                    .and_where(VerCol::EntityId.eq(target.id))
                    .take();
                let children = MediaEntities::find()
                    .select_only()
                    .columns([
                        EntCol::Id,
                        EntCol::UserDataKey,
                        EntCol::Type,
                        EntCol::ProviderIds,
                    ])
                    .filter(EntCol::SeriesId.in_subquery(versions))
                    .filter(EntCol::Type.is_in(["Season", "Episode"]))
                    .order_by_asc(EntCol::Id)
                    .into_tuple::<(i64, String, String, JsonValue)>()
                    .all(tx)
                    .await
                    .map_err(orm_err)?;
                for (id, key, kind, providers) in children {
                    descendants.push(id);
                    scopes.extend(cross_library_key_lock_scope(&key));
                    scopes.extend(cross_library_scopes_for_provider_ids(&kind, &providers));
                }
            }
        }
        scopes.sort();
        scopes.dedup();
        Ok(Self {
            owner,
            series,
            descendants,
            scopes,
        })
    }

    fn covers(&self, live: &Self) -> bool {
        let owner = |plan: &Self| plan.owner.as_ref().map(|o| (o.id, o.series_id));
        owner(self) == owner(live)
            && self.descendants == live.descendants
            && live
                .scopes
                .iter()
                .all(|s| self.scopes.binary_search(s).is_ok())
    }

    /// Only a locked snapshot may drive the write. On drift, release every
    /// lock and replan instead of acquiring earlier tiers out of order.
    async fn lock_and_verify(
        &self,
        tx: &DatabaseTransaction,
        row: &MediaItemInsert,
        identities: &[(String, String)],
    ) -> AppResult<Option<Self>> {
        let parents = parent_versions(row);
        let series = if let Some(owner) = &self.owner {
            if !self.lock_owner_family(tx, row, owner, parents).await? {
                return Ok(None);
            }
            series_providers(tx, series_version(row)).await?
        } else {
            locks::lock_versions_ordered_mixed(tx, &[], &parents).await?;
            locked_series_providers(tx, row).await?
        };
        let live = Self::read(tx, row, identities, series).await?;
        Ok(self.covers(&live).then_some(live))
    }

    async fn lock_owner_family(
        &self,
        tx: &DatabaseTransaction,
        row: &MediaItemInsert,
        owner: &ProviderOwner,
        mut parents: Vec<i64>,
    ) -> AppResult<bool> {
        parents.extend(owner.series_id);
        let versions = locks::entity_version_ids(tx, owner.id).await?;
        let locked = locks::lock_versions_ordered_mixed(tx, &versions, &parents).await?;
        let presentations: Vec<_> = locked.iter().map(|v| v.1).collect();
        lock_presentations_ordered(tx, &presentations).await?;
        let mut entities = self.descendants.clone();
        entities.push(owner.id);
        for series_id in [series_version(row), owner.series_id]
            .into_iter()
            .flatten()
            .collect::<BTreeSet<_>>()
        {
            entities.push(locks::required_entity_id_for_version_tx(tx, series_id).await?);
        }
        let locked_entities = lock_entities_ordered(tx, &entities).await?;
        let ids: Vec<_> = locked.iter().map(|v| v.0).collect();
        Ok(locked_entities.contains(&owner.id)
            && version_membership_locked(tx, &[owner.id], &ids).await?)
    }

    async fn apply(
        self,
        tx: &DatabaseTransaction,
        row: &MediaItemInsert,
        extracted: &ExtractedInsertFields,
        identities: &[(String, String)],
    ) -> AppResult<MigrationWrite> {
        if let Some(owner) = self.owner {
            return attach_to_owner(tx, row, extracted, identities, owner, self.descendants).await;
        }
        let providers = provider_bindings::unclaimed_provider_ids(
            tx,
            row.library_id,
            &row.item_type,
            identities,
            row.provider_ids.clone(),
        )
        .await?;
        let keys = insert_keys(row, &providers, self.series.as_ref());
        let (version_id, entity_id) = insert_new_entity(
            tx,
            row,
            extracted,
            &providers,
            &keys.canonical_key,
            InsertMode::Migration,
        )
        .await?;
        provider_bindings::insert_bindings(
            tx,
            entity_id,
            row.library_id,
            &row.item_type,
            user_data_key::trusted_provider_pairs_from_json(&providers),
            false,
        )
        .await?;
        if !keys.alias_keys.is_empty() {
            let targets = vec![keys.canonical_key; keys.alias_keys.len()];
            merge_content_keys_in_tx_orm(tx, &keys.alias_keys, &targets).await?;
        }
        Ok(MigrationWrite::created(version_id, entity_id))
    }
}

async fn attach_to_owner(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    identities: &[(String, String)],
    owner: ProviderOwner,
    descendants: Vec<i64>,
) -> AppResult<MigrationWrite> {
    let reuse = row.is_synthetic && matches!(row.item_type.as_str(), "Series" | "Season");
    let version_id = if reuse {
        versions::synthetic_version_id(tx, owner.id)
            .await?
            .or(owner.primary_version_id)
            .ok_or_else(|| AppError::Conflict("Migration target has no surviving version".into()))?
    } else {
        insert_singleton(tx, row, extracted, InsertMode::Migration, owner.id).await?
    };
    let added_aliases = if owner.is_locked {
        Vec::new()
    } else {
        let providers = provider_bindings::bind_canonical_provider_ids(
            tx,
            owner.id,
            row.library_id,
            &row.item_type,
            identities.to_vec(),
            Some(&row.provider_ids),
            false,
            true,
        )
        .await?;
        let update = MediaItemUpdate {
            index_number: row.index_number,
            parent_index_number: row.parent_index_number,
            ..Default::default()
        };
        write_entity_metadata(tx, owner.id, &update, providers.as_ref(), false).await?;
        owner.added_aliases(row, providers.as_ref())
    };
    user_data_key::sync_migrated_keys(tx, owner.id, &added_aliases, descendants).await?;
    Ok(MigrationWrite {
        version_id,
        entity_id: owner.id,
        created: !reuse,
        preserved_locked_target: owner.is_locked,
    })
}
