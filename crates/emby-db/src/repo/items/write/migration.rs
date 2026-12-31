use sea_orm::{ColumnTrait, DatabaseTransaction, FromQueryResult, TransactionTrait};

use super::*;
use crate::orm::fetch_optional_row;
use crate::repo::items::{provider_bindings, version_locks as locks, versions};
use crate::repo::user_data_key::cross_library_scopes_for_provider_ids;
use emby_core::metadata_fields::field_locked;

/// Attaching a file may supply artwork but never changes an existing owner's locks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationArtwork {
    Preserve,
    Import,
    Attach,
}

/// Identifies the survivor of a migration write. Only a newly created version
/// belongs to the caller for the purpose of rolling back an empty hierarchy.
#[derive(Debug, Clone, Copy)]
pub struct MigrationWrite {
    pub numbered_season: Option<SeasonNumber>,
    pub attachment: bool,
    pub version_id: i64,
    pub entity_id: i64,
    pub created: bool,
    pub preserved_locked_target: bool,
    pub artwork: MigrationArtwork,
}

impl MigrationWrite {
    pub fn preserved(version_id: i64, entity_id: i64) -> Self {
        Self {
            version_id,
            entity_id,
            numbered_season: None,
            attachment: false,
            created: false,
            preserved_locked_target: true,
            artwork: MigrationArtwork::Preserve,
        }
    }

    fn created(version_id: i64, entity_id: i64) -> Self {
        Self {
            version_id,
            entity_id,
            numbered_season: None,
            attachment: false,
            created: true,
            preserved_locked_target: false,
            artwork: MigrationArtwork::Import,
        }
    }
}

pub struct MigrationOutcome {
    pub write: MigrationWrite,
    pub post_bind_snapshot: crate::repo::scrape_tracking::ObservedScrapeIdentity,
}

pub async fn insert_migrated_item(pool: &PgPool, row: &MediaItemInsert) -> DbResult<(i64, i64)> {
    let result = row.insert_migrated_with_status(pool).await?;
    Ok((result.version_id, result.entity_id))
}

impl MediaItemInsert {
    pub async fn insert_migrated_with_status(&self, pool: &PgPool) -> DbResult<MigrationWrite> {
        Ok(self.insert_migrated_checked(pool, None, &[]).await?.write)
    }

    pub async fn insert_migrated_checked(
        &self,
        pool: &PgPool,
        number: Option<SeasonNumber>,
        credits: &[crate::repo::people::ResolvedCredit],
    ) -> DbResult<MigrationOutcome> {
        if let Some(request) = number
            && (self.item_type != "Episode"
                || self.season_id != Some(request.season_id)
                || self.series_id != Some(request.series_id)
                || self.parent_index_number != Some(request.number))
        {
            return Err(DbError::Conflict(
                "Season does not belong to episode".into(),
            ));
        }
        decode_locked_fields(&self.locked_fields)?;
        let db = orm_db(pool);
        let extracted = extract_insert_fields(self);
        let multi_episode = is_multi_episode_insert(self);
        let identities = if multi_episode {
            Vec::new()
        } else {
            user_data_key::trusted_provider_pairs_from_json(&self.provider_ids)
        };
        let bindings = if multi_episode {
            Vec::new()
        } else {
            provider_bindings::provider_pairs(&self.provider_ids)?
        };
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
            locks::lock_provider_identities(&tx, self.library_id, &self.item_type, &bindings)
                .await?;
            let season = SeasonPlan::prepare(&tx, number).await?;
            let series = series_providers(&tx, series_version(self)).await?;
            let plan = MigrationPlan::read(&tx, self, &identities, series).await?;
            lock_udk_scopes_advisory_orm(&tx, &plan.scopes).await?;
            locks::pin_library_key_share(&tx, self.library_id).await?;
            let Some(live) = plan
                .lock_and_verify(&tx, self, &identities, &season.ids)
                .await?
            else {
                tx.rollback().await.map_err(orm_err)?;
                continue;
            };
            let numbered_season = season
                .reconcile(&tx, number, live.owner.as_ref().map(|owner| owner.id))
                .await?;
            let mut write = live
                .apply(&tx, self, &extracted, &identities, credits)
                .await?;
            write.numbered_season = numbered_season;
            let post_bind_snapshot =
                crate::repo::scrape_tracking::load_observed_scrape_identity_tx(
                    &tx,
                    write.version_id,
                    write.entity_id,
                )
                .await?
                .ok_or_else(|| DbError::Conflict("Missing imported owner".into()))?;
            tx.commit().await.map_err(orm_err)?;
            return Ok(MigrationOutcome {
                write,
                post_bind_snapshot,
            });
        }
        Err(DbError::Conflict(
            "Migration identity changed repeatedly while acquiring locks".into(),
        ))
    }
}

#[derive(FromQueryResult)]
struct ProviderOwner {
    id: i64,
    series_id: Option<i64>,
    is_locked: bool,
    locked_fields: JsonValue,
    primary_version_id: Option<i64>,
    provider_ids: JsonValue,
    series_provider_ids: Option<JsonValue>,
}

struct MigrationPlan {
    owner: Option<ProviderOwner>,
    series: Option<JsonValue>,
    descendants: Vec<i64>,
    scopes: Vec<String>,
}

impl MigrationPlan {
    async fn read(
        tx: &DatabaseTransaction,
        row: &MediaItemInsert,
        identities: &[(String, String)],
        series: Option<JsonValue>,
    ) -> DbResult<Self> {
        let index_number_end =
            normalized_episode_end(&row.item_type, row.index_number, row.index_number_end);
        let effective_season_number = (row.item_type == "Season")
            .then_some(row.index_number)
            .flatten();
        let owner_id = provider_bindings::matching_provider_owner_with_season(
            tx,
            row.library_id,
            &row.item_type,
            provider_bindings::ProviderSource::Incoming {
                series_id: row.series_id,
                index_number_end,
            },
            identities,
            effective_season_number,
        )
        .await?;
        let owner = if let Some(id) = owner_id {
            let mut query = user_data_key::entity_identity_query();
            query
                .columns(
                    [
                        EntCol::Id,
                        EntCol::IsLocked,
                        EntCol::LockedFields,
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
                use crate::projections::media_item::Catalog;
                let children = Query::select()
                    .columns([EntCol::Id, EntCol::Type])
                    .column(Catalog::ProviderIds)
                    .from(Catalog::Table)
                    .and_where(Expr::col(EntCol::Id).in_subquery(
                        crate::repo::items::hierarchy::tv_descendant_ids(&[target.id]),
                    ))
                    .order_by(EntCol::Id, sea_orm::Order::Asc)
                    .take();
                for (id, kind, providers) in
                    fetch_values::<(i64, String, JsonValue)>(tx, &children).await?
                {
                    descendants.push(id);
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
        season_versions: &[i64],
    ) -> DbResult<Option<Self>> {
        let mut parents = parent_versions(row);
        let mut entities = self.descendants.clone();
        let mut versions = season_versions.to_vec();
        if let Some(owner) = &self.owner {
            parents.extend(owner.series_id);
            entities.push(owner.id);
            versions.extend(owner.primary_version_id);
        }
        locks::lock_catalog(tx, &versions, &parents, &entities, &[]).await?;
        let series = series_providers(tx, series_version(row)).await?;
        let live = Self::read(tx, row, identities, series).await?;
        Ok(self.covers(&live).then_some(live))
    }

    async fn apply(
        self,
        tx: &DatabaseTransaction,
        row: &MediaItemInsert,
        extracted: &ExtractedInsertFields,
        identities: &[(String, String)],
        credits: &[crate::repo::people::ResolvedCredit],
    ) -> DbResult<MigrationWrite> {
        if let Some(owner) = self.owner {
            return attach_to_owner(tx, row, extracted, owner, self.descendants).await;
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
            &keys,
            InsertMode::Migration(credits),
        )
        .await?;
        Ok(MigrationWrite::created(version_id, entity_id))
    }
}

async fn attach_to_owner(
    tx: &DatabaseTransaction,
    row: &MediaItemInsert,
    extracted: &ExtractedInsertFields,
    owner: ProviderOwner,
    descendants: Vec<i64>,
) -> DbResult<MigrationWrite> {
    let reuse = row.is_synthetic && matches!(row.item_type.as_str(), "Series" | "Season");
    let version_id = if reuse {
        versions::synthetic_version_id(tx, owner.id)
            .await?
            .or(owner.primary_version_id)
            .ok_or_else(|| DbError::Conflict("Migration target has no surviving version".into()))?
    } else {
        insert_singleton(tx, row, extracted, InsertMode::Migration(&[]), owner.id).await?
    };
    let fields = decode_locked_fields(&owner.locked_fields)?;
    if !owner.is_locked {
        let multi_episode = is_multi_episode_insert(row);
        let bindings_changed = !multi_episode
            && !field_locked(&fields, "ProviderIds")
            && provider_bindings::bind_canonical_provider_ids(
                tx,
                owner.id,
                row.library_id,
                &row.item_type,
                provider_bindings::provider_pairs(&row.provider_ids)?,
                false,
            )
            .await?;
        let update = MediaItemUpdate {
            index_number: row
                .index_number
                .filter(|_| !field_locked(&fields, "IndexNumber")),
            index_number_end: normalized_episode_end(
                &row.item_type,
                row.index_number,
                row.index_number_end,
            )
            .filter(|_| !field_locked(&fields, "IndexNumber")),
            parent_index_number: row
                .parent_index_number
                .filter(|_| !field_locked(&fields, "ParentIndexNumber")),
            ..Default::default()
        };
        write_current_metadata(tx, owner.id, &update, &fields, bindings_changed, &[]).await?;
        sync_locked_entities_user_data_keys_orm(
            tx,
            &[owner.id],
            &KeySyncExtra {
                repointed_descendant_ids: descendants,
                ..Default::default()
            },
            KeySyncMode::Enrich,
        )
        .await?;
    }
    Ok(MigrationWrite {
        version_id,
        entity_id: owner.id,
        numbered_season: None,
        attachment: !reuse,
        created: !reuse,
        preserved_locked_target: owner.is_locked,
        artwork: if owner.is_locked || field_locked(&fields, "Images") {
            MigrationArtwork::Preserve
        } else {
            MigrationArtwork::Attach
        },
    })
}
