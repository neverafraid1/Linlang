//! Resolve trusted provider identities in caller-supplied priority order.
//! The caller holds the advisory locks for the incoming identities.

use std::collections::HashSet;

use crate::error::DbResult;
use sea_orm::{
    ColumnTrait, Condition, DatabaseTransaction, EntityTrait, ExprTrait, JoinType, QueryFilter,
    QuerySelect, Set,
    sea_query::{Expr, Query},
};
use serde_json::Value as JsonValue;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids::{
            ActiveModel as ProviderBinding, Column as ProviderCol, Entity as Providers,
        },
    },
    orm::{col_in_scope, fetch_values, orm_err},
};

type Identity = (String, String);

/// Check the public provider map read before remote I/O. Both text and
/// artwork publishers apply this predicate after locking the same owner.
pub(in crate::repo) fn provider_snapshot_matches(expected: &JsonValue) -> Expr {
    Expr::cust_with_values(
        "COALESCE((SELECT jsonb_object_agg(emby_provider_name(b.provider), b.external_id)
         FROM media_entity_provider_ids b WHERE b.entity_id = media_entities.id), '{}'::jsonb) = $1",
        [expected.clone()],
    )
}

/// A series/season hint on an episode is not the episode's external ID.
/// Only identifiers of the item itself belong in the unique binding relation.
pub(crate) fn provider_pairs(value: &JsonValue) -> DbResult<Vec<Identity>> {
    let fields = value
        .as_object()
        .ok_or_else(|| crate::DbError::ValidationError("Expected provider IDs object".into()))?;
    let mut bindings = std::collections::BTreeMap::new();
    for (name, value) in fields {
        let provider = name.trim().to_ascii_lowercase();
        if matches!(
            provider.as_str(),
            "tmdbseries" | "tmdbseason" | "tvdbseries" | "tmdbcollection"
        ) {
            continue;
        }
        let id = value
            .as_str()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| crate::DbError::ValidationError(format!("Invalid {name} identifier")))?;
        // Use the same keys as content aliases and deferred import matching.
        // Opaque IDs belonging to other providers retain their original case.
        let external = if crate::repo::user_data_key::TRUSTED_PROVIDERS.contains(&provider.as_str())
        {
            id.to_ascii_lowercase()
        } else {
            id.to_owned()
        };
        if provider.is_empty() || bindings.insert(provider, external).is_some() {
            return Err(crate::DbError::ValidationError(
                "Empty or duplicate provider name".into(),
            ));
        }
    }
    Ok(bindings.into_iter().collect())
}
type Binding = (i64, String, String);

/// Imports have no source entity yet, but already know the parent version
/// and any normalized multi-episode end coordinate.
#[derive(Clone, Copy)]
pub(super) enum ProviderSource {
    Existing(i64),
    Incoming {
        series_id: Option<i64>,
        index_number_end: Option<i32>,
    },
}

fn candidates(library_id: i64, item_type: &str, identities: &[Identity]) -> Condition {
    let mut pairs = Condition::any();
    for (provider, external_id) in identities {
        pairs = pairs.add(
            ProviderCol::Provider
                .eq(provider.as_str())
                .and(ProviderCol::ExternalId.eq(external_id.as_str())),
        );
    }
    Condition::all()
        .add(ProviderCol::LibraryId.eq(library_id))
        .add(ProviderCol::MediaType.eq(item_type))
        .add(pairs)
}

const BINDING_COLUMNS: [ProviderCol; 3] = [
    ProviderCol::EntityId,
    ProviderCol::Provider,
    ProviderCol::ExternalId,
];

pub(super) async fn bindings_for_entities(
    tx: &DatabaseTransaction,
    ids: Vec<i64>,
) -> DbResult<Vec<Binding>> {
    Providers::find()
        .select_only()
        .columns(BINDING_COLUMNS)
        .filter(col_in_scope(ProviderCol::EntityId, ids))
        .into_tuple::<Binding>()
        .all(tx)
        .await
        .map_err(orm_err)
}

/// Only matching is scoped to the same Series. A different Series can
/// still own a library-wide binding, which prevents us from writing it.
pub(super) async fn provider_owners(
    tx: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    source: ProviderSource,
    identities: &[Identity],
) -> DbResult<Vec<Binding>> {
    if identities.is_empty() {
        return Ok(Vec::new());
    }
    if item_type == "Episode"
        && matches!(
            source,
            ProviderSource::Incoming {
                index_number_end: Some(_),
                ..
            }
        )
    {
        return Ok(Vec::new());
    }
    let mut query = Query::select();
    query
        .columns(BINDING_COLUMNS.map(|col| (Providers, col)))
        .from(Providers)
        .cond_where(candidates(library_id, item_type, identities));
    if item_type == "Season" {
        query.inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((Providers, ProviderCol::EntityId)),
        );
        let series_id = match source {
            ProviderSource::Existing(id) => {
                query.join_as(
                    JoinType::InnerJoin,
                    MediaEntities,
                    "source",
                    Expr::col(("source", EntCol::Id)).eq(id),
                );
                Expr::col(("source", EntCol::TvParentId))
            }
            ProviderSource::Incoming { series_id, .. } => {
                use crate::entities::media_versions as v;
                let parent = Query::select()
                    .column(v::Column::EntityId)
                    .from(v::Entity)
                    .and_where(v::Column::Id.eq(series_id))
                    .take();
                Expr::SubQuery(None, Box::new(parent.into()))
            }
        };
        query.and_where(Expr::cust_with_exprs(
            "$1 IS NOT DISTINCT FROM $2",
            [Expr::col((MediaEntities, EntCol::TvParentId)), series_id],
        ));
    } else if item_type == "Episode" {
        query.inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((Providers, ProviderCol::EntityId)),
        );
        match source {
            ProviderSource::Existing(id) => {
                query.join_as(
                    JoinType::InnerJoin,
                    MediaEntities,
                    "source",
                    Expr::col(("source", EntCol::Id)).eq(id),
                );
                query
                    .and_where(Expr::col(("source", EntCol::IndexNumberEnd)).is_null())
                    .and_where(Expr::cust_with_exprs(
                        "$1 IS NOT DISTINCT FROM $2",
                        [
                            Expr::col((MediaEntities, EntCol::IndexNumberEnd)),
                            Expr::col(("source", EntCol::IndexNumberEnd)),
                        ],
                    ));
            }
            ProviderSource::Incoming {
                index_number_end: None,
                ..
            } => {
                query.and_where(Expr::col((MediaEntities, EntCol::IndexNumberEnd)).is_null());
            }
            ProviderSource::Incoming {
                index_number_end: Some(_),
                ..
            } => unreachable!("multi-episode incoming returns early above"),
        }
    }
    fetch_values(tx, &query).await
}

fn conflicts(bindings: &[Binding], entity_id: i64, (provider, external_id): &Identity) -> bool {
    bindings
        .iter()
        .any(|(owner, p, id)| *owner == entity_id && p == provider && id != external_id)
}

/// A weaker match cannot override a disagreement on a stronger provider.
pub(super) async fn matching_provider_owner(
    tx: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    source: ProviderSource,
    identities: &[Identity],
) -> DbResult<Option<i64>> {
    let owners = provider_owners(tx, library_id, item_type, source, identities).await?;
    if owners.is_empty() {
        return Ok(None);
    }
    let ids = owners.iter().map(|row| row.0).collect();
    let bindings = bindings_for_entities(tx, ids).await?;
    for (index, (provider, external_id)) in identities.iter().enumerate() {
        if let Some(&(owner, _, _)) = owners
            .iter()
            .find(|(_, p, id)| p == provider && id == external_id)
            && !identities[..=index]
                .iter()
                .any(|pair| conflicts(&bindings, owner, pair))
        {
            return Ok(Some(owner));
        }
    }
    Ok(None)
}

fn strip_rejected(ids: &mut JsonValue, rejected: &HashSet<String>) {
    if let Some(ids) = ids.as_object_mut() {
        ids.retain(|name, _| !rejected.contains(&name.to_ascii_lowercase()));
    }
}

/// A fresh import must exclude even incompatible owners before deriving keys.
pub(super) async fn unclaimed_provider_ids(
    tx: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    identities: &[Identity],
    mut ids: JsonValue,
) -> DbResult<JsonValue> {
    if !identities.is_empty() {
        let claimed = Providers::find()
            .select_only()
            .column(ProviderCol::Provider)
            .filter(candidates(library_id, item_type, identities))
            .into_tuple::<String>()
            .all(tx)
            .await
            .map_err(orm_err)?;
        strip_rejected(&mut ids, &claimed.into_iter().collect());
    }
    Ok(ids)
}

pub(super) async fn insert_bindings(
    tx: &DatabaseTransaction,
    entity_id: i64,
    library_id: i64,
    item_type: &str,
    identities: Vec<Identity>,
) -> DbResult<()> {
    if identities.is_empty() {
        return Ok(());
    }
    let rows = identities
        .into_iter()
        .map(|(provider, external_id)| ProviderBinding {
            entity_id: Set(entity_id),
            library_id: Set(library_id),
            media_type: Set(item_type.to_owned()),
            provider: Set(provider),
            external_id: Set(external_id),
        });
    Providers::insert_many(rows)
        .exec_without_returning(tx)
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// Read both uniqueness constraints together, then insert all accepted pairs.
pub(super) async fn bind_canonical_provider_ids(
    tx: &DatabaseTransaction,
    entity_id: i64,
    library_id: i64,
    item_type: &str,
    identities: Vec<Identity>,
    replace_existing: bool,
) -> DbResult<bool> {
    if identities.is_empty() && !replace_existing {
        return Ok(false);
    }
    let mut scope = Condition::any().add(ProviderCol::EntityId.eq(entity_id));
    if !identities.is_empty() {
        scope = scope.add(candidates(library_id, item_type, &identities));
    }
    let mut bindings = Providers::find()
        .select_only()
        .columns(BINDING_COLUMNS)
        .filter(scope)
        .into_tuple::<Binding>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    let mut removed = Vec::new();
    if replace_existing {
        bindings.retain(|(owner, provider, external_id)| {
            let keep = *owner != entity_id
                || identities
                    .iter()
                    .any(|(p, id)| p == provider && id == external_id);
            if !keep {
                removed.push(provider.clone());
            }
            keep
        });
    }
    let changed = !removed.is_empty();
    if changed {
        Providers::delete_many()
            .filter(ProviderCol::EntityId.eq(entity_id))
            .filter(ProviderCol::Provider.is_in(removed))
            .exec(tx)
            .await
            .map_err(orm_err)?;
    }
    let pending: Vec<_> = identities
        .into_iter()
        .filter(|pair| {
            !conflicts(&bindings, entity_id, pair)
                && !bindings
                    .iter()
                    .any(|(_, p, id)| p == &pair.0 && id == &pair.1)
        })
        .collect();
    // The same advisory locks protect the owner check and the insert. A unique
    // violation here means the caller did not hold the full binding scope.
    let changed = changed || !pending.is_empty();
    insert_bindings(tx, entity_id, library_id, item_type, pending).await?;
    Ok(changed)
}
