//! Resolve trusted provider identities in caller-supplied priority order.
//! The caller holds the advisory locks for the incoming identities.

use std::collections::HashSet;

use emby_core::error::AppResult;
use sea_orm::{
    ColumnTrait, Condition, DatabaseTransaction, EntityTrait, ExprTrait, JoinType, QueryFilter,
    QuerySelect, Set,
    sea_query::{Expr, OnConflict, Query},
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
type Binding = (i64, String, String);

/// Imports have no source entity yet, but already know the parent version.
#[derive(Clone, Copy)]
pub(super) enum ProviderSource {
    Existing(i64),
    Incoming { series_id: Option<i64> },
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
) -> AppResult<Vec<Binding>> {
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
) -> AppResult<Vec<Binding>> {
    if identities.is_empty() {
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
                Expr::col(("source", EntCol::SeriesId))
            }
            ProviderSource::Incoming { series_id } => Expr::val(series_id),
        };
        query.and_where(Expr::cust_with_exprs(
            "$1 IS NOT DISTINCT FROM $2",
            [Expr::col((MediaEntities, EntCol::SeriesId)), series_id],
        ));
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
) -> AppResult<Option<i64>> {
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
) -> AppResult<JsonValue> {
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
    ignore_conflicts: bool,
) -> AppResult<()> {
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
    let mut insert = Providers::insert_many(rows);
    if ignore_conflicts {
        insert = insert.on_conflict(OnConflict::new().do_nothing().to_owned());
    }
    insert.exec_without_returning(tx).await.map_err(orm_err)?;
    Ok(())
}

/// Read both uniqueness constraints together, then insert all accepted pairs.
#[allow(clippy::too_many_arguments)]
pub(super) async fn bind_canonical_provider_ids(
    tx: &DatabaseTransaction,
    entity_id: i64,
    library_id: i64,
    item_type: &str,
    identities: Vec<Identity>,
    provider_ids: Option<&JsonValue>,
    replace_existing: bool,
    write_bindings: bool,
) -> AppResult<Option<JsonValue>> {
    let mut result = provider_ids.cloned();
    if !write_bindings {
        return Ok(result);
    }
    if replace_existing {
        Providers::delete_many()
            .filter(ProviderCol::EntityId.eq(entity_id))
            .exec(tx)
            .await
            .map_err(orm_err)?;
    }
    if identities.is_empty() {
        return Ok(result);
    }

    let bindings = Providers::find()
        .select_only()
        .columns(BINDING_COLUMNS)
        .filter(
            Condition::any()
                .add(ProviderCol::EntityId.eq(entity_id))
                .add(candidates(library_id, item_type, &identities)),
        )
        .into_tuple::<Binding>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    let mut rejected = HashSet::new();
    let mut pending = Vec::new();
    for pair in identities {
        let owner = bindings
            .iter()
            .find(|(_, p, id)| p == &pair.0 && id == &pair.1);
        if conflicts(&bindings, entity_id, &pair) || owner.is_some_and(|row| row.0 != entity_id) {
            rejected.insert(pair.0);
        } else if owner.is_none() {
            pending.push(pair);
        }
    }
    insert_bindings(tx, entity_id, library_id, item_type, pending, true).await?;
    if let Some(ids) = result.as_mut() {
        strip_rejected(ids, &rejected);
    }
    Ok(result)
}
