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

/// A Bangumi subject ID without season coordinates (`400602`) is shared by
/// Season 0 (Specials) and Season 1, so it cannot uniquely identify a `Season`
/// entity in `media_entity_provider_ids`. Coordinate-qualified manual lookup
/// keys (`400602:0`, `400602:1`) remain distinct per season.
pub(crate) fn is_unique_binding(item_type: &str, provider: &str, external_id: &str) -> bool {
    !(item_type.eq_ignore_ascii_case("Season")
        && provider.eq_ignore_ascii_case("bangumi")
        && !external_id.contains(':'))
}

/// Older imports can carry opaque direct IDs. Coordinates are always typed,
/// and a manual identification or confirmation must use valid direct IDs too.
pub(super) fn validate_provider_bindings(
    item_type: &str,
    bindings: &[Identity],
    require_valid_direct: bool,
) -> DbResult<()> {
    for (provider, id) in bindings {
        if crate::repo::user_data_key::TRUSTED_PROVIDERS.contains(&provider.as_str())
            && (require_valid_direct || id.contains(':'))
            && crate::repo::scrape_tracking::normalize_validated_trusted_provider_id_for_type(
                item_type, provider, id,
            )
            .is_none()
        {
            return Err(crate::DbError::ValidationError(format!(
                "Invalid {provider} identifier for {item_type}"
            )));
        }
    }
    Ok(())
}

fn filter_unique_identities(item_type: &str, identities: &[Identity]) -> Vec<Identity> {
    identities
        .iter()
        .filter(|(provider, external_id)| is_unique_binding(item_type, provider, external_id))
        .cloned()
        .collect()
}

fn strip_non_unique_season_provider_ids(ids: &mut JsonValue) {
    if let Some(obj) = ids.as_object_mut() {
        obj.retain(|name, value| {
            let lower = name.trim().to_ascii_lowercase();
            if lower == "bangumiseries" {
                return false;
            }
            if lower == "bangumi" {
                return value
                    .as_str()
                    .map(str::trim)
                    .is_some_and(|id| id.contains(':'));
            }
            true
        });
    }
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
            "tmdbseries" | "tmdbseason" | "tvdbseries" | "bangumiseries" | "tmdbcollection"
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
pub(super) async fn provider_owners_with_season(
    tx: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    source: ProviderSource,
    identities: &[Identity],
    effective_season_number: Option<i32>,
) -> DbResult<Vec<Binding>> {
    let identities = filter_unique_identities(item_type, identities);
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
        .cond_where(candidates(library_id, item_type, &identities));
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
                match effective_season_number {
                    Some(number) => {
                        query.and_where(Expr::col((MediaEntities, EntCol::IndexNumber)).eq(number));
                    }
                    None => {
                        query.and_where(Expr::cust_with_exprs(
                            "$1 IS NOT DISTINCT FROM $2",
                            [
                                Expr::col((MediaEntities, EntCol::IndexNumber)),
                                Expr::col(("source", EntCol::IndexNumber)),
                            ],
                        ));
                    }
                }
                Expr::col(("source", EntCol::TvParentId))
            }
            ProviderSource::Incoming { series_id, .. } => {
                if let Some(number) = effective_season_number {
                    query.and_where(Expr::col((MediaEntities, EntCol::IndexNumber)).eq(number));
                }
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
pub(super) async fn matching_provider_owner_with_season(
    tx: &DatabaseTransaction,
    library_id: i64,
    item_type: &str,
    source: ProviderSource,
    identities: &[Identity],
    effective_season_number: Option<i32>,
) -> DbResult<Option<i64>> {
    let identities = filter_unique_identities(item_type, identities);
    let owners = provider_owners_with_season(
        tx,
        library_id,
        item_type,
        source,
        &identities,
        effective_season_number,
    )
    .await?;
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
    let filtered = filter_unique_identities(item_type, identities);
    if item_type.eq_ignore_ascii_case("Season") {
        strip_non_unique_season_provider_ids(&mut ids);
    }
    if !filtered.is_empty() {
        let claimed = Providers::find()
            .select_only()
            .column(ProviderCol::Provider)
            .filter(candidates(library_id, item_type, &filtered))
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
    let identities: Vec<_> = identities
        .into_iter()
        .filter(|(provider, external_id)| is_unique_binding(item_type, provider, external_id))
        .collect();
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
    // Filtering an ambiguous season hint is never permission to delete an
    // existing qualified binding. An explicitly empty replacement still clears.
    let replace_existing = replace_existing
        && identities
            .iter()
            .all(|(provider, id)| is_unique_binding(item_type, provider, id));
    let identities: Vec<_> = identities
        .into_iter()
        .filter(|(provider, external_id)| is_unique_binding(item_type, provider, external_id))
        .collect();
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn provider_pairs_excludes_bangumi_series_and_other_parent_hints() -> DbResult<()> {
        let ids = json!({
            "Bangumi": "400602",
            "BangumiSeries": "400602",
            "TmdbSeries": "209867",
            "TmdbSeason": "1",
            "TvdbSeries": "424536",
            "TmdbCollection": "99",
            "Tmdb": "12345"
        });
        let pairs = provider_pairs(&ids)?;
        assert_eq!(
            pairs,
            vec![
                ("bangumi".to_string(), "400602".to_string()),
                ("tmdb".to_string(), "12345".to_string()),
            ]
        );
        Ok(())
    }

    #[test]
    fn season_unique_binding_excludes_shared_bangumi_subject_id_only() -> DbResult<()> {
        let season_ids = json!({
            "Bangumi": "400602",
            "BangumiSeries": "400602",
            "Tmdb": "98765"
        });
        let pairs = provider_pairs(&season_ids)?;
        let season_unique = filter_unique_identities("Season", &pairs);
        assert_eq!(
            season_unique,
            vec![("tmdb".to_string(), "98765".to_string())]
        );

        // Coordinate-qualified Bangumi Season lookup keys stay unique per season.
        let s0_key = provider_pairs(&json!({ "Bangumi": "400602:0" }))?;
        let s1_key = provider_pairs(&json!({ "Bangumi": "400602:1" }))?;
        assert_eq!(
            filter_unique_identities("Season", &s0_key),
            vec![("bangumi".to_string(), "400602:0".to_string())]
        );
        assert_eq!(
            filter_unique_identities("Season", &s1_key),
            vec![("bangumi".to_string(), "400602:1".to_string())]
        );

        // Movie, Series, and Episode retain bare Bangumi IDs.
        for kind in ["Movie", "Series", "Episode"] {
            assert!(is_unique_binding(kind, "bangumi", "400602"));
        }

        // Unclaimed season ID stripping keeps S00 and S01 user_data_keys distinct.
        let series_ids = json!({ "Bangumi": "400602" });
        let mut s0_json = json!({ "Bangumi": "400602", "BangumiSeries": "400602" });
        let mut s1_json = json!({ "Bangumi": "400602", "BangumiSeries": "400602" });
        strip_non_unique_season_provider_ids(&mut s0_json);
        strip_non_unique_season_provider_ids(&mut s1_json);
        assert_eq!(s0_json, json!({}));
        assert_eq!(s1_json, json!({}));

        let s0_keys = crate::repo::user_data_key::derive_entity_user_data_keys(
            1,
            "Season",
            &s0_json,
            Some(&series_ids),
            None,
            Some(0),
        );
        let s1_keys = crate::repo::user_data_key::derive_entity_user_data_keys(
            2,
            "Season",
            &s1_json,
            Some(&series_ids),
            None,
            Some(1),
        );
        assert_eq!(s0_keys.canonical_key, "season:bangumi:400602:s0");
        assert_eq!(s1_keys.canonical_key, "season:bangumi:400602:s1");
        assert!(s0_keys.alias_keys.is_empty());
        assert!(s1_keys.alias_keys.is_empty());
        Ok(())
    }
}
