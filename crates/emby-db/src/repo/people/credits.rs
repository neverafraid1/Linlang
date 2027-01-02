//! A title owns its ordered credits. Profiles and provider identities may be
//! shared across titles, but a display name is never an identity.

use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    ExprTrait, Order, QueryFilter, QueryOrder, QuerySelect, Set, Statement, TransactionTrait,
    sea_query::{Expr, LockType, Query, SelectStatement},
};
use serde_json::Value;
use sqlx::PgPool;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use uuid::Uuid;

use super::{PersonRow, PersonStub, person_rows, person_search_text};
use crate::{
    DbError, DbResult,
    entities::{
        media_versions as versions, people, person_credits as credits,
        person_provider_ids as bindings,
    },
    orm::{col_eq_any, fetch_values, orm_db, orm_err},
};

type ProviderId = (String, String);

pub(super) fn normalize_provider_pair(
    provider: &str,
    external_id: &str,
) -> Option<(String, String)> {
    let mut name = provider.trim().to_ascii_lowercase();
    if name.is_empty() || name == "official website" {
        return None;
    }
    if name == "tvdbperson" {
        name = "tvdb".into();
    }
    let trimmed = external_id.trim();
    if trimmed.is_empty() {
        return None;
    }
    let id = if name == "imdb" {
        trimmed.to_ascii_lowercase()
    } else {
        trimmed.to_owned()
    };
    Some((name, id))
}

/// Infer an implicit primary lookup identity when a caller omits an explicit
/// lookup pair (for example, `identity_key = "tmdb-person-42"` paired with
/// `provider_ids["Tmdb"] = "42"`).
pub(super) fn inferred_primary_lookup(
    identity_key: &str,
    providers: &BTreeMap<String, String>,
) -> Option<(String, String)> {
    for (prefix, provider) in [
        ("tmdb-person-", "tmdb"),
        ("tvdb-person-", "tvdb"),
        ("bangumi-person-", "bangumi"),
    ] {
        if let Some(id) = identity_key.strip_prefix(prefix) {
            let trimmed = id.trim();
            if !trimmed.is_empty() && providers.get(provider).is_some_and(|v| v == trimmed) {
                return Some((provider.to_owned(), trimmed.to_owned()));
            }
        }
    }
    None
}

pub(super) fn provider_ids(ids: &Value) -> DbResult<BTreeMap<String, String>> {
    let fields = ids
        .as_object()
        .ok_or_else(|| DbError::ValidationError("Invalid person provider IDs".into()))?;
    let mut result = BTreeMap::new();
    for (raw_name, value) in fields {
        let trimmed_name = raw_name.trim();
        // Official homepage URLs belong strictly in `external_urls`, never as
        // globally unique person identities in `person_provider_ids`.
        if trimmed_name.eq_ignore_ascii_case("official website") {
            continue;
        }
        let raw_id = value.as_str().ok_or_else(|| {
            DbError::ValidationError(format!(
                "Invalid {} person ID",
                trimmed_name.to_ascii_lowercase()
            ))
        })?;
        let (name, id) = normalize_provider_pair(trimmed_name, raw_id).ok_or_else(|| {
            if trimmed_name.is_empty() {
                DbError::ValidationError("Invalid or conflicting person provider".into())
            } else {
                DbError::ValidationError(format!(
                    "Invalid {} person ID",
                    trimmed_name.to_ascii_lowercase()
                ))
            }
        })?;
        if result
            .insert(name, id.clone())
            .is_some_and(|previous| previous != id)
        {
            return Err(DbError::ValidationError(
                "Invalid or conflicting person provider".into(),
            ));
        }
    }
    Ok(result)
}

#[derive(Default)]
struct Profile {
    name: String,
    image_url: Option<String>,
    providers: BTreeMap<String, String>,
}

impl Profile {
    fn include(
        &mut self,
        name: &str,
        image_url: Option<&str>,
        providers: BTreeMap<String, String>,
    ) -> DbResult<()> {
        if self.name.is_empty() {
            self.name = name.trim().to_owned();
        }
        if self.image_url.is_none() {
            self.image_url = image_url.map(str::to_owned);
        }
        for (provider, id) in providers {
            if self
                .providers
                .insert(provider.clone(), id.clone())
                .is_some_and(|prev| prev != id)
            {
                return Err(DbError::Conflict(format!(
                    "Conflicting person IDs for {provider}"
                )));
            }
        }
        Ok(())
    }
}

async fn lock_identity_names(tx: &DatabaseTransaction, locks: Vec<String>) -> DbResult<()> {
    if locks.is_empty() {
        return Ok(());
    }
    // arch-guard: allow-raw-sql(PostgreSQL sorted transaction advisory locks over a batch of UNNESTed person identities)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT pg_advisory_xact_lock(k) FROM (
            SELECT DISTINCT hashtextextended(name, 0) k FROM unnest($1::text[]) names(name) ORDER BY k
         ) locks",
        [locks.into()],
    );
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    Ok(())
}

// Lock even currently unbound keys. Two concurrent scrapes can introduce
// different local keys for the same external person. Acquire the entire batch
// in a deterministic order before deciding which key will own the profile.
async fn lock_identities(
    tx: &DatabaseTransaction,
    profiles: &BTreeMap<String, Profile>,
) -> DbResult<()> {
    let mut locks = Vec::new();
    for (key, profile) in profiles {
        locks.push(format!("person:key:{key}"));
        for (provider, id) in &profile.providers {
            locks.push(format!("person:provider:{provider}:{id}"));
        }
    }
    lock_identity_names(tx, locks).await
}

/// Acquire the same sorted advisory lock set as [`lock_identities`] strictly
/// BEFORE mutating `people` during metadata enrichment to prevent AB-BA deadlocks.
pub(super) async fn lock_person_identities(
    tx: &DatabaseTransaction,
    identity_key: &str,
    providers: &BTreeMap<String, String>,
    primary_lookup: Option<&ProviderId>,
) -> DbResult<()> {
    let mut locks = Vec::with_capacity(1 + providers.len() + usize::from(primary_lookup.is_some()));
    locks.push(format!("person:key:{identity_key}"));
    for (provider, id) in providers {
        locks.push(format!("person:provider:{provider}:{id}"));
    }
    if let Some((provider, id)) = primary_lookup {
        locks.push(format!("person:provider:{provider}:{id}"));
    }
    lock_identity_names(tx, locks).await
}

async fn canonical_keys(
    tx: &DatabaseTransaction,
    profiles: &BTreeMap<String, Profile>,
) -> DbResult<BTreeMap<String, String>> {
    let keys = profiles.keys().cloned().collect::<Vec<_>>();
    let (providers, external): (Vec<String>, Vec<String>) = profiles
        .values()
        .flat_map(|profile| &profile.providers)
        .map(|(provider, external_id)| (provider.clone(), external_id.clone()))
        .unzip();
    if providers.is_empty() {
        return Ok(keys.into_iter().map(|key| (key.clone(), key)).collect());
    }
    // arch-guard: allow-raw-sql(PostgreSQL parallel UNNEST probes the composite person provider key in a single batch)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT p.identity_key, b.provider, b.external_id FROM people p
          LEFT JOIN person_provider_ids b ON b.person_id = p.id
          WHERE p.id IN (
              SELECT id FROM people WHERE identity_key = ANY($1)
              UNION ALL
              SELECT person_id FROM person_provider_ids
               JOIN unnest($2::text[], $3::text[]) AS input(provider, external_id)
               USING (provider, external_id))",
        [keys.into(), providers.into(), external.into()],
    );
    let mut known = BTreeSet::new();
    let mut owners = HashMap::<(Cow<'_, str>, Cow<'_, str>), String>::new();
    for row in tx.query_all_raw(stmt).await.map_err(orm_err)? {
        let (key, provider, id): (String, Option<String>, Option<String>) =
            row.try_get_many_by_index().map_err(orm_err)?;
        if let (Some(provider), Some(id)) = (provider, id) {
            owners.insert((Cow::Owned(provider), Cow::Owned(id)), key.clone());
        }
        known.insert(key);
    }
    let mut resolved = BTreeMap::new();
    for (key, profile) in profiles {
        let mut owner = known.get(key).cloned();
        for (provider, id) in &profile.providers {
            if let Some(found) =
                owners.get(&(Cow::Borrowed(provider.as_str()), Cow::Borrowed(id.as_str())))
            {
                if owner.as_ref().is_some_and(|old| old != found) {
                    return Err(DbError::Conflict(
                        "Provider IDs refer to different people".into(),
                    ));
                }
                owner = Some(found.clone());
            }
        }
        let owner = owner.unwrap_or_else(|| key.clone());
        for (provider, id) in &profile.providers {
            owners.insert(
                (Cow::Borrowed(provider.as_str()), Cow::Borrowed(id.as_str())),
                owner.clone(),
            );
        }
        resolved.insert(key.clone(), owner);
    }
    Ok(resolved)
}

// The owning profile row is locked by the caller. Never silently transfer
// a provider key, including when another transaction has just claimed it.
async fn insert_bindings(
    tx: &DatabaseTransaction,
    desired: BTreeMap<(i64, String), String>,
) -> DbResult<()> {
    if desired.is_empty() {
        return Ok(());
    }
    let ids = desired.keys().map(|(id, _)| *id).collect::<BTreeSet<_>>();
    let mut missing = desired;
    let existing = bindings::Entity::find()
        .filter(col_eq_any(
            bindings::Column::PersonId,
            ids.into_iter().collect::<Vec<_>>(),
        ))
        .all(tx)
        .await
        .map_err(orm_err)?;
    for binding in existing {
        if let Some(id) = missing.remove(&(binding.person_id, binding.provider))
            && id != binding.external_id
        {
            return Err(DbError::Conflict(
                "Person already has a different provider ID".into(),
            ));
        }
    }
    let models = missing
        .into_iter()
        .map(
            |((person_id, provider), external_id)| bindings::ActiveModel {
                person_id: Set(person_id),
                provider: Set(provider),
                external_id: Set(external_id),
            },
        )
        .collect::<Vec<_>>();
    for chunk in models.chunks(1000) {
        bindings::Entity::insert_many(chunk.iter().cloned())
            .exec_without_returning(tx)
            .await
            .map_err(orm_err)?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct BindingConflict {
    pub(super) provider: String,
    pub(super) external_id: String,
    pub(super) owner_person_id: Option<i64>,
    pub(super) existing_external_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RefreshBindingPlan {
    pub(super) to_insert: Vec<ProviderId>,
    pub(super) skipped_conflicts: Vec<BindingConflict>,
}

pub(super) fn classify_refresh_bindings(
    target_person_id: i64,
    providers: &BTreeMap<String, String>,
    primary_lookup: Option<&ProviderId>,
    target_existing: &HashMap<String, String>,
    pair_owners: &HashMap<ProviderId, i64>,
) -> Result<RefreshBindingPlan, BindingConflict> {
    if let Some((primary_provider, primary_id)) = primary_lookup {
        if let Some(&owner_id) = pair_owners.get(&(primary_provider.clone(), primary_id.clone()))
            && owner_id != target_person_id
        {
            return Err(BindingConflict {
                provider: primary_provider.clone(),
                external_id: primary_id.clone(),
                owner_person_id: Some(owner_id),
                existing_external_id: None,
            });
        }
        if let Some(existing_id) = target_existing.get(primary_provider)
            && existing_id != primary_id
        {
            return Err(BindingConflict {
                provider: primary_provider.clone(),
                external_id: primary_id.clone(),
                owner_person_id: Some(target_person_id),
                existing_external_id: Some(existing_id.clone()),
            });
        }
    }

    let mut to_insert = Vec::new();
    let mut skipped_conflicts = Vec::new();
    for (provider, external_id) in providers {
        if target_existing
            .get(provider)
            .is_some_and(|existing| existing == external_id)
        {
            continue;
        }
        if let Some(&owner_id) = pair_owners.get(&(provider.clone(), external_id.clone()))
            && owner_id != target_person_id
        {
            skipped_conflicts.push(BindingConflict {
                provider: provider.clone(),
                external_id: external_id.clone(),
                owner_person_id: Some(owner_id),
                existing_external_id: None,
            });
            continue;
        }
        if let Some(existing_id) = target_existing.get(provider) {
            skipped_conflicts.push(BindingConflict {
                provider: provider.clone(),
                external_id: external_id.clone(),
                owner_person_id: Some(target_person_id),
                existing_external_id: Some(existing_id.clone()),
            });
            continue;
        }
        to_insert.push((provider.clone(), external_id.clone()));
    }
    Ok(RefreshBindingPlan {
        to_insert,
        skipped_conflicts,
    })
}

/// Verify under the held identity advisory locks that `primary` does not
/// already belong to a different person (and does not contradict this person's
/// own binding for the same provider) before writing biography/portrait edits.
pub(super) async fn primary_identity_available(
    tx: &DatabaseTransaction,
    key: &str,
    expected_person_id: Option<i64>,
    primary: &ProviderId,
) -> DbResult<bool> {
    let mut query = people::Entity::find()
        .select_only()
        .column(people::Column::Id)
        .filter(people::Column::IdentityKey.eq(key));
    if let Some(pid) = expected_person_id {
        query = query.filter(people::Column::Id.eq(pid));
    }
    let Some(target_id) = query.into_tuple::<i64>().one(tx).await.map_err(orm_err)? else {
        return Ok(true);
    };
    let existing = bindings::Entity::find()
        .filter(
            Condition::any()
                .add(
                    bindings::Column::Provider
                        .eq(primary.0.as_str())
                        .and(bindings::Column::ExternalId.eq(primary.1.as_str())),
                )
                .add(
                    bindings::Column::PersonId
                        .eq(target_id)
                        .and(bindings::Column::Provider.eq(primary.0.as_str())),
                ),
        )
        .all(tx)
        .await
        .map_err(orm_err)?;
    for row in existing {
        if row.provider == primary.0 && row.external_id == primary.1 && row.person_id != target_id {
            tracing::warn!(
                identity_key = key,
                person_id = target_id,
                owner_person_id = row.person_id,
                provider = %primary.0,
                external_id = %primary.1,
                "Aborting person metadata refresh because primary identity belongs to another person"
            );
            return Ok(false);
        }
        if row.person_id == target_id && row.provider == primary.0 && row.external_id != primary.1 {
            tracing::warn!(
                identity_key = key,
                person_id = target_id,
                provider = %primary.0,
                expected_external_id = %primary.1,
                existing_external_id = %row.external_id,
                "Aborting person metadata refresh because person already owns a different primary identity"
            );
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) async fn add_provider_ids_checked(
    tx: &DatabaseTransaction,
    key: &str,
    providers: &BTreeMap<String, String>,
    primary_lookup: Option<&ProviderId>,
) -> DbResult<()> {
    if providers.is_empty() {
        return Ok(());
    }
    let id = people::Entity::find()
        .select_only()
        .column(people::Column::Id)
        .filter(people::Column::IdentityKey.eq(key))
        .into_tuple::<i64>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| DbError::NotFound("Person".into()))?;
    let mut scope = Condition::any().add(bindings::Column::PersonId.eq(id));
    for (provider, external_id) in providers
        .iter()
        .map(|(p, id)| (p.as_str(), id.as_str()))
        .chain(primary_lookup.map(|(p, id)| (p.as_str(), id.as_str())))
    {
        scope = scope.add(
            bindings::Column::Provider
                .eq(provider)
                .and(bindings::Column::ExternalId.eq(external_id)),
        );
    }
    let existing = bindings::Entity::find()
        .filter(scope)
        .all(tx)
        .await
        .map_err(orm_err)?;
    let mut target_existing = HashMap::new();
    let mut pair_owners = HashMap::new();
    for binding in existing {
        if binding.person_id == id {
            target_existing.insert(binding.provider.clone(), binding.external_id.clone());
        }
        pair_owners.insert((binding.provider, binding.external_id), binding.person_id);
    }
    let plan = match classify_refresh_bindings(
        id,
        providers,
        primary_lookup,
        &target_existing,
        &pair_owners,
    ) {
        Ok(plan) => plan,
        Err(conflict) => {
            tracing::warn!(
                identity_key = key,
                person_id = id,
                owner_person_id = conflict.owner_person_id,
                provider = %conflict.provider,
                external_id = %conflict.external_id,
                existing_external_id = conflict.existing_external_id.as_deref(),
                "Aborting person provider binding because primary identity conflicts"
            );
            return Err(DbError::Conflict(format!(
                "Primary person identity {}:{} conflicts with an existing binding",
                conflict.provider, conflict.external_id
            )));
        }
    };
    for conflict in &plan.skipped_conflicts {
        tracing::warn!(
            identity_key = key,
            person_id = id,
            owner_person_id = conflict.owner_person_id,
            provider = %conflict.provider,
            external_id = %conflict.external_id,
            existing_external_id = conflict.existing_external_id.as_deref(),
            "Skipping conflicting supplementary person provider binding"
        );
    }
    if plan.to_insert.is_empty() {
        return Ok(());
    }
    let models = plan
        .to_insert
        .into_iter()
        .map(|(provider, external_id)| bindings::ActiveModel {
            person_id: Set(id),
            provider: Set(provider),
            external_id: Set(external_id),
        })
        .collect::<Vec<_>>();
    for chunk in models.chunks(1000) {
        bindings::Entity::insert_many(chunk.iter().cloned())
            .exec_without_returning(tx)
            .await
            .map_err(orm_err)?;
    }
    Ok(())
}

/// Map each incoming key to the canonical profile and public ID. The common
/// path uses a fixed number of queries for the entire cast.
async fn resolve_stubs(
    tx: &DatabaseTransaction,
    stubs: &[PersonStub],
) -> DbResult<BTreeMap<String, (String, i64)>> {
    if stubs.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut profiles = BTreeMap::<String, Profile>::new();
    for stub in stubs {
        if stub.identity_key.trim().is_empty() {
            return Err(DbError::ValidationError("Blank person identity".into()));
        }
        profiles
            .entry(stub.identity_key.clone())
            .or_default()
            .include(
                &stub.name,
                stub.image_url.as_deref(),
                provider_ids(&stub.provider_ids)?,
            )?;
    }
    lock_identities(tx, &profiles).await?;
    let resolved = canonical_keys(tx, &profiles).await?;
    let mut canonical = BTreeMap::<String, Profile>::new();
    for (key, profile) in profiles {
        canonical
            .entry(resolved[&key].clone())
            .or_default()
            .include(
                &profile.name,
                profile.image_url.as_deref(),
                profile.providers,
            )?;
    }
    let mut rows = Vec::with_capacity(canonical.len());
    for (key, profile) in &canonical {
        if profile.name.is_empty() {
            return Err(DbError::ValidationError("Blank person name".into()));
        }
        rows.push(serde_json::json!({
            "key":key,"name":profile.name,"url":profile.image_url,"search":person_search_text(&profile.name)
        }));
    }
    // arch-guard: allow-raw-sql(PostgreSQL ordered UNNEST upsert fills only missing profile fields and avoids no-op updates)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "INSERT INTO people (identity_key,name,image_url,search_text)
         SELECT stub->>'key',stub->>'name',stub->>'url',stub->>'search'
         FROM unnest($1::jsonb[]) WITH ORDINALITY AS input(stub,ord) ORDER BY ord
         ON CONFLICT (identity_key) DO UPDATE SET
           image_url = COALESCE(people.image_url,excluded.image_url),
           search_text = CASE WHEN people.search_text = '' AND people.name=excluded.name
                              THEN excluded.search_text ELSE people.search_text END,
           date_modified=now()
         WHERE (people.image_url IS NULL AND excluded.image_url IS NOT NULL)
            OR (people.search_text='' AND people.name=excluded.name)",
        [rows.into()],
    );
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    let ids = lock_canonical_people_query(canonical.keys().cloned().collect())
        .into_tuple::<(String, i64)>()
        .all(tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .collect::<HashMap<_, _>>();
    if ids.len() != canonical.len() {
        return Err(DbError::InternalError("Incomplete person upsert".into()));
    }
    let mut desired = BTreeMap::new();
    for (key, profile) in canonical {
        for (provider, external_id) in profile.providers {
            desired.insert((ids[&key], provider), external_id);
        }
    }
    insert_bindings(tx, desired).await?;
    Ok(resolved
        .into_iter()
        .map(|(input, owner)| {
            let id = ids[&owner];
            (input, (owner, id))
        })
        .collect())
}

async fn resolve_import_stubs(
    pool: &PgPool,
    stubs: &[PersonStub],
) -> DbResult<BTreeMap<String, String>> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let resolved = resolve_stubs(&tx, stubs).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(resolved
        .into_iter()
        .map(|(key, (owner, _))| (key, owner))
        .collect())
}

pub async fn upsert_person_stubs_keys(
    pool: &PgPool,
    stubs: &[PersonStub],
) -> DbResult<Vec<String>> {
    Ok(resolve_import_stubs(pool, stubs)
        .await?
        .into_values()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect())
}

pub async fn upsert_stubs(pool: &PgPool, stubs: &[PersonStub]) -> DbResult<Vec<PersonRow>> {
    let keys = upsert_person_stubs_keys(pool, stubs).await?;
    load_profiles(pool, keys).await
}

pub async fn upsert_import_stubs(
    pool: &PgPool,
    stubs: &mut [PersonStub],
) -> DbResult<Vec<PersonRow>> {
    let resolved = resolve_import_stubs(pool, stubs).await?;
    for stub in stubs {
        stub.identity_key = resolved[&stub.identity_key].clone();
    }
    load_profiles(pool, resolved.into_values().collect()).await
}

async fn load_profiles(pool: &PgPool, keys: Vec<String>) -> DbResult<Vec<PersonRow>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let select = Query::select()
        .from_as("person_profiles", "person")
        .and_where(Expr::col(("person", people::Column::IdentityKey)).is_in(keys))
        .take();
    person_rows(&orm_db(pool), select, None).await
}

pub async fn tmdb_keys_for_version(
    pool: &PgPool,
    version_id: i64,
) -> DbResult<HashMap<String, String>> {
    let query = Query::select()
        .column((bindings::Entity, bindings::Column::ExternalId))
        .column((people::Entity, people::Column::IdentityKey))
        .from(versions::Entity)
        .inner_join(
            credits::Entity,
            Expr::col((credits::Entity, credits::Column::EntityId))
                .equals((versions::Entity, versions::Column::EntityId)),
        )
        .inner_join(
            people::Entity,
            Expr::col((people::Entity, people::Column::Id))
                .equals((credits::Entity, credits::Column::PersonId)),
        )
        .inner_join(
            bindings::Entity,
            Expr::col((bindings::Entity, bindings::Column::PersonId))
                .equals((people::Entity, people::Column::Id)),
        )
        .and_where(bindings::Column::Provider.eq("tmdb"))
        .and_where(versions::Column::Id.eq(version_id))
        .take();
    Ok(fetch_values(&orm_db(pool), &query)
        .await?
        .into_iter()
        .collect())
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Credit {
    name: String,
    id: Option<String>,
    #[serde(rename = "Type")]
    kind: Option<String>,
    role: Option<String>,
    sort_order: Option<i32>,
    provider_ids: Option<Value>,
    image_url: Option<String>,
    #[serde(flatten)]
    extra: serde_json::Map<String, Value>,
}

#[derive(Debug)]
pub struct ResolvedCredit {
    pub person_id: i64,
    pub identity_key: String,
}

fn lock_canonical_people_query(keys: Vec<String>) -> sea_orm::Select<people::Entity> {
    people::Entity::find()
        .select_only()
        .columns([people::Column::IdentityKey, people::Column::Id])
        .filter(col_eq_any(people::Column::IdentityKey, keys))
        .order_by(people::Column::IdentityKey, Order::Asc)
        .lock(LockType::NoKeyUpdate)
}

fn pin_resolved_query(ids: Vec<i64>) -> SelectStatement {
    Query::select()
        .columns([people::Column::IdentityKey, people::Column::Id])
        .from(people::Entity)
        .and_where(col_eq_any(people::Column::Id, ids))
        .order_by(people::Column::IdentityKey, Order::Asc)
        .lock(LockType::KeyShare)
        .take()
}

async fn pin_resolved(
    tx: &DatabaseTransaction,
    known: &[ResolvedCredit],
) -> DbResult<BTreeMap<String, i64>> {
    if known.is_empty() {
        return Ok(BTreeMap::new());
    }
    let ids: Vec<_> = known.iter().map(|p| p.person_id).collect();
    let query = pin_resolved_query(ids);
    let live: BTreeMap<_, _> = fetch_values::<(String, i64)>(tx, &query)
        .await?
        .into_iter()
        .collect();
    if known
        .iter()
        .any(|p| live.get(&p.identity_key) != Some(&p.person_id))
    {
        return Err(DbError::Conflict(
            "Resolved person changed during import".into(),
        ));
    }
    Ok(live)
}

#[derive(Hash, Eq, PartialEq)]
struct LocalCredit {
    kind: String,
    name: String,
    role: String,
    image_url: String,
}

impl LocalCredit {
    fn new(kind: &str, name: &str, role: &str, image_url: Option<&str>) -> Self {
        let normalized = |s: &str| {
            s.split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .to_lowercase()
        };
        Self {
            name: normalized(name),
            kind: normalized(kind),
            role: normalized(role),
            image_url: image_url.unwrap_or_default().trim().to_owned(),
        }
    }

    fn incoming(credit: &Credit) -> Option<Self> {
        // Explicit identities from edits and migration must remain authoritative.
        if credit.id.as_deref().is_some_and(|id| !id.trim().is_empty())
            || credit
                .provider_ids
                .as_ref()
                .is_some_and(|ids| ids.as_object().is_none_or(|map| !map.is_empty()))
            || credit.name.trim().is_empty()
        {
            return None;
        }
        Some(Self::new(
            credit.kind.as_deref().unwrap_or("Actor"),
            &credit.name,
            credit.role.as_deref().unwrap_or_default(),
            credit.image_url.as_deref(),
        ))
    }
}

/// Neither position nor sort order is an identity. Require one candidate on
/// each side, so two indistinguishable credits cannot inherit each other's ID.
fn unique_credits<T>(
    entries: impl IntoIterator<Item = (LocalCredit, T)>,
) -> HashMap<LocalCredit, T> {
    let mut unique = HashMap::new();
    let mut ambiguous = std::collections::HashSet::new();
    for (key, value) in entries {
        if ambiguous.contains(&key) {
            continue;
        }
        if unique.remove(&key).is_some() {
            ambiguous.insert(key);
        } else {
            unique.insert(key, value);
        }
    }
    unique
}

async fn reuse_local_credits(
    tx: &DatabaseTransaction,
    entity_id: i64,
    incoming: &mut [Credit],
) -> DbResult<()> {
    let candidates = unique_credits(
        incoming
            .iter()
            .enumerate()
            .filter_map(|(index, credit)| LocalCredit::incoming(credit).map(|key| (key, index))),
    );
    if candidates.is_empty() {
        return Ok(());
    }
    let query = Query::select()
        .column((credits::Entity, credits::Column::PersonType))
        .column((credits::Entity, credits::Column::CreditedName))
        .column((credits::Entity, credits::Column::Role))
        .column((people::Entity, people::Column::ImageUrl))
        .column((people::Entity, people::Column::IdentityKey))
        .from(credits::Entity)
        .inner_join(
            people::Entity,
            Expr::col((people::Entity, people::Column::Id))
                .equals((credits::Entity, credits::Column::PersonId)),
        )
        .left_join(
            bindings::Entity,
            Expr::col((bindings::Entity, bindings::Column::PersonId))
                .equals((people::Entity, people::Column::Id)),
        )
        .and_where(credits::Column::EntityId.eq(entity_id))
        .and_where(bindings::Column::PersonId.is_null())
        .take();
    let existing =
        fetch_values::<(String, String, String, Option<String>, String)>(tx, &query).await?;
    let previous = existing.into_iter().map(|(kind, name, role, url, key)| {
        (LocalCredit::new(&kind, &name, &role, url.as_deref()), key)
    });
    assign_local_identities(incoming, &candidates, previous);
    Ok(())
}

fn assign_local_identities(
    incoming: &mut [Credit],
    candidates: &HashMap<LocalCredit, usize>,
    previous: impl IntoIterator<Item = (LocalCredit, String)>,
) {
    for (key, identity) in unique_credits(previous) {
        if let Some(&index) = candidates.get(&key) {
            incoming[index].id = Some(identity);
        }
    }
}

pub(crate) async fn replace_credits(
    tx: &DatabaseTransaction,
    entity_id: i64,
    value: &Value,
    known: &[ResolvedCredit],
) -> DbResult<bool> {
    let mut credits: Vec<Credit> = serde::Deserialize::deserialize(value)
        .map_err(|err| DbError::ValidationError(format!("Invalid credits: {err}")))?;
    reuse_local_credits(tx, entity_id, &mut credits).await?;
    let trusted: BTreeSet<_> = known.iter().map(|p| p.identity_key.as_str()).collect();
    let keys: Vec<_> = credits
        .iter()
        .map(|credit| {
            credit
                .id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| Uuid::new_v4().to_string())
        })
        .collect();
    let stubs: Vec<_> = credits
        .iter()
        .zip(&keys)
        .filter(|(_, key)| !trusted.contains(key.as_str()))
        .map(|(credit, key)| PersonStub {
            identity_key: key.clone(),
            name: credit.name.clone(),
            provider_ids: credit
                .provider_ids
                .clone()
                .unwrap_or_else(|| serde_json::json!({})),
            image_url: credit.image_url.clone(),
        })
        .collect();
    let resolved = resolve_stubs(tx, &stubs).await?;
    let pinned = pin_resolved(tx, known).await?;
    let mut models = Vec::with_capacity(credits.len());
    for (index, (mut credit, key)) in credits.into_iter().zip(keys).enumerate() {
        let person_id = pinned
            .get(&key)
            .copied()
            .or_else(|| resolved.get(&key).map(|p| p.1))
            .ok_or_else(|| DbError::Conflict("Missing resolved credit".into()))?;
        let ordinal =
            i32::try_from(index).map_err(|_| DbError::ValidationError("Cast too large".into()))?;
        credit.extra.remove("PrimaryImageTag");
        credit.extra.remove("PublicId");
        models.push(serde_json::json!({
            "ordinal": ordinal,
            "person_id": person_id,
            "credited_name": credit.name.trim(),
            "person_type": credit.kind.as_deref().unwrap_or("Actor"),
            "role": credit.role.unwrap_or_default(),
            "sort_order": credit.sort_order.unwrap_or(ordinal),
            "extra_data": credit.extra,
        }));
    }
    // An ordinal identifies one credit, not a person. A person can have
    // multiple roles. Only ordinals after the new end can disappear.
    let removed = credits::Entity::delete_many()
        .filter(credits::Column::EntityId.eq(entity_id))
        .filter(
            credits::Column::Ordinal.gte(
                i32::try_from(models.len())
                    .map_err(|_| DbError::ValidationError("Cast too large".into()))?,
            ),
        )
        .exec(tx)
        .await
        .map_err(orm_err)?
        .rows_affected;
    if models.is_empty() {
        return Ok(removed != 0);
    }
    // arch-guard: allow-raw-sql(PostgreSQL MERGE against a typed cast recordset skips unchanged rows without taking conflict locks)
    let statement = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"MERGE INTO person_credits c
           USING jsonb_to_recordset($2::jsonb) AS i(ordinal int, person_id bigint, credited_name text,
                person_type text, role text, sort_order int, extra_data jsonb)
           ON c.entity_id = $1 AND c.ordinal = i.ordinal
           WHEN MATCHED AND
               (c.person_id, c.credited_name, c.person_type, c.role, c.sort_order, c.extra_data)
               IS DISTINCT FROM
               (i.person_id, i.credited_name, i.person_type, i.role, i.sort_order, i.extra_data)
           THEN UPDATE SET person_id=i.person_id, credited_name=i.credited_name,
                person_type=i.person_type, role=i.role, sort_order=i.sort_order, extra_data=i.extra_data
           WHEN NOT MATCHED THEN INSERT (entity_id, ordinal, person_id, credited_name,
                person_type, role, sort_order, extra_data)
           VALUES ($1, i.ordinal, i.person_id, i.credited_name, i.person_type, i.role,
                   i.sort_order, i.extra_data)"#,
        [entity_id.into(), Value::Array(models).into()],
    );
    let changed = tx
        .execute_raw(statement)
        .await
        .map_err(orm_err)?
        .rows_affected();
    Ok(removed + changed != 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn local_credit_reuse_requires_one_match_on_each_side() -> serde_json::Result<()> {
        let actor = |role| LocalCredit::new("Actor", "Alice Smith", role, None);
        let original = unique_credits([(actor("A"), 1), (actor("B"), 2)]);
        let incoming: Credit =
            serde_json::from_value(json!({"Name":"  ALICE  smith ","Role":"a","ProviderIds":{}}))?;
        assert_eq!(
            LocalCredit::incoming(&incoming).and_then(|key| original.get(&key)),
            Some(&1)
        );
        let mut incoming = [incoming];
        let candidates = unique_credits([(actor("A"), 0)]);
        assign_local_identities(
            &mut incoming,
            &candidates,
            [(actor("A"), "first".into()), (actor("A"), "second".into())],
        );
        assert!(incoming[0].id.is_none());
        assign_local_identities(
            &mut incoming,
            &candidates,
            [(actor("A"), "first".into()), (actor("B"), "second".into())],
        );
        assert_eq!(incoming[0].id.as_deref(), Some("first"));
        assert!(!original.contains_key(&LocalCredit::new("Writer", "Alice Smith", "A", None)));
        assert!(unique_credits([(actor("A"), 1), (actor("A"), 2), (actor("A"), 3)]).is_empty());
        let identified: Credit = serde_json::from_value(
            json!({"Name":"Alice Smith","Role":"a","ProviderIds":{"Imdb":"nm123"}}),
        )?;
        assert!(LocalCredit::incoming(&identified).is_none());
        Ok(())
    }

    #[test]
    fn person_provider_ids_excludes_official_website_case_insensitively() -> DbResult<()> {
        let ids = json!({
            "Tmdb": "1234",
            "Imdb": "NM0001234",
            "TvdbPerson": "5678",
            "Official Website": "https://actor.example.com",
            " official website ": ""
        });
        let parsed = provider_ids(&ids)?;
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed.get("tmdb").map(String::as_str), Some("1234"));
        assert_eq!(parsed.get("imdb").map(String::as_str), Some("nm0001234"));
        assert_eq!(parsed.get("tvdb").map(String::as_str), Some("5678"));
        assert!(!parsed.contains_key("official website"));
        assert!(normalize_provider_pair("Official Website", "https://example.com").is_none());
        assert!(matches!(
            provider_ids(&json!({"": "123"})),
            Err(DbError::ValidationError(_))
        ));
        assert!(matches!(
            provider_ids(&json!({"Tmdb": 123})),
            Err(DbError::ValidationError(_))
        ));
        assert!(matches!(
            provider_ids(&json!({"Tmdb": "   "})),
            Err(DbError::ValidationError(_))
        ));
        assert!(matches!(
            provider_ids(&json!({"Tvdb": "1", "TvdbPerson": "2"})),
            Err(DbError::ValidationError(_))
        ));
        Ok(())
    }

    #[test]
    fn classify_refresh_bindings_skips_supplementary_conflicts_and_aborts_primary_conflict() {
        let providers = BTreeMap::from([
            ("tmdb".to_string(), "42".to_string()),
            ("imdb".to_string(), "nm0000042".to_string()),
            ("tvdb".to_string(), "77".to_string()),
        ]);
        let primary = ("tmdb".to_string(), "42".to_string());

        // Case 1: Another person owns supplementary IMDb ID -> skip IMDb, still insert TVDB.
        let target_existing = HashMap::from([("tmdb".to_string(), "42".to_string())]);
        let pair_owners = HashMap::from([
            (("tmdb".to_string(), "42".to_string()), 10),
            (("imdb".to_string(), "nm0000042".to_string()), 20),
        ]);
        let plan = classify_refresh_bindings(
            10,
            &providers,
            Some(&primary),
            &target_existing,
            &pair_owners,
        );
        let Ok(plan) = plan else {
            panic!("supplementary conflict must not abort refresh");
        };
        assert_eq!(plan.to_insert, vec![("tvdb".to_string(), "77".to_string())]);
        assert_eq!(plan.skipped_conflicts.len(), 1);
        assert_eq!(plan.skipped_conflicts[0].provider, "imdb");
        assert_eq!(plan.skipped_conflicts[0].owner_person_id, Some(20));

        // Case 2: Another person owns the primary lookup identity -> abort enrichment.
        let wrong_owner = HashMap::from([(("tmdb".to_string(), "42".to_string()), 99)]);
        let conflict = classify_refresh_bindings(
            10,
            &providers,
            Some(&primary),
            &HashMap::new(),
            &wrong_owner,
        );
        assert!(matches!(
            conflict,
            Err(BindingConflict {
                ref provider,
                ref external_id,
                owner_person_id: Some(99),
                ..
            }) if provider == "tmdb" && external_id == "42"
        ));

        // Case 3: Target already has a different primary ID -> abort enrichment.
        let conflicting_target = HashMap::from([("tmdb".to_string(), "100".to_string())]);
        let target_conflict = classify_refresh_bindings(
            10,
            &providers,
            Some(&primary),
            &conflicting_target,
            &HashMap::new(),
        );
        assert!(matches!(
            target_conflict,
            Err(BindingConflict {
                ref provider,
                existing_external_id: Some(ref existing),
                ..
            }) if provider == "tmdb" && existing == "100"
        ));
    }

    #[test]
    fn people_row_locks_share_identity_key_order_and_compatible_modes() {
        use sea_orm::{QueryTrait as _, sea_query::PostgresQueryBuilder};

        let stub_lock_sql = lock_canonical_people_query(vec!["b".into(), "a".into()])
            .build(DbBackend::Postgres)
            .sql;
        assert!(
            stub_lock_sql.contains(r#"ORDER BY "people"."identity_key" ASC"#),
            "{stub_lock_sql}"
        );
        assert!(
            stub_lock_sql.contains("FOR NO KEY UPDATE"),
            "{stub_lock_sql}"
        );

        let pin_sql = pin_resolved_query(vec![2, 1]).to_string(PostgresQueryBuilder);
        assert!(
            pin_sql.contains(r#"ORDER BY "identity_key" ASC"#),
            "{pin_sql}"
        );
        assert!(pin_sql.contains("FOR KEY SHARE"), "{pin_sql}");
    }
}
