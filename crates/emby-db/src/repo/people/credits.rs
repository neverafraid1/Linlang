//! A title owns its ordered credits. Profiles and provider identities may be
//! shared across titles, but a display name is never an identity.

use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, ExprTrait,
    QueryFilter, QuerySelect, Set, Statement, TransactionTrait,
    sea_query::{Expr, Query},
};
use serde_json::Value;
use sqlx::PgPool;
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

fn provider_ids(ids: &Value) -> DbResult<BTreeMap<String, String>> {
    let fields = ids
        .as_object()
        .ok_or_else(|| DbError::ValidationError("Invalid person provider IDs".into()))?;
    let mut result = BTreeMap::new();
    for (name, value) in fields {
        let mut name = name.trim().to_ascii_lowercase();
        if name == "tvdbperson" {
            name = "tvdb".into();
        }
        let id = value
            .as_str()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| DbError::ValidationError(format!("Invalid {name} person ID")))?;
        let id = if name == "imdb" {
            id.to_ascii_lowercase()
        } else {
            id.to_owned()
        };
        if name.is_empty()
            || result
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
    // arch-guard: allow-raw-sql(PostgreSQL sorted transaction advisory locks over a batch of UNNESTed person identities)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres,
        "SELECT pg_advisory_xact_lock(k) FROM (
            SELECT DISTINCT hashtextextended(name, 0) k FROM unnest($1::text[]) names(name) ORDER BY k
         ) locks", [locks.into()]);
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    Ok(())
}

async fn canonical_keys(
    tx: &DatabaseTransaction,
    profiles: &BTreeMap<String, Profile>,
) -> DbResult<BTreeMap<String, String>> {
    let keys = profiles.keys().cloned().collect::<Vec<_>>();
    let (providers, external): (Vec<_>, Vec<_>) = profiles
        .values()
        .flat_map(|profile| profile.providers.clone())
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
    let mut owners = HashMap::<ProviderId, String>::new();
    for row in tx.query_all_raw(stmt).await.map_err(orm_err)? {
        let (key, provider, id): (String, Option<String>, Option<String>) =
            row.try_get_many_by_index().map_err(orm_err)?;
        if let (Some(provider), Some(id)) = (provider, id) {
            owners.insert((provider, id), key.clone());
        }
        known.insert(key);
    }
    let mut resolved = BTreeMap::new();
    for (key, profile) in profiles {
        let mut owner = known.get(key).cloned();
        for pair in profile.providers.clone() {
            if let Some(found) = owners.get(&pair) {
                if owner.as_ref().is_some_and(|old| old != found) {
                    return Err(DbError::Conflict(
                        "Provider IDs refer to different people".into(),
                    ));
                }
                owner = Some(found.clone());
            }
        }
        let owner = owner.unwrap_or_else(|| key.clone());
        for pair in profile.providers.clone() {
            owners.insert(pair, owner.clone());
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

pub(super) async fn add_provider_ids(
    tx: &DatabaseTransaction,
    key: &str,
    ids: &Value,
) -> DbResult<()> {
    let providers = provider_ids(ids)?;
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
    insert_bindings(
        tx,
        providers
            .into_iter()
            .map(|(name, id_string)| ((id, name), id_string))
            .collect(),
    )
    .await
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
    let ids = people::Entity::find()
        .select_only()
        .columns([people::Column::IdentityKey, people::Column::Id])
        .filter(col_eq_any(
            people::Column::IdentityKey,
            canonical.keys().cloned().collect::<Vec<_>>(),
        ))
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

pub(crate) async fn replace_credits(
    tx: &DatabaseTransaction,
    entity_id: i64,
    value: &Value,
) -> DbResult<bool> {
    let credits: Vec<Credit> = serde_json::from_value(value.clone())
        .map_err(|err| DbError::ValidationError(format!("Invalid credits: {err}")))?;
    let stubs = credits
        .iter()
        .map(|credit| PersonStub {
            identity_key: credit
                .id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| Uuid::new_v4().to_string()),
            name: credit.name.clone(),
            provider_ids: credit
                .provider_ids
                .clone()
                .unwrap_or_else(|| serde_json::json!({})),
            image_url: credit.image_url.clone(),
        })
        .collect::<Vec<_>>();
    let resolved = resolve_stubs(tx, &stubs).await?;
    let mut models = Vec::with_capacity(credits.len());
    for (index, (mut credit, stub)) in credits.into_iter().zip(stubs).enumerate() {
        let ordinal =
            i32::try_from(index).map_err(|_| DbError::ValidationError("Cast too large".into()))?;
        credit.extra.remove("PrimaryImageTag");
        credit.extra.remove("PublicId");
        models.push(serde_json::json!({
            "ordinal": ordinal,
            "person_id": resolved[&stub.identity_key].1,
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
