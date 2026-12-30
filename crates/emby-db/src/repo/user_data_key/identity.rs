//! Stable content identities and immutable, unique aliases.
//!
//! Only confirmed aliases may be shared. A title, a directory, or a number
//! allocated by a different relation never becomes a global alias.

use super::{EntityUserDataKeys, KeySyncMode, is_entity_fallback_key};
use crate::{
    DbError, DbResult,
    entities::{
        content_identities,
        content_keys::{self, Column as Key, Entity as Keys},
    },
    orm::{col_eq_any, orm_err},
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, Set,
    sea_query::{Expr, Query, UnionType},
};
use std::collections::{BTreeMap, HashMap, HashSet};

impl EntityUserDataKeys {
    pub(crate) fn confirmed(&self) -> impl Iterator<Item = &str> {
        std::iter::once(&self.canonical_key)
            .chain(&self.alias_keys)
            .map(String::as_str)
            .filter(|s| !s.is_empty() && !is_entity_fallback_key(s))
    }
}

pub(crate) async fn allocate(tx: &DatabaseTransaction, media_type: &str) -> DbResult<i64> {
    let row = content_identities::ActiveModel {
        r#type: Set(media_type.to_owned()),
        ..Default::default()
    }
    .insert(tx)
    .await
    .map_err(orm_err)?;
    Ok(row.id)
}

/// One batch (including all descendants of a TV update) sees the same set
/// of aliases. Callers hold ordered provider scopes before locking media rows.
#[derive(Default)]
pub(super) struct Identities {
    by_key: HashMap<String, i64>,
    by_content: HashMap<i64, HashSet<String>>,
    pending: BTreeMap<String, i64>,
}

impl Identities {
    pub(super) async fn load(
        tx: &DatabaseTransaction,
        owners: Vec<i64>,
        aliases: Vec<String>,
    ) -> DbResult<Self> {
        let mut index = Self::default();
        if owners.is_empty() && aliases.is_empty() {
            return Ok(index);
        }
        // Resolve candidate IDs before expanding their aliases. An OR between
        // ANY and an IN subquery forces a scan of every key, even for one edit.
        let scope = if aliases.is_empty() {
            col_eq_any(Key::ContentId, owners)
        } else {
            let mut candidates = Query::select()
                .column(Key::ContentId)
                .from(Keys)
                .and_where(col_eq_any(Key::DataKey, aliases))
                .take();
            if !owners.is_empty() {
                let known = Query::select()
                    .expr(Expr::cust_with_values("UNNEST($1::bigint[])", [owners]))
                    .take();
                candidates.union(UnionType::All, known);
            }
            Key::ContentId.in_subquery(candidates)
        };
        let records = Keys::find().filter(scope).all(tx).await.map_err(orm_err)?;
        for row in records {
            index.record(row.content_id, row.data_key);
        }
        Ok(index)
    }

    fn record(&mut self, id: i64, key: String) {
        self.by_key.insert(key.clone(), id);
        self.by_content.entry(id).or_default().insert(key);
    }

    pub(super) fn known(&self, id: i64) -> bool {
        self.by_content.contains_key(&id)
    }

    // A weaker match (for example IMDb) cannot join two different TMDb
    // works. Coordinate keys include the season and episode in the value.
    fn contradicts(&self, owner: i64, key: &str) -> bool {
        let mut parts = key.splitn(3, ':');
        let (Some(kind), Some(provider), Some(_)) = (parts.next(), parts.next(), parts.next())
        else {
            return true;
        };
        let prefix = format!("{kind}:{provider}:");
        self.by_content.get(&owner).is_some_and(|existing| {
            !existing.contains(key) && existing.iter().any(|k| k.starts_with(&prefix))
        })
    }

    fn choose(
        &self,
        current: Option<i64>,
        keys: &[&str],
        mode: KeySyncMode,
        excluded: &HashSet<i64>,
    ) -> Option<i64> {
        // Prefer a positive match in provider-priority order. A correction
        // must not land back on the old work through a stale secondary ID.
        for (index, key) in keys.iter().enumerate() {
            if let Some(&owner) = self.by_key.get(*key)
                && !excluded.contains(&owner)
                && !(mode == KeySyncMode::Reidentify && index != 0 && Some(owner) == current)
                && !keys[..index]
                    .iter()
                    .any(|stronger| self.contradicts(owner, stronger))
            {
                return Some(owner);
            }
        }
        current.filter(|&id| mode == KeySyncMode::Enrich && !self.known(id))
    }

    pub(super) async fn resolve(
        &mut self,
        tx: &DatabaseTransaction,
        media_type: &str,
        current: Option<i64>,
        keys: &[&str],
        mode: KeySyncMode,
        excluded: &HashSet<i64>,
    ) -> DbResult<i64> {
        let selected = match self.choose(current, keys, mode, excluded) {
            Some(owner) => owner,
            None => allocate(tx, media_type).await?,
        };
        for &key in keys {
            if self.by_key.contains_key(key) || self.contradicts(selected, key) {
                continue;
            }
            self.pending.insert(key.to_owned(), selected);
            self.record(selected, key.to_owned());
        }
        Ok(selected)
    }

    pub(super) async fn publish(self, tx: &DatabaseTransaction) -> DbResult<()> {
        publish_aliases(tx, self.pending).await
    }
}

async fn publish_aliases(tx: &DatabaseTransaction, aliases: BTreeMap<String, i64>) -> DbResult<()> {
    if aliases.is_empty() {
        return Ok(());
    }
    let rows = aliases
        .into_iter()
        .map(|(key, owner)| content_keys::ActiveModel {
            data_key: Set(key),
            content_id: Set(owner),
        });
    // Never overwrite or silently drop a concurrently claimed alias.
    Keys::insert_many(rows)
        .exec_without_returning(tx)
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// Deferred references have exactly one canonical key each. The caller has
/// locked all provider scopes and already promoted matches to local versions.
/// Only exact aliases can match here, so no sibling-key expansion is needed.
pub(super) async fn resolve_deferred(
    tx: &DatabaseTransaction,
    mut aliases: BTreeMap<String, &str>,
) -> DbResult<HashMap<String, i64>> {
    let mut owners = HashMap::with_capacity(aliases.len());
    if aliases.is_empty() {
        return Ok(owners);
    }
    let existing = Keys::find()
        .filter(col_eq_any(
            Key::DataKey,
            aliases.keys().cloned().collect::<Vec<_>>(),
        ))
        .all(tx)
        .await
        .map_err(orm_err)?;
    for row in existing {
        aliases.remove(&row.data_key);
        owners.insert(row.data_key, row.content_id);
    }
    // Generated IDs are interchangeable only within a type. Do not rely on
    // PostgreSQL returning a mixed-type INSERT in the input order.
    let mut missing = BTreeMap::<_, Vec<_>>::new();
    for (key, kind) in aliases {
        missing.entry(kind).or_default().push(key);
    }
    for (kind, keys) in missing {
        // Each alias INSERT below uses two bind parameters per row.
        for batch in keys.chunks(u16::MAX as usize / 2) {
            let fresh = batch.iter().map(|_| content_identities::ActiveModel {
                r#type: Set(kind.to_owned()),
                ..Default::default()
            });
            let ids = content_identities::Entity::insert_many(fresh)
                .exec_with_returning_keys(tx)
                .await
                .map_err(orm_err)?;
            if ids.len() != batch.len() {
                return Err(DbError::InternalError(
                    "Incomplete content identity allocation".into(),
                ));
            }
            let rows = batch.iter().cloned().zip(ids).collect::<BTreeMap<_, _>>();
            owners.extend(rows.iter().map(|(k, id)| (k.clone(), *id)));
            publish_aliases(tx, rows).await?;
        }
    }
    Ok(owners)
}

pub(crate) async fn for_insert(
    tx: &DatabaseTransaction,
    media_type: &str,
    aliases: &EntityUserDataKeys,
) -> DbResult<i64> {
    let keys: Vec<_> = aliases.confirmed().collect();
    if keys.is_empty() {
        return allocate(tx, media_type).await;
    }
    let mut index =
        Identities::load(tx, vec![], keys.iter().map(|k| k.to_string()).collect()).await?;
    let owner = index
        .resolve(
            tx,
            media_type,
            None,
            &keys,
            KeySyncMode::Enrich,
            &HashSet::new(),
        )
        .await?;
    index.publish(tx).await?;
    Ok(owner)
}

pub(super) fn validate_merge(old: &[i64], new: &[i64]) -> DbResult<Vec<(i64, i64)>> {
    if old.len() != new.len() {
        return Err(DbError::ValidationError(
            "Incomplete content mapping".into(),
        ));
    }
    let mut map = BTreeMap::new();
    for (&from, &to) in old.iter().zip(new) {
        if from == to {
            continue;
        }
        if map.insert(from, to).is_some_and(|previous| previous != to) {
            return Err(DbError::Conflict(
                "Content cannot be split during a merge".into(),
            ));
        }
    }
    if map.values().any(|id| map.contains_key(id)) {
        return Err(DbError::Conflict("Overlapping content merges".into()));
    }
    Ok(map.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enrichment_preserves_content_and_correction_ignores_stale_aliases() {
        let mut index = Identities::default();
        let excluded = HashSet::new();
        let keys = ["movie:tmdb:10", "movie:imdb:tt10"];
        assert_eq!(
            index.choose(Some(1), &keys, KeySyncMode::Enrich, &excluded),
            Some(1)
        );
        index.record(1, keys[1].into());
        assert_eq!(
            index.choose(None, &keys, KeySyncMode::Enrich, &excluded),
            Some(1)
        );
        assert_eq!(
            index.choose(Some(1), &keys, KeySyncMode::Reidentify, &excluded),
            None
        );
        index.record(1, keys[0].into());
        assert_eq!(
            index.choose(
                None,
                &["movie:tmdb:20", keys[1]],
                KeySyncMode::Enrich,
                &excluded
            ),
            None
        );
        assert_eq!(
            index.choose(None, &keys, KeySyncMode::Enrich, &HashSet::from([1])),
            None
        );
        assert_eq!(
            index.choose(Some(1), &[], KeySyncMode::Reidentify, &excluded),
            None
        );
    }

    #[test]
    fn reject_ambiguous_split_or_chained_merge() {
        assert!(validate_merge(&[1, 1], &[2, 3]).is_err());
        assert!(validate_merge(&[1, 2], &[2, 3]).is_err());
        assert_eq!(
            validate_merge(&[2, 1, 2], &[3, 3, 3]).unwrap(),
            [(1, 3), (2, 3)]
        );
    }
}
