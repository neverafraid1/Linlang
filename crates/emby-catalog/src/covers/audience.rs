//! Recipient selection is independent of the sources a recipient can see.
//! In particular, a virtual folder grant need not include any physical grant.
use super::CoverSource;
use crate::user_policy::ParsedUserPolicy;
use emby_db::{
    DbError, DbResult, DbTransaction,
    repo::{BlockedUnratedItems, collections, items::ItemQuery, libraries, users},
};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[derive(Clone, Copy)]
pub enum CoverAudience {
    Shared,
    Viewer(Uuid),
    Administrator,
    Anonymous,
}

#[derive(Default, Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct CoverScope {
    pub(super) sources: Vec<i64>,
    rating: Option<i32>,
    unrated: BlockedUnratedItems,
    blocked: Vec<String>,
    allowlists: Vec<Vec<String>>,
}

impl CoverScope {
    pub(super) fn new(sources: Vec<i64>) -> Self {
        Self {
            sources,
            ..Self::default()
        }
    }

    fn intersect(&mut self, policy: &ParsedUserPolicy) {
        if policy.is_administrator {
            return;
        }
        if !policy.enable_all_folders {
            self.sources
                .retain(|id| policy.enabled_folders.contains(id));
        }
        if let Some(limit) = policy.effective_parental_rating_limit() {
            self.rating = Some(self.rating.map_or(limit, |old| old.min(limit)));
        }
        self.unrated = self.unrated.union(policy.effective_block_unrated());
        if let Some(mut tags) = policy.effective_tag_visibility() {
            if tags.inclusive {
                tags.tags.sort();
                tags.tags.dedup();
                if !self.allowlists.contains(&tags.tags) {
                    self.allowlists.push(tags.tags);
                }
            } else {
                self.blocked.extend(tags.tags);
                self.blocked.sort();
                self.blocked.dedup();
            }
        }
    }

    pub(super) fn as_db_scope(&self) -> collections::PublicCollectionSampleScope<'_> {
        collections::PublicCollectionSampleScope {
            allowed_library_ids: Some(&self.sources),
            max_parental_rating: self.rating,
            block_unrated: self.unrated,
            blocked_tags: &self.blocked,
            inclusive_tag_allowlists: &self.allowlists,
        }
    }

    // Push down both exclusive blocked tags and every independent inclusive
    // allowlist directly into ItemQuery so PostgreSQL evaluates the full
    // audience intersection in a single indexed query without OFFSET loops.
    pub(super) fn apply(&self, query: &mut ItemQuery) {
        query.library_ids = Some(self.sources.clone());
        query.parental_rating_limit = self.rating;
        query.policy_block_unrated = self.unrated;
        if !self.blocked.is_empty() {
            query.policy_blocked_tags = Some(self.blocked.clone());
            query.policy_tag_blocking_mode_inclusive = false;
            query.policy_extra_inclusive_tag_allowlists = self.allowlists.clone();
        } else if let Some((first, rest)) = self.allowlists.split_first() {
            query.policy_blocked_tags = Some(first.clone());
            query.policy_tag_blocking_mode_inclusive = true;
            query.policy_extra_inclusive_tag_allowlists = rest.to_vec();
        } else {
            query.policy_blocked_tags = None;
            query.policy_tag_blocking_mode_inclusive = false;
            query.policy_extra_inclusive_tag_allowlists.clear();
        }
    }

    /// Individual viewer scopes hold at most one tag mode (either exclusive
    /// `blocked` or a single inclusive allowlist), so they map losslessly to a
    /// single `VisibilityPolicy`.
    pub(super) fn as_single_policy(&self) -> emby_db::repo::VisibilityPolicy<'_> {
        let (blocked_tags, tag_blocking_mode_inclusive) = if !self.blocked.is_empty() {
            (Some(self.blocked.as_slice()), false)
        } else if let Some(first) = self.allowlists.first() {
            (Some(first.as_slice()), true)
        } else {
            (None, false)
        };
        emby_db::repo::VisibilityPolicy {
            parental_rating_limit: self.rating,
            blocked_tags,
            tag_blocking_mode_inclusive,
            block_unrated: self.unrated,
        }
    }
}

pub(super) struct Recipients {
    pub(super) common: CoverScope,
    pub(super) viewers: Vec<(Uuid, CoverScope)>,
}

fn granted(source: CoverSource<'_>, policy: &ParsedUserPolicy) -> bool {
    match source {
        CoverSource::Collection(_) => true,
        CoverSource::Physical(lib) | CoverSource::Virtual(lib, _) => {
            policy.is_administrator
                || policy.enable_all_folders
                || policy.enabled_folders.contains(&lib.id)
                || libraries::is_system_boxsets_library(lib)
        }
    }
}

async fn applicable_policy(
    tx: &DbTransaction,
    source: CoverSource<'_>,
    row: &users::CoverUserPolicy,
    audience: CoverAudience,
    initial: &CoverScope,
) -> DbResult<Option<ParsedUserPolicy>> {
    let policy = match ParsedUserPolicy::parse(&row.policy) {
        Ok(policy) => policy,
        Err(error) => {
            // A broken unrelated setting must not disable a different folder.
            // Only a strictly decoded, explicit denial proves non-membership.
            if matches!(audience, CoverAudience::Shared)
                && row.policy.get("EnableAllFolders") == Some(&serde_json::Value::Bool(false))
            {
                let mut grants = serde_json::json!({"EnableAllFolders": false});
                if let Some(ids) = row.enabled_folders() {
                    grants["EnabledFolders"] = ids.clone();
                }
                let grants = ParsedUserPolicy::parse(&grants)?;
                if !granted(source, &grants) {
                    return Ok(None);
                }
                if let CoverSource::Collection(collection) = source {
                    let mut possible = initial.clone();
                    possible.intersect(&grants);
                    if possible.sources.is_empty()
                        || !collections::has_visible_cover_member_tx(
                            tx,
                            collection.id,
                            &possible.as_db_scope(),
                        )
                        .await?
                    {
                        return Ok(None);
                    }
                }
            }
            return Err(error);
        }
    };
    Ok((!matches!(audience, CoverAudience::Shared) || granted(source, &policy)).then_some(policy))
}

/// One load for the viewer and all private collection owners in a DTO batch.
pub(super) struct Policies {
    audience: CoverAudience,
    named: HashMap<Uuid, ParsedUserPolicy>,
    active: Vec<users::CoverUserPolicy>,
}

impl Policies {
    pub(super) async fn load(
        tx: &DbTransaction,
        audience: CoverAudience,
        mut owners: Vec<Uuid>,
    ) -> DbResult<Self> {
        if let CoverAudience::Viewer(id) = audience {
            owners.push(id);
        }
        owners.sort_unstable();
        owners.dedup();
        let named = users::cover_policies_tx(tx, &owners)
            .await?
            .into_iter()
            .map(|(id, raw)| ParsedUserPolicy::parse(&raw).map(|policy| (id, policy)))
            .collect::<DbResult<_>>()?;
        let active = if matches!(audience, CoverAudience::Shared | CoverAudience::Anonymous) {
            users::list_active_non_admin_cover_policies_tx(tx).await?
        } else {
            Vec::new()
        };
        Ok(Self {
            audience,
            named,
            active,
        })
    }

    fn read(&self, id: Uuid) -> DbResult<&ParsedUserPolicy> {
        self.named
            .get(&id)
            .ok_or_else(|| DbError::NotFound("Cover viewer not found".into()))
    }
}

pub(super) async fn recipients(
    tx: &DbTransaction,
    source: CoverSource<'_>,
    sources: Vec<i64>,
    policies: &Policies,
) -> DbResult<Recipients> {
    let audience = policies.audience;
    let mut result = Recipients {
        common: CoverScope::new(sources),
        viewers: vec![],
    };
    if let CoverSource::Collection(collection) = source
        && let Some(owner) = collection.user_id
    {
        let policy = policies.read(owner)?;
        result.common.intersect(policy);
        if policy.is_disabled || matches!(audience, CoverAudience::Anonymous) {
            result.common.sources.clear();
        }
        if let CoverAudience::Viewer(uid) = audience {
            let viewer = policies.read(uid)?;
            if viewer.is_disabled || (uid != owner && !viewer.is_administrator) {
                result.common.sources.clear();
            }
        }
        result.viewers.push((owner, result.common.clone()));
        return Ok(result);
    }
    match audience {
        CoverAudience::Administrator => {}
        CoverAudience::Viewer(uid) => {
            let policy = policies.read(uid)?;
            if policy.is_disabled || !granted(source, policy) {
                result.common.sources.clear();
            }
            result.common.intersect(policy);
            if !policy.is_administrator {
                result.viewers.push((uid, result.common.clone()));
            }
        }
        CoverAudience::Shared | CoverAudience::Anonymous => {
            // Shared generation may use administrator-visible posters in an
            // admin-only installation. Anonymous poster delivery requires a
            // nonempty audience. Decorative images never need a source.
            if matches!(audience, CoverAudience::Anonymous) && policies.active.is_empty() {
                result.common.sources.clear();
            } else {
                intersect_recipients(tx, source, policies, &mut result).await?;
            }
        }
    }
    Ok(result)
}

async fn intersect_recipients(
    tx: &DbTransaction,
    source: CoverSource<'_>,
    policies: &Policies,
    result: &mut Recipients,
) -> DbResult<()> {
    let audience = policies.audience;
    let initial = result.common.clone();
    let mut checked = HashSet::new();
    for row in &policies.active {
        let Some(policy) = applicable_policy(tx, source, row, audience, &initial).await? else {
            continue;
        };
        match source {
            CoverSource::Collection(collection) if matches!(audience, CoverAudience::Shared) => {
                let mut individual = initial.clone();
                individual.intersect(&policy);
                if individual.sources.is_empty()
                    || !checked.insert(individual.clone())
                    || !collections::has_visible_cover_member_tx(
                        tx,
                        collection.id,
                        &individual.as_db_scope(),
                    )
                    .await?
                {
                    continue;
                }
                result.viewers.push((row.user_id, individual));
            }
            CoverSource::Virtual(_, _) | CoverSource::Collection(_) => {
                let mut individual = initial.clone();
                individual.intersect(&policy);
                result.viewers.push((row.user_id, individual));
            }
            _ => {}
        }
        // Anonymous delivery requires every active policy to permit the
        // artwork. This stricter test never participates in generation.
        if !granted(source, &policy) {
            result.common.sources.clear();
        }
        result.common.intersect(&policy);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cover_intersection_keeps_type_masks_and_independent_allowlists() -> DbResult<()> {
        let mut scope = CoverScope::new(vec![10, 20, 30]);
        for raw in [
            json!({"EnableAllFolders":false, "EnabledFolders":["10","20"],
                "BlockedTags":[" Horror "], "BlockUnratedItems":["Movie"], "MaxParentalRating":9}),
            json!({"EnableAllFolders":false, "EnabledFolders":[20,30],
                "BlockedTags":["Kids","Safe"], "IsTagBlockingModeInclusive":true,
                "BlockUnratedItems":["Music"], "MaxParentalRating":5}),
            json!({"BlockedTags":["Classic"],"IsTagBlockingModeInclusive":true}),
            json!({"IsAdministrator":true,"BlockUnratedItems":true,"MaxParentalRating":1}),
        ] {
            scope.intersect(&ParsedUserPolicy::parse(&raw)?);
        }
        assert_eq!(scope.sources, [20]);
        assert_eq!(scope.rating, Some(5));
        assert_eq!(scope.blocked, ["horror"]);
        assert_eq!(scope.allowlists, [vec!["kids", "safe"], vec!["classic"]]);
        assert!(scope.unrated.blocks_item_type("Movie"));
        assert!(scope.unrated.blocks_item_type("MusicVideo"));
        assert!(!scope.unrated.blocks_item_type("Series"));
        assert!(!scope.unrated.blocks_item_type("Video"));
        scope.intersect(&ParsedUserPolicy::parse(&json!({
            "BlockUnratedItems":true, "MaxParentalRating":-1
        }))?);
        assert_eq!(scope.unrated, BlockedUnratedItems::ALL);
        assert_eq!(scope.rating, Some(-1));
        scope.intersect(&ParsedUserPolicy::parse(
            &json!({"EnableAllFolders":false}),
        )?);
        assert!(scope.sources.is_empty());
        Ok(())
    }
}
