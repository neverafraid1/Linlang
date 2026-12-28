use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct UniversalBoxsetScope {
    pub(super) allowed_library_ids: Vec<i64>,
    pub(super) max_parental_rating: Option<i32>,
    pub(super) exclude_unrated: bool,
    pub(super) blocked_tags: Vec<String>,
    pub(super) inclusive_tag_allowlists: Vec<Vec<String>>,
}

fn policy_blocks_unrated_items(policy: &serde_json::Value) -> bool {
    match policy.get("BlockUnratedItems") {
        Some(serde_json::Value::Bool(flag)) => *flag,
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .filter_map(serde_json::Value::as_str)
            .any(|entry| !entry.trim().is_empty()),
        _ => false,
    }
}

/// Computes the universally safe visibility intersection across all active
/// non-admin users for the single shared system `boxsets` library cover.
/// Returns `None` if no libraries or ratings remain universally accessible.
pub(super) fn compute_universal_boxset_scope(
    all_content_library_ids: &[i64],
    users: &[emby_db::models::UserRow],
) -> Option<UniversalBoxsetScope> {
    let mut allowed: Vec<i64> = all_content_library_ids.to_vec();
    allowed.sort_unstable();
    allowed.dedup();
    if allowed.is_empty() {
        return None;
    }

    let mut max_parental_rating: Option<i32> = None;
    let mut exclude_unrated = false;
    let mut blocked_tags_set: std::collections::BTreeSet<String> =
        std::collections::BTreeSet::new();
    let mut inclusive_tag_allowlists: Vec<Vec<String>> = Vec::new();

    for user in users {
        let policy = &user.policy;
        let policy_disabled = policy
            .get("IsDisabled")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        if user.is_disabled || policy_disabled {
            continue;
        }
        let is_admin = policy
            .get("IsAdministrator")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        if is_admin {
            continue;
        }

        let enable_all = policy
            .get("EnableAllFolders")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(true);
        if !enable_all {
            let enabled: HashSet<_> = crate::access::policy_ids(policy, "EnabledFolders")
                .into_iter()
                .collect();
            allowed.retain(|id| enabled.contains(id));
            if allowed.is_empty() {
                return None;
            }
        }

        if let Some(rating) = crate::access::policy_parental_rating_limit(policy) {
            if rating < 0 {
                return None;
            }
            max_parental_rating = Some(match max_parental_rating {
                Some(existing) => existing.min(rating),
                None => rating,
            });
        }

        if policy_blocks_unrated_items(policy) {
            exclude_unrated = true;
        }

        if let Some(tags) = crate::access::extract_tag_visibility_policy(policy) {
            if tags.inclusive {
                let mut allowed_tags = tags.tags;
                allowed_tags.sort();
                allowed_tags.dedup();
                inclusive_tag_allowlists.push(allowed_tags);
            } else {
                blocked_tags_set.extend(tags.tags);
            }
        }
    }

    Some(UniversalBoxsetScope {
        allowed_library_ids: allowed,
        max_parental_rating,
        exclude_unrated,
        blocked_tags: blocked_tags_set.into_iter().collect(),
        inclusive_tag_allowlists,
    })
}

pub(super) async fn collect_boxsets_library_candidates(
    pool: &PgPool,
    library: &LibraryRow,
    mode: CoverSelectionMode,
    excluded_set: &HashSet<i64>,
    candidate_limit: usize,
) -> DbResult<Vec<i64>> {
    let grouped = if emby_db::repo::libraries::is_system_boxsets_library(library) {
        let content_library_ids: Vec<i64> = emby_db::repo::libraries::list_ids_and_types(pool)
            .await?
            .into_iter()
            .filter_map(|(id, is_system_boxsets)| (!is_system_boxsets).then_some(id))
            .collect();
        let users = emby_db::repo::users::get_all(pool).await?;
        let Some(universal) = compute_universal_boxset_scope(&content_library_ids, &users) else {
            return Ok(Vec::new());
        };
        let db_scope = emby_db::repo::collections::PublicCollectionSampleScope {
            allowed_library_ids: Some(&universal.allowed_library_ids),
            max_parental_rating: universal.max_parental_rating,
            exclude_unrated: universal.exclude_unrated,
            blocked_tags: &universal.blocked_tags,
            inclusive_tag_allowlists: &universal.inclusive_tag_allowlists,
        };
        emby_db::repo::collections::list_non_empty_public_collection_item_ids(
            pool,
            &db_scope,
            MAX_BOXSET_SAMPLE_COLLECTIONS,
        )
        .await?
    } else {
        emby_db::repo::collections::list_non_empty_public_collection_item_ids(
            pool,
            &emby_db::repo::collections::PublicCollectionSampleScope::default(),
            MAX_BOXSET_SAMPLE_COLLECTIONS,
        )
        .await?
    };

    if grouped.is_empty() {
        return Ok(Vec::new());
    }
    let per_collection_items: Vec<Vec<i64>> = grouped.into_iter().map(|(_, ids)| ids).collect();
    let pool_limit = candidate_limit.saturating_mul(3).max(MIN_CANDIDATE_POOL);
    let sample_ids = sample_boxset_item_ids(&per_collection_items, excluded_set, pool_limit);
    let mut ordered = order_hydrated_versions(pool, &sample_ids, mode).await?;
    ordered.truncate(candidate_limit);
    Ok(ordered)
}

pub(super) fn sample_boxset_item_ids(
    per_collection_items: &[Vec<i64>],
    excluded_set: &HashSet<i64>,
    sample_limit: usize,
) -> Vec<i64> {
    if per_collection_items.is_empty() || sample_limit == 0 {
        return Vec::new();
    }
    let mut seen = HashSet::new();
    let mut sample_ids = Vec::with_capacity(sample_limit);
    let mut depth = 0usize;
    loop {
        let mut any_remaining = false;
        for items in per_collection_items {
            let Some(&item_id) = items.get(depth) else {
                continue;
            };
            any_remaining = true;
            if !excluded_set.contains(&item_id) && seen.insert(item_id) {
                sample_ids.push(item_id);
                if sample_ids.len() >= sample_limit {
                    return sample_ids;
                }
            }
        }
        if !any_remaining {
            break;
        }
        depth += 1;
    }
    sample_ids
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;
    #[test]
    fn boxsets_sampling_round_robins_items() {
        let per_col = vec![
            vec![101, 102, 103, 104, 105],
            vec![201, 102, 203],
            vec![301, 302],
        ];
        let excluded: HashSet<i64> = [201].into_iter().collect();
        let sampled = sample_boxset_item_ids(&per_col, &excluded, 6);
        assert_eq!(
            sampled,
            vec![101, 301, 102, 302, 103, 203],
            "round-robin must sample fairly across public collections while skipping excluded and duplicate items"
        );
    }

    #[test]
    fn universal_boxset_scope_intersects_active_non_admin_folders_ratings_and_tags() {
        let now = Utc::now();
        let make_user = |is_disabled: bool, policy: serde_json::Value| emby_db::models::UserRow {
            id: Uuid::new_v4(),
            name: "u".to_string(),
            password_hash: String::new(),
            policy,
            configuration: serde_json::json!({}),
            is_disabled,
            created_at: now,
            last_login_at: None,
            last_activity_at: None,
        };

        // Admin and disabled restricted users do not restrict universal scope.
        let admin = make_user(
            false,
            serde_json::json!({
                "IsAdministrator": true,
                "EnableAllFolders": false,
                "EnabledFolders": ["10"],
                "MaxParentalRating": 1,
                "BlockedTags": ["Secret"]
            }),
        );
        let disabled_row = make_user(
            true,
            serde_json::json!({
                "IsAdministrator": false,
                "EnableAllFolders": false,
                "EnabledFolders": [],
                "MaxParentalRating": 0
            }),
        );
        let disabled_policy = make_user(
            false,
            serde_json::json!({
                "IsAdministrator": false,
                "IsDisabled": true,
                "EnableAllFolders": false,
                "EnabledFolders": []
            }),
        );
        let unrestricted = compute_universal_boxset_scope(
            &[20, 10, 30],
            &[admin.clone(), disabled_row, disabled_policy],
        )
        .expect("all libraries remain accessible");
        assert_eq!(unrestricted.allowed_library_ids, vec![10, 20, 30]);
        assert_eq!(unrestricted.max_parental_rating, None);
        assert!(!unrestricted.exclude_unrated);
        assert!(unrestricted.blocked_tags.is_empty());

        // Active non-admin users intersect EnabledFolders, pick strictest MaxParentalRating,
        // union BlockedTags, and honor BlockUnratedItems.
        let user_a = make_user(
            false,
            serde_json::json!({
                "IsAdministrator": false,
                "EnableAllFolders": false,
                "EnabledFolders": ["10", "20"],
                "MaxParentalRating": 9,
                "BlockedTags": [" NSFW ", "Adult"]
            }),
        );
        let user_b = make_user(
            false,
            serde_json::json!({
                "IsAdministrator": false,
                "EnableAllFolders": false,
                "EnabledFolders": ["20", "30"],
                "MaxParentalRating": 5,
                "BlockUnratedItems": ["Movie", "Series"],
                "BlockedTags": ["adult", "Horror"]
            }),
        );
        let intersected =
            compute_universal_boxset_scope(&[10, 20, 30], &[admin, user_a.clone(), user_b])
                .expect("library 20 is shared");
        assert_eq!(intersected.allowed_library_ids, vec![20]);
        assert_eq!(intersected.max_parental_rating, Some(5));
        assert!(intersected.exclude_unrated);
        assert_eq!(
            intersected.blocked_tags,
            vec![
                "adult".to_string(),
                "horror".to_string(),
                "nsfw".to_string()
            ]
        );

        // Disjoint EnabledFolders yields None so a clean typography cover is rendered.
        let user_c = make_user(
            false,
            serde_json::json!({
                "IsAdministrator": false,
                "EnableAllFolders": false,
                "EnabledFolders": ["30"]
            }),
        );
        assert_eq!(
            compute_universal_boxset_scope(&[10, 20, 30], &[user_a, user_c]),
            None
        );

        // Boolean BlockUnratedItems and negative MaxParentalRating are also respected.
        let user_bool_unrated = make_user(
            false,
            serde_json::json!({
                "IsAdministrator": false,
                "BlockUnratedItems": true
            }),
        );
        let scope_unrated =
            compute_universal_boxset_scope(&[10], &[user_bool_unrated]).expect("scope");
        assert!(scope_unrated.exclude_unrated);

        let user_neg_rating = make_user(
            false,
            serde_json::json!({
                "IsAdministrator": false,
                "MaxParentalRating": -1
            }),
        );
        assert_eq!(
            compute_universal_boxset_scope(&[10], &[user_neg_rating]),
            None
        );
    }
}
