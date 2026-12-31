use super::*;

pub(super) async fn collect_boxsets_library_candidates(
    pool: &PgPool,
    scope: &CoverScope,
    mode: CoverSelectionMode,
    excluded_set: &HashSet<i64>,
    candidate_limit: usize,
) -> DbResult<Vec<i64>> {
    let pool_limit = candidate_limit
        .saturating_mul(3)
        .clamp(MIN_CANDIDATE_POOL, collections::MAX_COVER_SCAN);
    let excluded: Vec<_> = excluded_set.iter().copied().collect();
    let grouped = collections::sample_boxset_versions(
        pool,
        &scope.as_db_scope(),
        MAX_BOXSET_SAMPLE_COLLECTIONS,
        pool_limit,
        &excluded,
    )
    .await?;

    if grouped.is_empty() {
        return Ok(Vec::new());
    }
    let per_collection_items: Vec<Vec<i64>> = grouped.into_iter().map(|(_, ids)| ids).collect();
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
}
