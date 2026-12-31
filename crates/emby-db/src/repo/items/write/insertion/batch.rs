//! Independent discoveries share their parent check and one INSERT per table.
//! Existing, duplicated, or identity-colliding rows are partitioned onto the
//! single-row slow path while remaining independent files commit in one batch.
use super::*;
use crate::entities::content_keys::{Column as ContentKeyCol, Entity as ContentKeys};
use sea_orm::sea_query::Func;
use std::collections::{BTreeSet, HashMap, HashSet};

fn is_row_batch_capable(row: &MediaItemInsert) -> bool {
    !row.is_synthetic
        && row
            .provider_ids
            .as_object()
            .is_some_and(serde_json::Map::is_empty)
        && row.people.as_array().is_some_and(Vec::is_empty)
}

fn is_structurally_eligible_with(anchor: &MediaItemInsert, row: &MediaItemInsert) -> bool {
    row.library_id == anchor.library_id
        && row.item_type == anchor.item_type
        && row.parent_id == anchor.parent_id
        && row.series_id == anchor.series_id
        && row.season_id == anchor.season_id
        && is_row_batch_capable(row)
}

/// Filter out structurally ineligible rows, intra-batch duplicate `source_group`s
/// (removing all members of any colliding group), and duplicate paths within the
/// same library. Returns `(anchor_idx, candidate_indices)` when at least 2 rows
/// remain eligible for batch insertion.
fn prefilter_batch_candidates(rows: &[&MediaItemInsert]) -> Option<(usize, Vec<usize>)> {
    if rows.len() < 2 {
        return None;
    }
    let anchor_idx = rows.iter().position(|row| is_row_batch_capable(row))?;
    let anchor = rows[anchor_idx];
    let mut group_counts: HashMap<&str, usize> = HashMap::new();
    let mut path_counts: HashMap<&str, usize> = HashMap::new();
    for row in rows {
        if row.library_id == anchor.library_id
            && row.item_type == anchor.item_type
            && let Some(group) = source_group(row)
        {
            *group_counts.entry(group).or_insert(0) += 1;
        }
        if row.library_id == anchor.library_id
            && let Some(path) = row.path.as_deref()
        {
            *path_counts.entry(path).or_insert(0) += 1;
        }
    }
    let candidates: Vec<usize> = rows
        .iter()
        .enumerate()
        .filter_map(|(idx, row)| {
            let group_ok = source_group(row).is_none_or(|g| group_counts.get(g) == Some(&1));
            let path_ok = row
                .path
                .as_deref()
                .is_none_or(|p| path_counts.get(p) == Some(&1));
            (is_structurally_eligible_with(anchor, row) && group_ok && path_ok).then_some(idx)
        })
        .collect();
    (candidates.len() >= 2).then_some((anchor_idx, candidates))
}

/// Split out any candidate sharing a confirmed content-identity alias with any
/// other row in the same batch (for example two files for the same `(S, E)`
/// under an already-scraped Series).
fn filter_confirmed_key_collisions(
    candidates: &[usize],
    all_aliases: &[EntityUserDataKeys],
) -> Vec<usize> {
    let mut key_counts: HashMap<&str, usize> = HashMap::new();
    for aliases in all_aliases {
        let mut unique_in_row = HashSet::new();
        for key in aliases.confirmed() {
            if unique_in_row.insert(key) {
                *key_counts.entry(key).or_insert(0) += 1;
            }
        }
    }
    if key_counts.is_empty() {
        return candidates.to_vec();
    }
    candidates
        .iter()
        .copied()
        .filter(|&idx| {
            all_aliases[idx]
                .confirmed()
                .all(|key| key_counts.get(key) == Some(&1))
        })
        .collect()
}

/// Split out rows whose `source_group` is already occupied by an existing DB
/// auto-presentation or whose confirmed keys resolve to a shared existing
/// `content_id` in `content_keys`.
fn filter_db_collisions(
    candidates: &[usize],
    rows: &[&MediaItemInsert],
    all_aliases: &[EntityUserDataKeys],
    occupied_groups: &HashSet<String>,
    existing_key_owners: &HashMap<String, i64>,
) -> Vec<usize> {
    let mut owner_counts: HashMap<i64, usize> = HashMap::new();
    if !existing_key_owners.is_empty() {
        for aliases in all_aliases {
            if let Some(owner) = aliases
                .confirmed()
                .find_map(|key| existing_key_owners.get(key).copied())
            {
                *owner_counts.entry(owner).or_insert(0) += 1;
            }
        }
    }
    candidates
        .iter()
        .copied()
        .filter(|&idx| {
            if source_group(rows[idx]).is_some_and(|group| occupied_groups.contains(group)) {
                return false;
            }
            if !owner_counts.is_empty()
                && let Some(owner) = all_aliases[idx]
                    .confirmed()
                    .find_map(|key| existing_key_owners.get(key).copied())
                && owner_counts.get(&owner).copied().unwrap_or(0) > 1
            {
                return false;
            }
            true
        })
        .collect()
}

fn scatter_batch_results(
    total_len: usize,
    indices: &[usize],
    inserted: Vec<(i64, i64)>,
) -> Vec<Option<(i64, i64)>> {
    let mut outcomes = vec![None; total_len];
    for (idx, pair) in indices.iter().copied().zip(inserted) {
        if let Some(slot) = outcomes.get_mut(idx) {
            *slot = Some(pair);
        }
    }
    outcomes
}

async fn load_occupied_source_groups(
    tx: &DatabaseTransaction,
    library: i64,
    rows: &[&MediaItemInsert],
    indices: &[usize],
) -> DbResult<HashSet<String>> {
    let groups: Vec<String> = indices
        .iter()
        .filter_map(|&idx| source_group(rows[idx]).map(str::to_owned))
        .collect();
    if groups.is_empty() {
        return Ok(HashSet::new());
    }
    Ok(Presentations::find()
        .select_only()
        .column(PresCol::SourceGroup)
        .distinct()
        .filter(PresCol::LibraryId.eq(library))
        .filter(PresCol::GroupingMode.eq("auto"))
        .filter(col_eq_any(PresCol::SourceGroup, groups))
        .into_tuple::<Option<String>>()
        .all(tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .flatten()
        .collect())
}

async fn load_existing_content_key_owners(
    tx: &DatabaseTransaction,
    all_aliases: &[EntityUserDataKeys],
) -> DbResult<HashMap<String, i64>> {
    let keys: Vec<String> = all_aliases
        .iter()
        .flat_map(EntityUserDataKeys::confirmed)
        .map(str::to_owned)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if keys.is_empty() {
        return Ok(HashMap::new());
    }
    Ok(ContentKeys::find()
        .select_only()
        .columns([ContentKeyCol::DataKey, ContentKeyCol::ContentId])
        .filter(col_eq_any(ContentKeyCol::DataKey, keys))
        .into_tuple::<(String, i64)>()
        .all(tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .collect())
}

async fn run_scan_batch_insert(
    pool: &PgPool,
    rows: &[&MediaItemInsert],
    require_all: bool,
) -> DbResult<Vec<Option<(i64, i64)>>> {
    let Some((anchor_idx, prefiltered)) = prefilter_batch_candidates(rows) else {
        return Ok(vec![None; rows.len()]);
    };
    if require_all && prefiltered.len() != rows.len() {
        return Ok(vec![None; rows.len()]);
    }
    let anchor = rows[anchor_idx];
    let library = anchor.library_id;
    let series = series_version(anchor);
    let candidate_groups: BTreeSet<&str> = prefiltered
        .iter()
        .filter_map(|&idx| source_group(rows[idx]))
        .collect();

    for _ in 0..4 {
        let tx = orm_db(pool).begin().await.map_err(orm_err)?;
        let keys = candidate_groups
            .iter()
            .map(|g| locks::source_group_key(library, &anchor.item_type, g))
            .collect();
        crate::repo::lock_ordered_texts(&tx, keys).await?;
        let observed = series_providers(&tx, series).await?;
        let all_aliases = rows
            .iter()
            .map(|row| insert_keys(row, &row.provider_ids, observed.as_ref()))
            .collect::<Vec<_>>();
        let plan_indices = filter_confirmed_key_collisions(&prefiltered, &all_aliases);
        if plan_indices.len() < 2 || (require_all && plan_indices.len() != rows.len()) {
            tx.rollback().await.map_err(orm_err)?;
            return Ok(vec![None; rows.len()]);
        }
        let scopes = plan_indices
            .iter()
            .flat_map(|&idx| all_aliases[idx].confirmed())
            .filter_map(user_data_key::cross_library_key_lock_scope)
            .collect::<Vec<_>>();
        lock_udk_scopes_advisory_orm(&tx, &scopes).await?;
        let enable_multi_version_by_files =
            pin_insert_grouping(&tx, library, !candidate_groups.is_empty()).await?;
        locks::lock_catalog(&tx, &[], &parent_versions(anchor), &[], &[]).await?;

        // Re-plan cleanly if a concurrent Series scrape updated provider IDs
        // before we pinned the parent hierarchy locks.
        if observed != series_providers(&tx, series).await? {
            tx.rollback().await.map_err(orm_err)?;
            continue;
        }

        // Under the ordered source, UDK, and parent locks, split out only
        // occupied auto-presentations and shared existing content identities.
        let occupied_groups = if enable_multi_version_by_files {
            load_occupied_source_groups(&tx, library, rows, &plan_indices).await?
        } else {
            HashSet::new()
        };
        let existing_key_owners = load_existing_content_key_owners(&tx, &all_aliases).await?;
        let final_indices = filter_db_collisions(
            &plan_indices,
            rows,
            &all_aliases,
            &occupied_groups,
            &existing_key_owners,
        );
        if final_indices.len() < 2 || (require_all && final_indices.len() != rows.len()) {
            tx.rollback().await.map_err(orm_err)?;
            return Ok(vec![None; rows.len()]);
        }

        let parents = resolve_parents(
            &tx,
            library,
            &anchor.item_type,
            anchor.parent_id,
            anchor.series_id,
            anchor.season_id,
        )
        .await?;
        let batch_rows: Vec<&MediaItemInsert> =
            final_indices.iter().map(|&idx| rows[idx]).collect();
        let batch_aliases: Vec<EntityUserDataKeys> = final_indices
            .iter()
            .map(|&idx| all_aliases[idx].clone())
            .collect();
        let contents =
            user_data_key::for_scan_batch(&tx, &anchor.item_type, &batch_aliases).await?;
        let inserted = publish(
            &tx,
            &batch_rows,
            &parents,
            contents,
            enable_multi_version_by_files,
        )
        .await?;
        tx.commit().await.map_err(orm_err)?;
        return Ok(scatter_batch_results(rows.len(), &final_indices, inserted));
    }

    Ok(vec![None; rows.len()])
}

/// Returns (version, entity) in discovery order when every row in `rows` can
/// commit independently in one batch. `None` means individual membership
/// resolution is required and no writes occurred.
pub async fn insert_independent_scan_files(
    pool: &PgPool,
    rows: &[&MediaItemInsert],
) -> DbResult<Option<Vec<(i64, i64)>>> {
    if rows.len() < 2 {
        return Ok(None);
    }
    let outcomes = run_scan_batch_insert(pool, rows, true).await?;
    Ok(outcomes.into_iter().collect())
}

/// Partition `rows` so colliding `source_group`s, DB-occupied auto-presentations,
/// and shared trusted `content_identity` rows return `None` for the single-row
/// slow path while the remaining independent rows commit in ONE batch INSERT.
/// Preserves exact original discovery order and commits atomically (zero partial
/// rows on error).
pub async fn insert_scan_files_partitioned(
    pool: &PgPool,
    rows: &[&MediaItemInsert],
) -> DbResult<Vec<Option<(i64, i64)>>> {
    run_scan_batch_insert(pool, rows, false).await
}

async fn publish(
    tx: &DatabaseTransaction,
    rows: &[&MediaItemInsert],
    parents: &Parents,
    contents: Vec<i64>,
    enable_multi_version_by_files: bool,
) -> DbResult<Vec<(i64, i64)>> {
    // Allocate related IDs as tuples. Neither RETURNING order nor contiguous
    // sequences are guaranteed when other libraries are inserting concurrently.
    let allocation = Query::select()
        .expr(Expr::cust("nextval('public.media_entities_id_seq')"))
        .expr(Expr::cust("nextval('public.media_presentations_id_seq')"))
        .expr(Expr::cust("nextval('public.emby_public_media_id_seq')"))
        .from_function(
            Func::cust("generate_series")
                .arg(1)
                .arg(rows.len() as i64)
                .to_owned(),
            "batch",
        )
        .take();
    let ids: Vec<(i64, i64, i64)> = fetch_values(tx, &allocation).await?;
    if ids.len() != rows.len() || contents.len() != rows.len() {
        return Err(DbError::InternalError(
            "Incomplete scan ID allocation".into(),
        ));
    }
    let mut entities = Vec::with_capacity(rows.len());
    let mut presentations = Vec::with_capacity(rows.len());
    let mut versions = Vec::with_capacity(rows.len());
    for ((row, content), &(entity, presentation, version)) in rows.iter().zip(contents).zip(&ids) {
        let fields = extract_insert_fields(row);
        let mut item = entity_model(row, &fields, parents, content);
        item.id = Set(entity);
        // This is the only version. The deferred owner FK checks the pair at
        // commit, and the representative trigger need not rewrite the entity.
        item.primary_version_id = Set(Some(version));
        entities.push(item);
        let hint = source_group(row).filter(|_| enable_multi_version_by_files);
        let mut group = presentation_model(row, InsertMode::Scan(hint), entity);
        group.id = Set(presentation);
        presentations.push(group);
        let mut file = version_model(
            row,
            &fields,
            presentation,
            entity,
            row.media_sources.clone(),
        );
        file.id = Set(version);
        versions.push(file);
    }
    MediaEntities::insert_many(entities)
        .exec_without_returning(tx)
        .await
        .map_err(orm_err)?;
    Presentations::insert_many(presentations)
        .exec_without_returning(tx)
        .await
        .map_err(orm_err)?;
    MediaVersions::insert_many(versions)
        .exec_without_returning(tx)
        .await
        .map_err(orm_err)?;
    Ok(ids
        .into_iter()
        .map(|(entity, _, version)| (version, entity))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn movie_row(path: &str, group: Option<&str>) -> MediaItemInsert {
        MediaItemInsert {
            name: path.into(),
            item_type: "Movie".into(),
            library_id: 10,
            path: Some(path.into()),
            source_group: group.map(str::to_owned),
            ..MediaItemInsert::default()
        }
    }

    fn episode_row(path: &str, group: Option<&str>, season: i32, episode: i32) -> MediaItemInsert {
        MediaItemInsert {
            name: path.into(),
            item_type: "Episode".into(),
            library_id: 10,
            parent_id: Some(200),
            series_id: Some(100),
            season_id: Some(200),
            parent_index_number: Some(season),
            index_number: Some(episode),
            path: Some(path.into()),
            source_group: group.map(str::to_owned),
            ..MediaItemInsert::default()
        }
    }

    #[test]
    fn prefilter_splits_only_duplicate_source_groups_and_ineligible_rows() {
        let a = movie_row("/m/a.mkv", Some("/m/a"));
        let mv1 = movie_row("/m/mv-1080p.mkv", Some("/m/mv"));
        let mv2 = movie_row("/m/mv-4k.mkv", Some("/m/mv"));
        let ungrouped1 = movie_row("/m/u1.mkv", None);
        let ungrouped2 = movie_row("/m/u2.mkv", None);
        let mut with_provider = movie_row("/m/p.mkv", Some("/m/p"));
        with_provider.provider_ids = json!({"Tmdb": "123"});
        let b = movie_row("/m/b.mkv", Some("/m/b"));

        let rows = [&a, &mv1, &mv2, &ungrouped1, &ungrouped2, &with_provider, &b];
        let (anchor, candidates) = prefilter_batch_candidates(&rows).unwrap();
        assert_eq!(anchor, 0);
        // mv1/mv2 share `/m/mv` and with_provider has provider_ids; all other rows stay batched.
        assert_eq!(candidates, vec![0, 3, 4, 6]);
    }

    #[test]
    fn confirmed_key_and_db_collision_filters_split_only_colliding_rows_and_preserve_order() {
        let series_providers = json!({"Tmdb": "1396"});
        let ep1_a = episode_row("/tv/s01e01-1080p.mkv", Some("g1"), 1, 1);
        let ep1_b = episode_row("/tv/s01e01-4k.mkv", Some("g2"), 1, 1);
        let ep2 = episode_row("/tv/s01e02.mkv", Some("occupied"), 1, 2);
        let ep3 = episode_row("/tv/s01e03.mkv", Some("g3"), 1, 3);
        let ep4 = episode_row("/tv/s01e04.mkv", Some("g4"), 1, 4);
        let rows = [&ep1_a, &ep1_b, &ep2, &ep3, &ep4];

        let (_, prefiltered) = prefilter_batch_candidates(&rows).unwrap();
        assert_eq!(prefiltered, vec![0, 1, 2, 3, 4]);

        let aliases: Vec<_> = rows
            .iter()
            .map(|row| insert_keys(row, &row.provider_ids, Some(&series_providers)))
            .collect();
        // ep1_a and ep1_b share `episode:tmdb:1396:s1e1`, so BOTH split out.
        let plan_indices = filter_confirmed_key_collisions(&prefiltered, &aliases);
        assert_eq!(plan_indices, vec![2, 3, 4]);

        // ep2 has an occupied DB source_group, so ONLY ep2 splits out; ep3 and ep4 stay batched.
        let occupied = HashSet::from(["occupied".to_owned()]);
        let final_indices =
            filter_db_collisions(&plan_indices, &rows, &aliases, &occupied, &HashMap::new());
        assert_eq!(final_indices, vec![3, 4]);

        let scattered =
            scatter_batch_results(rows.len(), &final_indices, vec![(30, 300), (40, 400)]);
        assert_eq!(
            scattered,
            vec![None, None, None, Some((30, 300)), Some((40, 400))]
        );
    }

    #[test]
    fn db_shared_existing_content_identity_splits_all_members() {
        let ep1 = episode_row("/tv/s01e01.mkv", Some("g1"), 1, 1);
        let ep2 = episode_row("/tv/s01e02.mkv", Some("g2"), 1, 2);
        let ep3 = episode_row("/tv/s01e03.mkv", Some("g3"), 1, 3);
        let ep4 = episode_row("/tv/s01e04.mkv", Some("g4"), 1, 4);
        let rows = [&ep1, &ep2, &ep3, &ep4];
        let aliases = vec![
            EntityUserDataKeys {
                canonical_key: "episode:tmdb:1:s1e1".into(),
                alias_keys: vec![],
            },
            EntityUserDataKeys {
                canonical_key: "episode:tvdb:9:s1e1".into(),
                alias_keys: vec![],
            },
            EntityUserDataKeys {
                canonical_key: "episode:tmdb:1:s1e3".into(),
                alias_keys: vec![],
            },
            EntityUserDataKeys {
                canonical_key: "episode:tmdb:1:s1e4".into(),
                alias_keys: vec![],
            },
        ];
        // Distinct confirmed keys that already point to the same existing content_id 77.
        let existing_owners = HashMap::from([
            ("episode:tmdb:1:s1e1".to_owned(), 77),
            ("episode:tvdb:9:s1e1".to_owned(), 77),
            ("episode:tmdb:1:s1e3".to_owned(), 88),
        ]);
        let final_indices = filter_db_collisions(
            &[0, 1, 2, 3],
            &rows,
            &aliases,
            &HashSet::new(),
            &existing_owners,
        );
        assert_eq!(final_indices, vec![2, 3]);
    }
}
