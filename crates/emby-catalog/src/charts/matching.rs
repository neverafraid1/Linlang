use super::*;

pub(super) fn canonical_external_media_type(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "series" | "show" | "tv" | "tvshow" | "tvshows" => "Series",
        _ => "Movie",
    }
}

fn collection_type_allows(collection_type: &str, item_type: &str) -> bool {
    match collection_type.trim().to_ascii_lowercase().as_str() {
        "movies" => item_type.eq_ignore_ascii_case("Movie"),
        "tvshows" => item_type.eq_ignore_ascii_case("Series"),
        _ => true,
    }
}

fn row_matches_tag_policy(row: &MediaItemRow, access: &UserAccessContext) -> bool {
    let Some(policy) = access.tag_visibility_policy.as_ref() else {
        return true;
    };
    let policy_tags: HashSet<String> = policy
        .tags
        .iter()
        .map(|tag| tag.trim().to_lowercase())
        .filter(|tag| !tag.is_empty())
        .collect();
    if policy_tags.is_empty() {
        return true;
    }
    let has_match = row.tags.as_array().is_some_and(|tags| {
        tags.iter().any(|entry| {
            let text = entry
                .as_str()
                .or_else(|| entry.get("Name").and_then(Value::as_str))
                .or_else(|| entry.get("name").and_then(Value::as_str))
                .unwrap_or_default()
                .trim()
                .to_lowercase();
            !text.is_empty() && policy_tags.contains(&text)
        })
    });
    if policy.inclusive {
        has_match
    } else {
        !has_match
    }
}

fn row_matches_user_visibility(
    row: &MediaItemRow,
    visible_physical: &HashSet<i64>,
    access: &UserAccessContext,
) -> bool {
    visible_physical.contains(&row.library_id)
        && emby_db::repo::items::matches_parental_rating_limit(
            row.official_rating.as_deref(),
            access.parental_rating_limit,
        )
        && row_matches_tag_policy(row, access)
}

async fn collect_pinned_entries(
    pool: &emby_db::PgPool,
    list: &ExternalListRow,
    visible_physical_ids: &[i64],
    visible_physical_set: &HashSet<i64>,
    access: &UserAccessContext,
    seen_local_ids: &mut HashSet<i64>,
    seen_entity_ids: &mut HashSet<i64>,
) -> emby_db::DbResult<Vec<ChartEntry>> {
    if list.pinned_item_ids.is_empty() || visible_physical_ids.is_empty() {
        return Ok(Vec::new());
    }
    let pinned_rows = emby_db::repo::items::get_by_ids(pool, &list.pinned_item_ids).await?;
    let mut pinned_by_id: HashMap<i64, MediaItemRow> = pinned_rows
        .into_iter()
        .filter(|row| {
            row_matches_user_visibility(row, visible_physical_set, access)
                && collection_type_allows(&list.collection_type, &row.r#type)
        })
        .map(|row| (row.id, row))
        .collect();
    let mut out = Vec::new();
    for pinned_id in &list.pinned_item_ids {
        if let Some(row) = pinned_by_id.remove(pinned_id)
            && seen_entity_ids.insert(row.entity_id)
            && seen_local_ids.insert(row.id)
        {
            out.push(ChartEntry::Local(Box::new(row)));
        }
    }
    Ok(out)
}

pub(super) async fn assemble_chart_entries(
    pool: &emby_db::PgPool,
    list: &ExternalListRow,
    access: &UserAccessContext,
    visible_physical_ids: &[i64],
) -> emby_db::DbResult<Vec<ChartEntry>> {
    let visible_physical_set: HashSet<i64> = visible_physical_ids.iter().copied().collect();

    let mut seen_local_ids = HashSet::new();
    let mut seen_entity_ids = HashSet::new();
    let mut entries = collect_pinned_entries(
        pool,
        list,
        visible_physical_ids,
        &visible_physical_set,
        access,
        &mut seen_local_ids,
        &mut seen_entity_ids,
    )
    .await?;

    let items = emby_db::repo::external_lists::list_items(pool, list.id).await?;
    let matches = if visible_physical_ids.is_empty() || items.is_empty() {
        HashMap::new()
    } else {
        emby_db::repo::external_lists::match_items_to_local_versions(
            pool,
            &items,
            visible_physical_ids,
            access.visibility_policy(),
        )
        .await?
    };

    let mut matched_version_ids: Vec<i64> = matches.values().copied().collect();
    matched_version_ids.sort_unstable();
    matched_version_ids.dedup();
    let local_by_id: HashMap<i64, MediaItemRow> = if matched_version_ids.is_empty() {
        HashMap::new()
    } else {
        emby_db::repo::items::get_by_ids(pool, &matched_version_ids)
            .await?
            .into_iter()
            .filter(|row| row_matches_user_visibility(row, &visible_physical_set, access))
            .map(|row| (row.id, row))
            .collect()
    };

    for item in items {
        let item_type = canonical_external_media_type(&item.media_type);
        if !collection_type_allows(&list.collection_type, item_type) {
            continue;
        }
        if let Some(row) = matches
            .get(&item.id)
            .and_then(|version_id| local_by_id.get(version_id))
        {
            if seen_entity_ids.insert(row.entity_id) && seen_local_ids.insert(row.id) {
                entries.push(ChartEntry::Local(Box::new(row.clone())));
            }
            continue;
        }
        if list.show_missing_items {
            entries.push(ChartEntry::Virtual(Box::new(item)));
        }
    }

    if let Some(cap) = list.max_items.filter(|&n| n > 0) {
        entries.truncate(cap as usize);
    }
    Ok(entries)
}

pub async fn resolve_external_list_for_library(
    pool: &emby_db::PgPool,
    library_id: i64,
    external_list_id: Option<i64>,
) -> emby_db::DbResult<Option<ExternalListRow>> {
    // An explicit binding may have been deleted or moved since the library
    // was read. Only legacy configurations without an ID use reverse lookup.
    let list = match external_list_id {
        Some(id) => emby_db::repo::external_lists::get_by_id(pool, id).await?,
        None => emby_db::repo::external_lists::get_by_target_library_id(pool, library_id).await?,
    };
    Ok(list.filter(|row| bound_to_library(library_id, &row.output_mode, row.target_library_id)))
}

fn bound_to_library(library_id: i64, output_mode: &str, target_library_id: Option<i64>) -> bool {
    output_mode == "virtual_library" && target_library_id == Some(library_id)
}

#[cfg(test)]
#[test]
fn stale_chart_binding_cannot_follow_a_reassigned_list() {
    assert!(bound_to_library(42, "virtual_library", Some(42)));
    assert!(!bound_to_library(42, "virtual_library", Some(19)));
    assert!(!bound_to_library(42, "virtual_library", None));
    assert!(!bound_to_library(42, "collection", Some(42)));
}

struct ExternalListVisibleSummary {
    visible_physical_ids: Vec<i64>,
    total_entries: i64,
    matched_local_targets: Vec<(i64, i64, &'static str)>,
}

/// Lightweight chart evaluation that computes visible count and matched local
/// `(entity_id, version_id, canonical_type)` targets WITHOUT hydrating full
/// `MediaItemRow` JSONB rows.
async fn summarize_external_list_visible_targets(
    pool: &emby_db::PgPool,
    list: &ExternalListRow,
    viewer: Option<&UserAccessContext>,
) -> emby_db::DbResult<ExternalListVisibleSummary> {
    if let Some(access) = viewer
        && list
            .target_library_id
            .is_none_or(|id| !access.visible_library_ids.contains(&id))
    {
        return Ok(ExternalListVisibleSummary {
            visible_physical_ids: Vec::new(),
            total_entries: 0,
            matched_local_targets: Vec::new(),
        });
    }
    let visible_physical_ids = crate::virtual_libraries::physical_library_ids(
        pool,
        list.source_library_ids.as_deref(),
        viewer,
        None,
    )
    .await?;
    let policy = viewer
        .map(UserAccessContext::visibility_policy)
        .unwrap_or_default();

    let mut ranks = ChartRanks::new(list.max_items);
    let pinned_targets = emby_db::repo::external_lists::filter_visible_pinned_targets(
        pool,
        &list.pinned_item_ids,
        &visible_physical_ids,
        &list.collection_type,
        policy,
    )
    .await?;
    for target in pinned_targets {
        ranks.push(Some((
            target.entity_id,
            target.version_id,
            canonical_external_media_type(&target.media_type),
        )));
        if ranks.full() {
            break;
        }
    }
    if ranks.full() || (visible_physical_ids.is_empty() && !list.show_missing_items) {
        return Ok(ranks.summary(visible_physical_ids));
    }
    let stubs = emby_db::repo::external_lists::list_item_stubs(pool, list.id).await?;
    let matches = if visible_physical_ids.is_empty() || stubs.is_empty() {
        HashMap::new()
    } else {
        emby_db::repo::external_lists::match_items_to_local_targets(
            pool,
            &stubs,
            &visible_physical_ids,
            policy,
        )
        .await?
    };

    for stub in stubs {
        let item_type = canonical_external_media_type(&stub.media_type);
        if !collection_type_allows(&list.collection_type, item_type) {
            continue;
        }
        let local = matches
            .get(&stub.id)
            .map(|target| (target.entity_id, target.version_id, item_type));
        if local.is_some() || list.show_missing_items {
            ranks.push(local);
        }
        if ranks.full() {
            break;
        }
    }
    Ok(ranks.summary(visible_physical_ids))
}

/// Pinned entries and ranked results share one budget. A visible missing
/// title consumes a rank without contributing artwork.
struct ChartRanks {
    cap: i64,
    count: i64,
    entities: HashSet<i64>,
    versions: HashSet<i64>,
    local: Vec<(i64, i64, &'static str)>,
}
impl ChartRanks {
    fn new(max_items: Option<i32>) -> Self {
        Self {
            cap: max_items
                .filter(|&n| n > 0)
                .map(i64::from)
                .unwrap_or(i64::MAX),
            count: 0,
            entities: HashSet::new(),
            versions: HashSet::new(),
            local: Vec::new(),
        }
    }
    fn full(&self) -> bool {
        self.count >= self.cap
    }
    fn push(&mut self, target: Option<(i64, i64, &'static str)>) {
        if self.full() {
            return;
        }
        if let Some((entity, version, kind)) = target {
            if self.entities.contains(&entity) || self.versions.contains(&version) {
                return;
            }
            self.entities.insert(entity);
            self.versions.insert(version);
            self.local.push((entity, version, kind));
        }
        self.count += 1;
    }
    fn summary(self, visible_physical_ids: Vec<i64>) -> ExternalListVisibleSummary {
        ExternalListVisibleSummary {
            visible_physical_ids,
            total_entries: self.count,
            matched_local_targets: self.local,
        }
    }
}

#[cfg(test)]
#[test]
fn chart_covers_share_ranks_with_pins_duplicates_and_missing_entries() {
    let mut ranks = ChartRanks::new(Some(3));
    for entry in [
        Some((1, 11, "Movie")),
        Some((1, 12, "Movie")),
        None,
        Some((2, 22, "Movie")),
        Some((3, 33, "Movie")),
    ] {
        ranks.push(entry);
    }
    let summary = ranks.summary(vec![4]);
    assert_eq!(summary.total_entries, 3);
    assert_eq!(summary.cover_versions(&HashSet::from([11]), 8), [22]);
}

/// Artwork may only use local titles within the actual capped chart. Missing
/// entries still occupy their rank and excluded posters do not expand the chart.
pub(crate) async fn cover_versions(
    pool: &emby_db::PgPool,
    library_id: i64,
    list_id: Option<i64>,
    excluded: &HashSet<i64>,
    limit: usize,
) -> emby_db::DbResult<Vec<i64>> {
    let Some(list) = resolve_external_list_for_library(pool, library_id, list_id).await? else {
        return Ok(vec![]);
    };
    let summary = summarize_external_list_visible_targets(pool, &list, None).await?;
    Ok(summary.cover_versions(excluded, limit))
}
impl ExternalListVisibleSummary {
    fn cover_versions(self, excluded: &HashSet<i64>, limit: usize) -> Vec<i64> {
        self.matched_local_targets
            .into_iter()
            .map(|(_, id, _)| id)
            .filter(|id| !excluded.contains(id))
            .take(limit)
            .collect()
    }
}

pub async fn external_list_visible_count_for_library(
    pool: &emby_db::PgPool,
    library_id: i64,
    external_list_id: Option<i64>,
    access: &UserAccessContext,
) -> emby_db::DbResult<i64> {
    let Some(list) = resolve_external_list_for_library(pool, library_id, external_list_id).await?
    else {
        return Ok(0);
    };
    Ok(
        summarize_external_list_visible_targets(pool, &list, Some(access))
            .await?
            .total_entries,
    )
}

/// Returns `(effective_physical_library_ids, matched_local_targets)` where each
/// target is `(entity_id, primary_version_id)`, optionally filtered to
/// `allowed_lowercase_types`. Used by `/Years`, `/Tags`, `/Genres`, `/Studios`,
/// `/Items/Prefixes`, and `/Shows/NextUp` without hydrating full `MediaItemRow`s.
pub(crate) async fn matched_local_targets_for_library(
    pool: &emby_db::PgPool,
    library_id: i64,
    external_list_id: Option<i64>,
    access: &UserAccessContext,
    allowed_lowercase_types: Option<&[String]>,
) -> emby_db::DbResult<(Vec<i64>, Vec<(i64, i64)>)> {
    let Some(list) = resolve_external_list_for_library(pool, library_id, external_list_id).await?
    else {
        return Ok((Vec::new(), Vec::new()));
    };
    let summary = summarize_external_list_visible_targets(pool, &list, Some(access)).await?;
    let filtered = summary
        .matched_local_targets
        .into_iter()
        .filter(|&(_, _, item_type)| {
            allowed_lowercase_types.is_none_or(|allowed| {
                allowed
                    .iter()
                    .any(|wanted| wanted.eq_ignore_ascii_case(item_type))
            })
        })
        .map(|(entity_id, version_id, _)| (entity_id, version_id))
        .collect();
    Ok((summary.visible_physical_ids, filtered))
}
