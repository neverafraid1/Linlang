use super::*;
use emby_db::repo::external_lists::{self, MatchEntry};

pub(super) fn canonical_external_media_type(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "series" | "show" | "tv" | "tvshow" | "tvshows" => "Series",
        _ => "Movie",
    }
}

/// Evaluates whether a virtual external-list missing entry (which has no local
/// `OfficialRating` and no local `Tags`) may be exposed under `policy`.
///
/// Virtual entries are unrated and tagless:
/// - Negative `MaxParentalRating` blocks even unrated entries (matching SQL).
/// - `BlockUnratedItems` blocks virtual entries whose normalized type
///   (`Movie` or `Series`) falls in a blocked unrated category.
/// - Inclusive `BlockedTags` (`IsTagBlockingModeInclusive: true` with at least
///   one non-blank tag) blocks tagless virtual entries because they cannot
///   satisfy the tag allowlist.
pub fn virtual_entry_allowed_by_policy(
    media_type: &str,
    policy: emby_db::repo::VisibilityPolicy<'_>,
) -> bool {
    if policy.parental_rating_limit.is_some_and(|limit| limit < 0) {
        return false;
    }
    let canonical = canonical_external_media_type(media_type);
    if policy.block_unrated.blocks_item_type(canonical) {
        return false;
    }
    if policy.tag_blocking_mode_inclusive
        && policy
            .blocked_tags
            .is_some_and(|tags| tags.iter().any(|tag| !tag.trim().is_empty()))
    {
        return false;
    }
    true
}

pub(super) fn collection_type_allows(collection_type: &str, item_type: &str) -> bool {
    match collection_type.trim().to_ascii_lowercase().as_str() {
        "movies" => item_type.eq_ignore_ascii_case("Movie"),
        "tvshows" => item_type.eq_ignore_ascii_case("Series"),
        _ => true,
    }
}

fn select_chart_window_for<T: MatchEntry>(
    collection_type: &str,
    max_items: Option<i32>,
    mut entries: Vec<T>,
) -> emby_db::DbResult<Vec<T>> {
    entries.retain(|entry| {
        collection_type_allows(
            collection_type,
            canonical_external_media_type(entry.match_key().1),
        )
    });
    if let Some(cap) = external_lists::validated_max_items(max_items)? {
        entries.truncate(cap);
    }
    Ok(entries)
}

/// Keep the requested upstream ranks before matching local copies. Lowering
/// MaxItems must not promote an old, lower-ranked title when a copy is missing.
pub fn select_chart_window<T: MatchEntry>(
    list: &ExternalListRow,
    entries: Vec<T>,
) -> emby_db::DbResult<Vec<T>> {
    select_chart_window_for(&list.collection_type, list.max_items, entries)
}

#[derive(Clone, Copy)]
pub(super) struct ChartRankSpec<'a> {
    pub id: i64,
    pub collection_type: &'a str,
    pub max_items: Option<i32>,
    pub show_missing_items: bool,
    pub source_library_ids: Option<&'a [i64]>,
    pub pinned_item_ids: &'a [i64],
}

impl<'a> ChartRankSpec<'a> {
    fn from_row(list: &'a ExternalListRow) -> Self {
        Self {
            id: list.id,
            collection_type: &list.collection_type,
            max_items: list.max_items,
            show_missing_items: list.show_missing_items,
            source_library_ids: list.source_library_ids.as_deref(),
            pinned_item_ids: &list.pinned_item_ids,
        }
    }
}

/// The public ID is a version for a local title and the list item ID for
/// a missing title. Both occupy a position in the same ranked sequence.
#[derive(Debug)]
pub(super) struct RankedItem {
    pub id: i64,
    /// Matched entity and content, both from the same visible rank.
    pub local: Option<(i64, i64)>,
    pub media_type: String,
}

pub(super) async fn ranked_items(
    pool: &emby_db::PgPool,
    list: &ExternalListRow,
    visible: &[i64],
    viewer: Option<&UserAccessContext>,
) -> emby_db::DbResult<Vec<RankedItem>> {
    ranked_items_for_spec(pool, ChartRankSpec::from_row(list), visible, viewer).await
}

pub(super) async fn ranked_items_for_spec(
    pool: &emby_db::PgPool,
    spec: ChartRankSpec<'_>,
    visible: &[i64],
    viewer: Option<&UserAccessContext>,
) -> emby_db::DbResult<Vec<RankedItem>> {
    let mut charts = [(spec, ChartRanks::new(spec.max_items)?)];
    rank_chart_specs(pool, &mut charts, visible, viewer).await?;
    let [(_, ranks)] = charts;
    Ok(ranks.items)
}

impl ChartQuery<'_> {
    pub(super) async fn hydrate_items(
        &self,
        pool: &emby_db::PgPool,
        list_id: i64,
        items: Vec<RankedItem>,
        fields: MediaItemFields,
    ) -> emby_db::DbResult<Vec<ChartEntry>> {
        let mut versions = Vec::new();
        let mut missing = Vec::new();
        for item in &items {
            if item.local.is_some() {
                versions.push(item.id);
            } else {
                missing.push(item.id);
            }
        }
        let mut locals = self.local_rows(pool, &versions, fields).await?;
        let mut virtuals: HashMap<_, _> = external_lists::list_items_by_ids(pool, list_id, missing)
            .await?
            .into_iter()
            .map(|row| (row.id, row))
            .collect();
        Ok(items
            .into_iter()
            .filter_map(|item| match item.local {
                Some(entity) => locals
                    .remove(&item.id)
                    .filter(|row| (row.entity_id, row.content_id) == entity)
                    .map(|row| ChartEntry::Local(Box::new(row))),
                None => virtuals
                    .remove(&item.id)
                    .map(|row| ChartEntry::Virtual(Box::new(row))),
            })
            .collect())
    }

    // A scan can rebind a version between matching and projection.
    pub(super) async fn local_rows(
        &self,
        pool: &emby_db::PgPool,
        versions: &[i64],
        fields: MediaItemFields,
    ) -> emby_db::DbResult<HashMap<i64, MediaItemRow>> {
        Ok(emby_db::repo::items::get_visible_by_ids_projected(
            pool,
            versions,
            fields,
            self.access.visibility_policy(),
        )
        .await?
        .into_iter()
        .filter(|row| self.visible_physical_ids.contains(&row.library_id))
        .map(|row| (row.id, row))
        .collect())
    }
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
    items: Vec<RankedItem>,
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
            items: Vec::new(),
        });
    }
    let visible_physical_ids = crate::virtual_libraries::physical_library_ids(
        pool,
        list.source_library_ids.as_deref(),
        viewer,
        None,
    )
    .await?;
    let items = ranked_items(pool, list, &visible_physical_ids, viewer).await?;
    Ok(ExternalListVisibleSummary {
        visible_physical_ids,
        items,
    })
}

/// Only full, synchronized charts have children beyond the backing collection.
/// Batch their lightweight ranks across a BoxSet page, preserving each list's
/// own sources and pin order.
pub(crate) async fn collection_chart_counts(
    pool: &emby_db::PgPool,
    collection_ids: &[i64],
    access: &UserAccessContext,
) -> emby_db::DbResult<HashMap<i64, i64>> {
    let lists = external_lists::get_by_target_collection_ids(pool, collection_ids).await?;
    let mut charts: Vec<_> = lists
        .iter()
        .filter(|list| list.uses_dynamic_projection())
        .map(|list| Ok((list, ChartRanks::new(list.max_items)?)))
        .collect::<emby_db::DbResult<_>>()?;
    if charts.is_empty() {
        return Ok(HashMap::new());
    }
    let visible =
        crate::virtual_libraries::visible_physical_library_ids(pool, None, access).await?;
    charts.retain(|(list, _)| {
        access.is_admin
            || list
                .source_library_ids
                .as_ref()
                .map_or(!visible.is_empty(), |sources| {
                    sources.iter().any(|id| visible.contains(id))
                })
    });
    rank_charts(pool, &mut charts, &visible, Some(access)).await?;
    Ok(charts
        .into_iter()
        .filter_map(|(list, ranks)| {
            list.target_collection_id
                .map(|id| (id, ranks.items.len() as i64))
        })
        .collect())
}

async fn rank_charts<'a>(
    pool: &emby_db::PgPool,
    charts: &mut [(&'a ExternalListRow, ChartRanks)],
    visible: &[i64],
    viewer: Option<&UserAccessContext>,
) -> emby_db::DbResult<()> {
    let mut specs: Vec<(ChartRankSpec<'a>, ChartRanks)> = charts
        .iter_mut()
        .map(|(list, ranks)| (ChartRankSpec::from_row(list), std::mem::take(ranks)))
        .collect();
    rank_chart_specs(pool, &mut specs, visible, viewer).await?;
    for ((_, dst), (_, src)) in charts.iter_mut().zip(specs) {
        *dst = src;
    }
    Ok(())
}

async fn rank_chart_specs(
    pool: &emby_db::PgPool,
    charts: &mut [(ChartRankSpec<'_>, ChartRanks)],
    visible: &[i64],
    viewer: Option<&UserAccessContext>,
) -> emby_db::DbResult<()> {
    let policy = viewer
        .map(UserAccessContext::visibility_policy)
        .unwrap_or_default();
    rank_chart_specs_with_policy(pool, charts, visible, policy).await
}

async fn rank_chart_specs_with_policy(
    pool: &emby_db::PgPool,
    charts: &mut [(ChartRankSpec<'_>, ChartRanks)],
    visible: &[i64],
    policy: emby_db::repo::VisibilityPolicy<'_>,
) -> emby_db::DbResult<()> {
    let pin_ids: Vec<_> = charts
        .iter()
        .flat_map(|(list, _)| list.pinned_item_ids.iter().copied())
        .collect();
    let pins: HashMap<_, _> =
        external_lists::filter_visible_pinned_targets(pool, &pin_ids, visible, "mixed", policy)
            .await?
            .into_iter()
            .map(|pin| (pin.version_id, pin))
            .collect();

    let mut list_ids = Vec::new();
    for (list, ranks) in charts.iter_mut() {
        ranks.pins(*list, &pins, visible);
        if !ranks.full() && (!visible.is_empty() || list.show_missing_items) {
            list_ids.push(list.id);
        }
    }
    let mut grouped = HashMap::<i64, Vec<_>>::new();
    for stub in external_lists::list_item_stubs_for_lists(pool, &list_ids).await? {
        grouped.entry(stub.list_id).or_default().push(stub);
    }
    let windows: Vec<_> = charts
        .iter()
        .map(|(list, _)| {
            select_chart_window_for(
                list.collection_type,
                list.max_items,
                grouped.remove(&list.id).unwrap_or_default(),
            )
        })
        .collect::<emby_db::DbResult<_>>()?;
    let entries: Vec<_> = charts
        .iter()
        .zip(&windows)
        .flat_map(|((list, _), window)| {
            window
                .iter()
                .map(move |stub| (stub, list.source_library_ids))
        })
        .collect();
    let matches =
        external_lists::match_scoped_items_to_local_targets(pool, entries, visible, policy).await?;
    // A locally matched item hidden by `policy` (e.g. parental rating, blocked
    // tag, or unrated policy) must NOT reappear as a virtual missing entry.
    let hidden_local_matches = if policy.is_restricted() && !visible.is_empty() {
        let missing_candidates: Vec<_> = charts
            .iter()
            .zip(&windows)
            .filter(|((list, _), _)| list.show_missing_items)
            .flat_map(|((list, _), window)| {
                window
                    .iter()
                    .filter(|stub| {
                        !matches.contains_key(&stub.id)
                            && virtual_entry_allowed_by_policy(&stub.media_type, policy)
                    })
                    .map(move |stub| (stub, list.source_library_ids))
            })
            .collect();
        if missing_candidates.is_empty() {
            HashMap::new()
        } else {
            external_lists::match_scoped_items_to_local_targets(
                pool,
                missing_candidates,
                visible,
                emby_db::repo::VisibilityPolicy::default(),
            )
            .await?
        }
    } else {
        HashMap::new()
    };
    for ((list, ranks), window) in charts.iter_mut().zip(windows) {
        for stub in window {
            ranks.entry(
                *list,
                policy,
                stub.id,
                stub.media_type,
                matches.get(&stub.id).copied(),
                hidden_local_matches.contains_key(&stub.id),
            );
            if ranks.full() {
                break;
            }
        }
    }
    Ok(())
}

/// Pinned entries and ranked results share one budget. A visible missing
/// title consumes a rank without contributing artwork.
#[derive(Default)]
struct ChartRanks {
    cap: usize,
    contents: HashSet<i64>,
    items: Vec<RankedItem>,
}

impl ChartRanks {
    fn new(max_items: Option<i32>) -> emby_db::DbResult<Self> {
        Ok(Self {
            cap: external_lists::validated_max_items(max_items)?.unwrap_or(usize::MAX),
            ..Default::default()
        })
    }

    fn pins(
        &mut self,
        list: ChartRankSpec<'_>,
        pins: &HashMap<i64, external_lists::PinnedMatchTarget>,
        sources: &[i64],
    ) {
        for pin in list.pinned_item_ids.iter().filter_map(|id| pins.get(id)) {
            if collection_type_allows(list.collection_type, &pin.media_type)
                && sources.contains(&pin.library_id)
                && list
                    .source_library_ids
                    .is_none_or(|ids| ids.contains(&pin.library_id))
            {
                self.push_local(
                    pin.content_id,
                    pin.entity_id,
                    pin.version_id,
                    pin.media_type.as_str(),
                );
            }
        }
    }

    fn entry(
        &mut self,
        list: ChartRankSpec<'_>,
        policy: emby_db::repo::VisibilityPolicy<'_>,
        id: i64,
        kind: String,
        target: Option<external_lists::LocalMatchTarget>,
        hidden: bool,
    ) {
        if let Some(target) = target {
            self.push_local(target.content_id, target.entity_id, target.version_id, kind);
        } else if !hidden
            && list.show_missing_items
            && virtual_entry_allowed_by_policy(&kind, policy)
        {
            self.push_missing(id, kind);
        }
    }

    fn full(&self) -> bool {
        self.items.len() >= self.cap
    }

    fn push_local(&mut self, content: i64, entity: i64, version: i64, kind: impl Into<String>) {
        if !self.full() && self.contents.insert(content) {
            self.items.push(RankedItem {
                id: version,
                local: Some((entity, content)),
                media_type: kind.into(),
            });
        }
    }

    fn push_missing(&mut self, id: i64, media_type: String) {
        if !self.full() {
            self.items.push(RankedItem {
                id,
                local: None,
                media_type,
            });
        }
    }
}

#[cfg(test)]
#[test]
fn chart_covers_share_ranks_with_pins_duplicates_and_missing_entries() -> emby_db::DbResult<()> {
    assert!(ChartRanks::new(Some(0)).is_err());
    let mut ranks = ChartRanks::new(Some(3))?;
    ranks.push_local(100, 1, 11, "Movie");
    ranks.push_local(100, 1, 12, "Movie");
    ranks.push_local(100, 9, 99, "Movie");
    ranks.push_missing(42, "Movie".into());
    ranks.push_local(200, 2, 22, "Movie");
    ranks.push_local(300, 3, 33, "Movie");
    let summary = ExternalListVisibleSummary {
        visible_physical_ids: vec![4],
        items: ranks.items,
    };
    let ids: Vec<_> = summary.items.iter().map(|item| item.id).collect();
    assert_eq!(ids, [11, 42, 22]);
    assert_eq!(
        cover_slots(summary.items),
        [Some((1, 11)), None, Some((2, 22))]
    );
    Ok(())
}

#[cfg(test)]
#[test]
fn virtual_entry_policy_enforces_unrated_negative_limit_and_inclusive_tags() {
    use emby_db::repo::{BlockedUnratedItems, VisibilityPolicy};

    let unrestricted = VisibilityPolicy::default();
    assert!(virtual_entry_allowed_by_policy("movie", unrestricted));
    assert!(virtual_entry_allowed_by_policy("tvshow", unrestricted));

    // Negative MaxParentalRating blocks even unrated virtual entries.
    let neg_limit = VisibilityPolicy {
        parental_rating_limit: Some(-1),
        ..Default::default()
    };
    assert!(!virtual_entry_allowed_by_policy("Movie", neg_limit));
    assert!(!virtual_entry_allowed_by_policy("Series", neg_limit));

    // BlockUnratedItems blocks only matching normalized media categories.
    let block_unrated_movies = VisibilityPolicy {
        block_unrated: BlockedUnratedItems::MOVIE,
        ..Default::default()
    };
    assert!(!virtual_entry_allowed_by_policy(
        "movie",
        block_unrated_movies
    ));
    assert!(virtual_entry_allowed_by_policy("tv", block_unrated_movies));

    let block_unrated_series = VisibilityPolicy {
        block_unrated: BlockedUnratedItems::SERIES,
        ..Default::default()
    };
    assert!(virtual_entry_allowed_by_policy(
        "Movie",
        block_unrated_series
    ));
    assert!(!virtual_entry_allowed_by_policy(
        "tvshows",
        block_unrated_series
    ));

    // Inclusive BlockedTags blocks tagless virtual entries; exclusive allows them.
    let tags = vec!["Kids".to_string()];
    let inclusive = VisibilityPolicy {
        blocked_tags: Some(&tags),
        tag_blocking_mode_inclusive: true,
        ..Default::default()
    };
    assert!(!virtual_entry_allowed_by_policy("Movie", inclusive));
    assert!(!virtual_entry_allowed_by_policy("Series", inclusive));

    let exclusive = VisibilityPolicy {
        blocked_tags: Some(&tags),
        tag_blocking_mode_inclusive: false,
        ..Default::default()
    };
    assert!(virtual_entry_allowed_by_policy("Movie", exclusive));
    assert!(virtual_entry_allowed_by_policy("Series", exclusive));
}

/// Artwork may only use local titles within the actual capped chart. Missing
/// entries still occupy their rank and excluded posters do not expand the chart.
pub(crate) async fn cover_versions(
    pool: &emby_db::PgPool,
    list: &ExternalListRow,
    sources: &[i64],
    policy: emby_db::repo::VisibilityPolicy<'_>,
) -> emby_db::DbResult<Vec<Option<(i64, i64)>>> {
    let mut charts = [(
        ChartRankSpec::from_row(list),
        ChartRanks::new(list.max_items)?,
    )];
    rank_chart_specs_with_policy(pool, &mut charts, sources, policy).await?;
    Ok(cover_slots(
        charts
            .into_iter()
            .next()
            .map_or_else(Vec::new, |(_, ranks)| ranks.items),
    ))
}
pub(crate) fn verified_cover_slots(
    list: &ExternalListRow,
    sources: &[i64],
    policy: emby_db::repo::VisibilityPolicy<'_>,
    pins: &HashMap<i64, external_lists::PinnedMatchTarget>,
    entries: Vec<external_lists::CoverChartRow>,
) -> emby_db::DbResult<Vec<Option<(i64, i64)>>> {
    let spec = ChartRankSpec::from_row(list);
    let mut ranks = ChartRanks::new(spec.max_items)?;
    ranks.pins(spec, pins, sources);
    for row in select_chart_window(list, entries)? {
        let target = match (row.visible, row.content, row.entity, row.version) {
            (Some(true), Some(content_id), Some(entity_id), Some(version_id)) => {
                Some(external_lists::LocalMatchTarget {
                    content_id,
                    entity_id,
                    version_id,
                })
            }
            _ => None,
        };
        ranks.entry(
            spec,
            policy,
            row.id,
            row.media_type,
            target,
            row.visible.is_some(),
        );
        if ranks.full() {
            break;
        }
    }
    Ok(cover_slots(ranks.items))
}

fn cover_slots(items: Vec<RankedItem>) -> Vec<Option<(i64, i64)>> {
    items
        .into_iter()
        .map(|item| item.local.map(|(entity, _)| (entity, item.id)))
        .collect()
}

/// Resolve the current owners together. An explicitly configured list must
/// still own its library, while legacy libraries only have a target ID.
pub async fn library_chart_counts(
    pool: &emby_db::PgPool,
    bindings: &HashMap<i64, Option<i64>>,
    access: &UserAccessContext,
) -> emby_db::DbResult<HashMap<i64, i64>> {
    let ids: Vec<_> = bindings
        .keys()
        .filter(|id| access.visible_library_ids.contains(id))
        .copied()
        .collect();
    let lists = external_lists::get_by_target_library_ids(pool, &ids).await?;
    let mut charts: Vec<_> = lists
        .iter()
        .filter(|list| {
            let Some(expected) = list.target_library_id.and_then(|id| bindings.get(&id)) else {
                return false;
            };
            list.output_mode == "virtual_library" && expected.is_none_or(|id| id == list.id)
        })
        .map(|list| Ok((list, ChartRanks::new(list.max_items)?)))
        .collect::<emby_db::DbResult<_>>()?;
    if charts.is_empty() {
        return Ok(HashMap::new());
    }
    let visible =
        crate::virtual_libraries::visible_physical_library_ids(pool, None, access).await?;
    rank_charts(pool, &mut charts, &visible, Some(access)).await?;
    Ok(charts
        .into_iter()
        .filter_map(|(list, ranks)| {
            list.target_library_id
                .map(|id| (id, ranks.items.len() as i64))
        })
        .collect())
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
        .items
        .into_iter()
        .filter(|item| {
            allowed_lowercase_types.is_none_or(|allowed| {
                allowed
                    .iter()
                    .any(|wanted| wanted.eq_ignore_ascii_case(&item.media_type))
            })
        })
        .filter_map(|item| item.local.map(|(entity_id, _)| (entity_id, item.id)))
        .collect();
    Ok((summary.visible_physical_ids, filtered))
}
