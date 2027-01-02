use super::*;
use emby_db::repo::items::{ItemQuery, SortKey, SortSpec};

fn has_non_empty_list(values: &Option<Vec<String>>) -> bool {
    values
        .as_deref()
        .is_some_and(|items| items.iter().any(|item| !item.trim().is_empty()))
}

fn is_virtual_known_provider(name: &str) -> bool {
    name.trim().eq_ignore_ascii_case("tmdb") || name.trim().eq_ignore_ascii_case("imdb")
}

fn entry_matches_search(entry: &ChartEntry, needle_lower: &str, enable_chinese: bool) -> bool {
    let (name, original_title): (&str, Option<&str>) = match entry {
        ChartEntry::Local(row) => (row.name.as_str(), row.original_title.as_deref()),
        ChartEntry::Virtual(item) => (item.title.as_str(), item.original_title.as_deref()),
    };
    if name.to_lowercase().contains(needle_lower)
        || original_title.is_some_and(|orig| orig.to_lowercase().contains(needle_lower))
    {
        return true;
    }
    enable_chinese
        && emby_core::chinese::matches_chinese_search(&[Some(name), original_title], needle_lower)
}

fn json_array_contains_any_ci(arr_val: &Value, wanted_lower: &[String]) -> bool {
    arr_val.as_array().is_some_and(|arr| {
        arr.iter().any(|entry| {
            let text = entry
                .as_str()
                .or_else(|| entry.get("Name").and_then(Value::as_str))
                .or_else(|| entry.get("name").and_then(Value::as_str))
                .unwrap_or_default()
                .trim()
                .to_lowercase();
            !text.is_empty() && wanted_lower.iter().any(|w| w == &text)
        })
    })
}

fn entry_sort_key(entry: &ChartEntry, enable_pinyin_sort: bool) -> String {
    let (name, sort_name) = match entry {
        ChartEntry::Local(row) => (row.name.as_str(), row.sort_name.as_deref()),
        ChartEntry::Virtual(item) => (item.title.as_str(), None),
    };
    if enable_pinyin_sort {
        emby_core::chinese::pinyin_sort_key(name, sort_name)
    } else {
        sort_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(name)
            .to_lowercase()
    }
}

enum PrecomputedPrefix {
    NonAsciiAlpha,
    Prefix {
        lower: String,
        pinyin: Option<String>,
    },
}

fn build_prefix_filter(raw: Option<&str>, enable_pinyin_sort: bool) -> Option<PrecomputedPrefix> {
    let prefix = raw.map(str::trim).filter(|s| !s.is_empty())?;
    if enable_pinyin_sort && prefix == "#" {
        return Some(PrecomputedPrefix::NonAsciiAlpha);
    }
    let lower = prefix.to_lowercase();
    let pinyin = if enable_pinyin_sort && !emby_core::chinese::contains_hanzi(prefix) {
        let norm = emby_core::chinese::pinyin_sort_key(prefix, None);
        (!norm.is_empty()).then_some(norm)
    } else {
        None
    };
    Some(PrecomputedPrefix::Prefix { lower, pinyin })
}

fn normalize_sort_bound(raw: Option<&str>, enable_pinyin_sort: bool) -> Option<String> {
    let bound = raw.map(str::trim).filter(|s| !s.is_empty())?;
    Some(if enable_pinyin_sort {
        let key = emby_core::chinese::pinyin_sort_key(bound, None);
        if key.is_empty() {
            bound.to_lowercase()
        } else {
            key
        }
    } else {
        bound.to_lowercase()
    })
}

fn entry_matches_prefix_bounds(entry: &ChartEntry, ctx: &StaticFilterContext<'_>) -> bool {
    if ctx.prefix_filter.is_none() && ctx.lower_bound.is_none() && ctx.upper_bound.is_none() {
        return true;
    }
    let (name, sort_name) = match entry {
        ChartEntry::Local(row) => (row.name.as_str(), row.sort_name.as_deref()),
        ChartEntry::Virtual(item) => (item.title.as_str(), None),
    };
    let cached_sort_key = std::cell::OnceCell::new();
    let get_sort_key = || {
        cached_sort_key
            .get_or_init(|| entry_sort_key(entry, ctx.enable_pinyin_sort))
            .as_str()
    };

    if let Some(ref prefix) = ctx.prefix_filter {
        let matched = match prefix {
            PrecomputedPrefix::NonAsciiAlpha => !get_sort_key()
                .chars()
                .next()
                .is_some_and(|ch| ch.is_ascii_alphabetic()),
            PrecomputedPrefix::Prefix { lower, pinyin } => {
                let direct = name.to_lowercase().starts_with(lower.as_str())
                    || sort_name.is_some_and(|s| s.to_lowercase().starts_with(lower.as_str()));
                direct
                    || pinyin
                        .as_deref()
                        .is_some_and(|norm| get_sort_key().starts_with(norm))
            }
        };
        if !matched {
            return false;
        }
    }
    if let Some(ref norm_bound) = ctx.lower_bound
        && get_sort_key() < norm_bound.as_str()
    {
        return false;
    }
    if let Some(ref norm_bound) = ctx.upper_bound
        && get_sort_key() >= norm_bound.as_str()
    {
        return false;
    }
    true
}

struct StaticFilterContext<'a> {
    filters: &'a ExternalListEvalFilters<'a>,
    search_needle: Option<String>,
    enable_chinese: bool,
    enable_pinyin_sort: bool,
    lowered_genres: Vec<String>,
    lowered_studios: Vec<String>,
    prefix_filter: Option<PrecomputedPrefix>,
    lower_bound: Option<String>,
    upper_bound: Option<String>,
}

impl ExternalListEvalFilters<'_> {
    fn matches_rank(&self, item: &matching::RankedItem) -> bool {
        let matches_type = |kind: &String| kind.eq_ignore_ascii_case(&item.media_type);
        (!self.local_only || item.local.is_some())
            && self.ids.as_ref().is_none_or(|ids| ids.contains(&item.id))
            && !self.exclude_ids.contains(&item.id)
            && (self.include_item_types.is_empty()
                || self.include_item_types.iter().any(matches_type))
            && !self.exclude_item_types.iter().any(matches_type)
    }

    fn has_extended_predicates(&self) -> bool {
        self.metadata.tags.is_some()
            || self.metadata.exclude_tags.is_some()
            || self.metadata.any_provider_id_equals.is_some()
            || !self.metadata.provider_id_presence.is_empty()
            || self.metadata.has_overview.is_some()
            || self.metadata.has_official_rating.is_some()
            || self.metadata.has_parental_rating.is_some()
            || has_non_empty_list(&self.metadata.official_ratings)
            || self.metadata.min_premiere_date.is_some()
            || self.metadata.max_premiere_date.is_some()
            || self.metadata.is_hd.is_some()
            || self.metadata.is_4k.is_some()
            || self.metadata.is_locked.is_some()
            || self.metadata.has_subtitles.is_some()
            || has_non_empty_list(&self.metadata.video_codecs)
            || has_non_empty_list(&self.metadata.audio_codecs)
            || has_non_empty_list(&self.metadata.subtitle_codecs)
            || has_non_empty_list(&self.metadata.containers)
            || self.metadata.is_special_season.is_some()
            || self.metadata.is_unaired.is_some()
            || self.metadata.parent_index_number.is_some()
            || has_non_empty_list(&self.metadata.person_ids)
            || has_non_empty_list(&self.metadata.person_names)
    }

    /// Returns `true` when at least one extended predicate cannot possibly be
    /// satisfied by any virtual missing chart entry (fail-closed for missing
    /// media-file, rating, person, or unsupported provider attributes).
    fn virtual_impossible_for_extended_predicates(&self) -> bool {
        let missing_media_attr = self.metadata.tags.is_some()
            || self.metadata.is_hd.is_some()
            || self.metadata.is_4k.is_some()
            || self.metadata.has_subtitles == Some(true)
            || self.metadata.has_official_rating == Some(true)
            || self.metadata.has_parental_rating == Some(true)
            || self.metadata.is_locked == Some(true)
            || self.metadata.is_special_season.is_some()
            || self.metadata.is_unaired.is_some()
            || self.metadata.parent_index_number.is_some()
            || has_non_empty_list(&self.metadata.official_ratings)
            || has_non_empty_list(&self.metadata.video_codecs)
            || has_non_empty_list(&self.metadata.audio_codecs)
            || has_non_empty_list(&self.metadata.subtitle_codecs)
            || has_non_empty_list(&self.metadata.containers)
            || has_non_empty_list(&self.metadata.person_ids)
            || has_non_empty_list(&self.metadata.person_names);
        if missing_media_attr {
            return true;
        }
        if let Some(pairs) = self.metadata.any_provider_id_equals.as_deref()
            && !pairs
                .iter()
                .any(|(provider, _)| is_virtual_known_provider(provider))
        {
            return true;
        }
        self.metadata
            .provider_id_presence
            .iter()
            .any(|(provider, expected)| *expected && !is_virtual_known_provider(provider))
    }

    fn needs_virtual_extended_metadata(&self) -> bool {
        self.metadata.any_provider_id_equals.is_some()
            || !self.metadata.provider_id_presence.is_empty()
            || self.metadata.has_overview.is_some()
            || self.metadata.min_premiere_date.is_some()
            || self.metadata.max_premiere_date.is_some()
    }

    /// Slice ranks when they already determine membership and order, or the
    /// filtered rows when selection depends on metadata or user data.
    fn page<T>(&self, items: Vec<T>) -> (Vec<T>, i32) {
        let total = i32::try_from(items.len()).unwrap_or(i32::MAX);
        let start = self.start_index.max(0) as usize;
        let take = self.limit.unwrap_or(i64::MAX).max(0) as usize;
        (items.into_iter().skip(start).take(take).collect(), total)
    }
}

// The date parser and PostgreSQL timestamptz both use microsecond precision.
// A year alone proves an inclusive bound only if the entire interval fits.
fn year_matches_premiere_bounds(year: Option<i32>, filters: &ExternalListEvalFilters<'_>) -> bool {
    if filters.metadata.min_premiere_date.is_none() && filters.metadata.max_premiere_date.is_none()
    {
        return true;
    }
    let Some(year) = year else { return false };
    let start = chrono::NaiveDate::from_ymd_opt(year, 1, 1).and_then(|d| d.and_hms_opt(0, 0, 0));
    let end = chrono::NaiveDate::from_ymd_opt(year, 12, 31)
        .and_then(|d| d.and_hms_micro_opt(23, 59, 59, 999_999));
    start.zip(end).is_some_and(|(first, last)| {
        filters
            .metadata
            .min_premiere_date
            .is_none_or(|min| first.and_utc() >= min)
            && filters
                .metadata
                .max_premiere_date
                .is_none_or(|max| last.and_utc() <= max)
    })
}

fn virtual_matches_provider_pair(item: &ExternalListItemRow, provider: &str, value: &str) -> bool {
    let expected = value.trim();
    if expected.is_empty() {
        return false;
    }
    let prov = provider.trim();
    if prov.eq_ignore_ascii_case("tmdb") {
        item.tmdb_id
            .as_deref()
            .map(str::trim)
            .is_some_and(|id| id.eq_ignore_ascii_case(expected))
    } else if prov.eq_ignore_ascii_case("imdb") {
        item.imdb_id
            .as_deref()
            .map(str::trim)
            .is_some_and(|id| id.eq_ignore_ascii_case(expected))
    } else {
        false
    }
}

fn virtual_matches_extended_filters(
    item: &ExternalListItemRow,
    filters: &ExternalListEvalFilters<'_>,
) -> bool {
    if filters.virtual_impossible_for_extended_predicates() {
        return false;
    }
    if let Some(pairs) = filters.metadata.any_provider_id_equals.as_deref()
        && !pairs
            .iter()
            .any(|(provider, value)| virtual_matches_provider_pair(item, provider, value))
    {
        return false;
    }
    for (provider, expected) in &filters.metadata.provider_id_presence {
        let present = if provider.trim().eq_ignore_ascii_case("tmdb") {
            item.tmdb_id
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
        } else if provider.trim().eq_ignore_ascii_case("imdb") {
            item.imdb_id
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
        } else {
            false
        };
        if present != *expected {
            return false;
        }
    }
    if let Some(expected) = filters.metadata.has_overview {
        let has = item
            .overview
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        if has != expected {
            return false;
        }
    }
    year_matches_premiere_bounds(item.production_year, filters)
}

fn build_local_extended_filter_query(
    query: &ChartQuery<'_>,
    filters: &ExternalListEvalFilters<'_>,
    local_version_ids: Vec<i64>,
) -> ItemQuery {
    let mut local_q = ItemQuery {
        ids: Some(local_version_ids),
        order_by_ids: false,
        collapse_media_versions: false,
        skip_total_count: true,
        user_id: Some(query.user_id),
        ..filters.metadata.clone()
    };
    query.access.apply_to_item_query(&mut local_q);
    local_q.library_ids = Some(query.visible_physical_ids.to_vec());
    local_q
}

async fn apply_extended_rank_filters(
    pool: &emby_db::PgPool,
    query: &ChartQuery<'_>,
    filters: &ExternalListEvalFilters<'_>,
    ranks: &mut Vec<matching::RankedItem>,
) -> emby_db::DbResult<()> {
    if !filters.has_extended_predicates() {
        return Ok(());
    }
    let local_ids: Vec<i64> = ranks
        .iter()
        .filter(|rank| rank.local.is_some())
        .map(|rank| rank.id)
        .collect();
    let matched_locals: HashSet<i64> = if local_ids.is_empty() {
        HashSet::new()
    } else {
        let local_q = build_local_extended_filter_query(query, filters, local_ids);
        emby_db::repo::items::query_ordered_version_ids(pool, &local_q)
            .await?
            .into_iter()
            .collect()
    };
    let prune_virtual = filters.virtual_impossible_for_extended_predicates();
    ranks.retain(|rank| {
        if rank.local.is_some() {
            matched_locals.contains(&rank.id)
        } else {
            !prune_virtual
        }
    });
    Ok(())
}

fn entry_matches_static_filters(entry: &ChartEntry, ctx: &StaticFilterContext<'_>) -> bool {
    let filters = ctx.filters;
    if let ChartEntry::Virtual(item) = entry
        && !virtual_matches_extended_filters(item, filters)
    {
        return false;
    }
    let (is_folder, year, rating) = match entry {
        ChartEntry::Local(row) => (row.is_folder, row.production_year, row.community_rating),
        ChartEntry::Virtual(item) => (
            canonical_external_media_type(&item.media_type) == "Series",
            item.production_year,
            item.community_rating,
        ),
    };
    if filters.is_folder.is_some_and(|wanted| is_folder != wanted) {
        return false;
    }
    if filters
        .years
        .as_deref()
        .is_some_and(|years| !years.is_empty() && !year.is_some_and(|y| years.contains(&y)))
    {
        return false;
    }
    if let Some(min_rating) = filters.min_community_rating
        && !rating.is_some_and(|r| r >= min_rating)
    {
        return false;
    }
    if !ctx.lowered_genres.is_empty() {
        let genres_val = match entry {
            ChartEntry::Local(row) => &row.genres,
            ChartEntry::Virtual(item) => &item.genres,
        };
        if !json_array_contains_any_ci(genres_val, &ctx.lowered_genres) {
            return false;
        }
    }
    if !ctx.lowered_studios.is_empty() {
        match entry {
            ChartEntry::Local(row) => {
                if !json_array_contains_any_ci(&row.studios, &ctx.lowered_studios) {
                    return false;
                }
            }
            ChartEntry::Virtual(_) => return false,
        }
    }
    if !entry_matches_prefix_bounds(entry, ctx) {
        return false;
    }
    ctx.search_needle
        .as_deref()
        .is_none_or(|needle| entry_matches_search(entry, needle, ctx.enable_chinese))
}

#[derive(Default, Clone, Copy)]
struct EntryUserState {
    played: bool,
    is_favorite: bool,
    is_resumable: bool,
    play_count: i32,
    last_played_ts: Option<i64>,
}

async fn load_rank_state(
    pool: &emby_db::PgPool,
    query: &ChartQuery<'_>,
    filters: &ExternalListEvalFilters<'_>,
    sort: Option<&SortSpec>,
    ranks: &mut Vec<matching::RankedItem>,
) -> emby_db::DbResult<(HashMap<i64, EntryUserState>, Option<ListUserData>)> {
    if filters.is_played.is_none()
        && filters.is_favorite.is_none()
        && filters.is_resumable.is_none()
        && !sort.is_some_and(SortSpec::needs_user_data)
    {
        return Ok((HashMap::new(), None));
    }
    let played = filters.is_played.is_some()
        || sort.is_some_and(|spec| spec.clauses.iter().any(|key| key.key == SortKey::IsPlayed));
    let local = ranks.iter().filter_map(|rank| {
        let (_, content) = rank.local?;
        Some((
            rank.id,
            content,
            canonical_external_media_type(&rank.media_type),
        ))
    });
    let data = crate::lists::ListEnrichmentTargets::collect(local, played)
        .preload(pool, query.user_id, query.access.visibility_policy())
        .await?;
    let mut states = HashMap::new();
    ranks.retain(|rank| {
        let state = if rank.local.is_some() {
            let ud = data.user_data.get(&rank.id);
            let state = EntryUserState {
                played: data.tv_counts.get(&rank.id).map_or_else(
                    || ud.is_some_and(|d| d.played),
                    |c| c.series_episode_count > 0 && c.unplayed_item_count == 0,
                ),
                is_favorite: ud.is_some_and(|d| d.is_favorite),
                is_resumable: ud.is_some_and(|d| {
                    d.playback_position_ticks > 0 && !d.played && !d.hide_from_resume
                }),
                play_count: ud.map_or(0, |d| d.play_count),
                last_played_ts: ud
                    .and_then(|d| d.last_played_date)
                    .and_then(|dt| dt.timestamp_nanos_opt()),
            };
            states.insert(rank.id, state);
            state
        } else {
            EntryUserState::default()
        };
        filters
            .is_played
            .is_none_or(|wanted| state.played == wanted)
            && filters
                .is_favorite
                .is_none_or(|wanted| state.is_favorite == wanted)
            && filters
                .is_resumable
                .is_none_or(|wanted| state.is_resumable == wanted)
    });
    Ok((states, Some(data)))
}

fn compare_state(
    key: SortKey,
    desc: bool,
    a: EntryUserState,
    b: EntryUserState,
) -> std::cmp::Ordering {
    match key {
        SortKey::DatePlayed => cmp_opt_nulls_last(a.last_played_ts, b.last_played_ts, desc),
        SortKey::PlayCount => apply_direction(a.play_count.cmp(&b.play_count), desc),
        // Emby puts completed titles first in ascending played order.
        SortKey::IsPlayed => apply_direction(b.played.cmp(&a.played), desc),
        SortKey::IsFavoriteOrLiked => apply_direction(a.is_favorite.cmp(&b.is_favorite), desc),
        _ => unreachable!("only user-state keys are compared here"),
    }
}

fn cmp_opt_nulls_last<T: Ord>(a: Option<T>, b: Option<T>, descending: bool) -> std::cmp::Ordering {
    match (a, b) {
        (Some(x), Some(y)) => {
            if descending {
                y.cmp(&x)
            } else {
                x.cmp(&y)
            }
        }
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

fn cmp_opt_f32_nulls_last(a: Option<f32>, b: Option<f32>, descending: bool) -> std::cmp::Ordering {
    match (a.filter(|v| v.is_finite()), b.filter(|v| v.is_finite())) {
        (Some(x), Some(y)) => {
            let ord = x.total_cmp(&y);
            if descending { ord.reverse() } else { ord }
        }
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

struct IndexedChartEntry {
    orig_idx: usize,
    sort_key: String,
    name_key: String,
    rand_key: u64,
    entry: ChartEntry,
}

fn entry_premiere_key(entry: &ChartEntry) -> Option<(i32, Option<DateTime<Utc>>)> {
    use chrono::Datelike;
    match entry {
        ChartEntry::Local(row) => row.premiere_date.map(|date| (date.year(), Some(date))),
        ChartEntry::Virtual(item) => item.production_year.map(|year| (year, None)),
    }
}

fn entry_user_state<'a>(
    entry: &ChartEntry,
    user_states: &'a HashMap<i64, EntryUserState>,
) -> Option<&'a EntryUserState> {
    match entry {
        ChartEntry::Local(r) => user_states.get(&r.id),
        ChartEntry::Virtual(_) => None,
    }
}

fn apply_direction(ord: std::cmp::Ordering, desc: bool) -> std::cmp::Ordering {
    if desc { ord.reverse() } else { ord }
}

fn compare_chart_entry_sort_key(
    key: emby_db::repo::items::SortKey,
    desc: bool,
    a: &IndexedChartEntry,
    b: &IndexedChartEntry,
    user_states: &HashMap<i64, EntryUserState>,
) -> std::cmp::Ordering {
    match key {
        SortKey::SortName | SortKey::SeriesSortName | SortKey::SeriesPresentation => {
            apply_direction(a.sort_key.cmp(&b.sort_key), desc)
        }
        SortKey::Name => apply_direction(a.name_key.cmp(&b.name_key), desc),
        SortKey::ProductionYear => {
            let year = |entry: &ChartEntry| match entry {
                ChartEntry::Local(r) => r.production_year,
                ChartEntry::Virtual(v) => v.production_year,
            };
            cmp_opt_nulls_last(year(&a.entry), year(&b.entry), desc)
        }
        SortKey::CommunityRating | SortKey::CriticRating => {
            let rating = |entry: &ChartEntry| match (key, entry) {
                (SortKey::CriticRating, ChartEntry::Local(r)) => {
                    crate::item_dto::critic_rating(&r.extra_data)
                }
                (SortKey::CriticRating, ChartEntry::Virtual(_)) => None,
                (_, ChartEntry::Local(r)) => r.community_rating,
                (_, ChartEntry::Virtual(v)) => v.community_rating,
            };
            cmp_opt_f32_nulls_last(rating(&a.entry), rating(&b.entry), desc)
        }
        SortKey::PremiereDate => cmp_opt_nulls_last(
            entry_premiere_key(&a.entry),
            entry_premiere_key(&b.entry),
            desc,
        ),
        SortKey::DateCreated | SortKey::DateLastContentAdded => {
            let created = |entry: &ChartEntry| match entry {
                ChartEntry::Local(r) => r.date_created.timestamp_nanos_opt(),
                ChartEntry::Virtual(v) => v.updated_at.timestamp_nanos_opt(),
            };
            cmp_opt_nulls_last(created(&a.entry), created(&b.entry), desc)
        }
        SortKey::DateModified => {
            let modified = |entry: &ChartEntry| match entry {
                ChartEntry::Local(r) => r.date_modified.and_then(|d| d.timestamp_nanos_opt()),
                ChartEntry::Virtual(v) => v.updated_at.timestamp_nanos_opt(),
            };
            cmp_opt_nulls_last(modified(&a.entry), modified(&b.entry), desc)
        }
        SortKey::Runtime => {
            let runtime = |entry: &ChartEntry| match entry {
                ChartEntry::Local(r) => r.run_time_ticks,
                ChartEntry::Virtual(_) => None,
            };
            cmp_opt_nulls_last(runtime(&a.entry), runtime(&b.entry), desc)
        }
        SortKey::OfficialRating => {
            let rating = |entry: &ChartEntry| match entry {
                ChartEntry::Local(r) => Some(emby_db::repo::items::parental_rating_value(
                    r.official_rating.as_deref(),
                )),
                ChartEntry::Virtual(_) => None,
            };
            cmp_opt_nulls_last(rating(&a.entry), rating(&b.entry), desc)
        }
        SortKey::IsFolder => {
            let folder = |entry: &ChartEntry| match entry {
                ChartEntry::Local(r) => r.is_folder,
                ChartEntry::Virtual(v) => canonical_external_media_type(&v.media_type) == "Series",
            };
            apply_direction(folder(&a.entry).cmp(&folder(&b.entry)), desc)
        }
        SortKey::IndexNumber => {
            let idx = |entry: &ChartEntry| match entry {
                ChartEntry::Local(r) => r.index_number,
                ChartEntry::Virtual(v) => Some(v.position),
            };
            cmp_opt_nulls_last(idx(&a.entry), idx(&b.entry), desc)
        }
        SortKey::ParentIndexNumber => {
            let pidx = |entry: &ChartEntry| match entry {
                ChartEntry::Local(r) => r.parent_index_number,
                ChartEntry::Virtual(_) => None,
            };
            cmp_opt_nulls_last(pidx(&a.entry), pidx(&b.entry), desc)
        }
        SortKey::DatePlayed
        | SortKey::PlayCount
        | SortKey::IsPlayed
        | SortKey::IsFavoriteOrLiked => compare_state(
            key,
            desc,
            entry_user_state(&a.entry, user_states)
                .copied()
                .unwrap_or_default(),
            entry_user_state(&b.entry, user_states)
                .copied()
                .unwrap_or_default(),
        ),
        SortKey::Random => a.rand_key.cmp(&b.rand_key),
    }
}

fn sort_chart_entries(
    entries: &mut Vec<ChartEntry>,
    sort_spec: &emby_db::repo::items::SortSpec,
    user_states: &HashMap<i64, EntryUserState>,
    enable_pinyin_sort: bool,
) {
    let random_seed = sort_spec
        .has_random()
        .then(|| chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default() as u64);
    sort_chart_entries_with_seed(
        entries,
        sort_spec,
        user_states,
        enable_pinyin_sort,
        random_seed,
    );
}

fn sort_chart_entries_with_seed(
    entries: &mut Vec<ChartEntry>,
    sort_spec: &emby_db::repo::items::SortSpec,
    user_states: &HashMap<i64, EntryUserState>,
    enable_pinyin_sort: bool,
    random_seed: Option<u64>,
) {
    let needs_sort_name_key = sort_spec.clauses.iter().any(|c| {
        matches!(
            c.key,
            SortKey::SortName | SortKey::SeriesSortName | SortKey::SeriesPresentation
        )
    });
    let needs_name_key = sort_spec.clauses.iter().any(|c| c.key == SortKey::Name);

    let mut indexed: Vec<IndexedChartEntry> = entries
        .drain(..)
        .enumerate()
        .map(|(orig_idx, entry)| {
            let sort_key = if needs_sort_name_key {
                entry_sort_key(&entry, enable_pinyin_sort)
            } else {
                String::new()
            };
            let name_key = if needs_name_key {
                match &entry {
                    ChartEntry::Local(r) => r.name.to_lowercase(),
                    ChartEntry::Virtual(v) => v.title.to_lowercase(),
                }
            } else {
                String::new()
            };
            let rand_key = if let Some(seed) = random_seed {
                let id = match &entry {
                    ChartEntry::Local(r) => r.id,
                    ChartEntry::Virtual(v) => v.id,
                };
                // Mix once-per-request seed + entry id for non-trivial shuffle without external RNG dep
                (id as u64)
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    .wrapping_add(seed ^ (orig_idx as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9))
            } else {
                0
            };
            IndexedChartEntry {
                orig_idx,
                sort_key,
                name_key,
                rand_key,
                entry,
            }
        })
        .collect();

    indexed.sort_by(|a, b| {
        for clause in &sort_spec.clauses {
            let ord = compare_chart_entry_sort_key(
                clause.key,
                clause.direction.is_descending(),
                a,
                b,
                user_states,
            );
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        a.orig_idx.cmp(&b.orig_idx)
    });

    entries.extend(indexed.into_iter().map(|item| item.entry));
}

// Chart membership is already resolved. Only fill matching series that
// need the same visible-episode average exposed by the search projection.
async fn fill_search_runtimes(
    pool: &emby_db::PgPool,
    query: &ChartQuery<'_>,
    entries: &mut [ChartEntry],
) -> emby_db::DbResult<()> {
    let series: Vec<_> = entries
        .iter()
        .filter_map(|entry| match entry {
            ChartEntry::Local(row) if row.r#type == "Series" && row.run_time_ticks.is_none() => {
                Some(row.id)
            }
            _ => None,
        })
        .collect();
    let averages = emby_db::repo::items::get_tv_folder_avg_runtimes(
        pool,
        &series,
        &[],
        query.access.visibility_policy(),
    )
    .await?;
    for entry in entries {
        if let ChartEntry::Local(row) = entry
            && let Some(runtime) = averages.get(&row.id)
        {
            row.run_time_ticks = *runtime;
        }
    }
    Ok(())
}

async fn rehydrate_chart_page_rows(
    pool: &emby_db::PgPool,
    query: &ChartQuery<'_>,
    page: &mut Vec<ChartEntry>,
    preserve_search_runtime: bool,
) -> emby_db::DbResult<()> {
    let ids: Vec<_> = page
        .iter()
        .filter_map(|entry| match entry {
            ChartEntry::Local(row) => Some(row.id),
            ChartEntry::Virtual(_) => None,
        })
        .collect();
    let mut rows = query.local_rows(pool, &ids, query.fields).await?;
    page.retain_mut(|entry| {
        let ChartEntry::Local(row) = entry else {
            return true;
        };
        let Some(mut fresh) = rows.remove(&row.id) else {
            return false;
        };
        if fresh.entity_id != row.entity_id || fresh.content_id != row.content_id {
            return false;
        }
        if preserve_search_runtime {
            fresh.run_time_ticks = row.run_time_ticks;
        }
        **row = fresh;
        true
    });
    Ok(())
}

pub async fn select_chart_page(
    pool: &emby_db::PgPool,
    list: &ExternalListRow,
    query: ChartQuery<'_>,
    filters: &ExternalListEvalFilters<'_>,
    flags: impl Future<Output = crate::SearchSortFlags>,
) -> emby_db::DbResult<(Vec<ChartEntry>, i32, Option<ListUserData>)> {
    let mut ranks =
        matching::ranked_items(pool, list, query.visible_physical_ids, Some(query.access)).await?;
    ranks.retain(|item| filters.matches_rank(item));
    if !ranks.is_empty() {
        apply_extended_rank_filters(pool, &query, filters, &mut ranks).await?;
    }
    if ranks.is_empty() {
        return Ok((Vec::new(), 0, None));
    }

    let search_needle = filters
        .search_term
        .map(str::trim)
        .filter(|term| !term.is_empty())
        .map(str::to_lowercase);
    let has_explicit_sort = filters.limit.is_none_or(|limit| limit > 0)
        && filters.sort_by.is_some_and(|s| !s.trim().is_empty());
    let mut explicit_sort_spec =
        has_explicit_sort.then(|| SortSpec::parse(filters.sort_by, filters.sort_order));
    let (user_states, preloaded) = load_rank_state(
        pool,
        &query,
        filters,
        explicit_sort_spec.as_ref(),
        &mut ranks,
    )
    .await?;
    if let Some(sort) = &explicit_sort_spec
        && sort
            .clauses
            .iter()
            .all(|clause| clause.key.needs_user_data())
    {
        let state = |rank: &matching::RankedItem| {
            rank.local
                .and_then(|_| user_states.get(&rank.id))
                .copied()
                .unwrap_or_default()
        };
        ranks.sort_by(|a, b| {
            let (a, b) = (state(a), state(b));
            sort.clauses
                .iter()
                .fold(std::cmp::Ordering::Equal, |ord, clause| {
                    ord.then_with(|| {
                        compare_state(clause.key, clause.direction.is_descending(), a, b)
                    })
                })
        });
        explicit_sort_spec = None;
    }
    let needs_flags = search_needle.is_some()
        || explicit_sort_spec.is_some()
        || filters.name_starts_with.is_some()
        || filters.name_starts_with_or_greater.is_some()
        || filters.name_less_than.is_some();
    let needs_metadata = needs_flags
        || filters.is_folder.is_some()
        || filters
            .years
            .as_ref()
            .is_some_and(|years| !years.is_empty())
        || filters.min_community_rating.is_some()
        || !filters.genres.is_empty()
        || !filters.studios.is_empty()
        || (filters.needs_virtual_extended_metadata()
            && ranks.iter().any(|rank| rank.local.is_none()));
    if !needs_metadata {
        let (page, total) = filters.page(ranks);
        return Ok((
            query
                .hydrate_items(pool, list.id, page, query.fields)
                .await?,
            total,
            preloaded,
        ));
    }
    let filter_fields = |base: MediaItemFields| MediaItemFields {
        genres: base.genres || !filters.genres.is_empty(),
        studios: base.studios || !filters.studios.is_empty(),
        ..base
    };
    let narrow = filter_fields(MediaItemFields {
        images: false,
        ..MediaItemFields::BASIC
    });
    let full = filter_fields(query.fields);
    let sliced = filters.start_index > 0 || filters.limit.is_some_and(|v| v < ranks.len() as i64);
    let fields = if sliced { narrow } else { full };
    let mut entries = query.hydrate_items(pool, list.id, ranks, fields).await?;
    let (enable_chinese, enable_pinyin_sort) = if needs_flags {
        let flags = flags.await;
        (flags.enable_chinese_search, flags.enable_pinyin_sort)
    } else {
        (false, false)
    };

    let lowered_genres: Vec<String> = filters
        .genres
        .iter()
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    let lowered_studios: Vec<String> = filters
        .studios
        .iter()
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    let filter_ctx = StaticFilterContext {
        filters,
        search_needle,
        enable_chinese,
        enable_pinyin_sort,
        lowered_genres,
        lowered_studios,
        prefix_filter: build_prefix_filter(filters.name_starts_with, enable_pinyin_sort),
        lower_bound: normalize_sort_bound(filters.name_starts_with_or_greater, enable_pinyin_sort),
        upper_bound: normalize_sort_bound(filters.name_less_than, enable_pinyin_sort),
    };
    entries.retain(|entry| entry_matches_static_filters(entry, &filter_ctx));

    let search_runtime = filter_ctx.search_needle.is_some()
        && explicit_sort_spec.as_ref().is_some_and(|sort| {
            sort.clauses
                .iter()
                .any(|clause| clause.key == SortKey::Runtime)
        });
    if search_runtime {
        fill_search_runtimes(pool, &query, &mut entries).await?;
    }
    if let Some(ref sort_spec) = explicit_sort_spec {
        sort_chart_entries(&mut entries, sort_spec, &user_states, enable_pinyin_sort);
    }

    let (mut page, total) = filters.page(entries);
    if fields != full {
        rehydrate_chart_page_rows(pool, &query, &mut page, search_runtime).await?;
    }
    Ok((page, total, preloaded))
}

#[cfg(test)]
#[test]
fn rank_filters_and_paging_preserve_missing_slots_before_hydration() {
    let ranked_page = |start_index, limit, local_only| {
        let filters = ExternalListEvalFilters {
            include_item_types: vec!["movie".into()],
            exclude_ids: vec![33],
            start_index,
            limit: Some(limit),
            local_only,
            ..Default::default()
        };
        let ranks = [
            (11, Some(1), "Movie"),
            (22, Some(2), "Series"),
            (33, Some(3), "Movie"),
            (42, None, "Movie"),
        ]
        .into_iter()
        .map(|(id, entity_id, kind)| matching::RankedItem {
            id,
            local: entity_id.map(|id| (id, id)),
            media_type: kind.into(),
        })
        .filter(|item| filters.matches_rank(item))
        .collect();
        filters.page(ranks)
    };
    let (page, total) = ranked_page(1, 1, false);
    assert_eq!(total, 2);
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].id, 42);
    assert!(page[0].local.is_none());
    let (empty, total) = ranked_page(0, 0, false);
    assert_eq!(total, 2);
    assert!(empty.is_empty());
    let (local, total) = ranked_page(0, 1, true);
    assert_eq!(total, 1);
    assert_eq!(local[0].id, 11);
}

#[cfg(test)]
mod extended_filter_and_sort_tests {
    use super::*;

    fn sample_virtual(
        id: i64,
        title: &str,
        year: Option<i32>,
        tmdb: Option<&str>,
        imdb: Option<&str>,
    ) -> ExternalListItemRow {
        ExternalListItemRow {
            id,
            list_id: 1,
            position: id as i32,
            media_type: "Movie".into(),
            title: title.into(),
            original_title: None,
            production_year: year,
            overview: Some("A chart overview".into()),
            community_rating: Some(8.5),
            tmdb_id: tmdb.map(str::to_owned),
            imdb_id: imdb.map(str::to_owned),
            poster_url: None,
            backdrop_url: None,
            genres: json!(["Sci-Fi"]),
            enriched_language: None,
            updated_at: Utc::now(),
        }
    }

    #[test]
    fn year_only_premieres_require_the_entire_year_inside_the_bounds()
    -> Result<(), chrono::ParseError> {
        for (date, min_ok, max_ok) in [
            ("2023-12-31T23:59:59Z", true, false),
            ("2024-01-01T00:00:00Z", true, false),
            ("2024-02-01T00:00:00Z", false, false),
            ("2024-06-01T00:00:00Z", false, false),
            ("2024-12-31T00:00:00Z", false, false),
            ("2024-12-31T23:59:59.999999Z", false, true),
            ("2025-01-01T00:00:00Z", false, true),
        ] {
            let bound = date.parse::<DateTime<Utc>>()?;
            let min = ExternalListEvalFilters {
                metadata: ItemQuery {
                    min_premiere_date: Some(bound),
                    ..Default::default()
                },
                ..Default::default()
            };
            let max = ExternalListEvalFilters {
                metadata: ItemQuery {
                    max_premiere_date: Some(bound),
                    ..Default::default()
                },
                ..Default::default()
            };
            assert_eq!(year_matches_premiere_bounds(Some(2024), &min), min_ok);
            assert_eq!(year_matches_premiere_bounds(Some(2024), &max), max_ok);
            assert!(!year_matches_premiere_bounds(None, &min));
            assert!(!year_matches_premiere_bounds(None, &max));
        }
        Ok(())
    }

    #[test]
    fn local_chart_predicates_use_exact_item_dates_and_significant_tag_whitespace()
    -> Result<(), chrono::ParseError> {
        let access = UserAccessContext {
            is_admin: false,
            can_download: false,
            can_delete: false,
            stream_limited: false,
            visible_library_ids: vec![1],
            parental_rating_limit: None,
            tag_visibility_policy: None,
            block_unrated: emby_db::repo::BlockedUnratedItems::NONE,
        };
        let query = ChartQuery {
            user_id: Uuid::nil(),
            access: &access,
            visible_physical_ids: &[1],
            fields: MediaItemFields::BASIC,
        };
        let filters = ExternalListEvalFilters {
            metadata: ItemQuery {
                min_premiere_date: Some("2024-06-01T00:00:00Z".parse()?),
                max_premiere_date: Some("2024-12-20T12:34:56Z".parse()?),
                tags: Some(vec![" ".into(), " Drama ".into()]),
                exclude_tags: Some(vec![" Crime ".into()]),
                ..Default::default()
            },
            ..Default::default()
        };
        let local = build_local_extended_filter_query(&query, &filters, vec![42]);
        assert_eq!(local.ids.as_deref(), Some([42].as_slice()));
        assert_eq!(local.min_premiere_date, filters.metadata.min_premiere_date);
        assert_eq!(local.max_premiere_date, filters.metadata.max_premiere_date);
        let exact = "2024-12-20T12:34:56Z".parse::<DateTime<Utc>>()?;
        assert!(local.min_premiere_date.is_some_and(|min| min <= exact));
        assert!(local.max_premiere_date.is_some_and(|max| exact <= max));
        assert!(!year_matches_premiere_bounds(Some(2024), &filters));
        assert!(filters.virtual_impossible_for_extended_predicates());
        assert_eq!(local.tags, filters.metadata.tags);
        assert_eq!(local.exclude_tags, filters.metadata.exclude_tags);
        Ok(())
    }

    #[test]
    fn virtual_extended_filters_evaluate_metadata_and_fail_closed_for_media_fields()
    -> Result<(), chrono::ParseError> {
        let item = sample_virtual(
            100,
            "Interstellar",
            Some(2014),
            Some("157336"),
            Some("tt0816692"),
        );

        // Available metadata predicates match accurately.
        let matching_provider = ExternalListEvalFilters {
            metadata: ItemQuery {
                any_provider_id_equals: Some(vec![("tmdb".into(), "157336".into())]),
                provider_id_presence: vec![
                    ("Tmdb".into(), true),
                    ("Imdb".into(), true),
                    ("Tvdb".into(), false),
                ],
                has_overview: Some(true),
                has_official_rating: Some(false),
                has_parental_rating: Some(false),
                has_subtitles: Some(false),
                is_locked: Some(false),
                min_premiere_date: Some(
                    chrono::DateTime::parse_from_rfc3339("2014-01-01T00:00:00Z")?
                        .with_timezone(&Utc),
                ),
                max_premiere_date: Some(
                    chrono::DateTime::parse_from_rfc3339("2014-12-31T23:59:59.999999Z")?
                        .with_timezone(&Utc),
                ),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(virtual_matches_extended_filters(&item, &matching_provider));

        // Mismatched provider ID or empty malformed provider list rejects.
        assert!(!virtual_matches_extended_filters(
            &item,
            &ExternalListEvalFilters {
                metadata: ItemQuery {
                    any_provider_id_equals: Some(vec![("tmdb".into(), "999".into())]),
                    ..Default::default()
                },
                ..Default::default()
            }
        ));
        assert!(!virtual_matches_extended_filters(
            &item,
            &ExternalListEvalFilters {
                metadata: ItemQuery {
                    any_provider_id_equals: Some(vec![]),
                    ..Default::default()
                },
                ..Default::default()
            }
        ));

        // Unavailable media-file, rating, codec, person, and tvdb-presence predicates fail closed.
        let fail_closed_cases = [
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    is_hd: Some(true),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    is_hd: Some(false),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    is_4k: Some(true),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    has_subtitles: Some(true),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    has_official_rating: Some(true),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    has_parental_rating: Some(true),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    is_locked: Some(true),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    official_ratings: Some(vec!["PG-13".into()]),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    video_codecs: Some(vec!["hevc".into()]),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    audio_codecs: Some(vec!["aac".into()]),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    subtitle_codecs: Some(vec!["srt".into()]),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    containers: Some(vec!["mkv".into()]),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    person_ids: Some(vec!["123".into()]),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    person_names: Some(vec!["Nolan".into()]),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    provider_id_presence: vec![("Tvdb".into(), true)],
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    is_special_season: Some(false),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    is_unaired: Some(false),
                    ..Default::default()
                },
                ..Default::default()
            },
            ExternalListEvalFilters {
                metadata: ItemQuery {
                    parent_index_number: Some(1),
                    ..Default::default()
                },
                ..Default::default()
            },
        ];
        for filters in fail_closed_cases {
            assert!(
                filters.virtual_impossible_for_extended_predicates(),
                "expected virtual_impossible for {filters:?}"
            );
            assert!(!virtual_matches_extended_filters(&item, &filters));
        }
        Ok(())
    }

    #[test]
    fn random_sort_uses_single_request_seed_deterministically() {
        let make_entries = || {
            (1..=6)
                .map(|id| {
                    ChartEntry::Virtual(Box::new(sample_virtual(
                        id,
                        &format!("Title {id}"),
                        Some(2020),
                        None,
                        None,
                    )))
                })
                .collect::<Vec<_>>()
        };
        let sort = SortSpec::parse(Some("Random"), None);
        let mut first = make_entries();
        let mut second = make_entries();
        sort_chart_entries_with_seed(&mut first, &sort, &HashMap::new(), false, Some(0x1234_5678));
        sort_chart_entries_with_seed(
            &mut second,
            &sort,
            &HashMap::new(),
            false,
            Some(0x1234_5678),
        );
        let ids = |entries: &[ChartEntry]| {
            entries
                .iter()
                .map(|e| match e {
                    ChartEntry::Virtual(v) => v.id,
                    ChartEntry::Local(l) => l.id,
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&first), ids(&second));
    }

    #[test]
    fn precomputed_prefix_bounds_and_name_sort_preserve_exact_order() {
        let entries_fn = || {
            vec![
                ChartEntry::Virtual(Box::new(sample_virtual(
                    1,
                    "Charlie",
                    Some(2021),
                    None,
                    None,
                ))),
                ChartEntry::Virtual(Box::new(sample_virtual(2, "alpha", Some(2023), None, None))),
                ChartEntry::Virtual(Box::new(sample_virtual(3, "Bravo", Some(2022), None, None))),
                ChartEntry::Virtual(Box::new(sample_virtual(4, "1917", Some(2019), None, None))),
            ]
        };

        let filters = ExternalListEvalFilters {
            name_starts_with_or_greater: Some("B"),
            name_less_than: Some("D"),
            ..Default::default()
        };
        let ctx = StaticFilterContext {
            filters: &filters,
            search_needle: None,
            enable_chinese: false,
            enable_pinyin_sort: true,
            lowered_genres: Vec::new(),
            lowered_studios: Vec::new(),
            prefix_filter: build_prefix_filter(filters.name_starts_with, true),
            lower_bound: normalize_sort_bound(filters.name_starts_with_or_greater, true),
            upper_bound: normalize_sort_bound(filters.name_less_than, true),
        };
        let kept: Vec<i64> = entries_fn()
            .into_iter()
            .filter(|e| entry_matches_prefix_bounds(e, &ctx))
            .map(|e| match e {
                ChartEntry::Virtual(v) => v.id,
                ChartEntry::Local(l) => l.id,
            })
            .collect();
        assert_eq!(kept, vec![1, 3]);

        // SortKey::Name (case-insensitive) and SortKey::ProductionYear (no name key needed).
        let mut by_name = entries_fn();
        sort_chart_entries_with_seed(
            &mut by_name,
            &SortSpec::parse(Some("Name"), Some("Ascending")),
            &HashMap::new(),
            false,
            None,
        );
        let name_ids: Vec<i64> = by_name
            .iter()
            .map(|e| match e {
                ChartEntry::Virtual(v) => v.id,
                ChartEntry::Local(l) => l.id,
            })
            .collect();
        assert_eq!(name_ids, vec![4, 2, 3, 1]);
    }
}
