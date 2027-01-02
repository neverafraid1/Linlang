use super::*;

/// Emby compares tag values case-insensitively but preserves leading and
/// trailing whitespace. Do not reuse the general CSV parser here: it trims
/// values intended for identifier and genre filters.
pub(in crate::browse::items) fn csv_tag_values(value: Option<&str>) -> Vec<String> {
    value
        .unwrap_or_default()
        .split(',')
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect()
}

pub(in crate::browse::items) fn parse_item_years(
    value: Option<&str>,
) -> AppResult<Option<Vec<i32>>> {
    let Some(value) = value else {
        return Ok(None);
    };
    let mut years = Vec::new();
    for raw in value
        .split(',')
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
    {
        let year = raw.parse::<i32>().map_err(|error| {
            let message = match error.kind() {
                std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
                    "Value was either too large or too small for an Int32.".into()
                }
                _ => format!("The input string '{raw}' was not in a correct format."),
            };
            AppError::InvalidBrowseFilter(message)
        })?;
        years.push(year);
    }
    Ok(Some(years))
}

pub(in crate::browse::items) fn parse_any_provider_id_equals(
    value: Option<&str>,
) -> Option<Vec<(String, String)>> {
    value.map(|value| {
        value
            .split(',')
            .filter_map(|raw| {
                let (provider_name, provider_id) = raw.trim().split_once('.')?;
                let provider_name = provider_name.trim();
                let provider_id = provider_id.trim();
                (!provider_name.is_empty() && !provider_id.is_empty())
                    .then(|| (provider_name.to_string(), provider_id.to_string()))
            })
            .collect()
    })
}

pub(in crate::browse::items) fn provider_id_presence_filters(
    query: &ItemsQuery,
) -> Vec<(String, bool)> {
    [
        ("Tmdb", query.has_tmdb_id),
        ("Tvdb", query.has_tvdb_id),
        ("Imdb", query.has_imdb_id),
    ]
    .into_iter()
    .filter_map(|(provider_name, expected)| {
        expected.map(|expected| (provider_name.into(), expected))
    })
    .collect()
}

pub(in crate::browse::items) fn parse_emby_date_bound(
    value: Option<&str>,
    end_of_day: bool,
) -> AppResult<Option<chrono::DateTime<chrono::Utc>>> {
    let Some(raw) = value.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(None);
    };
    if let Ok(parsed) = chrono::DateTime::parse_from_rfc3339(raw) {
        return Ok(Some(parsed.with_timezone(&chrono::Utc)));
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
    ] {
        if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(raw, fmt) {
            return Ok(Some(naive.and_utc()));
        }
    }
    for fmt in ["%Y-%m-%d", "%Y%m%d"] {
        if let Ok(date) = chrono::NaiveDate::parse_from_str(raw, fmt) {
            if !end_of_day {
                return Ok(Some(date.and_time(chrono::NaiveTime::MIN).and_utc()));
            }
            if let Some(end) = date.and_hms_micro_opt(23, 59, 59, 999_999) {
                return Ok(Some(end.and_utc()));
            }
        }
    }
    Err(AppError::InvalidBrowseFilter(format!(
        "String '{raw}' was not recognized as a valid DateTime."
    )))
}

pub(in crate::browse::items) fn apply_metadata_item_filters(
    query: &ItemsQuery,
    item_query: &mut ItemQuery,
) -> AppResult<()> {
    item_query.production_years = parse_item_years(query.years.as_deref())?;
    item_query.any_provider_id_equals =
        parse_any_provider_id_equals(query.any_provider_id_equals.as_deref());
    item_query.provider_id_presence = provider_id_presence_filters(query);
    item_query.has_overview = query.has_overview;
    item_query.has_official_rating = query.has_official_rating;
    item_query.has_parental_rating = query.has_parental_rating;
    item_query.is_special_season = query.is_special_season;
    item_query.is_unaired = query.is_unaired;
    item_query.is_hd = query.is_hd;
    item_query.is_4k = query.is_4k;
    item_query.is_locked = query.is_locked;
    item_query.has_subtitles = query.has_subtitles;
    item_query.min_community_rating = query.min_community_rating;
    item_query.parent_index_number = query.parent_index_number;
    item_query.min_premiere_date =
        parse_emby_date_bound(query.min_premiere_date.as_deref(), false)?;
    item_query.max_premiere_date = parse_emby_date_bound(query.max_premiere_date.as_deref(), true)?;
    item_query.name_starts_with = query
        .name_starts_with
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    item_query.name_starts_with_or_greater = query
        .name_starts_with_or_greater
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    item_query.name_less_than = query
        .name_less_than
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let official_ratings = csv_or_pipe_values(query.official_ratings.as_deref());
    if !official_ratings.is_empty() {
        item_query.official_ratings = Some(official_ratings);
    }
    let video_codecs = csv_values(query.video_codecs.as_deref());
    if !video_codecs.is_empty() {
        item_query.video_codecs = Some(video_codecs);
    }
    let audio_codecs = csv_values(query.audio_codecs.as_deref());
    if !audio_codecs.is_empty() {
        item_query.audio_codecs = Some(audio_codecs);
    }
    let subtitle_codecs = csv_values(query.subtitle_codecs.as_deref());
    if !subtitle_codecs.is_empty() {
        item_query.subtitle_codecs = Some(subtitle_codecs);
    }
    let containers = csv_values(query.containers.as_deref());
    if !containers.is_empty() {
        item_query.containers = Some(containers);
    }

    // These ItemsService flags are independent nullable state fields, not
    // aliases for DTO Type. The reference Emby returns no rows for either
    // value of a missing nullable field (IsMovie, IsSeries, etc.), whereas
    // absent capability flags behave as false (HasTrailer, Is3D, etc.).
    // Linlang currently persists none of these optional capabilities, so
    // preserve the observed distinction rather than silently ignoring them.
    let nullable_state_requested = [
        query.is_movie,
        query.is_series,
        query.is_news,
        query.is_kids,
        query.is_sports,
        query.is_new,
        query.is_premiere,
        query.is_new_or_premiere,
        query.is_repeat,
    ]
    .into_iter()
    .any(|value| value.is_some());
    let missing_capability_required = [
        query.has_theme_song,
        query.has_theme_video,
        query.has_special_feature,
        query.has_trailer,
        query.is_3d,
    ]
    .into_iter()
    .any(|expected| expected == Some(true));
    item_query.force_empty = nullable_state_requested || missing_capability_required;
    Ok(())
}

pub(in crate::browse::items) fn requested_is_favorite(q: &ItemsQuery) -> Option<bool> {
    favorite_filter(q.is_favorite, q.filters.as_deref())
}

pub(in crate::browse::items) fn csv_or_pipe_values(value: Option<&str>) -> Vec<String> {
    let raw = value.unwrap_or_default();
    let delimiter = if raw.contains('|') { '|' } else { ',' };
    raw.split(delimiter)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

fn merge_resolved_facet_names(
    names: &mut Vec<String>,
    resolved: Vec<String>,
    force_empty: &mut bool,
) {
    if resolved.is_empty() && names.is_empty() {
        *force_empty = true;
    } else {
        for name in resolved {
            if !names.contains(&name) {
                names.push(name);
            }
        }
    }
}

/// Shared filter application for both `/Items` and `/Users/{user_id}/Items`.
/// Centralizes type, person, genre/GenreIds, studio/StudioIds, tag, media-type,
/// and ExcludeItemIds filtering so the two routes never drift apart.
pub(super) async fn apply_shared_items_query_filters(
    state: &Browse,
    q: &ItemsQuery,
    query: &mut ItemQuery,
    access: &UserAccessContext,
    exclude_tokens: &[String],
) -> AppResult<()> {
    let (include_types, exclude_types, force_empty) = item_type_filters(
        q.include_item_types.as_deref(),
        q.exclude_item_types.as_deref(),
        q.media_types.as_deref(),
    );
    query.force_empty |= force_empty;
    if include_types.len() == 1 {
        query.item_type = include_types.into_iter().next();
    } else if !include_types.is_empty() {
        query.item_types = Some(include_types);
    }
    if !exclude_types.is_empty() {
        query.exclude_item_types = Some(exclude_types);
    }

    if !exclude_tokens.is_empty() {
        let resolved: Vec<i64> = exclude_tokens
            .iter()
            .filter_map(|token| parse_media_id(token))
            .collect();
        if !resolved.is_empty() {
            query.exclude_ids = Some(resolved);
        }
    }

    apply_person_filters(
        query,
        q.person_ids.as_deref(),
        q.persons.as_deref(),
        q.person_types.as_deref(),
    );

    let mut genres = csv_or_pipe_values(q.genres.as_deref());
    let genre_id_tokens = csv_or_pipe_values(q.genre_ids.as_deref());
    if !genre_id_tokens.is_empty() && !query.force_empty {
        let resolved =
            crate::browse::taxonomy::genre_names_by_ids(state, access, query, &genre_id_tokens)
                .await?;
        merge_resolved_facet_names(&mut genres, resolved, &mut query.force_empty);
    }
    if !genres.is_empty() {
        query.genres = Some(genres);
    }

    let mut studios = csv_or_pipe_values(q.studios.as_deref());
    let studio_id_tokens = csv_or_pipe_values(q.studio_ids.as_deref());
    if !studio_id_tokens.is_empty() && !query.force_empty {
        let resolved =
            crate::browse::taxonomy::studio_names_by_ids(state, access, query, &studio_id_tokens)
                .await?;
        merge_resolved_facet_names(&mut studios, resolved, &mut query.force_empty);
    }
    if !studios.is_empty() {
        query.studios = Some(studios);
    }

    let tags = csv_tag_values(q.tags.as_deref());
    if !tags.is_empty() {
        query.tags = Some(tags);
    }
    let exclude_tags = csv_tag_values(q.exclude_tags.as_deref());
    if !exclude_tags.is_empty() {
        query.exclude_tags = Some(exclude_tags);
    }
    Ok(())
}

pub(in crate::browse::items) fn requested_is_folder(q: &ItemsQuery) -> Option<bool> {
    q.is_folder.or_else(|| {
        if has_item_filter(q.filters.as_deref(), "IsFolder") {
            Some(true)
        } else if has_item_filter(q.filters.as_deref(), "IsNotFolder") {
            Some(false)
        } else {
            None
        }
    })
}

#[derive(Clone, Debug)]
pub(in crate::browse::items) enum RequestedItemId {
    Resource(i64),
    SystemRoot(SystemRootItem),
}

/// Emby owns these two generic `/Items?Ids=` results independently of any
/// persisted library or media entry. The user-scoped list route deliberately
/// does not return them; only the unscoped item query projects them here.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::browse::items) enum SystemRootItem {
    Aggregate,
    User,
}

impl SystemRootItem {
    pub(in crate::browse::items) fn from_id(value: &str) -> Option<Self> {
        match value {
            "1" => Some(Self::Aggregate),
            "2" => Some(Self::User),
            _ => None,
        }
    }

    pub(in crate::browse::items) fn id(self) -> &'static str {
        match self {
            Self::Aggregate => "1",
            Self::User => "2",
        }
    }

    pub(in crate::browse::items) fn item_type(self) -> &'static str {
        match self {
            Self::Aggregate => "AggregateFolder",
            Self::User => "UserRootFolder",
        }
    }

    pub(in crate::browse::items) fn name(self) -> &'static str {
        match self {
            Self::Aggregate => "root",
            Self::User => "Media Folders",
        }
    }
}

#[derive(Default)]
pub(in crate::browse::items) struct RequestedItemIds {
    pub(in crate::browse::items) entries: Vec<RequestedItemId>,
    pub(in crate::browse::items) resources: Vec<i64>,
}

impl RequestedItemIds {
    pub(in crate::browse::items) fn has_system_roots(&self) -> bool {
        self.entries
            .iter()
            .any(|entry| matches!(entry, RequestedItemId::SystemRoot(_)))
    }
}

pub(in crate::browse::items) fn parse_requested_item_ids(
    value: Option<&str>,
) -> AppResult<RequestedItemIds> {
    let mut requested = RequestedItemIds::default();
    for id in csv_values(value) {
        if let Some(root) = SystemRootItem::from_id(&id) {
            requested.entries.push(RequestedItemId::SystemRoot(root));
        } else if let Ok(resource_id) = id.parse::<i64>() {
            requested
                .entries
                .push(RequestedItemId::Resource(resource_id));
            requested.resources.push(resource_id);
        } else {
            return Err(AppError::InvalidMediaId);
        }
    }
    Ok(requested)
}

pub(in crate::browse::items) fn external_list_filters_from_items_query(
    q: &ItemsQuery,
    mut query: ItemQuery,
) -> emby_catalog::charts::ExternalListEvalFilters<'_> {
    // Rank, state, and presentation filters run on the whole chart, including
    // missing entries. Only the remaining metadata predicates run in local SQL.
    let include_item_types = query
        .item_types
        .take()
        .unwrap_or_else(|| query.item_type.take().into_iter().collect());
    query.name_contains = None;
    query.name_starts_with = None;
    query.name_starts_with_or_greater = None;
    query.name_less_than = None;
    query.sort_by = None;
    query.sort_order = None;
    emby_catalog::charts::ExternalListEvalFilters {
        search_term: q.normalized_search_term(),
        name_starts_with: q.name_starts_with.as_deref(),
        name_starts_with_or_greater: q.name_starts_with_or_greater.as_deref(),
        name_less_than: q.name_less_than.as_deref(),
        sort_by: q.sort_by.as_deref(),
        sort_order: q.sort_order.as_deref(),
        include_item_types,
        exclude_item_types: query.exclude_item_types.take().unwrap_or_default(),
        years: query.production_years.take(),
        genres: query.genres.take().unwrap_or_default(),
        studios: query.studios.take().unwrap_or_default(),
        min_community_rating: query.min_community_rating.take(),
        ids: query.ids.take(),
        is_played: query.is_played.take(),
        is_favorite: query.is_favorite.take(),
        is_resumable: query.is_resumable.take(),
        is_folder: query.is_folder.take(),
        exclude_ids: query.exclude_ids.take().unwrap_or_default(),
        start_index: std::mem::take(&mut query.start_index),
        limit: query.limit.take(),
        local_only: false,
        metadata: query,
    }
}
