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

const STABLE_NUMERIC_ID_MODULUS: i64 = 2_147_483_647;

fn collect_matching_genre_spellings(
    spellings: Vec<String>,
    parsed_ids: &[i64],
    matched_hash_ids: &mut std::collections::HashSet<i64>,
    resolved_names: &mut Vec<String>,
) {
    for name in spellings {
        let numeric = stable_numeric_id(&format!("genre:{name}"));
        if parsed_ids.binary_search(&numeric).is_ok() {
            matched_hash_ids.insert(numeric);
            if !resolved_names.contains(&name) {
                resolved_names.push(name);
            }
        }
    }
}

fn unresolved_genre_hashes(ids: &[i64], indexed: &[(i64, String)]) -> Vec<i64> {
    let resolved: std::collections::HashSet<_> = indexed.iter().map(|(id, _)| *id).collect();
    ids.iter()
        .copied()
        .filter(|id| (0..STABLE_NUMERIC_ID_MODULUS).contains(id) && !resolved.contains(id))
        .collect()
}

/// Resolve `GenreIds` via indexed `taxonomy_items` first, then narrow any
/// unresolved stable-hash fallback to the current request scope before falling
/// back to the full visible catalog (matching `studio_names_by_ids`).
async fn resolve_genre_names_by_ids(
    state: &Browse,
    access: &UserAccessContext,
    query: &ItemQuery,
    parsed_ids: &[i64],
) -> AppResult<Vec<String>> {
    if parsed_ids.is_empty() {
        return Ok(Vec::new());
    }
    let indexed = emby_db::repo::taxonomy::get_genre_names_by_ids(&state.db, parsed_ids).await?;
    let hash_candidate_ids = unresolved_genre_hashes(parsed_ids, &indexed);
    let mut resolved_names: Vec<_> = indexed.into_iter().map(|(_, name)| name).collect();
    if hash_candidate_ids.is_empty() {
        return Ok(resolved_names);
    }

    let visible = access.visible_library_ids.as_slice();
    let scoped_libraries: Vec<i64> = match (&query.library_id, &query.library_ids) {
        (Some(id), _) if visible.contains(id) => vec![*id],
        (Some(_), _) => return Ok(resolved_names),
        (None, Some(ids)) => ids
            .iter()
            .copied()
            .filter(|id| visible.contains(id))
            .collect(),
        (None, None) => visible.to_vec(),
    };
    let parent = query
        .series_id
        .or(query.season_id)
        .map(|id| (id, true))
        .or_else(|| query.parent_id.map(|id| (id, false)));
    let include = query
        .item_types
        .as_deref()
        .unwrap_or(query.item_type.as_slice());
    let types: Vec<&str> = emby_catalog::taxonomy::VIDEO_ITEM_TYPES
        .iter()
        .copied()
        .filter(|kind| include.is_empty() || include.iter().any(|v| v.as_str() == *kind))
        .collect();

    let mut matched_hash_ids = std::collections::HashSet::new();
    if !scoped_libraries.is_empty() && !types.is_empty() {
        let scoped_spellings = emby_db::repo::taxonomy::visible_facet_spellings(
            &state.db,
            emby_db::repo::taxonomy::TaxonomyKind::Genres,
            &types,
            &scoped_libraries,
            parent,
            access.visibility_policy(),
        )
        .await?;
        collect_matching_genre_spellings(
            scoped_spellings,
            &hash_candidate_ids,
            &mut matched_hash_ids,
            &mut resolved_names,
        );
    }
    let scoped = scoped_libraries.as_slice() != visible
        || parent.is_some()
        || types != emby_catalog::taxonomy::VIDEO_ITEM_TYPES;
    let has_unresolved_hash = hash_candidate_ids
        .iter()
        .any(|id| !matched_hash_ids.contains(id));
    if scoped && has_unresolved_hash {
        let all_genres = crate::browse::taxonomy::visible_facet_spellings(
            state,
            access,
            emby_db::repo::taxonomy::TaxonomyKind::Genres,
        )
        .await?;
        collect_matching_genre_spellings(
            all_genres,
            &hash_candidate_ids,
            &mut matched_hash_ids,
            &mut resolved_names,
        );
    }
    Ok(resolved_names)
}

/// Shared filter application for both `/Items` and `/Users/{user_id}/Items`.
/// Centralizes type, person, genre/GenreIds, studio/StudioIds, tag, media-type,
/// and ExcludeItemIds filtering so the two routes never drift apart.
pub(super) async fn apply_shared_items_query_filters(
    state: &Browse,
    q: &ItemsQuery,
    query: &mut ItemQuery,
    access: &UserAccessContext,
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

    let exclude_tokens = csv_values(q.exclude_item_ids.as_deref());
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
        let mut parsed_ids: Vec<i64> = genre_id_tokens
            .iter()
            .filter_map(|token| parse_media_id(token))
            .collect();
        parsed_ids.sort_unstable();
        parsed_ids.dedup();
        let resolved_names = resolve_genre_names_by_ids(state, access, query, &parsed_ids).await?;
        if resolved_names.is_empty() && genres.is_empty() {
            query.force_empty = true;
        } else {
            for name in resolved_names {
                if !genres.contains(&name) {
                    genres.push(name);
                }
            }
        }
    }
    if !genres.is_empty() {
        query.genres = Some(genres);
    }

    let mut studios = csv_or_pipe_values(q.studios.as_deref());
    let studio_id_tokens = csv_or_pipe_values(q.studio_ids.as_deref());
    if !studio_id_tokens.is_empty() && !query.force_empty {
        let resolved_studios =
            crate::browse::taxonomy::studio_names_by_ids(state, access, query, &studio_id_tokens)
                .await?;
        if resolved_studios.is_empty() && studios.is_empty() {
            query.force_empty = true;
        } else {
            studios.extend(resolved_studios);
        }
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

pub(in crate::browse::items) fn external_list_filters_from_items_query<'a>(
    q: &'a ItemsQuery,
    resolved_query: &ItemQuery,
) -> AppResult<(emby_catalog::charts::ExternalListEvalFilters<'a>, bool)> {
    let (include_item_types, exclude_item_types, force_empty) = item_type_filters(
        q.include_item_types.as_deref(),
        q.exclude_item_types.as_deref(),
        q.media_types.as_deref(),
    );
    let years = parse_item_years(q.years.as_deref())?;
    let exclude_ids: Vec<i64> = csv_values(q.exclude_item_ids.as_deref())
        .iter()
        .filter_map(|token| parse_media_id(token))
        .collect();
    let requested_ids = parse_requested_item_ids(q.ids.as_deref())?;
    let ids = (!requested_ids.entries.is_empty()).then_some(requested_ids.resources);
    Ok((
        emby_catalog::charts::ExternalListEvalFilters {
            include_item_types,
            exclude_item_types,
            search_term: q.normalized_search_term(),
            years,
            genres: resolved_query.genres.clone().unwrap_or_default(),
            studios: resolved_query.studios.clone().unwrap_or_default(),
            tags: resolved_query.tags.clone().unwrap_or_default(),
            exclude_tags: resolved_query.exclude_tags.clone().unwrap_or_default(),
            min_community_rating: q.min_community_rating,
            any_provider_id_equals: resolved_query.any_provider_id_equals.clone(),
            provider_id_presence: resolved_query.provider_id_presence.clone(),
            has_overview: resolved_query.has_overview,
            has_official_rating: resolved_query.has_official_rating,
            has_parental_rating: resolved_query.has_parental_rating,
            official_ratings: resolved_query.official_ratings.clone(),
            min_premiere_date: resolved_query.min_premiere_date,
            max_premiere_date: resolved_query.max_premiere_date,
            is_hd: resolved_query.is_hd,
            is_4k: resolved_query.is_4k,
            is_locked: resolved_query.is_locked,
            has_subtitles: resolved_query.has_subtitles,
            video_codecs: resolved_query.video_codecs.clone(),
            audio_codecs: resolved_query.audio_codecs.clone(),
            subtitle_codecs: resolved_query.subtitle_codecs.clone(),
            containers: resolved_query.containers.clone(),
            is_special_season: resolved_query.is_special_season,
            is_unaired: resolved_query.is_unaired,
            parent_index_number: resolved_query.parent_index_number,
            person_ids: resolved_query.person_ids.clone(),
            person_names: resolved_query.person_names.clone(),
            person_types: resolved_query.person_types.clone(),
            ids,
            name_starts_with: q.name_starts_with.as_deref(),
            name_starts_with_or_greater: q.name_starts_with_or_greater.as_deref(),
            name_less_than: q.name_less_than.as_deref(),
            sort_by: q.sort_by.as_deref(),
            sort_order: q.sort_order.as_deref(),
            is_played: played_filter(q.is_played, q.filters.as_deref()),
            is_favorite: requested_is_favorite(q),
            is_resumable: resumable_filter(q.is_resumable, q.filters.as_deref()),
            is_folder: requested_is_folder(q),
            exclude_ids,
            local_only: false,
            start_index: q.start_index.unwrap_or(0),
            limit: q.limit,
        },
        force_empty || resolved_query.force_empty,
    ))
}

#[cfg(test)]
mod genre_tests {
    use super::*;

    #[test]
    fn scoped_hash_completes_mixed_ids_without_full_catalog_fallback() {
        let hash = stable_numeric_id("genre:Drama");
        let indexed = [(42, "Comedy".to_owned())];
        let pending = unresolved_genre_hashes(&[42, hash], &indexed);
        assert_eq!(pending, [hash]);
        let mut matched = std::collections::HashSet::new();
        let mut names = vec!["Comedy".to_owned()];
        collect_matching_genre_spellings(vec!["Drama".into()], &pending, &mut matched, &mut names);
        assert!(pending.iter().all(|id| matched.contains(id)));
        assert_eq!(names, ["Comedy", "Drama"]);
        assert_eq!(unresolved_genre_hashes(&[42, 99], &indexed), [99]);
    }
}
