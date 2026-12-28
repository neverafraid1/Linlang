//! Person records and scoped lookup, shared by item detail and portrait reads.
use crate::{
    access::{AccessService, find_person_record_for_user},
    item_dto::public_person_id,
    ordering::{MixedItem, compare_optional, item_sort_clauses},
    presentation::{emby_date, parse_emby_datetime, stable_tag},
    projection::{ItemProjection, project_item_dto_with_image_options},
};
use chrono::{DateTime, Datelike, Utc};
use emby_db::repo::{SortKey, SortSpec, items::ItemQuery, people::PersonPageCandidate};
use emby_db::repo::{VisibilityPolicy, people};
use emby_dto::{base_item::BaseItemDto, enums::MediaStreamType};
use emby_dto::{base_item::BaseItemPerson, media_source::ExternalUrl};
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[derive(Clone, Copy)]
pub struct PeopleContext<'a> {
    pub access: AccessService<'a>,
    pub server_id: &'a str,
}

#[derive(Clone)]
pub struct PersonRecord {
    pub person: BaseItemPerson,
    pub image_url: Option<String>,
    pub image_path: Option<String>,
    pub provider_ids: Option<HashMap<String, String>>,
    pub overview: Option<String>,
    pub external_urls: Vec<ExternalUrl>,
    pub premiere_date: Option<chrono::DateTime<chrono::Utc>>,
    pub production_locations: Vec<String>,
    pub date_created: Option<chrono::DateTime<chrono::Utc>>,
    pub date_modified: Option<chrono::DateTime<chrono::Utc>>,
}

pub fn decode_provider_ids(person_id: i64, value: Value) -> Option<HashMap<String, String>> {
    if value.is_null() {
        return None;
    }
    serde_json::from_value(value).map_err(|error| {
        tracing::warn!(%person_id, field = "provider_ids", %error, "Corrupt person JSONB column");
    }).ok()
}

pub fn person_record_from_stored(stored: people::PersonRow) -> PersonRecord {
    let person_id = stored.id;
    let provider_ids = decode_provider_ids(person_id, stored.provider_ids);
    let external_urls =
        crate::item_dto::decode_jsonb_or_default(person_id, "external_urls", stored.external_urls);
    let production_locations = crate::item_dto::decode_jsonb_or_default(
        person_id,
        "production_locations",
        stored.production_locations,
    );
    PersonRecord {
        person: BaseItemPerson {
            name: Some(stored.name),
            id: Some(stored.identity_key),
            public_id: Some(stored.id.to_string()),
            primary_image_tag: stored.primary_image_tag,
            ..Default::default()
        },
        image_url: stored.image_url,
        image_path: stored.image_path,
        provider_ids,
        overview: stored.overview,
        external_urls,
        premiere_date: stored.premiere_date,
        production_locations,
        date_created: Some(stored.date_created),
        date_modified: Some(stored.date_modified),
    }
}

pub async fn find_person_record(
    pool: &emby_db::PgPool,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    id_or_name: &str,
) -> emby_db::DbResult<Option<PersonRecord>> {
    if let Ok(person_id) = id_or_name.parse::<i64>() {
        return Ok(
            people::get_by_id_in_libraries(pool, person_id, library_ids, policy)
                .await?
                .map(person_record_from_stored),
        );
    }
    if let Some(person) =
        people::get_by_identity_in_libraries(pool, id_or_name, library_ids, policy).await?
    {
        return Ok(Some(person_record_from_stored(person)));
    }
    Ok(
        people::get_by_name_in_libraries(pool, id_or_name, library_ids, policy)
            .await?
            .map(person_record_from_stored),
    )
}

pub async fn find_person_item_dto_for_user(
    context: PeopleContext<'_>,
    user_id: Uuid,
    id_or_name: &str,
) -> emby_db::DbResult<Option<BaseItemDto>> {
    let Some(record) = find_person_record_for_user(context.access, user_id, id_or_name).await?
    else {
        return Ok(None);
    };
    Ok(Some(person_record_to_dto(record, Some(context.server_id))))
}

pub fn person_record_to_dto(record: PersonRecord, server_id: Option<&str>) -> BaseItemDto {
    let id = public_person_id(&record.person).or(record.person.id.clone());
    let date_created = record.date_created.as_ref().map(|value| emby_date(*value));
    let date_modified = record.date_modified.as_ref().map(|value| emby_date(*value));
    let name = record.person.name.clone();
    let raw_person_id = record.person.id.as_deref().unwrap_or_default();
    let presentation_unique_key = format!(
        "{}{}",
        stable_tag(&format!("person-id:{raw_person_id}")),
        stable_tag(&format!(
            "person-name:{}",
            name.as_deref().unwrap_or_default()
        ))
    );
    let primary_image_tag = record.person.primary_image_tag.clone();
    let mut image_tags = HashMap::new();
    if let Some(tag) = primary_image_tag.clone() {
        image_tags.insert("Primary".into(), tag);
    }

    BaseItemDto {
        name: name.clone(),
        server_id: server_id.map(str::to_string),
        id: id.clone(),
        etag: id
            .as_deref()
            .or(record.person.name.as_deref())
            .map(stable_tag),
        provider_ids: person_provider_ids_for_emby(record.provider_ids),
        date_created: date_created.clone(),
        date_modified,
        sort_name: name.clone(),
        forced_sort_name: name,
        presentation_unique_key: Some(presentation_unique_key),
        is_folder: Some(false),
        item_type: Some("Person".into()),
        primary_image_tag: primary_image_tag.clone(),
        primary_image_item_id: if primary_image_tag.is_some() {
            id.clone()
        } else {
            None
        },
        image_tags,
        primary_image_aspect_ratio: if primary_image_tag.is_some() {
            Some(2.0 / 3.0)
        } else {
            None
        },
        overview: record.overview,
        premiere_date: record.premiere_date.map(emby_date),
        production_year: record.premiere_date.map(|date| date.year()),
        production_locations: record.production_locations,
        external_urls: record.external_urls,
        display_preferences_id: id,
        can_delete: Some(false),
        can_download: Some(false),
        ..Default::default()
    }
}

pub fn person_provider_ids_for_emby(
    provider_ids: Option<HashMap<String, String>>,
) -> Option<HashMap<String, String>> {
    let mut provider_ids = provider_ids?;
    let mut tmdb_value = None;
    provider_ids.retain(|key, value| {
        if key.eq_ignore_ascii_case("tmdb") {
            if key == "tmdb" || tmdb_value.is_none() {
                tmdb_value = Some(value.clone());
            }
            false
        } else {
            true
        }
    });
    if let Some(value) = tmdb_value {
        provider_ids.insert("tmdb".into(), value);
    }
    Some(provider_ids)
}

/// Shared metadata predicate for explicit Ids and the narrow fallback page.
struct PersonFilterFields<'a> {
    name: Option<&'a str>,
    sort_name: Option<&'a str>,
    production_year: Option<i32>,
    premiere_date: Option<DateTime<Utc>>,
    provider_ids: Option<&'a HashMap<String, String>>,
    has_overview: bool,
    has_official_rating: bool,
    has_subtitles: bool,
}

pub fn virtual_person_matches_item_query(person: &BaseItemDto, query: &ItemQuery) -> bool {
    let present = |text: Option<&str>| text.is_some_and(|value| !value.trim().is_empty());
    matches_person_metadata(
        PersonFilterFields {
            name: person.name.as_deref(),
            sort_name: person.sort_name.as_deref(),
            production_year: person.production_year,
            premiere_date: person
                .premiere_date
                .as_deref()
                .and_then(parse_emby_datetime),
            provider_ids: person.provider_ids.as_ref(),
            has_overview: present(person.overview.as_deref()),
            has_official_rating: present(person.official_rating.as_deref()),
            has_subtitles: person
                .media_streams
                .iter()
                .any(|stream| stream.stream_type == Some(MediaStreamType::Subtitle)),
        },
        query,
    )
}

fn matches_person_metadata(person: PersonFilterFields<'_>, query: &ItemQuery) -> bool {
    if let Some(year) = query.production_year
        && person.production_year != Some(year)
    {
        return false;
    }
    if let Some(years) = query.production_years.as_ref()
        && !years.is_empty()
        && !person
            .production_year
            .is_some_and(|year| years.contains(&year))
    {
        return false;
    }

    let provider_ids = person.provider_ids;
    let provider_matches = |provider_name: &str, provider_id: &str| {
        provider_ids.is_some_and(|provider_ids| {
            provider_ids.iter().any(|(key, value)| {
                key.eq_ignore_ascii_case(provider_name)
                    && value.trim().eq_ignore_ascii_case(provider_id.trim())
            })
        })
    };
    let provider_present = |provider_name: &str| {
        provider_ids.is_some_and(|provider_ids| {
            provider_ids.iter().any(|(key, value)| {
                key.eq_ignore_ascii_case(provider_name) && !value.trim().is_empty()
            })
        })
    };

    if let Some(provider_filters) = query.any_provider_id_equals.as_ref()
        && (provider_filters.is_empty()
            || !provider_filters
                .iter()
                .any(|(provider_name, provider_id)| provider_matches(provider_name, provider_id)))
    {
        return false;
    }
    if query
        .provider_id_presence
        .iter()
        .any(|(provider_name, expected)| provider_present(provider_name) != *expected)
    {
        return false;
    }
    if query
        .has_overview
        .is_some_and(|expected| person.has_overview != expected)
        || query
            .has_official_rating
            .is_some_and(|expected| person.has_official_rating != expected)
        || query
            .has_subtitles
            .is_some_and(|expected| person.has_subtitles != expected)
    {
        return false;
    }
    // Real Emby does not apply HasParentalRating to virtual Person records;
    // it leaves the person result set unchanged for either boolean value.
    if query.is_special_season.is_some() {
        return false;
    }
    if let Some(expected) = query.is_unaired {
        let Some(premiere_date) = person.premiere_date else {
            return false;
        };
        if (premiere_date > chrono::Utc::now()) != expected {
            return false;
        }
    }
    if let Some(expected) = query.is_folder
        && expected
    {
        return false;
    }
    if query.is_played == Some(true) {
        return false;
    }
    if query.parental_rating_limit.is_some_and(|limit| limit < 0) {
        return false;
    }
    if query
        .min_premiere_date
        .is_some_and(|min| person.premiere_date.is_none_or(|date| date < min))
        || query
            .max_premiere_date
            .is_some_and(|max| person.premiere_date.is_none_or(|date| date > max))
    {
        return false;
    }
    if let Some(prefix) = query.name_starts_with.as_deref() {
        let lower = prefix.to_lowercase();
        if ![person.name, person.sort_name]
            .into_iter()
            .flatten()
            .any(|name| name.to_lowercase().starts_with(&lower))
        {
            return false;
        }
    }
    if query.name_starts_with_or_greater.is_some() || query.name_less_than.is_some() {
        let sort_text = person
            .sort_name
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .or(person.name)
            .unwrap_or_default()
            .to_lowercase();
        if query
            .name_starts_with_or_greater
            .as_ref()
            .is_some_and(|bound| sort_text < bound.to_lowercase())
            || query
                .name_less_than
                .as_ref()
                .is_some_and(|bound| sort_text >= bound.to_lowercase())
        {
            return false;
        }
    }
    if query
        .audio_codecs
        .as_ref()
        .is_some_and(|codecs| !codecs.is_empty())
        || query
            .subtitle_codecs
            .as_ref()
            .is_some_and(|codecs| !codecs.is_empty())
        || query.parent_index_number.is_some()
    {
        return false;
    }
    if query
        .genres
        .as_ref()
        .is_some_and(|genres| !genres.is_empty())
        || query
            .studios
            .as_ref()
            .is_some_and(|studios| !studios.is_empty())
        || query.tags.as_ref().is_some_and(|tags| !tags.is_empty())
        || (query.policy_tag_blocking_mode_inclusive
            && query
                .policy_blocked_tags
                .as_ref()
                .is_some_and(|tags| !tags.is_empty()))
    {
        return false;
    }

    true
}

pub fn can_page_virtual_people_in_database(query: &ItemQuery) -> bool {
    let sort_spec = SortSpec::parse(query.sort_by.as_deref(), query.sort_order.as_deref());
    let sql_supported_sort = sort_spec.clauses.iter().all(|clause| {
        matches!(
            clause.key,
            SortKey::SortName
                | SortKey::Name
                | SortKey::DateCreated
                | SortKey::DateLastContentAdded
        )
    });

    sql_supported_sort
        && query.production_year.is_none()
        && query.production_years.is_none()
        && query.any_provider_id_equals.is_none()
        && query.provider_id_presence.is_empty()
        && query.has_overview.is_none()
        && query.has_official_rating.is_none()
        && query.has_subtitles.is_none()
        && query.is_special_season.is_none()
        && query.is_unaired.is_none()
        && query.is_folder != Some(true)
        && query.is_played != Some(true)
        && !query.parental_rating_limit.is_some_and(|limit| limit < 0)
        && query.min_premiere_date.is_none()
        && query.max_premiere_date.is_none()
        && query.name_starts_with.is_none()
        && query.name_starts_with_or_greater.is_none()
        && query.name_less_than.is_none()
        && query.parent_index_number.is_none()
        && query.audio_codecs.is_none()
        && query.subtitle_codecs.is_none()
        && query.exclude_ids.as_ref().is_none_or(Vec::is_empty)
        && query.genres.as_ref().is_none_or(Vec::is_empty)
        && query.studios.as_ref().is_none_or(Vec::is_empty)
        && query.tags.as_ref().is_none_or(Vec::is_empty)
        && !(query.policy_tag_blocking_mode_inclusive
            && query
                .policy_blocked_tags
                .as_ref()
                .is_some_and(|tags| !tags.is_empty()))
}

fn person_matches_query(
    name: &str,
    search_term: Option<&str>,
    enable_chinese_search: bool,
) -> bool {
    let Some(term) = search_term else {
        return true;
    };
    if enable_chinese_search {
        emby_core::chinese::matches_chinese_search(&[Some(name)], term)
    } else {
        name.to_ascii_lowercase()
            .contains(&term.to_ascii_lowercase())
    }
}

fn filter_and_sort_people(
    candidates: &mut Vec<PersonPageCandidate>,
    query: &ItemQuery,
    search_term: Option<&str>,
    exclude_tokens: &[String],
) {
    // Only the decimal public ID (without padding) is a Person exclusion.
    let excluded: HashSet<_> = exclude_tokens
        .iter()
        .filter_map(|token| {
            token
                .parse::<i64>()
                .ok()
                .filter(|id| id.to_string() == *token)
        })
        .collect();
    candidates.retain_mut(|row| {
        if excluded.contains(&row.id)
            || query
                .is_favorite
                .is_some_and(|wanted| row.is_favorite != wanted)
            || !person_matches_query(&row.name, search_term, query.enable_chinese_search)
        {
            return false;
        }
        let providers = person_provider_ids_for_emby(
            row.provider_ids
                .take()
                .and_then(|value| decode_provider_ids(row.id, value)),
        );
        matches_person_metadata(
            PersonFilterFields {
                name: Some(&row.name),
                sort_name: Some(&row.name),
                production_year: row.premiere_date.map(|date| date.year()),
                premiere_date: row.premiere_date,
                provider_ids: providers.as_ref(),
                has_overview: row.has_overview,
                has_official_rating: false,
                has_subtitles: false,
            },
            query,
        )
    });

    // Only identity keys survive paging. Fold names once, after matching, to
    // reproduce the ASCII ordering of the unprojected DTOs without allocating
    // strings in the comparator.
    for row in candidates.iter_mut() {
        row.name.make_ascii_lowercase();
    }
    let clauses = item_sort_clauses(query.sort_by.as_deref(), query.sort_order.as_deref());
    candidates.sort_by(|left, right| {
        for clause in &clauses {
            let desc = clause.direction.is_descending();
            let order = match clause.key {
                SortKey::Name
                | SortKey::SortName
                | SortKey::SeriesPresentation
                | SortKey::SeriesSortName
                | SortKey::Random => compare_optional(Some(&left.name), Some(&right.name), desc),
                SortKey::DateCreated | SortKey::DateLastContentAdded => {
                    compare_optional(Some(left.date_created), Some(right.date_created), desc)
                }
                SortKey::DateModified => {
                    compare_optional(Some(left.date_modified), Some(right.date_modified), desc)
                }
                SortKey::PremiereDate => {
                    compare_optional(left.premiere_date, right.premiere_date, desc)
                }
                SortKey::ProductionYear => compare_optional(
                    left.premiere_date.map(|date| date.year()),
                    right.premiere_date.map(|date| date.year()),
                    desc,
                ),
                SortKey::IsFavoriteOrLiked => {
                    compare_optional(Some(left.is_favorite), Some(right.is_favorite), desc)
                }
                // The remaining fields are constant or absent on every Person DTO.
                _ => Ordering::Equal,
            };
            if order != Ordering::Equal {
                return order;
            }
        }
        Ordering::Equal
    });
}

/// The mixed query requests a prefix for its merge. A Person-only query
/// supplies its final offset and limit and needs no second sort or slice.
pub async fn virtual_people_page(
    context: PeopleContext<'_>,
    visibility_user_id: Uuid,
    mut query: ItemQuery,
    exclude_tokens: &[String],
    mixed: bool,
) -> emby_db::DbResult<(Vec<MixedItem>, i64)> {
    let user_id = *query.user_id.get_or_insert(visibility_user_id);
    let library_ids = query.library_ids.as_deref().unwrap_or_default();
    let policy = emby_db::repo::VisibilityPolicy {
        parental_rating_limit: query.parental_rating_limit,
        blocked_tags: query.policy_blocked_tags.as_deref(),
        tag_blocking_mode_inclusive: query.policy_tag_blocking_mode_inclusive,
    };
    let search_term = query
        .name_contains
        .as_deref()
        .map(str::trim)
        .filter(|term| !term.is_empty());
    let mut sorted_favorites = HashSet::new();
    let (rows, total) = if can_page_virtual_people_in_database(&query) && exclude_tokens.is_empty()
    {
        let sort = SortSpec::parse(query.sort_by.as_deref(), query.sort_order.as_deref());
        let filter = query
            .is_favorite
            .map(|is_favorite| people::PeopleFavoriteFilter {
                user_id,
                is_favorite,
                include_item_types: None,
                parent_id: None,
                recursive: true,
                entity_ids: None,
            });
        people::people_page(
            context.access.db,
            library_ids,
            policy,
            filter.as_ref(),
            search_term,
            query.enable_chinese_search,
            sort.is_primary_date_created(),
            sort.primary_direction.is_descending(),
            mixed,
            query.start_index.max(0),
            query.limit.unwrap_or(i64::MAX).max(0),
            !query.skip_total_count,
        )
        .await?
    } else {
        let page = people::filtered_people_page(
            context.access.db,
            library_ids,
            policy,
            &query,
            |candidates| {
                filter_and_sort_people(candidates, &query, search_term, exclude_tokens);
                // The candidate query has already resolved favorites for this
                // sort, including when the wire projection omits UserData.
                if mixed && query.is_favorite.is_none() {
                    sorted_favorites.extend(
                        candidates
                            .iter()
                            .filter(|row| row.is_favorite)
                            .map(|row| row.id),
                    );
                }
            },
        )
        .await?;
        (page.items, page.total_count)
    };
    // Person list projections omit UserData. Keep favorite as a typed sort
    // key, using the predicate or the already loaded candidate value.
    let people = rows
        .into_iter()
        .map(|row| {
            let favorite = query
                .is_favorite
                .unwrap_or_else(|| sorted_favorites.contains(&row.id));
            let dto = person_record_to_dto(person_record_from_stored(row), Some(context.server_id));
            MixedItem::person(dto, favorite)
        })
        .collect();
    Ok((people, total))
}

#[allow(clippy::too_many_arguments)]
pub async fn projected_requested_virtual_people(
    context: PeopleContext<'_>,
    user_id: Uuid,
    requested_ids: &[i64],
    item_query: &ItemQuery,
    fields: Option<&str>,
    enable_images: Option<bool>,
    enable_image_types: Option<&str>,
    image_type_limit: Option<i32>,
) -> emby_db::DbResult<Vec<Value>> {
    if requested_ids.is_empty() {
        return Ok(Vec::new());
    }
    let access = crate::access::UserAccessContext::load(context.access, user_id).await?;
    let server_id = context.server_id;
    Ok(people::get_by_ids_in_libraries(
        context.access.db,
        requested_ids,
        &access.visible_library_ids,
        access.visibility_policy(),
    )
    .await?
    .into_iter()
    .map(person_record_from_stored)
    .map(|record| person_record_to_dto(record, Some(server_id)))
    .filter(|dto| virtual_person_matches_item_query(dto, item_query))
    .map(|dto| {
        project_item_dto_with_image_options(
            dto,
            ItemProjection::Person,
            fields,
            enable_images,
            enable_image_types,
            image_type_limit,
        )
    })
    .collect())
}
