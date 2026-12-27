//! Virtual Person records, normalization, filtering, and mixed-list person projection.

use chrono::{DateTime, Datelike, Utc};
use emby_core::error::AppResult;
use emby_db::repo::{
    SortClause, SortKey, SortSpec,
    items::ItemQuery,
    people::{self, PersonPageCandidate},
};
use emby_dto::{
    base_item::{BaseItemDto, BaseItemPerson},
    enums::MediaStreamType,
    media_source::ExternalUrl,
};
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

use super::dto::stable_tag;
use super::projection::{ItemProjection, project_item_dto_with_image_options};
use super::query::{ItemsQuery, csv_values};
use super::update::parse_emby_datetime;
use super::user_data::default_user_data_with_favorite;
use crate::routes::library::emby_date;
use crate::state::ApiState;
pub use emby_app::item_dto::public_person_id;
#[cfg(test)]
pub(super) use emby_app::item_dto::rewrite_person_public_id;
pub(super) use emby_app::item_dto::{normalize_people_for_item, stable_numeric_id};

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

fn decode_provider_ids(person_id: i64, value: Value) -> Option<HashMap<String, String>> {
    if value.is_null() {
        return None;
    }
    serde_json::from_value(value).map_err(|error| {
        tracing::warn!(%person_id, field = "provider_ids", %error, "Corrupt person JSONB column");
    }).ok()
}

pub(crate) fn person_record_from_stored(stored: people::PersonRow) -> PersonRecord {
    let person_id = stored.id;
    let provider_ids = decode_provider_ids(person_id, stored.provider_ids);
    let external_urls =
        super::dto::decode_jsonb_or_default(person_id, "external_urls", stored.external_urls);
    let production_locations = super::dto::decode_jsonb_or_default(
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

pub async fn find_person_record_for_user(
    state: &ApiState,
    user_id: Uuid,
    id_or_name: &str,
) -> AppResult<Option<PersonRecord>> {
    let needle = id_or_name.trim();
    if needle.is_empty() {
        return Ok(None);
    }
    let access = crate::routes::access::UserAccessContext::load(state, user_id).await?;
    let library_ids = &access.visible_library_ids;
    let policy = access.visibility_policy();
    if let Ok(person_id) = needle.parse::<i64>() {
        return Ok(
            people::get_by_id_in_libraries(&state.db, person_id, library_ids, policy)
                .await?
                .map(person_record_from_stored),
        );
    }
    if let Some(person) =
        people::get_by_identity_in_libraries(&state.db, needle, library_ids, policy).await?
    {
        return Ok(Some(person_record_from_stored(person)));
    }
    Ok(
        people::get_by_name_in_libraries(&state.db, needle, library_ids, policy)
            .await?
            .map(person_record_from_stored),
    )
}

pub async fn find_person_item_dto_for_user(
    state: &ApiState,
    user_id: Uuid,
    id_or_name: &str,
) -> AppResult<Option<BaseItemDto>> {
    let Some(record) = find_person_record_for_user(state, user_id, id_or_name).await? else {
        return Ok(None);
    };
    Ok(Some(person_record_to_dto(
        record,
        Some(state.config.server_id.as_str()),
    )))
}

pub(crate) fn person_record_to_dto(record: PersonRecord, server_id: Option<&str>) -> BaseItemDto {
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

pub(super) fn person_provider_ids_for_emby(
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

pub(super) fn should_include_requested_virtual_people(q: &ItemsQuery, user_route: bool) -> bool {
    if requested_item_types_exclude_person(q) {
        return false;
    }
    if user_route {
        return requested_item_types_are_only_person(q);
    }
    let include_types = csv_values(q.include_item_types.as_deref());
    include_types.is_empty() || requested_item_types_include_person(q)
}

pub(super) async fn apply_person_filters(
    state: &ApiState,
    query: &mut ItemQuery,
    person_ids: Option<&str>,
    persons: Option<&str>,
    person_types: Option<&str>,
) -> AppResult<()> {
    let requested_ids = csv_values(person_ids);
    let mut identity_keys = Vec::new();
    let names = csv_values(persons);
    if !requested_ids.is_empty() {
        for id in &requested_ids {
            let person = match id.parse::<i64>() {
                Ok(person_id) => people::get_by_id(&state.db, person_id).await?,
                Err(_) => people::get_by_identity(&state.db, id).await?,
            };
            if let Some(person) = person {
                // Emby public Person IDs are a presentation identifier. Cast
                // credits are keyed by the stable metadata identity, so never
                // leak the decimal ID into the credit predicate. Doing so
                // alongside a display-name OR forces a full cast scan.
                if !identity_keys
                    .iter()
                    .any(|existing| existing == &person.identity_key)
                {
                    identity_keys.push(person.identity_key);
                }
            }
        }
    }
    if !identity_keys.is_empty() {
        query.person_ids = Some(identity_keys);
    } else if !requested_ids.is_empty() {
        // Preserve the normal no-match behavior for an unknown PersonId.
        query.person_ids = Some(vec!["__linlang_missing_person__".into()]);
    }
    if !names.is_empty() {
        query.person_names = Some(names);
    }
    let types = person_type_filter_values(person_types);
    if !types.is_empty() {
        query.person_types = Some(types);
    }
    Ok(())
}

pub(super) fn person_type_filter_values(value: Option<&str>) -> Vec<String> {
    let mut values = csv_values(value);
    if values
        .iter()
        .any(|value| value.eq_ignore_ascii_case("GuestStar"))
        && !values
            .iter()
            .any(|value| value.eq_ignore_ascii_case("Actor"))
    {
        values.push("Actor".into());
    }
    values
}

pub(super) fn requested_item_types_include_person(q: &ItemsQuery) -> bool {
    csv_values(q.include_item_types.as_deref())
        .iter()
        .any(|item_type| item_type.eq_ignore_ascii_case("Person"))
}

pub(super) fn requested_item_types_are_only_person(q: &ItemsQuery) -> bool {
    let item_types = csv_values(q.include_item_types.as_deref());
    item_types.len() == 1 && item_types[0].eq_ignore_ascii_case("Person")
}

pub(super) fn requested_item_types_exclude_person(q: &ItemsQuery) -> bool {
    csv_values(q.exclude_item_types.as_deref())
        .iter()
        .any(|item_type| item_type.eq_ignore_ascii_case("Person"))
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

pub(super) fn virtual_person_matches_item_query(person: &BaseItemDto, query: &ItemQuery) -> bool {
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

pub(super) fn can_page_virtual_people_in_database(query: &ItemQuery) -> bool {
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

async fn person_dtos_with_optional_user_data(
    state: &ApiState,
    user_id: Uuid,
    rows: Vec<people::PersonRow>,
    known_favorite: Option<bool>,
    include_user_data: bool,
) -> AppResult<Vec<BaseItemDto>> {
    let favorites = if include_user_data && known_favorite.is_none() {
        let ids: Vec<_> = rows.iter().map(|row| row.id).collect();
        people::favorite_ids(&state.db, user_id, &ids).await?
    } else {
        HashSet::new()
    };
    let server_id = state.config.server_id.as_str();
    Ok(rows
        .into_iter()
        .map(|row| {
            let id = row.id;
            let mut dto = person_record_to_dto(person_record_from_stored(row), Some(server_id));
            if include_user_data {
                let favorite = known_favorite.unwrap_or_else(|| favorites.contains(&id));
                dto.user_data = Some(default_user_data_with_favorite(favorite));
            }
            dto
        })
        .collect())
}

pub(super) fn should_include_people_in_mixed_items(q: &ItemsQuery, query: &ItemQuery) -> bool {
    if q.parent_id.is_some()
        || q.library_id.is_some()
        || q.ids.is_some()
        || q.is_folder.is_some()
        || query.person_ids.is_some()
        || query.person_names.is_some()
        || query.person_types.is_some()
    {
        return false;
    }

    if requested_item_types_exclude_person(q) {
        return false;
    }

    let include_types = csv_values(q.include_item_types.as_deref());
    if !include_types.is_empty() {
        return requested_item_types_include_person(q);
    }

    match (&query.item_type, &query.item_types) {
        (Some(item_type), _) => item_type.eq_ignore_ascii_case("Person"),
        (_, Some(item_types)) => item_types
            .iter()
            .any(|item_type| item_type.eq_ignore_ascii_case("Person")),
        (None, None) => true,
    }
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

pub(super) fn compare_optional<T: PartialOrd>(
    left: Option<T>,
    right: Option<T>,
    descending: bool,
) -> Ordering {
    match (left, right) {
        (Some(left), Some(right)) if descending => {
            right.partial_cmp(&left).unwrap_or(Ordering::Equal)
        }
        (Some(left), Some(right)) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

pub(super) fn projected_sort_text(item: &Value) -> String {
    item.get("SortName")
        .or_else(|| item.get("Name"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase()
}

pub(super) fn projected_name_text(item: &Value) -> String {
    item.get("Name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase()
}

/// Both the candidate page and the mixed merge break ties by the primary
/// direction, preserving the repository order when names also compare equal.
fn item_sort_clauses(sort_by: Option<&str>, sort_order: Option<&str>) -> Vec<SortClause> {
    let mut spec = SortSpec::parse(sort_by, sort_order);
    if !spec
        .clauses
        .iter()
        .any(|clause| clause.key == SortKey::SortName)
    {
        spec.clauses.push(SortClause {
            key: SortKey::SortName,
            direction: spec.primary_direction,
        });
    }
    spec.clauses
}

pub(super) fn sort_projected_items(
    items: &mut [(Value, ItemProjection)],
    sort_by: Option<&str>,
    sort_order: Option<&str>,
) {
    use emby_db::repo::items::parental_rating_value;

    let clauses = item_sort_clauses(sort_by, sort_order);
    items.sort_by(|(left, _), (right, _)| {
        for clause in &clauses {
            let desc = clause.direction.is_descending();
            let ord = match clause.key {
                SortKey::Name => {
                    let ord = projected_name_text(left).cmp(&projected_name_text(right));
                    if desc { ord.reverse() } else { ord }
                }
                SortKey::DateCreated | SortKey::DateLastContentAdded => compare_optional(
                    left.get("DateCreated").and_then(Value::as_str),
                    right.get("DateCreated").and_then(Value::as_str),
                    desc,
                ),
                SortKey::DateModified => compare_optional(
                    left.get("DateModified").and_then(Value::as_str),
                    right.get("DateModified").and_then(Value::as_str),
                    desc,
                ),
                SortKey::PremiereDate => compare_optional(
                    left.get("PremiereDate").and_then(Value::as_str),
                    right.get("PremiereDate").and_then(Value::as_str),
                    desc,
                ),
                SortKey::ProductionYear => compare_optional(
                    left.get("ProductionYear").and_then(Value::as_i64),
                    right.get("ProductionYear").and_then(Value::as_i64),
                    desc,
                ),
                SortKey::CommunityRating => compare_optional(
                    left.get("CommunityRating").and_then(Value::as_f64),
                    right.get("CommunityRating").and_then(Value::as_f64),
                    desc,
                ),
                SortKey::CriticRating => compare_optional(
                    left.get("CriticRating").and_then(Value::as_f64),
                    right.get("CriticRating").and_then(Value::as_f64),
                    desc,
                ),
                SortKey::Runtime => compare_optional(
                    left.get("RunTimeTicks").and_then(Value::as_i64),
                    right.get("RunTimeTicks").and_then(Value::as_i64),
                    desc,
                ),
                SortKey::OfficialRating => compare_optional(
                    left.get("OfficialRating")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(|value| parental_rating_value(Some(value))),
                    right
                        .get("OfficialRating")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(|value| parental_rating_value(Some(value))),
                    desc,
                ),
                SortKey::IsFolder => {
                    let l = left
                        .get("IsFolder")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let r = right
                        .get("IsFolder")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    if desc { r.cmp(&l) } else { l.cmp(&r) }
                }
                SortKey::IndexNumber => compare_optional(
                    left.get("IndexNumber").and_then(Value::as_i64),
                    right.get("IndexNumber").and_then(Value::as_i64),
                    desc,
                ),
                SortKey::ParentIndexNumber => compare_optional(
                    left.get("ParentIndexNumber").and_then(Value::as_i64),
                    right.get("ParentIndexNumber").and_then(Value::as_i64),
                    desc,
                ),
                SortKey::DatePlayed => compare_optional(
                    left.pointer("/UserData/LastPlayedDate")
                        .and_then(Value::as_str),
                    right
                        .pointer("/UserData/LastPlayedDate")
                        .and_then(Value::as_str),
                    desc,
                ),
                SortKey::PlayCount => {
                    let l = left
                        .pointer("/UserData/PlayCount")
                        .and_then(Value::as_i64)
                        .unwrap_or(0);
                    let r = right
                        .pointer("/UserData/PlayCount")
                        .and_then(Value::as_i64)
                        .unwrap_or(0);
                    if desc { r.cmp(&l) } else { l.cmp(&r) }
                }
                SortKey::IsPlayed => {
                    let l = if left
                        .pointer("/UserData/Played")
                        .and_then(Value::as_bool)
                        .unwrap_or(false)
                    {
                        0
                    } else {
                        1
                    };
                    let r = if right
                        .pointer("/UserData/Played")
                        .and_then(Value::as_bool)
                        .unwrap_or(false)
                    {
                        0
                    } else {
                        1
                    };
                    if desc { r.cmp(&l) } else { l.cmp(&r) }
                }
                SortKey::IsFavoriteOrLiked => {
                    let l = left
                        .pointer("/UserData/IsFavorite")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let r = right
                        .pointer("/UserData/IsFavorite")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    if desc { r.cmp(&l) } else { l.cmp(&r) }
                }
                SortKey::SortName
                | SortKey::SeriesPresentation
                | SortKey::SeriesSortName
                | SortKey::Random => {
                    let ord = projected_sort_text(left).cmp(&projected_sort_text(right));
                    if desc { ord.reverse() } else { ord }
                }
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    });
}

pub(super) fn remove_person_aspect_ratio(items: &mut [Value]) {
    for item in items {
        let Value::Object(object) = item else {
            continue;
        };
        if object.get("Type").and_then(Value::as_str) == Some("Person") {
            object.remove("PrimaryImageAspectRatio");
        }
    }
}

pub(super) fn remove_series_runtime_ticks(items: &mut [Value]) {
    for item in items {
        let Value::Object(object) = item else {
            continue;
        };
        if object.get("Type").and_then(Value::as_str) == Some("Series") {
            object.remove("RunTimeTicks");
        }
    }
}

fn filter_and_sort_people(
    candidates: &mut Vec<PersonPageCandidate>,
    query: &ItemQuery,
    search_term: Option<&str>,
    exclude_tokens: &[String],
    include_user_data: bool,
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
                SortKey::IsFavoriteOrLiked if include_user_data => {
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
pub(super) async fn virtual_people_page(
    state: &ApiState,
    visibility_user_id: Uuid,
    mut query: ItemQuery,
    exclude_tokens: &[String],
    include_user_data: bool,
    mixed: bool,
) -> AppResult<(Vec<BaseItemDto>, i64)> {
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
            &state.db,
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
        let page =
            people::filtered_people_page(&state.db, library_ids, policy, &query, |candidates| {
                filter_and_sort_people(
                    candidates,
                    &query,
                    search_term,
                    exclude_tokens,
                    include_user_data,
                );
            })
            .await?;
        (page.items, page.total_count)
    };
    let people = person_dtos_with_optional_user_data(
        state,
        user_id,
        rows,
        query.is_favorite,
        include_user_data,
    )
    .await?;
    Ok((people, total))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn projected_requested_virtual_people(
    state: &ApiState,
    user_id: Uuid,
    requested_ids: &[i64],
    item_query: &ItemQuery,
    fields: Option<&str>,
    enable_images: Option<bool>,
    enable_image_types: Option<&str>,
    image_type_limit: Option<i32>,
) -> AppResult<Vec<Value>> {
    if requested_ids.is_empty() {
        return Ok(Vec::new());
    }
    let access = crate::routes::access::UserAccessContext::load(state, user_id).await?;
    let server_id = state.config.server_id.as_str();
    Ok(people::get_by_ids_in_libraries(
        &state.db,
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
