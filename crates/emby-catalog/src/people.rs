//! Person records and scoped lookup, shared by item detail and portrait reads.
use crate::{
    access::{AccessService, find_person_record_for_user},
    item_dto::public_person_id,
    presentation::{emby_date, stable_tag},
    projection::{
        ItemProjection, allowed_keys_for_projection, finalize_projected_object,
        parse_requested_image_types_opt, requested_fields,
    },
};
use chrono::Datelike;
use emby_db::repo::{SortKey, SortSpec, items::ItemQuery};
use emby_db::repo::{VisibilityPolicy, people};
use emby_dto::base_item::BaseItemDto;
use emby_dto::{base_item::BaseItemPerson, media_source::ExternalUrl};
use serde_json::{Map, Value, json};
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
            .zip(date_modified.as_deref())
            .map(|(key, modified)| stable_tag(&format!("{key}:{modified}"))),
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

/// Build a lightweight `BaseItemDto` for `ItemProjection::Person` / `PersonByDate`
/// lists, skipping `etag`, `presentation_unique_key`, `date_modified`,
/// `premiere_date`, `production_locations`, and unselected `provider_ids` /
/// `external_urls` columns that person list projections never expose.
pub fn person_row_to_list_dto(
    row: people::PersonRow,
    server_id: Option<&str>,
    fields: people::PersonListFields,
) -> BaseItemDto {
    let id = row.id.to_string();
    let primary_image_tag = if fields.skip_images {
        None
    } else {
        row.primary_image_tag
    };
    let mut image_tags = HashMap::new();
    if let Some(tag) = primary_image_tag.clone() {
        image_tags.insert("Primary".into(), tag);
    }
    let provider_ids = if fields.provider_ids {
        person_provider_ids_for_emby(decode_provider_ids(row.id, row.provider_ids))
    } else {
        None
    };
    let external_urls = if fields.external_urls {
        crate::item_dto::decode_jsonb_or_default(row.id, "external_urls", row.external_urls)
    } else {
        Vec::new()
    };

    BaseItemDto {
        name: Some(row.name),
        server_id: server_id.map(str::to_string),
        id: Some(id.clone()),
        provider_ids,
        date_created: Some(emby_date(row.date_created)),
        item_type: Some("Person".into()),
        primary_image_tag: primary_image_tag.clone(),
        primary_image_item_id: primary_image_tag.as_ref().map(|_| id),
        image_tags,
        primary_image_aspect_ratio: primary_image_tag.as_ref().map(|_| 2.0 / 3.0),
        external_urls,
        ..Default::default()
    }
}

fn insert_person_identity_fields(
    object: &mut Map<String, Value>,
    row: &people::PersonRow,
    id_str: &str,
    server_id: Option<&str>,
    allowed: &HashSet<&'static str>,
) {
    if allowed.contains("Name") {
        object.insert("Name".into(), Value::String(row.name.clone()));
    }
    if allowed.contains("ServerId")
        && let Some(sid) = server_id
    {
        object.insert("ServerId".into(), Value::String(sid.to_owned()));
    }
    if allowed.contains("Id") {
        object.insert("Id".into(), Value::String(id_str.to_owned()));
    }
    if allowed.contains("Type") {
        object.insert("Type".into(), Value::String("Person".into()));
    }
    if allowed.contains("Etag") {
        let modified = emby_date(row.date_modified);
        let key = if id_str.is_empty() {
            row.name.as_str()
        } else {
            id_str
        };
        object.insert(
            "Etag".into(),
            Value::String(stable_tag(&format!("{key}:{modified}"))),
        );
    }
    if allowed.contains("DateCreated") {
        object.insert(
            "DateCreated".into(),
            Value::String(emby_date(row.date_created)),
        );
    }
    if allowed.contains("DateModified") {
        object.insert(
            "DateModified".into(),
            Value::String(emby_date(row.date_modified)),
        );
    }
    if allowed.contains("PresentationUniqueKey") {
        let puk = format!(
            "{}{}",
            stable_tag(&format!("person-id:{}", row.identity_key)),
            stable_tag(&format!("person-name:{}", row.name))
        );
        object.insert("PresentationUniqueKey".into(), Value::String(puk));
    }
    for flag_key in ["CanDelete", "CanDownload", "IsFolder"] {
        if allowed.contains(flag_key) {
            object.insert(flag_key.into(), Value::Bool(false));
        }
    }
    for name_key in ["SortName", "ForcedSortName"] {
        if allowed.contains(name_key) {
            object.insert(name_key.into(), Value::String(row.name.clone()));
        }
    }
    if allowed.contains("DisplayPreferencesId") {
        object.insert(
            "DisplayPreferencesId".into(),
            Value::String(id_str.to_owned()),
        );
    }
}

fn build_person_projected_object(
    row: people::PersonRow,
    server_id: Option<&str>,
    allowed: &HashSet<&'static str>,
) -> Map<String, Value> {
    let id_str = row.id.to_string();
    let mut object = Map::with_capacity(allowed.len());
    insert_person_identity_fields(&mut object, &row, &id_str, server_id, allowed);

    if allowed.contains("Overview")
        && let Some(overview) = row.overview
    {
        object.insert("Overview".into(), Value::String(overview));
    }
    if allowed.contains("PremiereDate")
        && let Some(dt) = row.premiere_date
    {
        object.insert("PremiereDate".into(), Value::String(emby_date(dt)));
    }
    if allowed.contains("ProductionYear")
        && let Some(dt) = row.premiere_date
    {
        object.insert("ProductionYear".into(), json!(dt.year()));
    }
    if allowed.contains("ProductionLocations") {
        let locs: Vec<String> = crate::item_dto::decode_jsonb_or_default(
            row.id,
            "production_locations",
            row.production_locations,
        );
        if !locs.is_empty() {
            object.insert("ProductionLocations".into(), json!(locs));
        }
    }
    if allowed.contains("ProviderIds")
        && let Some(pids) =
            person_provider_ids_for_emby(decode_provider_ids(row.id, row.provider_ids))
    {
        let map = pids
            .into_iter()
            .map(|(k, v)| (k, Value::String(v)))
            .collect();
        object.insert("ProviderIds".into(), Value::Object(map));
    }
    if allowed.contains("ExternalUrls") {
        let urls: Vec<ExternalUrl> =
            crate::item_dto::decode_jsonb_or_default(row.id, "external_urls", row.external_urls);
        object.insert(
            "ExternalUrls".into(),
            serde_json::to_value(urls).unwrap_or_else(|_| json!([])),
        );
    }
    if allowed.contains("PrimaryImageTag")
        && let Some(ref tag) = row.primary_image_tag
    {
        object.insert("PrimaryImageTag".into(), Value::String(tag.clone()));
    }
    if allowed.contains("PrimaryImageItemId") && row.primary_image_tag.is_some() {
        object.insert("PrimaryImageItemId".into(), Value::String(id_str));
    }
    if allowed.contains("PrimaryImageAspectRatio") && row.primary_image_tag.is_some() {
        object.insert("PrimaryImageAspectRatio".into(), json!(2.0 / 3.0));
    }
    if allowed.contains("ImageTags") {
        let mut tags = Map::new();
        if let Some(tag) = row.primary_image_tag {
            tags.insert("Primary".into(), Value::String(tag));
        }
        object.insert("ImageTags".into(), Value::Object(tags));
    }
    if allowed.contains("BackdropImageTags") {
        object.insert("BackdropImageTags".into(), Value::Array(Vec::new()));
    }
    object
}

/// Prepare a reusable direct `PersonRow -> serde_json::Value` projector that
/// computes `allowed` once per page and lazily evaluates only requested keys.
pub fn person_row_projector<'a>(
    server_id: Option<&'a str>,
    projection: ItemProjection,
    fields: Option<&str>,
    enable_images: Option<bool>,
    enable_image_types: Option<&str>,
    image_type_limit: Option<i32>,
) -> impl FnMut(people::PersonRow) -> Value + use<'a> {
    let parsed_fields = requested_fields(fields);
    let include_images = projection.includes_images(enable_images);
    let requested_image_types = parse_requested_image_types_opt(enable_image_types);
    let allowed =
        allowed_keys_for_projection(projection, &parsed_fields, "Person", false, include_images);
    move |row| {
        let mut object = build_person_projected_object(row, server_id, &allowed);
        finalize_projected_object(
            &mut object,
            &allowed,
            projection,
            "Person",
            include_images,
            requested_image_types.as_ref(),
            image_type_limit,
        );
        Value::Object(object)
    }
}

/// Project a single [`people::PersonRow`] directly into a JSON [`Value`].
pub fn project_person_row(
    row: people::PersonRow,
    server_id: Option<&str>,
    projection: ItemProjection,
    fields: Option<&str>,
    enable_images: Option<bool>,
    enable_image_types: Option<&str>,
    image_type_limit: Option<i32>,
) -> Value {
    let mut project = person_row_projector(
        server_id,
        projection,
        fields,
        enable_images,
        enable_image_types,
        image_type_limit,
    );
    project(row)
}

/// Project a batch of [`people::PersonRow`]s directly into JSON [`Value`]s.
pub fn project_person_rows(
    rows: Vec<people::PersonRow>,
    server_id: Option<&str>,
    projection: ItemProjection,
    fields: Option<&str>,
    enable_images: Option<bool>,
    enable_image_types: Option<&str>,
    image_type_limit: Option<i32>,
) -> Vec<Value> {
    rows.into_iter()
        .map(person_row_projector(
            server_id,
            projection,
            fields,
            enable_images,
            enable_image_types,
            image_type_limit,
        ))
        .collect()
}

/// A person has no media tracks, play state or season number. Reject these
/// combinations before asking the database to count visible credits.
/// HasParentalRating, unlike HasOfficialRating, is ignored for virtual people.
pub fn allows_virtual_people(q: &ItemQuery) -> bool {
    !q.force_empty
        && q.can_include_type("Person")
        && q.person_ids.is_none()
        && q.person_names.is_none()
        && q.person_types.is_none()
        && q.has_official_rating != Some(true)
        && q.has_subtitles != Some(true)
        // Width comparisons exclude missing video dimensions in both directions.
        && q.is_hd.is_none()
        && q.is_4k.is_none()
        && q.min_community_rating.is_none()
        && q.is_locked != Some(true)
        && q.is_special_season.is_none()
        && q.is_folder != Some(true)
        && q.is_played != Some(true)
        && q.is_resumable != Some(true)
        && !q.parental_rating_limit.is_some_and(|limit| limit < 0)
        && q.parent_index_number.is_none()
        && [
            &q.video_codecs,
            &q.audio_codecs,
            &q.subtitle_codecs,
            &q.containers,
            &q.official_ratings,
            &q.genres,
            &q.studios,
            &q.tags,
        ]
        .into_iter()
        .all(|values| values.as_ref().is_none_or(Vec::is_empty))
}

pub fn uses_standard_people_page(query: &ItemQuery) -> bool {
    let sort_spec = SortSpec::parse(query.sort_by.as_deref(), query.sort_order.as_deref());
    // The index-backed name/date path accepts just one direction.
    // Explicit multi-key requests need the full sequence of SQL clauses.
    sort_spec.clauses.len() == 1
        && matches!(
            sort_spec.primary_key(),
            SortKey::Name | SortKey::SortName | SortKey::DateCreated
        )
        && query.ids.is_none()
        && query.production_year.is_none()
        && query.production_years.is_none()
        && query.any_provider_id_equals.is_none()
        && query.provider_id_presence.is_empty()
        && query.has_overview.is_none()
        && query.is_unaired.is_none()
        && query.parent_id.is_none()
        && query.series_id.is_none()
        && query.season_id.is_none()
        && query
            .library_id
            .is_none_or(|id| query.library_ids.as_deref() == Some(&[id]))
        && query.min_premiere_date.is_none()
        && query.max_premiere_date.is_none()
        && query.name_starts_with.is_none()
        && query.name_starts_with_or_greater.is_none()
        && query.name_less_than.is_none()
        && query.exclude_ids.as_ref().is_none_or(Vec::is_empty)
}

/// Only canonical decimal public IDs exclude profiles. Media also accepts
/// tokens that cannot name a person.
pub fn excluded_person_ids(tokens: &[String]) -> Vec<i64> {
    tokens
        .iter()
        .filter_map(|token| {
            token
                .parse::<i64>()
                .ok()
                .filter(|id| id.to_string() == *token)
        })
        .collect()
}

pub async fn virtual_people_page(
    context: PeopleContext<'_>,
    visibility_user_id: Uuid,
    mut query: ItemQuery,
    exclude_tokens: &[String],
    global: bool,
    fields: people::PersonListFields,
) -> emby_db::DbResult<(Vec<BaseItemDto>, i64)> {
    let user_id = *query.user_id.get_or_insert(visibility_user_id);
    let library_ids = query.library_ids.as_deref().unwrap_or_default();
    let policy = emby_db::repo::VisibilityPolicy {
        parental_rating_limit: query.parental_rating_limit,
        blocked_tags: query.policy_blocked_tags.as_deref(),
        tag_blocking_mode_inclusive: query.policy_tag_blocking_mode_inclusive,
        block_unrated: query.policy_block_unrated,
    };
    let search_term = query
        .name_contains
        .as_deref()
        .map(str::trim)
        .filter(|term| !term.is_empty());
    query.exclude_ids = Some(excluded_person_ids(exclude_tokens));
    let (rows, total) = if uses_standard_people_page(&query) {
        let sort = SortSpec::parse(query.sort_by.as_deref(), query.sort_order.as_deref());
        let filter = query
            .is_favorite
            .map(|is_favorite| people::PeopleFavoriteFilter {
                rule: None,
                person_ids: Default::default(),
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
            global && sort.primary_key() != SortKey::SortName,
            query.start_index.max(0),
            query.limit.unwrap_or(i64::MAX).max(0),
            !fields.skip_total_count,
            Some(fields),
        )
        .await?
    } else {
        let page = people::filtered_people_page(
            context.access.db,
            library_ids,
            policy,
            &query,
            Some(fields),
            global,
        )
        .await?;
        (page.items, page.total_count)
    };
    let people = rows
        .into_iter()
        .map(|row| person_row_to_list_dto(row, Some(context.server_id), fields))
        .collect();
    Ok((people, total))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::projection::{
        project_item_dto_with_image_options, project_items_with_image_options,
    };

    fn sample_person_row(with_image: bool) -> people::PersonRow {
        let now = chrono::Utc::now();
        people::PersonRow {
            id: 42,
            identity_key: "tmdb:person:525".into(),
            name: "Christopher Nolan".into(),
            overview: Some("Writer and director".into()),
            provider_ids: json!({"Tmdb": "525", "Imdb": "nm0634240"}),
            external_urls: json!([{"Name": "IMDb", "Url": "https://www.imdb.com/name/nm0634240/"}]),
            image_url: Some("https://image.tmdb.org/t/p/original/nolan.jpg".into()),
            image_path: None,
            primary_image_tag: with_image.then(|| "tag-nolan".into()),
            premiere_date: Some(now),
            production_locations: json!(["London, UK"]),
            metadata_refreshed_at: Some(now),
            metadata_refresh_attempted_at: Some(now),
            date_created: now,
            date_modified: now,
        }
    }

    #[test]
    fn fast_person_projection_matches_full_dto_projection_key_for_key() {
        for with_image in [true, false] {
            let base_row = sample_person_row(with_image);
            for projection in [
                ItemProjection::Person,
                ItemProjection::PersonByDate,
                ItemProjection::Detail,
            ] {
                for fields in [
                    None,
                    Some("ProviderIds,ExternalUrls,DateCreated,PrimaryImageAspectRatio"),
                ] {
                    for (enable_images, image_types, limit) in [
                        (None, None, None),
                        (Some(false), None, None),
                        (Some(true), Some("Primary"), Some(1)),
                        (Some(true), Some("Logo"), Some(1)),
                        (Some(true), None, Some(0)),
                    ] {
                        let direct = project_person_row(
                            base_row.clone(),
                            Some("srv-1"),
                            projection,
                            fields,
                            enable_images,
                            image_types,
                            limit,
                        );
                        let full_dto = person_record_to_dto(
                            person_record_from_stored(base_row.clone()),
                            Some("srv-1"),
                        );
                        let expected = project_item_dto_with_image_options(
                            full_dto,
                            projection,
                            fields,
                            enable_images,
                            image_types,
                            limit,
                        );
                        assert_eq!(
                            direct, expected,
                            "direct mismatch: img={with_image}, {projection:?}, {fields:?}, {enable_images:?}, {image_types:?}, {limit:?}"
                        );

                        if matches!(
                            projection,
                            ItemProjection::Person | ItemProjection::PersonByDate
                        ) {
                            let list_fields = people::PersonListFields {
                                provider_ids: fields.is_some(),
                                external_urls: fields.is_some(),
                                skip_images: enable_images == Some(false),
                                skip_total_count: false,
                            };
                            let list_dto = person_row_to_list_dto(
                                base_row.clone(),
                                Some("srv-1"),
                                list_fields,
                            );
                            let via_list_dto = project_items_with_image_options(
                                vec![list_dto],
                                projection,
                                fields,
                                enable_images,
                                image_types,
                                limit,
                            );
                            assert_eq!(
                                via_list_dto[0], expected,
                                "list DTO mismatch: img={with_image}, {projection:?}, {fields:?}"
                            );
                        }
                    }
                }
            }
        }
    }
}
