//! Person records and scoped lookup, shared by item detail and portrait reads.
use emby_db::repo::{VisibilityPolicy, people};
use emby_dto::{base_item::BaseItemPerson, media_source::ExternalUrl};
use serde_json::Value;
use std::collections::HashMap;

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
