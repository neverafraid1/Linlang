//! Changes to library records and their playable versions.
use super::LibraryAdmin;
use crate::{AppError, AppResult};
use emby_catalog::{item_dto::normalize_people_for_item, presentation::parse_emby_datetime};
use emby_dto::base_item::BaseItemPerson;
use serde_json::{Map, Value};
use std::collections::HashMap;

/// Only submitted fields participate in a manual edit. A null list means
/// omitted in Emby. An explicit empty list removes all values.
fn field<'a, T: serde::Deserialize<'a>>(body: &'a Value, key: &str) -> AppResult<Option<T>> {
    body.get(key)
        .filter(|v| !v.is_null())
        .map(|v| T::deserialize(v).map_err(|_| AppError::ValidationError(format!("Invalid {key}"))))
        .transpose()
}

fn list_field<'a>(body: &'a Value, key: &str) -> AppResult<Option<&'a Value>> {
    let Some(value) = body.get(key).filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let Some(values) = value.as_array() else {
        return Err(AppError::ValidationError(format!("{key} must be an array")));
    };
    let valid = values.iter().all(|entry| match key {
        "People" => entry.is_object(),
        "Studios" => entry
            .as_str()
            .or_else(|| entry.get("Name").or_else(|| entry.get("name"))?.as_str())
            .is_some_and(|name| !name.trim().is_empty()),
        "ExternalUrls" | "RemoteTrailers" => {
            entry["Url"]
                .as_str()
                .is_some_and(|url| !url.trim().is_empty())
                && (entry["Name"].is_null() || entry["Name"].is_string())
        }
        _ => entry.is_string(),
    });
    if !valid {
        return Err(AppError::ValidationError(format!("Invalid {key} entry")));
    }
    Ok(Some(value))
}

fn date_field(body: &Value, key: &str) -> AppResult<Option<chrono::DateTime<chrono::Utc>>> {
    field::<&str>(body, key)?
        .map(|raw| {
            parse_emby_datetime(raw)
                .ok_or_else(|| AppError::ValidationError(format!("Invalid {key}")))
        })
        .transpose()
}

pub async fn update(state: &LibraryAdmin, uid: i64, body: Value) -> AppResult<()> {
    use emby_core::state::MediaResourceKind;
    let kind = crate::resource_ids::resource_kind(&state.db, &state.media_cache, uid).await?;
    let name = field::<&str>(&body, "Name")?;
    if name.is_some_and(|value| value.trim().is_empty()) {
        return Err(AppError::ValidationError("Name is required".into()));
    }
    let overview = field::<&str>(&body, "Overview")?;
    let provider_ids = body.get("ProviderIds").filter(|value| !value.is_null());
    if provider_ids.is_some_and(|v| !v.is_object()) {
        return Err(AppError::ValidationError(
            "ProviderIds must be an object".into(),
        ));
    }
    match kind {
        Some(MediaResourceKind::Playlist) => {
            let Some(name) = name else { return Ok(()) };
            if !emby_db::repo::playlists::rename(&state.db, uid, name).await? {
                return Ok(());
            }
        }
        Some(MediaResourceKind::Collection) => {
            // BoxSet updates do not persist LockData through this endpoint.
            if !emby_db::repo::collections::update_manual_metadata(
                &state.db,
                uid,
                name,
                overview,
                body.get("Overview").is_some(),
                provider_ids,
                None,
            )
            .await?
            {
                return Ok(());
            }
        }
        Some(MediaResourceKind::MediaVersion) => {
            let mut update = media_fields(&body)?;
            update.name = name.map(str::to_owned);
            update.provider_ids = provider_ids.cloned();
            update.replace_provider_ids = provider_ids.is_some();
            // Type-compatible trusted provider ID validation runs inside
            // `emby_db::repo::items::update_metadata` against the locked entity.
            update.clear_needs_confirmation_on_provider_change = provider_ids.is_some();
            if let Some(incoming) = list_field(&body, "People")?.and_then(Value::as_array) {
                let (item_type, current) = emby_db::repo::items::credits_for_edit(&state.db, uid)
                    .await?
                    .ok_or(AppError::MissingObject)?;
                let ids: Vec<_> = incoming.iter().filter_map(decimal_person_id).collect();
                let identities =
                    emby_db::repo::people::identity_keys_by_ids(&state.db, &ids).await?;
                update.people = Some(restore_item_credits(
                    &item_type,
                    &current,
                    incoming,
                    &identities,
                )?);
            }
            emby_db::repo::items::update_metadata(&state.db, uid, &update).await?;
        }
        _ => return Err(AppError::MissingObject),
    }
    state.media_cache.invalidate_media_read_cache().await;
    Ok(())
}

fn media_fields(body: &Value) -> AppResult<emby_db::repo::items::MediaItemUpdate> {
    let community_rating = field::<f32>(body, "CommunityRating")?;
    if community_rating.is_some_and(|rating| !(0.0..=10.0).contains(&rating)) {
        return Err(AppError::ValidationError(
            "CommunityRating must be between 0 and 10".into(),
        ));
    }
    // Emby sends a list. Clearing it has the same meaning as Tagline: "".
    // Explicit scalar `Tagline: null` clears the column unless a non-null `Taglines` list supplies a value.
    let tagline =
        field(body, "Tagline")?.or(field::<Vec<String>>(body, "Taglines")?.map(|values| {
            values
                .into_iter()
                .find(|s| !s.trim().is_empty())
                .unwrap_or_default()
        }));
    let clear_tagline = body.get("Tagline").is_some_and(Value::is_null) && tagline.is_none();
    let raw_official_rating: Option<String> = field(body, "OfficialRating")?;
    let clear_official_rating = body.get("OfficialRating").is_some_and(Value::is_null)
        || raw_official_rating
            .as_deref()
            .is_some_and(|value| value.trim().is_empty());
    let official_rating = raw_official_rating
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    Ok(emby_db::repo::items::MediaItemUpdate {
        original_title: field(body, "OriginalTitle")?,
        clear_original_title: body.get("OriginalTitle").is_some_and(Value::is_null),
        sort_name: field(body, "SortName")?,
        clear_sort_name: body.get("SortName").is_some_and(Value::is_null),
        overview: field(body, "Overview")?,
        clear_overview: body.get("Overview").is_some_and(Value::is_null),
        tagline,
        clear_tagline,
        production_year: field(body, "ProductionYear")?,
        clear_production_year: body.get("ProductionYear").is_some_and(Value::is_null),
        community_rating,
        clear_community_rating: body.get("CommunityRating").is_some_and(Value::is_null),
        official_rating,
        clear_official_rating,
        premiere_date: date_field(body, "PremiereDate")?,
        clear_premiere_date: body.get("PremiereDate").is_some_and(Value::is_null),
        end_date: date_field(body, "EndDate")?,
        clear_end_date: body.get("EndDate").is_some_and(Value::is_null),
        run_time_ticks: field(body, "RunTimeTicks")?,
        index_number: field(body, "IndexNumber")?,
        index_number_end: field(body, "IndexNumberEnd")?,
        clear_index_number_end: body.get("IndexNumberEnd").is_some_and(Value::is_null),
        parent_index_number: field(body, "ParentIndexNumber")?,
        genres: list_field(body, "Genres")?.cloned(),
        studios: list_field(body, "Studios")?.cloned(),
        tags: list_field(body, "Tags")?.cloned(),
        external_urls: list_field(body, "ExternalUrls")?.cloned(),
        remote_trailers: list_field(body, "RemoteTrailers")?.cloned(),
        locked_fields: list_field(body, "LockedFields")?.cloned(),
        extra_data: extra_data_update_from_item_body(body),
        is_locked: field(body, "LockData")?,
        ..Default::default()
    })
}

fn decimal_person_id(credit: &Value) -> Option<i64> {
    let id = credit.get("Id")?;
    id.as_i64().or_else(|| id.as_str()?.trim().parse().ok())
}

struct StoredCredit<'a> {
    original: &'a Value,
    projected: Option<BaseItemPerson>,
}

impl<'a> StoredCredit<'a> {
    fn new(item_type: &str, original: &'a Value) -> Self {
        // Use the same visibility, fallback ID and type rules as GET.
        let projected = serde_json::from_value::<BaseItemPerson>(original.clone())
            .ok()
            .and_then(|person| normalize_people_for_item(item_type, vec![person]).pop());
        Self {
            original,
            projected,
        }
    }

    fn matches_type(&self, incoming: &Value) -> bool {
        let Some(kind) = incoming.get("Type").and_then(Value::as_str) else {
            return true;
        };
        self.original["Type"] == kind || self.projected_type() == Some(kind)
    }

    fn projected_type(&self) -> Option<&str> {
        self.projected.as_ref()?.person_type.as_deref()
    }

    fn merge(&self, mut incoming: Value) -> Value {
        let Some(mut fields) = self.original.as_object().cloned() else {
            return incoming;
        };
        // Recover the original type only when the client echoed the wire type.
        if self
            .projected_type()
            .is_some_and(|kind| incoming["Type"] == kind)
        {
            incoming["Type"] = self.original["Type"].clone();
        }
        if let Value::Object(overrides) = incoming {
            fields.extend(overrides);
        }
        Value::Object(fields)
    }
}

fn canonical_credit(
    entry: &Value,
    identities: &HashMap<i64, String>,
    fallbacks: &HashMap<String, &str>,
) -> AppResult<Value> {
    let mut fields = entry
        .as_object()
        .cloned()
        .ok_or_else(|| AppError::ValidationError("People must contain person objects".into()))?;
    // Only the repository can populate the public ID and portrait caches.
    fields.remove("PublicId");
    fields.remove("PrimaryImageTag");
    let key = match (decimal_person_id(entry), &entry["Id"]) {
        (Some(id), _) => identities
            .get(&id)
            .ok_or_else(|| AppError::ValidationError(format!("Unknown person ID {id}")))?
            .as_str(),
        (_, Value::String(id))
            if !id.trim().is_empty() && id.trim().bytes().all(|c| c.is_ascii_digit()) =>
        {
            return Err(AppError::ValidationError(
                "Person ID is out of range".into(),
            ));
        }
        (_, Value::String(id)) => fallbacks.get(id.trim()).copied().unwrap_or(id.trim()),
        (_, Value::Null) => return Ok(Value::Object(fields)),
        _ => return Err(AppError::ValidationError("Invalid person ID".into())),
    };
    fields.insert("Id".into(), Value::String(key.to_owned()));
    Ok(Value::Object(fields))
}

/// Consume each original credit at most once. One person can have several
/// roles, including an Actor and a GuestStar with the same public ID.
pub fn restore_item_credits(
    item_type: &str,
    stored: &Value,
    incoming: &[Value],
    identities: &HashMap<i64, String>,
) -> AppResult<Value> {
    let mut originals = Vec::new();
    let mut by_id: HashMap<&str, Vec<usize>> = HashMap::new();
    for original in stored.as_array().into_iter().flatten() {
        let credit = StoredCredit::new(item_type, original);
        if let Some(id) = original["Id"]
            .as_str()
            .map(str::trim)
            .filter(|id| !id.is_empty())
        {
            by_id.entry(id).or_default().push(originals.len());
        }
        originals.push(Some(credit));
    }

    // GET may have preceded projection of the decimal PublicId. Recreate
    // its fallback once per identity, including currently hidden credits.
    let fallbacks = by_id
        .keys()
        .filter_map(|&id| {
            let mut unprojected = BaseItemPerson {
                id: Some(id.to_owned()),
                ..Default::default()
            };
            emby_catalog::item_dto::rewrite_person_public_id(&mut unprojected);
            Some((unprojected.id?, id))
        })
        .collect();

    let mut result = Vec::with_capacity(incoming.len());
    for entry in incoming {
        let credit = canonical_credit(entry, identities, &fallbacks)?;
        let matched = credit["Id"]
            .as_str()
            .and_then(|key| by_id.get(key))
            .into_iter()
            .flatten()
            .copied()
            .filter_map(|index| Some((index, originals[index].as_ref()?)))
            .filter(|(_, old)| old.matches_type(entry))
            .min_by_key(|(_, old)| {
                (
                    old.original["Role"] != entry["Role"],
                    old.projected.is_none(),
                )
            })
            .map(|(index, _)| index);
        let merged = match matched.and_then(|index| originals[index].take()) {
            Some(old) => old.merge(credit),
            None => credit,
        };
        result.push(merged);
    }
    // Omitted visible credits were removed by the editor. Keep hidden ones
    // in their original slots so an unchanged edit preserves credit order.
    for (index, old) in originals.into_iter().enumerate() {
        if let Some(old) = old
            && old.projected.is_none()
        {
            result.insert(index.min(result.len()), old.original.clone());
        }
    }
    Ok(Value::Array(result))
}

pub(super) fn extra_data_update_from_item_body(body: &Value) -> Option<Value> {
    let mut object = Map::new();
    for key in [
        "SeriesName",
        "SeasonName",
        "Status",
        "PreferredMetadataLanguage",
        "PreferredMetadataCountryCode",
    ] {
        if let Some(value) = body.get(key) {
            object.insert(key.to_string(), value.clone());
        }
    }
    (!object.is_empty()).then_some(Value::Object(object))
}

pub enum MergeOutcome {
    Merged,
    TooFew,
    Incompatible,
}

pub async fn merge(state: &LibraryAdmin, parsed: Vec<i64>) -> AppResult<MergeOutcome> {
    let Some((&primary, others)) = parsed.split_first() else {
        return Ok(MergeOutcome::TooFew);
    };
    if others.iter().all(|id| *id == primary) {
        return Ok(MergeOutcome::TooFew);
    }
    // Never silently promote a secondary when a requested ID has disappeared.
    let removed_image_paths = match emby_db::repo::items::merge_versions_into_primary(
        &state.db, primary, others,
    )
    .await?
    {
        emby_db::repo::items::MergeVersionsResult::Merged(paths) => paths,
        emby_db::repo::items::MergeVersionsResult::MissingItem(_) => {
            return Ok(MergeOutcome::TooFew);
        }
        emby_db::repo::items::MergeVersionsResult::Incompatible => {
            return Ok(MergeOutcome::Incompatible);
        }
    };
    crate::image_store::remove_unreferenced_image_paths(&state.images, &removed_image_paths).await;
    state.media_cache.invalidate_media_read_cache().await;
    Ok(MergeOutcome::Merged)
}

pub async fn separate(state: &LibraryAdmin, item_id: i64) -> AppResult<()> {
    if emby_db::repo::items::remove_alternate_media_sources(&state.db, item_id).await? {
        state.media_cache.invalidate_media_read_cache().await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::media_fields;
    use serde_json::json;

    #[test]
    fn scalar_edits_distinguish_omission_clear_and_invalid_values() -> crate::AppResult<()> {
        let omitted = media_fields(&json!({"Tags":null,"Taglines":null}))?;
        assert!(!omitted.clear_community_rating && !omitted.clear_production_year);
        assert!(omitted.tags.is_none());
        assert!(omitted.tagline.is_none());
        let clear = media_fields(
            &json!({"ProductionYear":null,"CommunityRating":null,"Tags":[],"Taglines":[]}),
        )?;
        assert!(clear.clear_community_rating && clear.clear_production_year);
        assert_eq!(clear.tags, Some(json!([])));
        assert_eq!(clear.tagline.as_deref(), Some(""));
        let values = media_fields(
            &json!({"ProductionYear":2020,"CommunityRating":0,"Taglines":["", "first"]}),
        )?;
        assert_eq!(values.community_rating, Some(0.0));
        assert_eq!(values.production_year, Some(2020));
        assert_eq!(values.tagline.as_deref(), Some("first"));
        assert!(media_fields(&json!({"ProductionYear":i64::MAX})).is_err());
        assert!(media_fields(&json!({"Tags":["private",null]})).is_err());
        assert!(media_fields(&json!({"Taglines":[42]})).is_err());
        let lists = json!({
            "Studios":["One",{"Name":"Two"},{"name":"Three"}],
            "ExternalUrls":[{"Name":"Site","Url":"https://example.org"}],
            "RemoteTrailers":[{"Url":"https://example.org/watch"}]
        });
        let edited = media_fields(&lists)?;
        assert_eq!(edited.studios.as_ref(), lists.get("Studios"));
        assert_eq!(edited.external_urls.as_ref(), lists.get("ExternalUrls"));
        assert_eq!(edited.remote_trailers.as_ref(), lists.get("RemoteTrailers"));

        // IndexNumberEnd distinguishes omission, explicit null clear, integer set, and invalid types.
        let omitted_end = media_fields(&json!({"IndexNumber": 1}))?;
        assert_eq!(omitted_end.index_number, Some(1));
        assert_eq!(omitted_end.index_number_end, None);
        assert!(!omitted_end.clear_index_number_end);

        let clear_end = media_fields(&json!({"IndexNumberEnd": null}))?;
        assert_eq!(clear_end.index_number_end, None);
        assert!(clear_end.clear_index_number_end);

        let set_end = media_fields(&json!({"IndexNumber": 1, "IndexNumberEnd": 2}))?;
        assert_eq!(set_end.index_number, Some(1));
        assert_eq!(set_end.index_number_end, Some(2));
        assert!(!set_end.clear_index_number_end);

        assert!(media_fields(&json!({"IndexNumberEnd": "2"})).is_err());

        // Nullable scalar clear semantics: omitted vs explicit null vs set.
        let omitted_scalars = media_fields(&json!({}))?;
        assert!(
            !omitted_scalars.clear_premiere_date
                && !omitted_scalars.clear_end_date
                && !omitted_scalars.clear_overview
                && !omitted_scalars.clear_original_title
                && !omitted_scalars.clear_sort_name
                && !omitted_scalars.clear_tagline
                && !omitted_scalars.clear_official_rating
        );

        let cleared_scalars = media_fields(&json!({
            "PremiereDate": null,
            "EndDate": null,
            "Overview": null,
            "OriginalTitle": null,
            "SortName": null,
            "Tagline": null,
            "OfficialRating": null,
            "Genres": null,
            "Tags": null,
            "Studios": null,
            "People": null,
            "ProviderIds": null,
            "LockedFields": null,
            "ExternalUrls": null,
            "RemoteTrailers": null
        }))?;
        assert!(cleared_scalars.clear_premiere_date && cleared_scalars.premiere_date.is_none());
        assert!(cleared_scalars.clear_end_date && cleared_scalars.end_date.is_none());
        assert!(cleared_scalars.clear_overview && cleared_scalars.overview.is_none());
        assert!(cleared_scalars.clear_original_title && cleared_scalars.original_title.is_none());
        assert!(cleared_scalars.clear_sort_name && cleared_scalars.sort_name.is_none());
        assert!(cleared_scalars.clear_tagline && cleared_scalars.tagline.is_none());
        assert!(cleared_scalars.clear_official_rating && cleared_scalars.official_rating.is_none());
        // List/object fields keep null = omit/preserve semantics.
        assert!(cleared_scalars.genres.is_none());
        assert!(cleared_scalars.tags.is_none());
        assert!(cleared_scalars.studios.is_none());
        assert!(cleared_scalars.people.is_none());
        assert!(cleared_scalars.provider_ids.is_none());
        assert!(cleared_scalars.locked_fields.is_none());
        assert!(cleared_scalars.external_urls.is_none());
        assert!(cleared_scalars.remote_trailers.is_none());

        // Non-null Taglines overrides Tagline: null instead of clearing.
        let list_tagline = media_fields(&json!({"Tagline": null, "Taglines": ["Keep"]}))?;
        assert_eq!(list_tagline.tagline.as_deref(), Some("Keep"));
        assert!(!list_tagline.clear_tagline);

        // Taglines: null alone remains omit/preserve.
        let null_taglines = media_fields(&json!({"Taglines": null}))?;
        assert!(null_taglines.tagline.is_none());
        assert!(!null_taglines.clear_tagline);

        Ok(())
    }

    #[test]
    fn validated_trusted_provider_ids_filter_for_confirmation_clearing() {
        use emby_db::repo::scrape_tracking::has_validated_trusted_provider_ids_for_type;

        assert!(!has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({})
        ));
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"Douban": "12345"})
        ));
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"Homepage": "https://example.org"})
        ));
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"Tmdb": "not-a-number"})
        ));
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"Tmdb": "0"})
        ));
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"Imdb": "12345"})
        ));
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"Tmdb": "550", "Imdb": "bad"})
        ));
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"Tmdb": ""})
        ));
        // Movie/Series reject season/episode coordinate formats.
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"Tmdb": "1396:1"})
        ));
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"Tmdb": "1396:1:1"})
        ));
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Series",
            &json!({"Tvdb": "81189:1"})
        ));

        assert!(has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"Tmdb": "550"})
        ));
        assert!(has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"tmdb": " 550 "})
        ));
        assert!(has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"Imdb": "TT0137523"})
        ));
        assert!(has_validated_trusted_provider_ids_for_type(
            "Series",
            &json!({"Tvdb": "81189"})
        ));
        assert!(has_validated_trusted_provider_ids_for_type(
            "Series",
            &json!({"Bangumi": "400602"})
        ));
        assert!(has_validated_trusted_provider_ids_for_type(
            "Movie",
            &json!({"Tmdb": "550", "Douban": "1292000"})
        ));

        // Season allows season coordinates (`series:season`) and direct TMDB/TVDB
        // IDs, but rejects bare Bangumi subjects and episode coordinates.
        assert!(has_validated_trusted_provider_ids_for_type(
            "Season",
            &json!({"Tmdb": "1396:1"})
        ));
        assert!(has_validated_trusted_provider_ids_for_type(
            "Season",
            &json!({"Bangumi": "400602:0"})
        ));
        assert!(has_validated_trusted_provider_ids_for_type(
            "Season",
            &json!({"Tmdb": "98765"})
        ));
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Season",
            &json!({"Bangumi": "400602"})
        ));
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Season",
            &json!({"Tmdb": "1396:1:1"})
        ));

        // Episode allows episode coordinates (`series:season:episode`) and direct
        // numeric/IMDb IDs, but rejects 2-part season coordinates.
        assert!(has_validated_trusted_provider_ids_for_type(
            "Episode",
            &json!({"Tmdb": "1396:1:1"})
        ));
        assert!(has_validated_trusted_provider_ids_for_type(
            "Episode",
            &json!({"Imdb": "tt0959621"})
        ));
        assert!(!has_validated_trusted_provider_ids_for_type(
            "Episode",
            &json!({"Tmdb": "1396:1"})
        ));
    }
}
