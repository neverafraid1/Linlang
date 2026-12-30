use super::*;

fn build_item_extra_data(source_item: &Value, source_server_id: &str) -> Map<String, Value> {
    let mut extra_data = Map::new();
    if let Some(series_name) = string_field(source_item, "SeriesName") {
        extra_data.insert("SeriesName".into(), json!(series_name));
    }
    if let Some(season_name) = string_field(source_item, "SeasonName") {
        extra_data.insert("SeasonName".into(), json!(season_name));
    }
    if let Some(forced_sort_name) = string_field(source_item, "ForcedSortName") {
        extra_data.insert("ForcedSortName".into(), json!(forced_sort_name));
    }
    if let Some(locations) = source_item
        .get("ProductionLocations")
        .filter(|value| value.as_array().is_some_and(|items| !items.is_empty()))
    {
        extra_data.insert("ProductionLocations".into(), locations.clone());
    }
    if let Some(critic_rating) = f32_field(source_item, "CriticRating") {
        extra_data.insert("CriticRating".into(), json!(critic_rating));
    }
    if let Some(status) = string_field(source_item, "Status") {
        extra_data.insert("Status".into(), json!(status));
    }
    if let Some(air_days) = source_item
        .get("AirDays")
        .filter(|value| value.as_array().is_some_and(|items| !items.is_empty()))
    {
        extra_data.insert("AirDays".into(), air_days.clone());
    }
    if let Some(air_time) = string_field(source_item, "AirTime") {
        extra_data.insert("AirTime".into(), json!(air_time));
    }
    extra_data.insert(
        "LinlangEmbyImport".into(),
        json!({
            "ServerId": source_server_id,
            "ItemId": string_field(source_item, "Id"),
        }),
    );
    extra_data
}

fn extract_tagline(source_item: &Value) -> Option<String> {
    source_item
        .get("Taglines")
        .and_then(Value::as_array)
        .and_then(|values| values.first())
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| string_field(source_item, "Tagline"))
}

// A source lock belongs to the value we actually received. An explicit
// empty cast is a value. Missing or unresolved credits must remain retryable.
fn metadata_fields(source_item: &Value, people: Option<Value>) -> MediaItemUpdate {
    let mut locked_fields = source_item.get("LockedFields").cloned();
    if let Some(Value::Array(fields)) = &mut locked_fields
        && !fields.is_empty()
    {
        let mut deferred = vec!["Images".into()];
        if people.is_none() {
            deferred.push("Cast".into());
        }
        fields.retain(|field| {
            field
                .as_str()
                .is_none_or(|name| !emby_core::metadata_fields::field_locked(&deferred, name))
        });
    }
    MediaItemUpdate {
        original_title: string_field(source_item, "OriginalTitle"),
        sort_name: string_field(source_item, "SortName"),
        overview: string_field(source_item, "Overview"),
        tagline: extract_tagline(source_item),
        production_year: i32_field(source_item, "ProductionYear"),
        community_rating: f32_field(source_item, "CommunityRating"),
        official_rating: string_field(source_item, "OfficialRating"),
        premiere_date: date_field(source_item, "PremiereDate"),
        end_date: date_field(source_item, "EndDate"),
        provider_ids: source_item.get("ProviderIds").cloned(),
        genres: source_item.get("Genres").cloned(),
        studios: source_item.get("Studios").cloned(),
        tags: source_item.get("Tags").cloned(),
        external_urls: source_item.get("ExternalUrls").cloned(),
        remote_trailers: source_item.get("RemoteTrailers").cloned(),
        people,
        locked_fields,
        ..Default::default()
    }
}

pub(super) fn build_migrated_metadata(
    source_item: &Value,
    source_server_id: &str,
    name: String,
    people: Option<Value>,
) -> items::MediaItemInsert {
    let fields = metadata_fields(source_item, people);
    let array = |value: Option<Value>| value.filter(Value::is_array).unwrap_or_else(|| json!([]));
    items::MediaItemInsert {
        sort_name: fields.sort_name.or_else(|| Some(name.to_lowercase())),
        name,
        original_title: fields.original_title,
        production_year: fields.production_year,
        community_rating: fields.community_rating,
        official_rating: fields.official_rating,
        date_created: date_field(source_item, "DateCreated").unwrap_or_else(Utc::now),
        date_modified: Some(Utc::now()),
        premiere_date: fields.premiere_date,
        end_date: fields.end_date,
        overview: fields.overview,
        tagline: fields.tagline,
        provider_ids: fields
            .provider_ids
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({})),
        people: array(fields.people),
        genres: array(fields.genres),
        studios: array(fields.studios),
        tags: array(fields.tags),
        external_urls: array(fields.external_urls),
        remote_trailers: array(fields.remote_trailers),
        // Invalid field locks must reach the same validation as an update.
        locked_fields: fields.locked_fields.unwrap_or_else(|| json!([])),
        extra_data: Value::Object(build_item_extra_data(source_item, source_server_id)),
        ..items::MediaItemInsert::default()
    }
}

pub(in crate::emby_migration) struct MetadataTarget {
    pub(in crate::emby_migration) id: i64,
    pub(in crate::emby_migration) hierarchy: bool,
    pub(in crate::emby_migration) season_number: Option<i32>,
}

pub(in crate::emby_migration) async fn import_source_item(
    state: &MigrationService,
    source_item: &Value,
    target: MetadataTarget,
    mappings: &[PathMapping],
    source_server_id: &str,
    people_cache: &PersonImportCache,
) -> AppResult<items::MigrationWrite> {
    let people = normalized_people(source_item, source_server_id, people_cache)?;
    let extra_data = build_item_extra_data(source_item, source_server_id);
    let item_type = string_field(source_item, "Type");
    let index_number = i32_field(source_item, "IndexNumber");
    let index_number_end = item_type.as_deref().and_then(|kind| {
        emby_core::episode_range::EpisodeSpan::normalize_end(
            kind,
            index_number,
            i32_field(source_item, "IndexNumberEnd"),
        )
    });
    let update = MediaItemUpdate {
        name: string_field(source_item, "Name"),
        run_time_ticks: i64_field(source_item, "RunTimeTicks"),
        index_number,
        index_number_end,
        parent_index_number: i32_field(source_item, "ParentIndexNumber").or(target.season_number),
        extra_data: Some(Value::Object(extra_data)),
        ..metadata_fields(source_item, people)
    };
    let media = match item_type.as_deref() {
        Some("Movie" | "Episode" | "Video") => {
            prepare_media_info(source_item, Some(target.id), mappings).map(Into::into)
        }
        _ => None,
    };
    let chapters = extract_sanitized_chapters(source_item)?;
    update
        .apply_imported(
            &state.db,
            target.id,
            media.as_ref(),
            chapters.as_ref(),
            target.hierarchy,
        )
        .await
        .map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn import_defaults_missing_locks_but_never_erases_invalid_values_before_validation() {
        let locks = |json: Value| {
            build_migrated_metadata(&json, "server", "Movie".into(), None).locked_fields
        };
        assert_eq!(locks(json!({})), json!([]));
        for value in [
            json!(null),
            json!({}),
            json!(["Name", 1]),
            json!(["CustomField"]),
        ] {
            assert_eq!(locks(json!({"LockedFields": value})), value);
        }
    }
}
