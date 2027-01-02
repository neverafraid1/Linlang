use super::*;
use emby_library::source::{SourceChange, source_type_switched};

fn build_item_extra_data(source_item: &mut Value, source_server_id: &str) -> Map<String, Value> {
    let mut extra_data = Map::new();
    if let Some(series_name) = string_field(source_item, "SeriesName") {
        extra_data.insert("SeriesName".into(), Value::String(series_name));
    }
    if let Some(season_name) = string_field(source_item, "SeasonName") {
        extra_data.insert("SeasonName".into(), Value::String(season_name));
    }
    if let Some(forced_sort_name) = take_string_field(source_item, "ForcedSortName") {
        extra_data.insert("ForcedSortName".into(), Value::String(forced_sort_name));
    }
    if let Some(locations) = take_field(source_item, "ProductionLocations")
        .filter(|value| value.as_array().is_some_and(|items| !items.is_empty()))
    {
        extra_data.insert("ProductionLocations".into(), locations);
    }
    if let Some(critic_rating) = f32_field(source_item, "CriticRating") {
        extra_data.insert("CriticRating".into(), json!(critic_rating));
    }
    if let Some(status) = take_string_field(source_item, "Status") {
        extra_data.insert("Status".into(), Value::String(status));
    }
    if let Some(air_days) = take_field(source_item, "AirDays")
        .filter(|value| value.as_array().is_some_and(|items| !items.is_empty()))
    {
        extra_data.insert("AirDays".into(), air_days);
    }
    if let Some(air_time) = take_string_field(source_item, "AirTime") {
        extra_data.insert("AirTime".into(), Value::String(air_time));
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

fn extract_tagline(source_item: &mut Value) -> Option<String> {
    let from_array = take_field(source_item, "Taglines").and_then(|value| match value {
        Value::Array(values) => match values.into_iter().next() {
            Some(Value::String(s)) => Some(s),
            _ => None,
        },
        _ => None,
    });
    from_array.or_else(|| take_string_field(source_item, "Tagline"))
}

// A source lock belongs to the value we actually received. An explicit
// empty cast is a value. Missing or unresolved credits must remain retryable.
fn metadata_fields(source_item: &mut Value, people: Option<Value>) -> MediaItemUpdate {
    let mut locked_fields = take_field(source_item, "LockedFields");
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
        original_title: take_string_field(source_item, "OriginalTitle"),
        sort_name: take_string_field(source_item, "SortName"),
        overview: take_string_field(source_item, "Overview"),
        tagline: extract_tagline(source_item),
        production_year: i32_field(source_item, "ProductionYear"),
        community_rating: f32_field(source_item, "CommunityRating"),
        official_rating: take_string_field(source_item, "OfficialRating"),
        premiere_date: date_field(source_item, "PremiereDate"),
        end_date: date_field(source_item, "EndDate"),
        provider_ids: take_field(source_item, "ProviderIds"),
        genres: take_field(source_item, "Genres"),
        studios: take_field(source_item, "Studios"),
        tags: take_field(source_item, "Tags"),
        external_urls: take_field(source_item, "ExternalUrls"),
        remote_trailers: take_field(source_item, "RemoteTrailers"),
        people,
        locked_fields,
        ..Default::default()
    }
}

pub(super) fn build_migrated_metadata(
    source_item: &mut Value,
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

pub(in crate::emby_migration) async fn migration_owner(
    state: &MigrationService,
    version: i64,
) -> AppResult<emby_db::models::MediaItemRow> {
    items::get_by_id_projected(
        &state.db,
        version,
        items::MediaItemFields {
            images: false,
            provider_ids: true,
            locked_fields: true,
            ..items::MediaItemFields::BASIC
        },
    )
    .await?
    .ok_or(AppError::MissingObject)
}

/// Reject malformed coordinates instead of interpreting them as a request to
/// clear an existing end. Apply local locks before provider matching.
pub(super) fn import_span(
    item: &Value,
    kind: &str,
    observed: Option<&ObservedScrapeIdentity>,
) -> AppResult<(Option<i32>, Option<i32>, bool)> {
    use emby_core::{episode_range::EpisodeSpan, metadata_fields::field_locked};
    if kind != "Episode" {
        return Ok((i32_field(item, "IndexNumber"), None, false));
    }
    let coordinate = |key: &str| match item.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => i32_field(item, key)
            .map(Some)
            .ok_or_else(|| AppError::BadGateway(format!("Invalid episode {key}"))),
    };
    let start = coordinate("IndexNumber")?;
    let end = coordinate("IndexNumberEnd")?;
    if observed.is_some_and(|o| o.is_locked || field_locked(&o.locked_fields, "IndexNumber")) {
        return Ok((None, None, false));
    }
    let effective_start = start.or_else(|| observed.and_then(|o| o.index_number));
    EpisodeSpan::validate_edit(kind, effective_start, end)
        .map_err(|msg| AppError::BadGateway(msg.into()))?;
    if end.is_some()
        && observed.is_some_and(|o| {
            !o.normalized_provider_ids.is_empty() && field_locked(&o.locked_fields, "ProviderIds")
        })
    {
        return Err(AppError::Conflict(
            "Episode range conflicts with protected provider IDs".into(),
        ));
    }
    let clear =
        end.is_none() && (start.is_some() || item.get("IndexNumberEnd") == Some(&Value::Null));
    Ok((start, end, clear))
}

fn strm_change(
    old: Option<&str>,
    target: &str,
    size: Option<i64>,
    streams: &Value,
    extra: &Value,
) -> SourceChange {
    SourceChange::for_strm_existing(old, target, size, streams, source_type_switched(extra))
}

pub(in crate::emby_migration) struct MetadataTarget<'a> {
    pub(in crate::emby_migration) strm_target: Option<String>,
    pub(in crate::emby_migration) physical: Option<&'a items::MigrationTargetRow>,
    pub(in crate::emby_migration) library_id: i64,
    pub(in crate::emby_migration) observed: ObservedScrapeIdentity,
    pub(in crate::emby_migration) number: Option<items::SeasonNumber>,
}

pub(in crate::emby_migration) async fn import_source_item(
    state: &MigrationService,
    source_item: &mut Value,
    target: MetadataTarget<'_>,
    mappings: &[PathMapping],
    source_server_id: &str,
    people_cache: &PersonImportCache,
) -> AppResult<items::MigrationOutcome> {
    let (people, credits) = import_credits(source_item, source_server_id, people_cache)?;
    take_field(source_item, "People");
    let extra_data = build_item_extra_data(source_item, source_server_id);
    let item_type = string_field(source_item, "Type");
    let (index_number, index_number_end, clear_index_number_end) = import_span(
        source_item,
        item_type.as_deref().unwrap_or_default(),
        Some(&target.observed),
    )?;
    let update = MediaItemUpdate {
        name: take_string_field(source_item, "Name"),
        run_time_ticks: i64_field(source_item, "RunTimeTicks"),
        index_number,
        index_number_end,
        clear_index_number_end,
        parent_index_number: target
            .number
            .map(|n| n.number)
            .or_else(|| i32_field(source_item, "ParentIndexNumber")),
        extra_data: Some(Value::Object(extra_data)),
        ..metadata_fields(source_item, people)
    };
    let media = match item_type.as_deref() {
        Some("Movie" | "Episode" | "Video") => {
            prepare_media_info(source_item, Some(target.observed.version_id), mappings)
                .map(Into::into)
        }
        _ => None,
    };
    let chapters = if target.physical.is_some() {
        extract_sanitized_chapters(source_item)?
    } else {
        None
    };
    let observed = &target.observed;
    if clear_index_number_end
        && observed.index_number_end.is_some()
        && let Some(providers) = update.provider_ids.as_ref()
        && !emby_core::metadata_fields::field_locked(&observed.locked_fields, "ProviderIds")
    {
        // The generic binding lookup uses the old end. Do not attach to or
        // steal a different owner's identity on a multi-to-single conversion.
        let keys: Vec<_> =
            emby_db::repo::scrape_tracking::normalize_observed_provider_map(providers)?
                .into_iter()
                .map(|(key, value)| ("Episode".to_owned(), key, value))
                .collect();
        let owners = items::entity_candidates_by_providers(&state.db, &keys).await?;
        if owners
            .values()
            .flatten()
            .any(|row| row.library_id == target.library_id && row.entity_id != observed.entity_id)
        {
            return Err(AppError::Conflict(
                "Episode provider already has a different owner".into(),
            ));
        }
    }
    let strm = target
        .strm_target
        .as_deref()
        .map(|target| items::MigrationStrm {
            target,
            replace_content: |old, target, size, streams, extra| {
                strm_change(old, target, size, streams, extra) == SourceChange::Replaced
            },
        });
    update
        .apply_imported_with_strm(
            &state.db,
            items::MigrationMetadata {
                observed,
                physical: target.physical,
                number: target.number,
                credits: &credits,
                media: media.as_ref(),
                chapters: chapters.as_ref(),
            },
            strm,
        )
        .await
        .map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strm_refresh_distinguishes_rotation_replacement_and_source_switch() {
        let old = "https://cdn.test/movie?token=old";
        let rotated = "https://cdn.test/movie?token=new";
        let streams = json!([{"Type":"Video"}]);
        for (target, expected) in [
            (old, SourceChange::Unchanged),
            (rotated, SourceChange::Updated),
            ("https://cdn.test/movie?edition=2", SourceChange::Replaced),
        ] {
            assert_eq!(
                strm_change(Some(old), target, None, &streams, &json!({})),
                expected
            );
        }
        assert_eq!(
            strm_change(None, old, None, &streams, &json!({})),
            SourceChange::Replaced
        );
        assert_eq!(
            strm_change(
                Some(old),
                old,
                None,
                &json!([]),
                &json!({"SourceTypeSwitched":true})
            ),
            SourceChange::Replaced
        );
    }

    #[test]
    fn episode_edits_distinguish_clear_absent_invalid_and_protected() -> AppResult<()> {
        let mut observed = ObservedScrapeIdentity {
            version_id: 10,
            entity_id: 20,
            normalized_provider_ids: vec![("tmdb".into(), "42".into())],
            is_locked: false,
            locked_fields: Vec::new(),
            scrape_state: None,
            entity_date_modified: None,
            series_entity_id: None,
            parent_provider_ids: None,
            parent_index_number: Some(1),
            index_number: Some(1),
            index_number_end: None,
        };
        for (item, expected) in [
            (json!({}), (None, None, false)),
            (json!({"IndexNumberEnd":null}), (None, None, true)),
            (json!({"IndexNumber":4}), (Some(4), None, true)),
            (
                json!({"IndexNumber":1,"IndexNumberEnd":"3"}),
                (Some(1), Some(3), false),
            ),
        ] {
            assert_eq!(import_span(&item, "Episode", Some(&observed))?, expected);
        }
        for bad in [json!("bad"), json!(0), json!(1.2), json!(4294967296_i64)] {
            assert!(
                import_span(&json!({"IndexNumberEnd":bad}), "Episode", Some(&observed)).is_err()
            );
        }
        let multi = json!({"IndexNumber":1,"IndexNumberEnd":3});
        for key in ["ProviderIds", "uniqueid", "tmdbid"] {
            observed.locked_fields = vec![key.to_owned()];
            assert!(import_span(&multi, "Episode", Some(&observed)).is_err());
        }
        observed.locked_fields.push("episode".into());
        assert_eq!(
            import_span(&multi, "Episode", Some(&observed))?,
            (None, None, false)
        );
        Ok(())
    }

    #[test]
    fn import_defaults_missing_locks_but_never_erases_invalid_values_before_validation() {
        let locks = |mut json: Value| {
            build_migrated_metadata(&mut json, "server", "Movie".into(), None).locked_fields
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
