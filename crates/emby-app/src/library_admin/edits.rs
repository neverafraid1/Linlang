//! Changes to library records and their playable versions.
use super::LibraryAdmin;
use crate::{AppError, AppResult};
use emby_catalog::{item_dto::normalize_people_for_item, presentation::parse_emby_datetime};
use emby_dto::base_item::BaseItemPerson;
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};

pub async fn update(state: &LibraryAdmin, uid: i64, body: Value) -> AppResult<()> {
    let provider_ids = body.get("ProviderIds").filter(|value| value.is_object());
    if emby_db::repo::collections::get_by_id(&state.db, uid)
        .await?
        .is_some()
    {
        let name = body.get("Name").and_then(|value| value.as_str());
        let overview = body.get("Overview").and_then(|value| value.as_str());
        // Emby accepts LockData in the generic item-update DTO, but BoxSet
        // updates do not persist it through this endpoint.
        let lock_data = None;
        emby_db::repo::collections::update_manual_metadata(
            &state.db,
            uid,
            name,
            overview,
            body.get("Overview").is_some(),
            provider_ids,
            lock_data,
        )
        .await?;
        state.media_cache.invalidate_media_read_cache().await;
        return Ok(());
    }
    let current = emby_db::repo::items::get_by_id(&state.db, uid)
        .await?
        .ok_or(AppError::MissingObject)?;
    let people = if let Some(incoming) = body.get("People").and_then(Value::as_array) {
        let ids: Vec<_> = incoming.iter().filter_map(decimal_person_id).collect();
        let identities = emby_db::repo::people::identity_keys_by_ids(&state.db, &ids).await?;
        Some(restore_item_credits(
            &current.r#type,
            &current.people,
            incoming,
            &identities,
        )?)
    } else {
        None
    };
    let tagline = body
        .get("Tagline")
        .and_then(|v| v.as_str())
        .map(String::from)
        .or_else(|| {
            body.get("Taglines")
                .and_then(|v| v.as_array())
                .and_then(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str())
                        .find(|s| !s.is_empty())
                })
                .map(String::from)
        });
    let extra_data = extra_data_update_from_item_body(&body);
    let update = emby_db::repo::items::MediaItemUpdate {
        name: body.get("Name").and_then(|v| v.as_str()).map(String::from),
        original_title: body
            .get("OriginalTitle")
            .and_then(|v| v.as_str())
            .map(String::from),
        sort_name: body
            .get("SortName")
            .and_then(|v| v.as_str())
            .map(String::from),
        overview: body
            .get("Overview")
            .and_then(|v| v.as_str())
            .map(String::from),
        tagline,
        production_year: optional_i32_field(&body, "ProductionYear")?,
        clear_production_year: body.get("ProductionYear").is_some_and(Value::is_null),
        community_rating: body
            .get("CommunityRating")
            .and_then(|v| v.as_f64())
            .map(|v| v as f32),
        clear_community_rating: body.get("CommunityRating").is_some_and(Value::is_null),
        official_rating: body
            .get("OfficialRating")
            .and_then(|v| v.as_str())
            .map(String::from),
        premiere_date: body
            .get("PremiereDate")
            .and_then(|v| v.as_str())
            .and_then(parse_emby_datetime),
        end_date: body
            .get("EndDate")
            .and_then(|v| v.as_str())
            .and_then(parse_emby_datetime),
        run_time_ticks: body.get("RunTimeTicks").and_then(|v| v.as_i64()),
        index_number: optional_i32_field(&body, "IndexNumber")?,
        parent_index_number: optional_i32_field(&body, "ParentIndexNumber")?,
        genres: body.get("Genres").cloned(),
        studios: body.get("Studios").cloned(),
        people,
        tags: body.get("Tags").cloned(),
        provider_ids: provider_ids.cloned(),
        replace_provider_ids: provider_ids.is_some(),
        external_urls: body.get("ExternalUrls").cloned(),
        remote_trailers: body.get("RemoteTrailers").cloned(),
        locked_fields: body.get("LockedFields").cloned(),
        extra_data,
        is_locked: body.get("LockData").and_then(Value::as_bool),
        ..Default::default()
    };
    emby_db::repo::items::update_metadata(&state.db, uid, &update).await?;
    state.media_cache.invalidate_media_read_cache().await;
    Ok(())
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

pub(super) fn optional_i32_field(body: &Value, field: &str) -> AppResult<Option<i32>> {
    body.get(field)
        .and_then(Value::as_i64)
        .map(|value| {
            i32::try_from(value).map_err(|_| {
                AppError::ValidationError(format!("{field} is outside the supported range"))
            })
        })
        .transpose()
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
    let mut existing_ids = emby_db::repo::items::existing_version_ids(&state.db, &parsed)
        .await?
        .into_iter()
        .collect::<HashSet<_>>();

    let ids: Vec<_> = parsed
        .into_iter()
        .filter(|id| existing_ids.remove(id))
        .collect();
    if ids.len() < 2 {
        return Ok(MergeOutcome::TooFew);
    }
    // A manual merge is explicitly a presentation merge. Validate, lock, and
    // move only the selected playable versions inside one DB transaction so
    // concurrent metadata updates or deletes cannot cause TOCTOU corruption.
    let removed_image_paths =
        match emby_db::repo::items::merge_versions_into_primary(&state.db, ids[0], &ids[1..])
            .await?
        {
            emby_db::repo::items::MergeVersionsResult::Merged(paths) => paths,
            emby_db::repo::items::MergeVersionsResult::MissingItem(id) => {
                return Err(AppError::InternalError(format!(
                    "Merged item {id} disappeared"
                )));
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
