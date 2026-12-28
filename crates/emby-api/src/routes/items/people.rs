//! Virtual Person records, normalization, filtering, and mixed-list person projection.

use super::query::{ItemsQuery, csv_values};
use crate::error::ApiResult;
use crate::state::ApiState;
use emby_db::repo::{items::ItemQuery, people};
use serde_json::Value;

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
) -> ApiResult<()> {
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
