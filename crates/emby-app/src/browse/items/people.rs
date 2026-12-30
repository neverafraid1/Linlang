//! Normalize the person filters shared by media listings.

use super::query::csv_values;
use emby_db::repo::items::ItemQuery;

pub(super) fn apply_person_filters(
    query: &mut ItemQuery,
    person_ids: Option<&str>,
    persons: Option<&str>,
    person_types: Option<&str>,
) {
    let requested_ids = csv_values(person_ids);
    // Some clients send the display label along with the selected person.
    // A name-only filter must never broaden an explicit identity selection.
    if requested_ids.is_empty() {
        let names = csv_values(persons);
        if !names.is_empty() {
            query.person_names = Some(names);
        }
    } else {
        query.person_ids = Some(requested_ids);
    }
    let types = person_type_filter_values(person_types);
    if !types.is_empty() {
        query.person_types = Some(types);
    }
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
