use serde_json::{Map, Value};
use std::collections::HashMap;
pub fn emby_date(dt: chrono::DateTime<chrono::Utc>) -> String {
    format!(
        "{}.{:07}Z",
        dt.format("%Y-%m-%dT%H:%M:%S"),
        dt.timestamp_subsec_nanos() / 100
    )
}

pub fn stable_tag(input: &str) -> String {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    input.hash(&mut h);
    format!("{:016x}", h.finish())
}

/// Preserve existing fields and normalize any non-object value to an empty map.
pub fn ensure_json_object(value: &mut Value) -> &mut Map<String, Value> {
    loop {
        match value {
            Value::Object(object) => return object,
            _ => *value = Value::Object(Map::new()),
        }
    }
}

pub fn parse_emby_datetime(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|dt| dt.with_timezone(&chrono::Utc))
        .ok()
        .or_else(|| {
            chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d")
                .ok()
                .and_then(|date| date.and_hms_opt(0, 0, 0))
                .map(|dt| {
                    chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(dt, chrono::Utc)
                })
        })
}

/// Leniently decode a stored `provider_ids` JSONB object into string pairs:
/// converts finite JSON numbers to strings, ignores `null`/non-scalar/blank
/// values, trims keys and values, and canonicalizes standard Emby provider keys
/// (`Tmdb`, `Imdb`, `Tvdb`, `Bangumi`) while preserving custom keys.
pub fn normalize_provider_ids(raw: &Value) -> HashMap<String, String> {
    let Some(obj) = raw.as_object() else {
        return HashMap::new();
    };
    let mut out = HashMap::with_capacity(obj.len());
    for (key, value) in obj {
        let trimmed_key = key.trim();
        if trimmed_key.is_empty() {
            continue;
        }
        let val = match value {
            Value::String(s) => {
                let trimmed = s.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_owned())
            }
            Value::Number(n) => (n.as_i64().is_some()
                || n.as_u64().is_some()
                || n.as_f64().is_some_and(f64::is_finite))
            .then(|| n.to_string()),
            _ => None,
        };
        if let Some(val) = val {
            let canonical_key = if trimmed_key.eq_ignore_ascii_case("tmdb") {
                "Tmdb".to_owned()
            } else if trimmed_key.eq_ignore_ascii_case("imdb") {
                "Imdb".to_owned()
            } else if trimmed_key.eq_ignore_ascii_case("tvdb") {
                "Tvdb".to_owned()
            } else if trimmed_key.eq_ignore_ascii_case("bangumi") {
                "Bangumi".to_owned()
            } else {
                trimmed_key.to_owned()
            };
            if canonical_key == trimmed_key || !out.contains_key(&canonical_key) {
                out.insert(canonical_key, val);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn normalize_provider_ids_keeps_valid_entries_across_numbers_and_nulls() {
        let normalized = normalize_provider_ids(&json!({
            "Tmdb": 123,
            "Imdb": null,
            "Tvdb": "456",
            "bangumi": 400602,
            "CustomKey": "  abc  ",
            "Blank": "   ",
            "  ": "ignored",
            "BoolVal": true,
            "Nested": {"a": 1},
        }));
        assert_eq!(
            normalized,
            HashMap::from([
                ("Tmdb".into(), "123".into()),
                ("Tvdb".into(), "456".into()),
                ("Bangumi".into(), "400602".into()),
                ("CustomKey".into(), "abc".into()),
            ])
        );
    }

    #[test]
    fn normalize_provider_ids_prefers_exact_canonical_key_over_other_casing() {
        let normalized = normalize_provider_ids(&json!({
            "TMDB": "111",
            "Tmdb": "222",
            "tmdb": "333",
            "imdb": "tt0042",
        }));
        assert_eq!(normalized.get("Tmdb").map(String::as_str), Some("222"));
        assert_eq!(normalized.get("Imdb").map(String::as_str), Some("tt0042"));
        assert_eq!(normalized.len(), 2);

        assert!(normalize_provider_ids(&Value::Null).is_empty());
        assert!(normalize_provider_ids(&json!(["123"])).is_empty());
    }
}
