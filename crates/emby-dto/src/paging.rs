use serde::{Deserialize, Deserializer, de};
/// Applies Emby's query-result count semantics after pagination. A positive
/// page that starts beyond the result set reports zero, while `Limit=0`
/// remains a count-only request and retains the real total.
pub fn emby_paged_total_record_count(
    enable_total_record_count: Option<bool>,
    start_index: Option<i64>,
    limit: Option<i64>,
    total: i32,
    returned_items: usize,
) -> i32 {
    if enable_total_record_count == Some(false) {
        return 0;
    }
    if returned_items == 0 && start_index.unwrap_or(0) > 0 && limit.unwrap_or(1) > 0 {
        0
    } else {
        total
    }
}

pub fn empty_i64_as_none<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
where
    D: Deserializer<'de>,
{
    parse_optional_number::<i64, D>(deserializer)
}

pub fn empty_i32_as_none<'de, D>(deserializer: D) -> Result<Option<i32>, D::Error>
where
    D: Deserializer<'de>,
{
    parse_optional_number::<i32, D>(deserializer)
}

pub fn empty_u32_as_none<'de, D>(deserializer: D) -> Result<Option<u32>, D::Error>
where
    D: Deserializer<'de>,
{
    parse_optional_number::<u32, D>(deserializer)
}

fn parse_optional_number<'de, T, D>(deserializer: D) -> Result<Option<T>, D::Error>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
    D: Deserializer<'de>,
{
    let raw = Option::<String>::deserialize(deserializer)?;
    let Some(value) = raw
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(None);
    };
    value.parse::<T>().map(Some).map_err(de::Error::custom)
}
