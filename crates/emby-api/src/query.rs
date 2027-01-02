use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    num::IntErrorKind,
};

use crate::error::ApiError;
use axum::{
    body::Body,
    extract::MatchedPath,
    http::{Method, Request, StatusCode, uri::PathAndQuery},
    middleware::Next,
    response::{IntoResponse, Response},
};

pub(crate) fn admin_page_window(
    raw_start_index: Option<i32>,
    limit: Option<i32>,
) -> (usize, usize, bool) {
    let start = raw_start_index.unwrap_or(0);
    // Devices and API keys default to 300 entries. Any nonzero StartIndex
    // without a Limit requests one entry and a total, even if clamped to zero.
    let page_limit = match limit {
        Some(limit) => limit.max(0) as usize,
        None if start != 0 => 1,
        None => 300,
    };
    let reports_total = limit.is_some() || start != 0;
    (start.max(0) as usize, page_limit, reports_total)
}

struct BooleanQueryRoute {
    method: &'static str,
    shape: &'static str,
    parameters: &'static [&'static str],
}

include!(concat!(env!("OUT_DIR"), "/openapi_boolean_query_routes.rs"));

#[derive(Clone, Copy)]
enum IntegerQueryKind {
    Int32,
    Int64,
}

#[derive(Clone, Copy)]
struct IntegerQueryParameter {
    name: &'static str,
    kind: IntegerQueryKind,
}

struct IntegerQueryRoute {
    method: &'static str,
    shape: &'static str,
    parameters: &'static [IntegerQueryParameter],
}

include!(concat!(env!("OUT_DIR"), "/openapi_integer_query_routes.rs"));

include!(concat!(
    env!("OUT_DIR"),
    "/openapi_query_parameter_names.rs"
));

// Emby/Linlang query parameter names not enumerated individually on every
// OpenAPI operation (sorted by ASCII-lowercase key).
const EXTRA_CANONICAL_QUERY_NAMES: &[(&str, &str)] = &[
    ("apikey", "ApiKey"),
    ("deviceid", "DeviceId"),
    ("enablemultipartformdata", "EnableMultipartFormData"),
    ("enabletotalrecordcount", "EnableTotalRecordCount"),
    ("hide", "Hide"),
    ("is4k", "Is4K"),
    ("libraryid", "LibraryId"),
    ("list_item_ids", "ListItemIds"),
];

// The generated table covers documented query parameters. These entries appear
// in Emby's shared `BaseItemsRequest` schema rather than the individual
// operations, but the real server parses them on these routes.
const IMPLEMENTED_BOOLEAN_QUERY_ROUTES: &[BooleanQueryRoute] = &[
    BooleanQueryRoute {
        method: "GET",
        shape: "/Items",
        parameters: &["EnableTotalRecordCount"],
    },
    BooleanQueryRoute {
        method: "GET",
        shape: "/Items/Prefixes",
        parameters: &["EnableTotalRecordCount"],
    },
    BooleanQueryRoute {
        method: "GET",
        shape: "/Users/{}/Items",
        parameters: &["EnableTotalRecordCount"],
    },
    BooleanQueryRoute {
        method: "GET",
        shape: "/Users/{}/Items/Resume",
        parameters: &["EnableTotalRecordCount"],
    },
    BooleanQueryRoute {
        method: "GET",
        shape: "/Users/{}/Suggestions",
        parameters: &["EnableTotalRecordCount"],
    },
    BooleanQueryRoute {
        method: "POST",
        shape: "/Items/{}/RemoteImages/Download",
        parameters: &["Wait"],
    },
    BooleanQueryRoute {
        method: "POST",
        shape: "/Items/{}/PlaybackInfo",
        parameters: &[
            "EnableDirectPlay",
            "EnableDirectStream",
            "EnableTranscoding",
        ],
    },
    BooleanQueryRoute {
        method: "GET",
        shape: "/Webhooks/Sample",
        parameters: &["EnableMultipartFormData"],
    },
];

/// Emby treats query parameters without a value as if they were omitted.
/// Axum's serde extractor otherwise rejects values such as `Limit&Recursive`.
pub async fn omit_empty_query_parameters(mut request: Request<Body>, next: Next) -> Response {
    let Some(query) = request.uri().query() else {
        return next.run(request).await;
    };
    let matched_path = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str);
    let normalized = match normalize_emby_query_parameters(query, request.method(), matched_path) {
        Ok(Cow::Borrowed(_)) => return next.run(request).await,
        Ok(Cow::Owned(normalized)) if normalized == query => return next.run(request).await,
        Ok(Cow::Owned(normalized)) => normalized,
        Err(message) => {
            return ApiError::PlainText {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                message,
            }
            .into_response();
        }
    };

    let path_and_query = if normalized.is_empty() {
        request.uri().path().to_string()
    } else {
        format!("{}?{normalized}", request.uri().path())
    };
    if let Ok(path_and_query) = path_and_query.parse::<PathAndQuery>() {
        let mut parts = request.uri().clone().into_parts();
        parts.path_and_query = Some(path_and_query);
        if let Ok(uri) = axum::http::Uri::from_parts(parts) {
            *request.uri_mut() = uri;
        }
    }
    next.run(request).await
}

enum SliceList<T: 'static> {
    Empty,
    One(&'static [T]),
    Two(&'static [T], &'static [T]),
    Many(Vec<&'static [T]>),
}

impl<T: Copy + 'static> SliceList<T> {
    fn push(&mut self, slice: &'static [T]) {
        if slice.is_empty() {
            return;
        }
        *self = match std::mem::replace(self, Self::Empty) {
            Self::Empty => Self::One(slice),
            Self::One(a) => Self::Two(a, slice),
            Self::Two(a, b) => Self::Many(vec![a, b, slice]),
            Self::Many(mut list) => {
                list.push(slice);
                Self::Many(list)
            }
        };
    }

    fn find(&self, mut predicate: impl FnMut(T) -> bool) -> Option<T> {
        let find_in = |s: &'static [T], pred: &mut dyn FnMut(T) -> bool| {
            s.iter().copied().find(|&item| pred(item))
        };
        match self {
            Self::Empty => None,
            Self::One(a) => find_in(a, &mut predicate),
            Self::Two(a, b) => find_in(a, &mut predicate).or_else(|| find_in(b, &mut predicate)),
            Self::Many(list) => list.iter().find_map(|s| find_in(s, &mut predicate)),
        }
    }
}

fn is_canonical_decimal_integer(raw: &str, kind: IntegerQueryKind) -> bool {
    let bytes = raw.as_bytes();
    if bytes.is_empty()
        || bytes[0] == b'+'
        || (bytes[0] == b'0' && bytes.len() > 1)
        || bytes.starts_with(b"-0")
        || !bytes
            .iter()
            .enumerate()
            .all(|(idx, &b)| b.is_ascii_digit() || (idx == 0 && b == b'-'))
    {
        return false;
    }
    match kind {
        IntegerQueryKind::Int32 => raw.parse::<i32>().is_ok(),
        IntegerQueryKind::Int64 => raw.parse::<i64>().is_ok(),
    }
}

fn can_pass_through_emby_query(
    query: &str,
    is_internal_admin_route: bool,
    boolean_parameters: &SliceList<&'static str>,
    integer_parameters: &SliceList<IntegerQueryParameter>,
) -> bool {
    if query.is_empty() {
        return true;
    }
    let mut seen_names = [""; 32];
    for (seen_len, part) in query.split('&').enumerate() {
        let Some((raw_name, raw_value)) = part.split_once('=') else {
            return false;
        };
        if raw_name.is_empty()
            || raw_value.is_empty()
            || raw_name.bytes().any(|b| b == b'+' || b == b'%')
            || seen_len >= seen_names.len()
            || seen_names[..seen_len]
                .iter()
                .any(|prev| prev.eq_ignore_ascii_case(raw_name))
        {
            return false;
        }
        seen_names[seen_len] = raw_name;

        if let Some(parameter) = canonical_integer_query_parameter(integer_parameters, raw_name) {
            if parameter.name != raw_name
                || !is_canonical_decimal_integer(raw_value, parameter.kind)
            {
                return false;
            }
            continue;
        }
        if let Some(canonical_bool) =
            canonical_boolean_query_parameter(boolean_parameters, raw_name)
        {
            if canonical_bool != raw_name || (raw_value != "true" && raw_value != "false") {
                return false;
            }
            continue;
        }
        if !is_internal_admin_route
            && let Some(canonical_name) = canonical_query_parameter_name(raw_name)
            && canonical_name != raw_name
        {
            return false;
        }
    }
    true
}

fn normalize_emby_query_parameters<'a>(
    query: &'a str,
    method: &Method,
    matched_path: Option<&str>,
) -> Result<Cow<'a, str>, String> {
    // ASP.NET's binder joins repeated numeric values with commas, parses
    // parameter names case-insensitively, and reports a plain-text 500 for
    // malformed or overflowing values. Validate and canonicalize those values
    // before Axum's serde extractor can turn them into a structurally different
    // 400 response.
    let route_shape = matched_path
        .map(strip_emby_route_prefix)
        .map(path_template_shape);
    let is_internal_admin_route = matched_path.is_some_and(|path| {
        path.split('/')
            .any(|segment| segment.eq_ignore_ascii_case("linlang"))
    });
    let boolean_parameters = boolean_query_parameters(method, route_shape.as_deref());
    let integer_parameters = integer_query_parameters(method, route_shape.as_deref());
    if can_pass_through_emby_query(
        query,
        is_internal_admin_route,
        &boolean_parameters,
        &integer_parameters,
    ) {
        return Ok(Cow::Borrowed(query));
    }

    // Record numeric groups in first-seen order, including empty first
    // occurrences. Numeric binding errors take precedence over booleans.
    let mut groups = Vec::<(IntegerQueryParameter, Vec<Cow<'a, str>>)>::new();
    let mut positions = HashMap::<&'static str, usize>::new();
    let mut parts = Vec::new();
    for part in query.split('&') {
        let Some((raw_name, raw_value)) = part.split_once('=') else {
            continue;
        };
        if raw_name.is_empty() {
            continue;
        }
        let name = decode_form_component(raw_name);
        let integer = canonical_integer_query_parameter(&integer_parameters, &name);
        if let Some(parameter) = integer {
            let index = *positions.entry(parameter.name).or_insert_with(|| {
                groups.push((parameter, Vec::new()));
                groups.len() - 1
            });
            if raw_value.is_empty() {
                continue;
            }
            groups[index].1.push(decode_form_component(raw_value));
            if groups[index].1.len() > 1 {
                continue;
            }
        }
        if !raw_value.is_empty() {
            parts.push((part, raw_value, name, integer));
        }
    }
    let mut normalized_integers = HashMap::new();
    for (parameter, values) in groups {
        if !values.is_empty() {
            let joined: Cow<'_, str> = if values.len() == 1 {
                Cow::Borrowed(values[0].as_ref())
            } else {
                Cow::Owned(values.join(","))
            };
            let value = normalize_integer_query_value(&joined, parameter.kind)?;
            normalized_integers.insert(parameter.name, value);
        }
    }
    let mut values = Vec::<String>::new();
    let mut seen_boolean_names = HashSet::new();
    let mut seen_canonical_positions = HashMap::<&'static str, usize>::new();

    for (part, raw_value, name, integer) in parts {
        if let Some(parameter) = integer {
            values.push(format!(
                "{}={}",
                parameter.name, normalized_integers[parameter.name]
            ));
            continue;
        }
        let Some(canonical_name) = canonical_boolean_query_parameter(&boolean_parameters, &name)
        else {
            if !is_internal_admin_route
                && let Some(canonical_name) = canonical_query_parameter_name(&name)
            {
                if let Some(&pos) = seen_canonical_positions.get(canonical_name) {
                    // Auth tokens (`ApiKey`) must never be comma-joined into
                    // `token,token` when clients send both `api_key` and `ApiKey`.
                    if canonical_name != "ApiKey" {
                        // Emby's ASP.NET model binder joins repeated string query
                        // parameters with commas regardless of key casing.
                        values[pos].push(',');
                        values[pos].push_str(raw_value);
                    }
                } else {
                    seen_canonical_positions.insert(canonical_name, values.len());
                    values.push(format!("{canonical_name}={raw_value}"));
                }
            } else {
                values.push(part.to_string());
            }
            continue;
        };

        // Emby ignores empty values and keeps the first remaining duplicate,
        // even when the names use different casing.
        if !seen_boolean_names.insert(canonical_name) {
            continue;
        }

        let value = decode_form_component(raw_value);
        let normalized = if value.trim().eq_ignore_ascii_case("true") {
            "true"
        } else if value.trim().eq_ignore_ascii_case("false") {
            "false"
        } else {
            return Err(format!(
                "String '{value}' was not recognized as a valid Boolean."
            ));
        };
        values.push(format!("{canonical_name}={normalized}"));
    }

    Ok(Cow::Owned(values.join("&")))
}

fn dotnet_int_error_message(raw: &str, kind: &IntErrorKind, type_name: &str) -> String {
    match kind {
        IntErrorKind::PosOverflow | IntErrorKind::NegOverflow => {
            format!("Value was either too large or too small for an {type_name}.")
        }
        _ => format!("The input string '{raw}' was not in a correct format."),
    }
}

pub(crate) fn parse_dotnet_i32_str(raw: &str) -> Result<i32, String> {
    raw.trim()
        .parse::<i32>()
        .map_err(|error| dotnet_int_error_message(raw, error.kind(), "Int32"))
}

pub(crate) fn parse_dotnet_i64_str(raw: &str) -> Result<i64, String> {
    raw.trim()
        .parse::<i64>()
        .map_err(|error| dotnet_int_error_message(raw, error.kind(), "Int64"))
}

pub(crate) fn parse_dotnet_i32(raw: &str) -> Result<i32, ApiError> {
    parse_dotnet_i32_str(raw).map_err(|message| ApiError::PlainText {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message,
    })
}

pub(crate) fn parse_dotnet_i64(raw: &str) -> Result<i64, ApiError> {
    parse_dotnet_i64_str(raw).map_err(|message| ApiError::PlainText {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message,
    })
}

pub(crate) fn parse_dotnet_optional_i32(value: Option<&str>) -> Result<Option<i32>, ApiError> {
    value.map(parse_dotnet_i32).transpose()
}

fn normalize_integer_query_value(value: &str, kind: IntegerQueryKind) -> Result<String, String> {
    match kind {
        IntegerQueryKind::Int32 => parse_dotnet_i32_str(value).map(|v| v.to_string()),
        IntegerQueryKind::Int64 => parse_dotnet_i64_str(value).map(|v| v.to_string()),
    }
}

fn cmp_ascii_lowercase_key(lowercase_key: &str, candidate: &str) -> std::cmp::Ordering {
    lowercase_key
        .bytes()
        .cmp(candidate.bytes().map(|b| b.to_ascii_lowercase()))
}

fn canonical_query_parameter_name(value: &str) -> Option<&'static str> {
    if let Ok(index) = OPENAPI_QUERY_PARAMETER_NAMES
        .binary_search_by(|(key, _)| cmp_ascii_lowercase_key(key, value))
    {
        return Some(OPENAPI_QUERY_PARAMETER_NAMES[index].1);
    }
    if let Ok(index) =
        EXTRA_CANONICAL_QUERY_NAMES.binary_search_by(|(key, _)| cmp_ascii_lowercase_key(key, value))
    {
        return Some(EXTRA_CANONICAL_QUERY_NAMES[index].1);
    }
    None
}

fn canonical_boolean_query_parameter(
    parameters: &SliceList<&'static str>,
    value: &str,
) -> Option<&'static str> {
    parameters.find(|name| name.eq_ignore_ascii_case(value))
}

fn canonical_integer_query_parameter(
    parameters: &SliceList<IntegerQueryParameter>,
    value: &str,
) -> Option<IntegerQueryParameter> {
    parameters.find(|parameter| parameter.name.eq_ignore_ascii_case(value))
}

fn query_spec_method(method: &Method) -> &str {
    if *method == Method::HEAD {
        "GET"
    } else {
        method.as_str()
    }
}

fn boolean_query_parameters(method: &Method, shape: Option<&str>) -> SliceList<&'static str> {
    let Some(shape) = shape else {
        return SliceList::Empty;
    };
    let spec_method = query_spec_method(method);
    let mut out = SliceList::Empty;
    for route in OPENAPI_BOOLEAN_QUERY_ROUTES
        .iter()
        .chain(IMPLEMENTED_BOOLEAN_QUERY_ROUTES)
    {
        if route.method == spec_method && route.shape == shape {
            out.push(route.parameters);
        }
    }
    out
}

fn integer_query_parameters(
    method: &Method,
    shape: Option<&str>,
) -> SliceList<IntegerQueryParameter> {
    let Some(shape) = shape else {
        return SliceList::Empty;
    };
    let spec_method = query_spec_method(method);
    let mut out = SliceList::Empty;
    for route in OPENAPI_INTEGER_QUERY_ROUTES {
        if route.method == spec_method && route.shape == shape {
            out.push(route.parameters);
        }
    }
    out
}

fn strip_emby_route_prefix(path: &str) -> &str {
    path.strip_prefix("/emby")
        .filter(|rest| rest.starts_with('/'))
        .unwrap_or(path)
}

fn path_template_shape(path: &str) -> Cow<'_, str> {
    let trimmed = path.trim_end_matches('/');
    if !trimmed.contains('{') {
        return Cow::Borrowed(trimmed);
    }
    let mut shape = String::with_capacity(trimmed.len());
    let mut chars = trimmed.chars();
    while let Some(ch) = chars.next() {
        if ch != '{' {
            shape.push(ch);
            continue;
        }
        shape.push_str("{}");
        for placeholder in chars.by_ref() {
            if placeholder == '}' {
                break;
            }
        }
    }
    Cow::Owned(shape)
}

fn decode_form_component(value: &str) -> Cow<'_, str> {
    if !value.bytes().any(|b| b == b'+' || b == b'%') {
        return Cow::Borrowed(value);
    }
    if !value.contains('+') {
        return urlencoding::decode(value).unwrap_or(Cow::Borrowed(value));
    }
    let replaced = value.replace('+', " ");
    match urlencoding::decode(&replaced) {
        Ok(Cow::Borrowed(_)) => Cow::Owned(replaced),
        Ok(Cow::Owned(decoded)) => Cow::Owned(decoded),
        Err(_) => Cow::Borrowed(value),
    }
}

/// Parses a nullable signed integer query parameter through the same path used
/// by Emby's ASP.NET binder. Query keys are case-insensitive, repeated values
/// are joined with commas, and a non-empty malformed value is a plain-text 500
/// rather than Axum's extractor-generated 400.
pub fn parse_emby_optional_i32_query_parameter(
    query: Option<&str>,
    parameter: &str,
) -> Result<Option<i32>, ApiError> {
    let joined = query
        .into_iter()
        .flat_map(|query| query.split('&'))
        .filter_map(|part| part.split_once('='))
        .filter(|&(raw_name, raw_value)| {
            decode_form_component(raw_name).eq_ignore_ascii_case(parameter) && !raw_value.is_empty()
        })
        .map(|(_raw_name, raw_value)| decode_form_component(raw_value))
        .collect::<Vec<_>>()
        .join(",");
    if joined.trim().is_empty() {
        return Ok(None);
    }
    parse_dotnet_i32(&joined).map(Some)
}

/// Returns the raw query values as Emby's model binder exposes them to string
/// parameters: key matching is case-insensitive and repeated values are
/// comma-joined.  Unlike numeric helpers, an explicit empty value remains a
/// value because callers such as `ManifestSubtitles` distinguish it from an
/// omitted parameter.
pub fn parse_emby_string_query_parameter(query: Option<&str>, parameter: &str) -> Option<String> {
    let values = query
        .into_iter()
        .flat_map(|query| query.split('&'))
        .filter_map(|part| part.split_once('='))
        .filter(|(raw_name, _)| decode_form_component(raw_name).eq_ignore_ascii_case(parameter))
        .map(|(_, raw_value)| decode_form_component(raw_value))
        .collect::<Vec<_>>();
    (!values.is_empty()).then(|| values.join(","))
}

pub use emby_dto::paging::{
    emby_paged_total_record_count, empty_i32_as_none, empty_i64_as_none, empty_u32_as_none,
};
#[cfg(test)]
mod tests {
    use crate::error::ApiError;
    use axum::http::{Method, StatusCode};

    use super::{
        emby_paged_total_record_count, normalize_emby_query_parameters,
        parse_emby_optional_i32_query_parameter, parse_emby_string_query_parameter,
    };

    #[test]
    fn removes_valueless_parameters_like_emby() {
        assert_eq!(
            normalize_emby_query_parameters(
                "Recursive&Limit&StartIndex=0&Fields=Overview",
                &Method::GET,
                Some("/Items"),
            )
            .unwrap(),
            "StartIndex=0&Fields=Overview"
        );
    }

    #[test]
    fn preserves_encoded_and_non_empty_values() {
        assert_eq!(
            normalize_emby_query_parameters(
                "SearchTerm=DOTA%20Dragon%27s%20Blood&Limit=10",
                &Method::GET,
                Some("/Items"),
            )
            .unwrap(),
            "SearchTerm=DOTA%20Dragon%27s%20Blood&Limit=10"
        );
    }

    #[test]
    fn normalizes_boolean_names_values_and_duplicates_like_emby() {
        assert_eq!(
            normalize_emby_query_parameters(
                "HasSubtitles=&hassubtitles=TRUE&IsFolder=+false+&isfolder=true&SearchTerm=DOTA",
                &Method::GET,
                Some("/Items"),
            )
            .unwrap(),
            "HasSubtitles=true&IsFolder=false&SearchTerm=DOTA"
        );
    }

    #[test]
    fn normalizes_integer_names_values_and_empty_duplicates_like_emby() {
        assert_eq!(
            normalize_emby_query_parameters(
                "lImIt=%2B12&StartIndex=+2+&limit=",
                &Method::GET,
                Some("/Items"),
            )
            .unwrap(),
            "Limit=12&StartIndex=2"
        );
        assert_eq!(
            normalize_emby_query_parameters(
                "Limit=&lImIt=12",
                &Method::GET,
                Some("/Users/{user_id}/Items"),
            )
            .unwrap(),
            "Limit=12"
        );
    }

    #[test]
    fn rejects_repeated_and_malformed_integer_values_with_emby_literals() {
        assert_eq!(
            normalize_emby_query_parameters("Limit=1&limit=2", &Method::GET, Some("/Items"),)
                .unwrap_err(),
            "The input string '1,2' was not in a correct format."
        );
        assert_eq!(
            normalize_emby_query_parameters("StartIndex=wat", &Method::GET, Some("/Items"),)
                .unwrap_err(),
            "The input string 'wat' was not in a correct format."
        );
        assert_eq!(
            normalize_emby_query_parameters("Limit=+wat+", &Method::GET, Some("/Items"),)
                .unwrap_err(),
            "The input string ' wat ' was not in a correct format."
        );
        assert_eq!(
            normalize_emby_query_parameters("Limit=+++", &Method::GET, Some("/Items"),)
                .unwrap_err(),
            "The input string '   ' was not in a correct format."
        );
    }

    #[test]
    fn rejects_integer_overflow_using_the_openapi_wire_width() {
        assert_eq!(
            normalize_emby_query_parameters("Limit=2147483648", &Method::GET, Some("/Items"),)
                .unwrap_err(),
            "Value was either too large or too small for an Int32."
        );
        assert_eq!(
            normalize_emby_query_parameters(
                "Size=9223372036854775808",
                &Method::GET,
                Some("/Playback/BitrateTest"),
            )
            .unwrap_err(),
            "Value was either too large or too small for an Int64."
        );
        assert_eq!(
            normalize_emby_query_parameters(
                "sIzE=9223372036854775807",
                &Method::GET,
                Some("/Playback/BitrateTest"),
            )
            .unwrap(),
            "Size=9223372036854775807"
        );
    }

    #[test]
    fn paged_total_matches_emby_count_only_and_past_end_rules() {
        assert_eq!(
            emby_paged_total_record_count(None, Some(42), Some(1), 42, 0),
            0
        );
        assert_eq!(
            emby_paged_total_record_count(None, Some(42), Some(1), 42, 1),
            42
        );
        assert_eq!(
            emby_paged_total_record_count(None, Some(42), Some(0), 42, 0),
            42
        );
        assert_eq!(
            emby_paged_total_record_count(None, Some(42), Some(-1), 42, 0),
            42
        );
        assert_eq!(
            emby_paged_total_record_count(Some(false), None, None, 42, 1),
            0
        );
    }

    #[test]
    fn rejects_invalid_boolean_values_with_emby_literal() {
        assert_eq!(
            normalize_emby_query_parameters("EnableImages=wat", &Method::GET, Some("/Items"))
                .unwrap_err(),
            "String 'wat' was not recognized as a valid Boolean."
        );
    }

    #[test]
    fn scopes_boolean_parsing_to_the_matched_emby_route() {
        assert_eq!(
            normalize_emby_query_parameters(
                "wait=True",
                &Method::POST,
                Some("/emby/Items/{id}/RemoteImages/Download"),
            )
            .unwrap(),
            "Wait=true"
        );
        assert_eq!(
            normalize_emby_query_parameters("IsFolder=wat", &Method::GET, Some("/System/Info"))
                .unwrap(),
            "IsFolder=wat"
        );
        assert_eq!(
            normalize_emby_query_parameters(
                "IsFolder=wat&IsFavorite=wat",
                &Method::GET,
                Some("/Items/Counts"),
            )
            .unwrap_err(),
            "String 'wat' was not recognized as a valid Boolean."
        );
    }

    #[test]
    fn matches_embedded_path_placeholders() {
        assert_eq!(
            normalize_emby_query_parameters(
                "Static=TRUE",
                &Method::GET,
                Some("/Videos/{id}/stream.{container}"),
            )
            .unwrap(),
            "Static=true"
        );
        assert_eq!(
            normalize_emby_query_parameters(
                "StartTimeTicks=wat",
                &Method::GET,
                Some("/Videos/{id}/stream.{container}"),
            )
            .unwrap_err(),
            "The input string 'wat' was not in a correct format."
        );
    }

    #[test]
    fn does_not_apply_catch_all_stream_parameters_to_literal_routes() {
        assert_eq!(
            normalize_emby_query_parameters(
                "StartTimeTicks=wat&Static=wat",
                &Method::GET,
                Some("/Videos/{id}/AdditionalParts"),
            )
            .unwrap(),
            "StartTimeTicks=wat&Static=wat"
        );
    }

    #[test]
    fn only_post_playback_info_parses_playback_capability_bools() {
        assert_eq!(
            normalize_emby_query_parameters(
                "EnableDirectPlay=wat",
                &Method::GET,
                Some("/Items/{id}/PlaybackInfo"),
            )
            .unwrap(),
            "EnableDirectPlay=wat"
        );
        assert_eq!(
            normalize_emby_query_parameters(
                "enabledirectplay=+FALSE+",
                &Method::POST,
                Some("/Items/{id}/PlaybackInfo"),
            )
            .unwrap(),
            "EnableDirectPlay=false"
        );
        assert_eq!(
            normalize_emby_query_parameters(
                "EnableTranscoding=wat",
                &Method::POST,
                Some("/Items/{id}/PlaybackInfo"),
            )
            .unwrap_err(),
            "String 'wat' was not recognized as a valid Boolean."
        );
    }

    #[test]
    fn normalizes_undocumented_shared_count_flag_on_matching_routes() {
        for path in [
            "/Items",
            "/Items/Prefixes",
            "/Users/{user_id}/Items",
            "/Users/{user_id}/Items/Resume",
            "/Users/{user_id}/Suggestions",
        ] {
            assert_eq!(
                normalize_emby_query_parameters(
                    "enabletotalrecordcount=+FALSE+",
                    &Method::GET,
                    Some(path),
                )
                .unwrap(),
                "EnableTotalRecordCount=false"
            );
        }
        assert_eq!(
            normalize_emby_query_parameters(
                "EnableTotalRecordCount=wat",
                &Method::GET,
                Some("/Users/{user_id}/Items/{id}"),
            )
            .unwrap(),
            "EnableTotalRecordCount=wat"
        );
    }

    #[test]
    fn optional_i32_parameter_matches_emby_case_and_duplicate_rules() {
        assert_eq!(
            parse_emby_optional_i32_query_parameter(Some("width=+10"), "Width").unwrap(),
            Some(10)
        );
        assert_eq!(
            parse_emby_optional_i32_query_parameter(Some("Width="), "Width").unwrap(),
            None
        );

        let error = parse_emby_optional_i32_query_parameter(Some("Width=320&width=wat"), "Width")
            .unwrap_err();
        match error {
            ApiError::PlainText { status, message } => {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
                assert_eq!(
                    message,
                    "The input string '320,wat' was not in a correct format."
                );
            }
            other => panic!("expected plain-text error, got {other:?}"),
        }
    }

    #[test]
    fn canonicalizes_string_query_parameter_names_case_insensitively() {
        assert_eq!(
            normalize_emby_query_parameters(
                "parentId=42&sortBy=CommunityRating%2CSortName&sortOrder=descending&includeItemTypes=Movie&fields=Overview&Fields=Genres",
                &Method::GET,
                Some("/Users/{user_id}/Items/Latest"),
            )
            .unwrap(),
            "ParentId=42&SortBy=CommunityRating%2CSortName&SortOrder=descending&IncludeItemTypes=Movie&Fields=Overview,Genres"
        );
        // Internal Linlang admin routes keep their raw parameter names verbatim.
        assert_eq!(
            normalize_emby_query_parameters(
                "parentId=42&limit=5",
                &Method::GET,
                Some("/linlang/admin/jobs"),
            )
            .unwrap(),
            "parentId=42&limit=5"
        );
    }

    #[test]
    fn string_parameter_keeps_empty_values_and_joins_duplicates_like_emby() {
        assert_eq!(
            parse_emby_string_query_parameter(
                Some("manifestsubtitles=vtt&ManifestSubtitles=srt"),
                "ManifestSubtitles",
            )
            .as_deref(),
            Some("vtt,srt")
        );
        assert_eq!(
            parse_emby_string_query_parameter(Some("ManifestSubtitles="), "ManifestSubtitles")
                .as_deref(),
            Some("")
        );
        assert_eq!(
            parse_emby_string_query_parameter(Some("Other=value"), "ManifestSubtitles"),
            None
        );
    }

    #[test]
    fn repeated_api_key_is_not_comma_joined_and_head_uses_get_param_specs() {
        // Repeated api_key / ApiKey parameters must NOT be comma-joined into `tok,tok`.
        let normalized = normalize_emby_query_parameters(
            "apikey=tok123&ApiKey=tok123&limit=10",
            &Method::GET,
            Some("/Items"),
        )
        .unwrap();
        assert_eq!(
            normalized, "ApiKey=tok123&Limit=10",
            "Duplicate ApiKey must keep a single token instead of comma-joining"
        );

        // HEAD requests must apply the GET route's boolean & integer normalization specs.
        assert_eq!(
            normalize_emby_query_parameters(
                "Static=TRUE",
                &Method::HEAD,
                Some("/Videos/{id}/stream.{container}"),
            )
            .unwrap(),
            "Static=true",
            "HEAD must normalize boolean parameters using GET route specs"
        );
        assert!(
            normalize_emby_query_parameters(
                "StartTimeTicks=wat",
                &Method::HEAD,
                Some("/Videos/{id}/stream.{container}"),
            )
            .is_err(),
            "HEAD must validate integer parameters using GET route specs"
        );
    }

    #[test]
    fn canonical_query_preflight_borrows_without_allocating() {
        use std::borrow::Cow;
        let query = "StartIndex=0&Limit=20&Recursive=true&Fields=Overview,Genres";
        let result = normalize_emby_query_parameters(query, &Method::GET, Some("/Items"));
        assert!(matches!(result, Ok(Cow::Borrowed(s)) if s == query));
    }
}
