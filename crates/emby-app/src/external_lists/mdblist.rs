use super::*;

fn is_valid_mdblist_slug_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment != "."
        && segment != ".."
        && segment
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

pub fn normalize_mdblist_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("MDBList 榜单地址不能为空".into());
    }

    let candidate = if !trimmed.contains("://") {
        let cleaned = trimmed.trim_matches('/');
        let parts: Vec<&str> = cleaned.split('/').collect();
        match parts.as_slice() {
            [user, slug] | [user, slug, "json"]
                if is_valid_mdblist_slug_segment(user) && is_valid_mdblist_slug_segment(slug) =>
            {
                format!("https://mdblist.com/lists/{user}/{slug}/json")
            }
            _ => {
                return Err("请输入有效的 MDBList URL（http/https）或 user/slug 快捷格式".into());
            }
        }
    } else {
        trimmed.to_owned()
    };

    let mut url = reqwest::Url::parse(&candidate)
        .map_err(|_| "MDBList 榜单地址不是合法的 URL".to_string())?;
    let _ = validate_outbound_url_syntax(&url)?;
    let Some(host) = url.host_str().map(str::to_ascii_lowercase) else {
        return Err("MDBList 榜单地址缺少主机名".into());
    };
    if host == "mdblist.com" || host == "www.mdblist.com" {
        let path = url.path().trim_end_matches('/');
        if path.is_empty() {
            return Err("MDBList URL 缺少榜单路径".into());
        }
        let normalized_path = if path.ends_with("/json") {
            path.to_owned()
        } else {
            format!("{path}/json")
        };
        url.set_path(&normalized_path);
    }
    Ok(url.into())
}

pub(super) fn extract_positive_numeric_prefix(segment: &str) -> Option<String> {
    let head = segment.split('-').next()?;
    if head.is_empty() || !head.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    head.parse::<u64>()
        .ok()
        .filter(|&id| id > 0)
        .map(|id| id.to_string())
}

fn parse_mdblist_entry(entry: &Value, collection_type: &str) -> Option<UpsertExternalListItem> {
    let obj = entry.as_object()?;
    let raw_type = obj
        .get("mediatype")
        .or_else(|| obj.get("media_type"))
        .or_else(|| obj.get("type"));
    let media_type = match raw_type {
        Some(raw) => normalize_media_type(raw.as_str()?)?,
        None => match collection_type.trim().to_ascii_lowercase().as_str() {
            "movies" => "Movie",
            "tvshows" => "Series",
            _ => return None,
        },
    };
    let title = non_empty_str(obj.get("title")).or_else(|| non_empty_str(obj.get("name")))?;
    let original_title = non_empty_str(obj.get("original_title"))
        .or_else(|| non_empty_str(obj.get("original_name")));
    let tmdb_id = parse_positive_numeric_id(obj.get("tmdb_id"))
        .or_else(|| parse_positive_numeric_id(obj.get("id")));
    let imdb_id = parse_imdb_id(obj.get("imdb_id")).or_else(|| parse_imdb_id(obj.get("imdb")));
    let poster_url = normalize_image_url(
        obj.get("poster_url")
            .or_else(|| obj.get("poster"))
            .or_else(|| obj.get("poster_path")),
        TMDB_POSTER_BASE,
    );
    let backdrop_url = normalize_image_url(
        obj.get("backdrop_url")
            .or_else(|| obj.get("backdrop"))
            .or_else(|| obj.get("backdrop_path")),
        TMDB_BACKDROP_BASE,
    );
    let overview =
        non_empty_str(obj.get("overview")).or_else(|| non_empty_str(obj.get("description")));

    Some(UpsertExternalListItem {
        position: 0,
        media_type: media_type.to_owned(),
        title,
        original_title,
        production_year: parse_year_from_object(obj),
        overview,
        community_rating: parse_mdblist_rating(obj),
        tmdb_id,
        imdb_id,
        poster_url,
        backdrop_url,
        genres: parse_genres_from_object(obj),
        enriched_language: None,
    })
}

enum MdblistParseError {
    Temporary(String),
    Permanent(String),
}

impl MdblistParseError {
    fn into_string(self) -> String {
        match self {
            Self::Temporary(msg) | Self::Permanent(msg) => msg,
        }
    }

    fn into_sync_failure(self, secrets: &[&str]) -> SyncFailure {
        match self {
            Self::Temporary(msg) => {
                SyncFailure::transient(AppError::BadGateway(redact_error_secrets(&msg, secrets)))
            }
            Self::Permanent(msg) => {
                SyncFailure::permanent(AppError::BadGateway(redact_error_secrets(&msg, secrets)))
            }
        }
    }
}

fn parse_mdblist_json_classified(
    body: &str,
    collection_type: &str,
    max_items: Option<i32>,
) -> Result<Vec<UpsertExternalListItem>, MdblistParseError> {
    let root: Value = serde_json::from_str(body)
        .map_err(|err| MdblistParseError::Permanent(format!("MDBList JSON 解析失败: {err}")))?;
    let raw_items: &[Value] = match &root {
        Value::Array(arr) => arr.as_slice(),
        Value::Object(map) => {
            if let Some(error) = map.get("error")
                && !matches!(error, Value::Null | Value::Bool(false))
            {
                let message = format!("MDBList 返回错误: {error}");
                return Err(if error.as_str().is_some_and(transient_provider_message) {
                    MdblistParseError::Temporary(message)
                } else {
                    MdblistParseError::Permanent(message)
                });
            }
            if map
                .get("success")
                .is_some_and(|v| v.as_bool() != Some(true))
                || map
                    .get("errors")
                    .is_some_and(|v| !v.is_null() && !v.as_array().is_some_and(Vec::is_empty))
            {
                return Err(MdblistParseError::Permanent("MDBList 榜单返回错误".into()));
            }
            if let Some(arr) = map.get("items").and_then(Value::as_array) {
                arr.as_slice()
            } else if let Some(arr) = map.get("results").and_then(Value::as_array) {
                arr.as_slice()
            } else {
                return Err(MdblistParseError::Permanent(
                    "MDBList JSON 缺少榜单条目数组".into(),
                ));
            }
        }
        _ => {
            return Err(MdblistParseError::Permanent(
                "MDBList JSON 顶层结构不是数组或对象".into(),
            ));
        }
    };

    // Publication replaces the complete snapshot. Validate each upstream row
    // before applying the user's type filter, even beyond the display limit.
    let mut collector = DedupItemCollector::new(max_items)
        .map_err(|err| MdblistParseError::Permanent(err.to_string()))?;
    for (index, entry) in raw_items.iter().enumerate() {
        let item = parse_mdblist_entry(entry, collection_type).ok_or_else(|| {
            MdblistParseError::Permanent(format!("MDBList 第 {} 条记录无效", index + 1))
        })?;
        if matches_collection_type(&item.media_type, collection_type) {
            collector.push_all([item]);
        }
    }
    // This endpoint returns one complete document. Never publish a partial envelope.
    if !collector.is_full()
        && (root
            .get("total_pages")
            .is_some_and(|v| v.as_u64().is_none_or(|n| n > 1))
            || root
                .get("has_next")
                .is_some_and(|v| v.as_bool() != Some(false))
            || root
                .get("total_results")
                .is_some_and(|v| v.as_u64() != Some(raw_items.len() as u64)))
    {
        return Err(MdblistParseError::Permanent(
            "MDBList 榜单分页数据不完整".into(),
        ));
    }
    Ok(collector.finish())
}

pub fn parse_mdblist_json(
    body: &str,
    collection_type: &str,
    max_items: Option<i32>,
) -> Result<Vec<UpsertExternalListItem>, String> {
    parse_mdblist_json_classified(body, collection_type, max_items)
        .map_err(MdblistParseError::into_string)
}

pub(super) async fn fetch_mdblist_items(
    http: &HttpClientSnapshot,
    list: &ExternalListRow,
    secrets: &[&str],
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Result<Vec<UpsertExternalListItem>, SyncStepError> {
    let url = normalize_mdblist_url(&list.source_url).map_err(|msg| {
        SyncStepError::Failed(SyncFailure::permanent(AppError::ValidationError(
            redact_error_secrets(&msg, secrets),
        )))
    })?;
    let response = send_ssrf_safe_get_cancelable(
        &http.client,
        &url,
        &[],
        http.has_proxy,
        None,
        None,
        "MDBList",
        secrets,
        cancel_rx,
    )
    .await?;
    let status = response.status();
    if !status.is_success() {
        return Err(SyncStepError::Failed(classify_http_status(
            "MDBList", status, None,
        )));
    }
    let body =
        read_response_text_limited_cancelable(response, "MDBList", secrets, cancel_rx).await?;
    parse_mdblist_json_classified(&body, &list.collection_type, list.max_items)
        .map_err(|err| SyncStepError::Failed(err.into_sync_failure(secrets)))
}

#[cfg(test)]
mod envelope_tests {
    use super::*;

    #[test]
    fn upstream_errors_require_an_explicit_retry_reason() {
        for body in [
            r#"{"success":false,"items":[]}"#,
            r#"{"errors":["invalid API key"],"items":[]}"#,
        ] {
            assert!(matches!(
                parse_mdblist_json_classified(body, "movies", None),
                Err(MdblistParseError::Permanent(_))
            ));
        }
        for (message, expected) in [
            ("invalid API key", SyncFailureKind::Permanent),
            ("unknown", SyncFailureKind::Permanent),
            ("server busy", SyncFailureKind::Transient),
        ] {
            let body = serde_json::json!({"error": message}).to_string();
            let Err(error) = parse_mdblist_json_classified(&body, "movies", None) else {
                panic!("accepted error envelope")
            };
            assert_eq!(error.into_sync_failure(&[]).kind, expected);
        }
    }
}
