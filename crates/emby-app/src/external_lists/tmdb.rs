use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

pub fn normalize_tmdb_list_id(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("TMDB 榜单 ID 不能为空".into());
    }

    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return trimmed
            .parse::<u64>()
            .ok()
            .filter(|&id| id > 0)
            .map(|id| id.to_string())
            .ok_or_else(|| "TMDB 榜单 ID 必须为正整数".into());
    }

    if let Ok(url) = reqwest::Url::parse(trimmed) {
        if !matches!(url.scheme(), "http" | "https") {
            return Err("TMDB 榜单 URL 仅支持 http 或 https 协议".into());
        }
        let host_ok = url
            .host_str()
            .map(str::to_ascii_lowercase)
            .is_some_and(|host| host == "themoviedb.org" || host == "www.themoviedb.org");
        if !host_ok {
            return Err("TMDB 榜单 URL 仅支持 themoviedb.org 官方域名".into());
        }
        if let Some(mut segments) = url.path_segments() {
            while let Some(seg) = segments.next() {
                if seg.eq_ignore_ascii_case("list") {
                    return segments
                        .next()
                        .and_then(extract_positive_numeric_prefix)
                        .ok_or_else(|| "无法从 TMDB 榜单 URL 中提取数字榜单 ID".into());
                }
            }
        }
        return Err("TMDB URL 中未找到 /list/{id} 路径".into());
    }

    let stripped = trimmed.trim_start_matches('/');
    if let Some(rest) = stripped
        .strip_prefix("list/")
        .or_else(|| stripped.strip_prefix("LIST/"))
    {
        let first_seg = rest.split('/').next().unwrap_or("");
        if let Some(id) = extract_positive_numeric_prefix(first_seg) {
            return Ok(id);
        }
    }

    Err("请输入有效的 TMDB 数字榜单 ID 或 themoviedb.org/list/{id} 链接".into())
}

fn parse_tmdb_list_entry(entry: &Value) -> Option<UpsertExternalListItem> {
    let obj = entry.as_object()?;
    let media_type = match obj.get("media_type") {
        Some(raw) => normalize_media_type(raw.as_str()?)?,
        None => {
            if obj.contains_key("first_air_date")
                || (obj.contains_key("name") && !obj.contains_key("title"))
            {
                "Series"
            } else if obj.contains_key("title") {
                "Movie"
            } else {
                return None;
            }
        }
    };
    let title = non_empty_str(obj.get("title")).or_else(|| non_empty_str(obj.get("name")))?;
    let original_title = non_empty_str(obj.get("original_title"))
        .or_else(|| non_empty_str(obj.get("original_name")));
    let tmdb_id = parse_positive_numeric_id(obj.get("id"));
    let imdb_id = parse_imdb_id(obj.get("imdb_id"));
    let community_rating = value_as_f64(obj.get("vote_average"))
        .filter(|v| (0.0..=10.0).contains(v))
        .map(|v| v as f32);
    let poster_url = normalize_image_url(obj.get("poster_path"), TMDB_POSTER_BASE);
    let backdrop_url = normalize_image_url(obj.get("backdrop_path"), TMDB_BACKDROP_BASE);

    Some(UpsertExternalListItem {
        position: 0,
        media_type: media_type.to_owned(),
        title,
        original_title,
        production_year: parse_year_from_object(obj),
        overview: non_empty_str(obj.get("overview")),
        community_rating,
        tmdb_id,
        imdb_id,
        poster_url,
        backdrop_url,
        genres: parse_genres_from_object(obj),
        enriched_language: None,
    })
}

pub(super) struct TmdbListPage {
    pub(super) items: Vec<UpsertExternalListItem>,
    pub(super) total_pages: i32,
    raw_count: u64,
    item_count: Option<u64>,
}

enum TmdbPageParseError {
    Permanent(String),
    Transient(String),
}

impl TmdbPageParseError {
    #[cfg(test)]
    fn into_string(self) -> String {
        match self {
            Self::Permanent(msg) | Self::Transient(msg) => msg,
        }
    }

    fn into_sync_failure(self, secrets: &[&str]) -> SyncFailure {
        match self {
            Self::Permanent(msg) => {
                SyncFailure::permanent(AppError::BadGateway(redact_error_secrets(&msg, secrets)))
            }
            Self::Transient(msg) => {
                SyncFailure::transient(AppError::BadGateway(redact_error_secrets(&msg, secrets)))
            }
        }
    }
}

fn is_permanent_tmdb_status_code(obj: &Map<String, Value>) -> bool {
    // TMDB v3 status codes: 3 (auth), 7 (invalid API key), 10 (suspended), 34 (not found).
    obj.get("status_code")
        .and_then(Value::as_u64)
        .is_some_and(|code| matches!(code, 3 | 7 | 10 | 34))
}

fn tmdb_status_message_error(obj: &Map<String, Value>, message: &str) -> TmdbPageParseError {
    let text = format!("TMDB 返回错误: {message}");
    if is_permanent_tmdb_status_code(obj) {
        TmdbPageParseError::Permanent(text)
    } else {
        TmdbPageParseError::Transient(text)
    }
}

fn parse_tmdb_list_page_classified(
    body: &str,
    collection_type: &str,
    requested_page: i32,
) -> Result<TmdbListPage, TmdbPageParseError> {
    let root: Value = serde_json::from_str(body)
        .map_err(|err| TmdbPageParseError::Permanent(format!("TMDB 榜单 JSON 解析失败: {err}")))?;
    let Some(obj) = root.as_object() else {
        return Err(TmdbPageParseError::Permanent(
            "TMDB 榜单响应不是有效的 JSON 对象".into(),
        ));
    };
    if obj
        .get("success")
        .is_some_and(|value| value.as_bool() != Some(true))
    {
        let message = obj
            .get("status_message")
            .and_then(Value::as_str)
            .unwrap_or("榜单请求失败");
        return Err(tmdb_status_message_error(obj, message));
    }
    let Some(raw_items) = obj
        .get("items")
        .or_else(|| obj.get("results"))
        .and_then(Value::as_array)
    else {
        if let Some(msg) = obj.get("status_message").and_then(Value::as_str) {
            return Err(tmdb_status_message_error(obj, msg));
        }
        return Err(TmdbPageParseError::Permanent(
            "TMDB 榜单响应缺少 items 数组".into(),
        ));
    };

    // Compare source metadata to the raw page. Filtering, deduplication and
    // MaxItems can legitimately leave fewer (or no) entries to publish.
    let count = |key: &str| {
        obj.get(key)
            .map(|value| {
                value
                    .as_u64()
                    .ok_or_else(|| TmdbPageParseError::Permanent(format!("TMDB 榜单 {key} 无效")))
            })
            .transpose()
    };
    if count("page")?.is_some_and(|page| page != requested_page as u64) {
        return Err(TmdbPageParseError::Transient(format!(
            "TMDB 榜单响应与请求的第 {requested_page} 页不符"
        )));
    }
    let item_count = count("item_count")?.or(count("total_results")?);
    let pages = count("total_pages")?;
    if raw_items.is_empty() && (item_count.is_some_and(|n| n > 0) || pages.is_some_and(|n| n > 1)) {
        return Err(TmdbPageParseError::Transient(
            "TMDB 榜单页为空，与来源声明的条目数或页数不符".into(),
        ));
    }
    let total_pages = if let Some(pages) = pages.filter(|&pages| pages > 0) {
        i32::try_from(pages).unwrap_or(i32::MAX)
    } else if let Some(item_count) = item_count.filter(|&count| count > raw_items.len() as u64) {
        i32::try_from(item_count.div_ceil(20)).unwrap_or(i32::MAX)
    } else {
        1
    };

    let raw_count = raw_items.len() as u64;
    if item_count.is_some_and(|n| n < raw_count || (total_pages == 1 && n != raw_count)) {
        return Err(TmdbPageParseError::Transient(
            "TMDB 榜单条目数与来源声明不符".into(),
        ));
    }
    let mut items = Vec::with_capacity(raw_items.len());
    for (index, entry) in raw_items.iter().enumerate() {
        let mut parsed = parse_tmdb_list_entry(entry).ok_or_else(|| {
            TmdbPageParseError::Permanent(format!("TMDB 榜单第 {} 条记录无效", index + 1))
        })?;
        if matches_collection_type(&parsed.media_type, collection_type) {
            parsed.position = (items.len() + 1) as i32;
            items.push(parsed);
        }
    }

    Ok(TmdbListPage {
        items,
        total_pages,
        raw_count,
        item_count,
    })
}

#[cfg(test)]
pub(super) fn parse_tmdb_list_page(
    body: &str,
    collection_type: &str,
    requested_page: i32,
) -> Result<TmdbListPage, String> {
    parse_tmdb_list_page_classified(body, collection_type, requested_page)
        .map_err(TmdbPageParseError::into_string)
}

async fn acquire_tmdb_permit<'a>(
    state: &'a LibraryAdmin,
    tmdb_api_base_override: Option<&str>,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Result<Option<tokio::sync::SemaphorePermit<'a>>, SyncStepError> {
    if tmdb_api_base_override.is_some() {
        return Ok(None);
    }
    match state.providers.tmdb.acquire(cancel_rx).await {
        Some(permit) => Ok(Some(permit)),
        None if is_cancelled(cancel_rx) => Err(SyncStepError::Cancelled),
        None => Err(SyncStepError::Failed(SyncFailure::transient(
            AppError::ServiceUnavailable("TMDB 并发限流器暂不可用".into()),
        ))),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn fetch_tmdb_list_items(
    state: &LibraryAdmin,
    http: &HttpClientSnapshot,
    list: &ExternalListRow,
    tmdb_api_key: Option<&str>,
    tmdb_api_base_override: Option<&str>,
    language: &str,
    secrets: &[&str],
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Result<Vec<UpsertExternalListItem>, SyncStepError> {
    let raw_id = if !list.source_list_id.trim().is_empty() {
        list.source_list_id.as_str()
    } else {
        list.source_url.as_str()
    };
    let list_id = normalize_tmdb_list_id(raw_id).map_err(|msg| {
        SyncStepError::Failed(SyncFailure::permanent(AppError::ValidationError(msg)))
    })?;
    let Some(api_key) = tmdb_api_key else {
        return Err(SyncStepError::Failed(SyncFailure::permanent(
            AppError::ValidationError("同步 TMDB 榜单需要先在系统设置中配置 TMDB API Key".into()),
        )));
    };

    let pinned_base = parse_pinned_tmdb_base_url(tmdb_api_base_override)
        .map_err(|err| SyncStepError::Failed(SyncFailure::permanent(err)))?;
    let api_base = resolve_tmdb_api_base(tmdb_api_base_override);
    let endpoint = build_tmdb_endpoint(&api_base, &format!("list/{list_id}"));
    let mut collector = DedupItemCollector::new(list.max_items);
    let mut max_page = 1;
    let mut expected = None;
    let mut received = 0;

    for page in 1..=MAX_TMDB_LIST_PAGES {
        if is_cancelled(cancel_rx) {
            return Err(SyncStepError::Cancelled);
        }
        let _permit = acquire_tmdb_permit(state, tmdb_api_base_override, cancel_rx).await?;
        let page_str = page.to_string();
        let response = send_ssrf_safe_get_cancelable(
            &http.client,
            &endpoint,
            &[("language", language), ("page", page_str.as_str())],
            http.has_proxy,
            Some(api_key),
            Some(&pinned_base),
            "TMDB 榜单",
            secrets,
            cancel_rx,
        )
        .await?;
        let status = response.status();
        if !status.is_success() {
            return Err(SyncStepError::Failed(classify_http_status(
                "TMDB 榜单",
                status,
                None,
            )));
        }
        let body = read_response_text_limited_cancelable(response, "TMDB 榜单", secrets, cancel_rx)
            .await?;
        let parsed = parse_tmdb_list_page_classified(&body, &list.collection_type, page)
            .map_err(|err| SyncStepError::Failed(err.into_sync_failure(secrets)))?;
        if page == 1 {
            max_page = parsed.total_pages;
            expected = parsed.item_count;
        }
        received += parsed.raw_count;
        if parsed.total_pages != max_page
            || matches!((expected, parsed.item_count), (Some(a), Some(b)) if a != b)
            || expected.is_some_and(|n| received > n || (page == max_page && received != n))
        {
            return Err(SyncStepError::Failed(SyncFailure::transient(
                AppError::BadGateway("TMDB 榜单分页数据不完整".into()),
            )));
        }
        // A filtered page may contain no movies or only duplicates. Only the
        // source's page boundary and the number of distinct matches end a scan.
        collector.push_all(parsed.items);
        if collector.is_full() || page >= max_page {
            break;
        }
    }

    let normalized_lang = (!language.trim().is_empty()).then(|| language.trim().to_owned());
    let mut items = collector.finish();
    for item in &mut items {
        item.enriched_language.clone_from(&normalized_lang);
    }
    Ok(items)
}

fn has_non_empty_text(value: Option<&str>) -> bool {
    value.map(str::trim).is_some_and(|s| !s.is_empty())
}

fn has_non_empty_genres(value: &Value) -> bool {
    value.as_array().is_some_and(|arr| !arr.is_empty())
}

pub(super) fn same_language(stored: Option<&str>, target: &str) -> bool {
    let target = target.trim();
    !target.is_empty()
        && stored
            .map(str::trim)
            .is_some_and(|lang| lang.eq_ignore_ascii_case(target))
}

pub(super) fn merge_existing_enriched_metadata(
    items: &mut [UpsertExternalListItem],
    existing: &[ExternalListItemRow],
    preferred_language: &str,
) {
    let mut by_tmdb: HashMap<(&str, &str), &ExternalListItemRow> =
        HashMap::with_capacity(existing.len());
    let mut by_imdb: HashMap<(&str, String), &ExternalListItemRow> =
        HashMap::with_capacity(existing.len());

    for row in existing {
        if let Some(tmdb) = row
            .tmdb_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            by_tmdb
                .entry((row.media_type.as_str(), tmdb))
                .or_insert(row);
        }
        if let Some(imdb) = row
            .imdb_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            by_imdb
                .entry((row.media_type.as_str(), imdb.to_ascii_lowercase()))
                .or_insert(row);
        }
    }

    for item in items {
        let matched = item
            .tmdb_id
            .as_deref()
            .and_then(|tmdb| by_tmdb.get(&(item.media_type.as_str(), tmdb)).copied())
            .or_else(|| {
                item.imdb_id.as_deref().and_then(|imdb| {
                    by_imdb
                        .get(&(item.media_type.as_str(), imdb.to_ascii_lowercase()))
                        .copied()
                })
            });
        let Some(prev) = matched else {
            continue;
        };

        let prev_matches_language =
            same_language(prev.enriched_language.as_deref(), preferred_language);
        if prev_matches_language {
            if !prev.title.trim().is_empty() {
                if !has_non_empty_text(item.original_title.as_deref()) {
                    item.original_title = prev
                        .original_title
                        .clone()
                        .or_else(|| (item.title != prev.title).then(|| item.title.clone()));
                }
                item.title.clone_from(&prev.title);
            }
            if has_non_empty_text(prev.overview.as_deref()) {
                item.overview.clone_from(&prev.overview);
            }
            if has_non_empty_text(prev.poster_url.as_deref()) {
                item.poster_url.clone_from(&prev.poster_url);
            }
            if has_non_empty_text(prev.backdrop_url.as_deref()) {
                item.backdrop_url.clone_from(&prev.backdrop_url);
            }
            if has_non_empty_genres(&prev.genres) {
                item.genres.clone_from(&prev.genres);
            }
            item.enriched_language.clone_from(&prev.enriched_language);
        } else if prev.enriched_language.is_none() {
            // Unknown provenance (pre-migration or never TMDB-enriched): backfill
            // only genuinely absent fields and keep `enriched_language = None` so
            // TMDB enrichment still runs when enabled.
            if !has_non_empty_text(item.overview.as_deref()) {
                item.overview.clone_from(&prev.overview);
            }
            if !has_non_empty_genres(&item.genres) && has_non_empty_genres(&prev.genres) {
                item.genres.clone_from(&prev.genres);
            }
        }
        // Always allow artwork/original_title/rating backfill when incoming lacks them.
        if !has_non_empty_text(item.original_title.as_deref()) {
            item.original_title.clone_from(&prev.original_title);
        }
        if !has_non_empty_text(item.poster_url.as_deref()) {
            item.poster_url.clone_from(&prev.poster_url);
        }
        if !has_non_empty_text(item.backdrop_url.as_deref()) {
            item.backdrop_url.clone_from(&prev.backdrop_url);
        }
        if item.community_rating.is_none() {
            item.community_rating = prev.community_rating;
        }
    }
}

pub(super) struct TmdbItemEnrichment {
    pub(super) title: Option<String>,
    pub(super) original_title: Option<String>,
    pub(super) overview: Option<String>,
    pub(super) poster_url: Option<String>,
    pub(super) backdrop_url: Option<String>,
    pub(super) community_rating: Option<f32>,
    pub(super) genres: Value,
}

impl TmdbItemEnrichment {
    fn supplied_localized_fields(&self) -> bool {
        self.title.is_some()
            || self.overview.is_some()
            || self.poster_url.is_some()
            || self.backdrop_url.is_some()
            || has_non_empty_genres(&self.genres)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EnrichErrorKind {
    TripImmediate,
    Transient,
    ItemMiss,
}

struct EnrichError {
    kind: EnrichErrorKind,
    message: String,
}

struct EnrichmentBreaker {
    tripped: AtomicBool,
    consecutive_transient: AtomicUsize,
    stop_tx: watch::Sender<bool>,
}

impl EnrichmentBreaker {
    fn new(initially_stopped: bool) -> (Arc<Self>, watch::Receiver<bool>) {
        let (stop_tx, stop_rx) = watch::channel(initially_stopped);
        let breaker = Arc::new(Self {
            tripped: AtomicBool::new(false),
            consecutive_transient: AtomicUsize::new(0),
            stop_tx,
        });
        (breaker, stop_rx)
    }

    fn is_tripped(&self) -> bool {
        self.tripped.load(Ordering::Acquire)
    }

    fn record_success(&self) {
        self.consecutive_transient.store(0, Ordering::Release);
    }

    fn record_failure(&self, list_id: i64, kind: EnrichErrorKind, message: &str) {
        match kind {
            EnrichErrorKind::TripImmediate => {
                if !self.tripped.swap(true, Ordering::AcqRel) {
                    warn!(
                        list_id,
                        error = %message,
                        "Short-circuiting TMDB enrichment after permanent auth/policy failure"
                    );
                    self.stop_tx.send_replace(true);
                }
            }
            EnrichErrorKind::Transient => {
                let streak = self.consecutive_transient.fetch_add(1, Ordering::AcqRel) + 1;
                if streak >= MAX_CONSECUTIVE_TMDB_ENRICH_TRANSIENT_FAILURES
                    && !self.tripped.swap(true, Ordering::AcqRel)
                {
                    warn!(
                        list_id,
                        consecutive_failures = streak,
                        error = %message,
                        "Short-circuiting TMDB enrichment after consecutive transient failures"
                    );
                    self.stop_tx.send_replace(true);
                }
            }
            EnrichErrorKind::ItemMiss => {}
        }
    }
}

struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

fn classify_enrichment_step_failure(failure: SyncFailure, secrets: &[&str]) -> EnrichError {
    let message = redact_error_secrets(&failure.error.to_string(), secrets);
    let kind = match failure.kind {
        SyncFailureKind::Transient => EnrichErrorKind::Transient,
        SyncFailureKind::Permanent => EnrichErrorKind::TripImmediate,
    };
    EnrichError { kind, message }
}

fn parse_tmdb_enrichment_body(
    media_type: &str,
    body: &str,
) -> Result<TmdbItemEnrichment, EnrichError> {
    let root: Value = serde_json::from_str(body).map_err(|err| EnrichError {
        kind: EnrichErrorKind::ItemMiss,
        message: err.to_string(),
    })?;
    let Some(obj) = root.as_object() else {
        return Err(EnrichError {
            kind: EnrichErrorKind::ItemMiss,
            message: "TMDB 详情响应不是 JSON 对象".into(),
        });
    };
    let title = if media_type == "Series" {
        non_empty_str(obj.get("name")).or_else(|| non_empty_str(obj.get("title")))
    } else {
        non_empty_str(obj.get("title")).or_else(|| non_empty_str(obj.get("name")))
    };
    let original_title = if media_type == "Series" {
        non_empty_str(obj.get("original_name")).or_else(|| non_empty_str(obj.get("original_title")))
    } else {
        non_empty_str(obj.get("original_title")).or_else(|| non_empty_str(obj.get("original_name")))
    };
    let community_rating = value_as_f64(obj.get("vote_average"))
        .filter(|&v| v > 0.0 && v <= 10.0)
        .map(|v| v as f32);

    Ok(TmdbItemEnrichment {
        title,
        original_title,
        overview: non_empty_str(obj.get("overview")),
        poster_url: normalize_image_url(obj.get("poster_path"), TMDB_POSTER_BASE),
        backdrop_url: normalize_image_url(obj.get("backdrop_path"), TMDB_BACKDROP_BASE),
        community_rating,
        genres: parse_genres_from_object(obj),
    })
}

#[allow(clippy::too_many_arguments)]
async fn fetch_tmdb_item_enrichment(
    state: &LibraryAdmin,
    http: &HttpClientSnapshot,
    tmdb_api_key: &str,
    tmdb_api_base_override: Option<&str>,
    api_base: &str,
    pinned_base: &reqwest::Url,
    media_type: &str,
    tmdb_id: &str,
    language: &str,
    secrets: &[&str],
    stop_rx: &watch::Receiver<bool>,
) -> Result<Option<TmdbItemEnrichment>, EnrichError> {
    let _permit = match acquire_tmdb_permit(state, tmdb_api_base_override, Some(stop_rx)).await {
        Ok(permit) => permit,
        Err(SyncStepError::Cancelled) => return Ok(None),
        Err(SyncStepError::Failed(failure)) => {
            return Err(classify_enrichment_step_failure(failure, secrets));
        }
    };
    let kind = if media_type == "Series" {
        "tv"
    } else {
        "movie"
    };
    let endpoint = build_tmdb_endpoint(api_base, &format!("{kind}/{tmdb_id}"));
    let response = match send_ssrf_safe_get_cancelable(
        &http.client,
        &endpoint,
        &[("language", language)],
        http.has_proxy,
        Some(tmdb_api_key),
        Some(pinned_base),
        "TMDB 详情",
        secrets,
        Some(stop_rx),
    )
    .await
    {
        Ok(resp) => resp,
        Err(SyncStepError::Cancelled) => return Ok(None),
        Err(SyncStepError::Failed(failure)) => {
            return Err(classify_enrichment_step_failure(failure, secrets));
        }
    };
    let status = response.status();
    if !status.is_success() {
        let code = status.as_u16();
        let kind = if matches!(
            status,
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
        ) {
            EnrichErrorKind::TripImmediate
        } else if crate::error::transient_http_status(status) {
            EnrichErrorKind::Transient
        } else {
            // 404 and other item-specific 4xx responses skip only this item.
            EnrichErrorKind::ItemMiss
        };
        return Err(EnrichError {
            kind,
            message: format!("HTTP {code}"),
        });
    }
    let body =
        match read_response_text_limited_cancelable(response, "TMDB 详情", secrets, Some(stop_rx))
            .await
        {
            Ok(body) => body,
            Err(SyncStepError::Cancelled) => return Ok(None),
            Err(SyncStepError::Failed(failure)) => {
                return Err(classify_enrichment_step_failure(failure, secrets));
            }
        };
    parse_tmdb_enrichment_body(media_type, &body).map(Some)
}

pub(super) fn apply_tmdb_enrichment(
    item: &mut UpsertExternalListItem,
    enrichment: TmdbItemEnrichment,
    language: &str,
) {
    let supplied = enrichment.supplied_localized_fields();
    if let Some(localized_title) = enrichment.title {
        if item.original_title.is_none() {
            item.original_title = enrichment
                .original_title
                .or_else(|| (item.title != localized_title).then(|| item.title.clone()));
        }
        item.title = localized_title;
    } else if item.original_title.is_none() {
        item.original_title = enrichment.original_title;
    }
    if let Some(overview) = enrichment.overview {
        item.overview = Some(overview);
    }
    if let Some(poster_url) = enrichment.poster_url {
        item.poster_url = Some(poster_url);
    }
    if let Some(backdrop_url) = enrichment.backdrop_url {
        item.backdrop_url = Some(backdrop_url);
    }
    if item.community_rating.is_none()
        && let Some(rating) = enrichment.community_rating
    {
        item.community_rating = Some(rating);
    }
    if has_non_empty_genres(&enrichment.genres) {
        item.genres = enrichment.genres;
    }
    if supplied && !language.trim().is_empty() {
        item.enriched_language = Some(language.trim().to_owned());
    }
}

/// Enrich missing external-list items via TMDB using an already-computed local
/// match table (`matched_positions`, keyed by `item.position`), a single
/// pre-validated pinned TMDB base URL, cooperative cancellation, and a circuit
/// breaker that trips on 401/403/SSRF or consecutive transient failures.
///
/// Returns `Ok(true)` if at least one remote enrichment candidate was executed.
#[allow(clippy::too_many_arguments)]
pub(super) async fn enrich_missing_mdblist_items(
    state: &LibraryAdmin,
    http: &HttpClientSnapshot,
    list_id: i64,
    matched_positions: &HashMap<i64, external_lists::LocalMatchTarget>,
    tmdb_api_key: &str,
    tmdb_api_base_override: Option<&str>,
    language: &str,
    secrets: &[&str],
    items: &mut [UpsertExternalListItem],
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Result<bool, SyncStepError> {
    if is_cancelled(cancel_rx) {
        return Err(SyncStepError::Cancelled);
    }

    let candidates: Vec<(usize, String, String)> = items
        .iter()
        .enumerate()
        .filter_map(|(idx, item)| {
            if matched_positions.contains_key(&i64::from(item.position)) {
                return None;
            }
            if same_language(item.enriched_language.as_deref(), language) {
                return None;
            }
            let tmdb_id = item.tmdb_id.clone()?;
            Some((idx, item.media_type.clone(), tmdb_id))
        })
        .take(MAX_TMDB_ENRICH_PER_SYNC)
        .collect();

    if candidates.is_empty() {
        return Ok(false);
    }

    // Parse & validate the pinned TMDB base URL ONCE before entering the
    // enrichment loop or acquiring TMDB rate-limiter permits.
    let pinned_base = match parse_pinned_tmdb_base_url(tmdb_api_base_override) {
        Ok(base) => base,
        Err(err) => {
            let msg = redact_error_secrets(&err.to_string(), secrets);
            warn!(
                list_id,
                error = %msg,
                "Skipping TMDB enrichment because configured TMDB API base is invalid"
            );
            return Ok(false);
        }
    };
    let api_base = resolve_tmdb_api_base(tmdb_api_base_override);

    let (breaker, stop_rx) = EnrichmentBreaker::new(is_cancelled(cancel_rx));
    let _forwarder = AbortOnDrop(cancel_rx.cloned().map(|mut ext_rx| {
        let stop_tx = breaker.stop_tx.clone();
        tokio::spawn(async move {
            if ext_rx.wait_for(|&cancelled| cancelled).await.is_ok() {
                stop_tx.send_replace(true);
            }
        })
    }));

    let enrichments: Vec<(usize, Option<TmdbItemEnrichment>)> = stream::iter(candidates)
        .map(|(idx, media_type, tmdb_id)| {
            let breaker = Arc::clone(&breaker);
            let stop_rx = stop_rx.clone();
            let api_base = &api_base;
            let pinned_base = &pinned_base;
            async move {
                if *stop_rx.borrow() || breaker.is_tripped() {
                    return (idx, None);
                }
                match fetch_tmdb_item_enrichment(
                    state,
                    http,
                    tmdb_api_key,
                    tmdb_api_base_override,
                    api_base,
                    pinned_base,
                    &media_type,
                    &tmdb_id,
                    language,
                    secrets,
                    &stop_rx,
                )
                .await
                {
                    Ok(Some(enrichment)) => {
                        breaker.record_success();
                        (idx, Some(enrichment))
                    }
                    Ok(None) => (idx, None),
                    Err(error) => {
                        debug!(
                            list_id,
                            %media_type,
                            %tmdb_id,
                            error = %error.message,
                            "Skipped TMDB enrichment for missing external list item"
                        );
                        breaker.record_failure(list_id, error.kind, &error.message);
                        (idx, None)
                    }
                }
            }
        })
        .buffer_unordered(TMDB_ENRICH_CONCURRENCY)
        .collect()
        .await;

    if is_cancelled(cancel_rx) {
        return Err(SyncStepError::Cancelled);
    }

    for (idx, maybe_enrichment) in enrichments {
        let Some(enrichment) = maybe_enrichment else {
            continue;
        };
        if let Some(item) = items.get_mut(idx) {
            apply_tmdb_enrichment(item, enrichment, language);
        }
    }

    Ok(true)
}
