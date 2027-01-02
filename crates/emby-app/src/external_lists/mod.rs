//! External list (MDBList public JSON, TMDB List & Trakt public lists/charts)
//! normalization, parsing, Chinese metadata enrichment, and synchronization engine.

mod http;
pub use http::*;
mod trakt;
pub use trakt::*;
mod tmdb;
pub use tmdb::*;
mod mdblist;
pub use mdblist::*;
mod service;
pub use service::{ListAction, ListInput, execute};
mod sync;
pub use sync::*;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use crate::error::{AppError, AppResult};
use crate::http_client::{HttpClientSnapshot, ProxyHttpClientCache};
use crate::library_admin::LibraryAdmin;
use chrono::Utc;
use emby_core::concurrency::{KeyedAsyncLocks, until_cancelled};
use emby_db::models::{ExternalListItemRow, ExternalListRow};
use emby_db::repo::VisibilityPolicy;
use emby_db::repo::external_lists::{self, UpsertExternalListItem};
use futures_util::{StreamExt, stream};
use serde::Serialize;
use serde_json::{Map, Value};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, watch};
use tracing::{debug, info, warn};

#[cfg(test)]
use crate::http_client::DEFAULT_TMDB_API_BASE;
use crate::http_client::{apply_tmdb_auth, build_tmdb_endpoint, resolve_tmdb_api_base};
const OFFICIAL_TMDB_API_HOST: &str = "api.themoviedb.org";
const TMDB_POSTER_BASE: &str = "https://image.tmdb.org/t/p/w500";
const TMDB_BACKDROP_BASE: &str = "https://image.tmdb.org/t/p/w1280";
const MAX_TMDB_LIST_PAGES: i32 = 25;
const TRAKT_PAGE_LIMIT: usize = 100;
const MAX_TRAKT_PAGES: u32 = 5;
const MISSING_TRAKT_CLIENT_ID_ERROR: &str =
    "未配置 Trakt Client ID，请先在「扩展 → 观影同步 → Trakt」中填写 Client ID";
const MAX_TMDB_ENRICH_PER_SYNC: usize = 60;
const TMDB_ENRICH_CONCURRENCY: usize = 4;
const MAX_CONSECUTIVE_TMDB_ENRICH_TRANSIENT_FAILURES: usize = 3;
const HTTP_TIMEOUT_SECS: u64 = 30;
const MAX_EXTERNAL_LIST_REDIRECTS: usize = 5;
const MAX_RESPONSE_BODY_BYTES: usize = 16 * 1024 * 1024;
const MAX_ERROR_MESSAGE_CHARS: usize = 1_000;
const MIN_VALID_YEAR: i32 = 1870;
const MAX_VALID_YEAR: i32 = 2150;

static EXTERNAL_LIST_HTTP_CLIENT: OnceLock<ProxyHttpClientCache> = OnceLock::new();
static EXTERNAL_LIST_SYNC_LOCKS: OnceLock<KeyedAsyncLocks<i64>> = OnceLock::new();

fn sync_lock_for_list(list_id: i64) -> Arc<AsyncMutex<()>> {
    EXTERNAL_LIST_SYNC_LOCKS
        .get_or_init(KeyedAsyncLocks::default)
        .lock_for(list_id)
}

fn is_cancelled(cancel_rx: Option<&watch::Receiver<bool>>) -> bool {
    cancel_rx.is_some_and(|rx| *rx.borrow())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExternalListPreset {
    pub id: &'static str,
    pub name: &'static str,
    pub description: &'static str,
    pub provider: &'static str,
    pub source_url: &'static str,
    pub source_list_id: &'static str,
    pub collection_type: &'static str,
    pub show_missing_items: bool,
}

#[derive(Debug, Clone)]
pub struct ListOutcome {
    pub list: ExternalListRow,
    pub total_entries: usize,
    pub matched_entries: usize,
    pub synced_collection_items: Option<usize>,
}

pub fn builtin_presets() -> Vec<ExternalListPreset> {
    vec![
        ExternalListPreset {
            id: "imdb_top_250",
            name: "IMDb Top 250",
            description: "IMDb 历史高分电影 Top 250（通过 MDBList 公开 JSON，免 API Key）",
            provider: "mdblist",
            source_url: "https://mdblist.com/lists/seannaber/imdb-top-250/json",
            source_list_id: "",
            collection_type: "movies",
            show_missing_items: true,
        },
        ExternalListPreset {
            id: "mcu_movies",
            name: "漫威电影宇宙 (MCU)",
            description: "按上映顺序整理的漫威系列电影榜单",
            provider: "mdblist",
            source_url: "https://mdblist.com/lists/seannaber/mcu/json",
            source_list_id: "",
            collection_type: "movies",
            show_missing_items: true,
        },
        ExternalListPreset {
            id: "dc_movies",
            name: "DC 电影宇宙",
            description: "DC 超级英雄系列电影榜单",
            provider: "mdblist",
            source_url: "https://mdblist.com/lists/seannaber/dc/json",
            source_list_id: "",
            collection_type: "movies",
            show_missing_items: true,
        },
    ]
}

fn normalize_media_type(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "movie" | "movies" => Some("Movie"),
        "show" | "tv" | "series" | "tvshow" | "tvshows" => Some("Series"),
        _ => None,
    }
}

fn matches_collection_type(media_type: &str, collection_type: &str) -> bool {
    match collection_type.trim().to_ascii_lowercase().as_str() {
        "movies" => media_type == "Movie",
        "tvshows" => media_type == "Series",
        _ => matches!(media_type, "Movie" | "Series"),
    }
}

fn non_empty_trimmed(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}

fn non_empty_owned(value: Option<&str>) -> Option<String> {
    non_empty_trimmed(value).map(str::to_owned)
}

#[derive(Debug)]
enum ProviderParseError {
    Transient(String),
    Permanent(String),
}

impl ProviderParseError {
    fn into_string(self) -> String {
        match self {
            Self::Transient(msg) | Self::Permanent(msg) => msg,
        }
    }

    fn into_sync_failure(self, secrets: &[&str]) -> SyncFailure {
        match self {
            Self::Transient(msg) => {
                SyncFailure::transient(AppError::BadGateway(redact_error_secrets(&msg, secrets)))
            }
            Self::Permanent(msg) => {
                SyncFailure::permanent(AppError::BadGateway(redact_error_secrets(&msg, secrets)))
            }
        }
    }
}

fn non_empty_str(value: Option<&Value>) -> Option<String> {
    non_empty_owned(value.and_then(Value::as_str))
}

fn value_as_f64(value: Option<&Value>) -> Option<f64> {
    match value? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
    .filter(|v| v.is_finite())
}

fn parse_positive_numeric_id(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::Number(n) => n.as_u64().filter(|&id| id > 0).map(|id| id.to_string()),
        Value::String(s) => {
            let trimmed = s.trim();
            if !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit()) {
                trimmed
                    .parse::<u64>()
                    .ok()
                    .filter(|&id| id > 0)
                    .map(|id| id.to_string())
            } else {
                None
            }
        }
        _ => None,
    }
}

fn parse_imdb_id(value: Option<&Value>) -> Option<String> {
    non_empty_str(value).map(|s| s.to_ascii_lowercase())
}

fn parse_year_value(value: Option<&Value>) -> Option<i32> {
    let year = match value? {
        Value::Number(n) => n.as_i64().and_then(|y| i32::try_from(y).ok()),
        Value::String(s) => {
            let trimmed = s.trim();
            let prefix = trimmed.get(..4).unwrap_or(trimmed);
            prefix.parse::<i32>().ok()
        }
        _ => None,
    }?;
    (MIN_VALID_YEAR..=MAX_VALID_YEAR)
        .contains(&year)
        .then_some(year)
}

fn parse_year_from_object(obj: &Map<String, Value>) -> Option<i32> {
    parse_year_value(obj.get("release_year"))
        .or_else(|| parse_year_value(obj.get("year")))
        .or_else(|| parse_year_value(obj.get("release_date")))
        .or_else(|| parse_year_value(obj.get("first_air_date")))
}

fn parse_mdblist_rating(obj: &Map<String, Value>) -> Option<f32> {
    for key in ["score_average", "rating", "vote_average"] {
        if let Some(val) = value_as_f64(obj.get(key))
            && (0.0..=100.0).contains(&val)
        {
            let normalized = if val > 10.0 { val / 10.0 } else { val };
            return Some(normalized as f32);
        }
    }
    if let Some(score) = value_as_f64(obj.get("score"))
        && (0.0..=100.0).contains(&score)
    {
        return Some((score / 10.0) as f32);
    }
    None
}

fn normalize_image_url(value: Option<&Value>, tmdb_base: &str) -> Option<String> {
    let raw = non_empty_str(value)?;
    if raw.starts_with("http://") || raw.starts_with("https://") {
        Some(raw)
    } else if raw.starts_with('/') {
        Some(format!("{tmdb_base}{raw}"))
    } else {
        None
    }
}

fn tmdb_genre_name_zh(id: i64) -> Option<&'static str> {
    match id {
        12 => Some("冒险"),
        14 => Some("奇幻"),
        16 => Some("动画"),
        18 => Some("剧情"),
        27 => Some("恐怖"),
        28 => Some("动作"),
        35 => Some("喜剧"),
        36 => Some("历史"),
        37 => Some("西部"),
        53 => Some("惊悚"),
        80 => Some("犯罪"),
        99 => Some("纪录"),
        878 => Some("科幻"),
        9648 => Some("悬疑"),
        10402 => Some("音乐"),
        10749 => Some("爱情"),
        10751 => Some("家庭"),
        10752 => Some("战争"),
        10759 => Some("动作冒险"),
        10762 => Some("儿童"),
        10763 => Some("新闻"),
        10764 => Some("真人秀"),
        10765 => Some("科幻奇幻"),
        10766 => Some("肥皂剧"),
        10767 => Some("脱口秀"),
        10768 => Some("战争政治"),
        10770 => Some("电视电影"),
        _ => None,
    }
}

fn parse_genres_from_object(obj: &Map<String, Value>) -> Value {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    if let Some(arr) = obj.get("genres").and_then(Value::as_array) {
        for entry in arr {
            let name = match entry {
                Value::String(s) => Some(s.trim()),
                Value::Object(map) => map.get("name").and_then(Value::as_str).map(str::trim),
                _ => None,
            };
            if let Some(name) = name.filter(|s| !s.is_empty())
                && seen.insert(name.to_lowercase())
            {
                out.push(Value::String(name.to_owned()));
            }
        }
    } else if let Some(arr) = obj.get("genre_ids").and_then(Value::as_array) {
        for entry in arr {
            if let Some(name) = entry.as_i64().and_then(tmdb_genre_name_zh)
                && seen.insert(name.to_lowercase())
            {
                out.push(Value::String(name.to_owned()));
            }
        }
    }
    Value::Array(out)
}

fn lowercase_ascii_cow(s: &str) -> Cow<'_, str> {
    if s.bytes().any(|b| b.is_ascii_uppercase()) {
        Cow::Owned(s.to_ascii_lowercase())
    } else {
        Cow::Borrowed(s)
    }
}

fn lowercase_unicode_cow(s: &str) -> Cow<'_, str> {
    let already_lower = if s.is_ascii() {
        !s.bytes().any(|b| b.is_ascii_uppercase())
    } else {
        s.chars().all(|c| c.to_lowercase().eq([c]))
    };
    if already_lower {
        Cow::Borrowed(s)
    } else {
        Cow::Owned(s.to_lowercase())
    }
}

fn has_seen_key(map: &HashMap<String, HashSet<String>>, media_type: &str, key: &str) -> bool {
    map.get(media_type).is_some_and(|set| set.contains(key))
}

fn insert_seen_key(map: &mut HashMap<String, HashSet<String>>, media_type: &str, key: String) {
    if let Some(set) = map.get_mut(media_type) {
        set.insert(key);
    } else {
        let mut set = HashSet::new();
        set.insert(key);
        map.insert(media_type.to_owned(), set);
    }
}

struct DedupItemCollector {
    cap: usize,
    seen_tmdb: HashMap<String, HashSet<String>>,
    seen_imdb: HashMap<String, HashSet<String>>,
    seen_title: HashMap<String, HashSet<String>>,
    items: Vec<UpsertExternalListItem>,
}

impl DedupItemCollector {
    fn new(max_items: Option<i32>) -> emby_db::DbResult<Self> {
        let cap = external_lists::fetch_cap(max_items)?;
        Ok(Self {
            cap,
            seen_tmdb: HashMap::new(),
            seen_imdb: HashMap::new(),
            seen_title: HashMap::new(),
            items: Vec::new(),
        })
    }

    fn complete(
        &self,
        provider: &str,
        has_next: bool,
        at_budget: bool,
    ) -> Result<bool, SyncStepError> {
        if self.is_full() || !has_next {
            return Ok(true);
        }
        if at_budget {
            return Err(SyncStepError::Failed(SyncFailure::permanent(
                AppError::BadGateway(format!("{provider} 榜单超过分页上限，无法获取完整快照")),
            )));
        }
        Ok(false)
    }

    fn is_full(&self) -> bool {
        self.items.len() >= self.cap
    }

    fn push_all(&mut self, incoming: impl IntoIterator<Item = UpsertExternalListItem>) {
        for mut item in incoming {
            if self.is_full() {
                break;
            }
            if item
                .tmdb_id
                .as_deref()
                .is_some_and(|id| has_seen_key(&self.seen_tmdb, &item.media_type, id))
            {
                continue;
            }
            let imdb_key = item.imdb_id.as_deref().map(lowercase_ascii_cow);
            if imdb_key
                .as_deref()
                .is_some_and(|id| has_seen_key(&self.seen_imdb, &item.media_type, id))
            {
                continue;
            }
            let title_key = (item.tmdb_id.is_none() && imdb_key.is_none())
                .then(|| lowercase_unicode_cow(&item.title));
            if title_key
                .as_deref()
                .is_some_and(|title| has_seen_key(&self.seen_title, &item.media_type, title))
            {
                continue;
            }
            if let Some(tmdb) = item.tmdb_id.as_deref() {
                insert_seen_key(&mut self.seen_tmdb, &item.media_type, tmdb.to_owned());
            }
            if let Some(imdb) = imdb_key {
                insert_seen_key(&mut self.seen_imdb, &item.media_type, imdb.into_owned());
            }
            if let Some(title) = title_key {
                insert_seen_key(&mut self.seen_title, &item.media_type, title.into_owned());
            }
            item.position = (self.items.len() + 1) as i32;
            self.items.push(item);
        }
    }

    fn finish(self) -> Vec<UpsertExternalListItem> {
        self.items
    }
}

#[cfg(test)]
mod tests;
