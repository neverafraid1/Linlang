//! Validate paginated snapshots and normalize Trakt-compatible responses.
use chrono::{DateTime, Utc};
use serde::de::{
    DeserializeSeed, Deserializer, Error as _, IgnoredAny, MapAccess, SeqAccess, Visitor,
};
use serde_json::Value;
use std::collections::HashSet;

use super::client::{
    MAX_SYNC_PAGES, RemoteWatchedEpisode, RemoteWatchedMovie, SYNC_PAGE_LIMIT, ScrobbleClientError,
    SyncWriteCounts, WatchedSnapshot,
};
use super::provider::{ExternalMediaIds, watched_provider_ids};

pub(super) fn saved_validator<'a>(
    etags: Option<&'a serde_json::Map<String, Value>>,
    path: &str,
) -> Option<&'a str> {
    etags?.get(path)?.as_str().filter(|s| !s.trim().is_empty())
}

const SNAPSHOT_ITEMS: usize = (MAX_SYNC_PAGES * SYNC_PAGE_LIMIT) as usize;

// One budget per pagination attempt, shared across pages. No size hint from
// the remote document is used to reserve storage.
pub(super) struct PageBudget {
    rows: usize,
    seasons: usize,
    episodes: usize,
}

impl Default for PageBudget {
    fn default() -> Self {
        Self {
            rows: SNAPSHOT_ITEMS,
            seasons: SNAPSHOT_ITEMS,
            episodes: SNAPSHOT_ITEMS,
        }
    }
}

impl PageBudget {
    pub(super) fn parse(&mut self, text: &str) -> serde_json::Result<Vec<Value>> {
        let mut input = serde_json::Deserializer::from_str(text);
        let rows = input.deserialize_seq(PageArray(self, Field::Row))?;
        input.end()?;
        Ok(rows)
    }
}

/// Non-paginated responses also share the transport byte limit. Project
/// these objects without materializing arbitrary provider extensions.
fn projected_object(text: &str, field: Field) -> serde_json::Result<Value> {
    let mut input = serde_json::Deserializer::from_str(text);
    let value = input.deserialize_map(PageValue(&mut PageBudget::default(), field))?;
    input.end()?;
    Ok(value)
}

pub(super) fn parse_activities(text: &str) -> serde_json::Result<Value> {
    projected_object(text, Field::Activities)
}

#[derive(Clone, Copy)]
enum Field {
    Row,
    Media,
    Ids,
    Seasons,
    Season,
    Episodes,
    Episode,
    Scalar,
    Activities,
    Activity,
    WriteReceipt,
    Counters,
    Missing,
    Count,
}

// Project only fields used by matching. In particular a provider's arbitrary
// extension arrays are skipped without ever constructing their Value trees.
impl Field {
    fn child(self, key: &str) -> Option<Self> {
        match (self, key) {
            (Self::Activities, "movies" | "episodes") => Some(Self::Activity),
            (Self::Activity, "watched_at" | "paused_at") => Some(Self::Scalar),
            (Self::WriteReceipt, "added" | "deleted") => Some(Self::Counters),
            (Self::WriteReceipt, "not_found") => Some(Self::Missing),
            (Self::WriteReceipt, "error") => Some(Self::Scalar),
            (Self::Counters, "movies" | "shows" | "episodes") => Some(Self::Scalar),
            (Self::WriteReceipt, "errors") | (Self::Missing, "movies" | "shows" | "episodes") => {
                Some(Self::Count)
            }
            (Self::Row, "movie" | "episode" | "show") => Some(Self::Media),
            (Self::Row, "seasons") => Some(Self::Seasons),
            (Self::Season, "episodes") => Some(Self::Episodes),
            (Self::Media | Self::Episode, "ids") => Some(Self::Ids),
            (Self::Ids, _)
                if matches!(
                    key.trim().to_ascii_lowercase().as_str(),
                    "tmdb" | "tvdb" | "imdb"
                ) =>
            {
                Some(Self::Scalar)
            }
            (Self::Row, "progress" | "paused_at")
            | (Self::Row | Self::Episode, "plays" | "last_watched_at")
            | (Self::Media, "season")
            | (Self::Media | Self::Season | Self::Episode, "number") => Some(Self::Scalar),
            _ => None,
        }
    }
}

struct PageArray<'a>(&'a mut PageBudget, Field);

impl<'de> Visitor<'de> for PageArray<'_> {
    type Value = Vec<Value>;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a bounded scrobble array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut rows = Vec::new();
        while let Some(row) = seq.next_element_seed(PageValue(self.0, self.1))? {
            rows.push(row);
        }
        Ok(rows)
    }
}

struct PageValue<'a>(&'a mut PageBudget, Field);

impl<'de> DeserializeSeed<'de> for PageValue<'_> {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, input: D) -> Result<Value, D::Error> {
        let remaining = match self.1 {
            Field::Row => &mut self.0.rows,
            Field::Season => &mut self.0.seasons,
            Field::Episode => &mut self.0.episodes,
            Field::Seasons => {
                return input
                    .deserialize_seq(PageArray(self.0, Field::Season))
                    .map(Value::Array);
            }
            Field::Episodes => {
                return input
                    .deserialize_seq(PageArray(self.0, Field::Episode))
                    .map(Value::Array);
            }
            Field::Count => return input.deserialize_seq(self),
            _ => return input.deserialize_any(self),
        };
        *remaining = remaining
            .checked_sub(1)
            .ok_or_else(|| D::Error::custom("snapshot item limit exceeded"))?;
        input.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for PageValue<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a scrobble record or scalar")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        if !matches!(self.1, Field::Count) {
            return Err(A::Error::custom("unexpected scrobble array"));
        }
        // Missing-item reports require cardinality only, never the payloads.
        let before = self.0.rows;
        while seq.next_element::<IgnoredAny>()?.is_some() {
            self.0.rows = self
                .0
                .rows
                .checked_sub(1)
                .ok_or_else(|| A::Error::custom("receipt item limit exceeded"))?;
        }
        Ok(Value::from(before - self.0.rows))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut fields = serde_json::Map::new();
        while let Some(mut key) = map.next_key::<String>()? {
            let Some(child) = self.1.child(&key) else {
                map.next_value::<IgnoredAny>()?;
                continue;
            };
            if matches!(self.1, Field::Ids) {
                key = key.trim().to_ascii_lowercase();
            }
            let value = map.next_value_seed(PageValue(self.0, child))?;
            if fields.insert(key, value).is_some() {
                return Err(A::Error::custom("duplicate scrobble field"));
            }
        }
        Ok(Value::Object(fields))
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Value, E> {
        // A show ID is copied into every matching episode.
        if value.len() > 128 {
            return Err(E::custom("oversized scrobble scalar"));
        }
        Ok(Value::from(value))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_u64<E>(self, value: u64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_f64<E>(self, value: f64) -> Result<Value, E> {
        Ok(value.into())
    }
}

#[derive(Default)]
pub(super) struct Pagination {
    pub(super) pages: Option<u32>,
    items: Option<u32>,
    limit: Option<u32>,
}

impl Pagination {
    pub(super) fn observe(
        &mut self,
        page: u32,
        headers: &reqwest::header::HeaderMap,
    ) -> Result<(), ScrobbleClientError> {
        let read = |name: &str| -> Result<Option<u32>, ScrobbleClientError> {
            let entries = headers.get_all(name);
            let mut all = entries.iter();
            let Some(value) = all.next() else {
                return Ok(None);
            };
            if all.next().is_some() {
                return Err(ScrobbleClientError::IncompleteSnapshot(format!(
                    "重复的 {name}"
                )));
            }
            value
                .to_str()
                .ok()
                .and_then(|v| v.trim().parse().ok())
                .map(Some)
                .ok_or_else(|| ScrobbleClientError::IncompleteSnapshot(format!("无效的 {name}")))
        };
        let actual = read("x-pagination-page")?;
        let pages = read("x-pagination-page-count")?;
        let items = read("x-pagination-item-count")?;
        let limit = read("x-pagination-limit")?;
        if actual.is_some_and(|actual| actual != page)
            || pages.is_some_and(|count| count.max(1) < page || count > MAX_SYNC_PAGES)
            || self.pages.zip(pages).is_some_and(|(a, b)| a != b)
            || self.items.zip(items).is_some_and(|(a, b)| a != b)
            || limit.is_some_and(|n| n == 0 || n > SYNC_PAGE_LIMIT)
            || self.limit.zip(limit).is_some_and(|(a, b)| a != b)
        {
            return Err(ScrobbleClientError::IncompleteSnapshot(format!(
                "第 {page} 页分页信息不一致"
            )));
        }
        self.pages = self.pages.or(pages);
        self.items = self.items.or(items);
        self.limit = self.limit.or(limit);
        Ok(())
    }

    pub(super) fn has_more(&self, page: u32, page_len: usize, received: usize) -> bool {
        match (self.pages, self.items) {
            (Some(total), _) => page < total,
            (None, Some(total)) => page_len > 0 && received < total as usize,
            (None, None) => page_len >= self.limit.unwrap_or(SYNC_PAGE_LIMIT) as usize,
        }
    }

    pub(super) fn validate_total(&self, received: usize) -> Result<(), ScrobbleClientError> {
        if self.items.is_some_and(|total| total as usize != received)
            || (self.pages == Some(0) && received != 0)
        {
            return Err(ScrobbleClientError::IncompleteSnapshot(format!(
                "分页条目总数不一致，实际 {received}"
            )));
        }
        Ok(())
    }
}

#[derive(PartialEq, Eq, Hash)]
enum WatchedId {
    Tmdb(u64),
    Imdb(String),
    Tvdb(u64),
}

// Track every supported alias across the concatenated pages. The same
// record can return with additional or missing IDs after a page boundary moves.
fn watched_ids(ids: &ExternalMediaIds) -> impl Iterator<Item = WatchedId> {
    [
        ids.tmdb.map(WatchedId::Tmdb),
        ids.imdb
            .as_ref()
            .map(|id| WatchedId::Imdb(id.to_ascii_lowercase())),
        ids.tvdb.map(WatchedId::Tvdb),
    ]
    .into_iter()
    .flatten()
}

fn watch_details(item: &Value, complete: &mut bool) -> (i32, Option<DateTime<Utc>>) {
    let plays = match item.get("plays") {
        None => Some(1),
        Some(value) => value.as_i64().and_then(|n| i32::try_from(n).ok()),
    };
    let timestamp = item.get("last_watched_at").filter(|v| !v.is_null());
    let watched_at = timestamp
        .and_then(Value::as_str)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc));
    if plays.is_none_or(|n| n <= 0) || (timestamp.is_some() && watched_at.is_none()) {
        *complete = false;
    }
    (plays.unwrap_or(1).max(1), watched_at)
}

pub(super) fn parse_watched_movies(rows: Vec<Value>) -> WatchedSnapshot<RemoteWatchedMovie> {
    let mut complete = true;
    let mut seen = HashSet::new();
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        let ids = watched_provider_ids(row.pointer("/movie/ids"), &mut complete);
        if ids.is_empty() {
            complete = false;
            continue;
        }
        complete &= watched_ids(&ids).all(|id| seen.insert(id));
        let (plays, last_watched_at) = watch_details(&row, &mut complete);
        items.push(RemoteWatchedMovie {
            ids,
            plays,
            last_watched_at,
        });
    }
    WatchedSnapshot {
        records: items,
        complete,
    }
}

pub(super) fn episode_coordinate(value: &Value) -> Option<i32> {
    i32::try_from(value.as_u64()?).ok()
}

fn watched_number(entry: &Value) -> Option<i32> {
    episode_coordinate(entry.get("number")?)
}

pub(super) fn parse_watched_shows(rows: Vec<Value>) -> WatchedSnapshot<RemoteWatchedEpisode> {
    let mut complete = true;
    let mut seen = HashSet::new();
    let mut items = Vec::new();
    for row in rows {
        let show_ids = watched_provider_ids(row.pointer("/show/ids"), &mut complete);
        let seasons = row.get("seasons").and_then(Value::as_array);
        let Some(seasons) = seasons.filter(|s| !s.is_empty() && !show_ids.is_empty()) else {
            complete = false;
            continue;
        };
        for season in seasons {
            let episodes = season.get("episodes").and_then(Value::as_array);
            let Some((season, episodes)) =
                watched_number(season).zip(episodes.filter(|eps| !eps.is_empty()))
            else {
                complete = false;
                continue;
            };
            for ep in episodes {
                let Some(number) = watched_number(ep) else {
                    complete = false;
                    continue;
                };
                // A show may span pages, but each episode must be distinct.
                complete &= watched_ids(&show_ids).all(|id| seen.insert((id, season, number)));
                let (plays, last_watched_at) = watch_details(ep, &mut complete);
                let episode_ids = watched_provider_ids(ep.get("ids"), &mut complete);
                items.push(RemoteWatchedEpisode {
                    show_ids: show_ids.clone(),
                    season,
                    number,
                    episode_ids,
                    plays,
                    last_watched_at,
                });
            }
        }
    }
    WatchedSnapshot {
        records: items,
        complete,
    }
}

pub(super) fn build_paginated_path(
    base_path: &str,
    extra_query: Option<&str>,
    page: u32,
    limit: u32,
) -> String {
    match extra_query.filter(|q| !q.is_empty()) {
        Some(extra) => format!("{base_path}?{extra}&page={page}&limit={limit}"),
        None => format!("{base_path}?page={page}&limit={limit}"),
    }
}

pub(super) fn extract_nested_str(val: &Value, path: &[&str]) -> Option<String> {
    let mut current = val;
    for key in path {
        current = current.get(*key)?;
    }
    current
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

/// A successful status alone cannot confirm how many writes the provider
/// applied. Validate the counters for the resources actually sent.
pub(super) fn parse_sync_write_counts(
    text: &str,
    path: &str,
    payload: &Value,
) -> Result<SyncWriteCounts, ScrobbleClientError> {
    let invalid = || ScrobbleClientError::Upstream {
        status: None,
        message: format!("{path} 写入回执缺失或损坏，无法确认同步结果"),
    };
    let val = projected_object(text, Field::WriteReceipt).map_err(|_| invalid())?;
    if val.get("error").is_some()
        || val
            .get("errors")
            .is_some_and(|errors| errors.as_u64() != Some(0))
    {
        return Err(invalid());
    }
    let remove = path.ends_with("/remove");
    let counters = val
        .get(if remove { "deleted" } else { "added" })
        .and_then(Value::as_object)
        .ok_or_else(invalid)?;
    let count = |key: &str| {
        counters
            .get(key)
            .map(|value| value.as_u64().ok_or_else(invalid))
            .transpose()
    };
    let movies = count("movies")?;
    let shows = count("shows")?;
    let episodes = count("episodes")?;
    if payload.get("movies").is_some() && movies.is_none() {
        return Err(invalid());
    }
    if payload.get("shows").is_some() {
        let valid = match path {
            "/sync/collection" => shows.is_some() || episodes.is_some(),
            "/sync/history" | "/sync/history/remove" => episodes.is_some(),
            _ => shows.is_some(),
        };
        if !valid {
            return Err(invalid());
        }
    }
    let mut result = SyncWriteCounts::default();
    if remove {
        result.deleted_movies = movies.unwrap_or_default();
        result.deleted_shows = shows.unwrap_or_default();
        result.deleted_episodes = episodes.unwrap_or_default();
    } else {
        result.added_movies = movies.unwrap_or_default();
        result.added_shows = shows.unwrap_or_default();
        result.added_episodes = episodes.unwrap_or_default();
    }
    if let Some(missing) = val.get("not_found") {
        let missing = missing.as_object().ok_or_else(invalid)?;
        let length = |key: &str| {
            missing
                .get(key)
                .map_or(Ok(0), |count| count.as_u64().ok_or_else(invalid))
        };
        result.not_found_movies = length("movies")?;
        result.not_found_shows = length("shows")?;
        result.not_found_episodes = length("episodes")?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn compact_arrays_stop_before_decoding_the_first_excess_element() {
        // The invalid tail must never be visited. An unrestricted JSON parse
        // would instead report a syntax error at that position.
        for prefix in ["[", r#"[{"seasons":["#, r#"[{"seasons":[{"episodes":["#] {
            let text = format!("{prefix}{}!", "0,".repeat(SNAPSHOT_ITEMS));
            let error = PageBudget::default().parse(&text).err();
            assert!(error.is_some_and(|e| e.to_string().contains("snapshot item limit")));
        }
    }

    #[test]
    fn nested_episodes_share_one_pagination_budget() -> serde_json::Result<()> {
        let page = r#"[{"seasons":[{"episodes":[{},{}]}],"extension":[[1,2]]}]"#;
        let mut budget = PageBudget {
            episodes: 3,
            ..PageBudget::default()
        };
        let rows = budget.parse(page)?;
        assert!(rows[0].get("extension").is_none());
        assert_eq!(budget.episodes, 1);
        assert!(budget.parse(page).is_err());
        Ok(())
    }

    #[test]
    fn item_budget_allows_exact_limit_but_never_resets_between_pages() -> serde_json::Result<()> {
        let mut budget = PageBudget::default();
        assert_eq!(budget.rows, 50_000);
        let page = format!("[{}0]", "0,".repeat(24_999));
        for _ in 0..2 {
            assert_eq!(budget.parse(&page)?.len(), 25_000);
        }
        assert!(budget.parse("[]")?.is_empty());
        assert!(budget.parse("[{}]").is_err());
        Ok(())
    }

    #[test]
    fn activities_and_receipts_skip_extensions_and_only_count_missing_entries()
    -> serde_json::Result<()> {
        let activities = parse_activities(
            r#"{"movies":{"watched_at":"stamp","unknown":[{},{}]},"unknown":[[1,2]]}"#,
        )?;
        assert_eq!(activities, json!({"movies":{"watched_at":"stamp"}}));
        let receipt = projected_object(
            r#"{"not_found":{"movies":[{"title":"a"},{"title":"b"}]},"errors":[]}"#,
            Field::WriteReceipt,
        )?;
        assert_eq!(receipt, json!({"not_found":{"movies":2},"errors":0}));
        Ok(())
    }

    #[test]
    fn a_collection_write_needs_an_explicit_counter_even_on_http_success()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let payload = json!({"shows": [{"ids":{"tmdb":42}}]});
        let parse = |text| parse_sync_write_counts(text, "/sync/collection", &payload);
        for malformed in [
            "",
            "bad",
            "{}",
            r#"{"added":{}}"#,
            r#"{"added":{"movies":1}}"#,
            r#"{"added":{"shows":-1}}"#,
            r#"{"added":{"shows":1,"episodes":null}}"#,
            r#"{"added":{"episodes":"1"}}"#,
            r#"{"added":{"shows":1},"not_found":{"shows":false}}"#,
            r#"{"added":{"shows":1},"error":"failure"}"#,
        ] {
            assert!(parse(malformed).is_err(), "{malformed}");
        }
        for (reply, expected) in [
            (
                r#"{"added":{"shows":0,"episodes":0},"not_found":{"shows":[]}}"#,
                0,
            ),
            (r#"{"added":{"episodes":37}}"#, 37),
            (r#"{"added":{"shows":1,"episodes":37}}"#, 1),
        ] {
            assert_eq!(parse(reply)?.added_series_or_episodes(), expected);
        }
        assert!(
            parse_sync_write_counts(r#"{"added":{"shows":1}}"#, "/sync/history", &payload).is_err()
        );
        let removed = parse_sync_write_counts(
            r#"{"deleted":{"shows":1}}"#,
            "/sync/favorites/remove",
            &payload,
        )?;
        assert_eq!(removed.deleted_shows, 1);
        Ok(())
    }

    #[test]
    fn pagination_retains_advertised_totals_and_rejects_inconsistent_pages()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut pagination = Pagination::default();
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-pagination-page-count", "3".parse()?);
        headers.insert("x-pagination-item-count", "5".parse()?);
        pagination.observe(1, &headers)?;
        headers.clear();
        pagination.observe(2, &headers)?;
        assert!(pagination.has_more(2, 1, 3));
        assert!(!pagination.has_more(3, 2, 5));
        assert!(pagination.validate_total(4).is_err());
        assert!(pagination.validate_total(5).is_ok());
        headers.insert("x-pagination-page-count", "2".parse()?);
        assert!(pagination.observe(2, &headers).is_err());
        headers.clear();
        headers.insert("x-pagination-item-count", "4".parse()?);
        assert!(pagination.observe(3, &headers).is_err());
        Ok(())
    }

    #[test]
    fn pagination_uses_the_positive_response_limit_when_totals_are_missing()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut pagination = Pagination::default();
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-pagination-limit", "50".parse()?);
        pagination.observe(1, &headers)?;
        assert!(pagination.has_more(1, 50, 50));
        assert!(!pagination.has_more(1, 49, 49));
        headers.clear();
        pagination.observe(2, &headers)?;
        assert!(pagination.has_more(2, 50, 100));
        for invalid in ["0", "invalid", "51", "4294967296"] {
            headers.insert("x-pagination-limit", invalid.parse()?);
            assert!(pagination.observe(3, &headers).is_err());
        }
        headers.append("x-pagination-limit", "50".parse()?);
        assert!(pagination.observe(3, &headers).is_err());
        Ok(())
    }

    #[test]
    fn supplied_invalid_ids_poison_movies_shows_and_episode_fallbacks() -> serde_json::Result<()> {
        let movie = |tmdb: Value| json!({"movie":{"ids":{"imdb":"tt123", "tmdb":tmdb}}});
        for invalid in [
            json!(-1),
            json!(0),
            json!(1.5),
            json!(false),
            json!(""),
            json!("+42"),
            json!("bad"),
            json!({}),
        ] {
            let raw = json!([movie(invalid)]).to_string();
            let snapshot = parse_watched_movies(PageBudget::default().parse(&raw)?);
            assert!(!snapshot.complete);
            assert_eq!(snapshot.records[0].ids.imdb.as_deref(), Some("tt123"));
        }
        for valid in [Value::Null, json!("42"), json!(42)] {
            assert!(parse_watched_movies(vec![movie(valid)]).complete);
        }
        let show = |imdb: Value, tvdb: Value| {
            json!({
                "show":{"ids":{"tmdb":42,"imdb":imdb}},
                "seasons":[{"number":1,"episodes":[{"number":1,"ids":{"tvdb":tvdb}}]}]
            })
        };
        assert!(parse_watched_shows(vec![show(Value::Null, Value::Null)]).complete);
        assert!(!parse_watched_shows(vec![show(json!("bad"), Value::Null)]).complete);
        assert!(!parse_watched_shows(vec![show(json!("tt123"), json!(0))]).complete);
        Ok(())
    }

    #[test]
    fn watched_aliases_detect_overlap_without_conflating_distinct_episodes() {
        let movies = parse_watched_movies(vec![
            json!({"movie":{"ids":{"tmdb":1, "imdb":"tt123"}}}),
            json!({"movie":{"ids":{"imdb":"TT123"}}}),
        ]);
        assert!(!movies.complete);
        let episode = |season: i32| {
            json!({
                "show":{"ids":{"tvdb":42}},
                "seasons":[{"number":season, "episodes":[{"number":1}]}]
            })
        };
        assert!(parse_watched_shows(vec![episode(0), episode(1)]).complete);
        assert!(!parse_watched_shows(vec![episode(1), episode(1)]).complete);
    }

    #[test]
    fn watched_parsing_keeps_undated_matches_and_flags_unrecognized_entries() {
        let movies = parse_watched_movies(vec![
            json!({"movie":{"ids":{"tmdb":1}}}),
            json!({"movie":{"ids":{"tmdb":2}}, "last_watched_at":"invalid"}),
            json!({"movie":{"ids":{"trakt":3}}}),
        ]);
        assert!(!movies.complete);
        assert_eq!(movies.records.len(), 2);
        assert!(movies.records.iter().all(|m| m.last_watched_at.is_none()));

        let shows = parse_watched_shows(vec![json!({
            "show":{"ids":{"tmdb":4}},
            "seasons":[{"number":0,"episodes":[
                {"number":1},
                {"number":2,"last_watched_at":17},
                {"number":3,"last_watched_at":"2026-01-01T00:00:00Z"},
                {"number":4294967297_u64},
                {}
            ]}]
        })]);
        assert!(!shows.complete);
        assert_eq!(shows.records.len(), 3);
        assert_eq!(shows.records[0].last_watched_at, None);
        assert_eq!(shows.records[1].last_watched_at, None);
        assert_eq!(
            shows.records[2]
                .last_watched_at
                .map(|date| date.timestamp()),
            Some(1_767_225_600)
        );

        let unknown_show = parse_watched_shows(vec![json!({
            "show":{"ids":{"trakt":99}},
            "seasons":[{"number":1,"episodes":[{"number":1}]}]
        })]);
        assert!(!unknown_show.complete);
        assert!(unknown_show.records.is_empty());
    }
}
