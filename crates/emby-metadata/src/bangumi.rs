//! Bangumi (bgm.tv) anime metadata and poster provider.
//!
//! API docs: https://bangumi.github.io/api/
//! Public anime queries work without an access token; an optional Personal
//! Access Token (`Authorization: Bearer ...`) unlocks private/NSFW subjects and
//! higher rate limits.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::error::{MetadataError, ProviderResult};
use crate::provider::ProviderRateLimiter;
use async_trait::async_trait;
use reqwest::header::{ACCEPT, USER_AGENT};
use reqwest::{Method, RequestBuilder};
use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::provider::{
    EpisodeCatalogEntry, MediaType, MetadataProvider, MetadataResult, MetadataSearchQuery,
    MetadataSearchResult, PersonInfo, ProviderHttp, RemoteImageResult, provider_year,
    score_search_result, validate_numeric_external_id,
};

const BANGUMI_BASE: &str = "https://api.bgm.tv";
const BANGUMI_USER_AGENT: &str = "Linlang/0.1 (https://github.com/neverafraid1/Linlang)";
const EPISODE_PAGE_LIMIT: usize = 100;
const MAX_EPISODE_PAGES: usize = 50;
const MAX_SEQUEL_SEASON: i32 = 50;
const MAX_CATALOG_SEASONS: i32 = 20;
const MAX_GENRES: usize = 6;
const MAX_TAGS: usize = 12;
const MAX_ACTORS: usize = 20;

const IGNORED_GENRE_TAGS: &[&str] = &[
    "tv",
    "web",
    "ova",
    "oad",
    "ona",
    "sp",
    "movie",
    "anime",
    "tv动画",
    "剧场版",
    "动画电影",
    "电影",
    "动画",
    "番剧",
    "新番",
    "续作",
    "泡面番",
    "表番",
    "里番",
    "日本",
    "日本动画",
    "中国",
    "国产",
    "国产动画",
    "欧美",
    "美国",
    "未确定",
    "未定",
    "原创",
    "漫改",
    "漫画改",
    "轻改",
    "轻小说改",
    "游戏改",
    "小说改",
];

fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

fn non_empty_str(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}

fn non_empty(value: String) -> Option<String> {
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn push_unique_ci(out: &mut Vec<String>, candidate: &str) {
    let trimmed = candidate.trim();
    if !trimmed.is_empty()
        && !out
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(trimmed))
    {
        out.push(trimmed.to_string());
    }
}

#[derive(Debug, Default, Deserialize)]
struct BangumiImages {
    #[serde(default)]
    large: Option<String>,
    #[serde(default)]
    common: Option<String>,
    #[serde(default)]
    medium: Option<String>,
    #[serde(default)]
    small: Option<String>,
}

impl BangumiImages {
    fn best_poster(&self) -> Option<String> {
        non_empty_str(self.large.as_deref())
            .or_else(|| non_empty_str(self.common.as_deref()))
            .or_else(|| non_empty_str(self.medium.as_deref()))
            .map(str::to_string)
    }

    fn best_thumb(&self) -> Option<String> {
        non_empty_str(self.medium.as_deref())
            .or_else(|| non_empty_str(self.common.as_deref()))
            .or_else(|| non_empty_str(self.large.as_deref()))
            .map(str::to_string)
    }

    fn best_person_image(&self) -> Option<String> {
        non_empty_str(self.medium.as_deref())
            .or_else(|| non_empty_str(self.large.as_deref()))
            .or_else(|| non_empty_str(self.common.as_deref()))
            .or_else(|| non_empty_str(self.small.as_deref()))
            .map(str::to_string)
    }
}

#[derive(Debug, Default, Deserialize)]
struct BangumiInfoboxItem {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    key: String,
    #[serde(default)]
    value: serde_json::Value,
}

#[derive(Debug, Default, Deserialize)]
struct BangumiSearchResponse {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    data: Vec<BangumiSearchItem>,
}

#[derive(Debug, Default, Deserialize)]
struct BangumiSearchItem {
    id: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name_cn: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    summary: String,
    #[serde(default)]
    date: Option<String>,
    #[serde(default)]
    platform: Option<String>,
    #[serde(default)]
    images: Option<BangumiImages>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    infobox: Vec<BangumiInfoboxItem>,
}

#[derive(Debug, Default, Deserialize)]
struct BangumiRating {
    #[serde(default)]
    score: Option<f32>,
}

#[derive(Debug, Default, Clone, Deserialize)]
struct BangumiTag {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name: String,
    #[serde(default)]
    count: i64,
}

#[derive(Debug, Default, Deserialize)]
struct BangumiSubject {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name_cn: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    summary: String,
    #[serde(default)]
    date: Option<String>,
    #[serde(default)]
    images: Option<BangumiImages>,
    #[serde(default)]
    rating: Option<BangumiRating>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    tags: Vec<BangumiTag>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    infobox: Vec<BangumiInfoboxItem>,
}

#[derive(Debug, Default, Deserialize)]
struct BangumiCharacter {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    actors: Vec<BangumiActor>,
}

#[derive(Debug, Default, Deserialize)]
struct BangumiActor {
    #[serde(default)]
    id: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name: String,
    #[serde(default)]
    images: Option<BangumiImages>,
}

#[derive(Debug, Default, Deserialize)]
struct BangumiPerson {
    #[serde(default)]
    id: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    relation: String,
    #[serde(default)]
    images: Option<BangumiImages>,
}

#[derive(Debug, Default, Deserialize)]
struct BangumiRelatedSubject {
    #[serde(default)]
    id: i64,
    #[serde(rename = "type", default)]
    subject_type: i32,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    relation: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name_cn: String,
    #[serde(default)]
    platform: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct BangumiEpisodesResponse {
    total: usize,
    data: Vec<BangumiEpisode>,
}

#[derive(Debug, Default, Deserialize)]
struct BangumiEpisode {
    id: i64,
    #[serde(rename = "type", default)]
    ep_type: i32,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    name_cn: String,
    #[serde(default)]
    sort: f64,
    #[serde(default)]
    ep: Option<f64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    airdate: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    duration: String,
    #[serde(default)]
    duration_seconds: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    desc: String,
}

#[derive(Clone)]
pub struct BangumiProvider {
    pub(crate) http: ProviderHttp,
    access_token: Option<String>,
}

impl BangumiProvider {
    pub fn new(
        access_token: Option<String>,
        client: reqwest::Client,
        rate_limiter: Arc<ProviderRateLimiter>,
    ) -> Self {
        Self {
            http: ProviderHttp::new("Bangumi", BANGUMI_BASE, client, rate_limiter),
            access_token,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_base_url(
        access_token: Option<String>,
        base_url: impl AsRef<str>,
        max_concurrent: usize,
    ) -> Self {
        Self {
            http: ProviderHttp::new(
                "Bangumi",
                base_url.as_ref(),
                reqwest::Client::new(),
                Arc::new(ProviderRateLimiter::new(
                    max_concurrent,
                    std::time::Duration::ZERO,
                )),
            ),
            access_token,
        }
    }

    fn apply_headers(&self, request: RequestBuilder) -> RequestBuilder {
        let request = request
            .header(USER_AGENT, BANGUMI_USER_AGENT)
            .header(ACCEPT, "application/json");
        if let Some(ref token) = self.access_token {
            request.bearer_auth(token)
        } else {
            request
        }
    }

    fn auth_scope(&self) -> &'static str {
        if self.access_token.is_some() {
            "auth"
        } else {
            "anon"
        }
    }

    async fn get_cached<T: DeserializeOwned>(&self, path: &str) -> ProviderResult<T> {
        let request = self
            .http
            .send_with_rate_limit_retry(Method::GET, path, |req| self.apply_headers(req));
        self.http
            .cached_get(path, &[("meta", self.auth_scope())], request)
            .await
    }

    async fn get_optional_list<T: DeserializeOwned>(&self, path: &str) -> ProviderResult<Vec<T>> {
        match self.get_cached::<Vec<T>>(path).await {
            Ok(items) => Ok(items),
            Err(error) if error.is_cancelled() => Err(error),
            Err(error) => {
                tracing::debug!(path, %error, "Bangumi optional endpoint unavailable");
                Ok(Vec::new())
            }
        }
    }

    async fn post_search(
        &self,
        keyword: &str,
        include_adult: bool,
    ) -> ProviderResult<BangumiSearchResponse> {
        // In Bangumi v0 `/v0/search/subjects`, `filter.nsfw = true` returns ONLY
        // R18 subjects, `filter.nsfw = false` returns only non-R18 subjects, and
        // omitting `filter.nsfw` returns both normal and R18 subjects.
        let mut filter = serde_json::Map::new();
        filter.insert("type".to_string(), serde_json::json!([2]));
        if !include_adult {
            filter.insert("nsfw".to_string(), serde_json::Value::Bool(false));
        }
        let body = serde_json::json!({
            "keyword": keyword,
            "sort": "match",
            "filter": serde_json::Value::Object(filter),
        });
        let include_adult_key = if include_adult { "all" } else { "false" };
        let request =
            self.http
                .send_with_rate_limit_retry(Method::POST, "/v0/search/subjects", |req| {
                    self.apply_headers(req)
                        .query(&[("limit", "15"), ("offset", "0")])
                        .json(&body)
                });
        self.http
            .cached_get(
                "/search/bangumi",
                &[
                    ("query", keyword),
                    ("include_adult", include_adult_key),
                    ("meta", self.auth_scope()),
                ],
                request,
            )
            .await
    }

    async fn get_episodes_page(
        &self,
        subject_id: &str,
        ep_type: u8,
        offset: usize,
    ) -> ProviderResult<BangumiEpisodesResponse> {
        let ep_type_str = ep_type.to_string();
        let limit_str = EPISODE_PAGE_LIMIT.to_string();
        let offset_str = offset.to_string();
        let request = self
            .http
            .send_with_rate_limit_retry(Method::GET, "/v0/episodes", |req| {
                self.apply_headers(req).query(&[
                    ("subject_id", subject_id),
                    ("type", ep_type_str.as_str()),
                    ("limit", limit_str.as_str()),
                    ("offset", offset_str.as_str()),
                ])
            });
        // ProviderHttp::cached_get keeps only allowlisted query names in its
        // normalized cache key (`id`, `type`, `page`, `meta`), so map
        // `(subject_id, ep_type, offset, auth_scope)` onto those keys to
        // prevent cross-subject and anon/auth cache collisions.
        self.http
            .cached_get(
                "/v0/episodes",
                &[
                    ("id", subject_id),
                    ("type", ep_type_str.as_str()),
                    ("page", offset_str.as_str()),
                    ("meta", self.auth_scope()),
                ],
                request,
            )
            .await
    }

    async fn fetch_subject_episodes_complete(
        &self,
        subject_id: &str,
        ep_type: u8,
    ) -> ProviderResult<Vec<BangumiEpisode>> {
        let mut all = Vec::new();
        let mut seen_ids = HashSet::new();
        let mut expected_total: Option<usize> = None;

        for page in 0..MAX_EPISODE_PAGES {
            let offset = page * EPISODE_PAGE_LIMIT;
            let resp = match self.get_episodes_page(subject_id, ep_type, offset).await {
                // Only a missing first page can mean the subject has no specials.
                Err(MetadataError::NotFound(_)) if ep_type == 1 && offset == 0 => return Ok(all),
                Err(MetadataError::NotFound(_)) if offset > 0 => {
                    return Err(MetadataError::BadGateway(format!(
                        "Missing Bangumi episode catalog page for subject {subject_id} (type={ep_type}, offset={offset})"
                    )));
                }
                response => response?,
            };
            let total = resp.total;
            if let Some(expected) = expected_total
                && expected != total
            {
                return Err(MetadataError::BadGateway(format!(
                    "Bangumi episode catalog total changed mid-pagination for subject {subject_id} (type={ep_type}): {expected} -> {total}"
                )));
            }
            expected_total = Some(total);

            let page_len = resp.data.len();
            for ep in resp.data {
                if ep.id <= 0 || !seen_ids.insert(ep.id) {
                    return Err(MetadataError::BadGateway(format!(
                        "Duplicate or invalid Bangumi episode id {} in catalog pagination for subject {subject_id} (type={ep_type}, offset={offset})",
                        ep.id
                    )));
                }
                all.push(ep);
            }

            if page_len < EPISODE_PAGE_LIMIT {
                if all.len() != total {
                    return Err(MetadataError::BadGateway(format!(
                        "Incomplete Bangumi episode catalog for subject {subject_id} (type={ep_type}): received {} of {total} episodes",
                        all.len()
                    )));
                }
                return Ok(all);
            }

            if all.len() == total {
                return Ok(all);
            }
            if all.len() > total {
                return Err(MetadataError::BadGateway(format!(
                    "Inconsistent Bangumi episode catalog for subject {subject_id} (type={ep_type}): received {} episodes exceeding total {total}",
                    all.len()
                )));
            }
        }

        Err(MetadataError::BadGateway(format!(
            "Incomplete Bangumi episode catalog for subject {subject_id} (type={ep_type}): exceeded {MAX_EPISODE_PAGES} pages ({} episodes fetched)",
            all.len()
        )))
    }

    async fn find_subject_episode(
        &self,
        subject_id: &str,
        ep_type: u8,
        episode_num: i32,
    ) -> ProviderResult<Option<BangumiEpisode>> {
        let target = f64::from(episode_num);
        let mut collected = 0usize;
        let mut sort_fallback: Option<BangumiEpisode> = None;

        for page in 0..MAX_EPISODE_PAGES {
            let offset = page * EPISODE_PAGE_LIMIT;
            let resp = self.get_episodes_page(subject_id, ep_type, offset).await?;
            let page_len = resp.data.len();
            collected += page_len;

            for ep in resp.data {
                if ep.ep.is_some_and(|n| (n - target).abs() < 0.001) {
                    return Ok(Some(ep));
                }
                if sort_fallback.is_none() && (ep.sort - target).abs() < 0.001 {
                    sort_fallback = Some(ep);
                }
            }

            if page_len < EPISODE_PAGE_LIMIT || (resp.total > 0 && collected >= resp.total) {
                break;
            }
        }

        Ok(sort_fallback)
    }

    async fn direct_id_search(
        &self,
        query: &MetadataSearchQuery,
    ) -> ProviderResult<Option<Vec<MetadataSearchResult>>> {
        let Some(bangumi_id) = query
            .provider_ids
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("bangumi"))
            .map(|(_, v)| v.trim())
            .filter(|v| !v.is_empty())
        else {
            return Ok(None);
        };
        let media_type = query.media_type.unwrap_or(MediaType::Series);
        if !self.supports(media_type) {
            return Ok(None);
        }
        match self
            .get_metadata(bangumi_id, media_type, query.language.as_deref())
            .await
        {
            Ok(meta) => {
                let external_id = meta
                    .provider_ids
                    .get("Bangumi")
                    .cloned()
                    .unwrap_or_else(|| bangumi_id.to_string());
                Ok(Some(vec![MetadataSearchResult {
                    provider_name: self.name().into(),
                    external_id,
                    name: meta.title.unwrap_or_default(),
                    original_name: meta.original_title,
                    alternate_names: Vec::new(),
                    year: meta.year,
                    premiere_date: meta.premiere_date,
                    overview: meta.overview,
                    image_url: meta.primary_image_url,
                    provider_ids: meta.provider_ids,
                }]))
            }
            Err(MetadataError::NotFound(_)) if !query.name.trim().is_empty() => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn fetch_related_subjects(
        &self,
        subject_id: &str,
    ) -> ProviderResult<Vec<BangumiRelatedSubject>> {
        let path = format!("/v0/subjects/{subject_id}/subjects");
        match self.get_cached(&path).await {
            Ok(items) => Ok(items),
            Err(MetadataError::NotFound(_)) => Ok(Vec::new()),
            Err(error) => Err(error),
        }
    }

    async fn resolve_season_subject_id(
        &self,
        series_subject_id: &str,
        season_num: i32,
    ) -> ProviderResult<String> {
        let missing = || {
            MetadataError::NotFound(format!(
                "Bangumi sequel not found for subject {series_subject_id} season {season_num}"
            ))
        };
        if !(0..=MAX_SEQUEL_SEASON).contains(&season_num) {
            return Err(missing());
        }
        if season_num <= 1 {
            return Ok(series_subject_id.to_string());
        }

        let mut current = series_subject_id.to_string();
        let mut visited = HashSet::from([current.clone()]);
        for _ in 1..season_num {
            let relations = self.fetch_related_subjects(&current).await?;
            let Some(next_id) = pick_sequel(&relations, &visited) else {
                return Err(missing());
            };
            visited.insert(next_id.clone());
            current = next_id;
        }
        Ok(current)
    }

    async fn subject_metadata(&self, external_id: &str) -> ProviderResult<MetadataResult> {
        let subject_id = validate_numeric_external_id(external_id, "Bangumi")?;
        let subject: BangumiSubject = self
            .get_cached(&format!("/v0/subjects/{subject_id}"))
            .await?;
        let characters: Vec<BangumiCharacter> = self
            .get_optional_list(&format!("/v0/subjects/{subject_id}/characters"))
            .await?;
        let persons: Vec<BangumiPerson> = self
            .get_optional_list(&format!("/v0/subjects/{subject_id}/persons"))
            .await?;

        Ok(build_subject_metadata(
            subject_id, subject, characters, persons,
        ))
    }

    async fn season_metadata(&self, external_id: &str) -> ProviderResult<MetadataResult> {
        if !external_id.contains(':') {
            let subject_id = validate_numeric_external_id(external_id, "Bangumi")?;
            let subject: BangumiSubject = self
                .get_cached(&format!("/v0/subjects/{subject_id}"))
                .await?;
            return Ok(build_season_metadata(subject_id, None, None, subject));
        }

        let (series_id, season_num) = parse_season_external_id(external_id)?;
        let target_id = self
            .resolve_season_subject_id(series_id, season_num)
            .await?;
        let subject: BangumiSubject = self
            .get_cached(&format!("/v0/subjects/{target_id}"))
            .await?;
        Ok(build_season_metadata(
            &target_id,
            Some(series_id),
            Some(season_num),
            subject,
        ))
    }

    async fn episode_metadata(&self, external_id: &str) -> ProviderResult<MetadataResult> {
        if !external_id.contains(':') {
            let ep_id = validate_numeric_external_id(external_id, "Bangumi")?;
            let ep: BangumiEpisode = self.get_cached(&format!("/v0/episodes/{ep_id}")).await?;
            // Bangumi's `/v0/episodes/{id}` endpoint reliably identifies specials
            // (`type == 1` -> Season 0), whereas main episodes (`type == 0`) can
            // belong to Season 2, 3, etc. Never fabricate `Some(1)`.
            let season = (ep.ep_type == 1).then_some(0);
            let episode = positive_episode_number(&ep);
            return Ok(build_episode_metadata(&ep, ep_id, None, season, episode));
        }

        let (series_id, season_num, episode_num) = parse_episode_external_id(external_id)?;
        let subject_id = self
            .resolve_season_subject_id(series_id, season_num)
            .await?;
        let ep_type = if season_num == 0 { 1 } else { 0 };
        let ep = self
            .find_subject_episode(&subject_id, ep_type, episode_num)
            .await?
            .ok_or_else(|| {
                MetadataError::NotFound(format!(
                    "Bangumi episode S{season_num:02}E{episode_num:02} not found for subject {subject_id}"
                ))
            })?;
        let ep_id = ep.id.to_string();
        Ok(build_episode_metadata(
            &ep,
            &ep_id,
            Some(series_id),
            Some(season_num),
            Some(episode_num),
        ))
    }
}

#[async_trait]
impl MetadataProvider for BangumiProvider {
    fn cancel_rx(&self) -> Option<&tokio::sync::watch::Receiver<bool>> {
        self.http.cancel_rx.as_ref()
    }

    fn name(&self) -> &str {
        "Bangumi"
    }

    fn priority(&self) -> u32 {
        4
    }

    fn supports(&self, media_type: MediaType) -> bool {
        matches!(
            media_type,
            MediaType::Movie | MediaType::Series | MediaType::Season | MediaType::Episode
        )
    }

    async fn search(
        &self,
        query: &MetadataSearchQuery,
    ) -> ProviderResult<Vec<MetadataSearchResult>> {
        if let Some(results) = self.direct_id_search(query).await? {
            return Ok(results);
        }
        let keyword = query.name.trim();
        if keyword.is_empty() {
            return Ok(Vec::new());
        }
        let resp = self.post_search(keyword, query.include_adult).await?;
        let mut ranked: Vec<(i32, u8, MetadataSearchResult)> = resp
            .data
            .into_iter()
            .filter(|item| item.id > 0)
            .map(|item| {
                let p_rank = search_platform_bonus(query.media_type, item.platform.as_deref());
                let result = search_item_to_result(item, self.name());
                let score = score_search_result(query, &result);
                (score, p_rank, result)
            })
            .collect();

        ranked.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| right.1.cmp(&left.1)));
        Ok(ranked.into_iter().map(|(_, _, result)| result).collect())
    }

    async fn get_metadata(
        &self,
        external_id: &str,
        media_type: MediaType,
        _language: Option<&str>,
    ) -> ProviderResult<MetadataResult> {
        match media_type {
            MediaType::Movie | MediaType::Series => self.subject_metadata(external_id).await,
            MediaType::Season => self.season_metadata(external_id).await,
            MediaType::Episode => self.episode_metadata(external_id).await,
            MediaType::Person => Err(MetadataError::ValidationError(
                "Bangumi does not support direct person metadata lookup".into(),
            )),
        }
    }

    async fn get_images(
        &self,
        external_id: &str,
        media_type: MediaType,
    ) -> ProviderResult<Vec<RemoteImageResult>> {
        let target_id = match media_type {
            MediaType::Movie | MediaType::Series => {
                validate_numeric_external_id(external_id, "Bangumi")?.to_string()
            }
            MediaType::Season => {
                if external_id.contains(':') {
                    let (series_id, season_num) = parse_season_external_id(external_id)?;
                    self.resolve_season_subject_id(series_id, season_num)
                        .await?
                } else {
                    validate_numeric_external_id(external_id, "Bangumi")?.to_string()
                }
            }
            MediaType::Episode | MediaType::Person => return Ok(Vec::new()),
        };

        let subject: BangumiSubject = self
            .get_cached(&format!("/v0/subjects/{target_id}"))
            .await?;
        let Some(images) = subject.images else {
            return Ok(Vec::new());
        };
        let Some(url) = images.best_poster() else {
            return Ok(Vec::new());
        };
        Ok(vec![RemoteImageResult {
            url,
            thumbnail_url: images.best_thumb(),
            image_type: "Primary".into(),
            width: None,
            height: None,
            language: None,
            provider_name: self.name().into(),
            rating: None,
            vote_count: None,
        }])
    }

    async fn get_episode_catalog(
        &self,
        external_id: &str,
        _language: Option<&str>,
    ) -> ProviderResult<Vec<EpisodeCatalogEntry>> {
        let subject_id = validate_numeric_external_id(external_id, "Bangumi")?;
        let mut seen = HashSet::new();
        let mut entries = Vec::new();

        let sp_eps = self.fetch_subject_episodes_complete(subject_id, 1).await?;
        append_catalog_entries(&mut entries, &mut seen, 0, sp_eps)?;

        let mut current_id = subject_id.to_string();
        let mut visited = HashSet::from([current_id.clone()]);
        for season_num in 1..=MAX_CATALOG_SEASONS {
            // The caller replaces the entire persisted catalog. A failed or
            // truncated sequel fetch must never look like the end of the series.
            let main_eps = self.fetch_subject_episodes_complete(&current_id, 0).await?;
            append_catalog_entries(&mut entries, &mut seen, season_num, main_eps)?;
            let relations = self.fetch_related_subjects(&current_id).await?;
            let Some(next_id) = pick_sequel(&relations, &visited) else {
                break;
            };
            if season_num == MAX_CATALOG_SEASONS {
                return Err(MetadataError::BadGateway(format!(
                    "Incomplete Bangumi episode catalog for subject {subject_id}: sequel chain exceeded {MAX_CATALOG_SEASONS} seasons (next sequel {next_id})"
                )));
            }
            visited.insert(next_id.clone());
            current_id = next_id;
        }

        entries.sort_by_key(|entry| (entry.season_number, entry.episode_number));
        Ok(entries)
    }
}

fn search_platform_bonus(media_type: Option<MediaType>, platform: Option<&str>) -> u8 {
    let Some(platform) = non_empty_str(platform) else {
        return 0;
    };
    match media_type {
        Some(MediaType::Movie) => match platform {
            "剧场版" => 2,
            "OVA" => 1,
            _ => 0,
        },
        Some(MediaType::Series) => match platform {
            "TV" | "WEB" => 2,
            "OVA" => 1,
            _ => 0,
        },
        _ => 0,
    }
}

fn search_item_to_result(item: BangumiSearchItem, provider_name: &str) -> MetadataSearchResult {
    let mut alternate_names = Vec::new();
    push_unique_ci(&mut alternate_names, &item.name);
    push_unique_ci(&mut alternate_names, &item.name_cn);
    for alias in extract_infobox_values(&item.infobox, &["别名"], false) {
        push_unique_ci(&mut alternate_names, &alias);
    }

    let name = non_empty_str(Some(&item.name_cn))
        .or_else(|| non_empty_str(Some(&item.name)))
        .unwrap_or_default()
        .to_string();
    let original_name = non_empty(item.name);
    let premiere_date = item.date.and_then(non_empty);
    let year = provider_year(None, premiere_date.as_deref());
    let overview = non_empty(item.summary);
    let image_url = item.images.as_ref().and_then(BangumiImages::best_poster);
    let id = item.id.to_string();

    MetadataSearchResult {
        provider_name: provider_name.into(),
        external_id: id.clone(),
        name,
        original_name,
        alternate_names,
        year,
        premiere_date,
        overview,
        image_url,
        provider_ids: HashMap::from([("Bangumi".into(), id)]),
    }
}

fn build_subject_metadata(
    subject_id: &str,
    subject: BangumiSubject,
    characters: Vec<BangumiCharacter>,
    persons: Vec<BangumiPerson>,
) -> MetadataResult {
    let premiere_date = subject.date.and_then(non_empty);
    let year = provider_year(None, premiere_date.as_deref());
    let community_rating = subject
        .rating
        .and_then(|rating| rating.score)
        .filter(|score| score.is_finite() && *score > 0.0 && *score <= 10.0);
    let primary_image_url = subject.images.as_ref().and_then(BangumiImages::best_poster);
    let title = non_empty_str(Some(&subject.name_cn))
        .or_else(|| non_empty_str(Some(&subject.name)))
        .map(str::to_string);
    let original_title = non_empty(subject.name);
    let overview = non_empty(subject.summary);

    let studios = extract_studios(&persons, &subject.infobox);
    let directors = extract_directors(&persons, &subject.infobox);
    let writers = extract_writers(&persons);
    let actors = extract_actors(characters);
    let (genres, tags) = extract_genres_and_tags(&subject.tags, &studios);

    MetadataResult {
        title,
        original_title,
        overview,
        year,
        premiere_date,
        community_rating,
        genres,
        tags,
        studios,
        directors,
        writers,
        actors,
        primary_image_url,
        provider_ids: HashMap::from([("Bangumi".into(), subject_id.to_string())]),
        ..Default::default()
    }
}

fn build_season_metadata(
    target_id: &str,
    series_id: Option<&str>,
    season_num: Option<i32>,
    subject: BangumiSubject,
) -> MetadataResult {
    let premiere_date = subject.date.and_then(non_empty);
    let year = provider_year(None, premiere_date.as_deref());
    let community_rating = subject
        .rating
        .and_then(|rating| rating.score)
        .filter(|score| score.is_finite() && *score > 0.0 && *score <= 10.0);
    let primary_image_url = subject.images.as_ref().and_then(BangumiImages::best_poster);

    let (title, original_title, overview) = if season_num == Some(0) {
        (Some("特别篇".into()), None, None)
    } else {
        let title = non_empty_str(Some(&subject.name_cn))
            .or_else(|| non_empty_str(Some(&subject.name)))
            .map(str::to_string);
        (title, non_empty(subject.name), non_empty(subject.summary))
    };

    let mut provider_ids = HashMap::from([("Bangumi".into(), target_id.to_string())]);
    if let Some(series_id) = series_id {
        provider_ids.insert("BangumiSeries".into(), series_id.to_string());
    }

    MetadataResult {
        title,
        original_title,
        overview,
        year,
        premiere_date,
        community_rating,
        primary_image_url,
        season_number: season_num,
        provider_ids,
        ..Default::default()
    }
}

fn build_episode_metadata(
    ep: &BangumiEpisode,
    ep_id: &str,
    series_id: Option<&str>,
    season_num: Option<i32>,
    episode_num: Option<i32>,
) -> MetadataResult {
    let title = non_empty_str(Some(&ep.name_cn))
        .or_else(|| non_empty_str(Some(&ep.name)))
        .map(str::to_string);
    let original_title = non_empty_str(Some(&ep.name)).map(str::to_string);
    let overview = non_empty_str(Some(&ep.desc)).map(str::to_string);
    let premiere_date = non_empty_str(Some(&ep.airdate)).map(str::to_string);
    let year = provider_year(None, premiere_date.as_deref());
    let runtime_minutes = parse_duration_minutes(&ep.duration).or_else(|| {
        ep.duration_seconds
            .filter(|secs| *secs > 0)
            .and_then(|secs| i32::try_from((secs + 30) / 60).ok())
            .filter(|mins| *mins > 0)
    });

    let mut provider_ids = HashMap::from([("Bangumi".into(), ep_id.to_string())]);
    if let Some(series_id) = series_id {
        provider_ids.insert("BangumiSeries".into(), series_id.to_string());
    }

    MetadataResult {
        title,
        original_title,
        overview,
        year,
        premiere_date,
        runtime_minutes,
        season_number: season_num,
        episode_number: episode_num,
        provider_ids,
        ..Default::default()
    }
}

fn extract_infobox_values(
    infobox: &[BangumiInfoboxItem],
    keys: &[&str],
    split_delimiters: bool,
) -> Vec<String> {
    let mut out = Vec::new();
    for item in infobox {
        if !keys.iter().any(|k| *k == item.key.trim()) {
            continue;
        }
        match &item.value {
            serde_json::Value::String(text) if split_delimiters => {
                for part in text.split(['、', '，', ',']) {
                    for sub in part.split(" / ") {
                        push_unique_ci(&mut out, sub);
                    }
                }
            }
            serde_json::Value::String(text) => push_unique_ci(&mut out, text),
            serde_json::Value::Array(arr) => {
                for entry in arr {
                    let candidate = entry
                        .as_str()
                        .or_else(|| entry.get("v").and_then(serde_json::Value::as_str));
                    if let Some(value) = candidate {
                        push_unique_ci(&mut out, value);
                    }
                }
            }
            _ => {}
        }
    }
    out
}

fn extract_studios(persons: &[BangumiPerson], infobox: &[BangumiInfoboxItem]) -> Vec<String> {
    let mut studios = Vec::new();
    for person in persons {
        if matches!(person.relation.trim(), "动画制作" | "制作") {
            push_unique_ci(&mut studios, &person.name);
        }
    }
    if studios.is_empty() {
        for studio in extract_infobox_values(infobox, &["动画制作", "制作"], true) {
            push_unique_ci(&mut studios, &studio);
        }
    }
    studios
}

fn person_from_bangumi(person: &BangumiPerson) -> PersonInfo {
    let mut provider_ids = HashMap::new();
    if person.id > 0 {
        provider_ids.insert("Bangumi".into(), person.id.to_string());
    }
    PersonInfo {
        name: person.name.trim().to_string(),
        role: non_empty_str(Some(&person.relation)).map(str::to_string),
        order: None,
        image_url: person
            .images
            .as_ref()
            .and_then(BangumiImages::best_person_image),
        provider_ids,
    }
}

fn push_unique_person(out: &mut Vec<PersonInfo>, seen: &mut HashSet<String>, person: PersonInfo) {
    if person.name.is_empty() {
        return;
    }
    let key = person
        .provider_ids
        .get("Bangumi")
        .map(|id| format!("id:{id}"))
        .unwrap_or_else(|| format!("name:{}", person.name.to_ascii_lowercase()));
    if seen.insert(key) {
        out.push(person);
    }
}

fn extract_directors(persons: &[BangumiPerson], infobox: &[BangumiInfoboxItem]) -> Vec<PersonInfo> {
    let mut directors = Vec::new();
    let mut seen = HashSet::new();
    for person in persons {
        if matches!(
            person.relation.trim(),
            "导演" | "监督" | "总导演" | "总监督"
        ) {
            push_unique_person(&mut directors, &mut seen, person_from_bangumi(person));
        }
    }
    if directors.is_empty() {
        for name in extract_infobox_values(infobox, &["导演", "监督", "总导演", "总监督"], true)
        {
            push_unique_person(
                &mut directors,
                &mut seen,
                PersonInfo {
                    name,
                    role: Some("导演".into()),
                    ..Default::default()
                },
            );
        }
    }
    directors
}

fn extract_writers(persons: &[BangumiPerson]) -> Vec<PersonInfo> {
    let mut writers = Vec::new();
    let mut seen = HashSet::new();
    for person in persons {
        if matches!(person.relation.trim(), "系列构成" | "脚本" | "原作") {
            push_unique_person(&mut writers, &mut seen, person_from_bangumi(person));
        }
    }
    writers
}

fn extract_actors(characters: Vec<BangumiCharacter>) -> Vec<PersonInfo> {
    let mut actors = Vec::new();
    let mut seen = HashSet::new();
    for character in characters {
        let role = non_empty(character.name);
        for actor in character.actors {
            if actors.len() >= MAX_ACTORS {
                return actors;
            }
            let Some(name) = non_empty(actor.name) else {
                continue;
            };
            let dedup_key = if actor.id > 0 {
                format!("id:{}", actor.id)
            } else {
                format!("name:{}", name.to_ascii_lowercase())
            };
            if !seen.insert(dedup_key) {
                continue;
            }
            let mut provider_ids = HashMap::new();
            if actor.id > 0 {
                provider_ids.insert("Bangumi".into(), actor.id.to_string());
            }
            let order = i32::try_from(actors.len()).ok();
            actors.push(PersonInfo {
                name,
                role: role.clone(),
                order,
                image_url: actor
                    .images
                    .as_ref()
                    .and_then(BangumiImages::best_person_image),
                provider_ids,
            });
        }
    }
    actors
}

fn is_year_or_date_tag(tag: &str) -> bool {
    tag.bytes().all(|b| b.is_ascii_digit())
        || (tag.len() >= 4 && tag.as_bytes()[..4].iter().all(u8::is_ascii_digit))
        || tag
            .strip_suffix('月')
            .is_some_and(|prefix| !prefix.is_empty() && prefix.bytes().all(|b| b.is_ascii_digit()))
}

fn is_meaningful_genre(tag: &str, studios: &[String]) -> bool {
    let trimmed = tag.trim();
    if trimmed.is_empty() || trimmed.chars().count() > 16 || is_year_or_date_tag(trimmed) {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    if IGNORED_GENRE_TAGS.contains(&lower.as_str()) {
        return false;
    }
    !studios
        .iter()
        .any(|studio| studio.eq_ignore_ascii_case(trimmed))
}

fn extract_genres_and_tags(
    raw_tags: &[BangumiTag],
    studios: &[String],
) -> (Vec<String>, Vec<String>) {
    let mut sorted = raw_tags.to_vec();
    sorted.sort_by_key(|left| std::cmp::Reverse(left.count));

    let mut genres = Vec::new();
    let mut tags = Vec::new();
    for tag in &sorted {
        let name = tag.name.trim();
        if name.is_empty() {
            continue;
        }
        if tags.len() < MAX_TAGS {
            push_unique_ci(&mut tags, name);
        }
        if genres.len() < MAX_GENRES && is_meaningful_genre(name, studios) {
            push_unique_ci(&mut genres, name);
        }
    }
    if genres.is_empty() {
        genres.push("动画".into());
    }
    (genres, tags)
}

fn sequel_platform_rank(rel: &BangumiRelatedSubject) -> u8 {
    if let Some(platform) = non_empty_str(rel.platform.as_deref()) {
        return match platform {
            "TV" | "WEB" => 0,
            "OVA" => 2,
            "剧场版" => 3,
            _ => 1,
        };
    }
    let combined = format!("{} {}", rel.name, rel.name_cn);
    if combined.contains("剧场版")
        || combined.contains("劇場版")
        || combined.to_ascii_lowercase().contains("movie")
    {
        3
    } else if combined.to_ascii_uppercase().contains("OVA")
        || combined.to_ascii_uppercase().contains("OAD")
    {
        2
    } else {
        1
    }
}

fn pick_sequel(relations: &[BangumiRelatedSubject], visited: &HashSet<String>) -> Option<String> {
    relations
        .iter()
        .filter(|rel| {
            rel.subject_type == 2
                && rel.relation.trim() == "续集"
                && rel.id > 0
                && !visited.contains(&rel.id.to_string())
        })
        .min_by_key(|rel| (sequel_platform_rank(rel), rel.id))
        .map(|rel| rel.id.to_string())
}

fn parse_non_negative_int(raw: &str, label: &str) -> ProviderResult<i32> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return Err(MetadataError::ValidationError(format!(
            "Invalid Bangumi {label}"
        )));
    }
    trimmed
        .parse::<i32>()
        .map_err(|_| MetadataError::ValidationError(format!("Invalid Bangumi {label}")))
}

fn parse_season_external_id(external_id: &str) -> ProviderResult<(&str, i32)> {
    let parts: Vec<&str> = external_id.split(':').map(str::trim).collect();
    if parts.len() != 2 {
        return Err(MetadataError::ValidationError(
            "Bangumi season id must be subject_id:season_number".into(),
        ));
    }
    let series_id = validate_numeric_external_id(parts[0], "Bangumi")?;
    let season = parse_non_negative_int(parts[1], "season number")?;
    Ok((series_id, season))
}

fn parse_episode_external_id(external_id: &str) -> ProviderResult<(&str, i32, i32)> {
    let parts: Vec<&str> = external_id.split(':').map(str::trim).collect();
    if parts.len() != 3 {
        return Err(MetadataError::ValidationError(
            "Bangumi episode id must be subject_id:season_number:episode_number".into(),
        ));
    }
    let series_id = validate_numeric_external_id(parts[0], "Bangumi")?;
    let season = parse_non_negative_int(parts[1], "season number")?;
    let episode = parse_non_negative_int(parts[2], "episode number")?;
    if episode <= 0 {
        return Err(MetadataError::ValidationError(
            "Invalid Bangumi episode number".into(),
        ));
    }
    Ok((series_id, season, episode))
}

enum BangumiEpisodeNumber {
    Integer(i32),
    Fractional,
    Malformed,
}

fn classify_episode_number(ep: &BangumiEpisode) -> BangumiEpisodeNumber {
    let candidate = match ep.ep {
        Some(v) if !v.is_finite() || !(0.0..=f64::from(i32::MAX)).contains(&v) => {
            return BangumiEpisodeNumber::Malformed;
        }
        Some(v) if v > 0.0 => v,
        _ => ep.sort,
    };
    if !candidate.is_finite() || candidate <= 0.0 || candidate > f64::from(i32::MAX) {
        return BangumiEpisodeNumber::Malformed;
    }
    if candidate >= 1.0 && candidate.fract().abs() < 0.001 {
        BangumiEpisodeNumber::Integer(candidate.round() as i32)
    } else {
        BangumiEpisodeNumber::Fractional
    }
}

fn positive_episode_number(ep: &BangumiEpisode) -> Option<i32> {
    match classify_episode_number(ep) {
        BangumiEpisodeNumber::Integer(n) => Some(n),
        BangumiEpisodeNumber::Fractional | BangumiEpisodeNumber::Malformed => None,
    }
}

fn append_catalog_entries(
    entries: &mut Vec<EpisodeCatalogEntry>,
    seen: &mut HashSet<(i32, i32)>,
    season_number: i32,
    episodes: Vec<BangumiEpisode>,
) -> ProviderResult<()> {
    for ep in episodes {
        let episode_number = match classify_episode_number(&ep) {
            BangumiEpisodeNumber::Integer(n) => n,
            // Bangumi legitimately uses fractional numbers (e.g. 0.5 / 1.5 / 12.5)
            // for recaps/PVs that do not map to integer episode slots.
            BangumiEpisodeNumber::Fractional => continue,
            BangumiEpisodeNumber::Malformed => {
                return Err(MetadataError::BadGateway(format!(
                    "Malformed Bangumi episode coordinate in season {season_number}: ep={:?}, sort={}",
                    ep.ep, ep.sort
                )));
            }
        };
        if !seen.insert((season_number, episode_number)) {
            return Err(MetadataError::BadGateway(format!(
                "Duplicate Bangumi episode coordinate in season {season_number}: episode {episode_number}"
            )));
        }
        let premiere_date = non_empty(ep.airdate);
        let production_year = provider_year(None, premiere_date.as_deref());
        let name = non_empty_str(Some(&ep.name_cn))
            .or_else(|| non_empty_str(Some(&ep.name)))
            .map(str::to_string);
        entries.push(EpisodeCatalogEntry {
            season_number,
            episode_number,
            name,
            overview: non_empty(ep.desc),
            premiere_date,
            production_year,
        });
    }
    Ok(())
}

fn parse_duration_minutes(raw: &str) -> Option<i32> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.contains(':') {
        let parts: Vec<i32> = trimmed
            .split(':')
            .map(|part| part.trim().parse::<i32>().ok())
            .collect::<Option<_>>()?;
        let minutes = match parts.as_slice() {
            [hours, mins, _secs] => hours.checked_mul(60)?.checked_add(*mins)?,
            [mins, _secs] => *mins,
            _ => return None,
        };
        return (minutes > 0).then_some(minutes);
    }
    let lower = trimmed.to_ascii_lowercase();
    let numeric = lower
        .strip_suffix("mins")
        .or_else(|| lower.strip_suffix("min"))
        .or_else(|| lower.strip_suffix('m'))
        .or_else(|| lower.strip_suffix("分钟"))
        .or_else(|| lower.strip_suffix('分'))
        .unwrap_or(&lower)
        .trim();
    numeric.parse::<i32>().ok().filter(|minutes| *minutes > 0)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;

    use super::*;
    use crate::provider::MIN_AUTO_MATCH_SCORE;

    #[derive(Debug, Clone)]
    struct RecordedRequest {
        method: String,
        target: String,
        headers: HashMap<String, String>,
        body: String,
    }

    type RouteHandler = Arc<dyn Fn(&RecordedRequest) -> (u16, String) + Send + Sync>;

    struct MockBangumiServer {
        base_url: String,
        recorded: Arc<Mutex<Vec<RecordedRequest>>>,
        handle: JoinHandle<()>,
    }

    impl Drop for MockBangumiServer {
        fn drop(&mut self) {
            self.handle.abort();
        }
    }

    impl MockBangumiServer {
        async fn start(
            handler: impl Fn(&RecordedRequest) -> (u16, String) + Send + Sync + 'static,
        ) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base_url = format!("http://{}", listener.local_addr().unwrap());
            let recorded = Arc::new(Mutex::new(Vec::new()));
            let recorded_clone = Arc::clone(&recorded);
            let handler: RouteHandler = Arc::new(handler);

            let handle = tokio::spawn(async move {
                while let Ok((mut socket, _)) = listener.accept().await {
                    let recorded = Arc::clone(&recorded_clone);
                    let handler = Arc::clone(&handler);
                    tokio::spawn(async move {
                        if let Some(req) = read_http_request(&mut socket).await {
                            let (status, body) = handler(&req);
                            recorded.lock().unwrap().push(req);
                            let response = format!(
                                "HTTP/1.1 {status} Status\r\nConnection: close\r\n\
                                 Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                                body.len()
                            );
                            let _ = socket.write_all(response.as_bytes()).await;
                        }
                    });
                }
            });

            Self {
                base_url,
                recorded,
                handle,
            }
        }

        fn requests(&self) -> Vec<RecordedRequest> {
            self.recorded.lock().unwrap().clone()
        }
    }

    async fn read_http_request(socket: &mut TcpStream) -> Option<RecordedRequest> {
        let mut reader = BufReader::new(socket);
        let mut request_line = String::new();
        if reader.read_line(&mut request_line).await.ok()? == 0 {
            return None;
        }
        let mut parts = request_line.split_whitespace();
        let method = parts.next()?.to_string();
        let target = parts.next()?.to_string();

        let mut headers = HashMap::new();
        let mut content_length = 0usize;
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).await.ok()? == 0 {
                break;
            }
            if line == "\r\n" || line == "\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                let lower = name.trim().to_ascii_lowercase();
                let val = value.trim().to_string();
                if lower == "content-length" {
                    content_length = val.parse().unwrap_or(0);
                }
                headers.insert(lower, val);
            }
        }
        let mut body_bytes = vec![0u8; content_length];
        if content_length > 0 {
            reader.read_exact(&mut body_bytes).await.ok()?;
        }
        let body = String::from_utf8_lossy(&body_bytes).into_owned();
        Some(RecordedRequest {
            method,
            target,
            headers,
            body,
        })
    }

    #[test]
    fn parses_bangumi_episode_durations() {
        assert_eq!(parse_duration_minutes("24m"), Some(24));
        assert_eq!(parse_duration_minutes("24min"), Some(24));
        assert_eq!(parse_duration_minutes("24分"), Some(24));
        assert_eq!(parse_duration_minutes("24分钟"), Some(24));
        assert_eq!(parse_duration_minutes("00:24:00"), Some(24));
        assert_eq!(parse_duration_minutes("01:30:00"), Some(90));
        assert_eq!(parse_duration_minutes("24:00"), Some(24));
        assert_eq!(parse_duration_minutes("24"), Some(24));
        assert_eq!(parse_duration_minutes("00:00:00"), None);
        assert_eq!(parse_duration_minutes(""), None);
    }

    #[tokio::test]
    async fn search_sends_required_headers_optional_bearer_and_extracts_aliases()
    -> ProviderResult<()> {
        let server = MockBangumiServer::start(|req| {
            assert_eq!(req.method, "POST");
            assert_eq!(req.target, "/v0/search/subjects?limit=15&offset=0");
            (
                200,
                serde_json::json!({
                    "total": 2,
                    "data": [
                        {
                            "id": 400603,
                            "name": "葬送のフリーレン",
                            "name_cn": "葬送的芙莉莲",
                            "summary": "剧场总集篇",
                            "date": "2023-09-29",
                            "platform": "剧场版",
                            "images": { "large": "https://img.example/movie.jpg" }
                        },
                        {
                            "id": 400602,
                            "name": "葬送のフリーレン",
                            "name_cn": "葬送的芙莉莲",
                            "summary": "勇者一行打倒魔王之后的故事",
                            "date": "2023-09-29",
                            "platform": "TV",
                            "images": { "large": "https://img.example/tv.jpg" },
                            "infobox": [
                                {
                                    "key": "别名",
                                    "value": [
                                        { "k": "英文名", "v": "Frieren: Beyond Journey's End" },
                                        { "v": "Sousou no Frieren" }
                                    ]
                                }
                            ]
                        }
                    ]
                })
                .to_string(),
            )
        })
        .await;

        let anon = BangumiProvider::with_base_url(None, &server.base_url, 2);
        let series_query = MetadataSearchQuery {
            name: "葬送的芙莉莲".into(),
            year: Some(2023),
            media_type: Some(MediaType::Series),
            include_adult: false,
            ..Default::default()
        };
        let series_hits = anon.search(&series_query).await?;
        assert_eq!(series_hits.len(), 2);
        // TV platform sorts ahead of 剧场版 for Series on equal title/year score
        assert_eq!(series_hits[0].external_id, "400602");
        assert_eq!(series_hits[0].name, "葬送的芙莉莲");
        assert_eq!(
            series_hits[0].original_name.as_deref(),
            Some("葬送のフリーレン")
        );
        assert!(
            series_hits[0]
                .alternate_names
                .iter()
                .any(|a| a == "Frieren: Beyond Journey's End")
        );
        assert_eq!(series_hits[0].year, Some(2023));
        assert_eq!(
            series_hits[0].image_url.as_deref(),
            Some("https://img.example/tv.jpg")
        );
        assert_eq!(series_hits[0].provider_ids["Bangumi"], "400602");

        // Verify alias matching works for English query
        let en_query = MetadataSearchQuery {
            name: "Frieren: Beyond Journey's End".into(),
            year: Some(2023),
            media_type: Some(MediaType::Series),
            ..Default::default()
        };
        assert!(score_search_result(&en_query, &series_hits[0]) >= MIN_AUTO_MATCH_SCORE);

        // Movie query prefers 剧场版 while authenticated request sends Bearer token
        let authed =
            BangumiProvider::with_base_url(Some("bgm-secret-token".into()), &server.base_url, 2);
        let movie_query = MetadataSearchQuery {
            name: "葬送的芙莉莲".into(),
            year: Some(2023),
            media_type: Some(MediaType::Movie),
            include_adult: true,
            ..Default::default()
        };
        let movie_hits = authed.search(&movie_query).await?;
        assert_eq!(movie_hits[0].external_id, "400603");

        let requests = server.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].headers.get("user-agent").map(String::as_str),
            Some(BANGUMI_USER_AGENT)
        );
        assert_eq!(
            requests[0].headers.get("accept").map(String::as_str),
            Some("application/json")
        );
        assert!(!requests[0].headers.contains_key("authorization"));
        let body0: serde_json::Value = serde_json::from_str(&requests[0].body).unwrap();
        assert_eq!(body0["filter"]["type"], serde_json::json!([2]));
        assert_eq!(body0["filter"]["nsfw"], serde_json::json!(false));

        assert_eq!(
            requests[1].headers.get("authorization").map(String::as_str),
            Some("Bearer bgm-secret-token")
        );
        let body1: serde_json::Value = serde_json::from_str(&requests[1].body).unwrap();
        assert_eq!(body1["filter"]["type"], serde_json::json!([2]));
        assert!(
            body1["filter"]
                .as_object()
                .is_some_and(|filter| !filter.contains_key("nsfw")),
            "include_adult=true must omit filter.nsfw so both normal and R18 subjects are returned"
        );
        Ok(())
    }

    #[tokio::test]
    async fn subject_detail_maps_credits_studios_rating_genres_and_poster() -> ProviderResult<()> {
        let server = MockBangumiServer::start(|req| match req.target.as_str() {
            "/v0/subjects/400602" => (
                200,
                serde_json::json!({
                    "id": 400602,
                    "name": "葬送のフリーレン",
                    "name_cn": "葬送的芙莉莲",
                    "summary": "打倒魔王后的旅程。",
                    "date": "2023-09-29",
                    "images": {
                        "large": "https://img.example/large.jpg",
                        "medium": "https://img.example/medium.jpg"
                    },
                    "rating": { "score": 8.6 },
                    "tags": [
                        { "name": "2023年10月", "count": 5000 },
                        { "name": "TV", "count": 4800 },
                        { "name": "MADHOUSE", "count": 4500 },
                        { "name": "奇幻", "count": 4200 },
                        { "name": "治愈", "count": 3900 },
                        { "name": "冒险", "count": 3500 },
                        { "name": "日本", "count": 3000 }
                    ],
                    "infobox": []
                })
                .to_string(),
            ),
            "/v0/subjects/400602/characters" => (
                200,
                serde_json::json!([
                    {
                        "id": 109480,
                        "name": "フリーレン",
                        "actors": [
                            {
                                "id": 7575,
                                "name": "種﨑敦美",
                                "images": { "medium": "https://img.example/va1.jpg" }
                            }
                        ]
                    },
                    {
                        "id": 109481,
                        "name": "フェルン",
                        "actors": [
                            {
                                "id": 34470,
                                "name": "市ノ瀬加那",
                                "images": { "large": "https://img.example/va2.jpg" }
                            }
                        ]
                    }
                ])
                .to_string(),
            ),
            "/v0/subjects/400602/persons" => (
                200,
                serde_json::json!([
                    { "id": 6073, "name": "斎藤圭一郎", "relation": "导演" },
                    { "id": 1001, "name": "鈴木智尋", "relation": "系列构成" },
                    { "id": 603, "name": "MADHOUSE", "relation": "动画制作" }
                ])
                .to_string(),
            ),
            _ => (404, r#"{"title":"Not Found"}"#.into()),
        })
        .await;

        let provider = BangumiProvider::with_base_url(None, &server.base_url, 2);
        let detail = provider
            .get_metadata("400602", MediaType::Series, Some("zh-CN"))
            .await?;

        assert_eq!(detail.title.as_deref(), Some("葬送的芙莉莲"));
        assert_eq!(detail.original_title.as_deref(), Some("葬送のフリーレン"));
        assert_eq!(detail.overview.as_deref(), Some("打倒魔王后的旅程。"));
        assert_eq!(detail.premiere_date.as_deref(), Some("2023-09-29"));
        assert_eq!(detail.year, Some(2023));
        assert_eq!(detail.community_rating, Some(8.6));
        assert_eq!(detail.studios, vec!["MADHOUSE"]);
        assert_eq!(detail.genres, vec!["奇幻", "治愈", "冒险"]);
        assert!(detail.tags.contains(&"2023年10月".to_string()));
        assert_eq!(detail.directors.len(), 1);
        assert_eq!(detail.directors[0].name, "斎藤圭一郎");
        assert_eq!(detail.writers.len(), 1);
        assert_eq!(detail.writers[0].name, "鈴木智尋");
        assert_eq!(detail.actors.len(), 2);
        assert_eq!(detail.actors[0].name, "種﨑敦美");
        assert_eq!(detail.actors[0].role.as_deref(), Some("フリーレン"));
        assert_eq!(detail.actors[0].provider_ids["Bangumi"], "7575");
        assert_eq!(
            detail.actors[0].image_url.as_deref(),
            Some("https://img.example/va1.jpg")
        );
        assert_eq!(
            detail.primary_image_url.as_deref(),
            Some("https://img.example/large.jpg")
        );
        assert_eq!(detail.provider_ids["Bangumi"], "400602");

        // 404 maps to MetadataError::NotFound, bad ID maps to ValidationError
        assert!(matches!(
            provider
                .get_metadata("999999", MediaType::Series, None)
                .await,
            Err(MetadataError::NotFound(_))
        ));
        assert!(matches!(
            provider
                .get_metadata("../evil", MediaType::Movie, None)
                .await,
            Err(MetadataError::ValidationError(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn multi_season_sequel_chain_resolves_s2_and_rejects_missing_s3() -> ProviderResult<()> {
        let server = MockBangumiServer::start(|req| match req.target.as_str() {
            "/v0/subjects/400602" => (
                200,
                serde_json::json!({
                    "name": "葬送のフリーレン",
                    "name_cn": "葬送的芙莉莲",
                    "summary": "第一季简介",
                    "date": "2023-09-29",
                    "images": { "large": "https://img.example/s1.jpg" }
                })
                .to_string(),
            ),
            "/v0/subjects/400602/subjects" => (
                200,
                serde_json::json!([
                    { "id": 500002, "type": 2, "relation": "续集", "name": "劇場版", "platform": "剧场版" },
                    { "id": 500001, "type": 2, "relation": "续集", "name": "葬送のフリーレン 第2期", "platform": "TV" },
                    { "id": 500003, "type": 1, "relation": "书籍", "name": "原作漫画" }
                ])
                .to_string(),
            ),
            "/v0/subjects/500001" => (
                200,
                serde_json::json!({
                    "name": "葬送のフリーレン 第2期",
                    "name_cn": "葬送的芙莉莲 第二季",
                    "summary": "第二季简介",
                    "date": "2026-01-16",
                    "images": { "large": "https://img.example/s2.jpg", "medium": "https://img.example/s2m.jpg" }
                })
                .to_string(),
            ),
            // Cycle back to 400602 must not loop or match Season 3
            "/v0/subjects/500001/subjects" => (
                200,
                serde_json::json!([
                    { "id": 400602, "type": 2, "relation": "续集", "name": "循环测试", "platform": "TV" },
                    { "id": 400602, "type": 2, "relation": "前传", "name": "第一季", "platform": "TV" }
                ])
                .to_string(),
            ),
            _ => (404, r#"{}"#.into()),
        })
        .await;

        let provider = BangumiProvider::with_base_url(None, &server.base_url, 2);

        let s1 = provider
            .get_metadata("400602:1", MediaType::Season, None)
            .await?;
        assert_eq!(s1.title.as_deref(), Some("葬送的芙莉莲"));
        assert_eq!(s1.season_number, Some(1));
        assert_eq!(s1.provider_ids["Bangumi"], "400602");
        assert_eq!(s1.provider_ids["BangumiSeries"], "400602");

        let s0 = provider
            .get_metadata("400602:0", MediaType::Season, None)
            .await?;
        assert_eq!(s0.title.as_deref(), Some("特别篇"));
        assert_eq!(s0.season_number, Some(0));
        assert_eq!(s0.provider_ids["Bangumi"], "400602");
        assert_eq!(s0.provider_ids["BangumiSeries"], "400602");

        let s2 = provider
            .get_metadata("400602:2", MediaType::Season, None)
            .await?;
        assert_eq!(s2.title.as_deref(), Some("葬送的芙莉莲 第二季"));
        assert_eq!(s2.season_number, Some(2));
        assert_eq!(s2.provider_ids["Bangumi"], "500001");
        assert_eq!(s2.provider_ids["BangumiSeries"], "400602");

        // Season 3 must return NotFound rather than inheriting Season 1!
        let s3 = provider
            .get_metadata("400602:3", MediaType::Season, None)
            .await;
        assert!(matches!(s3, Err(MetadataError::NotFound(_))));

        // Season 2 poster resolves sequel artwork; Season 3 poster returns NotFound
        let s2_imgs = provider.get_images("400602:2", MediaType::Season).await?;
        assert_eq!(s2_imgs.len(), 1);
        assert_eq!(s2_imgs[0].url, "https://img.example/s2.jpg");
        assert_eq!(
            s2_imgs[0].thumbnail_url.as_deref(),
            Some("https://img.example/s2m.jpg")
        );
        assert_eq!(s2_imgs[0].image_type, "Primary");
        assert_eq!(s2_imgs[0].provider_name, "Bangumi");
        assert!(matches!(
            provider.get_images("400602:3", MediaType::Season).await,
            Err(MetadataError::NotFound(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn episodes_match_sequel_sp_direct_id_and_catalog() -> ProviderResult<()> {
        let server = MockBangumiServer::start(|req| match req.target.as_str() {
            "/v0/subjects/400602/subjects" => (
                200,
                serde_json::json!([
                    { "id": 500001, "type": 2, "relation": "续集", "name": "S2", "platform": "TV" }
                ])
                .to_string(),
            ),
            "/v0/episodes?subject_id=500001&type=0&limit=100&offset=0" => (
                200,
                serde_json::json!({
                    "total": 1,
                    "data": [
                        {
                            "id": 900203,
                            "type": 0,
                            "name": "北方の旅",
                            "name_cn": "北方之旅",
                            "sort": 31.0,
                            "ep": 3.0,
                            "airdate": "2026-01-30",
                            "duration": "24m",
                            "desc": "第二季第三话简介"
                        }
                    ]
                })
                .to_string(),
            ),
            "/v0/episodes?subject_id=400602&type=0&limit=100&offset=0" => (
                200,
                serde_json::json!({
                    "total": 3,
                    "data": [
                        { "id": 900101, "type": 0, "name": "冒険の終わり", "name_cn": "冒险的终点", "sort": 1.0, "ep": 1.0, "airdate": "2023-09-29", "duration": "00:24:00", "desc": "第一话" },
                        { "id": 900102, "type": 0, "name": "Recap", "name_cn": "总集篇", "sort": 1.5, "ep": 1.5, "airdate": "2023-10-06", "duration": "24m", "desc": "" },
                        { "id": 900103, "type": 0, "name": "Preview", "name_cn": "预告", "sort": 2.0, "ep": 0.5, "airdate": "2023-09-29", "duration": "24m", "desc": "" }
                    ]
                })
                .to_string(),
            ),
            "/v0/episodes?subject_id=400602&type=1&limit=100&offset=0" => (
                200,
                serde_json::json!({
                    "total": 1,
                    "data": [
                        {
                            "id": 900001,
                            "type": 1,
                            "name": "まるまる魔法",
                            "name_cn": "圆滚滚魔法",
                            "sort": 1.0,
                            "ep": 1.0,
                            "airdate": "2023-10-11",
                            "duration": "00:24:00",
                            "desc": "迷你剧场 SP1"
                        }
                    ]
                })
                .to_string(),
            ),
            "/v0/episodes/900001" => (
                200,
                serde_json::json!({
                    "id": 900001,
                    "type": 1,
                    "name": "まるまる魔法",
                    "name_cn": "圆滚滚魔法",
                    "sort": 1.0,
                    "ep": 1.0,
                    "airdate": "2023-10-11",
                    "duration": "24:00",
                    "desc": "迷你剧场 SP1"
                })
                .to_string(),
            ),
            _ => (404, r#"{}"#.into()),
        })
        .await;

        let provider = BangumiProvider::with_base_url(None, &server.base_url, 2);

        // Season 2 Episode 3 resolves sequel 500001 and matches ep=3 (even when sort=31)
        let s2e3 = provider
            .get_metadata("400602:2:3", MediaType::Episode, None)
            .await?;
        assert_eq!(s2e3.title.as_deref(), Some("北方之旅"));
        assert_eq!(s2e3.original_title.as_deref(), Some("北方の旅"));
        assert_eq!(s2e3.overview.as_deref(), Some("第二季第三话简介"));
        assert_eq!(s2e3.premiere_date.as_deref(), Some("2026-01-30"));
        assert_eq!(s2e3.year, Some(2026));
        assert_eq!(s2e3.runtime_minutes, Some(24));
        assert_eq!(s2e3.season_number, Some(2));
        assert_eq!(s2e3.episode_number, Some(3));
        assert_eq!(s2e3.provider_ids["Bangumi"], "900203");
        assert_eq!(s2e3.provider_ids["BangumiSeries"], "400602");

        // Season 0 Episode 1 uses type=1 (SP)
        let s0e1 = provider
            .get_metadata("400602:0:1", MediaType::Episode, None)
            .await?;
        assert_eq!(s0e1.title.as_deref(), Some("圆滚滚魔法"));
        assert_eq!(s0e1.runtime_minutes, Some(24));
        assert_eq!(s0e1.season_number, Some(0));
        assert_eq!(s0e1.episode_number, Some(1));
        assert_eq!(s0e1.provider_ids["Bangumi"], "900001");
        assert_eq!(s0e1.provider_ids["BangumiSeries"], "400602");

        // Direct numeric episode ID lookup (SP -> Some(0))
        let direct = provider
            .get_metadata("900001", MediaType::Episode, None)
            .await?;
        assert_eq!(direct.title.as_deref(), Some("圆滚滚魔法"));
        assert_eq!(direct.runtime_minutes, Some(24));
        assert_eq!(direct.season_number, Some(0));
        assert_eq!(direct.episode_number, Some(1));
        assert_eq!(direct.provider_ids["Bangumi"], "900001");

        // Episode images return empty (Bangumi has no episode stills)
        assert!(
            provider
                .get_images("400602:1:1", MediaType::Episode)
                .await?
                .is_empty()
        );

        // Catalog merges Season 0 (type=1), Season 1 (type=0), and sequel Season 2 (type=0)
        // while skipping fractional entries even when sort is an integer.
        let catalog = provider.get_episode_catalog("400602", None).await?;
        assert_eq!(catalog.len(), 3);
        assert_eq!(catalog[0].season_number, 0);
        assert_eq!(catalog[0].episode_number, 1);
        assert_eq!(catalog[0].name.as_deref(), Some("圆滚滚魔法"));
        assert_eq!(catalog[1].season_number, 1);
        assert_eq!(catalog[1].episode_number, 1);
        assert_eq!(catalog[1].name.as_deref(), Some("冒险的终点"));
        assert_eq!(catalog[2].season_number, 2);
        assert_eq!(catalog[2].episode_number, 3);
        assert_eq!(catalog[2].name.as_deref(), Some("北方之旅"));
        Ok(())
    }

    #[tokio::test]
    async fn episode_catalog_follows_sequel_chain_and_stops_on_cycles() -> ProviderResult<()> {
        let server = MockBangumiServer::start(|req| match req.target.as_str() {
            "/v0/episodes?subject_id=600001&type=1&limit=100&offset=0" => (
                200,
                serde_json::json!({
                    "total": 1,
                    "data": [
                        { "id": 610001, "type": 1, "name": "SP1", "name_cn": "特别篇1", "sort": 1.0, "ep": 1.0, "airdate": "2023-10-01" }
                    ]
                })
                .to_string(),
            ),
            "/v0/episodes?subject_id=600001&type=0&limit=100&offset=0" => (
                200,
                serde_json::json!({
                    "total": 1,
                    "data": [
                        { "id": 610101, "type": 0, "name": "S1E1", "name_cn": "第一季第一话", "sort": 1.0, "ep": 1.0, "airdate": "2023-10-08" }
                    ]
                })
                .to_string(),
            ),
            "/v0/subjects/600001/subjects" => (
                200,
                serde_json::json!([
                    { "id": 600002, "type": 2, "relation": "续集", "name": "Season 2", "platform": "TV" }
                ])
                .to_string(),
            ),
            "/v0/episodes?subject_id=600002&type=0&limit=100&offset=0" => (
                200,
                serde_json::json!({
                    "total": 1,
                    "data": [
                        { "id": 610201, "type": 0, "name": "S2E1", "name_cn": "第二季第一话", "sort": 13.0, "ep": 1.0, "airdate": "2025-01-05" }
                    ]
                })
                .to_string(),
            ),
            // Cycle back to 600001 must terminate gracefully without infinite loops.
            "/v0/subjects/600002/subjects" => (
                200,
                serde_json::json!([
                    { "id": 600001, "type": 2, "relation": "续集", "name": "Cycle", "platform": "TV" }
                ])
                .to_string(),
            ),
            _ => (404, r#"{}"#.into()),
        })
        .await;

        let provider = BangumiProvider::with_base_url(None, &server.base_url, 2);
        let catalog = provider.get_episode_catalog("600001", None).await?;
        assert_eq!(catalog.len(), 3);
        assert_eq!(
            catalog
                .iter()
                .map(|ep| (ep.season_number, ep.episode_number, ep.name.as_deref()))
                .collect::<Vec<_>>(),
            vec![
                (0, 1, Some("特别篇1")),
                (1, 1, Some("第一季第一话")),
                (2, 1, Some("第二季第一话")),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn sequel_outage_cannot_replace_catalog_with_one_season() {
        let server = MockBangumiServer::start(|req| match req.target.as_str() {
            "/v0/episodes?subject_id=620001&type=0&limit=100&offset=0" => (
                200,
                r#"{"total":1,"data":[{"id":620101,"type":0,"name":"S1E1","sort":1,"ep":1}]}"#
                    .into(),
            ),
            "/v0/subjects/620001/subjects" => (
                200,
                r#"[{"id":620002,"type":2,"relation":"续集","name":"Season 2","platform":"TV"}]"#
                    .into(),
            ),
            "/v0/episodes?subject_id=620002&type=0&limit=100&offset=0" => (503, "{}".into()),
            _ => (404, "{}".into()),
        })
        .await;
        let provider = BangumiProvider::with_base_url(None, &server.base_url, 2);
        let result = provider.get_episode_catalog("620001", None).await;
        assert!(matches!(result, Err(error) if error.is_retryable()));
    }

    #[tokio::test]
    async fn auth_scope_isolates_cached_subject_and_episode_responses() -> ProviderResult<()> {
        let server = MockBangumiServer::start(|req| {
            let is_authed = req
                .headers
                .get("authorization")
                .is_some_and(|val| val == "Bearer secret-pat");
            if !is_authed {
                return (404, r#"{"title":"Not Found"}"#.into());
            }
            match req.target.as_str() {
                "/v0/subjects/777001" => (
                    200,
                    serde_json::json!({
                        "name": "Private Subject",
                        "name_cn": "私密番剧",
                        "summary": "仅认证可见",
                        "date": "2024-04-01"
                    })
                    .to_string(),
                ),
                "/v0/subjects/777001/characters" | "/v0/subjects/777001/persons" => {
                    (200, "[]".into())
                }
                "/v0/episodes?subject_id=777001&type=0&limit=100&offset=0" => (
                    200,
                    serde_json::json!({
                        "total": 1,
                        "data": [
                            {
                                "id": 777101,
                                "type": 0,
                                "name": "Secret Ep 1",
                                "name_cn": "私密第一话",
                                "sort": 1.0,
                                "ep": 1.0,
                                "airdate": "2024-04-01"
                            }
                        ]
                    })
                    .to_string(),
                ),
                _ => (404, r#"{"title":"Not Found"}"#.into()),
            }
        })
        .await;

        let anon = BangumiProvider::with_base_url(None, &server.base_url, 2);
        let authed = BangumiProvider::with_base_url(Some("secret-pat".into()), &server.base_url, 2);

        // Unauthenticated 404 is cached under `meta=anon` and must NOT poison `meta=auth`.
        assert!(matches!(
            anon.get_metadata("777001", MediaType::Series, None).await,
            Err(MetadataError::NotFound(_))
        ));
        let detail = authed
            .get_metadata("777001", MediaType::Series, None)
            .await?;
        assert_eq!(detail.title.as_deref(), Some("私密番剧"));

        // Conversely, the cached authenticated 200 must NOT leak to anonymous lookups.
        assert!(matches!(
            anon.get_metadata("777001", MediaType::Series, None).await,
            Err(MetadataError::NotFound(_))
        ));

        // Same isolation holds for `get_episodes_page`.
        assert!(matches!(
            anon.get_metadata("777001:1:1", MediaType::Episode, None)
                .await,
            Err(MetadataError::NotFound(_))
        ));
        let ep = authed
            .get_metadata("777001:1:1", MediaType::Episode, None)
            .await?;
        assert_eq!(ep.title.as_deref(), Some("私密第一话"));
        assert!(matches!(
            anon.get_metadata("777001:1:1", MediaType::Episode, None)
                .await,
            Err(MetadataError::NotFound(_))
        ));
        let ep_cached = authed
            .get_metadata("777001:1:1", MediaType::Episode, None)
            .await?;
        assert_eq!(ep_cached.title.as_deref(), Some("私密第一话"));

        // Verify each scope made exactly one upstream request per endpoint and served repeats from cache.
        let requests = server.requests();
        assert_eq!(
            requests
                .iter()
                .filter(|req| req.target == "/v0/subjects/777001")
                .count(),
            2
        );
        assert_eq!(
            requests
                .iter()
                .filter(|req| req.target.starts_with("/v0/episodes"))
                .count(),
            2
        );
        Ok(())
    }

    #[tokio::test]
    async fn direct_numeric_episode_lookup_does_not_fabricate_season_one() -> ProviderResult<()> {
        let server = MockBangumiServer::start(|req| match req.target.as_str() {
            "/v0/episodes/910203" => (
                200,
                serde_json::json!({
                    "id": 910203,
                    "type": 0,
                    "name": "Episode 3",
                    "name_cn": "第二季第三话",
                    "sort": 31.0,
                    "ep": 3.0,
                    "airdate": "2026-01-30",
                    "duration": "24m"
                })
                .to_string(),
            ),
            "/v0/episodes/910001" => (
                200,
                serde_json::json!({
                    "id": 910001,
                    "type": 1,
                    "name": "Special 1",
                    "name_cn": "特别篇 1",
                    "sort": 1.0,
                    "ep": 1.0,
                    "airdate": "2026-02-01",
                    "duration": "12m"
                })
                .to_string(),
            ),
            _ => (404, r#"{}"#.into()),
        })
        .await;

        let provider = BangumiProvider::with_base_url(None, &server.base_url, 2);

        let main_ep = provider
            .get_metadata("910203", MediaType::Episode, None)
            .await?;
        assert_eq!(main_ep.season_number, None);
        assert_eq!(main_ep.episode_number, Some(3));
        assert_eq!(main_ep.provider_ids["Bangumi"], "910203");

        let special_ep = provider
            .get_metadata("910001", MediaType::Episode, None)
            .await?;
        assert_eq!(special_ep.season_number, Some(0));
        assert_eq!(special_ep.episode_number, Some(1));
        Ok(())
    }

    fn ep_page_json(total: usize, items: Vec<serde_json::Value>) -> (u16, String) {
        (
            200,
            serde_json::json!({ "total": total, "data": items }).to_string(),
        )
    }

    fn sequential_eps(id_base: i64, start: i64, end: i64, offset: i64) -> Vec<serde_json::Value> {
        (start..=end)
            .map(|i| {
                serde_json::json!({
                    "id": id_base + i,
                    "type": 0,
                    "name": format!("Ep {i}"),
                    "sort": (i + offset) as f64,
                    "ep": (i + offset) as f64
                })
            })
            .collect()
    }

    #[tokio::test]
    async fn episode_metadata_exits_early_on_exact_ep_and_prefers_ep_over_sort()
    -> ProviderResult<()> {
        let server = MockBangumiServer::start(|req| match req.target.as_str() {
            // Early exit test: page 0 contains exact ep=3; page 1 must never be requested.
            "/v0/episodes?subject_id=710001&type=0&limit=100&offset=0" => {
                ep_page_json(200, sequential_eps(710_000, 1, 100, 0))
            }
            "/v0/episodes?subject_id=710001&type=0&limit=100&offset=100" => (500, r#"{}"#.into()),
            // Priority test: page 0 only has a sort=3 match; page 1 has exact ep=3.
            "/v0/episodes?subject_id=710002&type=0&limit=100&offset=0" => {
                let mut data = vec![serde_json::json!({
                    "id": 710201, "type": 0, "name": "Sort Match Only", "sort": 3.0, "ep": 99.0
                })];
                data.extend(sequential_eps(710_200, 2, 100, 100));
                ep_page_json(101, data)
            }
            "/v0/episodes?subject_id=710002&type=0&limit=100&offset=100" => ep_page_json(
                101,
                vec![serde_json::json!({
                    "id": 710299, "type": 0, "name": "Exact Ep Match", "sort": 103.0, "ep": 3.0
                })],
            ),
            // Fallback test: no exact ep=3 on any page -> returns sort=3 match from page 0.
            "/v0/episodes?subject_id=710003&type=0&limit=100&offset=0" => {
                let mut data = vec![serde_json::json!({
                    "id": 710301, "type": 0, "name": "Sort Fallback", "sort": 3.0, "ep": 99.0
                })];
                data.extend(sequential_eps(710_300, 2, 100, 100));
                ep_page_json(101, data)
            }
            "/v0/episodes?subject_id=710003&type=0&limit=100&offset=100" => ep_page_json(
                101,
                vec![serde_json::json!({
                    "id": 710399, "type": 0, "name": "Episode 4", "sort": 4.0, "ep": 4.0
                })],
            ),
            _ => (404, r#"{}"#.into()),
        })
        .await;

        let provider = BangumiProvider::with_base_url(None, &server.base_url, 2);

        let early = provider
            .get_metadata("710001:1:3", MediaType::Episode, None)
            .await?;
        assert_eq!(early.provider_ids["Bangumi"], "710003");
        assert_eq!(
            server
                .requests()
                .iter()
                .filter(|r| r.target.contains("subject_id=710001"))
                .count(),
            1
        );

        let ep_wins = provider
            .get_metadata("710002:1:3", MediaType::Episode, None)
            .await?;
        assert_eq!(ep_wins.provider_ids["Bangumi"], "710299");
        assert_eq!(ep_wins.title.as_deref(), Some("Exact Ep Match"));

        let sort_fallback = provider
            .get_metadata("710003:1:3", MediaType::Episode, None)
            .await?;
        assert_eq!(sort_fallback.provider_ids["Bangumi"], "710301");
        assert_eq!(sort_fallback.title.as_deref(), Some("Sort Fallback"));
        Ok(())
    }

    #[tokio::test]
    async fn episode_catalog_rejects_short_pages_and_inconsistent_totals() {
        let server = MockBangumiServer::start(|req| match req.target.as_str() {
            // Short page: upstream claims total=150 but returns only 2 items on page 0.
            "/v0/episodes?subject_id=720001&type=0&limit=100&offset=0" => (
                200,
                serde_json::json!({
                    "total": 150,
                    "data": [
                        { "id": 1, "type": 0, "name": "E1", "sort": 1.0, "ep": 1.0 },
                        { "id": 2, "type": 0, "name": "E2", "sort": 2.0, "ep": 2.0 }
                    ]
                })
                .to_string(),
            ),
            // Mid-pagination total drift: page 0 says 200, page 1 says 205.
            "/v0/episodes?subject_id=720002&type=0&limit=100&offset=0" => {
                let data: Vec<_> = (1..=100)
                    .map(|i| {
                        serde_json::json!({
                            "id": i, "type": 0, "name": format!("E{i}"), "sort": i as f64, "ep": i as f64
                        })
                    })
                    .collect();
                (
                    200,
                    serde_json::json!({ "total": 200, "data": data }).to_string(),
                )
            }
            "/v0/episodes?subject_id=720002&type=0&limit=100&offset=100" => (
                200,
                serde_json::json!({ "total": 205, "data": [] }).to_string(),
            ),
            _ => (404, r#"{}"#.into()),
        })
        .await;

        let provider = BangumiProvider::with_base_url(None, &server.base_url, 2);
        assert!(matches!(
            provider.get_episode_catalog("720001", None).await,
            Err(MetadataError::BadGateway(_))
        ));
        assert!(matches!(
            provider.get_episode_catalog("720002", None).await,
            Err(MetadataError::BadGateway(_))
        ));
    }

    #[tokio::test]
    async fn episode_catalog_rejects_repeated_pages_missing_or_null_data_and_missing_total_but_allows_explicit_empty()
    -> ProviderResult<()> {
        let server = MockBangumiServer::start(|req| match req.target.as_str() {
            // Repeated page 2: page 0 returns episodes 1..=100 with total=200,
            // and page 1 erroneously repeats episodes 1..=100 with the same total.
            "/v0/episodes?subject_id=725001&type=0&limit=100&offset=0"
            | "/v0/episodes?subject_id=725001&type=0&limit=100&offset=100" => {
                ep_page_json(200, sequential_eps(725_000, 1, 100, 0))
            }
            // Missing `data` field completely.
            "/v0/episodes?subject_id=725002&type=0&limit=100&offset=0" => {
                (200, serde_json::json!({ "total": 0 }).to_string())
            }
            // Explicit `"data": null`.
            "/v0/episodes?subject_id=725003&type=0&limit=100&offset=0" => (
                200,
                serde_json::json!({ "total": 0, "data": null }).to_string(),
            ),
            // Missing `total` on an empty page (ambiguous completeness).
            "/v0/episodes?subject_id=725004&type=0&limit=100&offset=0" => {
                (200, serde_json::json!({ "data": [] }).to_string())
            }
            // Missing `total` on a non-empty page (ambiguous completeness).
            "/v0/episodes?subject_id=725005&type=0&limit=100&offset=0" => (
                200,
                serde_json::json!({ "data": sequential_eps(725_500, 1, 2, 0) }).to_string(),
            ),
            // Legitimate explicitly empty catalog: `"total": 0, "data": []`.
            "/v0/episodes?subject_id=725006&type=0&limit=100&offset=0"
            | "/v0/episodes?subject_id=725006&type=1&limit=100&offset=0" => {
                ep_page_json(0, Vec::new())
            }
            "/v0/subjects/725006/subjects" => (200, "[]".into()),
            "/v0/episodes?subject_id=725007&type=1&limit=100&offset=0" => {
                ep_page_json(101, sequential_eps(725_700, 1, 100, 0))
            }
            "/v0/episodes?subject_id=725007&type=1&limit=100&offset=100" => (404, "{}".into()),
            "/v0/episodes?subject_id=725007&type=0&limit=100&offset=0" => ep_page_json(0, vec![]),
            "/v0/subjects/725007/subjects" => (200, "[]".into()),
            _ => (404, r#"{}"#.into()),
        })
        .await;

        let provider = BangumiProvider::with_base_url(None, &server.base_url, 2);

        for bad_subject in ["725001", "725002", "725003", "725004", "725005", "725007"] {
            let result = provider.get_episode_catalog(bad_subject, None).await;
            assert!(
                matches!(result, Err(MetadataError::BadGateway(_))),
                "subject {bad_subject} must be rejected as BadGateway, got {result:?}"
            );
        }

        // Single-episode lookup also fails closed on missing/null `data`.
        for bad_subject in ["725002", "725003"] {
            let result = provider
                .get_metadata(&format!("{bad_subject}:1:1"), MediaType::Episode, None)
                .await;
            assert!(
                matches!(result, Err(MetadataError::BadGateway(_))),
                "episode lookup on {bad_subject} must reject missing/null data, got {result:?}"
            );
        }

        // Explicit empty catalog (`"data": [], "total": 0`) remains accepted.
        let empty = provider.get_episode_catalog("725006", None).await?;
        assert!(empty.is_empty());
        Ok(())
    }

    fn build_paged_episodes_response(offset: usize, total: usize) -> (u16, String) {
        let count = total.saturating_sub(offset).min(EPISODE_PAGE_LIMIT);
        let data: Vec<_> = (0..count)
            .map(|i| {
                let ep = offset + i + 1;
                serde_json::json!({
                    "id": ep as i64,
                    "type": 0,
                    "name": format!("Ep {ep}"),
                    "sort": ep as f64,
                    "ep": ep as f64
                })
            })
            .collect();
        (
            200,
            serde_json::json!({ "total": total, "data": data }).to_string(),
        )
    }

    fn parse_query_usize(target: &str, key: &str) -> Option<usize> {
        let query = target.split_once('?')?.1;
        query
            .split('&')
            .find_map(|pair| pair.split_once('=').filter(|(k, _)| *k == key))
            .and_then(|(_, v)| v.parse().ok())
    }

    #[tokio::test]
    async fn episode_catalog_supports_over_1000_episodes_and_rejects_page_cap_overflow()
    -> ProviderResult<()> {
        let server = MockBangumiServer::start(|req| {
            if req
                .target
                .starts_with("/v0/episodes?subject_id=730001&type=0&")
                && let Some(offset) = parse_query_usize(&req.target, "offset")
            {
                return build_paged_episodes_response(offset, 1200);
            }
            if req
                .target
                .starts_with("/v0/episodes?subject_id=730002&type=0&")
                && let Some(offset) = parse_query_usize(&req.target, "offset")
            {
                return build_paged_episodes_response(offset, 5001);
            }
            if req.target == "/v0/subjects/730001/subjects"
                || req.target == "/v0/subjects/730002/subjects"
            {
                return (200, "[]".into());
            }
            (404, r#"{}"#.into())
        })
        .await;

        let provider = BangumiProvider::with_base_url(None, &server.base_url, 2);

        let large = provider.get_episode_catalog("730001", None).await?;
        assert_eq!(large.len(), 1200);
        assert_eq!(large.first().map(|e| e.episode_number), Some(1));
        assert_eq!(large.last().map(|e| e.episode_number), Some(1200));

        assert!(matches!(
            provider.get_episode_catalog("730002", None).await,
            Err(MetadataError::BadGateway(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn episode_catalog_rejects_sequel_chain_exceeding_max_seasons() -> ProviderResult<()> {
        let server = MockBangumiServer::start(|req| {
            // Chain A: 800001..=800021 (21 seasons -> must error on season 20!)
            // Chain B: 810001..=810020 (20 seasons -> valid complete catalog!)
            if let Some(rest) = req.target.strip_prefix("/v0/episodes?subject_id=")
                && let Some((id_str, tail)) = rest.split_once('&')
                && tail.starts_with("type=0&")
                && let Ok(id) = id_str.parse::<i64>()
                && ((800_001..=800_021).contains(&id) || (810_001..=810_020).contains(&id))
            {
                return (
                    200,
                    serde_json::json!({
                        "total": 1,
                        "data": [{ "id": id * 10, "type": 0, "name": "Ep 1", "sort": 1.0, "ep": 1.0 }]
                    })
                    .to_string(),
                );
            }
            if let Some(rest) = req.target.strip_prefix("/v0/subjects/")
                && let Some(id_str) = rest.strip_suffix("/subjects")
                && let Ok(id) = id_str.parse::<i64>()
            {
                let next = if (800_001..=800_020).contains(&id) || (810_001..810_020).contains(&id)
                {
                    Some(id + 1)
                } else {
                    None
                };
                let body = match next {
                    Some(next_id) => serde_json::json!([
                        { "id": next_id, "type": 2, "relation": "续集", "name": "Next", "platform": "TV" }
                    ])
                    .to_string(),
                    None => "[]".into(),
                };
                return (200, body);
            }
            (404, r#"{}"#.into())
        })
        .await;

        let provider = BangumiProvider::with_base_url(None, &server.base_url, 2);

        let err = provider.get_episode_catalog("800001", None).await;
        assert!(matches!(err, Err(MetadataError::BadGateway(_))));

        let exact_20 = provider.get_episode_catalog("810001", None).await?;
        assert_eq!(exact_20.len(), 20);
        assert_eq!(exact_20.last().map(|e| e.season_number), Some(20));
        Ok(())
    }

    #[tokio::test]
    async fn id_only_search_resolves_bangumi_subject_directly() -> ProviderResult<()> {
        let server = MockBangumiServer::start(|req| match req.target.as_str() {
            "/v0/subjects/400602" => (
                200,
                serde_json::json!({
                    "id": 400602,
                    "name": "葬送のフリーレン",
                    "name_cn": "葬送的芙莉莲",
                    "summary": "旅途开始",
                    "date": "2023-09-29",
                    "images": { "large": "https://img.example/frieren.jpg" }
                })
                .to_string(),
            ),
            "/v0/subjects/400602/characters" | "/v0/subjects/400602/persons" => (200, "[]".into()),
            _ => (404, r#"{}"#.into()),
        })
        .await;

        let provider = BangumiProvider::with_base_url(None, &server.base_url, 2);
        let query = MetadataSearchQuery {
            name: String::new(),
            media_type: Some(MediaType::Series),
            provider_ids: HashMap::from([("Bangumi".into(), "400602".into())]),
            ..Default::default()
        };
        let results = provider.search(&query).await?;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].provider_name, "Bangumi");
        assert_eq!(results[0].external_id, "400602");
        assert_eq!(results[0].name, "葬送的芙莉莲");
        assert_eq!(results[0].year, Some(2023));
        assert_eq!(
            results[0].image_url.as_deref(),
            Some("https://img.example/frieren.jpg")
        );
        assert_eq!(results[0].provider_ids["Bangumi"], "400602");
        Ok(())
    }

    #[test]
    fn explicit_episode_number_takes_precedence_over_valid_sort() {
        let classify = |ep| {
            classify_episode_number(&BangumiEpisode {
                sort: 7.0,
                ep,
                ..Default::default()
            })
        };
        for bad in [
            -1.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::from(i32::MAX) + 1.0,
        ] {
            assert!(matches!(
                classify(Some(bad)),
                BangumiEpisodeNumber::Malformed
            ));
        }
        for recap in [0.5, 1.5] {
            assert!(matches!(
                classify(Some(recap)),
                BangumiEpisodeNumber::Fractional
            ));
        }
        for missing in [None, Some(0.0)] {
            assert!(matches!(
                classify(missing),
                BangumiEpisodeNumber::Integer(7)
            ));
        }
        assert!(matches!(
            classify(Some(2.0)),
            BangumiEpisodeNumber::Integer(2)
        ));
    }

    #[test]
    fn duplicate_bangumi_coordinates_across_pages_fail_replacement() -> ProviderResult<()> {
        let mut entries = Vec::new();
        let mut seen = HashSet::new();
        let page = |id| {
            vec![BangumiEpisode {
                id,
                sort: 3.0,
                ..Default::default()
            }]
        };
        append_catalog_entries(&mut entries, &mut seen, 0, page(1))?;
        append_catalog_entries(&mut entries, &mut seen, 1, page(2))?;
        assert!(matches!(
            append_catalog_entries(&mut entries, &mut seen, 1, page(3)),
            Err(MetadataError::BadGateway(_))
        ));
        Ok(())
    }

    #[test]
    fn bangumi_catalog_rejects_malformed_coordinates_while_skipping_fractional_recaps() {
        let mut entries = Vec::new();
        let mut seen = HashSet::new();
        let fractional = BangumiEpisode {
            id: 1,
            name: "Recap".into(),
            sort: 1.5,
            ep: Some(1.5),
            ..Default::default()
        };
        assert!(append_catalog_entries(&mut entries, &mut seen, 1, vec![fractional]).is_ok());
        assert!(entries.is_empty());

        for bad_sort in [
            0.0,
            -2.0,
            f64::NAN,
            f64::INFINITY,
            f64::from(i32::MAX) + 10.0,
        ] {
            let malformed = BangumiEpisode {
                id: 2,
                name: "Bad".into(),
                sort: bad_sort,
                ep: None,
                ..Default::default()
            };
            let err = append_catalog_entries(&mut entries, &mut seen, 1, vec![malformed])
                .expect_err("malformed Bangumi coordinate must fail instead of wiping catalog");
            assert!(matches!(err, MetadataError::BadGateway(_)), "{err:?}");
        }
    }
}
