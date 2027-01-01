//! TVDB (The TV Database) metadata provider.
//!
//! API docs: https://thetvdb.github.io/v4-api/
//! Requires API key + JWT authentication.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::error::{MetadataError, ProviderResult};
use async_trait::async_trait;
use emby_core::concurrency::lock_unpoisoned;
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::provider::{
    EpisodeCatalogEntry, MAX_TVDB_LOGIN_JSON_BYTES, MediaType, MetadataProvider, MetadataResult,
    MetadataSearchQuery, MetadataSearchResult, PersonInfo, ProviderHttp, ProviderRateLimiter,
    ProviderResponse, RemoteImageResult, TvdbTokenCache, direct_search_result, provider_id_ci,
    provider_year, validate_numeric_external_id,
};

const TVDB_BASE: &str = "https://api4.thetvdb.com/v4";
const TVDB_LOGIN_BACKOFF_INITIAL: Duration = Duration::from_secs(15);
const TVDB_LOGIN_BACKOFF_MAX: Duration = Duration::from_secs(60);
const MAX_TVDB_ACTORS: usize = 50;
const MAX_TVDB_DIRECTORS: usize = 10;

fn non_empty_str(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}

fn non_empty_owned(value: Option<String>) -> Option<String> {
    non_empty_str(value.as_deref()).map(str::to_owned)
}

#[derive(Clone)]
enum LoginBackoffError {
    Validation(Arc<str>),
    BadGateway(Arc<str>),
    GatewayTimeout(Arc<str>),
    TransientGateway(Arc<str>),
    RateLimited(Arc<str>),
}

impl LoginBackoffError {
    fn from_error(error: &MetadataError) -> Option<Self> {
        match error {
            MetadataError::ValidationError(msg) => Some(Self::Validation(msg.as_str().into())),
            MetadataError::BadGateway(msg) => Some(Self::BadGateway(msg.as_str().into())),
            MetadataError::GatewayTimeout(msg) => Some(Self::GatewayTimeout(msg.as_str().into())),
            MetadataError::TransientGateway(msg) => {
                Some(Self::TransientGateway(msg.as_str().into()))
            }
            MetadataError::RateLimited(msg) => Some(Self::RateLimited(msg.as_str().into())),
            _ => None,
        }
    }

    fn into_error(self) -> MetadataError {
        match self {
            Self::Validation(msg) => MetadataError::ValidationError(msg.to_string()),
            Self::BadGateway(msg) => MetadataError::BadGateway(msg.to_string()),
            Self::GatewayTimeout(msg) => MetadataError::GatewayTimeout(msg.to_string()),
            Self::TransientGateway(msg) => MetadataError::TransientGateway(msg.to_string()),
            Self::RateLimited(msg) => MetadataError::RateLimited(msg.to_string()),
        }
    }
}

struct LoginFailureRecord {
    until: tokio::time::Instant,
    consecutive_failures: u32,
    last_error: LoginBackoffError,
}

fn tvdb_credential_hash(api_key: &str) -> [u8; 32] {
    Sha256::digest(api_key.as_bytes()).into()
}

/// Per-credential circuit-guard/backoff for TVDB `/login` failures.
/// Keyed by SHA-256 of the API key so broken credentials do not hammer `/login`
/// on every item while rotating to a new API key is immediately isolated.
#[derive(Default)]
pub(crate) struct TvdbLoginBackoff(Mutex<HashMap<[u8; 32], LoginFailureRecord>>);

impl TvdbLoginBackoff {
    fn check(&self, cred_hash: &[u8; 32]) -> ProviderResult<()> {
        self.check_at(cred_hash, tokio::time::Instant::now())
    }

    fn check_at(&self, cred_hash: &[u8; 32], now: tokio::time::Instant) -> ProviderResult<()> {
        let guard = lock_unpoisoned(&self.0);
        let Some(record) = guard.get(cred_hash) else {
            return Ok(());
        };
        if record.until > now {
            return Err(record.last_error.clone().into_error());
        }
        Ok(())
    }

    fn clear(&self, cred_hash: &[u8; 32]) {
        lock_unpoisoned(&self.0).remove(cred_hash);
    }

    fn record_failure(&self, cred_hash: [u8; 32], error: &MetadataError) {
        self.record_failure_at(cred_hash, error, tokio::time::Instant::now());
    }

    fn record_failure_at(
        &self,
        cred_hash: [u8; 32],
        error: &MetadataError,
        now: tokio::time::Instant,
    ) {
        let Some(last_error) = LoginBackoffError::from_error(error) else {
            return;
        };
        let mut map = lock_unpoisoned(&self.0);
        map.retain(|_, record| record.until + TVDB_LOGIN_BACKOFF_MAX > now);
        let failures = map
            .get(&cred_hash)
            .map_or(1, |record| record.consecutive_failures.saturating_add(1));
        let shift = (failures - 1).min(2);
        let delay = (TVDB_LOGIN_BACKOFF_INITIAL * (1u32 << shift)).min(TVDB_LOGIN_BACKOFF_MAX);
        if map.len() >= 16 && !map.contains_key(&cred_hash) {
            map.clear();
        }
        map.insert(
            cred_hash,
            LoginFailureRecord {
                until: now + delay,
                consecutive_failures: failures,
                last_error,
            },
        );
    }
}

#[derive(Clone)]
pub struct TvdbProvider {
    pub(crate) http: ProviderHttp,
    api_key: String,
    /// Cached JWT token
    token: TvdbTokenCache,
    login_backoff: Arc<TvdbLoginBackoff>,
}

#[derive(Debug, Default, Deserialize)]
struct TvdbTranslationSet {
    #[serde(rename = "nameTranslations", default)]
    names: Vec<TvdbTranslation>,
    #[serde(rename = "overviewTranslations", default)]
    overviews: Vec<TvdbTranslation>,
}

#[derive(Debug, Deserialize)]
struct TvdbTranslation {
    language: Option<String>,
    name: Option<String>,
    overview: Option<String>,
}

impl TvdbTranslationSet {
    fn localized_name(&self, language: &str) -> Option<String> {
        self.names
            .iter()
            .filter(|translation| {
                translation
                    .language
                    .as_deref()
                    .is_some_and(|lang| lang.eq_ignore_ascii_case(language))
            })
            .find_map(|translation| non_empty_str(translation.name.as_deref()))
            .map(str::to_owned)
    }

    fn localized_overview(&self, language: &str) -> Option<String> {
        self.overviews
            .iter()
            .filter(|translation| {
                translation
                    .language
                    .as_deref()
                    .is_some_and(|lang| lang.eq_ignore_ascii_case(language))
            })
            .find_map(|translation| non_empty_str(translation.overview.as_deref()))
            .map(str::to_owned)
    }

    fn localized_name_for(&self, languages: &[&str]) -> Option<String> {
        languages
            .iter()
            .find_map(|language| self.localized_name(language))
    }

    fn localized_overview_for(&self, languages: &[&str]) -> Option<String> {
        languages
            .iter()
            .find_map(|language| self.localized_overview(language))
    }
}

#[derive(Debug, Deserialize)]
struct TvdbRemoteId {
    id: Option<String>,
    #[serde(rename = "sourceName")]
    source_name: Option<String>,
}

fn merge_tvdb_remote_ids(
    provider_ids: &mut HashMap<String, String>,
    remote_ids: impl IntoIterator<Item = TvdbRemoteId>,
) {
    for remote_id in remote_ids {
        let Some(id) = remote_id.id.filter(|id| !id.trim().is_empty()) else {
            continue;
        };
        match remote_id.source_name.as_deref() {
            Some(source) if source.eq_ignore_ascii_case("IMDB") => {
                provider_ids.insert("Imdb".into(), id);
            }
            Some(source) if source.eq_ignore_ascii_case("TheMovieDB.com") => {
                provider_ids.insert("Tmdb".into(), id);
            }
            _ => {}
        }
    }
}

fn tvdb_work_ids(
    id: Option<i64>,
    remote_ids: Option<Vec<TvdbRemoteId>>,
) -> HashMap<String, String> {
    let mut ids = HashMap::new();
    if let Some(id) = id {
        ids.insert("Tvdb".into(), id.to_string());
    }
    merge_tvdb_remote_ids(&mut ids, remote_ids.into_iter().flatten());
    ids
}

#[derive(Deserialize)]
struct TvdbData<T> {
    data: T,
}

#[derive(Deserialize)]
struct TvdbDetail<T> {
    data: Option<T>,
}

impl<T> TvdbDetail<T> {
    fn require(self, kind: &str) -> ProviderResult<T> {
        self.data.ok_or_else(|| {
            MetadataError::BadGateway(format!("TVDB returned no {kind} detail data"))
        })
    }
}

// A missing list or missing pagination state cannot establish a complete catalogue.
#[derive(Deserialize)]
struct TvdbCatalogPage {
    data: TvdbCatalogData,
    links: TvdbCatalogLinks,
}

#[derive(Deserialize)]
struct TvdbCatalogData {
    episodes: Vec<TvdbCatalogEpisode>,
}

#[derive(Deserialize)]
struct TvdbCatalogLinks {
    // Only an explicit null denotes the last page.
    #[serde(deserialize_with = "Option::deserialize")]
    next: Option<String>,
    total_items: Option<usize>,
}

#[derive(Deserialize)]
struct TvdbCatalogEpisode {
    name: Option<String>,
    overview: Option<String>,
    aired: Option<String>,
    number: i32,
    #[serde(rename = "seasonNumber")]
    season_number: i32,
    year: Option<String>,
}

impl From<TvdbCatalogEpisode> for EpisodeCatalogEntry {
    fn from(episode: TvdbCatalogEpisode) -> Self {
        Self {
            season_number: episode.season_number,
            episode_number: episode.number,
            production_year: provider_year(episode.year.as_deref(), episode.aired.as_deref()),
            name: episode.name,
            overview: episode.overview,
            premiere_date: episode.aired,
        }
    }
}

impl TvdbProvider {
    #[cfg(test)]
    pub(crate) fn new(
        api_key: String,
        client: reqwest::Client,
        rate_limiter: Arc<ProviderRateLimiter>,
        token: TvdbTokenCache,
    ) -> Self {
        Self::with_login_backoff(
            api_key,
            client,
            rate_limiter,
            token,
            Arc::new(TvdbLoginBackoff::default()),
        )
    }

    pub(crate) fn with_login_backoff(
        api_key: String,
        client: reqwest::Client,
        rate_limiter: Arc<ProviderRateLimiter>,
        token: TvdbTokenCache,
        login_backoff: Arc<TvdbLoginBackoff>,
    ) -> Self {
        Self {
            http: ProviderHttp::new("TVDB", TVDB_BASE, client, rate_limiter),
            api_key,
            token,
            login_backoff,
        }
    }

    fn is_traditional_chinese(language: &str) -> bool {
        let normalized = language.trim().to_ascii_lowercase().replace('_', "-");
        matches!(
            normalized.as_str(),
            "zhtw" | "zh-tw" | "zh-hk" | "zh-mo" | "zh-hant" | "cht"
        ) || normalized.starts_with("zh-hant-")
            || normalized.starts_with("zh-tw-")
            || normalized.starts_with("zh-hk-")
    }

    /// TVDB stores translations under ISO 639-3 codes while the Emby API and
    /// library options use BCP 47 language tags.
    fn translation_language(language: Option<&str>) -> &str {
        let language = language.unwrap_or("zho").trim();
        if language.is_empty() {
            return "zho";
        }
        if Self::is_traditional_chinese(language) {
            return "zhtw";
        }
        let base = language
            .split(['-', '_'])
            .next()
            .unwrap_or(language)
            .to_ascii_lowercase();
        match base.as_str() {
            "zh" | "zho" | "chi" | "chs" => "zho",
            "en" | "eng" => "eng",
            "ja" | "jpn" => "jpn",
            "ko" | "kor" => "kor",
            "fr" | "fra" | "fre" => "fra",
            "de" | "deu" | "ger" => "deu",
            "es" | "spa" => "spa",
            "it" | "ita" => "ita",
            "pt" | "por" => "por",
            "ru" | "rus" => "rus",
            _ => language,
        }
    }

    fn translation_languages(language: Option<&str>) -> Vec<&str> {
        let primary = Self::translation_language(language);
        let mut candidates = vec![primary];
        if primary == "zhtw" {
            candidates.push("zho");
        } else if primary == "zho" {
            candidates.push("zhtw");
        }
        if primary != "eng" {
            candidates.push("eng");
        }
        candidates
    }

    /// Authenticate and get a JWT token.
    async fn authenticate(&self) -> ProviderResult<String> {
        #[derive(Deserialize)]
        struct AuthData {
            token: String,
        }

        let auth: TvdbData<AuthData> = self
            .http
            .send_with_rate_limit_retry(Method::POST, "/login", |request| {
                request.json(&serde_json::json!({"apikey": self.api_key}))
            })
            .await?
            .decode_json(MAX_TVDB_LOGIN_JSON_BYTES)
            .await?;
        let token = auth.data.token.trim();
        if token.is_empty() {
            return Err(MetadataError::BadGateway(
                "TVDB 登录返回了空的访问令牌".into(),
            ));
        }
        Ok(token.to_owned())
    }

    /// Only selection of the current login slot needs the cache lock. A cancelled
    /// initializer releases the cell so another job can authenticate independently.
    async fn get_token(&self) -> ProviderResult<Arc<str>> {
        let cred_hash = tvdb_credential_hash(&self.api_key);
        let slot = {
            let mut current = self.http.cancellable(self.token.write()).await?;
            match current.as_ref() {
                Some((key, slot)) if key == &self.api_key => slot.clone(),
                _ => {
                    if let Some((old_key, _)) = current.as_ref() {
                        self.login_backoff.clear(&tvdb_credential_hash(old_key));
                    }
                    let slot = Arc::new(tokio::sync::OnceCell::new());
                    *current = Some((self.api_key.clone(), slot.clone()));
                    slot
                }
            }
        };
        if let Some(token) = slot.get() {
            return Ok(token.clone());
        }
        self.login_backoff.check(&cred_hash)?;
        let token = self
            .http
            .cancellable(slot.get_or_try_init(|| async {
                self.login_backoff.check(&cred_hash)?;
                match self.authenticate().await {
                    Ok(token) => {
                        self.login_backoff.clear(&cred_hash);
                        Ok(Arc::<str>::from(token))
                    }
                    Err(error) => {
                        self.login_backoff.record_failure(cred_hash, &error);
                        Err(error)
                    }
                }
            }))
            .await??;
        Ok(token.clone())
    }

    async fn invalidate_token(&self, rejected: &Arc<str>) -> ProviderResult<()> {
        let mut current = self.http.cancellable(self.token.write()).await?;
        // A late 401 must not evict a replacement, even if the issuer returned
        // the same JWT text to two distinct login attempts.
        if let Some((key, slot)) = current.as_ref()
            && key == &self.api_key
            && slot.get().is_some_and(|token| Arc::ptr_eq(token, rejected))
        {
            *current = None;
        }
        Ok(())
    }

    async fn authorized_get(
        &self,
        path: &str,
        token: &str,
    ) -> ProviderResult<ProviderResponse<'_>> {
        self.http
            .send_with_rate_limit_retry(Method::GET, path, |request| request.bearer_auth(token))
            .await
    }

    async fn get<T: for<'de> Deserialize<'de>>(&self, path: &str) -> ProviderResult<T> {
        self.http
            .cached_get(path, &[], self.get_with_token_refresh(path))
            .await
    }

    async fn get_with_token_refresh(&self, path: &str) -> ProviderResult<ProviderResponse<'_>> {
        let token = self.get_token().await?;
        let mut resp = self.authorized_get(path, &token).await?;
        if resp.status() == StatusCode::UNAUTHORIZED {
            drop(resp);
            self.invalidate_token(&token).await?;
            let new_token = self.get_token().await?;
            resp = self.authorized_get(path, &new_token).await?;
        }

        Ok(resp)
    }

    fn hierarchy_parts(external_id: &str, expected: usize) -> ProviderResult<Vec<i64>> {
        let parts: Vec<i64> = external_id
            .split(':')
            .map(|part| {
                part.parse::<i64>().map_err(|_| {
                    MetadataError::ValidationError(format!(
                        "Invalid TVDB hierarchy id: {external_id}"
                    ))
                })
            })
            .collect::<ProviderResult<_>>()?;
        if parts.len() != expected {
            return Err(MetadataError::ValidationError(format!(
                "Invalid TVDB hierarchy id: {external_id}"
            )));
        }
        Ok(parts)
    }

    async fn resolve_season_id(&self, external_id: &str) -> ProviderResult<i64> {
        if !external_id.contains(':') {
            return external_id.parse().map_err(|_| {
                MetadataError::ValidationError(format!("Invalid TVDB season id: {external_id}"))
            });
        }
        let parts = Self::hierarchy_parts(external_id, 2)?;
        let (series_id, season_number) = (parts[0], parts[1]);

        #[derive(Deserialize)]
        struct Series {
            #[serde(default)]
            seasons: Vec<Season>,
        }
        #[derive(Deserialize)]
        struct Season {
            id: i64,
            number: i64,
            #[serde(rename = "type")]
            season_type: Option<SeasonType>,
        }
        #[derive(Deserialize)]
        struct SeasonType {
            #[serde(rename = "type")]
            kind: Option<String>,
        }

        let response: TvdbData<Series> = self.get(&format!("/series/{series_id}/extended")).await?;
        response
            .data
            .seasons
            .iter()
            .find(|season| {
                season.number == season_number
                    && season
                        .season_type
                        .as_ref()
                        .and_then(|kind| kind.kind.as_deref())
                        .map(|kind| kind.eq_ignore_ascii_case("official"))
                        .unwrap_or(false)
            })
            .or_else(|| {
                response
                    .data
                    .seasons
                    .iter()
                    .find(|season| season.number == season_number)
            })
            .map(|season| season.id)
            .ok_or_else(|| {
                MetadataError::NotFound(format!(
                    "TVDB season {season_number} not found for series {series_id}"
                ))
            })
    }

    async fn resolve_episode_id(&self, external_id: &str) -> ProviderResult<i64> {
        if !external_id.contains(':') {
            return external_id.parse().map_err(|_| {
                MetadataError::ValidationError(format!("Invalid TVDB episode id: {external_id}"))
            });
        }
        let parts = Self::hierarchy_parts(external_id, 3)?;
        let (series_id, season_number, episode_number) = (parts[0], parts[1], parts[2]);

        #[derive(Deserialize)]
        struct Episodes {
            #[serde(default)]
            episodes: Vec<Episode>,
        }
        #[derive(Deserialize)]
        struct Episode {
            id: i64,
            number: i64,
            #[serde(rename = "seasonNumber")]
            season_number: i64,
        }

        let path = format!(
            "/series/{series_id}/episodes/official?page=0&season={season_number}&episodeNumber={episode_number}"
        );
        let response: TvdbData<Episodes> = self.get(&path).await?;
        response
            .data
            .episodes
            .into_iter()
            .find(|episode| {
                episode.season_number == season_number && episode.number == episode_number
            })
            .map(|episode| episode.id)
            .ok_or_else(|| {
                MetadataError::NotFound(format!(
                    "TVDB episode S{season_number:02}E{episode_number:02} not found for series {series_id}"
                ))
            })
    }

    async fn season_metadata(
        &self,
        external_id: &str,
        languages: &[&str],
    ) -> ProviderResult<MetadataResult> {
        let season_id = self.resolve_season_id(external_id).await?;

        #[derive(Deserialize)]
        struct Season {
            name: Option<String>,
            number: Option<i32>,
            year: Option<String>,
            #[serde(default)]
            episodes: Vec<Episode>,
            translations: Option<TvdbTranslationSet>,
        }
        #[derive(Deserialize)]
        struct Episode {
            aired: Option<String>,
        }
        let response: TvdbData<Season> = self
            .get(&format!("/seasons/{season_id}/extended?meta=translations"))
            .await?;
        let season = response.data;
        let translations = season.translations.unwrap_or_default();
        let premiere_date = season
            .episodes
            .iter()
            .filter_map(|episode| non_empty_str(episode.aired.as_deref()))
            .min()
            .map(str::to_string);
        let year = provider_year(season.year.as_deref(), premiere_date.as_deref());

        Ok(MetadataResult {
            title: translations
                .localized_name_for(languages)
                .or_else(|| non_empty_owned(season.name)),
            overview: translations.localized_overview_for(languages),
            year,
            premiere_date,
            season_number: season.number,
            provider_ids: HashMap::from([("Tvdb".into(), season_id.to_string())]),
            ..Default::default()
        })
    }

    async fn episode_metadata(
        &self,
        external_id: &str,
        languages: &[&str],
    ) -> ProviderResult<MetadataResult> {
        let episode_id = self.resolve_episode_id(external_id).await?;

        #[derive(Deserialize)]
        struct Episode {
            name: Option<String>,
            overview: Option<String>,
            aired: Option<String>,
            runtime: Option<i32>,
            number: Option<i32>,
            #[serde(rename = "seasonNumber")]
            season_number: Option<i32>,
            translations: Option<TvdbTranslationSet>,
            #[serde(rename = "remoteIds", default)]
            remote_ids: Vec<TvdbRemoteId>,
        }

        let response: TvdbData<Episode> = self
            .get(&format!(
                "/episodes/{episode_id}/extended?meta=translations"
            ))
            .await?;
        let episode = response.data;
        let translations = episode.translations.unwrap_or_default();
        let premiere_date = non_empty_owned(episode.aired);
        let year = provider_year(None, premiere_date.as_deref());
        let mut provider_ids = HashMap::from([("Tvdb".into(), episode_id.to_string())]);
        merge_tvdb_remote_ids(&mut provider_ids, episode.remote_ids);

        Ok(MetadataResult {
            title: translations
                .localized_name_for(languages)
                .or_else(|| non_empty_owned(episode.name)),
            overview: translations
                .localized_overview_for(languages)
                .or_else(|| non_empty_owned(episode.overview)),
            year,
            premiere_date,
            runtime_minutes: episode.runtime,
            season_number: episode.season_number,
            episode_number: episode.number,
            provider_ids,
            ..Default::default()
        })
    }

    fn search_path(query: &MetadataSearchQuery) -> String {
        let media_type = match query.media_type {
            Some(MediaType::Movie) => "movie",
            _ => "series",
        };
        let imdb_id = provider_id_ci(&query.provider_ids, "Imdb");
        if query.name.trim().is_empty()
            && let Some(imdb_id) = imdb_id
        {
            return format!(
                "/search?remote_id={}&type={media_type}",
                urlencoding::encode(imdb_id)
            );
        }
        let mut path = format!(
            "/search?query={}&type={media_type}",
            urlencoding::encode(&query.name)
        );
        if let Some(year) = query.year {
            path.push_str(&format!("&year={year}"));
        }
        // TVDB accepts IMDb IDs as remote_id. It is substantially safer than
        // a title-only movie search, especially for translated titles.
        if matches!(query.media_type, Some(MediaType::Movie))
            && let Some(imdb_id) = imdb_id
        {
            path.push_str("&remote_id=");
            path.push_str(&urlencoding::encode(imdb_id));
        }
        path
    }

    async fn direct_tvdb_id_search(
        &self,
        query: &MetadataSearchQuery,
    ) -> ProviderResult<Option<Vec<MetadataSearchResult>>> {
        let Some(tvdb_id) = provider_id_ci(&query.provider_ids, "Tvdb") else {
            return Ok(None);
        };
        let media_type = query.media_type.unwrap_or(MediaType::Series);
        if !self.supports(media_type) {
            return Ok(None);
        }
        let has_fallback =
            !query.name.trim().is_empty() || provider_id_ci(&query.provider_ids, "Imdb").is_some();
        match self
            .get_metadata(tvdb_id, media_type, query.language.as_deref())
            .await
        {
            Ok(meta) => Ok(Some(vec![direct_search_result(
                self.name(),
                "Tvdb",
                tvdb_id,
                meta,
            )])),
            Err(MetadataError::NotFound(_)) if has_fallback => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn movie_metadata(
        &self,
        external_id: &str,
        languages: &[&str],
    ) -> ProviderResult<MetadataResult> {
        #[derive(Deserialize)]
        struct Movie {
            id: Option<i64>,
            name: Option<String>,
            overview: Option<String>,
            image: Option<String>,
            year: Option<String>,
            runtime: Option<i32>,
            score: Option<f32>,
            genres: Option<Vec<NamedValue>>,
            studios: Option<Vec<NamedValue>>,
            #[serde(rename = "first_release")]
            first_release: Option<Release>,
            #[serde(rename = "remoteIds")]
            remote_ids: Option<Vec<TvdbRemoteId>>,
            characters: Option<Vec<TvdbCharacter>>,
            translations: Option<TvdbTranslationSet>,
        }
        #[derive(Deserialize)]
        struct NamedValue {
            name: String,
        }
        #[derive(Deserialize)]
        struct Release {
            date: Option<String>,
        }

        let external_id = validate_numeric_external_id(external_id, "TVDB movie")?;
        let response: TvdbDetail<Movie> = self
            .get(&format!("/movies/{external_id}/extended?meta=translations"))
            .await?;
        let movie = response.require("movie")?;
        let translations = movie.translations.unwrap_or_default();
        let premiere_date = non_empty_owned(movie.first_release.and_then(|release| release.date));
        let year = provider_year(movie.year.as_deref(), premiere_date.as_deref());
        let provider_ids = tvdb_work_ids(movie.id, movie.remote_ids);
        let (actors, directors) = parse_tvdb_characters(movie.characters.as_deref().unwrap_or(&[]));

        Ok(MetadataResult {
            title: translations
                .localized_name_for(languages)
                .or_else(|| non_empty_owned(movie.name)),
            overview: translations
                .localized_overview_for(languages)
                .or_else(|| non_empty_owned(movie.overview)),
            year,
            premiere_date,
            runtime_minutes: movie.runtime,
            community_rating: emby_community_rating(movie.score),
            genres: movie
                .genres
                .unwrap_or_default()
                .into_iter()
                .map(|genre| genre.name)
                .collect(),
            studios: movie
                .studios
                .unwrap_or_default()
                .into_iter()
                .map(|studio| studio.name)
                .collect(),
            directors,
            actors,
            primary_image_url: non_empty_owned(movie.image),
            provider_ids,
            ..Default::default()
        })
    }

    async fn season_images(&self, external_id: &str) -> ProviderResult<Vec<RemoteImageResult>> {
        #[derive(Deserialize)]
        struct SeasonImageData {
            image: Option<String>,
            artwork: Option<Vec<TvdbArtwork>>,
        }
        let id = self.resolve_season_id(external_id).await?;
        let response: TvdbData<SeasonImageData> =
            self.get(&format!("/seasons/{id}/extended")).await?;
        let mut images = map_tvdb_artworks(
            response.data.artwork.unwrap_or_default(),
            MediaType::Season,
            self.name(),
        );
        if !images.iter().any(|img| img.image_type == "Primary")
            && let Some(url) = non_empty_owned(response.data.image)
        {
            images.push(RemoteImageResult {
                url,
                thumbnail_url: None,
                image_type: "Primary".into(),
                width: None,
                height: None,
                language: None,
                provider_name: self.name().into(),
                rating: None,
                vote_count: None,
            });
        }
        Ok(images)
    }

    async fn episode_images(&self, external_id: &str) -> ProviderResult<Vec<RemoteImageResult>> {
        #[derive(Deserialize)]
        struct EpisodeImageData {
            image: Option<String>,
        }
        let id = self.resolve_episode_id(external_id).await?;
        let response: TvdbData<EpisodeImageData> =
            self.get(&format!("/episodes/{id}/extended")).await?;
        Ok(non_empty_owned(response.data.image)
            .map(|url| {
                vec![RemoteImageResult {
                    url,
                    thumbnail_url: None,
                    image_type: "Primary".into(),
                    width: None,
                    height: None,
                    language: None,
                    provider_name: self.name().into(),
                    rating: None,
                    vote_count: None,
                }]
            })
            .unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::{
        TvdbCatalogPage, TvdbDetail, TvdbProvider, TvdbRemoteId, TvdbTranslationSet,
        emby_community_rating, merge_tvdb_remote_ids,
    };
    use crate::provider::{MediaType, MetadataSearchQuery};

    #[test]
    fn detail_remote_ids_supply_evidence_for_cross_provider_checks() {
        let remote: Vec<TvdbRemoteId> = serde_json::from_str(
            r#"[{"sourceName":"TheMovieDB.com","id":"222"},{"sourceName":"IMDB","id":"tt42"}]"#,
        )
        .unwrap();
        let mut ids = HashMap::from([("Tvdb".into(), "77".into())]);
        merge_tvdb_remote_ids(&mut ids, remote);
        assert_eq!(ids["Tmdb"], "222");
        assert_eq!(ids["Imdb"], "tt42");
        assert_eq!(ids["Tvdb"], "77");
    }

    #[test]
    fn missing_detail_data_is_an_upstream_error() {
        for kind in ["movie", "series"] {
            for payload in [r#"{"data":null}"#, "{}"] {
                let detail: TvdbDetail<serde_json::Value> = serde_json::from_str(payload).unwrap();
                assert!(matches!(
                    detail.require(kind),
                    Err(crate::error::MetadataError::BadGateway(_))
                ));
            }
        }
    }

    #[test]
    fn catalog_requires_episodes_numbering_and_pagination_state() {
        for payload in [
            r#"{"data":{},"links":{"next":null}}"#,
            r#"{"data":{"episodes":[]},"links":{}}"#,
            r#"{"data":{"episodes":[{"number":1}]},"links":{"next":null}}"#,
            r#"{"data":{"episodes":[{"seasonNumber":0}]},"links":{"next":null}}"#,
        ] {
            assert!(serde_json::from_str::<TvdbCatalogPage>(payload).is_err());
        }
        let page: TvdbCatalogPage =
            serde_json::from_str(r#"{"data":{"episodes":[]},"links":{"next":null}}"#).unwrap();
        assert!(page.data.episodes.is_empty());
    }

    #[test]
    fn parses_tvdb_hierarchy_ids() {
        assert_eq!(
            TvdbProvider::hierarchy_parts("396983:1", 2).unwrap(),
            vec![396983, 1]
        );
        assert_eq!(
            TvdbProvider::hierarchy_parts("396983:1:2", 3).unwrap(),
            vec![396983, 1, 2]
        );
        assert!(TvdbProvider::hierarchy_parts("396983:1", 3).is_err());
    }

    #[test]
    fn accepts_emby_scale_community_rating() {
        assert_eq!(emby_community_rating(Some(0.0)), Some(0.0));
        assert_eq!(emby_community_rating(Some(7.7)), Some(7.7));
        assert_eq!(emby_community_rating(Some(10.0)), Some(10.0));
    }

    #[test]
    fn rejects_non_emby_scale_tvdb_scores() {
        assert_eq!(emby_community_rating(Some(77776.0)), None);
        assert_eq!(emby_community_rating(Some(-1.0)), None);
        assert_eq!(emby_community_rating(Some(f32::NAN)), None);
    }

    #[test]
    fn movie_search_uses_imdb_crosswalk() {
        let query = MetadataSearchQuery {
            name: "Train to Busan".into(),
            year: Some(2016),
            media_type: Some(MediaType::Movie),
            provider_ids: HashMap::from([("Imdb".into(), "tt5700672".into())]),
            ..Default::default()
        };

        assert_eq!(
            TvdbProvider::search_path(&query),
            "/search?query=Train%20to%20Busan&type=movie&year=2016&remote_id=tt5700672"
        );
    }

    #[test]
    fn converts_emby_language_tags_for_tvdb_translations() {
        assert_eq!(TvdbProvider::translation_language(Some("zh-CN")), "zho");
        assert_eq!(TvdbProvider::translation_language(Some("en")), "eng");
        assert_eq!(TvdbProvider::translation_language(Some("ja")), "jpn");
    }

    #[test]
    fn parses_current_season_translation_object() {
        let translations: TvdbTranslationSet = serde_json::from_value(serde_json::json!({
            "nameTranslations": [
                {"language": "eng", "name": "Season 1"},
                {"language": "zho", "name": "第 1 季"}
            ],
            "overviewTranslations": [
                {"language": "zho", "overview": "本季简介"}
            ],
            "aliases": []
        }))
        .unwrap();

        assert_eq!(
            translations.localized_name("zho").as_deref(),
            Some("第 1 季")
        );
        assert_eq!(
            translations.localized_overview("zho").as_deref(),
            Some("本季简介")
        );
    }
}

fn emby_community_rating(score: Option<f32>) -> Option<f32> {
    score.filter(|value| value.is_finite() && (0.0..=10.0).contains(value))
}

#[async_trait]
impl MetadataProvider for TvdbProvider {
    fn cancel_rx(&self) -> Option<&tokio::sync::watch::Receiver<bool>> {
        self.http.cancel_rx.as_ref()
    }

    fn name(&self) -> &str {
        "TheTvDb"
    }
    fn priority(&self) -> u32 {
        3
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
        if let Some(results) = self.direct_tvdb_id_search(query).await? {
            return Ok(results);
        }
        let used_imdb_remote_id = (matches!(query.media_type, Some(MediaType::Movie))
            || query.name.trim().is_empty())
        .then(|| provider_id_ci(&query.provider_ids, "Imdb"))
        .flatten();
        if query.name.trim().is_empty()
            && !query.provider_ids.is_empty()
            && used_imdb_remote_id.is_none()
        {
            return Ok(Vec::new());
        }
        let path = Self::search_path(query);

        #[derive(Deserialize)]
        struct TvdbSearchItem {
            tvdb_id: Option<String>,
            name: Option<String>,
            title: Option<String>,
            name_translated: Option<String>,
            translations: Option<HashMap<String, String>>,
            aliases: Option<Vec<String>>,
            remote_ids: Option<Vec<TvdbRemoteId>>,
            first_air_time: Option<String>,
            year: Option<String>,
            overview: Option<String>,
            image_url: Option<String>,
        }

        let resp: TvdbDetail<Vec<TvdbSearchItem>> = self.get(&path).await?;
        let items = resp.data.unwrap_or_default();

        let mut results: Vec<MetadataSearchResult> = items
            .into_iter()
            .filter_map(|item| {
                let id = item.tvdb_id?;
                let name = item.name.or(item.title).unwrap_or_default();
                let premiere_date = item.first_air_time;
                let year = provider_year(item.year.as_deref(), premiere_date.as_deref());

                let mut alternate_names = Vec::new();
                if let Some(translated) = item.name_translated {
                    alternate_names.push(translated);
                }
                if let Some(translations) = item.translations {
                    alternate_names.extend(translations.into_values());
                }
                if let Some(aliases) = item.aliases {
                    alternate_names.extend(aliases);
                }

                let mut provider_ids = HashMap::new();
                provider_ids.insert("Tvdb".into(), id.clone());
                if let Some(remote_ids) = item.remote_ids {
                    merge_tvdb_remote_ids(&mut provider_ids, remote_ids);
                }
                if let Some(imdb_id) = used_imdb_remote_id {
                    provider_ids
                        .entry("Imdb".into())
                        .or_insert_with(|| imdb_id.to_owned());
                }

                Some(MetadataSearchResult {
                    provider_name: self.name().into(),
                    external_id: id,
                    name,
                    original_name: None,
                    alternate_names,
                    year,
                    premiere_date,
                    overview: item.overview,
                    image_url: item.image_url,
                    provider_ids,
                })
            })
            .collect();
        crate::provider::sort_search_results(query, &mut results);
        Ok(results)
    }

    async fn get_metadata(
        &self,
        external_id: &str,
        media_type: MediaType,
        language: Option<&str>,
    ) -> ProviderResult<MetadataResult> {
        let translation_languages = Self::translation_languages(language);
        match media_type {
            MediaType::Movie => {
                return self
                    .movie_metadata(external_id, &translation_languages)
                    .await;
            }
            MediaType::Season => {
                return self
                    .season_metadata(external_id, &translation_languages)
                    .await;
            }
            MediaType::Episode => {
                return self
                    .episode_metadata(external_id, &translation_languages)
                    .await;
            }
            MediaType::Series => {}
            _ => {
                return Err(MetadataError::ValidationError(
                    "TVDB only supports movies, series, seasons, and episodes".into(),
                ));
            }
        }

        let external_id = validate_numeric_external_id(external_id, "TVDB series")?;
        let path = format!("/series/{external_id}/extended");

        #[derive(Deserialize)]
        struct TvdbSeries {
            id: Option<i64>,
            #[serde(rename = "remoteIds")]
            remote_ids: Option<Vec<TvdbRemoteId>>,
            name: Option<String>,
            overview: Option<String>,
            image: Option<String>,
            #[serde(rename = "firstAired")]
            first_aired: Option<String>,
            #[serde(rename = "lastAired")]
            last_aired: Option<String>,
            status: Option<TvdbStatus>,
            #[serde(rename = "averageRuntime")]
            average_runtime: Option<i32>,
            score: Option<f32>,
            #[serde(default)]
            genres: Vec<TvdbGenre>,
            #[serde(default)]
            companies: Vec<TvdbCompany>,
            characters: Option<Vec<TvdbCharacter>>,
            translations: Option<TvdbTranslationSet>,
        }
        #[derive(Deserialize)]
        struct TvdbStatus {
            name: Option<String>,
        }
        #[derive(Deserialize)]
        struct TvdbGenre {
            name: String,
        }
        #[derive(Deserialize)]
        struct TvdbCompany {
            name: String,
        }

        let resp: TvdbDetail<TvdbSeries> = self.get(&format!("{path}?meta=translations")).await?;
        let series = resp.require("series")?;
        let translations = series.translations.unwrap_or_default();
        let premiere_date = non_empty_owned(series.first_aired);
        let end_date = non_empty_owned(series.last_aired);
        let year = provider_year(None, premiere_date.as_deref());

        let provider_ids = tvdb_work_ids(series.id, series.remote_ids);

        let (actors, directors) =
            parse_tvdb_characters(series.characters.as_deref().unwrap_or(&[]));

        Ok(MetadataResult {
            title: translations
                .localized_name_for(&translation_languages)
                .or_else(|| non_empty_owned(series.name)),
            overview: translations
                .localized_overview_for(&translation_languages)
                .or_else(|| non_empty_owned(series.overview)),
            year,
            premiere_date,
            end_date,
            status: series.status.and_then(|s| non_empty_owned(s.name)),
            runtime_minutes: series.average_runtime,
            community_rating: emby_community_rating(series.score),
            genres: series.genres.into_iter().map(|g| g.name).collect(),
            studios: series.companies.into_iter().map(|c| c.name).collect(),
            directors,
            actors,
            primary_image_url: non_empty_owned(series.image),
            provider_ids,
            ..Default::default()
        })
    }

    async fn get_images(
        &self,
        external_id: &str,
        media_type: MediaType,
    ) -> ProviderResult<Vec<RemoteImageResult>> {
        match media_type {
            MediaType::Season => return self.season_images(external_id).await,
            MediaType::Episode => return self.episode_images(external_id).await,
            MediaType::Movie | MediaType::Series => {}
            MediaType::Person => return Ok(Vec::new()),
        }

        let entity = if media_type == MediaType::Movie {
            "movies"
        } else {
            "series"
        };
        let external_id = validate_numeric_external_id(external_id, "TVDB")?;
        let path = format!("/{entity}/{external_id}/artworks");

        let resp: TvdbDetail<serde_json::Value> = self.get(&path).await?;
        let artworks = extract_tvdb_artworks(resp.data);
        Ok(map_tvdb_artworks(artworks, media_type, self.name()))
    }

    async fn get_episode_catalog(
        &self,
        external_id: &str,
        _language: Option<&str>,
    ) -> ProviderResult<Vec<EpisodeCatalogEntry>> {
        let external_id = validate_numeric_external_id(external_id, "TVDB series")?;
        let mut page = 0usize;
        let mut entries = Vec::new();
        let mut expected_total = None;
        loop {
            let response: TvdbCatalogPage = self
                .get(&format!(
                    "/series/{external_id}/episodes/default?page={page}"
                ))
                .await?;
            let next = response.links.next;
            let episodes = response.data.episodes;
            if episodes.is_empty() && (page > 0 || next.is_some()) {
                return Err(MetadataError::BadGateway(
                    "Empty TVDB catalogue page".into(),
                ));
            }
            if let (Some(expected), Some(actual)) = (expected_total, response.links.total_items)
                && expected != actual
            {
                return Err(MetadataError::BadGateway(
                    "TVDB catalogue changed during paging".into(),
                ));
            }
            expected_total = expected_total.or(response.links.total_items);
            entries.extend(episodes.into_iter().map(EpisodeCatalogEntry::from));
            if next.is_none() {
                break;
            }
            page += 1;
            if page >= 100 {
                return Err(MetadataError::BadGateway(format!(
                    "TVDB 剧集列表分页超过上限（series {external_id}，100 页）"
                )));
            }
        }
        if expected_total.is_some_and(|total| total != entries.len()) {
            return Err(MetadataError::BadGateway(
                "Incomplete TVDB catalogue".into(),
            ));
        }
        entries.sort_by_key(|entry| (entry.season_number, entry.episode_number));
        Ok(entries)
    }
}

#[derive(Debug, Default, Deserialize)]
struct TvdbArtwork {
    image: Option<String>,
    thumbnail: Option<String>,
    #[serde(rename = "type")]
    artwork_type: Option<i32>,
    language: Option<String>,
    width: Option<u32>,
    height: Option<u32>,
    score: Option<f64>,
}

fn extract_tvdb_artworks(data: Option<serde_json::Value>) -> Vec<TvdbArtwork> {
    match data {
        Some(serde_json::Value::Array(items)) => items
            .into_iter()
            .filter_map(|item| serde_json::from_value(item).ok())
            .collect(),
        Some(serde_json::Value::Object(mut obj)) => obj
            .remove("artworks")
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// Map documented TVDB v4 artwork type IDs per `MediaType`. Unknown or
/// unmapped type IDs are skipped instead of being mislabeled as `"Primary"`.
fn tvdb_artwork_type(media_type: MediaType, artwork_type: Option<i32>) -> Option<&'static str> {
    match (media_type, artwork_type?) {
        (MediaType::Movie, 14) | (MediaType::Series, 2) | (MediaType::Season, 7) => Some("Primary"),
        (MediaType::Movie, 15) | (MediaType::Series, 3) | (MediaType::Season, 8) => {
            Some("Backdrop")
        }
        (MediaType::Movie, 16) | (MediaType::Series, 1) | (MediaType::Season, 6) => Some("Banner"),
        (MediaType::Movie, 24) | (MediaType::Series, 22) => Some("Art"),
        (MediaType::Movie, 25) | (MediaType::Series, 23) => Some("Logo"),
        _ => None,
    }
}

/// Normalize TVDB ISO 639-3 artwork language codes to BCP-47 tags so
/// `remote_image_score` ranks artwork languages accurately.
fn normalize_tvdb_language(raw: Option<&str>) -> Option<String> {
    let trimmed = non_empty_str(raw)?;
    let lower = trimmed.to_ascii_lowercase();
    let normalized = match lower.as_str() {
        "eng" | "en" => "en",
        "zho" | "chi" | "zh" | "zh-cn" | "zh-hans" | "chs" => "zh",
        "zhtw" | "zh-tw" | "zh-hant" | "cht" => "zh-TW",
        "zhhk" | "zh-hk" => "zh-HK",
        "jpn" | "ja" => "ja",
        "kor" | "ko" => "ko",
        "fra" | "fre" | "fr" => "fr",
        "deu" | "ger" | "de" => "de",
        "spa" | "es" => "es",
        "ita" | "it" => "it",
        "rus" | "ru" => "ru",
        "por" | "pt" => "pt",
        "pt-br" | "pob" => "pt-BR",
        "nld" | "dut" | "nl" => "nl",
        "pol" | "pl" => "pl",
        "swe" | "sv" => "sv",
        "nor" | "no" => "no",
        "dan" | "da" => "da",
        "fin" | "fi" => "fi",
        "tur" | "tr" => "tr",
        "ara" | "ar" => "ar",
        "heb" | "he" => "he",
        "tha" | "th" => "th",
        "vie" | "vi" => "vi",
        "hin" | "hi" => "hi",
        "ind" | "id" => "id",
        "ces" | "cze" | "cs" => "cs",
        "hun" | "hu" => "hu",
        "ukr" | "uk" => "uk",
        "ell" | "gre" | "el" => "el",
        "ron" | "rum" | "ro" => "ro",
        "yue" => "yue",
        _ => return Some(trimmed.to_owned()),
    };
    Some(normalized.to_owned())
}

fn map_tvdb_artworks(
    artworks: Vec<TvdbArtwork>,
    media_type: MediaType,
    provider_name: &str,
) -> Vec<RemoteImageResult> {
    artworks
        .into_iter()
        .filter_map(|a| {
            let url = non_empty_owned(a.image)?;
            let image_type = tvdb_artwork_type(media_type, a.artwork_type)?;
            Some(RemoteImageResult {
                url,
                thumbnail_url: non_empty_owned(a.thumbnail),
                image_type: image_type.into(),
                width: a.width,
                height: a.height,
                language: normalize_tvdb_language(a.language.as_deref()),
                provider_name: provider_name.into(),
                rating: a.score,
                vote_count: None,
            })
        })
        .collect()
}

#[derive(Debug, Default, Deserialize)]
struct TvdbCharacter {
    /// Character/role name in TVDB v4 (e.g. "Walter White")
    name: Option<String>,
    /// Real person name in TVDB v4 (e.g. "Bryan Cranston")
    #[serde(rename = "personName")]
    person_name: Option<String>,
    #[serde(rename = "peopleType")]
    people_type: Option<String>,
    /// TVDB v4 people type ID: 1 = Director, 3 = Actor
    #[serde(rename = "type")]
    char_type: Option<i32>,
    sort: Option<i64>,
    image: Option<String>,
    #[serde(rename = "personImgURL")]
    person_img_url: Option<String>,
    #[serde(rename = "peopleId")]
    people_id: Option<i64>,
}

fn parse_tvdb_characters(characters: &[TvdbCharacter]) -> (Vec<PersonInfo>, Vec<PersonInfo>) {
    let mut actors: Vec<(i64, PersonInfo)> = Vec::new();
    let mut directors: Vec<(i64, PersonInfo)> = Vec::new();
    for c in characters {
        let is_actor = c.char_type == Some(3)
            || c.people_type
                .as_deref()
                .is_some_and(|t| t.eq_ignore_ascii_case("Actor"));
        let is_director = c.char_type == Some(1)
            || c.people_type
                .as_deref()
                .is_some_and(|t| t.eq_ignore_ascii_case("Director"));
        if !is_actor && !is_director {
            continue;
        }
        let Some(person_name) = c
            .person_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
        else {
            continue;
        };
        let role = is_actor
            .then(|| {
                c.name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            })
            .flatten();
        let image_url = c
            .person_img_url
            .as_deref()
            .or(c.image.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let mut provider_ids = HashMap::new();
        if let Some(pid) = c.people_id {
            provider_ids.insert("TvdbPerson".into(), pid.to_string());
        }
        let sort_key = c.sort.unwrap_or(i64::MAX);
        let info = PersonInfo {
            name: person_name,
            role,
            order: c.sort.and_then(|v| i32::try_from(v).ok()),
            image_url,
            provider_ids,
        };
        if is_actor {
            actors.push((sort_key, info));
        } else if is_director {
            directors.push((sort_key, info));
        }
    }
    actors.sort_by_key(|(sort, _)| *sort);
    directors.sort_by_key(|(sort, _)| *sort);
    actors.truncate(MAX_TVDB_ACTORS);
    directors.truncate(MAX_TVDB_DIRECTORS);
    (
        actors.into_iter().map(|(_, info)| info).collect(),
        directors.into_iter().map(|(_, info)| info).collect(),
    )
}

#[cfg(test)]
mod shared_limiter_tests {
    use std::sync::Arc;

    use crate::provider::ProviderRateLimiter;

    use super::{TvdbCharacter, TvdbProvider, parse_tvdb_characters};

    #[test]
    fn uses_the_injected_rate_limiter() {
        let limiter = Arc::new(ProviderRateLimiter::new(2, std::time::Duration::ZERO));
        let provider = TvdbProvider::new(
            "key".into(),
            reqwest::Client::new(),
            limiter.clone(),
            Default::default(),
        );

        assert!(Arc::ptr_eq(&provider.http.rate_limiter, &limiter));
    }

    #[test]
    fn can_share_authentication_across_provider_instances() {
        let token = crate::provider::TvdbTokenCache::default();
        let provider = TvdbProvider::new(
            "key".into(),
            reqwest::Client::new(),
            Arc::new(ProviderRateLimiter::new(1, std::time::Duration::ZERO)),
            token.clone(),
        );

        assert!(Arc::ptr_eq(&provider.token, &token));
    }

    #[tokio::test]
    async fn stale_unauthorized_response_cannot_clear_a_new_login() -> anyhow::Result<()> {
        let slot = Arc::new(tokio::sync::OnceCell::new_with(Some(Arc::<str>::from(
            "same-jwt",
        ))));
        let cache = Arc::new(tokio::sync::RwLock::new(Some(("current".into(), slot))));
        let provider = TvdbProvider::new(
            "current".into(),
            reqwest::Client::new(),
            Arc::new(ProviderRateLimiter::new(1, std::time::Duration::ZERO)),
            cache.clone(),
        );
        let token = provider.get_token().await?;
        provider.invalidate_token(&Arc::from("same-jwt")).await?;
        assert!(cache.read().await.is_some());
        let mut other = provider.clone();
        other.api_key = "other".into();
        other.invalidate_token(&token).await?;
        assert!(cache.read().await.is_some());
        provider.invalidate_token(&token).await?;
        assert!(cache.read().await.is_none());
        Ok(())
    }

    #[test]
    fn translation_language_normalizes_regional_and_legacy_codes() {
        assert_eq!(TvdbProvider::translation_language(Some("zh-cn")), "zho");
        assert_eq!(TvdbProvider::translation_language(Some("ZH_Hant")), "zhtw");
        assert_eq!(TvdbProvider::translation_language(Some("zh-TW")), "zhtw");
        assert_eq!(TvdbProvider::translation_language(Some("zh-HK")), "zhtw");
        assert_eq!(
            TvdbProvider::translation_languages(Some("ZH_Hant")),
            ["zhtw", "zho", "eng"]
        );
        assert_eq!(
            TvdbProvider::translation_languages(Some("zh-CN")),
            ["zho", "zhtw", "eng"]
        );
        assert_eq!(TvdbProvider::translation_language(Some("en-US")), "eng");
        assert_eq!(TvdbProvider::translation_language(Some("fre")), "fra");
        assert_eq!(TvdbProvider::translation_language(Some("pt-BR")), "por");
    }

    #[test]
    fn translation_language_preserves_unknown_provider_codes() {
        assert_eq!(TvdbProvider::translation_language(Some("nld")), "nld");
    }

    #[test]
    fn parses_tvdb_v4_characters_for_actors_and_directors() {
        let characters: Vec<TvdbCharacter> = serde_json::from_value(serde_json::json!([
            {
                "type": 3,
                "peopleType": "Actor",
                "personName": "Bryan Cranston",
                "name": "Walter White",
                "sort": 1,
                "personImgURL": "https://artworks.thetvdb.com/bryan.jpg",
                "peopleId": 12345
            },
            {
                "type": 1,
                "peopleType": "Director",
                "personName": "Vince Gilligan",
                "name": null,
                "sort": 0,
                "peopleId": 67890
            }
        ]))
        .unwrap();

        let (actors, directors) = parse_tvdb_characters(&characters);
        assert_eq!(actors.len(), 1);
        assert_eq!(actors[0].name, "Bryan Cranston");
        assert_eq!(actors[0].role.as_deref(), Some("Walter White"));
        assert_eq!(
            actors[0].image_url.as_deref(),
            Some("https://artworks.thetvdb.com/bryan.jpg")
        );
        assert_eq!(
            actors[0].provider_ids.get("TvdbPerson").map(String::as_str),
            Some("12345")
        );

        assert_eq!(directors.len(), 1);
        assert_eq!(directors[0].name, "Vince Gilligan");
        assert!(directors[0].role.is_none());
    }

    #[test]
    fn login_backoff_escalates_expires_and_isolates_credentials() {
        use super::{
            TVDB_LOGIN_BACKOFF_INITIAL, TVDB_LOGIN_BACKOFF_MAX, TvdbLoginBackoff,
            tvdb_credential_hash,
        };
        use crate::error::MetadataError;

        let backoff = TvdbLoginBackoff::default();
        let bad_a = tvdb_credential_hash("broken-key-a");
        let good_b = tvdb_credential_hash("working-key-b");
        let mut now = tokio::time::Instant::now();

        // Cancellation never installs a login backoff.
        backoff.record_failure_at(bad_a, &MetadataError::Cancelled("cancelled".into()), now);
        assert!(backoff.check_at(&bad_a, now).is_ok());

        // First failure triggers initial backoff only for bad_a; good_b stays unaffected.
        backoff.record_failure_at(
            bad_a,
            &MetadataError::ValidationError("HTTP 401".into()),
            now,
        );
        assert!(matches!(
            backoff.check_at(&bad_a, now),
            Err(MetadataError::ValidationError(_))
        ));
        assert!(backoff.check_at(&good_b, now).is_ok());

        // Expiry permits retry, and a second consecutive failure escalates to 2x.
        now += TVDB_LOGIN_BACKOFF_INITIAL;
        assert!(backoff.check_at(&bad_a, now).is_ok());
        backoff.record_failure_at(bad_a, &MetadataError::BadGateway("empty token".into()), now);
        now += TVDB_LOGIN_BACKOFF_INITIAL;
        assert!(matches!(
            backoff.check_at(&bad_a, now),
            Err(MetadataError::BadGateway(_))
        ));
        now += TVDB_LOGIN_BACKOFF_INITIAL;
        assert!(backoff.check_at(&bad_a, now).is_ok());

        // Third failure caps at TVDB_LOGIN_BACKOFF_MAX; clear removes it immediately.
        backoff.record_failure_at(
            bad_a,
            &MetadataError::ValidationError("HTTP 401".into()),
            now,
        );
        now += TVDB_LOGIN_BACKOFF_MAX - std::time::Duration::from_secs(1);
        assert!(backoff.check_at(&bad_a, now).is_err());
        backoff.clear(&bad_a);
        assert!(backoff.check_at(&bad_a, now).is_ok());
    }

    async fn start_mock_tvdb_server(
        handler: impl Fn(&str, &str) -> (u16, String) + Send + Sync + 'static,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let handler = Arc::new(handler);
        let handle = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut socket);
                    let mut line = String::new();
                    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let mut parts = line.split_whitespace();
                    let method = parts.next().unwrap_or_default().to_owned();
                    let target = parts.next().unwrap_or_default().to_owned();
                    let mut content_length = 0usize;
                    loop {
                        let mut hdr = String::new();
                        if reader.read_line(&mut hdr).await.unwrap_or(0) == 0
                            || hdr == "\r\n"
                            || hdr == "\n"
                        {
                            break;
                        }
                        if let Some((k, v)) = hdr.split_once(':')
                            && k.trim().eq_ignore_ascii_case("content-length")
                        {
                            content_length = v.trim().parse().unwrap_or(0);
                        }
                    }
                    if content_length > 0 {
                        let mut body = vec![0u8; content_length];
                        let _ = reader.read_exact(&mut body).await;
                    }
                    drop(reader);
                    let (status, body) = handler(&method, &target);
                    let response = format!(
                        "HTTP/1.1 {status} Status\r\nConnection: close\r\n\
                         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        (base_url, handle)
    }

    fn tvdb_for_mock(base_url: &str) -> TvdbProvider {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let limiter = Arc::new(ProviderRateLimiter::new(2, std::time::Duration::ZERO));
        let mut provider = TvdbProvider::new(
            "test-key".into(),
            client.clone(),
            limiter.clone(),
            Default::default(),
        );
        provider.http = crate::provider::ProviderHttp::new("TVDB", base_url, client, limiter);
        provider
    }

    #[test]
    fn artwork_mapping_is_explicit_per_media_type_filters_blanks_and_normalizes_languages() {
        use super::{TvdbArtwork, map_tvdb_artworks};
        use crate::provider::MediaType;

        let movie_raw: Vec<TvdbArtwork> = serde_json::from_value(serde_json::json!([
            { "image": "https://img/poster.jpg", "thumbnail": "  ", "type": 14, "language": "zhtw", "width": 1000, "height": 1500, "score": 9.0 },
            { "image": "https://img/bg.jpg", "type": 15, "language": "   " },
            { "image": "https://img/banner.jpg", "type": 16, "language": "eng" },
            { "image": "https://img/art.png", "type": 24, "language": "jpn" },
            { "image": "https://img/logo.png", "type": 25, "language": "chi" },
            { "image": "https://img/unknown.jpg", "type": 2, "language": "eng" },
            { "image": "https://img/missing-type.jpg", "language": "eng" },
            { "image": "   ", "type": 14, "language": "eng" }
        ]))
        .unwrap();
        let movie_imgs = map_tvdb_artworks(movie_raw, MediaType::Movie, "TheTvDb");
        let movie_summary: Vec<_> = movie_imgs
            .iter()
            .map(|i| {
                (
                    i.image_type.as_str(),
                    i.language.as_deref(),
                    i.thumbnail_url.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            movie_summary,
            [
                ("Primary", Some("zh-TW"), None),
                ("Backdrop", None, None),
                ("Banner", Some("en"), None),
                ("Art", Some("ja"), None),
                ("Logo", Some("zh"), None),
            ]
        );

        let series_raw: Vec<TvdbArtwork> = serde_json::from_value(serde_json::json!([
            { "image": "https://img/s-poster.jpg", "type": 2, "language": "zho" },
            { "image": "https://img/s-bg.jpg", "type": 3, "language": "fra" },
            { "image": "https://img/s-banner.jpg", "type": 1, "language": "ger" },
            { "image": "https://img/s-art.png", "type": 22, "language": "kor" },
            { "image": "https://img/s-logo.png", "type": 23, "language": "spa" },
            { "image": "https://img/movie-poster-on-series.jpg", "type": 14, "language": "eng" }
        ]))
        .unwrap();
        let series_imgs = map_tvdb_artworks(series_raw, MediaType::Series, "TheTvDb");
        let series_summary: Vec<_> = series_imgs
            .iter()
            .map(|i| (i.image_type.as_str(), i.language.as_deref()))
            .collect();
        assert_eq!(
            series_summary,
            [
                ("Primary", Some("zh")),
                ("Backdrop", Some("fr")),
                ("Banner", Some("de")),
                ("Art", Some("ko")),
                ("Logo", Some("es")),
            ]
        );

        let season_raw: Vec<TvdbArtwork> = serde_json::from_value(serde_json::json!([
            { "image": "https://img/sea-poster.jpg", "type": 7, "language": "ita" },
            { "image": "https://img/sea-banner.jpg", "type": 6, "language": "rus" },
            { "image": "https://img/sea-bg.jpg", "type": 8, "language": "por" },
            { "image": "https://img/sea-unknown.jpg", "type": 99, "language": "eng" }
        ]))
        .unwrap();
        let season_imgs = map_tvdb_artworks(season_raw, MediaType::Season, "TheTvDb");
        let season_summary: Vec<_> = season_imgs
            .iter()
            .map(|i| (i.image_type.as_str(), i.language.as_deref()))
            .collect();
        assert_eq!(
            season_summary,
            [
                ("Primary", Some("it")),
                ("Banner", Some("ru")),
                ("Backdrop", Some("pt")),
            ]
        );
    }

    #[test]
    fn translations_ignore_blanks_and_fallback_zhtw_to_zho_and_eng() {
        use super::TvdbTranslationSet;

        let translations: TvdbTranslationSet = serde_json::from_value(serde_json::json!({
            "nameTranslations": [
                { "language": "zhtw", "name": "   " },
                { "language": "zho", "name": "简体标题" },
                { "language": "eng", "name": "English Title" }
            ],
            "overviewTranslations": [
                { "language": "zhtw", "overview": "" },
                { "language": "zho", "overview": "  \t " },
                { "language": "eng", "overview": "English Overview" }
            ]
        }))
        .unwrap();

        let zh_tw = TvdbProvider::translation_languages(Some("zh-TW"));
        assert_eq!(
            translations.localized_name_for(&zh_tw).as_deref(),
            Some("简体标题")
        );
        assert_eq!(
            translations.localized_overview_for(&zh_tw).as_deref(),
            Some("English Overview")
        );
    }

    #[test]
    fn parse_tvdb_characters_sorts_stably_and_caps_actors_and_directors() {
        use super::{MAX_TVDB_ACTORS, MAX_TVDB_DIRECTORS};

        let mut raw = vec![
            serde_json::json!({ "type": 3, "personName": "NoSort1" }),
            serde_json::json!({ "type": 3, "personName": "TieFirst", "sort": 2 }),
            serde_json::json!({ "type": 3, "personName": "Lead", "sort": 0 }),
            serde_json::json!({ "type": 3, "personName": "TieSecond", "sort": 2 }),
        ];
        for i in 10..70 {
            raw.push(serde_json::json!({
                "type": 3,
                "personName": format!("ExtraActor{i}"),
                "sort": i
            }));
        }
        for i in (0..15).rev() {
            raw.push(serde_json::json!({
                "type": 1,
                "personName": format!("Director{i}"),
                "sort": i
            }));
        }
        let characters: Vec<TvdbCharacter> =
            serde_json::from_value(serde_json::Value::Array(raw)).unwrap();
        let (actors, directors) = parse_tvdb_characters(&characters);

        assert_eq!(actors.len(), MAX_TVDB_ACTORS);
        assert_eq!(actors[0].name, "Lead");
        assert_eq!(actors[1].name, "TieFirst");
        assert_eq!(actors[2].name, "TieSecond");
        assert!(!actors.iter().any(|a| a.name == "NoSort1"));

        assert_eq!(directors.len(), MAX_TVDB_DIRECTORS);
        assert_eq!(directors[0].name, "Director0");
        assert_eq!(directors[9].name, "Director9");
    }

    #[tokio::test]
    async fn work_details_use_only_the_returned_tvdb_id() -> crate::error::ProviderResult<()> {
        use crate::provider::{MediaType, MetadataProvider};

        let (base_url, handle) = start_mock_tvdb_server(|method, target| match (method, target) {
            ("POST", "/login") => (200, r#"{"data":{"token":"jwt-test"}}"#.into()),
            (
                "GET",
                "/movies/23/extended?meta=translations" | "/series/23/extended?meta=translations",
            ) => (200, r#"{"data":{"id":99,"name":"Other work"}}"#.into()),
            (
                "GET",
                "/movies/24/extended?meta=translations" | "/series/24/extended?meta=translations",
            ) => (
                200,
                r#"{"data":{"name":"No ID","remoteIds":[{"sourceName":"IMDB","id":"tt123"}]}}"#
                    .into(),
            ),
            _ => (404, r#"{"data":null}"#.into()),
        })
        .await;
        let provider = tvdb_for_mock(&base_url);
        for kind in [MediaType::Movie, MediaType::Series] {
            let other = provider.get_metadata("23", kind, None).await?;
            assert_eq!(other.provider_ids["Tvdb"], "99");
            let missing = provider.get_metadata("24", kind, None).await?;
            assert!(!missing.provider_ids.contains_key("Tvdb"));
            assert_eq!(missing.provider_ids["Imdb"], "tt123");
        }
        handle.abort();
        Ok(())
    }

    #[tokio::test]
    async fn movie_translations_season_aired_min_and_id_only_search_work()
    -> crate::error::ProviderResult<()> {
        use crate::provider::{MediaType, MetadataProvider, MetadataSearchQuery};
        use std::collections::HashMap;

        let (base_url, handle) = start_mock_tvdb_server(|method, target| match (method, target) {
            ("POST", "/login") => (200, r#"{"data":{"token":"jwt-test"}}"#.into()),
            ("GET", "/movies/100/extended?meta=translations") => (
                200,
                serde_json::json!({
                    "data": {
                        "name": "Original Movie",
                        "overview": "Original Overview",
                        "image": "https://img/movie.jpg",
                        "year": "2024",
                        "score": 8.4,
                        "translations": {
                            "nameTranslations": [
                                { "language": "zhtw", "name": "繁體電影" },
                                { "language": "zho", "name": "简体电影" }
                            ],
                            "overviewTranslations": [
                                { "language": "zhtw", "overview": "   " },
                                { "language": "zho", "overview": "简体简介" }
                            ]
                        }
                    }
                })
                .to_string(),
            ),
            ("GET", "/seasons/200/extended?meta=translations") => (
                200,
                serde_json::json!({
                    "data": {
                        "name": "Season 1",
                        "number": 1,
                        "episodes": [
                            { "aired": "" },
                            { "aired": "   " },
                            { "aired": "2024-05-10" },
                            { "aired": "2024-03-01" }
                        ]
                    }
                })
                .to_string(),
            ),
            ("GET", "/series/81189/extended?meta=translations") => (
                200,
                serde_json::json!({
                    "data": {
                        "id": 81189,
                        "name": "Breaking Bad",
                        "overview": "Chemistry teacher",
                        "image": "https://img/bb.jpg",
                        "firstAired": "2008-01-20",
                        "remoteIds": [{ "sourceName": "IMDB", "id": "tt0903747" }]
                    }
                })
                .to_string(),
            ),
            ("GET", "/search?remote_id=tt0903747&type=series") => (
                200,
                serde_json::json!({
                    "data": [{
                        "tvdb_id": "81189",
                        "name": "Breaking Bad",
                        "year": "2008"
                    }]
                })
                .to_string(),
            ),
            ("GET", "/seasons/200/extended") => (
                200,
                serde_json::json!({
                    "data": {
                        "image": "https://img/season-fallback.jpg",
                        "artwork": [
                            { "image": "https://img/s1-poster.jpg", "type": 7, "language": "zho" },
                            { "image": "https://img/s1-banner.jpg", "type": 6, "language": "eng" },
                            { "image": "https://img/s1-unknown.jpg", "type": 99, "language": "eng" }
                        ]
                    }
                })
                .to_string(),
            ),
            _ => (404, r#"{"data":null}"#.into()),
        })
        .await;

        let provider = tvdb_for_mock(&base_url);

        let movie = provider
            .get_metadata("100", MediaType::Movie, Some("zh-TW"))
            .await?;
        assert_eq!(movie.title.as_deref(), Some("繁體電影"));
        assert_eq!(movie.overview.as_deref(), Some("简体简介"));

        let season = provider
            .get_metadata("200", MediaType::Season, Some("zh-CN"))
            .await?;
        assert_eq!(season.premiere_date.as_deref(), Some("2024-03-01"));

        let by_tvdb = provider
            .search(&MetadataSearchQuery {
                name: String::new(),
                media_type: Some(MediaType::Series),
                provider_ids: HashMap::from([("Tvdb".into(), "81189".into())]),
                ..Default::default()
            })
            .await?;
        assert_eq!(by_tvdb.len(), 1);
        assert_eq!(by_tvdb[0].external_id, "81189");
        assert_eq!(by_tvdb[0].name, "Breaking Bad");
        assert_eq!(by_tvdb[0].image_url.as_deref(), Some("https://img/bb.jpg"));
        assert_eq!(
            by_tvdb[0].provider_ids.get("Imdb").map(String::as_str),
            Some("tt0903747")
        );

        let by_imdb = provider
            .search(&MetadataSearchQuery {
                name: String::new(),
                media_type: Some(MediaType::Series),
                provider_ids: HashMap::from([("Imdb".into(), "tt0903747".into())]),
                ..Default::default()
            })
            .await?;
        assert_eq!(by_imdb.len(), 1);
        assert_eq!(by_imdb[0].external_id, "81189");
        assert_eq!(
            by_imdb[0].provider_ids.get("Imdb").map(String::as_str),
            Some("tt0903747")
        );

        let season_imgs = provider.get_images("200", MediaType::Season).await?;
        assert_eq!(season_imgs.len(), 2);
        assert_eq!(season_imgs[0].image_type, "Primary");
        assert_eq!(season_imgs[0].language.as_deref(), Some("zh"));
        assert_eq!(season_imgs[1].image_type, "Banner");
        assert_eq!(season_imgs[1].language.as_deref(), Some("en"));

        handle.abort();
        Ok(())
    }
}
