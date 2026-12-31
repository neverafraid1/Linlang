//! TMDB (The Movie Database) metadata provider.
//!
//! API docs: https://developer.themoviedb.org/docs

use std::collections::HashMap;
use std::sync::Arc;

use crate::error::{MetadataError, ProviderResult};
use crate::provider::ProviderRateLimiter;
use async_trait::async_trait;
use futures_util::{StreamExt, TryStreamExt, stream};
use reqwest::Method;
use serde::Deserialize;

use crate::provider::{
    EpisodeCatalogEntry, MIN_AUTO_MATCH_SCORE, MediaType, MetadataProvider, MetadataResult,
    MetadataSearchQuery, MetadataSearchResult, PersonInfo, ProviderHttp, RemoteImageResult,
    provider_year, score_search_result, validate_numeric_external_id,
};

const TMDB_BASE: &str = "https://api.themoviedb.org/3";
const TMDB_IMAGE_BASE: &str = "https://image.tmdb.org/t/p";

// Required arrays and coordinates distinguish a complete empty catalogue
// from a truncated response. Any failed season invalidates the whole lookup.
#[derive(Deserialize)]
struct CatalogSeries {
    seasons: Vec<CatalogSeason>,
    number_of_seasons: Option<usize>,
    number_of_episodes: Option<usize>,
}

#[derive(Deserialize)]
struct CatalogSeason {
    season_number: i32,
    episode_count: Option<usize>,
}

#[derive(Deserialize)]
struct CatalogSeasonDetail {
    episodes: Vec<CatalogEpisode>,
}

#[derive(Deserialize)]
struct CatalogEpisode {
    name: Option<String>,
    overview: Option<String>,
    air_date: Option<String>,
    season_number: i32,
    episode_number: i32,
}

impl CatalogSeries {
    fn validated_seasons(mut self) -> ProviderResult<Vec<CatalogSeason>> {
        self.seasons.sort_by_key(|season| season.season_number);
        let regular = self.seasons.iter().filter(|s| s.season_number > 0).count();
        if self.number_of_seasons.is_some_and(|count| count != regular)
            || self.seasons.iter().any(|s| s.season_number < 0)
            || self
                .seasons
                .windows(2)
                .any(|pair| pair[0].season_number == pair[1].season_number)
        {
            return Err(MetadataError::BadGateway("Invalid TMDB season list".into()));
        }
        Ok(self.seasons)
    }
}

impl CatalogSeasonDetail {
    fn into_entries(self, season: &CatalogSeason) -> ProviderResult<Vec<EpisodeCatalogEntry>> {
        if season
            .episode_count
            .is_some_and(|n| n != self.episodes.len())
            || self
                .episodes
                .iter()
                .any(|episode| episode.season_number != season.season_number)
        {
            return Err(MetadataError::BadGateway(format!(
                "Incomplete TMDB season {}",
                season.season_number
            )));
        }
        Ok(self
            .episodes
            .into_iter()
            .map(|episode| EpisodeCatalogEntry {
                season_number: episode.season_number,
                episode_number: episode.episode_number,
                production_year: provider_year(None, episode.air_date.as_deref()),
                name: episode.name,
                overview: episode.overview,
                premiere_date: episode.air_date,
            })
            .collect())
    }
}

#[derive(Deserialize)]
struct TmdbResults<T> {
    results: Vec<T>,
}

#[derive(Deserialize)]
struct TmdbImage {
    file_path: String,
    width: Option<u32>,
    height: Option<u32>,
    iso_639_1: Option<String>,
    vote_average: Option<f64>,
    vote_count: Option<u32>,
}

#[derive(Deserialize)]
struct TmdbSearchItem {
    id: i64,
    title: Option<String>,
    name: Option<String>,
    original_title: Option<String>,
    original_name: Option<String>,
    overview: Option<String>,
    release_date: Option<String>,
    first_air_date: Option<String>,
    poster_path: Option<String>,
    profile_path: Option<String>,
}

#[derive(Deserialize)]
struct TmdbCastMember {
    name: String,
    character: Option<String>,
    order: Option<i32>,
    profile_path: Option<String>,
    id: i64,
}

#[derive(Deserialize)]
struct TmdbCrewMember {
    name: String,
    job: Option<String>,
    profile_path: Option<String>,
    id: i64,
}

#[derive(Deserialize)]
struct TmdbEpisodeDetail {
    id: i64,
    name: Option<String>,
    overview: Option<String>,
    air_date: Option<String>,
    still_path: Option<String>,
    runtime: Option<i32>,
    vote_average: Option<f32>,
    season_number: Option<i32>,
    episode_number: i32,
    #[serde(default)]
    guest_stars: Vec<TmdbCastMember>,
    #[serde(default)]
    crew: Vec<TmdbCrewMember>,
    external_ids: Option<TmdbEpisodeExternalIds>,
}

#[derive(Deserialize)]
struct TmdbEpisodeExternalIds {
    imdb_id: Option<String>,
    tvdb_id: Option<i64>,
}

impl TmdbEpisodeDetail {
    fn into_metadata(self, series_id: &str, season: i32) -> MetadataResult {
        let mut provider_ids = HashMap::from([
            ("Tmdb".into(), self.id.to_string()),
            ("TmdbSeries".into(), series_id.to_owned()),
        ]);
        if let Some(ext) = self.external_ids {
            if let Some(imdb) = ext.imdb_id {
                provider_ids.insert("Imdb".into(), imdb);
            }
            if let Some(tvdb) = ext.tvdb_id {
                provider_ids.insert("Tvdb".into(), tvdb.to_string());
            }
        }
        let (actors, directors, writers) = map_tmdb_credits(self.guest_stars, self.crew);
        MetadataResult {
            title: self.name,
            overview: self.overview,
            year: provider_year(None, self.air_date.as_deref()),
            premiere_date: self.air_date,
            primary_image_url: self
                .still_path
                .filter(|path| !path.is_empty())
                .map(|path| tmdb_image_url(&path, "original")),
            runtime_minutes: tmdb_runtime_minutes(self.runtime),
            community_rating: tmdb_community_rating(self.vote_average),
            season_number: Some(season),
            episode_number: Some(self.episode_number),
            actors,
            directors,
            writers,
            provider_ids,
            ..Default::default()
        }
    }

    fn needs_text(&self) -> bool {
        self.name.as_deref().is_none_or(|v| v.trim().is_empty())
            || self.overview.as_deref().is_none_or(|v| v.trim().is_empty())
    }

    fn fill_text(&mut self, fallback: Self) {
        if self.name.as_deref().is_none_or(|v| v.trim().is_empty()) {
            self.name = fallback.name;
        }
        if self.overview.as_deref().is_none_or(|v| v.trim().is_empty()) {
            self.overview = fallback.overview;
        }
    }
}

#[derive(Deserialize, Default)]
struct TmdbFallbackText {
    title: Option<String>,
    name: Option<String>,
    overview: Option<String>,
    tagline: Option<String>,
}

fn tmdb_image_url(path: &str, size: &str) -> String {
    format!("{TMDB_IMAGE_BASE}/{size}{path}")
}

fn tmdb_community_rating(score: Option<f32>) -> Option<f32> {
    score.filter(|value| value.is_finite() && *value > 0.0 && *value <= 10.0)
}

fn tmdb_runtime_minutes(runtime: Option<i32>) -> Option<i32> {
    runtime.filter(|minutes| *minutes > 0)
}

fn push_tmdb_images(
    out: &mut Vec<RemoteImageResult>,
    images: Vec<TmdbImage>,
    image_type: &str,
    thumb_size: &str,
    provider_name: &str,
) {
    for img in images {
        out.push(RemoteImageResult {
            url: tmdb_image_url(&img.file_path, "original"),
            thumbnail_url: Some(tmdb_image_url(&img.file_path, thumb_size)),
            image_type: image_type.into(),
            width: img.width,
            height: img.height,
            language: img.iso_639_1,
            provider_name: provider_name.into(),
            rating: img.vote_average,
            vote_count: img.vote_count,
        });
    }
}

fn tmdb_person_info(
    id: i64,
    name: String,
    role: Option<String>,
    order: Option<i32>,
    profile_path: Option<&str>,
) -> PersonInfo {
    PersonInfo {
        name,
        role,
        order,
        image_url: profile_path.map(|p| tmdb_image_url(p, "w185")),
        provider_ids: HashMap::from([("Tmdb".into(), id.to_string())]),
    }
}

fn map_tmdb_credits(
    cast: Vec<TmdbCastMember>,
    crew: Vec<TmdbCrewMember>,
) -> (Vec<PersonInfo>, Vec<PersonInfo>, Vec<PersonInfo>) {
    let actors = cast
        .into_iter()
        .take(20)
        .map(|c| {
            tmdb_person_info(
                c.id,
                c.name,
                c.character,
                c.order,
                c.profile_path.as_deref(),
            )
        })
        .collect();
    let directors = crew
        .iter()
        .filter(|c| c.job.as_deref() == Some("Director"))
        .map(|c| {
            tmdb_person_info(
                c.id,
                c.name.clone(),
                Some("Director".into()),
                None,
                c.profile_path.as_deref(),
            )
        })
        .collect();
    let writers = crew
        .iter()
        .filter(|c| {
            matches!(
                c.job.as_deref(),
                Some("Writer") | Some("Screenplay") | Some("Story")
            )
        })
        .map(|c| {
            tmdb_person_info(
                c.id,
                c.name.clone(),
                c.job.clone(),
                None,
                c.profile_path.as_deref(),
            )
        })
        .collect();
    (actors, directors, writers)
}

fn into_search_result(
    item: TmdbSearchItem,
    provider_name: &str,
    extra_imdb_id: Option<&str>,
) -> MetadataSearchResult {
    let name = item.title.or(item.name).unwrap_or_default();
    let original_name = item.original_title.or(item.original_name);
    let premiere_date = item.release_date.or(item.first_air_date);
    let year = provider_year(None, premiere_date.as_deref());
    let image_url = item
        .poster_path
        .as_deref()
        .or(item.profile_path.as_deref())
        .map(|p| tmdb_image_url(p, "original"));
    let mut provider_ids = HashMap::from([("Tmdb".into(), item.id.to_string())]);
    if let Some(imdb_id) = extra_imdb_id {
        provider_ids.insert("Imdb".into(), imdb_id.to_string());
    }
    MetadataSearchResult {
        provider_name: provider_name.into(),
        external_id: item.id.to_string(),
        name,
        original_name,
        alternate_names: Vec::new(),
        year,
        premiere_date,
        overview: item.overview,
        image_url,
        provider_ids,
    }
}

#[derive(Clone)]
pub struct TmdbProvider {
    pub(crate) http: ProviderHttp,
    api_key: String,
    /// true = JWT Bearer token (v4 Read Access Token)
    /// false = v3 API key (short string, use ?api_key= param)
    use_bearer: bool,
    language: String,
    country_code: String,
}

impl TmdbProvider {
    pub(crate) fn new(
        api_key: String,
        client: reqwest::Client,
        rate_limiter: Arc<ProviderRateLimiter>,
    ) -> Self {
        let use_bearer = api_key.starts_with("eyJ");
        Self {
            http: ProviderHttp::new("TMDB", TMDB_BASE, client, rate_limiter),
            api_key,
            use_bearer,
            language: "zh-CN".into(),
            country_code: "US".into(),
        }
    }

    pub fn with_language(mut self, language: impl Into<String>) -> Self {
        let lang = language.into();
        if !lang.trim().is_empty() {
            self.language = lang;
        }
        self
    }

    pub fn with_country(mut self, country_code: impl Into<String>) -> Self {
        let country = country_code.into();
        let trimmed = country.trim();
        if !trimmed.is_empty() {
            self.country_code = trimmed.to_ascii_uppercase();
        }
        self
    }

    pub fn with_cancellation(mut self, cancel_rx: tokio::sync::watch::Receiver<bool>) -> Self {
        self.http.cancel_rx = Some(cancel_rx);
        self
    }

    /// Prepare a cloned TMDB provider for background person enrichment:
    /// re-enable shared 24h response caching, detach any foreground
    /// task-scoped cache so background fetches neither evict foreground
    /// entries nor pin task memory, and bind the enrichment worker's
    /// cancellation receiver.
    pub fn for_background_enrichment(
        mut self,
        cancel_rx: tokio::sync::watch::Receiver<bool>,
    ) -> Self {
        self.http.for_background_enrichment(cancel_rx);
        self
    }

    pub fn cancel_rx(&self) -> Option<&tokio::sync::watch::Receiver<bool>> {
        self.http.cancel_rx.as_ref()
    }

    async fn get<T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        params: &[(&str, &str)],
    ) -> ProviderResult<T> {
        let request = self
            .http
            .send_with_rate_limit_retry(Method::GET, path, |request| {
                let request = if self.use_bearer {
                    request.bearer_auth(&self.api_key)
                } else {
                    request.query(&[("api_key", &self.api_key)])
                };
                request.query(params)
            });
        self.http.cached_get(path, params, request).await
    }

    fn image_url(path: &str, size: &str) -> String {
        tmdb_image_url(path, size)
    }

    async fn supplement_search_aliases(
        &self,
        endpoint: &str,
        query: &MetadataSearchQuery,
        media_type: MediaType,
        search_language: &str,
        base_params: &[(&str, &str)],
        results: &mut Vec<MetadataSearchResult>,
    ) -> ProviderResult<()> {
        let lang_lower = search_language.to_ascii_lowercase();
        if !lang_lower.starts_with("en") && query.name.bytes().any(|b| b.is_ascii_alphabetic()) {
            self.merge_localized_search_aliases(endpoint, base_params, "en-US", results)
                .await?;
            if has_confident_search_hit(query, results) {
                return Ok(());
            }
        }
        if emby_core::chinese::contains_hanzi(&query.name) {
            let alt_zh = if lang_lower == "zh-tw" || lang_lower == "zh-hk" {
                "zh-CN"
            } else {
                "zh-TW"
            };
            self.merge_localized_search_aliases(endpoint, base_params, alt_zh, results)
                .await?;
            if has_confident_search_hit(query, results) {
                return Ok(());
            }
        }
        if matches!(media_type, MediaType::Movie | MediaType::Series) {
            self.merge_alternative_title_aliases(query, media_type, results)
                .await?;
        }
        Ok(())
    }

    async fn merge_localized_search_aliases(
        &self,
        endpoint: &str,
        base_params: &[(&str, &str)],
        language: &str,
        results: &mut Vec<MetadataSearchResult>,
    ) -> ProviderResult<()> {
        let params: Vec<(&str, &str)> = base_params
            .iter()
            .map(|&(key, val)| {
                if key == "language" {
                    (key, language)
                } else {
                    (key, val)
                }
            })
            .collect();
        let resp = match self
            .get::<TmdbResults<TmdbSearchItem>>(endpoint, &params)
            .await
        {
            Ok(resp) => resp,
            Err(MetadataError::NotFound(_)) => return Ok(()),
            Err(error) => return Err(error),
        };
        for item in resp.results {
            let id = item.id.to_string();
            let extra_names: Vec<String> = [
                item.title.as_deref(),
                item.name.as_deref(),
                item.original_title.as_deref(),
                item.original_name.as_deref(),
            ]
            .into_iter()
            .flatten()
            .filter(|name| !name.trim().is_empty())
            .map(str::to_string)
            .collect();
            if let Some(existing) = results.iter_mut().find(|entry| entry.external_id == id) {
                existing.alternate_names.extend(extra_names);
            } else {
                results.push(into_search_result(item, self.name(), None));
            }
        }
        Ok(())
    }

    async fn merge_alternative_title_aliases(
        &self,
        query: &MetadataSearchQuery,
        media_type: MediaType,
        results: &mut [MetadataSearchResult],
    ) -> ProviderResult<()> {
        #[derive(Deserialize)]
        struct AlternativeTitle {
            title: String,
        }
        #[derive(Deserialize, Default)]
        struct AlternativeTitlesResponse {
            #[serde(default)]
            titles: Vec<AlternativeTitle>,
            #[serde(default)]
            results: Vec<AlternativeTitle>,
        }

        let prefix = match media_type {
            MediaType::Movie => "movie",
            MediaType::Series => "tv",
            _ => return Ok(()),
        };
        // Finish the bounded sample: the second alias may tie or outrank the first.
        for index in alternative_title_candidate_indices(query, results) {
            let Ok(id) = validate_numeric_external_id(&results[index].external_id, "TMDB") else {
                continue;
            };
            let path = format!("/{prefix}/{id}/alternative_titles");
            let resp = match self.get::<AlternativeTitlesResponse>(&path, &[]).await {
                Ok(resp) => resp,
                Err(MetadataError::NotFound(_)) => continue,
                Err(error) => return Err(error),
            };
            results[index].alternate_names.extend(
                resp.titles
                    .into_iter()
                    .chain(resp.results)
                    .map(|entry| entry.title)
                    .filter(|title| !title.trim().is_empty()),
            );
        }
        Ok(())
    }

    async fn backfill_fallback_text(
        &self,
        endpoint: &str,
        language: &str,
        title: Option<&mut Option<String>>,
        name: &mut Option<String>,
        overview: &mut Option<String>,
        mut tagline: Option<&mut Option<String>>,
    ) -> ProviderResult<()> {
        let mut title = title;
        for fallback_lang in fallback_languages(language) {
            let current_title = title
                .as_deref()
                .and_then(Option::as_deref)
                .or(name.as_deref());
            let needs_title = current_title.is_none_or(|v| v.trim().is_empty());
            let needs_overview = overview.as_deref().is_none_or(|v| v.trim().is_empty());
            let needs_tagline = tagline
                .as_deref()
                .is_some_and(|t| t.as_deref().is_none_or(|v| v.trim().is_empty()));
            if !needs_title && !needs_overview {
                break;
            }
            let fallback = match self
                .get::<TmdbFallbackText>(endpoint, &[("language", fallback_lang)])
                .await
            {
                Ok(fallback) => fallback,
                Err(error) if error.is_cancelled() => return Err(error),
                Err(_) => continue,
            };
            if needs_title {
                if let Some(slot) = title.as_deref_mut()
                    && let Some(t) = fallback.title.filter(|v| !v.trim().is_empty())
                {
                    *slot = Some(t);
                } else if let Some(n) = fallback.name.filter(|v| !v.trim().is_empty()) {
                    *name = Some(n);
                }
            }
            if needs_overview && let Some(ov) = fallback.overview.filter(|v| !v.trim().is_empty()) {
                *overview = Some(ov);
            }
            if needs_tagline
                && let Some(slot) = tagline.as_deref_mut()
                && let Some(tl) = fallback.tagline.filter(|v| !v.trim().is_empty())
            {
                *slot = Some(tl);
            }
        }
        Ok(())
    }

    /// TMDB exposes movie collections through a separate API family. They are
    /// Emby BoxSet items, not ordinary movies, so keep this explicit rather
    /// than pretending a collection is a film during metadata application.
    pub async fn search_collection(
        &self,
        query: &MetadataSearchQuery,
    ) -> ProviderResult<Vec<MetadataSearchResult>> {
        #[derive(Deserialize)]
        struct TmdbCollectionSearchItem {
            id: i64,
            name: Option<String>,
            overview: Option<String>,
            poster_path: Option<String>,
        }

        let normalized_query = query.name.replace('：', ":");
        let params = [
            ("query", normalized_query.as_str()),
            ("language", self.language.as_str()),
        ];
        let response: TmdbResults<TmdbCollectionSearchItem> =
            self.get("/search/collection", &params).await?;

        Ok(response
            .results
            .into_iter()
            .map(|item| {
                let mut provider_ids = HashMap::new();
                provider_ids.insert("Tmdb".into(), item.id.to_string());
                MetadataSearchResult {
                    provider_name: self.name().into(),
                    external_id: item.id.to_string(),
                    name: item.name.unwrap_or_default(),
                    original_name: None,
                    alternate_names: Vec::new(),
                    year: None,
                    premiere_date: None,
                    overview: item.overview,
                    image_url: item
                        .poster_path
                        .as_deref()
                        .map(|path| Self::image_url(path, "original")),
                    provider_ids,
                }
            })
            .collect())
    }

    pub async fn get_collection_metadata(
        &self,
        external_id: &str,
        language: Option<&str>,
    ) -> ProviderResult<MetadataResult> {
        let external_id = validate_numeric_external_id(external_id, "TMDB collection")?;
        #[derive(Deserialize)]
        struct TmdbCollectionDetail {
            id: i64,
            name: Option<String>,
            overview: Option<String>,
        }

        let language = language.unwrap_or(&self.language);
        let endpoint = format!("/collection/{external_id}");
        let detail: TmdbCollectionDetail = self.get(&endpoint, &[("language", language)]).await?;
        let mut provider_ids = HashMap::new();
        provider_ids.insert("Tmdb".into(), detail.id.to_string());

        Ok(MetadataResult {
            title: detail.name,
            overview: detail.overview,
            provider_ids,
            ..Default::default()
        })
    }

    pub async fn get_collection_images(
        &self,
        external_id: &str,
    ) -> ProviderResult<Vec<RemoteImageResult>> {
        let external_id = validate_numeric_external_id(external_id, "TMDB collection")?;
        #[derive(Deserialize)]
        struct ImagesResponse {
            #[serde(default)]
            posters: Vec<TmdbImage>,
            #[serde(default)]
            backdrops: Vec<TmdbImage>,
        }

        let endpoint = format!("/collection/{external_id}/images");
        let response: ImagesResponse = self.get(&endpoint, &[]).await?;
        let mut images = Vec::with_capacity(response.posters.len() + response.backdrops.len());
        push_tmdb_images(
            &mut images,
            response.posters,
            "Primary",
            "w500",
            self.name(),
        );
        push_tmdb_images(
            &mut images,
            response.backdrops,
            "Backdrop",
            "w1280",
            self.name(),
        );
        Ok(images)
    }

    fn parse_season_external_id(external_id: &str) -> ProviderResult<(&str, &str)> {
        let parts: Vec<&str> = external_id
            .split([':', '/', '|'])
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if parts.len() != 2 {
            return Err(MetadataError::ValidationError(
                "TMDB season id must be series_id:season_number".into(),
            ));
        }
        Ok((
            validate_numeric_external_id(parts[0], "TMDB series")?,
            validate_numeric_external_id(parts[1], "TMDB season")?,
        ))
    }

    fn parse_episode_external_id(external_id: &str) -> ProviderResult<(&str, &str, &str)> {
        let parts: Vec<&str> = external_id
            .split([':', '/', '|'])
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if parts.len() != 3 {
            return Err(MetadataError::ValidationError(
                "TMDB episode id must be series_id:season_number:episode_number".into(),
            ));
        }
        Ok((
            validate_numeric_external_id(parts[0], "TMDB series")?,
            validate_numeric_external_id(parts[1], "TMDB season")?,
            validate_numeric_external_id(parts[2], "TMDB episode")?,
        ))
    }

    async fn get_season_metadata(
        &self,
        external_id: &str,
        language: &str,
    ) -> ProviderResult<MetadataResult> {
        let (series_id, season_number) = Self::parse_season_external_id(external_id)?;
        let endpoint = format!("/tv/{series_id}/season/{season_number}");
        #[derive(Deserialize, Default)]
        struct TmdbSeasonDetail {
            id: i64,
            name: Option<String>,
            overview: Option<String>,
            air_date: Option<String>,
            season_number: Option<i32>,
            external_ids: Option<TmdbExternalIds>,
        }
        #[derive(Deserialize, Default)]
        struct TmdbExternalIds {
            tvdb_id: Option<i64>,
        }

        let mut detail: TmdbSeasonDetail = self.season_json(&endpoint, language).await?;
        self.backfill_fallback_text(
            &endpoint,
            language,
            None,
            &mut detail.name,
            &mut detail.overview,
            None,
        )
        .await?;
        let mut provider_ids = HashMap::new();
        provider_ids.insert("Tmdb".into(), detail.id.to_string());
        provider_ids.insert("TmdbSeries".into(), series_id.to_string());
        if let Some(ext) = detail.external_ids
            && let Some(tvdb) = ext.tvdb_id
        {
            provider_ids.insert("Tvdb".into(), tvdb.to_string());
        }

        Ok(MetadataResult {
            title: detail.name,
            overview: detail.overview,
            premiere_date: detail.air_date,
            season_number: detail.season_number,
            provider_ids,
            ..Default::default()
        })
    }

    // Use identical params for season, episode and catalogue reads. The cache
    // holds the original JSON so each consumer can deserialize its own fields.
    async fn season_json<T: for<'de> Deserialize<'de>>(
        &self,
        endpoint: &str,
        language: &str,
    ) -> ProviderResult<T> {
        self.get(
            endpoint,
            &[
                ("language", language),
                ("append_to_response", "external_ids"),
            ],
        )
        .await
    }

    async fn get_episode_details(
        &self,
        endpoint: &str,
        season: i32,
        episode: i32,
        language: &str,
    ) -> ProviderResult<TmdbEpisodeDetail> {
        #[derive(Deserialize)]
        struct Season {
            season_number: Option<i32>,
            episodes: Vec<TmdbEpisodeDetail>,
        }

        let batch: Season = self.season_json(endpoint, language).await?;
        if batch.season_number.is_some_and(|number| number != season) {
            return Err(MetadataError::BadGateway(
                "Unexpected TMDB season number".into(),
            ));
        }
        batch
            .episodes
            .into_iter()
            .find(|entry| {
                entry.episode_number == episode
                    && entry.season_number.is_none_or(|number| number == season)
            })
            .ok_or_else(|| {
                MetadataError::NotFound(format!("Missing TMDB episode {season}x{episode}"))
            })
    }

    async fn get_episode_metadata(
        &self,
        external_id: &str,
        language: &str,
    ) -> ProviderResult<MetadataResult> {
        let (series_id, season, episode) = Self::parse_episode_external_id(external_id)?;
        let season = season
            .parse::<i32>()
            .map_err(|_| MetadataError::ValidationError("Invalid TMDB season".into()))?;
        let episode = episode
            .parse::<i32>()
            .map_err(|_| MetadataError::ValidationError("Invalid TMDB episode".into()))?;
        let endpoint = format!("/tv/{series_id}/season/{season}");
        let mut detail = self
            .get_episode_details(&endpoint, season, episode, language)
            .await?;
        for lang in fallback_languages(language) {
            if !detail.needs_text() {
                break;
            }
            match self
                .get_episode_details(&endpoint, season, episode, lang)
                .await
            {
                Ok(other) if other.id == detail.id => detail.fill_text(other),
                Ok(_) => {}
                Err(error) if error.is_cancelled() => return Err(error),
                Err(_) => {}
            }
        }
        Ok(detail.into_metadata(series_id, season))
    }
}

fn localize_tmdb_genre(id: i64, fallback: &str, language: &str) -> String {
    if !language
        .split(['-', '_'])
        .next()
        .is_some_and(|lang| lang.eq_ignore_ascii_case("zh"))
    {
        return fallback.to_string();
    }

    match id {
        28 => "动作",
        12 => "冒险",
        16 => "动画",
        35 => "喜剧",
        80 => "犯罪",
        99 => "纪录",
        18 => "剧情",
        10751 => "家庭",
        14 => "奇幻",
        36 => "历史",
        27 => "恐怖",
        10402 => "音乐",
        9648 => "悬疑",
        10749 => "爱情",
        878 => "科幻",
        10770 => "电视电影",
        53 => "惊悚",
        10752 => "战争",
        37 => "西部",
        10759 => "动作冒险",
        10762 => "儿童",
        10763 => "新闻",
        10764 => "真人秀",
        10765 => "科幻奇幻",
        10766 => "肥皂剧",
        10767 => "脱口秀",
        10768 => "战争政治",
        _ => fallback,
    }
    .to_string()
}

#[async_trait]
impl MetadataProvider for TmdbProvider {
    fn tmdb_collection_provider(&self) -> Option<&Self> {
        Some(self)
    }

    fn cancel_rx(&self) -> Option<&tokio::sync::watch::Receiver<bool>> {
        self.http.cancel_rx.as_ref()
    }

    fn name(&self) -> &str {
        "TheMovieDb"
    }
    fn priority(&self) -> u32 {
        2
    }

    fn supports(&self, media_type: MediaType) -> bool {
        matches!(
            media_type,
            MediaType::Movie
                | MediaType::Series
                | MediaType::Season
                | MediaType::Episode
                | MediaType::Person
        )
    }

    async fn search(
        &self,
        query: &MetadataSearchQuery,
    ) -> ProviderResult<Vec<MetadataSearchResult>> {
        let media_type = query.media_type.unwrap_or(MediaType::Movie);
        let search_language = query.language.as_deref().unwrap_or(&self.language);

        // Support direct manual identification by ProviderIds (Tmdb / Imdb),
        // even when Name is left blank in Emby / WebUI Identify dialogs.
        if let Some(tmdb_id) = query
            .provider_ids
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("tmdb"))
            .map(|(_, v)| v.trim())
            .filter(|v| !v.is_empty())
        {
            match self
                .get_metadata(tmdb_id, media_type, Some(search_language))
                .await
            {
                Ok(meta) => {
                    let external_id = meta
                        .provider_ids
                        .get("Tmdb")
                        .cloned()
                        .unwrap_or_else(|| tmdb_id.to_string());
                    return Ok(vec![MetadataSearchResult {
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
                    }]);
                }
                Err(MetadataError::NotFound(_)) if !query.name.trim().is_empty() => {}
                Err(error) => return Err(error),
            }
        }
        if let Some(imdb_id) = query
            .provider_ids
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("imdb"))
            .map(|(_, v)| v.trim())
            .filter(|v| !v.is_empty())
        {
            #[derive(Deserialize)]
            struct FindResponse {
                #[serde(default)]
                movie_results: Vec<TmdbSearchItem>,
                #[serde(default)]
                tv_results: Vec<TmdbSearchItem>,
                #[serde(default)]
                person_results: Vec<TmdbSearchItem>,
            }
            let path = format!("/find/{}", urlencoding::encode(imdb_id));
            match self
                .get::<FindResponse>(
                    &path,
                    &[
                        ("external_source", "imdb_id"),
                        ("language", search_language),
                    ],
                )
                .await
            {
                Ok(found) => {
                    let list = match media_type {
                        MediaType::Movie => found.movie_results,
                        MediaType::Series => found.tv_results,
                        MediaType::Person => found.person_results,
                        MediaType::Season | MediaType::Episode => found.tv_results,
                    };
                    if !list.is_empty() || query.name.trim().is_empty() {
                        return Ok(list
                            .into_iter()
                            .map(|item| into_search_result(item, self.name(), Some(imdb_id)))
                            .collect());
                    }
                }
                Err(MetadataError::NotFound(_)) if !query.name.trim().is_empty() => {}
                Err(error) => return Err(error),
            }
        }
        if query.name.trim().is_empty() {
            return Ok(Vec::new());
        }

        let endpoint = match media_type {
            MediaType::Movie => "/search/movie",
            MediaType::Series => "/search/tv",
            MediaType::Person => "/search/person",
            MediaType::Season | MediaType::Episode => "/search/multi",
        };

        let normalized_query = query.name.replace('：', ":");
        let year_str;
        let include_adult = if query.include_adult { "true" } else { "false" };
        let mut params = vec![
            ("query", normalized_query.as_str()),
            ("language", search_language),
            ("include_adult", include_adult),
        ];
        if let Some(y) = query.year {
            year_str = y.to_string();
            match media_type {
                MediaType::Series => params.push(("first_air_date_year", &year_str)),
                MediaType::Movie => params.push(("year", &year_str)),
                _ => params.push(("year", &year_str)),
            }
        }

        let resp: TmdbResults<TmdbSearchItem> = self.get(endpoint, &params).await?;

        let mut results: Vec<MetadataSearchResult> = resp
            .results
            .into_iter()
            .map(|item| into_search_result(item, self.name(), None))
            .collect();
        if !results.is_empty() && !has_confident_search_hit(query, &results) {
            self.supplement_search_aliases(
                endpoint,
                query,
                media_type,
                search_language,
                &params,
                &mut results,
            )
            .await?;
        }
        crate::provider::sort_search_results(query, &mut results);
        Ok(results)
    }

    async fn get_metadata(
        &self,
        external_id: &str,
        media_type: MediaType,
        language: Option<&str>,
    ) -> ProviderResult<MetadataResult> {
        let lang = language.unwrap_or(&self.language);
        let endpoint = match media_type {
            MediaType::Movie => {
                let id = validate_numeric_external_id(external_id, "TMDB movie")?;
                format!("/movie/{id}")
            }
            MediaType::Series => {
                let id = validate_numeric_external_id(external_id, "TMDB series")?;
                format!("/tv/{id}")
            }
            MediaType::Season => return self.get_season_metadata(external_id, lang).await,
            MediaType::Episode => return self.get_episode_metadata(external_id, lang).await,
            MediaType::Person => {
                let id = validate_numeric_external_id(external_id, "TMDB person")?;
                format!("/person/{id}")
            }
        };
        let appended = match media_type {
            MediaType::Movie => "credits,external_ids,release_dates",
            MediaType::Series => "credits,external_ids,content_ratings",
            // A person's `credits` response describes titles, not cast members;
            // it has a different shape from movie and series credits and is not
            // needed to materialize the canonical person profile.
            MediaType::Season | MediaType::Episode => "credits,external_ids",
            MediaType::Person => "external_ids",
        };
        let params = [("language", lang), ("append_to_response", appended)];

        #[derive(Deserialize, Default)]
        struct TmdbDetail {
            title: Option<String>,
            name: Option<String>,
            original_title: Option<String>,
            original_name: Option<String>,
            overview: Option<String>,
            biography: Option<String>,
            tagline: Option<String>,
            profile_path: Option<String>,
            imdb_id: Option<String>,
            release_date: Option<String>,
            first_air_date: Option<String>,
            last_air_date: Option<String>,
            birthday: Option<String>,
            place_of_birth: Option<String>,
            status: Option<String>,
            runtime: Option<i32>,
            #[serde(default)]
            episode_run_time: Vec<i32>,
            vote_average: Option<f32>,
            #[serde(default)]
            genres: Vec<TmdbGenre>,
            #[serde(default)]
            production_companies: Vec<TmdbCompany>,
            #[serde(default)]
            networks: Vec<TmdbCompany>,
            #[serde(default)]
            production_countries: Vec<TmdbCountry>,
            credits: Option<TmdbCredits>,
            external_ids: Option<TmdbExternalIds>,
            content_ratings: Option<TmdbResults<TmdbRating>>,
            release_dates: Option<TmdbResults<TmdbReleaseCountry>>,
            belongs_to_collection: Option<TmdbBelongsToCollection>,
        }
        #[derive(Deserialize)]
        struct TmdbBelongsToCollection {
            id: i64,
            name: Option<String>,
        }
        #[derive(Deserialize)]
        struct TmdbGenre {
            id: i64,
            name: String,
        }
        #[derive(Deserialize)]
        struct TmdbCompany {
            name: String,
        }
        #[derive(Deserialize)]
        struct TmdbCountry {
            name: String,
        }
        #[derive(Deserialize, Default)]
        struct TmdbCredits {
            #[serde(default)]
            cast: Vec<TmdbCastMember>,
            #[serde(default)]
            crew: Vec<TmdbCrewMember>,
        }
        #[derive(Deserialize, Default)]
        struct TmdbExternalIds {
            imdb_id: Option<String>,
            tvdb_id: Option<i64>,
        }
        #[derive(Deserialize)]
        struct TmdbRating {
            iso_3166_1: String,
            rating: String,
        }
        #[derive(Deserialize)]
        struct TmdbReleaseCountry {
            iso_3166_1: String,
            release_dates: Vec<TmdbReleaseDate>,
        }
        #[derive(Deserialize)]
        struct TmdbReleaseDate {
            certification: String,
        }

        let mut detail: TmdbDetail = self.get(&endpoint, &params).await?;

        if matches!(media_type, MediaType::Movie | MediaType::Series) {
            self.backfill_fallback_text(
                &endpoint,
                lang,
                Some(&mut detail.title),
                &mut detail.name,
                &mut detail.overview,
                Some(&mut detail.tagline),
            )
            .await?;
        }

        let title = detail.title.or(detail.name);
        let original_title = detail.original_title.or(detail.original_name);
        let premiere_date = detail.release_date.or(detail.first_air_date);
        let year = provider_year(None, premiere_date.as_deref());

        let mut provider_ids = HashMap::new();
        provider_ids.insert("Tmdb".into(), external_id.to_string());
        if let Some(imdb) = detail.imdb_id.as_deref().or_else(|| {
            detail
                .external_ids
                .as_ref()
                .and_then(|ext| ext.imdb_id.as_deref())
        }) {
            provider_ids.insert("Imdb".into(), imdb.to_string());
        }
        if let Some(ref ext) = detail.external_ids
            && let Some(tvdb) = ext.tvdb_id
        {
            provider_ids.insert("Tvdb".into(), tvdb.to_string());
        }

        let credits = detail.credits.unwrap_or_default();
        let (actors, directors, writers) = map_tmdb_credits(credits.cast, credits.crew);

        // Official rating respecting preferred MetadataCountryCode with clean fallback chain.
        let country_priority = certification_country_chain(&self.country_code);
        let official_rating = detail
            .content_ratings
            .as_ref()
            .and_then(|cr| {
                let pairs: Vec<(&str, &str)> = cr
                    .results
                    .iter()
                    .map(|r| (r.iso_3166_1.as_str(), r.rating.as_str()))
                    .collect();
                pick_rating_for_countries(&pairs, &country_priority)
            })
            .or_else(|| {
                detail.release_dates.as_ref().and_then(|rd| {
                    let pairs: Vec<(&str, &str)> = rd
                        .results
                        .iter()
                        .filter_map(|r| {
                            r.release_dates
                                .iter()
                                .map(|d| d.certification.trim())
                                .find(|cert| !cert.is_empty())
                                .map(|cert| (r.iso_3166_1.as_str(), cert))
                        })
                        .collect();
                    pick_rating_for_countries(&pairs, &country_priority)
                })
            });

        let (collection_id, collection_name) = match detail.belongs_to_collection {
            Some(collection) => (
                Some(collection.id.to_string()),
                collection.name.filter(|v| !v.trim().is_empty()),
            ),
            None => (None, None),
        };

        let runtime_minutes = tmdb_runtime_minutes(detail.runtime).or_else(|| {
            detail
                .episode_run_time
                .into_iter()
                .find(|minutes| *minutes > 0)
        });
        let mut studios: Vec<String> = detail
            .production_companies
            .into_iter()
            .map(|company| company.name)
            .filter(|name| !name.trim().is_empty())
            .collect();
        for network in detail.networks {
            if !network.name.trim().is_empty() && !studios.iter().any(|name| name == &network.name)
            {
                studios.push(network.name);
            }
        }

        Ok(MetadataResult {
            title,
            original_title,
            overview: if media_type == MediaType::Person {
                detail.biography.or(detail.overview)
            } else {
                detail.overview
            },
            tagline: detail.tagline.filter(|value| !value.trim().is_empty()),
            year,
            premiere_date: if media_type == MediaType::Person {
                detail
                    .birthday
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string)
                    .or(premiere_date)
            } else {
                premiere_date
            },
            end_date: detail.last_air_date,
            status: detail.status,
            runtime_minutes,
            community_rating: tmdb_community_rating(detail.vote_average),
            official_rating,
            genres: detail
                .genres
                .into_iter()
                .map(|g| localize_tmdb_genre(g.id, &g.name, lang))
                .collect(),
            studios,
            production_locations: if media_type == MediaType::Person {
                detail
                    .place_of_birth
                    .into_iter()
                    .map(|value| value.trim().to_string())
                    .filter(|value| !value.is_empty())
                    .collect()
            } else {
                detail
                    .production_countries
                    .into_iter()
                    .map(|c| c.name)
                    .collect()
            },
            directors,
            writers,
            actors,
            provider_ids,
            collection_id,
            collection_name,
            primary_image_url: (media_type == MediaType::Person)
                .then(|| {
                    detail
                        .profile_path
                        .as_deref()
                        .map(|path| Self::image_url(path, "original"))
                })
                .flatten(),
            ..Default::default()
        })
    }

    async fn get_images(
        &self,
        external_id: &str,
        media_type: MediaType,
    ) -> ProviderResult<Vec<RemoteImageResult>> {
        let endpoint = match media_type {
            MediaType::Movie => {
                let id = validate_numeric_external_id(external_id, "TMDB movie")?;
                format!("/movie/{id}/images")
            }
            MediaType::Series => {
                let id = validate_numeric_external_id(external_id, "TMDB series")?;
                format!("/tv/{id}/images")
            }
            MediaType::Season => {
                let Ok((series_id, season_num)) = Self::parse_season_external_id(external_id)
                else {
                    return Ok(vec![]);
                };
                format!("/tv/{series_id}/season/{season_num}/images")
            }
            MediaType::Episode => {
                let Ok((series_id, season_num, ep_num)) =
                    Self::parse_episode_external_id(external_id)
                else {
                    return Ok(vec![]);
                };
                format!("/tv/{series_id}/season/{season_num}/episode/{ep_num}/images")
            }
            _ => return Ok(vec![]),
        };

        #[derive(Deserialize)]
        struct ImagesResponse {
            #[serde(default)]
            posters: Vec<TmdbImage>,
            #[serde(default)]
            backdrops: Vec<TmdbImage>,
            #[serde(default)]
            logos: Vec<TmdbImage>,
            #[serde(default)]
            stills: Vec<TmdbImage>,
        }

        let resp: ImagesResponse = self.get(&endpoint, &[]).await?;
        let mut images = Vec::new();
        push_tmdb_images(&mut images, resp.posters, "Primary", "w500", self.name());
        push_tmdb_images(
            &mut images,
            resp.backdrops,
            "Backdrop",
            "w1280",
            self.name(),
        );
        push_tmdb_images(&mut images, resp.logos, "Logo", "w500", self.name());
        push_tmdb_images(&mut images, resp.stills, "Primary", "w500", self.name());
        Ok(images)
    }

    async fn get_episode_catalog(
        &self,
        external_id: &str,
        language: Option<&str>,
    ) -> ProviderResult<Vec<EpisodeCatalogEntry>> {
        let external_id = validate_numeric_external_id(external_id, "TMDB series")?;
        let language = language.unwrap_or(&self.language);
        let series: CatalogSeries = self
            .get(&format!("/tv/{external_id}"), &[("language", language)])
            .await?;
        let expected_episodes = series.number_of_episodes;
        let seasons = series.validated_seasons()?;
        let season_entries = stream::iter(seasons.into_iter().map(|season| async move {
            let detail: CatalogSeasonDetail = self
                .season_json(
                    &format!("/tv/{external_id}/season/{}", season.season_number),
                    language,
                )
                .await?;
            detail.into_entries(&season)
        }))
        .buffer_unordered(4)
        .try_collect::<Vec<_>>()
        .await?;
        let mut entries = season_entries.into_iter().flatten().collect::<Vec<_>>();
        // The series total can exclude specials. A shortfall is still incomplete.
        if expected_episodes.is_some_and(|count| entries.len() < count) {
            return Err(MetadataError::BadGateway(
                "Incomplete TMDB catalogue".into(),
            ));
        }
        entries.sort_by_key(|entry| (entry.season_number, entry.episode_number));
        Ok(entries)
    }
}

fn has_confident_search_hit(query: &MetadataSearchQuery, results: &[MetadataSearchResult]) -> bool {
    results
        .iter()
        .any(|item| score_search_result(query, item) >= MIN_AUTO_MATCH_SCORE)
}

fn alternative_title_candidate_indices(
    query: &MetadataSearchQuery,
    results: &[MetadataSearchResult],
) -> Vec<usize> {
    let mut ranked: Vec<(u8, usize)> = results
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            let item_year = item
                .year
                .or_else(|| provider_year(None, item.premiere_date.as_deref()));
            let priority = match query.year.zip(item_year).map(|(a, b)| a.abs_diff(b)) {
                Some(0) => 0,
                Some(1) => 1,
                Some(2..) => return None,
                None => 2,
            };
            Some((priority, index))
        })
        .collect();
    // ID stabilizes which two lookups we spend, never the final match score.
    ranked.sort_by_key(|&(priority, index)| (priority, results[index].external_id.as_str()));
    ranked.dedup_by_key(|entry| results[entry.1].external_id.as_str());
    ranked.into_iter().take(2).map(|(_, index)| index).collect()
}

fn fallback_languages(primary: &str) -> Vec<&'static str> {
    let normalized = primary.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "zh-cn" | "zh-sg" | "zh" | "zh-hans" => vec!["zh-TW", "zh-HK", "en-US"],
        "zh-tw" | "zh-hk" | "zh-hant" => vec!["zh-CN", "en-US"],
        other if other.starts_with("en") => Vec::new(),
        _ => vec!["en-US"],
    }
}

fn certification_country_chain(country_code: &str) -> Vec<String> {
    let primary = country_code.trim().to_ascii_uppercase();
    let mut chain = Vec::new();
    let mut push_unique = |code: &str| {
        if !code.is_empty() && !chain.iter().any(|existing: &String| existing == code) {
            chain.push(code.to_string());
        }
    };
    push_unique(&primary);
    let regional = ["HK", "TW", "CN", "SG"];
    if regional.contains(&primary.as_str()) {
        for code in regional {
            push_unique(code);
        }
    }
    push_unique("US");
    chain
}

fn pick_rating_for_countries(
    pairs: &[(&str, &str)],
    country_priority: &[String],
) -> Option<String> {
    for target in country_priority {
        if let Some((_, rating)) = pairs.iter().find(|(country, rating)| {
            country.eq_ignore_ascii_case(target) && !rating.trim().is_empty()
        }) {
            return Some(rating.trim().to_string());
        }
    }
    pairs
        .iter()
        .find(|(_, rating)| !rating.trim().is_empty())
        .map(|(_, rating)| rating.trim().to_string())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use crate::error::MetadataError;
    use crate::provider::ProviderRateLimiter;

    use crate::provider::{
        MediaType, MetadataProvider, MetadataSearchQuery, MetadataSearchResult,
        normalized_search_key, score_search_result,
    };

    use super::{
        CatalogSeason, CatalogSeasonDetail, CatalogSeries, TmdbEpisodeDetail, TmdbProvider,
        certification_country_chain, fallback_languages, pick_rating_for_countries,
        tmdb_community_rating, tmdb_runtime_minutes,
    };

    #[test]
    fn catalog_requires_seasons_and_numbered_episodes() {
        for payload in ["{}", r#"{"seasons":[{}]}"#] {
            assert!(serde_json::from_str::<CatalogSeries>(payload).is_err());
        }
        for payload in [
            "{}",
            r#"{"episodes":[{"season_number":1}]}"#,
            r#"{"episodes":[{"episode_number":1}]}"#,
        ] {
            assert!(serde_json::from_str::<CatalogSeasonDetail>(payload).is_err());
        }
        let empty: CatalogSeries = serde_json::from_str(r#"{"seasons":[]}"#).unwrap();
        assert!(empty.validated_seasons().unwrap().is_empty());
    }

    #[test]
    fn catalog_rejects_truncated_or_mismatched_seasons() {
        let series: CatalogSeries =
            serde_json::from_str(r#"{"seasons":[],"number_of_seasons":1}"#).unwrap();
        assert!(series.validated_seasons().is_err());
        let season = CatalogSeason {
            season_number: 1,
            episode_count: Some(1),
        };
        for payload in [
            r#"{"episodes":[]}"#,
            r#"{"episodes":[{"season_number":2,"episode_number":1}]}"#,
        ] {
            let detail: CatalogSeasonDetail = serde_json::from_str(payload).unwrap();
            assert!(detail.into_entries(&season).is_err());
        }
    }

    #[test]
    fn fallback_languages_cover_chinese_and_non_english_locales() {
        assert_eq!(fallback_languages("zh-CN"), vec!["zh-TW", "zh-HK", "en-US"]);
        assert_eq!(fallback_languages("zh-TW"), vec!["zh-CN", "en-US"]);
        assert_eq!(fallback_languages("ja-JP"), vec!["en-US"]);
        assert!(fallback_languages("en-US").is_empty());
    }

    #[test]
    fn certification_picker_respects_country_and_fallback_chain() {
        let chain = certification_country_chain("CN");
        assert_eq!(chain, vec!["CN", "HK", "TW", "SG", "US"]);
        assert_eq!(
            pick_rating_for_countries(&[("US", "PG-13"), ("HK", "IIB"), ("JP", "G")], &chain),
            Some("IIB".to_string())
        );
        assert_eq!(
            pick_rating_for_countries(&[("KR", "15"), ("JP", "PG12")], &chain),
            Some("15".to_string())
        );
        assert_eq!(
            pick_rating_for_countries(
                &[("US", " "), ("JP", "G")],
                &certification_country_chain("US")
            ),
            Some("G".to_string())
        );
    }

    #[test]
    fn uses_the_injected_rate_limiter() {
        let limiter = Arc::new(ProviderRateLimiter::new(2, std::time::Duration::ZERO));
        let provider = TmdbProvider::new("key".into(), reqwest::Client::new(), limiter.clone());

        assert!(Arc::ptr_eq(&provider.http.rate_limiter, &limiter));
    }

    #[test]
    fn search_ranking_treats_diacritics_as_the_same_title() {
        let query = MetadataSearchQuery {
            name: "Berlin".into(),
            year: Some(2023),
            ..Default::default()
        };
        let result = |name: &str, original_name: Option<&str>| MetadataSearchResult {
            provider_name: "TheMovieDb".into(),
            external_id: "1".into(),
            name: name.into(),
            original_name: original_name.map(str::to_string),
            alternate_names: Vec::new(),
            year: Some(2023),
            premiere_date: None,
            overview: None,
            image_url: None,
            provider_ids: HashMap::new(),
        };

        assert_eq!(normalized_search_key("Berlín"), "berlin");
        assert!(
            score_search_result(&query, &result("柏林", Some("Berlín")))
                > score_search_result(
                    &query,
                    &result("Berlin 1933 - Tagebuch einer Großstadt", None),
                )
        );
    }

    #[tokio::test]
    async fn rejects_path_traversal_external_ids_before_network() -> anyhow::Result<()> {
        let provider = TmdbProvider::new(
            "key".into(),
            crate::provider::metadata_http_client(Some("http://127.0.0.1:1"))?,
            Arc::new(ProviderRateLimiter::new(1, std::time::Duration::ZERO)),
        );
        for bad_id in ["../account", "123/credits", "123?api_key=x", "abc", ""] {
            let err = provider
                .get_metadata(bad_id, MediaType::Movie, None)
                .await
                .expect_err("path traversal / non-numeric TMDB ID must be rejected");
            assert!(
                matches!(err, MetadataError::ValidationError(_)),
                "expected ValidationError for '{bad_id}', got {err:?}"
            );
            let col_err = provider
                .get_collection_metadata(bad_id, None)
                .await
                .expect_err("path traversal / non-numeric TMDB collection ID must be rejected");
            assert!(
                matches!(col_err, MetadataError::ValidationError(_)),
                "expected ValidationError for collection '{bad_id}', got {col_err:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn filters_non_positive_rating_and_runtime_on_episode_and_helpers() {
        assert_eq!(tmdb_community_rating(Some(0.0)), None);
        assert_eq!(tmdb_community_rating(Some(-1.0)), None);
        assert_eq!(tmdb_community_rating(Some(f32::NAN)), None);
        assert_eq!(tmdb_community_rating(Some(10.5)), None);
        assert_eq!(tmdb_community_rating(Some(8.4)), Some(8.4));
        assert_eq!(tmdb_community_rating(Some(10.0)), Some(10.0));

        assert_eq!(tmdb_runtime_minutes(Some(0)), None);
        assert_eq!(tmdb_runtime_minutes(Some(-10)), None);
        assert_eq!(tmdb_runtime_minutes(Some(42)), Some(42));

        let ep: TmdbEpisodeDetail = serde_json::from_value(serde_json::json!({
            "id": 99,
            "episode_number": 1,
            "runtime": 0,
            "vote_average": 0.0
        }))
        .unwrap();
        let meta = ep.into_metadata("42", 1);
        assert_eq!(meta.runtime_minutes, None);
        assert_eq!(meta.community_rating, None);
    }

    #[tokio::test]
    async fn metadata_filters_zero_rating_runtime_and_omits_official_website_provider_id()
    -> anyhow::Result<()> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base_url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut socket);
                    let mut line = String::new();
                    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let target = line
                        .split_whitespace()
                        .nth(1)
                        .unwrap_or_default()
                        .to_owned();
                    loop {
                        let mut hdr = String::new();
                        if reader.read_line(&mut hdr).await.unwrap_or(0) == 0
                            || hdr == "\r\n"
                            || hdr == "\n"
                        {
                            break;
                        }
                    }
                    drop(reader);
                    let body = if target.starts_with("/movie/550?") {
                        serde_json::json!({
                            "title": "Zero Rated Movie",
                            "homepage": "https://studio.example/movie",
                            "runtime": 0,
                            "vote_average": 0.0
                        })
                        .to_string()
                    } else if target.starts_with("/person/287?") {
                        serde_json::json!({
                            "name": "Example Actor",
                            "homepage": "https://agency.example/shared",
                            "imdb_id": "nm0000093"
                        })
                        .to_string()
                    } else {
                        r#"{}"#.to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                });
            }
        });

        let client = reqwest::Client::builder().no_proxy().build()?;
        let limiter = Arc::new(ProviderRateLimiter::new(2, std::time::Duration::ZERO));
        let mut provider = TmdbProvider::new("key".into(), client.clone(), limiter.clone());
        provider.http = crate::provider::ProviderHttp::new("TMDB", &base_url, client, limiter);

        let movie = provider
            .get_metadata("550", MediaType::Movie, Some("en-US"))
            .await?;
        assert_eq!(movie.runtime_minutes, None);
        assert_eq!(movie.community_rating, None);
        assert!(!movie.provider_ids.contains_key("Official Website"));

        let person = provider
            .get_metadata("287", MediaType::Person, Some("en-US"))
            .await?;
        assert_eq!(
            person.provider_ids.get("Tmdb").map(String::as_str),
            Some("287")
        );
        assert_eq!(
            person.provider_ids.get("Imdb").map(String::as_str),
            Some("nm0000093")
        );
        assert!(!person.provider_ids.contains_key("Official Website"));

        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn fallback_text_and_episode_backfill_propagate_cancellation() -> anyhow::Result<()> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;
        use tokio::sync::{oneshot, watch};

        async fn run_case(
            media_type: MediaType,
            external_id: &str,
            first_body: &'static str,
        ) -> anyhow::Result<()> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let base_url = format!("http://{}", listener.local_addr()?);
            let (cancel_tx, cancel_rx) = watch::channel(false);
            let (release_tx, release_rx) = oneshot::channel::<()>();

            let server = tokio::spawn(async move {
                // Request 1: primary language returns empty overview so fallback triggers.
                let (mut socket1, _) = listener.accept().await?;
                let mut reader1 = BufReader::new(&mut socket1);
                let mut headers1 = String::new();
                while !headers1.ends_with("\r\n\r\n") {
                    if reader1.read_line(&mut headers1).await? == 0 {
                        break;
                    }
                }
                drop(reader1);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{first_body}",
                    first_body.len()
                );
                socket1.write_all(resp.as_bytes()).await?;
                drop(socket1);

                // Request 2: fallback language arrives -> cancel immediately and hold open.
                let (_socket2, _) = listener.accept().await?;
                let _ = cancel_tx.send(true);
                let _ = release_rx.await;
                Ok::<_, std::io::Error>(())
            });

            let client = reqwest::Client::builder().no_proxy().build()?;
            let limiter = Arc::new(ProviderRateLimiter::new(4, std::time::Duration::ZERO));
            let mut provider = TmdbProvider::new("key".into(), client.clone(), limiter.clone());
            provider.http = crate::provider::ProviderHttp::new("TMDB", &base_url, client, limiter);
            let provider = provider.with_cancellation(cancel_rx);

            let Err(err) = provider
                .get_metadata(external_id, media_type, Some("zh-CN"))
                .await
            else {
                anyhow::bail!("cancelled fallback fetch must propagate MetadataError::Cancelled");
            };
            assert!(err.is_cancelled(), "expected Cancelled, got {err:?}");
            let _ = release_tx.send(());
            let _ = server.await;
            Ok(())
        }

        run_case(
            MediaType::Movie,
            "550",
            r#"{"title":"Title Only","overview":""}"#,
        )
        .await?;
        run_case(
            MediaType::Episode,
            "1396:1:1",
            r#"{"season_number":1,"episodes":[{"id":62085,"episode_number":1,"season_number":1,"name":"Pilot","overview":""}]}"#,
        )
        .await?;
        Ok(())
    }
}
