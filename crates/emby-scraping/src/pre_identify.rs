//! Read-only identification before a media version exists. This layer never
//! opens a media file, acquires a database connection, or runs a scrape job.

use std::collections::{BTreeMap, HashMap};

use emby_metadata::MetadataError;
use emby_metadata::merge::{
    IdentityMatch, compare_identity, insert_provider_id, is_numeric_provider_id, merge_provider_ids,
};
pub use emby_metadata::provider::ProviderRegistry;
use emby_metadata::provider::{
    MIN_AUTO_MATCH_SCORE, MediaType, MetadataResult, MetadataSearchQuery, WorkProvider,
    WorkSearchResult, score_search_result, title_search_candidates,
};

pub use crate::execution::ScrapeError;

#[derive(Debug, Clone)]
pub struct PreIdentifyQuery {
    /// Episode and season filenames identify the enclosing series.
    pub media_type: MediaType,
    pub title: String,
    pub original_title: Option<String>,
    pub year: Option<i32>,
    /// Filename/parent evidence using the scanner's Tmdb, Tvdb, Imdb and Bangumi keys.
    pub explicit_provider_ids: HashMap<String, String>,
    pub conflicting_provider_ids: bool,
}

impl PreIdentifyQuery {
    pub fn new(media_type: MediaType, title: impl Into<String>) -> Self {
        Self {
            media_type,
            title: title.into(),
            original_title: None,
            year: None,
            explicit_provider_ids: HashMap::new(),
            conflicting_provider_ids: false,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct IdentifiedWork {
    pub tmdb_id: Option<i64>,
    pub tvdb_id: Option<i64>,
    pub imdb_id: Option<String>,
    pub title: String,
    pub original_title: Option<String>,
    pub year: Option<i32>,
    pub genre_ids: Vec<i32>,
    pub original_language: Option<String>,
    pub origin_countries: Vec<String>,
    pub vote_average: Option<f32>,
    pub overview: Option<String>,
    pub backdrop_url: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum PreIdentifyOutcome {
    VerifiedProviderId(IdentifiedWork),
    UniqueStrongMatch(IdentifiedWork),
    Ambiguous(Vec<IdentifiedWork>),
    Missing,
}

type Ids = HashMap<String, String>;

fn explicit_ids(input: &Ids) -> Result<Option<Ids>, ScrapeError> {
    let mut ids = Ids::new();
    for (key, id) in input {
        let key = key.trim();
        let id = id.trim();
        let valid = if key.eq_ignore_ascii_case("Imdb") {
            id.to_ascii_lowercase()
                .strip_prefix("tt")
                .is_some_and(|digits| {
                    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
                })
        } else {
            (key.eq_ignore_ascii_case("Tmdb")
                || key.eq_ignore_ascii_case("Tvdb")
                || key.eq_ignore_ascii_case("Bangumi"))
                && is_numeric_provider_id(id)
        };
        if !valid {
            return Err(ScrapeError::ValidationError(
                "Invalid work provider ID".into(),
            ));
        }
        insert_provider_id(&mut ids, key, &id.to_ascii_lowercase());
    }
    Ok((compare_identity(&ids, input) != IdentityMatch::Conflict).then_some(ids))
}

#[derive(Clone, Copy)]
struct Source<'a> {
    key: &'static str,
    provider: &'a dyn WorkProvider,
}

impl IdentifiedWork {
    fn from_hit(source: Source<'_>, result: WorkSearchResult) -> Self {
        let hit = result.hit;
        let mut ids = Ids::new();
        insert_provider_id(&mut ids, source.key, &hit.external_id);
        merge_provider_ids(&mut ids, &hit.provider_ids);
        Self {
            tmdb_id: ids.get("Tmdb").and_then(|id| id.parse().ok()),
            tvdb_id: ids.get("Tvdb").and_then(|id| id.parse().ok()),
            imdb_id: ids.remove("Imdb"),
            title: hit.name,
            original_title: hit.original_name,
            year: hit.year,
            genre_ids: result.genre_ids,
            original_language: result.original_language,
            origin_countries: result.origin_countries,
            vote_average: result.vote_average,
            overview: hit.overview,
            backdrop_url: result.backdrop_url,
        }
    }

    fn apply_detail(&mut self, detail: MetadataResult, ids: &Ids) {
        self.tmdb_id = ids.get("Tmdb").and_then(|id| id.parse().ok());
        self.tvdb_id = ids.get("Tvdb").and_then(|id| id.parse().ok());
        self.imdb_id = ids.get("Imdb").cloned();
        if let Some(title) = detail.title.filter(|s| !s.trim().is_empty()) {
            self.title = title;
        }
        self.original_title = detail.original_title.or(self.original_title.take());
        self.year = detail.year.or(self.year);
        if !detail.genre_ids.is_empty() {
            self.genre_ids = detail.genre_ids;
        }
        self.original_language = detail.original_language.or(self.original_language.take());
        if !detail.origin_countries.is_empty() {
            self.origin_countries = detail.origin_countries;
        } else if self.origin_countries.is_empty() {
            self.origin_countries = detail.production_countries;
        }
        self.vote_average = detail.community_rating.or(self.vote_average);
        self.overview = detail.overview.or(self.overview.take());
        self.backdrop_url = detail.backdrop_url.or(self.backdrop_url.take());
    }
}

// Same decision rule as scraper::identity::best_search_hit. Keep the winning
// rows themselves for review, collapsing translated duplicates by provider ID.
fn best_hits(query: &MetadataSearchQuery, results: Vec<WorkSearchResult>) -> Vec<WorkSearchResult> {
    let mut best = BTreeMap::new();
    let mut rank = MIN_AUTO_MATCH_SCORE;
    for result in results {
        let hit = &result.hit;
        let id = hit.external_id.trim();
        if !is_numeric_provider_id(id) {
            continue;
        }
        let score = match compare_identity(&query.provider_ids, &hit.provider_ids) {
            IdentityMatch::Conflict => continue,
            IdentityMatch::Corroborated => i32::MAX,
            IdentityMatch::Unrelated => score_search_result(query, hit),
        };
        if score < rank {
            continue;
        }
        if score > rank {
            best.clear();
            rank = score;
        }
        best.entry(id.to_owned()).or_insert(result);
    }
    best.into_values().collect()
}

async fn search(
    source: Source<'_>,
    mut query: MetadataSearchQuery,
    year: Option<i32>,
) -> Result<Vec<WorkSearchResult>, ScrapeError> {
    let hits = match source.provider.search_works(&query).await {
        Ok(hits) => hits,
        Err(MetadataError::NotFound(_)) => return Ok(vec![]),
        Err(error) => return Err(error.into()),
    };
    // Relax only the upstream year filter. Local scoring keeps the evidence.
    query.year = year;
    Ok(best_hits(&query, hits))
}

async fn title_hits(
    source: Source<'_>,
    query: &PreIdentifyQuery,
    kind: MediaType,
) -> Result<Vec<WorkSearchResult>, ScrapeError> {
    let mut names = title_search_candidates(&query.title);
    if let Some(original) = &query.original_title {
        for name in title_search_candidates(original) {
            if !names.contains(&name) {
                names.push(name);
            }
        }
    }
    for year in std::iter::once(query.year).chain(query.year.map(|_| None)) {
        for name in &names {
            let request = MetadataSearchQuery {
                name: name.clone(),
                year,
                media_type: Some(kind),
                ..Default::default()
            };
            let hits = search(source, request, query.year).await?;
            if !hits.is_empty() {
                return Ok(hits);
            }
        }
    }
    Ok(vec![])
}

async fn candidates(
    source: Source<'_>,
    query: &PreIdentifyQuery,
    kind: MediaType,
    explicit: &Ids,
) -> Result<Vec<WorkSearchResult>, ScrapeError> {
    if explicit.is_empty() {
        return title_hits(source, query, kind).await;
    }
    if let Some(id) = explicit.get(source.key) {
        let mut result = WorkSearchResult::default();
        result.hit.external_id.clone_from(id);
        return Ok(vec![result]);
    }
    // An empty name disables provider-side title fallback on an ID miss.
    let request = MetadataSearchQuery {
        media_type: Some(kind),
        provider_ids: explicit.clone(),
        ..Default::default()
    };
    search(source, request, None).await
}

async fn detail(
    provider: &dyn WorkProvider,
    id: &str,
    kind: MediaType,
) -> Result<Option<MetadataResult>, ScrapeError> {
    match provider.get_metadata(id, kind, None).await {
        Ok(detail) => Ok(Some(detail)),
        Err(MetadataError::NotFound(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

// Search rows can carry a requested crosswalk ID. Only a detail response
// reporting its own lookup key can confirm identities for this work.
fn confirms_lookup(key: &str, id: &str, known: &Ids, returned: &Ids) -> bool {
    returned
        .iter()
        .any(|(provider, actual)| provider.trim().eq_ignore_ascii_case(key) && actual.trim() == id)
        && compare_identity(known, returned) != IdentityMatch::Conflict
}

async fn resolve_hit(
    source: Source<'_>,
    tmdb: Option<&dyn WorkProvider>,
    kind: MediaType,
    explicit: &Ids,
    result: WorkSearchResult,
) -> Result<PreIdentifyOutcome, ScrapeError> {
    use PreIdentifyOutcome::*;
    let id = result.hit.external_id.trim();
    let mut evidence = Ids::from([(source.key.into(), id.into())]);
    if compare_identity(&evidence, &result.hit.provider_ids) == IdentityMatch::Conflict {
        return Ok(Ambiguous(vec![]));
    }
    merge_provider_ids(&mut evidence, &result.hit.provider_ids);
    let Some(primary) = detail(source.provider, id, kind).await? else {
        return Ok(Missing);
    };
    if !confirms_lookup(source.key, id, &evidence, &primary.provider_ids) {
        return Ok(Ambiguous(vec![]));
    }
    let mut verified = Ids::new();
    merge_provider_ids(&mut verified, &primary.provider_ids);
    let mut work = IdentifiedWork::from_hit(source, result);
    work.apply_detail(primary, &verified);

    // TVDB supplies localized genres only. Follow its verified TMDB crosswalk
    // for raw categories without ever issuing a title search.
    if source.key == "Tvdb"
        && let Some(tmdb) = tmdb
        && let Some(id) = verified.get("Tmdb")
        && let Some(extra) = detail(tmdb, id, kind).await?
    {
        if !confirms_lookup("Tmdb", id, &verified, &extra.provider_ids)
            || compare_identity(&evidence, &extra.provider_ids) == IdentityMatch::Conflict
        {
            return Ok(Ambiguous(vec![]));
        }
        merge_provider_ids(&mut verified, &extra.provider_ids);
        work.apply_detail(extra, &verified);
    }
    if work.title.trim().is_empty() {
        return Ok(Missing);
    }
    if explicit.is_empty() {
        return Ok(UniqueStrongMatch(work));
    }
    if !explicit.iter().all(|(key, id)| {
        verified
            .get(key)
            .is_some_and(|actual| actual.eq_ignore_ascii_case(id))
    }) {
        return Ok(Ambiguous(vec![work]));
    }
    Ok(VerifiedProviderId(work))
}

fn sources<'a>(
    providers: &ProviderRegistry<'a>,
    kind: MediaType,
    explicit: &Ids,
) -> [Option<Source<'a>>; 2] {
    let tmdb = providers
        .tmdb
        .filter(|p| p.supports(kind))
        .map(|provider| Source {
            key: "Tmdb",
            provider,
        });
    let tvdb = providers
        .tvdb
        .filter(|p| p.supports(kind))
        .map(|provider| Source {
            key: "Tvdb",
            provider,
        });
    if explicit.contains_key("Tmdb") && tmdb.is_some() {
        [tmdb, None]
    } else if explicit.contains_key("Tvdb") {
        [tvdb.or(tmdb), None]
    } else if explicit.contains_key("Tmdb") {
        [None, None]
    } else {
        [tmdb, tvdb]
    }
}

/// Resolve a movie or series before probing. Only a genuine miss may advance
/// to another configured source. Ambiguity and provider failures stop lookup.
pub async fn pre_identify_media(
    providers: &ProviderRegistry<'_>,
    query: &PreIdentifyQuery,
) -> Result<PreIdentifyOutcome, ScrapeError> {
    if query.conflicting_provider_ids {
        return Ok(PreIdentifyOutcome::Ambiguous(vec![]));
    }
    let Some(explicit) = explicit_ids(&query.explicit_provider_ids)? else {
        return Ok(PreIdentifyOutcome::Ambiguous(vec![]));
    };
    let kind = match query.media_type {
        MediaType::Movie => MediaType::Movie,
        MediaType::Series | MediaType::Season | MediaType::Episode => MediaType::Series,
        MediaType::Person => {
            return Err(ScrapeError::ValidationError(
                "Expected movie or series".into(),
            ));
        }
    };
    let has_verifiable_explicit = explicit.contains_key("Tmdb")
        || explicit.contains_key("Tvdb")
        || explicit.contains_key("Imdb");
    if explicit.contains_key("Bangumi") && !has_verifiable_explicit {
        return Ok(PreIdentifyOutcome::Ambiguous(vec![]));
    }
    let tmdb = providers.tmdb.filter(|p| p.supports(kind));
    for source in sources(providers, kind, &explicit).into_iter().flatten() {
        let mut hits = candidates(source, query, kind, &explicit).await?;
        if hits.len() > 1 {
            return Ok(PreIdentifyOutcome::Ambiguous(
                hits.into_iter()
                    .map(|hit| IdentifiedWork::from_hit(source, hit))
                    .collect(),
            ));
        }
        if let Some(hit) = hits.pop() {
            let outcome = resolve_hit(source, tmdb, kind, &explicit, hit).await?;
            if outcome != PreIdentifyOutcome::Missing {
                return Ok(outcome);
            }
        }
    }
    if explicit.contains_key("Bangumi") {
        return Ok(PreIdentifyOutcome::Ambiguous(vec![]));
    }
    Ok(PreIdentifyOutcome::Missing)
}

#[cfg(test)]
mod tests {
    use super::*;
    use emby_metadata::provider::{
        MetadataProvider, MetadataResult, MetadataSearchQuery, MetadataSearchResult,
        RemoteImageResult,
    };
    use emby_metadata::{MetadataError, ProviderResult};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct Provider {
        hits: Vec<MetadataSearchResult>,
        returned_ids: Option<Ids>,
        searches: AtomicUsize,
        lookups: AtomicUsize,
        missing: bool,
        cancelled: bool,
        tvdb: bool,
    }

    impl Provider {
        fn registry(&self) -> ProviderRegistry<'_> {
            ProviderRegistry {
                tmdb: (!self.tvdb).then_some(self),
                tvdb: self.tvdb.then_some(self),
            }
        }
    }

    impl WorkProvider for Provider {}

    #[async_trait::async_trait]
    impl MetadataProvider for Provider {
        fn name(&self) -> &str {
            if self.tvdb { "TheTvDb" } else { "TheMovieDb" }
        }
        fn priority(&self) -> u32 {
            2
        }
        fn supports(&self, kind: MediaType) -> bool {
            kind == MediaType::Series
        }

        async fn search(
            &self,
            query: &MetadataSearchQuery,
        ) -> ProviderResult<Vec<MetadataSearchResult>> {
            assert_eq!(query.media_type, Some(MediaType::Series));
            self.searches.fetch_add(1, Ordering::Relaxed);
            if !query.provider_ids.is_empty() {
                assert!(
                    query.name.is_empty(),
                    "an ID miss must never fall back to a title search"
                );
                let mut crosswalk = hit("42", "Localized");
                if let Some(tvdb) = query.provider_ids.get("Tvdb") {
                    assert_eq!(tvdb, "23");
                    crosswalk.provider_ids.insert("Tvdb".into(), tvdb.clone());
                } else {
                    assert_eq!(query.provider_ids["Imdb"], "tt0042");
                    crosswalk
                        .provider_ids
                        .insert("Imdb".into(), "tt0042".into());
                }
                return Ok(vec![crosswalk]);
            }
            Ok(self.hits.clone())
        }

        async fn get_metadata(
            &self,
            id: &str,
            kind: MediaType,
            _: Option<&str>,
        ) -> ProviderResult<MetadataResult> {
            self.lookups.fetch_add(1, Ordering::Relaxed);
            assert_eq!(kind, MediaType::Series);
            if self.cancelled {
                return Err(MetadataError::Cancelled("cancelled".into()));
            }
            if self.missing {
                return Err(MetadataError::NotFound("missing".into()));
            }
            assert_eq!(id, if self.tvdb { "23" } else { "42" });
            Ok(MetadataResult {
                title: Some("Series".into()),
                original_title: Some("原名".into()),
                year: Some(2024),
                genre_ids: if self.tvdb { vec![] } else { vec![16, 10765] },
                original_language: Some("ja".into()),
                origin_countries: vec!["JP".into()],
                community_rating: Some(8.5),
                overview: Some("Summary".into()),
                backdrop_url: Some("https://example.org/scene.jpg".into()),
                provider_ids: self.returned_ids.clone().unwrap_or_else(|| {
                    HashMap::from([
                        ("Tmdb".into(), "42".into()),
                        ("Tvdb".into(), "23".into()),
                        ("Imdb".into(), "tt0042".into()),
                    ])
                }),
                ..Default::default()
            })
        }

        async fn get_images(
            &self,
            _: &str,
            _: MediaType,
        ) -> ProviderResult<Vec<RemoteImageResult>> {
            panic!("identity must not download artwork")
        }
    }

    fn hit(id: &str, name: &str) -> MetadataSearchResult {
        MetadataSearchResult {
            external_id: id.into(),
            provider_ids: HashMap::from([("Tmdb".into(), id.into())]),
            name: name.into(),
            year: Some(2024),
            ..Default::default()
        }
    }

    fn query() -> PreIdentifyQuery {
        PreIdentifyQuery {
            year: Some(2024),
            ..PreIdentifyQuery::new(MediaType::Series, "Series")
        }
    }

    #[tokio::test]
    async fn conflicting_ids_short_circuit_all_providers() -> Result<(), ScrapeError> {
        let provider = Provider::default();
        let mut query = query();
        query
            .explicit_provider_ids
            .insert("Tmdb".into(), "42".into());
        query.conflicting_provider_ids = true;
        assert_eq!(
            pre_identify_media(&provider.registry(), &query).await?,
            PreIdentifyOutcome::Ambiguous(vec![])
        );
        assert_eq!(provider.searches.load(Ordering::Relaxed), 0);
        assert_eq!(provider.lookups.load(Ordering::Relaxed), 0);
        Ok(())
    }

    #[tokio::test]
    async fn explicit_ids_lookup_details_without_title_search() -> Result<(), ScrapeError> {
        for (key, id) in [("TMDB", "42"), ("Tvdb", "23"), ("Imdb", "tt0042")] {
            let provider = Provider {
                tvdb: key == "Tvdb",
                ..Default::default()
            };
            let mut query = query();
            query.title = "Wrong title".into();
            query.explicit_provider_ids.insert(key.into(), id.into());
            let PreIdentifyOutcome::VerifiedProviderId(work) =
                pre_identify_media(&provider.registry(), &query).await?
            else {
                panic!("expected verified {key} lookup");
            };
            assert_eq!(work.tmdb_id, Some(42));
            assert_eq!(work.tvdb_id, Some(23));
            assert_eq!(work.imdb_id.as_deref(), Some("tt0042"));
            assert_eq!(
                provider.searches.load(Ordering::Relaxed),
                usize::from(key == "Imdb")
            );
            assert_eq!(provider.lookups.load(Ordering::Relaxed), 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn tvdb_series_crosswalk_loads_raw_tmdb_genres_with_or_without_tvdb()
    -> Result<(), ScrapeError> {
        let tvdb = Provider {
            tvdb: true,
            ..Default::default()
        };
        let mut query = query();
        query.media_type = MediaType::Episode;
        query
            .explicit_provider_ids
            .insert("tvdb".into(), "23".into());
        for enabled in [true, false] {
            let tmdb = Provider::default();
            let registry = ProviderRegistry {
                tmdb: Some(&tmdb),
                tvdb: enabled.then_some(&tvdb),
            };
            let PreIdentifyOutcome::VerifiedProviderId(work) =
                pre_identify_media(&registry, &query).await?
            else {
                panic!("expected an exact series lookup");
            };
            assert_eq!(work.tvdb_id, Some(23));
            assert_eq!(work.genre_ids, [16, 10765]);
            assert_eq!(tmdb.searches.load(Ordering::Relaxed), usize::from(!enabled));
            assert_eq!(tmdb.lookups.load(Ordering::Relaxed), 1);
        }
        assert_eq!(tvdb.searches.load(Ordering::Relaxed), 0);
        assert_eq!(tvdb.lookups.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[tokio::test]
    async fn provider_cancellation_stops_before_the_next_provider() {
        let tmdb = Provider {
            cancelled: true,
            hits: vec![hit("42", "Series")],
            ..Default::default()
        };
        let tvdb = Provider {
            tvdb: true,
            ..Default::default()
        };
        let registry = ProviderRegistry {
            tmdb: Some(&tmdb),
            tvdb: Some(&tvdb),
        };
        assert!(matches!(
            pre_identify_media(&registry, &query()).await,
            Err(ScrapeError::Provider(MetadataError::Cancelled(_)))
        ));
        assert_eq!(tvdb.searches.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn duplicate_keys_and_malformed_ids_cannot_start_a_title_search()
    -> Result<(), ScrapeError> {
        let provider = Provider::default();
        let mut query = query();
        query.explicit_provider_ids =
            HashMap::from([("Tmdb".into(), "42".into()), ("TMDB".into(), "43".into())]);
        assert_eq!(
            pre_identify_media(&provider.registry(), &query).await?,
            PreIdentifyOutcome::Ambiguous(vec![])
        );
        query.explicit_provider_ids = HashMap::from([("Tvdb".into(), "23:1:2".into())]);
        assert!(matches!(
            pre_identify_media(&provider.registry(), &query).await,
            Err(ScrapeError::ValidationError(_))
        ));
        assert_eq!(provider.searches.load(Ordering::Relaxed), 0);
        assert_eq!(provider.lookups.load(Ordering::Relaxed), 0);
        Ok(())
    }

    #[tokio::test]
    async fn missing_or_contradicted_id_does_not_fall_back_to_search() -> Result<(), ScrapeError> {
        let mut provider = Provider {
            missing: true,
            hits: vec![hit("42", "Series")],
            ..Default::default()
        };
        let mut query = query();
        query
            .explicit_provider_ids
            .insert("Tmdb".into(), "42".into());
        assert_eq!(
            pre_identify_media(&provider.registry(), &query).await?,
            PreIdentifyOutcome::Missing
        );
        provider.missing = false;
        query
            .explicit_provider_ids
            .insert("Tvdb".into(), "99".into());
        assert!(matches!(
            pre_identify_media(&provider.registry(), &query).await?,
            PreIdentifyOutcome::Ambiguous(_)
        ));
        assert_eq!(provider.searches.load(Ordering::Relaxed), 0);
        Ok(())
    }

    #[tokio::test]
    async fn direct_and_crosswalk_details_must_return_the_requested_work_id()
    -> Result<(), ScrapeError> {
        for (key, requested) in [("Tvdb", "23"), ("Tmdb", "42")] {
            let mut query = query();
            query
                .explicit_provider_ids
                .insert(key.into(), requested.into());
            for returned in [None, Some("99")] {
                let mut ids = Ids::from([("Imdb".into(), "tt0042".into())]);
                if let Some(returned) = returned {
                    ids.insert(key.into(), returned.into());
                }
                let provider = Provider {
                    tvdb: key == "Tvdb",
                    returned_ids: Some(ids),
                    ..Default::default()
                };
                assert_eq!(
                    pre_identify_media(&provider.registry(), &query).await?,
                    PreIdentifyOutcome::Ambiguous(vec![])
                );
                assert_eq!(provider.searches.load(Ordering::Relaxed), 0);
                if key == "Tmdb" {
                    let tvdb = Provider {
                        tvdb: true,
                        ..Default::default()
                    };
                    let registry = ProviderRegistry {
                        tmdb: Some(&provider),
                        tvdb: Some(&tvdb),
                    };
                    let mut via_tvdb = query.clone();
                    via_tvdb.explicit_provider_ids = Ids::from([("Tvdb".into(), "23".into())]);
                    assert_eq!(
                        pre_identify_media(&registry, &via_tvdb).await?,
                        PreIdentifyOutcome::Ambiguous(vec![])
                    );
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn search_crosswalk_alone_cannot_verify_an_explicit_id() -> Result<(), ScrapeError> {
        let provider = Provider {
            returned_ids: Some(Ids::from([("Tmdb".into(), "42".into())])),
            ..Default::default()
        };
        let mut query = query();
        query
            .explicit_provider_ids
            .insert("Tvdb".into(), "23".into());
        let PreIdentifyOutcome::Ambiguous(works) =
            pre_identify_media(&provider.registry(), &query).await?
        else {
            panic!("unconfirmed crosswalk was accepted");
        };
        assert_eq!(works[0].tvdb_id, None);
        Ok(())
    }

    #[test]
    fn production_country_is_only_used_without_search_or_detail_origin() {
        let mut work = IdentifiedWork {
            origin_countries: vec!["JP".into()],
            ..Default::default()
        };
        let mut detail = MetadataResult {
            production_countries: vec!["US".into()],
            ..Default::default()
        };
        work.apply_detail(detail.clone(), &Ids::new());
        assert_eq!(work.origin_countries, ["JP"]);
        work.origin_countries.clear();
        work.apply_detail(detail.clone(), &Ids::new());
        assert_eq!(work.origin_countries, ["US"]);
        detail.origin_countries = vec!["KR".into()];
        work.apply_detail(detail, &Ids::new());
        assert_eq!(work.origin_countries, ["KR"]);
    }

    #[tokio::test]
    async fn unique_best_id_loads_full_work_once_despite_duplicate_hits() -> Result<(), ScrapeError>
    {
        let provider = Provider {
            hits: vec![
                hit("8", "Series Extra"),
                hit("42", "Series"),
                hit("42", "Series"),
            ],
            ..Default::default()
        };
        let PreIdentifyOutcome::UniqueStrongMatch(work) =
            pre_identify_media(&provider.registry(), &query()).await?
        else {
            panic!("expected unique winner");
        };
        assert_eq!(work.title, "Series");
        assert_eq!(work.original_title.as_deref(), Some("原名"));
        assert_eq!(work.year, Some(2024));
        assert_eq!(work.genre_ids, [16, 10765]);
        assert_eq!(work.original_language.as_deref(), Some("ja"));
        assert_eq!(work.origin_countries, ["JP"]);
        assert_eq!(work.vote_average, Some(8.5));
        assert_eq!(work.overview.as_deref(), Some("Summary"));
        assert_eq!(
            work.backdrop_url.as_deref(),
            Some("https://example.org/scene.jpg")
        );
        assert_eq!(provider.lookups.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[tokio::test]
    async fn tied_ids_are_sorted_deduplicated_candidates_without_detail_fanout()
    -> Result<(), ScrapeError> {
        let provider = Provider {
            hits: vec![
                hit("43", "Series"),
                hit("42", "Series"),
                hit("43", "Series"),
                hit("1", "Other"),
            ],
            ..Default::default()
        };
        let PreIdentifyOutcome::Ambiguous(works) =
            pre_identify_media(&provider.registry(), &query()).await?
        else {
            panic!("expected tied candidates");
        };
        assert_eq!(
            works.iter().map(|w| w.tmdb_id).collect::<Vec<_>>(),
            [Some(42), Some(43)]
        );
        assert_eq!(provider.lookups.load(Ordering::Relaxed), 0);
        Ok(())
    }

    #[tokio::test]
    async fn no_hits_and_weak_hits_are_missing_even_on_unfiltered_retry() -> Result<(), ScrapeError>
    {
        let stale = MetadataSearchResult {
            year: Some(1980),
            ..hit("1", "Series")
        };
        for hits in [vec![], vec![stale, hit("2", "Unrelated")]] {
            let provider = Provider {
                hits,
                ..Default::default()
            };
            assert_eq!(
                pre_identify_media(&provider.registry(), &query()).await?,
                PreIdentifyOutcome::Missing
            );
            assert_eq!(provider.lookups.load(Ordering::Relaxed), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn bangumi_explicit_ids_fail_closed_and_validate_numeric_format()
    -> Result<(), ScrapeError> {
        let provider = Provider::default();

        // Single valid [bangumiid=400602] tag cannot be verified by TMDB/TVDB:
        // must fail closed as Ambiguous without triggering searches or ValidationError.
        let extracted =
            emby_core::media_name::extract_provider_ids_from_text("Frieren [bangumiid=400602]");
        assert_eq!(
            extracted,
            HashMap::from([("Bangumi".into(), "400602".into())])
        );
        for explicit_ids in [
            extracted,
            HashMap::from([("bangumi".into(), "400602".into())]),
            HashMap::from([
                ("Bangumi".into(), "400602".into()),
                ("BANGUMI".into(), "400603".into()),
            ]),
        ] {
            let mut query = query();
            query.explicit_provider_ids = explicit_ids;
            assert_eq!(
                pre_identify_media(&provider.registry(), &query).await?,
                PreIdentifyOutcome::Ambiguous(vec![])
            );
        }
        assert_eq!(provider.searches.load(Ordering::Relaxed), 0);
        assert_eq!(provider.lookups.load(Ordering::Relaxed), 0);

        // Invalid non-numeric / non-positive Bangumi IDs still return ValidationError.
        assert!(
            emby_core::media_name::extract_provider_ids_from_text("Frieren [bangumiid=abc]")
                .is_empty()
        );
        for invalid in ["abc", "0", "400602:1"] {
            let mut query = query();
            query.explicit_provider_ids = HashMap::from([("Bangumi".into(), invalid.into())]);
            assert!(
                matches!(
                    pre_identify_media(&provider.registry(), &query).await,
                    Err(ScrapeError::ValidationError(_))
                ),
                "expected ValidationError for Bangumi={invalid}"
            );
        }
        assert_eq!(provider.searches.load(Ordering::Relaxed), 0);
        assert_eq!(provider.lookups.load(Ordering::Relaxed), 0);

        // Mixed TMDB + Bangumi still cannot auto-verify because TMDB does not corroborate Bangumi.
        let mut mixed = query();
        mixed.explicit_provider_ids = HashMap::from([
            ("Tmdb".into(), "42".into()),
            ("Bangumi".into(), "400602".into()),
        ]);
        let PreIdentifyOutcome::Ambiguous(works) =
            pre_identify_media(&provider.registry(), &mixed).await?
        else {
            panic!("unverified Bangumi ID must remain Ambiguous even alongside TMDB");
        };
        assert_eq!(works.len(), 1);
        assert_eq!(works[0].tmdb_id, Some(42));
        assert_eq!(provider.searches.load(Ordering::Relaxed), 0);
        assert_eq!(provider.lookups.load(Ordering::Relaxed), 1);

        let missing_provider = Provider {
            missing: true,
            ..Default::default()
        };
        assert_eq!(
            pre_identify_media(&missing_provider.registry(), &mixed).await?,
            PreIdentifyOutcome::Ambiguous(vec![])
        );
        Ok(())
    }
}
