use super::schema::TmdbWorkSearchItem;
use super::*;
use crate::provider::{WorkProvider, WorkSearchResult};

fn backdrop_url(path: Option<String>) -> Option<String> {
    path.filter(|path| !path.trim().is_empty())
        .map(|path| tmdb_image_url(&path, "original"))
}

fn map_work_search(item: TmdbWorkSearchItem) -> WorkSearchResult {
    WorkSearchResult {
        hit: into_search_result(item.item, "TheMovieDb", None),
        genre_ids: item.genre_ids,
        original_language: item.original_language,
        origin_countries: item.origin_country,
        vote_average: tmdb_community_rating(item.vote_average),
        backdrop_url: backdrop_url(item.backdrop_path),
    }
}

// Follow the manual search language order, but decode every page as work
// rows: a localized page may introduce an entirely new candidate.
fn alias_languages(name: &str, language: &str) -> impl Iterator<Item = &'static str> {
    let lang = language.to_ascii_lowercase();
    let english = !lang.starts_with("en") && name.bytes().any(|b| b.is_ascii_alphabetic());
    let alt_zh = if matches!(lang.as_str(), "zh-tw" | "zh-hk") {
        "zh-CN"
    } else {
        "zh-TW"
    };
    [
        english.then_some("en-US"),
        emby_core::chinese::contains_hanzi(name).then_some(alt_zh),
    ]
    .into_iter()
    .flatten()
}

fn merge_work_alias(works: &mut Vec<WorkSearchResult>, alias: WorkSearchResult) {
    let Some(work) = works
        .iter_mut()
        .find(|w| w.hit.external_id == alias.hit.external_id)
    else {
        works.push(alias);
        return;
    };
    work.hit.alternate_names.extend(
        std::iter::once(alias.hit.name)
            .chain(alias.hit.original_name)
            .filter(|name| !name.trim().is_empty()),
    );
    if work.genre_ids.is_empty() {
        work.genre_ids = alias.genre_ids;
    }
    if work.origin_countries.is_empty() {
        work.origin_countries = alias.origin_countries;
    }
    work.original_language = work.original_language.take().or(alias.original_language);
    work.vote_average = work.vote_average.or(alias.vote_average);
    work.backdrop_url = work.backdrop_url.take().or(alias.backdrop_url);
}

impl TmdbProvider {
    async fn find_work(
        &self,
        kind: MediaType,
        language: &str,
        ids: &HashMap<String, String>,
    ) -> ProviderResult<Vec<WorkSearchResult>> {
        #[derive(Deserialize)]
        struct Found {
            #[serde(default)]
            movie_results: Vec<TmdbWorkSearchItem>,
            #[serde(default)]
            tv_results: Vec<TmdbWorkSearchItem>,
        }
        let (key, source, id) = if let Some(id) = provider_id_ci(ids, "Tvdb") {
            ("Tvdb", "tvdb_id", id)
        } else if let Some(id) = provider_id_ci(ids, "Imdb") {
            ("Imdb", "imdb_id", id)
        } else {
            return Err(MetadataError::ValidationError(
                "Expected a TVDB or IMDb crosswalk ID".into(),
            ));
        };
        let found: Found = self
            .get(
                &format!("/find/{}", urlencoding::encode(id)),
                &[("external_source", source), ("language", language)],
            )
            .await?;
        let items = if kind == MediaType::Movie {
            found.movie_results
        } else {
            found.tv_results
        };
        Ok(items
            .into_iter()
            .map(map_work_search)
            .map(|mut result| {
                result.hit.provider_ids.insert(key.into(), id.into());
                result
            })
            .collect())
    }
}

#[async_trait]
impl WorkProvider for TmdbProvider {
    async fn search_works(
        &self,
        query: &MetadataSearchQuery,
    ) -> ProviderResult<Vec<WorkSearchResult>> {
        let kind = query.media_type.unwrap_or(MediaType::Movie);
        let (endpoint, year_key) = match kind {
            MediaType::Movie => ("/search/movie", "year"),
            MediaType::Series => ("/search/tv", "first_air_date_year"),
            _ => {
                return Err(MetadataError::ValidationError(
                    "Expected movie or series".into(),
                ));
            }
        };
        let language = query.language.as_deref().unwrap_or(&self.language);
        if !query.provider_ids.is_empty() {
            return self.find_work(kind, language, &query.provider_ids).await;
        }
        let name = query.name.replace('：', ":");
        let adult = if query.include_adult { "true" } else { "false" };
        let year = query.year.map(|y| y.to_string());
        let params = |lang| {
            let mut params = vec![
                ("query", name.as_str()),
                ("language", lang),
                ("include_adult", adult),
            ];
            if let Some(year) = year.as_deref() {
                params.push((year_key, year));
            }
            params
        };
        let response: TmdbResults<TmdbWorkSearchItem> =
            self.get(endpoint, &params(language)).await?;
        let mut works: Vec<_> = response.results.into_iter().map(map_work_search).collect();
        let confident =
            |work: &WorkSearchResult| score_search_result(query, &work.hit) >= MIN_AUTO_MATCH_SCORE;
        if works.is_empty() || works.iter().any(confident) {
            return Ok(works);
        }
        for lang in alias_languages(&query.name, language) {
            let localized = match self
                .get::<TmdbResults<TmdbWorkSearchItem>>(endpoint, &params(lang))
                .await
            {
                Ok(page) => page,
                Err(MetadataError::NotFound(_)) => continue,
                Err(error) => return Err(error),
            };
            for item in localized.results {
                merge_work_alias(&mut works, map_work_search(item));
            }
            if works.iter().any(confident) {
                return Ok(works);
            }
        }

        // The bounded alternative-title pass changes names in place only.
        let mut hits: Vec<_> = works
            .iter_mut()
            .map(|work| std::mem::take(&mut work.hit))
            .collect();
        self.merge_alternative_title_aliases(query, kind, &mut hits)
            .await?;
        for (work, hit) in works.iter_mut().zip(hits) {
            work.hit = hit;
        }
        Ok(works)
    }
}

pub(super) fn map_detail(
    detail: TmdbDetail,
    external_id: &str,
    media_type: MediaType,
    lang: &str,
    country: &str,
) -> MetadataResult {
    let title = detail.title.or(detail.name);
    let original_title = detail.original_title.or(detail.original_name);
    let premiere_date = detail.release_date.or(detail.first_air_date);
    let year = provider_year(None, premiere_date.as_deref());

    let mut provider_ids = HashMap::new();
    if let Some(id) = detail.id {
        provider_ids.insert("Tmdb".into(), id.to_string());
    } else if media_type == MediaType::Person {
        // Person profiles use the lookup key for legacy responses. Movie
        // and series identities must come from the returned work itself.
        provider_ids.insert("Tmdb".into(), external_id.to_owned());
    }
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
    let country_priority = certification_country_chain(country);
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
        if !network.name.trim().is_empty() && !studios.iter().any(|name| name == &network.name) {
            studios.push(network.name);
        }
    }

    MetadataResult {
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
        backdrop_url: backdrop_url(detail.backdrop_path),
        official_rating,
        genre_ids: detail.genres.iter().map(|genre| genre.id).collect(),
        original_language: detail.original_language,
        origin_countries: detail.origin_country.unwrap_or_default(),
        production_countries: detail
            .production_countries
            .iter()
            .filter_map(|c| c.iso_3166_1.clone())
            .collect(),
        genres: detail
            .genres
            .into_iter()
            .map(|g| localize_tmdb_genre(i64::from(g.id), &g.name, lang))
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
                .filter(|name| !name.trim().is_empty())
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
                    .map(|path| TmdbProvider::image_url(path, "original"))
            })
            .flatten(),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn mock_work_search(
        responses: &'static [(&str, &str, &str)],
    ) -> anyhow::Result<(TmdbProvider, impl Future<Output = anyhow::Result<()>>)> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let client = reqwest::Client::builder().no_proxy().build()?;
        let limiter = Arc::new(ProviderRateLimiter::new(1, std::time::Duration::ZERO));
        let mut provider = TmdbProvider::new("key".into(), client.clone(), limiter.clone());
        provider.http = ProviderHttp::new("TMDB", &base, client, limiter);
        let server = async move {
            for &(endpoint, filter, body) in responses {
                let (mut socket, _) = listener.accept().await?;
                let mut reader = BufReader::new(&mut socket);
                let mut head = String::new();
                while !head.ends_with("\r\n\r\n") {
                    anyhow::ensure!(reader.read_line(&mut head).await? > 0);
                }
                assert!(head.starts_with(&format!("GET {endpoint}")));
                assert!(head.contains(filter));
                let response = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        Ok((provider, server))
    }

    #[tokio::test]
    async fn localized_work_search_preserves_classification_on_tied_aliases() -> anyhow::Result<()>
    {
        let (provider, server) = mock_work_search(&[
            ("/search/tv?", "language=zh-CN", r#"{"results":[{"id":7,"name":"原名","genre_ids":[18],"origin_country":["KR"]}]}"#),
            ("/search/tv?", "language=en-US", r#"{"results":[
                {"id":7,"name":"Series","original_language":"ko"},
                {"id":8,"name":"Series","genre_ids":[16,10765],"original_language":"ja","origin_country":["JP"],"vote_average":8.5,"backdrop_path":"/alias.jpg"}
            ]}"#),
        ]).await?;
        let query = MetadataSearchQuery {
            name: "Series".into(),
            media_type: Some(MediaType::Series),
            language: Some("zh-CN".into()),
            ..Default::default()
        };
        let ((), works) = tokio::try_join!(server, async {
            Ok::<_, anyhow::Error>(provider.search_works(&query).await?)
        })?;
        assert_eq!(works.len(), 2);
        let score = score_search_result(&query, &works[0].hit);
        assert!(score >= MIN_AUTO_MATCH_SCORE);
        assert_eq!(score, score_search_result(&query, &works[1].hit));
        assert_eq!(works[0].hit.name, "原名");
        assert_eq!(works[0].genre_ids, [18]);
        assert_eq!(works[0].origin_countries, ["KR"]);
        assert_eq!(works[0].original_language.as_deref(), Some("ko"));
        assert_eq!(works[1].hit.external_id, "8");
        assert_eq!(works[1].genre_ids, [16, 10765]);
        assert_eq!(works[1].original_language.as_deref(), Some("ja"));
        assert_eq!(works[1].origin_countries, ["JP"]);
        assert_eq!(works[1].vote_average, Some(8.5));
        assert!(
            works[1]
                .backdrop_url
                .as_deref()
                .is_some_and(|url| url.ends_with("/alias.jpg"))
        );
        Ok(())
    }

    #[tokio::test]
    async fn work_search_uses_movie_filters_and_series_id_crosswalks() -> anyhow::Result<()> {
        let (provider, server) = mock_work_search(&[
            (
                "/search/movie?",
                "year=2024",
                r#"{"results":[{"id":7,"title":"Film","genre_ids":[16],"original_language":"ja"}]}"#,
            ),
            (
                "/find/23?",
                "external_source=tvdb_id",
                r#"{"movie_results":[{"id":9}],"tv_results":[{"id":8,"name":"Show","origin_country":["JP"]}]}"#,
            ),
        ]).await?;
        let search = async {
            let movies = provider
                .search_works(&MetadataSearchQuery {
                    media_type: Some(MediaType::Movie),
                    name: "Film".into(),
                    year: Some(2024),
                    ..Default::default()
                })
                .await?;
            assert_eq!(movies[0].genre_ids, [16]);
            assert_eq!(movies[0].original_language.as_deref(), Some("ja"));
            let series = provider
                .search_works(&MetadataSearchQuery {
                    media_type: Some(MediaType::Series),
                    provider_ids: HashMap::from([("Tvdb".into(), "23".into())]),
                    ..Default::default()
                })
                .await?;
            assert_eq!(series[0].hit.provider_ids["Tvdb"], "23");
            assert_eq!(series[0].hit.provider_ids["Tmdb"], "8");
            assert_eq!(series[0].origin_countries, ["JP"]);
            Ok::<_, anyhow::Error>(())
        };
        tokio::try_join!(server, search)?;
        Ok(())
    }

    #[test]
    fn work_search_preserves_raw_category_and_artwork_fields() -> serde_json::Result<()> {
        let item = serde_json::from_value(serde_json::json!({
            "id": 7, "name": "Series", "original_name": "原名", "first_air_date": "2021-03-01",
            "genre_ids": [16, 10765], "original_language": "ja", "origin_country": ["JP", "KR"],
            "vote_average": 8.0, "backdrop_path": "/scene.jpg", "poster_path": "/cover.jpg"
        }))?;
        let result = map_work_search(item);
        assert_eq!(result.hit.external_id, "7");
        assert_eq!(result.hit.year, Some(2021));
        assert_eq!(result.genre_ids, [16, 10765]);
        assert_eq!(result.original_language.as_deref(), Some("ja"));
        assert_eq!(result.origin_countries, ["JP", "KR"]);
        assert_eq!(result.vote_average, Some(8.0));
        assert!(
            result
                .backdrop_url
                .is_some_and(|url| url.ends_with("/scene.jpg"))
        );
        assert!(
            result
                .hit
                .image_url
                .is_some_and(|url| url.ends_with("/cover.jpg"))
        );
        Ok(())
    }

    #[test]
    fn work_details_never_fill_in_a_missing_tmdb_id() -> serde_json::Result<()> {
        for kind in [MediaType::Movie, MediaType::Series] {
            let missing = serde_json::from_value(serde_json::json!({"title":"No ID"}))?;
            assert!(
                !map_detail(missing, "23", kind, "en", "US")
                    .provider_ids
                    .contains_key("Tmdb")
            );
            let other = serde_json::from_value(serde_json::json!({"id":99,"title":"Other work"}))?;
            assert_eq!(
                map_detail(other, "23", kind, "en", "US").provider_ids["Tmdb"],
                "99"
            );
        }
        Ok(())
    }

    #[test]
    fn detail_keeps_raw_categories_separate_from_localized_names() -> serde_json::Result<()> {
        let mut fixture = serde_json::json!({
            "id": 8, "title": "Movie", "genres": [{"id": 16, "name": "Animation"}],
            "original_language": "ja", "production_countries": [{"iso_3166_1":"JP","name":"Japan"}],
            "backdrop_path": "/scene.jpg"
        });
        let movie = map_detail(
            serde_json::from_value(fixture.clone())?,
            "7",
            MediaType::Movie,
            "zh-CN",
            "US",
        );
        assert_eq!(movie.provider_ids["Tmdb"], "8");
        assert_eq!(movie.genre_ids, [16]);
        assert_eq!(movie.original_language.as_deref(), Some("ja"));
        assert!(movie.origin_countries.is_empty());
        assert_eq!(movie.production_countries, ["JP"]);
        assert_eq!(movie.production_locations, ["Japan"]);
        assert!(
            movie
                .backdrop_url
                .is_some_and(|url| url.ends_with("/scene.jpg"))
        );
        fixture["origin_country"] = serde_json::json!(["KR", "US"]);
        let series = map_detail(
            serde_json::from_value(fixture)?,
            "9",
            MediaType::Series,
            "en",
            "US",
        );
        assert_eq!(series.origin_countries, ["KR", "US"]);
        assert_eq!(series.production_countries, ["JP"]);
        assert_eq!(series.genres, ["Animation"]);
        Ok(())
    }

    #[test]
    fn maps_series_and_person_fixtures() -> serde_json::Result<()> {
        let series = serde_json::from_value(serde_json::json!({
            "id": 7, "name": "Show", "first_air_date": "2021-03-01", "episode_run_time":[0,43],
            "external_ids":{"tvdb_id":23,"imdb_id":"tt123"},
            "production_companies":[{"name":"Studio"}], "networks":[{"name":"Studio"},{"name":"TV"}],
            "content_ratings":{"results":[{"iso_3166_1":"US","rating":"TV-G"},{"iso_3166_1":"DE","rating":"12"}]}
        }))?;
        let mapped = map_detail(series, "7", MediaType::Series, "en", "DE");
        assert_eq!(mapped.provider_ids["Tmdb"], "7");
        assert_eq!(mapped.provider_ids["Tvdb"], "23");
        assert_eq!(mapped.official_rating.as_deref(), Some("12"));
        assert_eq!(mapped.studios, ["Studio", "TV"]);
        assert_eq!(
            (mapped.year, mapped.runtime_minutes),
            (Some(2021), Some(43))
        );
        let person = serde_json::from_value(serde_json::json!({
            "name":"Actor","biography":"Bio","birthday":" 1980-01-02 ","place_of_birth":" City ","profile_path":"/actor.jpg"
        }))?;
        let mapped = map_detail(person, "8", MediaType::Person, "en", "US");
        assert_eq!(mapped.overview.as_deref(), Some("Bio"));
        assert_eq!(mapped.premiere_date.as_deref(), Some("1980-01-02"));
        assert_eq!(mapped.production_locations, ["City"]);
        assert!(
            mapped
                .primary_image_url
                .is_some_and(|url| url.ends_with("/actor.jpg"))
        );
        Ok(())
    }
}
