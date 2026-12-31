use super::*;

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
                    .map(|path| TmdbProvider::image_url(path, "original"))
            })
            .flatten(),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_series_and_person_fixtures() -> serde_json::Result<()> {
        let series = serde_json::from_value(serde_json::json!({
            "name": "Show", "first_air_date": "2021-03-01", "episode_run_time":[0,43],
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
