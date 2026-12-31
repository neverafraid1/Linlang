use crate::execution::{ScrapeError, ScrapeService};
use crate::refresh::metadata_provider_config;
use crate::scraper::{ScrapeOptions, ScrapeSources, fetcher_matches};
use emby_metadata::provider::{MediaType, MetadataProvider, MetadataSearchResult};
use serde_json::Value;
pub async fn search(
    service: &ScrapeService,
    item_type: &str,
    name: String,
    year: Option<i32>,
    provider_ids: std::collections::HashMap<String, String>,
    search_provider_filter: Option<&str>,
    lib_opts: &Value,
) -> Result<Vec<MetadataSearchResult>, ScrapeError> {
    if item_type.eq_ignore_ascii_case("BoxSet") {
        let cfg = metadata_provider_config(service, &Value::Null).await?;
        let Some(provider) = cfg.providers.tmdb else {
            return Ok(Vec::new());
        };
        let lang = cfg.language;
        if let Some(tmdb_id) = provider_ids
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("tmdb"))
            .map(|(_, v)| v.as_str())
            && let Ok(meta) = provider.get_collection_metadata(tmdb_id, Some(&lang)).await
        {
            let result = MetadataSearchResult {
                provider_name: provider.name().into(),
                external_id: tmdb_id.to_string(),
                name: meta.title.unwrap_or_default(),
                original_name: meta.original_title,
                alternate_names: Vec::new(),
                year: meta.year,
                premiere_date: meta.premiere_date,
                overview: meta.overview,
                image_url: meta.primary_image_url,
                provider_ids: meta.provider_ids,
            };
            return Ok(vec![result]);
        }
        if name.is_empty() {
            return Ok(Vec::new());
        }
        let query = emby_metadata::provider::MetadataSearchQuery {
            name,
            year,
            provider_ids,
            ..Default::default()
        };
        return Ok(provider.search_collection(&query).await?);
    }
    let media_type = media_type_from_item_type(item_type);

    let provider_cfg = metadata_provider_config(service, lib_opts).await?;
    let scrape_opts = ScrapeOptions::try_from_library_options(lib_opts, item_type)?;

    let query = emby_metadata::provider::MetadataSearchQuery {
        name,
        year,
        media_type: Some(media_type),
        language: Some(provider_cfg.language.clone()),
        include_adult: scrape_opts.enable_adult_metadata,
        provider_ids,
    };

    let mut items = Vec::new();
    let mut successful_provider_requests = 0usize;
    let mut provider_errors: Vec<(&str, emby_metadata::MetadataError)> = Vec::new();
    let sources = provider_cfg.providers.scrape_sources();
    let selected_sources = select_remote_search_sources_for_query(
        &sources,
        &scrape_opts.metadata_fetcher_order,
        media_type,
        search_provider_filter,
        &query,
    );
    for source in selected_sources {
        match source.provider.search(&query).await {
            Ok(results) => {
                successful_provider_requests += 1;
                items.extend(results);
            }
            Err(error) => provider_errors.push((source.name, error)),
        }
    }

    if successful_provider_requests == 0 && !provider_errors.is_empty() {
        return Err(combine_metadata_search_errors(provider_errors).into());
    }

    Ok(items)
}
fn is_searchable_source(source_name: &str, media_type: MediaType) -> bool {
    source_name == "TheMovieDb"
        || (source_name == "TheTvDb" && media_type == MediaType::Series)
        || (source_name == "Bangumi"
            && matches!(
                media_type,
                MediaType::Movie | MediaType::Series | MediaType::Season
            ))
}

pub fn select_remote_search_indices(
    source_names: &[&str],
    fetcher_order: &[String],
    media_type: MediaType,
    search_provider_filter: Option<&str>,
) -> Vec<usize> {
    let mut selected = Vec::new();
    for fetcher in fetcher_order {
        let Some((idx, source_name)) =
            source_names.iter().copied().enumerate().find(|&(_, name)| {
                is_searchable_source(name, media_type) && fetcher_matches(fetcher, name)
            })
        else {
            continue;
        };
        if let Some(filter) = search_provider_filter
            && !fetcher_matches(filter, source_name)
            && !fetcher.eq_ignore_ascii_case(filter)
        {
            continue;
        }
        if !selected.contains(&idx) {
            selected.push(idx);
        }
    }

    // Allow admins to explicitly choose Bangumi in manual identification even
    // when the item's library has not enabled Bangumi in its fetcher list.
    if selected.is_empty()
        && let Some(filter) = search_provider_filter
        && fetcher_matches(filter, "Bangumi")
        && let Some(idx) = source_names
            .iter()
            .copied()
            .position(|name| name == "Bangumi" && is_searchable_source(name, media_type))
    {
        selected.push(idx);
    }

    selected
}

fn has_non_empty_provider_id(
    provider_ids: &std::collections::HashMap<String, String>,
    key: &str,
) -> bool {
    provider_ids
        .iter()
        .any(|(k, v)| k.eq_ignore_ascii_case(key) && !v.trim().is_empty())
}

fn source_matches_direct_provider_id(
    source_name: &str,
    media_type: MediaType,
    provider_ids: &std::collections::HashMap<String, String>,
) -> bool {
    match source_name {
        "TheMovieDb" => {
            has_non_empty_provider_id(provider_ids, "Tmdb")
                || has_non_empty_provider_id(provider_ids, "Imdb")
        }
        "TheTvDb" => {
            has_non_empty_provider_id(provider_ids, "Tvdb")
                || (matches!(media_type, MediaType::Movie | MediaType::Series)
                    && has_non_empty_provider_id(provider_ids, "Imdb"))
        }
        "Bangumi" => has_non_empty_provider_id(provider_ids, "Bangumi"),
        _ => false,
    }
}

fn source_explicit_id_key(source_name: &str) -> Option<&'static str> {
    match source_name {
        "TheMovieDb" => Some("Tmdb"),
        "TheTvDb" => Some("Tvdb"),
        "Bangumi" => Some("Bangumi"),
        _ => None,
    }
}

fn select_remote_search_sources_for_query<'a, 'b>(
    sources: &'a [crate::scraper::ScrapeSource<'b>],
    fetcher_order: &[String],
    media_type: MediaType,
    search_provider_filter: Option<&str>,
    query: &emby_metadata::provider::MetadataSearchQuery,
) -> Vec<&'a crate::scraper::ScrapeSource<'b>> {
    let names: Vec<&str> = sources.iter().map(|source| source.name).collect();
    let mut indices =
        select_remote_search_indices(&names, fetcher_order, media_type, search_provider_filter);

    // Allow manual RemoteSearch by direct ProviderIds (`Tvdb` / `Bangumi` /
    // `Tmdb`, or explicit TVDB filter + `Imdb`) even when the library fetcher
    // list omits that provider or defaults to TMDB-only.
    for (idx, source) in sources.iter().enumerate() {
        if indices.contains(&idx) || !source.provider.supports(media_type) {
            continue;
        }
        if let Some(filter) = search_provider_filter
            && !fetcher_matches(filter, source.name)
        {
            continue;
        }
        let explicit_own_id = source_explicit_id_key(source.name)
            .is_some_and(|key| has_non_empty_provider_id(&query.provider_ids, key));
        let explicit_filtered_imdb = search_provider_filter.is_some()
            && source_matches_direct_provider_id(source.name, media_type, &query.provider_ids);
        if explicit_own_id || explicit_filtered_imdb {
            indices.push(idx);
        }
    }

    // When `Name` is blank (ID-only manual RemoteSearch), only query providers
    // that have a matching direct external ID in `query.provider_ids`.
    if query.name.trim().is_empty() {
        indices.retain(|&idx| {
            sources.get(idx).is_some_and(|source| {
                source_matches_direct_provider_id(source.name, media_type, &query.provider_ids)
            })
        });
    }

    indices
        .into_iter()
        .filter_map(|idx| sources.get(idx))
        .collect()
}

pub fn media_type_from_item_type(item_type: &str) -> MediaType {
    match item_type {
        "Series" => MediaType::Series,
        "Season" => MediaType::Season,
        "Episode" => MediaType::Episode,
        "Person" => MediaType::Person,
        "Movie" => MediaType::Movie,
        _ => MediaType::Movie,
    }
}

pub async fn item_library_options(
    pool: &emby_db::PgPool,
    item_id: i64,
) -> emby_db::DbResult<Option<Value>> {
    let library = emby_db::repo::libraries::get_options_and_type_for_version(pool, item_id).await?;

    library
        .map(|(options, collection_type)| {
            crate::scraper::persisted_options(&options, &collection_type)
                .map_err(|error| emby_db::DbError::ValidationError(error.to_string()))
        })
        .transpose()
}

use emby_metadata::MetadataError;
fn combine_metadata_search_errors(
    mut provider_errors: Vec<(&str, MetadataError)>,
) -> MetadataError {
    if provider_errors.len() == 1
        && let Some((_, error)) = provider_errors.pop()
    {
        return error;
    }
    let summary = provider_errors
        .into_iter()
        .map(|(name, error)| format!("{name}: {error}"))
        .collect::<Vec<_>>()
        .join("; ");
    MetadataError::BadGateway(format!("所有元数据搜索源均失败：{summary}"))
}
#[test]
fn combine_metadata_search_errors_preserves_single_error_and_avoids_500() {
    let single_auth = combine_metadata_search_errors(vec![(
        "TheMovieDb",
        MetadataError::ValidationError("TMDB 认证失败（HTTP 401），请检查 API Key 配置".into()),
    )]);
    assert!(matches!(single_auth, MetadataError::ValidationError(_)));

    let multi = combine_metadata_search_errors(vec![
        (
            "TheMovieDb",
            MetadataError::GatewayTimeout("请求 TMDB 超时".into()),
        ),
        (
            "TheTvDb",
            MetadataError::BadGateway("TVDB 返回异常状态".into()),
        ),
    ]);
    assert!(matches!(multi, MetadataError::BadGateway(_)));
    let msg = multi.to_string();
    assert!(msg.contains("TheMovieDb") && msg.contains("TheTvDb"));
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use async_trait::async_trait;
    use emby_metadata::error::ProviderResult;
    use emby_metadata::provider::{
        MediaType, MetadataProvider, MetadataResult, MetadataSearchQuery, MetadataSearchResult,
        RemoteImageResult,
    };

    use super::select_remote_search_sources_for_query;
    use crate::scraper::ScrapeSource;

    struct StubProvider(&'static str);

    #[async_trait]
    impl MetadataProvider for StubProvider {
        fn name(&self) -> &str {
            self.0
        }
        fn priority(&self) -> u32 {
            1
        }
        fn supports(&self, media_type: MediaType) -> bool {
            match self.0 {
                "TheMovieDb" => true,
                "TheTvDb" | "Bangumi" => !matches!(media_type, MediaType::Person),
                _ => false,
            }
        }
        async fn search(
            &self,
            _query: &MetadataSearchQuery,
        ) -> ProviderResult<Vec<MetadataSearchResult>> {
            Ok(Vec::new())
        }
        async fn get_metadata(
            &self,
            _external_id: &str,
            _media_type: MediaType,
            _language: Option<&str>,
        ) -> ProviderResult<MetadataResult> {
            Ok(MetadataResult::default())
        }
        async fn get_images(
            &self,
            _external_id: &str,
            _media_type: MediaType,
        ) -> ProviderResult<Vec<RemoteImageResult>> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn id_only_remote_search_routes_to_matching_providers_only() {
        let tmdb = StubProvider("TheMovieDb");
        let tvdb = StubProvider("TheTvDb");
        let bgm = StubProvider("Bangumi");
        let sources = [
            ScrapeSource {
                name: "TheMovieDb",
                priority: 1,
                provider: &tmdb,
            },
            ScrapeSource {
                name: "TheTvDb",
                priority: 2,
                provider: &tvdb,
            },
            ScrapeSource {
                name: "Bangumi",
                priority: 3,
                provider: &bgm,
            },
        ];
        let tmdb_only = ["TheMovieDb".to_string()];
        let all_order = [
            "TheMovieDb".to_string(),
            "TheTVDB".to_string(),
            "Bangumi".to_string(),
        ];

        let pick = |order: &[String],
                    media_type: MediaType,
                    filter: Option<&str>,
                    ids: &[(&str, &str)]|
         -> Vec<&str> {
            let query = MetadataSearchQuery {
                name: String::new(),
                media_type: Some(media_type),
                provider_ids: ids
                    .iter()
                    .map(|&(k, v)| (k.to_string(), v.to_string()))
                    .collect::<HashMap<_, _>>(),
                ..Default::default()
            };
            select_remote_search_sources_for_query(&sources, order, media_type, filter, &query)
                .into_iter()
                .map(|s| s.name)
                .collect()
        };

        assert_eq!(
            pick(&tmdb_only, MediaType::Series, None, &[("Tvdb", "81189")]),
            ["TheTvDb"]
        );
        assert_eq!(
            pick(&tmdb_only, MediaType::Movie, None, &[("Tvdb", "100")]),
            ["TheTvDb"]
        );
        assert_eq!(
            pick(
                &tmdb_only,
                MediaType::Series,
                None,
                &[("Bangumi", "400602")]
            ),
            ["Bangumi"]
        );
        assert_eq!(
            pick(
                &all_order,
                MediaType::Series,
                None,
                &[("Imdb", "tt0903747")]
            ),
            ["TheMovieDb", "TheTvDb"]
        );
        assert_eq!(
            pick(&all_order, MediaType::Series, None, &[("Tmdb", "1396")]),
            ["TheMovieDb"]
        );
        assert!(
            pick(
                &all_order,
                MediaType::Series,
                Some("Bangumi"),
                &[("Tvdb", "81189")]
            )
            .is_empty()
        );
    }
}
