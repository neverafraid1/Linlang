use crate::execution::{ScrapeError, ScrapeService};
use crate::refresh::metadata_provider_config;
use crate::scraper::{ScrapeOptions, ScrapeSources, fetcher_matches};
use emby_metadata::provider::{MediaType, MetadataProvider, MetadataSearchResult};
use serde_json::{Value, json};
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
    let scrape_opts = ScrapeOptions::from_library_options(lib_opts, item_type);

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
    let selected_sources = select_remote_search_sources(
        &sources,
        &scrape_opts.metadata_fetcher_order,
        media_type,
        search_provider_filter,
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

fn select_remote_search_sources<'a, 'b>(
    sources: &'a [crate::scraper::ScrapeSource<'b>],
    fetcher_order: &[String],
    media_type: MediaType,
    search_provider_filter: Option<&str>,
) -> Vec<&'a crate::scraper::ScrapeSource<'b>> {
    let names: Vec<&str> = sources.iter().map(|source| source.name).collect();
    select_remote_search_indices(&names, fetcher_order, media_type, search_provider_filter)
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
) -> emby_db::DbResult<serde_json::Value> {
    let library = emby_db::repo::libraries::get_options_and_type_for_version(pool, item_id).await?;

    Ok(library
        .map(|(options, collection_type)| {
            emby_core::library_options::effective_library_options(&options, &collection_type)
        })
        .unwrap_or_else(|| json!({})))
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
