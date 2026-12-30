use crate::execution::{ScrapeError, ScrapeService, lock_version_scrape};
use crate::refresh::{MetadataProviderConfig, refresh_library_config};
use crate::scraper::{ScrapeOptions, ScrapeRequest, ScrapeSources, fetcher_matches};
use emby_db::{models::MediaItemRow, repo::items};
use serde_json::{Value, json};
use tokio::sync::OwnedMutexGuard;
type ScrapeResult<T> = Result<T, ScrapeError>;
pub type ManualProviderIds = std::collections::BTreeMap<&'static str, String>;

const IDENTIFICATION_FIELDS: items::MediaItemFields = items::MediaItemFields {
    images: false,
    locked_fields: true,
    ..items::MediaItemFields::BASIC
};

// Rebinding can move all fields to another work. A locked field on the
// current work must survive even if it isn't an external ID.
fn can_reidentify(row: &MediaItemRow) -> bool {
    !row.is_locked() && matches!(&row.locked_fields, Value::Array(fields) if fields.is_empty())
}

pub struct Identification {
    row: MediaItemRow,
    descendants: Vec<i64>,
    guard: OwnedMutexGuard<()>,
    lib_opts: Value,
    providers: MetadataProviderConfig,
    bangumi: bool,
    replace_images: bool,
}

impl ScrapeService {
    /// The caller holds the refresh permit before entering the per-version lock.
    /// Keep it and the version guard through publication of the selected match.
    pub async fn identify(
        &self,
        item_id: i64,
        body: &Value,
        provider_ids: ManualProviderIds,
        replace_images: bool,
    ) -> ScrapeResult<Option<Identification>> {
        let requested_item_id = item_id;
        let mut guard = lock_version_scrape(item_id).await;
        let mut row = items::get_by_id_projected(&self.db, item_id, IDENTIFICATION_FIELDS)
            .await?
            .ok_or(ScrapeError::MissingTarget)?;
        if !can_reidentify(&row) {
            return Ok(None);
        }
        let selected_is_bangumi = is_bangumi_search_result(body, &provider_ids);
        let provider_ids = if body
            .get("SearchResultType")
            .or_else(|| body.get("searchResultType"))
            .and_then(Value::as_str)
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("Series"))
        {
            series_search_ids_for_child(&row, &provider_ids)?
        } else {
            json!(provider_ids)
        };

        let (lib_opts, mut providers) = refresh_library_config(self, row.library_id).await?;
        providers.providers = providers.providers.without_response_cache();
        let Some((item_id, descendants)) =
            items::apply_manual_identification(&self.db, item_id, &provider_ids).await?
        else {
            return Ok(None);
        };
        if item_id != requested_item_id {
            drop(guard);
            guard = lock_version_scrape(item_id).await;
            row.id = item_id;
        }
        self.hooks.invalidate().await;
        if matches!(row.r#type.as_str(), "Movie" | "Episode") {
            self.hooks.identified(row.library_id, vec![item_id], false);
        }
        let selected_name = body
            .get("Name")
            .or_else(|| body.get("name"))
            .and_then(|v| v.as_str())
            .map(String::from)
            .unwrap_or_else(|| row.name.clone());
        let selected_year = body
            .get("ProductionYear")
            .or_else(|| body.get("Year"))
            .and_then(|v| v.as_i64())
            .and_then(|year| i32::try_from(year).ok())
            .or(row.production_year);

        row.name = selected_name;
        row.production_year = selected_year;
        Ok(Some(Identification {
            row,
            descendants,
            guard,
            lib_opts,
            providers,
            bangumi: selected_is_bangumi,
            replace_images,
        }))
    }
}

impl Identification {
    pub async fn complete(self, service: &ScrapeService) -> ScrapeResult<Vec<String>> {
        let Self {
            row,
            descendants,
            guard,
            lib_opts,
            providers,
            bangumi,
            replace_images,
        } = self;
        let sources = providers.providers.manual_sources();
        let mut updated = Vec::new();
        let mut identified = Vec::new();
        let mut failure = None;
        let library_id = row.library_id;
        let mut targets = descendants.into_iter();
        let mut current = (row, Some(guard));
        loop {
            let (row, guard) = current;
            let mut options = ScrapeOptions::from_library_options(&lib_opts, &row.r#type);
            options.library_name.clone_from(&providers.library_name);
            options.read_local_metadata = false;
            options.replace_metadata = true;
            options.replace_images = replace_images;
            if bangumi {
                include_bangumi_in_scrape_options(&mut options, &row.r#type);
            }
            let request = ScrapeRequest {
                item_id: row.id,
                name: &row.name,
                year: row.production_year,
                item_type: &row.r#type,
                sources: &sources,
                media_path: row.path.as_deref().map(std::path::Path::new),
                nfo_path: None,
                image_paths: &[],
                language: &providers.language,
                proxy_url: providers.proxy_url.as_deref(),
                options: &options,
            };
            let root = guard.is_some();
            match service.manual(request, guard).await {
                Ok(_) => {
                    updated.push(row.id.to_string());
                    if matches!(row.r#type.as_str(), "Movie" | "Episode") {
                        identified.push(row.id);
                    }
                }
                Err(err) => {
                    tracing::warn!(id=row.id,%err,"Identification refresh failed");
                    let cancelled = matches!(err, ScrapeError::Cancelled);
                    failure.get_or_insert(err);
                    if root || cancelled {
                        break;
                    }
                }
            }
            let mut next = None;
            for id in targets.by_ref() {
                match items::get_by_id_projected(&service.db, id, IDENTIFICATION_FIELDS).await {
                    Ok(Some(child)) if can_reidentify(&child) => {
                        next = Some(child);
                        break;
                    }
                    Ok(_) => continue,
                    Err(err) => {
                        failure.get_or_insert(ScrapeError::Database(err));
                    }
                }
            }
            let Some(child) = next else {
                break;
            };
            current = (child, None);
        }
        service.hooks.invalidate().await;
        if !identified.is_empty() {
            service.hooks.identified(library_id, identified, false);
        }
        match failure {
            Some(err) => Err(err),
            None => Ok(updated),
        }
    }
}
/// Emby searches for a season/episode through the Series provider endpoint,
/// then applies the selected show identity to the child coordinates. Keep the
/// series IDs out of the child's canonical identity: providers receive a
/// hierarchy key and replace it with the actual season/episode IDs after the
/// scrape succeeds.
pub fn series_search_ids_for_child(
    row: &emby_db::models::MediaItemRow,
    provider_ids: &ManualProviderIds,
) -> ScrapeResult<Value> {
    series_search_ids_for_child_fields(
        &row.r#type,
        row.parent_index_number,
        row.index_number,
        provider_ids,
    )
}

pub fn series_search_ids_for_child_fields(
    item_type: &str,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
    provider_ids: &ManualProviderIds,
) -> ScrapeResult<Value> {
    let suffix = match (item_type, parent_index_number, index_number) {
        ("Season", _, Some(season)) if season >= 0 => format!(":{season}"),
        ("Episode", Some(season), Some(episode)) if season >= 0 && episode > 0 => {
            format!(":{season}:{episode}")
        }
        ("Season", _, _) => {
            return Err(ScrapeError::ValidationError(
                "A season number is required to apply a series search result to a season".into(),
            ));
        }
        ("Episode", _, _) => {
            return Err(ScrapeError::ValidationError(
                "Season and episode numbers are required to apply a series search result".into(),
            ));
        }
        _ => return Ok(json!(provider_ids)),
    };

    let mut child_ids = serde_json::Map::new();
    if let Some(id) = provider_ids.get("Tmdb") {
        child_ids.insert("Tmdb".into(), json!(format!("{id}{suffix}")));
        child_ids.insert("TmdbSeries".into(), json!(id));
    }
    if let Some(id) = provider_ids.get("Tvdb") {
        child_ids.insert("Tvdb".into(), json!(format!("{id}{suffix}")));
    }
    if let Some(id) = provider_ids.get("Bangumi") {
        child_ids.insert("Bangumi".into(), json!(format!("{id}{suffix}")));
    }
    if child_ids.is_empty() {
        return Err(ScrapeError::ValidationError(
            "A Tmdb, Tvdb or Bangumi series ID is required for a season or episode".into(),
        ));
    }
    Ok(Value::Object(child_ids))
}

pub fn is_bangumi_search_result(body: &Value, provider_ids: &ManualProviderIds) -> bool {
    provider_ids.contains_key("Bangumi")
        || body
            .get("SearchProviderName")
            .or_else(|| body.get("searchProviderName"))
            .and_then(Value::as_str)
            .is_some_and(|name| fetcher_matches(name, "Bangumi"))
}

pub fn include_bangumi_in_scrape_options(
    opts: &mut crate::scraper::ScrapeOptions,
    item_type: &str,
) {
    if !opts
        .metadata_fetcher_order
        .iter()
        .any(|name| fetcher_matches(name, "Bangumi"))
    {
        opts.metadata_fetcher_order.insert(0, "Bangumi".to_string());
        opts.metadata_fetchers_configured = true;
    }
    if !item_type.eq_ignore_ascii_case("Episode")
        && !opts
            .image_fetcher_order
            .iter()
            .any(|name| fetcher_matches(name, "Bangumi"))
    {
        opts.image_fetcher_order.insert(0, "Bangumi".to_string());
        opts.image_fetchers_configured = true;
    }
}
