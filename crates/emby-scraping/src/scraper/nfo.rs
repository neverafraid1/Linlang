use super::*;

#[derive(Default)]
pub(super) struct LocalNfo {
    pub(super) metadata: Option<MetadataResult>,
    pub(super) write_path: Option<PathBuf>,
}

impl LocalNfo {
    async fn read_checked(path: &Path) -> emby_scanner::ScannerResult<Self> {
        use emby_scanner::ScannerError::IoError;
        let metadata = match parse_file(path).await {
            Ok(metadata) => Some(nfo_to_metadata_result(metadata)),
            Err(IoError(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                // A dangling symlink must never be replaced by a generated NFO.
                match tokio::fs::symlink_metadata(path).await {
                    Ok(_) => return Ok(Self::default()),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                    Err(error) => return Err(IoError(error)),
                }
            }
            Err(error @ IoError(_)) => return Err(error),
            Err(error) => {
                warn!(path = %path.display(), %error, "Preserving invalid local NFO");
                return Ok(Self::default());
            }
        };
        Ok(Self {
            metadata,
            write_path: Some(path.to_owned()),
        })
    }

    pub(super) async fn prepare(
        media_path: Option<&Path>,
        nfo_path: Option<&Path>,
        item_type: &str,
        options: &ScrapeOptions,
    ) -> emby_scanner::ScannerResult<Self> {
        let save = options.save_local_metadata && !options.fill_missing_only;
        let canonical = media_path.map(|path| nfo_path_for_media_item(path, item_type));
        let mut local = Self::default();
        if options.read_local_metadata
            && let Some(source) = nfo_path.or(canonical.as_deref())
        {
            local = Self::read_checked(source).await?;
            if local.write_path.is_none() {
                return Ok(local);
            }
        }
        // A separate scan source never authorizes replacing an unchecked target.
        if !save || canonical.is_none() {
            local.write_path = None;
        } else if let Some(path) = canonical.as_deref()
            && local.write_path.as_deref() != Some(path)
        {
            local.write_path = Self::read_checked(path).await?.write_path;
        }
        Ok(local)
    }
}

pub(super) async fn save_local_nfo(
    path: Option<&Path>,
    merged: &MetadataResult,
    item_type: &str,
) -> anyhow::Result<()> {
    if let Some(path) = path {
        write_nfo(path, &build_nfo_data(merged, item_type)).await?;
    }
    Ok(())
}

/// 把 NfoMetadata 转换为 MetadataResult
pub(super) fn nfo_to_metadata_result(nfo: NfoMetadata) -> MetadataResult {
    let actors: Vec<PersonInfo> = nfo
        .actors
        .iter()
        .map(|a| PersonInfo {
            name: a.name.clone(),
            role: a.role.clone(),
            order: a.order,
            image_url: a.thumb.clone(),
            provider_ids: a.provider_ids.clone(),
        })
        .collect();

    let directors: Vec<PersonInfo> = nfo
        .directors
        .iter()
        .map(|d| PersonInfo {
            name: d.clone(),
            role: Some("Director".into()),
            ..Default::default()
        })
        .collect();

    let writers: Vec<PersonInfo> = nfo
        .writers
        .iter()
        .map(|w| PersonInfo {
            name: w.clone(),
            role: Some("Writer".into()),
            ..Default::default()
        })
        .collect();

    MetadataResult {
        lock_data: nfo.lock_data,
        locked_fields: nfo.locked_fields,
        collection_id: nfo.collection_tmdb_id,
        collection_name: nfo.collection_name,
        production_locations: nfo.countries,
        title: nfo.title.or(nfo.episode_title),
        original_title: nfo.original_title,
        sort_title: nfo.sort_title,
        overview: nfo.plot,
        tagline: nfo.tagline,
        year: nfo.year,
        premiere_date: nfo.premiered.or(nfo.aired),
        status: nfo.status,
        runtime_minutes: nfo.runtime,
        community_rating: nfo.rating,
        official_rating: nfo.mpaa,
        genres: nfo.genres,
        tags: nfo.tags,
        studios: nfo.studios,
        directors,
        writers,
        actors,
        provider_ids: nfo.provider_ids,
        season_number: nfo.season,
        episode_number: nfo.episode,
        ..Default::default()
    }
}

/// 从合并后的 MetadataResult 构建 NfoWriteData
pub(super) fn build_nfo_data(meta: &MetadataResult, item_type: &str) -> NfoWriteData {
    let actors: Vec<NfoWriteActor> = meta
        .actors
        .iter()
        .map(|a| NfoWriteActor {
            name: a.name.clone(),
            role: a.role.clone(),
            order: a.order,
            thumb: a.image_url.clone(),
            provider_ids: a.provider_ids.clone(),
        })
        .collect();

    NfoWriteData {
        item_type: match item_type {
            "Series" => "tvshow".into(),
            "Season" => "season".into(),
            "Episode" => "episodedetails".into(),
            _ => "movie".into(),
        },
        title: meta.title.clone(),
        original_title: meta.original_title.clone(),
        sort_title: meta.sort_title.clone(),
        year: meta.year,
        plot: meta.overview.clone(),
        tagline: meta.tagline.clone(),
        rating: meta.community_rating,
        mpaa: meta.official_rating.clone(),
        runtime: meta.runtime_minutes,
        genres: meta.genres.clone(),
        tags: meta.tags.clone(),
        studios: meta.studios.clone(),
        countries: meta.production_locations.clone(),
        collection_name: meta.collection_name.clone(),
        collection_tmdb_id: meta.collection_id.clone(),
        directors: meta.directors.iter().map(|d| d.name.clone()).collect(),
        writers: meta.writers.iter().map(|w| w.name.clone()).collect(),
        actors,
        premiered: meta.premiere_date.clone(),
        status: meta.status.clone(),
        tmdb_id: meta.provider_ids.get("Tmdb").cloned(),
        imdb_id: meta.provider_ids.get("Imdb").cloned(),
        tvdb_id: meta.provider_ids.get("Tvdb").cloned(),
        bangumi_id: meta.provider_ids.get("Bangumi").cloned(),
        season: meta.season_number,
        episode: meta.episode_number,
    }
}
