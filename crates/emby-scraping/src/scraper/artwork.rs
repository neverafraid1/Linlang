use super::*;

#[derive(Default)]
pub(super) struct LocalArtwork {
    tags: HashMap<String, String>,
    backdrops: Vec<String>,
    added: bool,
}

impl ScrapeSession<'_> {
    pub(super) async fn load_local_artwork(&self) -> anyhow::Result<LocalArtwork> {
        let item_id = self.item_id;
        let (mut tags, mut backdrops) = existing_image_tags(self.pool, item_id).await?;
        if self.row.is_locked() || row_has_locked_field(self.row, "Images") {
            return Ok(LocalArtwork {
                added: false,
                tags,
                backdrops,
            });
        }
        let changed = apply_local_images(self, &mut tags, &mut backdrops).await?;
        if changed {
            self.catalog_written.store(true, Ordering::Relaxed);
        }
        Ok(LocalArtwork {
            added: changed,
            tags,
            backdrops,
        })
    }

    pub(super) async fn image_only_metadata(
        &self,
        series: &SeriesLookup<'_>,
        providers: &[&ScrapeSource<'_>],
    ) -> anyhow::Result<Option<MetadataResult>> {
        let mut provider_ids = provider_ids_json_to_map(&self.row.provider_ids);
        if matches!(self.media_type, MediaType::Season | MediaType::Episode) {
            // `images_only` never validates child metadata against TMDB;
            // do not trust a potentially stale historical `TmdbSeries`.
            provider_ids.remove("TmdbSeries");
        }
        let merged = MetadataResult {
            provider_ids,
            ..Default::default()
        };
        for source in providers {
            if source.provider.posterizarr().is_some()
                || image_external_id(series, self.media_type, source.name, &merged)
                    .await?
                    .is_some_and(|id| !id.trim().is_empty())
            {
                return Ok(Some(merged));
            }
        }
        Ok(None)
    }

    pub(super) async fn images_only(
        &mut self,
        providers: &[&ScrapeSource<'_>],
        merged: &MetadataResult,
    ) -> anyhow::Result<ScrapeOutcome> {
        let language = self
            .options
            .preferred_image_language
            .as_deref()
            .unwrap_or(self.lang);
        let row = self.row;
        let result = refresh_artwork(self, row, providers, language, merged).await?;
        if self.stale_snapshot.load(Ordering::Relaxed) {
            return Ok(self.stale_outcome());
        }
        if !result.changed && !result.dispatch {
            return Ok(ScrapeOutcome::NoMatch);
        }
        Ok(ScrapeOutcome::Updated {
            tmdb_collection_id: None,
            tmdb_collection_name: None,
            posterizarr_dispatch_needed: result.dispatch,
        })
    }

    pub(super) async fn no_metadata(
        &self,
        last_provider_error: Option<anyhow::Error>,
    ) -> anyhow::Result<ScrapeOutcome> {
        let name = self.name;
        // Without a trusted provider identity there is no safe way to join a
        // newly found file to another work. Local artwork can still be stored
        // against its provisional entity, while existing metadata & artwork
        // remain untouched even during forced refreshes.
        let artwork = self.load_local_artwork().await?;
        // Successfully importing a poster says nothing about a failed lookup.
        if let Some(error) = last_provider_error {
            return Err(error);
        }
        debug!("No metadata found for '{}'", name);
        if !artwork.added {
            return Ok(ScrapeOutcome::NoMatch);
        }
        info!("Imported local images for '{}'", name);
        Ok(ScrapeOutcome::Updated {
            tmdb_collection_id: None,
            posterizarr_dispatch_needed: false,
            tmdb_collection_name: None,
        })
    }
}

pub(super) fn dispatch_on_miss(kind: &str, replace_images: bool) -> bool {
    kind == "Primary" || (replace_images && kind == "Backdrop")
}

pub(super) struct ArtworkResult {
    pub(super) changed: bool,
    pub(super) dispatch: bool,
}

fn validated_tmdb_series_id(merged: &MetadataResult) -> Option<&str> {
    let series_id = merged
        .provider_ids
        .get("TmdbSeries")
        .map(String::as_str)
        .map(str::trim)
        .filter(|id| emby_metadata::merge::is_numeric_provider_id(id))?;
    // A real TMDB Season/Episode lookup always returns a numeric child `Tmdb`
    // ID alongside `TmdbSeries`.
    let has_child_tmdb = merged
        .provider_ids
        .get("Tmdb")
        .map(String::as_str)
        .map(str::trim)
        .is_some_and(emby_metadata::merge::is_numeric_provider_id);
    has_child_tmdb.then_some(series_id)
}

fn has_stale_historical_tmdb_series(session: &ScrapeSession<'_>, merged: &MetadataResult) -> bool {
    if !matches!(session.media_type, MediaType::Season | MediaType::Episode) {
        return false;
    }
    let Some(merged_series) = merged
        .provider_ids
        .get("TmdbSeries")
        .map(String::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
    else {
        return false;
    };
    let stored = provider_ids_json_to_map(&session.row.provider_ids);
    let stored_series = stored.get("TmdbSeries").map(String::as_str).map(str::trim);
    let stored_tmdb = stored.get("Tmdb").map(String::as_str).map(str::trim);
    let merged_tmdb = merged
        .provider_ids
        .get("Tmdb")
        .map(String::as_str)
        .map(str::trim);
    // When both `TmdbSeries` and numeric `Tmdb` are unchanged from the pre-scrape
    // DB row (not promoted from a `series:season[:ep]` hierarchy key in this run),
    // TMDB cannot have validated a different series ID during this scrape.
    stored_series == Some(merged_series)
        && stored_tmdb == merged_tmdb
        && stored_tmdb.is_some_and(emby_metadata::merge::is_numeric_provider_id)
}

fn parse_positive_u64(value: &str) -> Option<u64> {
    value.trim().parse::<u64>().ok().filter(|n| *n > 0)
}

async fn asset_ids(
    series: &SeriesLookup<'_>,
    media_type: MediaType,
    merged: &MetadataResult,
) -> anyhow::Result<AssetIds> {
    if matches!(media_type, MediaType::Season | MediaType::Episode) {
        let row = series.get().await?;
        let validated_tmdb = validated_tmdb_series_id(merged).and_then(parse_positive_u64);
        if validated_tmdb.is_none() && row.is_none() {
            return Ok(AssetIds::default());
        }
        let parent_tmdb = row
            .and_then(|r| r.ids.get("Tmdb"))
            .map(String::as_str)
            .and_then(parse_positive_u64);
        let tmdb = validated_tmdb.or(parent_tmdb);
        let cross_series_tmdb =
            validated_tmdb.is_some() && parent_tmdb.is_some() && validated_tmdb != parent_tmdb;
        let tvdb = (!cross_series_tmdb)
            .then(|| {
                row.and_then(|r| r.ids.get("Tvdb"))
                    .map(String::as_str)
                    .and_then(parse_positive_u64)
            })
            .flatten();
        let (season, episode) =
            child_asset_coords(media_type, validated_tmdb.is_some(), merged, row);
        return Ok(AssetIds {
            tmdb,
            tvdb,
            season,
            episode,
        });
    }
    let number = |name: &str| {
        merged
            .provider_ids
            .get(name)
            .map(String::as_str)
            .and_then(parse_positive_u64)
    };
    Ok(AssetIds {
        tmdb: number("Tmdb"),
        tvdb: number("Tvdb"),
        season: None,
        episode: None,
    })
}

fn child_asset_coords(
    media_type: MediaType,
    prefer_merged: bool,
    merged: &MetadataResult,
    row: Option<&SeriesContext>,
) -> (Option<i32>, Option<i32>) {
    if media_type == MediaType::Season {
        let season = prefer_merged
            .then(|| merged.season_number.filter(|&n| n >= 0))
            .flatten()
            .or_else(|| row.and_then(|r| r.index_number));
        return (season, None);
    }
    let season = prefer_merged
        .then(|| merged.season_number.filter(|&n| n >= 0))
        .flatten()
        .or_else(|| row.and_then(|r| r.parent_index_number));
    let episode = prefer_merged
        .then(|| merged.episode_number.filter(|&n| n > 0))
        .flatten()
        .or_else(|| row.and_then(|r| r.index_number));
    (season, episode)
}

const LOCK_FIELD_ALIASES: &[(&str, &[&str])] = &[
    ("name", &["name", "title"]),
    ("sortname", &["sortname", "sorttitle", "forcedsortname"]),
    ("tagline", &["tagline", "taglines"]),
    ("runtime", &["runtime", "runtimeticks"]),
    ("overview", &["overview", "plot", "outline", "description"]),
    ("productionyear", &["productionyear", "year"]),
    (
        "premieredate",
        &["premieredate", "premiered", "aired", "releasedate"],
    ),
    ("communityrating", &["communityrating", "rating"]),
    (
        "officialrating",
        &["officialrating", "mpaa", "certification", "contentrating"],
    ),
    ("genres", &["genres", "genre"]),
    ("studios", &["studios", "studio"]),
    ("tags", &["tags", "tag"]),
    ("productionlocations", &["productionlocations", "country"]),
    (
        "cast",
        &[
            "cast", "actor", "director", "credits", "people", "actors", "writer",
        ],
    ),
    ("providerids", &["providerids", "uniqueid"]),
    ("collection", &["collection", "set"]),
    ("indexnumber", &["indexnumber", "episode"]),
];

fn canonical_lock_key(name: &str) -> &str {
    let trimmed = name.trim();
    for &(canonical, aliases) in LOCK_FIELD_ALIASES {
        if aliases
            .iter()
            .any(|alias| trimmed.eq_ignore_ascii_case(alias))
        {
            return canonical;
        }
    }
    if emby_core::metadata_fields::managed_tags().any(|tag| trimmed.eq_ignore_ascii_case(tag)) {
        return "providerids";
    }
    trimmed
}

/// Zero-allocation check for whether `field` (or any of its Emby/Kodi NFO aliases)
/// is locked inside a JSON array `locked_fields` value.
pub fn json_has_locked_field(locked_fields: &serde_json::Value, field: &str) -> bool {
    let Some(entries) = locked_fields.as_array() else {
        return false;
    };
    if entries.is_empty() {
        return false;
    }
    let wanted = canonical_lock_key(field);
    entries
        .iter()
        .filter_map(serde_json::Value::as_str)
        .any(|entry| canonical_lock_key(entry).eq_ignore_ascii_case(wanted))
}

pub(super) fn row_has_locked_field(row: &MediaItemRow, field: &str) -> bool {
    json_has_locked_field(&row.locked_fields, field)
}

pub(super) fn artwork_is_locked(row: &MediaItemRow, merged: &MetadataResult) -> bool {
    row.is_locked()
        || merged.lock_data
        || row_has_locked_field(row, "Images")
        || field_locked(&merged.locked_fields, "Images")
}

pub(super) async fn refresh_artwork(
    session: &mut ScrapeSession<'_>,
    existing_row: &MediaItemRow,
    image_providers: &[&ScrapeSource<'_>],
    image_lang: &str,
    merged: &MetadataResult,
) -> anyhow::Result<ArtworkResult> {
    if artwork_is_locked(existing_row, merged) {
        return Ok(ArtworkResult {
            changed: false,
            dispatch: false,
        });
    }
    let pool = session.pool;
    let item_id = existing_row.id;
    let series = SeriesLookup::new(pool, item_id);
    let options = session.options;
    // Metadata-only refreshes preserve cached artwork. For `replace_images`,
    // keep the existing DB rows intact until fresh artwork downloads succeed so
    // an upstream failure never leaves the item without posters or backdrops.
    let (local, before) = if options.replace_images {
        let slots = emby_db::repo::images::entity_image_slots(pool, existing_row.entity_id).await?;
        (LocalArtwork::default(), Some(slots))
    } else {
        (session.load_local_artwork().await?, None)
    };
    // Already committed slots do not enter the download plan again. Complete
    // missing local copies on a retry, without replacing the user's files.
    if session.retrying
        && options.save_artwork_into_media_folders
        && !options.replace_images
        && (!local.tags.is_empty() || !local.backdrops.is_empty())
    {
        restore_missing_copies(session, existing_row.entity_id).await?;
    }
    let mut result = ArtworkResult {
        changed: local.added,
        dispatch: false,
    };
    let sanitized_merged;
    let artwork_merged = if has_stale_historical_tmdb_series(session, merged) {
        let mut copy = merged.clone();
        copy.provider_ids.remove("TmdbSeries");
        sanitized_merged = copy;
        &sanitized_merged
    } else {
        merged
    };
    let mut artwork = ArtworkRefresh {
        changed: false,
        tags: local.tags,
        backdrops: local.backdrops,
        downloaded: HashSet::new(),
        staged: Vec::new(),
        client: build_http_client_with_policy(session.proxy_url, session.options.outbound_policy)?,
        observed: existing_row,
    };
    result.dispatch = artwork
        .fill_providers(
            session,
            &series,
            image_providers,
            artwork_merged,
            image_lang,
        )
        .await?;
    if session.stale_snapshot.load(Ordering::Relaxed) {
        return Ok(result);
    }
    result.changed |= match before {
        Some(slots) => artwork.commit(session, &slots).await?,
        None => artwork.changed,
    };
    Ok(result)
}

pub(super) struct ArtworkRefresh<'a> {
    pub(super) changed: bool,
    pub(super) tags: HashMap<String, String>,
    pub(super) backdrops: Vec<String>,
    pub(super) downloaded: HashSet<String>,
    pub(super) staged: Vec<StagedImage>,
    pub(super) client: reqwest::Client,
    pub(super) observed: &'a MediaItemRow,
}

pub(super) struct ArtworkDownload<'a> {
    pub(super) kind: &'static str,
    pub(super) candidates: Vec<&'a RemoteImageResult>,
    pub(super) limit: usize,
    pub(super) min_width: u32,
}

impl<'a> ArtworkDownload<'a> {
    async fn fetch(
        self,
        client: &reqwest::Client,
        cache_dir: &Path,
        existing_backdrops: &[String],
        policy: emby_metadata::provider::OutboundPolicy,
        cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> ProviderResult<Vec<(&'static str, StoredImageBlob, &'a RemoteImageResult)>> {
        let mut found = Vec::new();
        let mut tags = HashSet::new();
        for image in self.candidates {
            let stored = match emby_metadata::images::download_image_with_policy_cancelable(
                client, &image.url, cache_dir, policy, cancel_rx,
            )
            .await
            {
                Ok(blob) => blob,
                // The remote bytes were valid or the request was cancelled.
                // Trying another URL cannot repair a local blob write failure
                // and must never swallow cancellation.
                Err(error @ (MetadataError::IoError(_) | MetadataError::Cancelled(_))) => {
                    return Err(error);
                }
                Err(error) => {
                    warn!(kind = self.kind, %error, "Artwork download failed");
                    continue;
                }
            };
            if stored.width.is_some_and(|width| width < self.min_width) {
                continue;
            }
            if self.kind == "Backdrop"
                && (existing_backdrops.contains(&stored.tag) || !tags.insert(stored.tag.clone()))
            {
                continue;
            }
            found.push((self.kind, stored, image));
            if found.len() == self.limit {
                break;
            }
        }
        Ok(found)
    }
}

impl ArtworkRefresh<'_> {
    pub(super) async fn fill_providers(
        &mut self,
        session: &mut ScrapeSession<'_>,
        series: &SeriesLookup<'_>,
        image_providers: &[&ScrapeSource<'_>],
        artwork_merged: &MetadataResult,
        image_lang: &str,
    ) -> anyhow::Result<bool> {
        let media_type = session.media_type;
        let options = session.options;
        let mut dispatch = false;
        for src in image_providers {
            if image_requirements_satisfied(&self.tags, &self.backdrops, options) {
                break;
            }
            if let Some(fetcher) = src.provider.posterizarr() {
                dispatch |= self
                    .fill_posterizarr(session, series, fetcher, artwork_merged)
                    .await?;
                if session.stale_snapshot.load(Ordering::Relaxed) {
                    return Ok(false);
                }
                continue;
            }
            if src.name == "TheMovieDb"
                && media_type == MediaType::Episode
                && self
                    .fill_episode_still(session, artwork_merged, image_lang)
                    .await?
            {
                continue;
            }
            let ext_id = image_external_id(series, media_type, src.name, artwork_merged).await?;
            if !session.sync_series_snapshot(series) {
                return Ok(false);
            }
            let Some(ext_id) = ext_id else {
                continue;
            };
            let images = match src.provider.get_images(&ext_id, media_type).await {
                Ok(images) => images,
                Err(error) if error.is_cancelled() => return Err(error.into()),
                Err(MetadataError::NotFound(message)) => {
                    debug!("{} has no images for {ext_id}: {message}", src.name);
                    continue;
                }
                Err(error) => {
                    warn!("{} get_images failed for {ext_id}: {error}", src.name);
                    continue;
                }
            };
            self.fill(session, &images, image_lang).await?;
        }

        Ok(dispatch)
    }

    async fn fill_posterizarr(
        &mut self,
        session: &mut ScrapeSession<'_>,
        series: &SeriesLookup<'_>,
        fetcher: &PosterizarrImageFetcher,
        merged: &MetadataResult,
    ) -> anyhow::Result<bool> {
        let opts = session.options;
        let primary = opts.image_limit("Primary") > 0 && !self.tags.contains_key("Primary");
        let backdrop = opts.image_limit("Backdrop") > 0
            && self.backdrops.is_empty()
            && matches!(session.media_type, MediaType::Movie | MediaType::Series);
        if !primary && !backdrop {
            return Ok(false);
        }
        let ids = asset_ids(series, session.media_type, merged).await?;
        if !session.sync_series_snapshot(series) {
            return Ok(false);
        }
        if ids.tmdb.is_none() && ids.tvdb.is_none() {
            return Ok(false);
        }
        let mut dispatch = false;
        for (kind, wanted) in [("Primary", primary), ("Backdrop", backdrop)] {
            if !wanted {
                continue;
            }
            match fetcher
                .fetch_existing_asset(session.media_type, kind, &ids, opts.library_name.as_deref())
                .await
            {
                PosterizarrFetchResult::Miss => {
                    dispatch |= dispatch_on_miss(kind, opts.replace_images)
                }
                PosterizarrFetchResult::Cancelled(reason) => {
                    return Err(MetadataError::Cancelled(reason).into());
                }
                PosterizarrFetchResult::Error(error) => {
                    debug!(%error, kind, "Posterizarr unavailable")
                }
                PosterizarrFetchResult::Hit {
                    bytes,
                    content_type,
                } => {
                    self.store_asset(session, kind, bytes, content_type).await?;
                }
            }
        }
        Ok(dispatch)
    }

    pub(super) async fn store_asset(
        &mut self,
        session: &ScrapeSession<'_>,
        kind: &str,
        bytes: Vec<u8>,
        content_type: &str,
    ) -> anyhow::Result<()> {
        let Ok((bytes, (width, height))) =
            emby_metadata::images::validate_remote_image(bytes).await
        else {
            warn!(kind, "Posterizarr returned a corrupt image");
            return Ok(());
        };
        if width < session.options.image_min_width(kind) {
            return Ok(());
        }
        let mut stored = emby_metadata::images::store_image_blob(
            session.cache_dir,
            bytes,
            Some(content_type),
            None,
        )
        .await?;
        stored.width = Some(width);
        stored.height = Some(height);
        self.record(session, kind, stored, None).await
    }

    async fn commit(
        self,
        session: &ScrapeSession<'_>,
        before: &emby_db::repo::images::ImageSlots,
    ) -> anyhow::Result<bool> {
        if self.staged.is_empty() {
            return Ok(self.changed);
        }
        let Some(emby_db::repo::images::ImageReplacement {
            changed,
            removed_paths,
            accepted_types,
        }) = emby_db::repo::images::replace_unchanged_entity_images(
            session.pool,
            self.observed,
            &session.observed_identity,
            &self.staged,
            before,
        )
        .await?
        else {
            return Ok(false);
        };
        if changed {
            session.catalog_written.store(true, Ordering::Relaxed);
        }
        if !removed_paths.is_empty()
            && let Err(error) = session
                .artwork
                .remove_unreferenced(session.pool, session.cache_dir, &removed_paths)
                .await
        {
            warn!(%error, "Cannot remove replaced item artwork after commit");
        }
        for image in &self.staged {
            if !accepted_types.contains(&image.image_type) {
                continue;
            }
            save_published_copy_verified(
                session,
                &image.image_type,
                image.image_index,
                Path::new(&image.path),
                &image.format,
                Some((self.observed.entity_id, image.tag.as_str())),
            )
            .await?;
        }
        Ok(changed)
    }

    // TMDB episode artwork consists of stills. Try the season payload first
    // and request the full still list only when the primary slot remains empty.
    async fn fill_episode_still(
        &mut self,
        session: &ScrapeSession<'_>,
        merged: &MetadataResult,
        language: &str,
    ) -> anyhow::Result<bool> {
        if session.options.image_limit("Primary") == 0 || self.tags.contains_key("Primary") {
            return Ok(true);
        }
        let Some(url) = &merged.primary_image_url else {
            return Ok(false);
        };
        let still = RemoteImageResult {
            url: url.clone(),
            thumbnail_url: None,
            image_type: "Primary".into(),
            width: None,
            height: None,
            language: None,
            provider_name: "TheMovieDb".into(),
            rating: None,
            vote_count: None,
        };
        self.fill(session, &[still], language).await?;
        Ok(self.tags.contains_key("Primary"))
    }

    pub(super) fn plan<'a>(
        &mut self,
        images: &'a [RemoteImageResult],
        language: &str,
        options: &ScrapeOptions,
    ) -> Vec<ArtworkDownload<'a>> {
        let mut downloads = Vec::new();
        for kind in [
            "Primary", "Logo", "Thumb", "Banner", "Disc", "Art", "Backdrop",
        ] {
            let limit = if kind == "Backdrop" {
                options
                    .image_limit(kind)
                    .saturating_sub(self.backdrops.len())
            } else {
                usize::from(options.image_limit(kind) > 0 && !self.tags.contains_key(kind))
            };
            if limit == 0 {
                continue;
            }
            let min_width = options.image_min_width(kind);
            let mut candidates = ranked_remote_images(images, kind, language, min_width);
            let mut seen = HashSet::new();
            candidates.retain(|&image| seen.insert(image.url.as_str()));
            if kind == "Backdrop" {
                candidates.retain(|image| self.downloaded.insert(image.url.clone()));
            } else {
                candidates.truncate(4);
            }
            if !candidates.is_empty() {
                downloads.push(ArtworkDownload {
                    kind,
                    candidates,
                    limit,
                    min_width,
                });
            }
        }
        downloads
    }

    pub(super) async fn fill(
        &mut self,
        session: &ScrapeSession<'_>,
        images: &[RemoteImageResult],
        language: &str,
    ) -> anyhow::Result<()> {
        self.fill_with_policy(session, images, language, session.options.outbound_policy)
            .await
    }

    pub(super) async fn fill_with_policy(
        &mut self,
        session: &ScrapeSession<'_>,
        images: &[RemoteImageResult],
        language: &str,
        policy: emby_metadata::provider::OutboundPolicy,
    ) -> anyhow::Result<()> {
        let plans = self.plan(images, language, session.options);
        let mut downloads = Vec::with_capacity(plans.len());
        for plan in plans {
            downloads.push(plan.fetch(
                &self.client,
                session.cache_dir,
                &self.backdrops,
                policy,
                session.cancel_rx,
            ));
        }
        // Buffered polls four independent types concurrently and emits them
        // in plan order. Workers only produce validated, content-addressed blobs.
        let batches = stream::iter(downloads)
            .buffered(4)
            .collect::<Vec<_>>()
            .await;
        let mut resolved = Vec::with_capacity(batches.len());
        for batch in batches {
            resolved.push(batch?);
        }
        for batch in resolved {
            for (kind, stored, image) in batch {
                self.record(session, kind, stored, Some(image)).await?;
            }
        }
        Ok(())
    }

    async fn record(
        &mut self,
        session: &ScrapeSession<'_>,
        kind: &str,
        stored: StoredImageBlob,
        image: Option<&RemoteImageResult>,
    ) -> anyhow::Result<()> {
        let backdrop = kind == "Backdrop";
        if backdrop && self.backdrops.contains(&stored.tag) {
            return Ok(());
        }
        let index = if backdrop {
            i32::try_from(self.backdrops.len())?
        } else {
            0
        };
        let image = stage_image(kind, index, &stored, image);
        if session.options.replace_images {
            self.staged.push(image);
        } else {
            let slot = (!backdrop).then_some(index);
            // A user lock skips this image. Persistence errors must reach
            // scrape_tracked so they cannot acknowledge unfinished work.
            if !publish_scraped_image(
                session.pool,
                "Entity",
                self.observed.entity_id,
                slot,
                &image,
                &self.observed.provider_ids,
                Some(&session.observed_identity),
                false,
            )
            .await?
            {
                return Ok(());
            }
            session.catalog_written.store(true, Ordering::Relaxed);
            save_published_copy(session, kind, index, &stored.path, &stored.format).await?;
        }
        self.changed = true;
        if backdrop {
            self.backdrops.push(stored.tag);
        } else {
            self.tags.insert(kind.to_string(), stored.tag);
        }
        Ok(())
    }
}

async fn restore_missing_copies(session: &ScrapeSession<'_>, entity_id: i64) -> anyhow::Result<()> {
    let blobs = session.cache_dir.join("images/blobs");
    let images =
        emby_db::repo::images::list_owner_images_ordered(session.pool, "Entity", entity_id).await?;
    for image in images {
        let path = Path::new(&image.path);
        // Only a managed blob is an export source. A local image may be the
        // user's own sidecar, or belong to a sibling media directory.
        if path.parent().and_then(Path::parent) != Some(blobs.as_path()) {
            continue;
        }
        if let Some(format) = path.extension().and_then(|s| s.to_str()) {
            save_published_copy(session, &image.image_type, image.image_index, path, format)
                .await?;
        }
    }
    Ok(())
}

async fn save_published_copy(
    session: &ScrapeSession<'_>,
    kind: &str,
    index: i32,
    path: &Path,
    format: &str,
) -> anyhow::Result<()> {
    save_published_copy_verified(session, kind, index, path, format, None).await
}

async fn save_published_copy_verified(
    session: &ScrapeSession<'_>,
    kind: &str,
    index: i32,
    path: &Path,
    format: &str,
    expected_entity_slot_tag: Option<(i64, &str)>,
) -> anyhow::Result<()> {
    if session.options.save_artwork_into_media_folders {
        save_local_artwork_copy_verified(
            session,
            kind,
            index,
            path,
            format,
            expected_entity_slot_tag,
        )
        .await
        .map_err(|error| error.context(format!("Cannot save {kind} artwork beside the media")))?;
    }
    Ok(())
}

/// 构建带代理的 HTTP client（用于图片下载）
pub(super) fn build_http_client(proxy_url: Option<&str>) -> anyhow::Result<reqwest::Client> {
    build_http_client_with_policy(
        proxy_url,
        emby_metadata::provider::OutboundPolicy::PublicOnly,
    )
}

pub(super) fn build_http_client_with_policy(
    proxy_url: Option<&str>,
    policy: emby_metadata::provider::OutboundPolicy,
) -> anyhow::Result<reqwest::Client> {
    emby_metadata::provider::shared_http_client_with_policy(
        proxy_url,
        std::time::Duration::from_secs(60),
        policy,
    )
    .map_err(|_| {
        // Never surface underlying reqwest errors that may contain proxy credentials.
        anyhow::anyhow!("Cannot initialize artwork HTTP client. Check the proxy configuration.")
    })
}

async fn tmdb_child_image_key(
    series: &SeriesLookup<'_>,
    media_type: MediaType,
    merged: &MetadataResult,
) -> anyhow::Result<Option<String>> {
    if let Some(series_id) = validated_tmdb_series_id(merged) {
        match media_type {
            MediaType::Season => {
                if let Some(season) = merged.season_number.filter(|&n| n >= 0) {
                    return Ok(Some(format!("{series_id}:{season}")));
                }
            }
            MediaType::Episode => {
                if let Some((season, episode)) = merged
                    .season_number
                    .filter(|&n| n >= 0)
                    .zip(merged.episode_number.filter(|&n| n > 0))
                {
                    return Ok(Some(format!("{series_id}:{season}:{episode}")));
                }
            }
            _ => {}
        }
    }
    Ok(series.key(media_type, "Tmdb").await?)
}

pub(super) async fn image_external_id(
    series: &SeriesLookup<'_>,
    media_type: MediaType,
    provider_name: &str,
    merged: &MetadataResult,
) -> anyhow::Result<Option<String>> {
    let id = match provider_name {
        "TheMovieDb" => match media_type {
            MediaType::Season | MediaType::Episode => {
                tmdb_child_image_key(series, media_type, merged).await?
            }
            _ => merged.provider_ids.get("Tmdb").cloned(),
        },
        "TheTvDb" => match media_type {
            MediaType::Person => None,
            MediaType::Season | MediaType::Episode if !merged.provider_ids.contains_key("Tvdb") => {
                series.key(media_type, "Tvdb").await?
            }
            _ => merged.provider_ids.get("Tvdb").cloned(),
        },
        "FanArt" | "Fanart" | "fanart.tv" => match media_type {
            MediaType::Movie => merged.provider_ids.get("Tmdb").cloned(),
            MediaType::Series => merged.provider_ids.get("Tvdb").cloned(),
            MediaType::Season | MediaType::Episode => series.key(media_type, "Tvdb").await?,
            MediaType::Person => None,
        },
        "Bangumi" => match media_type {
            MediaType::Movie | MediaType::Series => merged.provider_ids.get("Bangumi").cloned(),
            MediaType::Season => {
                if let Some(id) = merged
                    .provider_ids
                    .get("BangumiSeries")
                    .or_else(|| merged.provider_ids.get("Bangumi"))
                {
                    Some(id.clone())
                } else {
                    series.key(media_type, "Bangumi").await?
                }
            }
            MediaType::Episode | MediaType::Person => None,
        },
        _ => None,
    };
    Ok(id)
}

pub fn image_requirements_satisfied(
    image_tags: &HashMap<String, String>,
    backdrop_tags: &[String],
    options: &ScrapeOptions,
) -> bool {
    let single_types_satisfied = ["Primary", "Logo", "Thumb", "Banner", "Disc", "Art"]
        .iter()
        .all(|image_type| {
            options.image_limit(image_type) == 0 || image_tags.contains_key(*image_type)
        });
    single_types_satisfied && backdrop_tags.len() >= options.image_limit("Backdrop")
}

pub(super) async fn existing_image_tags(
    pool: &PgPool,
    item_id: i64,
) -> anyhow::Result<(HashMap<String, String>, Vec<String>)> {
    let Some((image_tags, backdrop_tags)) =
        emby_db::repo::images::get_entity_image_tags(pool, item_id).await?
    else {
        return Ok((HashMap::new(), Vec::new()));
    };
    let parsed_image_tags = if image_tags.is_null() {
        HashMap::new()
    } else {
        serde_json::from_value(image_tags).map_err(|error| {
            anyhow::anyhow!(
                "Corrupt image_tags JSONB for item {item_id}; aborting scrape to avoid wiping existing artwork: {error}"
            )
        })?
    };
    let parsed_backdrop_tags = if backdrop_tags.is_null() {
        Vec::new()
    } else {
        serde_json::from_value(backdrop_tags).map_err(|error| {
            anyhow::anyhow!(
                "Corrupt backdrop_image_tags JSONB for item {item_id}; aborting scrape to avoid wiping existing backdrops: {error}"
            )
        })?
    };
    Ok((parsed_image_tags, parsed_backdrop_tags))
}

pub fn best_remote_image<'a>(
    images: &'a [RemoteImageResult],
    image_type: &str,
    language: &str,
    min_width: u32,
) -> Option<&'a RemoteImageResult> {
    ranked_remote_images(images, image_type, language, min_width)
        .into_iter()
        .next()
}

pub(super) fn ranked_remote_images<'a>(
    images: &'a [RemoteImageResult],
    image_type: &str,
    language: &str,
    min_width: u32,
) -> Vec<&'a RemoteImageResult> {
    let mut matching: Vec<&RemoteImageResult> = images
        .iter()
        .filter(|img| img.image_type.eq_ignore_ascii_case(image_type))
        .filter(|img| min_width == 0 || img.width.is_none_or(|width| width >= min_width))
        .collect();
    matching.sort_by(|a, b| {
        remote_image_score(b, image_type, language)
            .partial_cmp(&remote_image_score(a, image_type, language))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    matching
}

pub(super) fn remote_image_score(
    image: &RemoteImageResult,
    image_type: &str,
    language: &str,
) -> f64 {
    let backdrop = image_type.eq_ignore_ascii_case("Backdrop");
    let preferred = language.trim();
    let base = preferred.split('-').next().unwrap_or(preferred);
    let textless = preferred.eq_ignore_ascii_case("none");
    let language_score = match image.language.as_deref() {
        None if backdrop || textless => 1000.0,
        None => 100.0,
        Some(lang) if !textless && lang.eq_ignore_ascii_case(preferred) => {
            if backdrop {
                200.0
            } else {
                1000.0
            }
        }
        Some(lang) if !textless && lang.eq_ignore_ascii_case(base) => {
            if backdrop {
                150.0
            } else {
                900.0
            }
        }
        Some(lang) if lang.eq_ignore_ascii_case("en") => 50.0,
        _ => 0.0,
    };
    let confidence = image.vote_count.map_or(1.0, |count| {
        let votes = f64::from(count);
        votes / (votes + 10.0)
    });
    let quality = image.rating.unwrap_or_default().clamp(0.0, 10.0) * confidence;
    let width = f64::from(image.width.unwrap_or_default().min(3840)) / 10_000.0;
    language_score + quality + width
}

pub(super) fn stage_image(
    image_type: &str,
    image_index: i32,
    stored: &StoredImageBlob,
    remote: Option<&RemoteImageResult>,
) -> StagedImage {
    let width = stored
        .width
        .or_else(|| remote.and_then(|image| image.width));
    let height = stored
        .height
        .or_else(|| remote.and_then(|image| image.height));
    StagedImage {
        reused_blob: stored.already_existed,
        image_type: image_type.to_owned(),
        image_index,
        path: stored.path.to_string_lossy().into_owned(),
        tag: stored.tag.clone(),
        width: width.and_then(|w| i32::try_from(w).ok()),
        height: height.and_then(|h| i32::try_from(h).ok()),
        format: stored.format.clone(),
        size: Some(stored.size),
    }
}

#[cfg(test)]
mod artwork_tests {
    use super::*;
    use serde_json::json;

    async fn closed_pool() -> anyhow::Result<PgPool> {
        let pool = PgPool::connect_lazy("postgres://localhost:1/unused")?;
        pool.close().await;
        Ok(pool)
    }

    fn series_lookup_with_parent<'a>(
        pool: &'a PgPool,
        tmdb: &str,
        tvdb: &str,
        parent_index: Option<i32>,
        index: Option<i32>,
    ) -> SeriesLookup<'a> {
        let series = SeriesLookup::new(pool, 42);
        let row = emby_db::repo::items::SeriesHierarchy {
            provider_ids: json!({ "Tmdb": tmdb, "Tvdb": tvdb }),
            parent_index_number: parent_index,
            index_number: index,
        };
        assert!(
            series
                .row
                .set(Some(SeriesContext::try_from(row).expect("valid hierarchy")))
                .is_ok()
        );
        series
    }

    #[tokio::test]
    async fn child_tmdb_artwork_uses_validated_tmdb_series_and_falls_back_otherwise()
    -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let ep_series = series_lookup_with_parent(&pool, "12", "34", Some(0), Some(5));

        // Validated current-run TMDB episode lookup prefers `merged["TmdbSeries"]`.
        let validated_ep = MetadataResult {
            season_number: Some(2),
            episode_number: Some(3),
            provider_ids: HashMap::from([
                ("Tmdb".into(), "98765".into()),
                ("TmdbSeries".into(), "42".into()),
            ]),
            ..Default::default()
        };
        assert_eq!(
            image_external_id(&ep_series, MediaType::Episode, "TheMovieDb", &validated_ep)
                .await?
                .as_deref(),
            Some("42:2:3")
        );
        let validated_assets = asset_ids(&ep_series, MediaType::Episode, &validated_ep).await?;
        assert_eq!(validated_assets.tmdb, Some(42));
        assert_eq!(validated_assets.tvdb, None);
        assert_eq!(validated_assets.season, Some(2));
        assert_eq!(validated_assets.episode, Some(3));

        // Unvalidated / images_only style metadata (missing child Tmdb or coords) falls back to parent series.
        let unvalidated_ep = MetadataResult {
            provider_ids: HashMap::from([("TmdbSeries".into(), "999".into())]),
            ..Default::default()
        };
        assert_eq!(
            image_external_id(
                &ep_series,
                MediaType::Episode,
                "TheMovieDb",
                &unvalidated_ep
            )
            .await?
            .as_deref(),
            Some("12:0:5")
        );
        let fallback_assets = asset_ids(&ep_series, MediaType::Episode, &unvalidated_ep).await?;
        assert_eq!(fallback_assets.tmdb, Some(12));
        assert_eq!(fallback_assets.tvdb, Some(34));
        assert_eq!(fallback_assets.season, Some(0));
        assert_eq!(fallback_assets.episode, Some(5));

        // Season validated `TmdbSeries` works identically.
        let season_series = series_lookup_with_parent(&pool, "12", "34", None, Some(1));
        let validated_season = MetadataResult {
            season_number: Some(2),
            provider_ids: HashMap::from([
                ("Tmdb".into(), "55555".into()),
                ("TmdbSeries".into(), "42".into()),
            ]),
            ..Default::default()
        };
        assert_eq!(
            image_external_id(
                &season_series,
                MediaType::Season,
                "TheMovieDb",
                &validated_season
            )
            .await?
            .as_deref(),
            Some("42:2")
        );
        Ok(())
    }
}
