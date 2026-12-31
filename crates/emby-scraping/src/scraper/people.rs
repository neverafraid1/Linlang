use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn enqueue_person_enrichment(
    runtime: &ActorEnrichmentRuntime,
    pool: &PgPool,
    item_id: i64,
    metadata: &MetadataResult,
    sources: &[&ScrapeSource<'_>],
    cache_dir: &Path,
    language: &str,
    proxy_url: Option<&str>,
) {
    if metadata.lock_data || field_locked(&metadata.locked_fields, "Cast") {
        return;
    }
    let Some(provider) = sources
        .iter()
        .filter(|source| source.provider.supports(MediaType::Person))
        .find_map(|source| source.provider.tmdb_collection_provider())
    else {
        return;
    };
    let keys = match emby_db::repo::people::tmdb_keys_for_version(pool, item_id).await {
        Ok(keys) => keys,
        Err(error) => {
            warn!(%error, "Cannot load persisted cast for enrichment");
            return;
        }
    };
    let people = metadata
        .actors
        .iter()
        .chain(&metadata.directors)
        .chain(&metadata.writers)
        .filter_map(|person| {
            let id = provider_id(&person.provider_ids, "Tmdb")?;
            Some((keys.get(id)?.clone(), person.clone()))
        })
        .collect::<HashMap<_, _>>();
    if people.is_empty() {
        return;
    }
    let client = match build_http_client(proxy_url) {
        Ok(client) => client,
        Err(error) => {
            warn!(%error, "Cannot build HTTP client for person metadata");
            return;
        }
    };
    let batch = ActorBatch {
        pool: pool.clone(),
        provider: provider.clone(),
        client,
        cache_dir: cache_dir.to_path_buf(),
        language: language.to_owned(),
    };
    runtime.enqueue(batch, people);
}

async fn release_cancelled_person_claim(pool: &PgPool, observed: &PortraitSnapshot) {
    if let Err(error) = release_claimed_metadata_refresh(pool, observed).await {
        debug!(%error, identity_key = %observed.identity_key, "Cannot release cancelled person refresh claim");
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn refresh_person(
    pool: &PgPool,
    tmdb_source: &emby_metadata::tmdb::TmdbProvider,
    client: &reqwest::Client,
    cache_dir: &Path,
    language: &str,
    observed: PortraitSnapshot,
    credit: PersonInfo,
    cancel_rx: &tokio::sync::watch::Receiver<bool>,
    shutdown_rx: &tokio::sync::watch::Receiver<bool>,
) {
    let Some(tmdb_id) = credit.provider_ids.get("Tmdb") else {
        release_cancelled_person_claim(pool, &observed).await;
        return;
    };
    if *cancel_rx.borrow() || *shutdown_rx.borrow() {
        release_cancelled_person_claim(pool, &observed).await;
        return;
    }
    // Only the read-only remote metadata fetch is cancellable on shutdown.
    let Some(detail_result) = emby_core::concurrency::until_cancelled(
        Some(shutdown_rx),
        tmdb_source.get_metadata(tmdb_id, MediaType::Person, Some(language)),
    )
    .await
    else {
        release_cancelled_person_claim(pool, &observed).await;
        return;
    };
    let detail = match detail_result {
        Ok(detail) => detail,
        Err(error) if error.is_cancelled() => {
            release_cancelled_person_claim(pool, &observed).await;
            return;
        }
        Err(error) => {
            warn!(%error, person = %credit.name, "Person metadata lookup failed");
            return;
        }
    };
    if *cancel_rx.borrow() || *shutdown_rx.borrow() {
        release_cancelled_person_claim(pool, &observed).await;
        return;
    }
    let image_url = if observed.has_local_portrait() {
        None
    } else {
        detail.primary_image_url.or(credit.image_url)
    };
    let image = match image_url.as_deref() {
        Some(url) => match emby_metadata::images::download_image_with_policy_cancelable(
            client,
            url,
            cache_dir,
            emby_metadata::provider::OutboundPolicy::PublicOnly,
            Some(cancel_rx),
        )
        .await
        {
            Ok(stored) => (
                Some(stored.path.to_string_lossy().to_string()),
                Some(stored.tag),
            ),
            Err(error) if error.is_cancelled() => {
                release_cancelled_person_claim(pool, &observed).await;
                return;
            }
            Err(error) => {
                warn!(%error, person = %credit.name, "Person image download failed");
                (None, None)
            }
        },
        None => (None, None),
    };
    let provider_ids = person_provider_ids_json(&detail.provider_ids);
    let external_urls = person_external_urls(&detail.provider_ids);
    let premiere_date = parse_metadata_date(detail.premiere_date.as_deref());
    let production_locations = serde_json::json!(detail.production_locations);
    let refresh = PersonMetadataRefresh {
        name: detail.title.as_deref().unwrap_or(&credit.name),
        overview: detail.overview.as_deref(),
        provider_ids: &provider_ids,
        external_urls: &external_urls,
        premiere_date,
        production_locations: &production_locations,
        image_url: image_url.as_deref(),
        image_path: image.0.as_deref(),
        primary_image_tag: image.1.as_deref(),
    };
    if let Err(error) = complete_claimed_metadata_refresh_with_primary(
        pool,
        &observed,
        refresh,
        Some(("Tmdb", tmdb_id)),
    )
    .await
    {
        warn!(%error, person = %credit.name, "Cannot store person metadata");
    }
}

pub(super) fn person_provider_ids_json(
    provider_ids: &HashMap<String, String>,
) -> serde_json::Value {
    let filtered: serde_json::Map<String, serde_json::Value> = provider_ids
        .iter()
        .filter(|(key, value)| {
            !key.trim().eq_ignore_ascii_case("Official Website") && !value.trim().is_empty()
        })
        .map(|(key, value)| (key.clone(), serde_json::Value::String(value.clone())))
        .collect();
    serde_json::Value::Object(filtered)
}

pub(super) fn person_external_urls(provider_ids: &HashMap<String, String>) -> serde_json::Value {
    let mut urls = Vec::new();
    if let Some(imdb) = provider_id(provider_ids, "Imdb") {
        push_external_url(
            &mut urls,
            "IMDb",
            format!("https://www.imdb.com/name/{imdb}"),
        );
    }
    if let Some(tmdb) = provider_id(provider_ids, "Tmdb") {
        push_external_url(
            &mut urls,
            "TheMovieDb",
            format!("https://www.themoviedb.org/person/{tmdb}"),
        );
    }
    if let Some(url) = provider_id(provider_ids, "Official Website") {
        push_external_url(&mut urls, "Official Website", url.to_string());
    }
    serde_json::to_value(urls).unwrap_or_else(|_| serde_json::json!([]))
}

pub(super) fn people_json(metadata: &MetadataResult) -> serde_json::Value {
    let mut credits = Vec::with_capacity(
        metadata.actors.len() + metadata.directors.len() + metadata.writers.len(),
    );
    for (kind, people) in [
        ("Actor", &metadata.actors),
        ("Director", &metadata.directors),
        ("Writer", &metadata.writers),
    ] {
        for person in people {
            let role = if kind == "Director" {
                Some("Director")
            } else {
                person.role.as_deref()
            };
            let provider_ids = person_provider_ids_json(&person.provider_ids);
            // Leave local-only identity allocation to the entity-scoped credit writer.
            let id = provider_ids
                .as_object()
                .filter(|map| !map.is_empty())
                .map(|_| person_id(person));
            let mut credit = serde_json::json!({
                "Name": person.name,
                "Id": id,
                "ProviderIds": provider_ids,
                "Role": role,
                "Type": kind,
            });
            if kind == "Actor" {
                credit["SortOrder"] = serde_json::json!(person.order);
            }
            credit["ImageUrl"] = serde_json::json!(person.image_url);
            credits.push(credit);
        }
    }
    serde_json::Value::Array(credits)
}

pub(super) fn person_id(person: &PersonInfo) -> String {
    provider_id(&person.provider_ids, "Tmdb")
        .map(|id| format!("tmdb-person-{id}"))
        .or_else(|| {
            provider_id(&person.provider_ids, "TvdbPerson")
                .or_else(|| provider_id(&person.provider_ids, "Tvdb"))
                .map(|id| format!("tvdb-person-{id}"))
        })
        .or_else(|| {
            provider_id(&person.provider_ids, "Bangumi").map(|id| format!("bangumi-person-{id}"))
        })
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
}
