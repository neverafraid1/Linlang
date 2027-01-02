//! Unified source-to-local media identity resolver for Emby migration.
//!
//! Used consistently across collections, user watch/favorite state, and user
//! playlists. Returns [`ResolvedMediaRef`] so database transactions always
//! resolve live `content_id` values under Linlang's strict lock hierarchy
//! (Tier 1d advisory -> Tier 2a versions -> Tier 2c entities -> Tier 3 state).

use std::collections::{HashMap, HashSet};

use crate::error::AppResult;
use emby_db::repo::{
    items::{self, MigrationMediaCandidate, TvChildMigrationCandidate},
    user_data_key::{
        CandidateSelection, MigrationTarget, ResolvedMediaRef,
        derive_entity_user_data_keys_with_range, has_trusted_provider_conflict,
        is_entity_fallback_key, migration_targets_for_versions, select_unambiguous_candidate,
        trusted_provider_pairs_from_json,
    },
};
use serde_json::Value;

use super::*;

#[derive(Debug, Clone)]
pub(super) struct SourceMediaDescriptor {
    pub(super) source_item_id: String,
    pub(super) item_type: String,
    pub(super) path: Option<String>,
    pub(super) provider_ids: Value,
    pub(super) series_id: Option<String>,
    pub(super) parent_index_number: Option<i32>,
    pub(super) index_number: Option<i32>,
    pub(super) index_number_end: Option<i32>,
}

impl SourceMediaDescriptor {
    pub(super) fn from_value(mut item: Value) -> Option<Self> {
        let source_item_id = take_string_field(&mut item, "Id")?;
        let item_type = take_string_field(&mut item, "Type").unwrap_or_else(|| "Video".into());
        let index_number = i32_field(&item, "IndexNumber");
        let index_number_end = emby_core::episode_range::EpisodeSpan::normalize_end(
            &item_type,
            index_number,
            i32_field(&item, "IndexNumberEnd"),
        );
        let parent_index_number = i32_field(&item, "ParentIndexNumber");
        Some(Self {
            source_item_id,
            item_type,
            path: take_string_field(&mut item, "Path"),
            provider_ids: take_field(&mut item, "ProviderIds").unwrap_or_else(|| json!({})),
            series_id: take_string_field(&mut item, "SeriesId"),
            parent_index_number,
            index_number,
            index_number_end,
        })
    }

    // A range can carry the first episode's ID. Keep the raw TmdbSeries
    // fallback for its parent, but never require a direct binding on the span.
    fn effective_providers(&self) -> &Value {
        if self.normalized_index_number_end().is_some() {
            &Value::Null
        } else {
            &self.provider_ids
        }
    }

    pub(super) fn normalized_index_number_end(&self) -> Option<i32> {
        emby_core::episode_range::EpisodeSpan::normalize_end(
            &self.item_type,
            self.index_number,
            self.index_number_end,
        )
    }
}

impl AsRef<SourceMediaDescriptor> for SourceMediaDescriptor {
    fn as_ref(&self) -> &SourceMediaDescriptor {
        self
    }
}

impl AsRef<SourceMediaDescriptor> for SourceUserItemState {
    fn as_ref(&self) -> &SourceMediaDescriptor {
        &self.media
    }
}

trait SeriesProviderStore {
    fn get_series_providers(&self, series_id: &str) -> Option<&Value>;
}

impl SeriesProviderStore for HashMap<String, Value> {
    fn get_series_providers(&self, series_id: &str) -> Option<&Value> {
        self.get(series_id)
    }
}

struct SeriesProviderLookup<'a> {
    cached: &'a HashMap<String, Value>,
    overflow: &'a HashMap<String, Value>,
}

impl SeriesProviderStore for SeriesProviderLookup<'_> {
    fn get_series_providers(&self, series_id: &str) -> Option<&Value> {
        self.cached
            .get(series_id)
            .or_else(|| self.overflow.get(series_id))
    }
}

/// Batch-populates parent Series `ProviderIds` for any Season/Episode
/// descriptors whose `series_id` is not yet cached. Entries beyond the
/// bounded cache limit are returned for the current batch only.
async fn ensure_series_providers<T: AsRef<SourceMediaDescriptor>>(
    source: &SourceEmby,
    descriptors: &[T],
    cache: &mut HashMap<String, Value>,
) -> AppResult<HashMap<String, Value>> {
    ensure_series_providers_with_limit(source, descriptors, cache, MAX_SERIES_PROVIDER_IDS_CACHE)
        .await
}

async fn ensure_series_providers_with_limit<T: AsRef<SourceMediaDescriptor>>(
    source: &SourceEmby,
    descriptors: &[T],
    cache: &mut HashMap<String, Value>,
    limit: usize,
) -> AppResult<HashMap<String, Value>> {
    let mut missing: Vec<String> = descriptors
        .iter()
        .map(AsRef::as_ref)
        .filter(|d| matches!(d.item_type.as_str(), "Season" | "Episode"))
        .filter_map(|d| d.series_id.as_ref())
        .filter(|sid| !cache.contains_key(*sid))
        .cloned()
        .collect();
    missing.sort();
    missing.dedup();
    if missing.is_empty() {
        return Ok(HashMap::new());
    }
    let fetched = source.items_provider_ids_by_ids(&missing).await?;
    Ok(record_series_provider_ids(cache, missing, &fetched, limit))
}

fn record_series_provider_ids(
    cache: &mut HashMap<String, Value>,
    ids: impl IntoIterator<Item = String>,
    fetched: &HashMap<String, Value>,
    limit: usize,
) -> HashMap<String, Value> {
    let mut overflow = HashMap::new();
    for id in ids {
        let providers = fetched.get(&id).cloned().unwrap_or_else(|| json!({}));
        if let Some(existing) = cache.get_mut(&id) {
            *existing = providers;
        } else if cache.len() < limit {
            cache.insert(id, providers);
        } else {
            overflow.insert(id, providers);
        }
    }
    overflow
}

/// A unique selection guarantees that all eligible versions share this key.
fn select_local(
    candidates: impl Iterator<Item = (i64, Option<i64>, i64)>,
    preferred_libraries: &HashSet<i64>,
) -> Option<(i64, i64)> {
    let mut candidates = candidates.peekable();
    let key = candidates.peek()?.2;
    match select_unambiguous_candidate(candidates, Some(preferred_libraries)) {
        CandidateSelection::Unique(id) => Some((id, key)),
        CandidateSelection::Empty | CandidateSelection::Ambiguous => None,
    }
}

fn pick_unambiguous_candidate(
    candidates: &[MigrationMediaCandidate],
    expected_type: &str,
    source_providers: &Value,
    preferred_libraries: &HashSet<i64>,
) -> Option<(i64, i64)> {
    let expected_pairs = trusted_provider_pairs_from_json(source_providers);
    let filtered = candidates
        .iter()
        .filter(|c| {
            c.media_type.eq_ignore_ascii_case(expected_type)
                && !has_trusted_provider_conflict(&expected_pairs, &c.provider_ids)
        })
        .map(|c| (c.version_id, Some(c.library_id), c.content_id));
    select_local(filtered, preferred_libraries)
}

fn pick_unambiguous_tv_child(
    candidates: &[&TvChildMigrationCandidate],
    source_series_pairs: &[(String, String)],
    source_child_providers: &Value,
    preferred_libraries: &HashSet<i64>,
) -> Option<(i64, i64)> {
    let child_pairs = trusted_provider_pairs_from_json(source_child_providers);
    let filtered = candidates
        .iter()
        .copied()
        .filter(|c| {
            !has_trusted_provider_conflict(source_series_pairs, &c.series_provider_ids)
                && !has_trusted_provider_conflict(&child_pairs, &c.provider_ids)
        })
        .map(|c| (c.version_id, Some(c.library_id), c.content_id));
    select_local(filtered, preferred_libraries)
}

/// Resolves parent Series trusted provider pairs for a Season/Episode,
/// preferring the parent Series object and falling back to the child's own
/// `TmdbSeries` tag (matching `derive_entity_user_data_keys`).
fn series_provider_pairs_from_value(
    item_provider_ids: &Value,
    series_pids: Option<&Value>,
) -> Vec<(String, String)> {
    if let Some(pairs) = series_pids.map(trusted_provider_pairs_from_json)
        && !pairs.is_empty()
    {
        return pairs;
    }
    if let Some(tmdb_series) = provider_id(item_provider_ids, "TmdbSeries") {
        return vec![("tmdb".to_owned(), tmdb_series.to_ascii_lowercase())];
    }
    Vec::new()
}

fn effective_series_provider_pairs(
    d: &SourceMediaDescriptor,
    series_provider_cache: &impl SeriesProviderStore,
) -> Vec<(String, String)> {
    let series_pids = d
        .series_id
        .as_ref()
        .and_then(|sid| series_provider_cache.get_series_providers(sid));
    series_provider_pairs_from_value(&d.provider_ids, series_pids)
}

type DirectKey = (String, String, String);
type TvChildKey = (
    String,
    String,
    String,
    Option<i32>,
    Option<i32>,
    Option<i32>,
);

fn tv_child_key(
    provider: String,
    external_id: String,
    media_type: &str,
    parent_index: Option<i32>,
    index: Option<i32>,
    index_end: Option<i32>,
) -> TvChildKey {
    let season = if media_type == "Season" {
        None
    } else {
        parent_index
    };
    let end = emby_core::episode_range::EpisodeSpan::normalize_end(media_type, index, index_end);
    (
        provider,
        external_id,
        media_type.to_owned(),
        season,
        index,
        end,
    )
}

impl SourceMediaDescriptor {
    fn provider_queries(
        &self,
        cache: &impl SeriesProviderStore,
    ) -> (Vec<DirectKey>, Vec<TvChildKey>) {
        if !matches!(
            self.item_type.as_str(),
            "Movie" | "Series" | "Season" | "Episode"
        ) {
            return (Vec::new(), Vec::new());
        }
        let normalized_end = self.normalized_index_number_end();
        let mut children = Vec::new();
        if matches!(self.item_type.as_str(), "Season" | "Episode") {
            children = effective_series_provider_pairs(self, cache)
                .into_iter()
                .map(|(p, id)| {
                    tv_child_key(
                        p,
                        id,
                        &self.item_type,
                        self.parent_index_number,
                        self.index_number,
                        normalized_end,
                    )
                })
                .collect();
        }
        if !children.is_empty() {
            return (Vec::new(), children);
        }
        let direct = trusted_provider_pairs_from_json(self.effective_providers())
            .into_iter()
            .map(|(p, id)| (self.item_type.clone(), p, id))
            .collect();
        (direct, Vec::new())
    }
}

enum Selection {
    Cached(i64),
    Matched(i64, i64),
    Absent,
    Rejected,
}

impl Selection {
    fn version_id(&self) -> Option<i64> {
        match self {
            Self::Cached(id) | Self::Matched(id, _) => Some(*id),
            Self::Absent | Self::Rejected => None,
        }
    }

    fn resolve(
        self,
        d: &SourceMediaDescriptor,
        cache: &impl SeriesProviderStore,
        targets: &HashMap<i64, MigrationTarget>,
    ) -> Option<ResolvedMediaRef> {
        let series = d
            .series_id
            .as_ref()
            .and_then(|id| cache.get_series_providers(id));
        let target = match self {
            Self::Absent => return build_deferred_provider_ref(d, series),
            Self::Rejected => return None,
            Self::Cached(id) => targets.get(&id)?,
            // Reject a move between candidate selection and the bulk snapshot.
            Self::Matched(id, key) => targets.get(&id).filter(|t| t.content_id == key)?,
        };
        Some(ResolvedMediaRef::local_target(
            target.clone(),
            d.item_type.clone(),
            trusted_provider_pairs_from_json(d.effective_providers()),
            series_provider_pairs_from_value(&d.provider_ids, series),
            d.parent_index_number,
            d.index_number,
            d.normalized_index_number_end(),
        ))
    }
}

#[derive(Default)]
struct CandidateIndex<'a> {
    markers: items::EmbyImportMarkers,
    paths: HashMap<String, Vec<MigrationMediaCandidate>>,
    providers: HashMap<DirectKey, Vec<MigrationMediaCandidate>>,
    children: HashMap<TvChildKey, Vec<&'a TvChildMigrationCandidate>>,
    preferred: HashSet<i64>,
}

impl CandidateIndex<'_> {
    fn select(
        &self,
        d: &SourceMediaDescriptor,
        mappings: &[PathMapping],
        cache: &impl SeriesProviderStore,
    ) -> Selection {
        let pick = |candidates: &[MigrationMediaCandidate]| {
            pick_unambiguous_candidate(
                candidates,
                &d.item_type,
                d.effective_providers(),
                &self.preferred,
            )
        };
        let physical = self.markers.physical.get(&d.source_item_id);
        if let Some(candidates) = physical
            && candidates.len() == 1
            && let Some((id, key)) = pick(candidates)
        {
            return Selection::Matched(id, key);
        }
        if let Some(path) = &d.path
            && let Some(candidates) = self.paths.get(&remap_path(path, mappings))
            && let Some((id, key)) = pick(candidates)
        {
            return Selection::Matched(id, key);
        }
        // A provider hit identifies a work, not a particular sibling. Do
        // not turn an ambiguous or conflicting marker into a primary version.
        if physical.is_some() {
            return Selection::Rejected;
        }
        if let Some(candidates) = self.markers.legacy.get(&d.source_item_id) {
            if candidates.len() != 1 {
                return Selection::Rejected;
            }
            return pick(candidates)
                .map_or(Selection::Rejected, |(id, key)| Selection::Matched(id, key));
        }

        let (direct, children) = d.provider_queries(cache);
        let matched = if children.is_empty() {
            let candidates: Vec<_> = direct
                .iter()
                .filter_map(|key| self.providers.get(key))
                .flatten()
                .cloned()
                .collect();
            if candidates.is_empty() {
                return Selection::Absent;
            }
            pick(&candidates)
        } else {
            let candidates: Vec<_> = children
                .iter()
                .filter_map(|key| self.children.get(key))
                .flatten()
                .copied()
                .collect();
            if candidates.is_empty() {
                return Selection::Absent;
            }
            pick_unambiguous_tv_child(
                &candidates,
                &effective_series_provider_pairs(d, cache),
                d.effective_providers(),
                &self.preferred,
            )
        };
        // An ambiguous or conflicting provider hit cannot be deferred.
        match matched {
            Some((id, key)) => Selection::Matched(id, key),
            None => Selection::Rejected,
        }
    }
}

// Observe every SQL result before propagating even the first failure.
async fn join_lookups<A, B, C, D>(
    markers: impl Future<Output = emby_db::DbResult<A>>,
    paths: impl Future<Output = emby_db::DbResult<B>>,
    providers: impl Future<Output = emby_db::DbResult<C>>,
    children: impl Future<Output = emby_db::DbResult<D>>,
) -> emby_db::DbResult<(A, B, C, D)> {
    let (markers, paths, providers, children) = tokio::join!(markers, paths, providers, children);
    Ok((markers?, paths?, providers?, children?))
}

pub(super) struct ResolverContext<'a> {
    pub(super) context: ImportContext<'a>,
    pub(super) libraries: &'a HashMap<String, i64>,
    pub(super) source_item_targets: &'a HashMap<String, i64>,
    series_provider_ids: &'a mut HashMap<String, Value>,
}

impl<'a> ResolverContext<'a> {
    pub(super) fn new(
        context: ImportContext<'a>,
        libraries: &'a HashMap<String, i64>,
        cache: &'a mut MigrationImportCache,
    ) -> Self {
        Self {
            context,
            libraries,
            source_item_targets: &cache.source_item_targets,
            series_provider_ids: &mut cache.series_provider_ids,
        }
    }

    /// Only the remote read is cancellable. Once started, all SQL reads
    /// finish together. Outer None means cancellation, inner None a miss.
    pub(super) async fn resolve<T: AsRef<SourceMediaDescriptor>>(
        &mut self,
        descriptors: &[T],
        cancel_rx: &mut ImportCancellation,
    ) -> AppResult<Option<Vec<Option<ResolvedMediaRef>>>> {
        let fetch =
            ensure_series_providers(self.context.source, descriptors, self.series_provider_ids);
        let Some(overflow) = until_cancelled(cancel_rx, fetch).await.transpose()? else {
            return Ok(None);
        };
        let resolved = resolve_media_batch(self, descriptors, &overflow).await?;
        Ok((!is_cancelled(cancel_rx)).then_some(resolved))
    }

    pub(super) async fn container_refs<T: AsRef<SourceMediaDescriptor>>(
        &mut self,
        descriptors: &[T],
        malformed: usize,
        cancel_rx: &mut ImportCancellation,
    ) -> AppResult<Option<(Vec<ResolvedMediaRef>, usize)>> {
        let Some(resolved) = self.resolve(descriptors, cancel_rx).await? else {
            return Ok(None);
        };
        let refs: Vec<_> = resolved.into_iter().flatten().collect();
        let unmatched = malformed + descriptors.len() - refs.len();
        Ok(Some((refs, unmatched)))
    }
}

async fn resolve_media_batch<T: AsRef<SourceMediaDescriptor>>(
    resolver: &ResolverContext<'_>,
    descriptors: &[T],
    series_provider_overflow: &HashMap<String, Value>,
) -> AppResult<Vec<Option<ResolvedMediaRef>>> {
    let ImportContext {
        state,
        source_server_id,
        mappings,
        ..
    } = resolver.context;
    let source_item_targets = resolver.source_item_targets;
    let series_provider_cache = SeriesProviderLookup {
        cached: resolver.series_provider_ids,
        overflow: series_provider_overflow,
    };
    if descriptors.is_empty() {
        return Ok(Vec::new());
    }

    let preferred_libraries: HashSet<i64> = resolver.libraries.values().copied().collect();

    // Collect batch lookup keys only for descriptors not already in `source_item_targets`.
    let mut marker_ids = Vec::new();
    let mut remapped_paths = Vec::new();
    let mut direct_provider_queries = Vec::new();
    let mut tv_series_provider_queries = Vec::new();

    for item in descriptors {
        let d = item.as_ref();
        if source_item_targets.contains_key(&d.source_item_id) {
            continue;
        }
        marker_ids.push(d.source_item_id.clone());
        if let Some(p) = &d.path {
            remapped_paths.push(remap_path(p, mappings));
        }
        let (direct, children) = d.provider_queries(&series_provider_cache);
        direct_provider_queries.extend(direct);
        tv_series_provider_queries.extend(children);
    }

    marker_ids.sort();
    marker_ids.dedup();
    remapped_paths.sort();
    remapped_paths.dedup();
    direct_provider_queries.sort();
    direct_provider_queries.dedup();
    tv_series_provider_queries.sort();
    tv_series_provider_queries.dedup();

    let (marker_map, path_map, provider_map, tv_children) = join_lookups(
        items::emby_import_markers(&state.db, source_server_id, &marker_ids),
        items::version_candidates_by_paths(&state.db, &remapped_paths),
        items::entity_candidates_by_providers(&state.db, &direct_provider_queries),
        items::tv_child_candidates_by_series_providers(&state.db, &tv_series_provider_queries),
    )
    .await?;

    let mut index = CandidateIndex {
        markers: marker_map,
        paths: path_map,
        providers: provider_map,
        children: HashMap::new(),
        preferred: preferred_libraries,
    };
    for c in &tv_children {
        let key = tv_child_key(
            c.series_provider.clone(),
            c.series_external_id.clone(),
            &c.media_type,
            c.parent_index_number,
            c.index_number,
            c.index_number_end,
        );
        index.children.entry(key).or_default().push(c);
    }

    let selections: Vec<_> = descriptors
        .iter()
        .map(AsRef::as_ref)
        .map(|d| match source_item_targets.get(&d.source_item_id) {
            Some(&id) => Selection::Cached(id),
            None => index.select(d, mappings, &series_provider_cache),
        })
        .collect();
    let ids: Vec<_> = selections
        .iter()
        .filter_map(Selection::version_id)
        .collect();
    let targets = migration_targets_for_versions(&state.db, &ids).await?;
    Ok(selections
        .into_iter()
        .zip(descriptors)
        .map(|(selection, item)| selection.resolve(item.as_ref(), &series_provider_cache, &targets))
        .collect())
}

pub(super) fn build_deferred_provider_ref(
    d: &SourceMediaDescriptor,
    series_pids: Option<&Value>,
) -> Option<ResolvedMediaRef> {
    if !matches!(
        d.item_type.as_str(),
        "Movie" | "Series" | "Season" | "Episode"
    ) {
        return None;
    }
    let normalized_end = d.normalized_index_number_end();
    // For Season/Episode, require valid coordinates (note: Season 0 Specials is valid!)
    // and trusted parent series provider IDs (or direct episode/season external IDs
    // for single episodes only).
    let derived = derive_entity_user_data_keys_with_range(
        0,
        &d.item_type,
        &d.provider_ids,
        series_pids,
        d.parent_index_number,
        d.index_number,
        normalized_end,
    );
    if is_entity_fallback_key(&derived.canonical_key) {
        return None;
    }
    let item_providers = trusted_provider_pairs_from_json(d.effective_providers());
    let lookup_providers = match d.item_type.as_str() {
        "Movie" | "Series" => item_providers.clone(),
        "Season" | "Episode" => series_provider_pairs_from_value(&d.provider_ids, series_pids),
        _ => Vec::new(),
    };
    Some(ResolvedMediaRef::DeferredProviderKey {
        canonical_key: derived.canonical_key,
        media_type: d.item_type.clone(),
        lookup_providers,
        item_providers,
        parent_index_number: d.parent_index_number,
        index_number: d.index_number,
        index_number_end: normalized_end,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn failing_lookup_drains_every_started_sibling() {
        let (release, rx) = tokio::sync::watch::channel(false);
        let completed = &std::cell::Cell::new(0);
        let sibling = |mut rx: tokio::sync::watch::Receiver<bool>| async move {
            rx.changed()
                .await
                .map_err(|_| emby_db::DbError::Conflict("closed".into()))?;
            completed.set(completed.get() + 1);
            Ok(())
        };
        let mut query = std::pin::pin!(join_lookups(
            std::future::ready(Err::<(), _>(emby_db::DbError::Conflict("first".into()))),
            sibling(rx.clone()),
            sibling(rx.clone()),
            sibling(rx.clone())
        ));
        assert!(futures_util::poll!(&mut query).is_pending());
        release.send_replace(true);
        assert!(matches!(query.await,Err(emby_db::DbError::Conflict(message)) if message=="first"));
        assert_eq!(completed.get(), 3);
    }

    #[test]
    fn deferred_provider_ref_derives_season_zero_and_rejects_unidentified() {
        let ep = SourceMediaDescriptor {
            source_item_id: "ep-1".into(),
            item_type: "Episode".into(),
            path: Some("/media/Show/Specials/S00E01.mkv".into()),
            provider_ids: json!({}),
            series_id: Some("series-1".into()),
            parent_index_number: Some(0),
            index_number: Some(1),
            index_number_end: None,
        };
        let series_pids = json!({ "Tmdb": "1396" });
        let r = build_deferred_provider_ref(&ep, Some(&series_pids));
        assert!(matches!(
            r,
            Some(ResolvedMediaRef::DeferredProviderKey {
                canonical_key,
                index_number_end: None,
                ..
            })
            if canonical_key == "episode:tmdb:1396:s0:e1"
        ));

        // Multi-episode descriptor preserves range key and disables direct episode fallback.
        let multi = SourceMediaDescriptor {
            source_item_id: "ep-multi".into(),
            item_type: "Episode".into(),
            path: Some("/media/Show/Season 1/S01E01-E02.mkv".into()),
            provider_ids: json!({ "Tmdb": "ep1-direct-id" }),
            series_id: Some("series-1".into()),
            parent_index_number: Some(1),
            index_number: Some(1),
            index_number_end: Some(2),
        };
        let multi_ref = build_deferred_provider_ref(&multi, Some(&series_pids));
        assert!(matches!(
            multi_ref,
            Some(ResolvedMediaRef::DeferredProviderKey {
                canonical_key,
                index_number_end: Some(2),
                item_providers,
                lookup_providers,
                ..
            })
            if canonical_key == "episode:tmdb:1396:s1:e1-e2"
                && item_providers.is_empty()
                && lookup_providers == [("tmdb".to_owned(), "1396".to_owned())]
        ));
        assert!(build_deferred_provider_ref(&multi, None).is_none());
        let (direct, children) = multi.provider_queries(&HashMap::new());
        assert!(direct.is_empty() && children.is_empty());

        // Unidentified home video must NOT produce a synthetic `entity:*` key.
        let home = SourceMediaDescriptor {
            source_item_id: "v-1".into(),
            item_type: "Movie".into(),
            path: Some("/media/home.mp4".into()),
            provider_ids: json!({}),
            series_id: None,
            parent_index_number: None,
            index_number: None,
            index_number_end: None,
        };
        assert!(build_deferred_provider_ref(&home, None).is_none());
    }

    #[test]
    fn span_matches_without_direct_ids_but_keeps_series_and_coordinates()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut descriptor = SourceMediaDescriptor::from_value(json!({
            "Id":"episode", "Type":"Episode", "SeriesId":"series",
            "ProviderIds":{"Tmdb":"101"}, "ParentIndexNumber":1,
            "IndexNumber":1, "IndexNumberEnd":2
        }))
        .ok_or("missing descriptor")?;
        let cache = HashMap::from([("series".to_owned(), json!({"Tmdb":"77"}))]);
        let targets = HashMap::from([(0, MigrationTarget::default())]);
        let child = TvChildMigrationCandidate {
            series_provider: "tmdb".into(),
            series_external_id: "77".into(),
            version_id: 0,
            entity_id: 2,
            library_id: 3,
            media_type: "Episode".into(),
            content_id: 0,
            parent_index_number: Some(1),
            index_number: Some(1),
            index_number_end: Some(2),
            series_provider_ids: json!({"Tmdb":"77"}),
            provider_ids: json!({}),
        };
        let mut index = CandidateIndex::default();
        let key = tv_child_key(
            "tmdb".into(),
            "77".into(),
            "Episode",
            Some(1),
            Some(1),
            Some(2),
        );
        index.children.insert(key, vec![&child]);
        let selected = index.select(&descriptor, &[], &cache);
        assert_eq!(selected.version_id(), Some(0));
        for selection in [Selection::Cached(0), selected] {
            let Some(ResolvedMediaRef::LocalVersion {
                expected: Some(identity),
                ..
            }) = selection.resolve(&descriptor, &cache, &targets)
            else {
                return Err("missing expected identity".into());
            };
            assert!(identity.trusted_providers.is_empty());
            assert_eq!(
                identity.series_providers,
                [("tmdb".to_owned(), "77".to_owned())]
            );
            assert_eq!(identity.parent_index_number, Some(1));
            assert_eq!(identity.index_number, Some(1));
            assert_eq!(identity.index_number_end, Some(2));
        }
        let conflicting_parent = HashMap::from([(
            "series".to_owned(),
            json!({"Tmdb":"77", "Tvdb":"different"}),
        )]);
        let wrong_parent = TvChildMigrationCandidate {
            series_provider_ids: json!({"Tmdb":"77","Tvdb":"other"}),
            ..child.clone()
        };
        assert!(
            pick_unambiguous_tv_child(
                &[&wrong_parent],
                &effective_series_provider_pairs(&descriptor, &conflicting_parent),
                descriptor.effective_providers(),
                &index.preferred,
            )
            .is_none()
        );
        descriptor.index_number_end = Some(3);
        assert!(matches!(
            index.select(&descriptor, &[], &cache),
            Selection::Absent
        ));
        descriptor.index_number_end = Some(1);
        assert_eq!(descriptor.effective_providers(), &json!({"Tmdb":"101"}));
        let single = TvChildMigrationCandidate {
            index_number_end: None,
            provider_ids: json!({"Tmdb":"102"}),
            ..child.clone()
        };
        let key = tv_child_key(
            "tmdb".into(),
            "77".into(),
            "Episode",
            Some(1),
            Some(1),
            None,
        );
        index.children.insert(key, vec![&single]);
        assert!(matches!(
            index.select(&descriptor, &[], &cache),
            Selection::Rejected
        ));
        Ok(())
    }

    #[test]
    fn physical_markers_isolate_siblings_and_paths_outrank_legacy_markers()
    -> Result<(), Box<dyn std::error::Error>> {
        let candidate = |version_id| MigrationMediaCandidate {
            version_id,
            entity_id: 2,
            library_id: 3,
            media_type: "Movie".into(),
            content_id: 4,
            provider_ids: json!({"Tmdb":"77"}),
        };
        let mut descriptor = SourceMediaDescriptor::from_value(json!({
            "Id":"hd", "Type":"Movie", "Path":"/old/file.mkv", "ProviderIds":{"Tmdb":"77"}
        }))
        .ok_or("missing descriptor")?;
        let mappings = [PathMapping {
            from: "/old".into(),
            to: "/new".into(),
        }];
        let mut index = CandidateIndex::default();
        index
            .paths
            .insert("/new/file.mkv".into(), vec![candidate(2)]);
        index
            .markers
            .physical
            .insert("hd".into(), vec![candidate(1)]);
        index
            .markers
            .physical
            .insert("uhd".into(), vec![candidate(2)]);
        index
            .markers
            .legacy
            .insert("legacy".into(), vec![candidate(1), candidate(2)]);
        index
            .markers
            .legacy
            .insert("single".into(), vec![candidate(1)]);
        index.providers.insert(
            ("Movie".into(), "tmdb".into(), "77".into()),
            vec![candidate(1)],
        );
        let select = |d: &SourceMediaDescriptor| index.select(d, &mappings, &HashMap::new());
        for (source, expected) in [("hd", 1), ("uhd", 2), ("legacy", 2), ("single", 2)] {
            descriptor.source_item_id = source.into();
            assert_eq!(select(&descriptor).version_id(), Some(expected));
        }
        descriptor.path = None;
        assert_eq!(select(&descriptor).version_id(), Some(1));
        descriptor.source_item_id = "legacy".into();
        assert!(matches!(select(&descriptor), Selection::Rejected));
        Ok(())
    }

    #[test]
    fn candidate_selection_detects_provider_conflicts_and_cross_library_ambiguity() {
        let lib_a = 10_i64;
        let lib_b = 11_i64;
        let v1 = 101_i64;
        let v2 = 102_i64;
        let cands = vec![
            MigrationMediaCandidate {
                version_id: v1,
                entity_id: 201,
                library_id: lib_a,
                media_type: "Movie".into(),
                content_id: 100,
                provider_ids: json!({ "Tmdb": "100" }),
            },
            MigrationMediaCandidate {
                version_id: v2,
                entity_id: 202,
                library_id: lib_b,
                media_type: "Movie".into(),
                content_id: 200,
                provider_ids: json!({ "Tmdb": "200" }),
            },
        ];
        // Ambiguous keys across libraries with no matching provider preference -> None
        assert!(pick_unambiguous_candidate(&cands, "Movie", &json!({}), &HashSet::new()).is_none());
        // Source provider Tmdb=100 conflicts with v2 (Tmdb=200), uniquely selects v1
        assert_eq!(
            pick_unambiguous_candidate(&cands, "Movie", &json!({ "Tmdb": "100" }), &HashSet::new()),
            Some((v1, 100))
        );
        // Same canonical key across two libraries prefers migrated library
        let same_udk = vec![
            MigrationMediaCandidate {
                version_id: v1,
                entity_id: 203,
                library_id: lib_a,
                media_type: "Movie".into(),
                content_id: 100,
                provider_ids: json!({ "Tmdb": "100" }),
            },
            MigrationMediaCandidate {
                version_id: v2,
                entity_id: 204,
                library_id: lib_b,
                media_type: "Movie".into(),
                content_id: 100,
                provider_ids: json!({ "Tmdb": "100" }),
            },
        ];
        assert_eq!(
            pick_unambiguous_candidate(
                &same_udk,
                "Movie",
                &json!({ "Tmdb": "100" }),
                &HashSet::from([lib_b])
            ),
            Some((v2, 100))
        );
    }

    #[test]
    fn cross_library_different_udk_is_not_disambiguated_by_broad_preferred_libraries() {
        let lib_a = 10_i64;
        let lib_b = 11_i64;
        let v1 = 101_i64;
        let v2 = 102_i64;
        // Two libraries share the same IMDb ID but carry different TMDB IDs (distinct UDKs).
        // Even though `lib_a` was previously migrated (`preferred_libraries`), an item carrying
        // only IMDb ID has no evidence pointing to `lib_a` vs `lib_b` and MUST be skipped.
        let cands = vec![
            MigrationMediaCandidate {
                version_id: v1,
                entity_id: 205,
                library_id: lib_a,
                media_type: "Movie".into(),
                content_id: 100,
                provider_ids: json!({ "Imdb": "tt0111161", "Tmdb": "100" }),
            },
            MigrationMediaCandidate {
                version_id: v2,
                entity_id: 206,
                library_id: lib_b,
                media_type: "Movie".into(),
                content_id: 200,
                provider_ids: json!({ "Imdb": "tt0111161", "Tmdb": "200" }),
            },
        ];
        assert!(
            pick_unambiguous_candidate(
                &cands,
                "Movie",
                &json!({ "Imdb": "tt0111161" }),
                &HashSet::from([lib_a])
            )
            .is_none(),
            "broad preferred_libraries must not resolve conflicting UDKs across libraries"
        );
    }

    #[test]
    fn series_provider_cache_respects_capacity_cap_while_overflow_resolves_current_batch()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut cache = HashMap::new();
        let fetched = HashMap::from([
            ("s1".to_owned(), json!({"Tmdb": "11"})),
            ("s2".to_owned(), json!({"Tmdb": "22"})),
            ("s3".to_owned(), json!({"Tmdb": "33"})),
        ]);
        let overflow = record_series_provider_ids(
            &mut cache,
            ["s1".to_owned(), "s2".to_owned(), "s3".to_owned()],
            &fetched,
            2,
        );
        assert_eq!(cache.len(), 2);
        assert!(cache.contains_key("s1") && cache.contains_key("s2"));
        assert!(!cache.contains_key("s3"));
        assert_eq!(overflow.get("s3"), Some(&json!({"Tmdb": "33"})));

        let lookup = SeriesProviderLookup {
            cached: &cache,
            overflow: &overflow,
        };
        let ep = SourceMediaDescriptor::from_value(json!({
            "Id": "ep-3",
            "Type": "Episode",
            "SeriesId": "s3",
            "ParentIndexNumber": 1,
            "IndexNumber": 4
        }))
        .ok_or("missing descriptor")?;
        let (direct, children) = ep.provider_queries(&lookup);
        assert!(direct.is_empty());
        assert_eq!(
            children,
            vec![(
                "tmdb".into(),
                "33".into(),
                "Episode".into(),
                Some(1),
                Some(4),
                None
            )]
        );
        Ok(())
    }
}
