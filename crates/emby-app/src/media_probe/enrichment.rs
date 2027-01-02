use crate::{
    AppResult,
    media_probe::{ProbeResult, media_source_for_probe},
    runtime::{JobRuntime, RuntimeConfigStore},
};
use emby_core::concurrency::InflightClaimSet;
use emby_db::models::MediaItemRow;
use emby_media::probe::media_info_facts_are_complete;
use serde_json::Value;
use std::sync::Arc;

#[derive(Clone)]
pub struct PlaybackProbes {
    db: emby_db::PgPool,
    runtime_config: Arc<RuntimeConfigStore>,
    data_dir: std::path::PathBuf,
    media_cache: emby_catalog::MediaReadCache,
    pending: Arc<InflightClaimSet<i64>>,
    probe_semaphore: Arc<tokio::sync::Semaphore>,
    jobs: JobRuntime,
    cloud: Option<Arc<emby_clouddrive::CloudDriveService>>,
    streams: crate::streaming::StreamSlots,
    direct_link: Option<Arc<emby_playback::direct_link::DirectLinkService>>,
}
impl crate::runtime::ServiceFactory {
    pub(crate) fn playback_probes(&self) -> PlaybackProbes {
        PlaybackProbes {
            db: self.db.clone(),
            runtime_config: self.runtime_config.clone(),
            data_dir: self.config.data_dir.clone(),
            media_cache: self.media_cache.clone(),
            pending: Arc::new(InflightClaimSet::new()),
            probe_semaphore: self.budget.probe_semaphore.clone(),
            jobs: self.jobs.clone(),
            cloud: self.indexing.cloud.clone(),
            streams: self.session_cache.streams.clone(),
            direct_link: None,
        }
    }
}
impl PlaybackProbes {
    pub fn with_direct_link(
        mut self,
        direct_link: Arc<emby_playback::direct_link::DirectLinkService>,
    ) -> Self {
        self.direct_link = Some(direct_link);
        self
    }

    fn effective_direct_link(&self) -> Option<Arc<emby_playback::direct_link::DirectLinkService>> {
        self.direct_link
            .clone()
            .or_else(|| self.streams.direct_link())
    }
    /// Enrich playback sources in their original order. A selected source
    /// limits the probe, but each sibling detail contains the full source list.
    pub async fn hydrate(
        &self,
        mut versions: Vec<MediaItemRow>,
        selected: Option<usize>,
    ) -> AppResult<Vec<MediaItemRow>> {
        let range = match selected {
            Some(i) if i < versions.len() => i..i + 1,
            Some(_) => return Err(crate::AppError::NotFound("Playback version removed".into())),
            None => 0..versions.len(),
        };
        let (checked, pending) = read_sidecars(self, &versions[range.clone()]).await;
        let affected: Arc<[i64]> = versions.iter().map(|v| v.id).collect();
        let entity_ids: Vec<i64> = versions
            .iter()
            .map(|v| v.entity_id)
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();
        if !pending.is_empty() {
            // Sidecar reads are cancellable. Once the first DB mutation starts,
            // the same owner must finish the batch and invalidate every sibling.
            let state = self.clone();
            let ids = affected.clone();
            let entities = entity_ids.clone();
            let start = range.start;
            let (rows, hydrated) = self.jobs.run_owned(async move {
                let mut hydrated = Vec::new();
                for (index, probe) in pending {
                    let row = &versions[start + index];
                    let _guard = crate::media_probe::lock_item_probe(row.id).await;
                    match persist_probe_result(&state, row, &probe).await {
                        Ok(false) => {}
                        Ok(true) => hydrated.push(row.id),
                        Err(error) => tracing::warn!(item_id = row.id, %error, "Failed to persist mediainfo sidecar during PlaybackInfo"),
                    }
                }
                if !hydrated.is_empty() {
                    state
                        .media_cache
                        .invalidate_media_entities_and_versions(&entities, &ids)
                        .await;
                }
                Ok::<_, crate::AppError>((versions, hydrated))
            }).await?;
            versions = rows;
            if !hydrated.is_empty() {
                refresh_versions(self, &mut versions[range.clone()], &hydrated).await?;
            }
        }
        queue_probes(self, &versions[range], checked);
        Ok(versions)
    }
}

/// Queue missing media-info probes without holding the caller open. Emby
/// returns the current item immediately and fills technical facts in the
/// background; this is important for remote STRM files where ffprobe may wait
/// on a cloud drive.
impl emby_catalog::detail::MediaProbeQueue for PlaybackProbes {
    fn queue_missing(&self, rows: &[emby_db::models::MediaItemRow]) {
        queue_probes(self, rows, Default::default());
    }

    fn needs_probe(&self, row: &emby_db::models::MediaItemRow) -> bool {
        media_info_is_missing(row)
    }

    fn retry_cached(&self, _entity_id: i64, item_id: i64, _sibling_ids: &[i64]) {
        spawn_probe(self, item_id, None);
    }
}

type CheckedSidecars = std::collections::HashMap<i64, String>;

fn queue_probes(
    state: &PlaybackProbes,
    rows: &[emby_db::models::MediaItemRow],
    mut checked: CheckedSidecars,
) {
    for row in rows {
        let item_id = row.id;
        if !media_info_is_missing(row) {
            continue;
        }
        let checked = checked.remove(&item_id).and_then(|target| {
            Some((
                row.content_revision,
                row.path.as_deref()?.trim().to_owned(),
                target,
            ))
        });
        spawn_probe(state, item_id, checked);
    }
}

fn spawn_probe(state: &PlaybackProbes, item_id: i64, checked: Option<(i64, String, String)>) {
    let Some(probe_claim) = state.pending.try_claim(item_id) else {
        return;
    };
    let state = state.clone();
    let jobs = state.jobs.clone();
    if let Err(error) = jobs.spawn_owned(async move {
        let _probe_claim = probe_claim;
        match probe_media_info_on_demand(&state, item_id, checked).await {
            Ok(Some(entity_id)) => {
                state
                    .media_cache
                    .invalidate_media_entities_and_versions(&[entity_id], &[item_id])
                    .await;
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(item_id = %item_id, error = %error, "Background media probe failed")
            }
        }
    }) {
        tracing::debug!(%error, "Skipping media probes during shutdown");
    }
}

fn media_info_is_missing(row: &emby_db::models::MediaItemRow) -> bool {
    if !matches!(
        row.r#type.as_str(),
        "Movie" | "Episode" | "Video" | "Trailer"
    ) {
        return false;
    }
    let sources = match row.media_sources.as_array() {
        Some(arr) => arr.as_slice(),
        None => {
            if !row.media_sources.is_null() {
                tracing::warn!(
                    item_id = %row.id,
                    "media_sources JSONB is not an array; skipping automatic re-probe"
                );
                return false;
            }
            &[]
        }
    };
    let streams = match row.media_streams.as_array() {
        Some(arr) => arr.as_slice(),
        None => {
            if !row.media_streams.is_null() {
                tracing::warn!(
                    item_id = %row.id,
                    "media_streams JSONB is not an array; skipping automatic re-probe"
                );
                return false;
            }
            &[]
        }
    };
    let size = sources
        .iter()
        .filter_map(|source| source.get("Size").and_then(Value::as_i64))
        .chain(row.size)
        .max()
        .unwrap_or(0);
    let is_audio_or_video = |stream: &Value| {
        stream
            .get("Type")
            .and_then(Value::as_str)
            .is_some_and(|kind| {
                kind.eq_ignore_ascii_case("Video") || kind.eq_ignore_ascii_case("Audio")
            })
    };
    let has_audio_or_video = streams.iter().any(is_audio_or_video)
        || sources.iter().any(|source| {
            source
                .get("MediaStreams")
                .and_then(Value::as_array)
                .is_some_and(|s| s.iter().any(is_audio_or_video))
        });
    let is_remote = row
        .play_path()
        .is_some_and(emby_media::strm::is_remote_target);
    !media_info_facts_are_complete(is_remote, size, has_audio_or_video)
}

/// Read only the selected, incomplete versions before acquiring mutation ownership.
async fn read_sidecars(
    state: &PlaybackProbes,
    rows: &[MediaItemRow],
) -> (CheckedSidecars, Vec<(usize, ProbeResult)>) {
    use crate::media_probe::SidecarLookup;
    let mut checked = CheckedSidecars::new();
    let prefer_sidecar = state
        .runtime_config
        .read()
        .await
        .enhancements
        .prefer_strm_mediainfo_sidecar;
    if !prefer_sidecar {
        return (checked, Vec::new());
    }
    let mut pending = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        if !media_info_is_missing(row) {
            continue;
        }
        let Some(media_path) = row
            .path
            .as_deref()
            .map(str::trim)
            .filter(|path| !path.is_empty())
        else {
            continue;
        };
        let target = match media_source_for_probe(row).await {
            Ok(Some(source)) => source.as_ffmpeg_input(),
            _ => continue,
        };
        let probe_result = match crate::media_probe::lookup_sidecar(
            std::path::Path::new(media_path),
            &target,
            Some(&state.data_dir),
            None,
            None,
            Some((row.id, row.content_revision)),
        )
        .await
        {
            SidecarLookup::Found(result) if result.is_complete_for_playback() => *result,
            SidecarLookup::Missing | SidecarLookup::Found(_) => {
                checked.insert(row.id, target);
                continue;
            }
            SidecarLookup::Retry => continue,
        };
        pending.push((index, probe_result));
    }
    (checked, pending)
}

async fn refresh_versions(
    state: &PlaybackProbes,
    rows: &mut [MediaItemRow],
    hydrated: &[i64],
) -> AppResult<()> {
    // Read committed streams (including any concurrent subtitle edits)
    // together and keep the original version order.
    let mut fresh: std::collections::HashMap<_, _> = emby_db::repo::items::get_by_ids_projected(
        &state.db,
        hydrated,
        emby_db::repo::items::MediaItemFields::PLAYBACK,
    )
    .await?
    .into_iter()
    .map(|row| (row.id, row))
    .collect();
    if fresh.len() != hydrated.len() {
        return Err(crate::AppError::NotFound("Playback version removed".into()));
    }
    for row in rows {
        if let Some(updated) = fresh.remove(&row.id) {
            if updated.entity_id != row.entity_id
                || updated.content_revision != row.content_revision
            {
                return Err(crate::AppError::Conflict("Playback version changed".into()));
            }
            *row = updated;
        }
    }
    Ok(())
}

async fn persist_probe_result(
    state: &PlaybackProbes,
    current: &emby_db::models::MediaItemRow,
    probe_result: &crate::media_probe::ProbeResult,
) -> AppResult<bool> {
    if !probe_result.persist(&state.db, current).await? {
        return Ok(false);
    }
    tracing::info!(item_id = %current.id, name = %current.name, "Probed missing media info on demand");

    Ok(true)
}

async fn probe_media_info_on_demand(
    state: &PlaybackProbes,
    item_id: i64,
    checked: Option<(i64, String, String)>,
) -> AppResult<Option<i64>> {
    // PlaybackInfo is commonly requested more than once while a client opens
    // an item.  Serialize probes for this item, then re-read after waiting so
    // followers reuse the first request's persisted result instead of opening
    // the same local file or remote STRM target again.
    let _item_guard = crate::media_probe::lock_item_probe(item_id).await;

    let Some(current) = emby_db::repo::items::get_by_id_projected(
        &state.db,
        item_id,
        emby_db::repo::items::MediaItemFields::PLAYBACK,
    )
    .await?
    else {
        return Ok(None);
    };
    if !media_info_is_missing(&current) {
        return Ok(None);
    }

    let Some(source) = media_source_for_probe(&current).await? else {
        return Ok(None);
    };
    let is_local_strm = !source.is_remote()
        && (current.strm_target().is_some()
            || current
                .path
                .as_deref()
                .is_some_and(|p| emby_core::media_info::is_strm_file(std::path::Path::new(p))));
    let (prefer_sidecar, persist_mode) = {
        let rt = state.runtime_config.read().await;
        (
            rt.enhancements.prefer_strm_mediainfo_sidecar,
            rt.enhancements.persist_media_info_mode,
        )
    };
    let Some(resolved) = crate::media_probe::resolve_media_probe_authorized(
        crate::media_probe::MediaProbeRequest {
            intent: crate::media_probe::ProbeIntent::Playback,
            content: (current.id, current.content_revision),
            source: &source,
            media_path: current.path.as_deref().map(std::path::Path::new),
            data_dir: &state.data_dir,
            prefer_sidecar: prefer_sidecar
                && !checked.is_some_and(|(revision, path, target)| {
                    revision == current.content_revision
                        && current.path.as_deref().map(str::trim) == Some(path.as_str())
                        && target == source.as_ffmpeg_input()
                }),
            persist_mode,
            allow_live_probe: true,
            allow_remote_strm_probe: true,
            remote_strm_interval_ms: 0,
            probe_semaphore: &state.probe_semaphore,
            background_cpu_budget: None,
            background_probe_gate: None,
            remote_strm_throttle: None,
            known_sibling_sidecar: None,
            check_central_sidecar: true,
            known_local_file_size: None,
        },
        crate::media_probe::LocalProbeAuth::Library {
            db: &state.db,
            library_id: current.library_id,
            is_local_strm,
            cloud: state.cloud.as_deref(),
            direct_link: state.effective_direct_link().as_deref(),
        },
    )
    .await?
    else {
        return Ok(None);
    };
    if !resolved.is_complete_for_playback() {
        return Ok(None);
    }
    Ok(persist_probe_result(state, &current, &resolved)
        .await?
        .then_some(current.entity_id))
}

#[test]
fn media_info_completeness_allows_remote_av_without_size() {
    assert!(media_info_facts_are_complete(false, 1024, true));
    assert!(!media_info_facts_are_complete(false, 0, true));
    assert!(!media_info_facts_are_complete(false, 1024, false));
    assert!(media_info_facts_are_complete(true, 0, true));
    assert!(!media_info_facts_are_complete(true, 0, false));
}
