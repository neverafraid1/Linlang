//! Select playable versions, tracks and subtitle delivery for an authorized viewer.
mod profile;
mod source;
mod urls;
use crate::{
    AppError, AppResult, authentication::AuthenticatedUser,
    browse::access::parse_emby_query_user_id, delivery::Delivery,
};
use emby_catalog::{
    access::{CatalogAccess, require_item_with_permissions},
    detail::MediaProbeQueue,
    item_dto::{playback_media_sources_for_row, require_server_playback},
};
use emby_db::{models::MediaItemRow, repo::items};
use emby_dto::{
    enums::MediaStreamType,
    media_source::{MediaSourceInfo, MediaStream},
};
pub use profile::{
    DirectPlayProfile, PlaybackDeviceProfileInfo, effective_max_bitrate,
    effective_remote_bitrate_cap,
};
use serde_json::{Value, json};
use source::*;
use urls::*;

#[derive(Debug, Default)]
pub struct PlaybackInfoQuery {
    pub user_id: Option<String>,
    pub media_source_id: Option<String>,
    pub media_source_id_from_body: bool,
    pub start_time_ticks: Option<i64>,
    pub audio_stream_index: Option<i32>,
    pub subtitle_stream_index: Option<i32>,
    pub max_streaming_bitrate: Option<i64>,
    pub is_playback: Option<bool>,
    pub enable_direct_play: Option<bool>,
    pub enable_direct_stream: Option<bool>,
    pub enable_transcoding: Option<bool>,
    pub device_profile: Option<PlaybackDeviceProfileInfo>,
    pub is_remote_client: bool,
}

#[derive(Clone)]
pub struct PlaybackInfo {
    db: emby_db::PgPool,
    access: CatalogAccess,
    probes: crate::media_probe::PlaybackProbes,
    delivery: Delivery,
    runtime_config: std::sync::Arc<crate::runtime::RuntimeConfigStore>,
}
impl crate::runtime::ServiceFactory {
    pub fn playback_info(
        &self,
        delivery: Delivery,
        probes: crate::media_probe::PlaybackProbes,
    ) -> PlaybackInfo {
        PlaybackInfo {
            db: self.db.clone(),
            access: CatalogAccess::new(self.db.clone(), self.authorization.clone()),
            delivery,
            probes,
            runtime_config: self.runtime_config.clone(),
        }
    }
}

struct PlaybackSourceEntry {
    version_id: i64,
    local_path: Option<String>,
    source: MediaSourceInfo,
}

fn selected_source(row: &MediaItemRow, id: &str) -> Vec<PlaybackSourceEntry> {
    playback_media_sources_for_row(row)
        .into_iter()
        .find(|source| source.id.as_deref() == Some(id))
        .map(|source| PlaybackSourceEntry {
            version_id: row.id,
            local_path: row.path.clone(),
            source,
        })
        .into_iter()
        .collect()
}

impl PlaybackInfo {
    pub fn accounts(&self) -> &crate::authentication::Accounts {
        &self.delivery.accounts
    }

    pub fn catalog_access(&self) -> emby_catalog::access::AccessService<'_> {
        self.access.service()
    }

    pub async fn global_remote_bitrate_limit(&self) -> AppResult<u64> {
        self.runtime_config
            .remote_client_bitrate_limit(&self.db)
            .await
    }

    async fn sources(
        &self,
        row: MediaItemRow,
        q: &PlaybackInfoQuery,
    ) -> AppResult<Vec<PlaybackSourceEntry>> {
        // A canonical ID identifies the authorized file directly. Only a
        // probe write needs the sibling IDs to invalidate their details.
        if let Some(id) = q.media_source_id.as_deref()
            && id == format!("mediasource_{}", row.id)
            && !self.probes.needs_probe(&row)
        {
            return Ok(selected_source(&row, id));
        }
        let (versions, _) = items::playback_versions(&self.db, row).await?;
        // A detail response combines every version, but an explicit playback
        // selection must only perform disk I/O and writes for that version.
        let mut selected = None;
        if let Some(id) = q.media_source_id.as_deref() {
            let mut matches = versions
                .iter()
                .position(|v| format!("mediasource_{}", v.id) == id);
            if matches.is_none() {
                let mut aliases = versions.iter().enumerate().filter(|(_, version)| {
                    version.media_sources.as_array().is_some_and(|sources| {
                        sources
                            .iter()
                            .skip(1)
                            .any(|s| s.get("Id").and_then(Value::as_str) == Some(id))
                    })
                });
                matches = aliases.next().map(|(index, _)| index);
                if aliases.next().is_some() {
                    return Err(AppError::Conflict(
                        "Media source ID belongs to multiple versions".into(),
                    ));
                }
            }
            if let Some(index) = matches {
                selected = Some((index, id));
            } else if q.media_source_id_from_body {
                return Ok(Vec::new());
            }
        }
        let versions = self
            .probes
            .hydrate(versions, selected.map(|(index, _)| index))
            .await?;
        if let Some((index, id)) = selected {
            return Ok(selected_source(&versions[index], id));
        }
        Ok(versions
            .iter()
            .flat_map(|version| {
                let local_path = version.path.clone();
                let version_id = version.id;
                playback_media_sources_for_row(version)
                    .into_iter()
                    .map(move |source| PlaybackSourceEntry {
                        version_id,
                        local_path: local_path.clone(),
                        source,
                    })
            })
            .collect())
    }

    pub async fn build(
        &self,
        auth: &AuthenticatedUser,
        id: &str,
        item_id: i64,
        q: PlaybackInfoQuery,
    ) -> AppResult<Value> {
        let state = self;
        let user_id = parse_emby_query_user_id(q.user_id.as_deref())?.unwrap_or(auth.user_id);
        if !auth.is_admin && user_id != auth.user_id {
            return Err(AppError::Forbidden(
                "Cannot request playback info for another user".into(),
            ));
        }
        let (row, permissions) =
            require_item_with_permissions(state.access.service(), user_id, item_id).await?;
        if !permissions.allows("EnableMediaPlayback") {
            return Ok(json!({
                "MediaSources": [],
                "ErrorCode": "NotAllowed",
            }));
        }
        let video_transcoding_allowed = permissions.allows("EnableVideoPlaybackTranscoding");
        let audio_transcoding_allowed = permissions.allows("EnableAudioPlaybackTranscoding");
        let remuxing_allowed = permissions.allows("EnablePlaybackRemuxing");
        let allow_direct_play = q.enable_direct_play.unwrap_or(true);
        let stream_limited = permissions.stream_limit()? > 0;
        let user_remote_bitrate_limit = permissions.remote_client_bitrate_limit();
        let allow_direct_stream = q.enable_direct_stream.unwrap_or(true);
        let allow_transcoding = q.enable_transcoding.unwrap_or(true)
            && (video_transcoding_allowed || audio_transcoding_allowed || remuxing_allowed);

        let play_session_id = uuid::Uuid::new_v4().to_string();
        let pool = &state.db;
        let (version_id, library_id, series_id) = (row.id, row.library_id, row.series_id);
        let media_sources = self.sources(row, &q).await?;
        if media_sources.is_empty() && q.media_source_id_from_body {
            return Ok(json!({ "MediaSources": [], "ErrorCode": "NoCompatibleStream" }));
        }
        let target_version = match q.media_source_id.as_deref() {
            Some(id) => media_sources
                .iter()
                .find(|entry| entry.source.id.as_deref() == Some(id))
                .map(|entry| entry.version_id),
            None => Some(version_id),
        };

        let (enable_subtitle_extraction, global_track_prefs) = {
            let rt = state.runtime_config.read().await;
            (
                rt.enable_subtitle_extraction,
                rt.playback_track_preferences.clone()?,
            )
        };
        let global_remote_bitrate_limit = if q.is_remote_client {
            state
                .runtime_config
                .remote_client_bitrate_limit(pool)
                .await?
        } else {
            0
        };
        let effective_max_bitrate = effective_max_bitrate(
            q.max_streaming_bitrate,
            q.is_remote_client,
            user_remote_bitrate_limit,
            global_remote_bitrate_limit,
        );
        let remote_bitrate_limited = effective_remote_bitrate_cap(
            q.is_remote_client,
            user_remote_bitrate_limit,
            global_remote_bitrate_limit,
        )
        .is_some();

        use emby_playback::track_selection::{
            ClassifiedTracks, EffectiveTrackPreferences, RememberedTracks, SelectedTracks,
        };
        let effective_prefs =
            EffectiveTrackPreferences::load(pool, user_id, &global_track_prefs).await?;
        let mut version_ids: Vec<_> = media_sources.iter().map(|e| e.version_id).collect();
        version_ids.dedup();
        let by_version =
            RememberedTracks::load(pool, user_id, &version_ids, series_id, &effective_prefs)
                .await?;
        let empty = RememberedTracks::default();
        let source_ctx = PlaybackSourceConfigContext {
            fallback_item_id: id,
            play_session_id: &play_session_id,
            device_id: &auth.device_id,
            token: &auth.token,
            query: &q,
            enable_subtitle_extraction,
            allow_direct_play,
            allow_direct_stream,
            allow_transcoding,
            video_transcoding_allowed,
            audio_transcoding_allowed,
            remuxing_allowed,
            effective_max_bitrate,
        };
        let target = if q.is_playback == Some(true)
            && ((q.audio_stream_index.is_some() && effective_prefs.remember_audio_selections)
                || (q.subtitle_stream_index.is_some()
                    && effective_prefs.remember_subtitle_selections))
        {
            media_sources
                .iter()
                .position(|entry| Some(entry.version_id) == target_version)
        } else {
            None
        };
        let mut sources = Vec::with_capacity(media_sources.len());
        let mut any_playable = false;
        let mut any_rate_limited = false;
        for (index, entry) in media_sources.into_iter().enumerate() {
            let PlaybackSourceEntry {
                version_id,
                local_path,
                mut source,
            } = entry;
            let remembered = by_version.get(&version_id).unwrap_or(&empty);
            let media_path = local_path
                .as_deref()
                .filter(|p| !p.trim().is_empty())
                .or(source.path.as_deref())
                .map(str::to_owned);
            let tracks = ClassifiedTracks::new(&source.media_streams, media_path.as_deref());
            let selected = tracks.select(
                &effective_prefs,
                remembered,
                q.audio_stream_index,
                q.subtitle_stream_index,
            );
            let baseline = (target == Some(index))
                .then(|| tracks.select(&effective_prefs, remembered, None, None));
            let allow =
                source_allows_embedded_subtitle_extraction(state, library_id, &source, &source_ctx)
                    .await;
            let plan =
                configure_media_source_for_playback(&mut source, &source_ctx, allow, selected);
            if let Some(default) = baseline {
                let changed = SelectedTracks {
                    audio_index: q.audio_stream_index.filter(|_| {
                        effective_prefs.remember_audio_selections
                            && selected.audio_index != default.audio_index
                    }),
                    subtitle_index: q.subtitle_stream_index.filter(|_| {
                        effective_prefs.remember_subtitle_selections
                            && selected.subtitle_index != default.subtitle_index
                    }),
                };
                if let Some(write) = changed.to_write(
                    user_id,
                    version_id,
                    series_id,
                    &source.media_streams,
                    media_path.as_deref(),
                ) {
                    write.save(pool).await?;
                }
            }
            if stream_limited
                || (remote_bitrate_limited
                    && (!source.supports_direct_play || source.bitrate.is_none()))
            {
                require_server_playback(&mut source);
            }
            any_playable |= source.supports_direct_play
                || source.supports_direct_stream
                || source.supports_transcoding;
            any_rate_limited |= plan.blocked_by_rate_limit;
            sources.push(source);
        }

        if !sources.is_empty() && !any_playable {
            let error_code = if any_rate_limited {
                "RateLimitExceeded"
            } else {
                "NoCompatibleStream"
            };
            return Ok(json!({
                "MediaSources": [],
                "ErrorCode": error_code,
            }));
        }

        Ok(json!({
            "MediaSources": sources,
            "PlaySessionId": play_session_id,
        }))
    }
}

#[derive(Clone, Copy)]
struct PlaybackSourceConfigContext<'a> {
    fallback_item_id: &'a str,
    play_session_id: &'a str,
    device_id: &'a str,
    token: &'a str,
    query: &'a PlaybackInfoQuery,
    enable_subtitle_extraction: bool,
    allow_direct_play: bool,
    allow_direct_stream: bool,
    allow_transcoding: bool,
    video_transcoding_allowed: bool,
    audio_transcoding_allowed: bool,
    remuxing_allowed: bool,
    effective_max_bitrate: Option<i64>,
}

#[cfg(test)]
mod tests;
