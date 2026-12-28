//! Select playable versions, tracks and subtitle delivery for an authorized viewer.
mod source;
mod urls;
use crate::{
    AppError, AppResult, authentication::AuthenticatedUser,
    browse::access::parse_emby_query_user_id, delivery::Delivery,
};
use emby_catalog::{
    access::{CatalogAccess, require_item_with_permissions},
    item_dto::playback_media_sources_for_row,
};
use emby_dto::{
    enums::MediaStreamType,
    media_source::{MediaSourceInfo, MediaStream},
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

impl PlaybackInfo {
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
        let allow_direct_stream = q.enable_direct_stream.unwrap_or(true);
        let allow_transcoding = q.enable_transcoding.unwrap_or(true)
            && (video_transcoding_allowed || audio_transcoding_allowed || remuxing_allowed);

        let play_session_id = uuid::Uuid::new_v4().to_string();
        let pool = &state.db;
        let mut version_rows = match row.r#type.as_str() {
            "Movie" | "Episode" => {
                emby_db::repo::items::get_by_entity_ids(pool, &[row.entity_id]).await?
            }
            _ => vec![row.clone()],
        };
        state.probes.hydrate(&mut version_rows).await;
        let mut media_sources = version_rows
            .iter()
            .flat_map(playback_media_sources_for_row)
            .collect::<Vec<_>>();

        if let Some(requested_media_source_id) = q.media_source_id.as_deref() {
            if let Some(index) = media_sources
                .iter()
                .position(|source| source.id.as_deref() == Some(requested_media_source_id))
            {
                media_sources = vec![media_sources.remove(index)];
            } else if q.media_source_id_from_body {
                return Ok(json!({
                    "MediaSources": [],
                    "ErrorCode": "NoCompatibleStream",
                }));
            }
        }

        let (enable_subtitle_extraction, global_track_prefs) = {
            let rt = state.runtime_config.read().await;
            (
                rt.enable_subtitle_extraction,
                rt.playback_track_preferences.clone()?,
            )
        };
        let (effective_prefs, remembered) =
            load_track_selection_context(pool, user_id, &row, &global_track_prefs).await?;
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
        };
        use emby_playback::track_selection::{
            ClassifiedTracks, SelectedTracks, load_track_selection_context,
            persist_track_selections,
        };
        let remember = q.is_playback == Some(true)
            && ((q.audio_stream_index.is_some() && effective_prefs.remember_audio_selections)
                || (q.subtitle_stream_index.is_some()
                    && effective_prefs.remember_subtitle_selections));
        let target = remember.then(|| {
            let id = row.id.to_string();
            media_sources
                .iter()
                .position(|source| {
                    source
                        .item_id
                        .as_deref()
                        .unwrap_or(source_ctx.fallback_item_id)
                        == id
                })
                .unwrap_or(0)
        });
        for (index, source) in media_sources.iter_mut().enumerate() {
            let tracks = ClassifiedTracks::new(&source.media_streams, source.path.as_deref());
            let selected = tracks.select(
                &effective_prefs,
                &remembered,
                q.audio_stream_index,
                q.subtitle_stream_index,
            );
            let baseline = (target == Some(index))
                .then(|| tracks.select(&effective_prefs, &remembered, None, None));
            let allow = source_allows_embedded_subtitle_extraction(
                state,
                row.library_id,
                source,
                &source_ctx,
            )
            .await;
            configure_media_source_for_playback(source, &source_ctx, allow, selected);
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
                persist_track_selections(
                    pool,
                    user_id,
                    row.id,
                    row.series_id,
                    &source.media_streams,
                    source.path.as_deref(),
                    changed,
                )
                .await;
            }
        }

        Ok(json!({
            "MediaSources": media_sources,
            "PlaySessionId": play_session_id,
        }))
    }
}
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
}

#[cfg(test)]
mod tests;
