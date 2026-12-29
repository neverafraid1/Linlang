use super::*;
use emby_db::{
    DbError, DbResult, PgPool,
    repo::track_selections::{self, TrackSelectionWrite, UserTrackSelectionRow},
};
use std::collections::HashMap;
use uuid::Uuid;

impl SelectedTracks {
    /// Persist only real stream choices. An explicit -1 means subtitles off.
    pub fn to_write(
        self,
        user_id: Uuid,
        version_id: i64,
        series_id: Option<i64>,
        streams: &[MediaStream],
        media_path: Option<&str>,
    ) -> Option<TrackSelectionWrite> {
        let fingerprint = |index: i32, kind: MediaStreamType| {
            streams
                .iter()
                .find(|s| s.index == index && s.stream_type.as_ref() == Some(&kind))
                .map(|stream| serde_json::json!(TrackFingerprint::from_stream(stream, media_path)))
        };
        let audio = self
            .audio_index
            .and_then(|i| fingerprint(i, MediaStreamType::Audio));
        let subtitle = match self.subtitle_index {
            Some(-1) => Some(serde_json::json!(TrackFingerprint::disabled())),
            Some(i) => fingerprint(i, MediaStreamType::Subtitle),
            None => None,
        };
        (audio.is_some() || subtitle.is_some()).then_some(TrackSelectionWrite {
            user_id,
            version_id,
            series_id,
            audio,
            subtitle,
        })
    }
}

impl EffectiveTrackPreferences {
    pub async fn load(
        pool: &PgPool,
        user_id: Uuid,
        global: &PlaybackTrackPreferences,
    ) -> DbResult<Self> {
        if user_id.is_nil() {
            // A server key with no viewer can select defaults but owns no preferences.
            let mut prefs = Self::resolve(global, &serde_json::json!({}));
            prefs.remember_audio_selections = false;
            prefs.remember_subtitle_selections = false;
            return Ok(prefs);
        }
        let config = emby_db::repo::users::configuration(pool, user_id).await?;
        validate_user_tracks(&config).map_err(|field| {
            DbError::InternalError(format!("Invalid stored track preference: {field}"))
        })?;
        Ok(Self::resolve(global, &config))
    }
}

impl RememberedTracks {
    pub async fn load(
        pool: &PgPool,
        user_id: Uuid,
        ids: &[i64],
        series_id: Option<i64>,
        prefs: &EffectiveTrackPreferences,
    ) -> DbResult<HashMap<i64, Self>> {
        if !prefs.remember_audio_selections && !prefs.remember_subtitle_selections {
            return Ok(HashMap::new());
        }
        let rows = track_selections::get_for_playback(pool, user_id, ids, series_id).await?;
        Self::from_rows(ids, &rows)
    }

    pub(super) fn from_rows(
        ids: &[i64],
        rows: &[UserTrackSelectionRow],
    ) -> DbResult<HashMap<i64, Self>> {
        let mut by_version: HashMap<_, _> = ids.iter().map(|&id| (id, Self::default())).collect();
        for row in rows {
            let invalid = || {
                DbError::InternalError(format!(
                    "Invalid {} track memory for {} {}",
                    row.track_type, row.scope_type, row.scope_id
                ))
            };
            if !row.selection.is_object() {
                return Err(invalid());
            }
            let fingerprint =
                TrackFingerprint::deserialize(&row.selection).map_err(|_| invalid())?;
            if fingerprint.disabled {
                if row.track_type != "subtitle" || fingerprint != TrackFingerprint::disabled() {
                    return Err(invalid());
                }
            } else if fingerprint.stream_index.is_none_or(|index| index < 0) {
                return Err(invalid());
            }
            match (row.scope_type.as_str(), row.track_type.as_str()) {
                ("item", "audio") => {
                    by_version
                        .get_mut(&row.scope_id)
                        .ok_or_else(invalid)?
                        .item_audio = Some(fingerprint)
                }
                ("item", "subtitle") => {
                    by_version
                        .get_mut(&row.scope_id)
                        .ok_or_else(invalid)?
                        .item_subtitle = Some(fingerprint)
                }
                ("series", "audio") => {
                    for target in by_version.values_mut() {
                        target.series_audio = Some(fingerprint.clone());
                    }
                }
                ("series", "subtitle") => {
                    for target in by_version.values_mut() {
                        target.series_subtitle = Some(fingerprint.clone());
                    }
                }
                _ => return Err(invalid()),
            }
        }
        Ok(by_version)
    }
}
