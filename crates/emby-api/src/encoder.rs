//! Per-codec cache for the HTTP editor and streaming handlers.
use dashmap::DashMap;
use emby_core::concurrency::KeyedAsyncLocks;
use emby_db::PgPool;
use emby_playback::{
    PlaybackResult,
    encoder::{CodecParameterDefinition, SoftwareEncoderSettings, codec_parameter_definition},
};

pub(crate) struct EncoderCache {
    pool: PgPool,
    entries: DashMap<&'static str, (u64, SoftwareEncoderSettings)>,
    loads: KeyedAsyncLocks<&'static str>,
}

impl EncoderCache {
    pub(crate) fn new(pool: PgPool) -> Self {
        Self {
            pool,
            entries: DashMap::new(),
            loads: KeyedAsyncLocks::default(),
        }
    }
    pub(crate) async fn read(
        &self,
        definition: &CodecParameterDefinition,
    ) -> PlaybackResult<SoftwareEncoderSettings> {
        definition.load(&self.pool).await
    }

    fn cached(&self, id: &str, epoch: u64) -> Option<SoftwareEncoderSettings> {
        let entry = self.entries.get(id)?;
        (entry.0 == epoch).then(|| entry.1.clone())
    }
    pub(crate) async fn load(
        &self,
        epoch: u64,
        video_codec: &str,
    ) -> PlaybackResult<Option<SoftwareEncoderSettings>> {
        let id = match video_codec {
            "h264" => "V-E-libx264",
            "hevc" => "V-E-libx265",
            _ => return Ok(None),
        };
        if let Some(value) = self.cached(id, epoch) {
            return Ok(Some(value));
        }
        let lock = self.loads.lock_for(id);
        let _guard = lock.lock().await;
        if let Some(value) = self.cached(id, epoch) {
            return Ok(Some(value));
        }
        let definition = codec_parameter_definition(id).ok_or_else(|| {
            emby_playback::PlaybackError::InternalError(format!(
                "Missing encoder definition for {id}"
            ))
        })?;
        let settings = definition.load(&self.pool).await?;
        self.entries.insert(id, (epoch, settings.clone()));
        Ok(Some(settings))
    }
    pub(crate) async fn save(
        &self,
        definition: &CodecParameterDefinition,
        fields: &serde_json::Map<String, serde_json::Value>,
    ) -> PlaybackResult<()> {
        // Serialize cache fills and first inserts for this codec only. Invalidate
        // before I/O so cancellation during commit cannot leave a stale hit.
        let lock = self.loads.lock_for(definition.codec_id);
        let _guard = lock.lock().await;
        self.entries.remove(definition.codec_id);
        definition.save(&self.pool, fields).await
    }
    #[cfg(test)]
    pub(crate) fn seed_defaults(&self, id: &str, epoch: u64) -> SoftwareEncoderSettings {
        let definition = codec_parameter_definition(id).unwrap();
        let settings = definition.defaults;
        self.entries
            .insert(definition.codec_id, (epoch, settings.clone()));
        settings
    }
}
pub(crate) fn apply_to(
    settings: SoftwareEncoderSettings,
    params: &mut emby_media::command::TranscodeParams,
) {
    params.video_preset = Some(settings.preset);
    params.video_constant_rate_factor = Some(settings.constant_rate_factor);
    params.video_use_abr_mode = settings.use_abr_mode;
    params.video_thread_count = settings.thread_count;
    params.video_profile_limit = settings.profile_limit;
    params.video_x264_options = settings.x264_options;
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn unavailable_settings_fail_only_requests_that_need_the_encoder() {
        let pool = PgPool::connect_lazy("postgres://localhost/unused").unwrap();
        pool.close().await;
        let cache = EncoderCache::new(pool);
        assert!(cache.load(0, "copy").await.unwrap().is_none());
        assert!(cache.load(0, "h264").await.is_err());
        assert!(cache.entries.is_empty());
        cache.seed_defaults("V-E-libx264", 0);
        assert!(cache.load(0, "h264").await.unwrap().is_some());
        assert!(cache.load(1, "h264").await.is_err());
    }
}
