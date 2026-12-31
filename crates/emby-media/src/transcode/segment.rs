use super::*;

/// A segment URL must identify the output either by a matching numeric catalog/version
/// ID or by an explicit matching `MediaSourceId` (for non-numeric alias paths).
fn matches_segment_binding(
    original_id: &str,
    version_id: &str,
    bound_source: Option<&str>,
    requested_id: Option<&str>,
    explicit_source: Option<&str>,
) -> bool {
    let has_identity = requested_id.is_some() || explicit_source.is_some();
    has_identity
        && requested_id.is_none_or(|id| id == original_id || id == version_id)
        && explicit_source.is_none_or(|source| Some(source) == bound_source)
}

impl HlsSegmentOwnerMeta {
    pub fn matches_request(&self, requested_id: Option<&str>, source: Option<&str>) -> bool {
        matches_segment_binding(
            &self.request_meta.requested_item_id,
            &self.item_id,
            self.request_meta.media_source_id.as_deref(),
            requested_id,
            source,
        )
    }
}

impl TranscodeManager {
    /// Look up the owning HLS session/item metadata for a segment owned by `user_id`
    /// when an epoch advanced and DB ACL/policy revalidation is required.
    pub fn hls_segment_owner_meta(
        &self,
        user_id: &str,
        segment_name: &str,
    ) -> Option<HlsSegmentOwnerMeta> {
        let storage_id = HlsSegmentName::parse(segment_name)?.storage_id;
        let output = self.hls_outputs.get(storage_id)?;
        if output.access.user_id != user_id {
            return None;
        }
        Some(HlsSegmentOwnerMeta {
            generation: output.generation,
            storage_id: storage_id.to_string(),
            session_id: output.session_id.clone(),
            item_id: output.access.item_id.clone(),
            request_meta: output.access.request_snapshot(),
            plan: output.plan.clone(),
        })
    }

    /// Publish both epochs only for the exact input and generation verified by the caller.
    pub fn refresh_hls_output_epochs(
        &self,
        meta: &HlsSegmentOwnerMeta,
        user_id: &str,
        input: &str,
        content_revision: i64,
        access_epoch: u64,
        catalog_epoch: u64,
    ) -> bool {
        let Some(session) = self.hls_sessions.get(&meta.session_id) else {
            return false;
        };
        if session.storage_id != meta.storage_id
            || session.params.logical_input() != input
            || session.params.content_revision != content_revision
        {
            return false;
        }
        if let Some(output) = self.hls_outputs.get(&meta.storage_id)
            && output.generation == meta.generation
            && output.access.user_id == user_id
        {
            output.access.refresh_epochs(access_epoch, catalog_epoch);
            return true;
        }
        false
    }

    /// An ACL lookup may finish after the client has reused its PlaySessionId.
    /// Retire just the generation that triggered that lookup.
    pub async fn retire_hls_output(&self, meta: &HlsSegmentOwnerMeta) {
        let lock = self.session_locks.lock_for(meta.session_id.clone());
        let _gate = lock.lock().await;
        let Some(output) = self.hls_outputs.get(&meta.storage_id) else {
            return;
        };
        if output.generation != meta.generation || output.session_id != meta.session_id {
            return;
        }
        let target = HlsOutputTarget {
            storage_id: meta.storage_id.clone(),
            generation: meta.generation,
            output_dir: output.output_dir.clone(),
        };
        drop(output);
        self.stop_locked(
            &meta.session_id,
            StopTargets {
                active_generation: Some(meta.generation),
                fallback_generation: None,
                outputs: vec![target],
            },
        )
        .await;
    }

    /// Resolve a generated HLS segment while enforcing item ownership.
    pub async fn resolve_hls_segment(
        &self,
        item_id: &str,
        user_id: &str,
        segment_name: &str,
    ) -> MediaResult<Option<PathBuf>> {
        self.segment_path(segment_name, user_id, |access| access.item_id == item_id)
            .await
    }

    /// Resolve a generated HLS segment in memory using the opaque 32-hex
    /// `storage_id` prefix, verifying user ownership, requested item/source
    /// binding, and both epochs so steady-state segment fetches avoid PG.
    pub async fn resolve_hls_segment_for_request(
        &self,
        requested_item_id: &str,
        media_source_id: Option<&str>,
        user_id: &str,
        access_epoch: u64,
        catalog_epoch: u64,
        segment_name: &str,
    ) -> MediaResult<Option<PathBuf>> {
        self.segment_path(segment_name, user_id, |access| {
            matches_segment_binding(
                &access.requested_item_id,
                &access.item_id,
                access.media_source_id.as_deref(),
                Some(requested_item_id),
                media_source_id,
            ) && access.access_epoch.load(Ordering::Acquire) == access_epoch
                && access.catalog_epoch.load(Ordering::Acquire) == catalog_epoch
        })
        .await
    }

    async fn segment_path(
        &self,
        name: &str,
        user_id: &str,
        allowed: impl FnOnce(&HlsAccessContext) -> bool,
    ) -> MediaResult<Option<PathBuf>> {
        let Some(segment) = HlsSegmentName::parse(name) else {
            return Ok(None);
        };
        let Some(output) = self.hls_outputs.get(segment.storage_id) else {
            return Ok(None);
        };
        if output.access.user_id != user_id || !allowed(&output.access) {
            return Ok(None);
        }
        output
            .last_access_unix
            .store(chrono::Utc::now().timestamp(), Ordering::Relaxed);
        let path = output.output_dir.join(segment.file_name);
        drop(output);

        match tokio::fs::try_exists(&path).await {
            Ok(true) => Ok(Some(path)),
            Ok(false) => Ok(None),
            Err(error) => Err(MediaError::IoError(std::io::Error::new(
                error.kind(),
                format!("Cannot inspect HLS segment {}: {error}", path.display()),
            ))),
        }
    }
}
