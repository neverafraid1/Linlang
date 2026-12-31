use super::*;
use crate::image_store::save_imported_image_bytes;

use crate::image_store::{ImageStoreContext, parse_known_image_type, tag_image_bytes_async};
use emby_db::repo::{collections as collection_repo, images};
use std::collections::BTreeMap;

pub(super) fn source_lock(item: &Value) -> AppResult<Option<bool>> {
    let mut intent = None;
    for key in ["LockData", "IsLocked"] {
        if let Some(value) = item.get(key) {
            let locked = value
                .as_bool()
                .ok_or_else(|| AppError::BadGateway(format!("Invalid {key}")))?;
            if intent
                .replace(locked)
                .is_some_and(|previous| previous != locked)
            {
                return Err(AppError::BadGateway(
                    "Conflicting source lock values".into(),
                ));
            }
        }
    }
    Ok(intent)
}

#[derive(Default)]
struct Descriptors {
    slots: BTreeMap<(String, i32), String>,
    rejected: bool,
}

impl Descriptors {
    fn add(&mut self, kind: &str, index: usize, tag: &Value) {
        if tag.is_null() {
            return;
        }
        let Some(kind) = parse_known_image_type(kind) else {
            self.rejected = true;
            return;
        };
        let limit = match kind {
            "Backdrop" => 50,
            "Chapter" => 512,
            _ => 1,
        };
        let Some(tag) = tag
            .as_str()
            .map(str::trim)
            .filter(|v| !v.is_empty() && v.len() <= 1024)
        else {
            self.rejected = true;
            return;
        };
        if index >= limit {
            self.rejected = true;
            return;
        }
        let previous = self
            .slots
            .entry((kind.to_owned(), index as i32))
            .or_insert_with(|| tag.to_owned());
        if previous.as_str() != tag {
            self.rejected = true;
        }
    }

    fn parse(item: &Value) -> Self {
        let mut result = Self::default();
        if let Some(tags) = item.get("ImageTags").filter(|v| !v.is_null()) {
            if let Some(tags) = tags.as_object() {
                for (kind, tag) in tags {
                    result.add(kind, 0, tag);
                }
            } else {
                result.rejected = true;
            }
        }
        for (key, kind) in [("BackdropImageTags", "Backdrop"), ("Chapters", "Chapter")] {
            if let Some(tags) = item.get(key).filter(|v| !v.is_null()) {
                if let Some(tags) = tags.as_array() {
                    for (i, entry) in tags.iter().enumerate() {
                        let tag = if kind == "Chapter" {
                            &entry["ImageTag"]
                        } else {
                            entry
                        };
                        result.add(kind, i, tag);
                    }
                } else {
                    result.rejected = true;
                }
            }
        }
        result
    }
}

#[cfg(test)]
pub(super) fn image_descriptors(item: &Value) -> Vec<(String, i32)> {
    Descriptors::parse(item).slots.into_keys().collect()
}

#[derive(Clone)]
pub(super) enum ArtworkOwner {
    Entity(ObservedScrapeIdentity),
    Collection(collection_repo::CollectionSnapshot),
}

fn stale_artwork() -> AppError {
    AppError::Conflict("Artwork owner, lock or image changed during import".into())
}

impl ArtworkOwner {
    fn key(&self) -> (&'static str, i64) {
        match self {
            Self::Entity(identity) => ("Entity", identity.entity_id),
            Self::Collection(snapshot) => ("Collection", snapshot.id),
        }
    }

    async fn verify(&self, state: &MigrationService) -> AppResult<()> {
        match self {
            Self::Entity(expected) => {
                if !expected
                    .matches_media_row(&migration_owner(state, expected.version_id).await?)?
                {
                    return Err(stale_artwork());
                }
            }
            Self::Collection(snapshot) => {
                let tx = emby_db::begin_tx(&state.db).await?;
                snapshot.lock_for_import(&tx).await?;
                tx.commit().await?;
            }
        }
        Ok(())
    }
}

struct PendingLock {
    observed: ObservedScrapeIdentity,
    season_id: Option<i64>,
    whole: bool,
    images: bool,
}

#[derive(Default)]
pub(super) struct LockPlans {
    intents: HashMap<i64, bool>,
    pending: BTreeMap<i64, PendingLock>,
    failed: HashSet<i64>,
    artwork: HashMap<i64, usize>,
}

impl LockPlans {
    pub(super) fn fail(&mut self, id: i64) {
        self.failed.insert(id);
    }
    pub(super) fn begin_artwork(&mut self, id: i64) {
        *self.artwork.entry(id).or_default() += 1;
    }
    pub(super) fn complete_artwork(&mut self, id: i64) {
        if let Some(count) = self.artwork.get_mut(&id) {
            *count -= 1;
            if *count == 0 {
                self.artwork.remove(&id);
            }
        }
    }

    pub(super) fn record_number(&mut self, change: items::SeasonNumber) {
        for plan in self
            .pending
            .values_mut()
            .filter(|plan| plan.season_id == Some(change.season_id))
        {
            plan.observed.parent_index_number = Some(change.number);
        }
    }

    pub(super) fn record_series_update(
        &mut self,
        old_series_entity_id: i64,
        series: &ObservedScrapeIdentity,
    ) {
        for plan in self
            .pending
            .values_mut()
            .filter(|plan| plan.observed.series_entity_id == Some(old_series_entity_id))
        {
            plan.observed.series_entity_id = Some(series.entity_id);
            if plan.observed.parent_provider_ids.is_some() {
                plan.observed.parent_provider_ids = Some(series.normalized_provider_ids.clone());
            }
        }
    }

    pub(super) fn prepare(
        &mut self,
        item: &Value,
        outcome: items::MigrationOutcome,
        season_id: Option<i64>,
    ) -> AppResult<Option<ArtworkOwner>> {
        let items::MigrationOutcome {
            write,
            post_bind_snapshot: observed,
        } = outcome;
        if write.preserved_locked_target {
            return Ok(None);
        }
        let intent = source_lock(item)?;
        if let Some(locked) = intent
            && self
                .intents
                .insert(write.entity_id, locked)
                .is_some_and(|old| old != locked)
        {
            return Err(AppError::Conflict(
                "Conflicting LockData for versions of the same owner".into(),
            ));
        }
        let whole = intent == Some(true) && !write.attachment;
        let images = !write.attachment
            && write.artwork == items::MigrationArtwork::Import
            && item["LockedFields"].as_array().is_some_and(|fields| {
                fields
                    .iter()
                    .filter_map(Value::as_str)
                    .any(|name| name.trim().eq_ignore_ascii_case("Images"))
            });
        let download = write.artwork != items::MigrationArtwork::Preserve
            && (item.get("ImageTags").is_some()
                || item.get("BackdropImageTags").is_some()
                || item.get("Chapters").is_some());
        if !whole && !images && !download {
            return Ok(None);
        }
        if observed.version_id != write.version_id
            || observed.entity_id != write.entity_id
            || observed.is_locked
        {
            return Err(stale_artwork());
        }
        if whole || images {
            let plan = self
                .pending
                .entry(write.entity_id)
                .or_insert_with(|| PendingLock {
                    observed: observed.clone(),
                    season_id,
                    whole: false,
                    images: false,
                });
            if !plan.observed.matches_live(&observed) || plan.season_id != season_id {
                return Err(stale_artwork());
            }
            plan.whole |= whole;
            plan.images |= images;
        }
        if !download || emby_core::metadata_fields::field_locked(&observed.locked_fields, "Images")
        {
            return Ok(None);
        }
        Ok(Some(ArtworkOwner::Entity(observed)))
    }

    // Called only after hierarchy finalization and artwork workers have drained.
    // The checked patch compares version, canonical owner, providers, coordinates
    // and local locks inside the write transaction.
    pub(super) async fn finish(
        self,
        state: &MigrationService,
        cancel_rx: &ImportCancellation,
    ) -> Vec<(i64, AppError)> {
        let mut errors = Vec::new();
        for (id, plan) in self.pending {
            if is_cancelled(cancel_rx) {
                break;
            }
            if self.failed.contains(&id) {
                continue;
            }
            if self.artwork.contains_key(&id) {
                errors.push((id, AppError::Conflict("Incomplete artwork".into())));
                continue;
            }
            if let Err(error) =
                Self::finish_owner(state, plan.observed, plan.whole, plan.images).await
            {
                errors.push((id, error));
            }
        }
        errors
    }

    async fn finish_owner(
        state: &MigrationService,
        observed: ObservedScrapeIdentity,
        whole: bool,
        images: bool,
    ) -> AppResult<()> {
        let patch = MediaItemUpdate {
            is_locked: whole.then_some(true),
            locked_fields: if images {
                emby_core::metadata_fields::merged_lock_fields(
                    &observed.locked_fields,
                    &["Images".into()],
                )
            } else {
                None
            },
            ..Default::default()
        };
        let outcome = patch
            .apply_scraped_if_unchanged(&state.db, &observed)
            .await?
            .ok_or_else(stale_artwork)?;
        let committed = outcome.post_bind_snapshot;
        if committed.entity_id != observed.entity_id
            || (whole && !committed.is_locked)
            || (images
                && !emby_core::metadata_fields::field_locked(&committed.locked_fields, "Images"))
        {
            return Err(stale_artwork());
        }
        Ok(())
    }
}

type Slot = Option<(String, String)>;

struct ArtworkSlot {
    kind: String,
    index: i32,
    source_tag: String,
    previous: Slot,
}

impl ArtworkSlot {
    async fn current(&self, state: &MigrationService, owner: &ArtworkOwner) -> AppResult<Slot> {
        let (kind, id) = owner.key();
        Ok(
            images::get_owner_image_path_and_tag(&state.db, kind, id, &self.kind, self.index)
                .await?,
        )
    }

    async fn stage(
        &self,
        state: &MigrationService,
        download: DownloadedImage,
    ) -> AppResult<images::StagedImage> {
        let bytes = bytes::Bytes::from(download.bytes);
        let (width, height) = state.images.validate_image(bytes.clone()).await?;
        let stored = tag_image_bytes_async(bytes)
            .await?
            .store(&state.cache_dir, download.content_type.as_deref(), None)
            .await?;
        Ok(images::StagedImage {
            reused_blob: stored.already_existed,
            image_type: self.kind.clone(),
            image_index: self.index,
            path: stored.path.to_string_lossy().into_owned(),
            tag: stored.tag,
            width,
            height,
            size: Some(stored.size),
            format: stored.format,
        })
    }
}

pub(super) struct ArtworkPlan {
    owner: ArtworkOwner,
    source_id: String,
    slots: Vec<ArtworkSlot>,
    rejected: bool,
}

impl ArtworkPlan {
    #[cfg(test)]
    pub(super) fn test_plan() -> Self {
        Self {
            owner: ArtworkOwner::Collection(collection_repo::CollectionSnapshot {
                id: 42,
                server_id: "server".into(),
                item_id: "fixture".into(),
                modified: Utc::now(),
                provider_ids: json!({}),
            }),
            source_id: "fixture".into(),
            slots: Vec::new(),
            rejected: false,
        }
    }

    pub(super) async fn capture(
        state: &MigrationService,
        owner: ArtworkOwner,
        item: &Value,
    ) -> AppResult<Self> {
        let source_id = string_field(item, "Id")
            .ok_or_else(|| AppError::BadGateway("Source item has no Id".into()))?;
        let descriptors = Descriptors::parse(item);
        let (kind, id) = owner.key();
        let mut existing = HashMap::new();
        if !descriptors.slots.is_empty() {
            for image in images::list_owner_images_ordered(&state.db, kind, id).await? {
                existing.insert(
                    (image.image_type, image.image_index),
                    (image.path, image.tag),
                );
            }
        }
        let slots = descriptors
            .slots
            .into_iter()
            .map(|(key, source_tag)| {
                let previous = existing.remove(&key);
                let (kind, index) = key;
                ArtworkSlot {
                    kind,
                    index,
                    source_tag,
                    previous,
                }
            })
            .collect();
        Ok(Self {
            owner,
            source_id,
            slots,
            rejected: descriptors.rejected,
        })
    }

    pub(super) async fn import(
        self,
        state: &MigrationService,
        source: &SourceEmby,
        server_id: &str,
        cache: &ImportedImageCache,
        mut cancel_rx: ImportCancellation,
    ) -> AppResult<()> {
        let mut failure = self
            .rejected
            .then(|| AppError::BadGateway("Invalid or excessive artwork descriptors".into()));
        let mut staged = Vec::new();
        for slot in &self.slots {
            if is_cancelled(&cancel_rx) {
                break;
            }
            let result = self
                .download(state, source, server_id, slot, &mut cancel_rx)
                .await;
            match result {
                Ok(Some(image)) => staged.push((slot, image)),
                Ok(None) => {}
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        // No database transaction spans a network or filesystem operation.
        // Finish every accepted write even if cancellation arrived during staging.
        if !staged.is_empty() {
            let _guard = cache.locks.lock_owned(self.owner.key()).await;
            self.publish(state, server_id, &staged).await?;
        }
        failure.map_or(Ok(()), Err)
    }

    async fn download(
        &self,
        state: &MigrationService,
        source: &SourceEmby,
        server_id: &str,
        slot: &ArtworkSlot,
        cancel: &mut ImportCancellation,
    ) -> AppResult<Option<images::StagedImage>> {
        if let Some((path, tag)) = &slot.previous {
            let proof = self.proof(server_id, slot, path, tag);
            if PROVENANCE.lock().await.contains(&proof) {
                let owned = std::path::PathBuf::from(path);
                let verify = mount_probe(Path::new(path), move || {
                    let bytes = read_regular_file(&owned, MAX_SOURCE_IMAGE_BYTES as u64)?;
                    Ok(emby_metadata::images::image_content_tag(&bytes))
                });
                if until_cancelled(cancel, verify)
                    .await
                    .is_some_and(|r| r.is_ok_and(|live| live == *tag))
                {
                    self.owner.verify(state).await?;
                    if slot.current(state, &self.owner).await? != slot.previous {
                        return Err(stale_artwork());
                    }
                    return Ok(None);
                }
            }
        }
        let download = source.image("Items", &self.source_id, &slot.kind, slot.index);
        let Some(response) = until_cancelled(cancel, download).await else {
            return Ok(None);
        };
        let image = response?.ok_or_else(|| {
            AppError::BadGateway(format!(
                "Missing declared image {} #{}",
                slot.kind, slot.index
            ))
        })?;
        slot.stage(state, image).await.map(Some)
    }

    fn proof(&self, server: &str, slot: &ArtworkSlot, path: &str, tag: &str) -> [u8; 32] {
        let mut digest = Sha256::new();
        let (kind, id) = self.owner.key();
        digest.update(id.to_be_bytes());
        digest.update(slot.index.to_be_bytes());
        let binding = match &self.owner {
            ArtworkOwner::Entity(identity) => json!(identity.normalized_provider_ids).to_string(),
            ArtworkOwner::Collection(snapshot) => snapshot.provider_ids.to_string(),
        };
        digest.update((binding.len() as u64).to_be_bytes());
        digest.update(binding.as_bytes());
        for field in [
            server,
            self.source_id.as_str(),
            kind,
            &slot.kind,
            &slot.source_tag,
            path,
            tag,
        ] {
            digest.update((field.len() as u64).to_be_bytes());
            digest.update(field.as_bytes());
        }
        digest.finalize().into()
    }

    async fn publish(
        &self,
        state: &MigrationService,
        server: &str,
        staged: &[(&ArtworkSlot, images::StagedImage)],
    ) -> AppResult<()> {
        let (kind, id) = self.owner.key();
        let tx = emby_db::begin_tx(&state.db).await?;
        match &self.owner {
            ArtworkOwner::Entity(expected) => {
                for (slot, image) in staged {
                    images::publish_imported_image_tx(&tx, expected, slot.previous.as_ref(), image)
                        .await?;
                }
            }
            ArtworkOwner::Collection(snapshot) => {
                snapshot.lock_for_import(&tx).await?;
                for (slot, image) in staged {
                    if images::lock_owner_image_tx(&tx, kind, id, image).await? != slot.previous {
                        return Err(stale_artwork());
                    }
                    images::replace_locked_owner_image_tx(&tx, kind, id, image).await?;
                }
            }
        }
        tx.commit().await?;
        let mut proofs = PROVENANCE.lock().await;
        for (slot, image) in staged {
            if proofs.len() >= MAX_PROOFS {
                proofs.clear();
            }
            proofs.insert(self.proof(server, slot, &image.path, &image.tag));
        }
        Ok(())
    }
}

// Only confirmed local publications qualify. Cold starts, eviction and local
// edits cause a fresh download. Retain digests, never image bytes or credentials.
const MAX_PROOFS: usize = 131_072;
static PROVENANCE: LazyLock<Mutex<HashSet<[u8; 32]>>> = LazyLock::new(Mutex::default);

pub(super) async fn import_library_artwork(
    state: &MigrationService,
    source: &SourceEmby,
    source_library: &SourceLibrary,
    library_id: i64,
    cancel_rx: &mut ImportCancellation,
) -> AppResult<()> {
    let download = source.image(
        "Items",
        source_library
            .primary_image_item_id
            .as_deref()
            .unwrap_or(&source_library.item_id),
        "Primary",
        0,
    );
    if let Some(Some(image)) = until_cancelled(cancel_rx, download).await.transpose()? {
        save_imported_image_bytes(
            &state.images,
            "Library",
            library_id,
            "Primary",
            0,
            image.bytes,
            image.content_type.as_deref(),
        )
        .await?;
    }
    Ok(())
}

/// Shared cancellation-aware primary-artwork import stage for both media
/// libraries and the system `boxsets` collection library. Returns `false` when
/// cancelled so the caller exits immediately without marking the library done.
pub(super) async fn import_library_artwork_stage(
    state: &MigrationService,
    source: &SourceEmby,
    source_library: &SourceLibrary,
    library_id: i64,
    library_failed: &mut bool,
    cancel_rx: &mut ImportCancellation,
    reporter: &mut ProgressReporter<'_>,
) -> bool {
    let result = import_library_artwork(state, source, source_library, library_id, cancel_rx).await;
    if is_cancelled(cancel_rx) {
        return false;
    }
    if let Err(error) = result {
        reporter
            .progress
            .record_library_failure("artwork", source_library, &error);
        *library_failed = true;
        reporter.progress.enter_phase(
            "artwork",
            Some(&source_library.name),
            Some("Library"),
            format!("媒体库 {} 的封面导入失败：{}", source_library.name, error),
        );
        tracing::warn!(
            library = %source_library.name,
            %error,
            "Emby import could not import library artwork"
        );
        reporter.report_progress(true).await;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_are_applied_to_canonical_slots_and_errors_remain_visible() {
        let tags = vec!["tag"; 51];
        let chapters = vec![json!({"ImageTag":"tag"}); 513];
        let descriptors = Descriptors::parse(&json!({
            "ImageTags":{"primary":"tag","Primary":"tag","bogus":"tag"},
            "BackdropImageTags":tags, "Chapters":chapters,
        }));
        assert!(descriptors.rejected);
        assert_eq!(descriptors.slots.len(), 1 + 50 + 512);
        assert!(descriptors.slots.contains_key(&("Primary".into(), 0)));
        assert!(source_lock(&json!({"LockData":"true"})).is_err());
        assert!(source_lock(&json!({"LockData":true,"IsLocked":false})).is_err());
        assert!(matches!(
            source_lock(&json!({"LockData":true})),
            Ok(Some(true))
        ));
    }

    #[test]
    fn preserved_attachment_cannot_adopt_owner_lock() -> AppResult<()> {
        let mut plans = LockPlans::default();
        let mut write = items::MigrationWrite::preserved(1, 2);
        write.preserved_locked_target = false;
        write.attachment = true;
        let post_bind_snapshot = ObservedScrapeIdentity {
            version_id: 1,
            entity_id: 2,
            normalized_provider_ids: vec![],
            is_locked: false,
            locked_fields: vec!["Images".into()],
            scrape_state: None,
            series_entity_id: None,
            parent_provider_ids: None,
            parent_index_number: None,
            index_number: None,
            index_number_end: None,
        };
        let item = json!({"LockData":true, "People":[], "ImageTags":{"Primary":"p"}});
        let owner = plans.prepare(
            &item,
            items::MigrationOutcome {
                write,
                post_bind_snapshot,
            },
            None,
        )?;
        assert!(owner.is_none());
        assert!(plans.pending.is_empty());
        Ok(())
    }
}
