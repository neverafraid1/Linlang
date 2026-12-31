//! Content-addressed artwork storage and ownership.

use crate::error::{AppError, AppResult};
use std::sync::Arc;

/// When PG refers to managed originals, require at least one actual match
/// before serving requests that can prune missing rows. A scaffold of empty
/// directories, thumbnails or unrelated files cannot identify the mount.
pub async fn verify_artwork_mount(
    pool: &emby_db::PgPool,
    cache: &std::path::Path,
    data: &std::path::Path,
) -> AppResult<()> {
    let roots = [
        cache.join("images"),
        cache.join("emby-import-images"),
        data.join("images"),
    ];
    let directories = roots.each_ref().map(|p| p.to_string_lossy().into_owned());
    let Some(sample) = emby_db::repo::images::first_artwork_below(pool, &directories).await? else {
        return Ok(());
    };
    // Healthy startup reads one row and stats one file. A missing individual
    // image is repairable, so check the remaining files in batches on disk.
    match tokio::fs::metadata(sample).await {
        Ok(meta) if meta.is_file() => return Ok(()),
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
        _ => (),
    }
    if contains_referenced_original(pool, Vec::from(roots), &cache.join("images/rendered")).await? {
        return Ok(());
    }
    Err(AppError::ValidationError(format!(
        "No managed artwork matches the database. Restore the original data volume or copy the artwork before starting ({}).",
        cache.display()
    )))
}

async fn contains_referenced_original(
    pool: &emby_db::PgPool,
    mut pending: Vec<std::path::PathBuf>,
    rendered: &std::path::Path,
) -> AppResult<bool> {
    let mut paths = Vec::with_capacity(64);
    let referenced = async |paths: &mut Vec<String>| -> AppResult<bool> {
        paths.sort_unstable();
        paths.dedup();
        let missing = emby_db::repo::images::unreferenced_paths(pool, paths).await?;
        Ok(missing.len() < paths.len())
    };
    while let Some(dir) = pending.pop() {
        match tokio::fs::symlink_metadata(&dir).await {
            Ok(meta) if meta.is_dir() => (),
            Ok(_) => continue,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        }
        let mut entries = tokio::fs::read_dir(dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let kind = entry.file_type().await?;
            if kind.is_dir() && entry.path() != rendered {
                pending.push(entry.path());
            }
            if !kind.is_file() {
                continue;
            }
            if let Ok(path) = entry.path().into_os_string().into_string() {
                paths.push(path);
            }
            if paths.len() == paths.capacity() {
                if referenced(&mut paths).await? {
                    return Ok(true);
                }
                paths.clear();
            }
        }
    }
    referenced(&mut paths).await
}

#[derive(Clone)]
pub struct ImageStore {
    pub(crate) db: emby_db::PgPool,
    pub(crate) jobs: crate::runtime::JobRuntime,
    pub(crate) media_cache: emby_catalog::MediaReadCache,
    background_cpu_budget: Arc<tokio::sync::Semaphore>,
    cache_dir: Arc<std::path::Path>,
    data_dir: Arc<std::path::Path>,
    ws: Arc<tokio::sync::broadcast::Sender<String>>,
}
impl crate::runtime::ServiceFactory {
    pub fn image_store(&self) -> ImageStore {
        ImageStore {
            db: self.db.clone(),
            jobs: self.jobs.clone(),
            media_cache: self.media_cache.clone(),
            background_cpu_budget: self.budget.background_cpu_budget.clone(),
            cache_dir: self.config.cache_dir.as_path().into(),
            data_dir: self.config.data_dir.as_path().into(),
            ws: self.ws_broadcast_tx.clone(),
        }
    }
}
impl ImageStore {
    pub fn data_dir(&self) -> &std::path::Path {
        &self.data_dir
    }
    /// Stage the content-addressed blob before the image and generation metadata are committed.
    pub(crate) async fn stage_primary_image(
        &self,
        body: &[u8],
        content_type: &str,
    ) -> AppResult<emby_db::repo::images::StagedImage> {
        validate_image_payload(body)?;
        let (width, height) = measure_generated_image_header(body)?;
        let stored = emby_metadata::images::store_image_blob(
            &self.cache_dir,
            body,
            Some(content_type),
            None,
        )
        .await?;
        Ok(emby_db::repo::images::StagedImage {
            reused_blob: stored.already_existed,
            image_type: "Primary".into(),
            image_index: 0,
            path: stored.path.to_string_lossy().into_owned(),
            tag: stored.tag,
            width,
            height,
            size: Some(stored.size),
            format: stored.format,
        })
    }
    pub fn broadcast_image_change(&self, id: i64) {
        crate::runtime::broadcast_library_changed(&self.ws, &[], &[], &[id.to_string()], &[]);
    }
}

use bytes::Bytes;
use emby_metadata::images::{
    MAX_STORED_IMAGE_BYTES, StoredImageBlob, TaggedImage, decode_image_with_limits,
    read_image_dimensions_with_limits,
};
use image::GenericImageView;
use uuid::Uuid;

pub type ImageDimensions = (Option<i32>, Option<i32>);

/// Interactive callers schedule decodes on their shared render queue. Acquire
/// a slot only after the content tag check has ruled out an unchanged image.
pub trait ImageStoreContext: Sync {
    fn store(&self) -> ImageStore;
    fn validate_image(
        &self,
        body: Bytes,
    ) -> impl Future<Output = AppResult<ImageDimensions>> + Send;
}

impl ImageStoreContext for ImageStore {
    fn store(&self) -> ImageStore {
        self.clone()
    }

    async fn validate_image(&self, body: Bytes) -> AppResult<ImageDimensions> {
        let permit = self
            .background_cpu_budget
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| {
                AppError::ServiceUnavailable("Background image decoding unavailable".into())
            })?;
        validate_and_measure_image(body, permit).await
    }
}

/// Parse a standard Emby image type name (case-insensitive) into its canonical
/// PascalCase identifier. Returns `None` for unknown image types.
pub fn parse_known_image_type(image_type: &str) -> Option<&'static str> {
    match image_type.trim().to_ascii_lowercase().as_str() {
        "primary" => Some("Primary"),
        "art" => Some("Art"),
        "backdrop" => Some("Backdrop"),
        "banner" => Some("Banner"),
        "logo" => Some("Logo"),
        "thumb" => Some("Thumb"),
        "disc" => Some("Disc"),
        "box" => Some("Box"),
        "boxrear" => Some("BoxRear"),
        "menu" => Some("Menu"),
        "chapter" => Some("Chapter"),
        "screenshot" => Some("Screenshot"),
        "profile" => Some("Profile"),
        _ => None,
    }
}

/// Normalize standard Emby image type names to canonical PascalCase so
/// case-insensitive URL/query parameters (e.g. `primary`, `LOGO`) never
/// create duplicate DB rows or miss exact-case lookups.
pub fn canonical_image_type(image_type: &str) -> String {
    parse_known_image_type(image_type)
        .map(str::to_owned)
        .unwrap_or_else(|| image_type.trim().to_string())
}

/// Construct a [`TaggedImage`] computing SHA-256 once, offloading payloads above
/// `emby_metadata::images::IMAGE_HASH_OFFLOAD_THRESHOLD_BYTES` onto Tokio's
/// blocking pool so multi-megabyte uploads never stall async worker threads.
pub(crate) async fn tag_image_bytes_async(body: Bytes) -> AppResult<TaggedImage<Bytes>> {
    TaggedImage::from_bytes_async(body)
        .await
        .map_err(AppError::from)
}

/// Dropping the request detaches a blocking task. Its decode slot must stay
/// occupied until the worker has released the image buffers.
pub fn spawn_image_task<T: Send + 'static>(
    permit: impl Send + 'static,
    work: impl FnOnce() -> T + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
}

pub async fn validate_and_measure_image(
    body: Bytes,
    permit: impl Send + 'static,
) -> AppResult<ImageDimensions> {
    if body.is_empty() {
        return Err(AppError::ValidationError("Image payload is empty".into()));
    }
    let decoded = spawn_image_task(permit, move || {
        decode_image_with_limits(&body).map(|image| image.dimensions())
    })
    .await
    .map_err(|error| AppError::InternalError(format!("Image dimension task failed: {error}")))?;
    let (width, height) =
        decoded.map_err(|_| AppError::ValidationError("Invalid or corrupt image data".into()))?;
    Ok((i32::try_from(width).ok(), i32::try_from(height).ok()))
}

fn measure_generated_image_header(body: &[u8]) -> AppResult<ImageDimensions> {
    let (width, height) = read_image_dimensions_with_limits(body)
        .map_err(|_| AppError::ValidationError("Invalid or corrupt image data".into()))?;
    Ok((i32::try_from(width).ok(), i32::try_from(height).ok()))
}

fn validate_image_payload(body: &[u8]) -> AppResult<()> {
    if body.is_empty() {
        return Err(AppError::ValidationError("Image payload is empty".into()));
    }
    if body.len() as u64 > MAX_STORED_IMAGE_BYTES {
        return Err(AppError::ValidationError(
            "Image exceeds the 64 MiB storage limit".into(),
        ));
    }
    Ok(())
}

pub(crate) enum ImageInput {
    /// Automatic downloads must verify their source under the owner lock.
    Scraped {
        bytes: Bytes,
        provider_ids: serde_json::Value,
        replace: bool,
    },
    Imported(Bytes),
    Upload(Bytes),
}

impl ImageInput {
    fn bytes(&self) -> &Bytes {
        match self {
            Self::Imported(bytes) | Self::Upload(bytes) | Self::Scraped { bytes, .. } => bytes,
        }
    }
}

enum StoredImage {
    Unchanged,
    Updated(StoredImageBlob, ImageDimensions),
}

async fn store_changed_image(
    context: &impl ImageStoreContext,
    cache_dir: &std::path::Path,
    existing: Option<&(String, String)>,
    body: &Bytes,
    content_type: Option<&str>,
) -> AppResult<StoredImage> {
    let mut tagged: Option<TaggedImage<Bytes>> = None;
    if let Some((path, existing_tag)) = existing
        && tokio::fs::symlink_metadata(path)
            .await
            .is_ok_and(|metadata| metadata.is_file() && metadata.len() == body.len() as u64)
    {
        let candidate = tag_image_bytes_async(body.clone()).await?;
        if existing_tag.as_str() == candidate.tag() {
            return Ok(StoredImage::Unchanged);
        }
        tagged = Some(candidate);
    }
    // Validate & measure before persisting the blob so corrupt payloads never
    // produce orphaned files or invalid database image rows.
    let dimensions = context.validate_image(body.clone()).await?;
    let tagged = match tagged {
        Some(tagged) => tagged,
        None => tag_image_bytes_async(body.clone()).await?,
    };
    let format = content_type
        .and_then(format_from_content_type)
        .unwrap_or_else(|| infer_image_format(tagged.as_bytes()));
    let stored = tagged.store(cache_dir, content_type, Some(format)).await?;
    Ok(StoredImage::Updated(stored, dimensions))
}

pub async fn save_image_bytes(
    context: &impl ImageStoreContext,
    owner_type: &'static str,
    owner_id: i64,
    image_type: &str,
    index: impl Into<Option<i32>>,
    body: &[u8],
    content_type: Option<&str>,
) -> AppResult<()> {
    save_uploaded_image_bytes(
        context,
        owner_type,
        owner_id,
        image_type,
        index,
        Bytes::copy_from_slice(body),
        content_type,
    )
    .await
}

pub async fn save_uploaded_image_bytes(
    context: &impl ImageStoreContext,
    owner_type: &'static str,
    owner_id: i64,
    image_type: &str,
    index: impl Into<Option<i32>>,
    body: Bytes,
    content_type: Option<&str>,
) -> AppResult<()> {
    save_image_bytes_inner(
        context,
        owner_type,
        owner_id,
        image_type,
        index.into(),
        ImageInput::Upload(body),
        content_type,
    )
    .await
    .map(|_| ())
}

/// Bulk imports use the background decode budget and invalidate media reads
/// at the end of the import. Unchanged blobs skip decoding and publication.
pub async fn save_imported_image_bytes(
    state: &ImageStore,
    owner_type: &'static str,
    owner_id: i64,
    image_type: &str,
    index: impl Into<Option<i32>>,
    body: Vec<u8>,
    content_type: Option<&str>,
) -> AppResult<()> {
    save_image_bytes_inner(
        state,
        owner_type,
        owner_id,
        image_type,
        index.into(),
        ImageInput::Imported(body.into()),
        content_type,
    )
    .await
    .map(|_| ())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn save_image_bytes_inner(
    context: &impl ImageStoreContext,
    owner_type: &'static str,
    owner_id: i64,
    image_type: &str,
    index: Option<i32>,
    input: ImageInput,
    content_type: Option<&str>,
) -> AppResult<bool> {
    validate_image_payload(input.bytes())?;
    let imported = matches!(input, ImageInput::Imported(_));
    let state = &context.store();
    let image_type = canonical_image_type(image_type);
    let image_type = image_type.as_str();
    let index = index.or_else(|| (image_type != "Backdrop").then_some(0));
    if owner_type == "Person" && (!image_type.eq_ignore_ascii_case("Primary") || index != Some(0)) {
        return Err(AppError::ValidationError(
            "Only Primary image index 0 is supported for Person".into(),
        ));
    }
    let (owner_type, owner_id) = image_storage_owner(state, owner_type, owner_id).await?;
    let existing = match index {
        Some(index) if owner_type != "Person" => {
            emby_db::repo::images::get_owner_image_path_and_tag(
                &state.db, owner_type, owner_id, image_type, index,
            )
            .await?
        }
        _ => None,
    };
    let (stored, (width, height)) = match store_changed_image(
        context,
        &state.cache_dir,
        existing.as_ref(),
        input.bytes(),
        content_type,
    )
    .await?
    {
        StoredImage::Unchanged => return Ok(false),
        StoredImage::Updated(blob, dimensions) => (blob, dimensions),
    };
    let image_path_string = stored.path.to_string_lossy().into_owned();
    let mut old_path = existing.map(|(path, _)| path);
    let staged = || emby_db::repo::images::StagedImage {
        reused_blob: stored.already_existed,
        image_type: image_type.to_owned(),
        image_index: index.unwrap_or(0),
        path: image_path_string.clone(),
        tag: stored.tag.clone(),
        width,
        height,
        size: Some(stored.size),
        format: stored.format.clone(),
    };
    let published = match input {
        ImageInput::Scraped {
            provider_ids,
            replace,
            ..
        } => {
            emby_db::repo::images::publish_scraped_image(
                &state.db,
                owner_type,
                owner_id,
                index,
                &staged(),
                &provider_ids,
                None,
                replace,
            )
            .await?
        }
        ImageInput::Imported(_) if owner_type == "Entity" => {
            emby_db::repo::images::publish_imported_entity_image(
                &state.db,
                owner_id,
                index,
                &staged(),
            )
            .await?
        }
        _ if owner_type == "Person" => {
            old_path = emby_db::repo::people::set_local_image_by_id(
                &state.db,
                owner_id,
                &image_path_string,
                &stored.tag,
            )
            .await?;
            true
        }
        _ => {
            emby_db::repo::images::upsert_owner_image(
                &state.db,
                owner_type,
                owner_id,
                image_type,
                index,
                &image_path_string,
                &stored.tag,
                width,
                height,
                stored.size,
                &stored.format,
            )
            .await?;
            true
        }
    };
    if !published {
        remove_unreferenced_image_paths(state, &[image_path_string]).await;
        return Ok(false);
    }
    if let Some(old_path) = old_path.filter(|path| path != &image_path_string) {
        remove_unreferenced_image_paths(state, &[old_path]).await;
    }
    if !imported {
        state.media_cache.invalidate_media_read_cache().await;
    }
    Ok(true)
}

pub async fn save_user_image_bytes(
    context: &impl ImageStoreContext,
    user_id: Uuid,
    image_type: &str,
    index: impl Into<Option<i32>>,
    body: &[u8],
    content_type: Option<&str>,
) -> AppResult<()> {
    validate_image_payload(body)?;
    let state = &context.store();
    let image_type = canonical_image_type(image_type);
    let image_type = image_type.as_str();
    let index = index.into().unwrap_or(0);
    let existing =
        emby_db::repo::images::get_user_image_path_and_tag(&state.db, user_id, image_type, index)
            .await?;
    let StoredImage::Updated(stored, (width, height)) = store_changed_image(
        context,
        &state.cache_dir,
        existing.as_ref(),
        &Bytes::copy_from_slice(body),
        content_type,
    )
    .await?
    else {
        return Ok(());
    };
    let image_path_string = stored.path.to_string_lossy().into_owned();
    emby_db::repo::images::upsert_user_image(
        &state.db,
        user_id,
        image_type,
        Some(index),
        &image_path_string,
        &stored.tag,
        width,
        height,
        stored.size,
        &stored.format,
    )
    .await?;
    if let Some((old_path, _)) = existing
        && old_path != image_path_string
    {
        remove_unreferenced_image_paths(state, &[old_path]).await;
    }
    Ok(())
}

pub async fn delete_image_rows(
    state: &ImageStore,
    owner_type: &'static str,
    owner_id: i64,
    image_type: &str,
    index: Option<i32>,
) -> AppResult<()> {
    if owner_type == "Person" {
        if image_type.eq_ignore_ascii_case("Primary") && index.unwrap_or(0) == 0 {
            if let Some(old_path) =
                emby_db::repo::people::clear_local_image_by_id(&state.db, owner_id).await?
            {
                remove_unreferenced_image_paths(state, &[old_path]).await;
            }
            state.media_cache.invalidate_media_read_cache().await;
        }
        return Ok(());
    }
    let image_type = canonical_image_type(image_type);
    let (owner_type, owner_id) = image_storage_owner(state, owner_type, owner_id).await?;
    let paths = emby_db::repo::images::delete_owner_images(
        &state.db,
        owner_type,
        owner_id,
        &image_type,
        index,
    )
    .await?;
    remove_unreferenced_image_paths(state, &paths).await;
    state.media_cache.invalidate_media_read_cache().await;
    Ok(())
}

/// Removes cached artwork only after every database owner has released the
/// path. Emby imports are content-addressed, so one file can be referenced by
/// several entities and by a canonical person record at the same time.
pub async fn remove_unreferenced_image_paths(state: &ImageStore, paths: &[String]) {
    if let Err(error) =
        crate::artwork::remove_unreferenced_image_paths(&state.db, &state.cache_dir, paths).await
    {
        tracing::warn!(%error, "Cannot identify unreferenced cached artwork");
    }
}

async fn image_storage_owner(
    state: &ImageStore,
    owner_type: &'static str,
    owner_id: i64,
) -> AppResult<(&'static str, i64)> {
    if owner_type != "Item" {
        return Ok((owner_type, owner_id));
    }
    let entity_id = emby_db::repo::items::entity_id_for_version(&state.db, owner_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Item {owner_id} not found")))?;
    Ok(("Entity", entity_id))
}

pub fn format_from_content_type(content_type: &str) -> Option<&'static str> {
    let content_type = content_type.to_ascii_lowercase();
    if content_type.contains("png") {
        Some("png")
    } else if content_type.contains("webp") {
        Some("webp")
    } else if content_type.contains("gif") {
        Some("gif")
    } else if content_type.contains("bmp") {
        Some("bmp")
    } else if content_type.contains("jpeg") || content_type.contains("jpg") {
        Some("jpg")
    } else {
        None
    }
}

pub fn infer_image_format(body: &[u8]) -> &'static str {
    if body.starts_with(&[0x89, b'P', b'N', b'G']) {
        "png"
    } else if body.starts_with(b"RIFF") && body.get(8..12) == Some(b"WEBP") {
        "webp"
    } else if body.starts_with(b"GIF8") {
        "gif"
    } else if body.starts_with(b"BM") {
        "bmp"
    } else {
        "jpg"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_known_image_type_accepts_standard_emby_types_and_rejects_unknown() {
        for (raw, expected) in [
            ("primary", "Primary"),
            ("ART", "Art"),
            ("Backdrop", "Backdrop"),
            ("banner", "Banner"),
            ("LOGO", "Logo"),
            ("Thumb", "Thumb"),
            ("disc", "Disc"),
            ("box", "Box"),
            ("boxrear", "BoxRear"),
            ("Menu", "Menu"),
            ("chapter", "Chapter"),
            ("SCREENSHOT", "Screenshot"),
            (" profile ", "Profile"),
        ] {
            assert_eq!(parse_known_image_type(raw), Some(expected));
            assert_eq!(canonical_image_type(raw), expected);
        }
        for unknown in ["", " ", "Poster", "Fanart", "Primary/0", "../etc"] {
            assert_eq!(parse_known_image_type(unknown), None);
        }
    }

    #[tokio::test]
    async fn tag_image_bytes_async_matches_sync_hash_and_store_changed_image_reuses_tag() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingContext {
            store: ImageStore,
            validations: AtomicUsize,
        }

        impl ImageStoreContext for CountingContext {
            fn store(&self) -> ImageStore {
                self.store.clone()
            }

            async fn validate_image(&self, body: Bytes) -> AppResult<ImageDimensions> {
                self.validations.fetch_add(1, Ordering::SeqCst);
                let (width, height) = read_image_dimensions_with_limits(&body)
                    .map_err(|_| AppError::ValidationError("Invalid image".into()))?;
                Ok((i32::try_from(width).ok(), i32::try_from(height).ok()))
            }
        }

        let small = Bytes::from_static(b"small-image-bytes");
        assert_eq!(
            tag_image_bytes_async(small.clone()).await.unwrap().tag(),
            emby_metadata::images::image_content_tag(&small)
        );
        let large = Bytes::from(vec![
            0x5a_u8;
            emby_metadata::images::IMAGE_HASH_OFFLOAD_THRESHOLD_BYTES
                + 1024
        ]);
        assert_eq!(
            tag_image_bytes_async(large.clone()).await.unwrap().tag(),
            emby_metadata::images::image_content_tag(&large)
        );

        let factory = crate::runtime::tests::test_state();
        let ctx = CountingContext {
            store: factory.image_store(),
            validations: AtomicUsize::new(0),
        };
        let cache = tempfile::tempdir().unwrap();

        let make_padded_png = |fill: u8| -> Bytes {
            let mut png = Vec::new();
            image::RgbaImage::new(4, 6)
                .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
                .unwrap();
            png.resize(
                emby_metadata::images::IMAGE_HASH_OFFLOAD_THRESHOLD_BYTES + 512,
                fill,
            );
            Bytes::from(png)
        };

        // 1. Initial upload stores blob and validates once.
        let v1 = make_padded_png(0x11);
        let StoredImage::Updated(blob1, dims1) =
            store_changed_image(&ctx, cache.path(), None, &v1, Some("image/png"))
                .await
                .unwrap()
        else {
            panic!("initial upload must store blob");
        };
        assert_eq!(dims1, (Some(4), Some(6)));
        assert_eq!(blob1.tag, emby_metadata::images::image_content_tag(&v1));
        assert_eq!(ctx.validations.load(Ordering::SeqCst), 1);

        let existing = (blob1.path.to_string_lossy().into_owned(), blob1.tag.clone());

        // 2. Identical content returns Unchanged without re-validating.
        assert!(matches!(
            store_changed_image(&ctx, cache.path(), Some(&existing), &v1, Some("image/png"))
                .await
                .unwrap(),
            StoredImage::Unchanged
        ));
        assert_eq!(ctx.validations.load(Ordering::SeqCst), 1);

        // 3. Changed content with identical byte length computes tag once and publishes new blob.
        let v2 = make_padded_png(0x22);
        assert_eq!(v1.len(), v2.len());
        let StoredImage::Updated(blob2, dims2) =
            store_changed_image(&ctx, cache.path(), Some(&existing), &v2, Some("image/png"))
                .await
                .unwrap()
        else {
            panic!("changed upload must publish new blob");
        };
        assert_eq!(dims2, (Some(4), Some(6)));
        assert_eq!(blob2.tag, emby_metadata::images::image_content_tag(&v2));
        assert_ne!(blob1.tag, blob2.tag);
        assert_eq!(tokio::fs::read(&blob2.path).await.unwrap(), v2.as_ref());
        assert_eq!(ctx.validations.load(Ordering::SeqCst), 2);
    }
}
