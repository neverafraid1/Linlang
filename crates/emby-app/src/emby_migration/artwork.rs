use super::*;
use crate::image_store::save_imported_image_bytes;

pub(super) async fn import_artwork(
    state: &MigrationService,
    source: &SourceEmby,
    source_item: &Value,
    owner_type: &'static str,
    (owner_id, lock_after_import): (i64, bool),
    imported_images: &Arc<ImportedImageCache>,
    mut cancel_rx: ImportCancellation,
) -> AppResult<()> {
    let source_id = string_field(source_item, "Id")
        .ok_or_else(|| AppError::ValidationError("Source item has no Id".into()))?;
    let mut first_error = None;
    for (image_type, index) in image_descriptors(source_item) {
        if is_cancelled(&cancel_rx) {
            break;
        }
        let key = (owner_type.to_owned(), owner_id, image_type.clone(), index);
        let image_lock = imported_images.locks.lock_for(key.clone());
        let _image_guard = image_lock.lock().await;
        let cached = imported_images.completed.lock().await.get(&key).copied();
        // A cancelled download is disposable. Once the blob write starts,
        // finish publishing its database reference before releasing this key.
        let result = if let Some(saved) = cached {
            Ok(saved)
        } else {
            let download = source.image("Items", &source_id, &image_type, index);
            let Some(image) = until_cancelled(&mut cancel_rx, download).await else {
                break;
            };
            let result = match image {
                Ok(Some(image)) => save_imported_image_bytes(
                    &state.images,
                    owner_type,
                    owner_id,
                    &image_type,
                    Some(index),
                    image.bytes,
                    image.content_type.as_deref(),
                )
                .await
                .map(|()| true),
                Ok(None) => Ok(false),
                Err(error) => Err(error),
            };
            if let Ok(saved) = result {
                imported_images.completed.lock().await.insert(key, saved);
            }
            result
        };
        match result {
            Ok(false) if lock_after_import => {
                first_error.get_or_insert_with(|| {
                    AppError::BadGateway(format!(
                        "源 Emby 缺少已声明的图片 {image_type} #{index}，未锁定图片"
                    ))
                });
            }
            Err(error) => {
                first_error.get_or_insert(error);
            }
            _ => {}
        }
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    if lock_after_import && !is_cancelled(&cancel_rx) {
        emby_db::repo::images::lock_imported_images(&state.db, owner_id).await?;
    }
    Ok(())
}

pub fn image_descriptors(item: &Value) -> Vec<(String, i32)> {
    let mut descriptors = Vec::new();
    if let Some(tags) = item.get("ImageTags").and_then(Value::as_object) {
        descriptors.extend(
            tags.iter()
                .filter(|(_, tag)| tag.as_str().is_some_and(|value| !value.is_empty()))
                .map(|(image_type, _)| (image_type.clone(), 0)),
        );
    }
    if let Some(backdrops) = item.get("BackdropImageTags").and_then(Value::as_array) {
        for (index, tag) in backdrops.iter().enumerate() {
            if tag.as_str().is_some_and(|value| !value.is_empty())
                && let Ok(index) = i32::try_from(index)
            {
                descriptors.push(("Backdrop".into(), index));
            }
        }
    }
    if let Some(chapters) = item.get("Chapters").and_then(Value::as_array) {
        for (index, chapter) in chapters.iter().enumerate() {
            if chapter
                .get("ImageTag")
                .and_then(Value::as_str)
                .is_some_and(|value| !value.is_empty())
                && let Ok(index) = i32::try_from(index)
            {
                descriptors.push(("Chapter".into(), index));
            }
        }
    }
    descriptors.sort();
    descriptors.dedup();
    descriptors
}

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
