use super::*;
use crate::resource_ids::parse_media_id;
use emby_catalog::access::require_item_media_source_access;
use serde_json::json;
use tokio::io::AsyncWriteExt;

pub const MAX_MANAGED_SUBTITLE_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_MANAGED_SUBTITLES_PER_ITEM: usize = 32;
pub const MAX_MANAGED_SUBTITLE_TOTAL_BYTES_PER_ITEM: u64 = 64 * 1024 * 1024;

fn managed_subtitle_format(ext: &str) -> bool {
    matches!(
        ext,
        "srt" | "vtt" | "webvtt" | "ass" | "ssa" | "sub" | "smi" | "sami" | "ttml"
    )
}

fn has_blocked_binary_magic(data: &[u8]) -> bool {
    const MAGICS: [&[u8]; 8] = [
        b"\x7fELF",
        b"MZ",
        b"PK\x03\x04",
        b"\x89PNG\r\n\x1a\n",
        b"\xff\xd8\xff",
        b"%PDF-",
        b"\x1f\x8b",
        b"\x00asm",
    ];
    MAGICS.iter().any(|magic| data.starts_with(magic))
}

fn looks_like_html_document(data: &[u8]) -> bool {
    let body = data.strip_prefix(b"\xef\xbb\xbf").unwrap_or(data);
    let trimmed = body.trim_ascii_start();
    let head = &trimmed[..trimmed.len().min(15)];
    let lower: Vec<u8> = head.iter().map(u8::to_ascii_lowercase).collect();
    lower.starts_with(b"<!doctype html") || lower.starts_with(b"<html")
}

/// Validate managed subtitle format, size, and payload content before writing
/// to shared server storage.
pub fn validate_managed_subtitle_content(format: &str, data: &[u8]) -> AppResult<()> {
    if !managed_subtitle_format(format) {
        return Err(AppError::ValidationError(
            "Unsupported subtitle format".into(),
        ));
    }
    if data.is_empty() {
        return Err(AppError::ValidationError("Subtitle Data is empty".into()));
    }
    if data.len() > MAX_MANAGED_SUBTITLE_BYTES {
        return Err(AppError::ValidationError(
            "Subtitle Data exceeds maximum allowed size".into(),
        ));
    }
    if has_blocked_binary_magic(data) {
        return Err(AppError::ValidationError(
            "Subtitle Data contains invalid binary content".into(),
        ));
    }
    if format != "sub" {
        let is_utf16 = data.starts_with(b"\xff\xfe") || data.starts_with(b"\xfe\xff");
        if !is_utf16 && data.contains(&0) {
            return Err(AppError::ValidationError(
                "Text subtitle Data must not contain NUL bytes".into(),
            ));
        }
        if !is_utf16 && data.iter().all(u8::is_ascii_whitespace) {
            return Err(AppError::ValidationError("Subtitle Data is empty".into()));
        }
        if looks_like_html_document(data) {
            return Err(AppError::ValidationError(
                "Subtitle Data appears to be an HTML document".into(),
            ));
        }
    }
    Ok(())
}

async fn managed_subtitle_dir_bytes(dir: &std::path::Path) -> AppResult<u64> {
    let mut entries = match tokio::fs::read_dir(dir).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(AppError::IoError(error)),
    };
    let mut total: u64 = 0;
    while let Some(entry) = entries.next_entry().await? {
        let meta = match tokio::fs::symlink_metadata(entry.path()).await {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(AppError::IoError(error)),
        };
        if meta.is_file() {
            total = total.saturating_add(meta.len());
        }
    }
    Ok(total)
}

#[derive(Clone)]
pub struct ManagedSubtitle {
    pub data: bytes::Bytes,
    pub display_title: String,
    pub format: String,
    pub language: String,
    pub is_forced: bool,
    pub is_hearing_impaired: bool,
}

/// Give each save an exclusive storage identity independent of its display title.
pub async fn write_managed_subtitle(
    dir: &std::path::Path,
    subtitle: &ManagedSubtitle,
) -> AppResult<(std::path::PathBuf, TempFileGuard)> {
    let extension = &subtitle.format;
    validate_managed_subtitle_content(extension, &subtitle.data)?;
    tokio::fs::create_dir_all(dir).await?;
    let path = dir.join(format!("{}.{extension}", Uuid::new_v4().simple()));
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .await?;
    let cleanup = TempFileGuard::new(path.clone());
    file.write_all(&subtitle.data).await?;
    file.flush().await?;
    Ok((path, cleanup))
}

pub async fn save_managed_subtitle(
    state: &SubtitleState,
    selected: emby_db::models::MediaItemRow,
    mut subtitle: ManagedSubtitle,
) -> AppResult<(std::path::PathBuf, i32)> {
    if !selected.is_playable() {
        return Err(AppError::ValidationError(
            "Item does not support subtitles".into(),
        ));
    }
    subtitle.format = subtitle
        .format
        .trim()
        .trim_start_matches('.')
        .to_ascii_lowercase();
    validate_managed_subtitle_content(&subtitle.format, &subtitle.data)?;
    let item_id = selected.id;
    let owner = state.clone();
    state
        .jobs
        .run_owned(async move {
            let state = &owner;
            let _item_guard = state
                .media_extraction_lock(format!("managed-subtitles:{item_id}"))
                .lock_owned()
                .await;
            let dir = state
                .config
                .data_dir
                .join("subtitles")
                .join(item_id.to_string());
            let existing_bytes = managed_subtitle_dir_bytes(&dir).await?;
            if existing_bytes.saturating_add(subtitle.data.len() as u64)
                > MAX_MANAGED_SUBTITLE_TOTAL_BYTES_PER_ITEM
            {
                return Err(AppError::ValidationError(
                    "Item managed subtitle storage quota exceeded".into(),
                ));
            }
            let (path, mut cleanup) = write_managed_subtitle(&dir, &subtitle).await?;
            // Allocate the index inside the same row lock as probes and scanner edits.
            let index = emby_db::repo::items::edit_media_streams(
                &state.db,
                &selected,
                |streams| -> AppResult<_> {
                    let managed_count = streams
                        .iter()
                        .filter(|stream| {
                            stream.get("LinlangManaged").and_then(Value::as_bool) == Some(true)
                        })
                        .count();
                    if managed_count >= MAX_MANAGED_SUBTITLES_PER_ITEM {
                        return Err(AppError::ValidationError(
                            "Maximum managed subtitles per item reached".into(),
                        ));
                    }
                    let index = streams
                        .iter()
                        .filter_map(|stream| stream.get("Index").and_then(Value::as_i64))
                        .max()
                        .unwrap_or(-1)
                        .checked_add(1)
                        .and_then(|n| i32::try_from(n).ok())
                        .ok_or_else(|| {
                            AppError::InternalError("No available subtitle stream index".into())
                        })?;
                    streams.push(json!({
                        "Index": index,
                        "Type": "Subtitle",
                        "Codec": subtitle.format,
                        "DisplayTitle": subtitle.display_title,
                        "Path": path.to_string_lossy(),
                        "IsExternal": true,
                        "LinlangManaged": true,
                        "IsForced": subtitle.is_forced,
                        "IsHearingImpaired": subtitle.is_hearing_impaired,
                        "IsTextSubtitleStream": true,
                        "Language": subtitle.language,
                    }));
                    Ok(index)
                },
            )
            .await?;
            cleanup.disarm();
            state.media_cache.invalidate_media_read_cache().await;
            Ok((path, index))
        })
        .await
}

/// Pre-delete watcher suppression guard that rolls back the suppression entry
/// if the unlink fails with a non-NotFound OS error.
struct PendingSubtitleDelete<'a> {
    indexing: &'a crate::runtime::IndexingState,
    library_id: i64,
    path: Option<PathBuf>,
}

impl<'a> PendingSubtitleDelete<'a> {
    fn register(
        indexing: &'a crate::runtime::IndexingState,
        library_id: i64,
        path: PathBuf,
    ) -> Self {
        indexing.mark_recently_deleted_path(library_id, &path);
        Self {
            indexing,
            library_id,
            path: Some(path),
        }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for PendingSubtitleDelete<'_> {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            self.indexing
                .unmark_recently_deleted_path(self.library_id, &path);
        }
    }
}

pub async fn delete_subtitle_stream(
    state: &SubtitleState,
    user_id: Uuid,
    id: &str,
    media_source_id: Option<&str>,
    index: i32,
) -> AppResult<()> {
    let item_id =
        parse_media_id(id).ok_or_else(|| AppError::ValidationError("Invalid item ID".into()))?;
    let selected =
        require_item_media_source_access(state.catalog_access(), user_id, item_id, media_source_id)
            .await?;
    let (_, delete_path) = selected
        .media_streams
        .as_array()
        .and_then(|streams| external_subtitle_path(streams, index))
        .ok_or_else(|| AppError::MissingParameter("path".into()))?;
    let owner = state.clone();
    state
        .jobs
        .run_owned(async move {
            let state = &owner;
            let path = delete_path
                .to_str()
                .ok_or_else(|| AppError::ValidationError("Invalid subtitle path".into()))?;
            let _path_guard = state
                .media_extraction_lock(format!("subtitle-path:{path}"))
                .lock_owned()
                .await;
            // Authorize parent canonical containment BEFORE mutating the
            // database or touching disk.
            let prepared = state
                .delivery
                .authorize_subtitle_delete(selected.library_id, selected.id, &delete_path)
                .await?;
            let removed_stream = emby_db::repo::items::edit_media_streams(
                &state.db,
                &selected,
                |streams| -> AppResult<_> {
                    let (position, path) = external_subtitle_path(streams, index)
                        .ok_or_else(|| AppError::MissingParameter("path".into()))?;
                    if path != delete_path {
                        return Err(AppError::Conflict(
                            "Subtitle changed during deletion".into(),
                        ));
                    }
                    Ok(streams.remove(position))
                },
            )
            .await?;
            if emby_db::repo::items::has_stream_path(&state.db, path).await? {
                state.media_cache.invalidate_media_read_cache().await;
                return Ok(());
            }
            if let Some(prepared_path) = prepared {
                // Register watcher suppression BEFORE unlink and roll it back
                // automatically via Drop if unlink fails.
                let mut suppression = PendingSubtitleDelete::register(
                    &state.indexing,
                    selected.library_id,
                    prepared_path.clone(),
                );
                match tokio::fs::remove_file(&prepared_path).await {
                    Ok(()) => {
                        suppression.disarm();
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        suppression.disarm();
                    }
                    Err(error) => {
                        drop(suppression);
                        // Restore the stream record so DB and disk do not drift
                        // on EACCES / EROFS / EIO unlink failures.
                        let _ = emby_db::repo::items::edit_media_streams(
                            &state.db,
                            &selected,
                            |streams| -> AppResult<_> {
                                if !streams.iter().any(|s| {
                                    s.get("Index").and_then(Value::as_i64) == Some(i64::from(index))
                                }) {
                                    streams.push(removed_stream.clone());
                                }
                                Ok(())
                            },
                        )
                        .await;
                        state.media_cache.invalidate_media_read_cache().await;
                        tracing::warn!(
                            path = %prepared_path.display(),
                            %error,
                            "Failed to remove deleted external subtitle file from disk"
                        );
                        return Err(AppError::IoError(error));
                    }
                }
            }
            state.media_cache.invalidate_media_read_cache().await;
            Ok(())
        })
        .await
}

pub fn external_subtitle_path(
    streams: &[Value],
    index: i32,
) -> Option<(usize, std::path::PathBuf)> {
    streams.iter().enumerate().find_map(|(position, stream)| {
        let stream_index = stream.get("Index").and_then(Value::as_i64)?;
        let stream_type = stream.get("Type").and_then(Value::as_str)?;
        // Legacy external streams may omit IsExternal. An explicit internal
        // track must never authorize deletion of its container.
        if stream_index != i64::from(index)
            || !stream_type.eq_ignore_ascii_case("Subtitle")
            || !matches!(stream.get("IsExternal"), None | Some(Value::Bool(true)))
        {
            return None;
        }
        let path = std::path::Path::new(stream.get("Path")?.as_str()?);
        let ext = path.extension()?.to_str()?.to_ascii_lowercase();
        (emby_scanner::formats::is_subtitle_file(path) || managed_subtitle_format(&ext))
            .then(|| (position, path.to_owned()))
    })
}
