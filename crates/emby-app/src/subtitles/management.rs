use super::*;
use crate::resource_ids::parse_media_id;
use emby_catalog::access::require_item_media_source_access;
use serde_json::json;
use tokio::io::AsyncWriteExt;
fn managed_subtitle_format(ext: &str) -> bool {
    matches!(
        ext,
        "srt" | "vtt" | "webvtt" | "ass" | "ssa" | "sub" | "smi" | "sami" | "ttml"
    )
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
    if !managed_subtitle_format(extension) {
        return Err(AppError::ValidationError(
            "Unsupported subtitle format".into(),
        ));
    }
    if subtitle.data.is_empty() {
        return Err(AppError::ValidationError("Subtitle Data is empty".into()));
    }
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
    let item_id = selected.id;
    let owner = state.clone();
    state
        .jobs
        .run_owned(async move {
            let state = &owner;
            let dir = state
                .config
                .data_dir
                .join("subtitles")
                .join(item_id.to_string());
            let (path, mut cleanup) = write_managed_subtitle(&dir, &subtitle).await?;
            // Allocate the index inside the same row lock as probes and scanner edits.
            let index = emby_db::repo::items::edit_media_streams(
                &state.db,
                &selected,
                |streams| -> AppResult<_> {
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
            emby_db::repo::items::edit_media_streams(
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
                    streams.remove(position);
                    Ok(())
                },
            )
            .await?;
            state.media_cache.invalidate_media_read_cache().await;
            if emby_db::repo::items::has_stream_path(&state.db, path).await? {
                return Ok(());
            }
            match tokio::fs::remove_file(&delete_path).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    tracing::warn!(
                        path = %delete_path.display(),
                        %error,
                        "Failed to remove deleted external subtitle file from disk"
                    );
                }
            }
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
