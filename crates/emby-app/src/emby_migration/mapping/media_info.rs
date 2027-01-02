use super::*;

pub(super) fn extract_sanitized_chapters(source_item: &mut Value) -> AppResult<Option<Value>> {
    let Some(mut chapters) = source_item
        .as_object_mut()
        .and_then(|object| object.get_mut("Chapters"))
        .filter(|value| value.is_array())
        .map(Value::take)
    else {
        return Ok(None);
    };
    // An Emby ImagePath points into the source server's private cache.
    // Chapter artwork is copied through the image API below, so never
    // persist that inaccessible filesystem path in Linlang.
    if let Some(chapters) = chapters.as_array_mut() {
        emby_core::media_info::normalize_chapter_ticks(chapters)
            .map_err(|error| AppError::ValidationError(error.into()))?;
        for chapter in chapters {
            if let Some(chapter) = chapter.as_object_mut() {
                chapter.remove("ImagePath");
            }
        }
    }
    Ok(Some(chapters))
}

pub(super) struct PreparedMediaInfo {
    pub(super) sources: Value,
    pub(super) streams: Value,
    pub(super) video_codec: Option<String>,
    pub(super) audio_codec: Option<String>,
    pub(super) width: Option<i32>,
    pub(super) height: Option<i32>,
    pub(super) average_frame_rate: Option<f32>,
    pub(super) container: Option<String>,
    pub(super) size: Option<i64>,
    pub(super) run_time_ticks: Option<i64>,
}

pub(super) fn prepare_media_info(
    source_item: &mut Value,
    target_id: Option<i64>,
    mappings: &[PathMapping],
) -> Option<PreparedMediaInfo> {
    let mut media_sources = match take_field(source_item, "MediaSources") {
        Some(Value::Array(sources)) => sources,
        _ => Vec::new(),
    };
    // GroupItems=false returns one item per file. Some servers also include
    // other versions in MediaSources. Never turn those into aliases of this file.
    if media_sources.len() > 1 {
        let id = string_field(source_item, "Id");
        let path = string_field(source_item, "Path");
        // A STRM source can name the wrapper or its resolved URL. Only a
        // unique wrapper match identifies the file when ItemId is absent.
        let strm = path
            .as_deref()
            .is_some_and(|file| emby_scanner::formats::is_strm_file(Path::new(file)));
        let unique_wrapper = strm
            && media_sources
                .iter()
                .filter(|source| string_field(source, "Path") == path)
                .count()
                == 1;
        media_sources.retain(|source| {
            if let (Some(id), Some(owner)) = (&id, string_field(source, "ItemId")) {
                return *id == owner;
            }
            if strm {
                return !unique_wrapper || string_field(source, "Path") == path;
            }
            match (&path, string_field(source, "Path")) {
                (Some(file), Some(source)) => *file == source,
                _ => true,
            }
        });
    }
    if imported_media_info_is_incomplete(source_item, &media_sources) {
        return None;
    }
    for (index, media_source) in media_sources.iter_mut().enumerate() {
        let Some(object) = media_source.as_object_mut() else {
            continue;
        };
        if let Some(path) = object.get("Path").and_then(Value::as_str) {
            object.insert("Path".into(), json!(remap_path(path, mappings)));
        }
        if let Some(target_id) = target_id {
            object.insert(
                "Id".into(),
                json!(if index == 0 {
                    format!("mediasource_{target_id}")
                } else {
                    format!("mediasource_{target_id}_{index}")
                }),
            );
            object.insert("ItemId".into(), json!(target_id.to_string()));
        }
        object.remove("DirectStreamUrl");
        object.remove("TranscodingUrl");
        if let Some(streams) = object.get_mut("MediaStreams") {
            remap_media_stream_paths(streams, mappings);
        }
    }
    let top_level_streams = source_item
        .as_object_mut()
        .and_then(|object| object.get_mut("MediaStreams"))
        .filter(|value| value.is_array() && streams_have_audio_or_video(value))
        .map(Value::take);
    // Nested streams were already remapped with their source. Only raw
    // top-level streams still need path translation.
    let streams = if let Some(mut streams) = top_level_streams {
        remap_media_stream_paths(&mut streams, mappings);
        streams
    } else {
        media_sources
            .iter()
            .filter_map(|source| source.get("MediaStreams"))
            .find(|streams| streams_have_audio_or_video(streams))
            .cloned()?
    };
    let sources = Value::Array(media_sources);
    let video_stream = streams.as_array().and_then(|streams| {
        streams.iter().find(|stream| {
            string_field(stream, "Type").is_some_and(|value| value.eq_ignore_ascii_case("Video"))
        })
    });
    let audio_stream = streams.as_array().and_then(|streams| {
        streams.iter().find(|stream| {
            string_field(stream, "Type").is_some_and(|value| value.eq_ignore_ascii_case("Audio"))
        })
    });
    let first_source = sources.as_array().and_then(|values| values.first());
    Some(PreparedMediaInfo {
        video_codec: video_stream
            .and_then(|value| value.get("Codec"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        audio_codec: audio_stream
            .and_then(|value| value.get("Codec"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        width: video_stream
            .and_then(|value| i32_field(value, "Width"))
            .or_else(|| i32_field(source_item, "Width")),
        height: video_stream
            .and_then(|value| i32_field(value, "Height"))
            .or_else(|| i32_field(source_item, "Height")),
        average_frame_rate: video_stream.and_then(|value| f32_field(value, "AverageFrameRate")),
        container: first_source
            .and_then(|value| value.get("Container"))
            .and_then(Value::as_str)
            .or_else(|| source_item.get("Container").and_then(Value::as_str))
            .map(str::to_owned),
        size: first_source
            .and_then(|value| i64_field(value, "Size"))
            .or_else(|| i64_field(source_item, "Size")),
        run_time_ticks: first_source
            .and_then(|value| i64_field(value, "RunTimeTicks"))
            .filter(|ticks| *ticks > 0)
            .or_else(|| i64_field(source_item, "RunTimeTicks").filter(|ticks| *ticks > 0)),
        sources,
        streams,
    })
}

pub(super) async fn fill_file_fields(
    row: &mut items::MediaItemInsert,
    source: &mut Value,
    path: &str,
    mappings: &[PathMapping],
    root: &Path,
) -> AppResult<()> {
    let file = Path::new(path);
    let media = media_info_for_insert(source, file, mappings);
    row.strm_target = resolve_strm_target_if_applicable(root, file).await?;
    row.chapters = extract_sanitized_chapters(source)?.unwrap_or_else(|| json!([]));
    row.path = Some(path.to_owned());
    row.run_time_ticks = media.run_time_ticks;
    row.video_codec = media.video_codec;
    row.audio_codec = media.audio_codec;
    row.width = media.width;
    row.height = media.height;
    row.average_frame_rate = media.average_frame_rate;
    row.container = media.container;
    row.size = media.size;
    row.media_sources = media.sources;
    row.media_streams = media.streams;
    Ok(())
}

pub(super) fn media_info_for_insert(
    source_item: &mut Value,
    target_path: &Path,
    mappings: &[PathMapping],
) -> PreparedMediaInfo {
    let is_strm = emby_scanner::formats::is_strm_file(target_path);
    if let Some(mut info) = prepare_media_info(source_item, None, mappings) {
        if is_strm && info.container.is_none() {
            info.container = Some("strm".into());
        }
        return info;
    }

    // Only new items need placeholder media info when the source is incomplete.
    let container = if is_strm {
        Some("strm".into())
    } else {
        source_item
            .get("Container")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| {
                target_path
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(str::to_ascii_lowercase)
            })
    };
    PreparedMediaInfo {
        sources: json!([]),
        streams: json!([]),
        video_codec: None,
        audio_codec: None,
        width: i32_field(source_item, "Width"),
        height: i32_field(source_item, "Height"),
        average_frame_rate: None,
        container,
        size: if is_strm {
            Some(0)
        } else {
            i64_field(source_item, "Size")
        },
        run_time_ticks: i64_field(source_item, "RunTimeTicks"),
    }
}

pub(in crate::emby_migration) async fn resolve_strm_target_if_applicable(
    root: &Path,
    target_path: &Path,
) -> AppResult<Option<String>> {
    if !emby_scanner::formats::is_strm_file(target_path) {
        return Ok(None);
    }
    let path = target_path.to_owned();
    let bytes = mount_probe(root, move || {
        if !real_directory(path.parent().ok_or(std::io::ErrorKind::InvalidInput)?)? {
            return Err(std::io::ErrorKind::InvalidInput.into());
        }
        read_regular_file(&path, emby_media::strm::MAX_STRM_FILE_BYTES)
    })
    .await?;
    let content = String::from_utf8(bytes)
        .map_err(|_| AppError::ValidationError("Invalid STRM encoding".into()))?;
    let target = emby_media::strm::resolve_strm_target(target_path, &content)
        .ok_or_else(|| AppError::ValidationError("Invalid STRM target".into()))?;
    Ok(Some(match target {
        emby_media::strm::MediaSource::Local { path } => path.to_string_lossy().into_owned(),
        emby_media::strm::MediaSource::Remote { url } => url,
    }))
}

impl From<PreparedMediaInfo> for emby_core::media_info::ProbedMediaFields {
    fn from(info: PreparedMediaInfo) -> Self {
        Self {
            media_sources: info.sources,
            media_streams: info.streams,
            video_codec: info.video_codec,
            audio_codec: info.audio_codec,
            width: info.width,
            height: info.height,
            frame_rate: info.average_frame_rate,
            container: info.container,
            size: info.size,
            run_time_ticks: info.run_time_ticks,
            bitrate: None,
            has_av_stream: true,
        }
    }
}

/// Emby can return a structurally non-empty `MediaSources` array before it has
/// probed the file. Persisting that placeholder prevents a later scan from
/// distinguishing it from real media information.
pub fn imported_media_info_is_incomplete(source_item: &Value, media_sources: &[Value]) -> bool {
    let maximum = |key: &str| {
        media_sources
            .iter()
            .filter_map(|source| i64_field(source, key))
            .chain(i64_field(source_item, key))
            .max()
            .unwrap_or(0)
    };
    let has_audio_or_video = media_sources
        .iter()
        .filter_map(|source| source.get("MediaStreams"))
        .chain(source_item.get("MediaStreams"))
        .any(streams_have_audio_or_video);
    maximum("Size") <= 0 || maximum("Bitrate") <= 0 || !has_audio_or_video
}

pub fn streams_have_audio_or_video(streams: &Value) -> bool {
    streams.as_array().into_iter().flatten().any(|stream| {
        string_field(stream, "Type")
            .is_some_and(|kind| matches!(kind.to_ascii_lowercase().as_str(), "video" | "audio"))
    })
}

pub fn remap_media_stream_paths(streams: &mut Value, mappings: &[PathMapping]) {
    for stream in streams.as_array_mut().into_iter().flatten() {
        let Some(stream) = stream.as_object_mut() else {
            continue;
        };
        if let Some(path) = stream.get("Path").and_then(Value::as_str) {
            stream.insert("Path".into(), json!(remap_path(path, mappings)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn invalid_strm_wrappers_fail_the_file_read() -> AppResult<()> {
        let root = tempfile::tempdir()?;
        let file = root.path().join("movie.strm");
        for invalid in [b"  ".as_slice(), &[0xff]] {
            tokio::fs::write(&file, invalid).await?;
            assert!(matches!(
                resolve_strm_target_if_applicable(root.path(), &file).await,
                Err(AppError::ValidationError(_))
            ));
        }
        Ok(())
    }

    #[test]
    fn chapter_offsets_roundtrip_through_the_existing_dto() -> Result<(), Box<dyn std::error::Error>>
    {
        let source = |ticks: Value| {
            json!({"Chapters":[
                {"StartPositionTicks":0}, {"StartPositionTicks":ticks}
            ]})
        };
        let chapters = extract_sanitized_chapters(&mut source(json!("9000000000")))?
            .ok_or("missing fixture value")?;
        let decoded: Vec<emby_dto::media_source::ChapterInfo> = serde_json::from_value(chapters)?;
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[1].start_position_ticks, 9_000_000_000);
        for bad in [
            json!(""),
            json!("-1"),
            json!("1.5"),
            json!("1e3"),
            json!("9223372036854775808"),
            json!(null),
        ] {
            assert!(extract_sanitized_chapters(&mut source(bad)).is_err());
        }
        Ok(())
    }

    #[test]
    fn ungrouped_import_keeps_only_the_current_files_streams()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut row = json!({"Id":"8", "Path":"/movies/UHD.mkv", "RunTimeTicks":72_000_000_000_i64, "MediaSources":[
            {"ItemId":"7","Path":"/movies/HD.mkv","Size":10,"Bitrate":10,
             "MediaStreams":[{"Type":"Video","Codec":"h264"}]},
            {"ItemId":"8","Path":"/movies/UHD.mkv","Size":20,"Bitrate":20,"RunTimeTicks":0,
             "MediaStreams":[{"Type":"Video","Codec":"hevc"}]}
        ]});
        let info = prepare_media_info(&mut row, Some(42), &[]).ok_or("missing fixture value")?;
        assert_eq!(
            info.sources
                .as_array()
                .ok_or("missing fixture value")?
                .len(),
            1
        );
        assert_eq!(info.sources[0]["ItemId"], "42");
        assert_eq!(info.video_codec.as_deref(), Some("hevc"));
        assert_eq!(info.size, Some(20));
        assert_eq!(info.run_time_ticks, Some(72_000_000_000));
        Ok(())
    }

    #[test]
    fn strm_import_uses_the_unique_wrapper_path_without_item_ids()
    -> Result<(), Box<dyn std::error::Error>> {
        let item = json!({"Id":"8", "Path":"/movies/UHD.strm", "MediaSources":[
            {"Path":"/movies/HD.strm","Size":10,"Bitrate":10,
             "MediaStreams":[{"Type":"Video","Codec":"h264"}]},
            {"Path":"/movies/UHD.strm","Size":20,"Bitrate":20,
             "MediaStreams":[{"Type":"Video","Codec":"hevc"}]}
        ]});
        for target in [None, Some(42)] {
            let info = prepare_media_info(&mut item.clone(), target, &[])
                .ok_or("missing fixture value")?;
            assert_eq!(
                info.sources
                    .as_array()
                    .ok_or("missing fixture value")?
                    .len(),
                1
            );
            assert_eq!(info.sources[0]["Path"], "/movies/UHD.strm");
            assert_eq!(info.size, Some(20));
            assert_eq!(info.video_codec.as_deref(), Some("hevc"));
        }
        Ok(())
    }

    #[test]
    fn strm_import_keeps_a_single_resolved_url() -> Result<(), Box<dyn std::error::Error>> {
        let url = "https://cdn.example.invalid/movie.mkv";
        let mut item = json!({"Id":"8", "Path":"/movies/Movie.strm", "MediaSources":[{
            "Path":url,"Size":10,"Bitrate":10,"MediaStreams":[{"Type":"Video","Codec":"h264"}]
        }]});
        let info = prepare_media_info(&mut item, Some(42), &[]).ok_or("missing fixture value")?;
        assert_eq!(info.sources[0]["Path"], url);
        assert_eq!(info.sources[0]["ItemId"], "42");
        assert_eq!(info.size, Some(10));
        Ok(())
    }

    #[test]
    fn nested_stream_fallback_applies_root_mapping_exactly_once()
    -> Result<(), Box<dyn std::error::Error>> {
        let item = json!({"MediaSources": [{
            "Size": 1024, "Bitrate": 256, "Path": "/movie.mkv",
            "MediaStreams": [
                {"Type":"Video"}, {"Type":"Audio"},
                {"Type":"Subtitle","Path":"/subs/a.srt","IsExternal":true}
            ]
        }]});
        let mappings = [PathMapping {
            from: "/".into(),
            to: "/mnt".into(),
        }];
        for id in [None, Some(42)] {
            let media = prepare_media_info(&mut item.clone(), id, &mappings)
                .ok_or("missing fixture value")?;
            assert_eq!(media.streams[2]["Path"], "/mnt/subs/a.srt");
            assert_eq!(media.streams, media.sources[0]["MediaStreams"]);
        }
        Ok(())
    }
}
