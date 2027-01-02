use super::*;

const MAX_SUBTITLE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_PARSED_SUBTITLE_CACHE_ENTRIES: usize = 32;
const MAX_PARSED_SUBTITLE_CACHE_BYTES: usize = 32 * 1024 * 1024;

type ParsedSubtitleKey = (PathBuf, Option<SystemTime>, u64);

#[derive(Clone)]
struct CachedParsedSubtitle {
    cues: Arc<IndexedSubtitleCues>,
    approx_bytes: usize,
    last_used: u64,
}

#[derive(Default)]
struct ParsedSubtitleLru {
    entries: HashMap<ParsedSubtitleKey, CachedParsedSubtitle>,
    total_bytes: usize,
    sequence: u64,
}

impl ParsedSubtitleLru {
    fn get(&mut self, key: &ParsedSubtitleKey) -> Option<Arc<IndexedSubtitleCues>> {
        let entry = self.entries.get_mut(key)?;
        self.sequence += 1;
        entry.last_used = self.sequence;
        Some(Arc::clone(&entry.cues))
    }

    fn insert(&mut self, key: ParsedSubtitleKey, cues: Arc<IndexedSubtitleCues>) {
        let approx_bytes = cues.approx_bytes();
        if approx_bytes > MAX_PARSED_SUBTITLE_CACHE_BYTES {
            return;
        }
        if let Some(prev) = self.entries.remove(&key) {
            self.total_bytes = self.total_bytes.saturating_sub(prev.approx_bytes);
        }
        while !self.entries.is_empty()
            && (self.entries.len() >= MAX_PARSED_SUBTITLE_CACHE_ENTRIES
                || self.total_bytes.saturating_add(approx_bytes) > MAX_PARSED_SUBTITLE_CACHE_BYTES)
        {
            let Some(oldest_key) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(removed) = self.entries.remove(&oldest_key) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.approx_bytes);
            }
        }
        self.sequence += 1;
        self.total_bytes = self.total_bytes.saturating_add(approx_bytes);
        self.entries.insert(
            key,
            CachedParsedSubtitle {
                cues,
                approx_bytes,
                last_used: self.sequence,
            },
        );
    }
}

static PARSED_SUBTITLE_CACHE: LazyLock<StdMutex<ParsedSubtitleLru>> =
    LazyLock::new(StdMutex::default);

async fn read_bounded_subtitle_from_file(file: tokio::fs::File) -> AppResult<Vec<u8>> {
    use tokio::io::AsyncReadExt;

    let mut data = Vec::new();
    file.take(MAX_SUBTITLE_BYTES + 1)
        .read_to_end(&mut data)
        .await?;
    if data.len() as u64 > MAX_SUBTITLE_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "subtitle file exceeds the 32 MiB response limit",
        )
        .into());
    }
    Ok(data)
}

async fn read_verified_subtitle_payload(
    verified: crate::delivery::VerifiedLocalFile,
    request: SubtitleRequest,
) -> AppResult<(Vec<u8>, &'static str)> {
    let canonical = verified.canonical_path;
    let path_str = canonical.to_string_lossy().into_owned();
    match request {
        SubtitleRequest::Direct { format, window } => {
            let data = read_bounded_subtitle_from_file(verified.file).await?;
            tokio::task::spawn_blocking(move || {
                SubtitleRequest::render_direct(format, window, &path_str, data)
            })
            .await
            .map_err(|error| AppError::InternalError(format!("Subtitle task failed: {error}")))?
        }
        SubtitleRequest::Hls(window) => {
            if verified.metadata.len() > MAX_SUBTITLE_BYTES {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "subtitle file exceeds the 32 MiB response limit",
                )
                .into());
            }
            let cache_key: ParsedSubtitleKey = (
                canonical,
                verified.metadata.modified().ok(),
                verified.metadata.len(),
            );
            let cached = lock_unpoisoned(&PARSED_SUBTITLE_CACHE).get(&cache_key);
            let cues = match cached {
                Some(hit) => hit,
                None => {
                    let data = read_bounded_subtitle_from_file(verified.file).await?;
                    let parsed = tokio::task::spawn_blocking(move || {
                        IndexedSubtitleCues::parse(&path_str, &data).map(Arc::new)
                    })
                    .await
                    .map_err(|error| {
                        AppError::InternalError(format!("Subtitle task failed: {error}"))
                    })??;
                    lock_unpoisoned(&PARSED_SUBTITLE_CACHE).insert(cache_key, Arc::clone(&parsed));
                    parsed
                }
            };
            Ok((cues.render(window), "text/vtt; charset=utf-8"))
        }
    }
}

/// Resolve, FD-verify, and render a subtitle directly from the verified file
/// descriptor without reopening the path (eliminating TOCTOU races).
pub async fn read_resolved_subtitle(
    state: &SubtitleState,
    row: &DeliverySource,
    source: Option<&Value>,
    index: i32,
    request: SubtitleRequest,
) -> AppResult<(Vec<u8>, &'static str)> {
    let verified = open_resolved_subtitle(state, row, source, index, request.format()).await?;
    read_verified_subtitle_payload(verified, request).await
}

#[cfg(any(test, feature = "test-support"))]
pub async fn read_subtitle_payload(
    path: &str,
    request: SubtitleRequest,
) -> AppResult<(Vec<u8>, &'static str)> {
    let file = tokio::fs::File::open(path).await?;
    let metadata = file.metadata().await?;
    let verified = crate::delivery::VerifiedLocalFile {
        file,
        metadata,
        canonical_path: PathBuf::from(path),
    };
    read_verified_subtitle_payload(verified, request).await
}
