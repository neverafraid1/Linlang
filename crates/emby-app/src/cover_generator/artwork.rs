use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const ARTWORK_READ_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_STORAGE_TIMEOUTS: usize = 2;
static ARTWORK_SLOTS: Semaphore = Semaphore::const_new(8);

#[derive(Default)]
pub(super) struct ArtworkReads {
    stalls: AtomicUsize,
}

impl ArtworkReads {
    fn stalled(&self) -> bool {
        self.stalls.load(Ordering::Relaxed) >= MAX_STORAGE_TIMEOUTS
    }

    async fn read(&self, path: String) -> Option<Vec<u8>> {
        let trimmed = path.trim();
        if trimmed.is_empty()
            || ["http://", "https://"].iter().any(|scheme| {
                trimmed
                    .get(..scheme.len())
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case(scheme))
            })
        {
            return None;
        }
        self.read_with_deadline(async {
            let permit = match ARTWORK_SLOTS.acquire().await {
                Ok(permit) => permit,
                Err(error) => {
                    warn!(%error, "Cover artwork semaphore closed");
                    return None;
                }
            };
            if self.stalled() {
                return None;
            }
            // The OS read owns its slot even if prefetch is cancelled or times out.
            let file = PathBuf::from(trimmed);
            match crate::image_store::spawn_image_task(permit, move || read_local_file(&file)).await
            {
                Ok(Ok(bytes)) => bytes,
                Ok(Err(error)) => {
                    debug!(path = trimmed, %error, "Cannot read cover source image");
                    None
                }
                Err(error) => {
                    warn!(%error, "Cover artwork task failed");
                    None
                }
            }
        })
        .await
    }

    async fn read_with_deadline(
        &self,
        read: impl Future<Output = Option<Vec<u8>>>,
    ) -> Option<Vec<u8>> {
        if self.stalled() {
            return None;
        }
        match tokio::time::timeout(ARTWORK_READ_TIMEOUT, read).await {
            Ok(bytes) => bytes,
            Err(_) => {
                let stalls = self.stalls.fetch_add(1, Ordering::Relaxed) + 1;
                warn!(stalls, "Timed out waiting for local cover artwork");
                None
            }
        }
    }
}

pub(super) struct SelectedPoster {
    pub(super) entity_id: i64,
    pub(super) input: CoverPosterInput,
}

pub(super) const POSTER_PREFETCH_CONCURRENCY: usize = 4;

#[derive(Clone, Copy)]
pub(super) struct PrefetchOptions {
    pub(super) prefer_backdrop: bool,
    pub(super) limit: usize,
}

struct PrefetchStage<'a> {
    paths: &'a HashMap<(i64, bool), String>,
    prefer_backdrop_first: bool,
    stop_on_backdrop: bool,
    limit: usize,
    cancel_rx: Option<&'a watch::Receiver<bool>>,
}

pub(super) async fn append_local_entity_posters_cancellable(
    state: &ImageStore,
    reads: &ArtworkReads,
    entity_ids: &[i64],
    options: PrefetchOptions,
    posters: &mut Vec<SelectedPoster>,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<bool> {
    if is_cancelled(cancel_rx) {
        return Ok(false);
    }
    if posters.len() >= options.limit || entity_ids.is_empty() {
        return Ok(true);
    }
    let paths = emby_db::repo::images::get_entity_artwork_paths(&state.db, entity_ids).await?;
    if is_cancelled(cancel_rx) {
        return Ok(false);
    }
    let completed =
        prefetch_entity_posters_ordered(entity_ids, &paths, options, posters, cancel_rx, &|path| {
            reads.read(path)
        })
        .await;
    if completed && reads.stalled() && posters.len() < options.limit {
        // Do not replace an existing cover with a placeholder during an outage.
        return Err(AppError::InternalError(
            "Cover artwork storage repeatedly timed out".into(),
        ));
    }
    Ok(completed)
}

pub(super) async fn prefetch_entity_posters_ordered<F, Fut>(
    entity_ids: &[i64],
    paths: &HashMap<(i64, bool), String>,
    options: PrefetchOptions,
    posters: &mut Vec<SelectedPoster>,
    cancel_rx: Option<&watch::Receiver<bool>>,
    read_image: &F,
) -> bool
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Option<Vec<u8>>>,
{
    if is_cancelled(cancel_rx) {
        return false;
    }
    if posters.len() >= options.limit || entity_ids.is_empty() {
        return true;
    }

    let mut has_backdrop = posters.iter().any(|poster| poster.input.is_backdrop);
    let mut start = 0usize;
    if options.prefer_backdrop && !has_backdrop {
        // Once we find one widescreen backdrop for HeroBackdrop, stop backdrop-first
        // prefetching and prefer 2:3 Primary posters for subsequent entities.
        let stage = PrefetchStage {
            paths,
            prefer_backdrop_first: true,
            stop_on_backdrop: true,
            limit: options.limit,
            cancel_rx,
        };
        let (completed, consumed) = prefetch_stage(entity_ids, &stage, posters, read_image).await;
        if !completed {
            return false;
        }
        start = consumed;
        has_backdrop = posters.iter().any(|poster| poster.input.is_backdrop);
    }

    if posters.len() >= options.limit || start >= entity_ids.len() {
        return true;
    }

    let stage = PrefetchStage {
        paths,
        prefer_backdrop_first: options.prefer_backdrop && !has_backdrop,
        stop_on_backdrop: false,
        limit: options.limit,
        cancel_rx,
    };
    let (completed, _) = prefetch_stage(&entity_ids[start..], &stage, posters, read_image).await;
    completed
}

async fn prefetch_stage<F, Fut>(
    entity_ids: &[i64],
    stage: &PrefetchStage<'_>,
    posters: &mut Vec<SelectedPoster>,
    read_image: &F,
) -> (bool, usize)
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Option<Vec<u8>>>,
{
    use futures_util::{StreamExt, stream};

    if is_cancelled(stage.cancel_rx) {
        return (false, 0);
    }

    let prefetched = stream::iter(entity_ids.iter().copied().map(|entity_id| {
        let first_is_backdrop = stage.prefer_backdrop_first;
        let first_path = stage.paths.get(&(entity_id, first_is_backdrop)).cloned();
        let second_path = stage.paths.get(&(entity_id, !first_is_backdrop)).cloned();
        async move {
            for (is_backdrop, path) in [
                (first_is_backdrop, first_path),
                (!first_is_backdrop, second_path),
            ] {
                if let Some(path) = path
                    && let Some(bytes) = read_image(path).await
                {
                    return Some(SelectedPoster {
                        entity_id,
                        input: CoverPosterInput { bytes, is_backdrop },
                    });
                }
            }
            None
        }
    }))
    .buffered(POSTER_PREFETCH_CONCURRENCY);
    tokio::pin!(prefetched);

    let mut consumed = 0usize;
    while posters.len() < stage.limit {
        let Some(next_item) = until_cancelled(stage.cancel_rx, prefetched.next()).await else {
            return (false, consumed);
        };
        let Some(maybe_poster) = next_item else {
            break;
        };
        consumed += 1;
        if let Some(poster) = maybe_poster {
            let found_backdrop = poster.input.is_backdrop;
            posters.push(poster);
            if stage.stop_on_backdrop && found_backdrop {
                break;
            }
        }
    }
    (true, consumed)
}

#[cfg(all(test, unix))]
pub(super) async fn read_bounded_local_image(raw_path: &str) -> Option<Vec<u8>> {
    ArtworkReads::default().read(raw_path.to_owned()).await
}

// runtime-guard: allow-blocking(spawn_image_task owns the artwork permit and entire read)
fn read_local_file(path: &Path) -> std::io::Result<Option<Vec<u8>>> {
    use std::io::Read;
    let mut options = std::fs::File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > MAX_POSTER_FILE_BYTES as u64 {
        return Ok(None);
    }
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(MAX_POSTER_FILE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    Ok((!bytes.is_empty() && bytes.len() <= MAX_POSTER_FILE_BYTES).then_some(bytes))
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn repeated_storage_timeouts_stop_new_reads() {
    let reads = ArtworkReads::default();
    for _ in 0..MAX_STORAGE_TIMEOUTS {
        assert!(
            reads
                .read_with_deadline(std::future::pending())
                .await
                .is_none()
        );
    }
    assert!(reads.stalled());
    assert!(
        reads
            .read_with_deadline(async { Some(vec![1]) })
            .await
            .is_none()
    );
    assert!(
        ArtworkReads::default()
            .read_with_deadline(async { Some(vec![1]) })
            .await
            .is_some()
    );
}

pub(super) fn deterministic_shuffle<T>(items: &mut [T], seed: u64) {
    let mut state = if seed == 0 {
        0x243F_6A88_85A3_08D3
    } else {
        seed
    };
    for i in (1..items.len()).rev() {
        state = splitmix64_next(state);
        let j = (state as usize) % (i + 1);
        items.swap(i, j);
    }
}

fn splitmix64_next(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}
