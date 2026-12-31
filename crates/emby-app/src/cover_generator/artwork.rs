use super::*;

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
    Ok(prefetch_entity_posters_ordered(
        entity_ids,
        &paths,
        options,
        posters,
        cancel_rx,
        &read_bounded_local_image_owned,
    )
    .await)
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

async fn read_bounded_local_image_owned(path: String) -> Option<Vec<u8>> {
    read_bounded_local_image(&path).await
}

pub(super) async fn read_bounded_local_image(raw_path: &str) -> Option<Vec<u8>> {
    let trimmed = raw_path.trim();
    if trimmed.is_empty()
        || trimmed
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
        || trimmed
            .get(..8)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
    {
        return None;
    }
    let path = Path::new(trimmed);
    let mut options = tokio::fs::File::options();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);

    let file = match options.open(path).await {
        Ok(file) => file,
        Err(error) => {
            debug!(path = trimmed, %error, "Cannot open cover source image");
            return None;
        }
    };
    let metadata: std::fs::Metadata = match file.metadata().await {
        Ok(meta) => meta,
        Err(error) => {
            debug!(path = trimmed, %error, "Skipping unavailable cover source image");
            return None;
        }
    };
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > MAX_POSTER_FILE_BYTES as u64 {
        return None;
    }

    let capacity = usize::try_from(metadata.len())
        .unwrap_or(MAX_POSTER_FILE_BYTES)
        .min(MAX_POSTER_FILE_BYTES);
    let mut bytes = Vec::with_capacity(capacity);
    let mut limited = file.take(MAX_POSTER_FILE_BYTES as u64 + 1);
    if let Err(error) = limited.read_to_end(&mut bytes).await {
        debug!(path = trimmed, %error, "Cannot read cover source image");
        return None;
    }
    if bytes.is_empty() || bytes.len() > MAX_POSTER_FILE_BYTES {
        return None;
    }
    Some(bytes)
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
