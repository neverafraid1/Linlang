use super::*;

pub(super) const MAX_CANDIDATE_PAGE_SIZE: usize = emby_db::repo::collections::COVER_PAGE_SIZE;
pub(super) const MAX_SCANNED_CANDIDATES: usize = emby_db::repo::collections::MAX_COVER_SCAN;

#[derive(Clone, Copy)]
pub(super) struct CandidatePaginationBudget {
    pub(super) limit: usize,
    pub(super) batch_size: usize,
    pub(super) max_page_size: usize,
    pub(super) max_scanned_candidates: usize,
    pub(super) mode: CoverSelectionMode,
    pub(super) shuffle_seed: u64,
}

impl TargetDescriptor {
    pub(super) fn cover_source(&self) -> emby_catalog::covers::CoverSource<'_> {
        use emby_catalog::covers::CoverSource;
        match &self.source {
            TargetSource::PhysicalLibrary(library) => CoverSource::Physical(library),
            TargetSource::VirtualLibrary { library, config } => {
                CoverSource::Virtual(library, config)
            }
            TargetSource::Collection(collection) => CoverSource::Collection(collection),
        }
    }
}

struct PaginationState {
    offset: usize,
    scanned_candidates: usize,
    more: bool,
}

#[allow(clippy::too_many_arguments)]
pub async fn collect_target_posters(
    state: &ImageStore,
    target: &TargetDescriptor,
    mode: CoverSelectionMode,
    pinned: &[i64],
    excluded: &[i64],
    prefer_backdrop: bool,
    seed: u64,
    limit: usize,
) -> AppResult<Vec<CoverPosterInput>> {
    Ok(collect_target_posters_cancellable(
        state,
        target,
        mode,
        pinned,
        excluded,
        prefer_backdrop,
        seed,
        limit,
        None,
    )
    .await?
    .ok_or_else(|| {
        AppError::InternalError("Cover poster collection unexpectedly cancelled".into())
    })?
    .into_iter()
    .map(|poster| poster.input)
    .collect())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn collect_target_posters_cancellable(
    state: &ImageStore,
    target: &TargetDescriptor,
    mode: CoverSelectionMode,
    pinned: &[i64],
    excluded: &[i64],
    prefer_backdrop: bool,
    seed: u64,
    limit: usize,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<Option<Vec<SelectedPoster>>> {
    if is_cancelled(cancel_rx) {
        return Ok(None);
    }
    if limit == 0 {
        return Ok(Some(Vec::new()));
    }

    use emby_catalog::covers::{CoverAudience, candidate_batch_size};
    let plan = target
        .cover_source()
        .plan(&state.db, CoverAudience::Shared)
        .await?;
    let plan = &plan;
    let batch_size = if mode == CoverSelectionMode::Random
        && matches!(&target.source, TargetSource::Collection(_))
    {
        MAX_CANDIDATE_PAGE_SIZE
    } else {
        candidate_batch_size(limit)
    };
    let pinned = &pinned[..pinned.len().min(MAX_SCANNED_CANDIDATES)];
    let pinned_ids = plan.resolve_pinned_entities(&state.db, pinned).await?;
    if is_cancelled(cancel_rx) {
        return Ok(None);
    }

    let shuffle_seed = seed ^ (target.target_id as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let budget = CandidatePaginationBudget {
        limit,
        batch_size,
        max_page_size: MAX_CANDIDATE_PAGE_SIZE,
        max_scanned_candidates: MAX_SCANNED_CANDIDATES,
        mode,
        shuffle_seed,
    };
    let prefetch_options = PrefetchOptions {
        prefer_backdrop,
        limit,
    };

    let reads = &ArtworkReads::default();
    collect_posters_paginated(
        pinned_ids,
        budget,
        cancel_rx,
        |offset, page_limit| async move {
            plan.candidate_entities(&state.db, mode, shuffle_seed, excluded, offset, page_limit)
                .await
                .map_err(AppError::from)
        },
        |batch, mut posters| async move {
            let completed = append_local_entity_posters_cancellable(
                state,
                reads,
                &batch,
                prefetch_options,
                &mut posters,
                cancel_rx,
            )
            .await?;
            Ok(completed.then_some(posters))
        },
    )
    .await
}

pub(super) fn next_candidate_page_size(
    batch_size: usize,
    offset: usize,
    max_page_size: usize,
    remaining_budget: usize,
) -> usize {
    if remaining_budget == 0 {
        return 0;
    }
    batch_size
        .saturating_add(offset)
        .min(max_page_size.max(1))
        .min(remaining_budget)
}

pub(super) async fn collect_posters_paginated<Fetch, FetchFut, Load, LoadFut>(
    mut ids: Vec<i64>,
    budget: CandidatePaginationBudget,
    cancel_rx: Option<&watch::Receiver<bool>>,
    mut fetch_page: Fetch,
    mut load_batch: Load,
) -> AppResult<Option<Vec<SelectedPoster>>>
where
    Fetch: FnMut(usize, usize) -> FetchFut,
    FetchFut: Future<Output = AppResult<(Vec<Option<i64>>, bool)>>,
    Load: FnMut(Vec<i64>, Vec<SelectedPoster>) -> LoadFut,
    LoadFut: Future<Output = AppResult<Option<Vec<SelectedPoster>>>>,
{
    if is_cancelled(cancel_rx) {
        return Ok(None);
    }
    if budget.limit == 0 {
        return Ok(Some(Vec::new()));
    }

    let chunk_size = budget.batch_size.max(1);
    ids.truncate(budget.max_scanned_candidates);
    let mut seen = HashSet::new();
    let mut posters = Vec::with_capacity(budget.limit);
    let mut pagination = PaginationState {
        offset: 0,
        scanned_candidates: ids.len(),
        more: true,
    };

    while pagination.more || !ids.is_empty() {
        if is_cancelled(cancel_rx) {
            return Ok(None);
        }
        if ids.len() < budget.limit
            && pagination.more
            && !fetch_and_extend_candidates(
                &mut ids,
                &mut pagination,
                budget,
                cancel_rx,
                &mut fetch_page,
            )
            .await?
        {
            return Ok(None);
        }
        ids.retain(|id| seen.insert(*id));
        if ids.is_empty() {
            continue;
        }
        for batch in ids.chunks(chunk_size) {
            if is_cancelled(cancel_rx) {
                return Ok(None);
            }
            let Some(updated) = load_batch(batch.to_vec(), posters).await? else {
                return Ok(None);
            };
            posters = updated;
            if posters.len() >= budget.limit {
                return Ok(Some(posters));
            }
        }
        ids.clear();
    }
    Ok(Some(posters))
}

async fn fetch_and_extend_candidates<Fetch, FetchFut>(
    ids: &mut Vec<i64>,
    pagination: &mut PaginationState,
    budget: CandidatePaginationBudget,
    cancel_rx: Option<&watch::Receiver<bool>>,
    fetch_page: &mut Fetch,
) -> AppResult<bool>
where
    Fetch: FnMut(usize, usize) -> FetchFut,
    FetchFut: Future<Output = AppResult<(Vec<Option<i64>>, bool)>>,
{
    let remaining_budget = budget
        .max_scanned_candidates
        .saturating_sub(pagination.scanned_candidates);
    let page_limit = next_candidate_page_size(
        budget.batch_size.max(1),
        pagination.offset,
        budget.max_page_size,
        remaining_budget,
    );
    if page_limit == 0 {
        pagination.more = false;
        return Ok(true);
    }

    // Grow the ID page within strict per-page and total scan budgets so a stale
    // directory neither re-ranks every few dozen paths nor scans unbounded rows.
    let (mut candidates, has_next) = fetch_page(pagination.offset, page_limit).await?;
    if is_cancelled(cancel_rx) {
        return Ok(false);
    }
    let fetched_len = candidates.len();
    pagination.offset = pagination.offset.saturating_add(fetched_len);
    pagination.more = has_next && fetched_len > 0;
    if budget.mode == CoverSelectionMode::Random {
        deterministic_shuffle(&mut candidates, budget.shuffle_seed);
    }
    ids.extend(candidates.into_iter().take(remaining_budget).flatten());
    pagination.scanned_candidates = pagination.scanned_candidates.saturating_add(fetched_len);
    if pagination.scanned_candidates >= budget.max_scanned_candidates {
        pagination.more = false;
    }
    Ok(true)
}
