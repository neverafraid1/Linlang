use super::*;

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
    if limit == 0 {
        return Ok(Vec::new());
    }

    use emby_catalog::covers::{
        CoverSource, candidate_batch_size, candidate_entities, resolve_pinned_entities,
    };
    let source = match &target.source {
        TargetSource::PhysicalLibrary(library) => CoverSource::Physical(library),
        TargetSource::VirtualLibrary { library, config } => CoverSource::Virtual(library, config),
        TargetSource::Collection(collection) => CoverSource::Collection(collection.id),
    };
    let batch_size = candidate_batch_size(limit);
    let mut seen = HashSet::new();
    let mut posters = Vec::with_capacity(limit);
    let mut ids = resolve_pinned_entities(&state.db, pinned).await?;
    let mut offset = 0;
    let mut more = true;
    while more {
        if ids.len() < limit {
            // Grow the ID page if files are missing, so a stale directory
            // doesn't trigger a full re-ranking for every few dozen paths.
            let (mut candidates, has_next) = candidate_entities(
                &state.db,
                source,
                mode,
                excluded,
                offset,
                batch_size + offset,
            )
            .await?;
            more = has_next;
            offset += candidates.len();
            if mode == CoverSelectionMode::Random {
                let mix_seed = seed ^ (target.target_id as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
                deterministic_shuffle(&mut candidates, mix_seed);
            }
            ids.extend(candidates.into_iter().flatten());
        }
        ids.retain(|id| seen.insert(*id));
        for batch in ids.chunks(batch_size) {
            append_local_entity_posters(state, batch, prefer_backdrop, limit, &mut posters).await?;
            if posters.len() == limit {
                return Ok(posters);
            }
        }
        ids.clear();
    }
    Ok(posters)
}
