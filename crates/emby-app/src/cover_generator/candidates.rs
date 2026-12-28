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

    use emby_catalog::covers::{CoverSource, candidate_entities};
    let source = match &target.source {
        TargetSource::PhysicalLibrary(library) => CoverSource::Physical(library),
        TargetSource::VirtualLibrary { library, config } => CoverSource::Virtual(library, config),
        TargetSource::Collection(collection) => CoverSource::Collection(collection.id),
    };
    let (pinned_entities, mut source_candidates) =
        candidate_entities(&state.db, source, mode, pinned, excluded, limit).await?;

    if mode == CoverSelectionMode::Random && source_candidates.len() > 1 {
        let mix_seed = seed ^ (target.target_id as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        deterministic_shuffle(&mut source_candidates, mix_seed);
    }

    let mut ordered_entity_ids =
        Vec::with_capacity(pinned_entities.len() + source_candidates.len());
    let mut seen_entities = HashSet::new();
    for entity_id in pinned_entities {
        if seen_entities.insert(entity_id) {
            ordered_entity_ids.push(entity_id);
        }
    }
    for entity_id in source_candidates {
        if seen_entities.insert(entity_id) {
            ordered_entity_ids.push(entity_id);
        }
    }

    read_local_entity_posters(state, &ordered_entity_ids, prefer_backdrop, limit).await
}
