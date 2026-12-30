use super::*;

pub async fn list_targets(
    state: &ImageStore,
    cfg: &CoverGeneratorConfig,
) -> AppResult<Vec<CoverTargetSummary>> {
    list_scoped_targets(state, cfg, None).await
}

pub(super) async fn list_scoped_targets(
    state: &ImageStore,
    cfg: &CoverGeneratorConfig,
    requested: Option<&[(CoverTargetKind, i64)]>,
) -> AppResult<Vec<CoverTargetSummary>> {
    use emby_db::repo::{collections, libraries};
    let (libraries, collections) = if let Some(keys) = requested {
        let mut library_ids = Vec::new();
        let mut collection_ids = Vec::new();
        for &(kind, id) in keys {
            match kind {
                CoverTargetKind::Library => library_ids.push(id),
                CoverTargetKind::Collection => collection_ids.push(id),
            }
        }
        (
            libraries::list_cover_targets(&state.db, Some(&library_ids)).await?,
            collections::get_by_ids(&state.db, &collection_ids).await?,
        )
    } else {
        (
            libraries::list_cover_targets(&state.db, None).await?,
            collections::get_all(&state.db).await?,
        )
    };

    let library_ids: Vec<i64> = libraries.iter().map(|lib| lib.0).collect();
    let collection_ids: Vec<i64> = collections.iter().map(|col| col.id).collect();

    let library_tags: HashMap<i64, String> =
        emby_db::repo::images::list_owner_primary_tags(&state.db, "Library", &library_ids, false)
            .await?
            .into_iter()
            .collect();
    let collection_tags: HashMap<i64, String> = emby_db::repo::images::list_owner_primary_tags(
        &state.db,
        "Collection",
        &collection_ids,
        false,
    )
    .await?
    .into_iter()
    .collect();

    let mut summaries = Vec::with_capacity(libraries.len() + collections.len());
    for (id, name, collection_type, is_virtual) in libraries {
        let current_tag = library_tags.get(&id).cloned();
        summaries.push(build_target_summary(
            cfg,
            CoverTargetKind::Library,
            id,
            name,
            Some(collection_type),
            is_virtual,
            current_tag,
        ));
    }
    for col in collections {
        let current_tag = collection_tags.get(&col.id).cloned();
        summaries.push(build_target_summary(
            cfg,
            CoverTargetKind::Collection,
            col.id,
            col.name,
            None,
            false,
            current_tag,
        ));
    }
    Ok(summaries)
}

pub(super) fn build_target_summary(
    cfg: &CoverGeneratorConfig,
    kind: CoverTargetKind,
    id: i64,
    name: String,
    collection_type: Option<String>,
    is_virtual: bool,
    current_image_tag: Option<String>,
) -> CoverTargetSummary {
    let target_key = format_cover_target_key(kind, id);
    let mut target_cfg = cfg.targets.get(&target_key).cloned().unwrap_or_default();
    target_cfg.excluded = cfg.is_excluded(&target_key);

    let has_primary_image = current_image_tag.is_some();
    let has_manual_cover = cfg.is_manual_cover(&target_key, current_image_tag.as_deref());
    let is_generated_cover = has_primary_image && !has_manual_cover;
    let default_subtitle = default_english_subtitle_for_kind(&name, kind);

    CoverTargetSummary {
        target_key,
        kind,
        id,
        name,
        collection_type,
        is_virtual,
        default_aspect_ratio: kind.default_aspect_ratio(),
        default_subtitle,
        has_primary_image,
        is_generated_cover,
        has_manual_cover,
        current_image_tag,
        config: target_cfg,
    }
}

pub async fn resolve_target_descriptor(
    state: &ImageStore,
    raw_target_key: &str,
) -> AppResult<TargetDescriptor> {
    let (kind, id) = parse_target_key_checked(raw_target_key)?;
    resolve_target_by_id(state, kind, id).await
}

pub(super) async fn resolve_target_by_id(
    state: &ImageStore,
    kind: CoverTargetKind,
    id: i64,
) -> AppResult<TargetDescriptor> {
    let target_key = format_cover_target_key(kind, id);
    match kind {
        CoverTargetKind::Library => {
            let library = emby_db::repo::libraries::get_by_id(&state.db, id)
                .await?
                .ok_or_else(|| {
                    AppError::NotFound(format!("Library target '{target_key}' not found"))
                })?;
            let name = library.name.clone();
            let collection_type = Some(library.r#type.clone());
            let (is_virtual, source) = match library.virtual_library_config()? {
                Some(config) => (
                    true,
                    TargetSource::VirtualLibrary {
                        library,
                        config: Box::new(config),
                    },
                ),
                None => (false, TargetSource::PhysicalLibrary(library)),
            };
            Ok(TargetDescriptor {
                target_key,
                kind,
                target_id: id,
                name,
                collection_type,
                is_virtual,
                source,
            })
        }
        CoverTargetKind::Collection => {
            let collection = emby_db::repo::collections::get_by_id(&state.db, id)
                .await?
                .ok_or_else(|| {
                    AppError::NotFound(format!("Collection target '{target_key}' not found"))
                })?;
            let name = collection.name.clone();
            Ok(TargetDescriptor {
                target_key,
                kind,
                target_id: id,
                name,
                collection_type: None,
                is_virtual: false,
                source: TargetSource::Collection(collection),
            })
        }
    }
}
