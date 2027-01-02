use super::*;
use emby_catalog::{
    DetailCacheScope,
    detail::{
        DetailContext, ITEM_DETAIL_USER_CACHE_TTL, collect_sibling_version_ids,
        dto_with_playable_versions, item_detail_shared, local_user_item_detail_cache_key,
        supports_shared_item_detail_cache,
    },
    tv_metadata::{attach_tv_counts, attach_tv_folder_metadata},
    user_data::attach_user_data_for_content_id,
};

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct UserItemDetailQuery {
    pub(in crate::browse::items) fields: Option<String>,
}

async fn viewer_is_admin(state: &Browse, user_id: Uuid) -> AppResult<bool> {
    Ok(UserAccessContext::load(state.catalog_access(), user_id)
        .await?
        .is_admin)
}

pub async fn get_user_item(
    state: Browse,
    auth: AuthenticatedUser,
    (user_id_str, id_str): (String, String),
    detail_query: UserItemDetailQuery,
) -> AppResult<bytes::Bytes> {
    let pool = &state.db;
    let server_id = state.server_id.as_str();
    let user_id = authorized_item_path_user_id(&auth, &user_id_str)?;
    let requested_fields = detail_query
        .fields
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    match id_str.as_str() {
        "1" => return crate::browse::encode(aggregate_root_item_value(&state, user_id).await?),
        "2" => return crate::browse::encode(user_root_item_value(&state, user_id).await?),
        _ => {}
    }
    let Some(resource_id) = parse_media_id(&id_str) else {
        if !is_well_formed_media_id(&id_str) {
            return Err(AppError::InvalidMediaId);
        }
        return Err(AppError::NotFound(format!("Item {id_str} not found")));
    };
    let Some(kind) = resolve_media_resource_kind_cached(&state.resources, resource_id).await?
    else {
        return Err(AppError::NotFound(format!("Item {id_str} not found")));
    };
    let item_id = match kind {
        MediaResourceKind::MediaVersion => resource_id,
        MediaResourceKind::ExternalListItem => {
            let is_admin = viewer_is_admin(&state, user_id).await?;
            let virtual_item = emby_catalog::charts::virtual_item_detail_json(
                state.catalog_access(),
                server_id,
                user_id,
                is_admin,
                resource_id,
            )
            .await?
            .ok_or_else(|| AppError::NotFound(format!("Item {id_str} not found")))?;
            return crate::browse::encode(virtual_item);
        }
        MediaResourceKind::Collection => {
            let is_admin = viewer_is_admin(&state, user_id).await?;
            let collection = collection_detail_item(&state, user_id, is_admin, false, resource_id)
                .await?
                .ok_or_else(|| AppError::NotFound(format!("Item {id_str} not found")))?;
            return crate::browse::encode(collection);
        }
        MediaResourceKind::Playlist => {
            let is_admin = viewer_is_admin(&state, user_id).await?;
            let playlist = emby_catalog::playlists::playlist_detail_item(
                state.catalog_access(),
                &state.server_id,
                user_id,
                is_admin,
                resource_id,
            )
            .await?
            .ok_or_else(|| AppError::NotFound(format!("Item {id_str} not found")))?;
            return crate::browse::encode(playlist);
        }
        MediaResourceKind::Library => {
            let library = library_detail_item(&state, user_id, resource_id)
                .await?
                .ok_or_else(|| AppError::NotFound(format!("Item {id_str} not found")))?;
            return crate::browse::encode(library);
        }
        MediaResourceKind::Person => {
            let mut dto = find_person_item_dto_for_user(people_context(&state), user_id, &id_str)
                .await?
                .ok_or_else(|| AppError::NotFound(format!("Item {id_str} not found")))?;
            attach_user_data(state.catalog_access(), &mut dto, user_id).await?;
            return crate::browse::encode(project_item_dto_with_image_options(
                dto,
                ItemProjection::Detail,
                requested_fields,
                None,
                None,
                None,
            ));
        }
        MediaResourceKind::Genre => {
            let row = emby_catalog::taxonomy::visible_genre_by_id(
                state.catalog_access(),
                user_id,
                resource_id,
            )
            .await?
            .ok_or_else(|| AppError::NotFound(format!("Item {id_str} not found")))?;
            let genre =
                emby_catalog::taxonomy::genre_detail_item(pool, server_id, row, true).await?;
            return crate::browse::encode(genre);
        }
    };
    // Carry both the global catalog epoch
    // and the user-scoped media epoch through access checks, single-flight
    // locks, and both levels of cache fills.
    let user_cache_epoch = state.media_cache.user_media_read_cache_epoch(user_id);
    let cache_epoch = user_cache_epoch.0;
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let detail = DetailContext {
        db: pool,
        media_cache: &state.media_cache,
        server_id,
        probes: &state.probes,
        policy: access.visibility_policy(),
    };

    let mut local_user_cache_key = local_user_item_detail_cache_key(user_id, item_id);
    if let Some(fields) = requested_fields {
        let suffix = format!(
            ":fields={}",
            hex::encode(sha2::Sha256::digest(fields.as_bytes()))
        );

        local_user_cache_key.push_str(&suffix);
    }
    let visible_identity = || async {
        emby_db::repo::items::visible_version_identity(
            pool,
            item_id,
            &access.visible_library_ids,
            detail.policy,
        )
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Item {id_str} not found")))
    };
    state
        .media_cache
        .user_media_bytes_scoped(
            &local_user_cache_key,
            user_cache_epoch,
            ITEM_DETAIL_USER_CACHE_TTL,
            async { visible_identity().await.map(|_| ()) },
            |error| AppError::InternalError(format!("Cannot encode media response: {error}")),
            || async {
                let downloads_allowed = access.can_download;
                // Unrestricted viewers reuse the observer-independent typed
                // `Arc<SharedDetail>` regardless of `?Fields=`, then project
                // once per request after attaching per-user state.
                if !detail.policy.is_restricted() {
                    let (content_id, kind) = visible_identity().await?;
                    if supports_shared_item_detail_cache(&kind) {
                        let shared = item_detail_shared(
                            &detail,
                            cache_epoch,
                            item_id,
                            content_id,
                            &kind,
                            &access.visible_library_ids,
                        )
                        .await?;
                        let scope = DetailCacheScope {
                            entity_id: shared.entity_id,
                            sibling_version_ids: shared.sibling_version_ids.clone(),
                        };
                        let mut dto = shared.dto.clone();
                        access.apply_viewer_capabilities(std::slice::from_mut(&mut dto));
                        attach_user_data_for_content_id(
                            pool,
                            &mut dto,
                            user_id,
                            content_id,
                            downloads_allowed,
                        )
                        .await?;
                        return Ok((
                            project_item_dto_with_image_options(
                                dto,
                                ItemProjection::Detail,
                                requested_fields,
                                None,
                                None,
                                None,
                            ),
                            Some(scope),
                        ));
                    }
                }
                let row = emby_db::repo::items::get_visible_by_ids_projected(
                    pool,
                    &[item_id],
                    Default::default(),
                    detail.policy,
                )
                .await?
                .pop()
                .filter(|row| access.visible_library_ids.contains(&row.library_id))
                .ok_or_else(|| AppError::NotFound(format!("Item {id_str} not found")))?;
                let entity_id = row.entity_id;
                let content_id = row.content_id;
                // Restricted viewers, Series/Season, and other non-shared-cached
                // item types build their DTO once, attach user data + per-user TV folder
                // counts directly on the typed struct, and project to JSON in a single pass.
                let is_tv_folder = matches!(row.r#type.as_str(), "Series" | "Season");
                let mut dto =
                    dto_with_playable_versions(&detail, row, Some(detail.server_id)).await?;
                let scope = DetailCacheScope {
                    entity_id,
                    sibling_version_ids: collect_sibling_version_ids(item_id, &dto),
                };
                access.apply_viewer_capabilities(std::slice::from_mut(&mut dto));
                attach_tv_folder_metadata(
                    pool,
                    detail.media_cache,
                    std::slice::from_mut(&mut dto),
                    detail.policy,
                )
                .await?;
                attach_user_data_for_content_id(
                    pool,
                    &mut dto,
                    user_id,
                    content_id,
                    downloads_allowed,
                )
                .await?;
                if is_tv_folder {
                    attach_tv_counts(pool, std::slice::from_mut(&mut dto), user_id, detail.policy)
                        .await?;
                }
                Ok((
                    project_item_dto_with_image_options(
                        dto,
                        ItemProjection::Detail,
                        requested_fields,
                        None,
                        None,
                        None,
                    ),
                    Some(scope),
                ))
            },
        )
        .await
}
