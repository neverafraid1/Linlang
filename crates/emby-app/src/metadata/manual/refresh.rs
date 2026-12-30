use super::*;
use emby_scraping::refresh::RefreshPlan;
pub async fn refresh(state: Metadata, item_id: i64, q: RefreshQuery) -> AppResult<()> {
    let (replace_metadata, replace_images) = q.replacement_flags();
    let Some(refresh_claim) = state.try_claim_metadata_refresh(item_id) else {
        return Ok(());
    };
    if let Some(collection) = emby_db::repo::collections::get_by_id(&state.db, item_id).await? {
        refresh_collection(state, collection, replace_images, refresh_claim, false).await?;
        return Ok(());
    }

    if emby_db::repo::libraries::get_by_id(&state.db, item_id)
        .await?
        .is_some_and(|lib| lib.is_virtual())
    {
        return Ok(());
    }

    let Some(row) = emby_db::repo::items::get_by_id_projected(
        &state.db,
        item_id,
        emby_db::repo::items::MediaItemFields {
            images: false,
            ..emby_db::repo::items::MediaItemFields::BASIC
        },
    )
    .await?
    else {
        // Emby treats a refresh for an item that disappeared between the
        // caller's query and its refresh request as a successful no-op.
        return Ok(());
    };
    let (lib_opts, mut provider_cfg) =
        refresh_library_config(&state.service, row.library_id).await?;
    if replace_metadata || replace_images {
        provider_cfg.providers = provider_cfg.providers.without_response_cache();
    }

    // Emby's clients commonly omit `Recursive` when refreshing a show from
    // its details screen.  A series refresh is expected to refresh its
    // seasons and episodes as well; callers that explicitly send `false`
    // retain a one-item refresh.
    let recursive = refresh_is_recursive(q.recursive, &row.r#type);

    state.jobs.clone().spawn_owned(async move {
        let _refresh_claim = refresh_claim;
        let _refresh_permit = match state.acquire_metadata_refresh_permit().await {
            Ok(permit) => permit,
            Err(error) => {
                tracing::warn!(%item_id, %error, "Manual refresh queue unavailable");
                broadcast_refresh_failure(&state, item_id, &error);
                return;
            }
        };
        let plan = RefreshPlan {
            item_id,
            item_type: row.r#type,
            recursive,
            replace_metadata,
            replace_images,
            provider_cfg,
            lib_opts,
        };
        let error_message = emby_scraping::refresh::refresh(&state.service, plan)
            .await
            .err()
            .map(|e| e.to_string());
        let status = if error_message.is_some() {
            "Failed"
        } else {
            "Completed"
        };
        state.broadcast(
            &state.admin,
            WsMessage {
                message_type: "MetadataRefreshCompleted".into(),
                data: json!({
                    "ItemId": item_id.to_string(),
                    "Status": status,
                    "Error": error_message,
                }),
                message_id: Uuid::new_v4().to_string(),
            },
        );
    })?;

    Ok(())
}

pub(super) fn is_full_refresh(mode: &Option<String>) -> bool {
    mode.as_deref()
        .map(str::trim)
        .is_some_and(|mode| mode.eq_ignore_ascii_case("FullRefresh"))
}

pub(super) fn refresh_is_recursive(requested: Option<bool>, item_type: &str) -> bool {
    requested.unwrap_or(item_type == "Series")
}

pub async fn reset(state: &Metadata, item_ids: Vec<i64>) -> AppResult<()> {
    emby_db::repo::items::reset_metadata_fields_for_versions(&state.db, &item_ids).await?;
    state.media_cache.invalidate_media_read_cache().await;

    Ok(())
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct RefreshQuery {
    pub recursive: Option<bool>,
    pub metadata_refresh_mode: Option<String>,
    pub image_refresh_mode: Option<String>,
    pub replace_all_metadata: Option<bool>,
    pub replace_all_images: Option<bool>,
}

impl RefreshQuery {
    pub fn replacement_flags(&self) -> (bool, bool) {
        let metadata = self.replace_all_metadata.unwrap_or(false)
            || is_full_refresh(&self.metadata_refresh_mode);
        let images_disabled = self.image_refresh_mode.as_deref().is_some_and(|mode| {
            matches!(
                mode.trim().to_ascii_lowercase().as_str(),
                "none" | "disabled" | "false"
            )
        });
        let images = self.replace_all_images.unwrap_or_else(|| {
            is_full_refresh(&self.image_refresh_mode) || (metadata && !images_disabled)
        });
        (metadata, images)
    }
}

pub(super) async fn refresh_collection(
    state: Metadata,
    collection: emby_db::models::CollectionRow,
    replace_images: bool,
    refresh_claim: emby_core::concurrency::InflightGuard<i64>,
    identify: bool,
) -> AppResult<()> {
    if collection.is_locked {
        return Ok(());
    }
    let Some(tmdb_id) = collection
        .provider_ids
        .get("Tmdb")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
    else {
        return Ok(());
    };
    let cfg = metadata_provider_config(&state.service, &Value::Null).await?;
    let collection_id = collection.id;
    let db = state.db.clone();
    let cache = state.media_cache.clone();
    state.start_refresh(refresh_claim, async move {
        if identify {
            if !emby_db::repo::collections::identify_unlocked(
                &db, collection_id, &collection.provider_ids,
            ).await? {
                return Ok(None);
            }
            cache.invalidate_media_read_cache().await;
        }
        Ok(cfg.providers.tmdb)
    }, move |state, provider| async move {
        let result = async {
            let _permit = state.acquire_metadata_refresh_permit().await?;
            let metadata = provider.get_collection_metadata(&tmdb_id, Some(&cfg.language)).await?;
            let existing = emby_db::repo::images::list_owner_images_ordered(
                &state.db, "Collection", collection_id,
            )
            .await?;
            let missing = |kind: &str| {
                replace_images || !existing.iter().any(|img| img.image_type.eq_ignore_ascii_case(kind))
            };
            let wanted: Vec<_> = ["Primary", "Backdrop"].into_iter().filter(|kind| missing(kind)).collect();
            let images = if wanted.is_empty() {
                Vec::new()
            } else {
                provider.get_collection_images(&tmdb_id).await?
            };
            if !emby_db::repo::collections::refresh_tmdb_metadata(
                &state.db,
                collection_id,
                &tmdb_id,
                metadata.title.as_deref(),
                metadata.overview.as_deref(),
            )
            .await? {
                return Ok(());
            }
            state.media_cache.invalidate_media_read_cache().await;
            for kind in wanted {
                if let Some(image) = images.iter().find(|image| image.image_type == kind)
                    && let Err(error) = state.remote.change(
                        ImageOwner {storage_type: "Collection", storage_id: collection_id}, kind,
                        ImageChange::Refresh { url: image.url.clone() }, None,
                    ).await
                {
                    tracing::warn!(%collection_id, kind, %error, "Keeping existing collection artwork");
                }
            }
            Ok::<(), AppError>(())
        }
        .await;

        match result {
            Err(error) => {
                tracing::warn!(collection_id = %collection_id, "Collection refresh failed: {error}");
                broadcast_refresh_failure(&state, collection_id, &error);
            }
            Ok(()) => {
                broadcast_refresh_success(&state, collection_id, &[collection_id.to_string()]);
            }
        }
    }).await
}
