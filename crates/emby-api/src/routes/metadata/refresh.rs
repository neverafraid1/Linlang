use super::*;
use emby_scraping::refresh::RefreshPlan;
/// 手动触发单个媒体项的刮削
pub(super) async fn refresh_item_metadata(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<RefreshQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let Some(item_id) = parse_metadata_read_resource_id(&id)? else {
        return Ok(StatusCode::NO_CONTENT);
    };

    let (replace_metadata, replace_images) = q.replacement_flags();
    let Some(refresh_claim) = state.try_claim_metadata_refresh(item_id) else {
        return Ok(StatusCode::NO_CONTENT);
    };
    if let Some(collection) = emby_db::repo::collections::get_by_id(&state.db, item_id).await? {
        refresh_collection(state, collection, replace_images, refresh_claim).await?;
        return Ok(StatusCode::NO_CONTENT);
    }

    if emby_db::repo::libraries::get_by_id(&state.db, item_id)
        .await?
        .is_some_and(|lib| lib.is_virtual())
    {
        return Ok(StatusCode::NO_CONTENT);
    }

    let Some(row) = emby_db::repo::items::get_by_id(&state.db, item_id).await? else {
        // Emby treats a refresh for an item that disappeared between the
        // caller's query and its refresh request as a successful no-op.
        return Ok(StatusCode::NO_CONTENT);
    };
    let (lib_opts, mut provider_cfg) =
        refresh_library_config(&state.scraping(), row.library_id).await?;
    if replace_metadata || replace_images {
        provider_cfg.providers = provider_cfg.providers.without_response_cache();
    }

    // Emby's clients commonly omit `Recursive` when refreshing a show from
    // its details screen.  A series refresh is expected to refresh its
    // seasons and episodes as well; callers that explicitly send `false`
    // retain a one-item refresh.
    let recursive = refresh_is_recursive(q.recursive, &row.r#type);

    tokio::spawn(async move {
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
        let error_message = emby_scraping::refresh::refresh(&state.scraping(), plan)
            .await
            .err()
            .map(|e| e.to_string());
        let status = if error_message.is_some() {
            "Failed"
        } else {
            "Completed"
        };
        state.broadcast_admin_ws(WsMessage {
            message_type: "MetadataRefreshCompleted".into(),
            data: json!({
                "ItemId": item_id.to_string(),
                "Status": status,
                "Error": error_message,
            }),
            message_id: Uuid::new_v4().to_string(),
        });
    });

    Ok(StatusCode::NO_CONTENT)
}

pub(super) fn is_full_refresh(mode: &Option<String>) -> bool {
    mode.as_deref()
        .map(str::trim)
        .is_some_and(|mode| mode.eq_ignore_ascii_case("FullRefresh"))
}

pub(super) fn refresh_is_recursive(requested: Option<bool>, item_type: &str) -> bool {
    requested.unwrap_or(item_type == "Series")
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct ResetMetadataQuery {
    pub(super) item_ids: Option<String>,
}

pub(super) async fn reset_item_metadata(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<ResetMetadataQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let item_ids: Vec<i64> = q
        .item_ids
        .as_deref()
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(|id| id.parse::<i64>().map_err(|_| emby_guid_format_error()))
        .collect::<ApiResult<_>>()?;
    if item_ids.is_empty() {
        return Ok(StatusCode::NO_CONTENT);
    }

    emby_db::repo::items::reset_metadata_fields_for_versions(&state.db, &item_ids).await?;
    state.media_cache.invalidate_media_read_cache().await;

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct RefreshQuery {
    pub(super) recursive: Option<bool>,
    pub(super) metadata_refresh_mode: Option<String>,
    pub(super) image_refresh_mode: Option<String>,
    pub(super) replace_all_metadata: Option<bool>,
    pub(super) replace_all_images: Option<bool>,
}

impl RefreshQuery {
    pub(super) fn replacement_flags(&self) -> (bool, bool) {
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
    state: ApiState,
    collection: emby_db::models::CollectionRow,
    replace_images: bool,
    refresh_claim: emby_core::concurrency::InflightGuard<i64>,
) -> ApiResult<()> {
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
    let cfg = metadata_provider_config(&state.scraping(), &Value::Null).await?;
    let Some(provider) = cfg.providers.tmdb else {
        return Ok(());
    };
    let collection_id = collection.id;

    tokio::spawn(async move {
        let _refresh_claim = refresh_claim;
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
                    && let Err(error) = save_remote_image(
                        &state, "Collection", collection_id, kind, Some(0), &image.url,
                    ).await
                {
                    tracing::warn!(%collection_id, kind, %error, "Keeping existing collection artwork");
                }
            }
            Ok::<(), ApiError>(())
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
    });
    Ok(())
}
