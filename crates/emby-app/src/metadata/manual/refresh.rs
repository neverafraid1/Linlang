use super::*;
use emby_scraping::refresh::{ProbeOptions, RefreshPlan};

async fn refresh_target(
    state: &Metadata,
    item_id: i64,
) -> AppResult<Option<emby_db::models::MediaItemRow>> {
    Ok(emby_db::repo::items::get_by_id_projected(
        &state.db,
        item_id,
        emby_db::repo::items::MediaItemFields {
            images: false,
            ..emby_db::repo::items::MediaItemFields::BASIC
        },
    )
    .await?)
}

// The admin probe action acknowledges the guarded write itself. A metadata
// refresh notification cannot tell the caller whether a probe was committed.
async fn probe_only(state: Metadata, item_id: i64) -> AppResult<()> {
    let claim = state
        .try_claim_metadata_refresh(item_id)
        .ok_or_else(|| AppError::Conflict("该项目正在刷新".into()))?;
    state
        .jobs
        .clone()
        .run_owned(async move {
            let _claim = claim;
            let _permit = state.acquire_metadata_refresh_permit().await?;
            let row = refresh_target(&state, item_id)
                .await?
                .ok_or_else(|| AppError::NotFound("媒体项目不存在".into()))?;
            if !matches!(row.r#type.as_str(), "Movie" | "Episode") || row.play_path().is_none() {
                return Err(AppError::ValidationError(
                    "请选择有媒体源的电影或单集".into(),
                ));
            }
            let options = ProbeOptions {
                force_reprobe: true,
                prefer_mediainfo_sidecar: false,
                persist_media_info_mode: state
                    .runtime_config
                    .read()
                    .await
                    .enhancements
                    .persist_media_info_mode,
            };
            let written = state
                .service
                .probe
                .probe(&row, options)
                .await
                .map_err(|error| {
                    tracing::warn!(item_id, %error, "Manual media probe failed");
                    AppError::BadGateway("媒体探测失败，请检查媒体源和服务器日志".into())
                })?;
            if !written {
                return Err(AppError::Conflict("媒体源已变化，未保存探测结果".into()));
            }
            state
                .media_cache
                .invalidate_media_entities_and_versions(&[row.entity_id], &[item_id])
                .await;
            crate::runtime::broadcast_library_changed(
                &state.ws,
                &[],
                &[],
                &[item_id.to_string()],
                &[],
            );
            Ok(())
        })
        .await
}

pub async fn refresh(state: Metadata, item_id: i64, q: RefreshQuery) -> AppResult<()> {
    if q.probe_only {
        return probe_only(state, item_id).await;
    }
    let (replace_metadata, replace_images) = q.replacement_flags();
    let Some(refresh_claim) = state.try_claim_metadata_refresh(item_id) else {
        return Ok(());
    };
    if let Some(collection) = emby_db::repo::collections::get_by_id(&state.db, item_id).await? {
        refresh_collection_with_cache_policy(
            state,
            collection,
            replace_images,
            replace_metadata || replace_images,
            refresh_claim,
            false,
        )
        .await?;
        return Ok(());
    }

    if emby_db::repo::libraries::get_by_id(&state.db, item_id)
        .await?
        .is_some_and(|lib| lib.is_virtual())
    {
        return Ok(());
    }

    let Some(row) = refresh_target(&state, item_id).await? else {
        // Emby treats a refresh for an item that disappeared between the
        // caller's query and its refresh request as a successful no-op.
        return Ok(());
    };
    let (lib_opts, mut provider_cfg) =
        refresh_library_config(&state.service, row.library_id).await?;
    if replace_metadata || replace_images {
        provider_cfg.providers = provider_cfg.providers.with_task_scoped_refresh();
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
    pub probe_only: bool,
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

fn select_collection_image<'a>(
    images: &'a [emby_metadata::provider::RemoteImageResult],
    kind: &str,
    language: &str,
) -> Option<&'a emby_metadata::provider::RemoteImageResult> {
    emby_scraping::scraper::best_remote_image(images, kind, language, 0)
}

pub(super) async fn refresh_collection(
    state: Metadata,
    collection: emby_db::models::CollectionRow,
    replace_images: bool,
    refresh_claim: emby_core::concurrency::InflightGuard<i64>,
    identify: bool,
) -> AppResult<()> {
    refresh_collection_with_cache_policy(
        state,
        collection,
        replace_images,
        replace_images || identify,
        refresh_claim,
        identify,
    )
    .await
}

async fn refresh_collection_with_cache_policy(
    state: Metadata,
    collection: emby_db::models::CollectionRow,
    replace_images: bool,
    bypass_cache: bool,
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
    let mut cfg = metadata_provider_config(&state.service, &Value::Null).await?;
    if bypass_cache {
        cfg.providers = cfg.providers.without_response_cache();
    }
    let tmdb = cfg.providers.tmdb;
    let language = cfg.language;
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
        Ok(tmdb)
    }, move |state, provider| async move {
        let result = async {
            let _permit = state.acquire_metadata_refresh_permit().await?;
            let metadata = provider.get_collection_metadata(&tmdb_id, Some(&language)).await?;
            let existing = if replace_images {
                Vec::new()
            } else {
                emby_db::repo::images::list_owner_image_tags(
                    &state.db, "Collection", &[collection_id],
                ).await?
            };
            let missing = |kind: &str| {
                !existing.iter().any(|(_, name, _)| name.eq_ignore_ascii_case(kind))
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
                if let Some(image) = select_collection_image(&images, kind, &language)
                    && let Err(error) = state.remote.change(
                        ImageOwner {storage_type: "Collection", storage_id: collection_id}, kind,
                        ImageChange::Refresh { url: image.url.clone(), tmdb_id: tmdb_id.clone(), replace: replace_images }, None,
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

#[cfg(test)]
mod tests {
    use emby_metadata::provider::RemoteImageResult;

    use super::select_collection_image;

    fn img(kind: &str, url: &str, language: Option<&str>, rating: f64) -> RemoteImageResult {
        RemoteImageResult {
            url: url.into(),
            thumbnail_url: None,
            image_type: kind.into(),
            width: Some(1920),
            height: Some(1080),
            language: language.map(str::to_string),
            provider_name: "TheMovieDb".into(),
            rating: Some(rating),
            vote_count: Some(20),
        }
    }

    #[test]
    fn box_set_refresh_selects_best_ranked_remote_image_instead_of_first_match() {
        let images = [
            img("Primary", "https://img/en-first.jpg", Some("en"), 9.5),
            img("Primary", "https://img/zh-low.jpg", Some("zh"), 6.0),
            img("Primary", "https://img/zh-high.jpg", Some("zh"), 8.5),
            img("Backdrop", "https://img/bg-en-first.jpg", Some("en"), 9.0),
            img("Backdrop", "https://img/bg-textless.jpg", None, 7.0),
        ];

        assert_eq!(
            select_collection_image(&images, "Primary", "zh-CN").map(|i| i.url.as_str()),
            Some("https://img/zh-high.jpg")
        );
        assert_eq!(
            select_collection_image(&images, "Backdrop", "zh-CN").map(|i| i.url.as_str()),
            Some("https://img/bg-textless.jpg")
        );
    }
}
