use super::*;
use crate::media_io::{LocalFileProbe, image_unavailable_response, probe_local_file};
use bytes::Bytes;
use emby_app::image_store::ImageStoreContext;

pub(super) async fn list_person_images(
    state: &ArtworkRoutes,
    user_id: Uuid,
    person_id: &str,
) -> ApiResult<Json<Vec<Value>>> {
    let Some(record) =
        find_person_record_for_user(state.assets.catalog_access(), user_id, person_id)
            .await
            .map_err(emby_app::AppError::from)?
    else {
        return Err(ApiError::NotFound(format!("Item {person_id} not found")));
    };
    let mut path = record.image_url.as_deref();
    if let (Some(local), Some(_)) = (&record.image_path, &record.person.primary_image_tag) {
        match probe_local_file(FsPath::new(local)).await {
            LocalFileProbe::File(_) => path = None,
            LocalFileProbe::Missing if path.is_none() => {
                clear_missing_portrait(&state.assets, &record).await;
            }
            LocalFileProbe::Missing => {}
            LocalFileProbe::Unavailable(error) => {
                tracing::warn!(path = %local, %error, "Cannot inspect person image");
                return Err(ApiError::plain_text_status(
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    "Image temporarily unavailable",
                ));
            }
        }
    }
    let path = path
        .map(str::to_owned)
        .unwrap_or_else(|| format!("/Items/{person_id}/Images/Primary"));
    Ok(Json(vec![json!({
        "ImageType": "Primary",
        "Path": path,
        "Size": 0,
    })]))
}

pub(crate) async fn serve_person_image(
    state: &ArtworkRoutes,
    user_id: Uuid,
    principal: AccessPrincipal,
    mut record: emby_catalog::people::PersonRecord,
    include_body: bool,
    q: &ImageQuery,
    request_headers: &HeaderMap,
) -> Response {
    let Some(person_id) = record.person.public_id.clone() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let allow_remote_and_writes = !matches!(principal, AccessPrincipal::AnonymousImage);
    // Only a concurrent portrait change needs a second read. Pin the selected
    // identity even when the original route used a historical credit name.
    for attempt in 0..2 {
        if let (Some(path), Some(tag)) = (
            record.image_path.as_deref(),
            record.person.primary_image_tag.as_deref(),
        ) {
            let file = FsPath::new(path);
            let mime = file
                .extension()
                .and_then(|extension| extension.to_str())
                .map(format_to_mime)
                .unwrap_or("image/jpeg");
            let outcome = serve_local_image_file(
                state,
                principal,
                file,
                tag,
                mime,
                include_body,
                q,
                request_headers,
            )
            .await;
            match outcome {
                LocalImageOutcome::Served(response) => return response,
                LocalImageOutcome::Unavailable(error) => {
                    return image_unavailable_response(path, "portrait_read", &error);
                }
                LocalImageOutcome::Missing if !allow_remote_and_writes => {
                    return (StatusCode::NOT_FOUND, "Image not found").into_response();
                }
                LocalImageOutcome::Missing if record.image_url.is_none() => {
                    clear_missing_portrait(&state.assets, &record).await;
                }
                LocalImageOutcome::Missing => {}
            }
        }
        // Unauthenticated image requests may read already-cached local portraits
        // but must never trigger outbound remote fetches, placeholder disk
        // writes, or database mutations.
        if !allow_remote_and_writes {
            return (StatusCode::NOT_FOUND, "Image not found").into_response();
        }

        let Some(image_url) = record.image_url else {
            let seed = record
                .person
                .id
                .as_deref()
                .or(record.person.name.as_deref())
                .unwrap_or(&person_id);
            let tag = stable_tag(&format!("person-primary:{seed}"));
            return person_placeholder_image_response(
                state,
                principal,
                &tag,
                include_body,
                q,
                request_headers,
            )
            .await;
        };
        // Keep the exact missing path and tag for compare-and-set publication.
        let remote = RemotePortrait {
            identity_key: record.person.id,
            image_path: record.image_path,
            image_url,
            primary_image_tag: record.person.primary_image_tag,
        };
        match serve_remote_portrait(state, principal, &remote, include_body, q, request_headers)
            .await
        {
            Ok(Some(response)) => return response,
            Ok(None) if attempt == 0 => {
                record = match find_person_record_for_user(
                    state.assets.catalog_access(),
                    user_id,
                    &person_id,
                )
                .await
                {
                    Ok(Some(current)) => current,
                    Ok(None) => return (StatusCode::NOT_FOUND, "Image not found").into_response(),
                    Err(error) => {
                        return crate::ApiError::from(emby_app::AppError::from(error))
                            .into_response();
                    }
                };
            }
            Ok(None) => break,
            Err(error) => return error.into_response(),
        }
    }
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "Portrait changed during download",
    )
        .into_response()
}

/// None asks the caller to resolve a newer source after dropping the download lock.
async fn serve_remote_portrait(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    remote: &RemotePortrait,
    include_body: bool,
    q: &ImageQuery,
    request_headers: &HeaderMap,
) -> ApiResult<Option<Response>> {
    let tag = remote.cache_tag();
    let cache_control = image_cache_control_for_query(q, &tag);
    let transform = query_has_dimension_bounds(q) || q.format.is_some() || q.quality.is_some();
    let needs_bytes = include_body || transform;
    if !transform
        && remote.image_path.is_none()
        && remote.primary_image_tag.is_some()
        && let Some(response) =
            not_modified_image_response_with_cache_control(request_headers, &tag, cache_control)
    {
        return Ok(Some(response));
    }

    let download_guard = if needs_bytes {
        let download_lock = state
            .images
            .remote
            .remote_image_download_lock(remote_person_download_key(remote));
        let guard = download_lock.lock_owned().await;
        // Another request may have finished before we reached the lock, even
        // restoring a shared blob without changing any of the database fields.
        if !remote.is_current(&state.assets).await? {
            return Ok(None);
        }
        if let Some(path) = remote.image_path.as_deref()
            && matches!(
                probe_local_file(FsPath::new(path)).await,
                LocalFileProbe::File(_)
            )
        {
            return Ok(None);
        }
        Some(guard)
    } else {
        None
    };

    let download_permit = state
        .images
        .remote
        .acquire_remote_image_download_permit()
        .await?;
    let method = if needs_bytes {
        reqwest::Method::GET
    } else {
        reqwest::Method::HEAD
    };
    let response = request_portrait(state, method, &remote.image_url).await?;
    if !needs_bytes {
        return Ok(Some(portrait_head_response(&response, &tag, cache_control)));
    }

    let bytes = read_remote_image_bytes(response).await.map_err(|error| {
        tracing::warn!(%error, "Failed to read remote person image");
        ApiError::plain_text_status(
            axum::http::StatusCode::BAD_GATEWAY,
            "Failed to read remote image",
        )
    })?;
    drop(download_permit);
    let bytes = Bytes::from(bytes);
    let (width, height) = state
        .assets
        .validate_image(bytes.clone())
        .await
        .map_err(|error| {
            tracing::warn!(%error, "Rejecting invalid or corrupt remote person portrait");
            ApiError::plain_text_status(axum::http::StatusCode::BAD_GATEWAY, "Invalid remote image")
        })?;

    // Fresh bytes retain their content identity even when publication fails.
    let mime = format_to_mime(infer_image_format(&bytes));
    let guard = download_guard
        .ok_or_else(|| ApiError::InternalError("Missing portrait download guard".into()))?;
    let (content_tag, published) = remote
        .publish_bytes(&state.assets, bytes.clone(), mime, guard)
        .await?;
    match published {
        Ok(true) => {}
        Ok(false) => return Ok(None),
        Err(error) => {
            tracing::warn!(person = ?remote.identity_key, %error, "Cannot cache remote portrait");
        }
    }
    let dims = positive_dimensions(width, height);
    if let Some(dims) = dims {
        state.cache_image_dimensions(content_tag.clone(), dims);
    }

    let PreparedImageVariant {
        plan,
        key,
        etag_tag,
        cache_control,
    } = match PreparedImageVariant::prepare(dims, mime, &content_tag, q, request_headers) {
        Ok(variant) => variant,
        Err(response) => return Ok(Some(*response)),
    };
    let Some(key) = key else {
        return Ok(Some(image_bytes_response(
            bytes,
            mime,
            &etag_tag,
            cache_control,
            include_body,
        )));
    };
    let result = render_or_fetch_cached_variant(
        state,
        principal,
        key,
        plan.output_mime(mime),
        include_body,
        None,
        move || render_bytes_with_plan(Vec::from(bytes), mime, plan),
    )
    .await;
    Ok(Some(match result {
        Ok(hit) => hit.into_image_response(&etag_tag, cache_control, include_body),
        Err(error) => shared_render_error_response("remote portrait", error),
    }))
}

fn portrait_head_response(
    response: &reqwest::Response,
    tag: &str,
    cache_control: &'static str,
) -> Response {
    let mime = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("image/jpeg");
    let length = response
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    image_response_builder(mime, tag, cache_control, length)
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn request_portrait(
    state: &ArtworkRoutes,
    method: reqwest::Method,
    url: &str,
) -> ApiResult<reqwest::Response> {
    match send_remote_image_request(&state.images.remote, method, url).await {
        Ok(response) if response.status().is_success() => return Ok(response),
        Ok(response) if response.status() == reqwest::StatusCode::NOT_FOUND => {
            return Err(ApiError::plain_text_status(
                axum::http::StatusCode::NOT_FOUND,
                "Image not found",
            ));
        }
        Ok(response) => {
            tracing::warn!(status = %response.status(), "Remote portrait request failed");
        }
        Err(error @ emby_app::AppError::ValidationError(_)) => return Err(error.into()),
        Err(error) => tracing::warn!(%error, "Failed to fetch remote person image"),
    }
    Err(ApiError::plain_text_status(
        axum::http::StatusCode::BAD_GATEWAY,
        "Failed to fetch remote image",
    ))
}

pub(super) fn remote_person_download_key(remote: &RemotePortrait) -> String {
    let identity = remote.identity_key.as_deref().unwrap_or(&remote.image_url);
    stable_tag(&format!("remote-person:{identity}:{}", remote.image_url))
}

async fn person_placeholder_image_response(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    tag: &str,
    include_body: bool,
    q: &ImageQuery,
    request_headers: &HeaderMap,
) -> Response {
    render_cached_placeholder_image(
        state,
        principal,
        PlaceholderImage::Person(tag.to_owned()),
        tag,
        q,
        request_headers,
        include_body,
    )
    .await
}
