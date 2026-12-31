use super::*;
use crate::media_io::{
    LocalFileProbe, image_unavailable_response, is_image_data_error, probe_local_file,
};
use crate::state::SharedRenderError;
use emby_app::artwork::assets::StoredImage as ImageRow;
use emby_core::state::MediaResourceKind;

use futures_util::StreamExt;
use std::io::{self, ErrorKind};
use std::sync::Arc;

pub(crate) async fn list_item_images(
    State(state): State<ArtworkRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    let Some(request_id) = parse_media_id(&id) else {
        return list_person_images(&state, auth.user_id, &id).await;
    };
    if resolve_media_resource_kind_cached(&state.assets.resources, request_id).await?
        == Some(MediaResourceKind::Person)
    {
        return list_person_images(&state, auth.user_id, &id).await;
    }
    let read =
        require_image_owner_access(&state.assets, auth.principal(), auth.is_admin, request_id)
            .await?;
    let rows = listed_owner_images(&state, read).await?;
    let items: Vec<Value> = futures_util::stream::iter(rows)
        .map(|image| {
            let state = &state;
            async move { image.info(state).await }
        })
        .buffered(8)
        .collect()
        .await;
    if items.is_empty() && read.storage_type == "Library" {
        Ok(Json(vec![json!({
            "ImageType": "Primary",
            "Path": format!("/Items/{request_id}/Images/Primary"),
            "Size": 0,
        })]))
    } else {
        Ok(Json(items))
    }
}

struct ListedImage {
    row: ImageRow,
    available: bool,
}

impl ListedImage {
    async fn info(&self, state: &ArtworkRoutes) -> Value {
        let row = &self.row;
        // Emby exposes ImageInfo.Size as its DTO default for readable artwork.
        let mut item = json!({
            "ImageType": row.image_type,
            "Path": row.path,
            "Size": if self.available { 0 } else { row.size.unwrap_or(0) },
        });
        if image_info_includes_index(&row.image_type) {
            item["ImageIndex"] = json!(row.image_index);
        }
        if !self.available {
            return item;
        }
        if let Some(filename) = local_image_filename(&row.path) {
            item["Filename"] = Value::String(filename);
        }
        if let Some((width, height)) = image_info_dimensions(state, row).await {
            item["Height"] = json!(height);
            item["Width"] = json!(width);
        }
        item
    }
}

async fn inspect_owner_images(
    state: &ArtworkRoutes,
    read: emby_app::artwork::assets::ImageRead,
) -> ApiResult<(Vec<ListedImage>, Vec<ImageRow>)> {
    let rows = state.assets.list(read).await?;
    let mut listed = Vec::with_capacity(rows.len());
    let mut missing = Vec::new();
    for delivered in rows {
        let row = delivered.image;
        let available = match probe_local_file(FsPath::new(&row.path)).await {
            LocalFileProbe::File(_) => true,
            LocalFileProbe::Missing => {
                missing.push(row);
                continue;
            }
            LocalFileProbe::Unavailable(error) => {
                tracing::warn!(path = %row.path, %error, "Cannot inspect stored image path");
                false
            }
        };
        listed.push(ListedImage { row, available });
    }
    Ok((listed, missing))
}

async fn listed_owner_images(
    state: &ArtworkRoutes,
    read: emby_app::artwork::assets::ImageRead,
) -> ApiResult<Vec<ListedImage>> {
    let (listed, missing) = inspect_owner_images(state, read).await?;
    if missing.is_empty() {
        return Ok(listed);
    }

    state.assets.prune_missing(*read, &missing).await;
    // Deletion compacts indexes. Even a failed comparison can mean another
    // request already deleted or replaced the row, so read one final snapshot.
    let (current, _) = inspect_owner_images(state, read).await?;
    Ok(current)
}

pub(super) fn image_info_includes_index(image_type: &str) -> bool {
    image_type.eq_ignore_ascii_case("Backdrop")
}

pub(super) fn local_image_filename(path: &str) -> Option<String> {
    (!path.starts_with("http://") && !path.starts_with("https://"))
        .then(|| FsPath::new(path).file_name()?.to_str().map(str::to_owned))
        .flatten()
}

pub(super) async fn image_info_dimensions(
    state: &ArtworkRoutes,
    row: &ImageRow,
) -> Option<(i32, i32)> {
    match (row.width, row.height) {
        (Some(width), Some(height)) if width > 0 && height > 0 => Some((width, height)),
        _ => {
            if let Some((width, height)) = state.cached_image_dimensions(&row.tag) {
                return Some((i32::try_from(width).ok()?, i32::try_from(height).ok()?));
            }
            let (width, height) = state
                .read_image_dimensions(PathBuf::from(&row.path))
                .await
                .ok()?;
            state.cache_image_dimensions(row.tag.clone(), (width, height));
            Some((i32::try_from(width).ok()?, i32::try_from(height).ok()?))
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct ItemImagePath {
    id: String,
    image_type: String,
    #[serde(default)]
    index: i32,
    tag: Option<String>,
    format: Option<String>,
    max_width: Option<String>,
    max_height: Option<String>,
    // Emby also sends playback percentages and unplayed counts, which we ignore.
}

pub(crate) async fn serve_item_image(
    method: Method,
    State(state): State<ArtworkRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    headers: HeaderMap,
    Path(path): Path<ItemImagePath>,
    Query(mut q): Query<ImageQuery>,
) -> Response {
    if let (Some(tag), Some(format), Some(width), Some(height)) =
        (path.tag, path.format, path.max_width, path.max_height)
    {
        q = q.with_path_options(tag, format, width, height);
    }
    serve_image(
        &state,
        auth.principal(),
        auth.is_admin,
        (&path.id, &path.image_type, path.index),
        q,
        &headers,
        method != Method::HEAD,
    )
    .await
}

pub(super) async fn serve_image(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    is_admin: bool,
    (id, image_type, index): (&str, &str, i32),
    q: ImageQuery,
    request_headers: &HeaderMap,
    include_body: bool,
) -> Response {
    let Some(canonical_type) = parse_known_image_type(image_type) else {
        return missing_image_response(id, image_type.trim(), include_body);
    };
    if index < 0 {
        return missing_image_response(id, canonical_type, include_body);
    }
    let q = q.normalized();
    let Some(item_id) = parse_media_id(id) else {
        return serve_unresolved_item_image(
            state,
            principal,
            id,
            include_body,
            &q,
            request_headers,
        )
        .await;
    };
    let kind = match resolve_media_resource_kind_cached(&state.assets.resources, item_id).await {
        Ok(Some(MediaResourceKind::Person)) => {
            return serve_unresolved_item_image(
                state,
                principal,
                id,
                include_body,
                &q,
                request_headers,
            )
            .await;
        }
        Ok(Some(MediaResourceKind::ExternalListItem)) => {
            if let Some(response) = serve_external_list_item_image(
                state,
                principal,
                is_admin,
                (item_id, canonical_type, index),
                &q,
                request_headers,
                include_body,
            )
            .await
            {
                return response;
            }
            return serve_unresolved_item_image(
                state,
                principal,
                id,
                include_body,
                &q,
                request_headers,
            )
            .await;
        }
        Ok(None) => {
            return serve_unresolved_item_image(
                state,
                principal,
                id,
                include_body,
                &q,
                request_headers,
            )
            .await;
        }
        Ok(Some(kind)) => kind,
        Err(error) => return crate::ApiError::from(error).into_response(),
    };

    let request = ItemImageRequest {
        state,
        principal,
        is_admin,
        q: &q,
        request_headers,
        include_body,
    };
    let result = if kind == MediaResourceKind::MediaVersion {
        request
            .serve_media_version(item_id, id, canonical_type, index)
            .await
    } else {
        request
            .serve_owner(kind, item_id, id, canonical_type, index)
            .await
    };
    result.unwrap_or_else(IntoResponse::into_response)
}

struct ItemImageRequest<'a> {
    state: &'a ArtworkRoutes,
    principal: AccessPrincipal,
    is_admin: bool,
    q: &'a ImageQuery,
    request_headers: &'a HeaderMap,
    include_body: bool,
}

impl ItemImageRequest<'_> {
    async fn serve_media_version(
        &self,
        item_id: i64,
        id: &str,
        image_type: &str,
        index: i32,
    ) -> ApiResult<Response> {
        let not_found = || ApiError::NotFound(format!("Item or library {item_id} not found"));
        let cache_epoch = self.state.assets.media_cache.catalog_media_cache_epoch();
        let target = if let Some(cached) =
            self.state
                .cached_media_version_image_target(item_id, image_type, index, cache_epoch)
        {
            cached
        } else {
            let target = Arc::new(
                self.state
                    .assets
                    .version(item_id, image_type, index)
                    .await?
                    .ok_or_else(not_found)?,
            );
            if self.state.assets.media_cache.catalog_media_cache_epoch() == cache_epoch {
                self.state.cache_media_version_image_target(
                    item_id,
                    image_type,
                    index,
                    Arc::clone(&target),
                    cache_epoch,
                );
            }
            target
        };
        match self.principal {
            AccessPrincipal::User(user_id) => {
                let access = crate::access::UserAccessContext::load(
                    self.state.assets.catalog_access(),
                    user_id,
                )
                .await
                .map_err(emby_app::AppError::from)?;
                if !access.can_view_item_fields(
                    target.library_id,
                    &target.item_type,
                    target.official_rating.as_deref(),
                    &target.tags,
                ) {
                    return Err(not_found());
                }
            }
            AccessPrincipal::UnboundAdminApiKey | AccessPrincipal::AnonymousImage => {
                if !can_access_library(
                    self.state.assets.catalog_access(),
                    Uuid::nil(),
                    target.library_id,
                )
                .await
                .map_err(emby_app::AppError::from)?
                {
                    return Err(not_found());
                }
            }
        }
        if image_type.eq_ignore_ascii_case("Chapter")
            && let Some(response) = serve_chapter_image(
                self.state,
                self.principal,
                item_id,
                index,
                self.q,
                self.request_headers,
                self.include_body,
            )
            .await?
        {
            return Ok(response);
        }
        if let Some(ref img) = target.image {
            if let Some(response) = self.serve_row("Entity", img).await {
                return Ok(response);
            }
            self.state
                .evict_cached_media_version_image_target(item_id, image_type, index);
        }
        Ok(missing_owned_image_response_for_type(
            "Item",
            Some(&target.item_type),
            id,
            image_type,
            self.include_body,
        ))
    }

    async fn serve_owner(
        &self,
        kind: MediaResourceKind,
        item_id: i64,
        id: &str,
        image_type: &str,
        index: i32,
    ) -> ApiResult<Response> {
        let owner = require_image_owner_access_for_kind(
            &self.state.assets,
            self.principal,
            self.is_admin,
            item_id,
            Some(kind),
        )
        .await?;
        let row = self
            .state
            .assets
            .owner_image(owner, image_type, index)
            .await?;
        if let Some(img) = row
            && let Some(mut response) = self.serve_row(owner.storage_type, &img).await
        {
            // Original, resized, transcoded and conditional GET/HEAD responses
            // all return through this point after authorization.
            if img.is_generated_cover {
                let headers = response.headers_mut();
                headers.insert(
                    header::CACHE_CONTROL,
                    axum::http::HeaderValue::from_static("private, no-cache"),
                );
                headers.append(
                    header::VARY,
                    axum::http::HeaderValue::from_static(
                        "X-Emby-Token, X-Emby-Authorization, Authorization",
                    ),
                );
            }
            return Ok(response);
        }
        if owner.storage_type == "Library" {
            if index != 0 || !image_type.eq_ignore_ascii_case("Primary") {
                return Ok(missing_image_response(id, image_type, self.include_body));
            }
            return Ok(fallback_library_image_response(
                self.state,
                self.principal,
                owner.storage_id,
                self.include_body,
                self.q,
                self.request_headers,
            )
            .await);
        }
        Ok(missing_owned_image_response_for_type(
            owner.storage_type,
            None,
            id,
            image_type,
            self.include_body,
        ))
    }

    async fn serve_row(&self, owner_type: &'static str, img: &ImageRow) -> Option<Response> {
        match serve_stored_image_row(
            self.state,
            self.principal,
            img,
            self.q,
            self.request_headers,
            self.include_body,
        )
        .await
        {
            StoredImageOutcome::Served(response) => Some(response),
            StoredImageOutcome::Missing => {
                if !matches!(self.principal, AccessPrincipal::AnonymousImage) {
                    self.state
                        .assets
                        .prune_missing(
                            ImageOwner {
                                storage_type: owner_type,
                                storage_id: img.item_id,
                            },
                            std::slice::from_ref(img),
                        )
                        .await;
                }
                None
            }
        }
    }
}

fn attach_nosniff_header(response: &mut Response) {
    if response.status() == StatusCode::OK {
        response.headers_mut().insert(
            header::X_CONTENT_TYPE_OPTIONS,
            axum::http::HeaderValue::from_static("nosniff"),
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve_memory_external_artwork(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    bytes: bytes::Bytes,
    mime: &'static str,
    content_tag: &str,
    dimensions: Option<(u32, u32)>,
    q: &ImageQuery,
    request_headers: &HeaderMap,
    include_body: bool,
) -> Response {
    if let Some(dims) = dimensions {
        state.cache_image_dimensions(content_tag.to_owned(), dims);
    }
    let PreparedImageVariant {
        plan,
        key,
        etag_tag,
        cache_control,
    } = match PreparedImageVariant::prepare(dimensions, mime, content_tag, q, request_headers) {
        Ok(variant) => variant,
        Err(response) => return *response,
    };
    let mut response = match key {
        None => image_bytes_response(bytes, mime, &etag_tag, cache_control, include_body),
        Some(key) => {
            match render_or_fetch_cached_variant(
                state,
                principal,
                key,
                plan.output_mime(mime),
                include_body,
                None,
                move || render_bytes_with_plan(Vec::from(bytes), mime, plan),
            )
            .await
            {
                Ok(hit) => hit.into_image_response(&etag_tag, cache_control, include_body),
                Err(error) => shared_render_error_response("external artwork", error),
            }
        }
    };
    attach_nosniff_header(&mut response);
    response
}

async fn serve_cached_file_external_artwork(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    remote_url: &str,
    cached: emby_app::artwork::remote::CachedExternalArtwork,
    q: &ImageQuery,
    request_headers: &HeaderMap,
    include_body: bool,
) -> Option<Response> {
    if let Some(dims) = cached.dimensions {
        state.cache_image_dimensions(cached.content_tag.clone(), dims);
    }
    match serve_local_image_file(
        state,
        principal,
        &cached.path,
        &cached.content_tag,
        cached.mime,
        include_body,
        q,
        request_headers,
    )
    .await
    {
        LocalImageOutcome::Served(mut response) => {
            attach_nosniff_header(&mut response);
            Some(response)
        }
        LocalImageOutcome::Missing => {
            state
                .images
                .remote
                .invalidate_external_artwork(remote_url, &cached.content_tag);
            None
        }
        LocalImageOutcome::Unavailable(error) => Some(image_unavailable_response(
            &cached.path.to_string_lossy(),
            "external_cache_read",
            &error,
        )),
    }
}

pub(super) async fn serve_external_artwork_url(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    remote_url: &str,
    q: &ImageQuery,
    request_headers: &HeaderMap,
    include_body: bool,
    (policy, now): (
        emby_app::artwork::remote::ExternalArtworkCachePolicy,
        std::time::SystemTime,
    ),
) -> Response {
    use emby_app::artwork::remote::{ExternalArtworkFetchOutcome, ExternalArtworkSource};
    for _ in 0..2 {
        let outcome = match state
            .images
            .remote
            .load_or_fetch_external_artwork_with_policy(
                &state.assets.cache_dir,
                remote_url,
                policy,
                now,
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(
                error @ (emby_app::AppError::ValidationError(_)
                | emby_app::AppError::ServiceUnavailable(_)),
            ) => return ApiError::from(error).into_response(),
            Err(error) => {
                tracing::warn!(%error, "Failed to fetch external virtual artwork");
                return (StatusCode::BAD_GATEWAY, "Failed to fetch remote image").into_response();
            }
        };
        let source = match outcome {
            ExternalArtworkFetchOutcome::Ready(source) => source,
            ExternalArtworkFetchOutcome::UpstreamError { status } => {
                let code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
                return super::remote::map_upstream_remote_image_error_status(code);
            }
            ExternalArtworkFetchOutcome::InvalidImage => {
                return ApiError::ValidationError(
                    "Remote resource is not a supported raster image".into(),
                )
                .into_response();
            }
        };
        match source {
            ExternalArtworkSource::File(cached) => {
                if let Some(response) = serve_cached_file_external_artwork(
                    state,
                    principal,
                    remote_url,
                    cached,
                    q,
                    request_headers,
                    include_body,
                )
                .await
                {
                    return response;
                }
            }
            ExternalArtworkSource::Memory {
                bytes,
                mime,
                content_tag,
                dimensions,
            } => {
                return serve_memory_external_artwork(
                    state,
                    principal,
                    bytes,
                    mime,
                    &content_tag,
                    dimensions,
                    q,
                    request_headers,
                    include_body,
                )
                .await;
            }
        }
    }
    (StatusCode::BAD_GATEWAY, "Failed to serve remote image").into_response()
}

async fn serve_external_list_item_image(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    is_admin: bool,
    (item_id, image_type, index): (i64, &str, i32),
    q: &ImageQuery,
    request_headers: &HeaderMap,
    include_body: bool,
) -> Option<Response> {
    // Full ACL check MUST complete before reading cache or returning 304.
    let (remote_url, _item_tag) = match state
        .assets
        .external(principal, is_admin, item_id, image_type, index)
        .await
    {
        Ok(ExternalArtwork::Unknown) => return None,
        Ok(ExternalArtwork::Missing) => {
            return Some(missing_image_response(
                &item_id.to_string(),
                image_type,
                include_body,
            ));
        }
        Ok(ExternalArtwork::Remote(url, tag)) => (url, tag),
        Err(e) => return Some(ApiError::from(e).into_response()),
    };
    Some(
        serve_external_artwork_url(
            state,
            principal,
            &remote_url,
            q,
            request_headers,
            include_body,
            (
                emby_app::artwork::remote::ExternalArtworkCachePolicy::default(),
                std::time::SystemTime::now(),
            ),
        )
        .await,
    )
}

pub(super) async fn serve_unresolved_item_image(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    id: &str,
    include_body: bool,
    q: &ImageQuery,
    request_headers: &HeaderMap,
) -> Response {
    let user_id = match principal {
        AccessPrincipal::User(uid) => uid,
        AccessPrincipal::UnboundAdminApiKey | AccessPrincipal::AnonymousImage => Uuid::nil(),
    };
    let record = match find_person_record_for_user(state.assets.catalog_access(), user_id, id).await
    {
        Ok(Some(record)) => record,
        Ok(None) => return unresolved_item_image_response(id, include_body),
        Err(error) => {
            return crate::ApiError::from(emby_app::AppError::from(error)).into_response();
        }
    };
    let response = serve_person_image(
        state,
        user_id,
        principal,
        record,
        include_body,
        q,
        request_headers,
    )
    .await;
    if response.status() == StatusCode::NOT_FOUND
        && !matches!(principal, AccessPrincipal::AnonymousImage)
    {
        return unresolved_item_image_response(id, include_body);
    }
    response
}

pub(crate) enum StoredImageOutcome {
    Served(Response),
    Missing,
}

pub(super) enum LocalImageOutcome {
    Served(Response),
    Missing,
    Unavailable(io::Error),
}

pub(crate) async fn serve_stored_image_row(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    img: &ImageRow,
    q: &ImageQuery,
    request_headers: &HeaderMap,
    include_body: bool,
) -> StoredImageOutcome {
    let source = ImageFile {
        path: FsPath::new(&img.path),
        tag: &img.tag,
        mime: img
            .format
            .as_deref()
            .map(format_to_mime)
            .unwrap_or("image/jpeg"),
        row: Some(img),
    };
    match source
        .serve(state, principal, q, request_headers, include_body)
        .await
    {
        LocalImageOutcome::Served(response) => StoredImageOutcome::Served(response),
        LocalImageOutcome::Missing => StoredImageOutcome::Missing,
        LocalImageOutcome::Unavailable(error) => StoredImageOutcome::Served(
            image_unavailable_response(&img.path, "original_read", &error),
        ),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn serve_local_image_file(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    path: &FsPath,
    tag: &str,
    source_mime: &'static str,
    include_body: bool,
    q: &ImageQuery,
    request_headers: &HeaderMap,
) -> LocalImageOutcome {
    ImageFile {
        path,
        tag,
        mime: source_mime,
        row: None,
    }
    .serve(state, principal, q, request_headers, include_body)
    .await
}

struct ImageFile<'a> {
    path: &'a FsPath,
    tag: &'a str,
    mime: &'static str,
    row: Option<&'a ImageRow>,
}

pub(super) fn positive_dimensions(width: Option<i32>, height: Option<i32>) -> Option<(u32, u32)> {
    width
        .zip(height)
        .filter(|&(w, h)| w > 0 && h > 0)
        .map(|(w, h)| (w as u32, h as u32))
}

impl ImageFile<'_> {
    async fn dimensions(
        &self,
        state: &ArtworkRoutes,
        principal: AccessPrincipal,
        q: &ImageQuery,
    ) -> Result<Option<(u32, u32)>, image::ImageError> {
        let stored = self
            .row
            .and_then(|row| positive_dimensions(row.width, row.height));
        if stored.is_some() || !query_needs_source_dimensions(self.mime, q) {
            return Ok(stored);
        }
        if let Some(dims) = state.cached_image_dimensions(self.tag) {
            return Ok(Some(dims));
        }

        let dims = state.read_image_dimensions(self.path.to_path_buf()).await?;
        state.cache_image_dimensions(self.tag.to_owned(), dims);
        if let Some(row) = self.row
            && !matches!(principal, AccessPrincipal::AnonymousImage)
        {
            backfill_dimensions(&state.assets, row, dims);
        }
        Ok(Some(dims))
    }

    fn header_error(&self, error: image::ImageError) -> LocalImageOutcome {
        match error {
            image::ImageError::IoError(error) if error.kind() == ErrorKind::NotFound => {
                LocalImageOutcome::Missing
            }
            image::ImageError::IoError(error) if !is_image_data_error(error.kind()) => {
                match self.row {
                    Some(row) => LocalImageOutcome::Served(image_unavailable_response(
                        &row.path,
                        "header_read",
                        &error,
                    )),
                    None => LocalImageOutcome::Unavailable(error),
                }
            }
            error => LocalImageOutcome::Served(crate::media_io::image_render_error_response(
                &self.path.to_string_lossy(),
                error,
            )),
        }
    }

    async fn serve(
        &self,
        state: &ArtworkRoutes,
        principal: AccessPrincipal,
        q: &ImageQuery,
        request_headers: &HeaderMap,
        include_body: bool,
    ) -> LocalImageOutcome {
        let dims = match self.dimensions(state, principal, q).await {
            Ok(dims) => dims,
            Err(error) => return self.header_error(error),
        };
        let PreparedImageVariant {
            plan,
            key,
            etag_tag,
            cache_control,
        } = match PreparedImageVariant::prepare(dims, self.mime, self.tag, q, request_headers) {
            Ok(variant) => variant,
            Err(response) => return LocalImageOutcome::Served(*response),
        };
        let Some(key) = key else {
            return self.original(&etag_tag, cache_control, include_body).await;
        };
        let mut retried = false;
        loop {
            match self
                .render_variant(state, principal, &key, plan, include_body)
                .await
            {
                Ok(hit) => {
                    return LocalImageOutcome::Served(hit.into_image_response(
                        &etag_tag,
                        cache_control,
                        include_body,
                    ));
                }
                Err(SharedRenderError::NotFound { source_path }) => {
                    if source_path.as_deref() == Some(self.path) {
                        return LocalImageOutcome::Missing;
                    }
                    // The key identifies content shared by potentially distinct paths.
                    // Only our own path can authorize deletion of this row.
                    match probe_local_file(self.path).await {
                        LocalFileProbe::Missing => return LocalImageOutcome::Missing,
                        LocalFileProbe::Unavailable(error) => {
                            return LocalImageOutcome::Unavailable(error);
                        }
                        LocalFileProbe::File(_) if !retried => retried = true,
                        LocalFileProbe::File(_) => {
                            return LocalImageOutcome::Unavailable(io::Error::new(
                                ErrorKind::WouldBlock,
                                "Another image source failed during render retry",
                            ));
                        }
                    }
                }
                Err(SharedRenderError::Unavailable { kind, message }) if self.row.is_none() => {
                    return LocalImageOutcome::Unavailable(io::Error::new(kind, message));
                }
                Err(error) => {
                    return LocalImageOutcome::Served(shared_render_error_response(
                        &self.path.to_string_lossy(),
                        error,
                    ));
                }
            }
        }
    }

    async fn render_variant(
        &self,
        state: &ArtworkRoutes,
        principal: AccessPrincipal,
        key: &str,
        plan: RenderPlan,
        include_body: bool,
    ) -> Result<CachedVariantHit, SharedRenderError> {
        let path = self.path.to_path_buf();
        let source_mime = self.mime;
        render_or_fetch_cached_variant(
            state,
            principal,
            key.to_owned(),
            plan.output_mime(source_mime),
            include_body,
            Some(path.clone()),
            move || {
                let source = read_image_source_for_render_blocking(&path)?;
                render_bytes_with_plan(source, source_mime, plan)
            },
        )
        .await
    }

    async fn original(
        &self,
        etag_tag: &str,
        cache_control: &'static str,
        include_body: bool,
    ) -> LocalImageOutcome {
        // Always derive Content-Length from the live file/FD metadata rather
        // than potentially stale DB `row.size`.
        let (body, length) = if include_body {
            match stream_original(self.path).await {
                Ok(stream) => stream,
                Err(error)
                    if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::IsADirectory) =>
                {
                    return LocalImageOutcome::Missing;
                }
                Err(error) => return LocalImageOutcome::Unavailable(error),
            }
        } else {
            match probe_local_file(self.path).await {
                LocalFileProbe::File(meta) => (Body::empty(), meta.len()),
                LocalFileProbe::Missing => return LocalImageOutcome::Missing,
                LocalFileProbe::Unavailable(error) => return LocalImageOutcome::Unavailable(error),
            }
        };
        let response = image_response_builder(self.mime, etag_tag, cache_control, Some(length))
            .body(body)
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        LocalImageOutcome::Served(response)
    }
}

pub(super) async fn stream_original(path: &FsPath) -> io::Result<(Body, u64)> {
    use tokio::io::AsyncReadExt;

    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);
    #[cfg(not(unix))]
    if !tokio::fs::metadata(path).await?.is_file() {
        return Err(ErrorKind::NotFound.into());
    }
    let file = match options.open(path).await {
        Ok(file) => file,
        Err(error)
            if error.kind() != ErrorKind::NotFound
                && tokio::fs::metadata(path)
                    .await
                    .is_ok_and(|meta| !meta.is_file()) =>
        {
            return Err(ErrorKind::NotFound.into());
        }
        Err(error) => return Err(error),
    };
    let meta = file.metadata().await?;
    if !meta.is_file() {
        return Err(ErrorKind::NotFound.into());
    }
    let length = meta.len();
    // Bound reads to the opened descriptor's live length so concurrent file
    // growth cannot exceed Content-Length and break HTTP framing.
    let mut stream = ReaderStream::with_capacity(file.take(length), 64 * 1024);
    let first = stream.next().await.transpose()?;
    let body = Body::from_stream(futures_util::stream::iter(first.map(Ok)).chain(stream));
    Ok((body, length))
}

pub(super) async fn serve_chapter_image(
    state: &ArtworkRoutes,
    principal: AccessPrincipal,
    item_id: i64,
    index: i32,
    q: &ImageQuery,
    request_headers: &HeaderMap,
    include_body: bool,
) -> ApiResult<Option<Response>> {
    let Some(asset) = chapter_image_asset(&state.assets, item_id, index).await? else {
        return Ok(None);
    };
    let outcome = serve_local_image_file(
        state,
        principal,
        &asset.path,
        &asset.tag,
        "image/jpeg",
        include_body,
        q,
        request_headers,
    )
    .await;
    Ok(match outcome {
        LocalImageOutcome::Served(response) => Some(response),
        LocalImageOutcome::Missing => None,
        LocalImageOutcome::Unavailable(error) => Some(image_unavailable_response(
            &asset.path.to_string_lossy(),
            "chapter_read",
            &error,
        )),
    })
}

pub(super) fn missing_image_response(
    owner_id: &str,
    image_type: &str,
    include_body: bool,
) -> Response {
    plain_image_error_response(
        StatusCode::NOT_FOUND,
        format!("{owner_id} does not have an image of type {image_type}"),
        include_body,
    )
}

pub(super) fn missing_owned_image_response_for_type(
    owner_type: &str,
    item_type: Option<&str>,
    owner_id: &str,
    image_type: &str,
    include_body: bool,
) -> Response {
    // Emby treats a Season folder with no artwork as an ordinary missing
    // image, while a playable item or empty collection keeps its historical
    // null-reference response for a missing Primary image.
    if owner_type == "Item"
        && item_type.is_some_and(|item_type| item_type.eq_ignore_ascii_case("Season"))
    {
        return missing_image_response(owner_id, image_type, include_body);
    }
    if image_type.eq_ignore_ascii_case("Primary") {
        unresolved_item_image_response(owner_id, include_body)
    } else {
        missing_image_response(owner_id, image_type, include_body)
    }
}

pub(super) fn unresolved_item_image_response(id: &str, include_body: bool) -> Response {
    let message = if is_well_formed_media_id(id) {
        "Object reference not set to an instance of an object.".to_string()
    } else {
        "Unrecognized Guid format.".to_string()
    };
    plain_image_error_response(StatusCode::INTERNAL_SERVER_ERROR, message, include_body)
}

pub(super) fn plain_image_error_response(
    status: StatusCode,
    message: String,
    include_body: bool,
) -> Response {
    let builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain")
        .header(header::CONTENT_LENGTH, message.len().to_string());
    if include_body {
        builder
            .body(Body::from(message))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    } else {
        builder
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    }
}
