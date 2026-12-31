use super::*;
use crate::media_io::is_image_data_error;
use crate::state::SharedRenderError;
use std::io::ErrorKind;

impl ImageFile<'_> {
    async fn dimensions(
        &self,
        state: &ArtworkRoutes,
        principal: AccessPrincipal,
        q: &ImageQuery,
        authorized: &mut Option<Vec<PathBuf>>,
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

        let roots = state
            .assets
            .image_roots(self.path, self.row, principal)
            .await?;
        *authorized = Some(roots.clone());
        let dims =
            with_header_roots(roots, state.read_image_dimensions(self.path.to_path_buf())).await?;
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

    pub(super) async fn serve(
        &self,
        state: &ArtworkRoutes,
        principal: AccessPrincipal,
        q: &ImageQuery,
        request_headers: &HeaderMap,
        include_body: bool,
    ) -> LocalImageOutcome {
        let mut authorized = None;
        let dims = match self.dimensions(state, principal, q, &mut authorized).await {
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
        let roots = match authorized {
            Some(roots) => roots,
            None => match state
                .assets
                .image_roots(self.path, self.row, principal)
                .await
            {
                Ok(roots) => roots,
                Err(error) => return self.header_error(error.into()),
            },
        };
        let Some(key) = key else {
            return self
                .original(roots, &etag_tag, cache_control, include_body)
                .await;
        };
        let mut retried = false;
        loop {
            match self
                .render_variant(state, principal, &key, plan, include_body, roots.clone())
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
                        LocalFileProbe::File if !retried => retried = true,
                        LocalFileProbe::File => {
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
        roots: Vec<PathBuf>,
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
                let source = read_image_source_for_render_blocking(&path, &roots)?;
                render_bytes_with_plan(source, source_mime, plan)
            },
        )
        .await
    }

    async fn original(
        &self,
        roots: Vec<PathBuf>,
        etag_tag: &str,
        cache_control: &'static str,
        include_body: bool,
    ) -> LocalImageOutcome {
        let (body, length) = match stream_original(self.path, roots, include_body).await {
            Ok(stream) => stream,
            Err(error) => return self.header_error(error.into()),
        };
        let response = image_response_builder(self.mime, etag_tag, cache_control, Some(length))
            .body(body)
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        LocalImageOutcome::Served(response)
    }
}

pub(in crate::artwork) async fn stream_original(
    path: &FsPath,
    roots: Vec<PathBuf>,
    include_body: bool,
) -> io::Result<(Body, u64)> {
    use tokio::io::AsyncReadExt;
    let path = path.to_owned();
    let (file, length) = tokio::task::spawn_blocking(move || open_artwork(&path, &roots))
        .await
        .map_err(io::Error::other)??;
    if !include_body {
        return Ok((Body::empty(), length));
    }
    let file = tokio::fs::File::from_std(file);
    // Bound reads to the opened descriptor's live length so concurrent file
    // growth cannot exceed Content-Length and break HTTP framing.
    let mut stream = ReaderStream::with_capacity(file.take(length), 64 * 1024);
    let first = stream.next().await.transpose()?;
    let body = Body::from_stream(futures_util::stream::iter(first.map(Ok)).chain(stream));
    Ok((body, length))
}
