//! Emby ImageService endpoints and upload limits.
use crate::{
    artwork::{
        delete_image, delete_image_by_index, delete_image_post, get_remote_image, list_item_images,
        serve_item_image, update_image_from_url, update_image_index, upload_image,
        upload_image_by_index,
    },
    state::ArtworkRoutes,
};
use axum::{
    Router,
    routing::{get, post},
};

/// Base64-encoded 64 MiB uploads expand by ~33% over the wire, so allow up to
/// 90 MiB on the image upload routes while `save_uploaded_image_bytes` enforces the
/// 64 MiB decoded storage limit.
const MAX_UPLOAD_IMAGE_BODY_BYTES: usize = 90 * 1024 * 1024;

pub(crate) fn router() -> Router<ArtworkRoutes> {
    let upload_routes = Router::new()
        .route("/Items/{id}/Images/{image_type}", post(upload_image))
        .route(
            "/Items/{id}/Images/{image_type}/{index}",
            post(upload_image_by_index),
        )
        .layer(axum::extract::DefaultBodyLimit::max(
            MAX_UPLOAD_IMAGE_BODY_BYTES,
        ));

    Router::new()
        .route("/Items/{id}/Images", get(list_item_images))
        .route(
            "/Items/{id}/Images/{image_type}",
            get(serve_item_image)
                .head(serve_item_image)
                .delete(delete_image),
        )
        .route(
            "/Items/{id}/Images/{image_type}/Delete",
            post(delete_image_post),
        )
        .route(
            "/Items/{id}/Images/{image_type}/{index}",
            get(serve_item_image)
                .head(serve_item_image)
                .delete(delete_image_by_index),
        )
        .route(
            "/Items/{id}/Images/{image_type}/{index}/Delete",
            post(delete_image_by_index),
        )
        .route(
            "/Items/{id}/Images/{image_type}/{index}/Index",
            post(update_image_index),
        )
        .route(
            "/Items/{id}/Images/{image_type}/{index}/Url",
            post(update_image_from_url),
        )
        .route(
            "/Items/{id}/Images/{image_type}/{index}/{tag}/{format}/{max_width}/{max_height}/{percent_played}/{unplayed_count}",
            get(serve_item_image).head(serve_item_image),
        )
        .route(
            "/Items/{id}/Images/{image_type}/{index}/{tag}/{format}/{max_width}/{max_height}/{percent_played}/{unplayed_count}/{played_percentage}",
            get(serve_item_image).head(serve_item_image),
        )
        // 用户图片由 users.rs 处理，这里不重复注册
        .route("/Images/Remote", get(get_remote_image))
        .merge(upload_routes)
}
