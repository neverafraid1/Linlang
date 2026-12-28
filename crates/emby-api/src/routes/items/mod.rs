//! ItemsService + UserLibraryService route handlers.

mod delete;
mod download;
mod query;
mod update;
mod user_data;

use axum::{
    Router,
    routing::{any, get, post},
};

use crate::router::fallback_handler;
use emby_app::{
    browse::Browse, delivery::Delivery, library_admin::LibraryAdmin, media_cleanup::ContentDeletion,
};
#[derive(Clone)]
pub(crate) struct ItemRoutes {
    pub browse: Browse,
    pub deletion: ContentDeletion,
    pub delivery: Delivery,
    pub libraries: LibraryAdmin,
}
impl axum::extract::FromRef<ItemRoutes> for Browse {
    fn from_ref(state: &ItemRoutes) -> Self {
        state.browse.clone()
    }
}
impl axum::extract::FromRef<ItemRoutes> for ContentDeletion {
    fn from_ref(state: &ItemRoutes) -> Self {
        state.deletion.clone()
    }
}
impl axum::extract::FromRef<ItemRoutes> for LibraryAdmin {
    fn from_ref(state: &ItemRoutes) -> Self {
        state.libraries.clone()
    }
}

use crate::catalog::params::get_instant_mix;
use delete::{
    bulk_delete_items, bulk_delete_items_post, delete_item, delete_item_version, get_delete_info,
};
use download::{download_item, file_item};
use query::get_user_root;
use query::{
    get_critic_reviews, get_intros, get_item_counts, get_item_prefixes, get_items_intros,
    get_latest_items, get_local_trailers, get_resume_items, get_search_hints, get_special_features,
    get_user_item, get_user_items, leave_shared_item, make_item_private, make_item_public,
    query_items, update_items_access,
};
use update::update_item_handler;
use user_data::{
    favorite_get_not_found, hide_from_resume, item_rating, mark_favorite, unmark_favorite,
};

pub(crate) fn router() -> Router<ItemRoutes> {
    Router::new()
        .route("/Items", get(query_items).delete(bulk_delete_items))
        .route("/Search/Hints", any(get_search_hints))
        .route("/Items/Counts", get(get_item_counts))
        .route("/Items/Prefixes", get(get_item_prefixes))
        .route("/Items/Intros", get(get_items_intros))
        .route("/Items/Access", post(update_items_access))
        .route("/Items/Shared/Leave", post(leave_shared_item))
        .route("/Items/Delete", post(bulk_delete_items_post))
        .route(
            "/Items/{id}",
            get(fallback_handler)
                .head(fallback_handler)
                .post(update_item_handler)
                .delete(delete_item),
        )
        .route("/Items/{id}/CriticReviews", get(get_critic_reviews))
        .route("/Items/{id}/Delete", post(delete_item))
        .route("/Items/{id}/DeleteVersion", post(delete_item_version))
        .route("/Items/{id}/DeleteInfo", get(get_delete_info))
        .route("/Items/{id}/InstantMix", get(get_instant_mix))
        .route("/Items/{id}/MakePrivate", post(make_item_private))
        .route("/Items/{id}/MakePublic", post(make_item_public))
        .route("/Items/{id}/Download", get(download_item))
        .route("/Items/{id}/File", get(file_item))
        // UserLibraryService
        .route("/Users/{user_id}/Items", get(get_user_items))
        .route("/Users/{user_id}/Items/Latest", get(get_latest_items))
        .route("/Users/{user_id}/Items/Resume", get(get_resume_items))
        .route("/Users/{user_id}/Items/Root", get(get_user_root))
        .route("/Users/{user_id}/Items/{id}", get(get_user_item))
        .route(
            "/Users/{user_id}/FavoriteItems/{id}",
            get(favorite_get_not_found)
                .post(mark_favorite)
                .delete(unmark_favorite),
        )
        .route(
            "/Users/{user_id}/FavoriteItems/{id}/Delete",
            post(unmark_favorite),
        )
        .route(
            "/Users/{user_id}/Items/{id}/LocalTrailers",
            get(get_local_trailers),
        )
        .route(
            "/Users/{user_id}/Items/{id}/SpecialFeatures",
            get(get_special_features),
        )
        .route("/Users/{user_id}/Items/{id}/Intros", get(get_intros))
        .route(
            "/Users/{user_id}/Items/{id}/HideFromResume",
            post(hide_from_resume),
        )
        .route(
            "/Users/{user_id}/Items/{id}/Rating",
            post(item_rating).delete(item_rating),
        )
        .route(
            "/Users/{user_id}/Items/{id}/Rating/Delete",
            post(item_rating),
        )
}
