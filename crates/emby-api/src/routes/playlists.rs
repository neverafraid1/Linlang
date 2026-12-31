//! PlaylistService route handlers.

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    extract::{Extension, Path, Query, State},
    http::{Method, StatusCode},
    response::IntoResponse,
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

use crate::access::{emby_guid_format_error, emby_object_ref_error};
use crate::catalog::params::get_instant_mix;
use crate::middleware::auth::AuthenticatedUser;
use emby_app::browse::lists::ListState;
use emby_app::resource_ids::{NONEXISTENT_MEDIA_ID, is_well_formed_media_id, parse_media_id};
use emby_catalog::playlists::PlaylistEdit;
use emby_catalog::projection::{ItemProjection, item_projector};
use emby_dto::misc::{AddToPlaylistResult, PlaylistCreationResult};
use emby_dto::query::QueryResult;

pub fn router() -> Router<ListState> {
    Router::new()
        .route("/Playlists", post(create_playlist))
        .route("/Playlists/{id}/InstantMix", get(get_instant_mix))
        .route(
            "/Playlists/{id}/Items",
            get(get_playlist_items)
                .post(add_playlist_items)
                .delete(remove_playlist_items),
        )
        .route("/Playlists/{id}/Items/Delete", post(remove_playlist_items))
        .route(
            "/Playlists/{id}/Items/{item_id}/Move/{new_index}",
            post(move_playlist_item),
        )
        .route(
            "/Playlists/{id}/AddToPlaylistInfo",
            get(get_add_to_playlist_info),
        )
}

fn parse_playlist_id(id: &str) -> ApiResult<i64> {
    if !is_well_formed_media_id(id) {
        return Err(emby_guid_format_error());
    }
    parse_media_id(id).ok_or_else(emby_object_ref_error)
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct CreatePlaylistQuery {
    name: Option<String>,
    ids: Option<String>,
    user_id: Option<String>,
    media_type: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct CreatePlaylistBody {
    name: Option<String>,
    #[serde(
        default,
        deserialize_with = "emby_app::resource_ids::deserialize_opt_media_id_vec"
    )]
    ids: Option<Vec<String>>,
    user_id: Option<String>,
    media_type: Option<String>,
}

async fn create_playlist(
    State(state): State<ListState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<CreatePlaylistQuery>,
    body: Option<Json<CreatePlaylistBody>>,
) -> ApiResult<impl IntoResponse> {
    let body = body.map(|Json(value)| value).unwrap_or_default();
    let name = query
        .name
        .or(body.name)
        .filter(|name| !name.trim().is_empty())
        .ok_or_else(|| ApiError::ValidationError("Name is required".into()))?;
    let user_id_value = query.user_id.or(body.user_id);
    let user_id = match user_id_value.as_deref() {
        Some(value) => Uuid::parse_str(value)
            .map_err(|_| ApiError::ValidationError("Invalid user ID".into()))?,
        None => auth.user_id,
    };
    let ids = query.ids.or_else(|| body.ids.map(|vals| vals.join(",")));
    let media_type = query.media_type.or(body.media_type);
    let (id, item_added_count) = state
        .actor(&auth)
        .create_playlist(
            &name,
            user_id,
            media_type.as_deref(),
            &parse_playlist_item_ids(ids.as_deref())?,
        )
        .await?;

    Ok(Json(PlaylistCreationResult {
        id: id.to_string(),
        name,
        item_added_count,
    }))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct PlaylistItemsQuery {
    user_id: Option<String>,
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    start_index: Option<i64>,
    #[serde(deserialize_with = "crate::query::empty_i64_as_none")]
    limit: Option<i64>,
    fields: Option<String>,
    enable_images: Option<bool>,
    enable_user_data: Option<bool>,
    #[serde(deserialize_with = "crate::query::empty_i32_as_none")]
    image_type_limit: Option<i32>,
    enable_image_types: Option<String>,
}

async fn get_playlist_items(
    State(state): State<ListState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<PlaylistItemsQuery>,
) -> ApiResult<impl IntoResponse> {
    let playlist = state.actor(&auth).playlist(parse_playlist_id(&id)?).await?;
    let user_id = q
        .user_id
        .as_deref()
        .map(Uuid::parse_str)
        .transpose()
        .map_err(|_| ApiError::ValidationError("Invalid user ID".into()))?;
    let page = playlist
        .page(emby_catalog::playlists::PageOptions {
            user_id,
            start: q.start_index.unwrap_or(0).max(0),
            limit: q.limit.unwrap_or(i64::MAX).max(0),
            server_id: &state.server_id,
            fields: q.fields.as_deref(),
            enable_images: q.enable_images,
            include_user_data: q.enable_user_data != Some(false),
        })
        .await?;
    let mut project = item_projector(
        ItemProjection::Browse,
        q.fields.as_deref(),
        q.enable_images,
        q.enable_image_types.as_deref(),
        q.image_type_limit,
    );
    let items = page
        .entries
        .into_iter()
        .map(|(entry_id, mut dto)| {
            // Playlist playback fields survive Browse projection even for episodes.
            let ticks = dto.run_time_ticks.take();
            let container = dto.container.take();
            let mut item = project(dto);
            item["PlaylistItemId"] = entry_id.into();
            if let Some(ticks) = ticks {
                item["RunTimeTicks"] = ticks.into();
            }
            if let Some(container) = container {
                item["Container"] = container.into();
            }
            item
        })
        .collect();
    Ok(Json(QueryResult {
        items,
        total_record_count: page.total,
        ..Default::default()
    }))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct AddItemsQuery {
    ids: Option<String>,
    user_id: Option<String>,
}

async fn add_playlist_items(
    State(state): State<ListState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<AddItemsQuery>,
) -> ApiResult<impl IntoResponse> {
    let uid = parse_playlist_id(&id)?;
    let playlist = state.actor(&auth).playlist(uid).await?;
    let ids = parse_playlist_item_ids(q.ids.as_deref())?;
    let item_added_count = playlist
        .edit(PlaylistEdit::Add(&ids))
        .await
        .map_err(emby_app::AppError::from)?;
    Ok(Json(AddToPlaylistResult {
        id: uid.to_string(),
        item_added_count,
    }))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct RemoveItemsQuery {
    entry_ids: Option<String>,
}

#[derive(Deserialize)]
struct RemoveItemsBody {
    #[serde(
        default,
        rename = "EntryIds",
        alias = "Ids",
        deserialize_with = "emby_app::resource_ids::deserialize_media_id_vec"
    )]
    entry_ids: Vec<String>,
}

fn removal_ids(query: Option<&str>, body: &[u8]) -> ApiResult<Vec<i64>> {
    if body.is_empty() {
        return parse_entry_id_list(query);
    }
    let payload: RemoveItemsBody = serde_json::from_slice(body).map_err(|error| {
        ApiError::ValidationError(format!("Invalid playlist delete payload: {error}"))
    })?;
    if let Some(csv) = query.filter(|s| !s.trim().is_empty()) {
        return parse_entry_id_list(Some(csv));
    }
    parse_entry_id_list(Some(&payload.entry_ids.join(",")))
}

async fn remove_playlist_items(
    State(state): State<ListState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<RemoveItemsQuery>,
    method: Method,
    body: axum::body::Bytes,
) -> ApiResult<impl IntoResponse> {
    let playlist = state.actor(&auth).playlist(parse_playlist_id(&id)?).await?;
    // Only the Emby POST alias accepts a JSON body.
    let body = if method == Method::POST {
        &body[..]
    } else {
        &[]
    };
    let ids = removal_ids(q.entry_ids.as_deref(), body)?;
    playlist
        .edit(PlaylistEdit::RemoveEntries(&ids))
        .await
        .map_err(emby_app::AppError::from)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn move_playlist_item(
    State(state): State<ListState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, item_id, new_index)): Path<(String, String, i32)>,
) -> ApiResult<impl IntoResponse> {
    let playlist_id = parse_playlist_id(&id)?;
    let entry_id = item_id
        .parse::<i64>()
        .map_err(|_| ApiError::ValidationError("Invalid playlist item ID".into()))?;
    let playlist = state.actor(&auth).playlist(playlist_id).await?;
    playlist
        .edit(PlaylistEdit::Move {
            entry_id,
            visible_index: new_index,
        })
        .await
        .map_err(emby_app::AppError::from)?;
    Ok(StatusCode::NO_CONTENT)
}

fn parse_playlist_item_ids(value: Option<&str>) -> ApiResult<Vec<i64>> {
    let mut requested = Vec::new();
    for raw in value
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
    {
        if !is_well_formed_media_id(raw) {
            return Err(emby_guid_format_error());
        }
        requested.push(parse_media_id(raw).unwrap_or(NONEXISTENT_MEDIA_ID));
    }
    Ok(requested)
}

fn parse_entry_id_list(value: Option<&str>) -> ApiResult<Vec<i64>> {
    value
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| {
            value.parse::<i64>().map_err(|_| {
                ApiError::ValidationError(format!("Invalid playlist item ID: {value}"))
            })
        })
        .collect()
}

async fn get_add_to_playlist_info(
    State(state): State<ListState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(query): Query<AddItemsQuery>,
) -> ApiResult<impl IntoResponse> {
    let playlist_id = parse_playlist_id(&id)?;
    let playlist = state.actor(&auth).playlist(playlist_id).await?;
    let (item_count, contains_duplicates) = playlist
        .addition_info(&parse_playlist_item_ids(query.ids.as_deref())?)
        .await
        .map_err(emby_app::AppError::from)?;
    Ok(Json(json!({
        "ContainsDuplicates": contains_duplicates,
        "ItemCount": item_count,
    })))
}

#[cfg(test)]
mod tests {
    use super::{parse_entry_id_list, removal_ids};
    use emby_catalog::user_data::apply_download_capability;
    use emby_dto::base_item::BaseItemDto;

    #[test]
    fn playlist_items_respect_user_download_policy() {
        let mut playable = BaseItemDto {
            can_download: Some(true),
            ..Default::default()
        };
        apply_download_capability(&mut playable, false);
        assert_eq!(playable.can_download, Some(false));

        let mut allowed_playable = BaseItemDto {
            can_download: Some(true),
            ..Default::default()
        };
        apply_download_capability(&mut allowed_playable, true);
        assert_eq!(allowed_playable.can_download, Some(true));

        let mut non_downloadable = BaseItemDto {
            can_download: Some(false),
            ..Default::default()
        };
        apply_download_capability(&mut non_downloadable, true);
        assert_eq!(non_downloadable.can_download, Some(false));
    }

    #[test]
    fn playlist_delete_accepts_emby_aliases_but_never_drops_invalid_occurrences() {
        assert_eq!(removal_ids(Some("3"), b"").unwrap(), [3]);
        assert_eq!(removal_ids(None, br#"{"Ids":[4,"5"]}"#).unwrap(), [4, 5]);
        assert_eq!(
            removal_ids(Some(" "), br#"{"EntryIds":"1,2"}"#).unwrap(),
            [1, 2]
        );
        assert_eq!(removal_ids(Some("9"), br#"{"EntryIds":2}"#).unwrap(), [9]);
        for invalid in [
            r#"{"EntryIds":[4,null]}"#,
            r#"{"Ids":[4,{}]}"#,
            r#"{"Ids":[4,"x"]}"#,
        ] {
            assert!(removal_ids(None, invalid.as_bytes()).is_err());
        }
    }

    #[test]
    fn playlist_entry_ids_are_numeric_and_keep_occurrences_distinct() {
        assert_eq!(parse_entry_id_list(Some("1,2,9")).unwrap(), vec![1, 2, 9]);
        assert!(parse_entry_id_list(Some("not-an-entry-id")).is_err());
    }

    #[test]
    fn playlist_item_ids_retain_non_resolving_well_formed_tokens_as_missing() {
        use super::parse_playlist_item_ids;
        use emby_app::resource_ids::NONEXISTENT_MEDIA_ID;

        assert_eq!(parse_playlist_item_ids(None).unwrap(), Vec::<i64>::new());
        assert_eq!(
            parse_playlist_item_ids(Some(" , ")).unwrap(),
            Vec::<i64>::new()
        );
        assert_eq!(
            parse_playlist_item_ids(Some("42,42")).unwrap(),
            vec![42, 42]
        );
        assert_eq!(
            parse_playlist_item_ids(Some("42,0,1,-5")).unwrap(),
            vec![
                42,
                NONEXISTENT_MEDIA_ID,
                NONEXISTENT_MEDIA_ID,
                NONEXISTENT_MEDIA_ID
            ]
        );
        assert!(parse_playlist_item_ids(Some("not-a-media-id")).is_err());
    }
}
