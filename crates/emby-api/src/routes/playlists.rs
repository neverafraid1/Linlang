//! PlaylistService route handlers.

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::access::{emby_guid_format_error, emby_object_ref_error};
use crate::catalog::params::get_instant_mix;
use crate::middleware::auth::AuthenticatedUser;
use crate::resource_ids::{is_well_formed_media_id, parse_media_id};
use crate::state::ApiState;
use emby_catalog::projection::{ItemProjection, project_item_dto_with_image_options};
use emby_dto::misc::{AddToPlaylistResult, PlaylistCreationResult};

pub fn router() -> Router<ApiState> {
    Router::new()
        .route("/Playlists", post(create_playlist))
        .route("/Playlists/{id}/InstantMix", get(get_instant_mix))
        .route(
            "/Playlists/{id}/Items",
            get(get_playlist_items)
                .post(add_playlist_items)
                .delete(remove_playlist_items),
        )
        .route(
            "/Playlists/{id}/Items/Delete",
            post(remove_playlist_items_post),
        )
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
        deserialize_with = "crate::resource_ids::deserialize_opt_media_id_vec"
    )]
    ids: Option<Vec<String>>,
    user_id: Option<String>,
    media_type: Option<String>,
}

async fn create_playlist(
    State(state): State<crate::catalog::ListState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<CreatePlaylistQuery>,
    body: Option<Json<CreatePlaylistBody>>,
) -> ApiResult<impl IntoResponse> {
    let body = body.map(|Json(value)| value).unwrap_or_default();
    let name = query
        .name
        .or(body.name)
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
    state.media_cache.invalidate_media_read_cache().await;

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
    State(state): State<crate::catalog::ListState>,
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
    let total = page.total;
    let dtos: Vec<Value> = page
        .entries
        .into_iter()
        .map(|(entry_id, dto)| {
            let run_time_ticks = dto.run_time_ticks;
            let container = dto.container.clone();
            let mut projected = project_item_dto_with_image_options(
                dto,
                ItemProjection::Browse,
                q.fields.as_deref(),
                q.enable_images,
                q.enable_image_types.as_deref(),
                q.image_type_limit,
            );
            if let Some(item) = projected.as_object_mut() {
                item.insert("PlaylistItemId".into(), json!(entry_id));
                if let Some(run_time_ticks) = run_time_ticks {
                    item.insert("RunTimeTicks".into(), json!(run_time_ticks));
                }
                if let Some(container) = container {
                    item.insert("Container".into(), json!(container));
                }
            }
            projected
        })
        .collect();
    Ok(Json(json!({
        "Items": dtos,
        "TotalRecordCount": total
    })))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct AddItemsQuery {
    ids: Option<String>,
    user_id: Option<String>,
}

async fn add_playlist_items(
    State(state): State<crate::catalog::ListState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<AddItemsQuery>,
) -> ApiResult<impl IntoResponse> {
    let uid = parse_playlist_id(&id)?;
    let playlist = state.actor(&auth).playlist(uid).await?;
    let item_added_count = if let Some(ids_str) = q.ids.as_deref() {
        let added = playlist
            .add(&parse_playlist_item_ids(Some(ids_str))?)
            .await?;
        state.media_cache.invalidate_media_read_cache().await;
        added
    } else {
        0
    };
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

async fn remove_playlist_items(
    State(state): State<crate::catalog::ListState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<RemoveItemsQuery>,
) -> ApiResult<impl IntoResponse> {
    let uid = parse_playlist_id(&id)?;
    let playlist = state.actor(&auth).playlist(uid).await?;
    if let Some(ids_str) = q.entry_ids.as_deref() {
        let entry_ids = parse_entry_id_list(Some(ids_str))?;
        playlist.remove(&entry_ids).await?;
        state.media_cache.invalidate_media_read_cache().await;
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn remove_playlist_items_post(
    State(state): State<crate::catalog::ListState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<RemoveItemsQuery>,
    body: axum::body::Bytes,
) -> ApiResult<impl IntoResponse> {
    let body_json: Option<Value> = if body.is_empty() {
        None
    } else {
        Some(serde_json::from_slice(&body).map_err(|error| {
            ApiError::ValidationError(format!("Invalid playlist delete payload: {error}"))
        })?)
    };
    let extract_id_csv = |val: &Value| -> Option<String> {
        if let Some(arr) = val.as_array() {
            Some(
                arr.iter()
                    .filter_map(|value| {
                        value
                            .as_str()
                            .map(str::to_string)
                            .or_else(|| value.as_i64().map(|v| v.to_string()))
                    })
                    .collect::<Vec<_>>()
                    .join(","),
            )
        } else {
            val.as_str()
                .map(String::from)
                .or_else(|| val.as_i64().map(|v| v.to_string()))
        }
    };
    let body_entry_ids = body_json.as_ref().and_then(|body| {
        body.get("EntryIds")
            .and_then(extract_id_csv)
            .or_else(|| body.get("Ids").and_then(extract_id_csv))
    });
    let entry_ids = q
        .entry_ids
        .filter(|s| !s.trim().is_empty())
        .or(body_entry_ids);

    remove_playlist_items(
        State(state),
        Extension(auth),
        Path(id),
        Query(RemoveItemsQuery { entry_ids }),
    )
    .await
}

async fn move_playlist_item(
    State(state): State<crate::catalog::ListState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, item_id, new_index)): Path<(String, String, i32)>,
) -> ApiResult<impl IntoResponse> {
    let playlist_id = parse_playlist_id(&id)?;
    let entry_id = item_id
        .parse::<i64>()
        .map_err(|_| ApiError::ValidationError("Invalid playlist item ID".into()))?;
    let playlist = state.actor(&auth).playlist(playlist_id).await?;
    if playlist.move_entry(entry_id, new_index).await? {
        state.media_cache.invalidate_media_read_cache().await;
    }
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
        if let Some(id) = parse_media_id(raw) {
            requested.push(id);
        }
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
    State(state): State<crate::catalog::ListState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(query): Query<AddToPlaylistInfoQuery>,
) -> ApiResult<impl IntoResponse> {
    let playlist_id = parse_playlist_id(&id)?;
    let playlist = state.actor(&auth).playlist(playlist_id).await?;
    let (expanded_keys, existing_keys) = playlist
        .addition_keys(&parse_playlist_item_ids(query.ids.as_deref())?)
        .await?;
    Ok(Json(add_to_playlist_info(&expanded_keys, &existing_keys)))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct AddToPlaylistInfoQuery {
    ids: Option<String>,
}

fn add_to_playlist_info(
    requested_keys: &[String],
    existing_keys: &std::collections::HashSet<String>,
) -> Value {
    let contains_duplicates = requested_keys
        .iter()
        .any(|data_key| existing_keys.contains(data_key));
    json!({
        "ContainsDuplicates": contains_duplicates,
        "ItemCount": requested_keys.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::{add_to_playlist_info, parse_entry_id_list};
    use emby_catalog::user_data::apply_download_capability;
    use emby_dto::base_item::BaseItemDto;
    use serde_json::json;
    use std::collections::HashSet;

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
    fn playlist_entry_ids_are_numeric_and_keep_occurrences_distinct() {
        assert_eq!(parse_entry_id_list(Some("1,2,9")).unwrap(), vec![1, 2, 9]);
        assert!(parse_entry_id_list(Some("not-an-entry-id")).is_err());
    }

    #[test]
    fn add_to_playlist_info_matches_emby_duplicate_and_count_rules() {
        let first = "movie:tmdb:27205".to_string();
        let second = "movie:tmdb:157336".to_string();
        let existing = HashSet::from([first.clone()]);

        assert_eq!(
            add_to_playlist_info(std::slice::from_ref(&first), &existing),
            json!({ "ContainsDuplicates": true, "ItemCount": 1 })
        );
        assert_eq!(
            add_to_playlist_info(std::slice::from_ref(&second), &existing),
            json!({ "ContainsDuplicates": false, "ItemCount": 1 })
        );
        assert_eq!(
            add_to_playlist_info(&[first, second], &existing),
            json!({ "ContainsDuplicates": true, "ItemCount": 2 })
        );
        assert_eq!(
            add_to_playlist_info(&[], &existing),
            json!({ "ContainsDuplicates": false, "ItemCount": 0 })
        );
    }
}
