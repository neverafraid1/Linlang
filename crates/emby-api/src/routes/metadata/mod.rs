//! ItemLookupService + ItemRefreshService + ItemUpdateService + RemoteImageService route handlers.

use crate::ratings::parental_rating_options;

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    extract::{Extension, Path, Query, State},
    http::{HeaderValue, StatusCode, header},
    middleware::from_fn,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use emby_app::metadata::manual::{self, Metadata, RefreshQuery};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::access::{
    emby_guid_format_error, emby_object_ref_error, require_admin, require_admin_layer,
};

use crate::middleware::auth::AuthenticatedUser;
use emby_app::resource_ids::{is_well_formed_media_id, parse_media_id};

mod governance;
mod refresh;
mod remote_images;
mod search;

#[cfg(test)]
mod tests;

use refresh::*;
use remote_images::*;
use search::*;

pub fn router() -> Router<Metadata> {
    let admin = Router::new()
        .route(
            "/Linlang/Metadata/Issues",
            get(governance::list_metadata_issues),
        )
        .route(
            "/Linlang/Metadata/RetryFailed",
            post(governance::retry_failed),
        )
        .route("/Items/{id}/RemoteImages", get(get_remote_images))
        .route(
            "/Items/{id}/RemoteImages/Download",
            post(download_remote_image),
        )
        .route("/Items/{id}/Refresh", post(refresh_item_metadata))
        .route("/Items/Metadata/Reset", post(reset_item_metadata))
        .route(
            "/Items/RemoteSearch/Movie",
            post(|s, a, b| search_remote_handler(s, a, b, "Movie")),
        )
        .route(
            "/Items/RemoteSearch/Series",
            post(|s, a, b| search_remote_handler(s, a, b, "Series")),
        )
        .route("/Items/RemoteSearch/Trailer", post(search_empty))
        .route("/Items/RemoteSearch/Book", post(search_empty))
        .route("/Items/RemoteSearch/Game", post(search_empty))
        .route(
            "/Items/RemoteSearch/BoxSet",
            post(|s, a, b| search_remote_handler(s, a, b, "BoxSet")),
        )
        .route("/Items/RemoteSearch/MusicVideo", post(search_empty))
        .route("/Items/RemoteSearch/MusicAlbum", post(search_empty))
        .route("/Items/RemoteSearch/MusicArtist", post(search_empty))
        .route(
            "/Items/RemoteSearch/Person",
            post(|s, a, b| search_remote_handler(s, a, b, "Person")),
        )
        .route("/Items/RemoteSearch/Image", get(get_remote_search_image))
        .route("/Items/RemoteSearch/Apply/{id}", post(apply_search_result))
        .route_layer(from_fn(require_admin_layer));

    Router::new()
        .route("/Items/{id}/ExternalIdInfos", get(get_external_id_infos))
        .route("/Items/{id}/MetadataEditor", get(get_metadata_editor))
        .route(
            "/Items/{id}/RemoteImages/Providers",
            get(get_remote_image_providers),
        )
        .merge(admin)
    // NOTE: POST /Items/{id} (update_item) is merged into items.rs to avoid route conflict
}

pub(super) fn external_id_infos_for_item(
    item_type: &str,
    provider_ids: &std::collections::HashMap<String, String>,
) -> Vec<Value> {
    let douban = || {
        json!({
            "Name": "Douban",
            "Key": "Douban",
            "Website": "https://www.douban.com",
            "UrlFormatString": "https://movie.douban.com/subject/{0}/",
            "IsSupportedAsIdentifier": false,
        })
    };
    let imdb_title = || {
        json!({
            "Name": "IMDb",
            "Key": "Imdb",
            "Website": "https://www.imdb.com",
            "UrlFormatString": "https://www.imdb.com/title/{0}",
            "IsSupportedAsIdentifier": true,
        })
    };
    let tvdb = |url_format: Value| {
        json!({
            "Name": "TheTVDB",
            "Key": "Tvdb",
            "Website": "https://www.thetvdb.com",
            "UrlFormatString": url_format,
            "IsSupportedAsIdentifier": true,
        })
    };
    let bangumi = |url_format: Value| {
        json!({
            "Name": "Bangumi",
            "Key": "Bangumi",
            "Website": "https://bgm.tv",
            "UrlFormatString": url_format,
            "IsSupportedAsIdentifier": true,
        })
    };

    match item_type {
        "Series" => {
            let mut infos = vec![douban(), imdb_title()];
            if let Some(tmdb_id) = provider_ids.get("Tmdb") {
                infos.push(json!({
                    "Name": "MovieDb Episode Group",
                    "Key": "TmdbEg",
                    "Website": "https://www.themoviedb.org",
                    "UrlFormatString": format!(
                        "https://www.themoviedb.org/tv/{tmdb_id}/episode_group/{{0}}"
                    ),
                    "IsSupportedAsIdentifier": false,
                }));
            }
            infos.extend([
                json!({
                    "Name": "TheMovieDb",
                    "Key": "Tmdb",
                    "Website": "https://www.themoviedb.org",
                    "UrlFormatString": "https://www.themoviedb.org/tv/{0}",
                    "IsSupportedAsIdentifier": true,
                }),
                tvdb(json!("https://thetvdb.com/?tab=series&id={0}")),
                bangumi(json!("https://bgm.tv/subject/{0}")),
                json!({
                    "Name": "Zap2It",
                    "Key": "Zap2It",
                    "Website": "https://tvlistings.zap2it.com",
                    "UrlFormatString": "https://tvlistings.zap2it.com/overview.html?programSeriesId={0}",
                    "IsSupportedAsIdentifier": false,
                }),
            ]);
            infos
        }
        "Season" => vec![
            douban(),
            tvdb(Value::Null),
            bangumi(json!("https://bgm.tv/subject/{0}")),
        ],
        "Episode" => vec![
            imdb_title(),
            tvdb(json!("https://thetvdb.com/?tab=episode&id={0}")),
            bangumi(json!("https://bgm.tv/ep/{0}")),
        ],
        "Person" => vec![
            json!({
                "Name": "IMDb",
                "Key": "Imdb",
                "Website": "https://www.imdb.com",
                "UrlFormatString": "https://www.imdb.com/name/{0}",
                "IsSupportedAsIdentifier": true,
            }),
            json!({
                "Name": "TheMovieDb",
                "Key": "Tmdb",
                "Website": "https://www.themoviedb.org",
                "UrlFormatString": "https://www.themoviedb.org/person/{0}",
                "IsSupportedAsIdentifier": true,
            }),
            tvdb(json!("https://thetvdb.com/people/{0}")),
        ],
        "BoxSet" => vec![json!({
            "Name": "TheMovieDb",
            "Key": "Tmdb",
            "Website": "https://www.themoviedb.org",
            "UrlFormatString": "https://www.themoviedb.org/collection/{0}",
            "IsSupportedAsIdentifier": true,
        })],
        _ => vec![
            douban(),
            imdb_title(),
            json!({
                "Name": "TheMovieDb",
                "Key": "Tmdb",
                "Website": "https://www.themoviedb.org",
                "UrlFormatString": "https://www.themoviedb.org/movie/{0}",
                "IsSupportedAsIdentifier": true,
            }),
            tvdb(json!("https://thetvdb.com/dereferrer/movie/{0}")),
            bangumi(json!("https://bgm.tv/subject/{0}")),
        ],
    }
}

pub(super) async fn get_external_id_infos(
    State(state): State<Metadata>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    let Some(resource) = find_metadata_read_resource(&state, &auth, &id).await? else {
        // Emby intentionally treats a well-formed but no-longer-present id
        // as having no editable external identifiers. The other metadata
        // readers have stricter missing-item behavior below.
        return Ok(Json(json!([])));
    };
    Ok(Json(json!(external_id_infos_for_resource(&resource))))
}

#[derive(Deserialize)]
pub(super) struct MetadataEditorQuery {
    #[serde(rename = "Fields", alias = "fields")]
    fields: Option<String>,
}

pub(super) async fn get_metadata_editor(
    State(state): State<Metadata>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(query): Query<MetadataEditorQuery>,
) -> ApiResult<Response> {
    if query.fields.as_deref() == Some("Identification") {
        require_admin(&auth)?;
        let id = parse_metadata_read_resource_id(&id)?.ok_or_else(emby_object_ref_error)?;
        let preview = state
            .identification_preview(auth.user_id, id)
            .await?
            .ok_or_else(emby_object_ref_error)?;
        return Ok(Json(preview).into_response());
    }
    let resource = require_metadata_read_resource(&state, &auth, &id).await?;
    let item_type = resource.item_type();
    let provider_ids = resource.provider_ids();

    metadata_editor_response(item_type, &provider_ids)
}

pub(super) fn metadata_editor_response(
    item_type: &str,
    provider_ids: &std::collections::HashMap<String, String>,
) -> ApiResult<Response> {
    let countries = crate::localization_data::COUNTRIES_JSON.as_bytes();
    let cultures = crate::localization_data::CULTURES_JSON.as_bytes();
    let mut out = Vec::with_capacity(countries.len() + cultures.len() + 4096);
    out.extend_from_slice(br#"{"ParentalRatingOptions":"#);
    serde_json::to_writer(&mut out, &parental_rating_options()).map_err(|err| {
        ApiError::InternalError(format!("Failed to serialize rating options: {err}"))
    })?;
    out.extend_from_slice(br#","Countries":"#);
    out.extend_from_slice(countries);
    out.extend_from_slice(br#","Cultures":"#);
    out.extend_from_slice(cultures);
    out.extend_from_slice(br#","ExternalIdInfos":"#);
    serde_json::to_writer(
        &mut out,
        &external_id_infos_for_item(item_type, provider_ids),
    )
    .map_err(|err| ApiError::InternalError(format!("Failed to serialize external IDs: {err}")))?;
    out.extend_from_slice(br#","PersonExternalIdInfos":"#);
    serde_json::to_writer(
        &mut out,
        &external_id_infos_for_item("Person", provider_ids),
    )
    .map_err(|err| {
        ApiError::InternalError(format!("Failed to serialize person external IDs: {err}"))
    })?;
    out.push(b'}');

    Ok((
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        out,
    )
        .into_response())
}

use emby_catalog::metadata::MetadataReadResource;
pub(super) fn external_id_infos_for_resource(resource: &MetadataReadResource) -> Vec<Value> {
    external_id_infos_for_item(resource.item_type(), &resource.provider_ids())
}

pub(super) async fn find_metadata_read_resource(
    state: &Metadata,
    auth: &AuthenticatedUser,
    id: &str,
) -> ApiResult<Option<MetadataReadResource>> {
    let Some(item_id) = parse_metadata_read_resource_id(id)? else {
        return Ok(None);
    };
    Ok(state.find(auth.user_id, auth.is_admin, item_id).await?)
}

pub(super) async fn require_metadata_read_resource(
    state: &Metadata,
    auth: &AuthenticatedUser,
    id: &str,
) -> ApiResult<MetadataReadResource> {
    find_metadata_read_resource(state, auth, id)
        .await?
        .ok_or_else(emby_object_ref_error)
}

pub(super) fn parse_metadata_read_resource_id(id: &str) -> ApiResult<Option<i64>> {
    if let Some(parsed) = parse_media_id(id) {
        return Ok(Some(parsed));
    }
    if is_well_formed_media_id(id) {
        return Ok(None);
    }
    Err(emby_guid_format_error())
}

pub(super) fn metadata_requested_item_not_found_error() -> ApiError {
    ApiError::PlainText {
        status: StatusCode::NOT_FOUND,
        message: "找不到所请求的项目。可能已从服务器中删除了。".into(),
    }
}

pub(super) fn parse_metadata_download_resource_id(id: &str) -> ApiResult<i64> {
    parse_metadata_read_resource_id(id)?.ok_or_else(metadata_requested_item_not_found_error)
}

pub(super) fn parse_metadata_apply_resource_id(id: &str) -> ApiResult<i64> {
    parse_metadata_read_resource_id(id)?.ok_or_else(emby_object_ref_error)
}

#[cfg(test)]
mod static_editor_tests {
    use super::*;
    use axum::body::to_bytes;

    #[tokio::test]
    async fn metadata_editor_emits_static_localization_json_without_ast_loss()
    -> Result<(), Box<dyn std::error::Error>> {
        let provider_ids = std::collections::HashMap::from([("Tmdb".into(), "301175".into())]);
        let response = metadata_editor_response("Series", &provider_ids)?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("application/json"))
        );
        let bytes = to_bytes(response.into_body(), usize::MAX).await?;
        let parsed: Value = serde_json::from_slice(&bytes)?;
        let expected_countries: Value =
            serde_json::from_str(crate::localization_data::COUNTRIES_JSON)?;
        let expected_cultures: Value =
            serde_json::from_str(crate::localization_data::CULTURES_JSON)?;
        assert_eq!(parsed["ParentalRatingOptions"], parental_rating_options());
        assert_eq!(parsed["Countries"], expected_countries);
        assert_eq!(parsed["Cultures"], expected_cultures);
        assert_eq!(
            parsed["ExternalIdInfos"],
            json!(external_id_infos_for_item("Series", &provider_ids))
        );
        assert_eq!(
            parsed["PersonExternalIdInfos"],
            json!(external_id_infos_for_item("Person", &provider_ids))
        );
        Ok(())
    }
}
