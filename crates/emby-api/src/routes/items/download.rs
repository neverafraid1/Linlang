//! Direct item file download and remote STRM download relay.

use std::net::SocketAddr;

use crate::error::{ApiError, ApiResult};
use axum::{
    extract::{ConnectInfo, Extension, Path, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use emby_playback::direct_link::DirectLinkRequestType;

use super::ItemRoutes;
use crate::access::require_item_with_permissions;
use crate::delivery::{DirectLinkRequest, playback_response, try_direct_link_redirect};
use crate::middleware::auth::AuthenticatedUser;
use emby_app::browse::items::query::parse_item_resource_id;

// ── 文件下载 ──────────────────────────────────────────────────

pub(super) async fn download_item(
    State(state): State<ItemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    auth_epoch: Option<Extension<emby_app::authentication::RequestAuthEpoch>>,
    method: Method,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Path(id): Path<String>,
) -> ApiResult<Response> {
    serve_item_file(
        state,
        auth,
        auth_epoch,
        method,
        headers,
        connect_info,
        id,
        true,
    )
    .await
}

pub(super) async fn file_item(
    State(state): State<ItemRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    auth_epoch: Option<Extension<emby_app::authentication::RequestAuthEpoch>>,
    method: Method,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Path(id): Path<String>,
) -> ApiResult<Response> {
    // `/Items/{Id}/File` is a content URL, not the policy-gated download
    // feature. Real Emby keeps it accessible when downloads are disabled.
    serve_item_file(
        state,
        auth,
        auth_epoch,
        method,
        headers,
        connect_info,
        id,
        false,
    )
    .await
}

async fn revalidate_download_auth_epoch(
    delivery: &emby_app::delivery::Delivery,
    auth: &AuthenticatedUser,
    auth_epoch: Option<Extension<emby_app::authentication::RequestAuthEpoch>>,
) -> ApiResult<()> {
    if let Some(Extension(emby_app::authentication::RequestAuthEpoch(ep))) = auth_epoch
        && ep != delivery.auth_cache_epoch()
    {
        delivery.accounts.revalidate_active_auth(auth).await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn serve_item_file(
    state: ItemRoutes,
    auth: AuthenticatedUser,
    auth_epoch: Option<Extension<emby_app::authentication::RequestAuthEpoch>>,
    method: Method,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    id: String,
    enforce_download_policy: bool,
) -> ApiResult<Response> {
    let uid = parse_item_resource_id(&id)?;
    let (row, permissions) =
        require_item_with_permissions(state.browse.catalog_access(), auth.user_id, uid)
            .await
            .map_err(emby_app::AppError::from)?;
    if (enforce_download_policy || !permissions.allows("EnableMediaPlayback"))
        && let Some(user_name) = permissions
            .denied_user_name(
                state.browse.catalog_access(),
                auth.user_id,
                "EnableContentDownloading",
            )
            .await
            .map_err(emby_app::AppError::from)?
    {
        let feature = if enforce_download_policy {
            "DownloadContent"
        } else {
            "MediaPlayback"
        };
        return Ok((
            StatusCode::FORBIDDEN,
            [(header::CONTENT_TYPE, "text/plain")],
            format!("User {user_name} does not have access to {feature} feature."),
        )
            .into_response());
    }
    if row.is_folder {
        return Err(ApiError::NotFound("Item has no downloadable file".into()));
    }
    let row = emby_app::delivery::DeliverySource::from(row);
    if !enforce_download_policy && !permissions.allows("EnableContentDownloading") {
        let remote_cap = crate::access::resolve_remote_bitrate_cap(
            &state.delivery.accounts,
            &permissions,
            &headers,
            connect_info.as_ref().map(|Extension(info)| info),
        )
        .await?;
        if let Some(cap) = remote_cap
            && emby_app::streaming::source_bitrate_bps(&row).is_some_and(|br| br > cap)
        {
            return Err(ApiError::Forbidden(
                "Media bitrate exceeds remote client bitrate limit".into(),
            ));
        }
    }
    let path = row
        .play_path()
        .ok_or_else(|| ApiError::NotFound("Item has no file path".into()))?;

    let local = state
        .delivery
        .open_media_for_delivery(&row, path)
        .await
        .map_err(|error| match error {
            emby_app::AppError::NotFound(_) => {
                ApiError::NotFound("Item has no downloadable file".into())
            }
            other => ApiError::from(other),
        })?;
    let permit = if method == Method::GET {
        let reserved = if enforce_download_policy {
            state.delivery.reserve_download_transfer(&auth, row.id)?
        } else {
            state
                .delivery
                .reserve_stream(&auth, &permissions, row.id, None)?
        };
        revalidate_download_auth_epoch(&state.delivery, &auth, auth_epoch).await?;
        reserved
    } else {
        None
    };
    if method == Method::GET
        && let Some(response) = try_direct_link_redirect(
            &state.delivery,
            &auth,
            &row,
            path,
            DirectLinkRequest {
                request_type: DirectLinkRequestType::Download,
                headers: &headers,
                connect_info,
                play_session_id: None,
            },
        )
        .await
    {
        return Ok(playback_response(permit, response));
    }

    let response = if let Some(verified) = local {
        serve_local_download(verified, path, headers).await?
    } else {
        let download_name = safe_remote_download_filename(&row);
        crate::media_io::relay_remote_media(
            &state.delivery,
            path,
            "application/octet-stream",
            headers,
            Some(attachment_header(&download_name)),
            method == Method::HEAD,
        )
        .await
    };
    Ok(playback_response(permit, response))
}

async fn serve_local_download(
    verified: emby_app::delivery::VerifiedLocalFile,
    path: &str,
    headers: HeaderMap,
) -> ApiResult<Response> {
    let content_type = match std::path::Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_lowercase())
        .as_deref()
    {
        Some("mp4") => "video/mp4",
        Some("mkv") => "video/x-matroska",
        Some("avi") => "video/x-msvideo",
        Some("mov") => "video/quicktime",
        _ => "application/octet-stream",
    };
    let download_name = std::path::Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .unwrap_or("download");
    let disposition = attachment_header(download_name);
    crate::media_io::serve_verified_local_media(verified, content_type, headers, Some(disposition))
        .await
        .map_err(|(op, error)| {
            if error.kind() == std::io::ErrorKind::NotFound {
                return ApiError::NotFound("Item has no downloadable file".into());
            }
            ApiError::IoError(std::io::Error::new(
                error.kind(),
                format!("Cannot {op} file: {error}"),
            ))
        })
}

pub(super) fn attachment_header(path: &str) -> String {
    format!("attachment; filename=\"{}\"", urlencoding::encode(path))
}

pub(super) fn safe_remote_download_filename(row: &emby_app::delivery::DeliverySource) -> String {
    let base = row
        .path
        .as_deref()
        .and_then(|p| std::path::Path::new(p).file_stem())
        .and_then(|s| s.to_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            let trimmed = row.name.trim();
            if trimmed.is_empty() { "media" } else { trimmed }
        });
    let sanitized: String = base
        .chars()
        .map(|ch| match ch {
            '/' | '\\' | '\r' | '\n' | '"' => '_',
            _ => ch,
        })
        .collect();
    if let Some(container) = row
        .container
        .as_deref()
        .and_then(|c| c.split(',').next())
        .map(str::trim)
        .filter(|c| !c.is_empty() && c.chars().all(|ch| ch.is_ascii_alphanumeric()))
    {
        format!("{sanitized}.{container}")
    } else {
        sanitized
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn download_disposition_matches_emby_path_encoding() {
        let value = attachment_header("电影\n\"test\".mkv");
        assert!(value.is_ascii());
        assert!(!value.contains('\n'));
        assert_eq!(
            value,
            "attachment; filename=\"%E7%94%B5%E5%BD%B1%0A%22test%22.mkv\""
        );
    }
}
