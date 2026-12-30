//! Direct-link resolution shared by streams, downloads and administrator diagnostics.
use crate::{
    AppError, AppResult,
    authentication::{Accounts, AuthenticatedUser},
    clouddrive::{CloudDriveObserver, local_media_path},
    resource_ids::parse_media_id,
};
use emby_db::{models::MediaItemRow, repo::users::get_name_by_id};
use emby_dto::admin::{
    DirectLinkConfigView, DirectLinkNetworkPolicy, DirectLinkTestRequest,
    UpdateDirectLinkConfigPayload,
};
use emby_playback::{
    delivery::{DeliveryPlan, DirectPlay},
    direct_link::{
        CONFIG_UNAVAILABLE, DirectLinkContext, DirectLinkRequestType, DirectLinkService,
        ResolvedDirectLink,
    },
};
use serde_json::Value;
use std::{net::IpAddr, sync::Arc};

pub const NETWORK_UNAVAILABLE: &str = "Unable to verify client network for direct-link policy";
pub const CONTEXT_UNAVAILABLE: &str = "Unable to resolve direct-link context";

/// Selected version facts consumed by direct play and HLS manifests.
#[derive(Default, Debug)]
pub struct DeliverySource {
    pub id: i64,
    pub library_id: i64,
    pub name: String,
    pub path: Option<String>,
    pub etag: Option<String>,
    pub content_revision: i64,
    pub size: Option<i64>,
    pub container: Option<String>,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub average_frame_rate: Option<f32>,
    pub run_time_ticks: Option<i64>,
    pub media_streams: Value,
    pub media_sources: Value,
    pub target: Option<String>,
}
impl DeliverySource {
    pub fn play_path(&self) -> Option<&str> {
        self.target
            .as_deref()
            .or(self.path.as_deref().filter(|s| !s.is_empty()))
    }
    pub fn remote(&self) -> bool {
        self.play_path()
            .is_some_and(emby_media::strm::is_remote_target)
    }
}
impl From<MediaItemRow> for DeliverySource {
    fn from(row: MediaItemRow) -> Self {
        let target = row.strm_target().map(str::to_owned);
        Self {
            id: row.id,
            library_id: row.library_id,
            name: row.name,
            path: row.path,
            etag: row.etag,
            content_revision: row.content_revision,
            size: row.size,
            container: row.container,
            video_codec: row.video_codec,
            audio_codec: row.audio_codec,
            width: row.width,
            height: row.height,
            average_frame_rate: row.average_frame_rate,
            run_time_ticks: row.run_time_ticks,
            media_streams: row.media_streams,
            media_sources: row.media_sources,
            target,
        }
    }
}

#[derive(Clone)]
pub struct Delivery {
    pub accounts: Accounts,
    pub direct_link: Arc<DirectLinkService>,
    jobs: crate::runtime::JobRuntime,
    clouddrive: Arc<emby_clouddrive::CloudDriveService>,
    relay: emby_media::strm::StrmRelayHandler,
}
impl crate::runtime::ServiceFactory {
    pub fn delivery(
        &self,
        direct_link: Arc<DirectLinkService>,
        clouddrive: Arc<emby_clouddrive::CloudDriveService>,
    ) -> Delivery {
        Delivery {
            accounts: self.accounts(),
            jobs: self.jobs.clone(),
            direct_link,
            clouddrive,
            relay: emby_media::strm::StrmRelayHandler::new(),
        }
    }
}
impl Delivery {
    pub async fn check_subtitle_extraction(&self, library_id: i64, path: &str) -> AppResult<()> {
        if self.direct_link.manages_subtitle_path(library_id, path)?
            || self
                .clouddrive
                .is_managed_media_path(path)
                .await
                .map_err(|message| AppError::ServiceUnavailable(message.into()))?
        {
            return Err(AppError::NotFound(
                "Embedded subtitle extraction is disabled for CloudDrive2 and 302 direct-link mounts"
                    .into(),
            ));
        }
        Ok(())
    }
    pub async fn relay(
        &self,
        url: &str,
        range: Option<&str>,
        head: bool,
    ) -> AppResult<emby_media::strm::RelayResponse> {
        self.relay.relay(url,range,head).await.map_err(|error|{
 tracing::warn!(url=%emby_media::strm::redact_media_url(url),%error,"Remote STRM direct relay failed");
 error.into()
 })
    }
    pub async fn load(&self) -> emby_playback::PlaybackResult<()> {
        self.direct_link.ensure_loaded(&self.accounts.db).await
    }
    pub async fn update(
        &self,
        patch: UpdateDirectLinkConfigPayload,
    ) -> AppResult<DirectLinkConfigView> {
        // A disconnected admin must not leave a committed policy paired with
        // the old resolver and cache.
        let service = Arc::clone(&self.direct_link);
        let pool = self.accounts.db.clone();
        self.jobs
            .run_owned(async move { service.update(&pool, patch).await.map_err(AppError::from) })
            .await
    }
    pub async fn username(&self, auth: &AuthenticatedUser) -> AppResult<String> {
        if auth.user_id.is_nil() {
            // Server-wide admin API keys have no associated user row.
            Ok("API Key".into())
        } else if let Some(name) = auth
            .user_name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            Ok(name.to_owned())
        } else {
            get_name_by_id(&self.accounts.db, auth.user_id)
                .await?
                .ok_or_else(|| AppError::Unauthorized("User no longer exists".into()))
        }
    }

    pub async fn test_source(
        &self,
        req: &DirectLinkTestRequest,
    ) -> AppResult<(String, Option<DeliverySource>)> {
        let Some(item_id) = req.item_id.as_deref() else {
            let path = req
                .path
                .as_deref()
                .map(str::trim)
                .filter(|path| !path.is_empty())
                .ok_or_else(|| AppError::ValidationError("ItemId or Path is required".into()))?;
            return Ok((path.to_owned(), None));
        };

        let id = parse_media_id(item_id)
            .ok_or_else(|| AppError::ValidationError("Invalid ItemId".into()))?;
        let row = emby_db::repo::items::get_by_id_projected(
            &self.accounts.db,
            id,
            emby_db::repo::items::MediaItemFields::PLAYBACK,
        )
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Item {id} not found")))?;
        let path = row
            .play_path()
            .filter(|path| !path.trim().is_empty())
            .ok_or_else(|| AppError::ValidationError("Item has no playback path".into()))?;
        Ok((path.to_owned(), Some(row.into())))
    }

    pub async fn decide<E>(
        &self,
        auth: &AuthenticatedUser,
        mut ctx: DirectLinkContext,
        network: impl Future<Output = Result<(Option<IpAddr>, bool), E>>,
    ) -> AppResult<DeliveryPlan<ResolvedDirectLink>> {
        if self.load().await.is_err() {
            return Ok(self.rejected(ctx, false, CONFIG_UNAVAILABLE));
        }
        let config = self.direct_link.config();
        let download = ctx.request_type == DirectLinkRequestType::Download;
        if !config.matches_scope(ctx.library_id, &ctx.path, false, download) {
            return Ok(DeliveryPlan::Continue);
        }
        let wan_only = config.network_policy == DirectLinkNetworkPolicy::WanOnly;
        match network.await {
            Ok((_, true)) if wan_only => return Ok(DeliveryPlan::Continue),
            Ok((ip, lan)) => {
                ctx.client_ip = ip;
                ctx.is_lan = lan;
            }
            Err(_) if wan_only => {
                return Ok(self.rejected(ctx, config.allow_fallback, NETWORK_UNAVAILABLE));
            }
            Err(_) => {}
        }
        ctx.username = match self.username(auth).await {
            Ok(name) => name,
            Err(error @ AppError::Unauthorized(_)) => return Err(error),
            Err(_) => return Ok(self.rejected(ctx, config.allow_fallback, CONTEXT_UNAVAILABLE)),
        };
        let intent = ctx.request_type;
        let path = local_media_path(&ctx.path).map(str::to_owned);
        let resolution = self.direct_link.resolve(ctx).await;
        let observer = CloudDriveObserver(&self.clouddrive);
        let local = path.as_deref().map(|local_media_path| DirectPlay {
            session_id: &auth.session_id,
            local_media_path,
            observer: &observer,
        });
        Ok(resolution.into_plan(intent, local))
    }
    fn rejected(
        &self,
        ctx: DirectLinkContext,
        allow_fallback: bool,
        message: &'static str,
    ) -> DeliveryPlan<ResolvedDirectLink> {
        let intent = ctx.request_type;
        self.direct_link
            .record_error(ctx, allow_fallback, message)
            .into_plan(intent, None)
    }
}
