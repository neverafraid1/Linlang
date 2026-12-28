//! Image requests, rendering and HTTP responses shared with metadata and taxonomy.

use crate::error::{ApiError, ApiResult};
use axum::{
    Json,
    body::Body,
    extract::{Extension, Path, Query, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose};
use emby_metadata::images::{MAX_RENDER_DIMENSION, MAX_STORED_IMAGE_BYTES};
use futures_util::StreamExt;
use serde::{Deserialize, Deserializer, de::Error as _};
use serde_json::{Value, json};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::{
    io::Read,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    path::{Path as FsPath, PathBuf},
};
use tokio_util::io::ReaderStream;
use uuid::Uuid;

use crate::access::can_access_library;
use crate::middleware::auth::AuthenticatedUser;
use crate::resource_ids::{
    is_well_formed_media_id, parse_media_id, resolve_media_resource_kind_cached,
};
use crate::state::ApiState;
use emby_catalog::access::find_person_record_for_user;

/// A remote metadata image should be far smaller than a video asset. Bound
/// administrator URL imports so a bad upstream cannot allocate unbounded RAM.
pub(super) const MAX_REMOTE_IMAGE_BYTES: usize = 32 * 1024 * 1024;
pub(super) const MAX_REMOTE_IMAGE_REDIRECTS: usize = 5;

mod person;
mod plan;
mod remote;
mod render;
mod serve;
mod store;

#[cfg(test)]
mod tests;

use emby_app::artwork::*;
use person::*;
use plan::*;
use remote::*;
use render::*;
use serve::*;
use store::*;

pub(crate) use emby_app::image_store::remove_unreferenced_image_paths;
use emby_app::image_store::{
    canonical_image_type, cleanup_missing_image_record, delete_image_rows,
    format_from_content_type, infer_image_format, save_uploaded_image_bytes,
};
use emby_catalog::libraries::library_fallback_primary_image_tag;
pub(crate) use person::serve_person_image;
pub(crate) use remote::{
    delete_image, delete_image_by_index, delete_image_post, get_remote_image,
    update_image_from_url, update_image_index, upload_image, upload_image_by_index,
};
pub(crate) use remote::{proxy_remote_image_response, save_remote_image};
pub(crate) use serve::{StoredImageOutcome, serve_stored_image_row};
pub(crate) use serve::{list_item_images, serve_item_image};

#[derive(Clone, Default)]
pub(crate) struct ImageQuery {
    pub(super) max_width: Option<u32>,
    pub(super) max_height: Option<u32>,
    pub(super) width: Option<u32>,
    pub(super) height: Option<u32>,
    pub(super) quality: Option<u32>,
    pub(super) tag: Option<String>,
    pub(super) path_tag: Option<String>,
    pub(super) format: Option<String>,
}

impl<'de> Deserialize<'de> for ImageQuery {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let values = std::collections::HashMap::<String, String>::deserialize(deserializer)?;
        let mut query = Self::default();
        for (key, value) in values {
            let value = value.trim();
            let integer = || {
                if value.is_empty() {
                    Ok(None)
                } else {
                    value.parse::<u32>().map(Some).map_err(D::Error::custom)
                }
            };
            match key.to_ascii_lowercase().as_str() {
                "maxwidth" => query.max_width = integer()?,
                "maxheight" => query.max_height = integer()?,
                "width" => query.width = integer()?,
                "height" => query.height = integer()?,
                "quality" => query.quality = integer()?,
                "tag" => query.tag = (!value.is_empty()).then(|| value.to_string()),
                "format" => query.format = (!value.is_empty()).then(|| value.to_string()),
                _ => {}
            }
        }
        Ok(query)
    }
}

impl ImageQuery {
    pub(crate) fn normalized(mut self) -> Self {
        self.max_width = bounded_image_dimension(self.max_width);
        self.max_height = bounded_image_dimension(self.max_height);
        self.width = bounded_image_dimension(self.width);
        self.height = bounded_image_dimension(self.height);
        self.quality = self.quality.filter(|value| *value > 0);
        if !image_format_is_supported(self.format.as_deref()) {
            self.format = None;
        }
        self
    }

    pub(super) fn with_path_options(
        mut self,
        tag: String,
        format: String,
        max_width: String,
        max_height: String,
    ) -> Self {
        let trimmed = tag.trim();
        self.path_tag = (!trimmed.is_empty()).then(|| trimmed.to_owned());
        if !format.is_empty() {
            self.format = Some(format);
        }
        if let Some(value) = parse_image_dimension(&max_width) {
            self.max_width = Some(value);
        }
        if let Some(value) = parse_image_dimension(&max_height) {
            self.max_height = Some(value);
        }
        self
    }

    pub(super) fn matches_current_tag(&self, current_source_tag: &str) -> bool {
        !current_source_tag.is_empty()
            && (self.tag.is_some() || self.path_tag.is_some())
            && [self.tag.as_deref(), self.path_tag.as_deref()]
                .into_iter()
                .flatten()
                .all(|tag| tag.trim() == current_source_tag)
    }
}

pub(super) fn bounded_image_dimension(value: Option<u32>) -> Option<u32> {
    value
        .filter(|value| *value > 0)
        .map(|value| value.min(MAX_RENDER_DIMENSION))
}

pub(super) fn image_format_is_supported(value: Option<&str>) -> bool {
    matches!(
        value
            .map(str::trim)
            .map(|value| value.to_ascii_lowercase())
            .as_deref(),
        Some("jpg" | "jpeg" | "png" | "webp")
    )
}

pub(super) fn parse_image_dimension(value: &str) -> Option<u32> {
    value.parse::<u32>().ok().filter(|value| *value > 0)
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(crate) struct ImageDeleteQuery {
    #[serde(deserialize_with = "crate::query::empty_i32_as_none")]
    pub(super) index: Option<i32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct ImageIndexQuery {
    pub(super) new_index: i32,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct ImageUrlQuery {
    pub(super) url: String,
}

/// The API addresses media through a version Item ID, while artwork belongs to
/// its canonical entity. Non-media owners keep their own storage identity.
#[derive(Clone, Copy)]
pub(super) struct ImageOwner {
    pub(super) storage_type: &'static str,
    pub(super) storage_id: i64,
}
