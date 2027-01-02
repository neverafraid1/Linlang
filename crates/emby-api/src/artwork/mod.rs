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
use emby_app::artwork::assets::*;
use emby_app::artwork::remote::{
    ImageChange, RemoteImages, read_remote_image_bytes, send_remote_image_request,
};
use serde::{Deserialize, Deserializer, de::Error as _};
use serde_json::{Value, json};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::{
    io::Read,
    path::{Path as FsPath, PathBuf},
};
use tokio_util::io::ReaderStream;
use uuid::Uuid;

use crate::access::can_access_library;
use crate::middleware::auth::{AccessPrincipal, AuthenticatedUser};
use crate::state::ArtworkRoutes;
use emby_app::resource_ids::{
    is_well_formed_media_id, parse_media_id, resolve_media_resource_kind_cached,
};
use emby_catalog::access::find_person_record_for_user;

mod person;
mod plan;
mod remote;
mod render;
mod serve;

#[cfg(test)]
mod tests;

use emby_app::artwork::*;
use emby_catalog::presentation::stable_tag;
use person::*;
use plan::*;
#[cfg(test)]
use remote::{build_proxied_image_response, map_upstream_remote_image_error_status};
use render::*;
use serve::*;

#[cfg(test)]
use emby_app::image_store::canonical_image_type;
use emby_app::image_store::{infer_image_format, parse_known_image_type};
use emby_catalog::libraries::library_fallback_primary_image_tag;
pub(crate) use person::serve_person_image;
pub(crate) use plan::{
    image_cache_control_for_query, not_modified_image_response_with_cache_control,
};
pub(crate) use remote::proxy_remote_image_response;
pub(crate) use remote::{
    delete_image, delete_image_by_index, delete_image_post, get_remote_image,
    update_image_from_url, update_image_index, upload_image, upload_image_by_index,
};
pub(crate) use render::image_response_builder;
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

fn parse_optional_u32_entry<'de, A>(map: &mut A) -> Result<Option<u32>, A::Error>
where
    A: serde::de::MapAccess<'de>,
{
    let raw = map.next_value::<std::borrow::Cow<'de, str>>()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        Ok(None)
    } else {
        trimmed.parse::<u32>().map(Some).map_err(A::Error::custom)
    }
}

fn parse_optional_string_entry<'de, A>(map: &mut A) -> Result<Option<String>, A::Error>
where
    A: serde::de::MapAccess<'de>,
{
    let raw = map.next_value::<std::borrow::Cow<'de, str>>()?;
    let trimmed = raw.trim();
    Ok((!trimmed.is_empty()).then(|| trimmed.to_owned()))
}

impl<'de> Deserialize<'de> for ImageQuery {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ImageQueryVisitor;

        impl<'de> serde::de::Visitor<'de> for ImageQueryVisitor {
            type Value = ImageQuery;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("image query parameters")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut query = ImageQuery::default();
                while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                    let key = key.as_ref();
                    if key.eq_ignore_ascii_case("maxwidth") {
                        query.max_width = parse_optional_u32_entry(&mut map)?;
                    } else if key.eq_ignore_ascii_case("maxheight") {
                        query.max_height = parse_optional_u32_entry(&mut map)?;
                    } else if key.eq_ignore_ascii_case("width") {
                        query.width = parse_optional_u32_entry(&mut map)?;
                    } else if key.eq_ignore_ascii_case("height") {
                        query.height = parse_optional_u32_entry(&mut map)?;
                    } else if key.eq_ignore_ascii_case("quality") {
                        query.quality = parse_optional_u32_entry(&mut map)?;
                    } else if key.eq_ignore_ascii_case("tag") {
                        query.tag = parse_optional_string_entry(&mut map)?;
                    } else if key.eq_ignore_ascii_case("format") {
                        query.format = parse_optional_string_entry(&mut map)?;
                    } else {
                        let _ = map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(query)
            }
        }

        deserializer.deserialize_map(ImageQueryVisitor)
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
