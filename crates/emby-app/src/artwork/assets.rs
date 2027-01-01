//! Artwork ownership, access checks and storage projections.
use super::remote::RemoteImages;
use crate::{
    AppError, AppResult,
    authentication::AccessPrincipal,
    image_store::{
        ImageDimensions, ImageStore, ImageStoreContext, format_from_content_type,
        remove_unreferenced_image_paths,
    },
    resource_ids::{ResourceLookup, parse_media_id, resolve_media_resource_kind_cached},
};
use emby_catalog::{access::can_access_library, presentation::stable_tag};
use emby_db::repo::{
    images,
    people::{self, ConditionalLocalImageUpdate},
};
use serde_json::Value;
use std::path::PathBuf;
use uuid::Uuid;

pub const MAX_RENDER_DIMENSION: u32 = emby_metadata::images::MAX_RENDER_DIMENSION;
pub const MAX_STORED_IMAGE_BYTES: u64 = emby_metadata::images::MAX_STORED_IMAGE_BYTES;
#[derive(Clone)]
pub struct Artwork {
    db: emby_db::PgPool,
    access: emby_catalog::access::CatalogAccess,
    pub resources: ResourceLookup,
    pub store: ImageStore,
    pub remote: RemoteImages,
    pub media_cache: emby_catalog::MediaReadCache,
    pub cache_dir: PathBuf,
    jobs: crate::runtime::JobRuntime,
}
impl crate::runtime::ServiceFactory {
    pub fn artwork(&self, remote: RemoteImages) -> Artwork {
        Artwork {
            db: self.db.clone(),
            access: emby_catalog::access::CatalogAccess::new(
                self.db.clone(),
                self.authorization.clone(),
            ),
            resources: self.resources(),
            store: remote.store.clone(),
            remote,
            media_cache: self.media_cache.clone(),
            cache_dir: self.config.cache_dir.clone(),
            jobs: self.jobs.clone(),
        }
    }
}
#[derive(Clone, Debug)]
pub struct StoredImage {
    pub id: i64,
    pub item_id: i64,
    pub owner_type: Option<String>,
    pub image_type: String,
    pub image_index: i32,
    pub path: String,
    pub tag: String,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub size: Option<i64>,
    pub format: Option<String>,
}
impl From<emby_db::models::ImageRow> for StoredImage {
    fn from(row: emby_db::models::ImageRow) -> Self {
        Self {
            id: row.id,
            item_id: row.item_id,
            owner_type: row.owner_type,
            image_type: row.image_type,
            image_index: row.image_index,
            path: row.path,
            tag: row.tag,
            width: row.width,
            height: row.height,
            size: row.size,
            format: row.format,
        }
    }
}

/// Delivery metadata belongs to a single authorized read. Cached media
/// versions and synthetic image rows remain ordinary stored images.
pub struct DeliveredImage {
    pub image: StoredImage,
    pub is_generated_cover: bool,
}

impl std::ops::Deref for DeliveredImage {
    type Target = StoredImage;
    fn deref(&self) -> &StoredImage {
        &self.image
    }
}

impl std::borrow::Borrow<StoredImage> for DeliveredImage {
    fn borrow(&self) -> &StoredImage {
        &self.image
    }
}

impl From<emby_db::models::ImageRow> for DeliveredImage {
    fn from(row: emby_db::models::ImageRow) -> Self {
        Self {
            image: row.into(),
            is_generated_cover: false,
        }
    }
}

#[derive(Clone, Debug)]
pub struct VersionArtwork {
    pub entity_id: i64,
    pub library_id: i64,
    pub item_type: String,
    pub official_rating: Option<String>,
    pub tags: Value,
    pub image: Option<StoredImage>,
}
impl From<images::MediaVersionImageTarget> for VersionArtwork {
    fn from(row: images::MediaVersionImageTarget) -> Self {
        Self {
            entity_id: row.entity_id,
            library_id: row.library_id,
            item_type: row.item_type,
            official_rating: row.official_rating,
            tags: row.tags,
            image: row.image.map(Into::into),
        }
    }
}
/// The API addresses media through a version Item ID, while artwork belongs to
/// its canonical entity. Non-media owners keep their own storage identity.
#[derive(Clone, Copy)]
pub struct ImageOwner {
    pub storage_type: &'static str,
    pub storage_id: i64,
}

impl ImageStoreContext for Artwork {
    fn store(&self) -> ImageStore {
        self.store.clone()
    }

    async fn validate_image(&self, body: bytes::Bytes) -> crate::AppResult<ImageDimensions> {
        let permit = self.remote.acquire_image_render_permit().await?;
        crate::image_store::validate_and_measure_image(body, permit).await
    }
}

pub async fn resolve_image_owner_result(state: &Artwork, id: i64) -> AppResult<ImageOwner> {
    let not_found = || AppError::NotFound(format!("Item or library {id} not found"));
    match resolve_media_resource_kind_cached(&state.resources, id).await? {
        Some(emby_core::state::MediaResourceKind::MediaVersion) => {
            let entity_id = emby_db::repo::items::entity_id_for_version(&state.db, id)
                .await?
                .ok_or_else(not_found)?;
            Ok(ImageOwner {
                storage_type: "Entity",
                storage_id: entity_id,
            })
        }
        Some(emby_core::state::MediaResourceKind::Library) => Ok(ImageOwner {
            storage_type: "Library",
            storage_id: id,
        }),
        Some(emby_core::state::MediaResourceKind::Collection) => Ok(ImageOwner {
            storage_type: "Collection",
            storage_id: id,
        }),
        Some(emby_core::state::MediaResourceKind::Genre) => Ok(ImageOwner {
            storage_type: "Genre",
            storage_id: id,
        }),
        Some(emby_core::state::MediaResourceKind::Person) => Ok(ImageOwner {
            storage_type: "Person",
            storage_id: id,
        }),
        Some(
            emby_core::state::MediaResourceKind::Playlist
            | emby_core::state::MediaResourceKind::ExternalListItem,
        )
        | None => Err(not_found()),
    }
}

pub async fn resolve_image_owner_from_str(state: &Artwork, id: &str) -> AppResult<ImageOwner> {
    if let Some(parsed) = parse_media_id(id) {
        return resolve_image_owner_result(state, parsed).await;
    }
    if let Some(person) = emby_db::repo::people::get_by_identity(&state.db, id).await? {
        return Ok(ImageOwner {
            storage_type: "Person",
            storage_id: person.id,
        });
    }
    Err(AppError::ValidationError("Invalid item ID".into()))
}

pub fn parse_image_owner_id(id: &str) -> AppResult<i64> {
    parse_media_id(id).ok_or_else(|| AppError::ValidationError("Invalid item ID".into()))
}

pub async fn require_image_owner_access(
    state: &Artwork,
    principal: AccessPrincipal,
    is_admin: bool,
    id: i64,
) -> AppResult<ImageRead> {
    let kind = resolve_media_resource_kind_cached(&state.resources, id).await?;
    require_image_owner_access_for_kind(state, principal, is_admin, id, kind).await
}

fn collection_cover_access_decision(
    principal: AccessPrincipal,
    is_admin: bool,
    owner_user_id: Option<Uuid>,
) -> Option<bool> {
    match principal {
        AccessPrincipal::UnboundAdminApiKey => Some(true),
        // Anonymous image requests must NEVER read private user collection covers.
        AccessPrincipal::AnonymousImage => Some(owner_user_id.is_none()),
        AccessPrincipal::User(uid) => {
            if is_admin || owner_user_id == Some(uid) {
                Some(true)
            } else if owner_user_id.is_some() {
                Some(false)
            } else {
                None
            }
        }
    }
}

async fn require_collection_image_access(
    state: &Artwork,
    principal: AccessPrincipal,
    is_admin: bool,
    id: i64,
) -> AppResult<ImageOwner> {
    let pool = &state.db;
    let not_found = || AppError::NotFound(format!("Item or library {id} not found"));
    let collection = emby_db::repo::collections::get_by_id(pool, id)
        .await?
        .ok_or_else(not_found)?;
    match collection_cover_access_decision(principal, is_admin, collection.user_id) {
        Some(true) => {
            return Ok(ImageOwner {
                storage_type: "Collection",
                storage_id: id,
            });
        }
        Some(false) => return Err(not_found()),
        None => {}
    }
    let AccessPrincipal::User(user_id) = principal else {
        return Err(not_found());
    };
    let access =
        emby_catalog::access::UserAccessContext::load(state.catalog_access(), user_id).await?;
    if access.is_admin {
        return Ok(ImageOwner {
            storage_type: "Collection",
            storage_id: id,
        });
    }
    if access.visible_library_ids.is_empty() {
        return Err(not_found());
    }
    if let Some(ext_list) =
        emby_db::repo::external_lists::get_by_target_collection_id(pool, id).await?
    {
        if emby_catalog::charts::external_collection_scope(
            pool,
            user_id,
            is_admin,
            &collection,
            ext_list.source_library_ids.as_deref(),
            &access,
        )
        .await?
        .is_some()
        {
            return Ok(ImageOwner {
                storage_type: "Collection",
                storage_id: id,
            });
        }
        return Err(not_found());
    }
    let browse = emby_db::repo::collections::browse_page(
        pool,
        &emby_db::repo::collections::CollectionBrowseQuery {
            viewer_user_id: user_id,
            is_admin: false,
            visible_library_ids: &access.visible_library_ids,
            policy: access.visibility_policy(),
            collection_ids: &[id],
            requested_item_ids: &[],
            exclude_tokens: &[],
            include_user_data: false,
            is_favorite: None,
            search_term: None,
            enable_chinese_search: false,
            enable_pinyin_sort: false,
            name_starts_with: None,
            name_starts_with_or_greater: None,
            name_less_than: None,
            sort_by: None,
            sort_order: None,
            start_index: 0,
            limit: Some(0),
        },
    )
    .await?;
    if browse.total_count > 0 {
        return Ok(ImageOwner {
            storage_type: "Collection",
            storage_id: id,
        });
    }
    Err(not_found())
}

/// Carry the principal through to the actual slot lookup. A concurrent
/// replacement must not inherit a decision made for another image tag.
#[derive(Clone, Copy)]
pub struct ImageRead {
    owner: ImageOwner,
    principal: AccessPrincipal,
}

impl std::ops::Deref for ImageRead {
    type Target = ImageOwner;
    fn deref(&self) -> &ImageOwner {
        &self.owner
    }
}

impl From<ImageOwner> for ImageRead {
    fn from(owner: ImageOwner) -> Self {
        Self {
            owner,
            principal: AccessPrincipal::AnonymousImage,
        }
    }
}

pub async fn require_image_owner_access_for_kind(
    state: &Artwork,
    principal: AccessPrincipal,
    is_admin: bool,
    id: i64,
    kind: Option<emby_core::state::MediaResourceKind>,
) -> AppResult<ImageRead> {
    let owner = authorize_owner(state, principal, is_admin, id, kind).await?;
    Ok(ImageRead { owner, principal })
}

async fn authorize_owner(
    state: &Artwork,
    principal: AccessPrincipal,
    is_admin: bool,
    id: i64,
    kind: Option<emby_core::state::MediaResourceKind>,
) -> AppResult<ImageOwner> {
    let pool = &state.db;
    let not_found = || AppError::NotFound(format!("Item or library {id} not found"));
    let access_uid = match principal {
        AccessPrincipal::User(uid) => uid,
        AccessPrincipal::UnboundAdminApiKey | AccessPrincipal::AnonymousImage => Uuid::nil(),
    };
    match kind {
        Some(emby_core::state::MediaResourceKind::MediaVersion) => {
            let item = emby_db::repo::items::get_by_id_projected(
                pool,
                id,
                emby_db::repo::items::MediaItemFields::ACCESS,
            )
            .await?
            .ok_or_else(not_found)?;
            let allowed = match principal {
                AccessPrincipal::User(uid) => match emby_catalog::access::require_item_row_access(
                    state.catalog_access(),
                    uid,
                    &item,
                )
                .await
                {
                    Ok(()) => true,
                    Err(emby_db::DbError::NotFound(_)) => false,
                    Err(error) => return Err(error.into()),
                },
                AccessPrincipal::UnboundAdminApiKey | AccessPrincipal::AnonymousImage => {
                    can_access_library(state.catalog_access(), Uuid::nil(), item.library_id).await?
                }
            };
            if allowed {
                Ok(ImageOwner {
                    storage_type: "Entity",
                    storage_id: item.entity_id,
                })
            } else {
                Err(not_found())
            }
        }
        Some(emby_core::state::MediaResourceKind::Library) => {
            if can_access_library(state.catalog_access(), access_uid, id).await? {
                Ok(ImageOwner {
                    storage_type: "Library",
                    storage_id: id,
                })
            } else {
                Err(not_found())
            }
        }
        Some(emby_core::state::MediaResourceKind::Collection) => {
            require_collection_image_access(state, principal, is_admin, id).await
        }
        Some(emby_core::state::MediaResourceKind::Genre) => {
            emby_catalog::taxonomy::visible_genre_by_id(state.catalog_access(), access_uid, id)
                .await?
                .ok_or_else(not_found)?;
            Ok(ImageOwner {
                storage_type: "Genre",
                storage_id: id,
            })
        }
        Some(
            emby_core::state::MediaResourceKind::Playlist
            | emby_core::state::MediaResourceKind::Person
            | emby_core::state::MediaResourceKind::ExternalListItem,
        )
        | None => Err(not_found()),
    }
}
pub struct ChapterImageAsset {
    pub path: PathBuf,
    pub tag: String,
}

pub async fn chapter_image_asset(
    state: &Artwork,
    item_id: i64,
    index: i32,
) -> AppResult<Option<ChapterImageAsset>> {
    let Some(index) = usize::try_from(index).ok() else {
        return Ok(None);
    };
    let Some(item) = emby_db::repo::items::get_by_id_projected(
        &state.db,
        item_id,
        emby_db::repo::items::MediaItemFields {
            chapters: true,
            images: false,
            ..emby_db::repo::items::MediaItemFields::BASIC
        },
    )
    .await?
    else {
        return Ok(None);
    };
    let Some(chapter) = item
        .chapters
        .as_array()
        .and_then(|chapters| chapters.get(index))
    else {
        return Ok(None);
    };
    let Some(path) = chapter
        .get("ImagePath")
        .and_then(Value::as_str)
        .filter(|path| !path.is_empty())
    else {
        return Ok(None);
    };
    let path = PathBuf::from(path);
    let chapter_cache_dir = state.cache_dir.join("chapters").join(item_id.to_string());
    if !path.starts_with(&chapter_cache_dir) {
        tracing::warn!(item_id = %item_id, path = %path.display(), "Ignoring chapter image outside its cache directory");
        return Ok(None);
    }
    let tag = chapter
        .get("ImageTag")
        .and_then(Value::as_str)
        .filter(|tag| !tag.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| stable_tag(&path.to_string_lossy()));
    Ok(Some(ChapterImageAsset { path, tag }))
}

fn resolve_external_list_image_target<'a>(
    item: &'a emby_db::models::ExternalListItemRow,
    image_type: &str,
    index: i32,
) -> Option<(&'a str, String)> {
    if index != 0 {
        return None;
    }
    if image_type.eq_ignore_ascii_case("Primary") {
        let url = item
            .poster_url
            .as_deref()
            .map(str::trim)
            .filter(|url| !url.is_empty())?;
        return Some((
            url,
            emby_catalog::charts::external_item_primary_image_tag(item.id, url),
        ));
    }
    if image_type.eq_ignore_ascii_case("Backdrop") {
        let url = item
            .backdrop_url
            .as_deref()
            .map(str::trim)
            .filter(|url| !url.is_empty())?;
        return Some((
            url,
            emby_catalog::charts::external_item_backdrop_image_tag(item.id, url),
        ));
    }
    None
}

pub fn backfill_dimensions(state: &Artwork, row: &StoredImage, (w, h): (u32, u32)) {
    let (Ok(width), Ok(height)) = (i32::try_from(w), i32::try_from(h)) else {
        return;
    };
    let db = state.db.clone();
    let id = row.id;
    let tag = row.tag.clone();
    let path = row.path.clone();
    if let Err(error) = state.jobs.spawn_owned(async move {
        if let Err(error) =
            images::backfill_dimensions_if_missing(&db, id, &tag, &path, width, height).await
        {
            tracing::debug!(image_id = id, %error, "Cannot backfill image dimensions");
        }
    }) {
        tracing::debug!(%error,"Dimension backfill skipped during shutdown");
    }
}

pub async fn clear_missing_portrait(state: &Artwork, record: &emby_catalog::people::PersonRecord) {
    let (Some(key), Some(path), Some(modified)) = (
        record.person.id.as_deref(),
        record.image_path.as_deref(),
        record.date_modified,
    ) else {
        return;
    };
    match people::clear_missing_local_image(&state.db, key, path, modified).await {
        Ok(true) => state.media_cache.invalidate_media_read_cache().await,
        Ok(false) => {}
        Err(error) => {
            tracing::warn!(person = key, %error, "Cannot clear missing person image reference")
        }
    }
}

/// Preserve the nullable database values separately from any derived cache tag.
#[derive(Clone)]
pub struct RemotePortrait {
    pub identity_key: Option<String>,
    pub image_path: Option<String>,
    pub image_url: String,
    pub primary_image_tag: Option<String>,
}

impl RemotePortrait {
    pub fn cache_tag(&self) -> String {
        // A tag belonging to a missing local file cannot identify remote bytes.
        self.primary_image_tag
            .as_ref()
            .filter(|_| self.image_path.is_none())
            .cloned()
            .unwrap_or_else(|| stable_tag(&self.image_url))
    }

    pub async fn is_current(&self, state: &Artwork) -> AppResult<bool> {
        let Some(key) = self.identity_key.as_deref() else {
            return Ok(true);
        };
        let current = people::get_by_identity(&state.db, key).await?;
        Ok(current.is_some_and(|row| {
            row.image_path == self.image_path
                && row.image_url.as_deref() == Some(self.image_url.as_str())
                && row.primary_image_tag == self.primary_image_tag
        }))
    }

    /// Return false if a newer portrait won and the caller must reload it.
    pub async fn publish_bytes(
        &self,
        state: &Artwork,
        bytes: bytes::Bytes,
        mime: &'static str,
        guard: tokio::sync::OwnedMutexGuard<()>,
    ) -> AppResult<(String, AppResult<bool>)> {
        let owner = state.clone();
        let portrait = self.clone();
        state
            .jobs
            .run_owned(async move {
                let _guard = guard;
                let tagged = crate::image_store::tag_image_bytes_async(bytes).await?;
                let tag = tagged.tag().to_owned();
                Ok((tag, portrait.publish(&owner, tagged, mime).await))
            })
            .await
    }
    async fn publish(
        &self,
        state: &Artwork,
        tagged: emby_metadata::images::TaggedImage<bytes::Bytes>,
        mime: &str,
    ) -> AppResult<bool> {
        let Some(identity_key) = self.identity_key.as_deref() else {
            return Ok(true);
        };
        let stored = tagged
            .store(&state.cache_dir, Some(mime), format_from_content_type(mime))
            .await?;
        let path = stored.path.to_string_lossy().into_owned();
        let result = people::set_local_image_if_unchanged(
            &state.db,
            identity_key,
            self.image_path.as_deref(),
            Some(self.image_url.as_str()),
            self.primary_image_tag.as_deref(),
            &path,
            &stored.tag,
        )
        .await?;
        match result {
            ConditionalLocalImageUpdate::Updated(previous) => {
                if let Some(old_path) = previous.filter(|old| old != &path) {
                    remove_unreferenced_image_paths(&state.store, &[old_path]).await;
                }
                Ok(true)
            }
            ConditionalLocalImageUpdate::Stale => {
                // Shared blobs are reclaimed by the pruner after its grace
                // period. Never unlink a path another writer may be adopting.
                remove_unreferenced_image_paths(&state.store, &[path]).await;
                Ok(false)
            }
        }
    }
}

pub enum ExternalArtwork {
    Unknown,
    Missing,
    Remote(String, String),
}
impl Artwork {
    pub fn try_acquire_render_lease(&self) -> Option<crate::runtime::MaintenanceLease> {
        self.jobs.try_acquire_maintenance_lease()
    }

    pub fn catalog_access(&self) -> emby_catalog::access::AccessService<'_> {
        self.access.service()
    }
    pub async fn external(
        &self,
        principal: AccessPrincipal,
        admin: bool,
        id: i64,
        kind: &str,
        index: i32,
    ) -> AppResult<ExternalArtwork> {
        let user = match principal {
            // Never proxy outbound remote images or probe restricted external lists
            // on unauthenticated image requests.
            AccessPrincipal::AnonymousImage => return Ok(ExternalArtwork::Missing),
            AccessPrincipal::UnboundAdminApiKey => Uuid::nil(),
            AccessPrincipal::User(uid) => uid,
        };
        let Some((item, list)) =
            emby_db::repo::external_lists::get_item_by_id(&self.db, id).await?
        else {
            return Ok(ExternalArtwork::Unknown);
        };
        if emby_catalog::charts::can_access_external_list_virtual_item(
            self.catalog_access(),
            user,
            admin,
            &item,
            &list,
        )
        .await?
            && let Some((url, tag)) = resolve_external_list_image_target(&item, kind, index)
        {
            return Ok(ExternalArtwork::Remote(url.to_owned(), tag));
        }
        Ok(ExternalArtwork::Missing)
    }
    pub async fn owner_image(
        &self,
        read: impl Into<ImageRead>,
        kind: &str,
        index: i32,
    ) -> AppResult<Option<DeliveredImage>> {
        Ok(self
            .authorized_images(read.into(), Some((kind, index)))
            .await?
            .pop())
    }

    async fn authorized_images(
        &self,
        read: ImageRead,
        slot: Option<(&str, i32)>,
    ) -> AppResult<Vec<DeliveredImage>> {
        use crate::cover_generator::{
            CoverTargetKind, Delivery, check_cover_delivery, schedule_cover_repair,
        };
        use emby_catalog::covers::CoverAudience;

        let owner = read.storage_type;
        let id = read.storage_id;
        let target = match owner {
            "Library" => CoverTargetKind::Library,
            "Collection" => CoverTargetKind::Collection,
            _ => {
                let rows = match slot {
                    Some((kind, index)) => {
                        images::get_owner_image(&self.db, owner, id, kind, index)
                            .await?
                            .into_iter()
                            .collect()
                    }
                    None => images::list_owner_images_ordered(&self.db, owner, id).await?,
                };
                return Ok(rows.into_iter().map(Into::into).collect());
            }
        };
        let tx = emby_db::DbTransaction::begin_repeatable_read_read_only(&self.db).await?;
        let rows = match slot {
            Some((kind, index)) => images::get_owner_image_tx(&tx, owner, id, kind, index)
                .await?
                .into_iter()
                .collect(),
            None => images::list_owner_images_ordered_tx(&tx, owner, id).await?,
        };
        if !rows
            .iter()
            .any(|row| row.image_type.eq_ignore_ascii_case("Primary"))
        {
            tx.commit().await?;
            return Ok(rows.into_iter().map(Into::into).collect());
        }
        let audience = match read.principal {
            AccessPrincipal::User(uid) => CoverAudience::Viewer(uid),
            AccessPrincipal::UnboundAdminApiKey => CoverAudience::Administrator,
            AccessPrincipal::AnonymousImage => CoverAudience::Anonymous,
        };
        let delivery = check_cover_delivery(&tx, target, id, &rows, audience).await?;
        tx.commit().await?;
        if let Some((key, tag)) = delivery.repair {
            schedule_cover_repair(&self.store, key, tag);
        }
        let mut visible = Vec::with_capacity(rows.len());
        for (row, decision) in rows.into_iter().zip(delivery.decisions) {
            match decision {
                Delivery::Denied if slot.is_some() => {
                    return Err(AppError::NotFound("Cover unavailable".into()));
                }
                Delivery::Denied => {}
                Delivery::Manual => visible.push(row.into()),
                Delivery::Generated => visible.push(DeliveredImage {
                    image: row.into(),
                    is_generated_cover: true,
                }),
            }
        }
        Ok(visible)
    }
    pub async fn version(
        &self,
        id: i64,
        kind: &str,
        index: i32,
    ) -> AppResult<Option<VersionArtwork>> {
        Ok(
            images::get_media_version_image_target(&self.db, id, kind, index)
                .await?
                .map(Into::into),
        )
    }
    pub async fn list(&self, read: impl Into<ImageRead>) -> AppResult<Vec<DeliveredImage>> {
        self.authorized_images(read.into(), None).await
    }

    pub async fn prune_missing(
        &self,
        owner: ImageOwner,
        missing: &[impl std::borrow::Borrow<StoredImage>],
    ) {
        let paths = missing.iter().map(|item| {
            let row: &StoredImage = std::borrow::Borrow::borrow(item);
            (row.id, row.path.clone())
        });
        match images::delete_missing_file_records(
            &self.db,
            owner.storage_type,
            owner.storage_id,
            paths,
        )
        .await
        {
            Ok(0) => {}
            Ok(_) => self.media_cache.invalidate_media_read_cache().await,
            Err(error) => {
                tracing::warn!(owner=owner.storage_id, %error, "Cannot remove stale image records")
            }
        }
    }
    pub async fn change(
        &self,
        id: &str,
        kind: String,
        action: super::remote::ImageChange,
    ) -> AppResult<()> {
        let owner = resolve_image_owner_from_str(self, id).await?;
        let public_id = parse_media_id(id).or_else(|| {
            (owner.storage_type != "Entity" && owner.storage_id > 3).then_some(owner.storage_id)
        });
        let remote = self.remote.clone();
        self.jobs
            .run_owned(async move { remote.change(owner, &kind, action, public_id).await })
            .await
    }
}
impl Artwork {
    /// Restrict global images to visible libraries and, when known, the
    /// configured roots containing the requested path.
    async fn global_image_roots(
        &self,
        principal: AccessPrincipal,
        path: Option<&std::path::Path>,
    ) -> std::io::Result<Vec<PathBuf>> {
        use std::io::{Error, ErrorKind};
        let visible = match principal {
            AccessPrincipal::User(user) => Some(
                emby_catalog::access::visible_library_ids(self.catalog_access(), user)
                    .await
                    .map_err(Error::other)?,
            ),
            AccessPrincipal::UnboundAdminApiKey => None,
            AccessPrincipal::AnonymousImage => return Err(ErrorKind::PermissionDenied.into()),
        };
        let libraries =
            crate::library_helpers::physical_library_paths(&self.db, visible.as_deref())
                .await
                .map_err(Error::other)?;
        Ok(libraries
            .into_iter()
            .flat_map(|(_, paths)| paths)
            .map(PathBuf::from)
            .filter(|root| root.is_absolute() && path.is_none_or(|path| path.starts_with(root)))
            .collect())
    }

    fn managed_image_root(&self, path: &std::path::Path) -> Option<PathBuf> {
        if path.starts_with(&self.cache_dir) {
            return Some(self.cache_dir.clone());
        }
        let originals = self.store.data_dir().join("images");
        path.starts_with(&originals).then_some(originals)
    }

    /// Resolve candidate roots without probing the filesystem. Callers must
    /// still verify the file and its containment with `open_artwork` on a worker.
    pub async fn allowed_image_roots_db_only(
        &self,
        stored: Option<&StoredImage>,
        principal: AccessPrincipal,
    ) -> std::io::Result<Vec<PathBuf>> {
        let Some(row) = stored else {
            return self.global_image_roots(principal, None).await;
        };
        let path = std::path::Path::new(&row.path);
        if let Some(root) = self.managed_image_root(path) {
            return Ok(vec![root]);
        }
        self.sidecar_image_roots(path, row, principal).await
    }

    /// Managed paths need no catalog lookup. For library sidecars resolve only
    /// the authorized owner's library, never every mount visible to the server.
    pub async fn image_roots(
        &self,
        path: &std::path::Path,
        row: Option<&StoredImage>,
        principal: AccessPrincipal,
    ) -> std::io::Result<Vec<PathBuf>> {
        use std::io::ErrorKind;
        if let Some(root) = self.managed_image_root(path) {
            return Ok(vec![root]);
        }
        let meta = tokio::fs::symlink_metadata(path).await?;
        if meta.is_symlink() {
            return Err(ErrorKind::PermissionDenied.into());
        }
        if !meta.is_file() {
            return Err(ErrorKind::NotFound.into());
        }
        match row {
            Some(row) => self.sidecar_image_roots(path, row, principal).await,
            None => self.global_image_roots(principal, Some(path)).await,
        }
    }

    async fn sidecar_image_roots(
        &self,
        path: &std::path::Path,
        row: &StoredImage,
        principal: AccessPrincipal,
    ) -> std::io::Result<Vec<PathBuf>> {
        use std::io::{Error, ErrorKind};
        let library_id = match row.owner_type.as_deref() {
            Some("Entity") => images::artwork_library_id(&self.db, row.item_id)
                .await
                .map_err(Error::other)?
                .ok_or(ErrorKind::PermissionDenied)?,
            Some("Library") => row.item_id,
            Some("Genre" | "Collection") => {
                return self.global_image_roots(principal, Some(path)).await;
            }
            _ => return Err(ErrorKind::PermissionDenied.into()),
        };
        let library = emby_db::repo::libraries::get_by_id(&self.db, library_id)
            .await
            .map_err(Error::other)?
            .ok_or(ErrorKind::PermissionDenied)?;
        let paths = crate::library_helpers::library_paths(&library).map_err(Error::other)?;
        Ok(paths
            .into_iter()
            .map(PathBuf::from)
            .filter(|root| root.is_absolute())
            .collect())
    }
}

// The API header limiter accepts a path and supplies a permit. Scope roots
// to that one future, then move them into the worker with the permit.
tokio::task_local! { static HEADER_ROOTS: Vec<PathBuf>; }

pub async fn with_header_roots<T>(
    roots: Vec<PathBuf>,
    probe: impl std::future::Future<Output = T>,
) -> T {
    HEADER_ROOTS.scope(roots, probe).await
}

pub use emby_metadata::images::open_artwork;

/// Read image dimensions on a blocking worker while moving the admission permit
/// into the blocking task so cancelling the async future cannot release the
/// permit before the blocking reader actually exits.
pub async fn read_dimensions(
    path: PathBuf,
    permit: impl Send + 'static,
) -> Result<(u32, u32), image::ImageError> {
    let roots = HEADER_ROOTS
        .try_with(Clone::clone)
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::PermissionDenied))?;
    read_dimensions_with_reader(permit, move || {
        let (file, _) = open_artwork(&path, &roots)?;
        emby_metadata::images::read_open_image_dimensions(file)
    })
    .await
}

async fn read_dimensions_with_reader(
    permit: impl Send + 'static,
    read: impl FnOnce() -> Result<(u32, u32), image::ImageError> + Send + 'static,
) -> Result<(u32, u32), image::ImageError> {
    crate::image_store::spawn_image_task(permit, read)
        .await
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anonymous_image_principal_cannot_access_private_collection_covers() {
        let owner = Uuid::new_v4();
        let other = Uuid::new_v4();

        assert_eq!(
            collection_cover_access_decision(AccessPrincipal::AnonymousImage, false, Some(owner)),
            Some(false)
        );
        assert_eq!(
            collection_cover_access_decision(AccessPrincipal::AnonymousImage, false, None),
            Some(true)
        );
        assert_eq!(
            collection_cover_access_decision(
                AccessPrincipal::UnboundAdminApiKey,
                true,
                Some(owner),
            ),
            Some(true)
        );
        assert_eq!(
            collection_cover_access_decision(AccessPrincipal::User(owner), false, Some(owner)),
            Some(true)
        );
        assert_eq!(
            collection_cover_access_decision(AccessPrincipal::User(other), false, Some(owner)),
            Some(false)
        );
        assert_eq!(
            collection_cover_access_decision(AccessPrincipal::User(other), true, Some(owner)),
            Some(true)
        );
        assert_eq!(
            collection_cover_access_decision(AccessPrincipal::User(other), false, None),
            None
        );
    }

    #[tokio::test]
    async fn allowed_image_roots_db_only_skips_filesystem_probes() -> std::io::Result<()> {
        use std::io::ErrorKind;

        let state = crate::runtime::tests::test_state();
        state.db.close().await;
        let mut artwork = state.artwork(state.remote_images());
        // The fixture normally shares a single cache and data directory.
        let missing = Uuid::new_v4().to_string();
        artwork.cache_dir = artwork.store.data_dir().join("cache");
        let principal = AccessPrincipal::AnonymousImage;
        let mut row = StoredImage {
            id: 1,
            item_id: 42,
            owner_type: Some("Genre".into()),
            image_type: "Primary".into(),
            image_index: 0,
            path: String::new(),
            tag: String::new(),
            width: None,
            height: None,
            size: None,
            format: None,
        };

        let data = artwork.store.data_dir();
        for root in [artwork.cache_dir.clone(), data.join("images")] {
            row.path = root.join(&missing).to_string_lossy().into_owned();
            let roots = artwork
                .allowed_image_roots_db_only(Some(&row), principal)
                .await?;
            assert_eq!(roots, [root]);
        }

        row.path = data.join(missing).to_string_lossy().into_owned();
        for stored in [Some(&row), None] {
            let result = artwork.allowed_image_roots_db_only(stored, principal).await;
            assert!(result.is_err_and(|error| error.kind() == ErrorKind::PermissionDenied));
        }
        for owner in ["Entity", "Library"] {
            row.owner_type = Some(owner.into());
            let result = artwork
                .allowed_image_roots_db_only(Some(&row), principal)
                .await;
            assert!(result.is_err_and(|error| {
                error.kind() == ErrorKind::Other
                    && error
                        .get_ref()
                        .is_some_and(|err| err.is::<emby_db::DbError>())
            }));
        }
        Ok(())
    }

    #[tokio::test]
    async fn anonymous_image_principal_never_proxies_external_list_artwork() -> AppResult<()> {
        let state = crate::runtime::tests::test_state();
        state.db.close().await;
        let artwork = state.artwork(state.remote_images());
        let outcome = artwork
            .external(AccessPrincipal::AnonymousImage, false, 42, "Primary", 0)
            .await?;
        assert!(matches!(outcome, ExternalArtwork::Missing));
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_header_probe_keeps_permit_until_blocked_reader_exits() -> anyhow::Result<()>
    {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::{Semaphore, oneshot};

        let semaphore = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&semaphore).acquire_owned().await?;
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();

        let probe = tokio::spawn(read_dimensions_with_reader(permit, move || {
            assert!(entered_tx.send(()).is_ok());
            release_rx.blocking_recv().map_err(std::io::Error::other)?;
            Ok((320, 180))
        }));

        // Wait until the blocking reader has actually started.
        entered_rx.await?;
        assert_eq!(semaphore.available_permits(), 0);

        // Cancel the async caller while the blocking reader is still blocked.
        probe.abort();
        assert!(probe.await.is_err_and(|error| error.is_cancelled()));

        // The owned permit lives inside the blocking closure and MUST remain
        // unavailable until the reader finishes.
        assert_eq!(semaphore.available_permits(), 0);
        let next = Arc::clone(&semaphore).acquire_owned();
        tokio::pin!(next);
        assert!(futures_util::poll!(next.as_mut()).is_pending());

        assert!(release_tx.send(()).is_ok());
        let _next_permit = tokio::time::timeout(Duration::from_secs(5), next).await??;
        Ok(())
    }
}
