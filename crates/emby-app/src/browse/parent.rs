//! Request-scoped parent dispatch and browse scope.

use crate::error::{AppError, AppResult};
use emby_core::{state::MediaResourceKind, virtual_library::VirtualLibraryConfig};
use emby_db::{
    models::{CollectionRow, LibraryRow},
    repo::items::ItemQuery,
};
use tokio::sync::OnceCell;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RootBrowseMode {
    /// Preserve the caller's normal global-vs-user root projection.
    Default,
    /// Emby's virtual `AggregateFolder` (public ID 1), whose children are
    /// plain `Folder` DTOs even for a user-scoped query.
    AggregateFolder,
    /// Emby's virtual `UserRootFolder` (public ID 2), whose children are
    /// `CollectionFolder` DTOs even on the unscoped `/Items` route.
    UserRootFolder,
}

pub(crate) enum BoxSetParentScope {
    AllVisible,
    Libraries(Vec<i64>),
    VirtualLibrary {
        library_ids: Vec<i64>,
        entity_ids: Vec<i64>,
    },
    Empty,
}

pub(crate) fn apply_library_item_type(query: &mut ItemQuery, library_type: &str, recursive: bool) {
    match (library_type, recursive) {
        ("movies", false) => query.item_type = Some("Movie".into()),
        ("tvshows", false) => query.item_type = Some("Series".into()),
        _ => {}
    }
}

use crate::{
    browse::Browse,
    browse::access::{UserAccessContext, visible_library_ids},
    resource_ids::{
        NONEXISTENT_MEDIA_ID, parse_optional_parent_id, resolve_media_resource_kind_cached,
    },
};

pub(super) async fn visible_tv_folder(
    state: &Browse,
    id: i64,
    access: &UserAccessContext,
    images: bool,
) -> AppResult<Option<std::sync::Arc<emby_db::repo::items::TvFolder>>> {
    Ok(visible_tv_folders(state, &[id], access, images)
        .await?
        .pop())
}

pub(super) async fn visible_tv_folders(
    state: &Browse,
    ids: &[i64],
    access: &UserAccessContext,
    images: bool,
) -> AppResult<Vec<std::sync::Arc<emby_db::repo::items::TvFolder>>> {
    let mut folders = state
        .media_cache
        .tv_folders(&state.db, ids, images, access.visibility_policy())
        .await?;
    folders.retain(|row| access.visible_library_ids.contains(&row.library_id));
    Ok(folders)
}

/// Keep the resource kind and library lookup (including confirmed misses)
/// stable across cache admission, BoxSets dispatch and the item query.
pub(crate) struct ResolvedParent<'a> {
    raw: Option<&'a str>,
    kind: OnceCell<Option<MediaResourceKind>>,
    library: OnceCell<Option<(LibraryRow, Option<VirtualLibraryConfig>)>>,
}

impl<'a> ResolvedParent<'a> {
    pub(crate) fn new(raw: Option<&'a str>) -> Self {
        Self {
            raw,
            kind: OnceCell::new(),
            library: OnceCell::new(),
        }
    }

    pub(crate) fn raw(&self) -> Option<&'a str> {
        self.raw
    }

    fn cached_kind(&self, state: &Browse, id: i64) -> Option<MediaResourceKind> {
        self.kind
            .get()
            .copied()
            .unwrap_or_else(|| state.media_cache.cached_media_resource_kind(id))
    }

    async fn kind(&self, state: &Browse, id: i64) -> AppResult<Option<MediaResourceKind>> {
        let kind = self
            .kind
            .get_or_try_init(|| async {
                resolve_media_resource_kind_cached(&state.resources, id).await
            })
            .await?;
        Ok(*kind)
    }

    pub(crate) async fn library(
        &self,
        state: &Browse,
    ) -> AppResult<Option<&(LibraryRow, Option<VirtualLibraryConfig>)>> {
        let value = self
            .library
            .get_or_try_init(|| async {
                let Some(id) = parse_optional_parent_id(self.raw)? else {
                    return Ok::<_, AppError>(None);
                };
                if id == NONEXISTENT_MEDIA_ID
                    || self
                        .cached_kind(state, id)
                        .is_some_and(|kind| kind != MediaResourceKind::Library)
                {
                    return Ok(None);
                }
                let expected_epoch = state.media_cache.snapshot_resource_kind_epoch();
                let Some(lib) = emby_db::repo::libraries::get_by_id(&state.db, id).await? else {
                    return Ok(None);
                };
                state.media_cache.cache_media_resource_kind_if_current(
                    id,
                    MediaResourceKind::Library,
                    expected_epoch,
                );
                let config = lib.virtual_library_config()?;
                Ok(Some((lib, config)))
            })
            .await?;
        Ok(value.as_ref())
    }

    pub(crate) async fn collection(&self, state: &Browse) -> AppResult<Option<CollectionRow>> {
        let Some(id) = parse_optional_parent_id(self.raw)? else {
            return Ok(None);
        };
        if id == NONEXISTENT_MEDIA_ID
            || self.kind(state, id).await? != Some(MediaResourceKind::Collection)
        {
            return Ok(None);
        }
        emby_db::repo::collections::get_by_id(&state.db, id)
            .await
            .map_err(Into::into)
    }
}

pub(crate) async fn apply_parent_or_library_filter_detailed<'a>(
    state: &Browse,
    query: &mut ItemQuery,
    parent: &'a ResolvedParent<'_>,
    recursive: bool,
) -> AppResult<Option<(&'a LibraryRow, Option<&'a VirtualLibraryConfig>)>> {
    let Some(parsed) = parse_optional_parent_id(parent.raw)? else {
        return Ok(None);
    };
    if let Some((lib, config)) = parent.library(state).await? {
        if config.is_none() {
            query.library_id = Some(parsed);
            apply_library_item_type(query, &lib.r#type, recursive);
        }
        return Ok(Some((lib, config.as_ref())));
    }
    let cached_kind = parent.cached_kind(state, parsed);
    if !matches!(
        cached_kind,
        Some(
            MediaResourceKind::Library
                | MediaResourceKind::Collection
                | MediaResourceKind::Playlist
                | MediaResourceKind::Person
                | MediaResourceKind::Genre
                | MediaResourceKind::ExternalListItem
        )
    ) {
        let expected_epoch = state.media_cache.snapshot_resource_kind_epoch();
        if let Some(kind) = emby_db::repo::items::item_type_for_version(&state.db, parsed).await? {
            state.media_cache.cache_media_resource_kind_if_current(
                parsed,
                MediaResourceKind::MediaVersion,
                expected_epoch,
            );
            if recursive {
                match kind.as_str() {
                    "Series" => {
                        query.series_id = Some(parsed);
                        if query
                            .sort_by
                            .as_deref()
                            .map(str::trim)
                            .unwrap_or_default()
                            .is_empty()
                        {
                            query.sort_by = Some("SeriesPresentation".into());
                        }
                        return Ok(None);
                    }
                    "Season" => {
                        query.season_id = Some(parsed);
                        return Ok(None);
                    }
                    _ => {}
                }
            }
            query.parent_id = Some(parsed);
            return Ok(None);
        }
    }

    query.parent_id = Some(parsed);
    Ok(None)
}

/// Resolves the root-browse behavior of a non-recursive `ParentId` without
/// confusing Emby's virtual root IDs with a persisted media ID. An unknown
/// numeric or UUID parent is a root browse on Emby; a non-resource token is a
/// GUID parse failure. Existing persisted parents remain normal child scopes.
pub(crate) async fn root_browse_mode(
    state: &Browse,
    parent: &ResolvedParent<'_>,
) -> AppResult<Option<RootBrowseMode>> {
    let Some(raw_parent_id) = parent.raw else {
        return Ok(Some(RootBrowseMode::Default));
    };
    let parent_id = raw_parent_id.trim();
    if parent_id.is_empty() || parent_id == "0" {
        return Ok(Some(RootBrowseMode::Default));
    }
    match parent_id {
        "1" => return Ok(Some(RootBrowseMode::AggregateFolder)),
        "2" => return Ok(Some(RootBrowseMode::UserRootFolder)),
        // Live TV's virtual view is intentionally outside Linlang's video
        // scope. Let its dedicated unsupported path retain normal handling.
        "3" => return Ok(None),
        _ => {}
    }
    let parsed = parent_id
        .parse::<i64>()
        .map_err(|_| AppError::InvalidMediaId)?;
    if parsed <= 0 {
        return Ok(Some(RootBrowseMode::Default));
    }
    let exists = matches!(
        parent.kind(state, parsed).await?,
        Some(
            MediaResourceKind::Library
                | MediaResourceKind::MediaVersion
                | MediaResourceKind::Collection
                | MediaResourceKind::Playlist
        )
    );
    Ok((!exists).then_some(RootBrowseMode::Default))
}

/// Checks whether `raw_parent_id` resolves to a `CollectionType: "boxsets"`
/// library. Returns `Ok(Some(accessible))` when it IS a `boxsets` library, or
/// `Ok(None)` otherwise.
pub(crate) async fn resolve_boxsets_library_parent(
    state: &Browse,
    parent: &ResolvedParent<'_>,
    viewer_user_id: Uuid,
) -> AppResult<Option<bool>> {
    let Some((lib, _)) = parent.library(state).await? else {
        return Ok(None);
    };
    if !emby_db::repo::libraries::is_boxsets_library(lib) {
        return Ok(None);
    }
    let visible = visible_library_ids(state.catalog_access(), viewer_user_id).await?;
    Ok(Some(visible.contains(&lib.id)))
}

/// Resolves an optional `ParentId` for `IncludeItemTypes=BoxSet` requests so
/// browsing the Collections tab inside a specific media library returns only
/// collections that contain at least one visible item from that library.
pub(crate) async fn resolve_box_set_parent_scope(
    state: &Browse,
    parent: &ResolvedParent<'_>,
    viewer_user_id: Uuid,
) -> AppResult<BoxSetParentScope> {
    let Some(raw) = parent.raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(BoxSetParentScope::AllVisible);
    };
    if matches!(raw, "0" | "1" | "2") {
        return Ok(BoxSetParentScope::AllVisible);
    }
    if raw == "3" {
        return Ok(BoxSetParentScope::Empty);
    }
    let Some(parent_id) = parse_optional_parent_id(Some(raw))? else {
        return Ok(BoxSetParentScope::AllVisible);
    };
    if parent_id == crate::resource_ids::NONEXISTENT_MEDIA_ID {
        return Ok(BoxSetParentScope::Empty);
    }
    let Some((lib, config)) = parent.library(state).await? else {
        return Ok(BoxSetParentScope::Empty);
    };
    let visible = visible_library_ids(state.catalog_access(), viewer_user_id).await?;
    if !visible.contains(&lib.id) {
        return Ok(BoxSetParentScope::Empty);
    }
    if emby_db::repo::libraries::is_boxsets_library(lib) {
        return Ok(BoxSetParentScope::AllVisible);
    }
    if let Some(config) = config {
        let access =
            emby_catalog::access::UserAccessContext::load(state.catalog_access(), viewer_user_id)
                .await?;
        use emby_catalog::virtual_libraries::ResolvedVirtualScope;
        return match emby_catalog::virtual_libraries::virtual_scope_for_library(
            &state.db,
            lib,
            config,
            &access,
            viewer_user_id,
            None,
            state.search_sort_flags().await.enable_pinyin_sort,
        )
        .await?
        {
            ResolvedVirtualScope::UnboundedRule {
                effective_library_ids,
                query,
                ..
            } => {
                let entity_ids = query
                    .matching_collection_member_entity_ids(&state.db)
                    .await?;
                if entity_ids.is_empty() {
                    Ok(BoxSetParentScope::Empty)
                } else {
                    Ok(BoxSetParentScope::VirtualLibrary {
                        library_ids: effective_library_ids,
                        entity_ids,
                    })
                }
            }
            ResolvedVirtualScope::Materialized(vscope) => Ok(BoxSetParentScope::VirtualLibrary {
                library_ids: vscope.effective_library_ids,
                entity_ids: vscope.matched_entity_ids,
            }),
            ResolvedVirtualScope::Empty | ResolvedVirtualScope::Physical => {
                Ok(BoxSetParentScope::Empty)
            }
        };
    }
    Ok(BoxSetParentScope::Libraries(vec![lib.id]))
}
