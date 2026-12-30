//! Playlist access, visible paging and editing. Entry IDs identify occurrences.
use crate::{
    access::{AccessService, UserAccessContext},
    item_dto::row_to_dto_with_server_id,
    lists::{ListAccessError, ListActor, ListEnrichmentTargets},
    presentation::{emby_date, stable_tag},
    projection::{ItemProjection, media_fields_for, project_item_dto_with_image_options},
    tv_metadata::attach_tv_folder_metadata_for_projection,
    user_data::{apply_download_capability, default_user_data_with_favorite},
};
use emby_db::{DbError, DbResult, repo::playlists};
use emby_dto::base_item::BaseItemDto;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub struct Playlist<'a> {
    actor: ListActor<'a>,
    id: i64,
}

pub struct PlaylistPage {
    pub entries: Vec<(String, BaseItemDto)>,
    pub total: i32,
}

pub struct PageOptions<'a> {
    pub user_id: Option<Uuid>,
    pub start: i64,
    pub limit: i64,
    pub server_id: &'a str,
    pub fields: Option<&'a str>,
    pub enable_images: Option<bool>,
    pub include_user_data: bool,
}

impl<'a> ListActor<'a> {
    pub async fn playlist(self, id: i64) -> Result<Playlist<'a>, ListAccessError> {
        let owner = playlists::owner_id(self.service.db, id)
            .await?
            .ok_or(ListAccessError::MissingPlaylist)?;
        if !self.is_admin && self.user_id != owner {
            return Err(ListAccessError::Forbidden(
                "Cannot access another user's playlist",
            ));
        }
        Ok(Playlist { actor: self, id })
    }
    pub async fn create_playlist(
        self,
        name: &str,
        user_id: Uuid,
        media_type: Option<&str>,
        ids: &[i64],
    ) -> Result<(i64, i32), ListAccessError> {
        if !self.is_admin && user_id != self.user_id {
            return Err(ListAccessError::Forbidden(
                "Cannot create another user's playlist",
            ));
        }
        let expanded = expand_playlist_item_ids(self.service, self.user_id, ids).await?;
        let created =
            playlists::insert_with_items(self.service.db, name, user_id, media_type, &expanded)
                .await?;
        self.media_cache.invalidate_media_read_cache().await;
        Ok(created)
    }
}

pub enum PlaylistEdit<'a> {
    Add(&'a [i64]),
    RemoveEntries(&'a [i64]),
    Move { entry_id: i64, visible_index: i32 },
}

impl Playlist<'_> {
    /// Returns the number of occurrences added, removed or moved.
    pub async fn edit(&self, action: PlaylistEdit<'_>) -> DbResult<i32> {
        let db = self.actor.service.db;
        let changed = match action {
            PlaylistEdit::Add(ids) => {
                let items =
                    expand_playlist_item_ids(self.actor.service, self.actor.user_id, ids).await?;
                playlists::add_items(db, self.id, &items).await?
            }
            PlaylistEdit::RemoveEntries(ids) => {
                let removed = playlists::remove_entries(db, self.id, ids).await?;
                i32::try_from(removed).unwrap_or(i32::MAX)
            }
            PlaylistEdit::Move {
                entry_id,
                visible_index,
            } => {
                let access =
                    UserAccessContext::load(self.actor.service, self.actor.user_id).await?;
                let moved = playlists::move_visible_entry(
                    db,
                    self.id,
                    entry_id,
                    visible_index,
                    &access.visible_library_ids,
                    access.visibility_policy(),
                )
                .await?;
                i32::from(moved)
            }
        };
        if changed > 0 {
            self.actor.media_cache.invalidate_media_read_cache().await;
        }
        Ok(changed)
    }

    /// Use the same authorized, ordered expansion as a real append.
    pub async fn addition_info(&self, ids: &[i64]) -> DbResult<(usize, bool)> {
        let expanded =
            expand_playlist_item_ids(self.actor.service, self.actor.user_id, ids).await?;
        let count = expanded.len();
        let duplicates =
            playlists::contains_any_version(self.actor.service.db, self.id, expanded).await?;
        Ok((count, duplicates))
    }

    pub async fn page(&self, options: PageOptions<'_>) -> Result<PlaylistPage, ListAccessError> {
        let PageOptions {
            user_id: requested_user_id,
            start,
            limit,
            server_id,
            fields,
            enable_images,
            include_user_data,
        } = options;
        let pool = self.actor.service.db;
        let visibility_user_id = requested_user_id.unwrap_or(self.actor.user_id);
        if !self.actor.is_admin && visibility_user_id != self.actor.user_id {
            return Err(ListAccessError::Forbidden(
                "Cannot request another user's item data",
            ));
        }
        let access = UserAccessContext::load(self.actor.service, visibility_user_id).await?;
        let entries = playlists::get_visible_items_page(
            pool,
            self.id,
            &access.visible_library_ids,
            access.parental_rating_limit,
            access.policy_tags(),
            access.policy_inclusive(),
            start,
            limit,
        )
        .await?;
        // COUNT(*) OVER () only travels on returned rows. An empty first page
        // proves zero matches, but a zero limit or a past-end offset does not.
        let total = if let Some(entry) = entries.first() {
            entry.total_record_count
        } else if start == 0 && limit > 0 {
            0
        } else {
            playlists::get_visible_item_count(
                pool,
                self.id,
                &access.visible_library_ids,
                access.parental_rating_limit,
                access.policy_tags(),
                access.policy_inclusive(),
            )
            .await?
        };
        let total = i32::try_from(total).unwrap_or(i32::MAX);
        let item_ids: Vec<i64> = entries.iter().map(|entry| entry.item_id).collect();
        let columns = media_fields_for(ItemProjection::Browse, fields, enable_images, None);
        let policy = access.visibility_policy();
        let rows_by_id: HashMap<i64, _> =
            emby_db::repo::items::get_visible_by_ids_projected(pool, &item_ids, columns, policy)
                .await?
                .into_iter()
                .filter(|row| access.visible_library_ids.contains(&row.library_id))
                .map(|row| (row.id, row))
                .collect();

        let (entry_ids, mut dtos): (Vec<_>, Vec<_>) = entries
            .into_iter()
            .filter_map(|entry| {
                rows_by_id.get(&entry.item_id).cloned().map(|row| {
                    let mut dto = row_to_dto_with_server_id(row, Some(server_id));
                    apply_download_capability(&mut dto, access.can_download);
                    (entry.entry_id.to_string(), dto)
                })
            })
            .unzip();
        let ((), data) = tokio::try_join!(
            attach_tv_folder_metadata_for_projection(
                pool,
                self.actor.media_cache,
                &mut dtos,
                ItemProjection::Browse,
                fields,
                enable_images,
                &[],
                policy,
            ),
            async {
                let Some(user_id) = requested_user_id.filter(|_| include_user_data) else {
                    return Ok(None);
                };
                ListEnrichmentTargets::collect(
                    rows_by_id
                        .values()
                        .map(|row| (row.id, row.content_id, row.r#type.as_str())),
                    false,
                )
                .preload(pool, user_id, policy)
                .await
                .map(Some)
            },
        )?;
        if let Some(data) = data {
            data.apply_to(&mut dtos, access.can_download);
        }

        Ok(PlaylistPage {
            entries: entry_ids.into_iter().zip(dtos).collect(),
            total,
        })
    }
}

/// Emby stores playable children when a TV folder is added to a video
/// playlist: adding a series means every episode; adding a season means that
/// season's episodes. The response count reports the expanded entries.
async fn expand_playlist_item_ids(
    service: AccessService<'_>,
    user_id: Uuid,
    item_ids: &[i64],
) -> DbResult<Vec<i64>> {
    if item_ids.is_empty() {
        return Ok(Vec::new());
    }

    // Playlist writes often add many selected items at once.  Validate that
    // batch with one item lookup and one visibility lookup instead of doing
    // the same two reads for every requested ID.  Keep input order and the
    // single-item NotFound wording exactly as before.
    let rows_by_id = emby_db::repo::items::playlist_targets(service.db, item_ids).await?;
    if rows_by_id.is_empty() {
        return Ok(Vec::new());
    }
    let access = UserAccessContext::load(service, user_id).await?;
    let visible_libraries: HashSet<i64> = access.visible_library_ids.iter().copied().collect();
    let mut expanded = Vec::with_capacity(item_ids.len());
    for item_id in item_ids {
        let Some(item) = rows_by_id.get(item_id) else {
            continue;
        };
        if !visible_libraries.contains(&item.library_id) {
            return Err(DbError::NotFound(format!("Item {item_id} not found")));
        }
        expanded.extend_from_slice(&item.item_ids);
    }
    if access.parental_rating_limit.is_some() || access.tag_visibility_policy.is_some() {
        let mut checked: Vec<_> = rows_by_id
            .keys()
            .copied()
            .chain(expanded.iter().copied())
            .collect();
        checked.sort_unstable();
        checked.dedup();
        crate::access::require_items_access_with_context(service.db, &access, &checked).await?;
    }
    Ok(expanded)
}

pub async fn playlist_detail_item(
    service: AccessService<'_>,
    server_id: &str,
    viewer_user_id: Uuid,
    is_admin: bool,
    playlist_id: i64,
) -> DbResult<Option<Value>> {
    let Some(playlist) = emby_db::repo::playlists::get_by_id(service.db, playlist_id).await? else {
        return Ok(None);
    };
    if !is_admin && playlist.user_id != viewer_user_id {
        return Ok(None);
    }
    let access = crate::access::UserAccessContext::load(service, viewer_user_id).await?;
    let child_count = emby_db::repo::playlists::get_visible_item_count(
        service.db,
        playlist.id,
        &access.visible_library_ids,
        access.parental_rating_limit,
        access.policy_tags(),
        access.policy_inclusive(),
    )
    .await?;
    let dto = BaseItemDto {
        id: Some(playlist.id.to_string()),
        name: Some(playlist.name.clone()),
        server_id: Some(server_id.to_owned()),
        etag: Some(stable_tag(&format!(
            "playlist:{}:{}:{}",
            playlist.id, playlist.date_modified, playlist.name
        ))),
        date_created: Some(emby_date(playlist.created_at)),
        date_modified: Some(emby_date(playlist.date_modified)),
        sort_name: Some(playlist.name.clone()),
        forced_sort_name: Some(playlist.name),
        media_type: playlist.media_type.or_else(|| Some("Video".into())),
        child_count: Some(child_count.try_into().unwrap_or(i32::MAX)),
        can_delete: Some(true),
        can_download: Some(false),
        supports_sync: Some(true),
        display_preferences_id: Some(playlist.id.to_string()),
        presentation_unique_key: Some(playlist.id.to_string()),
        item_type: Some("Playlist".into()),
        is_folder: Some(true),
        user_data: Some(default_user_data_with_favorite(false)),
        ..Default::default()
    };
    Ok(Some(project_item_dto_with_image_options(
        dto,
        ItemProjection::Detail,
        None,
        None,
        None,
        None,
    )))
}

pub struct FolderQuery<'a> {
    pub owner_user_id: Uuid,
    pub start_index: i64,
    pub limit: Option<i64>,
    pub requested_ids: &'a [i64],
    pub restrict_to_requested_ids: bool,
    pub excluded_tokens: &'a [String],
    pub search_term: Option<&'a str>,
    pub sort_by: Option<&'a str>,
    pub sort_order: Option<&'a str>,
    pub is_folder: Option<bool>,
}

pub async fn folders(
    pool: &emby_db::PgPool,
    flags: crate::SearchSortFlags,
    query: FolderQuery<'_>,
) -> DbResult<(Vec<emby_db::models::PlaylistRow>, i32)> {
    let FolderQuery {
        owner_user_id,
        start_index,
        limit,
        requested_ids,
        restrict_to_requested_ids,
        excluded_tokens,
        search_term,
        sort_by,
        sort_order,
        is_folder,
    } = query;
    if is_folder == Some(false) {
        return Ok((Vec::new(), 0));
    }
    let crate::SearchSortFlags {
        enable_chinese_search,
        enable_pinyin_sort,
    } = flags;
    let search_term = search_term.map(str::trim).filter(|term| !term.is_empty());
    let mut rows = emby_db::repo::playlists::get_by_user(pool, owner_user_id).await?;
    rows.retain(|row| {
        let id_str = row.id.to_string();
        let not_excluded =
            excluded_tokens.is_empty() || !excluded_tokens.iter().any(|tok| tok == &id_str);
        not_excluded
            && (!restrict_to_requested_ids || requested_ids.contains(&row.id))
            && search_term.is_none_or(|term| {
                if enable_chinese_search {
                    emby_core::chinese::matches_chinese_search(&[Some(row.name.as_str())], term)
                } else {
                    row.name.to_lowercase().contains(&term.to_lowercase())
                }
            })
    });
    let sort = emby_db::repo::items::SortSpec::parse(sort_by, sort_order);
    use emby_db::repo::SortKey;
    // Sort once, after filtering. A stable final ID keeps equal titles on
    // separate pages even if PostgreSQL returns the rows in a different order.
    rows.sort_by_cached_key(|row| {
        let name = if enable_pinyin_sort {
            emby_core::chinese::pinyin_sort_key(&row.name, None)
        } else {
            row.name.to_lowercase()
        };
        let date = match sort.primary_key() {
            SortKey::DateCreated => Some(row.created_at),
            SortKey::DateModified => Some(row.date_modified),
            _ => None,
        };
        (date, name, row.id)
    });
    if sort.primary_direction.is_descending() {
        rows.reverse();
    }
    let total = i32::try_from(rows.len()).unwrap_or(i32::MAX);
    let start = start_index.max(0) as usize;
    let take = limit.unwrap_or(i64::MAX).max(0) as usize;
    let items = rows.into_iter().skip(start).take(take).collect();
    Ok((items, total))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn empty_edits_and_denied_creation_do_not_invalidate_playlist_pages() {
        let pool = emby_db::PgPool::connect_lazy("postgres://localhost/unused").unwrap();
        let authorization = crate::AuthorizationCache::new(std::sync::Arc::default());
        let media_cache = crate::MediaReadCache::new(None);
        let actor = ListActor {
            service: AccessService {
                db: &pool,
                authorization: &authorization,
            },
            user_id: Uuid::new_v4(),
            is_admin: false,
            media_cache: &media_cache,
        };
        let epoch = media_cache.media_read_cache_epoch();
        assert!(matches!(
            actor
                .create_playlist("denied", Uuid::new_v4(), None, &[])
                .await,
            Err(ListAccessError::Forbidden(_))
        ));
        let playlist = Playlist { actor, id: 12 };
        assert_eq!(playlist.addition_info(&[]).await.unwrap(), (0, false));
        for action in [PlaylistEdit::Add(&[]), PlaylistEdit::RemoveEntries(&[])] {
            assert_eq!(playlist.edit(action).await.unwrap(), 0);
        }
        assert_eq!(media_cache.media_read_cache_epoch(), epoch);
    }
}
