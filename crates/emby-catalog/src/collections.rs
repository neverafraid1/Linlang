//! Collection ownership, membership, visibility and BoxSet projection.
use crate::{
    SearchSortFlags,
    access::{AccessService, UserAccessContext, require_items_access},
    lists::{ListAccessError, ListActor},
    presentation::{emby_date, stable_tag},
    projection::{ItemProjection, item_projector, requested_fields},
    user_data::default_user_data_with_favorite,
};
use emby_db::{DbError, DbResult, PgPool, repo::collections};
use emby_dto::{base_item::BaseItemDto, media_source::ExternalUrl};
use serde_json::Value;
use std::collections::HashMap;
use uuid::Uuid;

pub struct OwnedCollection<'a> {
    actor: ListActor<'a>,
    id: i64,
}

impl<'a> ListActor<'a> {
    pub async fn collection(self, id: i64) -> Result<OwnedCollection<'a>, ListAccessError> {
        let owner = collections::owner_id(self.service.db, id).await?;
        if !self.is_admin && owner != Some(self.user_id) {
            return Err(ListAccessError::Forbidden(
                "Cannot manage another user's collection",
            ));
        }
        Ok(OwnedCollection { actor: self, id })
    }

    pub async fn create_collection(
        self,
        name: &str,
        item_ids: &[i64],
        locked: bool,
    ) -> DbResult<i64> {
        require_items_access(self.service, self.user_id, item_ids).await?;
        let id = collections::insert_with_items(
            self.service.db,
            name,
            (!self.user_id.is_nil()).then_some(self.user_id),
            item_ids,
            locked,
        )
        .await?;
        self.media_cache.invalidate_media_read_cache().await;
        Ok(id)
    }
}

pub use emby_db::repo::collections::CollectionEdit;

impl OwnedCollection<'_> {
    pub async fn edit(&self, action: CollectionEdit, ids: &[i64]) -> DbResult<()> {
        if action == CollectionEdit::Add {
            require_items_access(self.actor.service, self.actor.user_id, ids).await?;
        }
        let changed =
            collections::change_members(self.actor.service.db, self.id, action, ids).await?;
        if changed {
            self.actor.media_cache.invalidate_media_read_cache().await;
        }
        Ok(())
    }
}

/// Extra filter options for BoxSet browsing (`IsFolder`, `ExcludeItemIds`,
/// alphabetical range filters, and optional library-parent scoping).
#[derive(Default)]
pub struct BoxSetBrowseFilters<'a> {
    pub is_folder: Option<bool>,
    pub exclude_tokens: &'a [String],
    pub name_starts_with: Option<&'a str>,
    pub name_starts_with_or_greater: Option<&'a str>,
    pub name_less_than: Option<&'a str>,
    pub scope_library_ids: Option<&'a [i64]>,
    pub scope_entity_ids: Option<&'a [i64]>,
}

pub struct CollectionQuery<'a> {
    pub viewer_user_id: Uuid,
    pub is_admin: bool,
    pub include_user_data: bool,
    pub is_favorite: Option<bool>,
    pub start_index: i64,
    pub limit: Option<i64>,
    pub list_item_ids: &'a [i64],
    pub collection_ids: &'a [i64],
    pub extra: &'a BoxSetBrowseFilters<'a>,
    pub search_term: Option<&'a str>,
    pub sort_by: Option<&'a str>,
    pub sort_order: Option<&'a str>,
    pub projection: ItemProjection,
    pub fields: Option<&'a str>,
    pub enable_images: Option<bool>,
    pub enable_image_types: Option<&'a str>,
    pub image_type_limit: Option<i32>,
}

impl CollectionQuery<'_> {
    pub fn browse_query<'a>(
        &'a self,
        access: &'a UserAccessContext,
        flags: SearchSortFlags,
    ) -> collections::CollectionBrowseQuery<'a> {
        collections::CollectionBrowseQuery {
            viewer_user_id: self.viewer_user_id,
            is_admin: self.is_admin,
            visible_library_ids: &access.visible_library_ids,
            policy: access.visibility_policy(),
            collection_ids: self.collection_ids,
            requested_item_ids: self.list_item_ids,
            exclude_tokens: self.extra.exclude_tokens,
            include_user_data: self.include_user_data,
            is_favorite: self.is_favorite,
            search_term: self.search_term,
            enable_chinese_search: flags.enable_chinese_search,
            enable_pinyin_sort: flags.enable_pinyin_sort,
            name_starts_with: self.extra.name_starts_with,
            name_starts_with_or_greater: self.extra.name_starts_with_or_greater,
            name_less_than: self.extra.name_less_than,
            sort_by: self.sort_by,
            sort_order: self.sort_order,
            start_index: self.start_index,
            limit: self.limit,
        }
    }
}

pub async fn browse(
    service: AccessService<'_>,
    server_id: &str,
    flags: SearchSortFlags,
    query: CollectionQuery<'_>,
) -> DbResult<(Vec<Value>, i32)> {
    if query.extra.is_folder == Some(false) {
        return Ok((Vec::new(), 0));
    }
    let access = UserAccessContext::load(service, query.viewer_user_id).await?;
    let include_child_count = query.projection == ItemProjection::Detail
        || requested_fields(query.fields).contains("childcount");
    let page = collections::browse_page_in_scope(
        service.db,
        &query.browse_query(&access, flags),
        query.extra.scope_library_ids,
        query.extra.scope_entity_ids,
        include_child_count,
    )
    .await?;
    let CollectionQuery {
        viewer_user_id,
        is_admin,
        include_user_data,
        extra,
        projection,
        fields,
        enable_images,
        enable_image_types,
        image_type_limit,
        ..
    } = query;
    let total = i32::try_from(page.total_count).unwrap_or(i32::MAX);
    if page.items.is_empty() {
        return Ok((Vec::new(), total));
    }
    let read_images = projection == ItemProjection::Detail
        || (enable_images != Some(false) && image_type_limit.is_none_or(|limit| limit > 0));
    let mut image_tags = if read_images {
        let ids: Vec<_> = page.items.iter().map(|row| row.collection.id).collect();
        collection_image_tags_for_ids(service.db, &ids).await?
    } else {
        HashMap::new()
    };
    // A library-scoped BoxSet page counts only members of that library.
    let chart_counts = if include_child_count
        && extra.scope_library_ids.is_none()
        && extra.scope_entity_ids.is_none()
    {
        let ids: Vec<_> = page
            .items
            .iter()
            .filter(|row| row.management == "external")
            .map(|row| row.collection.id)
            .collect();
        crate::charts::collection_chart_counts(service.db, &ids, &access).await?
    } else {
        HashMap::new()
    };
    let mut project = item_projector(
        projection,
        fields,
        enable_images,
        enable_image_types,
        image_type_limit,
    );
    let items = page
        .items
        .into_iter()
        .map(|row| {
            let collection = row.collection;
            let (image_tags, backdrop_image_tags) =
                image_tags.remove(&collection.id).unwrap_or_default();
            let collection_name = collection.name.clone();
            let collection_etag = collection_etag(&collection);
            let provider_ids = normalize_collection_provider_ids(&collection.provider_ids);
            let external_urls = collection_external_urls_from_providers(&provider_ids);
            let overview = collection
                .overview
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned);
            let has_primary_image = image_tags.contains_key("Primary");
            let mut item = BaseItemDto {
                id: Some(collection.id.to_string()),
                name: Some(collection_name.clone()),
                server_id: Some(server_id.to_owned()),
                etag: Some(collection_etag),
                date_created: Some(emby_date(collection.created_at)),
                date_modified: Some(emby_date(collection.date_modified)),
                can_delete: Some(
                    row.management == "manual"
                        && (is_admin || collection.user_id == Some(viewer_user_id)),
                ),
                linlang_is_private_collection: Some(collection.user_id.is_some()),
                can_download: Some(false),
                supports_sync: Some(true),
                display_order: Some("PremiereDate".into()),
                display_preferences_id: Some(viewer_user_id.to_string()),
                forced_sort_name: Some(collection_name.clone()),
                sort_name: Some(collection_name),
                overview,
                child_count: chart_counts
                    .get(&collection.id)
                    .copied()
                    .or(row.visible_child_count)
                    .map(|count| i32::try_from(count).unwrap_or(i32::MAX)),
                lock_data: Some(collection.is_locked),
                presentation_unique_key: Some(collection.id.to_string()),
                provider_ids: Some(provider_ids),
                image_tags,
                backdrop_image_tags,
                primary_image_aspect_ratio: has_primary_image.then_some(2.0 / 3.0),
                external_urls,
                item_type: Some("BoxSet".into()),
                is_folder: Some(true),
                ..Default::default()
            };
            if include_user_data {
                item.user_data = Some(default_user_data_with_favorite(row.is_favorite));
            }
            let mut card = project(item);
            if projection == ItemProjection::Browse
                && !collection.is_locked
                && let Some(object) = card.as_object_mut()
            {
                object.remove("LockData");
            }
            card
        })
        .collect();
    Ok((items, total))
}

type CollectionImages = (HashMap<String, String>, Vec<String>);
async fn collection_image_tags_for_ids(
    pool: &PgPool,
    collection_ids: &[i64],
) -> DbResult<HashMap<i64, CollectionImages>> {
    let rows =
        emby_db::repo::images::list_owner_image_tags(pool, "Collection", collection_ids).await?;
    let mut tags: HashMap<i64, CollectionImages> = HashMap::new();
    for (collection_id, image_type, tag) in rows {
        let (image_tags, backdrop_tags) = tags.entry(collection_id).or_default();
        if image_type.eq_ignore_ascii_case("Backdrop") {
            backdrop_tags.push(tag);
        } else {
            image_tags.entry(image_type).or_insert(tag);
        }
    }
    Ok(tags)
}

fn collection_etag(collection: &emby_db::models::CollectionRow) -> String {
    stable_tag(&format!(
        "{}:{}:{}:{}",
        collection.id, collection.date_modified, collection.name, collection.provider_ids
    ))
}

fn normalize_collection_provider_ids(raw: &Value) -> HashMap<String, String> {
    let Some(obj) = raw.as_object() else {
        return HashMap::new();
    };
    let mut out = HashMap::with_capacity(obj.len());
    for (key, value) in obj {
        let trimmed_key = key.trim();
        if trimmed_key.is_empty() {
            continue;
        }
        let val = match value {
            Value::String(s) => {
                let trimmed = s.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_owned())
            }
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        };
        if let Some(val) = val {
            let canonical_key = if trimmed_key.eq_ignore_ascii_case("tmdb") {
                "Tmdb".to_owned()
            } else if trimmed_key.eq_ignore_ascii_case("imdb") {
                "Imdb".to_owned()
            } else if trimmed_key.eq_ignore_ascii_case("tvdb") {
                "Tvdb".to_owned()
            } else {
                trimmed_key.to_owned()
            };
            if canonical_key == trimmed_key || !out.contains_key(&canonical_key) {
                out.insert(canonical_key, val);
            }
        }
    }
    out
}

fn collection_external_urls_from_providers(
    providers: &HashMap<String, String>,
) -> Vec<ExternalUrl> {
    providers
        .get("Tmdb")
        .filter(|id| !id.is_empty())
        .map(|id| {
            vec![ExternalUrl {
                name: Some("TheMovieDb".into()),
                url: Some(format!("https://www.themoviedb.org/collection/{id}")),
            }]
        })
        .unwrap_or_default()
}

pub async fn visible_chart_for_collection(
    pool: &PgPool,
    collection: &emby_db::models::CollectionRow,
    access: &UserAccessContext,
    viewer_user_id: Uuid,
    is_admin: bool,
) -> DbResult<Option<(emby_db::models::ExternalListRow, Vec<i64>)>> {
    let collection_id = collection.id;
    if !is_admin && collection.user_id.is_some() && collection.user_id != Some(viewer_user_id) {
        return Err(DbError::NotFound(format!("Item {collection_id} not found")));
    }
    if let Some(ext_list) =
        emby_db::repo::external_lists::get_by_target_collection_id(pool, collection_id).await?
    {
        let Some(visible) = crate::charts::external_collection_scope(
            pool,
            viewer_user_id,
            is_admin,
            collection,
            ext_list.source_library_ids.as_deref(),
            access,
        )
        .await?
        else {
            return Err(DbError::NotFound(format!("Item {collection_id} not found")));
        };
        if ext_list.uses_dynamic_projection() {
            return Ok(Some((ext_list, visible)));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod boxset_projection_tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn empty_membership_changes_leave_cached_pages_intact() {
        let pool = PgPool::connect_lazy("postgres://localhost/unused").unwrap();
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
        let collection = OwnedCollection { actor, id: 9 };
        let epoch = media_cache.media_read_cache_epoch();
        collection.edit(CollectionEdit::Add, &[]).await.unwrap();
        collection.edit(CollectionEdit::Remove, &[]).await.unwrap();
        assert_eq!(media_cache.media_read_cache_epoch(), epoch);
    }

    #[test]
    fn box_set_browse_projects_provider_ids_and_overview_when_requested() {
        let providers = normalize_collection_provider_ids(&json!({
            "tmdb": 10,
            "Imdb": "  ",
            "NullKey": null,
        }));
        assert_eq!(providers.get("Tmdb").map(String::as_str), Some("10"));
        assert!(!providers.contains_key("Imdb"));
        assert!(!providers.contains_key("NullKey"));

        let dto = BaseItemDto {
            id: Some("42".into()),
            name: Some("玩具总动员（系列）".into()),
            server_id: Some("srv".into()),
            overview: Some("皮克斯经典动画系列".into()),
            provider_ids: Some(providers),
            item_type: Some("BoxSet".into()),
            is_folder: Some(true),
            ..Default::default()
        };

        let projected = crate::projection::project_item_dto_with_image_options(
            dto,
            ItemProjection::Browse,
            Some("ProviderIds,Overview"),
            None,
            None,
            None,
        );
        assert_eq!(projected["ProviderIds"]["Tmdb"], "10");
        assert_eq!(projected["Overview"], "皮克斯经典动画系列");
    }
}
