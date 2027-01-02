//! Editor and remote-artwork reads use the same collection and item visibility.
use crate::access::{AccessService, UserAccessContext, item_if_accessible};
use crate::presentation::normalize_provider_ids;
use emby_db::DbResult;
use uuid::Uuid;
pub enum MetadataReadResource {
    Collection(emby_db::models::CollectionRow),
    Item(Box<emby_db::models::MediaItemRow>),
}

impl MetadataReadResource {
    pub fn item_type(&self) -> &str {
        match self {
            Self::Collection(_) => "BoxSet",
            Self::Item(item) => &item.r#type,
        }
    }

    pub fn provider_ids(&self) -> std::collections::HashMap<String, String> {
        let value = match self {
            Self::Collection(collection) => &collection.provider_ids,
            Self::Item(item) => &item.provider_ids,
        };
        normalize_provider_ids(value)
    }
}

pub async fn find(
    service: AccessService<'_>,
    user_id: Uuid,
    is_admin: bool,
    item_id: i64,
) -> DbResult<Option<MetadataReadResource>> {
    if let Some(collection) =
        collection_for_metadata_access(service, user_id, is_admin, item_id).await?
    {
        return Ok(Some(MetadataReadResource::Collection(collection)));
    }
    Ok(item_if_accessible(
        service,
        user_id,
        item_id,
        emby_db::repo::items::MediaItemFields {
            provider_ids: true,
            ..emby_db::repo::items::MediaItemFields::ACCESS
        },
    )
    .await?
    .map(|item| MetadataReadResource::Item(Box::new(item))))
}
async fn collection_for_metadata_access(
    service: AccessService<'_>,
    user_id: Uuid,
    is_admin: bool,
    collection_id: i64,
) -> DbResult<Option<emby_db::models::CollectionRow>> {
    let pool = service.db;
    let Some(collection) = emby_db::repo::collections::get_by_id(pool, collection_id).await? else {
        return Ok(None);
    };
    if is_admin || collection.user_id == Some(user_id) {
        return Ok(Some(collection));
    }
    if collection.user_id.is_none() {
        let access = UserAccessContext::load(service, user_id).await?;
        if access.is_admin {
            return Ok(Some(collection));
        }
        if access.visible_library_ids.is_empty() {
            return Ok(None);
        }
        if let Some(ext_list) =
            emby_db::repo::external_lists::get_by_target_collection_id(pool, collection_id).await?
        {
            if crate::charts::external_collection_scope(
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
                return Ok(Some(collection));
            }
            return Ok(None);
        }
        let browse = emby_db::repo::collections::browse_page(
            pool,
            &emby_db::repo::collections::CollectionBrowseQuery {
                viewer_user_id: user_id,
                is_admin: false,
                visible_library_ids: &access.visible_library_ids,
                policy: access.visibility_policy(),
                collection_ids: &[collection_id],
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
            return Ok(Some(collection));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashMap;

    #[test]
    fn provider_ids_leniently_normalizes_numbers_and_nulls_for_items_and_collections() {
        let mixed = json!({
            "Tmdb": 123,
            "Imdb": null,
            "Tvdb": "456",
            "bangumi": 400602,
        });
        let expected = HashMap::from([
            ("Tmdb".into(), "123".into()),
            ("Tvdb".into(), "456".into()),
            ("Bangumi".into(), "400602".into()),
        ]);

        let mut item = emby_db::sample_media_row(false, json!([]), json!({}));
        item.provider_ids = mixed.clone();
        assert_eq!(
            MetadataReadResource::Item(Box::new(item)).provider_ids(),
            expected
        );

        let now = chrono::Utc::now();
        let collection = emby_db::models::CollectionRow {
            id: 7,
            name: "Collection".into(),
            user_id: None,
            created_at: now,
            overview: None,
            provider_ids: mixed,
            is_locked: false,
            date_modified: now,
            pinyin_sort_name: "collection".into(),
        };
        assert_eq!(
            MetadataReadResource::Collection(collection).provider_ids(),
            expected
        );
    }
}
