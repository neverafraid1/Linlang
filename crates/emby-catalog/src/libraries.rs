//! Library visibility, batched artwork tags and Emby folder projections.
use crate::{
    access::{AccessService, UserAccessContext},
    presentation::{emby_date, stable_tag},
};
use serde_json::{Value, json};
pub async fn visible_libraries(
    context: AccessService<'_>,
    user_id: uuid::Uuid,
) -> emby_db::DbResult<Vec<emby_db::models::LibraryRow>> {
    let access = UserAccessContext::load(context, user_id).await?;
    let visible: std::collections::HashSet<i64> =
        access.visible_library_ids.iter().copied().collect();
    let mut libraries = emby_db::repo::libraries::get_all(context.db).await?;
    libraries.retain(|library| visible.contains(&library.id));
    if libraries
        .iter()
        .any(emby_db::repo::libraries::is_system_boxsets_library)
    {
        let has_collections = emby_db::repo::collections::has_any_visible_collection(
            context.db,
            user_id,
            user_id.is_nil(),
            &access.visible_library_ids,
            access.visibility_policy(),
        )
        .await?;
        if !has_collections {
            libraries
                .retain(|library| !emby_db::repo::libraries::is_system_boxsets_library(library));
        }
    }
    Ok(libraries)
}

/// Resolves primary image tags for a known set of library rows in one query.
/// Root and Views responses frequently contain every accessible library; doing
/// the single-library lookup for each entry turns those requests into N+1
/// database reads. Every supplied ID is already known to be a library, so the
/// deterministic fallback tag is valid when no explicit image row exists.
pub async fn library_primary_image_tags(
    pool: &emby_db::PgPool,
    library_ids: &[i64],
) -> emby_db::DbResult<std::collections::HashMap<i64, String>> {
    if library_ids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let rows =
        emby_db::repo::images::list_owner_primary_tags(pool, "Library", library_ids, false).await?;
    let mut tags: std::collections::HashMap<i64, String> = rows.into_iter().collect();
    for library_id in library_ids {
        tags.entry(*library_id)
            .or_insert_with(|| library_fallback_primary_image_tag(*library_id));
    }
    Ok(tags)
}

pub fn library_fallback_primary_image_tag(library_id: i64) -> String {
    stable_tag(&format!("library-primary:{library_id}"))
}

pub async fn collection_folder_items(
    pool: &emby_db::PgPool,
    server_id: &str,
    libraries: &[emby_db::models::LibraryRow],
    include_user_data: bool,
    load_primary: bool,
) -> emby_db::DbResult<Vec<Value>> {
    let primary_tags = if load_primary {
        let ids = libraries
            .iter()
            .map(|library| library.id)
            .collect::<Vec<_>>();
        library_primary_image_tags(pool, &ids).await?
    } else {
        Default::default()
    };
    Ok(libraries
        .iter()
        .map(|library| {
            collection_folder_base_item(
                server_id,
                library,
                primary_tags.get(&library.id).cloned(),
                include_user_data,
            )
        })
        .collect())
}

pub fn collection_folder_base_item(
    server_id: &str,
    lib: &emby_db::models::LibraryRow,
    primary_tag: Option<String>,
    include_user_data: bool,
) -> Value {
    folder_item(
        server_id,
        lib.id,
        &lib.name,
        &lib.r#type,
        lib.created_at,
        primary_tag,
        include_user_data,
    )
}

pub fn library_view_item(
    server_id: &str,
    lib: &emby_db::repo::libraries::LibraryView,
    include_user_data: bool,
    load_primary: bool,
) -> Value {
    let tag = load_primary.then(|| {
        lib.primary_tag
            .clone()
            .unwrap_or_else(|| library_fallback_primary_image_tag(lib.id))
    });
    folder_item(
        server_id,
        lib.id,
        &lib.name,
        &lib.collection_type,
        lib.created_at,
        tag,
        include_user_data,
    )
}

fn folder_item(
    server_id: &str,
    library_id: i64,
    name: &str,
    collection_type: &str,
    created_at: chrono::DateTime<chrono::Utc>,
    primary_tag: Option<String>,
    include_user_data: bool,
) -> Value {
    let id = library_id.to_string();
    let mut item = serde_json::Map::new();
    item.insert("Name".into(), json!(name));
    item.insert("ServerId".into(), json!(server_id));
    item.insert("Id".into(), json!(id));
    item.insert("Guid".into(), json!(id));
    item.insert("Etag".into(), json!(stable_tag(&format!("library:{id}"))));
    item.insert("DateCreated".into(), json!(emby_date(created_at)));
    item.insert("DateModified".into(), json!("0001-01-01T00:00:00.0000000Z"));
    item.insert("CanDelete".into(), json!(false));
    item.insert("CanDownload".into(), json!(false));
    item.insert("PresentationUniqueKey".into(), json!(id));
    item.insert("SortName".into(), json!(name));
    item.insert("ForcedSortName".into(), json!(name));
    item.insert("ExternalUrls".into(), json!([]));
    item.insert("Taglines".into(), json!([]));
    item.insert("RemoteTrailers".into(), json!([]));
    item.insert("ProviderIds".into(), json!({}));
    item.insert("IsFolder".into(), json!(true));
    item.insert("ParentId".into(), json!("2"));
    item.insert("Type".into(), json!("CollectionFolder"));
    if include_user_data {
        item.insert(
            "UserData".into(),
            json!({
                "PlaybackPositionTicks": 0,
                "IsFavorite": false,
                "Played": false,
            }),
        );
    }
    item.insert("DisplayPreferencesId".into(), json!(id));
    item.insert("PrimaryImageAspectRatio".into(), json!(16.0 / 9.0));
    if !collection_type.is_empty() && collection_type != "mixed" {
        item.insert("CollectionType".into(), json!(collection_type));
    }
    item.insert(
        "ImageTags".into(),
        primary_tag
            .map(|tag| json!({ "Primary": tag }))
            .unwrap_or_else(|| json!({})),
    );
    item.insert("BackdropImageTags".into(), json!([]));
    item.insert("LockedFields".into(), json!([]));
    item.insert("LockData".into(), json!(false));
    Value::Object(item)
}
