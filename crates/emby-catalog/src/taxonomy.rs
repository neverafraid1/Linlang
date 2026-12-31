//! Genre and taxonomy presentation for detail, list and search responses.
use super::{
    presentation::{emby_date, ensure_json_object},
    user_data::default_user_data_json,
};
use crate::access::UserAccessContext;
use crate::virtual_libraries::ResolvedVirtualScope;
use emby_db::repo::taxonomy::{EntityScope, GenreRow, TaxonomyScope};
use serde_json::{Value, json};
use std::collections::HashMap;

pub fn taxonomy_id(kind: &str, name: &str) -> String {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in kind.bytes().chain(*b":").chain(name.bytes()) {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

pub async fn genre_primary_tags<I>(
    pool: &emby_db::PgPool,
    ids: I,
) -> emby_db::DbResult<HashMap<i64, String>>
where
    I: IntoIterator<Item = i64>,
{
    let ids = ids.into_iter().collect::<Vec<_>>();
    let rows = emby_db::repo::images::list_owner_primary_tags(pool, "Genre", &ids, true).await?;
    Ok(rows.into_iter().collect())
}

fn taxonomy_detail_etag(kind: &str, name: &str, date_modified: &str) -> String {
    format!(
        "{}{}",
        taxonomy_id(kind, &format!("{name}:{date_modified}:etag")),
        taxonomy_id(kind, &format!("{name}:presentation")),
    )
}

pub fn taxonomy_detail_item(
    mut item: Value,
    kind: &str,
    name: &str,
    server_id: &str,
    created_at: chrono::DateTime<chrono::Utc>,
    date_modified: chrono::DateTime<chrono::Utc>,
    include_user_data: bool,
) -> Value {
    let created_at = emby_date(created_at);
    let date_modified = emby_date(date_modified);
    let fallback_id = taxonomy_id(kind, name);
    let object = ensure_json_object(&mut item);
    let id = object
        .get("Id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .unwrap_or(&fallback_id)
        .to_string();

    object.insert("Name".into(), Value::String(name.to_string()));
    object.insert("Id".into(), Value::String(id.clone()));
    object.insert("ServerId".into(), Value::String(server_id.to_string()));
    object.insert("Type".into(), Value::String(kind.to_string()));
    object.entry("ImageTags").or_insert_with(|| json!({}));
    object
        .entry("BackdropImageTags")
        .or_insert_with(|| json!([]));
    object.insert("CanDelete".into(), Value::Bool(false));
    object.insert("CanDownload".into(), Value::Bool(false));
    object.insert("DateCreated".into(), Value::String(created_at));
    object.insert("DateModified".into(), Value::String(date_modified.clone()));
    object.insert(
        "DisplayPreferencesId".into(),
        Value::String(format!(
            "{}{}",
            taxonomy_id(kind, &id),
            taxonomy_id(kind, "display")
        )),
    );
    object.insert(
        "PresentationUniqueKey".into(),
        Value::String(format!(
            "{}{}",
            taxonomy_id(kind, &format!("{name}:presentation")),
            taxonomy_id(kind, &id)
        )),
    );
    // A stored profile has an identity-based revision shared with item detail.
    object
        .entry("Etag")
        .or_insert_with(|| Value::String(taxonomy_detail_etag(kind, name, &date_modified)));
    object.insert("ForcedSortName".into(), Value::String(name.to_string()));
    object.insert("SortName".into(), Value::String(name.to_string()));
    object.insert("LockData".into(), Value::Bool(false));
    object.insert("LockedFields".into(), json!([]));
    object.entry("ProviderIds").or_insert_with(|| json!({}));
    object.entry("ExternalUrls").or_insert_with(|| json!([]));
    object.entry("RemoteTrailers").or_insert_with(|| json!([]));
    object.entry("Taglines").or_insert_with(|| json!([]));
    if include_user_data {
        object
            .entry("UserData")
            .or_insert_with(default_user_data_json);
    } else {
        object.remove("UserData");
    }
    object.remove("SupportsSync");

    const COMMON_KEYS: &[&str] = &[
        "BackdropImageTags",
        "CanDelete",
        "CanDownload",
        "DateCreated",
        "DateModified",
        "DisplayPreferencesId",
        "Etag",
        "ExternalUrls",
        "ForcedSortName",
        "Id",
        "ImageTags",
        "LockData",
        "LockedFields",
        "Name",
        "PresentationUniqueKey",
        "ProviderIds",
        "RemoteTrailers",
        "ServerId",
        "SortName",
        "Taglines",
        "Type",
        "UserData",
    ];
    const PERSON_KEYS: &[&str] = &[
        "Overview",
        "PremiereDate",
        "PrimaryImageAspectRatio",
        "ProductionLocations",
        "ProductionYear",
    ];
    object.retain(|key, _| {
        COMMON_KEYS.contains(&key.as_str())
            || (kind == "Person" && PERSON_KEYS.contains(&key.as_str()))
    });
    item
}

pub const VIDEO_ITEM_TYPES: &[&str] = &["Movie", "Series", "Season", "Episode", "Video", "Trailer"];

/// Own the resolved request once. Repository reads borrow the same ACL and
/// either a materialized membership set or a pure SQL rule, never both.
pub struct ResolvedTaxonomyScope {
    pub access: UserAccessContext,
    pub membership: ResolvedVirtualScope,
    pub parent_id: Option<i64>,
    pub recursive: bool,
    pub include_types: Option<Vec<String>>,
}

impl ResolvedTaxonomyScope {
    pub fn scope(&self) -> TaxonomyScope<'_> {
        let mut scope = TaxonomyScope {
            visible_library_ids: &self.access.visible_library_ids,
            policy: self.access.visibility_policy(),
            parent_id: None,
            recursive: self.recursive,
            include_item_types: None,
            entity_scope: EntityScope::All,
        };
        match &self.membership {
            ResolvedVirtualScope::Physical => {
                scope.parent_id = self.parent_id;
                scope.include_item_types = self.include_types.as_deref();
            }
            ResolvedVirtualScope::Empty => scope.entity_scope = EntityScope::EntityIds(&[]),
            ResolvedVirtualScope::UnboundedRule {
                effective_library_ids,
                allowed_lowercase_types,
                query,
            } => {
                scope.visible_library_ids = effective_library_ids;
                scope.include_item_types = Some(allowed_lowercase_types);
                scope.entity_scope = EntityScope::VirtualRule(query);
            }
            ResolvedVirtualScope::Materialized(matched) => {
                scope.visible_library_ids = &matched.effective_library_ids;
                scope.include_item_types = Some(&matched.allowed_lowercase_types);
                scope.entity_scope = EntityScope::EntityIds(&matched.matched_entity_ids);
            }
        }
        scope
    }
}

pub async fn visible_genre_by_id(
    service: crate::access::AccessService<'_>,
    user_id: uuid::Uuid,
    id: i64,
) -> emby_db::DbResult<Option<GenreRow>> {
    let access = crate::access::UserAccessContext::load(service, user_id).await?;
    emby_db::repo::taxonomy::visible_genre_by_id(
        service.db,
        id,
        &access.visible_library_ids,
        access.visibility_policy(),
        VIDEO_ITEM_TYPES,
    )
    .await
}

pub fn genre_base_item(
    server_id: &str,
    row: &GenreRow,
    primary_tags: &HashMap<i64, String>,
) -> Value {
    let mut image_tags = serde_json::Map::new();
    if let Some(tag) = primary_tags.get(&row.id) {
        image_tags.insert("Primary".into(), Value::String(tag.clone()));
    }
    json!({
        "Name": row.name,
        "Id": row.id.to_string(),
        "ServerId": server_id,
        "Type": "Genre",
        "ImageTags": image_tags,
        "BackdropImageTags": [],
    })
}

pub async fn genre_detail_item(
    pool: &emby_db::PgPool,
    server_id: &str,
    row: GenreRow,
    include_user_data: bool,
) -> emby_db::DbResult<Value> {
    let primary_tags = genre_primary_tags(pool, [row.id]).await?;
    Ok(taxonomy_detail_item(
        genre_base_item(server_id, &row, &primary_tags),
        "Genre",
        &row.name,
        server_id,
        row.created_at,
        row.date_modified,
        include_user_data,
    ))
}

pub async fn clear_genre_auto_primary(pool: &emby_db::PgPool, id: i64) -> emby_db::DbResult<()> {
    emby_db::repo::taxonomy::clear_genre_auto_primary(pool, id).await
}
