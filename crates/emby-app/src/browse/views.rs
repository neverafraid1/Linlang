//! UserViewsService route handlers.

use crate::error::{AppError, AppResult};
use emby_db::repo::{items::ItemQuery, libraries::LibraryView};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::Digest;
use std::collections::{HashMap, HashSet};

use uuid::Uuid;

use crate::authentication::AuthenticatedUser;
use crate::browse::Browse;
use crate::browse::access::{UserAccessContext, parse_emby_path_user_id};
use crate::browse::{
    ItemListOptions,
    params::{
        empty_items_value, favorite_filter, item_type_filters, normalize_http_items_limit,
        paged_items_value, played_filter, resumable_filter,
    },
};
use crate::library_helpers::ensure_system_boxsets_library_for_state;
use crate::resource_ids::parse_media_id;
use emby_catalog::libraries::{library_primary_image_tags, library_view_item};
use emby_catalog::{
    feeds::{ResumePage, latest_item_types, resume_item_page},
    projection::{ItemProjection, apply_image_options_to_values},
};

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct ViewsQuery {
    #[allow(dead_code)]
    include_external_content: Option<bool>,
    #[allow(dead_code)]
    preset_views: Option<String>,
    #[serde(alias = "includeHidden", alias = "includehidden")]
    include_hidden: Option<bool>,
}

pub async fn get_user_views(
    state: Browse,
    auth: AuthenticatedUser,
    user_id_str: String,
    q: ViewsQuery,
) -> AppResult<Value> {
    let user_id = parse_emby_path_user_id(&user_id_str)?;
    require_user_view_scope(&auth, user_id)?;

    let include_hidden = q.include_hidden == Some(true);
    let (libs, _, _) = ordered_user_view_libraries(&state, user_id, include_hidden, true).await?;
    let mut items: Vec<_> = libs
        .iter()
        .map(|lib| library_view_item(&state.server_id, lib, true, true))
        .collect();
    crate::cover_generator::filter_library_tags(&state.db, user_id, &mut items).await?;
    let total = items.len() as i32;
    Ok(json!({
        "Items": items,
        "TotalRecordCount": total
    }))
}

/// A user's displayed libraries are an ordered subset of the libraries their
/// policy grants. This is deliberately a view preference, not an access
/// policy: `EnabledFolders` remains the server-side authorization boundary.
const LIBRARY_DISPLAY_ORDER_KEY: &str = "LinlangLibraryDisplayOrder";

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct LibraryDisplayPreferencesBody {
    #[serde(
        default,
        deserialize_with = "crate::resource_ids::deserialize_media_id_vec"
    )]
    ordered_views: Vec<String>,
    #[serde(
        default,
        deserialize_with = "crate::resource_ids::deserialize_media_id_vec"
    )]
    display_order: Vec<String>,
}

fn require_user_view_scope(auth: &AuthenticatedUser, user_id: Uuid) -> AppResult<()> {
    if auth.is_admin || auth.user_id == user_id {
        Ok(())
    } else {
        Err(AppError::Forbidden(
            "Cannot access another user's views".into(),
        ))
    }
}

struct ViewOrder {
    visible: Option<Vec<i64>>,
    all: Vec<i64>,
}

impl ViewOrder {
    fn read(configuration: &Value) -> emby_db::DbResult<Self> {
        let invalid = |key: &str| {
            emby_db::DbError::InternalError(format!("Invalid stored library preference {key}"))
        };
        let config = configuration
            .as_object()
            .ok_or_else(|| invalid("configuration"))?;
        let ids = |key: &str| -> emby_db::DbResult<Vec<i64>> {
            let Some(value) = config.get(key) else {
                return Ok(Vec::new());
            };
            let mut result = Vec::new();
            let mut seen = HashSet::new();
            for value in value.as_array().ok_or_else(|| invalid(key))? {
                let id =
                    crate::resource_ids::parse_json_media_id(value).ok_or_else(|| invalid(key))?;
                if seen.insert(id) {
                    result.push(id);
                }
            }
            Ok(result)
        };
        let configured = match config.get("LinlangLibraryDisplayConfigured") {
            None => false,
            Some(Value::Bool(value)) => *value,
            Some(_) => return Err(invalid("LinlangLibraryDisplayConfigured")),
        };
        // Legacy clients sent an empty list for the default. Only an explicit
        // display configuration can intentionally hide every library.
        let visible = ids("OrderedViews")?;
        Ok(Self {
            visible: (configured || !visible.is_empty()).then_some(visible),
            all: ids(LIBRARY_DISPLAY_ORDER_KEY)?,
        })
    }

    fn complete(&self, available: &[i64]) -> Vec<i64> {
        let order = if self.all.is_empty() {
            self.visible.as_deref().unwrap_or_default()
        } else {
            &self.all
        };
        complete_library_order(order, available)
    }

    fn shown(&self, libraries: &[LibraryView]) -> Vec<i64> {
        let Some(visible) = &self.visible else {
            return libraries.iter().map(|lib| lib.id).collect();
        };
        let available: HashSet<_> = libraries.iter().map(|lib| lib.id).collect();
        let mut shown: Vec<_> = visible
            .iter()
            .copied()
            .filter(|id| available.contains(id))
            .collect();
        if shown.is_empty() {
            return shown;
        }
        for lib in libraries.iter().filter(|lib| lib.is_system_boxsets) {
            if self.all.contains(&lib.id) || shown.contains(&lib.id) {
                continue;
            }
            shown.push(lib.id);
        }
        shown
    }
}

fn complete_library_order(order: &[i64], available: &[i64]) -> Vec<i64> {
    let available_set = available.iter().copied().collect::<HashSet<_>>();
    let mut seen = HashSet::new();
    let mut order = order
        .iter()
        .copied()
        .filter(|id| available_set.contains(id))
        .filter(|id| seen.insert(*id))
        .collect::<Vec<_>>();
    order.extend(available.iter().copied().filter(|id| seen.insert(*id)));
    order
}

fn order_user_view_libraries(
    mut libraries: Vec<LibraryView>,
    allowed: &HashSet<i64>,
    order: &ViewOrder,
    include_hidden: bool,
) -> (Vec<LibraryView>, Vec<i64>) {
    libraries.retain(|lib| allowed.contains(&lib.id));
    // A legacy empty OrderedViews uses catalog order, even if the editor
    // has its own DisplayOrder. Derive both from the authorized rows.
    let shown = order.shown(&libraries);
    if order.visible.is_none() && (!include_hidden || order.all.is_empty()) {
        return (libraries, shown);
    }
    let all = include_hidden.then(|| {
        let available: Vec<_> = libraries.iter().map(|lib| lib.id).collect();
        order.complete(&available)
    });
    let ids = all.as_ref().unwrap_or(&shown);
    let mut by_id: HashMap<_, _> = libraries.into_iter().map(|lib| (lib.id, lib)).collect();
    let result = ids.iter().filter_map(|id| by_id.remove(id)).collect();
    (result, shown)
}

async fn user_has_visible_collections(
    state: &Browse,
    user_id: Uuid,
    access: &UserAccessContext,
) -> AppResult<bool> {
    emby_db::repo::collections::has_any_visible_collection(
        &state.db,
        user_id,
        false,
        &access.visible_library_ids,
        access.visibility_policy(),
    )
    .await
    .map_err(Into::into)
}

pub async fn get_library_display_preferences(
    state: Browse,
    auth: AuthenticatedUser,
    user_id_str: String,
) -> AppResult<Value> {
    let user_id = parse_emby_path_user_id(&user_id_str)?;
    require_user_view_scope(&auth, user_id)?;
    let (items, shown_ids, _) = ordered_user_view_libraries(&state, user_id, true, false).await?;
    let display_order = items.iter().map(|library| library.id).collect::<Vec<_>>();
    Ok(json!({
        "Items": items.into_iter().map(|library| json!({
            "Id": library.id.to_string(),
            "Guid": library.id.to_string(),
            "Name": library.name,
            "CollectionType": library.collection_type,
        })).collect::<Vec<_>>(),
        "OrderedViews": shown_ids.into_iter().map(|id| id.to_string()).collect::<Vec<_>>(),
        "DisplayOrder": display_order.into_iter().map(|id| id.to_string()).collect::<Vec<_>>(),
    }))
}

fn parse_library_display_ids(
    values: Vec<String>,
    field: &str,
    allowed: &HashSet<i64>,
) -> AppResult<Vec<i64>> {
    let mut seen = HashSet::new();
    let mut ids = Vec::with_capacity(values.len());
    for value in values {
        let id = parse_media_id(&value).ok_or_else(|| {
            AppError::ValidationError(format!("{field} must contain library IDs"))
        })?;
        if !allowed.contains(&id) {
            return Err(AppError::Forbidden(
                "Cannot configure a library the user cannot access".into(),
            ));
        }
        if !seen.insert(id) {
            return Err(AppError::ValidationError(format!(
                "{field} must not contain duplicate libraries"
            )));
        }
        ids.push(id);
    }
    Ok(ids)
}

pub async fn update_library_display_preferences(
    state: Browse,
    auth: AuthenticatedUser,
    user_id_str: String,
    body: LibraryDisplayPreferencesBody,
) -> AppResult<()> {
    let user_id = parse_emby_path_user_id(&user_id_str)?;
    require_user_view_scope(&auth, user_id)?;
    let _ = ensure_system_boxsets_library_for_state(&state.libraries).await?;
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let allowed: HashSet<i64> = access.visible_library_ids.iter().copied().collect();
    let selected = parse_library_display_ids(body.ordered_views, "OrderedViews", &allowed)?;
    let requested_display_order =
        parse_library_display_ids(body.display_order, "DisplayOrder", &allowed)?;
    let libraries = emby_db::repo::libraries::list_ids_and_types(&state.db).await?;
    let hide_boxsets = libraries
        .iter()
        .any(|(id, system)| *system && allowed.contains(id))
        && !user_has_visible_collections(&state, user_id, &access).await?;
    let available_ids = libraries
        .into_iter()
        .filter_map(|(id, system)| {
            if hide_boxsets && system {
                return None;
            }
            allowed.contains(&id).then_some(id)
        })
        .collect::<Vec<_>>();
    let selected = selected.into_iter().collect::<HashSet<_>>();
    let updated = emby_db::repo::users::update_name_and_configuration_with(
        &state.db,
        user_id,
        None,
        move |config| {
            let order = ViewOrder::read(config)?;
            let display_order = if requested_display_order.is_empty() {
                order.complete(&available_ids)
            } else {
                complete_library_order(&requested_display_order, &available_ids)
            };
            let ordered = display_order
                .iter()
                .copied()
                .filter(|id| selected.contains(id))
                .collect::<Vec<_>>();
            let configuration = emby_catalog::presentation::ensure_json_object(config);
            configuration.insert(
                "OrderedViews".into(),
                json!(
                    ordered
                        .into_iter()
                        .map(|id| id.to_string())
                        .collect::<Vec<_>>()
                ),
            );
            configuration.insert(
                LIBRARY_DISPLAY_ORDER_KEY.into(),
                json!(
                    display_order
                        .into_iter()
                        .map(|id| id.to_string())
                        .collect::<Vec<_>>()
                ),
            );
            configuration.insert("LinlangLibraryDisplayConfigured".into(), Value::Bool(true));
            Ok(())
        },
    )
    .await?;
    use emby_db::repo::users::ConfigurationWrite;
    match updated {
        ConfigurationWrite::Missing => {
            return Err(AppError::NotFound(format!("User {user_id} not found")));
        }
        ConfigurationWrite::Unchanged => return Ok(()),
        ConfigurationWrite::Changed => {}
    }
    state
        .media_cache
        .invalidate_user_media_read_cache(user_id)
        .await;
    Ok(())
}

async fn ordered_user_view_libraries(
    state: &Browse,
    user_id: Uuid,
    include_hidden: bool,
    load_primary: bool,
) -> AppResult<(Vec<LibraryView>, Vec<i64>, UserAccessContext)> {
    let order = ViewOrder::read(&emby_db::repo::users::configuration(&state.db, user_id).await?)?;
    let mut libraries = emby_db::repo::libraries::list_views(&state.db, load_primary).await?;
    // The full list includes manually managed boxsets even if the viewer cannot
    // access them. Only materialize a missing library, before loading grants.
    if !libraries.iter().any(LibraryView::is_boxsets)
        && emby_db::repo::collections::exists_any(&state.db).await?
        && ensure_system_boxsets_library_for_state(&state.libraries)
            .await?
            .is_some()
    {
        libraries = emby_db::repo::libraries::list_views(&state.db, load_primary).await?;
    }
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let allowed: HashSet<i64> = access.visible_library_ids.iter().copied().collect();
    let (mut result, mut shown) =
        order_user_view_libraries(libraries, &allowed, &order, include_hidden);
    if result.iter().any(|lib| lib.is_system_boxsets)
        && !user_has_visible_collections(state, user_id, &access).await?
    {
        result.retain(|lib| {
            if lib.is_system_boxsets {
                shown.retain(|id| *id != lib.id);
            }
            !lib.is_system_boxsets
        });
    }
    Ok((result, shown, access))
}

fn home_section_id(key: &str) -> String {
    let digest = sha2::Sha256::digest(format!("linlang-home-section:{key}").as_bytes());
    hex::encode(&digest[..16])
}

fn home_section_base(
    id: String,
    name: String,
    section_type: &str,
    card_size_offset: i32,
    monitor: &[&str],
) -> Value {
    json!({
        "Name": name,
        "Id": id,
        "SectionType": section_type,
        "Monitor": monitor,
        "ItemTypes": [],
        "ExcludedFolders": [],
        "CardSizeOffset": card_size_offset,
        "IncludeNextUpInResume": false,
        "Query": {
            "StudioIds": [],
            "TagIds": [],
            "GenreIds": [],
            "CollectionTypes": [],
        },
    })
}

pub async fn get_home_sections(
    state: Browse,
    auth: AuthenticatedUser,
    user_id_str: String,
) -> AppResult<Vec<Value>> {
    let user_id = parse_emby_path_user_id(&user_id_str)?;
    require_user_view_scope(&auth, user_id)?;

    let (libs, _, _) = ordered_user_view_libraries(&state, user_id, false, true).await?;

    let mut sections = Vec::with_capacity(libs.len() + 2);
    sections.push(home_section_base(
        home_section_id("userviews"),
        "我的媒体".into(),
        "userviews",
        -1,
        &[],
    ));
    sections.push(home_section_base(
        home_section_id("resume"),
        "继续观看".into(),
        "resume",
        0,
        &["videoplayback", "markplayed"],
    ));

    let displayed: Vec<_> = libs.iter().filter(|lib| !lib.is_boxsets()).collect();
    let mut parents: Vec<_> = displayed
        .iter()
        .map(|lib| library_view_item(&state.server_id, lib, true, true))
        .collect();
    crate::cover_generator::filter_library_tags(&state.db, user_id, &mut parents).await?;
    for (lib, parent_item) in displayed.into_iter().zip(parents) {
        let mut section = home_section_base(
            home_section_id(&format!("latestmedia:{}", lib.id)),
            format!("最新{}", lib.name),
            "latestmedia",
            0,
            &["markplayed"],
        );
        if let Some(obj) = section.as_object_mut() {
            if !lib.collection_type.is_empty() && lib.collection_type != "mixed" {
                obj.insert("CollectionType".into(), json!(lib.collection_type));
            }
            obj.insert("ParentId".into(), json!(lib.id.to_string()));
            obj.insert("ParentItem".into(), parent_item);
        }
        sections.push(section);
    }

    Ok(sections)
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct SectionItemsQuery {
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    start_index: Option<i64>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    limit: Option<i64>,
    fields: Option<String>,
    enable_images: Option<bool>,
    enable_image_types: Option<String>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i32_as_none")]
    image_type_limit: Option<i32>,
    enable_user_data: Option<bool>,
    enable_total_record_count: Option<bool>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct SuggestionsQuery {
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    start_index: Option<i64>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    limit: Option<i64>,
    parent_id: Option<String>,
    include_item_types: Option<String>,
    exclude_item_types: Option<String>,
    media_types: Option<String>,
    sort_by: Option<String>,
    sort_order: Option<String>,
    filters: Option<String>,
    is_played: Option<bool>,
    is_favorite: Option<bool>,
    fields: Option<String>,
    enable_images: Option<bool>,
    enable_image_types: Option<String>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i32_as_none")]
    image_type_limit: Option<i32>,
    enable_user_data: Option<bool>,
    enable_total_record_count: Option<bool>,
}

struct VirtualResumeContext<'a> {
    enable_pinyin_sort: bool,
    user_id: Uuid,
    access: &'a UserAccessContext,
    allowed_set: HashSet<i64>,
    displayed_physical_set: HashSet<i64>,
    visible_physical: Vec<(i64, String)>,
    all_physical_displayed: bool,
}

async fn resolve_single_virtual_resume_scope(
    pool: &emby_db::PgPool,
    vlib_id: i64,
    ctx: &VirtualResumeContext<'_>,
) -> AppResult<Option<(Vec<i64>, Vec<i64>)>> {
    use emby_catalog::virtual_libraries::{
        ResolvedVirtualScope, select_physical_source_ids, virtual_scope_for_library,
    };
    use emby_core::virtual_library::VirtualLibraryMode;

    let Some(vlib) = emby_db::repo::libraries::get_by_id(pool, vlib_id).await? else {
        return Ok(None);
    };
    let Some(vcfg) = vlib.virtual_library_config()? else {
        return Ok(None);
    };
    let already_covered = if vcfg.mode == VirtualLibraryMode::ExternalList {
        ctx.all_physical_displayed
    } else {
        select_physical_source_ids(
            &ctx.visible_physical,
            &vcfg.source_library_ids,
            &vlib.r#type,
        )
        .iter()
        .all(|id| ctx.displayed_physical_set.contains(id))
    };
    if already_covered {
        return Ok(None);
    }
    let (mut effective_libs, playable_ids) = match virtual_scope_for_library(
        pool,
        &vlib,
        &vcfg,
        ctx.access,
        ctx.user_id,
        None,
        ctx.enable_pinyin_sort,
    )
    .await?
    {
        ResolvedVirtualScope::UnboundedRule {
            mut effective_library_ids,
            query,
            ..
        } => {
            effective_library_ids.retain(|id| ctx.allowed_set.contains(id));
            let playable = query
                .expand_resumable_playable_entity_ids(
                    pool,
                    ctx.user_id,
                    &effective_library_ids,
                    ctx.access.visibility_policy(),
                )
                .await?;
            (effective_library_ids, playable)
        }
        ResolvedVirtualScope::Materialized(mut scope) => {
            scope
                .effective_library_ids
                .retain(|id| ctx.allowed_set.contains(id));
            let playable = emby_db::repo::items::expand_playable_scope_entity_ids(
                pool,
                &scope.matched_entity_ids,
                &scope.effective_library_ids,
                ctx.access.visibility_policy(),
            )
            .await?;
            (scope.effective_library_ids, playable)
        }
        ResolvedVirtualScope::Empty | ResolvedVirtualScope::Physical => return Ok(None),
    };
    effective_libs.retain(|id| ctx.allowed_set.contains(id));
    if effective_libs.is_empty() || playable_ids.is_empty() {
        return Ok(None);
    }
    Ok(Some((effective_libs, playable_ids)))
}

async fn collect_virtual_resume_scope(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    access: &UserAccessContext,
    displayed_physical: &[i64],
    displayed_virtual: &[i64],
    enable_pinyin_sort: bool,
) -> AppResult<(Vec<i64>, Vec<i64>)> {
    use emby_catalog::virtual_libraries::visible_physical_library_sources;

    let displayed_physical_set: HashSet<i64> = displayed_physical.iter().copied().collect();
    let visible_physical = visible_physical_library_sources(pool, access).await?;
    let all_physical_displayed = visible_physical
        .iter()
        .all(|(id, _)| displayed_physical_set.contains(id));
    let ctx = VirtualResumeContext {
        enable_pinyin_sort,
        user_id,
        access,
        allowed_set: access.visible_library_ids.iter().copied().collect(),
        displayed_physical_set,
        visible_physical,
        all_physical_displayed,
    };

    let mut extra_libs = Vec::new();
    let mut extra_lib_seen = HashSet::new();
    let mut virtual_entities = Vec::new();
    let mut entity_seen = HashSet::new();

    for &vlib_id in displayed_virtual {
        let Some((effective_libs, playable_ids)) =
            resolve_single_virtual_resume_scope(pool, vlib_id, &ctx).await?
        else {
            continue;
        };
        extra_libs.extend(
            effective_libs
                .into_iter()
                .filter(|id| extra_lib_seen.insert(*id)),
        );
        virtual_entities.extend(
            playable_ids
                .into_iter()
                .filter(|entity_id| entity_seen.insert(*entity_id)),
        );
    }
    Ok((extra_libs, virtual_entities))
}

async fn merge_physical_and_virtual_resume_scope(
    pool: &emby_db::PgPool,
    user_id: Uuid,
    access: &UserAccessContext,
    displayed_physical: Vec<i64>,
    extra_virtual_libs: Vec<i64>,
    virtual_playable_ids: Vec<i64>,
) -> AppResult<Option<(Vec<i64>, Vec<i64>)>> {
    let mut physical_query = ItemQuery {
        user_id: Some(user_id),
        is_resumable: Some(true),
        collapse_media_versions: true,
        skip_total_count: true,
        ..Default::default()
    };
    access.apply_to_item_query(&mut physical_query);
    physical_query.library_ids = Some(displayed_physical.clone());
    let physical_pairs =
        emby_db::repo::items::query_matching_targets(pool, &physical_query).await?;

    let mut lib_seen: HashSet<i64> = displayed_physical.iter().copied().collect();
    let mut combined_libs = displayed_physical;
    combined_libs.extend(
        extra_virtual_libs
            .into_iter()
            .filter(|id| lib_seen.insert(*id)),
    );

    let mut entity_seen: HashSet<i64> = virtual_playable_ids.iter().copied().collect();
    let mut combined_entities = virtual_playable_ids;
    combined_entities.extend(
        physical_pairs
            .into_iter()
            .map(|(entity_id, _)| entity_id)
            .filter(|id| entity_seen.insert(*id)),
    );
    Ok((!combined_entities.is_empty()).then_some((combined_libs, combined_entities)))
}

async fn home_resume_rows(
    state: &Browse,
    user_id: Uuid,
    access: &UserAccessContext,
    displayed_libs: &[LibraryView],
    q: &SectionItemsQuery,
    fields: emby_db::repo::items::MediaItemFields,
) -> AppResult<(Vec<emby_db::models::MediaItemRow>, i32)> {
    let pool = &state.db;
    let non_boxset_ids: Vec<i64> = displayed_libs
        .iter()
        .filter(|lib| !lib.is_boxsets())
        .map(|lib| lib.id)
        .collect();
    if non_boxset_ids.is_empty() {
        return Ok((Vec::new(), 0));
    }
    let kinds = emby_db::repo::libraries::kinds_by_ids(pool, &non_boxset_ids).await?;
    let mut displayed_physical = Vec::new();
    let mut displayed_virtual = Vec::new();
    for id in non_boxset_ids {
        match kinds.get(&id).map(String::as_str) {
            Some("physical") => displayed_physical.push(id),
            Some(_) => displayed_virtual.push(id),
            None => {}
        }
    }
    let (library_ids, scoped_entity_ids) = if displayed_virtual.is_empty() {
        if displayed_physical.is_empty() {
            return Ok((Vec::new(), 0));
        }
        (displayed_physical, None)
    } else {
        let (extra_virtual_libs, virtual_playable_ids) = collect_virtual_resume_scope(
            pool,
            user_id,
            access,
            &displayed_physical,
            &displayed_virtual,
            state.search_sort_flags().await.enable_pinyin_sort,
        )
        .await?;
        if extra_virtual_libs.is_empty() || virtual_playable_ids.is_empty() {
            if displayed_physical.is_empty() {
                return Ok((Vec::new(), 0));
            }
            (displayed_physical, None)
        } else if displayed_physical.is_empty() {
            (extra_virtual_libs, Some(virtual_playable_ids))
        } else {
            let Some((combined_libs, combined_entities)) = merge_physical_and_virtual_resume_scope(
                pool,
                user_id,
                access,
                displayed_physical,
                extra_virtual_libs,
                virtual_playable_ids,
            )
            .await?
            else {
                return Ok((Vec::new(), 0));
            };
            (combined_libs, Some(combined_entities))
        }
    };

    resume_item_page(
        pool,
        user_id,
        access,
        ResumePage {
            library_ids: &library_ids,
            parent_id: None,
            scoped_entity_ids: scoped_entity_ids.as_deref(),
            include_types: None,
            start: q.start_index.unwrap_or(0).max(0),
            limit: emby_catalog::feeds::resume_limit(q.limit.unwrap_or(16)),
            enable_total_record_count: q.enable_total_record_count,
            fields,
        },
    )
    .await
    .map_err(Into::into)
}

pub async fn get_section_items(
    state: Browse,
    auth: AuthenticatedUser,
    (user_id_str, section_id): (String, String),
    q: SectionItemsQuery,
) -> AppResult<Value> {
    let pool = &state.db;
    let user_id = parse_emby_path_user_id(&user_id_str)?;
    require_user_view_scope(&auth, user_id)?;

    let start = q.start_index.unwrap_or(0).max(0);
    let limit = q.limit.unwrap_or(16).max(0);
    let (mut libs, _visible_ids, access) =
        ordered_user_view_libraries(&state, user_id, false, false).await?;
    let page = |items, total| {
        paged_items_value(
            items,
            total,
            q.start_index,
            q.limit,
            q.enable_total_record_count,
        )
    };

    if section_id.eq_ignore_ascii_case(&home_section_id("userviews")) {
        let first = (start as usize).min(libs.len());
        let end = first.saturating_add(limit as usize).min(libs.len());
        let types = q.enable_image_types.as_deref();
        let primary = super::image_requested(q.enable_images, types, q.image_type_limit, "Primary");
        let selected = &mut libs[first..end];
        if primary {
            let ids = selected.iter().map(|lib| lib.id).collect::<Vec<_>>();
            let mut tags = library_primary_image_tags(pool, &ids).await?;
            for lib in selected.iter_mut() {
                lib.primary_tag = tags.remove(&lib.id);
            }
        }
        let mut items = selected
            .iter()
            .map(|lib| {
                library_view_item(
                    &state.server_id,
                    lib,
                    q.enable_user_data != Some(false),
                    primary,
                )
            })
            .collect::<Vec<_>>();
        crate::cover_generator::filter_library_tags(pool, user_id, &mut items).await?;
        apply_image_options_to_values(&mut items, q.enable_images, types, q.image_type_limit);
        return Ok(page(items, libs.len() as i32));
    }

    let options = ItemListOptions {
        projection: ItemProjection::Browse,
        fields: q.fields.as_deref(),
        enable_images: q.enable_images,
        enable_image_types: q.enable_image_types.as_deref(),
        image_type_limit: q.image_type_limit,
        enable_user_data: q.enable_user_data,
        include_tv_counts: false,
    };
    if section_id.eq_ignore_ascii_case(&home_section_id("resume")) {
        let (rows, total) = home_resume_rows(
            &state,
            user_id,
            &access,
            &libs,
            &q,
            options.media_fields(None),
        )
        .await?;
        let items = options
            .finalize_rows(&state, rows, user_id, &[], &access, None)
            .await?;
        return Ok(page(items, total));
    }

    if let Some(lib) = libs.iter().find(|lib| {
        section_id.eq_ignore_ascii_case(&home_section_id(&format!("latestmedia:{}", lib.id)))
    }) {
        if lib.is_boxsets() {
            return Ok(page(Vec::new(), 0));
        }
        // Only the requested latest-media section needs virtual rules or a list binding.
        let Some(lib) = emby_db::repo::libraries::get_by_id(pool, lib.id).await? else {
            return Ok(page(Vec::new(), 0));
        };
        let options = ItemListOptions {
            projection: ItemProjection::Latest,
            include_tv_counts: true,
            ..options
        };
        let virtual_config = lib.virtual_library_config()?;
        if let Some(vcfg) = &virtual_config
            && vcfg.mode == emby_core::virtual_library::VirtualLibraryMode::ExternalList
        {
            let filters = emby_catalog::charts::ExternalListEvalFilters {
                start_index: start,
                limit: Some(limit),
                ..Default::default()
            };
            let (items, total) = crate::browse::charts::evaluate_external_list_for_library(
                &state,
                lib.id,
                vcfg.external_list_id,
                &access,
                user_id,
                &filters,
                options,
            )
            .await?;
            return Ok(page(items, total));
        }
        let query = if let Some(vcfg) = virtual_config {
            let mut query = ItemQuery {
                enable_pinyin_sort: state.search_sort_flags().await.enable_pinyin_sort,
                user_id: Some(user_id),
                start_index: start,
                limit: Some(limit),
                skip_total_count: q.enable_total_record_count == Some(false),
                collapse_media_versions: true,
                ..Default::default()
            };
            access.apply_to_item_query(&mut query);
            emby_catalog::virtual_libraries::apply_virtual_library_to_item_query(
                pool,
                &lib,
                &vcfg,
                &access,
                Some(user_id),
                &mut query,
                false,
            )
            .await?;
            query
        } else {
            let item_types = latest_item_types(Some(&lib.r#type), false, &[], true);
            let sort_by = if item_types.iter().any(|item_type| item_type == "Series") {
                "DateLastContentAdded,DateCreated"
            } else {
                "DateCreated"
            };
            let mut query = ItemQuery {
                enable_pinyin_sort: state.search_sort_flags().await.enable_pinyin_sort,
                library_id: Some(lib.id),
                item_types: Some(item_types),
                sort_by: Some(sort_by.into()),
                sort_order: Some("Descending".into()),
                start_index: start,
                limit: Some(limit),
                skip_total_count: q.enable_total_record_count == Some(false),
                collapse_media_versions: true,
                ..Default::default()
            };
            access.apply_to_item_query(&mut query);
            query.library_ids = None;
            query
        };
        let mut query = query;
        query.fields = options.media_fields(Some(&query));
        let result = emby_db::repo::items::query_items(pool, &query).await?;
        let items = options
            .finalize_rows(&state, result.items, user_id, &[], &access, None)
            .await?;
        return Ok(page(items, result.total_count as i32));
    }

    Ok(empty_items_value())
}

pub async fn get_user_suggestions(
    state: Browse,
    auth: AuthenticatedUser,
    user_id_str: String,
    q: SuggestionsQuery,
) -> AppResult<Value> {
    let pool = &state.db;
    let user_id = parse_emby_path_user_id(&user_id_str)?;
    if !auth.is_admin && auth.user_id != user_id {
        return Err(AppError::Forbidden(
            "Cannot access another user's suggestions".into(),
        ));
    }

    let (include_types, exclude_types, force_empty) = item_type_filters(
        q.include_item_types.as_deref(),
        q.exclude_item_types.as_deref(),
        q.media_types.as_deref(),
    );
    let filters = q.filters.as_deref();
    let is_played = played_filter(q.is_played, filters);
    let is_favorite = favorite_filter(q.is_favorite, filters);
    let is_resumable = resumable_filter(None, filters);

    let (item_type, item_types, is_folder) = if include_types.is_empty() {
        (Some("Episode".into()), None, Some(false))
    } else if include_types.len() == 1 {
        (include_types.into_iter().next(), None, None)
    } else {
        (None, Some(include_types), None)
    };
    let limit = Some(normalize_http_items_limit(q.limit));
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let mut query = ItemQuery {
        enable_pinyin_sort: state.search_sort_flags().await.enable_pinyin_sort,
        force_empty,
        user_id: Some(user_id),
        item_type,
        item_types,
        exclude_item_types: (!exclude_types.is_empty()).then_some(exclude_types),
        sort_by: q.sort_by.clone().or_else(|| Some("DateCreated".into())),
        sort_order: q.sort_order.clone().or_else(|| Some("Descending".into())),
        start_index: q.start_index.unwrap_or(0).max(0),
        limit,
        is_folder,
        is_played,
        is_favorite,
        is_resumable,
        collapse_media_versions: true,
        skip_total_count: q.enable_total_record_count == Some(false),
        ..Default::default()
    };
    access.apply_to_item_query(&mut query);
    let options = ItemListOptions {
        projection: ItemProjection::Suggestions,
        fields: q.fields.as_deref(),
        enable_images: q.enable_images,
        enable_image_types: q.enable_image_types.as_deref(),
        image_type_limit: q.image_type_limit,
        enable_user_data: q.enable_user_data,
        include_tv_counts: false,
    };
    if let Some(pid) = q.parent_id.as_deref() {
        let parent = crate::browse::parent::ResolvedParent::new(Some(pid));
        if let Some((vlib, Some(vcfg))) =
            crate::browse::parent::apply_parent_or_library_filter_detailed(
                &state, &mut query, &parent, true,
            )
            .await?
        {
            if vcfg.mode == emby_core::virtual_library::VirtualLibraryMode::ExternalList {
                if force_empty {
                    return Ok(empty_items_value());
                }
                let (ext_include, ext_exclude, _) = item_type_filters(
                    q.include_item_types.as_deref(),
                    q.exclude_item_types.as_deref(),
                    q.media_types.as_deref(),
                );
                let ext_filters = emby_catalog::charts::ExternalListEvalFilters {
                    include_item_types: ext_include,
                    exclude_item_types: ext_exclude,
                    sort_by: q.sort_by.as_deref(),
                    sort_order: q.sort_order.as_deref(),
                    is_played,
                    is_favorite,
                    is_resumable,
                    local_only: true,
                    start_index: q.start_index.unwrap_or(0).max(0),
                    limit,
                    ..Default::default()
                };
                let (items, total) = crate::browse::charts::evaluate_external_list_for_library(
                    &state,
                    vlib.id,
                    vcfg.external_list_id,
                    &access,
                    user_id,
                    &ext_filters,
                    options,
                )
                .await?;
                return Ok(paged_items_value(
                    items,
                    total,
                    q.start_index,
                    limit,
                    q.enable_total_record_count,
                ));
            }
            if q.include_item_types.is_none() && q.media_types.is_none() {
                query.item_type = None;
                query.item_types = None;
                query.is_folder = None;
            }
            let has_explicit_client_sort =
                q.sort_by.as_deref().is_some_and(|s| !s.trim().is_empty());
            emby_catalog::virtual_libraries::apply_virtual_library_to_item_query(
                pool,
                vlib,
                vcfg,
                &access,
                Some(user_id),
                &mut query,
                has_explicit_client_sort,
            )
            .await?;
        }
    }
    query.fields = options.media_fields(Some(&query));
    let result = emby_db::repo::items::query_items(pool, &query).await?;
    let items = options
        .finalize_rows(&state, result.items, user_id, &[], &access, None)
        .await?;
    Ok(paged_items_value(
        items,
        result.total_count as i32,
        q.start_index,
        limit,
        q.enable_total_record_count,
    ))
}

#[cfg(test)]
mod tests {
    use super::{
        ViewOrder, complete_library_order, order_user_view_libraries, require_user_view_scope,
    };
    use crate::authentication::AuthenticatedUser;
    use crate::error::AppError;
    use emby_db::repo::libraries::LibraryView;
    use serde_json::json;
    use std::collections::HashSet;
    use uuid::Uuid;

    #[test]
    fn empty_legacy_order_keeps_all_authorized_libraries_visible() {
        assert_eq!(
            ViewOrder::read(&json!({"OrderedViews": []}))
                .unwrap()
                .visible,
            None
        );
    }

    #[test]
    fn explicit_empty_order_hides_all_libraries() {
        assert_eq!(
            ViewOrder::read(&json!({
                "LinlangLibraryDisplayConfigured": true,
                "OrderedViews": [],
            }))
            .unwrap()
            .visible,
            Some(vec![]),
        );
    }

    #[test]
    fn order_is_deduplicated_and_accepts_decimal_library_ids() {
        let order = ViewOrder::read(&json!({"OrderedViews": ["10", 11, 10]})).unwrap();
        assert_eq!(order.visible, Some(vec![10, 11]));
    }

    #[test]
    fn malformed_stored_order_fails_as_a_whole() {
        for config in [
            json!(null),
            json!({"LinlangLibraryDisplayConfigured": 1}),
            json!({"OrderedViews": [1,"broken"]}),
            json!({"LinlangLibraryDisplayOrder": null}),
        ] {
            assert!(ViewOrder::read(&config).is_err());
        }
    }

    #[test]
    fn hidden_library_keeps_its_position_in_complete_display_order() {
        let first = 10_i64;
        let hidden = 11_i64;
        let last = 12_i64;
        let available = vec![first, hidden, last];
        let configuration = json!({
            "LinlangLibraryDisplayOrder": [first.to_string(), hidden.to_string(), last.to_string()],
            "OrderedViews": [first.to_string(), last.to_string()],
        });

        assert_eq!(
            ViewOrder::read(&configuration)
                .unwrap()
                .complete(&available),
            vec![first, hidden, last]
        );
        assert_eq!(
            complete_library_order(&[first, last], &available),
            vec![first, last, hidden]
        );
    }

    #[test]
    fn legacy_visible_order_seeds_the_complete_display_order() {
        let first = 10_i64;
        let second = 11_i64;
        let hidden = 12_i64;
        let available = vec![first, second, hidden];

        assert_eq!(
            ViewOrder::read(&json!({ "OrderedViews": [second.to_string(), first.to_string()] }))
                .unwrap()
                .complete(&available),
            vec![second, first, hidden]
        );
        assert_eq!(
            ViewOrder::read(&json!({ "OrderedViews": [second, first] }))
                .unwrap()
                .complete(&available),
            vec![second, first, hidden]
        );
    }

    #[test]
    fn ordinary_user_can_only_manage_own_display_preferences() {
        let own_id = Uuid::new_v4();
        let auth = AuthenticatedUser {
            user_id: own_id,
            user_name: None,
            is_admin: false,
            is_api_key: false,
            device_id: String::new(),
            client_name: None,
            token: String::new(),
            session_id: String::new(),
        };
        assert!(require_user_view_scope(&auth, own_id).is_ok());
        assert!(matches!(
            require_user_view_scope(&auth, Uuid::new_v4()),
            Err(AppError::Forbidden(_))
        ));
    }

    #[test]
    fn include_hidden_returns_all_authorized_libraries_in_complete_display_order() {
        let make_lib = |id: i64, name: &str| LibraryView {
            id,
            name: name.into(),
            collection_type: "movies".into(),
            is_system_boxsets: false,
            created_at: chrono::Utc::now(),
            primary_tag: None,
        };
        let libraries = vec![
            make_lib(10, "Alpha"),
            make_lib(11, "Hidden"),
            make_lib(12, "Omega"),
            make_lib(99, "Forbidden"),
        ];
        let allowed: HashSet<i64> = [10, 11, 12].into_iter().collect();
        let configuration = json!({
            "LinlangLibraryDisplayConfigured": true,
            "LinlangLibraryDisplayOrder": ["12", "11", "10"],
            "OrderedViews": ["12", "10"],
        });

        let configuration = ViewOrder::read(&configuration).unwrap();
        let (_, visible_only) =
            order_user_view_libraries(libraries.clone(), &allowed, &configuration, false);
        assert_eq!(visible_only, vec![12, 10]);

        let (with_hidden, shown) =
            order_user_view_libraries(libraries.clone(), &allowed, &configuration, true);
        assert_eq!(shown, visible_only);
        let ids = |rows: &[LibraryView]| rows.iter().map(|lib| lib.id).collect::<Vec<_>>();
        assert_eq!(ids(&with_hidden), vec![12, 11, 10]);

        let legacy = ViewOrder::read(&json!({
            "LinlangLibraryDisplayOrder": ["12", "11", "10"],
            "OrderedViews": [],
        }))
        .unwrap();
        let (editor, shown) = order_user_view_libraries(libraries.clone(), &allowed, &legacy, true);
        let (views, _) = order_user_view_libraries(libraries, &allowed, &legacy, false);
        assert_eq!(ids(&editor), vec![12, 11, 10]);
        assert_eq!(shown, vec![10, 11, 12]);
        assert_eq!(shown, ids(&views));
    }

    #[test]
    fn newly_created_system_boxsets_library_shows_by_default_until_explicitly_hidden() {
        let movies = LibraryView {
            id: 10,
            name: "电影".into(),
            collection_type: "movies".into(),
            is_system_boxsets: false,
            created_at: chrono::Utc::now(),
            primary_tag: None,
        };
        let boxsets = LibraryView {
            id: 99,
            name: "合集".into(),
            collection_type: "boxsets".into(),
            is_system_boxsets: true,
            created_at: chrono::Utc::now(),
            primary_tag: None,
        };
        let allowed: HashSet<i64> = [10, 99].into_iter().collect();

        // User saved display preferences before system boxsets existed -> boxsets appears.
        let before_boxsets_cfg = json!({
            "LinlangLibraryDisplayConfigured": true,
            "LinlangLibraryDisplayOrder": ["10"],
            "OrderedViews": ["10"],
        });
        let (_, shown) = order_user_view_libraries(
            vec![movies.clone(), boxsets.clone()],
            &allowed,
            &ViewOrder::read(&before_boxsets_cfg).unwrap(),
            false,
        );
        assert_eq!(shown, vec![10, 99]);

        // User explicitly unchecked boxsets -> recorded in DisplayOrder, omitted from OrderedViews.
        let explicitly_hidden_cfg = json!({
            "LinlangLibraryDisplayConfigured": true,
            "LinlangLibraryDisplayOrder": ["10", "99"],
            "OrderedViews": ["10"],
        });
        let (_, hidden) = order_user_view_libraries(
            vec![movies, boxsets],
            &allowed,
            &ViewOrder::read(&explicitly_hidden_cfg).unwrap(),
            false,
        );
        assert_eq!(hidden, vec![10]);
    }

    #[test]
    fn suggestions_limit_converges_omitted_and_oversized_requests_to_http_ceiling() {
        use super::{SuggestionsQuery, normalize_http_items_limit, paged_items_value};
        use crate::browse::params::MAX_HTTP_ITEMS_LIMIT;

        for (raw, expected) in [
            ("", MAX_HTTP_ITEMS_LIMIT),
            ("Limit=", MAX_HTTP_ITEMS_LIMIT),
            ("Limit=999999", MAX_HTTP_ITEMS_LIMIT),
            ("Limit=25", 25),
            ("Limit=0", 0),
            ("Limit=-5", 0),
        ] {
            let query: SuggestionsQuery = serde_urlencoded::from_str(raw).unwrap();
            let normalized = normalize_http_items_limit(query.limit);
            assert_eq!(normalized, expected, "raw={raw}");
            let envelope = paged_items_value(Vec::new(), 42, Some(10), Some(normalized), None);
            assert_eq!(
                envelope["TotalRecordCount"],
                if expected == 0 { 42 } else { 0 },
                "raw={raw}"
            );
        }
    }
}
