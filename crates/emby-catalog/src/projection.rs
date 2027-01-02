//! Emby response field projection and image-limit shaping.

use crate::item_dto::{ProjectedDtoMask, is_video_like, row_to_dto_with_mask};
use emby_db::repo::items::{ItemQuery, MediaItemFields};
use emby_dto::base_item::BaseItemDto;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};

use super::user_data::default_user_data_json;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ItemProjection {
    Browse,
    GlobalBrowse,
    Search,
    ShowBrowse,
    Latest,
    Suggestions,
    Detail,
    Ancestor,
    Person,
    PersonByDate,
}

impl ItemProjection {
    pub fn includes_images(self, enable_images: Option<bool>) -> bool {
        self == Self::Detail || enable_images != Some(false)
    }
}

pub fn project_items_with_image_options(
    items: Vec<BaseItemDto>,
    projection: ItemProjection,
    fields: Option<&str>,
    enable_images: Option<bool>,
    enable_image_types: Option<&str>,
    image_type_limit: Option<i32>,
) -> Vec<Value> {
    items
        .into_iter()
        .map(item_projector(
            projection,
            fields,
            enable_images,
            enable_image_types,
            image_type_limit,
        ))
        .collect()
}

pub fn project_item_dto(
    item: BaseItemDto,
    projection: ItemProjection,
    fields: Option<&str>,
    enable_images: Option<bool>,
) -> Value {
    project_item_dto_with_image_options(item, projection, fields, enable_images, None, None)
}

pub fn project_item_dto_with_image_options(
    item: BaseItemDto,
    projection: ItemProjection,
    fields: Option<&str>,
    enable_images: Option<bool>,
    enable_image_types: Option<&str>,
    image_type_limit: Option<i32>,
) -> Value {
    let mut project = item_projector(
        projection,
        fields,
        enable_images,
        enable_image_types,
        image_type_limit,
    );
    project(item)
}

fn insert_str_if_allowed(
    object: &mut Map<String, Value>,
    allowed: &HashSet<&'static str>,
    key: &'static str,
    val: Option<String>,
) {
    if allowed.contains(key)
        && let Some(v) = val
    {
        object.insert(key.into(), Value::String(v));
    }
}

fn project_person_list_dto_fast(
    dto: BaseItemDto,
    allowed: &HashSet<&'static str>,
) -> Map<String, Value> {
    let mut object = Map::with_capacity(allowed.len());
    insert_str_if_allowed(&mut object, allowed, "Name", dto.name);
    insert_str_if_allowed(&mut object, allowed, "ServerId", dto.server_id);
    insert_str_if_allowed(&mut object, allowed, "Id", dto.id);
    insert_str_if_allowed(&mut object, allowed, "Type", dto.item_type);
    insert_str_if_allowed(&mut object, allowed, "DateCreated", dto.date_created);
    insert_str_if_allowed(
        &mut object,
        allowed,
        "PrimaryImageTag",
        dto.primary_image_tag,
    );
    insert_str_if_allowed(
        &mut object,
        allowed,
        "PrimaryImageItemId",
        dto.primary_image_item_id,
    );
    if allowed.contains("PrimaryImageAspectRatio")
        && let Some(aspect) = dto.primary_image_aspect_ratio
    {
        object.insert("PrimaryImageAspectRatio".into(), json!(aspect));
    }
    if allowed.contains("ImageTags") {
        let tags = dto
            .image_tags
            .into_iter()
            .map(|(k, v)| (k, Value::String(v)))
            .collect();
        object.insert("ImageTags".into(), Value::Object(tags));
    }
    if allowed.contains("BackdropImageTags") {
        let tags = dto
            .backdrop_image_tags
            .into_iter()
            .map(Value::String)
            .collect();
        object.insert("BackdropImageTags".into(), Value::Array(tags));
    }
    if allowed.contains("ProviderIds")
        && let Some(pids) = dto.provider_ids
    {
        let map = pids
            .into_iter()
            .map(|(k, v)| (k, Value::String(v)))
            .collect();
        object.insert("ProviderIds".into(), Value::Object(map));
    }
    if allowed.contains("ExternalUrls") {
        object.insert(
            "ExternalUrls".into(),
            serde_json::to_value(dto.external_urls).unwrap_or_else(|_| json!([])),
        );
    }
    if allowed.contains("UserData")
        && let Some(ud) = dto.user_data
    {
        object.insert("UserData".into(), ud);
    }
    object
}

pub(crate) fn finalize_projected_object(
    object: &mut Map<String, Value>,
    allowed: &HashSet<&'static str>,
    projection: ItemProjection,
    item_type: &str,
    include_images: bool,
    requested_image_types: Option<&HashSet<String>>,
    image_type_limit: Option<i32>,
) {
    ensure_projected_defaults(object, allowed, item_type);
    apply_projection_overrides(object, projection, item_type);
    if include_images && projection != ItemProjection::Detail {
        apply_image_type_options_parsed(object, requested_image_types, image_type_limit);
    }
}

pub(crate) fn parse_requested_image_types_opt(
    enable_image_types: Option<&str>,
) -> Option<HashSet<String>> {
    parse_requested_image_types(enable_image_types)
}

pub(crate) fn allowed_keys_for_projection(
    projection: ItemProjection,
    fields: &HashSet<String>,
    item_type: &str,
    include_user_data: bool,
    include_images: bool,
) -> HashSet<&'static str> {
    let mut keys = keys_for_item(projection, fields, item_type, include_user_data);
    if !include_images {
        remove_image_keys(&mut keys);
    }
    keys
}

/// Prepare the field set and image options once for the whole page.
pub fn item_projector(
    projection: ItemProjection,
    fields: Option<&str>,
    enable_images: Option<bool>,
    enable_image_types: Option<&str>,
    image_type_limit: Option<i32>,
) -> impl FnMut(BaseItemDto) -> Value + use<> {
    let fields = requested_fields(fields);
    let requested_image_types = parse_requested_image_types(enable_image_types);
    let include_images = projection.includes_images(enable_images);
    let is_person_list = matches!(
        projection,
        ItemProjection::Person | ItemProjection::PersonByDate
    );
    let mut allowed_cache = HashMap::new();
    move |dto| {
        if is_person_list && dto.item_type.as_deref() == Some("Person") {
            let include_user_data = dto.user_data.as_ref().is_some_and(|v| !v.is_null());
            let cache_key = (String::from("Person"), include_user_data);
            let allowed = allowed_cache.entry(cache_key).or_insert_with(|| {
                allowed_keys_for_projection(
                    projection,
                    &fields,
                    "Person",
                    include_user_data,
                    include_images,
                )
            });
            let mut object = project_person_list_dto_fast(dto, allowed);
            finalize_projected_object(
                &mut object,
                allowed,
                projection,
                "Person",
                include_images,
                requested_image_types.as_ref(),
                image_type_limit,
            );
            return Value::Object(object);
        }

        let item = serde_json::to_value(dto).unwrap_or_default();
        let mut object = match item {
            Value::Object(object) => object,
            _ => Map::new(),
        };
        let item_type = object
            .get("Type")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        // List UserData is supplied by user-scoped enrichment. Fields must not
        // manufacture an unplayed state when that step was disabled.
        let include_user_data = object.get("UserData").is_some_and(|value| !value.is_null());
        let cache_key = (item_type.clone(), include_user_data);
        let allowed = allowed_cache.entry(cache_key).or_insert_with(|| {
            allowed_keys_for_projection(
                projection,
                &fields,
                &item_type,
                include_user_data,
                include_images,
            )
        });
        object.retain(|key, _| allowed.contains(key.as_str()));
        finalize_projected_object(
            &mut object,
            allowed,
            projection,
            &item_type,
            include_images,
            requested_image_types.as_ref(),
            image_type_limit,
        );
        Value::Object(object)
    }
}

pub fn apply_image_options_to_values(
    items: &mut [Value],
    enable_images: Option<bool>,
    enable_image_types: Option<&str>,
    image_type_limit: Option<i32>,
) {
    if enable_images == Some(false) {
        for item in items {
            if let Value::Object(object) = item {
                object.retain(|key, _| !is_image_key(key));
            }
        }
        return;
    }

    let requested_types = parse_requested_image_types(enable_image_types);
    for item in items {
        if let Value::Object(object) = item {
            apply_image_type_options_parsed(object, requested_types.as_ref(), image_type_limit);
        }
    }
}

fn parse_requested_image_types(enable_image_types: Option<&str>) -> Option<HashSet<String>> {
    enable_image_types.map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(|name| name.to_ascii_lowercase())
            .collect::<HashSet<_>>()
    })
}

fn apply_image_type_options_parsed(
    object: &mut Map<String, Value>,
    requested_types: Option<&HashSet<String>>,
    image_type_limit: Option<i32>,
) {
    if requested_types.is_none() && image_type_limit.is_none() {
        return;
    }
    let limit = image_type_limit.unwrap_or(i32::MAX);
    let allowed =
        |kind: &str| limit > 0 && requested_types.is_none_or(|types| types.contains(kind));
    if let Some(tags) = object.get_mut("ImageTags").and_then(Value::as_object_mut) {
        if limit <= 0 {
            tags.clear();
        } else if let Some(types) = requested_types {
            tags.retain(|name, _| types.contains(&name.to_ascii_lowercase()));
        }
    }
    if !allowed("primary") {
        for key in [
            "PrimaryImageTag",
            "PrimaryImageItemId",
            "ParentPrimaryImageTag",
            "ParentPrimaryImageItemId",
            "SeriesPrimaryImageTag",
        ] {
            object.remove(key);
        }
    }
    if !allowed("logo") {
        object.remove("ParentLogoImageTag");
        object.remove("ParentLogoItemId");
    }
    if !allowed("thumb") {
        object.remove("ParentThumbImageTag");
        object.remove("ParentThumbItemId");
    }
    if allowed("backdrop") {
        truncate_image_array(object, "BackdropImageTags", limit as usize);
        truncate_image_array(object, "ParentBackdropImageTags", limit as usize);
    } else {
        clear_image_array(object, "BackdropImageTags");
        clear_image_array(object, "ParentBackdropImageTags");
        object.remove("ParentBackdropItemId");
    }
}

fn clear_image_array(object: &mut Map<String, Value>, key: &str) {
    if object.contains_key(key) {
        object.insert(key.into(), json!([]));
    }
}

fn truncate_image_array(object: &mut Map<String, Value>, key: &str, limit: usize) {
    let Some(values) = object.get_mut(key).and_then(Value::as_array_mut) else {
        return;
    };
    values.truncate(limit);
}

const BASE_KEYS: &[&str] = &[
    "Name",
    "ServerId",
    "Id",
    "Type",
    "IsFolder",
    "ImageTags",
    "BackdropImageTags",
];

const SEASON_KEYS: &[&str] = &[
    "IndexNumber",
    "ParentBackdropImageTags",
    "ParentBackdropItemId",
    "ParentLogoImageTag",
    "ParentLogoItemId",
    "SeriesId",
    "SeriesName",
    "SeriesPrimaryImageTag",
    "ParentThumbImageTag",
    "ParentThumbItemId",
];

const EPISODE_EXTRA_KEYS: &[&str] = &[
    "MediaType",
    "IndexNumberEnd",
    "ParentIndexNumber",
    "SeasonId",
    "SeasonName",
];

const ANCESTOR_KEYS: &[&str] = &[
    "Name",
    "ServerId",
    "Id",
    "Etag",
    "DateCreated",
    "DateModified",
    "CanDelete",
    "CanDownload",
    "FileName",
    "SortName",
    "ForcedSortName",
    "PremiereDate",
    "EndDate",
    "ExternalUrls",
    "Path",
    "Overview",
    "Taglines",
    "ProductionYear",
    "IndexNumber",
    "ParentId",
    "Type",
    "ProviderIds",
    "IsFolder",
    "RemoteTrailers",
    "Tags",
    "DisplayPreferencesId",
    "PresentationUniqueKey",
    "PrimaryImageAspectRatio",
    "ImageTags",
    "BackdropImageTags",
    "ParentBackdropItemId",
    "ParentBackdropImageTags",
    "ParentLogoItemId",
    "ParentLogoImageTag",
    "ParentThumbItemId",
    "ParentThumbImageTag",
    "LockedFields",
    "LockData",
    "SeriesId",
    "SeriesName",
    "SeriesPrimaryImageTag",
];

const DETAIL_EXTRA_KEYS: &[&str] = &[
    "OriginalTitle",
    "Container",
    "MimeType",
    "Size",
    "Bitrate",
    "VideoCodec",
    "AudioCodec",
    "AverageFrameRate",
    "RealFrameRate",
    "CommunityRating",
    "CriticRating",
    "OfficialRating",
    "ProductionLocations",
    "RunTimeTicks",
    "IndexNumberEnd",
    "ParentIndexNumber",
    "People",
    "Studios",
    "GenreItems",
    "TagItems",
    "UserData",
    "ChildCount",
    "RecursiveItemCount",
    "Status",
    "LocalTrailerCount",
    "AirDays",
    "AirTime",
    "DisplayOrder",
    "SeasonName",
    "MediaStreams",
    "PartCount",
    "MediaSources",
    "Chapters",
    "MediaType",
    "Width",
    "Height",
    "SeasonId",
    "SupportsSync",
    "Genres",
];

pub fn projection_keys(
    projection: ItemProjection,
    fields: Option<&str>,
    item_type: &str,
    include_user_data: bool,
) -> HashSet<&'static str> {
    keys_for_item(
        projection,
        &requested_fields(fields),
        item_type,
        include_user_data,
    )
}

fn keys_for_item(
    projection: ItemProjection,
    requested: &HashSet<String>,
    item_type: &str,
    include_user_data: bool,
) -> HashSet<&'static str> {
    let mut keys = HashSet::new();

    if matches!(projection, ItemProjection::Detail) && item_type == "Person" {
        add_keys(
            &mut keys,
            &[
                "Name",
                "ServerId",
                "Id",
                "Etag",
                "DateCreated",
                "DateModified",
                "CanDelete",
                "CanDownload",
                "SortName",
                "ForcedSortName",
                "Overview",
                "PremiereDate",
                "ProductionLocations",
                "ProductionYear",
                "ExternalUrls",
                "Taglines",
                "Type",
                "TagItems",
                "UserData",
                "DisplayPreferencesId",
                "PresentationUniqueKey",
                "PrimaryImageAspectRatio",
                "ImageTags",
                "BackdropImageTags",
                "LockedFields",
                "LockData",
                "RemoteTrailers",
                "ProviderIds",
            ],
        );
        return keys;
    }

    match projection {
        ItemProjection::Browse
        | ItemProjection::GlobalBrowse
        | ItemProjection::Search
        | ItemProjection::ShowBrowse
        | ItemProjection::Latest => {
            add_keys(&mut keys, BASE_KEYS);
            add_requested_field_keys(&mut keys, requested);
            add_browse_type_keys(
                &mut keys,
                item_type,
                include_user_data,
                matches!(projection, ItemProjection::ShowBrowse),
            );
            match (projection, item_type) {
                (ItemProjection::Browse | ItemProjection::GlobalBrowse, "Episode")
                | (ItemProjection::GlobalBrowse, "Series") => {
                    keys.remove("RunTimeTicks");
                }
                (ItemProjection::Search, "Series") => {
                    add_keys(&mut keys, &["ProviderIds", "RunTimeTicks"]);
                }
                (ItemProjection::Latest, "Series") => {
                    add_keys(&mut keys, &["EndDate", "RunTimeTicks", "Status"]);
                }
                _ => {}
            }
        }
        ItemProjection::Suggestions => {
            add_keys(&mut keys, BASE_KEYS);
            add_keys(&mut keys, SEASON_KEYS);
            add_keys(&mut keys, EPISODE_EXTRA_KEYS);
            keys.insert("PremiereDate");
            add_requested_field_keys(&mut keys, requested);
            if include_user_data {
                keys.insert("UserData");
            }
        }
        ItemProjection::Detail => {
            add_keys(&mut keys, ANCESTOR_KEYS);
            add_keys(&mut keys, DETAIL_EXTRA_KEYS);
            add_requested_field_keys(&mut keys, requested);
        }
        ItemProjection::Ancestor => add_keys(&mut keys, ANCESTOR_KEYS),
        ItemProjection::Person | ItemProjection::PersonByDate => {
            add_keys(&mut keys, BASE_KEYS);
            keys.remove("IsFolder");
            if requested.contains("providerids") {
                keys.insert("ProviderIds");
            }
            if requested.contains("externalurls") {
                keys.insert("ExternalUrls");
            }
            if requested.contains("datecreated") {
                keys.insert("DateCreated");
            }
            if projection == ItemProjection::Person && requested.contains("primaryimageaspectratio")
            {
                keys.insert("PrimaryImageAspectRatio");
            }
        }
    }
    normalize_projection_keys(&mut keys, item_type);
    keys
}

fn add_browse_type_keys(
    keys: &mut HashSet<&'static str>,
    item_type: &str,
    include_user_data: bool,
    include_episode_premiere_date: bool,
) {
    if include_user_data {
        keys.insert("UserData");
    }
    match item_type {
        "Movie" | "Video" | "Trailer" => {
            // The list projection carries only playback essentials by
            // default. Emby returns parent/provider/presentation identity
            // fields only when the caller explicitly includes them in
            // `Fields`.
            add_keys(keys, &["MediaType", "RunTimeTicks"]);
        }
        "Episode" => {
            add_keys(keys, SEASON_KEYS);
            add_keys(keys, EPISODE_EXTRA_KEYS);
            if include_episode_premiere_date {
                add_keys(keys, &["PremiereDate", "RunTimeTicks"]);
            }
            keys.remove("PrimaryImageAspectRatio");
        }
        "Season" => add_keys(keys, SEASON_KEYS),
        "Series" => {
            keys.insert("AirDays");
        }
        _ => {}
    }
}

pub fn requested_fields(fields: Option<&str>) -> HashSet<String> {
    fields
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|field| !field.is_empty())
        .map(|field| field.to_ascii_lowercase())
        .collect()
}

fn add_requested_field_keys(keys: &mut HashSet<&'static str>, requested: &HashSet<String>) {
    for field in requested {
        add_keys(keys, requested_field_keys(field));
    }
}

fn requested_field_keys(field: &str) -> &'static [&'static str] {
    match field {
        "mediasources" => &[
            "MediaSources",
            "Size",
            "Container",
            "RunTimeTicks",
            "Bitrate",
        ],
        "mediastreams" => &[
            "MediaStreams",
            "MediaSources",
            "Size",
            "Container",
            "RunTimeTicks",
            "Bitrate",
        ],
        "path" => &["Path"],
        "basicsyncinfo" => &["SupportsSync"],
        "chapters" => &["Chapters"],
        "overview" => &["Overview"],
        "primaryimageaspectratio" => &["PrimaryImageAspectRatio"],
        "genres" => &["Genres", "GenreItems"],
        "people" => &["People"],
        "providerids" => &["ProviderIds"],
        "datecreated" => &["DateCreated"],
        "datemodified" => &["DateModified"],
        "etag" => &["Etag"],
        "originaltitle" => &["OriginalTitle"],
        "guid" => &["Guid"],
        "videocodec" => &["VideoCodec"],
        "audiocodec" => &["AudioCodec"],
        "averageframerate" => &["AverageFrameRate"],
        "realframerate" => &["RealFrameRate"],
        "displayorder" => &["DisplayOrder"],
        "airdays" => &["AirDays"],
        "airtime" => &["AirTime"],
        "filename" => &["FileName"],
        "sortname" => &["SortName"],
        "forcedsortname" => &["ForcedSortName"],
        "productionyear" => &["ProductionYear"],
        "productionlocations" => &["ProductionLocations"],
        "enddate" => &["EndDate"],
        "status" => &["Status"],
        "officialrating" => &["OfficialRating"],
        "candelete" => &["CanDelete"],
        "linlangisprivatecollection" => &["LinlangIsPrivateCollection"],
        "candownload" => &["CanDownload"],
        "communityrating" => &["CommunityRating"],
        "criticrating" => &["CriticRating"],
        "recursiveitemcount" => &["RecursiveItemCount"],
        "childcount" => &["ChildCount"],
        "externalurls" => &["ExternalUrls"],
        "taglines" | "tagline" => &["Taglines"],
        "tags" => &["Tags", "TagItems"],
        "studios" => &["Studios"],
        "genreitems" => &["GenreItems"],
        "tagitems" => &["TagItems"],
        "parentid" => &["ParentId"],
        "indexnumber" => &["IndexNumber"],
        "parentindexnumber" => &["ParentIndexNumber"],
        "seriesid" => &["SeriesId"],
        "seriesname" => &["SeriesName"],
        "seasonid" => &["SeasonId"],
        "seasonname" => &["SeasonName"],
        "seriesprimaryimagetag" => &["SeriesPrimaryImageTag"],
        "parentbackdropitemid" => &["ParentBackdropItemId"],
        "parentbackdropimagetags" => &["ParentBackdropImageTags"],
        "premieredate" => &["PremiereDate"],
        "runtime" | "runtimeticks" => &["RunTimeTicks"],
        "width" => &["Width"],
        "height" => &["Height"],
        "container" => &["Container"],
        "size" => &[],
        "bitrate" => &["Bitrate"],
        "partcount" => &["PartCount"],
        "localtrailercount" => &["LocalTrailerCount"],
        "remotetrailers" => &["RemoteTrailers"],
        "displaypreferencesid" => &["DisplayPreferencesId"],
        "presentationuniquekey" => &["PresentationUniqueKey"],
        "lockedfields" => &["LockedFields"],
        "lockdata" => &["LockData"],
        "supportssync" => &["SupportsSync"],
        _ => &[],
    }
}

fn add_keys(keys: &mut HashSet<&'static str>, names: &[&'static str]) {
    keys.extend(names.iter().copied());
}

fn normalize_projection_keys(keys: &mut HashSet<&'static str>, item_type: &str) {
    if item_type != "Series" {
        keys.remove("AirDays");
        keys.remove("AirTime");
        keys.remove("Status");
        keys.remove("DisplayOrder");
    }
    if !matches!(item_type, "Series" | "Person") {
        keys.remove("EndDate");
    }
    if item_type == "Series" {
        keys.remove("ParentBackdropImageTags");
        keys.remove("ParentBackdropItemId");
        keys.remove("ParentLogoImageTag");
        keys.remove("ParentLogoItemId");
        keys.remove("ParentThumbImageTag");
        keys.remove("ParentThumbItemId");
        keys.remove("SeriesPrimaryImageTag");
    }
    if !matches!(item_type, "Series" | "Season" | "BoxSet" | "Playlist") {
        keys.remove("RecursiveItemCount");
        keys.remove("ChildCount");
    }
    if matches!(item_type, "Series" | "Season") {
        keys.remove("Chapters");
        keys.remove("MediaSources");
        keys.remove("MediaStreams");
        keys.remove("Size");
    }
    if item_type == "Season" && keys.contains("RecursiveItemCount") {
        keys.insert("ChildCount");
    }
}

fn is_image_key(key: &str) -> bool {
    matches!(
        key,
        "ImageTags"
            | "BackdropImageTags"
            | "PrimaryImageAspectRatio"
            | "PrimaryImageTag"
            | "PrimaryImageItemId"
            | "ParentPrimaryImageTag"
            | "ParentPrimaryImageItemId"
            | "ParentBackdropImageTags"
            | "ParentBackdropItemId"
            | "ParentLogoImageTag"
            | "ParentLogoItemId"
            | "ParentThumbImageTag"
            | "ParentThumbItemId"
            | "SeriesPrimaryImageTag"
    )
}

fn remove_image_keys(keys: &mut HashSet<&'static str>) {
    keys.retain(|key| !is_image_key(key));
}

fn ensure_projected_defaults(
    object: &mut Map<String, Value>,
    allowed: &HashSet<&'static str>,
    item_type: &str,
) {
    for key in allowed {
        if object.contains_key(*key) {
            continue;
        }
        let value = match *key {
            "ImageTags" => json!({}),
            "BackdropImageTags" | "AirDays" | "ExternalUrls" | "RemoteTrailers" | "Taglines"
            | "Chapters" | "People" | "Genres" | "GenreItems" | "Studios" | "TagItems"
            | "MediaSources" | "MediaStreams" | "LockedFields" => json!([]),
            "UserData" => default_user_data_json(),
            "IsFolder" => json!(item_type == "Series" || item_type == "Season"),
            "LockData" => json!(false),
            "LocalTrailerCount" => json!(0),
            "FileName" => object
                .get("Name")
                .cloned()
                .unwrap_or_else(|| Value::String(String::new())),
            "Path" => Value::String(String::new()),
            "PrimaryImageAspectRatio" => {
                json!(if item_type == "Episode" {
                    16.0 / 9.0
                } else {
                    2.0 / 3.0
                })
            }
            "ProviderIds" => json!({}),
            "RecursiveItemCount" | "ChildCount" => json!(0),
            // Emby preserves this field as JSON null for stream-backed items
            // whose remote source has no known byte length.
            "Size" => Value::Null,
            "MediaType" if is_video_like(item_type) => json!("Video"),
            _ => continue,
        };
        object.insert((*key).to_string(), value);
    }
}

fn apply_projection_overrides(
    object: &mut Map<String, Value>,
    projection: ItemProjection,
    item_type: &str,
) {
    if matches!(projection, ItemProjection::Ancestor)
        && matches!(item_type, "Season" | "Series")
        && !object.contains_key("CanDelete")
    {
        object.insert("CanDelete".into(), Value::Bool(false));
    }
}

/// Select the union needed by the requested Emby projection. Filters and
/// ordering can still use other columns without returning them to the app.
pub fn media_fields_for(
    projection: ItemProjection,
    fields: Option<&str>,
    enable_images: Option<bool>,
    query: Option<&ItemQuery>,
) -> MediaItemFields {
    media_fields_for_list(projection, fields, enable_images, true, query)
}

pub fn media_fields_for_list(
    projection: ItemProjection,
    fields: Option<&str>,
    enable_images: Option<bool>,
    include_tags: bool,
    query: Option<&ItemQuery>,
) -> MediaItemFields {
    let fields = requested_fields(fields);
    let keys: HashSet<_> = crate::taxonomy::VIDEO_ITEM_TYPES
        .iter()
        .filter(|kind| query.is_none_or(|q| q.can_include_type(kind)))
        .flat_map(|kind| media_payload_keys(projection, &fields, kind))
        .collect();
    let images = projection.includes_images(enable_images);
    MediaItemFields {
        images: images && include_tags,
        primary_image_only: images && !include_tags && keys.contains("PrimaryImageAspectRatio"),
        ..payload_fields(&keys)
    }
}

fn media_payload_keys(
    projection: ItemProjection,
    fields: &HashSet<String>,
    kind: &str,
) -> HashSet<&'static str> {
    let mut keys = keys_for_item(projection, fields, kind, false);
    // Season credits contribute to the series cast. On the season itself,
    // Fields=People requests an empty array and needs no credit aggregation.
    if kind == "Season" {
        keys.remove("People");
    }
    keys
}

// SQL selects the union for the page. Before decoding a row, use the very
// same dependencies for its concrete type, including derived scalar fields.
fn payload_fields(keys: &HashSet<&'static str>) -> MediaItemFields {
    // Sources can embed streams. Frame rate alone comes directly from the
    // version's video stream and does not require decoding the source list.
    let sources = ["MediaSources", "Bitrate", "MimeType"]
        .iter()
        .any(|key| keys.contains(key));
    MediaItemFields {
        overview: keys.contains("Overview"),
        provider_ids: keys.contains("ProviderIds"),
        people: keys.contains("People"),
        genres: keys.contains("Genres") || keys.contains("GenreItems"),
        studios: keys.contains("Studios"),
        tags: keys.contains("Tags") || keys.contains("TagItems"),
        chapters: keys.contains("Chapters"),
        external_urls: keys.contains("ExternalUrls"),
        remote_trailers: keys.contains("RemoteTrailers"),
        locked_fields: keys.contains("LockedFields"),
        media_sources: sources,
        media_streams: sources || keys.contains("MediaStreams") || keys.contains("RealFrameRate"),
        ..MediaItemFields::BASIC
    }
}

/// Browse and search list DTOs intentionally expose only their representative
/// version. Emby sends the complete version set from detail and PlaybackInfo,
/// not from an Items collection response.
pub fn rows_to_list_dtos_with_server_id(
    rows: Vec<emby_db::models::MediaItemRow>,
    server_id: Option<&str>,
    projection: ItemProjection,
    fields: Option<&str>,
) -> Vec<BaseItemDto> {
    let fields = requested_fields(fields);
    let mut specs: HashMap<String, (MediaItemFields, ProjectedDtoMask)> = HashMap::new();
    rows.into_iter()
        .map(|row| {
            let (payload, mask) = if let Some(&cached) = specs.get(&row.r#type) {
                cached
            } else {
                let keys = media_payload_keys(projection, &fields, &row.r#type);
                let spec = (
                    payload_fields(&keys),
                    ProjectedDtoMask::from_allowed_keys(&keys),
                );
                specs.insert(row.r#type.clone(), spec);
                spec
            };
            row_to_list_dto(row, server_id, payload, mask)
        })
        .collect()
}

/// A mixed page can carry columns needed by other types, and some lists
/// reuse a full row. Avoid decoding unrelated JSON or synthesizing unused
/// `MediaSourceInfo` / hash / date fields in either case.
fn row_to_list_dto(
    mut row: emby_db::models::MediaItemRow,
    server_id: Option<&str>,
    payload: MediaItemFields,
    mask: ProjectedDtoMask,
) -> BaseItemDto {
    if !payload.provider_ids {
        row.provider_ids = Value::Object(Map::new());
    }
    for (selected, column) in [
        (payload.people, &mut row.people),
        (payload.chapters, &mut row.chapters),
        (payload.genres, &mut row.genres),
        (payload.studios, &mut row.studios),
        (payload.tags, &mut row.tags),
        (payload.external_urls, &mut row.external_urls),
        (payload.remote_trailers, &mut row.remote_trailers),
        (payload.locked_fields, &mut row.locked_fields),
        (payload.media_sources, &mut row.media_sources),
        (payload.media_streams, &mut row.media_streams),
    ] {
        if !selected {
            *column = Value::Array(Vec::new());
        }
    }

    row_to_dto_with_mask(row, server_id, mask)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn global_items_exceptions_are_applied_before_serialization() {
        let fields = Some("RunTimeTicks,PrimaryImageAspectRatio");
        for (standard, global, kind, key) in [
            (
                ItemProjection::Browse,
                ItemProjection::GlobalBrowse,
                "Series",
                "RunTimeTicks",
            ),
            (
                ItemProjection::Person,
                ItemProjection::PersonByDate,
                "Person",
                "PrimaryImageAspectRatio",
            ),
        ] {
            assert!(projection_keys(standard, fields, kind, false).contains(key));
            assert!(!projection_keys(global, fields, kind, false).contains(key));
        }
    }

    #[test]
    fn season_people_is_an_empty_response_field_without_credit_rows() {
        let fields = Some("People");
        let projection = ItemProjection::Search;
        let mut query = ItemQuery {
            item_type: Some("Season".into()),
            ..Default::default()
        };
        assert!(!media_fields_for(projection, fields, None, Some(&query)).people);
        query.item_types = Some(vec!["Season".into(), "Series".into()]);
        assert!(media_fields_for(projection, fields, None, Some(&query)).people);

        let mut season = emby_db::sample_media_row(false, json!([]), json!({}));
        season.r#type = "Season".into();
        season.people = json!([{"Name":"Actor","Id":"12","Type":"Actor"}]);
        let items = rows_to_list_dtos_with_server_id(vec![season], None, projection, fields);
        assert!(items[0].people.is_empty());
        let result = project_items_with_image_options(items, projection, fields, None, None, None);
        assert_eq!(result[0]["People"], json!([]));
    }

    #[test]
    fn requested_user_data_never_fabricates_playback_state_on_lists() {
        for projection in [
            ItemProjection::Browse,
            ItemProjection::Search,
            ItemProjection::ShowBrowse,
            ItemProjection::Latest,
            ItemProjection::Suggestions,
        ] {
            let item = |user_data| BaseItemDto {
                item_type: Some("Movie".into()),
                user_data,
                ..Default::default()
            };
            let played = json!({"Played": true, "PlayCount": 7});
            let items = project_items_with_image_options(
                vec![item(None), item(Some(played.clone()))],
                projection,
                Some("UserData"),
                None,
                None,
                None,
            );
            assert!(items[0].get("UserData").is_none(), "{projection:?}");
            assert_eq!(items[1]["UserData"], played, "{projection:?}");
        }
    }

    #[test]
    fn episode_frame_rate_depends_on_streams_without_exposing_them() {
        let mut row = emby_db::sample_media_row(false, json!([]), json!({}));
        row.r#type = "Episode".into();
        row.media_streams = json!([{"Type":"Video", "Index":0, "RealFrameRate":25.0}]);
        let projection = ItemProjection::Browse;
        let query = ItemQuery {
            item_type: Some(row.r#type.clone()),
            ..Default::default()
        };
        for (fields, needs_sources) in [("RealFrameRate", false), ("realframerate,Bitrate", true)] {
            let fields = Some(fields);
            let columns = media_fields_for(projection, fields, None, Some(&query));
            assert!(columns.media_streams);
            assert_eq!(columns.media_sources, needs_sources);
            let items =
                rows_to_list_dtos_with_server_id(vec![row.clone()], None, projection, fields);
            let result =
                project_items_with_image_options(items, projection, fields, None, None, None);
            let item = &result[0];
            assert_eq!(item["RealFrameRate"].as_f64(), Some(25.0));
            assert!(item.get("MediaStreams").is_none());
            assert!(item.get("MediaSources").is_none());
        }
    }

    #[test]
    fn image_options_filter_primary_references_including_parent_and_series() {
        let episode = json!({
            "Type": "Episode",
            "ImageTags": {"Primary": "episode"},
            "PrimaryImageTag": "episode",
            "PrimaryImageItemId": "9",
            "ParentPrimaryImageTag": "parent",
            "ParentPrimaryImageItemId": "8",
            "SeriesPrimaryImageTag": "series",
            "ParentLogoImageTag": "logo",
            "ParentLogoItemId": "7",
            "ParentBackdropImageTags": ["a", "b"],
            "ParentBackdropItemId": "7",
        });
        for (types, limit, primary, logo) in [
            (None, Some(0), false, false),
            (Some("Primary,Logo"), Some(-1), false, false),
            (Some("Logo"), None, false, true),
            (Some("pRimAry"), Some(1), true, false),
        ] {
            let mut items = [episode.clone()];
            apply_image_options_to_values(&mut items, None, types, limit);
            let item = &items[0];
            for key in [
                "PrimaryImageTag",
                "PrimaryImageItemId",
                "ParentPrimaryImageTag",
                "ParentPrimaryImageItemId",
                "SeriesPrimaryImageTag",
            ] {
                assert_eq!(item.get(key).is_some(), primary, "{key}: {item}");
            }
            assert_eq!(item["ImageTags"].get("Primary").is_some(), primary);
            assert_eq!(item.get("ParentLogoImageTag").is_some(), logo);
            assert_eq!(item.get("ParentLogoItemId").is_some(), logo);
            assert!(item.get("ParentBackdropItemId").is_none());
            assert_eq!(item["ParentBackdropImageTags"], json!([]));
        }
    }

    #[test]
    fn image_selection_agrees_with_rendering_for_list_and_detail() {
        for (projection, expected) in [
            (ItemProjection::Browse, false),
            (ItemProjection::Detail, true),
        ] {
            let selected = media_fields_for(projection, None, Some(false), None);
            let dto = BaseItemDto {
                item_type: Some("Movie".into()),
                image_tags: HashMap::from([("Primary".into(), "poster".into())]),
                ..Default::default()
            };
            let item = project_item_dto(dto, projection, None, Some(false));
            assert_eq!(selected.images, expected);
            for key in ["ImageTags", "BackdropImageTags", "PrimaryImageAspectRatio"] {
                assert_eq!(item.get(key).is_some(), expected, "{projection:?} {key}");
            }
        }
    }

    #[test]
    fn search_selects_default_provider_ids_only_when_series_can_match() {
        let providers = |query: &ItemQuery, fields| {
            media_fields_for(ItemProjection::Search, fields, None, Some(query)).provider_ids
        };
        let movie = ItemQuery {
            item_type: Some("Movie".into()),
            ..Default::default()
        };
        assert!(!providers(&movie, None));
        assert!(providers(&movie, Some("ProviderIds")));
        let mut mixed = ItemQuery {
            item_types: Some(vec!["Movie".into(), "Series".into()]),
            ..Default::default()
        };
        assert!(providers(&mixed, None));
        mixed.exclude_item_types = Some(vec!["Series".into()]);
        assert!(!providers(&mixed, None));
        assert!(providers(&ItemQuery::default(), None));
    }

    #[test]
    fn movie_browse_only_includes_optional_identity_fields_when_requested() {
        let keys = projection_keys(ItemProjection::Browse, None, "Movie", false);
        assert!(keys.contains("MediaType"));
        assert!(!keys.contains("UserData"));
        assert!(!keys.contains("ParentId"));
        assert!(!keys.contains("ProviderIds"));
        assert!(keys.contains("RunTimeTicks"));
        assert!(!keys.contains("PresentationUniqueKey"));

        let requested = projection_keys(
            ItemProjection::Browse,
            Some("ParentId,ProviderIds,PresentationUniqueKey"),
            "Movie",
            false,
        );
        assert!(requested.contains("ParentId"));
        assert!(requested.contains("ProviderIds"));
        assert!(requested.contains("PresentationUniqueKey"));

        let technical = projection_keys(
            ItemProjection::Browse,
            Some("Guid,VideoCodec,AudioCodec,AverageFrameRate,RealFrameRate"),
            "Movie",
            false,
        );
        for key in [
            "Guid",
            "VideoCodec",
            "AudioCodec",
            "AverageFrameRate",
            "RealFrameRate",
        ] {
            assert!(technical.contains(key), "missing {key}");
        }
    }

    #[test]
    fn series_and_season_provider_ids_require_an_explicit_field() {
        for item_type in ["Series", "Season"] {
            let default_keys = projection_keys(ItemProjection::Browse, None, item_type, false);
            assert!(!default_keys.contains("ProviderIds"));
            let requested_keys = projection_keys(
                ItemProjection::Browse,
                Some("ProviderIds"),
                item_type,
                false,
            );
            assert!(requested_keys.contains("ProviderIds"));
        }
    }

    #[test]
    fn user_episode_browse_includes_navigation_and_user_state() {
        let keys = projection_keys(ItemProjection::Browse, None, "Episode", true);
        for key in [
            "UserData",
            "IndexNumber",
            "ParentIndexNumber",
            "SeasonId",
            "SeasonName",
            "SeriesId",
            "SeriesName",
            "ParentThumbImageTag",
            "ParentThumbItemId",
        ] {
            assert!(keys.contains(key), "missing {key}");
        }
        assert!(!keys.contains("PremiereDate"));
        assert!(!keys.contains("RunTimeTicks"));
    }

    #[test]
    fn show_episode_browse_includes_premiere_date_and_runtime() {
        let keys = projection_keys(ItemProjection::ShowBrowse, None, "Episode", true);
        assert!(keys.contains("PremiereDate"));
        assert!(keys.contains("RunTimeTicks"));
    }

    #[test]
    fn episode_browse_ignores_runtime_ticks_like_reference() {
        let browse = projection_keys(
            ItemProjection::Browse,
            Some("RuntimeTicks"),
            "Episode",
            true,
        );
        assert!(!browse.contains("RunTimeTicks"));

        let show_browse = projection_keys(
            ItemProjection::ShowBrowse,
            Some("RunTimeTicks"),
            "Episode",
            true,
        );
        assert!(show_browse.contains("RunTimeTicks"));
    }

    #[test]
    fn projection_preserves_field_aliases_and_episode_exceptions() {
        let fields = Some("Size, BasicSyncInfo, Tagline, Runtime, PrimaryImageAspectRatio");
        let latest = projection_keys(ItemProjection::Latest, fields, "Episode", false);
        assert!(latest.contains("SupportsSync"));
        assert!(latest.contains("Taglines"));
        assert!(latest.contains("RunTimeTicks"));
        assert!(!latest.contains("Size"));
        assert!(!latest.contains("PrimaryImageAspectRatio"));
        let suggestions = projection_keys(ItemProjection::Suggestions, fields, "Episode", false);
        assert!(suggestions.contains("PrimaryImageAspectRatio"));
        assert!(suggestions.contains("PremiereDate"));
        assert!(!suggestions.contains("UserData"));
        let ancestor = projection_keys(ItemProjection::Ancestor, fields, "Episode", true);
        assert!(!ancestor.contains("SupportsSync"));
        assert!(!ancestor.contains("UserData"));
    }

    #[test]
    fn media_stream_request_includes_emby_companion_fields() {
        let keys = projection_keys(ItemProjection::Browse, Some("MediaStreams"), "Movie", true);
        for key in [
            "MediaStreams",
            "MediaSources",
            "Size",
            "Container",
            "RunTimeTicks",
            "Bitrate",
        ] {
            assert!(keys.contains(key), "missing {key}");
        }
    }

    #[test]
    fn series_search_includes_reference_search_fields_without_chapters() {
        let keys = projection_keys(ItemProjection::Search, Some("Chapters"), "Series", true);
        assert!(keys.contains("ProviderIds"));
        assert!(keys.contains("RunTimeTicks"));
        assert!(!keys.contains("Chapters"));
    }

    #[test]
    fn detail_projection_keeps_emby_core_rating_fields_without_requesting_them() {
        let keys = projection_keys(ItemProjection::Detail, Some("ShareLevel"), "Movie", true);
        for key in [
            "CommunityRating",
            "CriticRating",
            "OfficialRating",
            "ProductionLocations",
        ] {
            assert!(keys.contains(key), "missing {key}");
        }
    }

    #[test]
    fn person_detail_projection_does_not_leak_generic_media_fields() {
        let keys = projection_keys(ItemProjection::Detail, None, "Person", true);
        for key in [
            "DateModified",
            "SortName",
            "ForcedSortName",
            "Overview",
            "PremiereDate",
            "ProductionLocations",
            "ProductionYear",
            "PresentationUniqueKey",
            "ProviderIds",
        ] {
            assert!(keys.contains(key), "missing person detail key {key}");
        }
        for key in ["Chapters", "MediaSources", "MediaStreams", "Path", "People"] {
            assert!(!keys.contains(key), "leaked media detail key {key}");
        }
    }

    #[test]
    fn ancestor_projection_preserves_clipped_can_delete_flag() {
        for item_type in ["Series", "Season"] {
            let denied = BaseItemDto {
                item_type: Some(item_type.into()),
                can_delete: Some(false),
                ..Default::default()
            };
            let projected_denied = project_item_dto(denied, ItemProjection::Ancestor, None, None);
            assert_eq!(projected_denied["CanDelete"], json!(false), "{item_type}");

            let allowed = BaseItemDto {
                item_type: Some(item_type.into()),
                can_delete: Some(true),
                ..Default::default()
            };
            let projected_allowed = project_item_dto(allowed, ItemProjection::Ancestor, None, None);
            assert_eq!(projected_allowed["CanDelete"], json!(true), "{item_type}");

            let omitted = BaseItemDto {
                item_type: Some(item_type.into()),
                can_delete: None,
                ..Default::default()
            };
            let projected_omitted = project_item_dto(omitted, ItemProjection::Ancestor, None, None);
            assert_eq!(projected_omitted["CanDelete"], json!(false), "{item_type}");
        }
    }

    #[test]
    fn list_dto_mask_skips_unrequested_sources_and_preserves_exact_projected_json_and_strm_placeholder()
     {
        let mut rich_row = emby_db::sample_media_row(
            true,
            json!([
                {"Type": "Video", "Index": 0, "Codec": "hevc", "RealFrameRate": 23.976, "BitRate": 8_000_000},
                {"Type": "Subtitle", "Index": 1, "Codec": "srt", "IsExternal": true}
            ]),
            json!({
                "Status": "Continuing",
                "CriticRating": 92.0,
                "AirTime": "9:00 PM",
                "AirDays": ["Sunday"],
                "ForcedSortName": "Custom Sort",
                "LockData": true,
                "ProductionLocations": ["Japan"],
                "SeriesPrimaryImageTag": "sp-tag",
                "SeriesPrimaryImageItemId": "100",
                "ParentBackdropItemId": "100",
                "ParentBackdropImageTags": ["pb1", "pb2"],
                "ParentLogoItemId": "100",
                "ParentLogoImageTag": "pl-tag",
                "ParentThumbItemId": "100",
                "ParentThumbImageTag": "pt-tag"
            }),
        );
        rich_row.path = Some("/media/Movies/Sample.mkv".into());
        rich_row.run_time_ticks = Some(36_000_000_000);
        rich_row.size = Some(4_000_000_000);
        rich_row.container = Some("matroska".into());
        rich_row.provider_ids = json!({"Tmdb": "12345"});
        rich_row.image_tags = json!({"Primary": "p-tag"});
        rich_row.backdrop_image_tags = json!(["b1"]);
        rich_row.genres = json!(["Sci-Fi"]);
        rich_row.studios = json!(["Studio A"]);
        rich_row.tags = json!(["4K"]);
        rich_row.chapters = json!([{"StartPositionTicks": 0, "Name": "Intro"}]);
        rich_row.premiere_date = Some(chrono::Utc::now());
        rich_row.end_date = Some(chrono::Utc::now());
        rich_row.date_modified = Some(chrono::Utc::now());

        // Fast list browse does not synthesize MediaSources/Etag/PresentationUniqueKey.
        let fast_list = rows_to_list_dtos_with_server_id(
            vec![rich_row.clone()],
            Some("srv-1"),
            ItemProjection::Browse,
            None,
        );
        assert!(fast_list[0].media_sources.is_empty());
        assert!(fast_list[0].etag.is_none());
        assert!(fast_list[0].presentation_unique_key.is_none());

        // Output JSON matches full `row_to_dto_with_server_id` across all projections, item types, and field combos.
        for item_type in ["Movie", "Episode", "Season", "Series", "Trailer", "BoxSet"] {
            let mut typed_row = rich_row.clone();
            typed_row.r#type = item_type.into();
            typed_row.is_folder = matches!(item_type, "Series" | "Season" | "BoxSet");
            for projection in [
                ItemProjection::Browse,
                ItemProjection::GlobalBrowse,
                ItemProjection::Search,
                ItemProjection::ShowBrowse,
                ItemProjection::Latest,
                ItemProjection::Suggestions,
                ItemProjection::Ancestor,
            ] {
                for fields in [
                    None,
                    Some(
                        "Overview,Path,FileName,Etag,PresentationUniqueKey,DateCreated,PremiereDate",
                    ),
                    Some(
                        "MediaSources,MediaStreams,Chapters,Genres,Studios,Tags,ProviderIds,RealFrameRate",
                    ),
                    Some(
                        "Status,CriticRating,AirDays,AirTime,ProductionLocations,LockData,ForcedSortName,SortName",
                    ),
                ] {
                    for enable_images in [None, Some(false)] {
                        let list_dtos = rows_to_list_dtos_with_server_id(
                            vec![typed_row.clone()],
                            Some("srv-1"),
                            projection,
                            fields,
                        );
                        let list_json = project_items_with_image_options(
                            list_dtos,
                            projection,
                            fields,
                            enable_images,
                            None,
                            None,
                        );
                        let full_dto = crate::item_dto::row_to_dto_with_server_id(
                            typed_row.clone(),
                            Some("srv-1"),
                        );
                        let expected_json = if item_type == "Season"
                            && fields.is_some_and(|f| f.contains("People"))
                        {
                            let mut d = full_dto;
                            d.people.clear();
                            project_item_dto(d, projection, fields, enable_images)
                        } else {
                            project_item_dto(full_dto, projection, fields, enable_images)
                        };
                        assert_eq!(
                            list_json[0], expected_json,
                            "mismatch for {item_type} / {projection:?} / {fields:?} / images={enable_images:?}"
                        );
                    }
                }
            }
        }

        // Unprobed STRM placeholder still clears RunTimeTicks to None and clamps Size to Some(0).
        let mut strm_placeholder = emby_db::sample_media_row(false, json!([]), json!({}));
        strm_placeholder.path = Some("/media/Movies/Unprobed.strm".into());
        strm_placeholder.strm_target = Some("https://cdn.example/unprobed.mkv".into());
        strm_placeholder.container = Some("strm".into());
        strm_placeholder.run_time_ticks = None;
        strm_placeholder.size = None;
        let strm_dtos = rows_to_list_dtos_with_server_id(
            vec![strm_placeholder.clone()],
            Some("srv-1"),
            ItemProjection::Browse,
            None,
        );
        assert!(strm_dtos[0].media_sources.is_empty());
        assert_eq!(strm_dtos[0].run_time_ticks, None);
        assert_eq!(strm_dtos[0].size, Some(0));
        assert_eq!(
            project_item_dto(
                strm_dtos.into_iter().next().unwrap(),
                ItemProjection::Browse,
                None,
                None
            ),
            project_item_dto(
                crate::item_dto::row_to_dto_with_server_id(strm_placeholder, Some("srv-1")),
                ItemProjection::Browse,
                None,
                None,
            )
        );
    }
}
