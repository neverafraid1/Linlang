use super::*;

pub fn external_item_primary_image_tag(item_id: i64, poster_url: &str) -> String {
    stable_tag(&format!("ext-poster:{item_id}:{poster_url}"))
}

pub fn external_item_backdrop_image_tag(item_id: i64, backdrop_url: &str) -> String {
    stable_tag(&format!("ext-backdrop:{item_id}:{backdrop_url}"))
}

fn extract_genre_strings(genres: &Value) -> Vec<String> {
    genres
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|value| {
                    value
                        .as_str()
                        .or_else(|| value.get("Name").and_then(Value::as_str))
                        .or_else(|| value.get("name").and_then(Value::as_str))
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                })
                .collect()
        })
        .unwrap_or_default()
}

pub fn build_virtual_external_item_json(
    server_id: &str,
    item: &ExternalListItemRow,
    is_detail: bool,
    include_user_data: bool,
) -> Value {
    let media_type = canonical_external_media_type(&item.media_type);
    let is_folder = media_type == "Series";
    let mut provider_ids = Map::new();
    let mut external_urls = Vec::new();
    if let Some(tmdb) = item
        .tmdb_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        provider_ids.insert("Tmdb".into(), Value::String(tmdb.to_owned()));
        let tmdb_path = if media_type == "Series" {
            "tv"
        } else {
            "movie"
        };
        external_urls.push(json!({
            "Name": "TheMovieDb",
            "Url": format!("https://www.themoviedb.org/{tmdb_path}/{tmdb}"),
        }));
    }
    if let Some(imdb) = item
        .imdb_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        provider_ids.insert("Imdb".into(), Value::String(imdb.to_owned()));
        external_urls.push(json!({
            "Name": "IMDb",
            "Url": format!("https://www.imdb.com/title/{imdb}"),
        }));
    }

    let mut image_tags = Map::new();
    let has_poster = if let Some(poster) = item
        .poster_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        image_tags.insert(
            "Primary".into(),
            Value::String(external_item_primary_image_tag(item.id, poster)),
        );
        true
    } else {
        false
    };

    let backdrop_tags: Vec<Value> = item
        .backdrop_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|backdrop| Value::String(external_item_backdrop_image_tag(item.id, backdrop)))
        .into_iter()
        .collect();

    let genres = extract_genre_strings(&item.genres);

    let mut obj = Map::new();
    obj.insert("Name".into(), json!(item.title));
    if let Some(orig) = item
        .original_title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        obj.insert("OriginalTitle".into(), json!(orig));
    }
    obj.insert("ServerId".into(), json!(server_id));
    obj.insert("Id".into(), json!(item.id.to_string()));
    obj.insert("Type".into(), json!(media_type));
    obj.insert("IsFolder".into(), json!(is_folder));
    obj.insert("LocationType".into(), json!("Virtual"));
    if media_type == "Movie" {
        obj.insert("MediaType".into(), json!("Video"));
    }
    obj.insert("MediaSources".into(), json!([]));
    obj.insert("CanDownload".into(), json!(false));
    obj.insert("CanDelete".into(), json!(false));
    obj.insert("PlayAccess".into(), json!("None"));
    obj.insert("ProviderIds".into(), Value::Object(provider_ids));
    if let Some(year) = item.production_year {
        obj.insert("ProductionYear".into(), json!(year));
    }
    if let Some(rating) = item.community_rating {
        obj.insert("CommunityRating".into(), json!(rating));
    }
    if let Some(overview) = item
        .overview
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        obj.insert("Overview".into(), json!(overview));
    }
    obj.insert("Genres".into(), json!(genres));
    obj.insert("ImageTags".into(), Value::Object(image_tags));
    obj.insert("BackdropImageTags".into(), Value::Array(backdrop_tags));
    if has_poster {
        obj.insert("PrimaryImageAspectRatio".into(), json!(2.0 / 3.0));
    }
    if include_user_data {
        obj.insert("UserData".into(), default_user_data_json());
    }

    if is_detail {
        attach_virtual_detail_fields(&mut obj, item, &genres, external_urls);
    }

    Value::Object(obj)
}

fn attach_virtual_detail_fields(
    obj: &mut Map<String, Value>,
    item: &ExternalListItemRow,
    genres: &[String],
    external_urls: Vec<Value>,
) {
    let genre_items: Vec<Value> = genres
        .iter()
        .map(|name| {
            json!({
                "Name": name,
                "Id": crate::item_dto::stable_numeric_id(&format!("genre:{name}")),
            })
        })
        .collect();
    obj.insert(
        "Etag".into(),
        json!(stable_tag(&format!(
            "ext-item:{}:{}",
            item.id, item.updated_at
        ))),
    );
    obj.insert("DateCreated".into(), json!(emby_date(item.updated_at)));
    obj.insert("DateModified".into(), json!(emby_date(item.updated_at)));
    obj.insert("SortName".into(), json!(item.title));
    obj.insert("ForcedSortName".into(), json!(item.title));
    obj.insert("ExternalUrls".into(), Value::Array(external_urls));
    obj.insert("GenreItems".into(), Value::Array(genre_items));
    obj.insert("MediaStreams".into(), json!([]));
    obj.insert("People".into(), json!([]));
    obj.insert("Studios".into(), json!([]));
    obj.insert("Tags".into(), json!([]));
    obj.insert("TagItems".into(), json!([]));
    obj.insert("Taglines".into(), json!([]));
    obj.insert("RemoteTrailers".into(), json!([]));
    obj.insert("Chapters".into(), json!([]));
    obj.insert("ProductionLocations".into(), json!([]));
    obj.insert("LockedFields".into(), json!([]));
    obj.insert("LockData".into(), json!(false));
    obj.insert("SupportsSync".into(), json!(false));
    obj.insert("LocalTrailerCount".into(), json!(0));
    obj.insert("PartCount".into(), json!(0));
    obj.insert("DisplayPreferencesId".into(), json!(item.id.to_string()));
    obj.insert("PresentationUniqueKey".into(), json!(item.id.to_string()));
}

pub async fn virtual_item_detail_json(
    service: AccessService<'_>,
    server_id: &str,
    user_id: Uuid,
    is_admin: bool,
    item_id: i64,
) -> emby_db::DbResult<Option<Value>> {
    let Some((item, list)) =
        emby_db::repo::external_lists::get_item_by_id(service.db, item_id).await?
    else {
        return Ok(None);
    };
    if !can_access_external_list_virtual_item(service, user_id, is_admin, &item, &list).await? {
        return Ok(None);
    }
    Ok(Some(build_virtual_external_item_json(
        server_id, &item, true, true,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn virtual_detail_genre_items_emit_numeric_i64_ids_matching_name_long_id_pair() {
        let item = ExternalListItemRow {
            id: 900_001,
            list_id: 7,
            position: 1,
            media_type: "Movie".into(),
            title: "Inception".into(),
            original_title: None,
            production_year: Some(2010),
            overview: Some("Dream heist".into()),
            community_rating: Some(8.8),
            tmdb_id: Some("27205".into()),
            imdb_id: Some("tt1375666".into()),
            poster_url: None,
            backdrop_url: None,
            genres: json!(["Sci-Fi", "Action"]),
            enriched_language: None,
            updated_at: chrono::Utc::now(),
        };

        let detail = build_virtual_external_item_json("srv-1", &item, true, true);
        let genre_items = detail["GenreItems"]
            .as_array()
            .expect("GenreItems must be an array");
        assert_eq!(genre_items.len(), 2);
        assert_eq!(genre_items[0]["Name"], json!("Sci-Fi"));
        assert_eq!(
            genre_items[0]["Id"].as_i64(),
            Some(crate::item_dto::stable_numeric_id("genre:Sci-Fi"))
        );
        assert_eq!(genre_items[1]["Name"], json!("Action"));
        assert_eq!(
            genre_items[1]["Id"].as_i64(),
            Some(crate::item_dto::stable_numeric_id("genre:Action"))
        );
    }
}
