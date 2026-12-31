use super::*;
use emby_db::repo::items::MediaItemFields;
use std::collections::HashSet;

pub async fn get_movie_recommendations(
    state: Browse,
    auth: AuthenticatedUser,
    q: BrowseQuery,
) -> AppResult<Value> {
    let user_id = user_id_from_query(&auth, q.user_id.as_deref())?;
    let category_limit = parse_recommendation_limit(q.category_limit.as_deref())?.unwrap_or(3);
    if category_limit <= 0 {
        return Ok(json!([]));
    }
    // Emby accepts zero and negative ItemLimit values but falls back to its
    // internal per-category default rather than returning zero-item groups.
    let item_limit = parse_recommendation_limit(q.item_limit.as_deref())?
        .filter(|limit| *limit > 0)
        .unwrap_or(20) as i64;
    let mut access = UserAccessContext::load(state.catalog_access(), user_id).await?;

    let mut allowed_versions = None;
    if let Some(parent_id) = q.parent_id.as_deref() {
        validate_recommendation_parent_id(parent_id)?;
        if let Some(id) = parse_optional_parent_id(Some(parent_id))? {
            use emby_catalog::virtual_libraries::{
                ResolvedScope, resolve_virtual_library_matched_scope,
            };
            if !access.visible_library_ids.contains(&id) {
                return Ok(json!([]));
            }
            match resolve_virtual_library_matched_scope(
                &state.db,
                Some(id),
                &access,
                user_id,
                Some(vec!["movie".into()]),
                state.search_sort_flags().await.enable_pinyin_sort,
            )
            .await?
            {
                ResolvedScope::Physical => access.visible_library_ids = vec![id],
                ResolvedScope::Empty => return Ok(json!([])),
                ResolvedScope::Matched(scope) => {
                    access.visible_library_ids = scope.effective_library_ids;
                    allowed_versions = Some(scope.matched_version_ids);
                }
            }
        }
    }
    let mut source_rows =
        recommendation_source_rows(&state, user_id, &access, allowed_versions.as_deref()).await?;
    if source_rows.is_empty() {
        source_rows =
            recommendation_fallback_rows(&state, &access, allowed_versions.clone()).await?;
    }

    const MAX_CANDIDATE_PEOPLE: usize = 60;
    let mut candidate_people = Vec::new();
    let mut seen_people = HashSet::new();
    'collect_people: for source in &source_rows {
        for person in recommendation_people(&source.people)? {
            if !seen_people.insert((person.id, person.kind)) {
                continue;
            }
            candidate_people.push((person, source.content_id));
            if candidate_people.len() >= MAX_CANDIDATE_PEOPLE {
                break 'collect_people;
            }
        }
    }

    if candidate_people.is_empty() {
        return Ok(json!([]));
    }
    let options = q.list_options(ItemProjection::Suggestions, false);
    let batch_ids = candidate_people
        .iter()
        .map(|(person, _)| person.id.to_string())
        .collect();
    let batch_limit = (i64::from(category_limit) * item_limit)
        .saturating_mul(4)
        .clamp(100, 600);
    let batch_query = ItemQuery {
        ids: allowed_versions,
        person_ids: Some(batch_ids),
        person_types: Some(vec!["Actor".into(), "Director".into()]),
        sort_by: Some("CommunityRating".into()),
        sort_order: Some("Descending".into()),
        limit: Some(batch_limit),
        ..recommendation_query(&access, Some(options))
    };
    let mut candidate_movies = emby_db::repo::items::query_items(&state.db, &batch_query)
        .await?
        .items;

    // Preserve query ranking within each credit, including a person
    // who appears as both actor and director in the source film.
    let mut by_credit = HashMap::new();
    for movie in &candidate_movies {
        for credit in recommendation_people(&movie.people)? {
            let key = (credit.id, credit.kind);
            if seen_people.contains(&key) {
                by_credit.entry(key).or_insert_with(Vec::new).push(movie);
            }
        }
    }
    let mut categories = Vec::new();
    let mut selected = HashSet::new();
    let mut emitted = HashSet::new();
    for (person, source_content_id) in candidate_people {
        if emitted.contains(&person.id) {
            continue;
        }
        let mut seen = HashSet::from([source_content_id]);
        let ids: Vec<i64> = by_credit
            .remove(&(person.id, person.kind))
            .into_iter()
            .flatten()
            .filter(|movie| seen.insert(movie.content_id))
            .take(item_limit as usize)
            .map(|movie| movie.id)
            .collect();
        if ids.is_empty() {
            continue;
        }
        emitted.insert(person.id);
        selected.extend(ids.iter().copied());
        categories.push((person, ids));
        if categories.len() >= category_limit as usize {
            break;
        }
    }

    // A film can belong to multiple categories. Load its user state
    // and project it once, preserving each category's ranked IDs.
    candidate_movies.retain(|movie| selected.contains(&movie.id));
    let ids: Vec<_> = candidate_movies.iter().map(|movie| movie.id).collect();
    let items = options
        .finalize_rows(&state, candidate_movies, user_id, &[], &access, None)
        .await?;
    let by_id: HashMap<_, _> = ids.into_iter().zip(items).collect();
    let groups = categories
        .into_iter()
        .map(|(person, ids)| {
            let recommendation_type = if person.kind == "Director" {
                "HasDirectorFromRecentlyPlayed"
            } else {
                "HasActorFromRecentlyPlayed"
            };
            json!({
                "RecommendationType": recommendation_type,
                "BaselineItemName": person.name,
                "CategoryId": person.id,
                "Items": ids.iter().map(|id| &by_id[id]).collect::<Vec<_>>(),
            })
        })
        .collect();
    Ok(Value::Array(groups))
}

struct RecommendationPerson<'a> {
    id: i64,
    name: &'a str,
    kind: &'static str,
}

// Enough recent source titles to form several actor/director categories while
// keeping both the play-state lookup and the subsequent `ids = ANY(...)`
// media query bounded for users with long playback histories.
const RECOMMENDATION_RECENT_SOURCE_LIMIT: i64 = 50;

pub(super) fn parse_recommendation_limit(value: Option<&str>) -> AppResult<Option<i32>> {
    value
        .map(|value| {
            value.parse::<i32>().map_err(|_| {
                AppError::InvalidBrowseFilter(format!(
                    "The input string '{value}' was not in a correct format."
                ))
            })
        })
        .transpose()
}

pub(super) fn validate_recommendation_parent_id(value: &str) -> AppResult<()> {
    if is_well_formed_media_id(value) {
        return Ok(());
    }
    Err(AppError::InvalidMediaId)
}

// Source titles need only credits and content identity. The candidate query
// also needs the list projection, with the same visibility policy in both.
fn recommendation_query(
    access: &UserAccessContext,
    options: Option<ItemListOptions<'_>>,
) -> ItemQuery {
    let mut query = ItemQuery {
        item_type: Some("Movie".into()),
        collapse_media_versions: true,
        skip_total_count: true,
        ..Default::default()
    };
    access.apply_to_item_query(&mut query);
    query.fields = options.map_or(
        MediaItemFields {
            images: false,
            ..MediaItemFields::BASIC
        },
        |options| options.media_fields(Some(&query)),
    );
    query.fields.people = true;
    query
}

async fn recommendation_source_rows(
    state: &Browse,
    user_id: Uuid,
    access: &UserAccessContext,
    allowed_versions: Option<&[i64]>,
) -> AppResult<Vec<emby_db::models::MediaItemRow>> {
    let ids = emby_db::repo::playstate::get_recently_played_item_ids_for_user(
        &state.db,
        user_id,
        Some("Movie"),
        &access.visible_library_ids,
        access.visibility_policy(),
        allowed_versions,
        RECOMMENDATION_RECENT_SOURCE_LIMIT,
    )
    .await?;
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    // The recently-played source itself must obey the same library, rating,
    // and tag visibility rules as the recommendation items.  Reading rows by
    // ID directly can otherwise expose a blocked title through its actor name.
    let query = ItemQuery {
        ids: Some(ids),
        order_by_ids: true,
        ..recommendation_query(access, None)
    };
    Ok(emby_db::repo::items::query_items(&state.db, &query)
        .await?
        .items)
}

async fn recommendation_fallback_rows(
    state: &Browse,
    access: &UserAccessContext,
    ids: Option<Vec<i64>>,
) -> AppResult<Vec<emby_db::models::MediaItemRow>> {
    let query = ItemQuery {
        ids,
        sort_by: Some("CommunityRating".into()),
        sort_order: Some("Descending".into()),
        limit: Some(50),
        ..recommendation_query(access, None)
    };
    Ok(emby_db::repo::items::query_items(&state.db, &query)
        .await?
        .items)
}

// catalog_entries exposes people.id as PublicId. Id is an opaque identity key
// and may itself look numeric. The credited name is only a display label.
fn recommendation_people(people: &Value) -> AppResult<Vec<RecommendationPerson<'_>>> {
    let credits = people
        .as_array()
        .ok_or_else(|| AppError::InternalError("Invalid movie credits".into()))?;
    let mut people = Vec::new();
    for credit in credits {
        let kind = match credit["Type"].as_str() {
            Some(kind) if kind.eq_ignore_ascii_case("Actor") => "Actor",
            Some(kind) if kind.eq_ignore_ascii_case("Director") => "Director",
            _ => continue,
        };
        let id = credit["PublicId"]
            .as_str()
            .and_then(parse_media_id)
            .ok_or_else(|| {
                AppError::InternalError("Missing or invalid movie credit PublicId".into())
            })?;
        let name = credit["Name"]
            .as_str()
            .ok_or_else(|| AppError::InternalError("Missing movie credit name".into()))?;
        people.push(RecommendationPerson {
            id,
            name: name.trim(),
            kind,
        });
    }
    Ok(people)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recommendation_queries_only_add_credits_to_the_required_projection() {
        let access = UserAccessContext {
            is_admin: false,
            can_download: false,
            can_delete: false,
            stream_limited: false,
            visible_library_ids: vec![11],
            parental_rating_limit: Some(7),
            tag_visibility_policy: None,
            block_unrated: Default::default(),
        };
        let credits = MediaItemFields {
            images: false,
            people: true,
            ..MediaItemFields::BASIC
        };
        let source = recommendation_query(&access, None);
        assert_eq!(source.fields, credits);
        assert_eq!(source.library_ids, Some(vec![11]));
        assert_eq!(source.parental_rating_limit, Some(7));
        for images in [false, true] {
            let request = BrowseQuery {
                enable_images: Some(images),
                ..Default::default()
            };
            let options = request.list_options(ItemProjection::Suggestions, false);
            let candidates = recommendation_query(&access, Some(options));
            assert_eq!(candidates.fields, MediaItemFields { images, ..credits });
            assert_eq!(candidates.library_ids, source.library_ids);
            assert_eq!(
                candidates.parental_rating_limit,
                source.parental_rating_limit
            );
        }
    }

    #[test]
    fn same_name_and_numeric_identity_keys_do_not_override_public_ids() {
        let credits = json!([
            {"Id":"42","PublicId":"17","Name":"Alex","Type":"Actor"},
            {"Id":"tmdb:17","PublicId":"42","Name":"Alex","Type":"Actor"},
        ]);
        let people = recommendation_people(&credits).unwrap();
        assert_eq!(people.iter().map(|p| p.id).collect::<Vec<_>>(), [17, 42]);
    }

    #[test]
    fn missing_public_id_cannot_turn_into_a_name_match() {
        let credits = json!([{"Id":"42","Name":"Alex","Type":"Director"}]);
        assert!(recommendation_people(&credits).is_err());
    }
}
