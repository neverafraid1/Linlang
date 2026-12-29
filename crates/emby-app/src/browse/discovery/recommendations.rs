use super::*;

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
    let rating_limit = access.parental_rating_limit;

    if let Some(parent_id) = q.parent_id.as_deref() {
        validate_recommendation_parent_id(parent_id)?;
        if let Some(resolved_parent) = parse_optional_parent_id(Some(parent_id))? {
            if access.visible_library_ids.contains(&resolved_parent) {
                access.visible_library_ids = vec![resolved_parent];
            } else {
                return Ok(json!([]));
            }
        }
    }

    let cache_key = if state.media_cache.has_store() {
        let query_bytes = serde_json::to_vec(&json!({
            "Query": &q,
            "TagPolicy": access
                .tag_visibility_policy
                .as_ref()
                .map(|policy| (policy.inclusive, &policy.tags)),
        }))
        .map_err(|error| {
            AppError::InternalError(format!("Cannot encode recommendations cache key: {error}"))
        })?;
        format!(
            "movie-recommendations:v2:{user_id}:rating={rating_limit:?}:query={}:libraries={}",
            hex::encode(sha2::Sha256::digest(query_bytes)),
            crate::browse::hash_sorted_id_list(&access.visible_library_ids),
        )
    } else {
        String::new()
    };
    let value = state
        .media_cache
        .get_or_compute_user_media_read_json::<_, _, AppError>(
            user_id,
            &cache_key,
            Duration::from_secs(30),
            || async {
                let mut source_rows = recommendation_source_rows(&state, user_id, &access).await?;
                if source_rows.is_empty() {
                    source_rows = recommendation_fallback_rows(&state, &access).await?;
                }

                const MAX_CANDIDATE_PEOPLE: usize = 60;
                let mut candidate_people = Vec::new();
                let mut seen_people = std::collections::HashSet::new();
                'collect_people: for source in &source_rows {
                    for person in recommendation_people(&source.people)? {
                        if !seen_people.insert(person.id) {
                            continue;
                        }
                        candidate_people.push((person, source.id));
                        if candidate_people.len() >= MAX_CANDIDATE_PEOPLE {
                            break 'collect_people;
                        }
                    }
                }

                let mut categories = Vec::new();
                if !candidate_people.is_empty() {
                    let batch_ids = candidate_people
                        .iter()
                        .map(|(person, _)| person.id.to_string())
                        .collect();
                    let batch_limit = (i64::from(category_limit) * item_limit * 4).clamp(100, 600);
                    let mut batch_query = ItemQuery {
                        item_type: Some("Movie".into()),
                        collapse_media_versions: true,
                        person_ids: Some(batch_ids),
                        person_types: Some(vec!["Actor".into(), "Director".into()]),
                        sort_by: Some("CommunityRating".into()),
                        sort_order: Some("Descending".into()),
                        limit: Some(batch_limit),
                        skip_total_count: true,
                        ..Default::default()
                    };
                    access.apply_to_item_query(&mut batch_query);
                    let candidate_movies =
                        emby_db::repo::items::query_items(&state.db, &batch_query)
                            .await?
                            .items;

                    let movies = candidate_movies
                        .iter()
                        .map(|movie| Ok((movie, recommendation_people(&movie.people)?)))
                        .collect::<AppResult<Vec<_>>>()?;
                    for (person, source_id) in candidate_people {
                        let rows: Vec<MediaItemRow> = movies
                            .iter()
                            .filter(|(movie, cast)| {
                                movie.id != source_id
                                    && cast.iter().any(|credit| {
                                        credit.id == person.id && credit.kind == person.kind
                                    })
                            })
                            .take(item_limit as usize)
                            .map(|(movie, _)| (*movie).clone())
                            .collect();
                        if rows.is_empty() {
                            continue;
                        }
                        let items = ItemListOptions {
                            fields: None,
                            ..q.list_options(ItemProjection::Suggestions, false)
                        }
                        .finalize_rows(&state, rows, user_id, None, &access, None)
                        .await?;
                        let recommendation_type = if person.kind == "Director" {
                            "HasDirectorFromRecentlyPlayed"
                        } else {
                            "HasActorFromRecentlyPlayed"
                        };
                        categories.push(json!({
                            "RecommendationType": recommendation_type,
                            "BaselineItemName": person.name,
                            "CategoryId": person.id,
                            "Items": items,
                        }));
                        if categories.len() >= category_limit as usize {
                            break;
                        }
                    }
                }
                Ok(json!(categories))
            },
        )
        .await?;
    Ok(value)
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

async fn recommendation_source_rows(
    state: &Browse,
    user_id: Uuid,
    access: &UserAccessContext,
) -> AppResult<Vec<emby_db::models::MediaItemRow>> {
    let ids = emby_db::repo::playstate::get_recently_played_item_ids_for_user(
        &state.db,
        user_id,
        Some("Movie"),
        &access.visible_library_ids,
        access.parental_rating_limit,
        access.policy_tags(),
        access.policy_inclusive(),
        RECOMMENDATION_RECENT_SOURCE_LIMIT,
    )
    .await?;
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    // The recently-played source itself must obey the same library, rating,
    // and tag visibility rules as the recommendation items.  Reading rows by
    // ID directly can otherwise expose a blocked title through its actor name.
    let mut query = ItemQuery {
        item_type: Some("Movie".into()),
        ids: Some(ids.clone()),
        collapse_media_versions: true,
        limit: Some(ids.len() as i64),
        skip_total_count: true,
        ..Default::default()
    };
    access.apply_to_item_query(&mut query);
    let rows = emby_db::repo::items::query_items(&state.db, &query)
        .await?
        .items;
    let by_id: std::collections::HashMap<i64, emby_db::models::MediaItemRow> =
        rows.into_iter().map(|row| (row.id, row)).collect();
    Ok(ids
        .into_iter()
        .filter_map(|id| by_id.get(&id).cloned())
        .collect())
}

async fn recommendation_fallback_rows(
    state: &Browse,
    access: &UserAccessContext,
) -> AppResult<Vec<emby_db::models::MediaItemRow>> {
    let mut query = ItemQuery {
        item_type: Some("Movie".into()),
        collapse_media_versions: true,
        sort_by: Some("CommunityRating".into()),
        sort_order: Some("Descending".into()),
        limit: Some(50),
        skip_total_count: true,
        ..Default::default()
    };
    access.apply_to_item_query(&mut query);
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
