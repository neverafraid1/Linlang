use super::*;

pub(in crate::routes::items) async fn get_resume_items(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id_str): Path<String>,
    Query(q): Query<ItemsQuery>,
) -> ApiResult<impl IntoResponse> {
    let user_id = authorized_item_path_user_id(&auth, &user_id_str)?;
    let start = q.start_index.unwrap_or(0).max(0);
    let take = q.limit.unwrap_or(i64::MAX).max(0);
    let parent_id = parse_optional_parent_id(q.parent_id.as_deref())?;
    let mut include_types: Vec<String> = csv_values(q.include_item_types.as_deref())
        .into_iter()
        .map(|value| value.to_ascii_lowercase())
        .collect();
    if intersect_media_types(&mut include_types, q.media_types.as_deref(), true) {
        return Ok(Json(empty_items_value()));
    }
    let include_types_opt = (!include_types.is_empty()).then_some(include_types);
    let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
    let cache_key = if state.redis.is_some() {
        let payload = serde_json::to_vec(&json!({
            "Query": &q,
            "Libraries": crate::state::hash_sorted_id_list(&access.visible_library_ids),
            "RatingLimit": access.parental_rating_limit,
            "TagPolicy": access.tag_visibility_policy.as_ref().map(|p| (p.inclusive, &p.tags)),
            "CanDownload": access.can_download,
        }))
        .map_err(|error| {
            ApiError::InternalError(format!("Cannot encode resume-items cache key: {error}"))
        })?;
        format!(
            "resume-items:{user_id}:{}",
            hex::encode(sha2::Sha256::digest(payload))
        )
    } else {
        String::new()
    };
    let value = state
        .get_or_compute_user_media_read_json(
            user_id,
            &cache_key,
            Duration::from_secs(30),
            || async {
                let options = ItemListOptions {
                    projection: ItemProjection::Browse,
                    fields: q.fields.as_deref(),
                    enable_images: q.enable_images,
                    enable_image_types: q.enable_image_types.as_deref(),
                    image_type_limit: q.image_type_limit,
                    enable_user_data: q.enable_user_data,
                    include_tv_counts: false,
                };
                let (ordered_rows, total) = resume_item_page(
                    &state.db,
                    user_id,
                    &access,
                    ResumePage {
                        library_ids: &access.visible_library_ids,
                        parent_id,
                        include_types: include_types_opt.as_deref(),
                        start,
                        limit: take,
                        enable_total_record_count: q.enable_total_record_count,
                        lite_projection: options.can_use_lite_projection(),
                    },
                )
                .await?;
                let items = options
                    .finalize_rows(&state, ordered_rows, user_id, None, &access, None)
                    .await?;
                Ok(json!({
                    "Items": items,
                    "TotalRecordCount": total_record_count(&q, total)
                }))
            },
        )
        .await?;
    Ok(Json(value))
}
