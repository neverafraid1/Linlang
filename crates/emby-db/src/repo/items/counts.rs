//! Count movies and episodes once per visible item. Other types count versions.
use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        user_item_data::{Column as UserCol, Entity as UserItemData},
    },
    error::DbResult,
    orm::{alias_col_eq_any, fetch_values, orm_db},
    repo::visibility::{VisibilityPolicy, seaorm_visibility_condition},
};
use sea_orm::{
    ExprTrait,
    sea_query::{Alias, Asterisk, Expr, Func, Query, SelectStatement},
};
use sqlx::PgPool;
use uuid::Uuid;

#[allow(clippy::too_many_arguments)]
pub async fn count_by_type_for_user_in_libraries(
    pool: &PgPool,
    library_id: Option<i64>,
    library_ids: Option<&[i64]>,
    user_id: Option<Uuid>,
    is_favorite: Option<bool>,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
) -> DbResult<Vec<(String, i64)>> {
    count_by_type_for_user_in_libraries_with_policy(
        pool,
        library_id,
        library_ids,
        user_id,
        is_favorite,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
    )
    .await
}

/// Policy-aware variant of [`count_by_type_for_user_in_libraries`] enforcing
/// `MaxParentalRating`, `BlockedTags`, and `BlockUnratedItems`.
pub async fn count_by_type_for_user_in_libraries_with_policy(
    pool: &PgPool,
    library_id: Option<i64>,
    library_ids: Option<&[i64]>,
    user_id: Option<Uuid>,
    is_favorite: Option<bool>,
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<(String, i64)>> {
    if (is_favorite == Some(true) && user_id.is_none())
        || policy.parental_rating_limit.is_some_and(|limit| limit < 0)
        || library_ids.is_some_and(<[i64]>::is_empty)
    {
        return Ok(Vec::new());
    }

    let favorite = user_id.zip(is_favorite);
    let db = orm_db(pool);
    let query = live_counts(library_id, library_ids, favorite, policy);
    fetch_values(&db, &query).await
}

fn live_counts(
    library_id: Option<i64>,
    library_ids: Option<&[i64]>,
    favorite: Option<(Uuid, bool)>,
    policy: VisibilityPolicy<'_>,
) -> SelectStatement {
    let item_type = Expr::col(("mi", EntCol::Type));
    let mut query = Query::select();
    query
        .column(("mi", EntCol::Type))
        .expr(Func::count(Expr::col(Asterisk)))
        .from_as(MediaEntities, "mi")
        // The primary-version FK guarantees at least one version. For the
        // two collapsed types the outer join emits just the entity row.
        .left_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::EntityId))
                .equals(("mi", EntCol::Id))
                .and(item_type.clone().is_not_in(["Movie", "Episode"])),
        )
        .and_where(Expr::col(("mi", EntCol::PrimaryVersionId)).is_not_null())
        .and_where(
            Expr::col(("mi", EntCol::IsFolder))
                .eq(false)
                .or(item_type.is_in(["Series", "BoxSet", "MusicAlbum", "MusicArtist"])),
        )
        .cond_where(seaorm_visibility_condition("mi", policy))
        .group_by_col(("mi", EntCol::Type));
    if let Some(id) = library_id {
        query.and_where(Expr::col(("mi", EntCol::LibraryId)).eq(id));
    }
    if let Some(ids) = library_ids {
        query.and_where(alias_col_eq_any(
            Alias::new("mi"),
            EntCol::LibraryId,
            ids.to_vec(),
        ));
    }
    if let Some((user_id, expected)) = favorite {
        let favorites = Query::select()
            .column(("uid", UserCol::ContentId))
            .from_as(UserItemData, "uid")
            .and_where(Expr::col(("uid", UserCol::UserId)).eq(user_id))
            .and_where(Expr::col(("uid", UserCol::ContentId)).equals(("mi", EntCol::ContentId)))
            .and_where(Expr::cust("uid.is_favorite = TRUE"))
            .to_owned();
        let exists = Expr::exists(favorites);
        query.and_where(if expected { exists } else { exists.not() });
    }
    query
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filtered_counts_keep_partial_index_predicates_literal() {
        let tags = ["space".to_owned()];
        let policy = VisibilityPolicy {
            blocked_tags: Some(&tags),
            tag_blocking_mode_inclusive: true,
            ..Default::default()
        };
        let query = live_counts(None, Some(&[1]), Some((Uuid::nil(), true)), policy);
        let sql = sea_orm::DbBackend::Postgres.build(&query).sql;
        assert_eq!(sql.matches("FROM \"media_entities\"").count(), 1, "{sql}");
        assert!(
            sql.contains("LEFT JOIN \"media_versions\"") && sql.contains("NOT IN"),
            "{sql}"
        );
        assert!(sql.contains("primary_version_id"));
        assert!(sql.contains("content_id"));
        assert!(sql.contains("jsonb_typeof(mi.tags) = 'array' AND mi.tags <> '[]'::jsonb"));
        assert!(sql.contains("uid.is_favorite = TRUE"));
    }
}
