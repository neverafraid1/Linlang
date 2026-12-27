//! Item type counts and compact per-library count maintenance.

use emby_core::error::AppResult;
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DbBackend, ExprTrait, Statement,
    sea_query::{Alias, Expr, Func, Query, SelectStatement},
};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        libraries::{Column as LibCol, Entity as Libraries},
        library_item_counts::{Column as CountCol, Entity as LibraryItemCounts},
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        user_item_data::{Column as UserCol, Entity as UserItemData},
    },
    orm::{alias_col_eq_any, col_eq_any, orm_db, orm_err},
    repo::visibility::{VisibilityPolicy, normalize_policy_tags, seaorm_visibility_condition},
};

fn library_scope(
    column: impl ColumnTrait,
    library_id: Option<i64>,
    library_ids: Option<&[i64]>,
) -> Condition {
    Condition::all()
        .add_option(library_id.map(|id| column.eq(id)))
        .add_option(library_ids.map(|ids| col_eq_any(column, ids.to_vec())))
}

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
) -> AppResult<Vec<(String, i64)>> {
    if (is_favorite == Some(true) && user_id.is_none())
        || parental_rating_limit.is_some_and(|limit| limit < 0)
        || library_ids.is_some_and(<[i64]>::is_empty)
    {
        return Ok(Vec::new());
    }

    let favorite = user_id.zip(is_favorite);
    let query = if favorite.is_none()
        && parental_rating_limit.is_none()
        && normalize_policy_tags(policy_tags).is_none()
        && has_complete_library_item_counts(pool, library_id, library_ids).await?
    {
        Query::select()
            .column(CountCol::ItemType)
            .expr(CountCol::ItemCount.sum().cast_as("bigint"))
            .from(LibraryItemCounts)
            .cond_where(library_scope(CountCol::LibraryId, library_id, library_ids))
            .group_by_col(CountCol::ItemType)
            .to_owned()
    } else {
        live_counts(
            library_id,
            library_ids,
            favorite,
            VisibilityPolicy {
                parental_rating_limit,
                blocked_tags: policy_tags,
                tag_blocking_mode_inclusive: policy_inclusive,
            },
        )
    };
    orm_db(pool)
        .query_all(&query)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .collect()
}

fn live_counts(
    library_id: Option<i64>,
    library_ids: Option<&[i64]>,
    favorite: Option<(Uuid, bool)>,
    policy: VisibilityPolicy<'_>,
) -> SelectStatement {
    // Match refresh_library_item_counts: movies and episodes collapse versions.
    let item_type = Expr::col(("mi", EntCol::Type));
    let counted_id = Expr::case(
        item_type.clone().is_in(["Movie", "Episode"]),
        Expr::col(("mi", EntCol::Id)),
    )
    .finally(Expr::col((MediaVersions, VerCol::Id)));
    let mut query = Query::select();
    query
        .column(("mi", EntCol::Type))
        .expr(Func::count_distinct(counted_id))
        .from_as(MediaEntities, "mi")
        .inner_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::EntityId)).equals(("mi", EntCol::Id)),
        )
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
            .column(("uid", UserCol::DataKey))
            .from_as(UserItemData, "uid")
            .and_where(Expr::col(("uid", UserCol::UserId)).eq(user_id))
            .and_where(Expr::col(("uid", UserCol::DataKey)).equals(("mi", EntCol::UserDataKey)))
            .and_where(Expr::cust("uid.is_favorite = TRUE"))
            .to_owned();
        let exists = Expr::exists(favorites);
        query.and_where(if expected { exists } else { exists.not() });
    }
    query
}

/// Returns `true` when every scoped library that holds at least one media
/// entity has a precomputed row in `library_item_counts`. If any scoped library
/// contains unrefreshed media, callers fall back to the exact `media_entities`
/// count rather than summing a partial subset of libraries.
pub(super) async fn has_complete_library_item_counts(
    pool: &PgPool,
    library_id: Option<i64>,
    library_ids: Option<&[i64]>,
) -> AppResult<bool> {
    let counts = Query::select()
        .column(CountCol::LibraryId)
        .from(LibraryItemCounts)
        .and_where(
            Expr::col((LibraryItemCounts, CountCol::LibraryId)).equals((Libraries, LibCol::Id)),
        )
        .to_owned();
    let media = Query::select()
        .column(EntCol::LibraryId)
        .from(MediaEntities)
        .and_where(Expr::col((MediaEntities, EntCol::LibraryId)).equals((Libraries, LibCol::Id)))
        .to_owned();
    let missing = Query::select()
        .column(LibCol::Id)
        .from(Libraries)
        .cond_where(library_scope(LibCol::Id, library_id, library_ids))
        .and_where(Expr::exists(counts).not())
        .and_where(Expr::exists(media))
        .limit(1)
        .to_owned();
    Ok(orm_db(pool)
        .query_one(&missing)
        .await
        .map_err(orm_err)?
        .is_none())
}

/// Refreshes the compact per-library counts after scanner maintenance. This is
/// deliberately a background operation so `/Items/Counts` stays constant-time.
pub async fn refresh_library_item_counts(pool: &PgPool, library_id: i64) -> AppResult<()> {
    // arch-guard: allow-raw-sql(PG18 stored procedure refresh_library_item_counts)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT refresh_library_item_counts($1)",
        [library_id.into()],
    );
    orm_db(pool).execute_raw(stmt).await.map_err(orm_err)?;
    Ok(())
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
        let sql = DbBackend::Postgres.build(&query).sql;
        assert!(sql.contains("jsonb_typeof(mi.tags) = 'array' AND mi.tags <> '[]'::jsonb"));
        assert!(sql.contains("uid.is_favorite = TRUE"));
    }
}
