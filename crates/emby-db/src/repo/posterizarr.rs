//! Asset candidate lookup for Posterizarr artwork companion folders.

use emby_core::error::AppResult;
use sea_orm::{
    ColumnTrait, Condition, DerivePartialModel, EntityTrait, JoinType, QueryFilter, QueryOrder,
    QuerySelect, RelationTrait, sea_query::Expr,
};
use sqlx::PgPool;

use crate::{
    entities::{media_entities, media_versions},
    orm::{col_eq_any, orm_db, orm_err},
};

pub struct AssetLookup<'a> {
    pub library_id: i64,
    pub item_type: &'a str,
    pub tmdb: Option<&'a str>,
    pub tvdb: Option<&'a str>,
    pub tagged: bool,
    pub folder: &'a str,
    pub title: &'a str,
    pub season: Option<i32>,
    pub episode: Option<i32>,
}

#[derive(Debug, DerivePartialModel)]
#[sea_orm(entity = "media_entities::Entity")]
struct TargetCandidatePartial {
    id: i64,
    primary_version_id: Option<i64>,
    is_locked: bool,
}

async fn resolve_target_candidates(
    db: &sea_orm::DatabaseConnection,
    library_id: i64,
    root_type: &str,
    root_entity_ids: &[i64],
    key: &AssetLookup<'_>,
) -> AppResult<Vec<TargetCandidatePartial>> {
    if root_entity_ids.is_empty() {
        return Ok(Vec::new());
    }

    let mut target_ids: Vec<i64> = if key.item_type == root_type {
        root_entity_ids.to_vec()
    } else {
        Vec::new()
    };

    if key.item_type == "Season" || key.item_type == "Episode" {
        let mut child_query = media_entities::Entity::find()
            .select_only()
            .column(media_entities::Column::Id)
            .join(
                JoinType::InnerJoin,
                media_entities::Relation::MediaVersions1.def(),
            );
        // Join series version via `child.series_id = sv.id` where `sv.entity_id = ANY(root_entity_ids)`.
        let _ = &mut child_query;
        let child_cond = if key.item_type == "Season" {
            match key.season {
                Some(s) => Condition::all().add(media_entities::Column::IndexNumber.eq(s)),
                None => Condition::all().add(Expr::val(false)),
            }
        } else {
            match (key.season, key.episode) {
                (Some(s), Some(ep)) => Condition::all()
                    .add(media_entities::Column::ParentIndexNumber.eq(s))
                    .add(media_entities::Column::IndexNumber.eq(ep)),
                _ => Condition::all().add(Expr::val(false)),
            }
        };
        let series_version_ids = media_versions::Entity::find()
            .select_only()
            .column(media_versions::Column::Id)
            .filter(col_eq_any(
                media_versions::Column::EntityId,
                root_entity_ids.to_vec(),
            ))
            .into_tuple::<i64>()
            .all(db)
            .await
            .map_err(orm_err)?;

        if !series_version_ids.is_empty() {
            let children = media_entities::Entity::find()
                .select_only()
                .column(media_entities::Column::Id)
                .filter(media_entities::Column::LibraryId.eq(library_id))
                .filter(media_entities::Column::Type.eq(key.item_type))
                .filter(col_eq_any(
                    media_entities::Column::SeriesId,
                    series_version_ids,
                ))
                .filter(child_cond)
                .into_tuple::<i64>()
                .all(db)
                .await
                .map_err(orm_err)?;
            target_ids.extend(children);
        }
    }

    target_ids.sort_unstable();
    target_ids.dedup();
    if target_ids.is_empty() {
        return Ok(Vec::new());
    }

    let mut candidates = media_entities::Entity::find()
        .filter(col_eq_any(media_entities::Column::Id, target_ids))
        .into_partial_model::<TargetCandidatePartial>()
        .all(db)
        .await
        .map_err(orm_err)?;

    candidates.sort_by(|a, b| {
        let a_ready = !a.is_locked && a.primary_version_id.is_some();
        let b_ready = !b.is_locked && b.primary_version_id.is_some();
        b_ready.cmp(&a_ready).then_with(|| a.id.cmp(&b.id))
    });
    candidates.truncate(3);
    Ok(candidates)
}

async fn find_indexed_assets(
    db: &sea_orm::DatabaseConnection,
    key: &AssetLookup<'_>,
    root_type: &str,
) -> AppResult<Option<Vec<(i64, i64)>>> {
    let tmdb = key
        .tmdb
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_ascii_lowercase);
    let tvdb = key
        .tvdb
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_ascii_lowercase);
    if !key.tagged || (tmdb.is_none() && tvdb.is_none()) {
        return Ok(None);
    }

    let mut root_query = media_entities::Entity::find()
        .select_only()
        .column(media_entities::Column::Id)
        .filter(media_entities::Column::LibraryId.eq(key.library_id))
        .filter(media_entities::Column::Type.eq(root_type));

    if let Some(tmdb_id) = tmdb {
        root_query = root_query.filter(Expr::cust_with_values(
            "EXISTS (SELECT 1 FROM media_entity_provider_ids p \
             WHERE p.entity_id = media_entities.id \
               AND lower(p.provider) = 'tmdb' \
               AND lower(p.external_id) = $1)",
            [tmdb_id],
        ));
    }
    if let Some(tvdb_id) = tvdb {
        root_query = root_query.filter(Expr::cust_with_values(
            "EXISTS (SELECT 1 FROM media_entity_provider_ids p \
             WHERE p.entity_id = media_entities.id \
               AND lower(p.provider) = 'tvdb' \
               AND lower(p.external_id) = $1)",
            [tvdb_id],
        ));
    }

    let root_ids = root_query
        .into_tuple::<i64>()
        .all(db)
        .await
        .map_err(orm_err)?;

    let candidates =
        resolve_target_candidates(db, key.library_id, root_type, &root_ids, key).await?;
    if candidates.is_empty() {
        return Ok(None);
    }
    let unlocked = candidates
        .into_iter()
        .filter_map(|c| (!c.is_locked).then_some((c.primary_version_id?, c.id)))
        .take(2)
        .collect();
    Ok(Some(unlocked))
}

// Return at most two best candidates. The caller rejects ambiguous matches.
pub async fn find_assets(pool: &PgPool, key: &AssetLookup<'_>) -> AppResult<Vec<(i64, i64)>> {
    let db = orm_db(pool);
    let root_type = if key.item_type == "Movie" {
        "Movie"
    } else {
        "Series"
    };
    if let Some(indexed) = find_indexed_assets(&db, key, root_type).await? {
        return Ok(indexed);
    }

    let mut fallback = media_entities::Entity::find()
        .select_only()
        .column(media_entities::Column::Id)
        .distinct()
        .join(
            JoinType::InnerJoin,
            media_versions::Relation::MediaEntities2.def().rev(),
        )
        .filter(media_entities::Column::LibraryId.eq(key.library_id))
        .filter(media_entities::Column::Type.eq(root_type));

    if key.tagged {
        fallback = fallback.filter(Expr::cust(
            "NOT EXISTS (SELECT 1 FROM media_entity_provider_ids p WHERE p.entity_id = media_entities.id)",
        ));
    }

    match (key.tmdb, key.tagged) {
        (Some(tmdb), true) => {
            fallback = fallback.filter(Expr::cust_with_values(
                "media_entities.provider_ids->>'Tmdb' = $1",
                [tmdb.to_owned()],
            ));
        }
        (Some(tmdb), false) => {
            fallback = fallback.filter(Expr::cust_with_values(
                "(media_entities.provider_ids->>'Tmdb' = $1 OR media_entities.provider_ids->>'Tmdb' IS NULL)",
                [tmdb.to_owned()],
            ));
        }
        (None, _) => {}
    }

    match (key.tvdb, key.tagged) {
        (Some(tvdb), true) => {
            fallback = fallback.filter(Expr::cust_with_values(
                "media_entities.provider_ids->>'Tvdb' = $1",
                [tvdb.to_owned()],
            ));
        }
        (Some(tvdb), false) => {
            fallback = fallback.filter(Expr::cust_with_values(
                "(media_entities.provider_ids->>'Tvdb' = $1 OR media_entities.provider_ids->>'Tvdb' IS NULL)",
                [tvdb.to_owned()],
            ));
        }
        (None, _) => {}
    }

    if !key.tagged {
        if key.folder.is_empty() {
            return Ok(Vec::new());
        }
        fallback = fallback.filter(Expr::cust_with_values(
            "(lower(media_entities.name) IN (lower($1), lower($2)) \
              OR lower(media_entities.name || ' (' || media_entities.production_year || ')') = lower($2) \
              OR lower(regexp_replace( \
                   CASE WHEN media_entities.type = 'Movie' \
                        THEN regexp_replace(media_versions.path, '/[^/]+$', '') \
                        ELSE rtrim(media_versions.path, '/') END, '^.*/', '' \
                 )) IN (lower($1), lower($2)))",
            [key.folder.to_owned(), key.title.to_owned()],
        ));
    }

    let root_ids = fallback
        .order_by_asc(media_entities::Column::Id)
        .into_tuple::<i64>()
        .all(&db)
        .await
        .map_err(orm_err)?;

    let candidates =
        resolve_target_candidates(&db, key.library_id, root_type, &root_ids, key).await?;
    Ok(candidates
        .into_iter()
        .filter_map(|c| (!c.is_locked).then_some((c.primary_version_id?, c.id)))
        .take(2)
        .collect())
}
