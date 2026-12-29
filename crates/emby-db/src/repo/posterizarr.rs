//! Asset candidate lookup for Posterizarr artwork companion folders.

use crate::error::DbResult;
use sea_orm::{
    ColumnTrait, Condition, EntityTrait, ExprTrait, JoinType, QueryFilter, QueryOrder, QuerySelect,
    QueryTrait, RelationTrait,
    sea_query::{Alias, Expr, Query, SelectStatement},
};
use sqlx::PgPool;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids::{Column as ProviderCol, Entity as ProviderIds},
        media_versions::Relation as VerRel,
    },
    orm::{orm_db, orm_err},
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

/// Wraps a `root_ids_subquery` (selecting matching Movie or Series entity IDs)
/// into a target entity ID subquery resolving `Season` / `Episode` descendants
/// inside a single SQL statement.
fn target_ids_subquery(
    root_ids_subquery: SelectStatement,
    root_type: &str,
    key: &AssetLookup<'_>,
) -> SelectStatement {
    if key.item_type == root_type {
        return root_ids_subquery;
    }

    let child = Alias::new("child");
    let child_cond = if key.item_type == "Season" {
        match key.season {
            Some(s) => Condition::all().add(Expr::col((child.clone(), EntCol::IndexNumber)).eq(s)),
            None => Condition::all().add(Expr::val(false)),
        }
    } else if key.item_type == "Episode" {
        match (key.season, key.episode) {
            (Some(s), Some(ep)) => Condition::all()
                .add(
                    Expr::col((
                        child.clone(),
                        crate::projections::media_item::Catalog::ParentIndexNumber,
                    ))
                    .eq(s),
                )
                .add(Expr::col((child.clone(), EntCol::IndexNumber)).eq(ep)),
            _ => Condition::all().add(Expr::val(false)),
        }
    } else {
        Condition::all().add(Expr::val(false))
    };

    Query::select()
        .column((child.clone(), EntCol::Id))
        .from_as(
            crate::projections::media_item::Catalog::Table,
            child.clone(),
        )
        .and_where(
            Expr::col((
                child.clone(),
                crate::projections::media_item::Catalog::SeriesEntityId,
            ))
            .in_subquery(root_ids_subquery),
        )
        .and_where(Expr::col((child.clone(), EntCol::LibraryId)).eq(key.library_id))
        .and_where(Expr::col((child, EntCol::Type)).eq(key.item_type))
        .cond_where(child_cond)
        .to_owned()
}

// Return at most two candidates. The caller rejects ambiguous matches.
pub async fn find_assets(pool: &PgPool, key: &AssetLookup<'_>) -> DbResult<Vec<(i64, i64)>> {
    let root_type = if key.item_type == "Movie" {
        "Movie"
    } else {
        "Series"
    };
    let mut roots = MediaEntities::find()
        .select_only()
        .column(EntCol::Id)
        .filter(EntCol::LibraryId.eq(key.library_id))
        .filter(EntCol::Type.eq(root_type));

    // An explicit provider identity never authorizes a title match. This also
    // prevents a locked or missing target from redirecting to a namesake.
    if key.tmdb.is_some() || key.tvdb.is_some() {
        for (provider, id) in [("tmdb", key.tmdb), ("tvdb", key.tvdb)] {
            let Some(id) = id else { continue };
            let owner = ProviderIds::find()
                .select_only()
                .column(ProviderCol::EntityId)
                .filter(ProviderCol::LibraryId.eq(key.library_id))
                .filter(ProviderCol::MediaType.eq(root_type))
                .filter(ProviderCol::Provider.eq(provider))
                .filter(ProviderCol::ExternalId.eq(id.trim()));
            roots = roots.filter(EntCol::Id.in_subquery(owner.into_query()));
        }
    } else {
        if key.tagged || key.folder.is_empty() {
            return Ok(Vec::new());
        }
        roots = roots
            .distinct()
            .join(JoinType::InnerJoin, VerRel::MediaEntities.def().rev())
            .filter(Expr::cust_with_values(
            "(lower(media_entities.name) IN (lower($1), lower($2)) \
              OR lower(media_entities.name || ' (' || media_entities.production_year || ')') = lower($3) \
              OR lower(regexp_replace( \
                   CASE WHEN media_entities.type = 'Movie' \
                        THEN regexp_replace(media_versions.path, '/[^/]+$', '') \
                        ELSE rtrim(media_versions.path, '/') END, '^.*/', '' \
                 )) IN (lower($4), lower($5)))",
            [
                key.folder.to_owned(),
                key.title.to_owned(),
                key.title.to_owned(),
                key.folder.to_owned(),
                key.title.to_owned(),
            ],
        ));
    }

    let targets = target_ids_subquery(roots.into_query(), root_type, key);
    MediaEntities::find()
        .select_only()
        .columns([EntCol::PrimaryVersionId, EntCol::Id])
        .filter(EntCol::Id.in_subquery(targets))
        .filter(EntCol::IsLocked.eq(false))
        .filter(EntCol::PrimaryVersionId.is_not_null())
        .order_by_asc(EntCol::Id)
        .limit(2)
        .into_tuple::<(i64, i64)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}
