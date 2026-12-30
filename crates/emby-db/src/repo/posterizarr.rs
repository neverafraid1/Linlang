//! Asset candidate lookup for Posterizarr artwork companion folders.

use crate::error::DbResult;
use sea_orm::{
    ColumnTrait, Condition, EntityTrait, ExprTrait, FromQueryResult, JoinType, QueryFilter,
    QueryOrder, QuerySelect, QueryTrait, RelationTrait,
    sea_query::{Alias, Expr, Query, SelectStatement},
};
use sqlx::PgPool;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids::{Column as ProviderCol, Entity as ProviderIds},
        media_versions::{Column as VerCol, Entity as Versions, Relation as VerRel},
    },
    orm::{alias_col_eq_any, col_eq_any, col_in_scope, fetch_rows, orm_db, orm_err},
    projections::media_item::Catalog,
};

pub struct AssetLookup<'a> {
    pub library_ids: &'a [i64],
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
        .and_where(alias_col_eq_any(
            child.clone(),
            EntCol::LibraryId,
            key.library_ids.to_vec(),
        ))
        .and_where(Expr::col((child, EntCol::Type)).eq(key.item_type))
        .cond_where(child_cond)
        .to_owned()
}

/// Return up to two (version, entity, library) candidates across the entire
/// allowed scope. A second hit, even in another library, is ambiguous.
pub async fn find_assets(pool: &PgPool, key: &AssetLookup<'_>) -> DbResult<Vec<(i64, i64, i64)>> {
    if key.library_ids.is_empty() {
        return Ok(Vec::new());
    }
    let root_type = if key.item_type == "Movie" {
        "Movie"
    } else {
        "Series"
    };
    let mut roots = MediaEntities::find()
        .select_only()
        .column(EntCol::Id)
        .filter(col_in_scope(
            EntCol::LibraryId,
            key.library_ids.iter().copied(),
        ))
        .filter(EntCol::Type.eq(root_type));

    // An explicit provider identity never authorizes a title match. This also
    // prevents a locked or missing target from redirecting to a namesake.
    if key.tmdb.is_some() || key.tvdb.is_some() {
        for (provider, id) in [("tmdb", key.tmdb), ("tvdb", key.tvdb)] {
            let Some(id) = id else { continue };
            let owner = ProviderIds::find()
                .select_only()
                .column(ProviderCol::EntityId)
                .filter(col_in_scope(
                    ProviderCol::LibraryId,
                    key.library_ids.iter().copied(),
                ))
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
        .columns([EntCol::PrimaryVersionId, EntCol::Id, EntCol::LibraryId])
        .filter(EntCol::Id.in_subquery(targets))
        .filter(EntCol::IsLocked.eq(false))
        .filter(EntCol::PrimaryVersionId.is_not_null())
        .order_by_asc(EntCol::Id)
        .limit(2)
        .into_tuple::<(i64, i64, i64)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

query_result! {
    #[derive(Debug)]
    pub struct DispatchEpisode {
        pub version_id: i64,
        pub entity_id: i64,
        pub series_entity_id: i64,
        pub season: i32,
        pub number: i32,
        pub name: String,
    }

    #[derive(FromQueryResult)]
    struct DispatchEpisodeRow;
}

/// Candidate episodes share the leading event's validated library settings
/// and series payload. Only the episode identity, grouping and title vary.
pub async fn dispatch_episodes(
    pool: &PgPool,
    library_id: i64,
    version_ids: Vec<i64>,
) -> DbResult<Vec<DispatchEpisode>> {
    if version_ids.is_empty() {
        return Ok(Vec::new());
    }
    let query = Query::select()
        .expr_as(Expr::col((Versions, VerCol::Id)), "version_id")
        .column((Versions, VerCol::EntityId))
        .column(("ep", Catalog::SeriesEntityId))
        .expr_as(Expr::col(("ep", Catalog::ParentIndexNumber)), "season")
        .expr_as(Expr::col(("ep", EntCol::IndexNumber)), "number")
        .column(("ep", EntCol::Name))
        .from(Versions)
        .join_as(
            JoinType::InnerJoin,
            Catalog::Table,
            "ep",
            Expr::col((Versions, VerCol::EntityId)).equals(("ep", EntCol::Id)),
        )
        .and_where(col_eq_any(VerCol::Id, version_ids))
        .and_where(Expr::col(("ep", EntCol::LibraryId)).eq(library_id))
        .and_where(Expr::col(("ep", EntCol::Type)).eq("Episode"))
        .and_where(Expr::col(("ep", EntCol::IsLocked)).eq(false))
        .and_where(Expr::col(("ep", Catalog::SeriesEntityId)).is_not_null())
        .and_where(Expr::col(("ep", Catalog::ParentIndexNumber)).is_not_null())
        .and_where(Expr::col(("ep", EntCol::IndexNumber)).is_not_null())
        .take();
    Ok(fetch_rows::<DispatchEpisodeRow>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}
