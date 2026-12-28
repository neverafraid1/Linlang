//! Resource kind resolution for Emby's unified numeric resource IDs.

use crate::error::DbResult;
use emby_core::state::MediaResourceKind;
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait,
    sea_query::{Alias, Expr, Query, SelectStatement, UnionType},
};
use sqlx::PgPool;

use crate::{
    entities::{collections, libraries, media_versions, people, playlists, taxonomy_items},
    orm::{orm_db, orm_err},
};

fn parse_resource_kind(raw: &str) -> Option<MediaResourceKind> {
    match raw {
        "media_version" => Some(MediaResourceKind::MediaVersion),
        "library" => Some(MediaResourceKind::Library),
        "playlist" => Some(MediaResourceKind::Playlist),
        "collection" => Some(MediaResourceKind::Collection),
        "person" => Some(MediaResourceKind::Person),
        "genre" => Some(MediaResourceKind::Genre),
        _ => None,
    }
}

fn kind_select<E: EntityTrait>(
    kind: &'static str,
    entity: E,
    id_column: E::Column,
    id: i64,
) -> SelectStatement {
    Query::select()
        .expr_as(Expr::val(kind), Alias::new("kind"))
        .from(entity)
        .and_where(id_column.eq(id))
        .to_owned()
}

/// Resolves which backing table owns a numeric resource ID allocated from
/// `emby_public_media_id_seq`. Because all six tables share one monotonic
/// sequence, at most one row can match.
pub async fn resolve_resource_kind(pool: &PgPool, id: i64) -> DbResult<Option<MediaResourceKind>> {
    let mut select = kind_select(
        "media_version",
        media_versions::Entity,
        media_versions::Column::Id,
        id,
    );
    for branch in [
        kind_select("library", libraries::Entity, libraries::Column::Id, id),
        kind_select("playlist", playlists::Entity, playlists::Column::Id, id),
        kind_select(
            "collection",
            collections::Entity,
            collections::Column::Id,
            id,
        ),
        kind_select("person", people::Entity, people::Column::Id, id),
        kind_select(
            "genre",
            taxonomy_items::Entity,
            taxonomy_items::Column::Id,
            id,
        ),
    ] {
        select.union(UnionType::All, branch);
    }
    select.limit(1);
    let kind: Option<String> = orm_db(pool)
        .query_one(&select)
        .await
        .map_err(orm_err)?
        .map(|row| row.try_get("", "kind"))
        .transpose()
        .map_err(orm_err)?;
    Ok(kind.as_deref().and_then(parse_resource_kind))
}
