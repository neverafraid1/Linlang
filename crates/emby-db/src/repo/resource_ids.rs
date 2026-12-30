//! Resource kind resolution and integrity audit for Emby's unified numeric
//! resource IDs allocated from `emby_public_media_id_seq` across all 7 public
//! resource tables.

use crate::error::{DbError, DbResult};
use emby_core::state::MediaResourceKind;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbBackend, EntityTrait, Statement,
    sea_query::{Alias, Expr, Query, SelectStatement, UnionType},
};
use sqlx::PgPool;

use crate::{
    entities::{
        collections, external_list_items, libraries, media_versions, people, playlists,
        taxonomy_items,
    },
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
        "external_list_item" => Some(MediaResourceKind::ExternalListItem),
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
/// `emby_public_media_id_seq` across all 7 public-ID tables.
///
/// Uses `LIMIT 2` so any cross-table ID collision fails closed with
/// [`DbError::Conflict`] instead of silently picking an arbitrary table.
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
        kind_select(
            "external_list_item",
            external_list_items::Entity,
            external_list_items::Column::Id,
            id,
        ),
    ] {
        select.union(UnionType::All, branch);
    }
    select.limit(2);
    let rows = orm_db(pool).query_all(&select).await.map_err(orm_err)?;
    let mut kinds = Vec::with_capacity(rows.len());
    for row in rows {
        let kind: String = row.try_get("", "kind").map_err(orm_err)?;
        kinds.push(kind);
    }
    match kinds.as_slice() {
        [] => Ok(None),
        [only] => Ok(parse_resource_kind(only)),
        [first, second, ..] => Err(DbError::Conflict(format!(
            "Ambiguous public resource ID {id} belongs to multiple tables ({first}, {second})"
        ))),
    }
}

/// Snapshot of cross-table public ID invariants across all 7 tables sharing
/// `emby_public_media_id_seq`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicResourceIdAudit {
    /// Any row across the 7 public-ID tables with `id < 10` (reserved virtual roots).
    pub reserved_ids: Vec<(String, i64)>,
    /// Any ID appearing in 2 or more of the 7 public-ID tables.
    pub duplicate_ids: Vec<(i64, Vec<String>)>,
    /// Maximum persisted ID across all 7 public-ID tables (None when all empty).
    pub max_persisted_id: Option<i64>,
    /// Current `last_value` and `is_called` of `public.emby_public_media_id_seq`.
    pub sequence_last_value: i64,
    pub sequence_is_called: bool,
}

impl PublicResourceIdAudit {
    /// True when the shared sequence is already past (or at, if called) every
    /// persisted public ID, so the next `nextval()` cannot collide.
    pub fn sequence_above_watermark(&self) -> bool {
        let Some(max_id) = self.max_persisted_id else {
            return true;
        };
        if self.sequence_is_called {
            self.sequence_last_value >= max_id
        } else {
            self.sequence_last_value > max_id
        }
    }

    pub fn is_clean(&self) -> bool {
        self.reserved_ids.is_empty()
            && self.duplicate_ids.is_empty()
            && self.sequence_above_watermark()
    }
}

const ALL_PUBLIC_IDS_CTE: &str = r#"WITH all_public_ids AS (
    SELECT 'media_versions'::text AS tbl, id FROM public.media_versions
    UNION ALL SELECT 'libraries', id FROM public.libraries
    UNION ALL SELECT 'playlists', id FROM public.playlists
    UNION ALL SELECT 'collections', id FROM public.collections
    UNION ALL SELECT 'people', id FROM public.people
    UNION ALL SELECT 'taxonomy_items', id FROM public.taxonomy_items
    UNION ALL SELECT 'external_list_items', id FROM public.external_list_items
)"#;

/// Read-only audit checking all 7 public-ID tables for reserved IDs (`< 10`),
/// cross-table duplicates, and sequence high-watermark safety.
pub async fn audit_public_resource_ids(pool: &PgPool) -> DbResult<PublicResourceIdAudit> {
    let db = orm_db(pool);
    // arch-guard: allow-raw-sql(Read-only 7-table UNION ALL integrity audit for emby_public_media_id_seq)
    let reserved_stmt = Statement::from_string(
        DbBackend::Postgres,
        format!(
            "{ALL_PUBLIC_IDS_CTE} SELECT tbl, id FROM all_public_ids WHERE id < 10 ORDER BY id, tbl LIMIT 20"
        ),
    );
    let reserved_ids = db
        .query_all_raw(reserved_stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| {
            row.try_get_many_by_index::<(String, i64)>()
                .map_err(orm_err)
        })
        .collect::<DbResult<Vec<_>>>()?;

    // arch-guard: allow-raw-sql(Read-only 7-table UNION ALL duplicate detection for emby_public_media_id_seq)
    let dup_stmt = Statement::from_string(
        DbBackend::Postgres,
        format!(
            "{ALL_PUBLIC_IDS_CTE} SELECT id, ARRAY_AGG(tbl ORDER BY tbl) AS tables \
             FROM all_public_ids GROUP BY id HAVING COUNT(*) > 1 ORDER BY id LIMIT 20"
        ),
    );
    let duplicate_ids = db
        .query_all_raw(dup_stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| {
            row.try_get_many_by_index::<(i64, Vec<String>)>()
                .map_err(orm_err)
        })
        .collect::<DbResult<Vec<_>>>()?;

    // arch-guard: allow-raw-sql(Read-only 7-table high-watermark and sequence check for emby_public_media_id_seq)
    let watermark_stmt = Statement::from_string(
        DbBackend::Postgres,
        format!(
            "{ALL_PUBLIC_IDS_CTE} SELECT (SELECT MAX(id) FROM all_public_ids) AS max_id, \
             s.last_value, s.is_called FROM public.emby_public_media_id_seq s"
        ),
    );
    let watermark_row = db
        .query_one_raw(watermark_stmt)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| DbError::InternalError("Missing emby_public_media_id_seq state".into()))?;
    let (max_persisted_id, sequence_last_value, sequence_is_called): (Option<i64>, i64, bool) =
        watermark_row.try_get_many_by_index().map_err(orm_err)?;

    Ok(PublicResourceIdAudit {
        reserved_ids,
        duplicate_ids,
        max_persisted_id,
        sequence_last_value,
        sequence_is_called,
    })
}

/// Fail-closed check invoked during backup restore verification and before
/// starting Emby migration jobs to guarantee all 7 public-ID tables have no
/// reserved IDs, no cross-table collisions, and a sequence high-watermark
/// strictly ahead of existing IDs.
pub async fn verify_public_resource_ids_integrity(pool: &PgPool) -> DbResult<()> {
    let audit = audit_public_resource_ids(pool).await?;
    if let Some((table, id)) = audit.reserved_ids.first() {
        return Err(DbError::ValidationError(format!(
            "Database contains reserved public resource ID {id} (< 10) in {table}"
        )));
    }
    if let Some((id, tables)) = audit.duplicate_ids.first() {
        return Err(DbError::Conflict(format!(
            "Database contains duplicate public resource ID {id} across tables: {}",
            tables.join(", ")
        )));
    }
    if !audit.sequence_above_watermark() {
        return Err(DbError::ValidationError(format!(
            "emby_public_media_id_seq (last_value={}, is_called={}) is behind max public ID {:?}",
            audit.sequence_last_value, audit.sequence_is_called, audit.max_persisted_id
        )));
    }
    Ok(())
}
