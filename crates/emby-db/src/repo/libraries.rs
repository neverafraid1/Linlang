//! Repository for `libraries` table.

mod deletion;
mod metadata;

pub use deletion::{LibraryDeleteScope, delete, delete_checked};
pub(super) use deletion::{delete_checked_on, delete_unbound_target, lock_library};

pub(super) use metadata::MetadataTargets;

use crate::error::DbResult;
use chrono::Utc;
use sea_orm::{
    ActiveValue::Set, ColumnTrait, ConnectionTrait, EntityTrait, JoinType, QueryFilter, QueryOrder,
    QuerySelect, RelationTrait, TransactionTrait, sea_query::Expr,
};
use serde_json::Value as JsonValue;
use sqlx::PgPool;

use crate::{
    DbTransaction,
    entities::{
        collections,
        libraries::{ActiveModel, Column, Entity as Libraries, Model, Relation},
        media_entities, media_versions,
    },
    models::LibraryRow,
    orm::{orm_db, orm_err},
    repo::images,
};

pub const SYSTEM_BOXSETS_OPTION_KEY: &str = "LinlangSystemBoxsets";
const SYSTEM_BOXSETS_ADVISORY_LOCK_KEY: i64 = 781_920_451;

fn model_to_row(m: Model) -> LibraryRow {
    LibraryRow {
        id: m.id,
        name: m.name,
        r#type: m.r#type,
        paths: m.paths,
        options: m.options,
        created_at: m.created_at.with_timezone(&Utc),
        last_scan_at: m.last_scan_at.map(|dt| dt.with_timezone(&Utc)),
    }
}

pub fn is_boxsets_library(lib: &LibraryRow) -> bool {
    lib.r#type.eq_ignore_ascii_case("boxsets")
}

pub fn is_system_boxsets_library(lib: &LibraryRow) -> bool {
    is_boxsets_library(lib)
        && lib
            .options
            .get(SYSTEM_BOXSETS_OPTION_KEY)
            .and_then(JsonValue::as_bool)
            == Some(true)
        && lib.paths.as_array().is_some_and(Vec::is_empty)
}

pub async fn get_all(pool: &PgPool) -> DbResult<Vec<LibraryRow>> {
    let rows = Libraries::find()
        .order_by_asc(Column::Name)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

pub async fn list_ids(pool: &PgPool) -> DbResult<Vec<i64>> {
    Libraries::find()
        .select_only()
        .column(Column::Id)
        .order_by_asc(Column::Name)
        .into_tuple::<i64>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn list_ids_and_types(pool: &PgPool) -> DbResult<Vec<(i64, bool)>> {
    Libraries::find()
        .select_only()
        .column(Column::Id)
        .column_as(
            Expr::cust(
                "LOWER(type) = 'boxsets' \
                 AND (options->'LinlangSystemBoxsets' = 'true'::jsonb) IS TRUE \
                 AND paths = '[]'::jsonb",
            ),
            "is_system_boxsets",
        )
        .order_by_asc(Column::Name)
        .into_tuple::<(i64, bool)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

async fn has_any_collections<C: ConnectionTrait>(conn: &C) -> DbResult<bool> {
    let first = collections::Entity::find()
        .select_only()
        .column(collections::Column::Id)
        .into_tuple::<i64>()
        .one(conn)
        .await
        .map_err(orm_err)?;
    Ok(first.is_some())
}

async fn find_first_boxsets_library<C: ConnectionTrait>(conn: &C) -> DbResult<Option<LibraryRow>> {
    let row = Libraries::find()
        .filter(Expr::cust("LOWER(type) = 'boxsets'"))
        .order_by_asc(Column::Id)
        .one(conn)
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

/// Lazily materializes the top-level Emby `CollectionType: "boxsets"` ("合集")
/// library row once at least one collection exists in `collections`.
pub async fn ensure_system_boxsets_library(pool: &PgPool) -> DbResult<(Option<LibraryRow>, bool)> {
    let db = orm_db(pool);
    let existing = find_first_boxsets_library(&db).await?;
    let has_collections = has_any_collections(&db).await?;
    if let Some(row) = existing {
        if !has_collections && is_system_boxsets_library(&row) {
            return Ok((None, false));
        }
        return Ok((Some(row), false));
    }
    if !has_collections {
        return Ok((None, false));
    }

    let tx = db.begin().await.map_err(orm_err)?;
    super::lock_int_advisory_orm(&tx, SYSTEM_BOXSETS_ADVISORY_LOCK_KEY).await?;

    if let Some(row) = find_first_boxsets_library(&tx).await? {
        tx.commit().await.map_err(orm_err)?;
        return Ok((Some(row), false));
    }

    if !has_any_collections(&tx).await? {
        tx.commit().await.map_err(orm_err)?;
        return Ok((None, false));
    }

    let model = ActiveModel {
        name: Set("合集".to_owned()),
        r#type: Set("boxsets".to_owned()),
        paths: Set(serde_json::json!([])),
        options: Set(serde_json::json!({ SYSTEM_BOXSETS_OPTION_KEY: true })),
        ..Default::default()
    };
    let created = Libraries::insert(model)
        .exec_with_returning(&tx)
        .await
        .map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok((Some(model_to_row(created)), true))
}

pub async fn get_by_id(pool: &PgPool, id: i64) -> DbResult<Option<LibraryRow>> {
    let row = Libraries::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

pub async fn insert(
    pool: &PgPool,
    name: &str,
    library_type: &str,
    paths: &JsonValue,
    options: &JsonValue,
) -> DbResult<i64> {
    insert_on(&orm_db(pool), name, library_type, paths, options).await
}

pub(super) async fn insert_on(
    conn: &impl ConnectionTrait,
    name: &str,
    library_type: &str,
    paths: &JsonValue,
    options: &JsonValue,
) -> DbResult<i64> {
    let model = ActiveModel {
        name: Set(name.to_owned()),
        r#type: Set(library_type.to_owned()),
        paths: Set(paths.clone()),
        options: Set(options.clone()),
        ..Default::default()
    };
    let res = Libraries::insert(model).exec(conn).await.map_err(orm_err)?;
    Ok(res.last_insert_id)
}

pub async fn update(
    pool: &PgPool,
    id: i64,
    name: Option<&str>,
    paths: Option<&JsonValue>,
    options: Option<&JsonValue>,
) -> DbResult<()> {
    if name.is_none() && paths.is_none() && options.is_none() {
        return Ok(());
    }
    let mut upd = Libraries::update_many().filter(Column::Id.eq(id));
    if let Some(name) = name {
        upd = upd.col_expr(Column::Name, Expr::val(name.to_owned()));
    }
    if let Some(paths) = paths {
        upd = upd.col_expr(Column::Paths, Expr::val(paths.clone()));
    }
    if let Some(options) = options {
        upd = upd.col_expr(Column::Options, Expr::val(options.clone()));
    }
    upd.exec(&orm_db(pool)).await.map_err(orm_err)?;
    Ok(())
}

pub async fn update_virtual_library(
    pool: &PgPool,
    id: i64,
    name: &str,
    collection_type: &str,
    rule: &emby_core::virtual_library::VirtualLibraryConfig,
) -> DbResult<LibraryRow> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let mut current = lock_library(&tx, id)
        .await?
        .ok_or_else(|| crate::DbError::NotFound(format!("Library {id} not found")))?;
    deletion::check_scope(&tx, &current, LibraryDeleteScope::RuleConversion).await?;
    if rule.external_list_id.is_some()
        || rule.mode == emby_core::virtual_library::VirtualLibraryMode::ExternalList
    {
        return Err(crate::DbError::ValidationError(
            "Use external list management to bind a library".into(),
        ));
    }
    emby_core::virtual_library::VirtualLibraryConfig::write_into_library_options(
        &mut current.options,
        rule,
    )
    .map_err(|e| crate::DbError::ValidationError(e.to_string()))?;
    let row = update_virtual_library_on(&tx, id, name, collection_type, current.options).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(row)
}

pub(super) async fn update_virtual_library_on(
    tx: &sea_orm::DatabaseTransaction,
    id: i64,
    name: &str,
    collection_type: &str,
    options: JsonValue,
) -> DbResult<LibraryRow> {
    Libraries::update_many()
        .col_expr(Column::Name, Expr::val(name.to_owned()))
        .col_expr(Column::Type, Expr::val(collection_type.to_owned()))
        .col_expr(Column::Paths, Expr::val(serde_json::json!([])))
        .col_expr(Column::Options, Expr::val(options))
        .filter(Column::Id.eq(id))
        .exec_with_returning(tx)
        .await
        .map_err(orm_err)?
        .pop()
        .map(model_to_row)
        .ok_or_else(|| crate::DbError::NotFound(format!("Library {id} not found")))
}

pub(super) use deletion::owns_target;

/// Merge a public options replacement with state owned by the server.
pub fn merge_library_options(previous: &JsonValue, mut replacement: JsonValue) -> JsonValue {
    let Some(options) = replacement.as_object_mut() else {
        return previous.clone();
    };
    if let Some(marker) = previous.get("LinlangEmbyImport") {
        options.insert("LinlangEmbyImport".into(), marker.clone());
    } else {
        options.remove("LinlangEmbyImport");
    }
    if let Some(system_boxsets) = previous.get(SYSTEM_BOXSETS_OPTION_KEY) {
        options.insert(SYSTEM_BOXSETS_OPTION_KEY.into(), system_boxsets.clone());
    } else {
        options.remove(SYSTEM_BOXSETS_OPTION_KEY);
    }
    let virtual_key = emby_core::virtual_library::VIRTUAL_LIBRARY_OPTION_KEY;
    if let Some(virtual_config) = previous.get(virtual_key) {
        options.insert(virtual_key.into(), virtual_config.clone());
    } else {
        options.remove(virtual_key);
    }
    if let Some(paths) = previous.get("PathInfos") {
        options.entry("PathInfos").or_insert_with(|| paths.clone());
    }
    replacement
}

async fn update_locked_on<C, F, E>(conn: &C, id: i64, mutate: F) -> Result<Option<bool>, E>
where
    E: From<crate::DbError>,
    C: ConnectionTrait,
    F: FnOnce(&LibraryRow) -> Result<Option<(Option<JsonValue>, Option<JsonValue>)>, E>,
{
    let Some(model) = Libraries::find_by_id(id)
        .lock_exclusive()
        .one(conn)
        .await
        .map_err(orm_err)?
    else {
        return Ok(None);
    };
    let row = model_to_row(model);
    let Some((paths, options)) = mutate(&row)? else {
        return Ok(Some(false));
    };
    let options = options.map(|replacement| merge_library_options(&row.options, replacement));
    if paths.is_some() || options.is_some() {
        let mut upd = Libraries::update_many().filter(Column::Id.eq(id));
        if let Some(paths) = paths {
            upd = upd.col_expr(Column::Paths, Expr::val(paths));
        }
        if let Some(options) = options {
            upd = upd.col_expr(Column::Options, Expr::val(options));
        }
        upd.exec(conn).await.map_err(orm_err)?;
    }
    Ok(Some(true))
}

/// Atomically read, mutate, and persist a library's `paths` and/or `options`
/// JSONB columns under a `FOR UPDATE` row lock inside an existing [`DbTransaction`].
pub async fn update_locked_with_tx<F, E>(
    tx: &DbTransaction,
    id: i64,
    mutate: F,
) -> Result<Option<bool>, E>
where
    E: From<crate::DbError>,
    F: FnOnce(&LibraryRow) -> Result<Option<(Option<JsonValue>, Option<JsonValue>)>, E>,
{
    update_locked_on(tx.conn(), id, mutate).await
}

/// Atomically read, mutate, and persist a library's `paths` and/or `options`
/// JSONB columns under a `FOR UPDATE` row lock.
pub async fn update_locked_with<F>(pool: &PgPool, id: i64, mutate: F) -> DbResult<Option<bool>>
where
    F: FnOnce(&LibraryRow) -> DbResult<Option<(Option<JsonValue>, Option<JsonValue>)>>,
{
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let outcome = update_locked_on(&tx, id, mutate).await?;
    if outcome == Some(true) {
        tx.commit().await.map_err(orm_err)?;
    } else {
        tx.rollback().await.map_err(orm_err)?;
    }
    Ok(outcome)
}

pub async fn touch_scan(pool: &PgPool, id: i64) -> DbResult<()> {
    Libraries::update_many()
        .col_expr(Column::LastScanAt, Expr::current_timestamp())
        .filter(Column::Id.eq(id))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn get_options_and_type_for_version(
    pool: &PgPool,
    version_id: i64,
) -> DbResult<Option<(JsonValue, String)>> {
    Libraries::find()
        .select_only()
        .columns([Column::Options, Column::Type])
        .join(JoinType::InnerJoin, Relation::MediaVersions.def())
        .filter(media_versions::Column::Id.eq(version_id))
        .into_tuple::<(JsonValue, String)>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}
