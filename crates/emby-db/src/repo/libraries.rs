//! Repository for `libraries` table.

mod deletion;

use std::collections::HashMap;

pub use deletion::{LibraryDeleteScope, delete, delete_checked};
pub(super) use deletion::{delete_checked_on, delete_unbound_target, lock_library};

use crate::error::DbResult;
use chrono::Utc;
use emby_core::library_options::canonicalize_collection_type;
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, Condition, ConnectionTrait, EntityTrait, ExprTrait, JoinType, Order, QueryFilter,
    QueryOrder, QuerySelect, RelationTrait, SelectExt, TransactionTrait,
    sea_query::{Expr, Query},
};
use serde_json::Value as JsonValue;
use sqlx::PgPool;

use crate::{
    DbTransaction,
    entities::{
        collections,
        images::{Column as ImageCol, Entity as Images},
        libraries::{ActiveModel, Column, Entity as Libraries, Model},
        media_entities, media_versions,
    },
    models::LibraryRow,
    orm::{fetch_rows, orm_db, orm_err},
    repo::images,
};

pub const SYSTEM_BOXSETS_OPTION_KEY: &str = "LinlangSystemBoxsets";
const SYSTEM_BOXSETS_ADVISORY_LOCK_KEY: i64 = 781_920_451;
pub(crate) const IS_SYSTEM_BOXSETS: &str = "LOWER(libraries.type) = 'boxsets' \
    AND (libraries.options->'LinlangSystemBoxsets' = 'true'::jsonb) IS TRUE \
    AND libraries.paths = '[]'::jsonb";

#[derive(sea_orm::FromQueryResult)]
struct LibrarySnapshot {
    #[sea_orm(nested)]
    model: Model,
    external_list_id: Option<i64>,
}

fn library_query() -> sea_orm::Select<Libraries> {
    Libraries::find().column_as(
        Expr::cust("(SELECT id FROM external_lists WHERE target_library_id=libraries.id)"),
        "external_list_id",
    )
}

fn snapshot_row(snapshot: LibrarySnapshot) -> LibraryRow {
    LibraryRow {
        external_list_id: snapshot.external_list_id,
        ..model_to_row(snapshot.model)
    }
}

fn model_to_row(m: Model) -> LibraryRow {
    LibraryRow {
        kind: m.kind,
        external_list_id: None,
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

/// Select only the work list. The indexer loads the current roots and policy
/// after it acquires the per-library scan slot.
pub async fn physical_ids(pool: &PgPool) -> DbResult<Vec<i64>> {
    Libraries::find()
        .select_only()
        .column(Column::Id)
        .filter(Column::Kind.eq("physical"))
        .order_by_asc(Column::Name)
        .order_by_asc(Column::Id)
        .into_tuple::<i64>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

/// Directory dispatch needs neither credentials in options nor list bindings.
pub async fn physical_paths(
    pool: &PgPool,
    visible: Option<&[i64]>,
) -> DbResult<Vec<(i64, JsonValue)>> {
    let mut query = Libraries::find()
        .select_only()
        .columns([Column::Id, Column::Paths])
        .filter(Column::Kind.eq("physical"));
    if let Some(ids) = visible {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        query = query.filter(crate::orm::col_in_scope(Column::Id, ids.iter().copied()));
    }
    query
        .order_by_asc(Column::Name)
        .order_by_asc(Column::Id)
        .into_tuple::<(i64, JsonValue)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

/// Source restrictions and the viewer's grants are independent. An empty
/// selection on either side must stay empty even when the other is unbounded.
pub async fn physical_sources(
    pool: &PgPool,
    sources: Option<&[i64]>,
    visible: Option<&[i64]>,
) -> DbResult<Vec<(i64, String)>> {
    physical_sources_on(&orm_db(pool), sources, visible).await
}

pub async fn physical_sources_tx(
    tx: &crate::DbTransaction,
    sources: Option<&[i64]>,
    visible: Option<&[i64]>,
) -> DbResult<Vec<(i64, String)>> {
    physical_sources_on(tx.conn(), sources, visible).await
}

async fn physical_sources_on(
    db: &impl ConnectionTrait,
    sources: Option<&[i64]>,
    visible: Option<&[i64]>,
) -> DbResult<Vec<(i64, String)>> {
    let mut query = Libraries::find()
        .select_only()
        .columns([Column::Id, Column::Type])
        .filter(Column::Kind.eq("physical"));
    for ids in [sources, visible].into_iter().flatten() {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        query = query.filter(crate::orm::col_in_scope(Column::Id, ids.iter().copied()));
    }
    query
        .order_by_asc(Column::Id)
        .into_tuple::<(i64, String)>()
        .all(db)
        .await
        .map_err(orm_err)
}

pub async fn get_all(pool: &PgPool) -> DbResult<Vec<LibraryRow>> {
    let rows = library_query()
        .order_by_asc(Column::Name)
        .order_by_asc(Column::Id)
        .into_model::<LibrarySnapshot>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(snapshot_row).collect())
}

query_result! {
    /// Displaying a library does not require its mounts, settings or external list binding.
    #[derive(Clone, Debug)]
    pub struct LibraryView {
        pub id: i64,
        pub name: String,
        pub collection_type: String,
        pub created_at: chrono::DateTime<Utc>,
        pub is_system_boxsets: bool,
        pub primary_tag: Option<String>,
    }
    #[derive(sea_orm::FromQueryResult)]
    struct LibraryViewRow;
}

impl LibraryView {
    pub fn is_boxsets(&self) -> bool {
        self.collection_type.eq_ignore_ascii_case("boxsets")
    }
}

pub async fn list_views(pool: &PgPool, load_primary: bool) -> DbResult<Vec<LibraryView>> {
    let mut query = Query::select();
    query
        .column((Libraries, Column::Id))
        .column((Libraries, Column::Name))
        .expr_as(Expr::col((Libraries, Column::Type)), "collection_type")
        .column((Libraries, Column::CreatedAt))
        .expr_as(Expr::cust(IS_SYSTEM_BOXSETS), "is_system_boxsets")
        .from(Libraries)
        .order_by((Libraries, Column::Name), Order::Asc)
        .order_by((Libraries, Column::Id), Order::Asc);
    if load_primary {
        // images_library_slot guarantees at most one match. Keep libraries without art.
        query
            .expr_as(Expr::col((Images, ImageCol::Tag)), "primary_tag")
            .join(
                JoinType::LeftJoin,
                Images,
                Condition::all()
                    .add(Expr::col((Images, ImageCol::LibraryId)).equals((Libraries, Column::Id)))
                    .add(ImageCol::ImageType.eq("Primary"))
                    .add(ImageCol::ImageIndex.eq(0)),
            );
    } else {
        query.expr_as(Expr::cust("NULL::text"), "primary_tag");
    }
    let rows = fetch_rows::<LibraryViewRow>(&orm_db(pool), &query).await?;
    Ok(rows.into_iter().map(Into::into).collect())
}

/// Cover listings only need the target identity and display fields.
pub async fn list_cover_targets(
    pool: &PgPool,
    ids: Option<&[i64]>,
) -> DbResult<Vec<(i64, String, String, bool)>> {
    let mut query = Libraries::find()
        .select_only()
        .columns([Column::Id, Column::Name, Column::Type])
        .column_as(Column::Kind.ne("physical"), "is_virtual");
    if let Some(ids) = ids {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        query = query.filter(crate::orm::col_eq_any(Column::Id, ids.to_vec()));
    } else {
        query = query.order_by_asc(Column::Name).order_by_asc(Column::Id);
    }
    query
        .into_tuple::<(i64, String, String, bool)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

/// External-list targets have their own management endpoint. Only virtual
/// records store rules here, so no membership lookup or physical roots are needed.
pub async fn list_virtual(pool: &PgPool) -> DbResult<Vec<LibraryRow>> {
    let rows = Libraries::find()
        .filter(Column::Kind.eq("virtual"))
        .order_by_asc(Column::Name)
        .order_by_asc(Column::Id)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

query_result! {
    pub struct LibraryOptionsRow {
        pub id: i64,
        pub name: String,
        pub r#type: String,
        pub kind: String,
        pub options: JsonValue,
    }

    #[derive(sea_orm::DerivePartialModel)]
    #[sea_orm(entity = "Libraries")]
    struct LibraryOptionsQueryRow;
}

pub async fn physical_options(pool: &PgPool) -> DbResult<Vec<LibraryOptionsRow>> {
    options_on(&orm_db(pool), Vec::new()).await
}

/// Include explicitly patched targets in the same snapshot so the caller can
/// distinguish an unsupported virtual library from an unknown ID.
pub async fn options_for_patch_tx(
    tx: &DbTransaction,
    patch_ids: Vec<i64>,
) -> DbResult<Vec<LibraryOptionsRow>> {
    options_on(tx.conn(), patch_ids).await
}

async fn options_on(
    db: &impl ConnectionTrait,
    patch_ids: Vec<i64>,
) -> DbResult<Vec<LibraryOptionsRow>> {
    let mut scope = sea_orm::Condition::any().add(Column::Kind.eq("physical"));
    if !patch_ids.is_empty() {
        scope = scope.add(crate::orm::col_in_scope(Column::Id, patch_ids));
    }
    Libraries::find()
        .filter(scope)
        .order_by_asc(Column::Name)
        .order_by_asc(Column::Id)
        .into_partial_model::<LibraryOptionsQueryRow>()
        .all(db)
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

/// Compare the complete old options so concurrent edits to inherited paths,
/// importer markers or other settings cannot be overwritten by a stale patch.
pub async fn update_physical_options_if_current_tx(
    tx: &DbTransaction,
    updates: &[(i64, JsonValue, JsonValue)],
) -> DbResult<()> {
    if updates.is_empty() {
        return Ok(());
    }
    let batch = updates.iter().map(|(id, previous, replacement)| {
        serde_json::json!({"id": id, "previous": previous, "replacement": replacement})
    }).collect();
    // arch-guard: allow-raw-sql(PG UPDATE FROM jsonb_to_recordset conditionally applies independent library option edits as one batch)
    let stmt = sea_orm::Statement::from_sql_and_values(
        sea_orm::DbBackend::Postgres,
        r#"UPDATE libraries l SET options = p.replacement
             FROM jsonb_to_recordset($1) AS p(id bigint, previous jsonb, replacement jsonb)
            WHERE l.id = p.id AND l.kind = 'physical' AND l.options = p.previous"#,
        [JsonValue::Array(batch).into()],
    );
    let result = tx.conn().execute_raw(stmt).await.map_err(orm_err)?;
    if result.rows_affected() != updates.len() as u64 {
        return Err(crate::DbError::Conflict(
            "Library options changed while saving enhancements".into(),
        ));
    }
    Ok(())
}

/// Resolve only the requested libraries, including their current management kind.
pub async fn kinds_by_ids(pool: &PgPool, ids: &[i64]) -> DbResult<HashMap<i64, String>> {
    if ids.is_empty() {
        return Ok(Default::default());
    }
    Ok(Libraries::find()
        .select_only()
        .columns([Column::Id, Column::Kind])
        .filter(crate::orm::col_eq_any(Column::Id, ids.to_vec()))
        .into_tuple::<(i64, String)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?
        .into_iter()
        .collect())
}

pub async fn list_ids(pool: &PgPool) -> DbResult<Vec<i64>> {
    Libraries::find()
        .select_only()
        .column(Column::Id)
        .order_by_asc(Column::Name)
        .order_by_asc(Column::Id)
        .into_tuple::<i64>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn list_ids_and_types(pool: &PgPool) -> DbResult<Vec<(i64, bool)>> {
    Libraries::find()
        .select_only()
        .column(Column::Id)
        .column_as(Expr::cust(IS_SYSTEM_BOXSETS), "is_system_boxsets")
        .order_by_asc(Column::Name)
        .order_by_asc(Column::Id)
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

pub async fn exists(pool: &PgPool, id: i64) -> DbResult<bool> {
    Libraries::find_by_id(id)
        .exists(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn get_by_ids_tx(tx: &DbTransaction, ids: &[i64]) -> DbResult<Vec<LibraryRow>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = library_query()
        .filter(crate::orm::col_in_scope(Column::Id, ids.iter().copied()))
        .into_model::<LibrarySnapshot>()
        .all(tx.conn())
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(snapshot_row).collect())
}

pub async fn get_by_id(pool: &PgPool, id: i64) -> DbResult<Option<LibraryRow>> {
    let row = library_query()
        .filter(Column::Id.eq(id))
        .into_model::<LibrarySnapshot>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(snapshot_row))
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
    let rule =
        emby_core::virtual_library::VirtualLibraryConfig::parse_from_library_options(options)
            .map_err(|err| crate::DbError::ValidationError(err.to_string()))?;
    let kind = match rule {
        None => "physical",
        Some(rule)
            if rule.mode == emby_core::virtual_library::VirtualLibraryMode::ExternalList
                || rule.external_list_id.is_some() =>
        {
            return Err(crate::DbError::ValidationError(
                "Use external list management to create this library".into(),
            ));
        }
        Some(_) => "virtual",
    };
    let model = ActiveModel {
        kind: Set(kind.to_owned()),
        name: Set(name.to_owned()),
        r#type: Set(if kind == "physical" {
            canonicalize_collection_type(library_type)
        } else {
            library_type.to_owned()
        }),
        paths: Set(paths.clone()),
        options: Set(options.clone()),
        ..Default::default()
    };
    let res = Libraries::insert(model).exec(conn).await.map_err(orm_err)?;
    Ok(res.last_insert_id)
}

pub(super) async fn create_external(
    tx: &sea_orm::DatabaseTransaction,
    name: &str,
    collection_type: &str,
) -> DbResult<i64> {
    let model = ActiveModel {
        name: Set(name.to_owned()),
        r#type: Set(collection_type.to_owned()),
        kind: Set("external".into()),
        ..Default::default()
    };
    Ok(Libraries::insert(model)
        .exec(tx)
        .await
        .map_err(orm_err)?
        .last_insert_id)
}

/// Import may adopt an unmarked physical library and rename it. Unlike the
/// public updater this operation accepts a trusted marker, but never changes
/// ownership based on an unlocked match. Claim new IDs before commit exposes them.
pub struct ImportedLibrary<'a> {
    pub expected: Option<&'a LibraryRow>,
    pub name: &'a str,
    pub library_type: &'a str,
    pub paths: &'a JsonValue,
    pub options: &'a JsonValue,
}

pub async fn upsert_imported_with<G, E>(
    pool: &PgPool,
    input: ImportedLibrary<'_>,
    merge: impl FnOnce(&LibraryRow) -> Result<JsonValue, E>,
    claim: impl FnOnce(i64) -> Result<G, E>,
) -> Result<(i64, bool, G), E>
where
    E: From<crate::DbError>,
{
    let ImportedLibrary {
        expected,
        name,
        library_type,
        paths,
        options,
    } = input;
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let (id, changed) = if let Some(expected) = expected {
        let conflict = || crate::DbError::Conflict("Library changed during import".into());
        let current = library_query()
            .filter(Column::Id.eq(expected.id))
            .lock_exclusive()
            .into_model::<LibrarySnapshot>()
            .one(&tx)
            .await
            .map_err(orm_err)?
            .map(snapshot_row)
            .ok_or_else(conflict)?;
        if current.kind != "physical"
            || current.kind != expected.kind
            || current.external_list_id.is_some()
            || is_system_boxsets_library(&current)
            || canonicalize_collection_type(&current.r#type)
                != canonicalize_collection_type(library_type)
            || current.paths != expected.paths
            || current.name != expected.name
            || current.options.get("LinlangEmbyImport") != expected.options.get("LinlangEmbyImport")
        {
            return Err(conflict().into());
        }
        let merged = merge(&current)?;
        let canonical = canonicalize_collection_type(library_type);
        let changed = current.name != name
            || current.r#type != canonical
            || current.paths != *paths
            || current.options != merged;
        if changed {
            Libraries::update_many()
                .filter(Column::Id.eq(current.id))
                .col_expr(Column::Name, Expr::val(name.to_owned()))
                .col_expr(Column::Paths, Expr::val(paths.clone()))
                .col_expr(Column::Type, Expr::val(canonical))
                .col_expr(Column::Options, Expr::val(merged))
                .exec(&tx)
                .await
                .map_err(orm_err)?;
        }
        (current.id, changed)
    } else {
        (
            insert_on(&tx, name, library_type, paths, options).await?,
            true,
        )
    };
    let guard = claim(id)?;
    tx.commit().await.map_err(orm_err)?;
    Ok((id, changed, guard))
}

pub async fn update(
    pool: &PgPool,
    id: i64,
    name: Option<&str>,
    paths: Option<&JsonValue>,
    options: Option<&JsonValue>,
) -> DbResult<bool> {
    if name.is_none() && paths.is_none() && options.is_none() {
        return Ok(false);
    }
    let mut upd = Libraries::update_many().filter(Column::Id.eq(id));
    let mut changed = sea_orm::Condition::any();
    if let Some(name) = name {
        changed = changed.add(Column::Name.ne(name));
        upd = upd.col_expr(Column::Name, Expr::val(name.to_owned()));
    }
    if let Some(paths) = paths {
        changed = changed.add(Column::Paths.ne(paths.clone()));
        upd = upd.col_expr(Column::Paths, Expr::val(paths.clone()));
    }
    if let Some(options) = options {
        changed = changed.add(Column::Options.ne(options.clone()));
        upd = upd.col_expr(Column::Options, Expr::val(options.clone()));
    }
    let outcome = upd
        .filter(changed)
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(outcome.rows_affected > 0)
}

pub async fn update_virtual_library(
    pool: &PgPool,
    id: i64,
    name: &str,
    collection_type: &str,
    rule: &emby_core::virtual_library::VirtualLibraryConfig,
) -> DbResult<(LibraryRow, bool)> {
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
    if current.name == name
        && current.r#type == collection_type
        && current.virtual_library_config()?.as_ref() == Some(rule)
    {
        tx.commit().await.map_err(orm_err)?;
        return Ok((current, false));
    }
    emby_core::virtual_library::VirtualLibraryConfig::write_into_library_options(
        &mut current.options,
        rule,
    )
    .map_err(|e| crate::DbError::ValidationError(e.to_string()))?;
    let row = update_virtual_library_on(&tx, id, name, collection_type, current.options).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok((row, true))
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
    let Some(model) = library_query()
        .filter(Column::Id.eq(id))
        .lock_exclusive()
        .into_model::<LibrarySnapshot>()
        .one(conn)
        .await
        .map_err(orm_err)?
    else {
        return Ok(None);
    };
    let row = snapshot_row(model);
    let Some((paths, options)) = mutate(&row)? else {
        return Ok(Some(false));
    };
    let paths = paths.filter(|v| v != &row.paths);
    let options = options
        .map(|replacement| merge_library_options(&row.options, replacement))
        .filter(|v| v != &row.options);
    if paths.is_none() && options.is_none() {
        return Ok(Some(false));
    }
    let mut upd = Libraries::update_many().filter(Column::Id.eq(id));
    if let Some(paths) = paths {
        upd = upd.col_expr(Column::Paths, Expr::val(paths));
    }
    if let Some(options) = options {
        upd = upd.col_expr(Column::Options, Expr::val(options));
    }
    upd.exec(conn).await.map_err(orm_err)?;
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
        .join(
            JoinType::InnerJoin,
            media_entities::Relation::Libraries.def().rev(),
        )
        .join(
            JoinType::InnerJoin,
            media_versions::Relation::MediaEntities.def().rev(),
        )
        .filter(media_versions::Column::Id.eq(version_id))
        .into_tuple::<(JsonValue, String)>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}
