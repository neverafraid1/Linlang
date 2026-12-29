//! PostgreSQL repository for Trakt & DuckLog per-user bindings and sync state.

use std::collections::HashMap;

use crate::error::{DbError, DbResult};
use crate::projections::media_item::Catalog;
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, DerivePartialModel, EntityTrait,
    ExprTrait, FromQueryResult, JoinType, QueryFilter, QueryOrder, QuerySelect, QueryTrait,
    RelationTrait, TransactionTrait,
    prelude::DateTimeWithTimeZone,
    sea_query::{Alias, Expr, LockType, OnConflict, Query},
};
use serde_json::{Value as JsonValue, json};
use sqlx::PgPool;
use uuid::Uuid;

pub use super::playstate::{RemoteResumeUpdate, RemoteUnwatchedUpdate, RemoteWatchedUpdate};
use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        scrobble_excluded_libraries as exclusions,
        user_item_data::{Column as UidCol, Entity as UserItemData},
        user_scrobble_accounts::{
            ActiveModel as AccountActiveModel, Column as AccCol, Entity as UserScrobbleAccounts,
            Model as AccountModel, Relation as AccRel,
        },
        users::{Column as UserCol, Entity as Users},
    },
    models::UserScrobbleAccountRow,
    orm::{col_eq_any, col_in_scope, fetch_values, orm_db, orm_err},
    repo::{
        VisibilityPolicy,
        locks::{lock_id_exists, pin_libraries_ordered},
        seaorm_visibility_condition,
        user_data_key::resolve_version_content_ids_locked_orm,
    },
};

#[derive(Debug, Clone)]
pub struct ScrobbleAccountOptionsUpdate {
    pub enabled: bool,
    pub scrobble_enabled: bool,
    pub sync_manual_playstate: bool,
    pub sync_favorites: bool,
    pub sync_collection: bool,
    pub import_watched_enabled: bool,
    pub import_playback_progress: bool,
    pub skip_unwatched_import: bool,
    pub excluded_library_ids: Vec<i64>,
}

query_result! {
    /// Resolved media target for real-time scrobble / manual playstate / favorite delivery.
    #[derive(Debug, Clone)]
    pub struct ScrobbleMediaTarget {
        pub version_id: i64,
        pub entity_type: String,
        pub library_id: i64,
        pub content_id: i64,
        pub name: String,
        pub production_year: Option<i32>,
        pub provider_ids: JsonValue,
        pub season_number: Option<i32>,
        pub episode_number: Option<i32>,
        pub episode_end_number: Option<i32>,
        pub media_path: Option<String>,
        pub series_name: Option<String>,
        pub series_year: Option<i32>,
        pub series_provider_ids: Option<JsonValue>,
        pub run_time_ticks: Option<i64>,
    }

    #[derive(FromQueryResult)]
    struct ScrobbleMediaTargetQueryRow;
}

query_result! {
    /// Deduplicated local movie candidate for Pull/Push synchronization.
    ///
    /// Intentionally omits heavy `media_versions.media_streams` JSONB so regular
    /// watched/resume syncs never read or deserialize TOAST stream payloads across
    /// the movie catalog; Trakt Collection export fetches technical specs lazily
    /// via [`get_movie_collection_media_by_versions`] only for missing items.
    #[derive(Debug, Clone)]
    pub struct SyncableMovieRow {
        pub version_id: i64,
        pub library_id: i64,
        pub content_id: i64,
        pub name: String,
        pub production_year: Option<i32>,
        pub provider_ids: JsonValue,
        pub run_time_ticks: Option<i64>,
        pub played: bool,
        pub play_count: i32,
        pub last_played_date: Option<DateTime<Utc>>,
        pub playback_position_ticks: i64,
        pub playback_position_updated_at: Option<DateTime<Utc>>,
    }

    #[derive(FromQueryResult)]
    struct SyncableMovieQueryRow;
}

query_result! {
    /// On-demand technical stream metadata fetched only for movies missing from a
    /// user's remote Trakt Collection.
    #[derive(Debug, Clone)]
    pub struct MovieCollectionMediaRow {
        pub id: i64,
        pub width: Option<i32>,
        pub height: Option<i32>,
        pub media_streams: JsonValue,
    }

    #[derive(DerivePartialModel)]
    #[sea_orm(entity = "MediaVersions")]
    struct MovieCollectionMediaQueryRow;
}

query_result! {
    /// Deduplicated local episode candidate for Pull/Push synchronization.
    #[derive(Debug, Clone)]
    pub struct SyncableEpisodeRow {
        pub version_id: i64,
        pub library_id: i64,
        pub content_id: i64,
        pub name: String,
        pub season_number: Option<i32>,
        pub episode_number: Option<i32>,
        pub episode_end_number: Option<i32>,
        pub media_path: Option<String>,
        pub series_name: Option<String>,
        pub series_year: Option<i32>,
        pub series_provider_ids: Option<JsonValue>,
        pub episode_provider_ids: JsonValue,
        pub run_time_ticks: Option<i64>,
        pub played: bool,
        pub play_count: i32,
        pub last_played_date: Option<DateTime<Utc>>,
        pub playback_position_ticks: i64,
        pub playback_position_updated_at: Option<DateTime<Utc>>,
    }

    #[derive(FromQueryResult)]
    struct SyncableEpisodeQueryRow;
}

query_result! {
    /// Deduplicated local series candidate (e.g. Trakt Collection diff).
    #[derive(Debug, Clone)]
    pub struct SyncableSeriesRow {
        pub version_id: i64,
        pub library_id: i64,
        pub content_id: i64,
        pub name: String,
        pub production_year: Option<i32>,
        pub provider_ids: JsonValue,
    }

    #[derive(FromQueryResult)]
    struct SyncableSeriesQueryRow;
}

/// A stale operation must stop, even when the replacement has the same tokens.
#[derive(Debug)]
pub enum BindingWriteError {
    StaleBinding,
    Database(DbError),
}

impl From<DbError> for BindingWriteError {
    fn from(err: DbError) -> Self {
        Self::Database(err)
    }
}

fn require_binding(affected: u64) -> Result<(), BindingWriteError> {
    match affected {
        0 => Err(BindingWriteError::StaleBinding),
        _ => Ok(()),
    }
}

const EPISODE_END_NUMBER_SQL: &str = "CASE \
    WHEN length(media_entities.extra_data->>'IndexNumberEnd') BETWEEN 1 AND 6 \
     AND (media_entities.extra_data->>'IndexNumberEnd') ~ '^[0-9]+$' \
    THEN (media_entities.extra_data->>'IndexNumberEnd')::int4 \
    ELSE NULL \
END";

const NEXTVAL_BINDING_SEQ_SQL: &str =
    "nextval('public.user_scrobble_accounts_binding_version_seq')";

#[derive(FromQueryResult)]
struct AccountSnapshot {
    #[sea_orm(nested)]
    account: AccountModel,
    excluded_library_ids: Vec<i64>,
}

// Read options and exclusions from one statement snapshot. Mixing a binding
// from an older revision with a later scope could send a now excluded title.
fn accounts() -> sea_orm::Select<UserScrobbleAccounts> {
    UserScrobbleAccounts::find().column_as(Expr::cust(
        "ARRAY(SELECT x.library_id FROM scrobble_excluded_libraries x
          WHERE x.user_id=user_scrobble_accounts.user_id AND x.provider=user_scrobble_accounts.provider
          ORDER BY x.library_id)"),"excluded_library_ids")
}

async fn excluded_libraries(
    tx: &DatabaseTransaction,
    user_id: Uuid,
    provider: &str,
) -> DbResult<Vec<i64>> {
    use exclusions::Column as Ex;
    exclusions::Entity::find()
        .select_only()
        .column(Ex::LibraryId)
        .filter(Ex::UserId.eq(user_id))
        .filter(Ex::Provider.eq(provider))
        .order_by_asc(Ex::LibraryId)
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)
}

fn account_model_to_row(
    AccountSnapshot {
        account: m,
        excluded_library_ids,
    }: AccountSnapshot,
) -> UserScrobbleAccountRow {
    UserScrobbleAccountRow {
        user_id: m.user_id,
        provider: m.provider,
        enabled: m.enabled,
        remote_username: m.remote_username,
        access_token: m.access_token,
        refresh_token: m.refresh_token,
        token_expires_at: m.token_expires_at.with_timezone(&Utc),
        scrobble_enabled: m.scrobble_enabled,
        sync_manual_playstate: m.sync_manual_playstate,
        sync_favorites: m.sync_favorites,
        sync_collection: m.sync_collection,
        import_watched_enabled: m.import_watched_enabled,
        import_playback_progress: m.import_playback_progress,
        skip_unwatched_import: m.skip_unwatched_import,
        excluded_library_ids,
        binding_version: m.binding_version,
        last_activities: m.last_activities,
        last_etags: m.last_etags,
        last_sync_at: m.last_sync_at.map(|dt| dt.with_timezone(&Utc)),
        last_error: m.last_error,
        created_at: m.created_at.with_timezone(&Utc),
        updated_at: m.updated_at.with_timezone(&Utc),
    }
}

fn active_account_condition() -> Condition {
    Condition::all()
        .add(AccCol::Enabled.eq(true))
        .add(super::users::active_user())
}

pub async fn get(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
) -> DbResult<Option<UserScrobbleAccountRow>> {
    let db = orm_db(pool);
    let row = accounts()
        .filter(AccCol::UserId.eq(user_id))
        .filter(AccCol::Provider.eq(provider))
        .into_model::<AccountSnapshot>()
        .one(&db)
        .await
        .map_err(orm_err)?;
    Ok(row.map(account_model_to_row))
}

/// Outbound work must stop as soon as the local user is disabled, including
/// work already queued before the observer cache processed the policy change.
pub async fn get_for_active_user(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
) -> DbResult<Option<UserScrobbleAccountRow>> {
    let row = accounts()
        .join(JoinType::InnerJoin, AccRel::Users.def())
        .filter(super::users::active_user())
        .filter(AccCol::UserId.eq(user_id))
        .filter(AccCol::Provider.eq(provider))
        .into_model::<AccountSnapshot>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(account_model_to_row))
}

/// Lists all enabled accounts whose owning Linlang user is NOT disabled.
pub async fn list_enabled_active(pool: &PgPool) -> DbResult<Vec<UserScrobbleAccountRow>> {
    active_accounts(pool, Condition::all()).await
}

pub async fn list_enabled_active_by_user(
    pool: &PgPool,
    user_id: Uuid,
) -> DbResult<Vec<UserScrobbleAccountRow>> {
    active_accounts(pool, Condition::all().add(AccCol::UserId.eq(user_id))).await
}

async fn active_accounts(pool: &PgPool, scope: Condition) -> DbResult<Vec<UserScrobbleAccountRow>> {
    let rows = accounts()
        .join(JoinType::InnerJoin, AccRel::Users.def())
        .filter(active_account_condition())
        .filter(scope)
        .order_by_asc(AccCol::UserId)
        .order_by_asc(AccCol::Provider)
        .into_model::<AccountSnapshot>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(account_model_to_row).collect())
}

pub async fn list_active_user_ids(pool: &PgPool) -> DbResult<Vec<Uuid>> {
    let db = orm_db(pool);
    UserScrobbleAccounts::find()
        .join(JoinType::InnerJoin, AccRel::Users.def())
        .filter(active_account_condition())
        .select_only()
        .column(AccCol::UserId)
        .distinct()
        .into_tuple::<Uuid>()
        .all(&db)
        .await
        .map_err(orm_err)
}

/// Lists all enabled accounts for a specific provider whose owning Linlang user is NOT disabled.
pub async fn list_enabled_active_by_provider(
    pool: &PgPool,
    provider: &str,
) -> DbResult<Vec<UserScrobbleAccountRow>> {
    active_accounts(pool, Condition::all().add(AccCol::Provider.eq(provider))).await
}

/// Inserts or updates OAuth tokens on initial connect or re-authorization.
/// Preserves existing user sync toggles while re-enabling the account and
/// clearing incremental sync cursors (`last_activities` / `last_etags`) so
/// the next pull cleanly matches the newly bound remote account.
pub async fn upsert_tokens(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
    remote_username: Option<&str>,
    access_token: &str,
    refresh_token: &str,
    token_expires_at: DateTime<Utc>,
) -> DbResult<UserScrobbleAccountRow> {
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    let saved = UserScrobbleAccounts::insert(AccountActiveModel {
        user_id: Set(user_id),
        provider: Set(provider.to_owned()),
        enabled: Set(true),
        remote_username: Set(remote_username.map(str::to_owned)),
        access_token: Set(access_token.to_owned()),
        refresh_token: Set(refresh_token.to_owned()),
        token_expires_at: Set(DateTimeWithTimeZone::from(token_expires_at)),
        last_activities: Set(json!({})),
        last_etags: Set(json!({})),
        last_error: Set(None),
        ..Default::default()
    })
    .on_conflict(
        OnConflict::columns([AccCol::UserId, AccCol::Provider])
            .update_columns([
                AccCol::Enabled,
                AccCol::RemoteUsername,
                AccCol::AccessToken,
                AccCol::RefreshToken,
                AccCol::TokenExpiresAt,
                AccCol::LastActivities,
                AccCol::LastEtags,
                AccCol::LastError,
            ])
            // Allocate a fresh sequence number under the conflict lock so a
            // delayed upsert cannot install an earlier proposed version.
            .value(AccCol::BindingVersion, Expr::cust(NEXTVAL_BINDING_SEQ_SQL))
            .value(
                AccCol::LastSyncAt,
                Expr::val(Option::<DateTimeWithTimeZone>::None),
            )
            .value(AccCol::UpdatedAt, Expr::current_timestamp())
            .to_owned(),
    )
    .exec_with_returning(&tx)
    .await
    .map_err(orm_err)?;
    let excluded_library_ids = excluded_libraries(&tx, user_id, provider).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(account_model_to_row(AccountSnapshot {
        account: saved,
        excluded_library_ids,
    }))
}

/// Atomically persists rotated tokens ONLY if `refresh_token` still matches
/// `expected_refresh_token`, preventing a stale refresh from overwriting a
/// concurrent rebind or resurrecting a disconnected account. A reused token
/// is insufficient without the same enabled binding version.
#[allow(clippy::too_many_arguments)]
pub async fn update_tokens_if_refresh_matches(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
    expected_binding_version: i64,
    expected_refresh_token: &str,
    new_access_token: &str,
    new_refresh_token: &str,
    new_expires_at: DateTime<Utc>,
) -> Result<(), BindingWriteError> {
    let rows = UserScrobbleAccounts::update_many()
        .col_expr(AccCol::AccessToken, Expr::val(new_access_token.to_owned()))
        .col_expr(
            AccCol::RefreshToken,
            Expr::val(new_refresh_token.to_owned()),
        )
        .col_expr(
            AccCol::TokenExpiresAt,
            Expr::val(DateTimeWithTimeZone::from(new_expires_at)),
        )
        .col_expr(AccCol::LastError, Expr::val(Option::<String>::None))
        .col_expr(AccCol::UpdatedAt, Expr::current_timestamp())
        .filter(AccCol::UserId.eq(user_id))
        .filter(AccCol::Provider.eq(provider))
        .filter(AccCol::RefreshToken.eq(expected_refresh_token))
        .filter(AccCol::BindingVersion.eq(expected_binding_version))
        .filter(AccCol::Enabled.eq(true))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    require_binding(rows.rows_affected)
}

/// Changes to the import scope invalidate the cursors of the locked binding.
pub async fn update_options(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
    expected_binding_version: i64,
    options: &ScrobbleAccountOptionsUpdate,
) -> Result<UserScrobbleAccountRow, BindingWriteError> {
    let sync_collection = if provider == "ducklog" {
        false
    } else {
        options.sync_collection
    };
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;

    let current = UserScrobbleAccounts::find_by_id((user_id, provider.to_owned()))
        .filter(AccCol::BindingVersion.eq(expected_binding_version))
        .lock_exclusive()
        .one(&tx)
        .await
        .map_err(orm_err)?
        .ok_or(BindingWriteError::StaleBinding)?;

    let mut excluded_library_ids = options.excluded_library_ids.clone();
    excluded_library_ids.sort_unstable();
    excluded_library_ids.dedup();
    let changed = excluded_libraries(&tx, user_id, provider).await? != excluded_library_ids;
    if changed {
        use exclusions::Column as Ex;
        let pinned = pin_libraries_ordered(&tx, &excluded_library_ids).await?;
        if pinned.len() != excluded_library_ids.len() {
            return Err(DbError::ValidationError("Unknown excluded library".into()).into());
        }
        exclusions::Entity::delete_many()
            .filter(Ex::UserId.eq(user_id))
            .filter(Ex::Provider.eq(provider))
            .exec(&tx)
            .await
            .map_err(orm_err)?;
        if !excluded_library_ids.is_empty() {
            exclusions::Entity::insert_many(excluded_library_ids.iter().map(|&id| {
                exclusions::ActiveModel {
                    user_id: Set(user_id),
                    provider: Set(provider.to_owned()),
                    library_id: Set(id),
                }
            }))
            .exec_without_returning(&tx)
            .await
            .map_err(orm_err)?;
        }
    }
    let options_changed = current.enabled != options.enabled
        || current.scrobble_enabled != options.scrobble_enabled
        || current.sync_manual_playstate != options.sync_manual_playstate
        || current.sync_favorites != options.sync_favorites
        || current.sync_collection != sync_collection
        || current.import_watched_enabled != options.import_watched_enabled
        || current.import_playback_progress != options.import_playback_progress
        || current.skip_unwatched_import != options.skip_unwatched_import
        || changed;

    if !options_changed {
        tx.commit().await.map_err(orm_err)?;
        return Ok(account_model_to_row(AccountSnapshot {
            account: current,
            excluded_library_ids,
        }));
    }
    let reset_cursors = changed
        || (!current.import_watched_enabled && options.import_watched_enabled)
        || (!current.import_playback_progress && options.import_playback_progress)
        || (current.skip_unwatched_import && !options.skip_unwatched_import);

    let mut upd = UserScrobbleAccounts::update_many()
        .col_expr(AccCol::Enabled, Expr::val(options.enabled))
        .col_expr(AccCol::ScrobbleEnabled, Expr::val(options.scrobble_enabled))
        .col_expr(
            AccCol::SyncManualPlaystate,
            Expr::val(options.sync_manual_playstate),
        )
        .col_expr(AccCol::SyncFavorites, Expr::val(options.sync_favorites))
        .col_expr(AccCol::SyncCollection, Expr::val(sync_collection))
        .col_expr(
            AccCol::ImportWatchedEnabled,
            Expr::val(options.import_watched_enabled),
        )
        .col_expr(
            AccCol::ImportPlaybackProgress,
            Expr::val(options.import_playback_progress),
        )
        .col_expr(
            AccCol::SkipUnwatchedImport,
            Expr::val(options.skip_unwatched_import),
        )
        .col_expr(AccCol::UpdatedAt, Expr::current_timestamp());

    if reset_cursors {
        upd = upd
            .col_expr(AccCol::LastActivities, Expr::val(json!({})))
            .col_expr(AccCol::LastEtags, Expr::val(json!({})));
    }
    let updated = upd
        .col_expr(AccCol::BindingVersion, Expr::cust(NEXTVAL_BINDING_SEQ_SQL))
        .filter(AccCol::UserId.eq(user_id))
        .filter(AccCol::Provider.eq(provider))
        .filter(AccCol::BindingVersion.eq(expected_binding_version))
        .exec_with_returning(&tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .next()
        .ok_or(BindingWriteError::StaleBinding)?;

    tx.commit().await.map_err(orm_err)?;
    Ok(account_model_to_row(AccountSnapshot {
        account: updated,
        excluded_library_ids,
    }))
}

#[allow(clippy::too_many_arguments)]
pub async fn update_sync_state(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
    expected_binding_version: i64,
    last_activities: &JsonValue,
    last_etags: &JsonValue,
    last_sync_at: DateTime<Utc>,
    last_error: Option<&str>,
) -> Result<(), BindingWriteError> {
    let db = orm_db(pool);
    let mut upd = UserScrobbleAccounts::update_many()
        .col_expr(AccCol::LastActivities, Expr::val(last_activities.clone()))
        .col_expr(AccCol::LastEtags, Expr::val(last_etags.clone()))
        .col_expr(AccCol::LastError, Expr::val(last_error.map(str::to_owned)))
        .col_expr(AccCol::UpdatedAt, Expr::current_timestamp());

    if last_error.is_none() {
        upd = upd.col_expr(
            AccCol::LastSyncAt,
            Expr::val(Some(DateTimeWithTimeZone::from(last_sync_at))),
        );
    }

    let res = upd
        .filter(AccCol::UserId.eq(user_id))
        .filter(AccCol::Provider.eq(provider))
        .filter(AccCol::BindingVersion.eq(expected_binding_version))
        .filter(AccCol::Enabled.eq(true))
        .exec(&db)
        .await
        .map_err(orm_err)?;
    require_binding(res.rows_affected)
}

pub async fn record_error(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
    expected_binding_version: i64,
    error: Option<&str>,
) -> Result<(), BindingWriteError> {
    let db = orm_db(pool);
    let res = UserScrobbleAccounts::update_many()
        .col_expr(AccCol::LastError, Expr::val(error.map(str::to_owned)))
        .col_expr(AccCol::UpdatedAt, Expr::current_timestamp())
        .filter(AccCol::UserId.eq(user_id))
        .filter(AccCol::Provider.eq(provider))
        .filter(AccCol::BindingVersion.eq(expected_binding_version))
        .filter(AccCol::Enabled.eq(true))
        .exec(&db)
        .await
        .map_err(orm_err)?;
    require_binding(res.rows_affected)
}

/// Disables an account after an unrecoverable OAuth `invalid_grant` error so
/// background delivery stops hammering refresh until the user re-authorizes.
pub async fn disable_with_error(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
    expected_binding_version: i64,
    expected_refresh_token: &str,
    error: &str,
) -> Result<(), BindingWriteError> {
    let db = orm_db(pool);
    let res = UserScrobbleAccounts::update_many()
        .col_expr(AccCol::Enabled, Expr::val(false))
        .col_expr(AccCol::BindingVersion, Expr::cust(NEXTVAL_BINDING_SEQ_SQL))
        .col_expr(AccCol::LastError, Expr::val(Some(error.to_owned())))
        .col_expr(AccCol::UpdatedAt, Expr::current_timestamp())
        .filter(AccCol::UserId.eq(user_id))
        .filter(AccCol::Provider.eq(provider))
        .filter(AccCol::BindingVersion.eq(expected_binding_version))
        .filter(AccCol::Enabled.eq(true))
        .filter(AccCol::RefreshToken.eq(expected_refresh_token))
        .exec(&db)
        .await
        .map_err(orm_err)?;
    require_binding(res.rows_affected)
}

/// Revoke exactly the token of the row removed by this disconnect.
pub async fn delete_returning_token(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
) -> DbResult<Option<String>> {
    let delete = Query::delete()
        .from_table(UserScrobbleAccounts)
        .and_where(AccCol::UserId.eq(user_id))
        .and_where(AccCol::Provider.eq(provider))
        .returning_col(AccCol::AccessToken)
        .take();
    orm_db(pool)
        .query_one(&delete)
        .await
        .map_err(orm_err)?
        .map(|row| row.try_get_by_index(0).map_err(orm_err))
        .transpose()
}

/// Batch-resolves media targets for real-time scrobble / manual playstate /
/// favorite events from `media_versions.id`. Joins parent `Series` via
/// `ep_ent.series_id -> series_ver.id -> series_ent.id`.
pub async fn resolve_media_targets(
    pool: &PgPool,
    version_ids: &[i64],
) -> DbResult<Vec<ScrobbleMediaTarget>> {
    if version_ids.is_empty() {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
    let se = Alias::new("se");

    let mut select = MediaVersions::find()
        .select_only()
        .column_as(VerCol::Id, "version_id")
        .column_as(EntCol::Type, "entity_type")
        .column(EntCol::LibraryId)
        .column_as(EntCol::ContentId, "content_id")
        .column(EntCol::Name)
        .column(EntCol::ProductionYear)
        .expr(Expr::col((MediaEntities, Catalog::ProviderIds)))
        .column_as(
            Expr::col((MediaEntities, Catalog::ParentIndexNumber)),
            "season_number",
        )
        .column_as(EntCol::IndexNumber, "episode_number")
        .column_as(Expr::cust(EPISODE_END_NUMBER_SQL), "episode_end_number")
        .column_as(VerCol::Path, "media_path")
        .column_as(Expr::col((se.clone(), EntCol::Name)), "series_name")
        .column_as(
            Expr::col((se.clone(), EntCol::ProductionYear)),
            "series_year",
        )
        .column_as(
            Expr::col((se.clone(), Catalog::ProviderIds)),
            "series_provider_ids",
        )
        .column(VerCol::RunTimeTicks)
        .filter(col_eq_any(VerCol::Id, version_ids.to_vec()));

    QueryTrait::query(&mut select)
        .join_as(
            JoinType::InnerJoin,
            Catalog::Table,
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .join_as(
            JoinType::LeftJoin,
            Catalog::Table,
            se.clone(),
            Expr::col((se, EntCol::Id)).equals((MediaEntities, Catalog::SeriesEntityId)),
        );

    select
        .into_model::<ScrobbleMediaTargetQueryRow>()
        .all(&db)
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

/// Lists deduplicated local movies accessible to `user_id` under their
/// `UserAccessContext` (visible libraries minus excluded libraries, parental
/// rating limit, and tag policy). Deduplicates by `content_id` AFTER
/// applying library/policy filters so cross-library copies and multi-version
/// files collapse to one canonical sync candidate.
#[allow(clippy::too_many_arguments)]
pub async fn list_syncable_movies(
    pool: &PgPool,
    user_id: Uuid,
    effective_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
) -> DbResult<Vec<SyncableMovieRow>> {
    list_syncable_movies_impl(
        pool,
        user_id,
        effective_library_ids,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        None,
    )
    .await
}

/// Lists deduplicated local movies matching any entity owning `version_ids`
/// (even if a non-primary sibling version ID was supplied).
#[allow(clippy::too_many_arguments)]
pub async fn list_syncable_movies_by_versions(
    pool: &PgPool,
    user_id: Uuid,
    effective_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    version_ids: &[i64],
) -> DbResult<Vec<SyncableMovieRow>> {
    list_syncable_movies_impl(
        pool,
        user_id,
        effective_library_ids,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        Some(version_ids),
    )
    .await
}

/// Lists deduplicated local episodes accessible to `user_id` under their
/// `UserAccessContext`. Joins parent Series via `e.series_id -> sv.id -> se.id`.
#[allow(clippy::too_many_arguments)]
pub async fn list_syncable_episodes(
    pool: &PgPool,
    user_id: Uuid,
    effective_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
) -> DbResult<Vec<SyncableEpisodeRow>> {
    list_syncable_episodes_impl(
        pool,
        user_id,
        effective_library_ids,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        None,
    )
    .await
}

/// Lists deduplicated local episodes matching any entity owning `version_ids`
/// (even if a non-primary sibling version ID was supplied).
#[allow(clippy::too_many_arguments)]
pub async fn list_syncable_episodes_by_versions(
    pool: &PgPool,
    user_id: Uuid,
    effective_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    version_ids: &[i64],
) -> DbResult<Vec<SyncableEpisodeRow>> {
    list_syncable_episodes_impl(
        pool,
        user_id,
        effective_library_ids,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        Some(version_ids),
    )
    .await
}

fn attach_primary_version_and_user_data_joins<E: EntityTrait>(
    select: &mut sea_orm::Select<E>,
    user_id: Uuid,
) {
    QueryTrait::query(select)
        .join(
            JoinType::InnerJoin,
            MediaVersions,
            Expr::col((VerCol::Id.entity_name(), VerCol::Id)).equals((
                EntCol::PrimaryVersionId.entity_name(),
                EntCol::PrimaryVersionId,
            )),
        )
        .join(
            JoinType::LeftJoin,
            UserItemData,
            Condition::all().add(UidCol::UserId.eq(user_id)).add(
                Expr::col((UidCol::ContentId.entity_name(), UidCol::ContentId))
                    .equals((EntCol::ContentId.entity_name(), EntCol::ContentId)),
            ),
        );
}

fn apply_syncable_entity_filters(
    mut select: sea_orm::Select<MediaEntities>,
    item_type: Expr,
    effective_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    version_ids: Option<&[i64]>,
) -> sea_orm::Select<MediaEntities> {
    QueryTrait::query(&mut select)
        .from_clear()
        .from_as(Catalog::Table, MediaEntities);
    select = select
        // Fixed type literals let generic plans use the catalog and episode partial indexes.
        .filter(Expr::col((MediaEntities, EntCol::Type)).eq(item_type))
        .filter(EntCol::PrimaryVersionId.is_not_null())
        .filter(col_in_scope(
            EntCol::LibraryId,
            effective_library_ids.iter().copied(),
        ))
        .filter(seaorm_visibility_condition(
            "media_entities",
            VisibilityPolicy {
                parental_rating_limit,
                blocked_tags: policy_tags,
                tag_blocking_mode_inclusive: policy_inclusive,
            },
        ));
    if let Some(vids) = version_ids {
        let entity_subquery = Query::select()
            .column(VerCol::EntityId)
            .from(MediaVersions)
            .and_where(col_eq_any(VerCol::Id, vids.to_vec()))
            .to_owned();
        select = select.filter(EntCol::Id.in_subquery(entity_subquery));
    }
    select
        .order_by_asc(EntCol::ContentId)
        .order_by_asc(EntCol::DateCreated)
        .order_by_asc(EntCol::Id)
}

#[allow(clippy::too_many_arguments)]
async fn list_syncable_movies_impl(
    pool: &PgPool,
    user_id: Uuid,
    effective_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    version_ids: Option<&[i64]>,
) -> DbResult<Vec<SyncableMovieRow>> {
    if effective_library_ids.is_empty() || version_ids.is_some_and(<[i64]>::is_empty) {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
    let mut select = MediaEntities::find()
        .select_only()
        .distinct_on([(EntCol::ContentId.entity_name(), EntCol::ContentId)])
        .column_as(VerCol::Id, "version_id")
        .column(EntCol::LibraryId)
        .column_as(EntCol::ContentId, "content_id")
        .column(EntCol::Name)
        .column(EntCol::ProductionYear)
        .expr(Expr::col((MediaEntities, Catalog::ProviderIds)))
        .column(VerCol::RunTimeTicks)
        .column_as(
            Expr::cust("COALESCE(user_item_data.played, FALSE)"),
            "played",
        )
        .column_as(
            Expr::cust("COALESCE(user_item_data.play_count, 0)"),
            "play_count",
        )
        .column(UidCol::LastPlayedDate)
        .column_as(
            Expr::cust("COALESCE(user_item_data.playback_position_ticks, 0)"),
            "playback_position_ticks",
        )
        .column(UidCol::PlaybackPositionUpdatedAt);

    attach_primary_version_and_user_data_joins(&mut select, user_id);
    let select = apply_syncable_entity_filters(
        select,
        Expr::Constant("Movie".into()),
        effective_library_ids,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        version_ids,
    );

    let rows = select
        .into_model::<SyncableMovieQueryRow>()
        .all(&db)
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(Into::into).collect())
}

/// Fetches `(width, height, media_streams)` ONLY for the specific `version_ids`
/// missing from a user's Trakt Collection so routine syncs skip heavy JSONB.
pub async fn get_movie_collection_media_by_versions(
    pool: &PgPool,
    version_ids: &[i64],
) -> DbResult<HashMap<i64, MovieCollectionMediaRow>> {
    if version_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let db = orm_db(pool);
    let rows = MediaVersions::find()
        .filter(col_eq_any(VerCol::Id, version_ids.to_vec()))
        .into_partial_model::<MovieCollectionMediaQueryRow>()
        .all(&db)
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(|r| (r.id, r.into())).collect())
}

#[allow(clippy::too_many_arguments)]
async fn list_syncable_episodes_impl(
    pool: &PgPool,
    user_id: Uuid,
    effective_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    version_ids: Option<&[i64]>,
) -> DbResult<Vec<SyncableEpisodeRow>> {
    if effective_library_ids.is_empty() || version_ids.is_some_and(<[i64]>::is_empty) {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
    let se = Alias::new("se");

    let mut select = MediaEntities::find()
        .select_only()
        .distinct_on([(EntCol::ContentId.entity_name(), EntCol::ContentId)])
        .column_as(VerCol::Id, "version_id")
        .column(EntCol::LibraryId)
        .column_as(EntCol::ContentId, "content_id")
        .column(EntCol::Name)
        .column_as(
            Expr::col((MediaEntities, Catalog::ParentIndexNumber)),
            "season_number",
        )
        .column_as(EntCol::IndexNumber, "episode_number")
        .column_as(Expr::cust(EPISODE_END_NUMBER_SQL), "episode_end_number")
        .column_as(VerCol::Path, "media_path")
        .column_as(Expr::col((se.clone(), EntCol::Name)), "series_name")
        .column_as(
            Expr::col((se.clone(), EntCol::ProductionYear)),
            "series_year",
        )
        .column_as(
            Expr::col((se.clone(), Catalog::ProviderIds)),
            "series_provider_ids",
        )
        .column_as(
            Expr::col((MediaEntities, Catalog::ProviderIds)),
            "episode_provider_ids",
        )
        .column(VerCol::RunTimeTicks)
        .column_as(
            Expr::cust("COALESCE(user_item_data.played, FALSE)"),
            "played",
        )
        .column_as(
            Expr::cust("COALESCE(user_item_data.play_count, 0)"),
            "play_count",
        )
        .column(UidCol::LastPlayedDate)
        .column_as(
            Expr::cust("COALESCE(user_item_data.playback_position_ticks, 0)"),
            "playback_position_ticks",
        )
        .column(UidCol::PlaybackPositionUpdatedAt);

    attach_primary_version_and_user_data_joins(&mut select, user_id);
    QueryTrait::query(&mut select).join_as(
        JoinType::LeftJoin,
        Catalog::Table,
        se.clone(),
        Expr::col((se, EntCol::Id)).equals((MediaEntities, Catalog::SeriesEntityId)),
    );

    let select = apply_syncable_entity_filters(
        select,
        Expr::Constant("Episode".into()),
        effective_library_ids,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        version_ids,
    );

    let rows = select
        .into_model::<SyncableEpisodeQueryRow>()
        .all(&db)
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(Into::into).collect())
}

/// Lists deduplicated local series accessible to `user_id` (used for Trakt Collection export).
pub async fn list_syncable_series(
    pool: &PgPool,
    effective_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
) -> DbResult<Vec<SyncableSeriesRow>> {
    if effective_library_ids.is_empty() {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
    let mut select = MediaEntities::find()
        .select_only()
        .distinct_on([(EntCol::ContentId.entity_name(), EntCol::ContentId)])
        .column_as(VerCol::Id, "version_id")
        .column(EntCol::LibraryId)
        .column_as(EntCol::ContentId, "content_id")
        .column(EntCol::Name)
        .column(EntCol::ProductionYear)
        .expr(Expr::col((MediaEntities, Catalog::ProviderIds)));

    QueryTrait::query(&mut select).join(
        JoinType::InnerJoin,
        MediaVersions,
        Expr::col((VerCol::Id.entity_name(), VerCol::Id)).equals((
            EntCol::PrimaryVersionId.entity_name(),
            EntCol::PrimaryVersionId,
        )),
    );

    let select = apply_syncable_entity_filters(
        select,
        Expr::Constant("Series".into()),
        effective_library_ids,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        None,
    );

    select
        .into_model::<SyncableSeriesQueryRow>()
        .all(&db)
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

/// Lock the user before the binding, then libraries, versions and entities. User deletion
/// locks the parent before cascading to the binding, so waiting for the
/// user_item_data foreign key check to lock the parent can deadlock.
async fn lock_matching_updates<'a, T>(
    tx: &DatabaseTransaction,
    user_id: Uuid,
    provider: &str,
    expected_binding_version: i64,
    updates: &'a [T],
    identity: impl Fn(&T) -> (i64, i64),
) -> Result<Vec<&'a T>, BindingWriteError> {
    if !lock_id_exists(tx, Users, UserCol::Id, user_id, LockType::KeyShare).await? {
        return Err(BindingWriteError::StaleBinding);
    }

    UserScrobbleAccounts::find_by_id((user_id, provider.to_owned()))
        .filter(AccCol::BindingVersion.eq(expected_binding_version))
        .filter(AccCol::Enabled.eq(true))
        .lock_shared()
        .select_only()
        .column(AccCol::UserId)
        .into_tuple::<Uuid>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .ok_or(BindingWriteError::StaleBinding)?;

    // Discover the scope without taking version locks. Skip versions whose
    // library was deleted while we waited for the ordered parent locks.
    let scope = Query::select()
        .columns([VerCol::Id, VerCol::LibraryId])
        .from(MediaVersions)
        .and_where(col_in_scope(
            VerCol::Id,
            updates.iter().map(|u| identity(u).0),
        ))
        .take();
    let versions: Vec<(i64, i64)> = fetch_values(tx, &scope).await?;
    let libraries: Vec<_> = versions.iter().map(|&(_, library)| library).collect();
    let pinned = pin_libraries_ordered(tx, &libraries).await?;
    let version_ids: Vec<_> = versions
        .into_iter()
        .filter_map(|(id, library)| pinned.binary_search(&library).is_ok().then_some(id))
        .collect();
    let keys = resolve_version_content_ids_locked_orm(tx, &version_ids).await?;
    Ok(updates
        .iter()
        .filter(|u| {
            let (version_id, expected) = identity(u);
            keys.get(&version_id).copied() == Some(expected)
        })
        .collect())
}

/// Dated watches can contribute historical play counts during a rewatch.
/// Undated watches may only fill an empty playback state.
pub async fn apply_remote_watched_batch(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
    expected_binding_version: i64,
    updates: &[RemoteWatchedUpdate],
) -> Result<usize, BindingWriteError> {
    if updates.is_empty() {
        return Ok(0);
    }
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    let updates = lock_matching_updates(
        &tx,
        user_id,
        provider,
        expected_binding_version,
        updates,
        |u| (u.version_id, u.expected_content_id),
    )
    .await?;
    let affected = super::playstate::remote::watched_tx(&tx, user_id, updates).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(affected)
}

/// Reverses `played` to `FALSE` only for rows that are currently `played = TRUE`,
/// without destroying resume positions or play timestamps of active rewatches.
pub async fn apply_remote_unwatched_batch(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
    expected_binding_version: i64,
    updates: &[RemoteUnwatchedUpdate],
) -> Result<usize, BindingWriteError> {
    if updates.is_empty() {
        return Ok(0);
    }
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    let updates = lock_matching_updates(
        &tx,
        user_id,
        provider,
        expected_binding_version,
        updates,
        |u| (u.version_id, u.expected_content_id),
    )
    .await?;
    let affected = super::playstate::remote::unwatched_tx(&tx, user_id, updates).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(affected)
}

/// Applies remote paused playback positions ONLY when the local item is not
/// marked played and `paused_at` is strictly newer than the local
/// `playback_position_updated_at`. Sets `last_played_date` and
/// `hide_from_resume = FALSE` so imported progress is immediately visible in
/// Emby's Continue Watching (`/Items/Resume`) query.
pub async fn apply_remote_resume_batch(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
    expected_binding_version: i64,
    updates: &[RemoteResumeUpdate],
) -> Result<usize, BindingWriteError> {
    if updates.is_empty() {
        return Ok(0);
    }
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    let updates = lock_matching_updates(
        &tx,
        user_id,
        provider,
        expected_binding_version,
        updates,
        |u| (u.version_id, u.expected_content_id),
    )
    .await?;
    let affected = super::playstate::remote::resume_tx(&tx, user_id, updates).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(affected)
}
