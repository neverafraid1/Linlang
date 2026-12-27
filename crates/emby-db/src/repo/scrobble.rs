//! PostgreSQL repository for Trakt & DuckLog per-user bindings and sync state.

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use emby_core::error::{AppError, AppResult};
use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, DbBackend, DerivePartialModel,
    EntityTrait, ExprTrait, FromQueryResult, JoinType, QueryFilter, QueryOrder, QuerySelect,
    QueryTrait, RelationTrait, Statement, TransactionTrait,
    prelude::DateTimeWithTimeZone,
    sea_query::{Alias, Expr, LockType, OnConflict, Query},
};
use serde::Serialize;
use serde_json::{Value as JsonValue, json};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities, Relation as EntRel},
        media_versions::{Column as VerCol, Entity as MediaVersions, Relation as VerRel},
        user_item_data::{Column as UidCol, Entity as UserItemData},
        user_scrobble_accounts::{
            ActiveModel as AccountActiveModel, Column as AccCol, Entity as UserScrobbleAccounts,
            Model as AccountModel, Relation as AccRel,
        },
        users::{Column as UserCol, Entity as Users},
    },
    models::UserScrobbleAccountRow,
    orm::{col_eq_any, orm_db, orm_err},
    repo::{
        VisibilityPolicy, seaorm_visibility_condition,
        user_data_key::resolve_version_data_keys_locked_orm,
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
        pub data_key: String,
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
    pub data_key: String,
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

#[derive(Debug, FromQueryResult)]
struct SyncableMovieQueryRow {
    version_id: i64,
    library_id: i64,
    data_key: String,
    name: String,
    production_year: Option<i32>,
    provider_ids: JsonValue,
    run_time_ticks: Option<i64>,
    played: bool,
    play_count: i32,
    last_played_date: Option<DateTimeWithTimeZone>,
    playback_position_ticks: i64,
    playback_position_updated_at: Option<DateTimeWithTimeZone>,
}

impl From<SyncableMovieQueryRow> for SyncableMovieRow {
    fn from(r: SyncableMovieQueryRow) -> Self {
        Self {
            version_id: r.version_id,
            library_id: r.library_id,
            data_key: r.data_key,
            name: r.name,
            production_year: r.production_year,
            provider_ids: r.provider_ids,
            run_time_ticks: r.run_time_ticks,
            played: r.played,
            play_count: r.play_count,
            last_played_date: r.last_played_date.map(|dt| dt.with_timezone(&Utc)),
            playback_position_ticks: r.playback_position_ticks,
            playback_position_updated_at: r
                .playback_position_updated_at
                .map(|dt| dt.with_timezone(&Utc)),
        }
    }
}

/// Deduplicated local episode candidate for Pull/Push synchronization.
#[derive(Debug, Clone)]
pub struct SyncableEpisodeRow {
    pub version_id: i64,
    pub library_id: i64,
    pub data_key: String,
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

#[derive(Debug, FromQueryResult)]
struct SyncableEpisodeQueryRow {
    version_id: i64,
    library_id: i64,
    data_key: String,
    name: String,
    season_number: Option<i32>,
    episode_number: Option<i32>,
    episode_end_number: Option<i32>,
    media_path: Option<String>,
    series_name: Option<String>,
    series_year: Option<i32>,
    series_provider_ids: Option<JsonValue>,
    episode_provider_ids: JsonValue,
    run_time_ticks: Option<i64>,
    played: bool,
    play_count: i32,
    last_played_date: Option<DateTimeWithTimeZone>,
    playback_position_ticks: i64,
    playback_position_updated_at: Option<DateTimeWithTimeZone>,
}

impl From<SyncableEpisodeQueryRow> for SyncableEpisodeRow {
    fn from(r: SyncableEpisodeQueryRow) -> Self {
        Self {
            version_id: r.version_id,
            library_id: r.library_id,
            data_key: r.data_key,
            name: r.name,
            season_number: r.season_number,
            episode_number: r.episode_number,
            episode_end_number: r.episode_end_number,
            media_path: r.media_path,
            series_name: r.series_name,
            series_year: r.series_year,
            series_provider_ids: r.series_provider_ids,
            episode_provider_ids: r.episode_provider_ids,
            run_time_ticks: r.run_time_ticks,
            played: r.played,
            play_count: r.play_count,
            last_played_date: r.last_played_date.map(|dt| dt.with_timezone(&Utc)),
            playback_position_ticks: r.playback_position_ticks,
            playback_position_updated_at: r
                .playback_position_updated_at
                .map(|dt| dt.with_timezone(&Utc)),
        }
    }
}

query_result! {
    /// Deduplicated local series candidate (e.g. Trakt Collection diff).
    #[derive(Debug, Clone)]
    pub struct SyncableSeriesRow {
        pub version_id: i64,
        pub library_id: i64,
        pub data_key: String,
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
    Database(AppError),
}

impl From<AppError> for BindingWriteError {
    fn from(err: AppError) -> Self {
        Self::Database(err)
    }
}

fn require_binding(affected: u64) -> Result<(), BindingWriteError> {
    match affected {
        0 => Err(BindingWriteError::StaleBinding),
        _ => Ok(()),
    }
}

#[derive(Debug, Clone)]
pub struct RemoteWatchedUpdate {
    pub version_id: i64,
    pub expected_user_data_key: String,
    pub watched_at: Option<DateTime<Utc>>,
    pub plays: i32,
}

#[derive(Debug, Clone)]
pub struct RemoteResumeUpdate {
    pub version_id: i64,
    pub expected_user_data_key: String,
    pub position_ticks: i64,
    pub paused_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct RemoteUnwatchedUpdate {
    pub version_id: i64,
    pub expected_user_data_key: String,
    pub observed_updated_at: Option<DateTime<Utc>>,
    pub observed_last_played_at: Option<DateTime<Utc>>,
}

const EPISODE_END_NUMBER_SQL: &str = "CASE \
    WHEN length(media_entities.extra_data->>'IndexNumberEnd') BETWEEN 1 AND 6 \
     AND (media_entities.extra_data->>'IndexNumberEnd') ~ '^[0-9]+$' \
    THEN (media_entities.extra_data->>'IndexNumberEnd')::int4 \
    ELSE NULL \
END";

const NEXTVAL_BINDING_SEQ_SQL: &str =
    "nextval('public.user_scrobble_accounts_binding_version_seq')";

fn account_model_to_row(m: AccountModel) -> UserScrobbleAccountRow {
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
        excluded_library_ids: m.excluded_library_ids,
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
        .add(UserCol::IsDisabled.eq(false))
        .add(Expr::cust(
            "COALESCE((users.policy->>'IsDisabled')::boolean, FALSE) = FALSE",
        ))
}

pub async fn get(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
) -> AppResult<Option<UserScrobbleAccountRow>> {
    let db = orm_db(pool);
    let row = UserScrobbleAccounts::find_by_id((user_id, provider.to_owned()))
        .one(&db)
        .await
        .map_err(orm_err)?;
    Ok(row.map(account_model_to_row))
}

/// Lists all enabled accounts whose owning Linlang user is NOT disabled.
pub async fn list_enabled_active(pool: &PgPool) -> AppResult<Vec<UserScrobbleAccountRow>> {
    let db = orm_db(pool);
    let rows = UserScrobbleAccounts::find()
        .join(JoinType::InnerJoin, AccRel::Users.def())
        .filter(active_account_condition())
        .order_by_asc(AccCol::UserId)
        .order_by_asc(AccCol::Provider)
        .all(&db)
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(account_model_to_row).collect())
}

pub async fn list_active_user_ids(pool: &PgPool) -> AppResult<Vec<Uuid>> {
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
) -> AppResult<Vec<UserScrobbleAccountRow>> {
    let db = orm_db(pool);
    let rows = UserScrobbleAccounts::find()
        .join(JoinType::InnerJoin, AccRel::Users.def())
        .filter(AccCol::Provider.eq(provider))
        .filter(active_account_condition())
        .order_by_asc(AccCol::UserId)
        .all(&db)
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(account_model_to_row).collect())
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
) -> AppResult<UserScrobbleAccountRow> {
    let db = orm_db(pool);
    let saved = UserScrobbleAccounts::insert(AccountActiveModel {
        user_id: Set(user_id),
        provider: Set(provider.to_owned()),
        enabled: Set(true),
        remote_username: Set(remote_username.map(str::to_owned)),
        access_token: Set(access_token.to_owned()),
        refresh_token: Set(refresh_token.to_owned()),
        token_expires_at: Set(DateTimeWithTimeZone::from(token_expires_at)),
        scrobble_enabled: NotSet,
        sync_manual_playstate: NotSet,
        sync_favorites: NotSet,
        sync_collection: NotSet,
        import_watched_enabled: NotSet,
        import_playback_progress: NotSet,
        skip_unwatched_import: NotSet,
        excluded_library_ids: NotSet,
        binding_version: NotSet,
        last_activities: Set(json!({})),
        last_etags: Set(json!({})),
        last_sync_at: NotSet,
        last_error: Set(None),
        created_at: NotSet,
        updated_at: NotSet,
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
    .exec_with_returning(&db)
    .await
    .map_err(orm_err)?;
    Ok(account_model_to_row(saved))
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
) -> Result<UserScrobbleAccountRow, BindingWriteError> {
    let db = orm_db(pool);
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
        .exec_with_returning(&db)
        .await
        .map_err(orm_err)?;
    rows.into_iter()
        .next()
        .map(account_model_to_row)
        .ok_or(BindingWriteError::StaleBinding)
}

/// Updates user sync options. Resets incremental sync cursors whenever
/// `reset_cursors` is true (e.g., excluded libraries changed or import flags
/// newly enabled) so previously skipped remote records are reconsidered.
pub async fn update_options(
    pool: &PgPool,
    user_id: Uuid,
    provider: &str,
    expected_binding_version: i64,
    options: &ScrobbleAccountOptionsUpdate,
    reset_cursors: bool,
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

    let options_changed = current.enabled != options.enabled
        || current.scrobble_enabled != options.scrobble_enabled
        || current.sync_manual_playstate != options.sync_manual_playstate
        || current.sync_favorites != options.sync_favorites
        || current.sync_collection != sync_collection
        || current.import_watched_enabled != options.import_watched_enabled
        || current.import_playback_progress != options.import_playback_progress
        || current.skip_unwatched_import != options.skip_unwatched_import
        || current.excluded_library_ids != options.excluded_library_ids;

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
        .col_expr(
            AccCol::ExcludedLibraryIds,
            Expr::val(options.excluded_library_ids.clone()),
        )
        .col_expr(AccCol::UpdatedAt, Expr::current_timestamp());

    if reset_cursors {
        upd = upd
            .col_expr(AccCol::LastActivities, Expr::val(json!({})))
            .col_expr(AccCol::LastEtags, Expr::val(json!({})));
    }
    if reset_cursors || options_changed {
        upd = upd.col_expr(AccCol::BindingVersion, Expr::cust(NEXTVAL_BINDING_SEQ_SQL));
    }

    let updated = upd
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
    Ok(account_model_to_row(updated))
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
) -> AppResult<Option<String>> {
    let db = orm_db(pool);
    let deleted = UserScrobbleAccounts::delete_many()
        .filter(AccCol::UserId.eq(user_id))
        .filter(AccCol::Provider.eq(provider))
        .exec_with_returning(&db)
        .await
        .map_err(orm_err)?;
    Ok(deleted.into_iter().next().map(|m| m.access_token))
}

/// Batch-resolves media targets for real-time scrobble / manual playstate /
/// favorite events from `media_versions.id`. Joins parent `Series` via
/// `ep_ent.series_id -> series_ver.id -> series_ent.id`.
pub async fn resolve_media_targets(
    pool: &PgPool,
    version_ids: &[i64],
) -> AppResult<Vec<ScrobbleMediaTarget>> {
    if version_ids.is_empty() {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
    let sv = Alias::new("sv");
    let se = Alias::new("se");

    let mut select = MediaVersions::find()
        .select_only()
        .column_as(VerCol::Id, "version_id")
        .column_as(EntCol::Type, "entity_type")
        .column(EntCol::LibraryId)
        .column_as(EntCol::UserDataKey, "data_key")
        .column(EntCol::Name)
        .column(EntCol::ProductionYear)
        .column(EntCol::ProviderIds)
        .column_as(EntCol::ParentIndexNumber, "season_number")
        .column_as(EntCol::IndexNumber, "episode_number")
        .column_as(Expr::cust(EPISODE_END_NUMBER_SQL), "episode_end_number")
        .column_as(VerCol::Path, "media_path")
        .column_as(Expr::col((se.clone(), EntCol::Name)), "series_name")
        .column_as(
            Expr::col((se.clone(), EntCol::ProductionYear)),
            "series_year",
        )
        .column_as(
            Expr::col((se.clone(), EntCol::ProviderIds)),
            "series_provider_ids",
        )
        .column(VerCol::RunTimeTicks)
        .join(JoinType::InnerJoin, VerRel::MediaEntities2.def())
        .join_as(JoinType::LeftJoin, EntRel::MediaVersions1.def(), sv.clone())
        .filter(col_eq_any(VerCol::Id, version_ids.to_vec()));

    QueryTrait::query(&mut select).join_as(
        JoinType::LeftJoin,
        MediaEntities,
        se.clone(),
        Expr::col((se, EntCol::Id)).equals((sv, VerCol::EntityId)),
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
/// rating limit, and tag policy). Deduplicates by `user_data_key` AFTER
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
) -> AppResult<Vec<SyncableMovieRow>> {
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
) -> AppResult<Vec<SyncableMovieRow>> {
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
) -> AppResult<Vec<SyncableEpisodeRow>> {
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
) -> AppResult<Vec<SyncableEpisodeRow>> {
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
                Expr::col((UidCol::DataKey.entity_name(), UidCol::DataKey))
                    .equals((EntCol::UserDataKey.entity_name(), EntCol::UserDataKey)),
            ),
        );
}

fn apply_syncable_entity_filters(
    mut select: sea_orm::Select<MediaEntities>,
    item_type: &str,
    effective_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    version_ids: Option<&[i64]>,
) -> sea_orm::Select<MediaEntities> {
    select = select
        .filter(EntCol::Type.eq(item_type))
        .filter(EntCol::PrimaryVersionId.is_not_null())
        .filter(col_eq_any(
            EntCol::LibraryId,
            effective_library_ids.to_vec(),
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
        .order_by_asc(EntCol::UserDataKey)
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
) -> AppResult<Vec<SyncableMovieRow>> {
    if effective_library_ids.is_empty() || version_ids.is_some_and(<[i64]>::is_empty) {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
    let mut select = MediaEntities::find()
        .select_only()
        .distinct_on([(EntCol::UserDataKey.entity_name(), EntCol::UserDataKey)])
        .column_as(VerCol::Id, "version_id")
        .column(EntCol::LibraryId)
        .column_as(EntCol::UserDataKey, "data_key")
        .column(EntCol::Name)
        .column(EntCol::ProductionYear)
        .column(EntCol::ProviderIds)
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
        "Movie",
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
) -> AppResult<HashMap<i64, MovieCollectionMediaRow>> {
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
) -> AppResult<Vec<SyncableEpisodeRow>> {
    if effective_library_ids.is_empty() || version_ids.is_some_and(<[i64]>::is_empty) {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
    let sv = Alias::new("sv");
    let se = Alias::new("se");

    let mut select = MediaEntities::find()
        .select_only()
        .distinct_on([(EntCol::UserDataKey.entity_name(), EntCol::UserDataKey)])
        .column_as(VerCol::Id, "version_id")
        .column(EntCol::LibraryId)
        .column_as(EntCol::UserDataKey, "data_key")
        .column(EntCol::Name)
        .column_as(EntCol::ParentIndexNumber, "season_number")
        .column_as(EntCol::IndexNumber, "episode_number")
        .column_as(Expr::cust(EPISODE_END_NUMBER_SQL), "episode_end_number")
        .column_as(VerCol::Path, "media_path")
        .column_as(Expr::col((se.clone(), EntCol::Name)), "series_name")
        .column_as(
            Expr::col((se.clone(), EntCol::ProductionYear)),
            "series_year",
        )
        .column_as(
            Expr::col((se.clone(), EntCol::ProviderIds)),
            "series_provider_ids",
        )
        .column_as(EntCol::ProviderIds, "episode_provider_ids")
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
    QueryTrait::query(&mut select)
        .join_as(
            JoinType::LeftJoin,
            MediaVersions,
            sv.clone(),
            Expr::col((sv.clone(), VerCol::Id))
                .equals((EntCol::SeriesId.entity_name(), EntCol::SeriesId)),
        )
        .join_as(
            JoinType::LeftJoin,
            MediaEntities,
            se.clone(),
            Expr::col((se, EntCol::Id)).equals((sv, VerCol::EntityId)),
        );

    let select = apply_syncable_entity_filters(
        select,
        "Episode",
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
) -> AppResult<Vec<SyncableSeriesRow>> {
    if effective_library_ids.is_empty() {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
    let mut select = MediaEntities::find()
        .select_only()
        .distinct_on([(EntCol::UserDataKey.entity_name(), EntCol::UserDataKey)])
        .column_as(VerCol::Id, "version_id")
        .column(EntCol::LibraryId)
        .column_as(EntCol::UserDataKey, "data_key")
        .column(EntCol::Name)
        .column(EntCol::ProductionYear)
        .column(EntCol::ProviderIds);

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
        "Series",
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

/// Lock the user before the binding, then versions and entities. User deletion
/// locks the parent before cascading to the binding, so waiting for the
/// user_item_data foreign key check to lock the parent can deadlock.
async fn lock_matching_updates<'a, T>(
    tx: &DatabaseTransaction,
    user_id: Uuid,
    provider: &str,
    expected_binding_version: i64,
    updates: &'a [T],
    identity: impl Fn(&T) -> (i64, &str),
) -> Result<Vec<&'a T>, BindingWriteError> {
    Users::find_by_id(user_id)
        .lock(LockType::KeyShare)
        .select_only()
        .column(UserCol::Id)
        .into_tuple::<Uuid>()
        .one(tx)
        .await
        .map_err(orm_err)?
        .ok_or(BindingWriteError::StaleBinding)?;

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

    let version_ids: Vec<_> = updates.iter().map(|u| identity(u).0).collect();
    let keys = resolve_version_data_keys_locked_orm(tx, &version_ids).await?;
    Ok(updates
        .iter()
        .filter(|u| {
            let (version_id, expected) = identity(u);
            keys.get(&version_id).map(String::as_str) == Some(expected)
        })
        .collect())
}

#[derive(Serialize)]
struct WatchedBatchItem {
    data_key: String,
    watched_at: Option<DateTime<Utc>>,
    plays: i32,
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
        |u| (u.version_id, u.expected_user_data_key.as_str()),
    )
    .await?;

    // Collapse by ascending `data_key` (UTF-8 byte order == PostgreSQL COLLATE "C").
    let mut by_key: BTreeMap<String, (Option<DateTime<Utc>>, i32)> = BTreeMap::new();
    for update in updates {
        let plays = std::cmp::Ord::max(update.plays, 1);
        by_key
            .entry(update.expected_user_data_key.clone())
            .and_modify(|(existing_at, existing_plays)| {
                if update.watched_at > *existing_at {
                    *existing_at = update.watched_at;
                }
                *existing_plays = std::cmp::Ord::max(*existing_plays, plays);
            })
            .or_insert((update.watched_at, plays));
    }
    if by_key.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(0);
    }

    let items: Vec<WatchedBatchItem> = by_key
        .into_iter()
        .map(|(data_key, (watched_at, plays))| WatchedBatchItem {
            data_key,
            watched_at,
            plays,
        })
        .collect();
    let payload = serde_json::to_value(&items)
        .map_err(|e| AppError::InternalError(format!("serialize remote watched batch: {e}")))?;

    // A direct zero-count edit may retain a last_played_date. Both local
    // timestamps are lower bounds for a watch that could supersede a reset.
    // arch-guard: allow-raw-sql(PG18 jsonb_to_recordset batch upsert with COLLATE "C" lock ordering and conditional GREATEST state merge on user_item_data)
    let result = tx
        .execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"INSERT INTO user_item_data AS u (
                    user_id, data_key, playback_position_ticks, played, play_count,
                    last_played_date, playback_position_updated_at, hide_from_resume
               )
               SELECT $1, d.data_key, 0, TRUE, d.plays, d.watched_at, d.watched_at, FALSE
               FROM jsonb_to_recordset($2::jsonb)
                    AS d(data_key text, watched_at timestamptz, plays int4)
               ORDER BY d.data_key COLLATE "C"
               ON CONFLICT (user_id, data_key) DO UPDATE SET
                   played = CASE
                       WHEN u.playback_position_ticks > 0
                        AND GREATEST(u.playback_position_updated_at, u.last_played_date)
                            > EXCLUDED.last_played_date
                       THEN u.played
                       ELSE TRUE
                   END,
                   play_count = GREATEST(u.play_count, EXCLUDED.play_count),
                   last_played_date = GREATEST(u.last_played_date, EXCLUDED.last_played_date),
                   playback_position_ticks = CASE
                       WHEN GREATEST(u.playback_position_updated_at, u.last_played_date)
                            > EXCLUDED.last_played_date
                       THEN u.playback_position_ticks
                       ELSE 0
                   END,
                   playback_position_updated_at =
                       GREATEST(u.playback_position_updated_at, EXCLUDED.last_played_date)
               WHERE CASE
                   WHEN EXCLUDED.last_played_date IS NULL THEN
                       NOT u.played AND u.playback_position_ticks = 0 AND u.play_count = 0
                       AND u.playback_position_updated_at IS NULL AND u.last_played_date IS NULL
                   WHEN NOT u.played AND u.playback_position_ticks = 0
                        AND (u.play_count = 0 OR u.last_played_date IS NULL) THEN
                       (u.playback_position_updated_at IS NULL
                        OR EXCLUDED.last_played_date > u.playback_position_updated_at)
                       AND (u.last_played_date IS NULL
                        OR EXCLUDED.last_played_date > u.last_played_date)
                   ELSE
                       (NOT u.played AND (u.playback_position_ticks = 0
                           OR EXCLUDED.last_played_date >=
                              GREATEST(u.playback_position_updated_at, u.last_played_date)))
                       OR u.last_played_date IS NULL
                       OR EXCLUDED.last_played_date > u.last_played_date
                       OR u.play_count < EXCLUDED.play_count
               END"#,
            [user_id.into(), payload.into()],
        ))
        .await
        .map_err(orm_err)?;

    tx.commit().await.map_err(orm_err)?;
    Ok(result.rows_affected() as usize)
}

#[derive(Serialize)]
struct UnwatchedBatchItem<'a> {
    data_key: &'a str,
    observed_updated_at: Option<DateTime<Utc>>,
    observed_last_played_at: Option<DateTime<Utc>>,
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
    let mut updates = lock_matching_updates(
        &tx,
        user_id,
        provider,
        expected_binding_version,
        updates,
        |u| (u.version_id, u.expected_user_data_key.as_str()),
    )
    .await?;

    if updates.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(0);
    }

    updates.sort_by(|a, b| {
        a.expected_user_data_key
            .as_bytes()
            .cmp(b.expected_user_data_key.as_bytes())
    });
    let items: Vec<UnwatchedBatchItem<'_>> = updates
        .into_iter()
        .map(|u| UnwatchedBatchItem {
            data_key: u.expected_user_data_key.as_str(),
            observed_updated_at: u.observed_updated_at,
            observed_last_played_at: u.observed_last_played_at,
        })
        .collect();
    let payload = serde_json::to_value(&items)
        .map_err(|e| AppError::InternalError(format!("serialize remote unwatched batch: {e}")))?;

    // Lock in canonical key order, then compare against the pre-fetch snapshot.
    // A local rewatch can advance either timestamp independently.
    // arch-guard: allow-raw-sql(PG18 jsonb_to_recordset FOR UPDATE OF u lock-ordered CTE conditional unwatched reversal)
    let result = tx
        .execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"WITH locked AS (
                   SELECT u.user_id, u.data_key, d.observed_updated_at, d.observed_last_played_at
                     FROM user_item_data u
                     JOIN jsonb_to_recordset($2::jsonb)
                        AS d(data_key text, observed_updated_at timestamptz, observed_last_played_at timestamptz)
                       ON d.data_key = u.data_key
                    WHERE u.user_id = $1 AND u.played
                    ORDER BY u.data_key COLLATE "C"
                      FOR UPDATE OF u
               )
               UPDATE user_item_data u
                  SET played = FALSE
                 FROM locked
                WHERE u.user_id = locked.user_id AND u.data_key = locked.data_key AND u.played
                  AND u.playback_position_updated_at IS NOT DISTINCT FROM locked.observed_updated_at
                  AND u.last_played_date IS NOT DISTINCT FROM locked.observed_last_played_at"#,
            [user_id.into(), payload.into()],
        ))
        .await
        .map_err(orm_err)?;

    tx.commit().await.map_err(orm_err)?;
    Ok(result.rows_affected() as usize)
}

#[derive(Serialize)]
struct ResumeBatchItem {
    data_key: String,
    position_ticks: i64,
    paused_at: DateTime<Utc>,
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
        |u| (u.version_id, u.expected_user_data_key.as_str()),
    )
    .await?;

    let mut by_key: BTreeMap<String, (i64, DateTime<Utc>)> = BTreeMap::new();
    for update in updates {
        if update.position_ticks <= 0 {
            continue;
        }
        by_key
            .entry(update.expected_user_data_key.clone())
            .and_modify(|(pos, paused_at)| {
                if update.paused_at > *paused_at {
                    *pos = update.position_ticks;
                    *paused_at = update.paused_at;
                }
            })
            .or_insert((update.position_ticks, update.paused_at));
    }
    if by_key.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(0);
    }

    let items: Vec<ResumeBatchItem> = by_key
        .into_iter()
        .map(|(data_key, (position_ticks, paused_at))| ResumeBatchItem {
            data_key,
            position_ticks,
            paused_at,
        })
        .collect();
    let payload = serde_json::to_value(&items)
        .map_err(|e| AppError::InternalError(format!("serialize remote resume batch: {e}")))?;

    // arch-guard: allow-raw-sql(PG18 jsonb_to_recordset batch upsert with COLLATE "C" lock ordering and conditional resume merge on user_item_data)
    let result = tx
        .execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"INSERT INTO user_item_data (
                    user_id, data_key, playback_position_ticks, played, play_count,
                    last_played_date, playback_position_updated_at, hide_from_resume
               )
               SELECT $1, d.data_key, d.position_ticks, FALSE, 0, d.paused_at, d.paused_at, FALSE
               FROM jsonb_to_recordset($2::jsonb)
                    AS d(data_key text, position_ticks int8, paused_at timestamptz)
               ORDER BY d.data_key COLLATE "C"
               ON CONFLICT (user_id, data_key) DO UPDATE SET
                   playback_position_ticks = EXCLUDED.playback_position_ticks,
                   playback_position_updated_at = EXCLUDED.playback_position_updated_at,
                   last_played_date = CASE
                       WHEN user_item_data.last_played_date IS NULL THEN EXCLUDED.last_played_date
                       ELSE GREATEST(user_item_data.last_played_date, EXCLUDED.last_played_date)
                   END,
                   hide_from_resume = FALSE
               WHERE user_item_data.played = FALSE
                 AND (
                     user_item_data.playback_position_updated_at IS NULL
                     OR EXCLUDED.playback_position_updated_at > user_item_data.playback_position_updated_at
                 )"#,
            [user_id.into(), payload.into()],
        ))
        .await
        .map_err(orm_err)?;

    tx.commit().await.map_err(orm_err)?;
    Ok(result.rows_affected() as usize)
}
