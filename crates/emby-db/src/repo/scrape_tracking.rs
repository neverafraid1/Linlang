//! Scrape history belongs to the canonical entity. Pending work belongs to a version.

use std::collections::{BTreeMap, HashMap};

use crate::error::{DbError, DbResult};
use chrono::{DateTime, Duration, Utc};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DbBackend, DerivePartialModel, EntityTrait, ExprTrait,
    FromQueryResult, JoinType, PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, RelationTrait,
    SelectExt, Statement, TransactionTrait,
    prelude::DateTimeWithTimeZone,
    sea_query::{Expr, LockType, Query, QueryStatementBuilder},
};
use sqlx::PgPool;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids::{Column as ProviderCol, Entity as Providers},
        media_versions::{self, Column as VerCol, Entity as MediaVersions},
        metadata_scrape_queue::{
            Column as QueueCol, Entity as MetadataScrapeQueue, Model as QueueModel,
            Relation as QueueRel,
        },
    },
    models::{EntityScrapeState, MediaItemRow, ScrapeQueueItem},
    orm::{
        col_eq_any, col_in_scope, col_ne_all, fetch_optional, fetch_optional_value, fetch_rows,
        fetch_values, orm_db, orm_err,
    },
    projections::media_item::Catalog as Entry,
    repo::locks::pin_libraries_ordered,
};
use serde_json::Value as JsonValue;

pub fn sanitize_scrape_error(error: &str) -> String {
    emby_core::redaction::redact_log_text(&error.replace('\0', ""))
        .chars()
        .take(500)
        .collect()
}

/// Authoritative identity, hierarchy, and lock snapshot captured before remote
/// provider I/O or returned directly from inside `bind_scraped_if_unchanged`,
/// `apply_scraped_if_unchanged`, or `attach_version_if_unchanged`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedScrapeIdentity {
    pub version_id: i64,
    pub entity_id: i64,
    pub normalized_provider_ids: Vec<(String, String)>,
    pub is_locked: bool,
    pub locked_fields: Vec<String>,
    /// Row-only callers lack history. Tracked attempts also guard the outcome
    /// observed on the current owner, even after its queue row disappears.
    pub scrape_state: Option<EntityScrapeState>,
    /// Authoritative `media_entities.date_modified` (`Some(None)` before any
    /// entity metadata edit, `Some(Some(ts))` thereafter). `None` for row-only
    /// [`MediaItemRow`] callers because `MediaItemRow.date_modified` projects
    /// `GREATEST(entity.date_modified, version.date_modified)` and advances on
    /// `ffprobe` stream updates without modifying `media_entities`.
    pub entity_date_modified: Option<Option<DateTime<Utc>>>,
    pub series_entity_id: Option<i64>,
    /// Normalized provider bindings of the parent `Series` entity when child
    /// lookup resolved through the parent series or when captured post-bind.
    pub parent_provider_ids: Option<Vec<(String, String)>>,
    pub parent_index_number: Option<i32>,
    pub index_number: Option<i32>,
    pub index_number_end: Option<i32>,
}

pub fn normalize_observed_pair(provider: &str, external_id: &str) -> (String, String) {
    let provider = provider.trim().to_ascii_lowercase();
    let trimmed = external_id.trim();
    let external = if crate::repo::user_data_key::TRUSTED_PROVIDERS.contains(&provider.as_str()) {
        trimmed.to_ascii_lowercase()
    } else {
        trimmed.to_owned()
    };
    (provider, external)
}

pub fn normalize_observed_provider_map(value: &JsonValue) -> DbResult<Vec<(String, String)>> {
    let fields = value
        .as_object()
        .ok_or_else(|| DbError::ValidationError("Expected provider IDs object".into()))?;
    let mut pairs = BTreeMap::new();
    for (name, value) in fields {
        let id = value
            .as_str()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| DbError::ValidationError(format!("Invalid {name} identifier")))?;
        let (provider, external) = normalize_observed_pair(name, id);
        if !provider.is_empty() {
            pairs.insert(provider, external);
        }
    }
    Ok(pairs.into_iter().collect())
}

impl ObservedScrapeIdentity {
    pub fn from_row(row: &MediaItemRow) -> DbResult<Self> {
        Ok(Self {
            version_id: row.id,
            entity_id: row.entity_id,
            normalized_provider_ids: normalize_observed_provider_map(&row.provider_ids)?,
            is_locked: row.is_locked,
            locked_fields: super::items::decode_locked_fields(&row.locked_fields)?,
            scrape_state: None,
            entity_date_modified: None,
            series_entity_id: row.series_entity_id,
            parent_provider_ids: None,
            parent_index_number: row.parent_index_number,
            index_number: row.index_number,
            index_number_end: row.index_number_end,
        })
    }

    pub fn with_scrape_state(mut self, state: EntityScrapeState) -> Self {
        self.scrape_state = Some(state);
        self
    }

    pub fn with_entity_date_modified(
        mut self,
        entity_date_modified: Option<DateTime<Utc>>,
    ) -> Self {
        self.entity_date_modified = Some(entity_date_modified);
        self
    }

    pub fn with_scrape_target(self, target: ScrapeTarget) -> Self {
        let entity_date_modified = target.entity_date_modified;
        self.with_scrape_state(target.into_scrape_state())
            .with_entity_date_modified(entity_date_modified)
    }

    pub fn matches_live(&self, live: &Self) -> bool {
        if let Some(expected) = &self.scrape_state
            && live.scrape_state.as_ref() != Some(expected)
        {
            return false;
        }
        if let Some(expected_modified) = &self.entity_date_modified
            && live.entity_date_modified.as_ref() != Some(expected_modified)
        {
            return false;
        }
        if self.version_id != live.version_id
            || self.entity_id != live.entity_id
            || self.is_locked != live.is_locked
            || self.locked_fields != live.locked_fields
            || self.normalized_provider_ids != live.normalized_provider_ids
            || self.series_entity_id != live.series_entity_id
            || self.parent_index_number != live.parent_index_number
            || self.index_number != live.index_number
            || self.index_number_end != live.index_number_end
        {
            return false;
        }
        if let Some(expected_parent) = &self.parent_provider_ids
            && live.parent_provider_ids.as_ref() != Some(expected_parent)
        {
            return false;
        }
        true
    }

    pub fn matches_media_row(&self, row: &MediaItemRow) -> DbResult<bool> {
        if self.version_id != row.id {
            return Ok(false);
        }
        let live = Self::from_row(row)?;
        Ok(self.entity_id == live.entity_id
            && self.is_locked == live.is_locked
            && self.locked_fields == live.locked_fields
            && self.normalized_provider_ids == live.normalized_provider_ids
            && self.series_entity_id == live.series_entity_id
            && self.parent_index_number == live.parent_index_number
            && self.index_number == live.index_number
            && self.index_number_end == live.index_number_end)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TransferredScrapeQueue {
    #[default]
    None,
    /// Source synthetic version's queue row moved uncontested onto the
    /// surviving target synthetic version (which previously had no queue row).
    MovedUncontested { from: i64, to: i64 },
    /// Target synthetic version already held an independent queue row; any
    /// extra source flags/paths were coalesced into it and source ownership
    /// must not acknowledge target's queue row.
    CoalescedIntoExisting { from: i64, to: i64 },
}

#[derive(Debug, Clone)]
pub struct ScrapeBindOutcome {
    pub write: super::items::MigrationWrite,
    pub post_bind_snapshot: ObservedScrapeIdentity,
    pub transferred_queue: TransferredScrapeQueue,
}

#[derive(Debug, Clone)]
pub enum ScrapeAttachOutcome {
    Attached {
        version_id: i64,
        post_attach_snapshot: Box<ObservedScrapeIdentity>,
        transferred_queue: TransferredScrapeQueue,
    },
    TargetChanged,
}

/// Exact snapshot of a `metadata_scrape_queue` row observed before remote I/O
/// begins. Settlement may delete or advance this queue row only while the
/// locked row still matches this payload and `updated_at`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueRowSnapshot {
    pub version_id: i64,
    pub observed_type: String,
    pub name: String,
    pub production_year: Option<i32>,
    pub media_path: Option<String>,
    pub nfo_path: Option<String>,
    pub image_paths: Vec<String>,
    pub replace_local_image_paths: Vec<String>,
    pub force_title_search: bool,
    pub is_new: bool,
    pub attempts: i32,
    pub updated_at: DateTime<Utc>,
}

/// How scrape settlement interacts with `metadata_scrape_queue` and catch-up
/// eligibility under the locked entity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueSettlement {
    /// Queued scrape: acknowledge/advance only this exact observed queue row
    /// snapshot if still present and unchanged under row lock. None means
    /// ownership was lost on transfer, even if the survivor has since settled.
    Queued(Option<QueueRowSnapshot>),
    /// Manual scrape: acknowledge only a pre-existing queue row captured before
    /// remote I/O if still unchanged under row lock; never delete a job
    /// enqueued concurrently during manual refresh.
    Manual(Option<QueueRowSnapshot>),
    /// Catch-up scrape: never touch `metadata_scrape_queue`, and if any
    /// matching scan queue row exists for this locked entity, leave entity
    /// scrape state untouched.
    CatchUp,
}

impl QueueSettlement {
    /// Reconcile owned queue tracking after a synthetic hierarchy merge
    /// (`source_version_id -> target_version_id`).
    pub fn apply_transfer(&mut self, transfer: TransferredScrapeQueue) {
        let slot = match self {
            Self::Queued(slot) | Self::Manual(slot) => slot,
            Self::CatchUp => return,
        };
        match transfer {
            TransferredScrapeQueue::None => {}
            TransferredScrapeQueue::MovedUncontested { from, to } => {
                if let Some(snapshot) = slot.as_mut()
                    && snapshot.version_id == from
                {
                    snapshot.version_id = to;
                }
            }
            TransferredScrapeQueue::CoalescedIntoExisting { from, .. } => {
                if slot.as_ref().is_some_and(|s| s.version_id == from) {
                    *self = Self::Queued(None);
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettlementOutcome {
    Settled,
    SkippedStaleOrSuperseded,
}

fn is_positive_decimal_provider_id(raw: &str) -> bool {
    !raw.is_empty()
        && raw.bytes().all(|b| b.is_ascii_digit())
        && raw.parse::<i64>().is_ok_and(|n| n > 0)
}

fn normalize_non_negative_i32_part(part: &str) -> Option<String> {
    if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) || part.parse::<i32>().is_err()
    {
        return None;
    }
    let stripped = part.trim_start_matches('0');
    Some(if stripped.is_empty() {
        "0".to_owned()
    } else {
        stripped.to_owned()
    })
}

fn normalize_positive_i32_part(part: &str) -> Option<String> {
    if part.is_empty()
        || !part.bytes().all(|b| b.is_ascii_digit())
        || !part.parse::<i32>().is_ok_and(|n| n > 0)
    {
        return None;
    }
    Some(part.trim_start_matches('0').to_owned())
}

/// Validate and canonicalize one trusted provider ID (`tmdb`, `tvdb`, `imdb`,
/// `bangumi`) against the locked entity's `item_type`:
/// - `Movie` / `Series`: direct numeric ID (or `tt...` for IMDb) only — never
///   hierarchy coordinates (`series:season` / `series:season:episode`).
/// - `Season`: `series:season` hierarchy coordinate, or direct numeric ID for
///   TMDB/TVDB (bare Bangumi subject IDs are not unique per season).
/// - `Episode`: `series:season:episode` hierarchy coordinate, or direct numeric
///   ID (or `tt...` for IMDb).
pub fn normalize_validated_trusted_provider_id_for_type(
    item_type: &str,
    provider: &str,
    raw: &str,
) -> Option<String> {
    let provider = provider.trim().to_ascii_lowercase();
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    match provider.as_str() {
        "imdb" => {
            let lower = trimmed.to_ascii_lowercase();
            let digits = lower.strip_prefix("tt")?;
            (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())).then_some(lower)
        }
        "tmdb" | "tvdb" | "bangumi" => {
            let parts: Vec<&str> = trimmed.split(':').collect();
            match parts.as_slice() {
                [direct] => {
                    if !is_positive_decimal_provider_id(direct) {
                        return None;
                    }
                    if !super::items::is_unique_binding(item_type, &provider, direct) {
                        return None;
                    }
                    Some(direct.trim_start_matches('0').to_owned())
                }
                [series, season] if item_type.eq_ignore_ascii_case("Season") => {
                    if !is_positive_decimal_provider_id(series) {
                        return None;
                    }
                    let norm_season = normalize_non_negative_i32_part(season)?;
                    Some(format!("{}:{norm_season}", series.trim_start_matches('0')))
                }
                [series, season, episode] if item_type.eq_ignore_ascii_case("Episode") => {
                    if !is_positive_decimal_provider_id(series) {
                        return None;
                    }
                    let norm_season = normalize_non_negative_i32_part(season)?;
                    let norm_episode = normalize_positive_i32_part(episode)?;
                    Some(format!(
                        "{}:{norm_season}:{norm_episode}",
                        series.trim_start_matches('0')
                    ))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// Returns `true` only when `provider_ids` is a JSON object containing at least
/// one trusted provider ID (`Tmdb`, `Tvdb`, `Imdb`, `Bangumi`) and every trusted
/// entry present is structurally valid and compatible with `item_type`.
pub fn has_validated_trusted_provider_ids_for_type(
    item_type: &str,
    provider_ids: &JsonValue,
) -> bool {
    let Some(obj) = provider_ids.as_object() else {
        return false;
    };
    let mut found_trusted = false;
    for (key, value) in obj {
        let lower = key.trim().to_ascii_lowercase();
        if !crate::repo::user_data_key::TRUSTED_PROVIDERS.contains(&lower.as_str()) {
            continue;
        }
        let Some(raw) = value.as_str().map(str::trim).filter(|id| !id.is_empty()) else {
            return false;
        };
        if normalize_validated_trusted_provider_id_for_type(item_type, &lower, raw).is_none() {
            return false;
        }
        found_trusted = true;
    }
    found_trusted
}

#[derive(FromQueryResult)]
struct LockedObservedEntityRow {
    id: i64,
    is_locked: bool,
    locked_fields: JsonValue,
    entity_date_modified: Option<DateTime<Utc>>,
    scrape_status: Option<String>,
    scrape_error: Option<String>,
    scrape_attempted_at: Option<DateTime<Utc>>,
    scrape_next_retry_at: Option<DateTime<Utc>>,
    series_entity_id: Option<i64>,
    series_provider_ids: Option<JsonValue>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
    index_number_end: Option<i32>,
}

/// Load the authoritative locked identity, hierarchy, and lock snapshot for
/// `(version_id, entity_id)` inside an active transaction that already holds a
/// row lock on `entity_id`.
pub(crate) async fn load_observed_scrape_identity_tx(
    tx: &sea_orm::DatabaseTransaction,
    version_id: i64,
    entity_id: i64,
) -> DbResult<Option<ObservedScrapeIdentity>> {
    let mut query = crate::repo::user_data_key::entity_identity_query();
    query
        .column((MediaEntities, EntCol::Id))
        .column((MediaEntities, EntCol::IsLocked))
        .column((MediaEntities, EntCol::LockedFields))
        .expr_as(
            Expr::col((MediaEntities, EntCol::DateModified)),
            "entity_date_modified",
        )
        .column((MediaEntities, EntCol::ScrapeStatus))
        .column((MediaEntities, EntCol::ScrapeError))
        .column((MediaEntities, EntCol::ScrapeAttemptedAt))
        .column((MediaEntities, EntCol::ScrapeNextRetryAt))
        .column((MediaEntities, Entry::SeriesEntityId))
        .and_where(Expr::col((MediaEntities, EntCol::Id)).eq(entity_id));
    let Some(row) = fetch_rows::<LockedObservedEntityRow>(tx, &query)
        .await?
        .into_iter()
        .next()
    else {
        return Ok(None);
    };
    let raw_bindings = Providers::find()
        .select_only()
        .columns([ProviderCol::Provider, ProviderCol::ExternalId])
        .filter(ProviderCol::EntityId.eq(entity_id))
        .into_tuple::<(String, String)>()
        .all(tx)
        .await
        .map_err(orm_err)?;
    let mut normalized_provider_ids: Vec<(String, String)> = raw_bindings
        .into_iter()
        .map(|(p, id)| normalize_observed_pair(&p, &id))
        .collect();
    normalized_provider_ids.sort();
    normalized_provider_ids.dedup();
    let parent_provider_ids = match (&row.series_entity_id, &row.series_provider_ids) {
        (Some(_), Some(value)) => Some(normalize_observed_provider_map(value)?),
        (Some(_), None) => Some(Vec::new()),
        (None, _) => None,
    };
    Ok(Some(ObservedScrapeIdentity {
        version_id,
        entity_id: row.id,
        scrape_state: Some(EntityScrapeState {
            status: row.scrape_status,
            error: row.scrape_error,
            attempted_at: row.scrape_attempted_at,
            next_retry_at: row.scrape_next_retry_at,
        }),
        entity_date_modified: Some(row.entity_date_modified),
        normalized_provider_ids,
        is_locked: row.is_locked,
        locked_fields: super::items::decode_locked_fields(&row.locked_fields)?,
        series_entity_id: row.series_entity_id,
        parent_provider_ids,
        parent_index_number: row.parent_index_number,
        index_number: row.index_number,
        index_number_end: row.index_number_end,
    }))
}

/// Read-only snapshot check before sidecar file writes (local NFO export or
/// sibling poster overwrite). Returns `Ok(false)` when either the version or
/// entity disappeared, the version rebound to another entity, or any field
/// tracked by `expected` drifted.
pub async fn verify_observed_scrape_identity(
    pool: &PgPool,
    expected: &ObservedScrapeIdentity,
) -> DbResult<bool> {
    let tx = crate::DbTransaction::begin_repeatable_read_read_only(pool).await?;
    let owner = MediaVersions::find_by_id(expected.version_id)
        .select_only()
        .column(VerCol::EntityId)
        .into_tuple::<i64>()
        .one(tx.conn())
        .await
        .map_err(orm_err)?;
    if owner != Some(expected.entity_id) {
        tx.commit().await?;
        return Ok(false);
    }
    let live = load_observed_scrape_identity_tx(tx.conn(), expected.version_id, expected.entity_id)
        .await?;
    tx.commit().await?;
    Ok(live.is_some_and(|live| expected.matches_live(&live)))
}

fn entity_image_slot_matches_tag_query(
    entity_id: i64,
    image_type: &str,
    image_index: i32,
    expected_tag: &str,
) -> sea_orm::Select<crate::entities::images::Entity> {
    use crate::entities::images::{Column as ImgCol, Entity as Images};

    Images::find()
        .filter(ImgCol::EntityId.eq(entity_id))
        .filter(ImgCol::ImageType.eq(image_type))
        .filter(ImgCol::ImageIndex.eq(image_index))
        .filter(ImgCol::Tag.eq(expected_tag))
}

/// Verify before overwriting a sibling local artwork file that `(entity_id,
/// image_type, image_index)` still carries `expected_tag` and has not been
/// replaced or deleted concurrently by a user.
pub async fn entity_image_slot_matches_tag(
    pool: &PgPool,
    entity_id: i64,
    image_type: &str,
    image_index: i32,
    expected_tag: &str,
) -> DbResult<bool> {
    entity_image_slot_matches_tag_query(entity_id, image_type, image_index, expected_tag)
        .exists(&orm_db(pool))
        .await
        .map_err(orm_err)
}

#[derive(FromQueryResult)]
struct PendingVersion {
    #[sea_orm(nested)]
    job: QueueModel,
    library_id: i64,
    version_path: Option<String>,
}

fn decode_queue_string_vec(value: &JsonValue, column: &str, item_id: i64) -> DbResult<Vec<String>> {
    serde::Deserialize::deserialize(value).map_err(|e| {
        DbError::InternalError(format!(
            "decode metadata_scrape_queue.{column} for item_id={item_id}: {e}"
        ))
    })
}

pub(super) fn queue_model_to_snapshot(m: &QueueModel) -> DbResult<QueueRowSnapshot> {
    let item_id = m.version_id;
    let image_paths = decode_queue_string_vec(&m.image_paths, "image_paths", item_id)?;
    let replace_local_image_paths =
        decode_queue_string_vec(&m.replace_image_paths, "replace_image_paths", item_id)?;
    Ok(QueueRowSnapshot {
        version_id: item_id,
        observed_type: m.observed_type.clone(),
        name: m.name.clone(),
        production_year: m.production_year,
        media_path: m.media_path.clone(),
        nfo_path: m.nfo_path.clone(),
        image_paths,
        replace_local_image_paths,
        force_title_search: m.force_title_search,
        is_new: m.is_new,
        attempts: m.attempts,
        updated_at: m.updated_at.with_timezone(&Utc),
    })
}

fn queue_model_to_item_and_snapshot(
    row: PendingVersion,
) -> DbResult<(ScrapeQueueItem, QueueRowSnapshot)> {
    let m = row.job;
    let snapshot = queue_model_to_snapshot(&m)?;
    let item = ScrapeQueueItem {
        item_id: m.version_id,
        library_id: row.library_id,
        item_type: m.observed_type,
        name: m.name,
        production_year: m.production_year,
        media_path: m.media_path,
        observed_version_path: row.version_path,
        nfo_path: m.nfo_path,
        image_paths: snapshot.image_paths.clone(),
        replace_local_image_paths: snapshot.replace_local_image_paths.clone(),
        force_title_search: m.force_title_search,
        is_new: m.is_new,
        attempts: m.attempts,
        next_retry_at: m.next_retry_at.with_timezone(&Utc),
        last_error: m.last_error,
    };
    Ok((item, snapshot))
}

fn queue_model_to_item(row: PendingVersion) -> DbResult<ScrapeQueueItem> {
    Ok(queue_model_to_item_and_snapshot(row)?.0)
}

fn push_unique_strings(target: &mut Vec<String>, incoming: &[String]) {
    for value in incoming {
        if !target.contains(value) {
            target.push(value.clone());
        }
    }
}

/// Transfer or coalesce `source_version_id`'s pending scrape queue row when a
/// redundant synthetic `Series`/`Season` version is merged into
/// `target_version_id`. Both versions must already be locked `FOR UPDATE`.
pub(crate) async fn transfer_synthetic_scrape_queue_tx(
    tx: &sea_orm::DatabaseTransaction,
    source_version_id: i64,
    target_version_id: i64,
) -> DbResult<TransferredScrapeQueue> {
    if source_version_id == target_version_id {
        return Ok(TransferredScrapeQueue::None);
    }
    let mut ids = vec![source_version_id, target_version_id];
    ids.sort_unstable();
    let rows = MetadataScrapeQueue::find()
        .filter(col_eq_any(QueueCol::VersionId, ids))
        .order_by_asc(QueueCol::VersionId)
        .lock_exclusive()
        .all(tx)
        .await
        .map_err(orm_err)?;
    let Some(src) = rows.iter().find(|r| r.version_id == source_version_id) else {
        return Ok(TransferredScrapeQueue::None);
    };
    let Some(tgt) = rows.iter().find(|r| r.version_id == target_version_id) else {
        MetadataScrapeQueue::update_many()
            .col_expr(QueueCol::VersionId, Expr::val(target_version_id))
            .filter(QueueCol::VersionId.eq(source_version_id))
            .exec(tx)
            .await
            .map_err(orm_err)?;
        return Ok(TransferredScrapeQueue::MovedUncontested {
            from: source_version_id,
            to: target_version_id,
        });
    };
    let mut merged_images =
        decode_queue_string_vec(&tgt.image_paths, "image_paths", tgt.version_id)?;
    let src_images = decode_queue_string_vec(&src.image_paths, "image_paths", src.version_id)?;
    push_unique_strings(&mut merged_images, &src_images);

    let mut merged_replace = decode_queue_string_vec(
        &tgt.replace_image_paths,
        "replace_image_paths",
        tgt.version_id,
    )?;
    let src_replace = decode_queue_string_vec(
        &src.replace_image_paths,
        "replace_image_paths",
        src.version_id,
    )?;
    push_unique_strings(&mut merged_replace, &src_replace);
    push_unique_strings(&mut merged_images, &merged_replace);

    let merged_force = tgt.force_title_search || src.force_title_search;
    let merged_is_new = tgt.is_new || src.is_new;
    let merged_nfo = tgt.nfo_path.clone().or_else(|| src.nfo_path.clone());
    let merged_media = tgt.media_path.clone().or_else(|| src.media_path.clone());
    let merged_next_retry = std::cmp::min(tgt.next_retry_at, src.next_retry_at);
    let merged_images_json = serde_json::json!(merged_images);
    let merged_replace_json = serde_json::json!(merged_replace);
    let changed = merged_images_json != tgt.image_paths
        || merged_replace_json != tgt.replace_image_paths
        || merged_force != tgt.force_title_search
        || merged_is_new != tgt.is_new
        || merged_nfo != tgt.nfo_path
        || merged_media != tgt.media_path
        || merged_next_retry != tgt.next_retry_at;
    if changed {
        MetadataScrapeQueue::update_many()
            .col_expr(QueueCol::MediaPath, Expr::val(merged_media))
            .col_expr(QueueCol::NfoPath, Expr::val(merged_nfo))
            .col_expr(QueueCol::ImagePaths, Expr::val(merged_images_json))
            .col_expr(QueueCol::ReplaceImagePaths, Expr::val(merged_replace_json))
            .col_expr(QueueCol::ForceTitleSearch, Expr::val(merged_force))
            .col_expr(QueueCol::IsNew, Expr::val(merged_is_new))
            .col_expr(QueueCol::NextRetryAt, Expr::val(merged_next_retry))
            .col_expr(QueueCol::UpdatedAt, Expr::current_timestamp())
            .filter(QueueCol::VersionId.eq(target_version_id))
            .exec(tx)
            .await
            .map_err(orm_err)?;
    }
    MetadataScrapeQueue::delete_by_id(source_version_id)
        .exec(tx)
        .await
        .map_err(orm_err)?;
    Ok(TransferredScrapeQueue::CoalescedIntoExisting {
        from: source_version_id,
        to: target_version_id,
    })
}

pub(crate) async fn record_scrape_outcome_on<C: ConnectionTrait>(
    conn: &C,
    entity_id: i64,
    status: &str,
    error: Option<&str>,
    next_retry_at: Option<DateTime<Utc>>,
) -> DbResult<()> {
    let sanitized_error = error
        .filter(|_| matches!(status, "failed" | "needs_confirmation"))
        .map(sanitize_scrape_error);
    let effective_retry = next_retry_at
        .filter(|_| matches!(status, "failed" | "no_match"))
        .map(DateTimeWithTimeZone::from);

    MediaEntities::update_many()
        .col_expr(EntCol::ScrapeStatus, Expr::val(Some(status.to_owned())))
        .col_expr(EntCol::ScrapeError, Expr::val(sanitized_error))
        .col_expr(EntCol::ScrapeAttemptedAt, Expr::current_timestamp())
        .col_expr(EntCol::ScrapeNextRetryAt, Expr::val(effective_retry))
        .filter(EntCol::Id.eq(entity_id))
        .exec(conn)
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn record_scrape_outcome(
    pool: &PgPool,
    entity_id: i64,
    status: &str,
    error: Option<&str>,
    next_retry_at: Option<DateTime<Utc>>,
) -> DbResult<()> {
    let db = orm_db(pool);
    record_scrape_outcome_on(&db, entity_id, status, error, next_retry_at).await
}

fn can_catch_up_query(version_id: i64) -> sea_orm::Select<MediaVersions> {
    MediaVersions::find_by_id(version_id)
        .join(
            JoinType::InnerJoin,
            media_versions::Relation::MediaEntities.def(),
        )
        .filter(EntCol::IsLocked.eq(false))
        .filter(scrape_due_condition())
        .filter(Expr::cust(
            "NOT EXISTS ( \
                 SELECT 1 FROM metadata_scrape_queue q \
                 JOIN media_versions qv ON qv.id = q.version_id \
                 WHERE qv.entity_id = media_entities.id \
                   AND q.observed_type = media_entities.type \
             )",
        ))
}

/// Check the version's current owner, lock state, pending scan queue, and
/// retry window in the same snapshot.
pub async fn can_catch_up(pool: &PgPool, version_id: i64) -> DbResult<bool> {
    can_catch_up_query(version_id)
        .exists(&orm_db(pool))
        .await
        .map_err(orm_err)
}

query_result! {
    pub struct ScrapeTarget {
        pub entity_id: i64,
        pub library_id: i64,
        pub item_type: String,
        pub is_locked: bool,
        pub entity_date_modified: Option<DateTime<Utc>>,
        pub scrape_status: Option<String>,
        pub scrape_error: Option<String>,
        pub scrape_attempted_at: Option<DateTime<Utc>>,
        pub scrape_next_retry_at: Option<DateTime<Utc>>,
    }
    #[derive(FromQueryResult)]
    struct ScrapeTargetRow;
}

impl ScrapeTarget {
    pub fn scrape_state(&self) -> EntityScrapeState {
        EntityScrapeState {
            status: self.scrape_status.clone(),
            error: self.scrape_error.clone(),
            attempted_at: self.scrape_attempted_at,
            next_retry_at: self.scrape_next_retry_at,
        }
    }

    pub fn into_scrape_state(self) -> EntityScrapeState {
        EntityScrapeState {
            status: self.scrape_status,
            error: self.scrape_error,
            attempted_at: self.scrape_attempted_at,
            next_retry_at: self.scrape_next_retry_at,
        }
    }
}

/// A provider match may rebind a version. Resolve its current owner at
/// intake and again before dispatch without loading the catalog entry.
pub async fn scrape_target(pool: &PgPool, version_id: i64) -> DbResult<Option<ScrapeTarget>> {
    MediaEntities::find()
        .select_only()
        .column_as(EntCol::Id, "entity_id")
        .column_as(EntCol::Type, "item_type")
        .column_as(EntCol::DateModified, "entity_date_modified")
        .columns([
            EntCol::LibraryId,
            EntCol::IsLocked,
            EntCol::ScrapeStatus,
            EntCol::ScrapeError,
            EntCol::ScrapeAttemptedAt,
            EntCol::ScrapeNextRetryAt,
        ])
        .join(
            JoinType::InnerJoin,
            media_versions::Relation::MediaEntities.def().rev(),
        )
        .filter(VerCol::Id.eq(version_id))
        .into_model::<ScrapeTargetRow>()
        .one(&orm_db(pool))
        .await
        .map(|row| row.map(Into::into))
        .map_err(orm_err)
}

#[derive(Debug, DerivePartialModel)]
#[sea_orm(entity = "MediaEntities")]
struct EntityScrapePartial {
    id: i64,
    scrape_status: Option<String>,
    scrape_error: Option<String>,
    scrape_attempted_at: Option<DateTime<Utc>>,
    scrape_next_retry_at: Option<DateTime<Utc>>,
}

pub async fn get_entity_scrape_states(
    pool: &PgPool,
    entity_ids: &[i64],
) -> DbResult<HashMap<i64, EntityScrapeState>> {
    let mut states = HashMap::with_capacity(entity_ids.len());
    if entity_ids.is_empty() {
        return Ok(states);
    }
    let db = orm_db(pool);
    let rows = MediaEntities::find()
        .filter(col_eq_any(EntCol::Id, entity_ids.to_vec()))
        .into_partial_model::<EntityScrapePartial>()
        .all(&db)
        .await
        .map_err(orm_err)?;
    for row in rows {
        states.insert(
            row.id,
            EntityScrapeState {
                status: row.scrape_status,
                error: row.scrape_error,
                attempted_at: row.scrape_attempted_at,
                next_retry_at: row.scrape_next_retry_at,
            },
        );
    }
    Ok(states)
}

/// Only persist live versions eligible for automatic scraping. A rescan may
/// supply newer paths but must retain any retry deadline and attempt count.
pub async fn enqueue_scrape_queue_items(pool: &PgPool, items: &[ScrapeQueueItem]) -> DbResult<u64> {
    Ok(enqueue_scan_scrapes(pool, items).await?.0)
}

fn entry_observed_moved(
    item: &ScrapeQueueItem,
    live_path: Option<&str>,
    is_synthetic: bool,
) -> bool {
    // Only physical items can use the discovery path as a fallback snapshot.
    let expected_version_path = item.observed_version_path.as_ref().or((!is_synthetic)
        .then_some(&item.media_path)
        .and_then(|p| p.as_ref()));
    expected_version_path.is_some_and(|exp| Some(exp.as_str()) != live_path)
}

/// Coalesce duplicate observations for the same locked version within one
/// enqueue batch. Durable intent flags (`force_title_search`, `is_new`) are
/// OR'd across all entries, while path companions (`nfo_path`, `image_paths`,
/// `replace_local_image_paths`) are retained only from observations matching
/// the locked live version path. Returns `(coalesced_item, all_moved)`.
fn coalesce_queue_entries(
    entries: &[&ScrapeQueueItem],
    live_path: Option<&str>,
    is_synthetic: bool,
) -> (ScrapeQueueItem, bool) {
    let mut coalesced = entries[0].clone();
    coalesced.media_path = None;
    coalesced.nfo_path = None;
    coalesced.image_paths.clear();
    coalesced.replace_local_image_paths.clear();
    coalesced.force_title_search = false;
    coalesced.is_new = false;

    let mut any_unmoved = false;
    for entry in entries {
        coalesced.force_title_search |= entry.force_title_search;
        coalesced.is_new |= entry.is_new;
        if entry_observed_moved(entry, live_path, is_synthetic) {
            if coalesced.name.trim().is_empty() && !entry.name.trim().is_empty() {
                coalesced.name.clone_from(&entry.name);
            }
            if coalesced.production_year.is_none() && entry.production_year.is_some() {
                coalesced.production_year = entry.production_year;
            }
            continue;
        }
        any_unmoved = true;
        if !entry.name.trim().is_empty() {
            coalesced.name.clone_from(&entry.name);
        }
        if entry.production_year.is_some() {
            coalesced.production_year = entry.production_year;
        }
        if let Some(media) = entry.media_path.as_deref().filter(|p| !p.trim().is_empty()) {
            coalesced.media_path = Some(media.to_owned());
        }
        if let Some(nfo) = entry.nfo_path.as_deref().filter(|p| !p.trim().is_empty()) {
            coalesced.nfo_path = Some(nfo.to_owned());
        }
        push_unique_strings(&mut coalesced.image_paths, &entry.image_paths);
        push_unique_strings(
            &mut coalesced.replace_local_image_paths,
            &entry.replace_local_image_paths,
        );
    }
    if any_unmoved {
        push_unique_strings(
            &mut coalesced.image_paths,
            &coalesced.replace_local_image_paths.clone(),
        );
        if is_synthetic {
            // An unchanged primary folder can coexist with a secondary folder's assets.
            coalesced.media_path = coalesced
                .media_path
                .or_else(|| live_path.map(str::to_owned));
        } else {
            coalesced.media_path = live_path.map(str::to_owned);
        }
    } else {
        // The scanner captured pre-rename companions. Drop them for new rows
        // and retain the queue's already rewritten paths on conflict.
        coalesced.media_path = live_path.map(str::to_owned);
    }
    (coalesced, !any_unmoved)
}

/// Report backoff separately from deletion, a changed path or a lock. A watcher
/// can apply edits to those live versions without spending a provider retry.
pub async fn enqueue_scan_scrapes<'a>(
    pool: &PgPool,
    items: &'a [ScrapeQueueItem],
) -> DbResult<(u64, Vec<&'a ScrapeQueueItem>)> {
    if items.is_empty() {
        return Ok((0, Vec::new()));
    }

    let mut candidates: BTreeMap<i64, Vec<&'a ScrapeQueueItem>> = BTreeMap::new();
    for item in items {
        candidates.entry(item.item_id).or_default().push(item);
    }
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    // Follow library cascades and version deletion in the same order. SHARE
    // also waits for a rename's NO KEY UPDATE before reading its final path.
    let libraries: Vec<_> = candidates
        .values()
        .flat_map(|group| group.iter().map(|item| item.library_id))
        .collect();
    let pinned = pin_libraries_ordered(&tx, &libraries).await?;
    let ids = candidates
        .iter()
        .filter_map(|(&id, group)| {
            group
                .iter()
                .any(|item| pinned.contains(&item.library_id))
                .then_some(id)
        })
        .collect::<Vec<_>>();
    let versions = super::items::lock_version_owners(&tx, &ids).await?;
    let can_scrape: Expr = Expr::case(scrape_due_condition(), true)
        .finally(false)
        .into();
    let unlocked: HashMap<_, _> = MediaEntities::find()
        .select_only()
        .columns([EntCol::Id, EntCol::Type])
        .column_as(can_scrape, "can_scrape")
        .filter(col_in_scope(
            EntCol::Id,
            versions.iter().map(|v| v.entity_id),
        ))
        .filter(EntCol::IsLocked.eq(false))
        .into_tuple::<(i64, String, bool)>()
        .all(&tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|(id, kind, ready)| (id, (kind, ready)))
        .collect();

    let mut deferred = Vec::new();
    let mut batch = Vec::with_capacity(versions.len());
    let mut stale = Vec::new();
    for version in versions {
        let id = version.id;
        let path = version.path;
        let is_synthetic = version.is_synthetic;
        let Some((kind, ready)) = unlocked.get(&version.entity_id) else {
            continue;
        };
        let matching: Vec<&'a ScrapeQueueItem> = candidates[&id]
            .iter()
            .copied()
            .filter(|entry| entry.library_id == version.library_id && &entry.item_type == kind)
            .collect();
        if matching.is_empty() {
            continue;
        }
        if !ready {
            for entry in matching {
                if !entry_observed_moved(entry, path.as_deref(), is_synthetic) {
                    deferred.push(entry);
                }
            }
            continue;
        }
        let (coalesced, all_moved) =
            coalesce_queue_entries(&matching, path.as_deref(), is_synthetic);
        if all_moved {
            stale.push(id);
        }
        batch.push(coalesced);
    }
    if batch.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok((0, deferred));
    }
    // Report eligible versions even if a pending job already has exactly
    // this payload. A replay after a partial enqueue must not rewrite it.
    let accepted = batch.len() as u64;
    let payload = serde_json::to_value(batch)
        .map_err(|e| DbError::InternalError(format!("serialize scrape queue items: {e}")))?;
    // arch-guard: allow-raw-sql(PG19 ordered jsonb_to_recordset upsert preserves companions and merges replacement paths)
    tx.execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"INSERT INTO metadata_scrape_queue AS q
                   (version_id, observed_type, name, production_year, media_path,
                    nfo_path, image_paths, replace_image_paths, force_title_search, is_new)
               SELECT i.item_id, i.item_type, i.name, i.production_year,
                      i.media_path, i.nfo_path, i.image_paths,
                      COALESCE(i.replace_local_image_paths, '[]'::jsonb),
                      i.force_title_search, i.is_new
               FROM jsonb_to_recordset($1::jsonb) AS i(
                   item_id bigint, item_type text, name text, production_year int,
                   media_path text, nfo_path text, image_paths jsonb,
                   replace_local_image_paths jsonb, force_title_search bool, is_new bool
               )
               ORDER BY i.item_id
               ON CONFLICT (version_id) DO UPDATE SET
                   name = EXCLUDED.name, observed_type = EXCLUDED.observed_type,
                   production_year = EXCLUDED.production_year,
                   media_path = CASE WHEN q.version_id = ANY($2::bigint[]) THEN COALESCE(q.media_path, EXCLUDED.media_path) ELSE EXCLUDED.media_path END,
                   nfo_path = CASE WHEN q.version_id = ANY($2::bigint[]) THEN q.nfo_path ELSE EXCLUDED.nfo_path END,
                   image_paths = CASE WHEN q.version_id = ANY($2::bigint[]) THEN q.image_paths ELSE EXCLUDED.image_paths END,
                   replace_image_paths = CASE
                       WHEN q.version_id = ANY($2::bigint[]) THEN q.replace_image_paths
                       WHEN EXCLUDED.replace_image_paths = '[]'::jsonb THEN q.replace_image_paths
                       WHEN q.replace_image_paths = '[]'::jsonb THEN EXCLUDED.replace_image_paths
                       ELSE COALESCE((
                           SELECT jsonb_agg(val ORDER BY src, ord)
                           FROM (
                               SELECT DISTINCT ON (val) val, src, ord
                               FROM (
                                   SELECT val, 0 AS src, ord
                                   FROM jsonb_array_elements_text(q.replace_image_paths) WITH ORDINALITY AS a(val, ord)
                                   UNION ALL
                                   SELECT val, 1 AS src, ord
                                   FROM jsonb_array_elements_text(EXCLUDED.replace_image_paths) WITH ORDINALITY AS b(val, ord)
                               ) merged
                               ORDER BY val, src, ord
                           ) deduped
                       ), '[]'::jsonb)
                   END,
                   force_title_search = EXCLUDED.force_title_search OR q.force_title_search,
                   is_new = EXCLUDED.is_new OR q.is_new, updated_at = NOW()
               WHERE (q.name, q.observed_type, q.production_year) IS DISTINCT FROM
                     (EXCLUDED.name, EXCLUDED.observed_type, EXCLUDED.production_year)
                  OR (EXCLUDED.force_title_search AND NOT q.force_title_search)
                  OR (EXCLUDED.is_new AND NOT q.is_new)
                  OR (NOT (q.version_id = ANY($2::bigint[]))
                      AND NOT (q.replace_image_paths @> EXCLUDED.replace_image_paths))
                  OR CASE WHEN q.version_id = ANY($2::bigint[])
                          THEN q.media_path IS NULL AND EXCLUDED.media_path IS NOT NULL
                          ELSE (q.media_path, q.nfo_path, q.image_paths) IS DISTINCT FROM
                               (EXCLUDED.media_path, EXCLUDED.nfo_path, EXCLUDED.image_paths)
                     END"#,
            [payload.into(), stale.into()],
        ))
        .await
        .map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok((accepted, deferred))
}

// A tie requires manual identification. Other failures with no deadline
// are terminal until an explicit retry.
// The queue, rescans and catch-up jobs must all respect this distinction.
fn automatic_retry_allowed() -> Condition {
    Condition::any()
        .add(Expr::col((MediaEntities, EntCol::ScrapeStatus)).is_null())
        .add(Expr::col((MediaEntities, EntCol::ScrapeStatus)).is_in(["ok", "no_match"]))
        .add(
            Condition::all()
                .add(Expr::col((MediaEntities, EntCol::ScrapeStatus)).eq("failed"))
                .add(Expr::col((MediaEntities, EntCol::ScrapeNextRetryAt)).is_not_null()),
        )
}

fn scrape_due_condition() -> Condition {
    Condition::all().add(automatic_retry_allowed()).add(
        Condition::any()
            .add(Expr::col((MediaEntities, EntCol::ScrapeNextRetryAt)).is_null())
            .add(
                Expr::col((MediaEntities, EntCol::ScrapeNextRetryAt))
                    .lte(Expr::current_timestamp()),
            ),
    )
}

const SCRAPE_TYPE_PRIORITY_SQL: &str = "\
    CASE metadata_scrape_queue.observed_type \
        WHEN 'Series' THEN 0 \
        WHEN 'Season' THEN 1 \
        WHEN 'Episode' THEN 2 \
        ELSE 3 \
    END";

/// Defer a queued `Season`/`Episode` behind its parent `Series` queue row ONLY
/// when the child lacks its own direct trusted provider ID AND the parent
/// `Series` is actionable (unlocked, automatically retryable, and still lacks
/// a trusted provider ID). Locked, terminal, or already-identified parents
/// never starve children.
const PARENT_SERIES_DEPENDENCY_SQL: &str = "\
    NOT ( \
        media_entities.type IN ('Season', 'Episode') \
        AND NOT EXISTS ( \
            SELECT 1 FROM media_entity_provider_ids cp \
            WHERE cp.entity_id = media_entities.id \
              AND cp.provider IN ('tmdb', 'tvdb', 'imdb', 'bangumi') \
        ) \
        AND EXISTS ( \
            SELECT 1 \
            FROM media_entities ps \
            JOIN media_versions pv ON pv.entity_id = ps.id \
            JOIN metadata_scrape_queue pq ON pq.version_id = pv.id \
            WHERE ps.type = 'Series' \
              AND pq.observed_type = 'Series' \
              AND ps.id = CASE media_entities.tv_parent_type \
                  WHEN 'Series' THEN media_entities.tv_parent_id \
                  WHEN 'Season' THEN ( \
                      SELECT s.tv_parent_id \
                      FROM media_entities s \
                      WHERE s.id = media_entities.tv_parent_id \
                        AND s.tv_parent_type = 'Series' \
                  ) \
                  ELSE NULL \
              END \
              AND NOT ps.is_locked \
              AND ( \
                  ps.scrape_status IS NULL \
                  OR ps.scrape_status IN ('ok', 'no_match') \
                  OR (ps.scrape_status = 'failed' AND ps.scrape_next_retry_at IS NOT NULL) \
              ) \
              AND NOT EXISTS ( \
                  SELECT 1 FROM media_entity_provider_ids pp \
                  WHERE pp.entity_id = ps.id \
                    AND pp.provider IN ('tmdb', 'tvdb', 'imdb', 'bangumi') \
              ) \
        ) \
    )";

pub async fn list_due_scrape_queue_items(
    pool: &PgPool,
    limit: i64,
) -> DbResult<Vec<ScrapeQueueItem>> {
    list_due_scrapes_excluding_libraries(pool, limit, &[]).await
}

pub async fn list_due_scrapes_excluding_libraries(
    pool: &PgPool,
    limit: i64,
    busy: &[i64],
) -> DbResult<Vec<ScrapeQueueItem>> {
    let rows = ordered_due_scrapes(limit, busy, &[])
        .into_model::<PendingVersion>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    rows.into_iter().map(queue_model_to_item).collect()
}

/// Admission only needs the version, type and library. Decode paths and other
/// mutable payload under the version guard, where an invalid document fails
/// just that item instead of poisoning the entire page.
pub async fn list_resume_candidates(
    pool: &PgPool,
    limit: i64,
    busy: &[i64],
    stopped_items: &[i64],
) -> DbResult<Vec<ScrapeQueueItem>> {
    let rows = ordered_due_scrapes(limit, busy, stopped_items)
        .select_only()
        .column(QueueCol::VersionId)
        .column(QueueCol::ObservedType)
        .column(VerCol::LibraryId)
        .into_tuple::<(i64, String, i64)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows
        .into_iter()
        .map(|(item_id, item_type, library_id)| ScrapeQueueItem {
            item_id,
            item_type,
            library_id,
            ..Default::default()
        })
        .collect())
}

fn ordered_due_scrapes(
    limit: i64,
    busy: &[i64],
    stopped_items: &[i64],
) -> sea_orm::Select<MetadataScrapeQueue> {
    due_scrapes()
        .filter(resume_scope(busy, stopped_items))
        .order_by_asc(Expr::cust(SCRAPE_TYPE_PRIORITY_SQL))
        .order_by_asc(QueueCol::NextRetryAt)
        .order_by_asc(VerCol::LibraryId)
        .order_by_asc(QueueCol::VersionId)
        .limit(limit.clamp(0, 1000) as u64)
}

fn due_scrapes() -> sea_orm::Select<MetadataScrapeQueue> {
    MetadataScrapeQueue::find()
        .join(JoinType::InnerJoin, QueueRel::MediaVersions.def())
        .join(
            JoinType::InnerJoin,
            media_versions::Relation::MediaEntities.def(),
        )
        .filter(
            Expr::col((QueueCol::NextRetryAt.entity_name(), QueueCol::NextRetryAt))
                .lte(Expr::current_timestamp()),
        )
        .filter(EntCol::IsLocked.eq(false))
        .filter(
            Expr::col((MediaEntities, EntCol::Type))
                .equals((MetadataScrapeQueue, QueueCol::ObservedType)),
        )
        .filter(scrape_due_condition())
        .filter(Expr::cust(PARENT_SERIES_DEPENDENCY_SQL))
        .column(VerCol::LibraryId)
        .column_as(VerCol::Path, "version_path")
}

/// A page read before waiting for a library or version may have obsolete
/// paths or options. Read the actual work, eligibility, and ownership snapshot
/// in one statement.
pub async fn due_scrape_queue_item_with_snapshot(
    pool: &PgPool,
    item_id: i64,
) -> DbResult<Option<(ScrapeQueueItem, QueueRowSnapshot)>> {
    due_scrapes()
        .filter(QueueCol::VersionId.eq(item_id))
        .into_model::<PendingVersion>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?
        .map(queue_model_to_item_and_snapshot)
        .transpose()
}

pub async fn due_scrape_queue_item(
    pool: &PgPool,
    item_id: i64,
) -> DbResult<Option<ScrapeQueueItem>> {
    Ok(due_scrape_queue_item_with_snapshot(pool, item_id)
        .await?
        .map(|(item, _)| item))
}

/// Capture any pre-existing queue row snapshot for `item_id` (including
/// deferred rows) before manual remote I/O begins.
pub async fn queue_row_snapshot(pool: &PgPool, item_id: i64) -> DbResult<Option<QueueRowSnapshot>> {
    MetadataScrapeQueue::find_by_id(item_id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?
        .as_ref()
        .map(queue_model_to_snapshot)
        .transpose()
}

pub async fn scrape_queue_item_due(pool: &PgPool, item_id: i64) -> DbResult<bool> {
    due_scrapes()
        .filter(QueueCol::VersionId.eq(item_id))
        .exists(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub(crate) async fn complete_scrape_queue_item_on<C: ConnectionTrait>(
    conn: &C,
    item_id: i64,
) -> DbResult<()> {
    MetadataScrapeQueue::delete_by_id(item_id)
        .exec(conn)
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn complete_scrape_queue_item(pool: &PgPool, item_id: i64) -> DbResult<()> {
    let db = orm_db(pool);
    complete_scrape_queue_item_on(&db, item_id).await
}

pub async fn count_pending_scrape_queue(pool: &PgPool) -> DbResult<i64> {
    let db = orm_db(pool);
    let count = MetadataScrapeQueue::find()
        .count(&db)
        .await
        .map_err(orm_err)?;
    Ok(i64::try_from(count).unwrap_or(i64::MAX))
}

/// Returns seconds until the earliest queued scrape item becomes due according
/// to PostgreSQL's own clock, or `None` when the queue is empty.
pub async fn next_due_delay_secs(pool: &PgPool) -> DbResult<Option<f64>> {
    next_due_delay_excluding(pool, &[], &[]).await
}

fn resume_scope(libraries: &[i64], items: &[i64]) -> Condition {
    let mut scope = Condition::all();
    if !libraries.is_empty() {
        scope = scope.add(col_ne_all(VerCol::LibraryId, libraries.to_vec()));
    }
    if !items.is_empty() {
        scope = scope.add(col_ne_all(QueueCol::VersionId, items.to_vec()));
    }
    scope
}

pub async fn next_due_delay_excluding(
    pool: &PgPool,
    libraries: &[i64],
    items: &[i64],
) -> DbResult<Option<f64>> {
    // PostgreSQL GREATEST ignores a NULL entity deadline.
    let select = Query::select()
        .expr(Expr::cust(
            "EXTRACT(EPOCH FROM (MIN(GREATEST(metadata_scrape_queue.next_retry_at, \
             media_entities.scrape_next_retry_at)) - NOW()))::double precision",
        ))
        .from(MetadataScrapeQueue)
        .inner_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::Id))
                .equals((MetadataScrapeQueue, QueueCol::VersionId)),
        )
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(EntCol::IsLocked.eq(false))
        .and_where(
            Expr::col((MediaEntities, EntCol::Type))
                .equals((MetadataScrapeQueue, QueueCol::ObservedType)),
        )
        .cond_where(resume_scope(libraries, items))
        .cond_where(automatic_retry_allowed())
        .and_where(Expr::cust(PARENT_SERIES_DEPENDENCY_SQL))
        .take();
    Ok(fetch_optional_value::<Option<f64>>(&orm_db(pool), &select)
        .await?
        .flatten())
}

pub enum ScrapeResult<'a> {
    Ok,
    NoMatch,
    NeedsConfirmation(&'a str),
    RetryableFailure(&'a str),
    PermanentFailure(&'a str),
    Locked,
    /// A reset or redirect would discard fields protected on the locked owner.
    FieldLocked,
}

// One initial attempt followed by at most one retry per interval.
// Exhaustion must close the entity AND remove the pending version.
fn retry_delay(attempts: Option<i32>, previous_minutes: Option<i64>) -> Option<Duration> {
    const MINUTES: [i64; 5] = [5, 15, 60, 360, 1440];
    // Manual and catch-up attempts may have no queued version. Their last
    // failed interval still identifies the next step until an explicit reset.
    let index = match attempts {
        Some(n) => std::cmp::Ord::max(n, 0) as usize,
        None => MINUTES.partition_point(|&delay| delay <= previous_minutes.unwrap_or_default()),
    };
    MINUTES.get(index).copied().map(Duration::minutes)
}

#[derive(Debug, FromQueryResult)]
struct ScrapeTargetLock {
    entity_id: i64,
    item_type: String,
    is_locked: bool,
    locked_fields: JsonValue,
    scrape_status: Option<String>,
    now: DateTime<Utc>,
    previous_minutes: Option<i64>,
}

/// Resolve the version again after identification or deduplication. Persist
/// history and acknowledge the job together so a crash cannot split them.
pub async fn finish_scrape_attempt(
    pool: &PgPool,
    item_id: i64,
    result: ScrapeResult<'_>,
) -> DbResult<()> {
    finish_scrape_attempt_inner(pool, item_id, result).await
}

async fn entity_has_competing_queue_row(
    tx: &sea_orm::DatabaseTransaction,
    entity_id: i64,
    entity_type: &str,
) -> DbResult<bool> {
    MetadataScrapeQueue::find()
        .join(JoinType::InnerJoin, QueueRel::MediaVersions.def())
        .filter(VerCol::EntityId.eq(entity_id))
        .filter(QueueCol::ObservedType.eq(entity_type))
        .exists(tx)
        .await
        .map_err(orm_err)
}

async fn load_scrape_target_lock(
    tx: &sea_orm::DatabaseTransaction,
    entity_id: i64,
) -> DbResult<Option<ScrapeTargetLock>> {
    // arch-guard: allow-raw-sql(PostgreSQL interval extraction for the previous retry delay under the validated owner lock)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT e.id AS entity_id, e.type AS item_type, e.is_locked, e.locked_fields, e.scrape_status,
                NOW() AS now,
                CASE WHEN e.scrape_status = 'failed' THEN
                    EXTRACT(EPOCH FROM e.scrape_next_retry_at - e.scrape_attempted_at)::bigint / 60
                END AS previous_minutes
           FROM media_entities e WHERE e.id = $1",
        [entity_id.into()],
    );
    fetch_optional::<ScrapeTargetLock>(tx, stmt).await
}

enum QueueSettlementOutcome {
    Superseded,
    Applied(Option<DateTime<Utc>>),
}

async fn apply_owned_queue_settlement(
    tx: &sea_orm::DatabaseTransaction,
    target: &ScrapeTargetLock,
    result: &ScrapeResult<'_>,
    expected: &QueueRowSnapshot,
) -> DbResult<QueueSettlementOutcome> {
    let Some(model) = MetadataScrapeQueue::find_by_id(expected.version_id)
        .lock_exclusive()
        .one(tx)
        .await
        .map_err(orm_err)?
    else {
        return Ok(QueueSettlementOutcome::Superseded);
    };
    if queue_model_to_snapshot(&model)? != *expected {
        return Ok(QueueSettlementOutcome::Superseded);
    }
    let retry =
        persist_queue_result(tx, target, result, expected.version_id, model.attempts).await?;
    Ok(QueueSettlementOutcome::Applied(retry))
}

/// Both callers have locked the queue row. Only a retry with remaining
/// budget keeps it alive, including when the entity has a later retry floor.
async fn persist_queue_result(
    tx: &sea_orm::DatabaseTransaction,
    target: &ScrapeTargetLock,
    result: &ScrapeResult<'_>,
    version_id: i64,
    attempts: i32,
) -> DbResult<Option<DateTime<Utc>>> {
    let retry = entity_retry(target, result, Some(attempts));
    if let (ScrapeResult::RetryableFailure(error), Some(at)) = (result, retry) {
        MetadataScrapeQueue::update_many()
            .col_expr(QueueCol::Attempts, Expr::col(QueueCol::Attempts).add(1))
            .col_expr(QueueCol::NextRetryAt, Expr::val(at))
            .col_expr(QueueCol::LastError, Expr::val(sanitize_scrape_error(error)))
            .col_expr(QueueCol::UpdatedAt, Expr::current_timestamp())
            .filter(QueueCol::VersionId.eq(version_id))
            .exec(tx)
            .await
            .map_err(orm_err)?;
    } else {
        complete_scrape_queue_item_on(tx, version_id).await?;
    }
    Ok(retry)
}

fn scrape_result_status<'a>(result: &ScrapeResult<'a>) -> Option<(&'static str, Option<&'a str>)> {
    match *result {
        ScrapeResult::Locked | ScrapeResult::FieldLocked => None,
        ScrapeResult::Ok => Some(("ok", None)),
        ScrapeResult::NoMatch => Some(("no_match", None)),
        ScrapeResult::NeedsConfirmation(reason) => Some(("needs_confirmation", Some(reason))),
        ScrapeResult::PermanentFailure(error) | ScrapeResult::RetryableFailure(error) => {
            Some(("failed", Some(error)))
        }
    }
}

fn entity_retry(
    target: &ScrapeTargetLock,
    result: &ScrapeResult<'_>,
    attempts: Option<i32>,
) -> Option<DateTime<Utc>> {
    match result {
        ScrapeResult::RetryableFailure(_) => {
            retry_delay(attempts, target.previous_minutes).map(|delay| target.now + delay)
        }
        ScrapeResult::NoMatch => Some(target.now + Duration::hours(24)),
        ScrapeResult::Locked
        | ScrapeResult::FieldLocked
        | ScrapeResult::Ok
        | ScrapeResult::NeedsConfirmation(_)
        | ScrapeResult::PermanentFailure(_) => None,
    }
}

async fn settle_locked_attempt_tx(
    tx: &sea_orm::DatabaseTransaction,
    target: &ScrapeTargetLock,
    result: &ScrapeResult<'_>,
    queue: &QueueSettlement,
) -> DbResult<bool> {
    if !target.is_locked
        && target.scrape_status.as_deref() != Some("needs_confirmation")
        && (!matches!(result, ScrapeResult::FieldLocked)
            || super::items::decode_locked_fields(&target.locked_fields)?.is_empty())
    {
        return Ok(false);
    }
    match queue {
        QueueSettlement::Queued(Some(expected_q)) | QueueSettlement::Manual(Some(expected_q)) => {
            Ok(matches!(
                apply_owned_queue_settlement(tx, target, result, expected_q).await?,
                QueueSettlementOutcome::Applied(_)
            ))
        }
        QueueSettlement::Queued(None) => Ok(false),
        QueueSettlement::Manual(None) | QueueSettlement::CatchUp => Ok(true),
    }
}

async fn resolve_settlement_retry_tx(
    tx: &sea_orm::DatabaseTransaction,
    target: &ScrapeTargetLock,
    result: &ScrapeResult<'_>,
    queue: &QueueSettlement,
) -> DbResult<QueueSettlementOutcome> {
    match queue {
        QueueSettlement::Queued(Some(expected_q)) | QueueSettlement::Manual(Some(expected_q)) => {
            apply_owned_queue_settlement(tx, target, result, expected_q).await
        }
        QueueSettlement::Queued(None) => Ok(QueueSettlementOutcome::Superseded),
        QueueSettlement::Manual(None) | QueueSettlement::CatchUp => {
            if entity_has_competing_queue_row(tx, target.entity_id, &target.item_type).await? {
                return Ok(QueueSettlementOutcome::Superseded);
            }
            Ok(QueueSettlementOutcome::Applied(entity_retry(
                target, result, None,
            )))
        }
    }
}

/// Atomically verify the observed pre-settlement identity/hierarchy/lock
/// snapshot, check competing queue ownership, acknowledge only an unchanged
/// owned queue payload, and record entity scrape state inside one transaction.
pub async fn settle_scrape_attempt(
    pool: &PgPool,
    version_id: i64,
    result: ScrapeResult<'_>,
    observed: Option<&ObservedScrapeIdentity>,
    queue: &QueueSettlement,
) -> DbResult<SettlementOutcome> {
    if let QueueSettlement::Queued(Some(snapshot)) | QueueSettlement::Manual(Some(snapshot)) = queue
        && snapshot.version_id != version_id
    {
        return Ok(SettlementOutcome::SkippedStaleOrSuperseded);
    }
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    let entity_id = match super::items::lock_item_for_edit(&tx, version_id).await {
        Ok(id) => id,
        Err(DbError::NotFound(_)) => {
            tx.rollback().await.map_err(orm_err)?;
            return Ok(SettlementOutcome::SkippedStaleOrSuperseded);
        }
        Err(error) => return Err(error),
    };
    if let Some(expected) = observed {
        let matches = load_observed_scrape_identity_tx(&tx, version_id, entity_id)
            .await?
            .is_some_and(|live| expected.matches_live(&live));
        if !matches {
            tx.rollback().await.map_err(orm_err)?;
            return Ok(SettlementOutcome::SkippedStaleOrSuperseded);
        }
    }
    let Some(target) = load_scrape_target_lock(&tx, entity_id).await? else {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(SettlementOutcome::SkippedStaleOrSuperseded);
    };

    let Some((status, error)) = scrape_result_status(&result) else {
        if !settle_locked_attempt_tx(&tx, &target, &result, queue).await? {
            tx.rollback().await.map_err(orm_err)?;
            return Ok(SettlementOutcome::SkippedStaleOrSuperseded);
        }
        tx.commit().await.map_err(orm_err)?;
        return Ok(SettlementOutcome::Settled);
    };
    let QueueSettlementOutcome::Applied(retry) =
        resolve_settlement_retry_tx(&tx, &target, &result, queue).await?
    else {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(SettlementOutcome::SkippedStaleOrSuperseded);
    };

    commit_history(tx, target.entity_id, status, error, retry).await?;
    Ok(SettlementOutcome::Settled)
}

async fn commit_history(
    tx: sea_orm::DatabaseTransaction,
    entity_id: i64,
    status: &str,
    error: Option<&str>,
    retry: Option<DateTime<Utc>>,
) -> DbResult<()> {
    record_scrape_outcome_on(&tx, entity_id, status, error, retry).await?;
    tx.commit().await.map_err(orm_err)
}

async fn finish_scrape_attempt_inner(
    pool: &PgPool,
    item_id: i64,
    result: ScrapeResult<'_>,
) -> DbResult<()> {
    let Some((status, error)) = scrape_result_status(&result) else {
        let queue = QueueSettlement::Manual(queue_row_snapshot(pool, item_id).await?);
        settle_scrape_attempt(pool, item_id, result, None, &queue).await?;
        return Ok(());
    };
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    // A joined SELECT FOR UPDATE can wait on the old owner and then return
    // its stale version mapping. Use the same validated owner as item edits.
    let entity_id = match super::items::lock_item_for_edit(&tx, item_id).await {
        Ok(id) => id,
        Err(DbError::NotFound(_)) => return Ok(()),
        Err(error) => return Err(error),
    };
    let Some(target) = load_scrape_target_lock(&tx, entity_id).await? else {
        return Ok(());
    };
    let attempts = MetadataScrapeQueue::find_by_id(item_id)
        .lock_exclusive()
        .select_only()
        .column(QueueCol::Attempts)
        .into_tuple::<i32>()
        .one(&tx)
        .await
        .map_err(orm_err)?;
    let retry = match attempts {
        Some(count) => persist_queue_result(&tx, &target, &result, item_id, count).await?,
        None => entity_retry(&target, &result, None),
    };
    commit_history(tx, target.entity_id, status, error, retry).await?;
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub enum MetadataIssue {
    Unmatched,
    NoMatch,
    NeedsConfirmation,
    Failed,
    MissingOverview,
}

impl MetadataIssue {
    pub(super) fn predicate(self) -> &'static str {
        match self {
            Self::Unmatched => {
                r#" AND NOT EXISTS (
                    SELECT 1 FROM media_entity_provider_ids p
                    WHERE p.entity_id = media_items.id
                      AND p.provider IN ('tmdb','tvdb','imdb','bangumi')
                )"#
            }
            Self::NoMatch => " AND media_items.scrape_status = 'no_match'",
            Self::NeedsConfirmation => " AND media_items.scrape_status = 'needs_confirmation'",
            Self::Failed => " AND media_items.scrape_status = 'failed'",
            Self::MissingOverview => " AND COALESCE(media_items.overview, '') !~ '[^[:space:]]'",
        }
    }
}

fn retry_eligible(status: Option<&str>) -> Condition {
    Condition::all()
        .add(Expr::cust(
            "scrape_status IN ('failed', 'no_match') AND NOT is_locked \
             AND primary_version_id IS NOT NULL \
             AND type IN ('Movie', 'Series', 'Season', 'Episode')",
        ))
        .add_option(status.map(|status| EntCol::ScrapeStatus.eq(status)))
}

fn scrape_counts_query(library_id: Option<i64>) -> sea_orm::sea_query::SelectStatement {
    let mut queue_subquery = Query::select();
    queue_subquery
        .expr(Expr::cust("COUNT(*)"))
        .from(MetadataScrapeQueue)
        .inner_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::Id))
                .equals((MetadataScrapeQueue, QueueCol::VersionId)),
        )
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(Expr::col((MediaEntities, EntCol::IsLocked)).eq(false))
        .and_where(
            Expr::col((MediaEntities, EntCol::Type))
                .equals((MetadataScrapeQueue, QueueCol::ObservedType)),
        )
        .cond_where(automatic_retry_allowed());
    if let Some(lid) = library_id {
        queue_subquery.and_where(Expr::col((MediaVersions, VerCol::LibraryId)).eq(lid));
    }

    let mut select = Query::select();
    select
        .expr(Expr::SubQuery(
            None,
            Box::new(queue_subquery.into_sub_query_statement()),
        ))
        .expr(Expr::cust(
            "COUNT(*) FILTER (WHERE scrape_status = 'failed')",
        ))
        .expr(Expr::cust(
            "COUNT(*) FILTER (WHERE scrape_status = 'no_match')",
        ))
        .from(MediaEntities)
        .cond_where(retry_eligible(None));
    if let Some(lid) = library_id {
        select.and_where(EntCol::LibraryId.eq(lid));
    }
    select
}

/// Counts use the same library scope as RetryFailed, independent of the page.
/// Evaluated in a single PostgreSQL SELECT so queue, failed, and no_match share one MVCC snapshot.
/// Excludes locked, drifted, or terminal zombie rows from the pending queue count while
/// keeping deferred retryable tasks counted and intact.
pub async fn scrape_counts(pool: &PgPool, library_id: Option<i64>) -> DbResult<(i64, i64, i64)> {
    let select = scrape_counts_query(library_id);
    Ok(fetch_optional_value(&orm_db(pool), &select)
        .await?
        .unwrap_or_default())
}

/// Explicit admin retries bypass backoff and start a fresh retry budget.
/// Keep any discovered local companions on an already pending version.
pub async fn retry_failed_scrapes(
    pool: &PgPool,
    library_id: Option<i64>,
    status: Option<&str>,
) -> DbResult<u64> {
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    let libraries = if let Some(id) = library_id {
        vec![id]
    } else {
        let scope = Query::select()
            .distinct()
            .column(EntCol::LibraryId)
            .from(MediaEntities)
            .cond_where(retry_eligible(status))
            .take();
        fetch_values(&tx, &scope).await?
    };
    let pinned = pin_libraries_ordered(&tx, &libraries).await?;
    if pinned.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(0);
    }

    // Lock in catalog order. Only then wait for concurrent path renames
    // and enqueue the current representative in a fresh statement snapshot.
    let primary = Query::select()
        .column(EntCol::PrimaryVersionId)
        .from(MediaEntities)
        .and_where(col_in_scope(EntCol::LibraryId, pinned))
        .cond_where(retry_eligible(status))
        .order_by(EntCol::Id, sea_orm::Order::Asc)
        .lock(LockType::NoKeyUpdate)
        .take();
    let selected = fetch_values::<i64>(&tx, &primary).await?;
    let versions = Query::select()
        .column(VerCol::Id)
        .from(MediaVersions)
        .and_where(col_eq_any(VerCol::Id, selected))
        .order_by(VerCol::Id, sea_orm::Order::Asc)
        .lock(LockType::Share)
        .take();
    let ids: Vec<i64> = fetch_values(&tx, &versions).await?;
    if ids.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(0);
    }

    // Recheck eligibility and the primary pointer under the entity lock.
    // arch-guard: allow-raw-sql(PostgreSQL ordered entity locks and writable CTE feeding an ordered queue upsert)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH locked AS (
               SELECT id FROM media_entities
               WHERE primary_version_id = ANY($1::bigint[])
                 AND scrape_status IN ('failed', 'no_match') AND NOT is_locked
                 AND type IN ('Movie','Series','Season','Episode')
                 AND ($2::text IS NULL OR scrape_status = $2)
               ORDER BY id FOR NO KEY UPDATE
           ), candidates AS (
               UPDATE media_entities e SET scrape_next_retry_at = NOW()
               FROM locked l WHERE e.id = l.id
               RETURNING e.primary_version_id, e.library_id, e.type, e.name, e.production_year
           )
           INSERT INTO metadata_scrape_queue
               (version_id, observed_type, name, production_year, media_path)
           SELECT v.id, e.type, e.name, e.production_year, v.path
           FROM candidates e JOIN media_versions v ON v.id = e.primary_version_id
           ORDER BY v.id
           ON CONFLICT (version_id) DO UPDATE SET
               attempts = 0, next_retry_at = NOW(), last_error = NULL,
               observed_type = EXCLUDED.observed_type, name = EXCLUDED.name, production_year = EXCLUDED.production_year,
               media_path = EXCLUDED.media_path, updated_at = NOW()"#,
        [ids.into(), status.map(str::to_owned).into()],
    );
    let result = tx.execute_raw(stmt).await.map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(result.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn automatic_retries_end_after_five_delays_with_or_without_a_queue_entry() {
        let mut previous = None;
        for (attempts, minutes) in (0..).zip([5, 15, 60, 360, 1440]) {
            let expected = Some(Duration::minutes(minutes));
            assert_eq!(retry_delay(Some(attempts), None), expected);
            assert_eq!(retry_delay(None, previous), expected);
            previous = Some(minutes);
        }
        assert_eq!(retry_delay(Some(5), previous), None);
        assert_eq!(retry_delay(None, previous), None);
        assert_eq!(retry_delay(Some(0), previous), Some(Duration::minutes(5)));
    }

    #[test]
    fn settlement_schedules_only_transient_database_failures_with_budget() {
        let target = ScrapeTargetLock {
            entity_id: 1,
            item_type: "Movie".into(),
            is_locked: false,
            locked_fields: JsonValue::Array(Vec::new()),
            scrape_status: None,
            now: Utc::now(),
            previous_minutes: None,
        };
        for (code, transient) in [
            ("42501", false),
            ("42P01", false),
            ("22P02", false),
            ("23514", false),
            ("08P01", false),
            ("57P04", false),
            ("53400", false),
            ("40001", true),
            ("08006", true),
            ("55P03", true),
        ] {
            let error = DbError::from(crate::test_driver::sqlstate(code));
            let result = if error.is_retryable_db_error() {
                ScrapeResult::RetryableFailure(code)
            } else {
                ScrapeResult::PermanentFailure(code)
            };
            assert_eq!(
                entity_retry(&target, &result, Some(0)).is_some(),
                transient,
                "{code}"
            );
            assert_eq!(
                entity_retry(&target, &result, None).is_some(),
                transient,
                "{code}"
            );
            assert_eq!(entity_retry(&target, &result, Some(5)), None, "{code}");
        }
    }

    #[test]
    fn unmatched_issue_predicate_recognizes_bangumi_provider_id() {
        assert!(MetadataIssue::Unmatched.predicate().contains("'bangumi'"));
    }

    #[test]
    fn due_scrapes_query_orders_series_season_episode_before_limit_and_guards_parent() {
        use sea_orm::QueryTrait;

        let sql = ordered_due_scrapes(64, &[21], &[42])
            .build(DbBackend::Postgres)
            .sql;
        assert!(
            sql.contains(r#""media_versions"."library_id" <> ALL"#),
            "{sql}"
        );
        assert!(
            sql.contains(r#""metadata_scrape_queue"."version_id" <> ALL"#),
            "{sql}"
        );
        let order_pos = sql.find("ORDER BY");
        let case_pos = sql.find("WHEN 'Series' THEN 0");
        let limit_pos = sql.find("LIMIT");
        assert!(
            matches!((order_pos, case_pos, limit_pos), (Some(o), Some(c), Some(l)) if o < c && c < l),
            "expected Series->Season->Episode CASE ordering before LIMIT: {sql}"
        );
        assert!(sql.contains("WHEN 'Season' THEN 1"));
        assert!(sql.contains("WHEN 'Episode' THEN 2"));
        assert!(sql.contains("NOT ps.is_locked"));
        assert!(sql.contains("media_entity_provider_ids cp"));
        assert!(sql.contains("media_entity_provider_ids pp"));
    }

    #[test]
    fn can_catch_up_query_excludes_locked_and_queued_entities() {
        use sea_orm::QueryTrait;

        let sql = can_catch_up_query(42).build(DbBackend::Postgres).sql;
        assert!(sql.contains("metadata_scrape_queue"), "{sql}");
        assert!(sql.contains("NOT EXISTS"), "{sql}");
        assert!(sql.contains("is_locked"), "{sql}");
    }

    #[test]
    fn scrape_counts_query_filters_locked_drifted_and_terminal_queue_rows() {
        use sea_orm::sea_query::PostgresQueryBuilder;

        let sql = scrape_counts_query(Some(10)).to_string(PostgresQueryBuilder);
        assert!(sql.contains("metadata_scrape_queue"), "{sql}");
        assert!(sql.contains("observed_type"), "{sql}");
        assert!(sql.contains("is_locked"), "{sql}");
        assert!(sql.contains("scrape_next_retry_at"), "{sql}");
    }

    #[test]
    fn queue_model_to_item_roundtrips_replace_image_paths_and_rejects_corrupt_json() -> DbResult<()>
    {
        let now: DateTimeWithTimeZone = Utc::now().into();
        let row = PendingVersion {
            job: QueueModel {
                version_id: 99,
                observed_type: "Movie".into(),
                name: "Film".into(),
                production_year: Some(2025),
                media_path: Some("/movies/Film.mkv".into()),
                nfo_path: Some("/movies/Film.nfo".into()),
                image_paths: serde_json::json!(["/movies/poster.jpg", "/movies/fanart.jpg"]),
                replace_image_paths: serde_json::json!(["/movies/poster.jpg"]),
                force_title_search: false,
                is_new: true,
                attempts: 1,
                next_retry_at: now,
                last_error: None,
                created_at: now,
                updated_at: now,
            },
            library_id: 10,
            version_path: Some("/movies/Film.mkv".into()),
        };
        let decoded = queue_model_to_item(row)?;
        assert_eq!(
            decoded.replace_local_image_paths,
            vec!["/movies/poster.jpg".to_string()]
        );

        let bad_row = PendingVersion {
            job: QueueModel {
                version_id: 100,
                observed_type: "Movie".into(),
                name: "Bad".into(),
                production_year: None,
                media_path: None,
                nfo_path: None,
                image_paths: serde_json::json!([]),
                replace_image_paths: serde_json::json!([123]),
                force_title_search: false,
                is_new: false,
                attempts: 0,
                next_retry_at: now,
                last_error: None,
                created_at: now,
                updated_at: now,
            },
            library_id: 10,
            version_path: None,
        };
        assert!(queue_model_to_item(bad_row).is_err());
        Ok(())
    }

    #[test]
    fn coalesce_queue_entries_merges_flags_paths_and_filters_stale_moved_observations() {
        let first = ScrapeQueueItem {
            item_id: 42,
            library_id: 1,
            item_type: "Movie".into(),
            name: "Film".into(),
            production_year: Some(2024),
            media_path: Some("/movies/Film/Film.mkv".into()),
            observed_version_path: Some("/movies/Film/Film.mkv".into()),
            nfo_path: Some("/movies/Film/Film.nfo".into()),
            image_paths: vec!["/movies/Film/fanart.jpg".into()],
            replace_local_image_paths: vec![],
            force_title_search: false,
            is_new: false,
            ..Default::default()
        };
        let second = ScrapeQueueItem {
            item_id: 42,
            library_id: 1,
            item_type: "Movie".into(),
            name: "Film (Updated)".into(),
            production_year: None,
            media_path: Some("/movies/Film/Film.mkv".into()),
            observed_version_path: Some("/movies/Film/Film.mkv".into()),
            nfo_path: None,
            image_paths: vec![
                "/movies/Film/fanart.jpg".into(),
                "/movies/Film/clearlogo.png".into(),
            ],
            replace_local_image_paths: vec!["/movies/Film/poster.jpg".into()],
            force_title_search: true,
            is_new: true,
            ..Default::default()
        };
        let (merged, all_moved) =
            coalesce_queue_entries(&[&first, &second], Some("/movies/Film/Film.mkv"), false);
        assert!(!all_moved);
        assert_eq!(merged.name, "Film (Updated)");
        assert_eq!(merged.production_year, Some(2024));
        assert_eq!(merged.nfo_path.as_deref(), Some("/movies/Film/Film.nfo"));
        assert!(merged.force_title_search);
        assert!(merged.is_new);
        assert_eq!(
            merged.replace_local_image_paths,
            vec!["/movies/Film/poster.jpg".to_string()]
        );
        assert_eq!(
            merged.image_paths,
            vec![
                "/movies/Film/fanart.jpg".to_string(),
                "/movies/Film/clearlogo.png".to_string(),
                "/movies/Film/poster.jpg".to_string(),
            ]
        );

        // Pre-rename observation mixed with live observation drops stale companions
        // while keeping durable intent flags.
        let stale_obs = ScrapeQueueItem {
            item_id: 42,
            library_id: 1,
            item_type: "Movie".into(),
            name: "Old".into(),
            media_path: Some("/old/Film.mkv".into()),
            observed_version_path: Some("/old/Film.mkv".into()),
            nfo_path: Some("/old/Film.nfo".into()),
            image_paths: vec!["/old/poster.jpg".into()],
            replace_local_image_paths: vec!["/old/poster.jpg".into()],
            force_title_search: true,
            is_new: false,
            ..Default::default()
        };
        let live_obs = ScrapeQueueItem {
            item_id: 42,
            library_id: 1,
            item_type: "Movie".into(),
            name: "New".into(),
            media_path: Some("/new/Film.mkv".into()),
            observed_version_path: Some("/new/Film.mkv".into()),
            nfo_path: Some("/new/Film.nfo".into()),
            image_paths: vec!["/new/fanart.jpg".into()],
            replace_local_image_paths: vec!["/new/poster.jpg".into()],
            force_title_search: false,
            is_new: true,
            ..Default::default()
        };
        let (resolved, all_moved) =
            coalesce_queue_entries(&[&stale_obs, &live_obs], Some("/new/Film.mkv"), false);
        assert!(!all_moved);
        assert!(resolved.force_title_search);
        assert!(resolved.is_new);
        assert_eq!(resolved.media_path.as_deref(), Some("/new/Film.mkv"));
        assert_eq!(resolved.nfo_path.as_deref(), Some("/new/Film.nfo"));
        assert_eq!(
            resolved.replace_local_image_paths,
            vec!["/new/poster.jpg".to_string()]
        );
        assert_eq!(
            resolved.image_paths,
            vec!["/new/fanart.jpg".to_string(), "/new/poster.jpg".to_string()]
        );

        // When every observation is stale, companions are dropped and all_moved is true.
        let (moved_only, all_moved) =
            coalesce_queue_entries(&[&stale_obs], Some("/new/Film.mkv"), false);
        assert!(all_moved);
        assert!(moved_only.force_title_search);
        assert_eq!(moved_only.media_path.as_deref(), Some("/new/Film.mkv"));
        assert!(moved_only.nfo_path.is_none());
        assert!(moved_only.image_paths.is_empty());
        assert!(moved_only.replace_local_image_paths.is_empty());
    }

    #[test]
    fn trusted_provider_validation_enforces_item_type_compatibility() {
        use serde_json::json;

        // Movie & Series reject hierarchy coordinates and accept direct IDs only.
        for kind in ["Movie", "Series"] {
            assert_eq!(
                normalize_validated_trusted_provider_id_for_type(kind, "tmdb", " 00550 "),
                Some("550".into())
            );
            assert_eq!(
                normalize_validated_trusted_provider_id_for_type(kind, "imdb", " TT0137523 "),
                Some("tt0137523".into())
            );
            assert_eq!(
                normalize_validated_trusted_provider_id_for_type(kind, "tvdb", "81189"),
                Some("81189".into())
            );
            assert_eq!(
                normalize_validated_trusted_provider_id_for_type(kind, "bangumi", "400602"),
                Some("400602".into())
            );
            assert_eq!(
                normalize_validated_trusted_provider_id_for_type(kind, "tmdb", "1396:1"),
                None
            );
            assert_eq!(
                normalize_validated_trusted_provider_id_for_type(kind, "tmdb", "1396:1:1"),
                None
            );
            assert!(!has_validated_trusted_provider_ids_for_type(
                kind,
                &json!({"Tmdb": "1396:1:1"})
            ));
            assert!(has_validated_trusted_provider_ids_for_type(
                kind,
                &json!({"Tmdb": "550", "Douban": "1292000"})
            ));
        }

        // Season accepts series:season coordinates and direct TMDB/TVDB IDs,
        // rejects episode coordinates and bare Bangumi subject IDs.
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Season", "tmdb", "1396:00"),
            Some("1396:0".into())
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Season", "bangumi", "400602:0"),
            Some("400602:0".into())
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Season", "tmdb", "98765"),
            Some("98765".into())
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Season", "bangumi", "400602"),
            None
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Season", "tmdb", "1396:1:1"),
            None
        );

        // Episode accepts series:season:episode and direct numeric IDs, rejects 2-part season keys.
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Episode", "tmdb", "1396:00:01"),
            Some("1396:0:1".into())
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Episode", "tmdb", "62085"),
            Some("62085".into())
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Episode", "tmdb", "1396:1"),
            None
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Episode", "tmdb", "1396:1:0"),
            None
        );
    }

    #[test]
    fn queue_settlement_transfer_handles_uncontested_and_coalesced_merges() {
        let now = Utc::now();
        let snap = QueueRowSnapshot {
            version_id: 10,
            observed_type: "Series".into(),
            name: "Show".into(),
            production_year: Some(2024),
            media_path: None,
            nfo_path: None,
            image_paths: vec![],
            replace_local_image_paths: vec![],
            force_title_search: false,
            is_new: false,
            attempts: 0,
            updated_at: now,
        };
        let mut moved = QueueSettlement::Queued(Some(snap.clone()));
        moved.apply_transfer(TransferredScrapeQueue::MovedUncontested { from: 10, to: 20 });
        assert_eq!(
            moved,
            QueueSettlement::Queued(Some(QueueRowSnapshot {
                version_id: 20,
                ..snap.clone()
            }))
        );

        let mut coalesced = QueueSettlement::Queued(Some(snap));
        coalesced
            .apply_transfer(TransferredScrapeQueue::CoalescedIntoExisting { from: 10, to: 20 });
        assert_eq!(coalesced, QueueSettlement::Queued(None));
    }

    #[test]
    fn entity_image_slot_tag_query_filters_entity_type_index_and_tag() {
        use sea_orm::QueryTrait as _;

        let sql = entity_image_slot_matches_tag_query(42, "Primary", 0, "tag123")
            .build(DbBackend::Postgres)
            .sql;
        assert!(sql.contains(r#""images"."entity_id""#), "{sql}");
        assert!(sql.contains(r#""images"."image_type""#), "{sql}");
        assert!(sql.contains(r#""images"."image_index""#), "{sql}");
        assert!(sql.contains(r#""images"."tag""#), "{sql}");
    }
}
