//! Catalog checkpoints for the archive worker.

use std::path::Path;

use emby_core::{
    episode_range::is_valid_episode_span, library_options::valid_library_path,
    media_info::ProbedMediaFields,
};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, ExprTrait, JoinType, Order,
    sea_query::{
        Alias, DeleteStatement, Expr, Func, LockType, Query, SelectStatement, UpdateStatement,
    },
};
use serde_json::Value;
use uuid::Uuid;

use super::{insertion, streams};
use crate::{
    DbError, DbResult, DbTransaction, PgPool, begin_tx,
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids::{Column as ProviderCol, Entity as Providers},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        sessions::{Column as SessionCol, Entity as Sessions},
        user_track_selections::{Column as TrackCol, Entity as TrackSelections},
    },
    models::MediaItemRow,
    orm::{fetch_optional_value, fetch_values, orm_db},
    projections::media_item::{
        Catalog, apply_media_item_projection, fetch_media_items_from_select,
    },
    repo::{
        archive::{JobPatch, transition_job_cas_tx},
        items::{MediaItemFields, provider_bindings::provider_pairs, version_locks as locks},
        scrape_tracking::normalize_validated_trusted_provider_id_for_type,
        user_data_key::TRUSTED_PROVIDERS,
    },
};

#[path = "archive_arrival.rs"]
mod arrival;
pub use arrival::{Arrival, insert_arrival_in_tx};

type Identity = (String, String);

/// Episode identities always describe the series. Both endpoints are inclusive.
#[derive(Clone, Debug)]
pub enum IncumbentLookupQuery {
    Movie {
        provider_ids: Value,
    },
    Episode {
        series_provider_ids: Value,
        season_number: i32,
        episode_start: i32,
        episode_end: i32,
    },
}

#[derive(Debug, Default)]
pub struct IncumbentLookupResult {
    pub exact_matches: Vec<MediaItemRow>,
    /// These files share coverage but cannot be replaced by the incoming span.
    pub overlapping_spans: Vec<MediaItemRow>,
}

impl IncumbentLookupQuery {
    fn owner_type(&self) -> &'static str {
        match self {
            Self::Movie { .. } => "Movie",
            Self::Episode { .. } => "Series",
        }
    }

    fn identities(&self) -> DbResult<Vec<Identity>> {
        let ids = match self {
            Self::Movie { provider_ids } => provider_ids,
            Self::Episode {
                series_provider_ids,
                season_number,
                episode_start,
                episode_end,
            } => {
                if *season_number < 0
                    || *episode_start < 0
                    || (episode_start != episode_end
                        && !is_valid_episode_span(*episode_start, *episode_end))
                {
                    return Err(DbError::ValidationError(
                        "Invalid archive episode span".into(),
                    ));
                }
                series_provider_ids
            }
        };
        let pairs = canonical_identities(self.owner_type(), ids)?;
        // Inputs may contain only direct, trusted IDs. Catalog rows may also
        // carry unrelated opaque providers that cannot identify an archive.
        if pairs.is_empty() || ids.as_object().is_none_or(|map| map.len() != pairs.len()) {
            return Err(DbError::ValidationError(
                "Expected direct archive provider IDs".into(),
            ));
        }
        Ok(pairs)
    }

    fn is_exact(&self, start: Option<i32>, end: Option<i32>) -> bool {
        match self {
            Self::Movie { .. } => true,
            Self::Episode {
                episode_start,
                episode_end,
                ..
            } => start == Some(*episode_start) && end.or(start) == Some(*episode_end),
        }
    }
}

fn canonical_identities(kind: &str, ids: &Value) -> DbResult<Vec<Identity>> {
    let mut pairs = provider_pairs(ids)?;
    pairs.retain(|(provider, _)| TRUSTED_PROVIDERS.contains(&provider.as_str()));
    for (provider, id) in &mut pairs {
        *id = normalize_validated_trusted_provider_id_for_type(kind, provider, id).ok_or_else(
            || DbError::ValidationError(format!("Invalid archive provider ID for {provider}")),
        )?;
    }
    Ok(pairs)
}

fn single_owner(kind: &str, ids: &[Identity], rows: &[(i64, Value)]) -> DbResult<Option<i64>> {
    let [(owner, stored)] = rows else {
        return if rows.is_empty() {
            Ok(None)
        } else {
            Err(DbError::Conflict(
                "Archive provider IDs have different owners".into(),
            ))
        };
    };
    let pairs = canonical_identities(kind, stored)?;
    let mut matched = false;
    for (provider, expected) in ids {
        if let Some((_, actual)) = pairs.iter().find(|(name, _)| name == provider) {
            if actual != expected {
                return Err(DbError::Conflict(format!(
                    "Conflicting {provider} identity"
                )));
            }
            matched = true;
        }
    }
    if !matched {
        return Err(DbError::Conflict("Archive provider binding changed".into()));
    }
    Ok(Some(*owner))
}

fn owner_query(library_id: i64, owner_type: &str, ids: &[Identity]) -> SelectStatement {
    let mut matches = Condition::any();
    for (provider, external_id) in ids {
        // insert_bindings stores provider_pairs verbatim. Uniqueness is on
        // that text, so even an exact hit must also check padded aliases.
        // Movie and Series IDs are direct only. IMDb retains leading zeroes.
        let canonical = match provider.as_str() {
            "imdb" => Expr::cust(r#"lower(linlang_trim_ws(external_id) COLLATE "C")"#),
            _ => Expr::cust("ltrim(linlang_trim_ws(external_id), '0')"),
        };
        matches = matches.add(
            ProviderCol::Provider
                .eq(provider.as_str())
                .and(canonical.eq(external_id.as_str())),
        );
    }
    let candidates = Query::select()
        .column(ProviderCol::EntityId)
        .from(Providers)
        .and_where(ProviderCol::LibraryId.eq(library_id))
        .and_where(ProviderCol::MediaType.eq(owner_type))
        .cond_where(matches)
        .take();
    // Check the complete provider map, including conflicts on weaker IDs.
    Query::select()
        .column(EntCol::Id)
        .column(Catalog::ProviderIds)
        .from_as(Catalog::Table, MediaEntities)
        .and_where(EntCol::Id.in_subquery(candidates))
        .take()
}

async fn resolve_owner(
    db: &impl ConnectionTrait,
    library_id: i64,
    owner_type: &str,
    ids: &[Identity],
) -> DbResult<Option<i64>> {
    let owners = owner_query(library_id, owner_type, ids);
    single_owner(owner_type, ids, &fetch_values(db, &owners).await?)
}

fn incumbent_query(library_id: i64, owner: i64, query: &IncumbentLookupQuery) -> SelectStatement {
    let mut select = Query::select();
    select
        .from(MediaVersions)
        .join_as(
            JoinType::InnerJoin,
            Catalog::Table,
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(VerCol::LibraryId.eq(library_id))
        .and_where(VerCol::IsSynthetic.eq(false));
    match query {
        IncumbentLookupQuery::Movie { .. } => {
            select
                .and_where(VerCol::EntityId.eq(owner))
                .and_where(EntCol::Type.eq("Movie"));
        }
        IncumbentLookupQuery::Episode {
            season_number,
            episode_start,
            episode_end,
            ..
        } => {
            // The owner is a series *entity* ID. Episodes may be direct children
            // or belong to a season with no representative version of its own.
            let seasons = Query::select()
                .column(EntCol::Id)
                .from(MediaEntities)
                .and_where(EntCol::TvParentId.eq(owner))
                .and_where(EntCol::Type.eq("Season"))
                .take();
            select
                .and_where(EntCol::Type.eq("Episode"))
                .and_where(
                    EntCol::TvParentId
                        .eq(owner)
                        .or(EntCol::TvParentId.in_subquery(seasons)),
                )
                .and_where(
                    Expr::col((MediaEntities, Catalog::ParentIndexNumber)).eq(*season_number),
                )
                .and_where(EntCol::IndexNumber.lte(*episode_end))
                .and_where(
                    Func::coalesce([
                        Expr::col((MediaEntities, EntCol::IndexNumberEnd)),
                        Expr::col((MediaEntities, EntCol::IndexNumber)),
                    ])
                    .gte(*episode_start),
                );
        }
    }
    select
}

/// Read the provider owner and every physical version from one snapshot.
pub async fn find_incumbents_for_entity_or_episode(
    pool: &PgPool,
    library_id: i64,
    query: &IncumbentLookupQuery,
) -> DbResult<IncumbentLookupResult> {
    if library_id <= 0 {
        return Err(DbError::ValidationError(
            "Invalid archive library ID".into(),
        ));
    }
    let ids = query.identities()?;
    let tx = DbTransaction::begin_repeatable_read_read_only(pool).await?;
    let mut result = IncumbentLookupResult::default();
    if let Some(owner) = resolve_owner(tx.conn(), library_id, query.owner_type(), &ids).await? {
        let mut select = incumbent_query(library_id, owner, query);
        let fields = MediaItemFields {
            images: false,
            media_sources: true,
            media_streams: true,
            provider_ids: true,
            ..MediaItemFields::BASIC
        };
        apply_media_item_projection(
            &mut select,
            Alias::new("media_entities"),
            Alias::new("media_versions"),
            fields,
        );
        select.order_by((MediaVersions, VerCol::Id), Order::Asc);
        let rows = fetch_media_items_from_select(tx.conn(), &select, fields).await?;
        (result.exact_matches, result.overlapping_spans) = rows
            .into_iter()
            .partition(|row| query.is_exact(row.index_number, row.index_number_end));
    }
    tx.commit().await?;
    Ok(result)
}

fn playback_query(version_id: i64, locked_entity: Option<i64>) -> SelectStatement {
    let entity = match locked_entity {
        Some(id) => Expr::val(id),
        None => {
            let owner = Query::select()
                .column(VerCol::EntityId)
                .from(MediaVersions)
                .and_where(VerCol::Id.eq(version_id))
                .take();
            Expr::SubQuery(None, Box::new(owner.into()))
        }
    };
    let versions = Query::select()
        .column(VerCol::Id)
        .from(MediaVersions)
        .and_where(Expr::col(VerCol::EntityId).eq(entity))
        .take();
    let source =
        Expr::cust("sessions.capabilities #> '{LinlangSessionState,PlayerState,MediaSourceId}'");
    // As in get_by_entity_media_source_id, count versions, not occurrences
    // of the same Id within one version. Include the target to catch aliases.
    let mut registered = versions.clone();
    registered.and_where(Expr::cust_with_expr(
        "EXISTS (SELECT 1 FROM jsonb_array_elements(media_versions.media_sources) AS source
                 WHERE source->>'Id' = ($1 #>> '{}'))",
        source.clone(),
    ));
    let ids = |query: SelectStatement| {
        Expr::cust_with_expr("ARRAY $1", Expr::SubQuery(None, Box::new(query.into())))
    };
    // Read the logical item, sibling membership and registered owners in
    // one snapshot, including when called outside a wash transaction.
    Query::select()
        .expr(source)
        .expr(ids(versions.clone()))
        .expr(ids(registered))
        .from(Sessions)
        .and_where(Expr::cust("sessions.is_active = TRUE"))
        .and_where(
            SessionCol::NowPlayingItemId
                .eq(version_id)
                .or(SessionCol::NowPlayingItemId.in_subquery(versions)),
        )
        .take()
}

fn blocks_wash(
    version_id: i64,
    source: Option<&str>,
    versions: &[i64],
    registered: &[i64],
) -> bool {
    let Some(source) = source.filter(|s| !s.is_empty() && s.trim() == *s) else {
        return true;
    };
    // Playback resolves a plain numeric suffix directly. Reject noncanonical
    // spellings and any stored alias that contradicts that direct owner.
    if let Some(id) = source
        .strip_prefix("mediasource_")
        .and_then(|s| s.parse::<i64>().ok())
    {
        return id == version_id
            || source != format!("mediasource_{id}")
            || !versions.contains(&id)
            || registered.iter().any(|&owner| owner != id);
    }
    // Indexed and opaque IDs fall back to the logical item unless registered.
    !matches!(registered, [owner] if *owner != version_id)
}

async fn actively_playing(
    db: &impl ConnectionTrait,
    version_id: i64,
    locked_entity: Option<i64>,
) -> DbResult<bool> {
    let sessions: Vec<(Option<Value>, Vec<i64>, Vec<i64>)> =
        fetch_values(db, &playback_query(version_id, locked_entity)).await?;
    Ok(sessions.iter().any(|(source, versions, registered)| {
        blocks_wash(
            version_id,
            source.as_ref().and_then(Value::as_str),
            versions,
            registered,
        )
    }))
}

pub async fn is_version_actively_playing(pool: &PgPool, version_id: i64) -> DbResult<bool> {
    actively_playing(&orm_db(pool), version_id, None).await
}

fn reference_query(exclude_version_id: Option<i64>, path: &str) -> SelectStatement {
    let mut query = Query::select();
    query.column(VerCol::Id).from(MediaVersions).and_where(
        VerCol::Path
            .eq(path)
            .or(VerCol::StrmTarget.eq(path))
            .or(streams::stream_path_matches(path)),
    );
    if let Some(id) = exclude_version_id {
        query.and_where(VerCol::Id.ne(id));
    }
    query.limit(1).take()
}

/// Shared subtitle and media paths can cross library boundaries.
pub async fn is_path_referenced_elsewhere(
    pool: &PgPool,
    exclude_version_id: Option<i64>,
    path: &str,
) -> DbResult<bool> {
    Ok(orm_db(pool)
        .query_one(&reference_query(exclude_version_id, path))
        .await?
        .is_some())
}

#[derive(Debug, Clone)]
pub struct ArchiveWashCommitInput {
    pub job_id: Uuid,
    pub execution_id: Uuid,
    pub library_id: i64,
    pub target_entity_id: i64,
    pub target_version_id: i64,
    pub expected_content_revision: i64,
    pub expected_path: String,
    pub new_path: String,
    pub identity: IncumbentLookupQuery,
    /// Replacement streams include the final paths of incoming sidecars.
    pub media: ProbedMediaFields,
    pub archive_spec: Value,
    pub operation_plan: Value,
    pub recycle_paths: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveWashCommitOutcome {
    Committed {
        target_entity_id: i64,
        target_version_id: i64,
        committed_content_revision: i64,
    },
    ActivePlayback,
}

fn validate_target(library: i64, entity: i64, version: i64, path: &str) -> DbResult<()> {
    if library <= 0 || entity <= 0 || version <= 0 || !valid_library_path(Path::new(path)) {
        return Err(DbError::ValidationError(
            "Invalid archive catalog target".into(),
        ));
    }
    Ok(())
}

fn prepare_sources(media: &mut ProbedMediaFields, version_id: i64, path: &str) -> DbResult<()> {
    let valid_streams = media.media_streams.as_array().is_some_and(|streams| {
        streams.iter().all(Value::is_object)
            && streams.iter().any(|s| {
                s["Type"]
                    .as_str()
                    .is_some_and(|kind| kind.eq_ignore_ascii_case("Video"))
            })
    });
    if !media.has_av_stream
        || !valid_streams
        || media.size.is_none_or(|size| size <= 0)
        || media
            .frame_rate
            .is_some_and(|rate| !rate.is_finite() || rate <= 0.0)
    {
        return Err(DbError::ValidationError(
            "Invalid archive video probe".into(),
        ));
    }
    let sources = media
        .media_sources
        .as_array_mut()
        .filter(|sources| !sources.is_empty() && sources.iter().all(Value::is_object))
        .ok_or_else(|| DbError::ValidationError("Invalid archive media sources".into()))?;
    for (index, source) in sources.iter_mut().enumerate() {
        // Probing may have assigned an ID derived from the staging path.
        source["Id"] = if index == 0 {
            format!("mediasource_{version_id}")
        } else {
            format!("mediasource_{version_id}_{index}")
        }
        .into();
        source["ItemId"] = version_id.to_string().into();
        source["Path"] = path.into();
        source["Size"] = media.size.into();
        source["Bitrate"] = media.bitrate.into();
        source["RunTimeTicks"] = media.run_time_ticks.into();
        source["Container"] = media.container.as_deref().into();
    }
    streams::sync_source_streams(&mut media.media_sources, &media.media_streams);
    Ok(())
}

// Mirror emby_archive::PersistedArchiveSpec at the persistence boundary.
// An omitted scored attribute and a confirmed absence (null) are distinct.
fn valid_archive_spec(value: &Value) -> bool {
    let Some(spec) = value.as_object() else {
        return false;
    };
    spec.contains_key("edition")
        && spec.iter().all(|(key, value)| {
            matches!(key.as_str(), "edition" | "resource_type" | "release_group")
                && (value.is_null()
                    || value.as_str().is_some_and(|s| {
                        !s.is_empty()
                            && s.trim() == s
                            && !s.contains(['/', '\\'])
                            && !s.chars().any(char::is_control)
                    }))
        })
}

impl ArchiveWashCommitInput {
    fn prepare(&mut self) -> DbResult<Vec<Identity>> {
        validate_target(
            self.library_id,
            self.target_entity_id,
            self.target_version_id,
            &self.new_path,
        )?;
        if Path::new(&self.expected_path) == Path::new(&self.new_path) {
            return Err(DbError::Conflict(
                "Archive destination is the incumbent path".into(),
            ));
        }
        if self.job_id.is_nil()
            || self.execution_id.is_nil()
            || !(0..i64::MAX).contains(&self.expected_content_revision)
            || !valid_library_path(Path::new(&self.expected_path))
            || self
                .recycle_paths
                .iter()
                .any(|path| !valid_library_path(Path::new(path)))
        {
            return Err(DbError::ValidationError(
                "Invalid archive wash checkpoint".into(),
            ));
        }
        if !self.operation_plan.is_object() || !valid_archive_spec(&self.archive_spec) {
            return Err(DbError::ValidationError(
                "Invalid archive plan or specification".into(),
            ));
        }
        let ids = self.identity.identities()?;
        prepare_sources(&mut self.media, self.target_version_id, &self.new_path)?;
        Ok(ids)
    }

    fn into_patch(self, revision: i64) -> JobPatch {
        JobPatch {
            recycle_paths: Some(self.recycle_paths),
            operation_plan: Some(self.operation_plan),
            ..catalog_patch(
                self.library_id,
                self.target_entity_id,
                self.target_version_id,
                self.new_path,
                revision,
            )
        }
    }
}

fn catalog_patch(library: i64, entity: i64, version: i64, path: String, revision: i64) -> JobPatch {
    JobPatch {
        target_library_id: Some(library),
        target_entity_id: Some(entity),
        target_version_id: Some(version),
        target_path: Some(path),
        committed_content_revision: Some(revision),
        ..JobPatch::default()
    }
}

#[allow(clippy::too_many_arguments)]
async fn checkpoint_arrival_job_in_tx(
    tx: &DbTransaction,
    job_id: Uuid,
    execution_id: Uuid,
    target_library_id: i64,
    target_entity_id: i64,
    target_version_id: i64,
    target_path: &str,
    committed_revision: i64,
    next_status: &str,
) -> DbResult<bool> {
    validate_target(
        target_library_id,
        target_entity_id,
        target_version_id,
        target_path,
    )?;
    let patch = catalog_patch(
        target_library_id,
        target_entity_id,
        target_version_id,
        target_path.into(),
        committed_revision,
    );
    transition_job_cas_tx(
        tx.conn(),
        job_id,
        execution_id,
        "moving",
        next_status,
        patch,
    )
    .await
}

/// Stage an inserted arrival into `'disposing_old'` inside the catalog
/// transaction so post-commit file publication / source cleanup finishes before
/// transitioning to `'completed'`. On `false` or error, the caller must roll
/// back the insertion and all hierarchy changes.
#[allow(clippy::too_many_arguments)]
pub async fn stage_arrival_job_in_tx(
    tx: &DbTransaction,
    job_id: Uuid,
    execution_id: Uuid,
    target_library_id: i64,
    target_entity_id: i64,
    target_version_id: i64,
    target_path: &str,
    committed_revision: i64,
) -> DbResult<bool> {
    checkpoint_arrival_job_in_tx(
        tx,
        job_id,
        execution_id,
        target_library_id,
        target_entity_id,
        target_version_id,
        target_path,
        committed_revision,
        "disposing_old",
    )
    .await
}

/// Call after inserting the arrival in this transaction. On false or error,
/// the caller must roll back the insertion and all hierarchy changes.
#[allow(clippy::too_many_arguments)]
pub async fn complete_arrival_job_in_tx(
    tx: &DbTransaction,
    job_id: Uuid,
    execution_id: Uuid,
    target_library_id: i64,
    target_entity_id: i64,
    target_version_id: i64,
    target_path: &str,
    committed_revision: i64,
) -> DbResult<bool> {
    checkpoint_arrival_job_in_tx(
        tx,
        job_id,
        execution_id,
        target_library_id,
        target_entity_id,
        target_version_id,
        target_path,
        committed_revision,
        "completed",
    )
    .await
}

fn target_changed() -> DbError {
    DbError::Conflict("Archive incumbent identity, membership, path or revision changed".into())
}

fn wash_target_query(input: &ArchiveWashCommitInput, owner: i64) -> SelectStatement {
    incumbent_query(input.library_id, owner, &input.identity)
        .column((MediaVersions, VerCol::PresentationId))
        .columns(
            [
                EntCol::TvParentId,
                EntCol::IndexNumber,
                EntCol::IndexNumberEnd,
            ]
            .map(|col| (MediaEntities, col)),
        )
        .and_where(VerCol::Id.eq(input.target_version_id))
        .and_where(VerCol::EntityId.eq(input.target_entity_id))
        .and_where(VerCol::ContentRevision.eq(input.expected_content_revision))
        .and_where(VerCol::Path.eq(input.expected_path.as_str()))
        .and_where(Expr::cust(
            "jsonb_typeof(media_versions.extra_data) = 'object'",
        ))
        .take()
}

// A dedicated two-int namespace cannot collide with the catalog's bigint
// provider/source keys. Each transaction takes just one admission lock, after
// any provider locks and before *any* catalog, user or session row locks.
fn admission_lock(entity: Expr, shared: bool) -> Expr {
    const PLAYBACK: i32 = 0x504c4159;
    let sql = if shared {
        "pg_advisory_xact_lock_shared($1, hashint8($2))"
    } else {
        "pg_advisory_xact_lock($1, hashint8($2))"
    };
    Expr::cust_with_exprs(sql, [Expr::val(PLAYBACK), entity])
}

/// Resolve without row locks. The report rechecks this optimistic owner
/// under the version lock before publishing a new binding.
pub(in crate::repo) async fn lock_playback_admission(
    tx: &DatabaseTransaction,
    item_id: i64,
) -> DbResult<Option<i64>> {
    let select = Query::select()
        .column(VerCol::EntityId)
        .expr(admission_lock(Expr::col(VerCol::EntityId), true))
        .from(MediaVersions)
        .and_where(VerCol::Id.eq(item_id))
        .take();
    fetch_optional_value(tx, &select).await
}

async fn lock_incumbent(
    tx: &DatabaseTransaction,
    input: &ArchiveWashCommitInput,
    ids: &[Identity],
) -> DbResult<()> {
    let library = input.library_id;
    let kind = input.identity.owner_type();
    locks::lock_provider_identities(tx, library, kind, ids).await?;
    let admission = Query::select()
        .expr(admission_lock(Expr::val(input.target_entity_id), false))
        .take();
    tx.query_one(&admission).await?;
    locks::pin_library_key_share(tx, library).await?;
    let owner = resolve_owner(tx, library, kind, ids)
        .await?
        .ok_or_else(target_changed)?;
    let mut select = wash_target_query(input, owner);
    type Target = (i64, Option<i64>, Option<i32>, Option<i32>);
    let scope = fetch_optional_value::<Target>(tx, &select)
        .await?
        .ok_or_else(target_changed)?;
    let (presentation, parent, start, end) = scope;
    if !input.identity.is_exact(start, end) {
        return Err(target_changed());
    }

    // Include the series and any intermediate season in the same ordered
    // pass. Their binding or effective season number can change independently.
    let mut entities = vec![owner, input.target_entity_id];
    entities.extend(parent);
    locks::lock_entities_ordered(tx, &entities).await?;
    locks::lock_presentations_ordered(tx, &[presentation]).await?;
    select.lock_with_tables(LockType::Update, [MediaVersions]);
    if fetch_optional_value::<Target>(tx, &select).await? != Some(scope)
        || resolve_owner(tx, library, kind, ids).await? != Some(owner)
    {
        return Err(target_changed());
    }
    Ok(())
}

fn replacement_update(input: &ArchiveWashCommitInput) -> UpdateStatement {
    use sea_orm::sea_query::extension::postgres::PgExpr;

    let media = &input.media;
    // PG19 has a typed credits start only. Discard legacy end markers
    // from version extras while preserving unrelated per-version metadata.
    let extra = Expr::col(VerCol::ExtraData)
        .sub(Expr::val("CreditsEndTicks").cast_as("text"))
        .sub(Expr::val("credits_end_ticks").cast_as("text"))
        .concatenate(serde_json::json!({"archive_spec": input.archive_spec}));
    Query::update()
        .table(MediaVersions)
        .value(VerCol::Path, input.new_path.as_str())
        .value(VerCol::MediaSources, media.media_sources.clone())
        .value(VerCol::MediaStreams, media.media_streams.clone())
        .value(VerCol::VideoCodec, media.video_codec.as_deref())
        .value(VerCol::AudioCodec, media.audio_codec.as_deref())
        .value(VerCol::Width, media.width)
        .value(VerCol::Height, media.height)
        .value(VerCol::AverageFrameRate, media.frame_rate)
        .value(VerCol::Container, media.container.as_deref())
        .value(VerCol::RunTimeTicks, media.run_time_ticks)
        .value(VerCol::ExtraData, extra)
        .and_where(VerCol::Id.eq(input.target_version_id))
        .returning_col(VerCol::ContentRevision)
        .take()
}

fn path_collision() -> DbError {
    DbError::Conflict("Archive destination already belongs to a library version".into())
}

fn stale_track_selections(version_id: i64) -> DeleteStatement {
    Query::delete()
        .from_table(TrackSelections)
        .and_where(TrackCol::VersionId.eq(version_id))
        .take()
}

async fn replace_incumbent(
    tx: &DatabaseTransaction,
    input: &ArchiveWashCommitInput,
) -> DbResult<i64> {
    let version = input.target_version_id;
    if insertion::path_occupant_entity(tx, input.library_id, &input.new_path)
        .await?
        .is_some()
    {
        return Err(path_collision());
    }
    // The shared invalidation advances the revision exactly once and clears
    // markers, chapters and STRM state. Overwrite even retained subtitles:
    // only the replacement's sidecars belong to the new cut.
    streams::replace_media_content_tx(tx, version, None, input.media.size).await?;
    let row = tx
        .query_one(&replacement_update(input))
        .await
        .map_err(DbError::from)
        .map_err(|error| {
            // A competing insertion can win after the occupancy read.
            if insertion::is_library_path_unique_violation(&error) {
                path_collision()
            } else {
                error
            }
        })?
        .ok_or_else(target_changed)?;
    let revision: i64 = row.try_get_by_index(0)?;
    if revision != input.expected_content_revision + 1 {
        return Err(target_changed());
    }
    tx.execute(&stale_track_selections(version)).await?;
    Ok(revision)
}

async fn wash_in_tx(
    tx: &DatabaseTransaction,
    input: ArchiveWashCommitInput,
    ids: &[Identity],
) -> DbResult<ArchiveWashCommitOutcome> {
    lock_incumbent(tx, &input, ids).await?;
    if actively_playing(tx, input.target_version_id, Some(input.target_entity_id)).await? {
        return Ok(ArchiveWashCommitOutcome::ActivePlayback);
    }
    let revision = replace_incumbent(tx, &input).await?;
    let outcome = ArchiveWashCommitOutcome::Committed {
        target_entity_id: input.target_entity_id,
        target_version_id: input.target_version_id,
        committed_content_revision: revision,
    };
    if !transition_job_cas_tx(
        tx,
        input.job_id,
        input.execution_id,
        "moving",
        "disposing_old",
        input.into_patch(revision),
    )
    .await?
    {
        return Err(DbError::Conflict(
            "Archive job lost its moving execution".into(),
        ));
    }
    Ok(outcome)
}

/// Authorize disposal only after the physical version and the job checkpoint
/// commit together. All filesystem and probe work belongs outside this call.
pub async fn commit_archive_wash_tx(
    pool: &PgPool,
    mut input: ArchiveWashCommitInput,
) -> DbResult<ArchiveWashCommitOutcome> {
    let ids = input.prepare()?;
    let tx = begin_tx(pool).await?;
    match wash_in_tx(tx.conn(), input, &ids).await {
        Ok(ArchiveWashCommitOutcome::ActivePlayback) => {
            tx.rollback().await?;
            Ok(ArchiveWashCommitOutcome::ActivePlayback)
        }
        Ok(outcome) => {
            tx.commit().await?;
            Ok(outcome)
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::sea_query::PostgresQueryBuilder;
    use serde_json::json;

    #[test]
    fn episode_overlap_is_inclusive_but_never_an_exact_match_by_containment() {
        let query = IncumbentLookupQuery::Episode {
            series_provider_ids: json!({"Tvdb": "34"}),
            season_number: 1,
            episode_start: 2,
            episode_end: 2,
        };
        assert!(query.is_exact(Some(2), None));
        assert!(!query.is_exact(Some(1), Some(2)));
        assert!(!query.is_exact(Some(2), Some(3)));
        let sql = incumbent_query(7, 11, &query).to_string(PostgresQueryBuilder);
        assert!(sql.contains(r#""parent_index_number" = 1"#), "{sql}");
        assert!(sql.contains(r#""index_number" <= 2"#), "{sql}");
        assert!(sql.contains(r#"COALESCE("media_entities"."index_number_end", "media_entities"."index_number") >= 2"#), "{sql}");
        assert!(sql.contains(r#""tv_parent_id""#), "{sql}");
        assert!(sql.contains(r#""is_synthetic" = FALSE"#), "{sql}");
        let multi = IncumbentLookupQuery::Episode {
            series_provider_ids: json!({"Tvdb": "34"}),
            season_number: 1,
            episode_start: 1,
            episode_end: 2,
        };
        assert!(multi.is_exact(Some(1), Some(2)));
        assert!(!multi.is_exact(Some(1), None));
        assert!(!multi.is_exact(Some(2), None));
    }

    #[test]
    fn provider_ids_must_unambiguously_identify_one_library_owner() -> DbResult<()> {
        let movie = IncumbentLookupQuery::Movie {
            provider_ids: json!({"Tmdb":"00123", "IMDb":"TT42", "Tvdb":"8"}),
        };
        let ids = movie.identities()?;
        assert_eq!(
            ids,
            [
                ("imdb".into(), "tt42".into()),
                ("tmdb".into(), "123".into()),
                ("tvdb".into(), "8".into())
            ]
        );
        assert_eq!(single_owner("Movie", &ids, &[])?, None);
        assert_eq!(
            single_owner("Movie", &ids, &[(22, json!({"Tmdb":"123"}))])?,
            Some(22)
        );
        for rows in [
            vec![(22, json!({"Tmdb":"123", "Imdb":"tt99"}))],
            vec![(22, json!({"Tmdb":"123"})), (35, json!({"Tvdb":"8"}))],
        ] {
            assert!(matches!(
                single_owner("Movie", &ids, &rows),
                Err(DbError::Conflict(_))
            ));
        }
        let sql = incumbent_query(7, 22, &movie).to_string(PostgresQueryBuilder);
        assert!(
            sql.contains(r#""library_id" = 7"#) && sql.contains(r#""entity_id" = 22"#),
            "{sql}"
        );
        assert!(
            !sql.contains("primary_version_id") && !sql.contains("LIMIT"),
            "{sql}"
        );
        Ok(())
    }

    #[test]
    fn provider_aliases_are_symmetric_and_corrupt_bindings_fail_closed() -> DbResult<()> {
        for (incoming, stored) in [("123", "00123"), ("00123", "123")] {
            let ids = IncumbentLookupQuery::Movie {
                provider_ids: json!({"Tmdb":incoming,"Imdb":"TT007"}),
            }
            .identities()?;
            let row = (22, json!({"Tmdb":stored, "IMDB":"tt007"}));
            assert_eq!(single_owner("Movie", &ids, &[row])?, Some(22));
            let sql = owner_query(7, "Movie", &ids).to_string(PostgresQueryBuilder);
            assert!(
                sql.contains("ltrim(linlang_trim_ws(external_id), '0')) = '123'"),
                "{sql}"
            );
            assert!(
                sql.contains("lower(linlang_trim_ws(external_id)") && sql.contains("'tt007'"),
                "{sql}"
            );
            for invalid in [
                json!({"Tmdb":"123","Tvdb":"not-an-id"}),
                json!({"Tmdb":"123","tmdb":"00123"}),
                json!({"Tmdb":"123","Imdb":"tt7"}),
                json!({"Tmdb":"123:1"}),
                json!({"Tmdb":null}),
            ] {
                assert!(single_owner("Movie", &ids, &[(22, invalid)]).is_err());
            }
            assert!(matches!(
                single_owner(
                    "Movie",
                    &ids,
                    &[(22, json!({"Tmdb":"123"})), (35, json!({"Tmdb":"00123"}))]
                ),
                Err(DbError::Conflict(_))
            ));
        }
        Ok(())
    }

    #[test]
    fn invalid_identity_or_span_cannot_turn_into_an_empty_catalog() {
        for provider_ids in [
            Value::Null,
            json!({}),
            json!({"Tmdb":"42:1"}),
            json!({"Imdb":123}),
            json!({"TMDB":"1","tmdb":"2"}),
            json!({"other":"42"}),
            json!({"Tmdb":"123","other":"42"}),
            json!({"Tmdb":"123","TmdbSeries":"42"}),
            json!({"Tmdb":"123","Tvdb":"0"}),
        ] {
            let query = IncumbentLookupQuery::Movie { provider_ids };
            assert!(matches!(
                query.identities(),
                Err(DbError::ValidationError(_))
            ));
        }
        let query = IncumbentLookupQuery::Episode {
            series_provider_ids: json!({"Tvdb": "34"}),
            season_number: 0,
            episode_start: 3,
            episode_end: 2,
        };
        assert!(matches!(
            query.identities(),
            Err(DbError::ValidationError(_))
        ));
    }

    #[tokio::test]
    async fn episode_lookup_validates_seasons_and_ranges_before_opening_a_snapshot() -> DbResult<()>
    {
        let pool = PgPool::connect_lazy("postgres://localhost:1/unused_test")?;
        pool.close().await;
        let episode = |season_number, episode_start, episode_end| IncumbentLookupQuery::Episode {
            series_provider_ids: json!({"Tmdb":"123"}),
            season_number,
            episode_start,
            episode_end,
        };
        let special = episode(0, 1, 1);
        assert_eq!(special.owner_type(), "Series");
        assert_eq!(special.identities()?, [("tmdb".into(), "123".into())]);
        for query in [
            episode(-1, 1, 1),
            episode(0, -1, 1),
            episode(1, 5, 4),
            episode(1, 1, i32::MAX),
        ] {
            assert!(matches!(
                find_incumbents_for_entity_or_episode(&pool, 7, &query).await,
                Err(DbError::ValidationError(_))
            ));
        }
        Ok(())
    }

    pub(super) fn wash() -> ArchiveWashCommitInput {
        ArchiveWashCommitInput {
            job_id: Uuid::new_v4(),
            execution_id: Uuid::new_v4(),
            library_id: 7,
            target_entity_id: 11,
            target_version_id: 53,
            expected_content_revision: 5,
            expected_path: "/library/old.mkv".into(),
            new_path: "/library/new.mkv".into(),
            identity: IncumbentLookupQuery::Movie {
                provider_ids: json!({"Tmdb":"123"}),
            },
            media: ProbedMediaFields {
                media_sources: json!([{"Path":"/pending/new.mkv","RunTimeTicks":9}]),
                media_streams: json!([{"Type":"Video","Index":0,"Codec":"hevc"},{"Type":"Subtitle","Index":1,"IsExternal":true,"Path":"/library/new.srt"}]),
                size: Some(65536),
                bitrate: Some(8200000),
                run_time_ticks: Some(61_000_000_000),
                video_codec: Some("hevc".into()),
                audio_codec: Some("aac".into()),
                width: Some(3840),
                height: Some(2160),
                frame_rate: Some(24.0),
                container: Some("mkv".into()),
                has_av_stream: true,
            },
            archive_spec: json!({"edition":"Extended"}),
            operation_plan: json!({"files":[{"role":"primary","done":true}]}),
            recycle_paths: vec!["/recycle/old.mkv".into()],
        }
    }

    #[test]
    fn wash_publishes_only_the_replacement_sources_and_the_locked_revision() -> DbResult<()> {
        let mut input = wash();
        input.prepare()?;
        let source = &input.media.media_sources[0];
        assert_eq!(source["Id"], "mediasource_53");
        assert_eq!(source["ItemId"], "53");
        assert_eq!(source["Path"], input.new_path);
        assert_eq!(source["Size"], 65536);
        assert_eq!(source["Container"], "mkv");
        assert_eq!(source["Bitrate"], 8200000);
        assert_eq!(source["RunTimeTicks"], 61_000_000_000_i64);
        assert_eq!(source["MediaStreams"], input.media.media_streams);
        let sql = replacement_update(&input).to_string(PostgresQueryBuilder);
        assert!(sql.starts_with(r#"UPDATE "media_versions" SET"#), "{sql}");
        assert!(sql.contains(r#"WHERE "media_versions"."id" = 53"#), "{sql}");
        assert!(sql.contains(r#"RETURNING "content_revision""#), "{sql}");
        assert!(
            sql.contains("archive_spec") && sql.contains("Extended"),
            "{sql}"
        );
        assert!(
            !sql.contains("/pending/") && sql.contains("/library/new.srt"),
            "{sql}"
        );
        for column in ["entity_id", "presentation_id", "library_id", "content_id"] {
            assert!(!sql.contains(column), "{sql}");
        }
        let patch = input.into_patch(6);
        assert_eq!(patch.target_library_id, Some(7));
        assert_eq!(patch.target_entity_id, Some(11));
        assert_eq!(patch.target_version_id, Some(53));
        assert_eq!(patch.committed_content_revision, Some(6));
        assert_eq!(patch.target_path.as_deref(), Some("/library/new.mkv"));
        assert_eq!(patch.recycle_paths, Some(vec!["/recycle/old.mkv".into()]));
        assert_eq!(patch.operation_plan, Some(wash().operation_plan));
        Ok(())
    }

    #[test]
    fn wash_rechecks_the_entire_physical_target_and_clears_only_its_selections() {
        let input = wash();
        let sql = wash_target_query(&input, input.target_entity_id).to_string(PostgresQueryBuilder);
        for predicate in [
            r#""media_versions"."library_id" = 7"#,
            r#""media_versions"."entity_id" = 11"#,
            r#""media_versions"."id" = 53"#,
            r#""media_versions"."is_synthetic" = FALSE"#,
            r#""media_versions"."path" = '/library/old.mkv'"#,
            r#""media_versions"."content_revision" = 5"#,
            r#""media_versions"."presentation_id""#,
        ] {
            assert!(sql.contains(predicate), "{sql}");
        }
        assert_eq!(
            stale_track_selections(input.target_version_id).to_string(PostgresQueryBuilder),
            r#"DELETE FROM "user_track_selections" WHERE "user_track_selections"."version_id" = 53"#
        );
    }

    #[test]
    fn arrival_checkpoint_keeps_revision_zero_and_the_existing_move_plan() {
        let patch = catalog_patch(7, 11, 53, "/library/new.mkv".into(), 0);
        assert_eq!(patch.target_library_id, Some(7));
        assert_eq!(patch.target_entity_id, Some(11));
        assert_eq!(patch.target_version_id, Some(53));
        assert_eq!(patch.target_path.as_deref(), Some("/library/new.mkv"));
        assert_eq!(patch.committed_content_revision, Some(0));
        assert!(patch.operation_plan.is_none() && patch.recycle_paths.is_none());
    }

    #[test]
    fn incomplete_video_probes_cannot_replace_an_incumbent() {
        let mut input = wash();
        input.media.media_streams = json!([{"Type":"Subtitle", "Path":"/library/new.srt"}]);
        assert!(matches!(input.prepare(), Err(DbError::ValidationError(_))));
        let mut input = wash();
        input.media.frame_rate = Some(f32::NAN);
        assert!(matches!(input.prepare(), Err(DbError::ValidationError(_))));
        let mut input = wash();
        input.media.size = None;
        assert!(matches!(input.prepare(), Err(DbError::ValidationError(_))));
    }

    #[tokio::test]
    async fn invalid_operations_are_rejected_before_transaction_acquisition() -> DbResult<()> {
        let pool = PgPool::connect_lazy("postgres://localhost:1/unused_test")?;
        pool.close().await;
        let mut same = wash();
        same.new_path.clone_from(&same.expected_path);
        assert!(matches!(
            commit_archive_wash_tx(&pool, same).await,
            Err(DbError::Conflict(_))
        ));
        let mut bad = wash();
        bad.media.media_sources = json!([null]);
        for input in [
            bad,
            ArchiveWashCommitInput {
                operation_plan: Value::Null,
                ..wash()
            },
            ArchiveWashCommitInput {
                archive_spec: json!([]),
                ..wash()
            },
            ArchiveWashCommitInput {
                archive_spec: json!({"edition":"Extended","unexpected":true}),
                ..wash()
            },
            ArchiveWashCommitInput {
                expected_content_revision: i64::MAX,
                ..wash()
            },
            ArchiveWashCommitInput {
                expected_content_revision: -1,
                ..wash()
            },
            ArchiveWashCommitInput {
                new_path: "/library/../escape.mkv".into(),
                ..wash()
            },
        ] {
            assert!(matches!(
                commit_archive_wash_tx(&pool, input).await,
                Err(DbError::ValidationError(_))
            ));
        }
        Ok(())
    }

    #[test]
    fn reference_check_covers_local_strm_wrappers_media_and_streams() {
        let path = "/a's.srt";
        let (sql, params) = reference_query(Some(53), path).build(PostgresQueryBuilder);
        assert!(
            sql.contains(r#"WHERE ("media_versions"."path" = $1 OR "#),
            "{sql}"
        );
        assert!(
            sql.contains(r#""media_versions"."strm_target" = $2"#),
            "{sql}"
        );
        assert!(sql.contains("media_streams @? '$[*].Path'"), "{sql}");
        assert!(
            sql.contains(
                "jsonb_path_query_array(media_streams, 'strict $[*] ? (exists(@.Path)).Path') ? $3"
            ),
            "{sql}"
        );
        assert!(
            sql.contains(r#")) AND "media_versions"."id" <> $4"#),
            "{sql}"
        );
        assert_eq!(
            params.0[..4],
            [path.into(), path.into(), path.into(), 53_i64.into()]
        );
        assert!(!sql.contains("library_id"), "{sql}");
        let all = reference_query(None, "/a.srt").to_string(PostgresQueryBuilder);
        assert!(!all.contains("<>"), "{all}");
    }

    #[tokio::test]
    async fn archive_spec_requires_lossless_attributes_before_begin() -> DbResult<()> {
        let pool = PgPool::connect_lazy("postgres://localhost:1/unused_test")?;
        pool.close().await;
        for spec in [
            json!({"edition": null}),
            json!({"edition": "Final Cut", "release_group": null}),
            json!({"edition": null, "resource_type": null, "release_group": "组 A"}),
            json!({"edition": "Extended", "resource_type": "BluRay"}),
        ] {
            let mut input = wash();
            input.archive_spec = spec.clone();
            input.prepare()?;
            assert_eq!(input.archive_spec, spec);
        }
        let mut invalid = vec![
            Value::Null,
            json!([]),
            json!({}),
            json!({"release_group":null}),
            json!({"edition":null,"extra":null}),
        ];
        for key in ["edition", "resource_type", "release_group"] {
            for value in [
                json!(""),
                json!(" "),
                json!(" cut"),
                json!("cut\u{3000}"),
                json!("a/b"),
                json!("a\\b"),
                json!("a\nb"),
                json!("a\u{7f}b"),
                json!(1),
                json!(true),
                json!([]),
                json!({}),
            ] {
                let mut spec = json!({"edition":null});
                spec[key] = value;
                invalid.push(spec);
            }
        }
        for archive_spec in invalid {
            let input = ArchiveWashCommitInput {
                archive_spec,
                ..wash()
            };
            assert!(matches!(
                commit_archive_wash_tx(&pool, input).await,
                Err(DbError::ValidationError(_))
            ));
        }
        Ok(())
    }

    #[test]
    fn playback_checks_logical_and_direct_sessions_even_without_an_owner() {
        for entity in [None, Some(11)] {
            let sql = playback_query(53, entity).to_string(PostgresQueryBuilder);
            assert!(sql.contains("sessions.is_active = TRUE"), "{sql}");
            assert!(sql.contains(r#""now_playing_item_id" = 53"#), "{sql}");
            assert!(sql.contains(r#""now_playing_item_id" IN (SELECT"#), "{sql}");
            assert!(
                sql.contains("LinlangSessionState,PlayerState,MediaSourceId"),
                "{sql}"
            );
            assert!(
                sql.contains("jsonb_array_elements(media_versions.media_sources)"),
                "{sql}"
            );
            assert!(
                sql.contains("source->>'Id'") && !sql.contains("LIMIT"),
                "{sql}"
            );
        }
        assert!(blocks_wash(53, Some("mediasource_42"), &[], &[]));
    }

    #[test]
    fn alternate_and_ambiguous_sources_block_only_proven_siblings_are_exempt() {
        let siblings = [42, 53];
        assert!(blocks_wash(53, None, &siblings, &[]));
        for source in [
            "mediasource_53",
            "mediasource_53_1",
            "mediasource_42_2",
            "",
            "42",
            "unknown",
            "mediasource_99",
            "mediasource_042",
            "mediasource_+42",
            "mediasource_42_",
            "mediasource_42_x",
            "mediasource_42_1_2",
            "mediasource_42_-1",
            "mediasource_42_999999999999999999999999",
            " mediasource_42",
        ] {
            assert!(blocks_wash(53, Some(source), &siblings, &[]), "{source}");
        }
        assert!(!blocks_wash(53, Some("mediasource_42"), &siblings, &[]));
    }

    #[test]
    fn only_one_sibling_can_own_a_registered_playback_source() {
        let blocks =
            |source, registered: &[i64]| blocks_wash(53, Some(source), &[42, 53, 64], registered);
        for source in ["mediasource_42", "mediasource_42_0", "opaque"] {
            assert!(!blocks(source, &[42]), "{source}");
            assert!(blocks(source, &[53]), "{source}");
            assert!(blocks(source, &[42, 53]), "{source}");
            assert!(blocks(source, &[42, 64]), "{source}");
        }
        assert!(!blocks("mediasource_53_1", &[42]));
        assert!(blocks("mediasource_53", &[42]));
        assert!(blocks("mediasource_99", &[42]));
        assert!(blocks("", &[42]));
    }

    #[test]
    fn playback_and_wash_share_one_advisory_key_with_compatible_reader_modes() {
        let render = |shared| {
            Query::select()
                .expr(admission_lock(Expr::val(11_i64), shared))
                .to_string(PostgresQueryBuilder)
        };
        let writer = render(false);
        assert!(
            writer.contains("pg_advisory_xact_lock(") && writer.contains("hashint8(11)"),
            "{writer}"
        );
        assert_eq!(
            render(true),
            writer.replace("xact_lock(", "xact_lock_shared(")
        );
    }
}

#[cfg(test)]
mod pg19 {
    use super::*;
    use crate::{
        entities::{
            archive_jobs, archive_naming_rules, archive_tasks, content_identities, images,
            libraries, media_entities, media_entity_provider_ids, media_presentations,
            media_versions, sessions, user_item_data, user_track_selections, users,
        },
        repo::playstate::{NowPlaying, ReportWrite, commit_report},
    };
    use futures_util::FutureExt;
    use sea_orm::{ActiveModelTrait, EntityTrait, QueryFilter, QuerySelect, Set};
    use serde_json::json;
    use std::{
        panic::AssertUnwindSafe,
        time::{Duration, Instant},
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    struct Fixture {
        pool: PgPool,
        library: i64,
        // Use one unique key across tables so even partial fixtures are removable.
        key: Uuid,
    }

    async fn with_library(test: impl AsyncFnOnce(&Fixture) -> TestResult) -> TestResult {
        let pool = crate::pool::migrated_test_pool(5).await?;
        let key = Uuid::new_v4();
        let library = libraries::ActiveModel {
            name: Set(format!("Archive {key}")),
            r#type: Set("mixed".into()),
            ..Default::default()
        }
        .insert(&orm_db(&pool))
        .await?
        .id;
        let f = Fixture { pool, library, key };
        let result = AssertUnwindSafe(test(&f)).catch_unwind().await;
        let cleanup = begin_tx(&f.pool).await?;
        let db = cleanup.conn();
        let contents = MediaEntities::find()
            .select_only()
            .column(EntCol::ContentId)
            .filter(EntCol::LibraryId.eq(library))
            .into_tuple::<i64>()
            .all(db)
            .await?;
        archive_jobs::Entity::delete_by_id(key).exec(db).await?;
        archive_tasks::Entity::delete_by_id(key).exec(db).await?;
        archive_naming_rules::Entity::delete_by_id(key)
            .exec(db)
            .await?;
        sessions::Entity::delete_by_id(key.to_string())
            .exec(db)
            .await?;
        users::Entity::delete_by_id(key).exec(db).await?;
        libraries::Entity::delete_by_id(library).exec(db).await?;
        for content in contents {
            content_identities::Entity::delete_by_id(content)
                .exec(db)
                .await?;
        }
        cleanup.commit().await?;
        match result {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    impl Fixture {
        async fn entity(
            &self,
            tx: &DatabaseTransaction,
            kind: &str,
            parent: Option<(i64, &str)>,
            index: Option<i32>,
            end: Option<i32>,
        ) -> TestResult<media_entities::Model> {
            Ok(media_entities::ActiveModel {
                library_id: Set(self.library),
                name: Set(format!("{kind} {}", self.key)),
                r#type: Set(kind.into()),
                content_id: Set(crate::repo::user_data_key::allocate(tx, kind).await?),
                tv_parent_id: Set(parent.map(|(id, _)| id)),
                tv_parent_type: Set(parent.map(|(_, kind)| kind.to_owned())),
                index_number: Set(index),
                index_number_end: Set(end),
                locked_fields: Set(json!(["Images"])),
                ..Default::default()
            }
            .insert(tx)
            .await?)
        }

        async fn bind(
            &self,
            tx: &DatabaseTransaction,
            entity: &media_entities::Model,
            external_id: &str,
        ) -> TestResult {
            media_entity_provider_ids::ActiveModel {
                entity_id: Set(entity.id),
                library_id: Set(self.library),
                media_type: Set(entity.r#type.clone()),
                provider: Set("tmdb".into()),
                external_id: Set(external_id.into()),
            }
            .insert(tx)
            .await?;
            Ok(())
        }

        async fn version(
            &self,
            tx: &DatabaseTransaction,
            entity: i64,
            path: &str,
        ) -> TestResult<i64> {
            let group = media_presentations::ActiveModel {
                library_id: Set(self.library),
                entity_id: Set(entity),
                ..Default::default()
            }
            .insert(tx)
            .await?;
            let companion = format!("/{}/shared.srt", self.key);
            Ok(media_versions::ActiveModel {
                library_id: Set(self.library),
                entity_id: Set(entity),
                presentation_id: Set(group.id),
                path: Set(Some(path.to_owned())),
                content_revision: Set(5),
                size: Set(Some(1024)),
                run_time_ticks: Set(Some(50_000_000_000)),
                media_streams: Set(json!([{"Type":"Video","Codec":"h264"},
                    {"Type":"Subtitle","IsExternal":true,"Path":companion}])),
                chapters: Set(json!([{"StartPositionTicks":1}])),
                intro_start_ticks: Set(Some(2)),
                intro_end_ticks: Set(Some(3)),
                credits_start_ticks: Set(Some(4)),
                extra_data: Set(json!({"CreditsEndTicks":5,"credits_end_ticks":5,"keep":true})),
                ..Default::default()
            }
            .insert(tx)
            .await?
            .id)
        }

        async fn moving_job(
            &self,
            tx: &DatabaseTransaction,
            input: &ArchiveWashCommitInput,
        ) -> TestResult {
            let name = self.key.to_string();
            archive_naming_rules::ActiveModel {
                id: Set(self.key),
                name: Set(name.clone()),
                config: Set(json!({})),
                ..Default::default()
            }
            .insert(tx)
            .await?;
            archive_tasks::ActiveModel {
                id: Set(self.key),
                name: Set(name.clone()),
                source_path: Set("/pending".into()),
                default_dest_root: Set("/library".into()),
                default_library_id: Set(self.library),
                naming_rule_id: Set(self.key),
                filter_config: Set(json!({})),
                wash_config: Set(json!({})),
                disposal_config: Set(json!({})),
                ..Default::default()
            }
            .insert(tx)
            .await?;
            archive_jobs::ActiveModel {
                id: Set(input.job_id),
                task_id: Set(Some(self.key)),
                task_name_snapshot: Set(name),
                execution_id: Set(Some(input.execution_id)),
                status: Set("moving".into()),
                source_path: Set("/pending/new.mkv".into()),
                source_size: Set(65536),
                source_fingerprint: Set("new".into()),
                operation_plan: Set(Some(json!({"files":[]}))),
                ..Default::default()
            }
            .insert(tx)
            .await?;
            Ok(())
        }

        async fn movie(&self, alternate: bool) -> TestResult<ArchiveWashCommitInput> {
            let mut input = tests::wash();
            input.library_id = self.library;
            input.job_id = self.key;
            let tx = begin_tx(&self.pool).await?;
            let db = tx.conn();
            let movie = self.entity(db, "Movie", None, None, None).await?;
            self.bind(db, &movie, "00123").await?;
            if alternate {
                self.version(db, movie.id, "/library/primary.mkv").await?;
            }
            input.target_entity_id = movie.id;
            input.target_version_id = self.version(db, movie.id, &input.expected_path).await?;
            self.moving_job(db, &input).await?;
            tx.commit().await?;
            Ok(input)
        }

        async fn session(&self, entity: i64) -> TestResult<i64> {
            let db = orm_db(&self.pool);
            let id = self.key.to_string();
            sessions::ActiveModel {
                id: Set(id.clone()),
                device_id: Set(id),
                ..Default::default()
            }
            .insert(&db)
            .await?;
            MediaEntities::find_by_id(entity)
                .one(&db)
                .await?
                .and_then(|row| row.primary_version_id)
                .ok_or_else(|| "missing primary version".into())
        }

        async fn start(&self, item: i64, player: Value) -> TestResult {
            let caps = json!({"LinlangSessionState":{"PlayerState":player}});
            let changed = commit_report(
                &self.pool,
                ReportWrite {
                    session_id: &self.key.to_string(),
                    item_id: item,
                    now_playing: NowPlaying::Start {
                        position: None,
                        capabilities: Some(&caps),
                    },
                    previous: None,
                    history: None,
                    activity: None,
                    tracks: None,
                },
            )
            .await?;
            assert!(changed);
            Ok(())
        }

        async fn checkpoint(
            &self,
            version: i64,
        ) -> TestResult<(media_versions::Model, archive_jobs::Model)> {
            let db = orm_db(&self.pool);
            let version = MediaVersions::find_by_id(version)
                .one(&db)
                .await?
                .ok_or("missing version")?;
            let job = archive_jobs::Entity::find_by_id(self.key)
                .one(&db)
                .await?
                .ok_or("missing job")?;
            Ok((version, job))
        }

        async fn seed_preferences(
            &self,
            input: &ArchiveWashCommitInput,
        ) -> TestResult<(images::Model, user_item_data::Model)> {
            let db = orm_db(&self.pool);
            let movie = MediaEntities::find_by_id(input.target_entity_id)
                .one(&db)
                .await?
                .ok_or("missing movie")?;
            let image = images::ActiveModel {
                entity_id: Set(Some(movie.id)),
                image_type: Set("Primary".into()),
                path: Set("/library/poster.jpg".into()),
                tag: Set("original".into()),
                ..Default::default()
            }
            .insert(&db)
            .await?;
            users::ActiveModel {
                id: Set(self.key),
                name: Set(self.key.to_string()),
                password_hash: Set("unused".into()),
                ..Default::default()
            }
            .insert(&db)
            .await?;
            crate::repo::playstate::record_playback_progress(
                &self.pool,
                self.key,
                input.target_version_id,
                10_000_000_000,
                Some(50_000_000_000),
                Some(false),
                chrono::Utc::now(),
            )
            .await?;
            let data = user_item_data::Entity::find_by_id((self.key, movie.content_id))
                .one(&db)
                .await?
                .ok_or("missing resume data")?;
            user_track_selections::ActiveModel {
                user_id: Set(self.key),
                version_id: Set(input.target_version_id),
                track_type: Set("subtitle".into()),
                selection: Set(json!({"Index":3})),
                ..Default::default()
            }
            .insert(&db)
            .await?;
            Ok((image, data))
        }

        async fn has_selection(&self, version: i64) -> TestResult<bool> {
            Ok(
                TrackSelections::find_by_id((self.key, version, "subtitle".to_owned()))
                    .one(&orm_db(&self.pool))
                    .await?
                    .is_some(),
            )
        }
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 19"]
    async fn wash_preserves_only_version_and_commits_job() -> TestResult {
        with_library(async |f| {
            let input = f.movie(false).await?;
            let (image, data) = f.seed_preferences(&input).await?;
            let db = orm_db(&f.pool);
            let id = input.target_version_id;
            let entity = input.target_entity_id;
            let (old, moving) = f.checkpoint(id).await?;
            assert_eq!(moving.status, "moving");
            assert!(f.has_selection(id).await?);
            let outcome = commit_archive_wash_tx(&f.pool, input.clone()).await?;
            let (new, job) = f.checkpoint(id).await?;
            assert_eq!(
                outcome,
                ArchiveWashCommitOutcome::Committed {
                    target_entity_id: entity,
                    target_version_id: id,
                    committed_content_revision: old.content_revision + 1,
                }
            );
            assert_eq!(
                (new.entity_id, new.id, new.presentation_id),
                (entity, id, old.presentation_id)
            );
            assert_eq!(new.content_revision, old.content_revision + 1);
            assert_eq!(new.path.as_ref(), Some(&input.new_path));
            assert_eq!(new.size, input.media.size);
            assert_eq!(new.media_streams, input.media.media_streams);
            assert_eq!(new.media_sources[0]["Path"], input.new_path);
            assert_eq!(new.media_sources[0]["Id"], format!("mediasource_{id}"));
            assert_eq!(
                new.extra_data,
                json!({"keep":true, "archive_spec": input.archive_spec})
            );
            assert_eq!(new.chapters, json!([]));
            assert_eq!(
                (
                    new.intro_start_ticks,
                    new.intro_end_ticks,
                    new.credits_start_ticks
                ),
                (None, None, None)
            );
            assert!(!f.has_selection(id).await?);
            let movie = MediaEntities::find_by_id(entity)
                .one(&db)
                .await?
                .ok_or("missing movie")?;
            assert_eq!(movie.primary_version_id, Some(id));
            assert_eq!(movie.content_id, data.content_id);
            assert_eq!(movie.locked_fields, json!(["Images"]));
            assert_eq!(
                images::Entity::find_by_id(image.id).one(&db).await?,
                Some(image)
            );
            assert_eq!(data.resume_version_id, Some(id));
            assert_eq!(
                user_item_data::Entity::find_by_id((f.key, movie.content_id))
                    .one(&db)
                    .await?,
                Some(data)
            );
            assert_eq!(job.status, "disposing_old");
            assert_eq!(job.execution_id, moving.execution_id);
            assert_eq!(job.target_entity_id, Some(entity));
            assert_eq!(job.target_version_id, Some(id));
            assert_eq!(job.committed_content_revision, Some(new.content_revision));
            assert_eq!(job.target_path, new.path);
            assert_eq!(job.operation_plan, Some(input.operation_plan));
            assert_eq!(job.recycle_paths, input.recycle_paths);
            // Subsequent external replacement must retire the facts from this wash.
            streams::replace_media_content(&f.pool, id, None).await?;
            let (external, _) = f.checkpoint(id).await?;
            assert!(external.extra_data.get("archive_spec").is_none());
            assert_eq!(external.extra_data["keep"], true);
            Ok(())
        })
        .await
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 19"]
    async fn wash_rolls_back_on_revision_and_execution_drift() -> TestResult {
        with_library(async |f| {
            let input = f.movie(false).await?;
            f.seed_preferences(&input).await?;
            let id = input.target_version_id;
            let original = f.checkpoint(id).await?;
            let mut stale = input.clone();
            stale.expected_content_revision -= 1;
            let mut lost = input;
            lost.execution_id = Uuid::new_v4();
            for (attempt, reason) in [(stale, "revision"), (lost, "lost its moving execution")] {
                let result = commit_archive_wash_tx(&f.pool, attempt).await;
                assert!(
                    matches!(&result, Err(DbError::Conflict(s)) if s.contains(reason)),
                    "{result:?}"
                );
                assert_eq!(f.checkpoint(id).await?, original);
                assert!(f.has_selection(id).await?);
            }
            Ok(())
        })
        .await
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 19"]
    async fn alternate_playback_requires_a_proven_other_sibling() -> TestResult {
        with_library(async |f| {
            let input = f.movie(true).await?;
            let alt = input.target_version_id;
            let primary = f.session(input.target_entity_id).await?;
            assert_ne!(primary, alt);
            let source = |id| json!({"MediaSourceId":format!("mediasource_{id}")});
            // A direct session survives loss of its catalog row.
            f.start(-alt, source(primary)).await?;
            assert!(is_version_actively_playing(&f.pool, -alt).await?);
            f.start(primary, source(primary)).await?;
            assert!(is_version_actively_playing(&f.pool, primary).await?);
            assert!(!is_version_actively_playing(&f.pool, alt).await?);

            let indexed = format!("mediasource_{primary}_0");
            let shared = format!("mediasource_{primary}_1");
            let db = orm_db(&f.pool);
            for (version, sources) in [
                (primary, json!([{"Id":indexed}, {"Id":shared}, {"Id":"42"}])),
                (
                    alt,
                    json!([{"Id":format!("mediasource_{primary}")}, {"Id":shared}]),
                ),
            ] {
                MediaVersions::update_many()
                    .filter(VerCol::Id.eq(version))
                    .col_expr(VerCol::MediaSources, Expr::val(sources))
                    .exec(&db)
                    .await?;
            }
            let before = f.checkpoint(alt).await?;
            for state in [
                source(alt),
                source(primary),
                json!({"MediaSourceId":shared}),
                json!({"MediaSourceId":format!("mediasource_{primary}_2")}),
                json!({"MediaSourceId":format!("mediasource_{alt}_1")}),
                json!({}),
                json!({"MediaSourceId":null}),
                json!({"MediaSourceId":""}),
                json!({"MediaSourceId":"opaque"}),
                json!({"MediaSourceId":42}),
                source(i64::MAX),
                json!({"MediaSourceId":format!("mediasource_{primary}_bad")}),
            ] {
                f.start(primary, state).await?;
                assert!(is_version_actively_playing(&f.pool, alt).await?);
                let result = commit_archive_wash_tx(&f.pool, input.clone()).await;
                assert!(
                    matches!(&result, Ok(ArchiveWashCommitOutcome::ActivePlayback)),
                    "{result:?}"
                );
                assert_eq!(f.checkpoint(alt).await?, before);
            }
            // Only a string can identify the stored alias "42".
            for id in ["42", indexed.as_str()] {
                f.start(alt, json!({"MediaSourceId":id})).await?;
                assert!(is_version_actively_playing(&f.pool, primary).await?);
                assert!(!is_version_actively_playing(&f.pool, alt).await?);
            }
            commit_archive_wash_tx(&f.pool, input).await?;
            Ok(())
        })
        .await
    }

    async fn wait_for_admission(blocker: &DatabaseTransaction) -> TestResult {
        let query = Query::select()
            .expr(Expr::cust(
                "EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
             AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
            ))
            .take();
        let start = Instant::now();
        while fetch_optional_value::<bool>(blocker, &query).await? != Some(true) {
            if start.elapsed() > Duration::from_secs(10) {
                return Err("no peer waiting on the admission lock".into());
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 19"]
    async fn admission_serializes_wash_and_session_only_binding() -> TestResult {
        with_library(async |f| {
            let mut input = f.movie(true).await?;
            let primary = f.session(input.target_entity_id).await?;
            let alt = input.target_version_id;
            let ids = input.prepare()?;
            let tx = begin_tx(&f.pool).await?;
            wash_in_tx(tx.conn(), input.clone(), &ids).await?;
            // Hold the real wash between its check and commit. The report
            // binds a different row, so a version-only lock cannot pass.
            let release = async {
                wait_for_admission(tx.conn()).await?;
                assert!(!is_version_actively_playing(&f.pool, alt).await?);
                tx.rollback().await?;
                TestResult::Ok(())
            };
            let start = f.start(
                primary,
                json!({"MediaSourceId":format!("mediasource_{alt}")}),
            );
            let (release, start) = tokio::join!(release, start);
            release?;
            start?;
            assert!(is_version_actively_playing(&f.pool, alt).await?);

            // A report that wins admission must publish before the wash
            // takes any catalog lock or reads the active session snapshot.
            f.start(
                primary,
                json!({"MediaSourceId":format!("mediasource_{primary}")}),
            )
            .await?;
            assert!(!is_version_actively_playing(&f.pool, alt).await?);
            let tx = begin_tx(&f.pool).await?;
            assert_eq!(
                lock_playback_admission(tx.conn(), primary).await?,
                Some(input.target_entity_id)
            );
            let publish = async {
                wait_for_admission(tx.conn()).await?;
                locks::lock_entities_ordered(tx.conn(), &[input.target_entity_id]).await?;
                Sessions::update_many()
                    .filter(SessionCol::Id.eq(f.key.to_string()))
                    .col_expr(SessionCol::Capabilities, Expr::val(json!({})))
                    .exec(tx.conn())
                    .await?;
                tx.commit().await?;
                TestResult::Ok(())
            };
            let (published, result) =
                tokio::join!(publish, commit_archive_wash_tx(&f.pool, input.clone()));
            published?;
            assert!(matches!(
                result,
                Ok(ArchiveWashCommitOutcome::ActivePlayback)
            ));
            Ok(())
        })
        .await
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 19"]
    async fn episode_spans_and_specials_use_series_identity() -> TestResult {
        with_library(async |f| {
            let tx = begin_tx(&f.pool).await?;
            let db = tx.conn();
            let series = f.entity(db, "Series", None, None, None).await?;
            f.bind(db, &series, "123").await?;
            let episode = async |number, end, path: &str| -> TestResult<i64> {
                let season = f
                    .entity(
                        db,
                        "Season",
                        Some((series.id, "Series")),
                        Some(number),
                        None,
                    )
                    .await?;
                let episode = f
                    .entity(db, "Episode", Some((season.id, "Season")), Some(1), end)
                    .await?;
                f.version(db, episode.id, path).await
            };
            let multi = episode(1, Some(2), "/tv/S01E01-E02.mkv").await?;
            let special = episode(0, None, "/tv/S00E01.mkv").await?;
            tx.commit().await?;
            let lookup = async |season_number, episode_start, episode_end| {
                find_incumbents_for_entity_or_episode(
                    &f.pool,
                    f.library,
                    &IncumbentLookupQuery::Episode {
                        series_provider_ids: json!({"Tmdb":"00123"}),
                        season_number,
                        episode_start,
                        episode_end,
                    },
                )
                .await
            };
            let ids = |rows: &[MediaItemRow]| rows.iter().map(|r| r.id).collect::<Vec<_>>();
            let partial = lookup(1, 2, 2).await?;
            assert!(partial.exact_matches.is_empty());
            assert_eq!(ids(&partial.overlapping_spans), [multi]);
            let exact = lookup(1, 1, 2).await?;
            assert_eq!(ids(&exact.exact_matches), [multi]);
            assert!(exact.overlapping_spans.is_empty());
            let specials = lookup(0, 1, 1).await?;
            assert_eq!(ids(&specials.exact_matches), [special]);
            assert!(specials.overlapping_spans.is_empty());
            Ok(())
        })
        .await
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 19"]
    async fn companion_stream_paths_exclude_only_the_incumbent() -> TestResult {
        with_library(async |f| {
            let input = f.movie(false).await?;
            let path = format!("/{}/shared.srt", f.key);
            let exclude = Some(input.target_version_id);
            assert!(is_path_referenced_elsewhere(&f.pool, None, &path).await?);
            assert!(!is_path_referenced_elsewhere(&f.pool, exclude, &path).await?);
            let tx = begin_tx(&f.pool).await?;
            let wrapper = f
                .version(tx.conn(), input.target_entity_id, "/library/sibling.strm")
                .await?;
            streams::update_strm_target_on(tx.conn(), wrapper, &input.expected_path).await?;
            tx.commit().await?;
            assert!(is_path_referenced_elsewhere(&f.pool, exclude, &input.expected_path).await?);
            assert!(is_path_referenced_elsewhere(&f.pool, exclude, &path).await?);
            assert!(!is_path_referenced_elsewhere(&f.pool, exclude, &format!("{path}.bak")).await?);
            Ok(())
        })
        .await
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL 19"]
    async fn duplicate_canonical_bindings_never_select_a_winner() -> TestResult {
        with_library(async |f| {
            let input = f.movie(false).await?;
            let tx = begin_tx(&f.pool).await?;
            let other = f.entity(tx.conn(), "Movie", None, None, None).await?;
            f.bind(tx.conn(), &other, "123").await?;
            tx.commit().await?;
            assert!(matches!(
                find_incumbents_for_entity_or_episode(&f.pool, f.library, &input.identity).await,
                Err(DbError::Conflict(_))
            ));
            assert!(matches!(
                commit_archive_wash_tx(&f.pool, input).await,
                Err(DbError::Conflict(_))
            ));
            Ok(())
        })
        .await
    }
}
