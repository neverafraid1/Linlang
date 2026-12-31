//! Per-user library visibility helpers.
//!
//! Emby stores library grants on `UserPolicy`: an unrestricted user has
//! `EnableAllFolders`, otherwise `EnabledFolders` is the allow list. Emby
//! accepts legacy blocked-folder fields in user-policy payloads but does not
//! apply them to library visibility. Keep the evaluation in one place so
//! browse, detail and streaming routes cannot drift apart.

use crate::{
    AuthorizationCache, authorization_cache::UserAccessSnapshot, user_policy::ParsedUserPolicy,
};
use emby_db::{
    DbError, DbResult, PgPool,
    repo::{
        BlockedUnratedItems, effective_official_rating, items::MediaItemFields,
        non_empty_official_rating,
    },
};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

/// Owned catalog resources for read and list endpoints.
#[derive(Clone)]
pub struct CatalogAccess {
    db: PgPool,
    authorization: AuthorizationCache,
}
impl CatalogAccess {
    pub fn new(db: PgPool, authorization: AuthorizationCache) -> Self {
        Self { db, authorization }
    }
    pub fn service(&self) -> AccessService<'_> {
        AccessService {
            db: &self.db,
            authorization: &self.authorization,
        }
    }
}

/// Borrows only the resources required for evaluating catalog permissions.
#[derive(Clone, Copy)]
pub struct AccessService<'a> {
    pub db: &'a PgPool,
    pub authorization: &'a AuthorizationCache,
}

pub async fn find_person_record_for_user(
    service: AccessService<'_>,
    user_id: Uuid,
    id_or_name: &str,
) -> DbResult<Option<crate::people::PersonRecord>> {
    let needle = id_or_name.trim();
    if needle.is_empty() {
        return Ok(None);
    }
    let access = UserAccessContext::load(service, user_id).await?;
    crate::people::find_person_record(
        service.db,
        &access.visible_library_ids,
        access.visibility_policy(),
        needle,
    )
    .await
}

async fn load_parsed_policy(
    service: AccessService<'_>,
    user_id: Uuid,
    expected_auth_epoch: u64,
) -> DbResult<Arc<ParsedUserPolicy>> {
    if let Some(policy) = service.authorization.cached_parsed_policy(user_id).await
        && service.authorization.auth_cache_epoch() == expected_auth_epoch
    {
        return Ok(policy);
    }
    let raw = emby_db::repo::users::get_policy(service.db, user_id)
        .await?
        .ok_or_else(|| DbError::NotFound(format!("User {user_id} not found")))?;
    let parsed = Arc::new(ParsedUserPolicy::parse(&raw)?);
    service
        .authorization
        .cache_parsed_policy_if_current(user_id, Arc::clone(&parsed), expected_auth_epoch)
        .await;
    Ok(parsed)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TagVisibilityPolicy {
    pub tags: Vec<String>,
    pub inclusive: bool,
}

/// Request-scoped snapshot of a user's access constraints so browse routes
/// fetch `UserPolicy` and visible libraries atomically from a single snapshot.
#[derive(Clone, Debug)]
pub struct UserAccessContext {
    pub is_admin: bool,
    pub can_download: bool,
    pub can_delete: bool,
    pub stream_limited: bool,
    pub visible_library_ids: Vec<i64>,
    pub parental_rating_limit: Option<i32>,
    pub tag_visibility_policy: Option<TagVisibilityPolicy>,
    pub block_unrated: BlockedUnratedItems,
}

impl UserAccessContext {
    fn from_snapshot(snapshot: &UserAccessSnapshot) -> (Self, MediaPermissions) {
        let Some(policy) = snapshot.policy.as_ref() else {
            let ctx = Self {
                is_admin: false,
                can_download: true,
                can_delete: false,
                stream_limited: false,
                visible_library_ids: snapshot.visible_library_ids.to_vec(),
                parental_rating_limit: None,
                tag_visibility_policy: None,
                block_unrated: BlockedUnratedItems::NONE,
            };
            return (ctx, MediaPermissions(None));
        };
        let ctx = Self {
            is_admin: policy.is_administrator,
            can_download: policy.allows("EnableContentDownloading"),
            can_delete: policy.allows("EnableContentDeletion"),
            stream_limited: policy.simultaneous_stream_limit > 0,
            visible_library_ids: snapshot.visible_library_ids.to_vec(),
            parental_rating_limit: policy.effective_parental_rating_limit(),
            tag_visibility_policy: policy.effective_tag_visibility(),
            block_unrated: policy.effective_block_unrated(),
        };
        (ctx, MediaPermissions(Some(Arc::clone(policy))))
    }

    pub async fn load(service: AccessService<'_>, user_id: Uuid) -> DbResult<Self> {
        Self::load_with_permissions(service, user_id)
            .await
            .map(|(ctx, _)| ctx)
    }

    pub async fn load_with_permissions(
        service: AccessService<'_>,
        user_id: Uuid,
    ) -> DbResult<(Self, MediaPermissions)> {
        let snapshot = load_access_snapshot_with(service.authorization, user_id, || async {
            if user_id.is_nil() {
                let rows = emby_db::repo::libraries::list_ids_and_types(service.db).await?;
                Ok((None, rows))
            } else {
                let (raw_policy, rows) =
                    emby_db::repo::users::get_policy_and_library_scopes(service.db, user_id)
                        .await?
                        .ok_or_else(|| DbError::NotFound(format!("User {user_id} not found")))?;
                let parsed = Arc::new(ParsedUserPolicy::parse(&raw_policy)?);
                Ok((Some(parsed), rows))
            }
        })
        .await?;
        Ok(Self::from_snapshot(&snapshot))
    }

    pub fn apply_to_item_query(&self, query: &mut emby_db::repo::items::ItemQuery) {
        query.library_ids = Some(self.visible_library_ids.clone());
        query.parental_rating_limit = self.parental_rating_limit;
        query.policy_block_unrated = self.block_unrated;
        if let Some(policy) = &self.tag_visibility_policy {
            query.policy_tag_blocking_mode_inclusive = policy.inclusive;
            query.policy_blocked_tags = Some(policy.tags.clone());
        }
    }

    pub fn policy_tags(&self) -> Option<&[String]> {
        self.tag_visibility_policy
            .as_ref()
            .map(|policy| policy.tags.as_slice())
    }

    pub fn policy_inclusive(&self) -> bool {
        self.tag_visibility_policy
            .as_ref()
            .is_some_and(|policy| policy.inclusive)
    }

    pub fn visibility_policy(&self) -> emby_db::repo::VisibilityPolicy<'_> {
        emby_db::repo::VisibilityPolicy {
            parental_rating_limit: self.parental_rating_limit,
            blocked_tags: self.policy_tags(),
            tag_blocking_mode_inclusive: self.policy_inclusive(),
            block_unrated: self.block_unrated,
        }
    }

    /// Evaluates library visibility, `MaxParentalRating`, `BlockUnratedItems`,
    /// and `BlockedTags` (both exclusive and `IsTagBlockingModeInclusive` modes)
    /// in memory using the exact same rating table and trimmed case-insensitive
    /// tag semantics as PostgreSQL `apply_to_item_query` / `policy_filter_sql`.
    pub fn can_view_item_fields(
        &self,
        library_id: i64,
        item_type: &str,
        official_rating: Option<&str>,
        tags: &Value,
    ) -> bool {
        if !self.visible_library_ids.contains(&library_id) {
            return false;
        }
        let normalized_rating = non_empty_official_rating(official_rating);
        if normalized_rating.is_none() && self.block_unrated.blocks_item_type(item_type) {
            return false;
        }
        matches_sql_parental_rating_limit(normalized_rating, self.parental_rating_limit)
            && self.matches_tag_visibility_policy(tags)
    }

    fn matches_tag_visibility_policy(&self, tags: &Value) -> bool {
        let Some(policy) = self.tag_visibility_policy.as_ref() else {
            return true;
        };
        if !policy.tags.iter().any(|tag| !tag.trim().is_empty()) {
            return true;
        }
        let has_match = tags.as_array().is_some_and(|entries| {
            entries.iter().filter_map(Value::as_str).any(|entry| {
                let trimmed = entry.trim();
                if trimmed.is_empty() {
                    return false;
                }
                if trimmed.is_ascii() {
                    policy
                        .tags
                        .iter()
                        .map(|tag| tag.trim())
                        .any(|policy_tag| policy_tag.eq_ignore_ascii_case(trimmed))
                } else {
                    let normalized = trimmed.to_lowercase();
                    policy.tags.iter().any(|policy_tag| {
                        let pt = policy_tag.trim();
                        pt == normalized || (!pt.is_ascii() && pt.to_lowercase() == normalized)
                    })
                }
            })
        });
        if policy.inclusive {
            has_match
        } else {
            !has_match
        }
    }
}

fn matches_sql_parental_rating_limit(official_rating: Option<&str>, limit: Option<i32>) -> bool {
    let Some(limit) = limit else {
        return true;
    };
    if limit < 0 {
        return false;
    }
    let trimmed = official_rating.map(str::trim).unwrap_or("");
    // Match `BTRIM(official_rating) ~ '^[0-9]+$'` in `PARENTAL_RATING_VALUE_SQL`:
    // signed strings like `"-5"` are not pure ASCII digits and map to 1000 in SQL.
    if !trimmed.is_empty()
        && (trimmed.starts_with('-') || trimmed.starts_with('+'))
        && trimmed[1..].bytes().all(|b| b.is_ascii_digit())
    {
        return 1000 <= limit;
    }
    emby_db::repo::items::matches_parental_rating_limit(official_rating, Some(limit))
}

/// Loads an atomic `(policy, libraries)` snapshot from a single consistent DB
/// read and publishes it to the cache only when `snapshot_epochs()` is still
/// unchanged, so concurrent revocations or library changes can neither produce
/// a torn snapshot nor poison the cache.
async fn load_access_snapshot_with<F, Fut>(
    authorization: &AuthorizationCache,
    user_id: Uuid,
    load_atomic_snapshot: F,
) -> DbResult<Arc<UserAccessSnapshot>>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = DbResult<(Option<Arc<ParsedUserPolicy>>, Vec<(i64, bool)>)>>,
{
    if let Some(snapshot) = authorization.cached_access_snapshot(user_id).await {
        return Ok(snapshot);
    }
    let expected_epochs = authorization.snapshot_epochs();
    let (policy, rows) = load_atomic_snapshot().await?;
    let (snapshot, _cached) =
        build_and_cache_access_snapshot(authorization, user_id, policy, &rows, expected_epochs)
            .await;
    Ok(snapshot)
}

async fn build_and_cache_access_snapshot(
    authorization: &AuthorizationCache,
    user_id: Uuid,
    policy: Option<Arc<ParsedUserPolicy>>,
    library_rows: &[(i64, bool)],
    expected_epochs: (u64, u64),
) -> (Arc<UserAccessSnapshot>, bool) {
    let visible: Vec<i64> = match policy.as_deref() {
        Some(parsed) => parsed.visible_library_ids(library_rows),
        None => library_rows.iter().map(|&(id, _)| id).collect(),
    };
    let snapshot = Arc::new(UserAccessSnapshot {
        policy,
        visible_library_ids: visible.into(),
    });
    let cached = authorization
        .cache_access_snapshot_if_current(user_id, Arc::clone(&snapshot), expected_epochs)
        .await;
    (snapshot, cached)
}

/// Returns every library the user may browse. Administrators always retain
/// access to all libraries, matching the server-side policy behavior.
pub async fn visible_library_ids(service: AccessService<'_>, user_id: Uuid) -> DbResult<Vec<i64>> {
    Ok(UserAccessContext::load(service, user_id)
        .await?
        .visible_library_ids)
}

pub async fn can_access_library(
    service: AccessService<'_>,
    user_id: Uuid,
    library_id: i64,
) -> DbResult<bool> {
    Ok(visible_library_ids(service, user_id)
        .await?
        .into_iter()
        .any(|id| id == library_id))
}

/// Read a single capability without constructing a complete effective policy.
/// Missing flags inherit defaults; explicit nulls and unknown/unsupported flags stay disabled.
pub fn policy_flag_enabled(policy: &Value, flag: &str) -> bool {
    static DEFAULTS: std::sync::OnceLock<Value> = std::sync::OnceLock::new();
    if matches!(flag, "EnableLiveTvManagement" | "EnableLiveTvAccess") {
        return false;
    }
    let defaults = DEFAULTS.get_or_init(crate::user_policy::default_user_policy);
    let Some(default) = defaults.get(flag).and_then(Value::as_bool) else {
        return false;
    };
    match policy.get(flag) {
        None => default,
        Some(value) => value.as_bool().unwrap_or(false),
    }
}

/// An unbound API key has no user policy. Callers requiring a real user
/// (such as content deletion) must check that separately.
#[derive(Clone, Debug)]
pub struct MediaPermissions(Option<Arc<ParsedUserPolicy>>);

impl MediaPermissions {
    pub fn stream_limit(&self) -> DbResult<u32> {
        Ok(self
            .0
            .as_ref()
            .map_or(0, |policy| policy.simultaneous_stream_limit))
    }

    pub fn remote_client_bitrate_limit(&self) -> u64 {
        self.0
            .as_ref()
            .map_or(0, |policy| policy.remote_client_bitrate_limit)
    }

    pub async fn load(service: AccessService<'_>, user_id: Uuid) -> DbResult<Self> {
        if user_id.is_nil() {
            return Ok(Self(None));
        }
        let auth_epoch = service.authorization.auth_cache_epoch();
        Ok(Self(Some(
            load_parsed_policy(service, user_id, auth_epoch).await?,
        )))
    }

    pub fn allows(&self, flag: &str) -> bool {
        self.0.as_ref().is_none_or(|policy| policy.allows(flag))
    }

    pub async fn denied_user_name(
        &self,
        service: AccessService<'_>,
        user_id: Uuid,
        flag: &str,
    ) -> DbResult<Option<String>> {
        if self.allows(flag) {
            return Ok(None);
        }
        let name = emby_db::repo::users::get_name_by_id(service.db, user_id)
            .await?
            .ok_or_else(|| DbError::NotFound(format!("User {user_id} not found")))?;
        Ok(Some(name))
    }
}

pub async fn policy_allows(
    service: AccessService<'_>,
    user_id: Uuid,
    flag: &str,
) -> DbResult<bool> {
    Ok(MediaPermissions::load(service, user_id).await?.allows(flag))
}

/// Returns the user name when a policy capability denies the operation. This
/// lets endpoints whose Emby contract uses a text/plain feature error preserve
/// that response shape instead of emitting the generic API error envelope.
pub async fn policy_denied_user_name(
    service: AccessService<'_>,
    user_id: Uuid,
    flag: &str,
) -> DbResult<Option<String>> {
    MediaPermissions::load(service, user_id)
        .await?
        .denied_user_name(service, user_id, flag)
        .await
}

async fn inherited_series_official_rating(
    service: AccessService<'_>,
    item: &emby_db::models::MediaItemRow,
    ctx: &UserAccessContext,
) -> DbResult<Option<String>> {
    let needs_rating =
        ctx.parental_rating_limit.is_some() || ctx.block_unrated.blocks_item_type(&item.r#type);
    if !needs_rating || non_empty_official_rating(item.official_rating.as_deref()).is_some() {
        return Ok(None);
    }
    if let Some(series_entity_id) = item.series_entity_id {
        return emby_db::repo::items::get_entity_official_rating(service.db, series_entity_id)
            .await;
    }
    let Some(series_id) = item.series_id else {
        return Ok(None);
    };
    let series = emby_db::repo::items::get_by_id_projected(
        service.db,
        series_id,
        emby_db::repo::items::MediaItemFields {
            images: false,
            ..emby_db::repo::items::MediaItemFields::BASIC
        },
    )
    .await?;
    Ok(series.filter(|row| row.r#type == "Series").and_then(|row| {
        non_empty_official_rating(row.official_rating.as_deref()).map(str::to_owned)
    }))
}

pub async fn require_item_row_access(
    service: AccessService<'_>,
    user_id: Uuid,
    item: &emby_db::models::MediaItemRow,
) -> DbResult<()> {
    let ctx = UserAccessContext::load(service, user_id).await?;
    require_item_row_access_with_context(service, &ctx, item).await
}

pub async fn require_item_row_access_with_context(
    service: AccessService<'_>,
    ctx: &UserAccessContext,
    item: &emby_db::models::MediaItemRow,
) -> DbResult<()> {
    let inherited = inherited_series_official_rating(service, item, ctx).await?;
    let effective_rating =
        effective_official_rating(item.official_rating.as_deref(), inherited.as_deref());
    if !ctx.can_view_item_fields(item.library_id, &item.r#type, effective_rating, &item.tags) {
        return Err(DbError::NotFound(format!("Item {} not found", item.id)));
    }
    Ok(())
}

pub async fn require_item_access(
    service: AccessService<'_>,
    user_id: Uuid,
    item_id: i64,
) -> DbResult<emby_db::models::MediaItemRow> {
    item_if_accessible(service, user_id, item_id, MediaItemFields::ACCESS)
        .await?
        .ok_or_else(|| DbError::NotFound(format!("Item {item_id} not found")))
}

pub async fn require_item_with_permissions(
    service: AccessService<'_>,
    user_id: Uuid,
    item_id: i64,
) -> DbResult<(emby_db::models::MediaItemRow, MediaPermissions)> {
    accessible_item_with_permissions(service, user_id, item_id, MediaItemFields::PLAYBACK)
        .await?
        .ok_or_else(|| DbError::NotFound(format!("Item {item_id} not found")))
}

/// Fetch a media item after applying library, parental-rating, and tag
/// visibility. `None` means that no media version owns this ID; callers which
/// also support virtual resources can then try their own namespace without
/// adding that lookup for every ordinary media request.
pub async fn item_if_accessible(
    service: AccessService<'_>,
    user_id: Uuid,
    item_id: i64,
    fields: MediaItemFields,
) -> DbResult<Option<emby_db::models::MediaItemRow>> {
    Ok(
        accessible_item_with_permissions(service, user_id, item_id, fields)
            .await?
            .map(|(row, _)| row),
    )
}

async fn accessible_item_with_permissions(
    service: AccessService<'_>,
    user_id: Uuid,
    item_id: i64,
    fields: MediaItemFields,
) -> DbResult<Option<(emby_db::models::MediaItemRow, MediaPermissions)>> {
    // A caller's projection must never disable tag visibility checks.
    let fields = MediaItemFields {
        tags: true,
        ..fields
    };
    let Some(item) = emby_db::repo::items::get_by_id_projected(service.db, item_id, fields).await?
    else {
        return Ok(None);
    };
    let (access, permissions) = UserAccessContext::load_with_permissions(service, user_id).await?;
    require_item_row_access_with_context(service, &access, &item).await?;
    Ok(Some((item, permissions)))
}

/// Validates a batch of items with one media lookup and one visibility lookup.
/// Keep the input order when reporting an inaccessible item so bulk mutation
/// routes retain the same externally observable error as single-item checks.
pub async fn require_items_access(
    service: AccessService<'_>,
    user_id: Uuid,
    item_ids: &[i64],
) -> DbResult<()> {
    if item_ids.is_empty() {
        return Ok(());
    }
    let ctx = UserAccessContext::load(service, user_id).await?;
    require_items_access_with_context(service.db, &ctx, item_ids).await
}

pub(crate) async fn require_items_access_with_context(
    pool: &PgPool,
    ctx: &UserAccessContext,
    item_ids: &[i64],
) -> DbResult<()> {
    let visible = emby_db::repo::items::visible_version_ids(
        pool,
        item_ids,
        &ctx.visible_library_ids,
        ctx.visibility_policy(),
    )
    .await?;
    for item_id in item_ids {
        if !visible.contains(item_id) {
            return Err(DbError::NotFound(format!("Item {item_id} not found")));
        }
    }
    Ok(())
}

/// Historical queues can outlive a library grant or a parental-policy change.
/// Filter them in one batch using exactly the same rules as bulk writes.
pub async fn visible_item_dtos(
    service: AccessService<'_>,
    user_id: Uuid,
    item_ids: &[i64],
    server_id: &str,
) -> DbResult<HashMap<i64, emby_dto::base_item::BaseItemDto>> {
    if item_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let ctx = UserAccessContext::load(service, user_id).await?;
    let rows = emby_db::repo::items::get_visible_by_ids_projected(
        service.db,
        item_ids,
        MediaItemFields::default(),
        ctx.visibility_policy(),
    )
    .await?;
    Ok(rows
        .into_iter()
        .filter(|row| ctx.visible_library_ids.contains(&row.library_id))
        .map(|row| (row.id, ctx.item_dto(row, server_id)))
        .collect())
}

/// Resolves an optional media source within the item's canonical work after
/// checking the caller can access the requested item. Movie DTOs may expose
/// sibling physical versions from different paths with the same provider ID.
pub async fn require_item_media_source_access(
    service: AccessService<'_>,
    user_id: Uuid,
    item_id: i64,
    media_source_id: Option<&str>,
) -> DbResult<emby_db::models::MediaItemRow> {
    // Discovery uses provider IDs, deletion uses the stream index and path.
    // The alias predicate in the database does not require selecting sources.
    let fields = MediaItemFields {
        provider_ids: true,
        media_streams: true,
        ..MediaItemFields::ACCESS
    };
    resolve_media_source(service, user_id, item_id, media_source_id, fields)
        .await
        .map(|(row, _)| row)
}

/// File delivery uses the version path (including STRM targets), size and
/// container. Only track selection needs the source and stream documents.
pub enum MediaSourceProjection {
    File,
    Tracks,
}

pub async fn require_media_source_with_permissions(
    service: AccessService<'_>,
    user_id: Uuid,
    item_id: i64,
    media_source_id: Option<&str>,
    projection: MediaSourceProjection,
) -> DbResult<(emby_db::models::MediaItemRow, MediaPermissions)> {
    let fields = match projection {
        MediaSourceProjection::File => MediaItemFields::ACCESS,
        MediaSourceProjection::Tracks => MediaItemFields {
            chapters: false,
            ..MediaItemFields::PLAYBACK
        },
    };
    resolve_media_source(service, user_id, item_id, media_source_id, fields).await
}

async fn resolve_media_source(
    service: AccessService<'_>,
    user_id: Uuid,
    item_id: i64,
    media_source_id: Option<&str>,
    fields: MediaItemFields,
) -> DbResult<(emby_db::models::MediaItemRow, MediaPermissions)> {
    let (item, permissions) = accessible_item_with_permissions(service, user_id, item_id, fields)
        .await?
        .ok_or_else(|| DbError::NotFound(format!("Item {item_id} not found")))?;
    let Some(media_source_id) = media_source_id.filter(|value| !value.trim().is_empty()) else {
        return Ok((item, permissions));
    };
    if media_source_id == format!("mediasource_{}", item.id) {
        return Ok((item, permissions));
    }
    let source_item = emby_db::repo::items::get_by_entity_media_source_id(
        service.db,
        item.entity_id,
        media_source_id,
        fields,
    )
    .await?
    .ok_or_else(|| DbError::ValidationError("Invalid media source ID".into()))?;
    if source_item.library_id != item.library_id {
        return Err(DbError::NotFound(format!(
            "Item {} not found",
            source_item.id
        )));
    }
    Ok((source_item, permissions))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn missing_policy_flag_uses_effective_user_policy_defaults() {
        // Permissive defaults remain enabled when omitted.
        assert!(policy_flag_enabled(&json!({}), "EnableMediaPlayback"));

        // Content downloading defaults to false for regular users unless explicitly enabled.
        assert!(!policy_flag_enabled(&json!({}), "EnableContentDownloading"));
        assert!(policy_flag_enabled(
            &json!({"EnableContentDownloading": true}),
            "EnableContentDownloading"
        ));
        assert!(!policy_flag_enabled(
            &json!({"EnableContentDownloading": false}),
            "EnableContentDownloading"
        ));

        // Restrictive Emby defaults (e.g. deletion, subtitle management) and
        // unknown capability flags must default to false when omitted.
        assert!(!policy_flag_enabled(&json!({}), "EnableContentDeletion"));
        assert!(policy_flag_enabled(
            &json!({"EnableContentDeletion": true}),
            "EnableContentDeletion"
        ));
        assert!(!policy_flag_enabled(&json!({}), "EnableSubtitleManagement"));
        assert!(!policy_flag_enabled(&json!({}), "UnknownFutureCapability"));
    }

    #[test]
    fn media_permissions_match_effective_policy_for_stored_overrides() {
        let policy = json!({
            "EnableLiveTvAccess": true,
            "UnknownFutureCapability": true,
        });
        let effective = crate::user_policy::effective_user_policy(&policy);
        let permissions =
            MediaPermissions(Some(Arc::new(ParsedUserPolicy::parse(&policy).unwrap())));
        for flag in [
            "EnableMediaPlayback",
            "EnableVideoPlaybackTranscoding",
            "EnableLiveTvAccess",
            "UnknownFutureCapability",
        ] {
            assert_eq!(
                permissions.allows(flag),
                effective
                    .get(flag)
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                "{flag}",
            );
        }
        assert!(MediaPermissions(None).allows("EnableContentDownloading"));
        // Malformed or explicit-null boolean flags must fail closed rather than silently defaulting.
        assert!(ParsedUserPolicy::parse(&json!({"EnableMediaPlayback": null})).is_err());
        assert!(
            ParsedUserPolicy::parse(&json!({"EnableVideoPlaybackTranscoding": "true"})).is_err()
        );
    }

    #[test]
    fn enabled_folder_policy_accepts_decimal_library_ids_and_rejects_malformed_entries() {
        let parsed = ParsedUserPolicy::parse(&json!({ "EnabledFolders": ["10", "42"] })).unwrap();
        assert_eq!(parsed.enabled_folders, vec![10, 42]);
        for bad in [
            json!("1"),
            json!("2"),
            json!("0"),
            json!("-5"),
            json!("0e2a5770-617b-4ba2-ae98-1f2462c14076"),
            json!("0E2A5770617B4BA2AE981F2462C14076"),
        ] {
            assert!(
                ParsedUserPolicy::parse(&json!({ "EnabledFolders": [bad, "25"] })).is_err(),
                "invalid EnabledFolders entry must fail closed"
            );
        }
    }

    #[test]
    fn parental_rating_policy_distinguishes_null_zero_and_negative_values() {
        let limit = |raw: Value| {
            ParsedUserPolicy::parse(&raw)
                .unwrap()
                .effective_parental_rating_limit()
        };
        assert_eq!(limit(json!({})), None);
        assert_eq!(limit(json!({ "MaxParentalRating": null })), None);
        assert_eq!(limit(json!({ "MaxParentalRating": 0 })), Some(0));
        assert_eq!(limit(json!({ "MaxParentalRating": -1 })), Some(-1));
        assert_eq!(
            limit(json!({
                "IsAdministrator": true,
                "MaxParentalRating": 0
            })),
            None
        );
    }

    #[test]
    fn can_view_item_fields_matches_sql_library_rating_and_tag_semantics() {
        let base = UserAccessContext {
            is_admin: false,
            can_download: true,
            can_delete: false,
            stream_limited: false,
            visible_library_ids: vec![10, 20],
            parental_rating_limit: Some(7), // PG-13
            tag_visibility_policy: Some(TagVisibilityPolicy {
                tags: vec![" NSFW ".into(), "儿童不宜".into()],
                inclusive: false,
            }),
            block_unrated: BlockedUnratedItems::NONE,
        };

        // Library check comes first.
        assert!(!base.can_view_item_fields(99, "Movie", Some("G"), &json!([])));
        assert!(base.can_view_item_fields(10, "Movie", None, &json!([])));
        assert!(base.can_view_item_fields(10, "Movie", Some("  "), &json!([])));
        assert!(base.can_view_item_fields(10, "Movie", Some("pg-13"), &json!(["Family"])));
        assert!(!base.can_view_item_fields(10, "Movie", Some("R"), &json!([])));
        assert!(!base.can_view_item_fields(10, "Movie", Some("TV-MA"), &json!([])));
        // Unrecognized non-numeric ratings map to 1000 in SQL and must be blocked.
        assert!(!base.can_view_item_fields(10, "Movie", Some("UNRECOGNIZED"), &json!([])));
        assert!(!base.can_view_item_fields(10, "Movie", Some("-5"), &json!([])));
        assert!(base.can_view_item_fields(10, "Movie", Some("7"), &json!([])));
        assert!(!base.can_view_item_fields(10, "Movie", Some("8"), &json!([])));

        // BlockUnratedItems blocks blank/unrated items of matching categories only.
        let unrated_movie = UserAccessContext {
            parental_rating_limit: None,
            tag_visibility_policy: None,
            block_unrated: BlockedUnratedItems::MOVIE,
            ..base.clone()
        };
        assert!(!unrated_movie.can_view_item_fields(10, "Movie", None, &json!([])));
        assert!(!unrated_movie.can_view_item_fields(10, "Movie", Some("   "), &json!([])));
        assert!(unrated_movie.can_view_item_fields(10, "Movie", Some("G"), &json!([])));
        assert!(unrated_movie.can_view_item_fields(10, "Episode", None, &json!([])));

        // Exclusive BlockedTags: trimmed & case-insensitive matching.
        assert!(!base.can_view_item_fields(10, "Movie", Some("G"), &json!(["  nsfw  "])));
        assert!(!base.can_view_item_fields(10, "Movie", Some("G"), &json!(["儿童不宜"])));
        assert!(base.can_view_item_fields(10, "Movie", Some("G"), &json!(["Sci-Fi"])));

        // Negative MaxParentalRating blocks even unrated items (matching SQL `$limit >= 0`).
        let negative_rating = UserAccessContext {
            parental_rating_limit: Some(-1),
            tag_visibility_policy: None,
            ..base.clone()
        };
        assert!(!negative_rating.can_view_item_fields(10, "Movie", None, &json!([])));
        assert!(!negative_rating.can_view_item_fields(10, "Movie", Some(""), &json!([])));

        // Inclusive tag mode (`IsTagBlockingModeInclusive: true`) requires at least one match.
        let inclusive = UserAccessContext {
            parental_rating_limit: None,
            tag_visibility_policy: Some(TagVisibilityPolicy {
                tags: vec!["Kids".into(), "动画".into()],
                inclusive: true,
            }),
            ..base
        };
        assert!(!inclusive.can_view_item_fields(10, "Movie", Some("R"), &json!([])));
        assert!(!inclusive.can_view_item_fields(10, "Movie", Some("R"), &json!(null)));
        assert!(!inclusive.can_view_item_fields(10, "Movie", Some("R"), &json!(["Drama"])));
        assert!(inclusive.can_view_item_fields(10, "Movie", Some("R"), &json!(["  kIdS "])));
        assert!(inclusive.can_view_item_fields(10, "Movie", Some("R"), &json!(["动画"])));

        // Empty BlockedTags stays valid and inactive; whitespace-only entries fail closed.
        assert!(
            ParsedUserPolicy::parse(&json!({
                "BlockedTags": [],
                "IsTagBlockingModeInclusive": true
            }))
            .unwrap()
            .effective_tag_visibility()
            .is_none()
        );
        assert!(
            ParsedUserPolicy::parse(&json!({
                "BlockedTags": ["   ", ""],
                "IsTagBlockingModeInclusive": true
            }))
            .is_err()
        );
        let extracted = ParsedUserPolicy::parse(&json!({
            "BlockedTags": ["  NSFW ", "兒童不宜", "Sci-Fi"],
            "IsTagBlockingModeInclusive": false
        }))
        .unwrap()
        .effective_tag_visibility()
        .unwrap();
        assert_eq!(extracted.tags, vec!["nsfw", "兒童不宜", "sci-fi"]);
        assert!(!extracted.inclusive);
    }

    #[tokio::test]
    async fn atomic_snapshot_prevents_combining_old_policy_with_new_visible_libraries() {
        let authorization = Arc::new(AuthorizationCache::new(Arc::default()));
        let user_id = Uuid::new_v4();
        let all_libraries = vec![(10_i64, false), (20_i64, false)];

        // Deterministic Barrier/oneshot interleaving matching N1:
        // T1: Request A reads old policy (lib 10 only, no blocked tags).
        // T2: Admin revokes user and updates policy to (lib 20 only, BlockedTags=["T"]).
        // T3: Request B publishes the new atomic snapshot (lib 20, BlockedTags=["T"]).
        // T4: Request A finishes building from its own old policy and attempts to publish.
        let old_policy = Arc::new(
            ParsedUserPolicy::parse(&json!({
                "IsAdministrator": false,
                "EnableAllFolders": false,
                "EnabledFolders": ["10"]
            }))
            .unwrap(),
        );
        let new_policy = Arc::new(
            ParsedUserPolicy::parse(&json!({
                "IsAdministrator": false,
                "EnableAllFolders": false,
                "EnabledFolders": ["20"],
                "BlockedTags": ["T"]
            }))
            .unwrap(),
        );

        let (req_a_loaded_tx, req_a_loaded_rx) = tokio::sync::oneshot::channel();
        let (req_b_published_tx, req_b_published_rx) = tokio::sync::oneshot::channel();

        let auth_a = Arc::clone(&authorization);
        let libs_a = all_libraries.clone();
        let old_policy_a = Arc::clone(&old_policy);
        let task_a = tokio::spawn(async move {
            let epochs_a = auth_a.snapshot_epochs();
            let _ = req_a_loaded_tx.send(());
            let _ = req_b_published_rx.await;
            build_and_cache_access_snapshot(&auth_a, user_id, Some(old_policy_a), &libs_a, epochs_a)
                .await
        });

        req_a_loaded_rx.await.unwrap();
        authorization.invalidate_user(user_id);
        let epochs_b = authorization.snapshot_epochs();
        let (snap_b, cached_b) = build_and_cache_access_snapshot(
            &authorization,
            user_id,
            Some(Arc::clone(&new_policy)),
            &all_libraries,
            epochs_b,
        )
        .await;
        assert!(cached_b);
        let _ = req_b_published_tx.send(());

        let (snap_a, cached_a) = task_a.await.unwrap();
        assert!(!cached_a);
        let (ctx_a, _) = UserAccessContext::from_snapshot(&snap_a);
        let (ctx_b, _) = UserAccessContext::from_snapshot(&snap_b);

        // Request A never sees library 20 combined with unrestricted tags.
        assert_eq!(ctx_a.visible_library_ids, vec![10]);
        assert!(ctx_a.tag_visibility_policy.is_none());
        // Request B sees library 20 with BlockedTags=["t"].
        assert_eq!(ctx_b.visible_library_ids, vec![20]);
        assert_eq!(ctx_b.policy_tags(), Some(&["t".to_string()][..]));
        // Cache retains Request B's consistent snapshot; Request A could not overwrite it.
        let cached = authorization.cached_access_snapshot(user_id).await.unwrap();
        let (ctx_cached, _) = UserAccessContext::from_snapshot(&cached);
        assert_eq!(ctx_cached.visible_library_ids, vec![20]);
        assert_eq!(ctx_cached.policy_tags(), Some(&["t".to_string()][..]));
    }

    #[tokio::test]
    async fn multi_invalidation_during_load_never_poisons_cache_or_returns_torn_snapshot() {
        let authorization = Arc::new(AuthorizationCache::new(Arc::default()));
        let user_id = Uuid::new_v4();

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();

        let auth_task = Arc::clone(&authorization);
        let loader_task = tokio::spawn(async move {
            load_access_snapshot_with(&auth_task, user_id, || async move {
                let _ = entered_tx.send(());
                let _ = release_rx.await;
                let parsed = Arc::new(ParsedUserPolicy::parse(&json!({
                    "EnableAllFolders": false,
                    "EnabledFolders": ["10"],
                    "BlockedTags": ["v1"]
                }))?);
                Ok((Some(parsed), vec![(10_i64, false)]))
            })
            .await
        });

        // Multiple auth + library invalidations fire while the single atomic load is in flight.
        entered_rx.await.unwrap();
        authorization.invalidate_user(user_id);
        authorization.invalidate_all_visible_library_ids().await;
        authorization.invalidate_user(user_id);
        let _ = release_tx.send(());

        let snapshot = loader_task.await.unwrap().unwrap();
        let (ctx, _) = UserAccessContext::from_snapshot(&snapshot);
        // The returned snapshot is internally consistent (policy + libs from one MVCC snapshot).
        assert_eq!(ctx.visible_library_ids, vec![10]);
        assert_eq!(ctx.policy_tags(), Some(&["v1".to_string()][..]));
        // Cache must NOT be poisoned by a load whose snapshot epochs changed mid-flight.
        assert!(
            authorization
                .cached_access_snapshot(user_id)
                .await
                .is_none()
        );
        assert!(authorization.cached_parsed_policy(user_id).await.is_none());

        // Also verify a newer load cached after multiple invalidations cannot be overwritten
        // by an older in-flight load completing afterwards.
        let (slow_entered_tx, slow_entered_rx) = tokio::sync::oneshot::channel();
        let (slow_release_tx, slow_release_rx) = tokio::sync::oneshot::channel();
        let auth_slow = Arc::clone(&authorization);
        let slow_task = tokio::spawn(async move {
            load_access_snapshot_with(&auth_slow, user_id, || async move {
                let _ = slow_entered_tx.send(());
                let _ = slow_release_rx.await;
                let parsed = Arc::new(ParsedUserPolicy::parse(&json!({
                    "EnableAllFolders": false,
                    "EnabledFolders": ["10"],
                    "BlockedTags": ["stale"]
                }))?);
                Ok((Some(parsed), vec![(10_i64, false)]))
            })
            .await
        });

        slow_entered_rx.await.unwrap();
        authorization.invalidate_user(user_id);
        authorization.invalidate_all_visible_library_ids().await;

        let fresh = load_access_snapshot_with(&authorization, user_id, || async {
            let parsed = Arc::new(ParsedUserPolicy::parse(&json!({
                "EnableAllFolders": false,
                "EnabledFolders": ["20"],
                "BlockedTags": ["fresh"]
            }))?);
            Ok((Some(parsed), vec![(20_i64, false)]))
        })
        .await
        .unwrap();
        let (fresh_ctx, _) = UserAccessContext::from_snapshot(&fresh);
        assert_eq!(fresh_ctx.visible_library_ids, vec![20]);
        assert_eq!(fresh_ctx.policy_tags(), Some(&["fresh".to_string()][..]));

        let _ = slow_release_tx.send(());
        let _ = slow_task.await.unwrap().unwrap();

        let cached = authorization.cached_access_snapshot(user_id).await.unwrap();
        let (cached_ctx, _) = UserAccessContext::from_snapshot(&cached);
        assert_eq!(cached_ctx.visible_library_ids, vec![20]);
        assert_eq!(cached_ctx.policy_tags(), Some(&["fresh".to_string()][..]));
    }

    #[test]
    fn user_access_context_derives_can_delete_from_content_deletion_policy() {
        let unbound = UserAccessSnapshot {
            policy: None,
            visible_library_ids: vec![10].into(),
        };
        let (unbound_ctx, _) = UserAccessContext::from_snapshot(&unbound);
        assert!(!unbound_ctx.can_delete);
        assert!(unbound_ctx.can_download);

        for (policy_json, expected_delete) in [
            (json!({}), false),
            (json!({"IsAdministrator": true}), false),
            (
                json!({"IsAdministrator": true, "EnableContentDeletion": true}),
                true,
            ),
            (
                json!({"IsAdministrator": false, "EnableContentDeletion": true}),
                true,
            ),
            (
                json!({"IsAdministrator": false, "EnableContentDeletion": false}),
                false,
            ),
        ] {
            let parsed = Arc::new(ParsedUserPolicy::parse(&policy_json).unwrap());
            let snapshot = UserAccessSnapshot {
                policy: Some(parsed),
                visible_library_ids: vec![10].into(),
            };
            let (ctx, _) = UserAccessContext::from_snapshot(&snapshot);
            assert_eq!(ctx.can_delete, expected_delete, "{policy_json}");
        }
    }
}
