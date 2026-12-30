//! Dynamic Emby catalog reads. Build a single normalized plan for rows, IDs,
//! and virtual-library membership so filters and representative selection agree.
mod counts;
pub use counts::count_rule_libraries;
mod filters;
mod mixed;
pub use mixed::{MixedPage, query_mixed_items};
mod pagination;

use crate::error::DbResult;
use sea_orm::DatabaseConnection;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    PagedResult,
    sort::{SortDirection, SortKey, SortSpec, SqlSortTerm},
};
use crate::{models::MediaItemRow, orm::orm_db};

#[cfg(test)]
pub(super) use filters::{
    escaped_substring_pattern, hdr_stream_predicate_sql, item_query_can_include_series,
    item_query_is_catalog_only, virtual_rule_has_predicates,
};
pub(super) use filters::{has_extra_filters, hierarchy_scope, library_scope, visibility};
pub(super) use pagination::ranked_episodes;
#[cfg(test)]
pub(super) use pagination::{can_use_entity_primary_version_fast_path, virtual_pool_order_sql};

// Real Emby accepts five-digit Items pages (verified through 12,000 rows).
// Keep a high finite ceiling so one authenticated request cannot force an
// effectively unbounded allocation while normal Emby clients retain their
// requested page size.
pub(super) const MAX_ITEM_QUERY_LIMIT: i64 = 100_000;

pub(super) fn effective_item_query_limit(query: &ItemQuery) -> Option<i64> {
    query
        .limit
        .map(|limit| limit.clamp(0, MAX_ITEM_QUERY_LIMIT))
}

/// Virtual smart library rules, deterministic random sampling, pinning, and
/// per-user taste scoring overlaid on standard `ItemQuery` ACL/client filters.
#[derive(Debug, Default, Clone)]
pub struct VirtualLibraryQuery {
    pub rule_min_community_rating: Option<f32>,
    pub rule_max_community_rating: Option<f32>,
    pub min_production_year: Option<i32>,
    pub max_production_year: Option<i32>,
    pub min_runtime_ticks: Option<i64>,
    pub max_runtime_ticks: Option<i64>,
    pub required_genres_any: Option<Vec<String>>,
    pub exclude_genres: Option<Vec<String>>,
    pub required_studios_any: Option<Vec<String>>,
    pub people: Vec<String>,
    pub external_ids: Vec<String>,
    pub required_tags_all: Option<Vec<String>>,
    pub exclude_tags: Option<Vec<String>>,
    pub production_locations: Option<Vec<String>>,
    pub added_after: Option<chrono::DateTime<chrono::Utc>>,
    pub min_video_width: Option<i32>,
    pub hdr_mode: Option<String>,
    pub rule_is_played: Option<bool>,
    pub rule_is_favorite: Option<bool>,
    pub pinned_item_ids: Vec<i64>,
    pub deterministic_random_seed: Option<String>,
    pub max_pool_items: Option<i64>,
    pub taste_profile: Option<super::taste::UserTasteProfile>,
    pub has_explicit_client_sort: bool,
}

/// Query parameters for filtering and sorting media items.
#[derive(Debug, Default, Clone)]
pub struct ItemQuery {
    /// A direct ItemsService state flag was supplied for a capability Linlang
    /// does not persist.  Emby evaluates these nullable state fields rather
    /// than inferring them from an item's DTO type, so any comparison must
    /// return no rows instead of silently ignoring the query parameter.
    pub force_empty: bool,
    pub library_id: Option<i64>,
    /// Restrict results to a user-visible set of media libraries. `Some([])`
    /// deliberately means no results rather than no restriction.
    pub library_ids: Option<Vec<i64>>,
    pub parent_id: Option<i64>,
    pub collection_id: Option<i64>,
    pub series_id: Option<i64>,
    pub season_id: Option<i64>,
    pub parent_index_number: Option<i32>,
    pub item_type: Option<String>,
    /// 多类型过滤（优先于 item_type）
    pub item_types: Option<Vec<String>>,
    /// 排除的类型
    pub exclude_item_types: Option<Vec<String>>,
    pub name_contains: Option<String>,
    pub name_starts_with: Option<String>,
    pub name_starts_with_or_greater: Option<String>,
    pub name_less_than: Option<String>,
    /// 启用中文拼音全拼、首字母及简繁混搜（查询 `search_text` GIN 索引）
    pub enable_chinese_search: bool,
    /// 启用中文拼音排序及 A–Z 首字母前缀筛选（使用 `pinyin_sort_name`）
    pub enable_pinyin_sort: bool,
    pub production_year: Option<i32>,
    /// Emby's `Years` query accepts a comma-separated OR list. Keep this
    /// distinct from the single-year internal queries used by recommendations.
    pub production_years: Option<Vec<i32>>,
    pub min_community_rating: Option<f32>,
    pub official_ratings: Option<Vec<String>>,
    /// Parsed `AnyProviderIdEquals` values. Each pair is an OR alternative;
    /// a malformed request is represented by `Some(vec![])` and matches no
    /// media item, as Emby does.
    pub any_provider_id_equals: Option<Vec<(String, String)>>,
    /// Provider-key presence requirements from `HasTmdbId`, `HasTvdbId`, and
    /// `HasImdbId`. Requirements combine with AND semantics.
    pub provider_id_presence: Vec<(String, bool)>,
    pub has_overview: Option<bool>,
    pub issue_filter: Option<crate::repo::scrape_tracking::MetadataIssue>,
    pub has_official_rating: Option<bool>,
    /// `HasParentalRating` considers an episode or season's inherited series
    /// rating when its direct OfficialRating is absent.
    pub has_parental_rating: Option<bool>,
    /// `IsSpecialSeason` is an index-presence filter: Emby matches index zero
    /// and excludes items without an IndexNumber from both true and false.
    pub is_special_season: Option<bool>,
    /// `IsUnaired` only considers items with a PremiereDate. A missing date is
    /// excluded from both true and false results.
    pub is_unaired: Option<bool>,
    /// User-policy limit applied to browse queries. `None` means unrestricted;
    /// Emby treats a negative value as denying every list item.
    pub parental_rating_limit: Option<i32>,
    pub is_folder: Option<bool>,
    /// Emby's `IsHD` query is a width-based video filter. Items without a
    /// probed width are excluded from both true and false values.
    pub is_hd: Option<bool>,
    pub is_4k: Option<bool>,
    pub video_codecs: Option<Vec<String>>,
    pub audio_codecs: Option<Vec<String>>,
    pub subtitle_codecs: Option<Vec<String>>,
    pub containers: Option<Vec<String>>,
    /// `LockData` lives in the persisted Emby-compatible metadata JSON; an
    /// absent value has the same behavior as an explicit false.
    pub is_locked: Option<bool>,
    /// Restrict video items by whether their persisted media probe contains a
    /// subtitle stream. This mirrors the ItemsService `HasSubtitles` query
    /// parameter without requiring media files to be reopened during browse.
    pub has_subtitles: Option<bool>,
    pub is_played: Option<bool>,
    pub is_favorite: Option<bool>,
    pub is_resumable: Option<bool>,
    pub user_id: Option<Uuid>,
    pub person_ids: Option<Vec<String>>,
    pub person_names: Option<Vec<String>>,
    pub person_types: Option<Vec<String>>,
    pub genres: Option<Vec<String>>,
    pub studios: Option<Vec<String>>,
    /// Explicit API tag filters. Emby compares tags without regard to case.
    pub tags: Option<Vec<String>>,
    pub exclude_tags: Option<Vec<String>>,
    /// User-policy tag visibility. An exclusive policy hides matching tags;
    /// an inclusive policy only permits matching tags.
    pub policy_blocked_tags: Option<Vec<String>>,
    pub policy_tag_blocking_mode_inclusive: bool,
    /// User-policy unrated item categories blocked when an item has no effective rating.
    pub policy_block_unrated: crate::repo::BlockedUnratedItems,
    /// Restrict items to those premiering on or after this instant.
    pub min_premiere_date: Option<chrono::DateTime<chrono::Utc>>,
    /// Restrict items to those premiering on or before this instant.
    pub max_premiere_date: Option<chrono::DateTime<chrono::Utc>>,
    pub ids: Option<Vec<i64>>,
    /// Emby Items uses the first occurrence of each requested ID as its
    /// position. Internal lookups can still use IDs purely as a filter.
    pub order_by_ids: bool,
    /// Explicit item IDs to omit after every other media scope has been
    /// applied. `None` and `Some(vec![])` both mean no exclusions.
    pub exclude_ids: Option<Vec<i64>>,
    /// Collapse physical playback versions into one client-visible row. Movies
    /// and episodes group by their canonical metadata entity.
    pub collapse_media_versions: bool,
    pub sort_by: Option<String>,
    pub sort_order: Option<String>,
    pub start_index: i64,
    pub limit: Option<i64>,
    /// Avoid the separate aggregate query when the API caller does not need
    /// `TotalRecordCount`. This is significant for broad 500k-item browses.
    pub skip_total_count: bool,
    /// Optional payload columns, independent of filter and sort expressions.
    pub fields: super::MediaItemFields,
    /// Dynamic virtual smart library rule filters, pinning, deterministic
    /// random pool sampling, and per-user taste ranking.
    pub virtual_rule: Option<VirtualLibraryQuery>,
    /// Smart BoxSets publish one member per content, even across source libraries.
    pub group_virtual_pool_by_content: bool,
}

impl ItemQuery {
    fn normalize_types(&mut self) {
        for t in self
            .item_type
            .iter_mut()
            .chain(self.item_types.iter_mut().flatten())
            .chain(self.exclude_item_types.iter_mut().flatten())
        {
            *t = canonical_item_type(t);
        }
    }

    /// Match the same include/exclude type restrictions as the SQL predicate.
    pub fn can_include_type(&self, kind: &str) -> bool {
        let types = self
            .item_types
            .as_deref()
            .unwrap_or(self.item_type.as_slice());
        (types.is_empty() || types.iter().any(|t| t == kind))
            && !self.exclude_item_types.iter().flatten().any(|t| t == kind)
    }

    // tv_direction permits a Season parent only for an Episode. Other types
    // use the catalog view's fallback directly, without joining all seasons.
    pub(super) fn parent_index_column(&self) -> &'static str {
        if self.can_include_type("Episode") {
            "parent_index_number"
        } else {
            "observed_season_number"
        }
    }

    fn ordered_ids(&self) -> Option<&[i64]> {
        self.ids
            .as_deref()
            .filter(|ids| self.order_by_ids && ids.len() > 1)
    }
}

/// Canonicalize an Emby item type name case-insensitively so SQL literal
/// predicates (`'Movie'`, `'Series'`) keep hitting partial indexes even when
/// clients pass lowercase values like `IncludeItemTypes=movie`.
pub fn canonical_item_type(raw: &str) -> String {
    let trimmed = raw.trim();
    match trimmed.to_ascii_lowercase().as_str() {
        "movie" => "Movie".into(),
        "series" => "Series".into(),
        "season" => "Season".into(),
        "episode" => "Episode".into(),
        "video" => "Video".into(),
        "trailer" => "Trailer".into(),
        "boxset" => "BoxSet".into(),
        "playlist" => "Playlist".into(),
        "person" => "Person".into(),
        "musicalbum" => "MusicAlbum".into(),
        "musicartist" => "MusicArtist".into(),
        "audio" => "Audio".into(),
        "folder" => "Folder".into(),
        "collectionfolder" => "CollectionFolder".into(),
        _ => trimmed.to_string(),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Projection {
    Rows,
    Mixed,
    Targets,
    VersionIds,
    CoverArtwork,
}

enum ItemQueryExecution {
    VersionIds(Vec<i64>),
    CoverArtwork(Vec<(i64, bool)>),
    Rows(PagedResult<MediaItemRow>),
    Targets(Vec<(i64, i64)>),
}

pub async fn query_items(pool: &PgPool, q: &ItemQuery) -> DbResult<PagedResult<MediaItemRow>> {
    match execute_item_query(&orm_db(pool), q, Projection::Rows).await? {
        ItemQueryExecution::Rows(result) => Ok(result),
        _ => unreachable!("full query returns rows"),
    }
}

/// Evaluate `ItemQuery` (including any virtual library rules, deterministic
/// sampling, pinning, and `max_pool_items` cap) returning only matching
/// `(entity_id, selected_version_id)` pairs without projecting wide JSONB columns.
/// Unranked scopes return unordered membership with the primary version ID.
pub async fn query_matching_targets(pool: &PgPool, q: &ItemQuery) -> DbResult<Vec<(i64, i64)>> {
    if q.force_empty {
        return Ok(Vec::new());
    }
    match execute_item_query(&orm_db(pool), q, Projection::Targets).await? {
        ItemQueryExecution::Targets(targets) => Ok(targets),
        _ => unreachable!("targets query returns id pairs"),
    }
}

/// Ordered library cover pool. Fetch no media DTO or image tag collections.
pub async fn query_cover_artwork(pool: &PgPool, q: &ItemQuery) -> DbResult<Vec<(i64, bool)>> {
    if q.force_empty || effective_item_query_limit(q) == Some(0) {
        return Ok(Vec::new());
    }
    match execute_item_query(&orm_db(pool), q, Projection::CoverArtwork).await? {
        ItemQueryExecution::CoverArtwork(rows) => Ok(rows),
        _ => unreachable!("artwork query returns entity IDs and artwork presence"),
    }
}

/// Same representative selection and final ordering as query_items.
pub async fn query_ordered_version_ids(pool: &PgPool, q: &ItemQuery) -> DbResult<Vec<i64>> {
    if q.force_empty || effective_item_query_limit(q) == Some(0) {
        return Ok(Vec::new());
    }
    match execute_item_query(&orm_db(pool), q, Projection::VersionIds).await? {
        ItemQueryExecution::VersionIds(ids) => Ok(ids),
        _ => unreachable!("version ID query returns IDs"),
    }
}

struct QueryPlan<'a> {
    q: &'a ItemQuery,
    projection: Projection,
    sort: SortSpec,
    terms: Vec<SqlSortTerm>,
    sort_user: Option<Uuid>,
    collapse: bool,
    entity: bool,
    window: bool,
    start: i64,
    limit: Option<i64>,
}

impl<'a> QueryPlan<'a> {
    fn new(q: &'a ItemQuery, projection: Projection) -> Self {
        let hierarchy = q
            .item_type
            .iter()
            .chain(q.item_types.iter().flatten())
            .any(|t| matches!(t.as_str(), "Series" | "Season"));
        let collapse = q.collapse_media_versions
            || hierarchy
            || q.collection_id.is_some()
            || q.virtual_rule.is_some();
        let mut sort = SortSpec::parse(q.sort_by.as_deref(), q.sort_order.as_deref());
        if projection == Projection::Mixed {
            sort = sort.with_name_tiebreaker();
            // A fixed predicate already makes the key equal for both sources.
            sort.clauses.retain(|clause| match clause.key {
                SortKey::IsPlayed => q.is_played.is_none(),
                SortKey::IsFavoriteOrLiked => q.is_favorite.is_none(),
                _ => true,
            });
        }
        if !filters::item_query_can_include_tv_folder(q)
            || q.ids.as_deref().is_some_and(|ids| ids.len() <= 1)
        {
            for clause in &mut sort.clauses {
                if clause.key == SortKey::DateLastContentAdded {
                    clause.key = SortKey::DateCreated;
                }
            }
        }
        let entity =
            pagination::can_use_entity_primary_version_fast_path(q, q.collapse_media_versions);
        // Folder-aware played order uses the same existence checks as
        // filtering. It needs no join to the folder's own progress row.
        let sort_user = q.user_id.filter(|_| {
            !entity
                && sort.clauses.iter().any(|clause| {
                    clause.key.needs_user_data()
                        && !(clause.key == SortKey::IsPlayed
                            && filters::item_query_can_include_tv_folder(q))
                })
        });
        let terms = if q.ordered_ids().is_some() && q.virtual_rule.is_none() {
            vec![SqlSortTerm::not_null_column(
                "requested.pos",
                SortDirection::Ascending,
            )]
        } else if q.collection_id.is_some()
            && q.sort_by.as_deref().is_none_or(|v| v.trim().is_empty())
        {
            vec![
                SqlSortTerm::column("member.sort_order", SortDirection::Ascending),
                SqlSortTerm::column("member.added_at", SortDirection::Ascending),
            ]
        } else {
            sort.sql_terms(sort_user.is_some(), q)
        };
        // Target resolution covers the entire matching pool, including its cap.
        let (start, limit) = if projection == Projection::Targets {
            (0, None)
        } else {
            (q.start_index.max(0), effective_item_query_limit(q))
        };
        let window =
            projection == Projection::Rows && counts::should_use_window_total_count(q, limit);
        Self {
            q,
            projection,
            sort,
            terms,
            sort_user,
            collapse,
            entity,
            window,
            start,
            limit,
        }
    }

    fn version_group(&self) -> &'static str {
        if self.q.group_virtual_pool_by_content && self.q.virtual_rule.is_some() {
            return "media_items.content_id";
        }
        version_group_sql(
            self.q.collection_id.is_some(),
            self.q.collapse_media_versions,
            self.q.virtual_rule.is_some(),
        )
    }
}

fn version_group_sql(
    has_collection_id: bool,
    collapse_media_versions: bool,
    has_virtual_rule: bool,
) -> &'static str {
    if has_collection_id {
        "member.content_id"
    } else if collapse_media_versions || has_virtual_rule {
        "CASE WHEN media_items.type IN ('Movie', 'Episode') THEN -media_items.id WHEN media_items.type IN ('Series', 'Season') AND version.is_synthetic THEN -media_items.id ELSE version.id END"
    } else {
        "CASE WHEN media_items.type IN ('Series', 'Season') AND version.is_synthetic THEN -media_items.id ELSE version.id END"
    }
}

async fn execute_item_query(
    db: &DatabaseConnection,
    q: &ItemQuery,
    projection: Projection,
) -> DbResult<ItemQueryExecution> {
    let mut normalized = q.clone();
    normalized.normalize_types();
    let plan = QueryPlan::new(&normalized, projection);
    if projection != Projection::Rows {
        return pagination::fetch_identifiers(db, &plan).await;
    }
    let (items, window_total) = if q.force_empty || plan.limit == Some(0) {
        (Vec::new(), None)
    } else {
        pagination::fetch_page(db, &plan).await?
    };
    let total_count = counts::total_count(db, &plan, items.len(), window_total).await?;
    Ok(ItemQueryExecution::Rows(PagedResult { items, total_count }))
}
