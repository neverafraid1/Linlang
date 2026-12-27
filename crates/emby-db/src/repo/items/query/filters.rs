//! Shared catalog, policy, user-state and virtual-library predicates.
use sea_orm::{
    Condition, ExprTrait, JoinType,
    sea_query::{
        Alias, Expr, Func, Query, SelectStatement, UnionType, extension::postgres::PgFunc,
    },
};
use std::collections::HashSet;
use uuid::Uuid;

use super::{ItemQuery, QueryPlan, VirtualLibraryQuery};
use crate::{
    entities::{
        media_entities::{Column as EntityCol, Entity as MediaEntities},
        media_entity_provider_ids::Entity as ProviderIds,
        media_versions::Entity as MediaVersions,
        person_credits::Entity as PersonCredits,
        user_item_data::Entity as UserItemData,
    },
    orm::{alias_col_eq_any, col_in_scope},
    repo::{
        SearchPattern, can_use_bigram_index, can_use_catalog_search_index,
        items::inherited_official_rating_sql,
        search_patterns,
        visibility::{VisibilityPolicy, seaorm_visibility_condition},
    },
};

pub(in crate::repo::items) fn escaped_substring_pattern(value: &str) -> String {
    crate::repo::escape_like_substring(&value.to_lowercase())
}

const EFFECTIVE_RUNTIME_TICKS_SQL: &str = r#"COALESCE(
    version.media_source_run_time_ticks,
    version.run_time_ticks,
    CASE
        WHEN media_items.type = 'Series' THEN (
            SELECT AVG(epv.run_time_ticks)::BIGINT
            FROM media_entities ep
            JOIN media_versions epv ON epv.entity_id = ep.id
            WHERE ep.type = 'Episode'
              AND ep.series_id = version.id
              AND epv.run_time_ticks IS NOT NULL
              AND epv.run_time_ticks > 0
        )
        ELSE NULL
    END
)"#;

fn normalize_lower_values(values: Option<&[String]>) -> Vec<String> {
    values
        .map(|items| {
            items
                .iter()
                .map(|value| value.trim().to_lowercase())
                .filter(|value| !value.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn has_non_empty_strings(values: Option<&[String]>) -> bool {
    values.is_some_and(|items| items.iter().any(|value| !value.trim().is_empty()))
}

pub(in crate::repo::items) fn hdr_stream_predicate_sql(
    streams_col: &str,
    hdr_mode: &str,
) -> Option<String> {
    let mode_cond = match hdr_mode.trim().to_ascii_lowercase().as_str() {
        "hdr" => {
            "(LOWER(COALESCE(st.value->>'VideoRange', '')) = 'hdr' \
              OR LOWER(COALESCE(st.value->>'VideoRangeType', '')) LIKE '%hdr%' \
              OR LOWER(COALESCE(st.value->>'VideoRangeType', '')) LIKE '%dovi%' \
              OR LOWER(COALESCE(st.value->>'VideoRangeType', '')) LIKE '%dolby%' \
              OR LOWER(COALESCE(st.value->>'VideoRangeType', '')) LIKE '%hlg%' \
              OR LOWER(COALESCE(st.value->>'ExtendedVideoType', '')) = 'dolbyvision')"
        }
        "dolby_vision" => {
            "(LOWER(COALESCE(st.value->>'VideoRangeType', '')) LIKE '%dovi%' \
              OR LOWER(COALESCE(st.value->>'VideoRangeType', '')) LIKE '%dolby%' \
              OR LOWER(COALESCE(st.value->>'ExtendedVideoType', '')) = 'dolbyvision')"
        }
        "hdr10" => "(LOWER(COALESCE(st.value->>'VideoRangeType', '')) LIKE 'hdr10%')",
        _ => return None,
    };
    Some(format!(
        "EXISTS (SELECT 1 FROM jsonb_array_elements(\
            CASE WHEN jsonb_typeof({streams_col}) = 'array' \
                 THEN {streams_col} ELSE '[]'::jsonb END\
         ) AS st(value) \
         WHERE LOWER(COALESCE(st.value->>'Type', st.value->>'StreamType', '')) = 'video' \
           AND {mode_cond})"
    ))
}

#[derive(Debug, Default, PartialEq, Eq)]
struct ParsedExternalIds {
    pub providers: Vec<String>,
    pub ext_ids: Vec<String>,
    pub imdb_ids: Vec<String>,
    pub tmdb_ids: Vec<String>,
    pub tvdb_ids: Vec<String>,
}

impl ParsedExternalIds {
    fn is_empty(&self) -> bool {
        self.providers.is_empty()
    }
}

fn parse_single_external_id_pair(raw: &str) -> Option<(&'static str, String)> {
    if let Some(canonical) = emby_core::virtual_library::normalize_external_id_token(raw) {
        if let Some(id) = canonical.strip_prefix("imdb:") {
            return Some(("imdb", id.to_owned()));
        }
        if let Some(id) = canonical.strip_prefix("tmdb:") {
            return Some(("tmdb", id.to_owned()));
        }
        if let Some(id) = canonical.strip_prefix("tvdb:") {
            return Some(("tvdb", id.to_owned()));
        }
    }
    let (prefix, rest) = raw.trim().split_once(':')?;
    let id = rest.trim().to_ascii_lowercase();
    if id.is_empty() {
        return None;
    }
    match prefix.trim().to_ascii_lowercase().as_str() {
        "imdb" => Some(("imdb", id)),
        "tmdb" => Some(("tmdb", id)),
        "tvdb" => Some(("tvdb", id)),
        _ => None,
    }
}

fn parse_virtual_external_ids(values: &[String]) -> ParsedExternalIds {
    let mut seen = HashSet::new();
    let mut out = ParsedExternalIds::default();
    for raw in values {
        for token in raw.split([',', ';', '\n', '\r', '\t', ' ']) {
            let Some((provider, id)) = parse_single_external_id_pair(token) else {
                continue;
            };
            if !seen.insert((provider, id.clone())) {
                continue;
            }
            out.providers.push(provider.to_owned());
            out.ext_ids.push(id.clone());
            match provider {
                "imdb" => out.imdb_ids.push(id),
                "tmdb" => out.tmdb_ids.push(id),
                "tvdb" => out.tvdb_ids.push(id),
                _ => {}
            }
        }
    }
    out
}

pub(in crate::repo::items) fn virtual_rule_has_predicates(
    vr: &VirtualLibraryQuery,
    has_user_id: bool,
) -> bool {
    vr.rule_min_community_rating.is_some_and(|v| v.is_finite())
        || vr.rule_max_community_rating.is_some_and(|v| v.is_finite())
        || vr.min_production_year.is_some()
        || vr.max_production_year.is_some()
        || vr.min_runtime_ticks.is_some()
        || vr.max_runtime_ticks.is_some()
        || has_non_empty_strings(vr.required_genres_any.as_deref())
        || has_non_empty_strings(vr.exclude_genres.as_deref())
        || has_non_empty_strings(vr.required_studios_any.as_deref())
        || has_non_empty_strings(Some(&vr.people))
        || !parse_virtual_external_ids(&vr.external_ids).is_empty()
        || has_non_empty_strings(vr.required_tags_all.as_deref())
        || has_non_empty_strings(vr.exclude_tags.as_deref())
        || has_non_empty_strings(vr.production_locations.as_deref())
        || vr.added_after.is_some()
        || vr.min_video_width.is_some()
        || vr
            .hdr_mode
            .as_deref()
            .and_then(|mode| hdr_stream_predicate_sql("version.media_streams", mode))
            .is_some()
        || (has_user_id && (vr.rule_is_played.is_some() || vr.rule_is_favorite.is_some()))
}

fn expand_container_aliases(containers: &[String]) -> Vec<String> {
    let mut expanded = Vec::with_capacity(containers.len() * 2);
    let mut push_unique = |token: &str| {
        if !token.is_empty() && !expanded.iter().any(|existing| existing == token) {
            expanded.push(token.to_string());
        }
    };
    for raw in containers {
        for part in raw.split(',') {
            let token = part.trim().to_ascii_lowercase();
            if token.is_empty() {
                continue;
            }
            push_unique(&token);
            match token.as_str() {
                "mkv" => push_unique("matroska"),
                "matroska" => push_unique("mkv"),
                "mp4" => {
                    push_unique("m4v");
                    push_unique("mov");
                }
                "m4v" => push_unique("mp4"),
                "ts" | "m2ts" => push_unique("mpegts"),
                "mpegts" => push_unique("ts"),
                "ogv" => push_unique("ogg"),
                _ => {}
            }
        }
    }
    expanded
}

fn sort_key_bound_value(raw: &str, enable_pinyin_sort: bool) -> String {
    if enable_pinyin_sort {
        let key = emby_core::chinese::pinyin_sort_key(raw, None);
        if key.is_empty() {
            raw.to_lowercase()
        } else {
            key
        }
    } else {
        raw.to_lowercase()
    }
}

pub(in crate::repo::items) fn item_query_can_include_series(query: &ItemQuery) -> bool {
    if let Some(item_types) = query.item_types.as_deref() {
        return item_types.iter().any(|item_type| item_type == "Series");
    }
    query
        .item_type
        .as_deref()
        .is_none_or(|item_type| item_type == "Series")
}

pub(super) fn item_query_can_include_tv_folder(query: &ItemQuery) -> bool {
    if let Some(item_types) = query.item_types.as_deref() {
        return item_types
            .iter()
            .any(|item_type| matches!(item_type.as_str(), "Series" | "Season"));
    }
    if let Some(item_type) = query.item_type.as_deref() {
        return matches!(item_type, "Series" | "Season");
    }
    if let Some(excluded) = query.exclude_item_types.as_deref()
        && excluded.iter().any(|item_type| item_type == "Series")
        && excluded.iter().any(|item_type| item_type == "Season")
    {
        return false;
    }
    true
}
/// Returns true when the query strictly targets top-level catalog items
/// (`Movie` and/or `Series`), enabling PostgreSQL's partial catalog indexes
/// that exclude 140k+ Season/Episode rows.
pub(in crate::repo::items) fn item_query_is_catalog_only(q: &ItemQuery) -> bool {
    let is_catalog_type = |t: &str| matches!(t, "Movie" | "Series");
    if let Some(types) = q.item_types.as_deref() {
        !types.is_empty() && types.iter().all(|t| is_catalog_type(t))
    } else if let Some(item_type) = q.item_type.as_deref() {
        is_catalog_type(item_type)
    } else {
        false
    }
}

pub(in crate::repo::items) fn has_extra_filters(q: &ItemQuery) -> bool {
    q.parent_id.is_some()
        || q.collection_id.is_some()
        || q.name_contains.is_some()
        || q.name_starts_with.is_some()
        || q.name_starts_with_or_greater.is_some()
        || q.name_less_than.is_some()
        || q.production_year.is_some()
        || q.production_years.is_some()
        || q.min_community_rating.is_some()
        || q.official_ratings.is_some()
        || q.any_provider_id_equals.is_some()
        || !q.provider_id_presence.is_empty()
        || q.has_overview.is_some()
        || q.issue_filter.is_some()
        || q.has_official_rating.is_some()
        || q.has_parental_rating.is_some()
        || q.is_special_season.is_some()
        || q.is_unaired.is_some()
        || q.is_hd.is_some()
        || q.is_4k.is_some()
        || q.video_codecs.is_some()
        || q.audio_codecs.is_some()
        || q.subtitle_codecs.is_some()
        || q.containers.is_some()
        || q.is_locked.is_some()
        || q.has_subtitles.is_some()
        || q.is_played.is_some()
        || q.is_favorite.is_some()
        || q.is_resumable.is_some()
        || q.person_ids.is_some()
        || q.person_names.is_some()
        || q.person_types.is_some()
        || q.genres.is_some()
        || q.studios.is_some()
        || q.tags.is_some()
        || q.exclude_tags.is_some()
        || q.min_premiere_date.is_some()
        || q.max_premiere_date.is_some()
        || q.ids.is_some()
        || q.exclude_ids.is_some()
        || q.virtual_rule.is_some()
}

pub(in crate::repo::items) fn visibility(q: &ItemQuery) -> VisibilityPolicy<'_> {
    VisibilityPolicy {
        parental_rating_limit: q.parental_rating_limit,
        blocked_tags: q.policy_blocked_tags.as_deref(),
        tag_blocking_mode_inclusive: q.policy_tag_blocking_mode_inclusive,
    }
}

fn item(column: EntityCol) -> Expr {
    Expr::col(("media_items", column))
}

pub(in crate::repo::items) fn library_scope(alias: &'static str, q: &ItemQuery) -> Condition {
    let ids = match (q.library_id.as_ref(), q.library_ids.as_deref()) {
        (Some(id), Some(visible)) if !visible.contains(id) => &[][..],
        (Some(id), _) => std::slice::from_ref(id),
        (None, Some(visible)) => visible,
        (None, None) => return Condition::all(),
    };
    // col_in_scope qualifies the LHS with the base table. These scopes all
    // use aliases, including person_credits and the external-ID fallback.
    let mut predicate = col_in_scope(EntityCol::LibraryId, ids.iter().copied());
    if let Expr::Binary(lhs, _, _) = &mut predicate {
        **lhs = Expr::col((alias, EntityCol::LibraryId));
    }
    Condition::all().add(predicate)
}

pub(in crate::repo::items) fn hierarchy_scope(q: &ItemQuery) -> Condition {
    Condition::all()
        .add_option(q.season_id.map(|id| {
            item(EntityCol::SeasonId)
                .eq(id)
                .or(item(EntityCol::ParentId).eq(id))
        }))
        .add_option(q.series_id.map(|id| item(EntityCol::SeriesId).eq(id)))
        .add_option(
            q.parent_index_number
                .map(|n| item(EntityCol::ParentIndexNumber).eq(n)),
        )
}

fn scope_condition(plan: &QueryPlan<'_>) -> Condition {
    let q = plan.q;
    let mut cond = library_scope("media_items", q)
        .add_option(
            q.collection_id
                .map(|id| Expr::col(("member", "collection_id")).eq(id)),
        )
        .add_option(q.parent_id.map(|id| item(EntityCol::ParentId).eq(id)))
        .add(hierarchy_scope(q));
    if let Some(ids) = q.ids.as_ref().filter(|v| !v.is_empty()) {
        cond = cond.add(Expr::col(("version", "id")).eq(PgFunc::any(ids.clone())));
    }
    if let Some(ids) = q.exclude_ids.as_ref().filter(|v| !v.is_empty()) {
        let excluded = if plan.collapse {
            let siblings = Query::select()
                .column(("ex", "entity_id"))
                .from_as(MediaVersions, "ex")
                .and_where(Expr::col(("ex", "id")).eq(PgFunc::any(ids.clone())))
                .take();
            item(EntityCol::Id).not_in_subquery(siblings)
        } else {
            Expr::col(("version", "id")).ne(PgFunc::all(ids.clone()))
        };
        cond = cond.add(excluded);
    }
    cond
}

// Keep a single literal predicate for partial-index types. Redundant IN and
// equality predicates cause PostgreSQL to underestimate the matching rows.
fn type_condition(q: &ItemQuery) -> Condition {
    let types = q.item_types.as_deref().unwrap_or(q.item_type.as_slice());
    let mut cond = Condition::all();
    let has = |kind: &str| types.iter().any(|t| t == kind);
    if !types.is_empty() {
        let predicate = if types
            .iter()
            .all(|t| matches!(t.as_str(), "Movie" | "Series" | "Episode"))
        {
            match (has("Movie"), has("Series"), has("Episode")) {
                (true, true, true) => {
                    Expr::cust("media_items.type IN ('Movie', 'Series', 'Episode')")
                }
                (true, true, false) => Expr::cust("media_items.type IN ('Movie', 'Series')"),
                (true, false, true) => Expr::cust("media_items.type IN ('Movie', 'Episode')"),
                (false, true, true) => Expr::cust("media_items.type IN ('Series', 'Episode')"),
                (true, false, false) => Expr::cust("media_items.type = 'Movie'"),
                (false, true, false) => Expr::cust("media_items.type = 'Series'"),
                (false, false, true) => Expr::cust("media_items.type = 'Episode'"),
                (false, false, false) => unreachable!("nonempty catalog type list"),
            }
        } else if let [kind] = types {
            item(EntityCol::Type).eq(kind.clone())
        } else {
            alias_col_eq_any(Alias::new("media_items"), EntityCol::Type, types.to_vec())
        };
        cond = cond.add(predicate);
    }
    if let Some(types) = q.exclude_item_types.as_ref().filter(|v| !v.is_empty()) {
        cond = cond.add(item(EntityCol::Type).ne(PgFunc::all(types.clone())));
    }
    cond
}

fn entity_search_text_sql(alias: &'static str) -> String {
    format!(
        r#"
COALESCE({alias}.name, '') || E'\n' ||
COALESCE({alias}.original_title, '') || E'\n' ||
COALESCE({alias}.sort_name, '') || E'\n' ||
COALESCE({alias}.extra_data->>'SeriesName', '') || E'\n' ||
COALESCE({alias}.extra_data->>'SeasonName', '') || E'\n' ||
COALESCE({alias}.extra_data->>'ParsedName', '')
"#
    )
}

fn like_pattern(alias: &'static str, search: &SearchPattern) -> Expr {
    let source = if search.raw {
        format!("LOWER({})", entity_search_text_sql(alias))
    } else {
        format!("{alias}.search_text")
    };
    Expr::cust_with_values(
        format!(r"{source} LIKE $1 ESCAPE '\'"),
        [search.pattern.clone()],
    )
}

fn search_branch(search: &SearchPattern, catalog: bool) -> SelectStatement {
    let mut branch = Query::select();
    branch
        .column(("search_entity", "id"))
        .from_as(MediaEntities, "search_entity");
    if catalog {
        branch.and_where(Expr::cust("search_entity.type IN ('Movie', 'Series') AND search_entity.primary_version_id IS NOT NULL"));
    }
    // Every query bigram must occur in the indexed text. The unigram
    // route is restricted to one Han character, so its array is a singleton.
    let candidate = if search.has_bigrams() {
        "linlang_search_bigrams($1) <@ linlang_search_bigrams(search_entity.search_text)"
    } else {
        "linlang_search_cjk_unigrams(search_entity.search_text) && linlang_search_cjk_unigrams($1)"
    };
    branch
        .and_where(Expr::cust("search_entity.search_text <> ''"))
        .and_where(Expr::cust_with_values(candidate, [search.term.clone()]))
        .and_where(like_pattern("search_entity", search));
    branch
}

fn build_search_condition(patterns: &[SearchPattern], entity: bool, catalog: bool) -> Condition {
    let indexed = if catalog {
        can_use_catalog_search_index(patterns)
    } else {
        can_use_bigram_index(patterns)
    };
    if indexed && let Some((first, rest)) = patterns.split_first() {
        let mut candidates = search_branch(first, catalog);
        for search in rest {
            candidates.union(UnionType::Distinct, search_branch(search, catalog));
        }
        let key = if entity {
            item(EntityCol::Id)
        } else {
            Expr::col(("version", "entity_id"))
        };
        return Condition::all().add(key.in_subquery(candidates));
    }
    let mut matches = Condition::any();
    for search in patterns {
        matches = matches.add(like_pattern("media_items", search));
    }
    Condition::all()
        .add_option((catalog && !entity).then(|| item(EntityCol::PrimaryVersionId).is_not_null()))
        .add(Expr::cust("media_items.search_text <> ''"))
        .add(matches)
}

fn name_condition(plan: &QueryPlan<'_>) -> Condition {
    let q = plan.q;
    let mut cond = Condition::all();
    if let Some(term) = &q.name_contains {
        let patterns: Vec<_> =
            search_patterns(term, q.enable_chinese_search, escaped_substring_pattern).collect();
        cond = cond.add(build_search_condition(
            &patterns,
            plan.entity,
            item_query_is_catalog_only(q),
        ));
    }
    let effective_sort_key_sql = if q.enable_pinyin_sort {
        "COALESCE(NULLIF(media_items.pinyin_sort_name, ''), LOWER(COALESCE(NULLIF(BTRIM(media_items.sort_name), ''), media_items.name)))"
    } else {
        "LOWER(COALESCE(NULLIF(BTRIM(media_items.sort_name), ''), media_items.name))"
    };

    if let Some(prefix) = &q.name_starts_with {
        if q.enable_pinyin_sort && prefix.trim() == "#" {
            cond = cond.add(Expr::cust(format!(
                "LEFT({effective_sort_key_sql}, 1) !~ '^[a-z]$'"
            )));
        } else {
            let pattern = format!("{}%", crate::repo::escape_like(&prefix.to_lowercase()));
            let mut starts = Condition::any()
                .add(Expr::cust("LOWER(media_items.name)").like(pattern.clone()))
                .add(Expr::cust("LOWER(COALESCE(media_items.sort_name, ''))").like(pattern));
            if q.enable_pinyin_sort && !emby_core::chinese::contains_hanzi(prefix) {
                let normalized = emby_core::chinese::pinyin_sort_key(prefix, None);
                if !normalized.is_empty() {
                    starts = starts.add(
                        Expr::cust(effective_sort_key_sql)
                            .like(format!("{}%", crate::repo::escape_like(&normalized))),
                    );
                }
            }
            cond = cond.add(starts);
        }
    }
    cond.add_option(q.name_starts_with_or_greater.as_ref().map(|s| {
        Expr::cust(effective_sort_key_sql).gte(sort_key_bound_value(s, q.enable_pinyin_sort))
    }))
    .add_option(q.name_less_than.as_ref().map(|s| {
        Expr::cust(effective_sort_key_sql).lt(sort_key_bound_value(s, q.enable_pinyin_sort))
    }))
}

fn provider_condition(pairs: &[(String, String)]) -> Expr {
    if pairs.is_empty() {
        return Expr::cust("FALSE");
    }
    let indexed = pairs.iter().all(|(p, _)| {
        matches!(
            p.to_ascii_lowercase().as_str(),
            "tmdb" | "tvdb" | "imdb" | "bangumi"
        )
    });
    let mut query = Query::select();
    query.expr(Expr::cust("1"));
    let (key, value) = if indexed {
        query
            .from_as(ProviderIds, "provider")
            .and_where(Expr::col(("provider", "entity_id")).equals(("media_items", "id")));
        ("provider", "external_id")
    } else {
        // Arbitrary API providers need not be identity providers.
        query.from_function(Func::cust("jsonb_each_text").arg(Expr::cust(
            "CASE WHEN jsonb_typeof(media_items.provider_ids) = 'object' THEN media_items.provider_ids ELSE '{}'::jsonb END"
        )).to_owned(), "provider");
        ("key", "value")
    };
    let mut alternatives = Condition::any();
    for (name, id) in pairs {
        alternatives = alternatives.add(
            Condition::all()
                .add(Func::lower(Expr::col(("provider", key))).eq(name.to_lowercase()))
                .add(Func::lower(Expr::col(("provider", value))).eq(id.to_lowercase())),
        );
    }
    Expr::exists(query.cond_where(alternatives).take())
}

fn expected(expr: Expr, value: bool) -> Expr {
    if value { expr } else { expr.not() }
}

fn lower(values: &[String]) -> Vec<String> {
    values.iter().map(|s| s.to_lowercase()).collect()
}

fn metadata_condition(q: &ItemQuery) -> Condition {
    let mut cond = Condition::all()
        .add_option(
            q.min_community_rating
                .map(|v| item(EntityCol::CommunityRating).gte(v)),
        )
        .add_option(
            q.production_year
                .map(|v| item(EntityCol::ProductionYear).eq(v)),
        )
        .add_option(
            q.min_premiere_date
                .map(|v| item(EntityCol::PremiereDate).gte(v)),
        )
        .add_option(
            q.max_premiere_date
                .map(|v| item(EntityCol::PremiereDate).lte(v)),
        )
        .add_option(q.any_provider_id_equals.as_deref().map(provider_condition))
        .add_option(
            q.issue_filter
                .map(|issue| Expr::cust(issue.predicate().trim_start_matches(" AND "))),
        );
    if let Some(ratings) = q.official_ratings.as_ref().filter(|v| !v.is_empty()) {
        cond = cond.add(
            Expr::cust(format!(
                "LOWER(COALESCE({}, ''))",
                inherited_official_rating_sql("media_items")
            ))
            .eq(PgFunc::any(lower(ratings))),
        );
    }
    if let Some(years) = q.production_years.as_ref().filter(|v| !v.is_empty()) {
        cond = cond.add(item(EntityCol::ProductionYear).eq(PgFunc::any(years.clone())));
    }
    for (name, present) in &q.provider_id_presence {
        let provider = Query::select()
            .expr(Expr::cust("1"))
            .from_as(ProviderIds, "provider")
            .and_where(Expr::col(("provider", "entity_id")).equals(("media_items", "id")))
            .and_where(Func::lower(Expr::col(("provider", "provider"))).eq(name.to_lowercase()))
            .and_where(Expr::cust("BTRIM(provider.external_id) <> ''"))
            .take();
        cond = cond.add(expected(Expr::exists(provider), *present));
    }
    cond.add_option(
        q.has_overview
            .map(|v| Expr::cust("(COALESCE(BTRIM(media_items.overview), '') <> '')").eq(v)),
    )
    .add_option(
        q.has_official_rating
            .map(|v| Expr::cust("(COALESCE(BTRIM(media_items.official_rating), '') <> '')").eq(v)),
    )
    .add_option(q.has_parental_rating.map(|v| {
        expected(
            Expr::cust(inherited_official_rating_sql("media_items")).is_not_null(),
            v,
        )
    }))
    .add_option(
        q.is_special_season
            .map(|v| Expr::cust("(media_items.index_number = 0)").eq(v)),
    )
    .add_option(
        q.is_unaired
            .map(|v| Expr::cust("(media_items.premiere_date > NOW())").eq(v)),
    )
}

fn stream_codec(kind: &'static str, codecs: &[String]) -> Expr {
    Expr::cust_with_values(format!(
        "EXISTS (SELECT 1 FROM jsonb_array_elements(
            CASE WHEN jsonb_typeof(version.media_streams) = 'array' THEN version.media_streams ELSE '[]'::jsonb END
         ) AS stream(value)
         WHERE LOWER(COALESCE(stream.value->>'Type', stream.value->>'StreamType', '')) = '{kind}'
           AND LOWER(COALESCE(stream.value->>'Codec', '')) = ANY($1))"
    ), [codecs.to_vec()])
}

fn stream_condition(q: &ItemQuery) -> Condition {
    let mut cond = Condition::all()
        .add_option(q.is_folder.map(|v| item(EntityCol::IsFolder).eq(v)))
        .add_option(q.is_locked.map(|v| item(EntityCol::IsLocked).eq(v)))
        .add_option(q.is_hd.map(|v| Expr::cust("(version.width >= 1280)").eq(v)))
        .add_option(q.is_4k.map(|v| Expr::cust("(version.width >= 3800)").eq(v)));
    if let Some(codecs) = q.video_codecs.as_ref().filter(|v| !v.is_empty()) {
        cond = cond.add(
            Expr::cust("LOWER(COALESCE(version.video_codec, ''))").eq(PgFunc::any(lower(codecs))),
        );
    }
    if let Some(codecs) = q.audio_codecs.as_ref().filter(|v| !v.is_empty()) {
        let codecs = lower(codecs);
        cond = cond.add(
            Condition::any()
                .add(
                    Expr::cust("LOWER(COALESCE(version.audio_codec, ''))")
                        .eq(PgFunc::any(codecs.clone())),
                )
                .add(stream_codec("audio", &codecs)),
        );
    }
    if let Some(codecs) = q.subtitle_codecs.as_ref().filter(|v| !v.is_empty()) {
        cond = cond.add(stream_codec("subtitle", &lower(codecs)));
    }
    if let Some(containers) = &q.containers {
        let expanded = expand_container_aliases(containers);
        if !expanded.is_empty() {
            cond = cond.add(Expr::cust_with_values(
                "string_to_array(LOWER(COALESCE(version.container, '')), ',') && $1",
                [expanded],
            ));
        }
    }
    match q.has_subtitles {
        Some(true) => cond.add(Expr::cust("version.has_subtitles = TRUE")),
        Some(false) => cond.add(Expr::cust("version.has_subtitles = FALSE")),
        None => cond,
    }
}

// Keep the credits lookup uncorrelated so a selective person index drives
// the semijoin. A child's credit also qualifies its parent series.
fn people_condition(
    q: &ItemQuery,
    ids: &[String],
    names: &[String],
    types: &[String],
) -> Option<Expr> {
    if ids.is_empty() && names.is_empty() {
        return None;
    }
    let matches =
        Condition::any()
            .add_option(
                (!ids.is_empty())
                    .then(|| Expr::col(("person", "identity_key")).eq(PgFunc::any(ids.to_vec()))),
            )
            .add_option((!names.is_empty()).then(|| {
                Func::lower(Expr::col(("person", "name"))).eq(PgFunc::any(names.to_vec()))
            }));
    let filter = Condition::all()
        .add(matches)
        .add(library_scope("person", q))
        .add_option(
            (!types.is_empty())
                .then(|| Expr::col(("person", "person_type")).eq(PgFunc::any(types.to_vec()))),
        );
    let mut credits = Query::select();
    credits
        .column(("person", "entity_id"))
        .from_as(PersonCredits, "person")
        .cond_where(filter.clone());
    if item_query_can_include_series(q) {
        let children = Query::select()
            .column(("series_version", "entity_id"))
            .from_as(PersonCredits, "person")
            .join_as(
                JoinType::InnerJoin,
                MediaEntities,
                "child",
                Expr::col(("child", "id")).equals(("person", "entity_id")),
            )
            .join_as(
                JoinType::InnerJoin,
                MediaVersions,
                "series_version",
                Expr::col(("series_version", "id")).equals(("child", "series_id")),
            )
            .and_where(Expr::col(("child", "series_id")).is_not_null())
            .cond_where(filter)
            .take();
        credits.union(UnionType::Distinct, children);
    }
    Some(item(EntityCol::Id).in_subquery(credits))
}

fn name_array(column: &'static str, values: Option<&[String]>, exclude: bool) -> Option<Expr> {
    let names = normalize_lower_values(values);
    if names.is_empty() {
        return None;
    }
    Some(expected(Expr::cust_with_values(format!(
        "(EXISTS (SELECT 1 FROM jsonb_array_elements(
           CASE WHEN jsonb_typeof(media_items.{column}) = 'array'
                THEN media_items.{column} ELSE '[]'::jsonb END) AS entry(value)
         WHERE LOWER(BTRIM(CASE WHEN jsonb_typeof(entry.value) = 'string' THEN entry.value #>> '{{}}'
               WHEN jsonb_typeof(entry.value) = 'object' THEN COALESCE(entry.value->>'Name', entry.value->>'name', '')
               ELSE '' END)) = ANY($1)))"
    ), [names]), !exclude))
}

fn tag_condition(required: Vec<String>, excluded: Vec<String>) -> Condition {
    let mut cond = Condition::all();
    if !required.is_empty() {
        cond = cond.add(Expr::cust(
            "jsonb_typeof(media_items.tags) = 'array' AND media_items.tags <> '[]'::jsonb",
        ));
        for tag in required {
            cond = cond.add(Expr::cust_with_values(
                "linlang_normalized_text_array(media_items.tags) ? $1",
                [tag],
            ));
        }
    }
    if !excluded.is_empty() {
        cond = cond.add(Expr::cust_with_values(
            "NOT (linlang_normalized_text_array(media_items.tags) ?| $1)",
            [excluded],
        ));
    }
    cond
}

fn user_exists(alias: &'static str, uid: Uuid, predicate: &'static str) -> Expr {
    Expr::exists(
        Query::select()
            .expr(Expr::cust("1"))
            .from_as(UserItemData, "user_data")
            .and_where(Expr::col(("user_data", "user_id")).eq(uid))
            .and_where(Expr::col(("user_data", "data_key")).equals((alias, "user_data_key")))
            .and_where(Expr::cust(predicate))
            .take(),
    )
}

// A folder must contain at least one visible episode and no visible unplayed episode.
fn folder_played(plan: &QueryPlan<'_>, uid: Uuid, season: bool) -> Expr {
    let key = if plan.entity {
        ("media_items", "primary_version_id")
    } else {
        ("version", "id")
    };
    let scope = if season {
        Expr::col(("ep", "season_id"))
            .equals(key)
            .or(Expr::col(("ep", "parent_id")).equals(key))
    } else {
        Expr::col(("ep", "series_id")).equals(key)
    };
    let mut visible = Query::select();
    visible
        .expr(Expr::cust("1"))
        .from_as(MediaEntities, "ep")
        .and_where(Expr::cust("ep.type = 'Episode'"))
        .and_where(scope)
        .cond_where(seaorm_visibility_condition("ep", visibility(plan.q)));
    let exists = Expr::exists(visible.clone());
    let unplayed = visible
        .and_where(user_exists("ep", uid, "user_data.played = TRUE").not())
        .take();
    exists.and(Expr::exists(unplayed).not())
}

pub(super) fn played_condition(plan: &QueryPlan<'_>, uid: Uuid) -> Expr {
    let played = user_exists("media_items", uid, "user_data.played = TRUE");
    if !item_query_can_include_tv_folder(plan.q) {
        return played;
    }
    Expr::case(
        Expr::cust("media_items.type = 'Series'"),
        folder_played(plan, uid, false),
    )
    .case(
        Expr::cust("media_items.type = 'Season'"),
        folder_played(plan, uid, true),
    )
    .finally(played)
    .into()
}

// A missing user row is the default state. Check existence by shared data key
// so a secondary version cannot leak into an unplayed or unfavorited listing.
pub(super) fn build_item_user_condition(
    plan: &QueryPlan<'_>,
    played: Option<bool>,
    favorite: Option<bool>,
    resumable: Option<bool>,
) -> Condition {
    let Some(uid) = plan.q.user_id else {
        return Condition::all();
    };
    const RESUMABLE: &str = "user_data.playback_position_ticks > 0 AND user_data.played = FALSE AND user_data.hide_from_resume = FALSE";
    Condition::all()
        .add_option(played.map(|v| expected(played_condition(plan, uid), v)))
        .add_option(favorite.map(|v| {
            expected(
                user_exists("media_items", uid, "user_data.is_favorite = TRUE"),
                v,
            )
        }))
        .add_option(resumable.map(|v| expected(user_exists("media_items", uid, RESUMABLE), v)))
}

pub(super) fn build_item_where_condition(plan: &QueryPlan<'_>) -> Condition {
    let q = plan.q;
    let names = lower(q.person_names.as_deref().unwrap_or_default());
    scope_condition(plan)
        .add(type_condition(q))
        .add(name_condition(plan))
        .add(metadata_condition(q))
        .add(stream_condition(q))
        .add_option(people_condition(
            q,
            q.person_ids.as_deref().unwrap_or_default(),
            &names,
            q.person_types.as_deref().unwrap_or_default(),
        ))
        .add_option(name_array("genres", q.genres.as_deref(), false))
        .add_option(name_array("studios", q.studios.as_deref(), false))
        .add(tag_condition(
            lower(q.tags.as_deref().unwrap_or_default()),
            lower(q.exclude_tags.as_deref().unwrap_or_default()),
        ))
        .add(seaorm_visibility_condition("media_items", visibility(q)))
}

fn external_ids(q: &ItemQuery, parsed: ParsedExternalIds) -> Option<Expr> {
    if parsed.is_empty() {
        return None;
    }
    // PostgreSQL expands the equally sized SRFs in lockstep, preserving pairs.
    let requested = Query::select()
        .expr_as(
            Expr::cust_with_values("unnest($1::text[])", [parsed.providers]),
            "provider",
        )
        .expr_as(
            Expr::cust_with_values("unnest($1::text[])", [parsed.ext_ids]),
            "ext_id",
        )
        .take();
    let mut matched = Query::select();
    matched
        .column(("p", "entity_id"))
        .from_subquery(requested, "req")
        .join_as(
            JoinType::InnerJoin,
            ProviderIds,
            "p",
            Expr::cust("LOWER(p.provider) = req.provider AND LOWER(p.external_id) = req.ext_id"),
        );
    let indexed = Query::select()
        .expr(Expr::cust("1"))
        .from_as(ProviderIds, "p2")
        .and_where(Expr::col(("p2", "entity_id")).equals(("fb", "id")))
        .take();
    let mut missing = Query::select();
    missing.column(("fb", "id")).from_as(MediaEntities, "fb");
    if item_query_is_catalog_only(q) {
        missing.and_where(Expr::cust(
            "fb.type IN ('Movie', 'Series') AND fb.primary_version_id IS NOT NULL",
        ));
    }
    missing
        .cond_where(library_scope("fb", q))
        .and_where(Expr::exists(indexed).not());
    let mut json = Condition::any();
    for (key, ids) in [
        ("Imdb", parsed.imdb_ids),
        ("Tmdb", parsed.tmdb_ids),
        ("Tvdb", parsed.tvdb_ids),
    ] {
        if !ids.is_empty() {
            let column = format!(
                "LOWER(BTRIM(COALESCE(fb_row.provider_ids->>'{key}', fb_row.provider_ids->>'{}', fb_row.provider_ids->>'{}', '')))",
                key.to_lowercase(),
                key.to_uppercase()
            );
            json = json.add(Expr::cust(column).eq(PgFunc::any(ids)));
        }
    }
    let fallback = Query::select()
        .column(("fb_row", "id"))
        .from_subquery(missing, "unindexed")
        .join_as(
            JoinType::InnerJoin,
            MediaEntities,
            "fb_row",
            Expr::col(("fb_row", "id")).equals(("unindexed", "id")),
        )
        .cond_where(json)
        .take();
    matched.union(UnionType::Distinct, fallback);
    Some(item(EntityCol::Id).in_subquery(matched))
}

fn direct_or_series(direct: Expr, episode: Expr) -> Condition {
    let child = Query::select()
        .expr(Expr::cust("1"))
        .from_as(MediaEntities, "ep")
        .join_as(
            JoinType::InnerJoin,
            MediaVersions,
            "epv",
            Expr::col(("epv", "entity_id")).equals(("ep", "id")),
        )
        .and_where(Expr::cust("ep.type = 'Episode'"))
        .and_where(Expr::col(("ep", "series_id")).equals(("version", "id")))
        .and_where(episode)
        .take();
    Condition::any().add(direct).add(
        Condition::all()
            .add(Expr::cust("media_items.type = 'Series'"))
            .add(Expr::exists(child)),
    )
}

fn virtual_media(vr: &VirtualLibraryQuery) -> Condition {
    let mut cond = Condition::all()
        .add_option(
            vr.rule_min_community_rating
                .filter(|v| v.is_finite())
                .map(|v| item(EntityCol::CommunityRating).gte(v)),
        )
        .add_option(
            vr.rule_max_community_rating
                .filter(|v| v.is_finite())
                .map(|v| item(EntityCol::CommunityRating).lte(v)),
        )
        .add_option(
            vr.min_production_year
                .map(|v| item(EntityCol::ProductionYear).gte(v)),
        )
        .add_option(
            vr.max_production_year
                .map(|v| item(EntityCol::ProductionYear).lte(v)),
        )
        .add_option(
            vr.min_runtime_ticks
                .map(|v| Expr::cust(EFFECTIVE_RUNTIME_TICKS_SQL).gte(v)),
        )
        .add_option(
            vr.max_runtime_ticks
                .map(|v| Expr::cust(EFFECTIVE_RUNTIME_TICKS_SQL).lte(v)),
        )
        .add_option(vr.added_after.map(|v| item(EntityCol::DateCreated).gte(v)));
    if let Some(width) = vr.min_video_width {
        cond = cond.add(direct_or_series(
            Expr::col(("version", "width")).gte(width),
            Expr::col(("epv", "width")).gte(width),
        ));
    }
    if let Some(mode) = vr.hdr_mode.as_deref()
        && let Some(direct) = hdr_stream_predicate_sql("version.media_streams", mode)
        && let Some(child) = hdr_stream_predicate_sql("epv.media_streams", mode)
    {
        cond = cond.add(direct_or_series(Expr::cust(direct), Expr::cust(child)));
    }
    cond
}

pub(super) fn build_virtual_rule_condition(
    plan: &QueryPlan<'_>,
    vr: &VirtualLibraryQuery,
) -> Condition {
    let q = plan.q;
    if !virtual_rule_has_predicates(vr, q.user_id.is_some()) {
        return Condition::all();
    }
    let names = normalize_lower_values(Some(&vr.people));
    let mut rule = virtual_media(vr)
        .add_option(name_array(
            "genres",
            vr.required_genres_any.as_deref(),
            false,
        ))
        .add_option(name_array("genres", vr.exclude_genres.as_deref(), true))
        .add_option(name_array(
            "studios",
            vr.required_studios_any.as_deref(),
            false,
        ))
        .add_option(people_condition(q, &[], &names, &[]))
        .add_option(external_ids(
            q,
            parse_virtual_external_ids(&vr.external_ids),
        ))
        .add(tag_condition(
            normalize_lower_values(vr.required_tags_all.as_deref()),
            normalize_lower_values(vr.exclude_tags.as_deref()),
        ))
        .add(build_item_user_condition(
            plan,
            vr.rule_is_played,
            vr.rule_is_favorite,
            None,
        ));
    let locations = normalize_lower_values(vr.production_locations.as_deref());
    if !locations.is_empty() {
        rule = rule.add(Expr::cust_with_values(
            "EXISTS (SELECT 1 FROM jsonb_array_elements_text(
                CASE WHEN jsonb_typeof(media_items.extra_data->'ProductionLocations') = 'array'
                     THEN media_items.extra_data->'ProductionLocations' ELSE '[]'::jsonb END
             ) AS loc(value) WHERE LOWER(BTRIM(loc.value)) = ANY($1))",
            [locations],
        ));
    }
    if vr.pinned_item_ids.is_empty() {
        return rule;
    }
    Condition::any()
        .add(item(EntityCol::PrimaryVersionId).eq(PgFunc::any(vr.pinned_item_ids.clone())))
        .add(Expr::col(("version", "id")).eq(PgFunc::any(vr.pinned_item_ids.clone())))
        .add(rule)
}

#[cfg(test)]
mod tests {
    use super::super::Projection;
    use super::*;
    use sea_orm::DbBackend;

    #[test]
    fn library_scope_intersects_permissions_before_qualifying_the_alias() {
        for (id, ids, expected) in [
            (None, vec![], "FALSE"),
            (Some(2), vec![1], "FALSE"),
            (None, vec![1], "person.library_id = $1"),
            (Some(2), vec![1, 2], "person.library_id = $1"),
            (None, vec![1, 2], "person.library_id = ANY($1)"),
        ] {
            let q = ItemQuery {
                library_id: id,
                library_ids: Some(ids),
                ..Default::default()
            };
            let select = Query::select()
                .expr(Expr::cust("1"))
                .from_as(PersonCredits, "person")
                .cond_where(library_scope("person", &q))
                .take();
            let sql = DbBackend::Postgres.build(&select).sql.replace('"', "");
            assert!(sql.ends_with(expected), "{sql}");
        }
    }

    #[test]
    fn search_condition_routes_catalog_cjk_unigrams_to_partial_gin() {
        let render = |term: &str, chinese: bool, catalog_only: bool| {
            let patterns: Vec<_> =
                search_patterns(term, chinese, escaped_substring_pattern).collect();

            let select = Query::select()
                .expr(Expr::cust("1"))
                .from_as(MediaEntities, "media_items")
                .cond_where(build_search_condition(&patterns, true, catalog_only))
                .take();
            DbBackend::Postgres.build(&select).sql
        };

        let cat_cjk = render("猫", true, true);
        assert!(cat_cjk.contains("search_entity.type IN ('Movie', 'Series')"));
        assert!(cat_cjk.contains(
            "linlang_search_cjk_unigrams(search_entity.search_text) \
             && linlang_search_cjk_unigrams("
        ));
        assert!(!cat_cjk.contains("linlang_search_bigrams("));

        let cat_trad = render("貓", true, true);
        assert_eq!(cat_trad.matches("linlang_search_cjk_unigrams(").count(), 4);
        assert!(cat_trad.contains(" UNION "));

        let cat_mixed = render("猫.", true, true);
        assert_eq!(cat_mixed.matches("linlang_search_bigrams(").count(), 2);
        assert_eq!(cat_mixed.matches("linlang_search_cjk_unigrams(").count(), 2);

        let cat_bigram = render("蝙蝠侠", true, true);
        assert_eq!(cat_bigram.matches("linlang_search_bigrams(").count(), 2);
        assert!(!cat_bigram.contains("linlang_search_cjk_unigrams("));

        let non_cat_cjk = render("猫", true, false);
        assert!(!non_cat_cjk.contains("linlang_search_cjk_unigrams("));
        assert!(!non_cat_cjk.contains("search_entity"));

        for short_ascii in ["a", "1"] {
            let sql = render(short_ascii, true, true);
            assert!(
                !sql.contains("linlang_search_cjk_unigrams("),
                "{short_ascii}: {sql}"
            );
            assert!(
                !sql.contains("linlang_search_bigrams("),
                "{short_ascii}: {sql}"
            );
            assert!(!sql.contains("search_entity"), "{short_ascii}: {sql}");
        }
    }

    #[test]
    fn virtual_external_ids_parsing_and_sql_predicate() {
        let parsed = parse_virtual_external_ids(&[
            "imdb:tt0029583".into(),
            "tmdb:441705".into(),
            "tvdb:199360".into(),
            "tt0029583".into(),
            "441705".into(),
        ]);
        assert_eq!(parsed.imdb_ids, vec!["tt0029583"]);
        assert_eq!(parsed.tmdb_ids, vec!["441705"]);
        assert_eq!(parsed.tvdb_ids, vec!["199360"]);
        assert_eq!(parsed.providers, vec!["imdb", "tmdb", "tvdb"]);
        assert_eq!(parsed.ext_ids, vec!["tt0029583", "441705", "199360"]);

        let mut vr = VirtualLibraryQuery::default();
        assert!(!virtual_rule_has_predicates(&vr, false));
        vr.external_ids = vec!["imdb:tt0029583".into(), "tmdb:441705".into()];
        assert!(virtual_rule_has_predicates(&vr, false));

        let q = ItemQuery {
            library_ids: Some(vec![10]),
            item_types: Some(vec!["Movie".into(), "Series".into()]),
            ..Default::default()
        };

        let plan = QueryPlan::new(&q, Projection::Rows);
        let select = Query::select()
            .expr(Expr::cust("1"))
            .from_as(MediaEntities, "media_items")
            .cond_where(build_virtual_rule_condition(&plan, &vr))
            .take();
        let sql = DbBackend::Postgres.build(&select).sql.replace('"', "");
        assert!(sql.contains("JOIN media_entity_provider_ids AS p ON LOWER(p.provider) = req.provider AND LOWER(p.external_id) = req.ext_id"));
        assert!(
            sql.contains("fb.type IN ('Movie', 'Series') AND fb.primary_version_id IS NOT NULL")
        );
        assert!(sql.contains("fb_row.provider_ids->>'Imdb'"));
        assert!(sql.contains("fb_row.provider_ids->>'Tmdb'"));
        assert!(!sql.contains("fb_row.provider_ids->>'Tvdb'"));
    }
}
