//! Narrow candidate pages, representative versions and DatePlayed probes.
use super::{
    ItemQuery, ItemQueryExecution, Projection, QueryPlan, VirtualLibraryQuery,
    effective_item_query_limit, filters,
};
use crate::error::DbResult;
use crate::projections::media_item::Catalog;
use crate::{
    entities::{
        collection_items::Entity as CollectionItems, media_entities::Entity as MediaEntities,
        media_versions::Entity as MediaVersions, user_item_data::Entity as UserItemData,
    },
    models::MediaItemRow,
    orm::{fetch_values, orm_err},
    projections::media_item::{
        apply_media_item_projection, decode_media_item_row, fetch_counted_media_items_from_select,
        fetch_counted_media_items_from_statement, fetch_media_items_from_select,
        fetch_media_items_from_statement, media_item_select_list_sql,
    },
    repo::{
        items::sort::{
            SortDirection, SortKey, SortSpec, SqlSortTerm, apply_projected_sort_orders,
            projected_sort_order_parts,
        },
        visibility::seaorm_visibility_condition,
    },
};
use sea_orm::{
    Condition, ConnectionTrait, DatabaseConnection, DbBackend, ExprTrait, JoinType, Statement,
    Value,
    sea_query::{
        Alias, Asterisk, CommonTableExpression, Expr, Func, PostgresQueryBuilder, Query,
        SelectStatement, Values, WithClause,
    },
};
use uuid::Uuid;

const WINDOW_COL: &str = "__linlang_total_count";
const WINDOW_SQL: &str = "COUNT(*) OVER()::BIGINT AS __linlang_total_count";
pub(super) const VERSION: &str = "_selected_version_id";
const ENTITY: &str = "_selected_entity_id";
const PAGE_JOINS: &str = "FROM page
    JOIN media_versions version ON version.id = page._selected_version_id
    JOIN catalog_entries media_items ON media_items.id = version.entity_id";

fn virtual_rule_allows_entity_fast_path(q: &ItemQuery, vr: &VirtualLibraryQuery) -> bool {
    if q.group_virtual_pool_by_content
        || vr.min_video_width.is_some()
        || vr.hdr_mode.is_some()
        || vr.min_runtime_ticks.is_some()
        || vr.max_runtime_ticks.is_some()
        || !vr.pinned_item_ids.is_empty()
        || vr.max_pool_items.is_some()
        || vr.deterministic_random_seed.is_some()
        || vr.taste_profile.is_some()
    {
        return false;
    }
    // Restrict virtual-rule entity fast path strictly to Movie-only queries:
    // - Movies always collapse 1:1 by entity (never synthetic Series/Season rows),
    // - `folder_played` is never invoked (user filters operate on content_id),
    // - primary_version_id is always an eligible representative with all version
    //   predicates excluded, and tie-breaking uses primary_version_id for exact
    //   order parity with the collapsed version path.
    if let Some(types) = q.item_types.as_deref() {
        !types.is_empty() && types.iter().all(|t| t == "Movie")
    } else {
        q.item_type.as_deref() == Some("Movie")
    }
}

/// Returns true when the query explicitly restricts results to a non-empty
/// subset of entity-grouped types (Movie/Series/Season/Episode), has no
/// version-level filters, and orders purely by `media_entities` columns.
/// In that case `media_entities.primary_version_id` is a 1:1 representative
/// of each collapsed group, allowing PostgreSQL to satisfy `ORDER BY ... LIMIT`
/// directly from compact `media_entities` indexes before fetching the chosen
/// page's versions by primary key.
pub(in crate::repo::items) fn can_use_entity_primary_version_fast_path(
    q: &ItemQuery,
    collapse_media_versions: bool,
) -> bool {
    if !collapse_media_versions {
        return false;
    }
    let sort_spec = SortSpec::parse(q.sort_by.as_deref(), q.sort_order.as_deref());
    if !sort_spec.is_entity_only() {
        return false;
    }
    if q.collection_id.is_some()
        || q.ids.is_some()
        || q.exclude_ids.is_some()
        || filters::has_version_filters(q)
    {
        return false;
    }
    if let Some(vr) = q.virtual_rule.as_ref() {
        return virtual_rule_allows_entity_fast_path(q, vr);
    }

    let is_entity_grouped_type = |t: &str| matches!(t, "Movie" | "Series" | "Season" | "Episode");
    if let Some(types) = q.item_types.as_deref() {
        !types.is_empty() && types.iter().all(|t| is_entity_grouped_type(t))
    } else if let Some(item_type) = q.item_type.as_deref() {
        is_entity_grouped_type(item_type)
    } else {
        false
    }
}

fn apply_virtual_pool_order(
    select: &mut SelectStatement,
    vr: &VirtualLibraryQuery,
    sql_terms: &[SqlSortTerm],
    primary_dir: SortDirection,
) {
    let col = |name: &'static str| Expr::col(Alias::new(name));
    select
        .order_by_expr(col("_v_pin_rank"), sea_orm::Order::Asc)
        .order_by_expr(col("_v_pin_pos"), sea_orm::Order::Asc);
    if vr.taste_profile.is_some() {
        select
            .order_by_expr(col("_v_taste_score"), sea_orm::Order::Desc)
            .order_by_expr(col("_v_rand_hash"), sea_orm::Order::Asc)
            .order_by_expr(col(VERSION), sea_orm::Order::Desc);
    } else if vr.deterministic_random_seed.is_some() {
        select
            .order_by_expr(col("_v_rand_hash"), sea_orm::Order::Asc)
            .order_by_expr(col(VERSION), sea_orm::Order::Asc);
    } else {
        apply_projected_sort_orders(select, sql_terms, None, col(VERSION), primary_dir);
    }
}

fn join_ordered_ids(select: &mut SelectStatement, ids: &[i64]) {
    // Project IDs and positions together. A single array bind avoids
    // both a long CASE expression and an array scan for every row.
    let mut seen = std::collections::HashSet::with_capacity(ids.len());
    let ids: Vec<_> = ids.iter().copied().filter(|id| seen.insert(*id)).collect();
    let len = ids.len() as i64;
    let input = Query::select()
        .expr_as(Expr::cust_with_values("unnest($1::bigint[])", [ids]), "id")
        .expr_as(
            Expr::cust_with_values("generate_series(1, $1::bigint)", [len]),
            "pos",
        )
        .take();
    select.join_subquery(
        JoinType::InnerJoin,
        input,
        "requested",
        Expr::col(("requested", "id")).equals(("version", "id")),
    );
}

pub(in crate::repo::items) fn virtual_pool_order_sql(
    vr: &VirtualLibraryQuery,
    sql_terms: &[SqlSortTerm],
    prefix: &str,
    primary_dir: &str,
) -> String {
    let mut parts = vec![
        format!("{prefix}_v_pin_rank ASC"),
        format!("{prefix}_v_pin_pos ASC"),
    ];
    if vr.taste_profile.is_some() {
        parts.push(format!("{prefix}_v_taste_score DESC"));
        parts.push(format!("{prefix}_v_rand_hash ASC"));
        parts.push(format!("{prefix}_selected_version_id DESC"));
    } else if vr.deterministic_random_seed.is_some() {
        parts.push(format!("{prefix}_v_rand_hash ASC"));
        parts.push(format!("{prefix}_selected_version_id ASC"));
    } else {
        parts.extend(projected_sort_order_parts(
            sql_terms,
            prefix,
            "_selected_version_id",
            primary_dir,
        ));
    }
    parts.join(", ")
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CandidateSource {
    Catalog,
    BoundedPool,
}

struct RequiredJoins {
    catalog: bool,
    version: bool,
    member: bool,
    episode_dates: bool,
    sort_user: Option<Uuid>,
}

impl QueryPlan<'_> {
    fn virtual_pool(&self) -> Option<&VirtualLibraryQuery> {
        self.q.virtual_rule.as_ref().filter(|vr| {
            !vr.pinned_item_ids.is_empty()
                || vr.deterministic_random_seed.is_some()
                || vr.max_pool_items.is_some()
                || vr.taste_profile.is_some()
        })
    }

    fn bounded_virtual_pool(&self) -> Option<&VirtualLibraryQuery> {
        self.q
            .virtual_rule
            .as_ref()
            .filter(|vr| vr.max_pool_items.is_some())
    }

    fn required_joins(&self, source: CandidateSource, sorting: bool) -> RequiredJoins {
        let q = self.q;
        let sorting = sorting && (q.ordered_ids().is_none() || q.virtual_rule.is_some());
        let catalog = q.parent_id.is_some()
            || q.parent_index_number.is_some()
            || q.any_provider_id_equals.is_some()
            || q.issue_filter.is_some()
            || (source == CandidateSource::Catalog && q.virtual_rule.is_some() && !self.entity)
            || (sorting
                && self.sort.clauses.iter().any(|clause| {
                    matches!(
                        clause.key,
                        SortKey::ParentIndexNumber
                            | SortKey::SeriesPresentation
                            | SortKey::SeriesSortName
                    )
                }));
        RequiredJoins {
            catalog,
            version: source == CandidateSource::BoundedPool || !self.entity,
            member: source == CandidateSource::Catalog && q.collection_id.is_some(),
            episode_dates: sorting
                && self
                    .sort
                    .clauses
                    .iter()
                    .any(|c| c.key == SortKey::DateLastContentAdded),
            sort_user: self.sort_user.filter(|_| sorting),
        }
    }

    fn source(&self, source: CandidateSource, joins: &RequiredJoins) -> SelectStatement {
        let catalog = joins.catalog;
        let mut select = Query::select();
        if source == CandidateSource::BoundedPool {
            select.from_as("bounded_pool", "bp").join_as(
                JoinType::InnerJoin,
                MediaVersions,
                "version",
                Expr::col(("version", "id")).equals(("bp", VERSION)),
            );
            let entity = Expr::col(("media_items", "id")).equals(("bp", ENTITY));
            if catalog {
                select.join_as(JoinType::InnerJoin, Catalog::Table, "media_items", entity);
            } else {
                select.join_as(JoinType::InnerJoin, MediaEntities, "media_items", entity);
            }
        } else {
            if catalog {
                select.from_as(Catalog::Table, "media_items");
            } else {
                select.from_as(MediaEntities, "media_items");
            }
            select.and_where(Expr::cust("media_items.primary_version_id IS NOT NULL"));
            if joins.version {
                select.join_as(
                    JoinType::InnerJoin,
                    MediaVersions,
                    "version",
                    Expr::col(("version", "entity_id")).equals(("media_items", "id")),
                );
            }
            if joins.member {
                select.join_as(
                    JoinType::InnerJoin,
                    CollectionItems,
                    "member",
                    Expr::col(("member", "content_id")).equals(("media_items", "content_id")),
                );
            }
        }
        if let Some(ids) = self.q.ordered_ids() {
            join_ordered_ids(&mut select, ids);
        }
        select
    }

    fn join_episode_dates(&self, select: &mut SelectStatement) {
        if !self.q.can_include_type("Series") {
            // A season owns its episodes directly. The parent FK includes the
            // library. MAX can read the first visible, playable entry for each
            // selected season.
            let mut dates = Query::select();
            dates
                .expr_as(Func::max(Expr::col(("ep", "date_created"))), "latest")
                .from_as(MediaEntities, "ep")
                .and_where(Expr::cust("ep.type = 'Episode'"))
                .and_where(Expr::col(("ep", "tv_parent_id")).equals(("media_items", "id")))
                .and_where(Expr::cust("ep.primary_version_id IS NOT NULL"))
                .cond_where(filters::query_visibility_condition("ep", self.q));
            select.join_lateral(
                JoinType::LeftJoin,
                dates,
                "episode_dates",
                Expr::cust("TRUE"),
            );
            return;
        }

        select.join_subquery(
            JoinType::LeftJoin,
            latest_per_series(self.q),
            "episode_dates",
            Expr::col(("episode_dates", "folder_id")).equals(("media_items", "id")),
        );
    }

    pub(super) fn filtered_select(&self, sorting: bool) -> SelectStatement {
        self.select_matches(CandidateSource::Catalog, sorting)
    }

    fn select_matches(&self, source: CandidateSource, sorting: bool) -> SelectStatement {
        let joins = self.required_joins(source, sorting);
        let mut select = self.source(source, &joins);
        if joins.episode_dates {
            self.join_episode_dates(&mut select);
        }
        if let Some(uid) = joins.sort_user {
            select.join_as(
                JoinType::LeftJoin,
                UserItemData,
                "sort_user_data",
                Condition::all()
                    .add(Expr::col(("sort_user_data", "user_id")).eq(uid))
                    .add(
                        Expr::col(("sort_user_data", "content_id"))
                            .equals(("media_items", "content_id")),
                    ),
            );
        }
        let q = self.q;
        if self.projection == Projection::CoverArtwork && q.virtual_rule.is_none() {
            // An untagged primary can be readable. Skip absent slots before
            // paging so recent additions without artwork don't exhaust the scan.
            select.and_where(Expr::cust(
                "(SELECT 1 FROM images art WHERE art.entity_id=media_items.id
                 AND art.image_index=0 AND art.image_type IN ('Primary','Backdrop')
                 AND btrim(art.path) <> '' AND art.path !~* '^ *https?://' LIMIT 1) IS NOT NULL",
            ));
        }
        let condition = match source {
            CandidateSource::Catalog => filters::build_item_where_condition(self),
            CandidateSource::BoundedPool => filters::build_client_item_where_condition(self),
        };
        select
            .cond_where(condition)
            .cond_where(filters::build_item_user_condition(
                self,
                q.is_played,
                q.is_favorite,
                q.is_resumable,
            ));
        if source == CandidateSource::Catalog
            && let Some(rule) = &q.virtual_rule
        {
            select.cond_where(filters::build_virtual_rule_condition(self, rule));
        }
        select
    }

    fn stable_id(&self) -> &'static str {
        if self.entity && self.q.virtual_rule.is_none() {
            ENTITY
        } else {
            VERSION
        }
    }

    fn sort_projected(&self, select: &mut SelectStatement, table: &'static str) {
        apply_projected_sort_orders(
            select,
            &self.terms,
            Some(Alias::new(table)),
            Expr::col((table, self.stable_id())),
            self.sort.primary_direction,
        );
    }

    fn ordered_page(&self) -> SelectStatement {
        let mut page = self.filtered_select(true);
        let version = if self.entity {
            ("media_items", "primary_version_id")
        } else {
            ("version", "id")
        };
        page.expr_as(Expr::col(("media_items", "id")), ENTITY)
            .expr_as(Expr::col(version), VERSION);
        for (i, term) in self.terms.iter().enumerate() {
            let alias = Alias::new(SqlSortTerm::alias(i));
            let expr = self.sort_expression(term);
            page.expr_as(expr.clone(), alias.clone());
            term.apply_order_to_select(
                &mut page,
                if term.is_plain_column && !self.search_runtime(term) {
                    expr
                } else {
                    Expr::col(alias)
                },
            );
        }
        let stable = if self.entity && self.q.virtual_rule.is_none() {
            ("media_items", "id")
        } else if self.entity {
            ("media_items", "primary_version_id")
        } else {
            ("version", "id")
        };
        page.order_by(stable, self.sort.primary_direction.sea_order());
        if self.window {
            page.expr(Expr::cust(WINDOW_SQL));
        }
        if self.projection != Projection::Targets {
            page.offset(self.start as u64);
        }
        if let Some(limit) = self.limit {
            page.limit(limit as u64);
        }
        page
    }

    fn page_select(&self) -> SelectStatement {
        let cte = CommonTableExpression::new()
            .table_name("page")
            .query(self.ordered_page())
            .to_owned();
        let mut select = Query::select();
        select
            .with_cte(WithClause::new().cte(cte).to_owned())
            .from("page");
        match self.projection {
            Projection::Targets => {
                select.columns([("page", ENTITY), ("page", VERSION)]);
            }
            Projection::VersionIds => {
                select.column(("page", VERSION));
            }
            Projection::CoverArtwork => {
                select.column(("page", ENTITY)).expr(Expr::cust(
                    super::super::lookup::has_cover_artwork("page._selected_entity_id"),
                ));
            }
            Projection::Mixed => unreachable!("mixed page uses a single cross-type order"),
            Projection::Rows => {
                // Entity pages choose their representative through the owner's
                // FK. Version pages must retain the explicitly selected source.
                let version = if self.entity {
                    ("media_items", "primary_version_id")
                } else {
                    ("page", VERSION)
                };
                select
                    .join_as(
                        JoinType::InnerJoin,
                        Catalog::Table,
                        "media_items",
                        Expr::col(("media_items", "id")).equals(("page", ENTITY)),
                    )
                    .join_as(
                        JoinType::InnerJoin,
                        MediaVersions,
                        "version",
                        Expr::col(("version", "id")).equals(version),
                    );
                apply_media_item_projection(
                    &mut select,
                    Alias::new("media_items"),
                    Alias::new("version"),
                    self.q.fields,
                );
                if self.window {
                    select.column(("page", WINDOW_COL));
                }
            }
        }
        self.sort_projected(&mut select, "page");
        select
    }
}

fn matching_targets(plan: &QueryPlan<'_>) -> SelectStatement {
    let mut targets = plan.filtered_select(false);
    if plan.entity {
        targets.columns([("media_items", "id"), ("media_items", "primary_version_id")]);
        return targets;
    }
    // Choose from rows that survived the rule, including version-level predicates.
    candidate_base_columns(&mut targets, plan);
    Query::select()
        .columns([ENTITY, VERSION])
        .from_subquery(
            version_representatives(targets, plan.q.collection_id.is_some()),
            "matched",
        )
        .take()
}

pub(super) async fn fetch_identifiers(
    db: &DatabaseConnection,
    plan: &QueryPlan<'_>,
) -> DbResult<ItemQueryExecution> {
    // Membership has no presentation order. Only virtual pool ranking can
    // select a different representative from the entity's primary version.
    if plan.projection == Projection::Targets && plan.virtual_pool().is_none() {
        let targets = matching_targets(plan);
        return Ok(ItemQueryExecution::Targets(
            fetch_values(db, &targets).await?,
        ));
    }
    let rows = if let Some(vr) = plan.bounded_virtual_pool() {
        db.query_all(&bounded_pool_page_select(plan, vr)).await
    } else if plan.collapse && !plan.entity {
        db.query_all_raw(collapsed_statement(plan)).await
    } else {
        db.query_all(&plan.page_select()).await
    }
    .map_err(orm_err)?;
    if plan.projection == Projection::CoverArtwork {
        Ok(ItemQueryExecution::CoverArtwork(
            rows.into_iter()
                .map(|row| row.try_get_many_by_index().map_err(orm_err))
                .collect::<DbResult<_>>()?,
        ))
    } else if plan.projection == Projection::Targets {
        Ok(ItemQueryExecution::Targets(
            rows.into_iter()
                .map(|row| row.try_get_many_by_index().map_err(orm_err))
                .collect::<DbResult<_>>()?,
        ))
    } else {
        Ok(ItemQueryExecution::VersionIds(
            rows.into_iter()
                .map(|row| row.try_get_by_index(0).map_err(orm_err))
                .collect::<DbResult<_>>()?,
        ))
    }
}

pub(super) async fn fetch_page(
    db: &DatabaseConnection,
    plan: &QueryPlan<'_>,
) -> DbResult<(Vec<MediaItemRow>, Option<i64>)> {
    let q = plan.q;
    if let Some((library_id, limit)) = can_use_latest_series_reverse_scan(q, &plan.sort, plan)
        && let Some(rows) =
            try_query_latest_series_reverse_scan(db, plan, library_id, limit).await?
    {
        return Ok((rows, None));
    }
    if can_use_date_played_desc_top_n(q, &plan.sort)
        && let (Some(uid), Some(limit)) = (q.user_id, plan.limit)
        && let Some(rows) = try_query_date_played_desc_top_n(db, plan, uid, limit).await?
    {
        return Ok((rows, None));
    }
    let fields = q.fields;
    let rows = if let Some(vr) = plan.bounded_virtual_pool() {
        let select = bounded_pool_page_select(plan, vr);
        if plan.window {
            return fetch_counted_media_items_from_select(db, &select, WINDOW_COL, fields).await;
        }
        fetch_media_items_from_select(db, &select, fields).await?
    } else if plan.collapse && !plan.entity {
        let stmt = collapsed_statement(plan);
        if plan.window {
            return fetch_counted_media_items_from_statement(db, stmt, WINDOW_COL, fields).await;
        }
        fetch_media_items_from_statement(db, stmt, fields).await?
    } else {
        let select = plan.page_select();
        if plan.window {
            return fetch_counted_media_items_from_select(db, &select, WINDOW_COL, fields).await;
        }
        fetch_media_items_from_select(db, &select, fields).await?
    };
    Ok((rows, None))
}

fn taxonomy_score(column: &'static str, pairs: &[(String, f32)]) -> Expr {
    let (names, weights): (Vec<String>, Vec<f32>) = pairs.iter().cloned().unzip();
    Expr::cust_with_values(format!(
        "COALESCE((SELECT SUM(tw.w)::double precision FROM unnest($1::text[], $2::real[]) AS tw(name, w)
         WHERE EXISTS (SELECT 1 FROM jsonb_array_elements(
             CASE WHEN jsonb_typeof(media_items.{column}) = 'array'
                  THEN media_items.{column} ELSE '[]'::jsonb END) AS entry(value)
             WHERE LOWER(BTRIM(
                 CASE WHEN jsonb_typeof(entry.value) = 'string' THEN entry.value #>> '{{}}'
                      WHEN jsonb_typeof(entry.value) = 'object' THEN COALESCE(entry.value->>'Name', entry.value->>'name', '')
                      ELSE '' END)) = tw.name)), 0.0::double precision)"
    ), [Value::from(names), Value::from(weights)])
}

fn random_hash(seed: &str) -> Expr {
    Expr::cust_with_values(
        "hashtextextended(media_items.id::text || ':' || $1, 0::bigint)",
        [seed.to_owned()],
    )
}

fn taste_score(vr: &VirtualLibraryQuery) -> Expr {
    let Some(profile) = &vr.taste_profile else {
        return Expr::cust("0.0::double precision");
    };
    if profile.seed_count == 0 {
        return Expr::cust(
            "COALESCE(media_items.community_rating::double precision, 0.0::double precision)",
        );
    }
    let mut score = Expr::cust(
        "COALESCE(media_items.community_rating::double precision, 6.0::double precision) * 0.5",
    );
    for (column, bucket) in [
        ("genres", &profile.top_genres),
        ("studios", &profile.top_studios),
        ("tags", &profile.top_tags),
    ] {
        if !bucket.is_empty() {
            score = score.add(taxonomy_score(column, bucket));
        }
    }
    if let Some(seed) = &vr.deterministic_random_seed {
        score = score.add(Expr::cust_with_expr(
            "(($1 & 1023)::double precision / 1024.0) * 1.5",
            random_hash(seed),
        ));
    }
    score
}

fn project_pool(select: &mut SelectStatement, vr: &VirtualLibraryQuery) {
    let pins = &vr.pinned_item_ids;
    if pins.is_empty() {
        select
            .expr_as(Expr::cust("1"), "_v_pin_rank")
            .expr_as(Expr::cust("2147483647"), "_v_pin_pos");
    } else {
        select.expr_as(Expr::cust_with_values(
            "CASE WHEN version.id = ANY($1) OR media_items.primary_version_id = ANY($2) THEN 0 ELSE 1 END",
            [pins.clone(),pins.clone()]), "_v_pin_rank")
            .expr_as(Expr::cust_with_values(
                "COALESCE(array_position($1, version.id), array_position($2, media_items.primary_version_id), 2147483647)",
                [pins.clone(),pins.clone()]), "_v_pin_pos");
    }
    select.expr_as(taste_score(vr), "_v_taste_score").expr_as(
        vr.deterministic_random_seed
            .as_deref()
            .map_or_else(|| Expr::cust("0::bigint"), random_hash),
        "_v_rand_hash",
    );
}

fn bind(values: &mut Values, value: impl Into<Value>) -> String {
    values.0.push(value.into());
    format!("${}", values.0.len())
}

fn candidate_base_columns(select: &mut SelectStatement, plan: &QueryPlan<'_>) {
    let group = if plan.collapse {
        plan.version_group()
    } else {
        "version.id"
    };
    select
        .expr_as(Expr::col(("media_items", "id")), ENTITY)
        .expr_as(
            Expr::col(("media_items", "date_created")),
            "_entity_date_created",
        )
        .expr_as(
            Expr::cust("CASE WHEN version.id = media_items.primary_version_id THEN 0 ELSE 1 END"),
            "_primary_rank",
        )
        .expr_as(Expr::col(("version", "id")), VERSION)
        .column(("version", "run_time_ticks"))
        .expr_as(Expr::cust(group), "_version_group");
}

fn candidate_columns(select: &mut SelectStatement, plan: &QueryPlan<'_>, lateral: bool) {
    candidate_base_columns(select, plan);
    for (i, term) in plan.terms.iter().enumerate().skip(usize::from(lateral)) {
        select.expr_as(
            plan.sort_expression(term),
            Alias::new(SqlSortTerm::alias(i)),
        );
    }
}

/// Builds the Stage 1 membership `ItemQuery` for a bounded virtual pool
/// (`vr.max_pool_items.is_some()`): physical sources + viewer ACL + configured
/// collection types + rule predicates + pins + configured membership ranking,
/// completely isolated from client filters and client presentation sorting.
fn build_bounded_pool_stage1_query(q: &ItemQuery, vr: &VirtualLibraryQuery) -> ItemQuery {
    let (item_type, item_types) = if let Some(pool_types) = vr
        .pool_item_types
        .as_ref()
        .filter(|types| !types.is_empty())
    {
        if pool_types.len() == 1 {
            (Some(pool_types[0].clone()), None)
        } else {
            (None, Some(pool_types.clone()))
        }
    } else {
        (q.item_type.clone(), q.item_types.clone())
    };
    ItemQuery {
        library_id: q.library_id,
        library_ids: q.library_ids.clone(),
        collection_id: q.collection_id,
        item_type,
        item_types,
        parental_rating_limit: q.parental_rating_limit,
        policy_blocked_tags: q.policy_blocked_tags.clone(),
        policy_tag_blocking_mode_inclusive: q.policy_tag_blocking_mode_inclusive,
        policy_extra_inclusive_tag_allowlists: q.policy_extra_inclusive_tag_allowlists.clone(),
        policy_block_unrated: q.policy_block_unrated,
        user_id: q.user_id,
        enable_pinyin_sort: q.enable_pinyin_sort,
        collapse_media_versions: true,
        group_virtual_pool_by_content: q.group_virtual_pool_by_content,
        sort_by: vr.pool_sort_by.clone().or_else(|| {
            (!vr.has_explicit_client_sort)
                .then(|| q.sort_by.clone())
                .flatten()
        }),
        sort_order: vr.pool_sort_order.clone().or_else(|| {
            (!vr.has_explicit_client_sort)
                .then(|| q.sort_order.clone())
                .flatten()
        }),
        virtual_rule: Some(vr.clone()),
        ..Default::default()
    }
}

/// Stage 1 (`bounded_pool` CTE): fixes the bounded virtual library's membership
/// and deterministic pool rank (`_pool_ord`) BEFORE any client filtering or
/// client presentation sorting is applied.
fn bounded_pool_subquery(q: &ItemQuery, vr: &VirtualLibraryQuery) -> SelectStatement {
    let pool_query = build_bounded_pool_stage1_query(q, vr);
    let fallback;
    let vr = if vr.deterministic_random_seed.is_none()
        && SortSpec::parse(
            pool_query.sort_by.as_deref(),
            pool_query.sort_order.as_deref(),
        )
        .has_random()
    {
        fallback = VirtualLibraryQuery {
            deterministic_random_seed: Some("bounded-pool".to_owned()),
            ..vr.clone()
        };
        &fallback
    } else {
        vr
    };
    let pool_plan = QueryPlan::new(&pool_query, Projection::Rows);
    let needs_pool_sort_terms =
        vr.taste_profile.is_none() && vr.deterministic_random_seed.is_none();

    let mut stage1 = pool_plan.filtered_select(needs_pool_sort_terms);
    if needs_pool_sort_terms {
        candidate_columns(&mut stage1, &pool_plan, false);
    } else {
        candidate_base_columns(&mut stage1, &pool_plan);
    }
    project_pool(&mut stage1, vr);

    let mut pool_all = Query::select();
    pool_all
        .distinct_on(["_version_group"])
        .column(Asterisk)
        .from_subquery(stage1, "version_candidates")
        .order_by("_version_group", sea_orm::Order::Asc);
    if q.group_virtual_pool_by_content {
        apply_virtual_pool_order(
            &mut pool_all,
            vr,
            &pool_plan.terms,
            pool_plan.sort.primary_direction,
        );
    } else {
        pool_all
            .order_by("_v_pin_rank", sea_orm::Order::Asc)
            .order_by("_v_pin_pos", sea_orm::Order::Asc)
            .order_by("_primary_rank", sea_orm::Order::Asc)
            .order_by_expr(Expr::cust(VERSION_PRIORITY), sea_orm::Order::Asc)
            .order_by(VERSION, sea_orm::Order::Asc);
    }

    let pool_rank = virtual_pool_order_sql(
        vr,
        &pool_plan.terms,
        "",
        pool_plan.sort.primary_direction.sql(),
    );
    let cap = vr.max_pool_items.map_or(0, |n| Ord::max(n, 0)) as u64;
    let mut bounded = Query::select();
    bounded
        .column(ENTITY)
        .column(VERSION)
        .expr_as(
            Expr::cust(format!("ROW_NUMBER() OVER (ORDER BY {pool_rank})")),
            "_pool_ord",
        )
        .from_subquery(pool_all, "pool_all");
    apply_virtual_pool_order(
        &mut bounded,
        vr,
        &pool_plan.terms,
        pool_plan.sort.primary_direction,
    );
    bounded.limit(cap);
    bounded
}

/// Stage 2 (`client_matches`): joins the fixed `bounded_pool` CTE to hydrate
/// only the minimal columns needed to evaluate client predicates and optional
/// client presentation sorting.
fn stage2_bounded_pool_matches(plan: &QueryPlan<'_>, use_client_sort: bool) -> SelectStatement {
    plan.select_matches(CandidateSource::BoundedPool, use_client_sort)
}

pub(super) fn bounded_pool_count_select(
    plan: &QueryPlan<'_>,
    vr: &VirtualLibraryQuery,
) -> SelectStatement {
    let bounded_cte = CommonTableExpression::new()
        .table_name("bounded_pool")
        .query(bounded_pool_subquery(plan.q, vr))
        .to_owned();
    let mut count = stage2_bounded_pool_matches(plan, false);
    count
        .expr(Func::count(Expr::col(Asterisk)))
        .with_cte(WithClause::new().cte(bounded_cte).to_owned());
    count
}

fn bounded_pool_page_select(plan: &QueryPlan<'_>, vr: &VirtualLibraryQuery) -> SelectStatement {
    let bounded_cte = CommonTableExpression::new()
        .table_name("bounded_pool")
        .query(bounded_pool_subquery(plan.q, vr))
        .to_owned();

    let reorder_by_ids = plan.q.ordered_ids().is_some();
    let has_non_empty_client_sort = plan.q.collection_id.is_none()
        || plan
            .q
            .sort_by
            .as_deref()
            .is_some_and(|v| !v.trim().is_empty());
    let use_client_sort =
        !reorder_by_ids && vr.has_explicit_client_sort && has_non_empty_client_sort;
    let mut page = stage2_bounded_pool_matches(plan, use_client_sort);
    page.expr_as(Expr::col(("bp", ENTITY)), ENTITY)
        .expr_as(Expr::col(("bp", VERSION)), VERSION);
    if reorder_by_ids {
        page.expr_as(Expr::col(("requested", "pos")), "_requested_pos")
            .order_by(("requested", "pos"), sea_orm::Order::Asc);
    } else if use_client_sort {
        for (i, term) in plan.terms.iter().enumerate() {
            let alias = Alias::new(SqlSortTerm::alias(i));
            let expr = plan.sort_expression(term);
            page.expr_as(expr, alias.clone());
            term.apply_order_to_select(&mut page, Expr::col(alias));
        }
        page.order_by(("bp", VERSION), plan.sort.primary_direction.sea_order());
    } else {
        page.expr_as(Expr::col(("bp", "_pool_ord")), "_pool_ord")
            .order_by(("bp", "_pool_ord"), sea_orm::Order::Asc);
    }
    if plan.window {
        page.expr(Expr::cust(WINDOW_SQL));
    }
    if plan.projection != Projection::Targets {
        page.offset(plan.start as u64);
        if let Some(limit) = plan.limit {
            page.limit(limit as u64);
        }
    }

    let page_cte = CommonTableExpression::new()
        .table_name("page")
        .query(page)
        .to_owned();

    let mut select = Query::select();
    select
        .with_cte(WithClause::new().cte(bounded_cte).cte(page_cte).to_owned())
        .from("page");
    match plan.projection {
        Projection::Targets => {
            select.columns([("page", ENTITY), ("page", VERSION)]);
        }
        Projection::VersionIds => {
            select.column(("page", VERSION));
        }
        Projection::CoverArtwork => {
            select.column(("page", ENTITY)).expr(Expr::cust(
                super::super::lookup::has_cover_artwork("page._selected_entity_id"),
            ));
        }
        Projection::Mixed => unreachable!("mixed page uses a single cross-type order"),
        Projection::Rows => {
            select
                .join_as(
                    JoinType::InnerJoin,
                    Catalog::Table,
                    "media_items",
                    Expr::col(("media_items", "id")).equals(("page", ENTITY)),
                )
                .join_as(
                    JoinType::InnerJoin,
                    MediaVersions,
                    "version",
                    Expr::col(("version", "id")).equals(("page", VERSION)),
                );
            apply_media_item_projection(
                &mut select,
                Alias::new("media_items"),
                Alias::new("version"),
                plan.q.fields,
            );
            if plan.window {
                select.column(("page", WINDOW_COL));
            }
        }
    }
    if reorder_by_ids {
        select.order_by(("page", "_requested_pos"), sea_orm::Order::Asc);
    } else if use_client_sort {
        apply_projected_sort_orders(
            &mut select,
            &plan.terms,
            Some(Alias::new("page")),
            Expr::col(("page", VERSION)),
            plan.sort.primary_direction,
        );
    } else {
        select.order_by(("page", "_pool_ord"), sea_orm::Order::Asc);
    }
    select
}

/// Builds a typed `SELECT media_items.id` subquery representing the canonical
/// entity membership of an unbounded pure virtual-library rule for SQL
/// semi-join pushdown.
pub(super) fn unbounded_virtual_entity_subquery(q: &ItemQuery) -> SelectStatement {
    let mut normalized = q.clone();
    normalized.normalize_types();
    let plan = QueryPlan::new(&normalized, Projection::Targets);
    let mut select = plan.filtered_select(false);
    select.column(("media_items", "id"));
    if normalized.force_empty {
        select.and_where(Expr::val(false));
    }
    select
}

pub(super) fn cover_membership(q: &ItemQuery, requested: Option<&[i64]>) -> SelectStatement {
    if let Some(rule) = q
        .virtual_rule
        .as_ref()
        .filter(|r| r.max_pool_items.is_some())
    {
        return Query::select()
            .column(ENTITY)
            .from_subquery(bounded_pool_subquery(q, rule), "cover_pool")
            .to_owned();
    }
    let mut select = unbounded_virtual_entity_subquery(q);
    if let Some(ids) = requested {
        select.and_where(crate::orm::alias_col_eq_any(
            Alias::new("media_items"),
            crate::entities::media_entities::Column::Id,
            ids.to_vec(),
        ));
    }
    select
}

const VERSION_PRIORITY: &str = "CASE WHEN run_time_ticks IS NULL THEN 1 ELSE 0 END";

/// One representative per entity (or per content_id for collections) before any
/// list sorting, count or union. Content-grouped lists align with collections,
/// playlists, and resume by selecting the earliest created entity first and
/// preferring its primary version.
pub(super) fn version_representatives(
    candidates: SelectStatement,
    group_by_content: bool,
) -> SelectStatement {
    let mut select = Query::select();
    select
        .distinct_on(["_version_group"])
        .column(sea_orm::sea_query::Asterisk)
        .from_subquery(candidates, "version_candidates")
        .order_by("_version_group", sea_orm::Order::Asc);
    if group_by_content {
        select
            .order_by("_entity_date_created", sea_orm::Order::Asc)
            .order_by(ENTITY, sea_orm::Order::Asc);
    }
    select
        .order_by("_primary_rank", sea_orm::Order::Asc)
        .order_by_expr(Expr::cust(VERSION_PRIORITY), sea_orm::Order::Asc)
        .order_by(VERSION, sea_orm::Order::Asc)
        .take()
}

fn representatives(sql: &str, order: &str) -> String {
    format!(
        "SELECT DISTINCT ON (_version_group) * FROM ({sql}) AS version_candidates
             ORDER BY _version_group, {order}"
    )
}

fn version_candidates(plan: &QueryPlan<'_>) -> SelectStatement {
    let mut candidates = plan.filtered_select(true);
    candidate_columns(&mut candidates, plan, false);
    candidates
}

/// Position the same episode representatives as an unpaged catalog browse.
/// Keep only keys and the zero-based client order for the anchor and page.
pub(in crate::repo::items) fn ranked_episodes(q: &ItemQuery) -> SelectStatement {
    let plan = QueryPlan::new(q, Projection::Targets);
    let candidates = if plan.entity {
        plan.ordered_page()
    } else {
        version_representatives(version_candidates(&plan), q.collection_id.is_some())
    };
    let order = projected_sort_order_parts(
        &plan.terms,
        "",
        plan.stable_id(),
        plan.sort.primary_direction.sql(),
    )
    .join(", ");
    Query::select()
        .columns([ENTITY, VERSION])
        .expr_as(
            Expr::cust(format!("ROW_NUMBER() OVER (ORDER BY {order}) - 1")),
            "pos",
        )
        .from_subquery(candidates, "episode_candidates")
        .take()
}

fn collapsed_statement(plan: &QueryPlan<'_>) -> Statement {
    let mut candidates = version_candidates(plan);
    let pool = plan.virtual_pool();
    // Select the virtual pool by its rule before applying client order.
    let reorder_pool = plan.q.virtual_rule.is_some() && plan.q.ordered_ids().is_some();
    if reorder_pool {
        candidates.expr_as(Expr::col(("requested", "pos")), "_requested_pos");
    }
    if let Some(vr) = pool {
        project_pool(&mut candidates, vr);
    } else {
        candidates = version_representatives(candidates, plan.q.collection_id.is_some());
    }
    let (sql, mut values) = candidates.build(PostgresQueryBuilder);
    let direction = plan.sort.primary_direction.sql();
    let order = |prefix| {
        if reorder_pool {
            return format!("{prefix}_requested_pos ASC");
        }
        if let Some(vr) = pool.filter(|vr| !vr.has_explicit_client_sort) {
            virtual_pool_order_sql(vr, &plan.terms, prefix, direction)
        } else {
            projected_sort_order_parts(&plan.terms, prefix, VERSION, direction).join(", ")
        }
    };
    let source = if let Some(vr) = pool {
        let rank = virtual_pool_order_sql(vr, &plan.terms, "", direction);
        // A BoxSet's cap counts distinct content. Choose its highest-ranked
        // copy before applying the cap, including an explicitly pinned copy.
        let groups = if plan.q.group_virtual_pool_by_content {
            representatives(&sql, &rank)
        } else {
            representatives(
                &sql,
                &format!(
                    "_v_pin_rank ASC, _v_pin_pos ASC, _primary_rank ASC, {VERSION_PRIORITY}, {VERSION} ASC"
                ),
            )
        };
        let cap = vr
            .max_pool_items
            .map(|n| format!(" LIMIT {}", bind(&mut values, Ord::max(n, 0))))
            .unwrap_or_default();
        format!("(SELECT * FROM ({groups}) AS pool_all ORDER BY {rank}{cap}) AS bounded_pool")
    } else {
        format!("({sql}) AS version_groups")
    };
    let count = if plan.window {
        format!(", {WINDOW_SQL}")
    } else {
        String::new()
    };
    let mut page = format!("SELECT *{count} FROM {source} ORDER BY {}", order(""));
    if plan.projection != Projection::Targets {
        page.push_str(&format!(" OFFSET {}", bind(&mut values, plan.start)));
        if let Some(n) = plan.limit {
            page.push_str(&format!(" LIMIT {}", bind(&mut values, n)));
        }
    }
    let output = match plan.projection {
        Projection::Targets => {
            "SELECT page._selected_entity_id, page._selected_version_id FROM page".to_owned()
        }
        Projection::VersionIds => "SELECT page._selected_version_id FROM page".to_owned(),
        Projection::CoverArtwork => format!(
            "SELECT page._selected_entity_id, {} FROM page",
            super::super::lookup::has_cover_artwork("page._selected_entity_id")
        ),
        Projection::Mixed => unreachable!("mixed page uses a single cross-type order"),
        Projection::Rows => {
            let cols = media_item_select_list_sql("media_items", "version", plan.q.fields);
            let count = if plan.window {
                ", page.__linlang_total_count"
            } else {
                ""
            };
            format!("SELECT {cols}{count} {PAGE_JOINS}")
        }
    };
    let sql = format!("WITH page AS ({page}) {output} ORDER BY {}", order("page."));
    // arch-guard: allow-raw-sql(PG19 DISTINCT ON representative ranking before bounded virtual pools and window totals)
    Statement::from_sql_and_values(DbBackend::Postgres, sql, values)
}

const MAX_DATE_PLAYED_TOP_N_WINDOW: i64 = 500;
/// Returns `true` when `q` can be satisfied by streaming the user's non-null
/// `last_played_date` rows from `idx_user_item_data_last_played` in descending
/// order instead of full-scanning all `media_versions` + `media_entities`.
pub(super) fn can_use_date_played_desc_top_n(q: &ItemQuery, sort_spec: &SortSpec) -> bool {
    if q.force_empty
        || q.user_id.is_none()
        || q.ordered_ids().is_some()
        || !q.skip_total_count
        || q.virtual_rule.is_some()
        || q.is_played == Some(false)
        || q.is_resumable.is_some()
    {
        return false;
    }
    if sort_spec.primary_key() != SortKey::DatePlayed
        || !sort_spec.primary_direction.is_descending()
        || sort_spec.has_random()
        // The lateral play-history probe must not aggregate all episodes per row.
        || sort_spec.clauses.iter().any(|c| c.key == SortKey::DateLastContentAdded)
    {
        return false;
    }
    effective_item_query_limit(q).is_some_and(|lim| {
        lim > 0 && Ord::max(q.start_index, 0).saturating_add(lim) <= MAX_DATE_PLAYED_TOP_N_WINDOW
    })
}

fn build_date_played_desc_top_n_query(plan: &QueryPlan<'_>, uid: Uuid, limit: i64) -> Statement {
    let q = plan.q;
    let folders = filters::item_query_can_include_tv_folder(q);
    // DatePlayed drives this lateral query from the outer user data row.
    let joins = plan.required_joins(CandidateSource::Catalog, true);
    let mut candidates = plan.source(CandidateSource::Catalog, &joins);
    if joins.episode_dates {
        plan.join_episode_dates(&mut candidates);
    }
    candidate_columns(&mut candidates, plan, true);
    candidates
        .and_where(
            Expr::col(("media_items", "content_id")).equals(("sort_user_data", "content_id")),
        )
        .cond_where(filters::build_item_where_condition(plan));
    if q.is_played == Some(true) && folders {
        candidates.and_where(filters::played_condition(plan, uid));
    }
    let (matched, mut values) =
        version_representatives(candidates, q.collection_id.is_some()).build(PostgresQueryBuilder);
    let user = bind(&mut values, uid);
    let mut flags = String::new();
    if q.is_played == Some(true) && !folders {
        flags.push_str(" AND sort_user_data.played = TRUE");
    }
    if let Some(favorite) = q.is_favorite {
        flags.push_str(if favorite {
            " AND sort_user_data.is_favorite = TRUE"
        } else {
            " AND sort_user_data.is_favorite = FALSE"
        });
    }

    // The probe excludes NULL dates, allowing the DESC index to stream rows.
    let mut keys = String::new();
    let mut order = vec!["sort_user_data.last_played_date DESC".to_owned()];
    for (i, term) in plan.terms.iter().enumerate().skip(1) {
        let key = format!("matched.{}", SqlSortTerm::alias(i));
        keys.push_str(&format!(", {key}"));
        order.push(term.order_by_expr(&key));
    }
    order.push("matched._selected_version_id DESC".to_owned());
    let inner = order.join(", ");
    let outer = projected_sort_order_parts(&plan.terms, "page.", VERSION, "DESC").join(", ");
    let offset = bind(&mut values, plan.start);
    let limit = bind(&mut values, limit);
    let cols = media_item_select_list_sql("media_items", "version", q.fields);
    let sql = format!("WITH page AS (
          SELECT matched._selected_version_id, sort_user_data.last_played_date AS _sort_0{keys}
          FROM user_item_data AS sort_user_data CROSS JOIN LATERAL ({matched}) AS matched
          WHERE sort_user_data.user_id = {user} AND sort_user_data.last_played_date IS NOT NULL{flags}
          ORDER BY {inner} OFFSET {offset} LIMIT {limit}
        ) SELECT {cols} {PAGE_JOINS} ORDER BY {outer}");
    // arch-guard: allow-raw-sql(PG19 CROSS JOIN LATERAL top-N probe over descending playback dates and DISTINCT ON groups)
    Statement::from_sql_and_values(DbBackend::Postgres, sql, values)
}

async fn try_query_date_played_desc_top_n(
    db: &DatabaseConnection,
    plan: &QueryPlan<'_>,
    uid: Uuid,
    limit: i64,
) -> DbResult<Option<Vec<MediaItemRow>>> {
    let stmt = build_date_played_desc_top_n_query(plan, uid, limit);
    let rows = fetch_media_items_from_statement(db, stmt, plan.q.fields).await?;
    if rows.len() >= limit as usize {
        return Ok(Some(rows));
    }
    if plan.q.is_played == Some(true) && !filters::item_query_can_include_tv_folder(plan.q) {
        let missing_dates = Query::select()
            .expr(Expr::cust("1"))
            .from(UserItemData)
            .and_where(Expr::col("user_id").eq(uid))
            .and_where(Expr::cust("played = TRUE"))
            .and_where(Expr::col("last_played_date").is_null())
            .limit(1)
            .take();
        if db
            .query_one(&missing_dates)
            .await
            .map_err(orm_err)?
            .is_none()
        {
            return Ok(Some(rows));
        }
    }
    // Rows with NULL dates can still fill the page. Use the general ordering.
    Ok(None)
}

const LATEST_SERIES_REVERSE_MAX_LIMIT: i64 = 64;
const LATEST_SERIES_REVERSE_EPISODE_WINDOW: i64 = 2048;
const LATEST_SERIES_REVERSE_EMPTY_SERIES_WINDOW: i64 = 256;

fn single_library_id(q: &ItemQuery) -> Option<i64> {
    match (q.library_id, q.library_ids.as_deref()) {
        (Some(id), Some(visible)) if visible.contains(&id) => Some(id),
        (Some(id), None) => Some(id),
        (None, Some([id])) => Some(*id),
        _ => None,
    }
}

fn is_series_only_query(q: &ItemQuery) -> bool {
    if q.exclude_item_types
        .as_deref()
        .is_some_and(|ex| ex.iter().any(|t| t == "Series"))
    {
        return false;
    }
    match (q.item_types.as_deref(), q.item_type.as_deref()) {
        (Some([only]), _) => only == "Series",
        (None, Some("Series")) => true,
        _ => false,
    }
}

/// Returns `(library_id, limit)` when a Latest Series query can safely try a
/// bounded reverse scan over `media_entities_recent_episodes_idx` (plus an
/// exact check for empty Series via `media_entities_library_type_created_idx`),
/// falling back cleanly to the dynamic `latest_per_series` query whenever the
/// bounded window cannot mathematically prove completeness.
pub(super) fn can_use_latest_series_reverse_scan(
    q: &ItemQuery,
    sort_spec: &SortSpec,
    plan: &QueryPlan<'_>,
) -> Option<(i64, i64)> {
    if q.force_empty
        || !q.skip_total_count
        || !plan.entity
        || plan.start != 0
        || !is_series_only_query(q)
        || filters::has_extra_filters(q)
        || q.series_id.is_some()
        || q.season_id.is_some()
        || q.parent_index_number.is_some()
        || q.is_folder.is_some()
        || filters::visibility(q).is_restricted()
        || !q.policy_extra_inclusive_tag_allowlists.is_empty()
    {
        return None;
    }
    let limit = plan
        .limit
        .filter(|&lim| (1..=LATEST_SERIES_REVERSE_MAX_LIMIT).contains(&lim))?;
    let library_id = single_library_id(q)?;
    let valid_sort = match sort_spec.clauses.as_slice() {
        [first] => first.key == SortKey::DateLastContentAdded && first.direction.is_descending(),
        [first, second] => {
            first.key == SortKey::DateLastContentAdded
                && first.direction.is_descending()
                && second.key == SortKey::DateCreated
                && second.direction.is_descending()
        }
        _ => false,
    };
    valid_sort.then_some((library_id, limit))
}

fn build_latest_series_reverse_scan_query(
    plan: &QueryPlan<'_>,
    library_id: i64,
    limit: i64,
    episode_window: i64,
    empty_series_window: i64,
) -> Statement {
    let (inner_order, outer_order) = if plan.sort.clauses.len() == 2 {
        (
            "effective_date DESC, own_date_created DESC, entity_id DESC",
            "page.effective_date DESC, page.own_date_created DESC, page.entity_id DESC",
        )
    } else {
        (
            "effective_date DESC, entity_id DESC",
            "page.effective_date DESC, page.entity_id DESC",
        )
    };
    let cols = media_item_select_list_sql("media_items", "version", plan.q.fields);
    let sql = format!(
        r#"WITH recent_episodes AS MATERIALIZED (
               SELECT ep.date_created, ep.tv_parent_id, ep.tv_parent_type
                 FROM media_entities ep
                WHERE ep.library_id = $1
                  AND ep.type = 'Episode'
                  AND ep.primary_version_id IS NOT NULL
                ORDER BY ep.date_created DESC, ep.primary_version_id DESC
                LIMIT $2
           ),
           ep_stats AS (
               SELECT COUNT(*)::BIGINT AS scanned_count,
                      MIN(date_created) AS oldest_ep_date
                 FROM recent_episodes
           ),
           parent_latest AS (
               SELECT ep.tv_parent_type,
                      ep.tv_parent_id,
                      MAX(ep.date_created) AS latest_ep_date
                 FROM recent_episodes ep
                GROUP BY ep.tv_parent_type, ep.tv_parent_id
           ),
           series_from_eps AS (
               SELECT CASE pl.tv_parent_type
                          WHEN 'Series' THEN pl.tv_parent_id
                          WHEN 'Season' THEN season.tv_parent_id
                      END AS series_entity_id,
                      MAX(pl.latest_ep_date) AS latest_ep_date
                 FROM parent_latest pl
                 LEFT JOIN media_entities season
                   ON pl.tv_parent_type = 'Season'
                  AND season.id = pl.tv_parent_id
                  AND season.library_id = $1
                  AND season.type = 'Season'
                GROUP BY 1
           ),
           ep_series AS MATERIALIZED (
               SELECT s.id AS entity_id,
                      s.primary_version_id,
                      s.date_created AS own_date_created,
                      se.latest_ep_date AS effective_date
                 FROM series_from_eps se
                 JOIN media_entities s
                   ON s.id = se.series_entity_id
                  AND s.library_id = $1
                  AND s.type = 'Series'
                  AND s.primary_version_id IS NOT NULL
           ),
           ep_cutoff AS (
               SELECT (
                   SELECT effective_date
                     FROM ep_series
                    ORDER BY {inner_order}
                    OFFSET ($3 - 1)
                    LIMIT 1
               ) AS min_needed_date
           ),
           empty_series_candidates AS MATERIALIZED (
               SELECT s.id AS entity_id,
                      s.primary_version_id,
                      s.date_created AS own_date_created,
                      s.date_created AS effective_date
                 FROM media_entities s
                 CROSS JOIN ep_stats
                 CROSS JOIN ep_cutoff
                WHERE s.library_id = $1
                  AND s.type = 'Series'
                  AND s.primary_version_id IS NOT NULL
                  AND s.date_created >= GREATEST(
                      COALESCE(ep_cutoff.min_needed_date, '-infinity'::timestamptz),
                      CASE WHEN ep_stats.scanned_count < $2
                           THEN '-infinity'::timestamptz
                           ELSE ep_stats.oldest_ep_date
                      END
                  )
                  AND (ep_stats.scanned_count < $2 OR s.date_created > ep_stats.oldest_ep_date)
                  AND NOT EXISTS (
                      SELECT 1 FROM ep_series es WHERE es.entity_id = s.id
                  )
                ORDER BY s.date_created DESC, s.id DESC
                LIMIT $4
           ),
           empty_stats AS (
               SELECT COUNT(*)::BIGINT AS scanned_count,
                      MIN(effective_date) AS oldest_candidate_date
                 FROM empty_series_candidates
           ),
           empty_series AS (
               SELECT c.entity_id,
                      c.primary_version_id,
                      c.own_date_created,
                      c.effective_date
                 FROM empty_series_candidates c
                 CROSS JOIN ep_stats
                 LEFT JOIN LATERAL (
                     SELECT 1 AS has_ep
                       FROM media_entities ep
                      WHERE ep_stats.scanned_count >= $2
                        AND ep.type = 'Episode'
                        AND ep.primary_version_id IS NOT NULL
                        AND ep.tv_parent_id = c.entity_id
                      LIMIT 1
                 ) direct_ep ON TRUE
                 LEFT JOIN LATERAL (
                     SELECT 1 AS has_ep
                       FROM media_entities sn
                       JOIN LATERAL (
                           SELECT 1
                             FROM media_entities ep
                            WHERE ep.type = 'Episode'
                              AND ep.primary_version_id IS NOT NULL
                              AND ep.tv_parent_id = sn.id
                            LIMIT 1
                       ) sep ON TRUE
                      WHERE ep_stats.scanned_count >= $2
                        AND direct_ep.has_ep IS NULL
                        AND sn.tv_parent_id = c.entity_id
                        AND sn.type = 'Season'
                      LIMIT 1
                 ) season_ep ON TRUE
                WHERE direct_ep.has_ep IS NULL
                  AND season_ep.has_ep IS NULL
                ORDER BY c.own_date_created DESC, c.entity_id DESC
                LIMIT $3
           ),
           merged AS (
               SELECT entity_id, primary_version_id, own_date_created, effective_date
                 FROM ep_series
               UNION ALL
               SELECT entity_id, primary_version_id, own_date_created, effective_date
                 FROM empty_series
           ),
           page AS (
               SELECT entity_id, primary_version_id, own_date_created, effective_date
                 FROM merged
                ORDER BY {inner_order}
                LIMIT $3
           )
           SELECT {cols},
                  ((ep_stats.scanned_count < $2
                    OR (COUNT(*) OVER () >= $3
                        AND MIN(page.effective_date) OVER () > ep_stats.oldest_ep_date))
                   AND (empty_stats.scanned_count < $4
                    OR (COUNT(*) OVER () >= $3
                        AND MIN(page.effective_date) OVER () > empty_stats.oldest_candidate_date))) AS __linlang_reverse_proven
             FROM page
             CROSS JOIN ep_stats
             CROSS JOIN empty_stats
             JOIN catalog_entries media_items ON media_items.id = page.entity_id
             JOIN media_versions version ON version.id = page.primary_version_id
            ORDER BY {outer_order}"#
    );
    // arch-guard: allow-raw-sql(Bounded reverse episode scan for single-library unrestricted Series Latest with exactness proof)
    Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [
            library_id.into(),
            episode_window.into(),
            limit.into(),
            empty_series_window.into(),
        ],
    )
}

async fn try_query_latest_series_reverse_scan(
    db: &DatabaseConnection,
    plan: &QueryPlan<'_>,
    library_id: i64,
    limit: i64,
) -> DbResult<Option<Vec<MediaItemRow>>> {
    let stmt = build_latest_series_reverse_scan_query(
        plan,
        library_id,
        limit,
        LATEST_SERIES_REVERSE_EPISODE_WINDOW,
        LATEST_SERIES_REVERSE_EMPTY_SERIES_WINDOW,
    );
    let rows = db.query_all_raw(stmt).await.map_err(orm_err)?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let proven: bool = first
        .try_get("", "__linlang_reverse_proven")
        .map_err(orm_err)?;
    if !proven {
        return Ok(None);
    }
    let decoded = rows
        .iter()
        .map(|row| decode_media_item_row(row, plan.q.fields))
        .collect::<DbResult<Vec<_>>>()?;
    Ok(Some(decoded))
}

// A show can own episodes directly and through its seasons. The latest
// visible, playable episode per direct parent suffices for both the show and
// the season.
fn latest_per_series(q: &ItemQuery) -> SelectStatement {
    let newest = Query::select()
        .column(("ep", "date_created"))
        .from_as(MediaEntities, "ep")
        .and_where(Expr::cust("ep.type = 'Episode'"))
        .and_where(Expr::col(("ep", "tv_parent_id")).equals(("folder", "id")))
        .and_where(Expr::cust("ep.primary_version_id IS NOT NULL"))
        .cond_where(seaorm_visibility_condition("ep", filters::visibility(q)))
        .order_by(("ep", "date_created"), sea_orm::Order::Desc)
        .limit(1)
        .take();
    let target = if q.can_include_type("Season") {
        Expr::cust("unnest(array_remove(ARRAY[folder.id, folder.tv_parent_id], NULL))")
    } else {
        Func::coalesce([
            Expr::col(("folder", "tv_parent_id")),
            Expr::col(("folder", "id")),
        ])
        .into()
    };
    let mut query = Query::select();
    query
        .expr_as(target, "folder_id")
        .expr_as(Func::max(Expr::col(("newest", "date_created"))), "latest")
        .from_as(MediaEntities, "folder")
        .join_lateral(JoinType::InnerJoin, newest, "newest", Expr::cust("TRUE"))
        .and_where(Expr::cust("folder.type IN ('Series', 'Season')"))
        .cond_where(filters::library_scope("folder", q));
    if let Some(series_id) = q.series_id {
        query.and_where(Expr::cust_with_values(
            "folder.id IN (SELECT parent_entity_id FROM tv_folder_scope WHERE folder_id = $1 AND folder_type = 'Series')",
            [series_id],
        ));
    }
    if q.virtual_rule.is_none()
        && let Some(ids) = q.ids.as_deref().filter(|ids| !ids.is_empty())
    {
        query.and_where(Expr::cust_with_values(
            "(folder.primary_version_id = ANY($1) OR folder.tv_parent_id IN (SELECT v.entity_id FROM media_versions v WHERE v.id = ANY($2)))",
            [ids.to_vec(), ids.to_vec()],
        ));
    }
    query.group_by_col("folder_id").take()
}

#[cfg(test)]
mod tests {
    use super::super::version_group_sql;
    use super::*;

    #[test]
    fn uncapped_pinned_cover_checks_probe_requested_entities_inside_the_rule() {
        let query = ItemQuery {
            item_type: Some("Movie".into()),
            library_ids: Some(vec![5]),
            collapse_media_versions: true,
            virtual_rule: Some(VirtualLibraryQuery {
                pinned_item_ids: vec![42],
                rule_min_community_rating: Some(9.9),
                ..Default::default()
            }),
            ..Default::default()
        };
        let sql = DbBackend::Postgres
            .build(&query.cover_membership(Some(&[7, 8])))
            .sql
            .replace('"', "")
            .to_ascii_lowercase();
        assert!(sql.contains("media_items.id = any"), "{sql}");
        assert!(sql.contains("primary_version_id = any"), "{sql}");
        assert!(
            sql.contains(" or ") && sql.contains("community_rating"),
            "{sql}"
        );
        assert!(
            !sql.contains("order by") && !sql.contains("cover_pool"),
            "{sql}"
        );
    }

    #[test]
    fn client_predicates_and_sort_only_joins_are_shared_across_page_and_count() {
        let q = ItemQuery {
            item_type: Some("Movie".into()),
            name_contains: Some("dune".into()),
            is_hd: Some(true),
            tags: Some(vec!["drama".into()]),
            is_favorite: Some(true),
            user_id: Some(Uuid::nil()),
            sort_by: Some("DatePlayed".into()),
            ..Default::default()
        };
        let plan = QueryPlan::new(&q, Projection::Rows);
        for sorting in [false, true] {
            let sql = |stmt: SelectStatement| DbBackend::Postgres.build(&stmt).sql.replace('"', "");
            let ordinary = sql(plan.filtered_select(sorting));
            let bounded = sql(stage2_bounded_pool_matches(&plan, sorting));
            for stmt in [ordinary, bounded] {
                for token in [
                    "version.width",
                    "media_items.tags",
                    "search_text",
                    "is_favorite",
                ] {
                    assert!(stmt.contains(token), "{stmt}");
                }
                assert_eq!(stmt.contains("sort_user_data"), sorting);
            }
        }
    }

    #[test]
    fn ordinary_and_bounded_counts_keep_predicate_joins_and_drop_sort_joins() {
        let mut q = ItemQuery {
            parent_id: Some(5),
            user_id: Some(Uuid::nil()),
            sort_by: Some("DateLastContentAdded,DatePlayed".into()),
            is_hd: Some(true),
            is_favorite: Some(true),
            item_type: Some("Series".into()),
            ..Default::default()
        };
        let sql = |stmt: SelectStatement| DbBackend::Postgres.build(&stmt).sql.replace('"', "");
        let ordinary = QueryPlan::new(&q, Projection::Rows);
        let rows = sql(ordinary.filtered_select(true));
        let count = sql(super::super::counts::count_select(&ordinary));
        let rule = VirtualLibraryQuery {
            max_pool_items: Some(50),
            pool_sort_by: Some("SortName".into()),
            has_explicit_client_sort: true,
            pool_item_types: Some(vec!["Series".into()]),
            ..Default::default()
        };
        q.virtual_rule = Some(rule.clone());
        let plan = QueryPlan::new(&q, Projection::Rows);
        assert!(plan.filtered_pool.is_some());
        let bounded_rows = sql(bounded_pool_page_select(&plan, &rule));
        let bounded_count = sql(bounded_pool_count_select(&plan, &rule));
        for (stmt, sorted) in [
            (rows, true),
            (count, false),
            (bounded_rows, true),
            (bounded_count, false),
        ] {
            for key in [
                "catalog_entries",
                "parent_id",
                "version.width",
                "is_favorite",
                "media_versions",
            ] {
                assert!(stmt.contains(key), "{stmt}");
            }
            assert_eq!(stmt.contains("sort_user_data"), sorted, "{stmt}");
            assert_eq!(stmt.contains("episode_dates"), sorted, "{stmt}");
        }
    }

    #[test]
    fn only_matching_versions_can_represent_a_rule_and_random_caps_are_stable() {
        let mut rule = VirtualLibraryQuery {
            min_video_width: Some(3800),
            ..Default::default()
        };
        let q = ItemQuery {
            item_type: Some("Movie".into()),
            collapse_media_versions: true,
            virtual_rule: Some(rule.clone()),
            ..Default::default()
        };
        let plan = QueryPlan::new(&q, Projection::Targets);
        let sql = DbBackend::Postgres
            .build(&matching_targets(&plan))
            .sql
            .replace('"', "");
        assert!(
            sql.contains("version.width") && sql.contains("_primary_rank ASC"),
            "{sql}"
        );
        assert!(!sql.contains("COALESCE(media_items.primary_version_id, version.id)"));
        rule.max_pool_items = Some(5);
        rule.pool_sort_by = Some("Random".into());
        let sql = DbBackend::Postgres
            .build(&bounded_pool_subquery(&q, &rule))
            .sql;
        assert!(
            sql.contains("hashtextextended") && !sql.contains("RANDOM()"),
            "{sql}"
        );
    }

    #[test]
    fn ordinary_catalog_pages_expand_profiles_only_after_selecting_ids() {
        let q = ItemQuery {
            item_type: Some("Movie".into()),
            library_id: Some(12),
            collapse_media_versions: true,
            sort_by: Some("SortName".into()),
            ..Default::default()
        };
        let source = |q: &ItemQuery, sort| {
            let plan = QueryPlan::new(q, Projection::Rows);
            DbBackend::Postgres
                .build(&plan.filtered_select(sort))
                .sql
                .replace('"', "")
        };
        for sort in [false, true] {
            assert!(source(&q, sort).contains("FROM media_entities AS media_items"));
            let parent = ItemQuery {
                parent_id: Some(10),
                ..q.clone()
            };
            assert!(source(&parent, sort).contains("FROM catalog_entries AS media_items"));
        }
    }

    #[test]
    fn latest_groups_episodes_once_only_for_ordered_tv_pages() {
        let mut q = ItemQuery {
            item_types: Some(vec!["Movie".into(), "Series".into()]),
            sort_by: Some("DateLastContentAdded,DateCreated".into()),
            sort_order: Some("Descending".into()),
            collapse_media_versions: true,
            skip_total_count: true,
            limit: Some(20),
            ..Default::default()
        };
        let build =
            |select: SelectStatement| DbBackend::Postgres.build(&select).sql.replace('"', "");
        for library in [None, Some(14)] {
            q.library_id = library;
            let plan = QueryPlan::new(&q, Projection::Rows);
            let sql = build(plan.ordered_page());
            assert!(sql.contains("ep.tv_parent_id = folder.id"), "{sql}");
            assert!(sql.contains("ORDER BY ep.date_created DESC LIMIT"), "{sql}");
            assert!(sql.contains("GROUP BY folder_id"));
            assert!(sql.contains("COALESCE(episode_dates.latest, media_items.date_created)"));
            assert!(!build(plan.filtered_select(false)).contains("episode_dates"));
        }

        q.item_types = Some(vec!["Movie".into(), "Episode".into()]);
        let flat = build(QueryPlan::new(&q, Projection::Rows).ordered_page());
        assert!(!flat.contains("episode_dates"));
        assert!(flat.contains("media_items.date_created DESC"));

        q.item_types = Some(vec!["Season".into()]);
        q.user_id = Some(Uuid::new_v4());
        q.sort_by = Some("DatePlayed,DateLastMediaAdded".into());
        let plan = QueryPlan::new(&q, Projection::Rows);
        assert!(!can_use_date_played_desc_top_n(&q, &plan.sort));
        assert!(build(plan.ordered_page()).contains("episode_dates"));
    }

    #[test]
    fn entity_page_keeps_order_and_slice_on_the_same_select() {
        let query = ItemQuery {
            item_type: Some("Movie".into()),
            library_id: Some(7),
            sort_by: Some("DateCreated".into()),
            sort_order: Some("Descending".into()),
            start_index: 40,
            limit: Some(10),
            collapse_media_versions: true,
            fields: crate::repo::items::MediaItemFields::BASIC,
            ..Default::default()
        };
        let plan = QueryPlan::new(&query, Projection::Rows);
        let stmt = DbBackend::Postgres.build(&plan.page_select());
        let sql = stmt.sql.replace('"', "");
        assert!(sql.contains("media_items.type = 'Movie'"));
        assert!(
            sql.contains(
                "ORDER BY media_items.date_created DESC, media_items.id DESC LIMIT $2 OFFSET $3"
            ),
            "{sql}"
        );
        assert!(stmt.to_string().contains("LIMIT 10 OFFSET 40"));
        assert!(!sql.contains("NULLS LAST"));
        assert!(!sql.contains("version.media_sources"));
    }

    #[test]
    fn version_filters_keep_partial_index_predicates_literal() {
        let query = ItemQuery {
            item_types: Some(vec!["Series".into(), "Episode".into(), "Movie".into()]),
            user_id: Some(Uuid::nil()),
            is_resumable: Some(true),
            has_subtitles: Some(true),
            policy_blocked_tags: Some(vec!["Family".into()]),
            policy_tag_blocking_mode_inclusive: true,
            ..Default::default()
        };
        let plan = QueryPlan::new(&query, Projection::VersionIds);
        let sql = DbBackend::Postgres
            .build(&plan.page_select())
            .sql
            .replace('"', "");
        for predicate in [
            "media_items.type IN ('Movie', 'Series', 'Episode')",
            "version.has_subtitles = TRUE",
            "jsonb_typeof(media_items.tags) = 'array' AND media_items.tags <> '[]'::jsonb",
            "user_data.playback_position_ticks > 0",
            "user_data.played = FALSE",
            "user_data.hide_from_resume = FALSE",
        ] {
            assert!(sql.contains(predicate), "{predicate} missing from {sql}");
        }
    }

    #[test]
    fn date_played_desc_top_n_eligibility_and_sql_shape() {
        let uid = Uuid::nil();
        let mut q = ItemQuery {
            user_id: Some(uid),
            library_ids: Some(vec![10, 20]),
            item_types: Some(vec!["Movie".into(), "Episode".into()]),
            sort_by: Some("DatePlayed".into()),
            sort_order: Some("Descending".into()),
            collapse_media_versions: true,
            skip_total_count: true,
            start_index: 0,
            limit: Some(1),
            ..Default::default()
        };
        let sort_spec = SortSpec::parse(q.sort_by.as_deref(), q.sort_order.as_deref());
        assert!(can_use_date_played_desc_top_n(&q, &sort_spec));

        // CapyPlayer-style query builds index-driven user_item_data LATERAL SQL.
        let plan = QueryPlan::new(&q, Projection::Rows);
        let sql = build_date_played_desc_top_n_query(&plan, uid, 1).sql;
        assert!(sql.contains("FROM user_item_data AS sort_user_data CROSS JOIN LATERAL"));
        assert!(sql.contains("sort_user_data.last_played_date IS NOT NULL"));
        assert!(sql.contains(
            "ORDER BY sort_user_data.last_played_date DESC, matched._selected_version_id DESC"
        ));

        // Rejects ascending, missing user_id, total-count required, window > 500,
        // IsPlayed=false, IsResumable, and VirtualLibraryQuery.
        let asc_spec = SortSpec::parse(Some("DatePlayed"), Some("Ascending"));
        assert!(!can_use_date_played_desc_top_n(&q, &asc_spec));

        let mut no_user = q.clone();
        no_user.user_id = None;
        assert!(!can_use_date_played_desc_top_n(&no_user, &sort_spec));

        let mut with_total = q.clone();
        with_total.skip_total_count = false;
        assert!(!can_use_date_played_desc_top_n(&with_total, &sort_spec));

        let mut over_window = q.clone();
        over_window.start_index = 490;
        over_window.limit = Some(20);
        assert!(!can_use_date_played_desc_top_n(&over_window, &sort_spec));

        let mut unplayed = q.clone();
        unplayed.is_played = Some(false);
        assert!(!can_use_date_played_desc_top_n(&unplayed, &sort_spec));

        let mut resumable = q.clone();
        resumable.is_resumable = Some(true);
        assert!(!can_use_date_played_desc_top_n(&resumable, &sort_spec));

        q.virtual_rule = Some(VirtualLibraryQuery::default());
        assert!(!can_use_date_played_desc_top_n(&q, &sort_spec));
    }

    #[test]
    fn version_group_negates_entity_ids_to_prevent_version_id_collision() {
        assert_eq!(version_group_sql(true, true, false), "member.content_id");

        let collapsed = version_group_sql(false, true, false);
        assert!(collapsed.contains("THEN -media_items.id"));
        assert!(collapsed.contains("ELSE version.id END"));
        assert!(!collapsed.contains("THEN media_items.id"));

        let uncollapsed = version_group_sql(false, false, false);
        assert!(uncollapsed.contains("THEN -media_items.id"));
        assert!(uncollapsed.contains("ELSE version.id END"));
        assert!(!uncollapsed.contains("THEN media_items.id"));

        let uid = Uuid::nil();
        let q = ItemQuery {
            user_id: Some(uid),
            library_ids: Some(vec![10]),
            item_types: Some(vec!["Movie".into(), "Video".into()]),
            sort_by: Some("DatePlayed".into()),
            sort_order: Some("Descending".into()),
            collapse_media_versions: true,
            skip_total_count: true,
            start_index: 0,
            limit: Some(5),
            ..Default::default()
        };

        let plan = QueryPlan::new(&q, Projection::Rows);
        let sql = build_date_played_desc_top_n_query(&plan, uid, 5)
            .sql
            .replace('"', "");
        assert!(sql.contains("THEN -media_items.id"));
        assert!(sql.contains("ELSE version.id END AS _version_group"));
    }

    #[test]
    fn non_null_date_created_sort_matches_client_browse() {
        let date_created_desc = SortSpec::parse(Some("DateCreated"), Some("Descending"));
        let terms = date_created_desc.sql_terms(false, &ItemQuery::default());
        assert_eq!(terms.len(), 1);
        let projected = projected_sort_order_parts(&terms, "page.", "_selected_entity_id", "DESC");
        assert_eq!(
            projected,
            vec![
                "page._sort_0 DESC".to_string(),
                "page._selected_entity_id DESC".to_string(),
            ],
            "NOT NULL date_created sort must omit NULLS LAST so B-tree DESC indexes match"
        );
    }

    #[test]
    fn latest_series_reverse_scan_requires_entity_mode_and_bounds_empty_series_candidates() {
        let base = ItemQuery {
            item_type: Some("Series".into()),
            library_id: Some(12),
            sort_by: Some("DateLastContentAdded,DateCreated".into()),
            sort_order: Some("Descending".into()),
            collapse_media_versions: true,
            skip_total_count: true,
            limit: Some(20),
            ..Default::default()
        };
        let plan = QueryPlan::new(&base, Projection::Rows);
        assert!(plan.entity);
        assert_eq!(
            can_use_latest_series_reverse_scan(&base, &plan.sort, &plan),
            Some((12, 20))
        );

        // Uncollapsed Series query sets `plan.collapse = true` (hierarchy) but `plan.entity = false`.
        // Reverse scan MUST be disabled so physical non-synthetic versions are never silently collapsed.
        let uncollapsed = ItemQuery {
            collapse_media_versions: false,
            ..base.clone()
        };
        let uncollapsed_plan = QueryPlan::new(&uncollapsed, Projection::Rows);
        assert!(uncollapsed_plan.collapse);
        assert!(!uncollapsed_plan.entity);
        assert_eq!(
            can_use_latest_series_reverse_scan(
                &uncollapsed,
                &uncollapsed_plan.sort,
                &uncollapsed_plan
            ),
            None
        );

        let stmt = build_latest_series_reverse_scan_query(
            &plan,
            12,
            20,
            LATEST_SERIES_REVERSE_EPISODE_WINDOW,
            LATEST_SERIES_REVERSE_EMPTY_SERIES_WINDOW,
        );
        assert!(stmt.sql.contains("LIMIT $4"));
        assert!(stmt.sql.contains("empty_stats AS"));
        assert!(stmt.sql.contains("empty_stats.scanned_count < $4"));
        assert!(stmt.sql.contains("empty_stats.oldest_candidate_date"));
    }

    #[test]
    fn bounded_virtual_pool_separates_stage1_membership_from_stage2_client_filters_and_sort() {
        let vr = VirtualLibraryQuery {
            rule_min_community_rating: Some(7.5),
            max_pool_items: Some(5),
            has_explicit_client_sort: true,
            pool_item_types: Some(vec!["Movie".into(), "Series".into()]),
            pool_sort_by: Some("CommunityRating".into()),
            pool_sort_order: Some("Descending".into()),
            ..Default::default()
        };
        let q = ItemQuery {
            library_ids: Some(vec![10]),
            item_type: Some("Movie".into()),
            name_contains: Some("dune".into()),
            sort_by: Some("SortName".into()),
            sort_order: Some("Ascending".into()),
            collapse_media_versions: true,
            start_index: 0,
            limit: Some(10),
            virtual_rule: Some(vr.clone()),
            ..Default::default()
        };
        let plan = QueryPlan::new(&q, Projection::Rows);
        assert!(plan.window);
        let page_sql = DbBackend::Postgres
            .build(&bounded_pool_page_select(&plan, &vr))
            .sql
            .replace('"', "");
        let (stage1, stage2) = page_sql
            .split_once("page AS (")
            .expect("bounded_pool CTE must precede page CTE");
        // Stage 1 enforces pool types, rule predicates, configured pool sort, and cap
        // WITHOUT applying client search or client Movie-only narrowing.
        assert!(stage1.contains("WITH bounded_pool AS"), "{stage1}");
        assert!(
            stage1.contains("media_items.type IN ('Movie', 'Series')"),
            "{stage1}"
        );
        assert!(stage1.contains("community_rating"), "{stage1}");
        assert!(stage1.contains("ROW_NUMBER() OVER"), "{stage1}");
        assert!(stage1.contains("LIMIT $"), "{stage1}");
        assert!(!stage1.contains("search_text"), "{stage1}");
        // Stage 2 applies client narrowing, search, client SortName, and window count.
        assert!(stage2.contains("FROM bounded_pool AS bp"), "{stage2}");
        assert!(stage2.contains("media_items.type = 'Movie'"), "{stage2}");
        assert!(stage2.contains("search_text"), "{stage2}");
        assert!(stage2.contains("COUNT(*) OVER()"), "{stage2}");

        let count_sql = DbBackend::Postgres
            .build(&bounded_pool_count_select(&plan, &vr))
            .sql
            .replace('"', "");
        assert!(count_sql.contains("WITH bounded_pool AS"), "{count_sql}");
        assert!(count_sql.contains("COUNT(*)"), "{count_sql}");
        assert!(count_sql.contains("FROM bounded_pool AS bp"), "{count_sql}");
        assert!(
            count_sql.contains("media_items.type = 'Movie'"),
            "{count_sql}"
        );
    }

    #[test]
    fn entity_fast_path_for_movie_virtual_rule_uses_media_entities_and_version_tiebreaker() {
        let q = ItemQuery {
            library_ids: Some(vec![10]),
            item_type: Some("Movie".into()),
            sort_by: Some("CommunityRating".into()),
            sort_order: Some("Descending".into()),
            collapse_media_versions: true,
            limit: Some(20),
            virtual_rule: Some(VirtualLibraryQuery {
                min_production_year: Some(2020),
                ..Default::default()
            }),
            ..Default::default()
        };
        let plan = QueryPlan::new(&q, Projection::Rows);
        assert!(plan.entity);
        let ordered = DbBackend::Postgres
            .build(&plan.ordered_page())
            .sql
            .replace('"', "");
        assert!(
            ordered.contains("FROM media_entities AS media_items"),
            "{ordered}"
        );
        assert!(!ordered.contains("catalog_entries"), "{ordered}");
        assert!(!ordered.contains("media_versions"), "{ordered}");
        assert!(
            ordered.contains("media_items.primary_version_id DESC"),
            "virtual-rule entity fast path must tie-break by primary_version_id for collapsed parity: {ordered}"
        );
    }
}
