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
        apply_media_item_projection, fetch_counted_media_items_from_select,
        fetch_counted_media_items_from_statement, fetch_media_items_from_select,
        fetch_media_items_from_statement, media_item_select_list_sql,
    },
    repo::items::sort::{
        SortKey, SortSpec, SqlSortTerm, apply_projected_sort_orders, projected_sort_order_parts,
    },
};
use sea_orm::{
    Condition, ConnectionTrait, DatabaseConnection, DbBackend, ExprTrait, JoinType, Statement,
    Value,
    sea_query::{
        Alias, CommonTableExpression, Expr, Func, PostgresQueryBuilder, Query, SelectStatement,
        Values, WithClause,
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
        || q.is_hd.is_some()
        || q.is_4k.is_some()
        || q.video_codecs.is_some()
        || q.audio_codecs.is_some()
        || q.subtitle_codecs.is_some()
        || q.containers.is_some()
        || q.has_subtitles.is_some()
        || q.virtual_rule.is_some()
    {
        return false;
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

impl QueryPlan<'_> {
    fn virtual_pool(&self) -> Option<&VirtualLibraryQuery> {
        self.q.virtual_rule.as_ref().filter(|vr| {
            !vr.pinned_item_ids.is_empty()
                || vr.deterministic_random_seed.is_some()
                || vr.max_pool_items.is_some()
                || vr.taste_profile.is_some()
        })
    }

    fn source(&self) -> SelectStatement {
        let mut select = Query::select();
        // The version trigger keeps this key present for every entity that
        // can join to a version. State it on both paths so PostgreSQL can
        // use the partial catalog indexes even when listing all versions.
        select
            .from_as(Catalog::Table, "media_items")
            .and_where(Expr::cust("media_items.primary_version_id IS NOT NULL"));
        if !self.entity {
            select.join_as(
                JoinType::InnerJoin,
                MediaVersions,
                "version",
                Expr::col(("version", "entity_id")).equals(("media_items", "id")),
            );
        }
        if let Some(ids) = self.q.ordered_ids() {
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
        if self.q.collection_id.is_some() {
            select.join_as(
                JoinType::InnerJoin,
                CollectionItems,
                "member",
                Expr::col(("member", "content_id")).equals(("media_items", "content_id")),
            );
        }
        select
    }

    fn join_episode_dates(&self, select: &mut SelectStatement) {
        if !self.q.can_include_type("Series") {
            // A season owns its episodes directly. The parent FK includes the
            // library. MAX can read the first entry for each selected season.
            let mut dates = Query::select();
            dates
                .expr_as(Func::max(Expr::col(("ep", "date_created"))), "latest")
                .from_as(MediaEntities, "ep")
                .and_where(Expr::cust("ep.type = 'Episode'"))
                .and_where(Expr::col(("ep", "tv_parent_id")).equals(("media_items", "id")));
            select.join_lateral(
                JoinType::LeftJoin,
                dates,
                "episode_dates",
                Expr::cust("TRUE"),
            );
            return;
        }

        let include_seasons = self.q.can_include_type("Season");
        let single_library = self.q.library_id.is_some()
            || self
                .q
                .library_ids
                .as_ref()
                .is_some_and(|ids| ids.len() <= 1);
        if !single_library && !include_seasons {
            select.join_subquery(
                JoinType::LeftJoin,
                latest_per_series(),
                "episode_dates",
                Expr::col(("episode_dates", "series_id")).equals(("media_items", "id")),
            );
            return;
        }

        // A single library can seek its own folders. The same scope also
        // supports pages that must return both season and series dates.
        let mut dates = Query::select();
        dates
            .column(("scope", "folder_id"))
            .expr_as(Func::max(Expr::col(("ep", "date_created"))), "latest")
            .from_as("tv_folder_scope", "scope")
            .join_as(
                JoinType::InnerJoin,
                MediaEntities,
                "ep",
                Expr::col(("ep", "tv_parent_id")).equals(("scope", "parent_entity_id")),
            )
            .and_where(Expr::cust("ep.type = 'Episode'"))
            .cond_where(filters::library_scope("scope", self.q))
            .group_by_col(("scope", "folder_id"));
        if !include_seasons {
            dates.and_where(Expr::cust("scope.folder_type = 'Series'"));
        }
        select.join_subquery(
            JoinType::LeftJoin,
            dates,
            "episode_dates",
            Expr::col(("episode_dates", "folder_id")).equals(("media_items", "primary_version_id")),
        );
    }

    pub(super) fn filtered_select(&self, sorting: bool) -> SelectStatement {
        let mut select = self.source();
        if sorting
            && (self.q.ordered_ids().is_none() || self.q.virtual_rule.is_some())
            && self
                .sort
                .clauses
                .iter()
                .any(|c| c.key == SortKey::DateLastContentAdded)
        {
            self.join_episode_dates(&mut select);
        }
        if sorting && let Some(uid) = self.sort_user {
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
        select
            .cond_where(filters::build_item_where_condition(self))
            .cond_where(filters::build_item_user_condition(
                self,
                q.is_played,
                q.is_favorite,
                q.is_resumable,
            ));
        if let Some(rule) = &q.virtual_rule {
            select.cond_where(filters::build_virtual_rule_condition(self, rule));
        }
        select
    }

    fn stable_id(&self) -> &'static str {
        if self.entity { ENTITY } else { VERSION }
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
        let stable = if self.entity {
            ("media_items", "id")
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
                select
                    .join_as(
                        JoinType::InnerJoin,
                        MediaVersions,
                        "version",
                        Expr::col(("version", "id")).equals(("page", VERSION)),
                    )
                    .join_as(
                        JoinType::InnerJoin,
                        Catalog::Table,
                        "media_items",
                        Expr::col(("media_items", "id")).equals(("page", ENTITY)),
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

pub(super) async fn fetch_identifiers(
    db: &DatabaseConnection,
    plan: &QueryPlan<'_>,
) -> DbResult<ItemQueryExecution> {
    // Membership has no presentation order. Only virtual pool ranking can
    // select a different representative from the entity's primary version.
    if plan.projection == Projection::Targets && plan.virtual_pool().is_none() {
        let mut targets = plan.filtered_select(false);
        targets.column(("media_items", "id"));
        if plan.entity {
            targets.column(("media_items", "primary_version_id"));
        } else {
            targets.distinct().expr(Expr::cust(
                "COALESCE(media_items.primary_version_id, version.id)",
            ));
        }
        return Ok(ItemQueryExecution::Targets(
            fetch_values(db, &targets).await?,
        ));
    }
    let rows = if plan.collapse && !plan.entity {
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
    if can_use_date_played_desc_top_n(q, &plan.sort)
        && let (Some(uid), Some(limit)) = (q.user_id, plan.limit)
        && let Some(rows) = try_query_date_played_desc_top_n(db, plan, uid, limit).await?
    {
        return Ok((rows, None));
    }
    let fields = q.fields;
    let rows = if plan.collapse && !plan.entity {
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

fn candidate_columns(select: &mut SelectStatement, plan: &QueryPlan<'_>, lateral: bool) {
    let group = if plan.collapse {
        plan.version_group()
    } else {
        "version.id"
    };
    select
        .expr_as(Expr::col(("media_items", "id")), ENTITY)
        .expr_as(Expr::col(("version", "id")), VERSION)
        .column(("version", "run_time_ticks"))
        .expr_as(Expr::cust(group), "_version_group");
    for (i, term) in plan.terms.iter().enumerate().skip(usize::from(lateral)) {
        select.expr_as(
            plan.sort_expression(term),
            Alias::new(SqlSortTerm::alias(i)),
        );
    }
}

const VERSION_PRIORITY: &str = "CASE WHEN run_time_ticks IS NULL THEN 1 ELSE 0 END";

/// One representative per entity before any list sorting, count or union.
pub(super) fn version_representatives(candidates: SelectStatement) -> SelectStatement {
    Query::select()
        .distinct_on(["_version_group"])
        .column(sea_orm::sea_query::Asterisk)
        .from_subquery(candidates, "version_candidates")
        .order_by("_version_group", sea_orm::Order::Asc)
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
        version_representatives(version_candidates(&plan))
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
        candidates = version_representatives(candidates);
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
                &format!("_v_pin_rank ASC, _v_pin_pos ASC, {VERSION_PRIORITY}, {VERSION} ASC"),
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
    let mut candidates = plan.source();
    candidate_columns(&mut candidates, plan, true);
    candidates
        .and_where(
            Expr::col(("media_items", "content_id")).equals(("sort_user_data", "content_id")),
        )
        .cond_where(filters::build_item_where_condition(plan));
    if q.is_played == Some(true) && folders {
        candidates.and_where(filters::played_condition(plan, uid));
    }
    let (matched, mut values) = version_representatives(candidates).build(PostgresQueryBuilder);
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

// Across libraries, group indexed episode dates before resolving parents.
// The TV foreign key includes the library. An episode's parent is either a
// series (no TV parent of its own) or a season whose parent is the series.
// The outer page applies library visibility and joins by unique entity ID.
fn latest_per_series() -> SelectStatement {
    let parents = Query::select()
        .column(("ep", "tv_parent_id"))
        .expr_as(Func::max(Expr::col(("ep", "date_created"))), "latest")
        .from_as(MediaEntities, "ep")
        .and_where(Expr::cust(
            "ep.type = 'Episode' AND ep.tv_parent_id IS NOT NULL",
        ))
        .group_by_col(("ep", "tv_parent_id"))
        .take();
    let series = Expr::from(Func::coalesce([
        Expr::col(("season", "tv_parent_id")),
        Expr::col(("parents", "tv_parent_id")),
    ]));
    Query::select()
        .expr_as(series.clone(), "series_id")
        .expr_as(Func::max(Expr::col(("parents", "latest"))), "latest")
        .from_subquery(parents, "parents")
        .join_as(
            JoinType::LeftJoin,
            MediaEntities,
            "season",
            Expr::col(("season", "id"))
                .equals(("parents", "tv_parent_id"))
                .and(Expr::col(("season", "tv_parent_id")).is_not_null()),
        )
        .add_group_by([series])
        .take()
}

#[cfg(test)]
mod tests {
    use super::super::version_group_sql;
    use super::*;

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
        let plan = QueryPlan::new(&q, Projection::Rows);
        let build =
            |select: SelectStatement| DbBackend::Postgres.build(&select).sql.replace('"', "");
        let sql = build(plan.ordered_page());
        assert_eq!(sql.matches("GROUP BY ep.tv_parent_id").count(), 1, "{sql}");
        assert!(sql.contains("COALESCE(season.tv_parent_id, parents.tv_parent_id)"));
        assert!(sql.contains("COALESCE(episode_dates.latest, media_items.date_created)"));
        assert!(!build(plan.filtered_select(false)).contains("episode_dates"));

        q.library_id = Some(14);
        let sql = build(QueryPlan::new(&q, Projection::Rows).ordered_page());
        assert_eq!(sql.matches("GROUP BY scope.folder_id").count(), 1, "{sql}");
        assert!(
            sql.contains("ep.tv_parent_id = scope.parent_entity_id"),
            "{sql}"
        );
        assert!(sql.contains("COALESCE(episode_dates.latest, media_items.date_created)"));
        assert!(sql.contains("scope.folder_type = 'Series'"));
        assert!(!sql.contains("FROM catalog_entries ep"));

        q.item_types = Some(vec!["Movie".into(), "Episode".into()]);
        let flat = build(QueryPlan::new(&q, Projection::Rows).ordered_page());
        assert!(!flat.contains("tv_folder_scope"));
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
}
