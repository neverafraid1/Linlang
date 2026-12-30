//! SQL ordering for item queries and the episode browse fast path.

use sea_orm::sea_query::{Alias, Expr, NullOrdering, Order, SelectStatement, SimpleExpr};

use super::{ItemQuery, PARENTAL_RATING_VALUE_SQL};
pub(super) use crate::repo::pagination::{SortDirection, SortKey, SortSpec};

impl SortDirection {
    pub fn sql(self) -> &'static str {
        match self {
            Self::Ascending => "ASC",
            Self::Descending => "DESC",
        }
    }
}

/// Match the catalog B-trees, including the fallback for absent sort labels.
pub(super) fn sort_name_sql(use_pinyin_sort: bool) -> &'static str {
    if use_pinyin_sort {
        "COALESCE(NULLIF(media_items.pinyin_sort_name, ''), LOWER(COALESCE(NULLIF(BTRIM(media_items.sort_name), ''), media_items.name)))"
    } else {
        "LOWER(COALESCE(NULLIF(BTRIM(media_items.sort_name), ''), BTRIM(media_items.name)))"
    }
}

impl SortSpec {
    /// Expands this spec into concrete SQL sort terms for `query_items`.
    pub(super) fn sql_terms(
        &self,
        has_user_data_join: bool,
        query: &ItemQuery,
    ) -> Vec<SqlSortTerm> {
        let sort_name_expr = sort_name_sql(query.enable_pinyin_sort);
        let mut terms = Vec::with_capacity(self.clauses.len());
        for clause in &self.clauses {
            let term = match clause.key {
                SortKey::SortName => SqlSortTerm::computed(sort_name_expr, clause.direction),
                SortKey::Name => SqlSortTerm::not_null_column("media_items.name", clause.direction),
                SortKey::DateCreated => {
                    SqlSortTerm::not_null_column("media_items.date_created", clause.direction)
                }
                SortKey::DateModified => SqlSortTerm::computed(
                    "GREATEST(media_items.date_modified, version.date_modified)",
                    clause.direction,
                ),
                SortKey::DateLastContentAdded => SqlSortTerm::computed(
                    "COALESCE(episode_dates.latest, media_items.date_created)",
                    clause.direction,
                ),
                SortKey::PremiereDate => {
                    SqlSortTerm::column("media_items.premiere_date", clause.direction)
                }
                SortKey::ProductionYear => {
                    SqlSortTerm::column("media_items.production_year", clause.direction)
                }
                SortKey::CommunityRating => {
                    SqlSortTerm::column("media_items.community_rating", clause.direction)
                }
                SortKey::CriticRating => SqlSortTerm::computed(
                    "CASE WHEN NULLIF(BTRIM(media_items.extra_data->>'CriticRating'), '') ~ '^-?[0-9]+(\\.[0-9]+)?$' \
                     THEN (media_items.extra_data->>'CriticRating')::DOUBLE PRECISION ELSE NULL END",
                    clause.direction,
                ),
                SortKey::Runtime => SqlSortTerm::column("version.run_time_ticks", clause.direction),
                SortKey::OfficialRating => {
                    let expr = format!(
                        "CASE WHEN NULLIF(BTRIM(media_items.official_rating), '') IS NULL \
                         THEN NULL ELSE ({PARENTAL_RATING_VALUE_SQL}) END"
                    );
                    SqlSortTerm::computed(expr, clause.direction)
                }
                SortKey::IsFolder => {
                    SqlSortTerm::not_null_column("media_items.is_folder", clause.direction)
                }
                SortKey::IndexNumber => {
                    SqlSortTerm::column("media_items.index_number", clause.direction)
                }
                SortKey::ParentIndexNumber => SqlSortTerm::column(
                    format!("media_items.{}", query.parent_index_column()),
                    clause.direction,
                ),
                SortKey::SeriesPresentation => {
                    // Preserve each concrete key for other item types in UNION ALL.
                    terms.push(
                        SqlSortTerm::computed(
                            format!(
                                "COALESCE(media_items.{}, media_items.index_number)",
                                query.parent_index_column()
                            ),
                            clause.direction,
                        )
                        .for_key(SortKey::ParentIndexNumber),
                    );
                    terms.push(SqlSortTerm::computed(
                        "CASE WHEN media_items.type = 'Season' THEN 0 WHEN media_items.type = 'Episode' THEN 1 ELSE 2 END",
                        SortDirection::Ascending,
                    ).for_key(SortKey::SeriesPresentation));
                    terms.push(
                        SqlSortTerm::column("media_items.index_number", clause.direction)
                            .for_key(SortKey::IndexNumber),
                    );
                    terms.push(
                        SqlSortTerm::computed(sort_name_expr, clause.direction)
                            .for_key(SortKey::SortName),
                    );
                    continue;
                }
                SortKey::SeriesSortName
                    if !query.can_include_type("Episode") && !query.can_include_type("Season") =>
                {
                    SqlSortTerm::computed(sort_name_expr, clause.direction)
                }
                SortKey::SeriesSortName => {
                    let series = sort_name_expr.replace("media_items.", "se.");
                    SqlSortTerm::computed(
                        format!(
                            "COALESCE((SELECT {series} FROM media_entities se WHERE se.id = media_items.series_entity_id), {sort_name_expr})"
                        ),
                        clause.direction,
                    )
                }
                SortKey::DatePlayed => {
                    let expr = if has_user_data_join {
                        "sort_user_data.last_played_date"
                    } else {
                        "NULL::TIMESTAMPTZ"
                    };
                    SqlSortTerm::computed(expr, clause.direction)
                }
                SortKey::PlayCount => {
                    let expr = if has_user_data_join {
                        "COALESCE(sort_user_data.play_count, 0)"
                    } else {
                        "0"
                    };
                    SqlSortTerm::computed(expr, clause.direction)
                }
                SortKey::IsPlayed => {
                    // Emby sorts played items first on Ascending and unplayed first on Descending.
                    let expr = if has_user_data_join {
                        "CASE WHEN COALESCE(sort_user_data.played, FALSE) THEN 0 ELSE 1 END"
                    } else {
                        "1"
                    };
                    SqlSortTerm::computed(expr, clause.direction)
                }
                SortKey::IsFavoriteOrLiked => {
                    let expr = if has_user_data_join {
                        "COALESCE(sort_user_data.is_favorite, FALSE)"
                    } else {
                        "FALSE"
                    };
                    SqlSortTerm::computed(expr, clause.direction)
                }
                SortKey::Random => SqlSortTerm::random(),
            };
            terms.push(term.for_key(clause.key));
        }
        terms
    }
}

#[derive(Debug, Clone)]
pub(super) struct SqlSortTerm {
    /// None for repository-only order (e.g. explicit IDs and collection position).
    pub key: Option<SortKey>,
    pub expr: String,
    pub direction: SortDirection,
    /// Plain table columns can be repeated directly in `ORDER BY` inside the
    /// `page` CTE so PostgreSQL can match existing B-tree indexes. Computed
    /// expressions / subqueries are referenced by their `_sort_N` projection
    /// alias to avoid evaluating them twice.
    pub is_plain_column: bool,
    pub is_random: bool,
    /// `NOT NULL` schema columns (`date_created`, `name`, `is_folder`) omit
    /// `NULLS LAST` so PostgreSQL's B-tree pathkey matcher can satisfy both
    /// forward `DESC` and backward `ASC` index scans without `Sort` nodes.
    pub nullable: bool,
}

impl SqlSortTerm {
    fn for_key(mut self, key: SortKey) -> Self {
        self.key = Some(key);
        self
    }

    pub(super) fn column(expr: impl Into<String>, direction: SortDirection) -> Self {
        Self {
            key: None,
            expr: expr.into(),
            direction,
            is_plain_column: true,
            is_random: false,
            nullable: true,
        }
    }

    pub(super) fn not_null_column(expr: impl Into<String>, direction: SortDirection) -> Self {
        Self {
            key: None,
            expr: expr.into(),
            direction,
            is_plain_column: true,
            is_random: false,
            nullable: false,
        }
    }

    fn computed(expr: impl Into<String>, direction: SortDirection) -> Self {
        Self {
            key: None,
            expr: expr.into(),
            direction,
            is_plain_column: false,
            is_random: false,
            nullable: true,
        }
    }

    fn random() -> Self {
        Self {
            key: None,
            expr: "RANDOM()".into(),
            direction: SortDirection::Ascending,
            is_plain_column: false,
            is_random: true,
            nullable: false,
        }
    }

    pub fn alias(index: usize) -> String {
        format!("_sort_{index}")
    }

    pub(super) fn sea_order(&self) -> Order {
        self.direction.sea_order()
    }

    pub(super) fn apply_order_to_select(&self, select: &mut SelectStatement, expr: SimpleExpr) {
        if !self.nullable || self.is_random {
            select.order_by_expr(expr, self.sea_order());
        } else {
            select.order_by_expr_with_nulls(expr, self.sea_order(), NullOrdering::Last);
        }
    }

    pub(super) fn order_by_expr(&self, expr: &str) -> String {
        if self.is_random {
            format!("{expr} ASC")
        } else if self.nullable {
            format!("{expr} {} NULLS LAST", self.direction.sql())
        } else {
            format!("{expr} {}", self.direction.sql())
        }
    }
}

pub(super) fn apply_projected_sort_orders(
    select: &mut SelectStatement,
    sql_terms: &[SqlSortTerm],
    table_alias: Option<Alias>,
    stable_id_expr: SimpleExpr,
    primary_dir: SortDirection,
) {
    for (index, term) in sql_terms.iter().enumerate() {
        let column = Alias::new(SqlSortTerm::alias(index));
        let expr = match &table_alias {
            Some(table) => Expr::col((table.clone(), column)),
            None => Expr::col(column),
        };
        term.apply_order_to_select(select, expr);
    }
    select.order_by_expr(stable_id_expr, primary_dir.sea_order());
}

pub(super) fn projected_sort_order_parts(
    sql_terms: &[SqlSortTerm],
    prefix: &str,
    stable_id_col: &str,
    primary_dir: &str,
) -> Vec<String> {
    let mut parts = Vec::with_capacity(sql_terms.len() + 1);
    for (index, term) in sql_terms.iter().enumerate() {
        let alias = SqlSortTerm::alias(index);
        parts.push(term.order_by_expr(&format!("{prefix}{alias}")));
    }
    parts.push(format!("{prefix}{stable_id_col} {primary_dir}"));
    parts
}

#[cfg(test)]
mod tests {
    use super::{ItemQuery, SortSpec, apply_projected_sort_orders};
    use sea_orm::{
        DbBackend,
        sea_query::{Alias, Expr, Query},
    };

    #[test]
    fn apply_order_to_select_omits_nulls_last_for_not_null_columns() {
        for (key, direction, expected) in [
            ("DateCreated", "Descending", "media_items.date_created DESC"),
            ("Name", "Ascending", "media_items.name ASC"),
            ("IsFolder", "Descending", "media_items.is_folder DESC"),
            (
                "PremiereDate",
                "Ascending",
                "media_items.premiere_date ASC NULLS LAST",
            ),
            (
                "CommunityRating",
                "Descending",
                "media_items.community_rating DESC NULLS LAST",
            ),
            ("Random", "Descending", "RANDOM() ASC"),
        ] {
            let terms =
                SortSpec::parse(Some(key), Some(direction)).sql_terms(false, &ItemQuery::default());
            let mut select = Query::select();
            select.column(Alias::new("id"));
            terms[0].apply_order_to_select(&mut select, Expr::cust(terms[0].expr.clone()));
            assert_eq!(
                DbBackend::Postgres.build(&select).sql,
                format!(r#"SELECT "id" ORDER BY {expected}"#)
            );
        }
    }

    #[test]
    fn parent_and_series_order_only_consult_possible_ancestors() {
        let spec = SortSpec::parse(
            Some("ParentIndexNumber,SeriesPresentation,SeriesSortName"),
            None,
        );
        let query = ItemQuery {
            item_type: Some("Movie".into()),
            ..Default::default()
        };
        let movies = spec.sql_terms(false, &query);
        assert_eq!(movies[0].expr, "media_items.observed_season_number");
        assert!(movies[1].expr.contains("observed_season_number"));
        assert!(
            movies
                .iter()
                .all(|term| !term.expr.contains("series_entity_id"))
        );

        let all = spec.sql_terms(false, &ItemQuery::default());
        assert_eq!(all[0].expr, "media_items.parent_index_number");
        assert!(all[1].expr.contains("parent_index_number"));
        assert!(
            all.iter()
                .any(|term| term.expr.contains("series_entity_id"))
        );
    }

    #[test]
    fn official_rating_orders_by_the_same_numeric_scale_as_policy_checks() {
        let spec = SortSpec::parse(Some("OfficialRating"), None);
        let terms = spec.sql_terms(false, &ItemQuery::default());
        assert!(terms[0].expr.contains(super::PARENTAL_RATING_VALUE_SQL));
    }

    #[test]
    fn projected_sort_orders_preserve_directions_and_stable_tiebreaker() {
        let spec = SortSpec::parse(
            Some("DateCreated,PremiereDate"),
            Some("Descending,Ascending"),
        );
        let terms = spec.sql_terms(false, &ItemQuery::default());
        for table in [None, Some(Alias::new("page"))] {
            let prefix = if table.is_some() { "page." } else { "" };
            let mut select = Query::select();
            select.column(Alias::new("id"));
            apply_projected_sort_orders(
                &mut select,
                &terms,
                table,
                Expr::col(Alias::new("id")),
                spec.primary_direction,
            );
            assert_eq!(
                DbBackend::Postgres.build(&select).sql.replace('"', ""),
                format!(
                    "SELECT id ORDER BY {prefix}_sort_0 DESC, {prefix}_sort_1 ASC NULLS LAST, id DESC"
                )
            );
        }
    }
}
