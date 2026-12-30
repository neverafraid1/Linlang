//! Leaf visibility & parental-rating filter builders shared across `emby-db`
//! repositories without upward dependencies on `repo::items`.

/// Bitset of Emby `UnratedItem` categories blocked by `UserPolicy.BlockUnratedItems`.
///
/// Kept as a compact `Copy` bitmask so `VisibilityPolicy` needs no heap allocation
/// and emits static SQL predicates without shifting positional `$N` parameters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct BlockedUnratedItems(u16);

impl BlockedUnratedItems {
    pub const NONE: Self = Self(0);
    pub const MOVIE: Self = Self(1 << 0);
    pub const TRAILER: Self = Self(1 << 1);
    pub const SERIES: Self = Self(1 << 2);
    pub const MUSIC: Self = Self(1 << 3);
    pub const GAME: Self = Self(1 << 4);
    pub const BOOK: Self = Self(1 << 5);
    pub const LIVE_TV_CHANNEL: Self = Self(1 << 6);
    pub const LIVE_TV_PROGRAM: Self = Self(1 << 7);
    pub const CHANNEL_CONTENT: Self = Self(1 << 8);
    pub const OTHER: Self = Self(1 << 9);
    pub const ALL: Self = Self((1 << 10) - 1);

    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub const fn bits(self) -> u16 {
        self.0
    }

    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub fn from_emby_name(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "movie" => Some(Self::MOVIE),
            "trailer" => Some(Self::TRAILER),
            "series" => Some(Self::SERIES),
            "music" => Some(Self::MUSIC),
            "game" => Some(Self::GAME),
            "book" => Some(Self::BOOK),
            "livetvchannel" => Some(Self::LIVE_TV_CHANNEL),
            "livetvprogram" => Some(Self::LIVE_TV_PROGRAM),
            "channelcontent" => Some(Self::CHANNEL_CONTENT),
            "other" => Some(Self::OTHER),
            _ => None,
        }
    }

    pub fn blocks_item_type(self, item_type: &str) -> bool {
        if self.is_empty() {
            return false;
        }
        if self.0 == Self::ALL.0 {
            return true;
        }
        match item_type.trim().to_ascii_lowercase().as_str() {
            "movie" => self.contains(Self::MOVIE),
            "trailer" => self.contains(Self::TRAILER),
            "series" | "season" | "episode" => self.contains(Self::SERIES),
            "audio" | "musicvideo" | "musicalbum" | "musicartist" => self.contains(Self::MUSIC),
            "game" => self.contains(Self::GAME),
            "book" => self.contains(Self::BOOK),
            "livetvchannel" => self.contains(Self::LIVE_TV_CHANNEL),
            "livetvprogram" => self.contains(Self::LIVE_TV_PROGRAM),
            "channelcontent" => self.contains(Self::CHANNEL_CONTENT),
            _ => self.contains(Self::OTHER),
        }
    }

    pub(crate) fn sql_predicate(self, alias: &str) -> Option<String> {
        if self.is_empty() {
            return None;
        }
        let effective = inherited_official_rating_sql(alias);
        if self.0 == Self::ALL.0 {
            return Some(format!("(({effective}) IS NOT NULL)"));
        }
        const CATEGORY_TYPES: &[(BlockedUnratedItems, &[&str])] = &[
            (BlockedUnratedItems::MOVIE, &["'Movie'"]),
            (BlockedUnratedItems::TRAILER, &["'Trailer'"]),
            (
                BlockedUnratedItems::SERIES,
                &["'Series'", "'Season'", "'Episode'"],
            ),
            (
                BlockedUnratedItems::MUSIC,
                &["'Audio'", "'MusicVideo'", "'MusicAlbum'", "'MusicArtist'"],
            ),
            (BlockedUnratedItems::GAME, &["'Game'"]),
            (BlockedUnratedItems::BOOK, &["'Book'"]),
            (BlockedUnratedItems::LIVE_TV_CHANNEL, &["'LiveTvChannel'"]),
            (BlockedUnratedItems::LIVE_TV_PROGRAM, &["'LiveTvProgram'"]),
            (BlockedUnratedItems::CHANNEL_CONTENT, &["'ChannelContent'"]),
        ];
        if !self.contains(Self::OTHER) {
            let mut blocked = Vec::new();
            for &(flag, types) in CATEGORY_TYPES {
                if self.contains(flag) {
                    blocked.extend_from_slice(types);
                }
            }
            if blocked.is_empty() {
                return None;
            }
            Some(format!(
                "NOT ({alias}.type IN ({}) AND ({effective}) IS NULL)",
                blocked.join(", ")
            ))
        } else {
            let mut allowed = Vec::new();
            for &(flag, types) in CATEGORY_TYPES {
                if !self.contains(flag) {
                    allowed.extend_from_slice(types);
                }
            }
            if allowed.is_empty() {
                Some(format!("(({effective}) IS NOT NULL)"))
            } else {
                Some(format!(
                    "({alias}.type IN ({}) OR ({effective}) IS NOT NULL)",
                    allowed.join(", ")
                ))
            }
        }
    }
}

/// Per-user visibility policy (`MaxParentalRating` + `BlockedTags` + `BlockUnratedItems`)
/// enforced consistently across items, people, taxonomy, TV folder counts,
/// scrobble sync, and library root counts.
#[derive(Debug, Clone, Copy, Default)]
pub struct VisibilityPolicy<'a> {
    pub parental_rating_limit: Option<i32>,
    pub blocked_tags: Option<&'a [String]>,
    pub tag_blocking_mode_inclusive: bool,
    pub block_unrated: BlockedUnratedItems,
}

impl VisibilityPolicy<'_> {
    pub fn is_restricted(self) -> bool {
        self.parental_rating_limit.is_some()
            || !self.block_unrated.is_empty()
            || self
                .blocked_tags
                .is_some_and(|tags| tags.iter().any(|tag| !tag.trim().is_empty()))
    }
}

/// Normalizes an `official_rating` value by treating blank/whitespace-only
/// strings identically to `None` so empty ratings never short-circuit parent
/// series inheritance.
pub fn non_empty_official_rating(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}

/// Resolves an item's effective official rating using its own non-blank rating
/// first and falling back to its containing series rating.
pub fn effective_official_rating<'a>(
    own: Option<&'a str>,
    inherited: Option<&'a str>,
) -> Option<&'a str> {
    non_empty_official_rating(own).or_else(|| non_empty_official_rating(inherited))
}

/// Normalizes user policy tags (`BlockedTags`) to match
/// `linlang_normalized_text_array(tags)` in PostgreSQL (trimmed + lowercase,
/// empty entries discarded). Returns `None` when no effective tags remain.
pub(crate) fn normalize_policy_tags(policy_tags: Option<&[String]>) -> Option<Vec<String>> {
    let tags: Vec<String> = policy_tags?
        .iter()
        .map(|tag| tag.trim().to_lowercase())
        .filter(|tag| !tag.is_empty())
        .collect();
    (!tags.is_empty()).then_some(tags)
}

/// Numeric value Emby assigns to an item's `OfficialRating` when evaluating
/// `UserPolicy.MaxParentalRating`. Empty ratings are unrated and therefore
/// allowed by a non-negative policy limit; an unrecognized rating is kept out
/// of restricted browse results rather than silently bypassing the policy.
pub const PARENTAL_RATING_VALUE_SQL: &str = r#"
CASE
    WHEN media_items.official_rating IS NULL OR public.linlang_trim_ws(media_items.official_rating) = '' THEN 0
    WHEN UPPER(public.linlang_trim_ws(media_items.official_rating)) IN ('TV-Y', 'APPROVED', 'G', 'E', 'EC', 'TV-G') THEN 1
    WHEN UPPER(public.linlang_trim_ws(media_items.official_rating)) = 'TV-Y7' THEN 3
    WHEN UPPER(public.linlang_trim_ws(media_items.official_rating)) = 'TV-Y7-FV' THEN 4
    WHEN UPPER(public.linlang_trim_ws(media_items.official_rating)) IN ('PG', 'TV-PG') THEN 5
    WHEN UPPER(public.linlang_trim_ws(media_items.official_rating)) IN ('PG-13', 'T') THEN 7
    WHEN UPPER(public.linlang_trim_ws(media_items.official_rating)) IN ('TV-14', 'US:TV-14', 'BR-14', 'BR-16', 'DK-15', 'ES-16', 'GB-15') THEN 8
    WHEN UPPER(public.linlang_trim_ws(media_items.official_rating)) IN ('R', 'M', 'TV-MA', 'BR-18', 'FR-16') THEN 9
    WHEN UPPER(public.linlang_trim_ws(media_items.official_rating)) IN ('NC-17', 'RU-18+') THEN 10
    WHEN UPPER(public.linlang_trim_ws(media_items.official_rating)) IN ('AO', 'RP', 'UR', 'X', 'XXX') THEN 15
    WHEN public.linlang_trim_ws(media_items.official_rating) ~ '^[0-9]{1,4}$' THEN public.linlang_trim_ws(media_items.official_rating)::INTEGER
    ELSE 1000
END
"#;

/// Builds the SQL used for Emby's inherited official-rating check. Seasons and
/// episodes commonly have no own rating (or a blank rating), so Emby falls back
/// to their series rating before applying the user's browse limit.
pub fn inherited_parental_rating_value_sql(item_alias: &str) -> String {
    let effective_rating = inherited_official_rating_sql(item_alias);
    // OFFSET 0 prevents PostgreSQL from inlining the series lookup into every CASE arm.
    format!(
        "(SELECT {PARENTAL_RATING_VALUE_SQL} FROM \
         (SELECT {effective_rating} AS official_rating OFFSET 0) AS media_items)"
    )
}

/// Return the item's own official rating, falling back to the containing
/// series. Blank ratings are normalized to NULL before inheritance.
pub(crate) fn inherited_official_rating_sql(item_alias: &str) -> String {
    format!(
        "COALESCE(NULLIF(public.linlang_trim_ws({item_alias}.official_rating), ''), \
         (SELECT NULLIF(public.linlang_trim_ws(series_entity.official_rating), '') \
          FROM media_entities series_entity WHERE series_entity.type = 'Series' \
           AND series_entity.id = CASE {item_alias}.tv_parent_type \
              WHEN 'Series' THEN {item_alias}.tv_parent_id \
              WHEN 'Season' THEN (SELECT s.tv_parent_id FROM media_entities s WHERE s.id={item_alias}.tv_parent_id) END))"
    )
}

/// In-memory counterpart of [`PARENTAL_RATING_VALUE_SQL`] for routes that
/// assemble a user-specific list outside `query_items`.
pub fn parental_rating_value(official_rating: Option<&str>) -> i32 {
    let Some(value) = non_empty_official_rating(official_rating) else {
        return 0;
    };

    match value.to_ascii_uppercase().as_str() {
        "TV-Y" | "APPROVED" | "G" | "E" | "EC" | "TV-G" => 1,
        "TV-Y7" => 3,
        "TV-Y7-FV" => 4,
        "PG" | "TV-PG" => 5,
        "PG-13" | "T" => 7,
        "TV-14" | "US:TV-14" | "BR-14" | "BR-16" | "DK-15" | "ES-16" | "GB-15" => 8,
        "R" | "M" | "TV-MA" | "BR-18" | "FR-16" => 9,
        "NC-17" | "RU-18+" => 10,
        "AO" | "RP" | "UR" | "X" | "XXX" => 15,
        _ if value.len() <= 4 && value.bytes().all(|b| b.is_ascii_digit()) => {
            value.parse::<i32>().unwrap_or(1000)
        }
        _ => 1000,
    }
}

pub fn matches_parental_rating_limit(official_rating: Option<&str>, limit: Option<i32>) -> bool {
    match limit {
        None => true,
        Some(value) if value < 0 => false,
        Some(value) => parental_rating_value(official_rating) <= value,
    }
}

pub fn matches_inherited_parental_rating_limit(
    official_rating: Option<&str>,
    inherited_rating: Option<&str>,
    limit: Option<i32>,
) -> bool {
    matches_parental_rating_limit(
        effective_official_rating(official_rating, inherited_rating),
        limit,
    )
}

// A tag-free item cannot intersect an exclusion list. Skip the JSON
// expansion and aggregation for that common case.
pub(crate) fn excluded_tags_sql(alias: &str, tags_param: &str) -> String {
    format!(
        "({alias}.tags = '[]'::jsonb OR NOT (linlang_normalized_text_array({alias}.tags) ?| {tags_param}))"
    )
}

/// Builds a parameterized SQL predicate enforcing `BlockedTags` (absent,
/// inclusive, or exclusive) on a `media_entities` table alias.
///
/// Distinct SQL shapes are emitted for absent/inclusive/exclusive modes so
/// PostgreSQL generic prepared plans can statically prove the partial GIN
/// predicate (`jsonb_typeof(tags) = 'array' AND tags <> '[]'::jsonb`) for
/// inclusive policies while keeping positional parameter bindings unchanged.
fn tag_policy_filter_sql(
    alias: &str,
    tags_param: &str,
    inclusive_param: &str,
    has_tags: bool,
    inclusive: bool,
) -> String {
    if !has_tags {
        format!(
            "({tags_param}::TEXT[] IS NULL AND ({inclusive_param}::BOOLEAN OR NOT {inclusive_param}::BOOLEAN))"
        )
    } else if inclusive {
        format!(
            "({inclusive_param}::BOOLEAN \
              AND jsonb_typeof({alias}.tags) = 'array' \
              AND {alias}.tags <> '[]'::jsonb \
              AND linlang_normalized_text_array({alias}.tags) ?| {tags_param})"
        )
    } else {
        let allowed = excluded_tags_sql(alias, tags_param);
        format!("(NOT {inclusive_param}::BOOLEAN AND {allowed})")
    }
}

/// Builds a parameterized SQL visibility predicate enforcing `MaxParentalRating`,
/// `BlockedTags` (absent, inclusive, or exclusive), and `BlockUnratedItems` on a
/// `media_entities` table alias.
pub(crate) fn policy_filter_sql(
    alias: &str,
    rating_param: &str,
    tags_param: &str,
    inclusive_param: &str,
    has_tags: bool,
    inclusive: bool,
    block_unrated: BlockedUnratedItems,
) -> String {
    let rating_expression = inherited_parental_rating_value_sql(alias);
    let tag_filter = tag_policy_filter_sql(alias, tags_param, inclusive_param, has_tags, inclusive);
    let unrated_suffix = block_unrated
        .sql_predicate(alias)
        .map(|pred| format!(" AND {pred}"))
        .unwrap_or_default();
    format!(
        "({rating_param}::INTEGER IS NULL OR ({rating_param}::INTEGER >= 0 AND ({rating_expression}) <= {rating_param})) \
         AND {tag_filter}{unrated_suffix}"
    )
}

/// Bind the rating, normalized tags and inclusive flag in consecutive slots.
pub(crate) fn positional_policy_filter(
    alias: &'static str,
    first_param: usize,
    tags: Option<&[String]>,
    inclusive: bool,
    block_unrated: BlockedUnratedItems,
) -> (Option<Vec<String>>, String) {
    let tags = normalize_policy_tags(tags);
    let predicate = policy_filter_sql(
        alias,
        &format!("${first_param}"),
        &format!("${}", first_param + 1),
        &format!("${}", first_param + 2),
        tags.is_some(),
        inclusive,
        block_unrated,
    );
    (tags, predicate)
}

/// Builds a composable SeaORM `Condition` enforcing `MaxParentalRating`,
/// `BlockedTags` (inclusive or exclusive, preserving the partial GIN predicate
/// on `media_entities.tags`), and `BlockUnratedItems` for the given static SQL
/// table/alias name.
pub(crate) fn seaorm_visibility_condition(
    alias: &'static str,
    policy: VisibilityPolicy<'_>,
) -> sea_orm::Condition {
    use sea_orm::{Condition, ExprTrait, sea_query::Expr};

    let mut cond = Condition::all();
    if let Some(limit) = policy.parental_rating_limit {
        if limit < 0 {
            cond = cond.add(Expr::val(false));
        } else {
            cond = cond.add(ExprTrait::lte(
                Expr::cust(inherited_parental_rating_value_sql(alias)),
                Expr::val(limit),
            ));
        }
    }
    if let Some(tags) = normalize_policy_tags(policy.blocked_tags) {
        if policy.tag_blocking_mode_inclusive {
            cond = cond
                .add(Expr::cust(format!(
                    "jsonb_typeof({alias}.tags) = 'array' AND {alias}.tags <> '[]'::jsonb"
                )))
                .add(Expr::cust_with_values(
                    format!("linlang_normalized_text_array({alias}.tags) ?| $1"),
                    [sea_orm::Value::from(tags)],
                ));
        } else {
            cond = cond.add(Expr::cust_with_values(
                excluded_tags_sql(alias, "$1"),
                [sea_orm::Value::from(tags)],
            ));
        }
    }
    if let Some(unrated_pred) = policy.block_unrated.sql_predicate(alias) {
        cond = cond.add(Expr::cust(unrated_pred));
    }
    cond
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inherited_rating_uses_one_series_lookup_and_bounded_digits() {
        let sql = inherited_parental_rating_value_sql("media_items");
        assert_eq!(sql.matches("FROM media_entities series_entity").count(), 1);
        assert!(sql.contains("NULLIF(public.linlang_trim_ws(media_items.official_rating), '')"));
        assert!(sql.contains("~ '^[0-9]{1,4}$'"));
        assert_eq!(parental_rating_value(Some(" 9999 ")), 9999);
        for invalid in ["00001", "999999999999999", "+1", "-5", "１２"] {
            assert_eq!(parental_rating_value(Some(invalid)), 1000);
        }
        // Blank own rating must inherit parent series rating rather than short-circuiting to 0.
        assert!(!matches_inherited_parental_rating_limit(
            Some("  "),
            Some("TV-MA"),
            Some(7)
        ));
        assert!(matches_inherited_parental_rating_limit(
            Some(""),
            Some("TV-PG"),
            Some(7)
        ));
    }

    #[test]
    fn blocked_unrated_items_match_in_memory_and_sql() {
        let movie = BlockedUnratedItems::MOVIE;
        assert!(movie.blocks_item_type("Movie"));
        assert!(!movie.blocks_item_type("Episode"));
        let sql = movie.sql_predicate("m").unwrap();
        assert!(sql.contains("m.type IN ('Movie')"));
        assert!(sql.contains("NULLIF(public.linlang_trim_ws(m.official_rating), '')"));

        let series = BlockedUnratedItems::SERIES;
        assert!(series.blocks_item_type("Series"));
        assert!(series.blocks_item_type("Season"));
        assert!(series.blocks_item_type("Episode"));
        assert!(!series.blocks_item_type("Movie"));

        let other = BlockedUnratedItems::OTHER;
        assert!(other.blocks_item_type("Video"));
        assert!(!other.blocks_item_type("Movie"));
        let other_sql = other.sql_predicate("m").unwrap();
        assert!(other_sql.contains("m.type IN ("));
        assert!(other_sql.contains("IS NOT NULL"));
    }
}
