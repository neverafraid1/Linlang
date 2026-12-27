//! User taste profile extraction for dynamic virtual smart libraries.

use std::collections::{HashMap, HashSet};

use emby_core::error::AppResult;
use sea_orm::{
    ExprTrait, JoinType, Order,
    sea_query::{Alias, Asterisk, Expr, Func, NullOrdering, Query, SelectStatement},
};
use serde_json::Value as JsonValue;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        user_item_data::{Column as UserCol, Entity as UserItemData},
    },
    orm::{alias_col_eq_any, fetch_rows, orm_db},
};

const MAX_SEED_ROWS: u64 = 200;
const TOP_GENRES_LIMIT: usize = 12;
const TOP_STUDIOS_LIMIT: usize = 8;
const TOP_TAGS_LIMIT: usize = 8;
const MAX_GENRE_WEIGHT: f32 = 10.0;
const MAX_STUDIO_WEIGHT: f32 = 5.0;
const MAX_TAG_WEIGHT: f32 = 5.0;

#[derive(Debug, Default, Clone, PartialEq)]
pub struct UserTasteProfile {
    pub top_genres: Vec<(String, f32)>,
    pub top_studios: Vec<(String, f32)>,
    pub top_tags: Vec<(String, f32)>,
    pub seed_count: usize,
}

#[derive(Debug, sea_orm::FromQueryResult)]
struct TasteSeedRow {
    entity_id: i64,
    genres: JsonValue,
    studios: JsonValue,
    tags: JsonValue,
    is_favorite: bool,
    play_count: i32,
}

struct MergedSeed {
    weight: f32,
    genres: JsonValue,
    studios: JsonValue,
    tags: JsonValue,
}

fn seed_weight(is_favorite: bool, play_count: i32) -> f32 {
    let base = if is_favorite { 3.0 } else { 2.0 };
    base + (play_count.clamp(1, 4) - 1) as f32 * 0.5
}

fn extract_normalized_terms(value: &JsonValue) -> HashSet<String> {
    let Some(items) = value.as_array() else {
        return HashSet::new();
    };
    let mut terms = HashSet::new();
    for item in items {
        let raw = match item {
            JsonValue::String(text) => Some(text.as_str()),
            JsonValue::Object(map) => map
                .get("Name")
                .or_else(|| map.get("name"))
                .and_then(JsonValue::as_str),
            _ => None,
        };
        if let Some(trimmed) = raw.map(str::trim).filter(|text| !text.is_empty()) {
            terms.insert(trimmed.to_lowercase());
        }
    }
    terms
}

fn accumulate_terms(target: &mut HashMap<String, f32>, value: &JsonValue, weight: f32) {
    for term in extract_normalized_terms(value) {
        *target.entry(term).or_insert(0.0) += weight;
    }
}

fn top_normalized(
    counts: HashMap<String, f32>,
    limit: usize,
    max_scale: f32,
) -> Vec<(String, f32)> {
    let mut entries: Vec<(String, f32)> = counts
        .into_iter()
        .filter(|(_, weight)| weight.is_finite() && *weight > 0.0)
        .collect();
    entries.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    entries.truncate(limit);
    let Some(max_weight) = entries
        .first()
        .map(|(_, weight)| *weight)
        .filter(|weight| *weight > 0.0)
    else {
        return Vec::new();
    };
    for (_, weight) in &mut entries {
        *weight = (*weight / max_weight) * max_scale;
    }
    entries
}

fn build_taste_profile(
    direct: Vec<TasteSeedRow>,
    rolled_up: Vec<TasteSeedRow>,
) -> UserTasteProfile {
    let mut merged: HashMap<i64, MergedSeed> = HashMap::new();
    for row in direct.into_iter().chain(rolled_up) {
        let weight = seed_weight(row.is_favorite, row.play_count);
        merged
            .entry(row.entity_id)
            .and_modify(|existing| {
                if weight > existing.weight {
                    existing.weight = weight;
                }
            })
            .or_insert(MergedSeed {
                weight,
                genres: row.genres,
                studios: row.studios,
                tags: row.tags,
            });
    }

    if merged.is_empty() {
        return UserTasteProfile::default();
    }

    let mut genre_weights = HashMap::new();
    let mut studio_weights = HashMap::new();
    let mut tag_weights = HashMap::new();

    for seed in merged.values() {
        accumulate_terms(&mut genre_weights, &seed.genres, seed.weight);
        accumulate_terms(&mut studio_weights, &seed.studios, seed.weight);
        accumulate_terms(&mut tag_weights, &seed.tags, seed.weight);
    }

    UserTasteProfile {
        top_genres: top_normalized(genre_weights, TOP_GENRES_LIMIT, MAX_GENRE_WEIGHT),
        top_studios: top_normalized(studio_weights, TOP_STUDIOS_LIMIT, MAX_STUDIO_WEIGHT),
        top_tags: top_normalized(tag_weights, TOP_TAGS_LIMIT, MAX_TAG_WEIGHT),
        seed_count: merged.len(),
    }
}

fn last_played() -> Expr {
    Func::coalesce([
        Expr::col(("uid", UserCol::LastPlayedDate)),
        Expr::col(("uid", UserCol::PlaybackPositionUpdatedAt)),
    ])
    .into()
}

fn seed_query(
    source: &'static str,
    user_id: Uuid,
    seed_days: i32,
    allowed_library_ids: &[i64],
) -> SelectStatement {
    let cutoff = Expr::cust_with_values("NOW() - make_interval(days => $1)", [seed_days]);
    Query::select()
        .from_as(UserItemData, "uid")
        .join_as(
            JoinType::InnerJoin,
            MediaEntities,
            source,
            Expr::col((source, EntCol::UserDataKey)).equals(("uid", UserCol::DataKey)),
        )
        .and_where(Expr::col(("uid", UserCol::UserId)).eq(user_id))
        .and_where(alias_col_eq_any(
            Alias::new(source),
            EntCol::LibraryId,
            allowed_library_ids.to_vec(),
        ))
        // Keep the two partial user_item_data index predicates literal in generic plans.
        .and_where(
            Expr::cust("uid.is_favorite = TRUE")
                .or(Expr::cust("uid.played = TRUE").and(last_played().gte(cutoff))),
        )
        .limit(MAX_SEED_ROWS)
        .to_owned()
}

fn direct_seeds(user_id: Uuid, seed_days: i32, allowed_library_ids: &[i64]) -> SelectStatement {
    let mut query = seed_query("me", user_id, seed_days, allowed_library_ids);
    query
        .expr_as(Expr::col(("me", EntCol::Id)), "entity_id")
        .columns([EntCol::Genres, EntCol::Studios, EntCol::Tags].map(|col| ("me", col)))
        .column(("uid", UserCol::IsFavorite))
        .column(("uid", UserCol::PlayCount))
        .and_where(Expr::col(("me", EntCol::Type)).is_in(["Movie", "Series"]))
        .and_where(Expr::cust("me.user_data_key <> ''"))
        .order_by(("uid", UserCol::IsFavorite), Order::Desc)
        .order_by_expr_with_nulls(last_played(), Order::Desc, NullOrdering::Last)
        .order_by(("me", EntCol::Id), Order::Desc);
    query
}

fn episode_series_seeds(
    user_id: Uuid,
    seed_days: i32,
    allowed_library_ids: &[i64],
) -> SelectStatement {
    let mut query = seed_query("ep", user_id, seed_days, allowed_library_ids);
    let favorite = Func::cust("bool_or").arg(Expr::col(("uid", UserCol::IsFavorite)));
    let play_count = Func::greatest([
        Expr::col(Asterisk).count().cast_as("integer"),
        Expr::col(("uid", UserCol::PlayCount)).max().if_null(1),
    ]);
    query
        .expr_as(Expr::col(("s", EntCol::Id)), "entity_id")
        .columns([EntCol::Genres, EntCol::Studios, EntCol::Tags].map(|col| ("s", col)))
        .expr_as(favorite, "is_favorite")
        .expr_as(play_count, "play_count")
        .join_as(
            JoinType::InnerJoin,
            MediaVersions,
            "sv",
            Expr::col(("sv", VerCol::Id)).equals(("ep", EntCol::SeriesId)),
        )
        .join_as(
            JoinType::InnerJoin,
            MediaEntities,
            "s",
            Expr::col(("s", EntCol::Id)).equals(("sv", VerCol::EntityId)),
        )
        .and_where(alias_col_eq_any(
            Alias::new("s"),
            EntCol::LibraryId,
            allowed_library_ids.to_vec(),
        ))
        .and_where(Expr::col(("ep", EntCol::Type)).eq(Expr::Constant("Episode".into())))
        .and_where(Expr::col(("ep", EntCol::SeriesId)).is_not_null())
        .and_where(Expr::col(("s", EntCol::Type)).eq("Series"))
        .and_where(Expr::cust("ep.user_data_key <> ''"))
        .group_by_col(("s", EntCol::Id))
        .order_by("is_favorite", Order::Desc)
        .order_by_expr_with_nulls(last_played().max(), Order::Desc, NullOrdering::Last)
        .order_by(("s", EntCol::Id), Order::Desc);
    query
}

/// Build a per-user taste profile from recently played or favorited Movies,
/// Series, and Episodes (rolled up to their parent Series) within
/// `allowed_library_ids`.
pub async fn load_user_taste_profile(
    pool: &PgPool,
    user_id: Uuid,
    seed_days: i32,
    allowed_library_ids: &[i64],
) -> AppResult<UserTasteProfile> {
    if allowed_library_ids.is_empty() {
        return Ok(UserTasteProfile::default());
    }
    let clamped_days = seed_days.clamp(1, 365);
    let db = orm_db(pool);
    let direct_rows = fetch_rows(
        &db,
        &direct_seeds(user_id, clamped_days, allowed_library_ids),
    )
    .await?;
    let episode_series_rows = fetch_rows(
        &db,
        &episode_series_seeds(user_id, clamped_days, allowed_library_ids),
    )
    .await?;
    Ok(build_taste_profile(direct_rows, episode_series_rows))
}

#[cfg(test)]
mod tests {
    use sea_orm::DbBackend;
    use serde_json::json;

    use super::*;

    #[test]
    fn seed_queries_keep_partial_index_predicates_literal() {
        for (alias, query) in [
            ("me", direct_seeds(Uuid::nil(), 30, &[1])),
            ("ep", episode_series_seeds(Uuid::nil(), 30, &[1])),
        ] {
            let sql = DbBackend::Postgres.build(&query).sql;
            assert!(sql.contains(&format!("{alias}.user_data_key <> ''")));
            assert!(sql.contains("uid.is_favorite = TRUE"));
            assert!(sql.contains("uid.played = TRUE"));
            if alias == "ep" {
                assert!(
                    sql.replace('"', "").contains("ep.type = 'Episode'"),
                    "{sql}"
                );
            }
        }
    }

    #[test]
    fn deduplicates_entities_taking_max_weight_and_normalizes_top_buckets() {
        let direct = vec![
            TasteSeedRow {
                entity_id: 1,
                genres: json!(["Sci-Fi", " sci-fi ", "Thriller"]),
                studios: json!([{"Name": "A24"}, "Warner Bros"]),
                tags: json!(["Mind-Bending", "IMAX"]),
                is_favorite: false,
                play_count: 1, // weight = 2.0
            },
            TasteSeedRow {
                entity_id: 2,
                genres: json!(["Sci-Fi"]),
                studios: json!([{"name": "a24"}]),
                tags: json!(["IMAX"]),
                is_favorite: true,
                play_count: 4, // weight = 4.5
            },
        ];
        // Same series entity_id=1 rolled up from episodes with higher weight (3.5 > 2.0)
        let rolled_up = vec![TasteSeedRow {
            entity_id: 1,
            genres: json!(["Sci-Fi", "Thriller"]),
            studios: json!([{"Name": "A24"}, "Warner Bros"]),
            tags: json!(["Mind-Bending", "IMAX"]),
            is_favorite: false,
            play_count: 6, // clamped to 4 -> weight = 3.5
        }];

        let profile = build_taste_profile(direct, rolled_up);
        assert_eq!(profile.seed_count, 2);

        // sci-fi: 3.5 + 4.5 = 8.0 -> scaled to 10.0
        // thriller: 3.5 -> scaled to (3.5 / 8.0) * 10.0 = 4.375
        assert_eq!(profile.top_genres[0].0, "sci-fi");
        assert!((profile.top_genres[0].1 - 10.0).abs() < 1e-5);
        assert_eq!(profile.top_genres[1].0, "thriller");
        assert!((profile.top_genres[1].1 - 4.375).abs() < 1e-5);

        // a24: 8.0 -> 5.0, warner bros: 3.5 -> 2.1875
        assert_eq!(profile.top_studios[0].0, "a24");
        assert!((profile.top_studios[0].1 - 5.0).abs() < 1e-5);
        assert_eq!(profile.top_studios[1].0, "warner bros");
        assert!((profile.top_studios[1].1 - 2.1875).abs() < 1e-5);

        // imax: 8.0 -> 5.0, mind-bending: 3.5 -> 2.1875
        assert_eq!(profile.top_tags[0].0, "imax");
        assert!((profile.top_tags[0].1 - 5.0).abs() < 1e-5);
        assert_eq!(profile.top_tags[1].0, "mind-bending");
        assert!((profile.top_tags[1].1 - 2.1875).abs() < 1e-5);
    }

    #[test]
    fn truncates_taxonomy_buckets_to_limits() {
        let genres: Vec<String> = (0..20).map(|i| format!("genre-{i:02}")).collect();
        let studios: Vec<String> = (0..15).map(|i| format!("studio-{i:02}")).collect();
        let tags: Vec<String> = (0..15).map(|i| format!("tag-{i:02}")).collect();
        let profile = build_taste_profile(
            vec![TasteSeedRow {
                entity_id: 99,
                genres: json!(genres),
                studios: json!(studios),
                tags: json!(tags),
                is_favorite: true,
                play_count: 1,
            }],
            vec![],
        );
        assert_eq!(profile.seed_count, 1);
        assert_eq!(profile.top_genres.len(), TOP_GENRES_LIMIT);
        assert_eq!(profile.top_studios.len(), TOP_STUDIOS_LIMIT);
        assert_eq!(profile.top_tags.len(), TOP_TAGS_LIMIT);
    }

    #[test]
    fn empty_seeds_produce_empty_profile() {
        assert_eq!(
            build_taste_profile(vec![], vec![]),
            UserTasteProfile::default()
        );
    }
}
