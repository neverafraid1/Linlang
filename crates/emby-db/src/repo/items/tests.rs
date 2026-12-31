use super::query::{
    ItemQuery, MAX_ITEM_QUERY_LIMIT, effective_item_query_limit, escaped_substring_pattern,
    item_query_can_include_series,
};
use super::write::normalized_community_rating;
use super::{
    inherited_official_rating_sql, inherited_parental_rating_value_sql,
    matches_inherited_parental_rating_limit, matches_parental_rating_limit, parental_rating_value,
};
use uuid::Uuid;

#[test]
fn trusted_bindings_match_content_alias_case_but_opaque_ids_keep_case() -> crate::DbResult<()> {
    let ids = serde_json::json!({"Imdb":"TT123", "Tmdb":"T123", "Opaque":"AxY"});
    let pairs = super::provider_bindings::provider_pairs(&ids)?;
    let trusted = crate::repo::user_data_key::trusted_provider_pairs_from_json(&ids);
    assert_eq!(trusted.len(), 2);
    assert!(trusted.iter().all(|pair| pairs.contains(pair)));
    assert!(pairs.contains(&("opaque".to_string(), "AxY".to_string())));
    Ok(())
}

#[test]
fn search_patterns_treat_sql_wildcards_as_literal_text() {
    assert_eq!(escaped_substring_pattern(r"100%_A\B"), r"%100\%\_a\\b%");
}

#[test]
fn raw_search_keeps_bigrams_verbatim_and_escapes_each_like_pattern() {
    let term = r"100%_A\B";
    for (escape, expected) in [
        (
            escaped_substring_pattern as fn(&str) -> String,
            r"%100\%\_a\\b%",
        ),
        (crate::repo::escape_like_substring, r"%100\%\_A\\B%"),
    ] {
        let mut patterns = crate::repo::search_patterns(term, false, escape);
        let first = patterns.next().map(|p| (p.term, p.pattern, p.raw));
        assert_eq!(first, Some((term.to_owned(), expected.to_owned(), true)));
        assert!(patterns.next().is_none());
    }
}

#[test]
fn positional_policy_keeps_slots_and_inclusive_index_guards() {
    use crate::repo::{BlockedUnratedItems, positional_policy_filter};

    let input = ["  Family ".to_owned(), " ".to_owned()];
    let (tags, inclusive) =
        positional_policy_filter("ep", 8, Some(&input), true, BlockedUnratedItems::NONE);
    assert_eq!(tags, Some(vec!["family".to_owned()]));
    assert!(inclusive.contains("$8::INTEGER"));
    assert!(inclusive.contains("$10::BOOLEAN"));
    assert!(inclusive.contains("jsonb_typeof(ep.tags) = 'array'"));
    assert!(inclusive.contains("ep.tags <> '[]'::jsonb"));
    assert!(inclusive.contains("linlang_normalized_text_array(ep.tags) ?| $9"));

    let (_, exclusive) =
        positional_policy_filter("ep", 8, Some(&input), false, BlockedUnratedItems::NONE);
    assert!(
        exclusive.contains(
            "ep.tags = '[]'::jsonb OR NOT (linlang_normalized_text_array(ep.tags) ?| $9)"
        )
    );
    let (tags, absent) =
        positional_policy_filter("ep", 8, Some(&input[1..]), true, BlockedUnratedItems::NONE);
    assert!(tags.is_none());
    assert!(absent.contains("$9::TEXT[] IS NULL"));
    assert!(absent.contains("$10::BOOLEAN"));
}

#[test]
fn insert_json_defaults_keep_lists_maps_and_extra_data_distinct() {
    let item = super::MediaItemInsert::default();
    for list in [
        item.media_sources,
        item.media_streams,
        item.people,
        item.genres,
        item.studios,
        item.tags,
        item.chapters,
        item.external_urls,
        item.remote_trailers,
        item.locked_fields,
    ] {
        assert_eq!(list, serde_json::json!([]));
    }
    assert_eq!(item.provider_ids, serde_json::json!({}));
    assert!(item.extra_data.is_null());
}

#[test]
fn item_query_omits_limit_when_the_client_did_not_page() {
    let mut query = ItemQuery {
        limit: Some(12_000),
        ..Default::default()
    };
    assert_eq!(effective_item_query_limit(&query), Some(12_000));

    query.limit = Some(i64::MAX);
    assert_eq!(
        effective_item_query_limit(&query),
        Some(MAX_ITEM_QUERY_LIMIT)
    );
    query.limit = Some(-1);
    assert_eq!(effective_item_query_limit(&query), Some(0));
    query.limit = None;
    assert_eq!(effective_item_query_limit(&query), None);
}

#[test]
fn entity_count_avoids_versions_unless_required_by_filters() {
    let mut query = ItemQuery {
        library_id: Some(10),
        item_type: Some("Movie".into()),
        is_folder: Some(false),
        collapse_media_versions: true,
        ..Default::default()
    };
    let by_entity = |q: &ItemQuery| super::query::can_use_entity_primary_version_fast_path(q, true);
    assert!(by_entity(&query));
    query.user_id = Some(Uuid::new_v4());
    assert!(by_entity(&query));
    query.collection_id = Some(20);
    assert!(!by_entity(&query));
    query.collection_id = None;
    query.name_contains = Some("iron man".into());
    assert!(by_entity(&query));
    query.audio_codecs = Some(vec!["aac".into()]);
    assert!(!by_entity(&query));
    query.audio_codecs = None;
    query.subtitle_codecs = Some(vec!["subrip".into()]);
    assert!(!by_entity(&query));
    query.subtitle_codecs = None;
    query.item_type = Some("Video".into());
    assert!(!by_entity(&query));
}

#[test]
fn person_filter_skips_series_child_lookup_for_episode_only_requests() {
    let mut query = ItemQuery {
        item_types: Some(vec!["Episode".into()]),
        ..Default::default()
    };
    assert!(!item_query_can_include_series(&query));

    query.item_types = Some(vec!["Series".into(), "Episode".into()]);
    assert!(item_query_can_include_series(&query));
}

#[test]
fn entity_primary_version_fast_path_guards_version_filters_and_sorts() {
    use super::query::{can_use_entity_primary_version_fast_path, item_query_is_catalog_only};

    let mut query = ItemQuery {
        item_types: Some(vec!["Movie".into(), "Series".into()]),
        sort_by: Some("DateCreated".into()),
        collapse_media_versions: true,
        ..Default::default()
    };
    assert!(can_use_entity_primary_version_fast_path(&query, true));
    assert!(!can_use_entity_primary_version_fast_path(&query, false));
    assert!(item_query_is_catalog_only(&query));

    query.name_contains = Some("三体".into());
    assert!(can_use_entity_primary_version_fast_path(&query, true));

    query.sort_by = Some("Runtime".into());
    assert!(!can_use_entity_primary_version_fast_path(&query, true));

    query.sort_by = Some("Runtime,SortName".into());
    assert!(!can_use_entity_primary_version_fast_path(&query, true));

    query.sort_by = Some("DatePlayed,SortName".into());
    assert!(!can_use_entity_primary_version_fast_path(&query, true));

    query.sort_by = Some("DateLastContentAdded,SortName".into());
    assert!(can_use_entity_primary_version_fast_path(&query, true));

    query.sort_by = Some("DateCreated,SortName".into());
    query.audio_codecs = Some(vec!["aac".into()]);
    assert!(!can_use_entity_primary_version_fast_path(&query, true));

    query.audio_codecs = None;
    query.subtitle_codecs = Some(vec!["ass".into()]);
    assert!(!can_use_entity_primary_version_fast_path(&query, true));

    query.subtitle_codecs = None;
    query.is_hd = Some(true);
    assert!(!can_use_entity_primary_version_fast_path(&query, true));

    query.is_hd = None;
    query.user_id = Some(uuid::Uuid::new_v4());
    query.is_played = Some(false);
    assert!(can_use_entity_primary_version_fast_path(&query, true));

    query.is_played = None;
    query.is_favorite = Some(true);
    assert!(can_use_entity_primary_version_fast_path(&query, true));

    query.is_favorite = None;
    query.is_resumable = Some(false);
    assert!(can_use_entity_primary_version_fast_path(&query, true));

    query.is_resumable = None;
    query.user_id = None;
    query.item_types = Some(vec!["Series".into()]);
    assert!(item_query_is_catalog_only(&query));

    query.item_types = Some(vec!["Video".into()]);
    assert!(!can_use_entity_primary_version_fast_path(&query, true));
}

#[test]
fn keeps_emby_scale_community_ratings() {
    assert_eq!(normalized_community_rating(Some(0.0)), Some(0.0));
    assert_eq!(normalized_community_rating(Some(7.5)), Some(7.5));
    assert_eq!(normalized_community_rating(Some(10.0)), Some(10.0));
}

#[test]
fn drops_non_emby_scale_community_ratings() {
    assert_eq!(normalized_community_rating(Some(-0.1)), None);
    assert_eq!(normalized_community_rating(Some(77776.0)), None);
    assert_eq!(normalized_community_rating(Some(f32::NAN)), None);
}

#[test]
fn parental_rating_values_match_reference_emby_samples() {
    for (rating, expected) in [
        ("TV-Y", 1),
        ("TV-Y7", 3),
        ("TV-Y7-FV", 4),
        ("PG", 5),
        ("PG-13", 7),
        ("TV-14", 8),
        ("US:TV-14", 8),
        ("GB-15", 8),
        ("FR-16", 9),
        ("TV-MA", 9),
        ("NC-17", 10),
        ("RU-18+", 10),
        ("UR", 15),
        ("17", 17),
    ] {
        assert_eq!(parental_rating_value(Some(rating)), expected, "{rating}");
    }
    assert_eq!(parental_rating_value(None), 0);
    assert_eq!(parental_rating_value(Some("unrecognized")), 1000);
}

#[test]
fn parental_rating_limit_keeps_unrated_items_but_denies_negative_limit() {
    assert!(matches_parental_rating_limit(None, None));
    assert!(matches_parental_rating_limit(None, Some(0)));
    assert!(!matches_parental_rating_limit(Some("TV-MA"), Some(0)));
    assert!(matches_parental_rating_limit(Some("TV-MA"), Some(9)));
    assert!(!matches_parental_rating_limit(None, Some(-1)));
}

#[test]
fn child_items_inherit_their_series_rating_for_parental_checks() {
    assert!(!matches_inherited_parental_rating_limit(
        None,
        Some("16"),
        Some(0)
    ));
    assert!(matches_inherited_parental_rating_limit(
        None,
        Some("16"),
        Some(16)
    ));
    assert!(matches_inherited_parental_rating_limit(
        Some("TV-Y"),
        Some("TV-MA"),
        Some(1)
    ));
    let sql = inherited_parental_rating_value_sql("episode");
    assert!(sql.contains("episode.tv_parent_id"));
    assert!(sql.contains("series_entity.type = 'Series'"));

    let official_rating_sql = inherited_official_rating_sql("episode");
    assert!(official_rating_sql.contains("episode.tv_parent_id"));
    assert!(
        official_rating_sql.contains("NULLIF(public.linlang_trim_ws(episode.official_rating), '')")
    );
    assert!(official_rating_sql.contains("series_entity.type = 'Series'"));
}

#[test]
fn derived_total_from_page_skips_count_only_when_exact() {
    use super::derived_total_from_page;

    assert_eq!(derived_total_from_page(0, None, 3), Some(3));
    assert_eq!(derived_total_from_page(0, Some(50), 12), Some(12));
    assert_eq!(derived_total_from_page(0, Some(50), 50), None);
    assert_eq!(derived_total_from_page(0, Some(0), 0), None);
    assert_eq!(derived_total_from_page(50, Some(50), 12), Some(62));
    assert_eq!(derived_total_from_page(50, Some(50), 0), None);
    assert_eq!(derived_total_from_page(50, None, 12), None);
}

#[test]
fn probe_preserves_external_subtitles_and_syncs_source_streams() {
    use serde_json::json;
    let mut sources = json!([{"Id": "first"}, {"Id": "second"}]);
    let probed = json!([{"Index": 0, "Type": "Video"}, {"Index": 1, "Type": "Audio"}]);
    let merged = super::write::merge_external_subtitles(
        &probed,
        vec![
            json!({"Index": 0, "Type": "Subtitle", "IsExternal": true, "Path": "sidecar.srt"}),
            json!({"Index": 9, "Type": "Subtitle", "Path": "upload.srt"}),
            json!({"Index": 3, "Type": "Subtitle", "Path": "sidecar.srt"}),
            json!({"Index": 4, "Type": "Subtitle"}),
            json!({"Index": 5, "Type": "Subtitle", "IsExternal": false, "Path": "old.mkv"}),
            json!({"Index": 6, "Type": "Subtitle", "Path": "old.mkv"}),
            json!({"Index": 7, "Type": "Subtitle", "IsExternal": false, "Path": "old.srt"}),
            json!({"Index": 8, "Type": "Subtitle", "Path": "bitmap.SUP"}),
        ],
    );
    assert_eq!(merged.as_array().unwrap().len(), 5);
    assert_eq!(merged[2]["Index"], 2);
    assert_eq!(merged[3]["Index"], 9);
    assert_eq!(merged[4]["Path"], "bitmap.SUP");
    super::write::sync_source_streams(&mut sources, &merged);
    assert_eq!(sources[0]["MediaStreams"], merged);
    assert_eq!(sources[1]["MediaStreams"], merged);
}

#[test]
fn entity_fast_path_accepts_proven_movie_virtual_rules_and_rejects_all_exclusions() {
    use super::query::{
        VirtualLibraryQuery, can_use_entity_primary_version_fast_path, hdr_stream_predicate_sql,
        virtual_pool_order_sql, virtual_rule_has_predicates,
    };
    use super::sort::{SortDirection, SqlSortTerm};

    let mut query = ItemQuery {
        library_id: Some(10),
        item_type: Some("Movie".into()),
        is_folder: Some(false),
        collapse_media_versions: true,
        ..Default::default()
    };
    assert!(can_use_entity_primary_version_fast_path(&query, true));

    // Pure entity-only Movie virtual rule is sound on the entity fast path.
    query.virtual_rule = Some(VirtualLibraryQuery {
        min_production_year: Some(2020),
        rule_min_community_rating: Some(7.5),
        required_genres_any: Some(vec!["Sci-Fi".into()]),
        required_tags_all: Some(vec!["4k".into()]),
        rule_is_played: Some(false),
        ..Default::default()
    });
    assert!(can_use_entity_primary_version_fast_path(&query, true));
    assert!(!can_use_entity_primary_version_fast_path(&query, false));

    // All 9 version/pool/pin/seed/taste/content-group exclusions MUST be rejected.
    let mut excluded_rules = vec![
        VirtualLibraryQuery {
            min_video_width: Some(3840),
            ..Default::default()
        },
        VirtualLibraryQuery {
            hdr_mode: Some("hdr".into()),
            ..Default::default()
        },
        VirtualLibraryQuery {
            hdr_mode: Some("any".into()),
            ..Default::default()
        },
        VirtualLibraryQuery {
            min_runtime_ticks: Some(60_000_000),
            ..Default::default()
        },
        VirtualLibraryQuery {
            max_runtime_ticks: Some(120_000_000),
            ..Default::default()
        },
        VirtualLibraryQuery {
            pinned_item_ids: vec![42],
            ..Default::default()
        },
        VirtualLibraryQuery {
            max_pool_items: Some(20),
            ..Default::default()
        },
        VirtualLibraryQuery {
            deterministic_random_seed: Some("vl:1:day:2026-01-02".into()),
            ..Default::default()
        },
        VirtualLibraryQuery {
            taste_profile: Some(super::taste::UserTasteProfile::default()),
            ..Default::default()
        },
    ];
    for rule in excluded_rules.drain(..) {
        let candidate = ItemQuery {
            virtual_rule: Some(rule),
            ..query.clone()
        };
        assert!(
            !can_use_entity_primary_version_fast_path(&candidate, true),
            "excluded virtual rule must reject entity fast path: {candidate:?}"
        );
    }

    let content_grouped = ItemQuery {
        group_virtual_pool_by_content: true,
        ..query.clone()
    };
    assert!(!can_use_entity_primary_version_fast_path(
        &content_grouped,
        true
    ));

    // Hierarchy/user-filter parity guard: Series, Season, Episode, and Mixed types MUST be rejected.
    for (single, multi) in [
        (Some("Series"), None),
        (Some("Season"), None),
        (Some("Episode"), None),
        (None, Some(vec!["Movie".into(), "Series".into()])),
        (None, Some(vec!["Series".into()])),
        (None, None),
    ] {
        let candidate = ItemQuery {
            item_type: single.map(str::to_owned),
            item_types: multi,
            ..query.clone()
        };
        assert!(
            !can_use_entity_primary_version_fast_path(&candidate, true),
            "non-Movie-only virtual rule must reject entity fast path"
        );
    }

    // Client version filters and non-entity sorts also remain strictly rejected.
    for mutate in [
        (|q: &mut ItemQuery| q.is_hd = Some(true)) as fn(&mut ItemQuery),
        |q| q.has_subtitles = Some(true),
        |q| q.ids = Some(vec![1]),
        |q| q.exclude_ids = Some(vec![1]),
        |q| q.sort_by = Some("Runtime".into()),
        |q| q.sort_by = Some("DatePlayed".into()),
    ] {
        let mut candidate = query.clone();
        mutate(&mut candidate);
        assert!(!can_use_entity_primary_version_fast_path(&candidate, true));
    }

    let hdr = hdr_stream_predicate_sql("version.media_streams", "hdr").unwrap();
    assert!(hdr.contains("version.media_streams"));
    assert!(hdr.contains("dolbyvision"));
    let dv = hdr_stream_predicate_sql("epv.media_streams", "dolby_vision").unwrap();
    assert!(dv.contains("epv.media_streams"));
    assert!(dv.contains("dovi"));
    let hdr10 = hdr_stream_predicate_sql("version.media_streams", "hdr10").unwrap();
    assert!(hdr10.contains("hdr10%"));
    assert!(hdr_stream_predicate_sql("version.media_streams", "any").is_none());

    let mut vr = VirtualLibraryQuery::default();
    assert!(!virtual_rule_has_predicates(&vr, false));
    vr.rule_is_played = Some(false);
    assert!(!virtual_rule_has_predicates(&vr, false));
    assert!(virtual_rule_has_predicates(&vr, true));

    let terms = vec![SqlSortTerm::column(
        "media_items.community_rating",
        SortDirection::Descending,
    )];
    let default_order = virtual_pool_order_sql(&vr, &terms, "", "DESC");
    assert!(default_order.starts_with("_v_pin_rank ASC, _v_pin_pos ASC, _sort_0 DESC NULLS LAST"));

    vr.deterministic_random_seed = Some("vl:1:day:2026-01-02".into());
    let random_order = virtual_pool_order_sql(&vr, &terms, "page.", "DESC");
    assert_eq!(
        random_order,
        "page._v_pin_rank ASC, page._v_pin_pos ASC, page._v_rand_hash ASC, page._selected_version_id ASC"
    );

    vr.taste_profile = Some(super::taste::UserTasteProfile::default());
    let taste_order = virtual_pool_order_sql(&vr, &terms, "page.", "DESC");
    assert_eq!(
        taste_order,
        "page._v_pin_rank ASC, page._v_pin_pos ASC, page._v_taste_score DESC, page._v_rand_hash ASC, page._selected_version_id DESC"
    );
}

#[test]
fn name_contains_whitespace_normalization_preserves_interior_spaces_and_wildcards() {
    let mut query = ItemQuery {
        name_contains: Some("   \t \n ".into()),
        ..Default::default()
    };
    assert_eq!(query.normalized_name_contains(), None);
    assert!(!super::query::has_extra_filters(&query));

    query.name_contains = Some("  Iron Man 100%_A\\B  ".into());
    assert_eq!(query.normalized_name_contains(), Some("Iron Man 100%_A\\B"));
    assert!(super::query::has_extra_filters(&query));
    assert_eq!(
        escaped_substring_pattern(query.normalized_name_contains().unwrap()),
        r"%iron man 100\%\_a\\b%"
    );
}

#[test]
fn similar_items_sql_short_circuits_empty_source_genres_inside_sql() {
    let sql = super::lookup::similar_items_sql("Movie", "media_items.id", "TRUE");
    assert!(
        sql.contains("jsonb_typeof(entity.genres) = 'array'"),
        "{sql}"
    );
    assert!(sql.contains("entity.genres <> '[]'::jsonb"), "{sql}");
    assert!(sql.contains("WHERE EXISTS (SELECT 1 FROM source)"), "{sql}");
    assert!(sql.contains("media_items.library_id = ANY($4)"), "{sql}");
}

#[test]
fn unbounded_virtual_rule_pushdown_helpers_and_placeholder_shifting() {
    use super::query::VirtualLibraryQuery;
    use sea_orm::sea_query::PostgresQueryBuilder;

    let pure = VirtualLibraryQuery {
        min_production_year: Some(2020),
        required_genres_any: Some(vec!["Drama".into()]),
        ..Default::default()
    };
    assert!(pure.is_unbounded_pure_rule());
    assert!(
        !VirtualLibraryQuery {
            max_pool_items: Some(10),
            ..pure.clone()
        }
        .is_unbounded_pure_rule()
    );
    assert!(
        !VirtualLibraryQuery {
            pinned_item_ids: vec![7],
            ..pure.clone()
        }
        .is_unbounded_pure_rule()
    );
    assert!(
        !VirtualLibraryQuery {
            deterministic_random_seed: Some("seed".into()),
            ..pure.clone()
        }
        .is_unbounded_pure_rule()
    );
    assert!(
        !VirtualLibraryQuery {
            taste_profile: Some(super::taste::UserTasteProfile::default()),
            ..pure.clone()
        }
        .is_unbounded_pure_rule()
    );

    // Placeholder shifting preserves regex literals, single/double quotes, and dollar quotes.
    let shifted = ItemQuery::shift_pg_placeholders(
        r#"WHERE a = $1 AND b ~ '^[0-9]{1,4}$' AND c = 'lit''$2' AND "col$3" = $2 AND d = $$raw $4$$ AND e = $10"#,
        7,
    );
    assert_eq!(
        shifted,
        r#"WHERE a = $8 AND b ~ '^[0-9]{1,4}$' AND c = 'lit''$2' AND "col$3" = $9 AND d = $$raw $4$$ AND e = $17"#
    );

    let rule_query = ItemQuery {
        library_ids: Some(vec![10]),
        item_types: Some(vec!["Movie".into(), "Series".into()]),
        collapse_media_versions: true,
        virtual_rule: Some(pure),
        ..Default::default()
    };
    let (resumable_sql, _) = super::lookup::playable_scope_for_virtual_query_select(
        &rule_query,
        Some(Uuid::nil()),
        &[10],
        crate::repo::VisibilityPolicy::default(),
    )
    .build(PostgresQueryBuilder);
    assert!(
        resumable_sql.contains(r#"WITH "matched" AS"#),
        "{resumable_sql}"
    );
    assert!(
        resumable_sql.contains(r#""resumable_contents" AS"#),
        "{resumable_sql}"
    );
    assert!(resumable_sql.contains("UNION"), "{resumable_sql}");

    let (coll_sql, _) =
        super::lookup::collection_member_scope_for_virtual_query_select(&rule_query)
            .build(PostgresQueryBuilder);
    assert!(coll_sql.contains(r#"WITH "matched" AS"#), "{coll_sql}");
    assert!(coll_sql.contains("collection_items"), "{coll_sql}");
}
