use super::*;

#[test]
fn multipart_info_detects_cd_suffix() {
    let info = multipart_info("/media/Movie Name CD2.mkv").unwrap();
    assert_eq!(info.dir_key, "/media");
    assert_eq!(info.base_key, "moviename");
    assert_eq!(info.part_number, 2);
}

#[test]
fn multipart_info_detects_part_suffix() {
    let first = multipart_info("/media/Movie.Name.Part 01.mp4").unwrap();
    let second = multipart_info("/media/Movie Name - part2.mp4").unwrap();
    assert_eq!(first.base_key, second.base_key);
    assert_eq!(first.part_number, 1);
    assert_eq!(second.part_number, 2);
}

#[test]
fn empty_theme_media_result_matches_emby_empty_shape() {
    assert_eq!(
        empty_theme_media_result(42),
        json!({
            "ThemeVideosResult": { "OwnerId": 42, "Items": [], "TotalRecordCount": 0 },
            "ThemeSongsResult": { "OwnerId": 42, "Items": [], "TotalRecordCount": 0 },
            "SoundtrackSongsResult": { "OwnerId": 0, "Items": [], "TotalRecordCount": 0 },
        })
    );
}

#[test]
fn invalid_browse_user_id_matches_emby_plain_text_error() {
    let auth = AuthenticatedUser {
        user_id: Uuid::nil(),
        user_name: None,
        is_admin: true,
        is_api_key: true,
        device_id: String::new(),
        client_name: None,
        token: String::new(),
        session_id: String::new(),
    };
    match user_id_from_query(&auth, Some("not-an-id")).unwrap_err() {
        error @ AppError::InvalidMediaId => {
            assert_eq!(error.to_string(), "Unrecognized Guid format.");
        }
        error => panic!("expected plain-text Emby error, got {error:?}"),
    }
}

#[test]
fn recommendation_limits_preserve_emby_parse_failures() {
    assert_eq!(parse_recommendation_limit(None).unwrap(), None);
    assert_eq!(parse_recommendation_limit(Some("0")).unwrap(), Some(0));
    assert_eq!(parse_recommendation_limit(Some("-1")).unwrap(), Some(-1));
    let error = parse_recommendation_limit(Some("not-a-number")).unwrap_err();
    assert!(matches!(error, AppError::InvalidBrowseFilter(_)));
    assert_eq!(
        error.to_string(),
        "The input string 'not-a-number' was not in a correct format."
    );
}

#[test]
fn recommendation_parent_validation_accepts_emby_resource_id_forms() {
    assert!(validate_recommendation_parent_id("42").is_ok());
    assert!(validate_recommendation_parent_id("0").is_ok());
    let error = validate_recommendation_parent_id("not-an-item").unwrap_err();
    assert_eq!(error.to_string(), "Unrecognized Guid format.");
}

#[test]
fn show_resource_errors_preserve_emby_literals() {
    assert!(is_well_formed_media_id("42"));
    assert!(is_well_formed_media_id("0"));
    assert!(!is_well_formed_media_id("not-an-item"));

    match requested_show_item_not_found() {
        error @ AppError::MissingShow => {
            assert_eq!(
                error.to_string(),
                "找不到所请求的项目。可能已从服务器中删除了。"
            );
        }
        other => panic!("expected plain-text Emby error, got {other:?}"),
    }
}

#[test]
fn episode_query_scope_accepts_yamby_season_path() {
    let mut by_id = ItemQuery::default();
    apply_episode_scope(&mut by_id, 100, Some(101), Some("1")).unwrap();
    assert_eq!(by_id.season_id, Some(101));
    assert_eq!(by_id.series_id, None);
    assert_eq!(by_id.parent_index_number, None);

    let mut by_number = ItemQuery::default();
    apply_episode_scope(&mut by_number, 100, None, Some("4")).unwrap();
    assert_eq!(by_number.season_id, None);
    assert_eq!(by_number.series_id, Some(100));
    assert_eq!(by_number.parent_index_number, Some(4));
}

#[test]
fn show_season_parser_matches_emby_empty_and_format_behavior() {
    assert_eq!(parse_show_season_number(None).unwrap(), None);
    assert_eq!(parse_show_season_number(Some("   ")).unwrap(), None);
    assert_eq!(parse_show_season_number(Some(" 2 ")).unwrap(), Some(2));

    let malformed = parse_show_season_number(Some("wat")).unwrap_err();
    assert_eq!(
        malformed.to_string(),
        "The input string 'wat' was not in a correct format."
    );
    let overflow = parse_show_season_number(Some("2147483648")).unwrap_err();
    assert_eq!(
        overflow.to_string(),
        "Value was either too large or too small for an Int32."
    );
}

#[test]
fn show_browse_total_can_be_suppressed_without_hiding_items() {
    assert_eq!(browse_total_record_count(&BrowseQuery::default(), 7), 7);
    assert_eq!(
        browse_total_record_count(
            &BrowseQuery {
                enable_total_record_count: Some(false),
                ..Default::default()
            },
            7,
        ),
        0
    );
}

#[test]
fn show_browse_filters_follow_emby_item_filter_precedence() {
    let query = BrowseQuery {
        filters: Some("IsUnplayed,IsFavorite".into()),
        ..Default::default()
    };
    assert_eq!(browse_requested_is_played(&query), Some(false));
    assert_eq!(browse_requested_is_favorite(&query), Some(true));

    let direct_value_wins = BrowseQuery {
        is_played: Some(false),
        filters: Some("IsPlayed".into()),
        ..Default::default()
    };
    assert_eq!(browse_requested_is_played(&direct_value_wins), Some(false));
}

#[test]
fn show_browse_sort_options_keep_emby_episode_defaults() {
    assert_eq!(
        show_sort_options(&BrowseQuery {
            sort_order: Some("Descending".into()),
            ..Default::default()
        }),
        ("ParentIndexNumber".into(), "Ascending".into())
    );
    assert_eq!(
        show_sort_options(&BrowseQuery {
            sort_by: Some("IndexNumber".into()),
            sort_order: Some("Descending".into()),
            ..Default::default()
        }),
        ("IndexNumber".into(), "Descending".into())
    );
    assert_eq!(
        show_sort_options(&BrowseQuery {
            sort_by: Some("ParentIndexNumber,IndexNumber".into()),
            sort_order: Some("Descending".into()),
            ..Default::default()
        }),
        ("ParentIndexNumber".into(), "Descending".into())
    );
    assert_eq!(
        show_sort_options(&BrowseQuery {
            sort_by: Some("SortName".into()),
            sort_order: Some("Descending".into()),
            ..Default::default()
        }),
        ("ParentIndexNumber".into(), "Ascending".into())
    );
}

#[test]
fn library_folder_ancestors_match_emby_movie_and_series_paths() {
    let mut library = emby_db::models::LibraryRow {
        kind: "physical".into(),
        external_list_id: None,
        id: 10,
        name: "动画电影".into(),
        r#type: "movies".into(),
        paths: json!(["/CloudNAS/Movies/动画电影"]),
        options: json!({}),
        created_at: chrono::Utc::now(),
        last_scan_at: None,
    };

    let mut ancestors = Vec::new();
    append_library_folder_ancestors(
        &mut ancestors,
        Some("/CloudNAS/Movies/动画电影/1/101忠狗 (1961)/movie.mkv"),
        false,
        &library,
        "srv",
    );
    assert_eq!(ancestors.len(), 4);
    assert_eq!(ancestors[0]["Type"], "Folder");
    assert_eq!(ancestors[0]["Name"], "101忠狗 (1961)");
    assert_eq!(
        ancestors[0]["Path"],
        "/CloudNAS/Movies/动画电影/1/101忠狗 (1961)"
    );
    assert_eq!(ancestors[1]["Type"], "Folder");
    assert_eq!(ancestors[1]["Name"], "1");
    assert_eq!(ancestors[1]["Path"], "/CloudNAS/Movies/动画电影/1");
    assert_eq!(ancestors[2]["Type"], "Folder");
    assert_eq!(ancestors[2]["Id"], "10");
    assert_eq!(ancestors[2]["Path"], "/CloudNAS/Movies/动画电影");
    assert_eq!(ancestors[3]["Type"], "AggregateFolder");

    // Flat series under library root exposes a single Folder ancestor (library root).
    library.name = "动漫".into();
    library.paths = json!(["/CloudNAS/TV/动漫"]);
    let mut flat_series = Vec::new();
    append_library_folder_ancestors(
        &mut flat_series,
        Some("/CloudNAS/TV/动漫/进击的巨人 (2013)"),
        true,
        &library,
        "srv",
    );
    let folders: Vec<&Value> = flat_series
        .iter()
        .filter(|v| v["Type"] == "Folder")
        .collect();
    assert_eq!(folders.len(), 1);
    assert_eq!(folders[0]["Path"], "/CloudNAS/TV/动漫");

    // Nested series under letter subfolder exposes that subfolder as the single Folder ancestor.
    let mut nested_series = Vec::new();
    append_library_folder_ancestors(
        &mut nested_series,
        Some("/CloudNAS/TV/动漫/0/0.5的男人 (2023)"),
        true,
        &library,
        "srv",
    );
    let folders: Vec<&Value> = nested_series
        .iter()
        .filter(|v| v["Type"] == "Folder")
        .collect();
    assert_eq!(folders.len(), 1);
    assert_eq!(folders[0]["Path"], "/CloudNAS/TV/动漫/0");
    assert_eq!(nested_series[1]["Type"], "CollectionFolder");
    assert_eq!(nested_series[2]["Type"], "AggregateFolder");

    // Pathless anchor leaves ancestors untouched.
    let mut empty = Vec::new();
    append_library_folder_ancestors(&mut empty, None, true, &library, "srv");
    assert!(empty.is_empty());
}

#[test]
fn episode_list_selects_only_requested_payload_columns() {
    use emby_db::repo::items::MediaItemFields;
    let selected = |fields: &str| {
        BrowseQuery {
            fields: Some(fields.into()),
            ..Default::default()
        }
        .list_options(ItemProjection::ShowBrowse, false)
        .media_fields(None)
    };
    let basic = MediaItemFields::BASIC;
    assert_eq!(selected(""), basic);
    let no_art = BrowseQuery {
        enable_images: Some(false),
        ..Default::default()
    };
    assert_eq!(
        no_art
            .list_options(ItemProjection::ShowBrowse, false)
            .media_fields(None),
        MediaItemFields {
            images: false,
            ..basic
        }
    );
    assert!(
        no_art
            .list_options(ItemProjection::Detail, false)
            .media_fields(None)
            .images
    );
    assert_eq!(
        selected("Overview,PrimaryImageAspectRatio,ProviderIds,Path"),
        MediaItemFields {
            overview: true,
            provider_ids: true,
            ..basic
        }
    );
    assert_eq!(
        selected("People,Overview"),
        MediaItemFields {
            people: true,
            overview: true,
            ..basic
        }
    );
    for fields in ["Genres", "GenreItems"] {
        assert_eq!(
            selected(fields),
            MediaItemFields {
                genres: true,
                ..basic
            }
        );
    }
    for fields in ["Tags", "TagItems"] {
        assert_eq!(
            selected(fields),
            MediaItemFields {
                tags: true,
                ..basic
            }
        );
    }
    assert_eq!(
        selected("RealFrameRate"),
        MediaItemFields {
            media_streams: true,
            ..basic
        }
    );
    for fields in ["MediaSources", "MediaStreams", "Bitrate"] {
        assert_eq!(
            selected(fields),
            MediaItemFields {
                media_sources: true,
                media_streams: true,
                ..basic
            }
        );
    }
    assert_eq!(
        selected("Chapters,ExternalUrls,RemoteTrailers,Studios,LockedFields"),
        MediaItemFields {
            chapters: true,
            external_urls: true,
            remote_trailers: true,
            studios: true,
            locked_fields: true,
            ..basic
        }
    );
}

#[test]
fn show_episodes_cache_key_skips_high_cardinality_filters_and_tracks_all_params() {
    let user_a = Uuid::from_u128(1);
    let user_b = Uuid::from_u128(2);
    let base_access = UserAccessContext {
        is_admin: false,
        can_download: true,
        can_delete: false,
        stream_limited: false,
        visible_library_ids: vec![10, 20],
        parental_rating_limit: None,
        tag_visibility_policy: None,
        block_unrated: Default::default(),
    };
    let base_query = BrowseQuery {
        fields: Some("Overview,PrimaryImageAspectRatio".into()),
        ..Default::default()
    };
    let base_key = show_episodes_cache_key(user_a, 67257, &base_query, false, &base_access)
        .expect("standard browse query should be cacheable");

    // Uncached high-cardinality / rare filter parameters return None.
    type BrowseMutation = fn(&mut BrowseQuery);
    let uncached_cases: &[(&str, BrowseMutation)] = &[
        ("start_item_id", |q| q.start_item_id = Some("555".into())),
        ("adjacent_to", |q| q.adjacent_to = Some("555".into())),
        ("search_term", |q| q.search_term = Some("ep".into())),
        ("parent_id", |q| q.parent_id = Some("10".into())),
        ("ids", |q| q.ids = Some("100,101".into())),
        ("exclude_item_ids", |q| {
            q.exclude_item_ids = Some("100".into())
        }),
        ("filters", |q| q.filters = Some("IsPlayed".into())),
        ("is_played", |q| q.is_played = Some(true)),
        ("is_favorite", |q| q.is_favorite = Some(true)),
        ("has_overview", |q| q.has_overview = Some(true)),
        ("has_subtitles", |q| q.has_subtitles = Some(true)),
        ("is_special_season", |q| q.is_special_season = Some(false)),
    ];
    for &(label, mutate) in uncached_cases {
        let mut q = BrowseQuery {
            fields: base_query.fields.clone(),
            ..Default::default()
        };
        mutate(&mut q);
        assert!(
            show_episodes_cache_key(user_a, 67257, &q, false, &base_access).is_none(),
            "expected cache bypass for {label}"
        );
    }

    // Changing any output-affecting parameter produces a distinct cache key.
    assert_ne!(
        show_episodes_cache_key(user_b, 67257, &base_query, false, &base_access).unwrap(),
        base_key
    );
    assert_ne!(
        show_episodes_cache_key(user_a, 67258, &base_query, false, &base_access).unwrap(),
        base_key
    );
    assert_ne!(
        show_episodes_cache_key(user_a, 67257, &base_query, true, &base_access).unwrap(),
        base_key
    );
    // Any item-level visibility restriction must bypass the encoded episode
    // cache so out-of-band rating/tag updates take effect immediately.
    let mut rated_access = base_access.clone();
    rated_access.parental_rating_limit = Some(8);
    assert!(show_episodes_cache_key(user_a, 67257, &base_query, false, &rated_access).is_none());

    let mut tagged_access = base_access.clone();
    tagged_access.tag_visibility_policy = Some(crate::browse::access::TagVisibilityPolicy {
        tags: vec!["restricted".into()],
        inclusive: false,
    });
    assert!(show_episodes_cache_key(user_a, 67257, &base_query, false, &tagged_access).is_none());

    let mut unrated_access = base_access.clone();
    unrated_access.block_unrated = emby_db::repo::BlockedUnratedItems::SERIES;
    assert!(show_episodes_cache_key(user_a, 67257, &base_query, false, &unrated_access).is_none());

    let mut no_download_access = base_access.clone();
    no_download_access.can_download = false;
    assert_ne!(
        show_episodes_cache_key(user_a, 67257, &base_query, false, &no_download_access).unwrap(),
        base_key
    );
    let mut delete_access = base_access.clone();
    delete_access.can_delete = true;
    assert_ne!(
        show_episodes_cache_key(user_a, 67257, &base_query, false, &delete_access).unwrap(),
        base_key
    );
    let mut limited = base_access.clone();
    limited.stream_limited = true;
    assert_ne!(
        show_episodes_cache_key(user_a, 67257, &base_query, false, &limited).unwrap(),
        base_key
    );

    let variants: &[(&str, BrowseMutation)] = &[
        ("season_id", |q| q.season_id = Some("99".into())),
        ("season", |q| q.season = Some("2".into())),
        ("sort_by", |q| q.sort_by = Some("DateCreated".into())),
        ("sort_order", |q| q.sort_order = Some("Descending".into())),
        ("start_index", |q| q.start_index = Some(10)),
        ("limit", |q| q.limit = Some(20)),
        ("fields", |q| q.fields = Some("People".into())),
        ("enable_images", |q| q.enable_images = Some(false)),
        ("enable_image_types_empty", |q| {
            q.enable_image_types = Some(String::new());
        }),
        ("enable_image_types_primary", |q| {
            q.enable_image_types = Some("Primary".into());
        }),
        ("image_type_limit", |q| q.image_type_limit = Some(1)),
        ("enable_user_data", |q| q.enable_user_data = Some(false)),
        ("enable_total_record_count", |q| {
            q.enable_total_record_count = Some(false);
        }),
    ];
    for &(label, mutate) in variants {
        let mut q = BrowseQuery {
            fields: base_query.fields.clone(),
            ..Default::default()
        };
        mutate(&mut q);
        let variant_key = show_episodes_cache_key(user_a, 67257, &q, false, &base_access).unwrap();
        assert_ne!(
            variant_key, base_key,
            "cache key must vary when {label} changes"
        );
    }

    // Length-prefixed streaming prevents adjacent string fields from colliding.
    let split_a = BrowseQuery {
        season_id: Some("12".into()),
        season: Some("3".into()),
        ..base_query.clone()
    };
    let split_b = BrowseQuery {
        season_id: Some("1".into()),
        season: Some("23".into()),
        ..base_query.clone()
    };
    assert_ne!(
        show_episodes_cache_key(user_a, 67257, &split_a, false, &base_access).unwrap(),
        show_episodes_cache_key(user_a, 67257, &split_b, false, &base_access).unwrap(),
    );

    // Unsorted visible_library_ids share the same key; distinct sets differ.
    let mut reordered_access = base_access.clone();
    reordered_access.visible_library_ids = vec![20, 10];
    assert_eq!(
        show_episodes_cache_key(user_a, 67257, &base_query, false, &reordered_access).unwrap(),
        base_key
    );
    let mut different_libs_access = base_access.clone();
    different_libs_access.visible_library_ids = vec![10, 30];
    assert_ne!(
        show_episodes_cache_key(user_a, 67257, &base_query, false, &different_libs_access).unwrap(),
        base_key
    );

    // Excluded / unrelated BrowseQuery fields and whitespace-only bypassed fields do not alter key.
    let mut excluded_q = base_query.clone();
    excluded_q.user_id = Some(user_a.to_string());
    excluded_q.series_id = Some("999".into());
    excluded_q.category_limit = Some("5".into());
    excluded_q.item_limit = Some("8".into());
    excluded_q.inherit_from_parent = Some(true);
    excluded_q.search_term = Some("   ".into());
    excluded_q.parent_id = Some("  ".into());
    excluded_q.ids = Some(" , ".into());
    excluded_q.exclude_item_ids = Some(" ".into());
    excluded_q.filters = Some("   ".into());
    assert_eq!(
        show_episodes_cache_key(user_a, 67257, &excluded_q, false, &base_access).unwrap(),
        base_key
    );

    // Omitted and oversized limits converge to MAX_HTTP_ITEMS_LIMIT, and negative
    // limits converge to 0 so the episodes cache key matches the effective SQL bound.
    for equivalent_limit in [
        Some(crate::browse::params::MAX_HTTP_ITEMS_LIMIT),
        Some(999_999),
    ] {
        let mut q = base_query.clone();
        q.limit = equivalent_limit;
        assert_eq!(
            show_episodes_cache_key(user_a, 67257, &q, false, &base_access).unwrap(),
            base_key,
            "limit={equivalent_limit:?} must share the MAX_HTTP_ITEMS_LIMIT cache key"
        );
    }
    let mut zero_q = base_query.clone();
    zero_q.limit = Some(0);
    let mut neg_q = base_query.clone();
    neg_q.limit = Some(-5);
    let zero_key = show_episodes_cache_key(user_a, 67257, &zero_q, false, &base_access).unwrap();
    let neg_key = show_episodes_cache_key(user_a, 67257, &neg_q, false, &base_access).unwrap();
    assert_eq!(zero_key, neg_key);
    assert_ne!(zero_key, base_key);
}

#[tokio::test]
async fn item_ancestors_honors_query_user_id_and_enforces_user_scope() {
    let state = crate::runtime::tests::test_state().browse();
    let caller_id = Uuid::new_v4();
    let other_id = Uuid::new_v4();
    let regular_auth = AuthenticatedUser {
        user_id: caller_id,
        user_name: None,
        is_admin: false,
        is_api_key: false,
        device_id: String::new(),
        client_name: None,
        token: String::new(),
        session_id: String::new(),
    };
    let admin_auth = AuthenticatedUser {
        is_admin: true,
        ..regular_auth.clone()
    };

    // Non-admin querying another user via ?UserId= must be rejected before DB access.
    let err = get_item_ancestors(
        state.clone(),
        regular_auth.clone(),
        "42".into(),
        BrowseQuery {
            user_id: Some(other_id.to_string()),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(err, AppError::Forbidden(_)), "got {err:?}");

    // Malformed ?UserId= must return Emby's InvalidMediaId rather than being ignored.
    let malformed = get_item_ancestors(
        state.clone(),
        admin_auth.clone(),
        "42".into(),
        BrowseQuery {
            user_id: Some("not-a-uuid".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(malformed, AppError::InvalidMediaId),
        "got {malformed:?}"
    );

    // Empty ?UserId= falls back to auth.user_id, and admin querying another valid user
    // passes user-scope validation and proceeds to item ID parsing.
    for (auth, requested_user) in [
        (regular_auth, Some(String::new())),
        (admin_auth, Some(other_id.to_string())),
    ] {
        let err = get_item_ancestors(
            state.clone(),
            auth,
            "not-a-media-id".into(),
            BrowseQuery {
                user_id: requested_user,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, AppError::ValidationError(_)), "got {err:?}");
    }
}
