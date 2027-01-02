use super::*;
use serde_json::json;

#[test]
fn builtin_presets_are_valid_and_normalized() {
    let presets = builtin_presets();
    assert_eq!(presets.len(), 3);
    let ids: Vec<&str> = presets.iter().map(|p| p.id).collect();
    assert_eq!(ids, vec!["imdb_top_250", "mcu_movies", "dc_movies"]);
    for preset in presets {
        assert_eq!(preset.provider, "mdblist");
        assert_eq!(preset.collection_type, "movies");
        assert!(preset.show_missing_items);
        assert_eq!(
            normalize_mdblist_url(preset.source_url).unwrap(),
            preset.source_url
        );
    }
}

#[test]
fn normalize_mdblist_url_handles_shortcuts_mdblist_paths_and_rejects_invalid() {
    assert_eq!(
        normalize_mdblist_url("seannaber/imdb-top-250").unwrap(),
        "https://mdblist.com/lists/seannaber/imdb-top-250/json"
    );
    assert_eq!(
        normalize_mdblist_url("https://mdblist.com/lists/seannaber/mcu").unwrap(),
        "https://mdblist.com/lists/seannaber/mcu/json"
    );
    assert_eq!(
        normalize_mdblist_url("https://www.mdblist.com/lists/seannaber/dc/").unwrap(),
        "https://www.mdblist.com/lists/seannaber/dc/json"
    );
    assert_eq!(
        normalize_mdblist_url("https://mdblist.com/lists/seannaber/dc/json/").unwrap(),
        "https://mdblist.com/lists/seannaber/dc/json"
    );
    assert_eq!(
        normalize_mdblist_url("https://lists.example.com/custom-list.json").unwrap(),
        "https://lists.example.com/custom-list.json"
    );

    assert!(normalize_mdblist_url("").is_err());
    assert!(normalize_mdblist_url("   ").is_err());
    assert!(normalize_mdblist_url("ftp://mdblist.com/lists/a/b/json").is_err());
    assert!(normalize_mdblist_url("https://user:pass@mdblist.com/lists/a/b/json").is_err());
    assert!(normalize_mdblist_url("https://mdblist.com/").is_err());
    assert!(normalize_mdblist_url("just-one-segment").is_err());
    // SSRF literal private / loopback / metadata / local hostnames rejected
    assert!(normalize_mdblist_url("http://127.0.0.1:9999/mock-list.json").is_err());
    assert!(normalize_mdblist_url("http://10.0.0.1/secret.json").is_err());
    assert!(normalize_mdblist_url("http://172.16.0.1/secret.json").is_err());
    assert!(normalize_mdblist_url("http://192.168.1.1/secret.json").is_err());
    assert!(normalize_mdblist_url("http://169.254.169.254/latest/meta-data/").is_err());
    assert!(normalize_mdblist_url("http://0.0.0.0/list.json").is_err());
    assert!(normalize_mdblist_url("http://[::1]:8080/list.json").is_err());
    assert!(normalize_mdblist_url("http://[fc00::1]/list.json").is_err());
    assert!(normalize_mdblist_url("http://[fe80::1]/list.json").is_err());
    assert!(normalize_mdblist_url("http://localhost:8096/list.json").is_err());
    assert!(normalize_mdblist_url("http://metadata.internal/list.json").is_err());
    assert!(normalize_mdblist_url("http://nas.local/list.json").is_err());
}

#[test]
fn normalize_tmdb_list_id_handles_numeric_and_urls_and_rejects_invalid() {
    assert_eq!(normalize_tmdb_list_id("8268023").unwrap(), "8268023");
    assert_eq!(normalize_tmdb_list_id("  42 ").unwrap(), "42");
    assert_eq!(
        normalize_tmdb_list_id("https://www.themoviedb.org/list/8268023").unwrap(),
        "8268023"
    );
    assert_eq!(
        normalize_tmdb_list_id(
            "https://www.themoviedb.org/list/8268023-best-sci-fi?language=zh-CN"
        )
        .unwrap(),
        "8268023"
    );
    assert_eq!(
        normalize_tmdb_list_id("/list/1234-top-picks").unwrap(),
        "1234"
    );

    assert!(normalize_tmdb_list_id("").is_err());
    assert!(normalize_tmdb_list_id("0").is_err());
    assert!(normalize_tmdb_list_id("abc").is_err());
    assert!(normalize_tmdb_list_id("123abc").is_err());
    assert!(normalize_tmdb_list_id("https://www.themoviedb.org/movie/278").is_err());
    assert!(normalize_tmdb_list_id("https://www.themoviedb.org/list/not-numeric").is_err());
    assert!(normalize_tmdb_list_id("https://evil.example.com/list/8268023").is_err());
}

#[test]
fn parse_mdblist_json_filters_dedups_scores_and_caps() {
    let payload = json!([
        {
            "id": 278,
            "title": "The Shawshank Redemption",
            "imdb_id": "TT0111161",
            "mediatype": "movie",
            "release_year": 1994,
            "score": 93,
            "poster_path": "/shawshank.jpg",
            "genres": ["Drama", "Crime"]
        },
        {
            "tmdb_id": "278",
            "title": "Duplicate By TMDB",
            "mediatype": "movie",
            "release_year": 1994
        },
        {
            "id": 1396,
            "title": "Breaking Bad",
            "imdb_id": "tt0903747",
            "mediatype": "show",
            "year": 2008,
            "score_average": 9.5,
            "backdrop_url": "https://cdn.example/bb.jpg"
        },
        {
            "title": "Duplicate By IMDb",
            "imdb_id": "tt0903747",
            "mediatype": "tv",
            "year": 2008
        },
        {
            "id": 155,
            "title": "The Dark Knight",
            "mediatype": "movie",
            "release_year": 2008,
            "rating": 9.0
        }
    ])
    .to_string();

    let mixed = parse_mdblist_json(&payload, "mixed", None).unwrap();
    assert_eq!(mixed.len(), 3);
    assert_eq!(mixed[0].position, 1);
    assert_eq!(mixed[0].media_type, "Movie");
    assert_eq!(mixed[0].tmdb_id.as_deref(), Some("278"));
    assert_eq!(mixed[0].imdb_id.as_deref(), Some("tt0111161"));
    assert_eq!(mixed[0].community_rating, Some(9.3));
    assert_eq!(
        mixed[0].poster_url.as_deref(),
        Some("https://image.tmdb.org/t/p/w500/shawshank.jpg")
    );
    assert_eq!(mixed[0].genres, json!(["Drama", "Crime"]));

    assert_eq!(mixed[1].position, 2);
    assert_eq!(mixed[1].media_type, "Series");
    assert_eq!(mixed[1].community_rating, Some(9.5));
    assert_eq!(
        mixed[1].backdrop_url.as_deref(),
        Some("https://cdn.example/bb.jpg")
    );

    assert_eq!(mixed[2].position, 3);
    assert_eq!(mixed[2].title, "The Dark Knight");
    assert_eq!(mixed[2].community_rating, Some(9.0));

    let movies_only = parse_mdblist_json(&payload, "movies", Some(1)).unwrap();
    assert_eq!(movies_only.len(), 1);
    assert_eq!(movies_only[0].title, "The Shawshank Redemption");

    let tv_only = parse_mdblist_json(&payload, "tvshows", None).unwrap();
    assert_eq!(tv_only.len(), 1);
    assert_eq!(tv_only[0].title, "Breaking Bad");
}

#[test]
fn parse_mdblist_json_accepts_wrapped_objects_and_reports_errors() {
    let wrapped = json!({
        "items": [
            {"id": 603, "title": "The Matrix", "mediatype": "movie", "release_year": 1999}
        ]
    })
    .to_string();
    let items = parse_mdblist_json(&wrapped, "movies", None).unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].tmdb_id.as_deref(), Some("603"));

    let err_json = json!({"error": "List not found"}).to_string();
    assert!(
        parse_mdblist_json(&err_json, "mixed", None)
            .unwrap_err()
            .contains("List not found")
    );
    assert!(parse_mdblist_json("not-json", "mixed", None).is_err());
}

#[test]
fn mdblist_validates_the_snapshot_before_filtering_and_capping() {
    for body in [
        json!({"error":"not found","items":[]}),
        json!({"error":{"code":401},"results":[]}),
        json!([null]),
        json!([{"title":"valid","id":1},{"mediatype":"movie"}]),
        json!([{"title":"wrong type","mediatype":123}]),
    ] {
        assert!(
            parse_mdblist_json(&body.to_string(), "movies", Some(1)).is_err(),
            "{body}"
        );
    }
    for body in [
        json!([]),
        json!({"error":false,"items":[]}),
        json!([{"title":"Series","mediatype":"tv"}]),
    ] {
        assert!(
            parse_mdblist_json(&body.to_string(), "movies", None)
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn tmdb_and_trakt_validate_rows_before_replacing_a_snapshot() {
    for page in [
        json!({"success": false, "items":[]}),
        json!({"item_count": 1, "items":[]}),
        json!({"item_count": 2, "items":[{"id":1,"name":"TV","media_type":"tv"}]}),
        json!({"item_count": 1, "total_pages": 1, "items":[]}),
        json!({"total_results": 1, "results":[]}),
        json!({"total_pages": 2, "items":[]}),
        json!({"items":[null]}),
        json!({"items":[{"title":"valid"}, {"media_type":"tv"}]}),
    ] {
        assert!(
            parse_tmdb_list_page(&page.to_string(), "movies", 1).is_err(),
            "{page}"
        );
    }
    assert!(parse_tmdb_list_page(r#"{"page":1,"items":[]}"#, "movies", 2).is_err());
    let empty = parse_tmdb_list_page(r#"{"item_count":0,"items":[]}"#, "movies", 1).unwrap();
    assert!(empty.items.is_empty());
    assert_eq!(empty.total_pages, 1);
    assert!(
        parse_tmdb_list_page(r#"{"items":[]}"#, "movies", 1)
            .unwrap()
            .items
            .is_empty()
    );
    let trakt = |page| parse_trakt_list_page(page, TraktEndpointKind::ListItems, "movies");
    assert!(trakt(r#"[{"movie":{"title":"valid"}},null]"#).is_err());
    assert!(trakt(r#"[{"type":"show","show":{}}]"#).is_err());
    assert!(
        trakt(r#"[{"type":"show","show":{"title":"Series"}}]"#)
            .unwrap()
            .0
            .is_empty()
    );
    assert!(trakt("[]").unwrap().0.is_empty());
}

#[test]
fn parse_tmdb_list_page_parses_movies_tv_images_and_pagination() {
    let payload = json!({
        "id": "8268023",
        "item_count": 45,
        "total_pages": 3,
        "items": [
            {
                "id": 278,
                "media_type": "movie",
                "title": "肖申克的救赎",
                "original_title": "The Shawshank Redemption",
                "overview": "希望让人自由。",
                "release_date": "1994-09-23",
                "vote_average": 8.7,
                "poster_path": "/p278.jpg",
                "backdrop_path": "/b278.jpg",
                "genre_ids": [18, 80]
            },
            {
                "id": 1396,
                "media_type": "tv",
                "name": "绝命毒师",
                "original_name": "Breaking Bad",
                "first_air_date": "2008-01-20",
                "vote_average": 8.9,
                "poster_path": "/p1396.jpg"
            }
        ]
    })
    .to_string();

    let TmdbListPage {
        items, total_pages, ..
    } = parse_tmdb_list_page(&payload, "mixed", 1).unwrap();
    assert_eq!(total_pages, 3);
    assert_eq!(items.len(), 2);

    assert_eq!(items[0].position, 1);
    assert_eq!(items[0].media_type, "Movie");
    assert_eq!(items[0].title, "肖申克的救赎");
    assert_eq!(
        items[0].original_title.as_deref(),
        Some("The Shawshank Redemption")
    );
    assert_eq!(items[0].production_year, Some(1994));
    assert_eq!(items[0].tmdb_id.as_deref(), Some("278"));
    assert_eq!(
        items[0].poster_url.as_deref(),
        Some("https://image.tmdb.org/t/p/w500/p278.jpg")
    );
    assert_eq!(
        items[0].backdrop_url.as_deref(),
        Some("https://image.tmdb.org/t/p/w1280/b278.jpg")
    );
    assert_eq!(items[0].genres, json!(["剧情", "犯罪"]));

    assert_eq!(items[1].position, 2);
    assert_eq!(items[1].media_type, "Series");
    assert_eq!(items[1].title, "绝命毒师");
    assert_eq!(items[1].production_year, Some(2008));

    // Legacy v3 list returning all items without total_pages resolves to 1 page.
    let single_page = json!({
        "item_count": 1,
        "items": [
            {"id": 603, "media_type": "movie", "title": "黑客帝国", "release_date": "1999-03-31"}
        ]
    })
    .to_string();
    let TmdbListPage {
        items: single_items,
        total_pages: pages,
        ..
    } = parse_tmdb_list_page(&single_page, "movies", 1).unwrap();
    assert_eq!(pages, 1);
    assert_eq!(single_items.len(), 1);

    // A large count cannot wrap while inferring the legacy page count.
    for (count, expected) in [(20, 1), (21, 2), (i64::MAX, i32::MAX)] {
        let body = json!({"item_count": count, "items": vec![json!({"media_type":"tv","name":"Series","id":42}); 20]});
        let TmdbListPage {
            items: movies,
            total_pages: pages,
            ..
        } = parse_tmdb_list_page(&body.to_string(), "movies", 1).unwrap();
        assert!(movies.is_empty());
        assert_eq!(pages, expected);
    }
}

#[test]
fn tmdb_api_base_always_defaults_to_official_host_and_pins_auth_host() {
    assert_eq!(resolve_tmdb_api_base(None), DEFAULT_TMDB_API_BASE);
    assert_eq!(resolve_tmdb_api_base(Some("   ")), DEFAULT_TMDB_API_BASE);
    assert_eq!(
        build_tmdb_endpoint(DEFAULT_TMDB_API_BASE, "list/8268023"),
        "https://api.themoviedb.org/3/list/8268023"
    );
    assert!(is_official_tmdb_api_host(
        &reqwest::Url::parse("https://api.themoviedb.org/3/list/1").unwrap()
    ));
    assert!(!is_official_tmdb_api_host(
        &reqwest::Url::parse("https://evil.example.com/3/list/1").unwrap()
    ));
    assert!(!is_official_tmdb_api_host(
        &reqwest::Url::parse("https://api.themoviedb.org.evil.com/3/list/1").unwrap()
    ));
}

#[tokio::test]
async fn validate_outbound_url_blocks_ssrf_targets_and_allows_public_hosts() {
    for blocked in [
        "http://127.0.0.1:8080/list.json",
        "http://10.1.2.3/list.json",
        "http://172.16.5.4/list.json",
        "http://192.168.0.10/list.json",
        "http://169.254.169.254/latest/meta-data/",
        "http://0.0.0.0/list.json",
        "http://[::1]/list.json",
        "http://[fd12:3456:789a::1]/list.json",
        "http://[fe80::1]/list.json",
        "http://[::ffff:127.0.0.1]/list.json",
        "http://[::ffff:169.254.169.254]/latest/meta-data/",
        "http://localhost/list.json",
        "http://sub.localhost/list.json",
        "http://service.internal/list.json",
        "http://printer.local/list.json",
        "file:///etc/passwd",
        "https://user:pass@mdblist.com/lists/a/b/json",
    ] {
        let url = reqwest::Url::parse(blocked).unwrap();
        assert!(
            validate_outbound_url(&url, false).await.is_err(),
            "expected SSRF rejection without proxy for {blocked}"
        );
        assert!(
            validate_outbound_url(&url, true).await.is_err(),
            "expected SSRF rejection even with proxy for {blocked}"
        );
    }
    let public_ip = reqwest::Url::parse("https://1.1.1.1/list.json").unwrap();
    assert!(validate_outbound_url(&public_ip, false).await.is_ok());
}

#[test]
fn redact_error_secrets_strips_api_keys_and_tokens() {
    let secret = "tmdb_secret_key_abc123";
    let raw = format!(
        "error sending request for url (https://api.themoviedb.org/3/list/1?language=zh-CN&api_key={secret}&page=1)"
    );
    let redacted = redact_error_secrets(&raw, &[secret]);
    assert!(!redacted.contains(secret));
    assert!(redacted.contains("api_key=[REDACTED]"));

    let fallback = redact_error_secrets("upstream failed at ?API_KEY=leaked_value&other=1", &[]);
    assert!(!fallback.contains("leaked_value"));
    assert!(fallback.contains("API_KEY=[REDACTED]"));
}

#[tokio::test]
async fn send_ssrf_safe_get_rejects_non_tmdb_host_before_sending_auth() {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let official_base = reqwest::Url::parse(DEFAULT_TMDB_API_BASE).unwrap();
    let err = send_ssrf_safe_get(
        &client,
        "https://1.1.1.1/3/list/8268023",
        &[("language", "zh-CN")],
        false,
        Some("never_leak_this_key"),
        Some(&official_base),
        "TMDB 榜单",
    )
    .await
    .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("api.themoviedb.org"),
        "unexpected error: {msg}"
    );
    assert!(!msg.contains("never_leak_this_key"));
}

#[tokio::test]
async fn send_ssrf_safe_get_allows_validated_tmdb_base_override_and_blocks_cross_origin_redirect() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    // 1. SSRF private/loopback overrides are rejected by resolve_pinned_tmdb_base_url.
    for bad_override in [
        "http://127.0.0.1:8080/3",
        "http://169.254.169.254/latest",
        "http://localhost:8096",
    ] {
        assert!(
            resolve_pinned_tmdb_base_url(Some(bad_override), false)
                .await
                .is_err(),
            "expected SSRF rejection for override {bad_override}"
        );
    }

    // 2. Valid custom TMDB mirror succeeds (including same-origin redirect) via HTTP proxy,
    //    while cross-origin redirect is blocked BEFORE sending hop 2 (never leaking api_key).
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = listener.local_addr().unwrap();
    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::all(format!("http://{proxy_addr}")).unwrap())
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();

    let mirror_override = "http://tmdb-mirror.example.com:8088";
    let pinned = resolve_pinned_tmdb_base_url(Some(mirror_override), true)
        .await
        .expect("public mirror domain must validate");
    let endpoint = build_tmdb_endpoint(mirror_override, "list/42");

    let server = tokio::spawn(async move {
        let mut seen_requests = Vec::new();
        let responses = [
            // Hop 1: same-origin redirect
            (
                302_u16,
                Some("http://tmdb-mirror.example.com:8088/v3/list/42?language=zh-CN"),
                "",
            ),
            // Hop 2: 200 OK
            (200_u16, None, r#"{"items":[]}"#),
            // Second call Hop 1: malicious cross-origin redirect that must be blocked
            (302_u16, Some("http://evil.example.org/collect"), ""),
        ];
        for (status, location, body) in responses {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(&mut stream);
            let mut headers = String::new();
            while !headers.ends_with("\r\n\r\n") {
                if reader.read_line(&mut headers).await.unwrap() == 0 {
                    break;
                }
            }
            let first_line = headers.lines().next().unwrap_or_default().to_owned();
            seen_requests.push(first_line);
            let loc_header = location
                .map(|loc| format!("Location: {loc}\r\n"))
                .unwrap_or_default();
            let resp = format!(
                "HTTP/1.1 {status} Reply\r\n{loc_header}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
        }
        seen_requests
    });

    let ok_resp = send_ssrf_safe_get(
        &client,
        &endpoint,
        &[("language", "zh-CN")],
        true,
        Some("mirror_secret_key"),
        Some(&pinned),
        "TMDB 榜单",
    )
    .await
    .expect("custom TMDB mirror with same-origin redirect must succeed");
    assert_eq!(ok_resp.status().as_u16(), 200);

    let cross_origin_err = send_ssrf_safe_get(
        &client,
        &endpoint,
        &[("language", "zh-CN")],
        true,
        Some("mirror_secret_key"),
        Some(&pinned),
        "TMDB 榜单",
    )
    .await
    .expect_err("cross-origin redirect from custom TMDB mirror must be rejected");
    let err_text = cross_origin_err.to_string();
    assert!(err_text.contains("tmdb-mirror.example.com"), "{err_text}");
    assert!(!err_text.contains("mirror_secret_key"));

    let seen = server.await.unwrap();
    assert_eq!(seen.len(), 3);
    assert!(
        seen.iter().all(|line| !line.contains("evil.example.org")),
        "cross-origin redirect target must never be contacted: {seen:?}"
    );
}

#[test]
fn capped_eligible_items_truncate_backing_collection_to_top_max_items_window()
-> emby_db::DbResult<()> {
    let now = Utc::now();
    let make_item = |id: i64, pos: i32| ExternalListItemRow {
        id,
        list_id: 1,
        position: pos,
        media_type: "Movie".to_owned(),
        title: format!("Movie {pos}"),
        original_title: None,
        production_year: Some(2024),
        overview: None,
        community_rating: None,
        tmdb_id: Some(pos.to_string()),
        imdb_id: None,
        poster_url: None,
        backdrop_url: None,
        genres: json!([]),
        enriched_language: None,
        updated_at: now,
    };
    let persisted = vec![
        make_item(10, 1),
        make_item(20, 2),
        make_item(30, 3),
        make_item(40, 4),
    ];
    // Item 2 is missing locally; items 1, 3, and 4 exist locally.
    let matched = [(10_i64, 1001_i64), (30, 1003), (40, 1004)]
        .into_iter()
        .map(|(id, version_id)| {
            (
                id,
                external_lists::LocalMatchTarget {
                    content_id: id,
                    entity_id: id,
                    version_id,
                },
            )
        })
        .collect();
    let list = ExternalListRow {
        id: 1,
        name: "Top Movies".to_owned(),
        provider: "tmdb_list".to_owned(),
        source_url: String::new(),
        source_list_id: "1".to_owned(),
        output_mode: "collection".to_owned(),
        target_library_id: None,
        target_collection_id: Some(99),
        show_missing_items: false,
        collection_type: "movies".to_owned(),
        source_library_ids: None,
        pinned_item_ids: vec![],
        max_items: Some(2),
        auto_refresh_hours: 24,
        enabled: true,
        last_synced_at: None,
        last_sync_status: "ok".to_owned(),
        last_error: None,
        total_entries: 4,
        matched_entries: 3,
        created_at: now,
        updated_at: now,
    };

    let eligible = emby_catalog::charts::select_chart_window(&list, persisted)?;
    let ordered = ordered_collection_version_ids(&list, &[], &eligible, &matched)?;
    // Lowering max_items to 2 must only include local matches from the top-2 window ([1001]),
    // never backfilling from rank 3 or 4 ([1003, 1004]).
    assert_eq!(ordered, vec![1001]);
    // Pinning a copy from a different library still occupies one chart slot.
    let pins = [external_lists::PinnedMatchTarget {
        library_id: 1,
        content_id: 10,
        entity_id: 20,
        version_id: 2001,
        media_type: "Movie".into(),
    }];
    assert_eq!(
        ordered_collection_version_ids(&list, &pins, &eligible, &matched)?,
        vec![2001]
    );
    Ok(())
}

#[test]
fn trakt_chart_validation_and_multi_page_dedup_collector_work() -> emby_db::DbResult<()> {
    assert!(validate_trakt_chart_collection_type("shows/trending", "movies").is_err());
    assert!(validate_trakt_chart_collection_type("shows/anticipated", "MOVIES").is_err());
    assert!(validate_trakt_chart_collection_type("movies/popular", "tvshows").is_err());
    assert!(validate_trakt_chart_collection_type("movies/trending", "TVSHOWS").is_err());
    assert!(validate_trakt_chart_collection_type("shows/trending", "tvshows").is_ok());
    assert!(validate_trakt_chart_collection_type("shows/trending", "mixed").is_ok());
    assert!(validate_trakt_chart_collection_type("movies/popular", "movies").is_ok());
    assert!(validate_trakt_chart_collection_type("users/justin/lists/top", "movies").is_ok());

    for page in 1..=5 {
        let (url, kind) = build_trakt_page_endpoint_for_source(
            "https://api.trakt.tv",
            "users/justin/lists/imdb-top-250",
            page,
            100,
        )
        .unwrap();
        assert_eq!(
            url,
            format!(
                "https://api.trakt.tv/users/justin/lists/imdb-top-250/items?extended=full&page={page}&limit=100"
            )
        );
        assert_eq!(kind, TraktEndpointKind::ListItems);
    }

    // Simulate 3 pages of 100 items each with MaxItems=250 (e.g. IMDb Top 250 on Trakt)
    let mut collector = DedupItemCollector::new(Some(250))?;
    for page in 1..=3 {
        let body = Value::Array(
            (1..=100)
                .map(|idx| {
                    let global_idx = (page - 1) * 100 + idx;
                    json!({
                        "rank": global_idx,
                        "type": "movie",
                        "movie": {
                            "title": format!("Movie {global_idx}"),
                            "year": 2000,
                            "ids": { "tmdb": global_idx, "imdb": format!("tt{global_idx:07}") }
                        }
                    })
                })
                .collect(),
        )
        .to_string();
        let (page_items, raw_count) =
            parse_trakt_list_page(&body, TraktEndpointKind::ListItems, "movies").unwrap();
        assert_eq!(raw_count, 100);
        collector.push_all(page_items);
    }
    assert!(collector.is_full());
    assert!(matches!(collector.complete("Trakt", true, true), Ok(true)));
    let final_items = collector.finish();
    assert_eq!(final_items.len(), 250);
    assert_eq!(final_items[0].position, 1);
    assert_eq!(final_items[0].tmdb_id.as_deref(), Some("1"));
    assert_eq!(final_items[249].position, 250);
    assert_eq!(final_items[249].tmdb_id.as_deref(), Some("250"));
    Ok(())
}

#[tokio::test]
async fn validating_dns_resolver_and_ip_policy_block_private_6to4_metadata_mixed_and_empty()
-> Result<(), Box<dyn std::error::Error>> {
    assert!(is_public_ipv4("1.1.1.1".parse()?));
    assert!(is_public_ipv4("198.18.0.1".parse()?));
    assert!(!is_public_ipv4("127.0.0.1".parse()?));
    assert!(!is_public_ipv4("169.254.169.254".parse()?));
    assert!(is_public_ipv6("2606:4700:4700::1111".parse()?));
    assert!(!is_public_ipv6("2002:7f00:1::1".parse()?));
    assert!(!is_public_ipv6("64:ff9b::10.0.0.1".parse()?));
    assert!(!is_public_ipv6("::ffff:127.0.0.1".parse()?));

    let allowed = validate_resolved_addrs([
        SocketAddr::new("1.1.1.1".parse()?, 0),
        SocketAddr::new("198.18.0.1".parse()?, 0),
        SocketAddr::new("2606:4700:4700::1111".parse()?, 0),
    ])?;
    assert_eq!(allowed.len(), 3);
    assert!(validate_resolved_addrs(std::iter::empty()).is_err());

    let public = SocketAddr::new("1.1.1.1".parse()?, 0);
    for blocked in [
        "127.0.0.1",
        "10.0.0.1",
        "169.254.169.254",
        "::1",
        "::ffff:127.0.0.1",
        "::127.0.0.1",
        "64:ff9b::10.0.0.1",
        "2002:7f00:1::1",
    ] {
        let bad = SocketAddr::new(blocked.parse()?, 0);
        assert!(validate_resolved_addrs([bad]).is_err(), "{blocked}");
        assert!(
            validate_resolved_addrs([public, bad]).is_err(),
            "mixed public + {blocked} must fail closed"
        );
    }

    for host in [
        "localhost",
        "LOCALHOST.",
        "api.localhost",
        "nas.local",
        "metadata.internal",
        "metadata.goog",
        "postgres",
        "127.0.0.1",
        "[::1]",
        "[2002:7f00:1::1]",
    ] {
        let err = resolve_and_validate_host(host).await.unwrap_err();
        assert!(
            find_disallowed_address_error(err.as_ref()).is_some(),
            "{host} must fail with DisallowedExternalListAddressError"
        );
    }
    Ok(())
}

#[tokio::test]
async fn http_client_snapshot_tracks_proxy_url_and_mode_atomically()
-> Result<(), Box<dyn std::error::Error>> {
    let app = crate::runtime::tests::test_state();
    let admin = app.library_admin();

    let direct = http_client_snapshot(&admin).await?;
    assert!(!direct.has_proxy);
    assert!(direct.proxy_url.is_none());

    app.runtime_config.write().await.http_proxy =
        Some(" http://user:secret@127.0.0.1:8080 ".into());
    let proxied = http_client_snapshot(&admin).await?;
    assert!(proxied.has_proxy);
    assert_eq!(
        proxied.proxy_url.as_deref(),
        Some("http://user:secret@127.0.0.1:8080")
    );

    app.runtime_config.write().await.http_proxy = None;
    let direct_again = http_client_snapshot(&admin).await?;
    assert!(!direct_again.has_proxy);
    assert!(direct_again.proxy_url.is_none());
    Ok(())
}

#[test]
fn trakt_api_base_rejects_loopback_private_and_metadata_urls() {
    for blocked in [
        "http://127.0.0.1:8080",
        "http://localhost:8080",
        "http://[::1]:8080",
        "http://169.254.169.254/latest",
        "http://192.168.1.10:8080",
        "http://10.0.0.1",
        "ftp://api.trakt.tv",
        "https://user:pass@api.trakt.tv",
    ] {
        assert!(
            validate_trakt_api_base(blocked).is_err(),
            "Trakt api_base must reject {blocked}"
        );
    }
    assert!(validate_trakt_api_base("https://api.trakt.tv").is_ok());
    assert!(validate_trakt_api_base("http://api.trakt.tv").is_ok());
}

#[test]
fn sanitize_sync_error_redacts_secrets_truncates_and_preserves_variant() {
    let mut secret_values = vec![
        "tmdb_live_secret".to_owned(),
        "trakt_live_client".to_owned(),
        "http://proxyuser:proxypass@127.0.0.1:8080".to_owned(),
    ];
    push_url_secrets(
        "http://proxyuser:proxypass@127.0.0.1:8080",
        &mut secret_values,
    );
    push_url_secrets(
        "https://mdblist.com/lists/a/b/json?apikey=mdblist_secret_42",
        &mut secret_values,
    );
    let secrets: Vec<&str> = secret_values.iter().map(String::as_str).collect();

    let raw_msg = format!(
        "upstream failed tmdb_live_secret trakt_live_client proxypass mdblist_secret_42 {}",
        "x".repeat(MAX_ERROR_MESSAGE_CHARS + 200)
    );
    let (sanitized, persisted) = sanitize_sync_error(
        AppError::BadGateway(raw_msg.clone()),
        &secrets,
        SyncFailureKind::Permanent,
    );
    assert!(matches!(sanitized, AppError::BadGateway(_)));
    let sanitized_str = sanitized.to_string();
    for secret in [
        "tmdb_live_secret",
        "trakt_live_client",
        "proxypass",
        "mdblist_secret_42",
    ] {
        assert!(!sanitized_str.contains(secret), "leaked {secret}");
        assert!(!persisted.contains(secret), "persisted leaked {secret}");
    }
    assert!(sanitized_str.ends_with("..."));
    assert!(persisted.starts_with(external_lists::PERMANENT_ERROR_PREFIX));

    let (timeout_err, timeout_persisted) = sanitize_sync_error(
        AppError::GatewayTimeout("timeout via proxyuser:proxypass".into()),
        &secrets,
        SyncFailureKind::Transient,
    );
    assert!(matches!(timeout_err, AppError::GatewayTimeout(_)));
    assert!(!timeout_err.to_string().contains("proxypass"));
    assert!(!timeout_persisted.starts_with(external_lists::PERMANENT_ERROR_PREFIX));

    let (val_err, _) = sanitize_sync_error(
        AppError::ValidationError("bad tmdb_live_secret".into()),
        &secrets,
        SyncFailureKind::Permanent,
    );
    assert!(matches!(val_err, AppError::ValidationError(_)));
    assert!(!val_err.to_string().contains("tmdb_live_secret"));
}

#[test]
fn merge_existing_enriched_metadata_preserves_localized_trakt_fields_and_reenriches_on_language_change()
 {
    let now = Utc::now();
    let existing = vec![
        ExternalListItemRow {
            id: 100,
            list_id: 1,
            position: 1,
            media_type: "Movie".into(),
            title: "沙丘2".into(),
            original_title: Some("Dune: Part Two".into()),
            production_year: Some(2024),
            overview: Some("保罗·厄崔迪与弗雷曼人联手复仇。".into()),
            community_rating: Some(8.6),
            tmdb_id: Some("693134".into()),
            imdb_id: Some("tt15239678".into()),
            poster_url: Some("https://image.tmdb.org/t/p/w500/dune_zh.jpg".into()),
            backdrop_url: Some("https://image.tmdb.org/t/p/w1280/dune_bg.jpg".into()),
            genres: json!(["科幻", "冒险"]),
            enriched_language: Some("zh-CN".into()),
            updated_at: now,
        },
        ExternalListItemRow {
            id: 101,
            list_id: 1,
            position: 2,
            media_type: "Movie".into(),
            title: "Legacy English Title".into(),
            original_title: None,
            production_year: Some(2020),
            overview: Some("Legacy overview".into()),
            community_rating: Some(7.5),
            tmdb_id: Some("12345".into()),
            imdb_id: None,
            poster_url: Some("https://image.tmdb.org/t/p/w500/legacy.jpg".into()),
            backdrop_url: None,
            genres: json!(["Drama"]),
            enriched_language: None,
            updated_at: now,
        },
    ];

    let make_trakt_incoming = || {
        vec![
            UpsertExternalListItem {
                position: 1,
                media_type: "Movie".into(),
                title: "Dune: Part Two".into(),
                original_title: None,
                production_year: Some(2024),
                overview: Some("Paul Atreides unites with the Fremen.".into()),
                community_rating: Some(8.6),
                tmdb_id: Some("693134".into()),
                imdb_id: Some("tt15239678".into()),
                poster_url: None,
                backdrop_url: None,
                genres: json!(["science-fiction", "adventure"]),
                enriched_language: None,
            },
            UpsertExternalListItem {
                position: 2,
                media_type: "Movie".into(),
                title: "Legacy English Title".into(),
                original_title: None,
                production_year: Some(2020),
                overview: Some("Legacy overview".into()),
                community_rating: Some(7.5),
                tmdb_id: Some("12345".into()),
                imdb_id: None,
                poster_url: None,
                backdrop_url: None,
                genres: json!(["drama"]),
                enriched_language: None,
            },
        ]
    };

    // 1. Same language (case-insensitive): preserves localized title, overview,
    //    genres, artwork and provenance even when Trakt supplies English overview.
    let mut same_lang = make_trakt_incoming();
    merge_existing_enriched_metadata(&mut same_lang, &existing, "ZH-CN");
    assert_eq!(same_lang[0].title, "沙丘2");
    assert_eq!(
        same_lang[0].original_title.as_deref(),
        Some("Dune: Part Two")
    );
    assert_eq!(
        same_lang[0].overview.as_deref(),
        Some("保罗·厄崔迪与弗雷曼人联手复仇。")
    );
    assert_eq!(same_lang[0].genres, json!(["科幻", "冒险"]));
    assert_eq!(
        same_lang[0].poster_url.as_deref(),
        Some("https://image.tmdb.org/t/p/w500/dune_zh.jpg")
    );
    assert_eq!(same_lang[0].enriched_language.as_deref(), Some("zh-CN"));
    // Pre-migration NULL provenance row remains None so TMDB will enrich it.
    assert_eq!(same_lang[1].enriched_language, None);

    let mut partial = existing.clone();
    partial[0].enriched_language = None;
    let mut updated = make_trakt_incoming();
    updated[0].title = "Updated".into();
    updated[0].overview = Some("New upstream description".into());
    merge_existing_enriched_metadata(&mut updated, &partial, "zh-CN");
    assert_eq!(updated[0].title, "Updated");
    assert_eq!(
        updated[0].overview.as_deref(),
        Some("New upstream description")
    );

    // 2. Language switched zh-CN -> en-US: does not overwrite incoming English
    //    with stale Chinese text and clears enriched_language to trigger re-enrich.
    let mut switched = make_trakt_incoming();
    merge_existing_enriched_metadata(&mut switched, &existing, "en-US");
    assert_eq!(switched[0].title, "Dune: Part Two");
    assert_eq!(
        switched[0].overview.as_deref(),
        Some("Paul Atreides unites with the Fremen.")
    );
    assert_eq!(switched[0].genres, json!(["science-fiction", "adventure"]));
    assert_eq!(switched[0].enriched_language, None);

    // 3. Empty TMDB response never stamps enriched_language; populated response does.
    let mut target = make_trakt_incoming().remove(0);
    apply_tmdb_enrichment(
        &mut target,
        TmdbItemEnrichment {
            title: None,
            original_title: None,
            overview: None,
            poster_url: None,
            backdrop_url: None,
            community_rating: None,
            genres: json!([]),
        },
        "zh-CN",
    );
    assert_eq!(target.enriched_language, None);

    apply_tmdb_enrichment(
        &mut target,
        TmdbItemEnrichment {
            title: Some("沙丘2".into()),
            original_title: Some("Dune: Part Two".into()),
            overview: Some("中文简介".into()),
            poster_url: Some("https://image.tmdb.org/t/p/w500/p.jpg".into()),
            backdrop_url: None,
            community_rating: Some(9.0),
            genres: json!(["科幻"]),
        },
        "zh-CN",
    );
    assert_eq!(target.title, "沙丘2");
    assert_eq!(target.enriched_language.as_deref(), Some("zh-CN"));
    // Existing upstream rating (8.6) is preserved rather than clobbered.
    assert_eq!(target.community_rating, Some(8.6));
}

pub(super) fn make_enrichment_items(count: usize) -> Vec<UpsertExternalListItem> {
    (1..=count)
        .map(|i| UpsertExternalListItem {
            position: i as i32,
            media_type: "Movie".into(),
            title: format!("Movie {i}"),
            original_title: None,
            production_year: Some(2024),
            overview: None,
            community_rating: None,
            tmdb_id: Some((1000 + i).to_string()),
            imdb_id: None,
            poster_url: None,
            backdrop_url: None,
            genres: json!([]),
            enriched_language: None,
        })
        .collect()
}

fn test_proxy_http_snapshot(addr: SocketAddr) -> HttpClientSnapshot {
    let proxy_url = format!("http://{addr}");
    HttpClientSnapshot {
        client: reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(&proxy_url).unwrap())
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap(),
        has_proxy: true,
        proxy_url: Some(proxy_url),
    }
}

async fn spawn_static_proxy_responder(
    raw_response: &'static str,
) -> (
    SocketAddr,
    Arc<std::sync::atomic::AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            hits_srv.fetch_add(1, Ordering::SeqCst);
            let mut reader = BufReader::new(&mut stream);
            let mut req = String::new();
            while !req.ends_with("\r\n\r\n") {
                if reader.read_line(&mut req).await.unwrap_or(0) == 0 {
                    break;
                }
            }
            let _ = stream.write_all(raw_response.as_bytes()).await;
        }
    });
    (addr, hits, handle)
}

#[tokio::test]
async fn tmdb_enrichment_trips_circuit_breaker_immediately_on_401() {
    use std::sync::atomic::Ordering;

    let app = crate::runtime::tests::test_state();
    let admin = app.library_admin();
    let (addr, hits, server) = spawn_static_proxy_responder(
        "HTTP/1.1 401 Unauthorized\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
    )
    .await;
    let http = test_proxy_http_snapshot(addr);
    let mut items = make_enrichment_items(12);
    let mut progress = EnrichmentProgress::new(&items, [0; 32], "zh-CN", &[]);
    let ran = enrich_missing_mdblist_items(
        &admin,
        &http,
        EnrichmentRequest {
            list_id: 1,
            tmdb_api_key: "bad_key",
            tmdb_api_base_override: Some("http://api.themoviedb.org"),
            language: "zh-CN",
            secrets: &["bad_key"],
        },
        &HashMap::new(),
        &mut items,
        &mut progress,
        None,
    )
    .await
    .unwrap();
    server.abort();
    assert!(ran);
    assert!(progress.permanent);
    assert!(
        hits.load(Ordering::SeqCst) <= TMDB_ENRICH_CONCURRENCY,
        "401 must trip circuit breaker immediately, got {} hits",
        hits.load(Ordering::SeqCst)
    );
    assert!(items.iter().all(|item| item.enriched_language.is_none()));
}

#[tokio::test]
async fn tmdb_enrichment_trips_circuit_breaker_after_consecutive_503s() {
    use std::sync::atomic::Ordering;

    let app = crate::runtime::tests::test_state();
    let admin = app.library_admin();
    let (addr, hits, server) = spawn_static_proxy_responder(
        "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
    )
    .await;
    let http = test_proxy_http_snapshot(addr);
    let mut items = make_enrichment_items(16);
    let mut progress = EnrichmentProgress::new(&items, [0; 32], "zh-CN", &[]);
    enrich_missing_mdblist_items(
        &admin,
        &http,
        EnrichmentRequest {
            list_id: 10,
            tmdb_api_key: "ok_key",
            tmdb_api_base_override: Some("http://api.themoviedb.org"),
            language: "zh-CN",
            secrets: &["ok_key"],
        },
        &HashMap::new(),
        &mut items,
        &mut progress,
        None,
    )
    .await
    .unwrap();
    server.abort();
    assert!(
        hits.load(Ordering::SeqCst)
            < MAX_CONSECUTIVE_TMDB_ENRICH_TRANSIENT_FAILURES + TMDB_ENRICH_CONCURRENCY,
        "consecutive 503s must trip circuit breaker well before all 16 items, got {} hits",
        hits.load(Ordering::SeqCst)
    );
    assert!(items.iter().all(|item| item.enriched_language.is_none()));
}

#[tokio::test]
async fn tmdb_enrichment_tolerates_single_item_404_and_enriches_remaining_items() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let app = crate::runtime::tests::test_state();
    let admin = app.library_admin();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut reader = BufReader::new(&mut stream);
            let mut req = String::new();
            while !req.ends_with("\r\n\r\n") {
                if reader.read_line(&mut req).await.unwrap_or(0) == 0 {
                    break;
                }
            }
            let first = req.lines().next().unwrap_or_default();
            let (status, body) = if first.contains("/movie/1001") {
                ("404 Not Found", r#"{"status_code":34}"#.to_owned())
            } else {
                (
                    "200 OK",
                    json!({"title": "中文片名", "overview": "中文简介", "poster_path": "/p.jpg"})
                        .to_string(),
                )
            };
            let resp = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });
    let http = test_proxy_http_snapshot(addr);
    let mut items = make_enrichment_items(4);
    let mut progress = EnrichmentProgress::new(&items, [0; 32], "zh-CN", &[]);
    enrich_missing_mdblist_items(
        &admin,
        &http,
        EnrichmentRequest {
            list_id: 2,
            tmdb_api_key: "ok_key",
            tmdb_api_base_override: Some("http://api.themoviedb.org"),
            language: "zh-CN",
            secrets: &["ok_key"],
        },
        &HashMap::new(),
        &mut items,
        &mut progress,
        None,
    )
    .await
    .unwrap();
    server.abort();
    assert_eq!(items[0].enriched_language, None);
    assert_eq!(progress.misses.len(), 1);
    for item in &items[1..] {
        assert_eq!(item.title, "中文片名");
        assert_eq!(item.enriched_language.as_deref(), Some("zh-CN"));
    }
}

#[tokio::test]
async fn tmdb_enrichment_cancels_in_flight_request_cooperatively() {
    use tokio::sync::Notify;

    let app = crate::runtime::tests::test_state();
    let admin = app.library_admin();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let arrived = Arc::new(Notify::new());
    let arrived_srv = Arc::clone(&arrived);
    let release = Arc::new(Notify::new());
    let release_srv = Arc::clone(&release);
    let server = tokio::spawn(async move {
        if let Ok((_stream, _)) = listener.accept().await {
            arrived_srv.notify_one();
            release_srv.notified().await;
        }
    });
    let http = test_proxy_http_snapshot(addr);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let mut items = make_enrichment_items(1);
    let cancel_task = tokio::spawn(async move {
        arrived.notified().await;
        let _ = cancel_tx.send(true);
    });
    let mut progress = EnrichmentProgress::new(&items, [0; 32], "zh-CN", &[]);
    let res = enrich_missing_mdblist_items(
        &admin,
        &http,
        EnrichmentRequest {
            list_id: 3,
            tmdb_api_key: "ok_key",
            tmdb_api_base_override: Some("http://api.themoviedb.org"),
            language: "zh-CN",
            secrets: &["ok_key"],
        },
        &HashMap::new(),
        &mut items,
        &mut progress,
        Some(&cancel_rx),
    )
    .await;
    release.notify_one();
    cancel_task.await.unwrap();
    server.abort();
    assert!(matches!(res, Err(SyncStepError::Cancelled)));
    assert_eq!(items[0].enriched_language, None);
}

#[tokio::test]
async fn sync_gate_wait_and_mdblist_fetch_cancel_cooperatively() {
    use tokio::sync::oneshot;

    // 1. Per-list sync gate acquisition cancels immediately when cancel_rx fires.
    let list_id = 9_999_123;
    let held = sync_lock_for_list(list_id).lock_owned().await;
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let mut waiter = std::pin::pin!(until_cancelled(
        Some(&cancel_rx),
        sync_lock_for_list(list_id).lock_owned(),
    ));
    assert!(futures_util::poll!(waiter.as_mut()).is_pending());
    cancel_tx.send(true).unwrap();
    assert!(waiter.await.is_none());
    drop(held);

    // 2. In-flight MDBList HTTP fetch cancels immediately when cancel_rx fires.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (arrived_tx, arrived_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        if let Ok((_stream, _)) = listener.accept().await {
            let _ = arrived_tx.send(());
            let _ = release_rx.await;
        }
    });
    let http = test_proxy_http_snapshot(addr);
    let now = Utc::now();
    let list = ExternalListRow {
        id: list_id,
        name: "CancelTest".into(),
        provider: "mdblist".into(),
        source_url: "http://mdblist.example.test/lists/a/b/json".into(),
        source_list_id: String::new(),
        output_mode: "virtual_library".into(),
        target_library_id: Some(10),
        target_collection_id: None,
        show_missing_items: false,
        collection_type: "movies".into(),
        source_library_ids: None,
        pinned_item_ids: vec![],
        max_items: None,
        auto_refresh_hours: 24,
        enabled: true,
        last_synced_at: None,
        last_sync_status: "idle".into(),
        last_error: None,
        total_entries: 0,
        matched_entries: 0,
        created_at: now,
        updated_at: now,
    };
    let (fetch_cancel_tx, fetch_cancel_rx) = watch::channel(false);
    let canceller = tokio::spawn(async move {
        let _ = arrived_rx.await;
        let _ = fetch_cancel_tx.send(true);
    });
    let res = fetch_mdblist_items(&http, &list, &[], Some(&fetch_cancel_rx)).await;
    let _ = release_tx.send(());
    canceller.await.unwrap();
    server.abort();
    assert!(matches!(res, Err(SyncStepError::Cancelled)));
}

#[test]
fn page_budget_cannot_publish_a_partial_snapshot() -> Result<(), Box<dyn std::error::Error>> {
    for provider in ["TMDB", "Trakt"] {
        let mut collector = DedupItemCollector::new(Some(1))?;
        assert!(matches!(
            collector.complete(provider, true, false),
            Ok(false)
        ));
        assert!(matches!(
            collector.complete(provider, false, true),
            Ok(true)
        ));
        assert!(matches!(
            collector.complete(provider, true, true),
            Err(SyncStepError::Failed(SyncFailure {
                kind: SyncFailureKind::Permanent,
                ..
            }))
        ));
        collector.push_all(parse_mdblist_json(
            r#"[{"title":"Movie","mediatype":"movie","id":"tt1234567"}]"#,
            "movies",
            Some(1),
        )?);
        assert!(matches!(collector.complete(provider, true, true), Ok(true)));
    }
    assert!(DedupItemCollector::new(Some(0)).is_err());
    assert!(parse_mdblist_json(r#"{"items":[],"total_pages":2}"#, "movies", None).is_err());
    Ok(())
}

#[test]
fn dedup_collector_isolates_media_types_and_never_poisons_keys_on_rejected_rows()
-> emby_db::DbResult<()> {
    let make = |media_type: &str, title: &str, tmdb: Option<&str>, imdb: Option<&str>| {
        UpsertExternalListItem {
            position: 0,
            media_type: media_type.into(),
            title: title.into(),
            original_title: None,
            production_year: Some(2024),
            overview: None,
            community_rating: None,
            tmdb_id: tmdb.map(str::to_owned),
            imdb_id: imdb.map(str::to_owned),
            poster_url: None,
            backdrop_url: None,
            genres: json!([]),
            enriched_language: None,
        }
    };

    let mut collector = DedupItemCollector::new(Some(10))?;
    collector.push_all([
        make("Movie", "Dune", Some("100"), Some("tt001")),
        // Duplicate by IMDb (different case) with new TMDB ID "200" -> rejected without poisoning "200".
        make("Movie", "Dune Dup", Some("200"), Some("TT001")),
        // Now TMDB "200" with a distinct IMDb ID must still be accepted.
        make("Movie", "Blade Runner", Some("200"), Some("tt002")),
        // Same TMDB ID "100" under Series is a distinct media type -> accepted.
        make("Series", "Dune: Prophecy", Some("100"), None),
        // Title-only Unicode case-insensitive dedup when both IDs are absent.
        make("Movie", "Été", None, None),
        make("Movie", "été", None, None),
    ]);
    let items = collector.finish();
    assert_eq!(items.len(), 4);
    assert_eq!(items[0].title, "Dune");
    assert_eq!(items[1].title, "Blade Runner");
    assert_eq!(items[2].title, "Dune: Prophecy");
    assert_eq!(items[3].title, "Été");
    assert_eq!(
        items.iter().map(|i| i.position).collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    Ok(())
}
