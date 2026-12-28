use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use super::fonts::{
    CachedFontEntry, FONT_CACHE_IDLE_TTL, FONT_SWEEPER_MIN_SLEEP, FontCacheKey, MAX_CACHED_FONTS,
    evict_expired_cached_fonts, list_available_fonts, load_cached_font_in, load_cover_fonts,
};
use super::test_support::build_test_ttf_bytes;
use super::*;

#[test]
fn cover_patch_requires_a_valid_object_and_preserves_omitted_targets() -> AppResult<()> {
    assert_eq!(
        parse_persisted_config(None)?,
        CoverGeneratorConfig::default()
    );
    let mut cfg = parse_persisted_config(Some(
        r#"{"ExcludedTargetKeys":["library:7"],"Targets":{"library:7":{"Title":"Movies"}}}"#,
    ))?;
    apply_config_patch(
        &mut cfg,
        UpdateCoverGeneratorConfigRequest {
            respect_manual_covers: Some(false),
            ..Default::default()
        },
    )?;
    assert!(!cfg.respect_manual_covers);
    assert_eq!(cfg.excluded_target_keys, ["library:7"]);
    assert_eq!(cfg.targets["library:7"].title.as_deref(), Some("Movies"));
    for raw in [
        "",
        "  ",
        "[]",
        "{",
        r#"{"Targets":false}"#,
        r#"{"Unknown":true}"#,
        r#"{"DefaultBgColor":"bad"}"#,
        r#"{"ExcludedTargetKeys":["library:7","library:broken"]}"#,
        r#"{"ExcludedTargetKeys":["library:7","library:7"]}"#,
        r#"{"Targets":{"library:broken":{"Title":"Keep"}}}"#,
        r#"{"Targets":{"library:7":{"Ttile":"Keep"}}}"#,
        r#"{"Targets":{"library:7":{"Title":"Keep"},"library:7":{}}}"#,
        r#"{"Targets":{"library:7":[]}}"#,
        r#"{"Targets":{"library:7":{"PinnedItemIds":[1,-1]}}}"#,
        r#"{"Targets":{"library:7":{"PinnedItemIds":[1],"ExcludedItemIds":[1]}}}"#,
        r#"{"Targets":{"library:7":{"Font":"custom:../bad.ttf"}}}"#,
    ] {
        assert!(matches!(
            parse_persisted_config(Some(raw)),
            Err(AppError::InternalError(_))
        ));
    }
    Ok(())
}

#[test]
fn persisted_cover_overrides_reject_truncation_but_normalized_edits_round_trip() -> AppResult<()> {
    let mut cfg = CoverGeneratorConfig::default();
    cfg.targets.insert(
        "library:7".into(),
        CoverTargetConfig {
            title: Some(format!("{} end", "a".repeat(79))),
            pinned_item_ids: (1..=65).collect(),
            ..Default::default()
        },
    );
    let raw = serde_json::to_string(&cfg).map_err(|e| AppError::InternalError(e.to_string()))?;
    assert!(parse_persisted_config(Some(&raw)).is_err());
    let saved = cfg.normalized();
    let raw = serde_json::to_string(&saved).map_err(|e| AppError::InternalError(e.to_string()))?;
    assert_eq!(parse_persisted_config(Some(&raw))?, saved);
    Ok(())
}

#[test]
fn hex_color_normalizer_accepts_short_and_long_hex_and_rejects_invalid() {
    assert_eq!(
        normalize_hex_color_flexible("#182235"),
        Some("#182235".to_string())
    );
    assert_eq!(
        normalize_hex_color_flexible(" #abc "),
        Some("#AABBCC".to_string())
    );
    assert_eq!(normalize_hex_color_flexible("#12345"), None);
    assert_eq!(normalize_hex_color_flexible("not-a-hex"), None);
}

#[test]
fn deterministic_shuffle_reproduces_order_per_seed() {
    let mut first = vec![1, 2, 3, 4, 5, 6, 7, 8];
    let mut second = first.clone();
    let mut third = first.clone();
    deterministic_shuffle(&mut first, 42);
    deterministic_shuffle(&mut second, 42);
    deterministic_shuffle(&mut third, 43);
    assert_eq!(first, second);
    assert_ne!(first, third);
}

#[test]
fn target_summary_detects_manual_vs_generated_covers() {
    let mut cfg = CoverGeneratorConfig::default();
    cfg.targets.insert(
        "library:10".to_string(),
        CoverTargetConfig {
            last_generated_tag: Some("gen-tag-1".to_string()),
            ..CoverTargetConfig::default()
        },
    );

    let generated = build_target_summary(
        &cfg,
        CoverTargetKind::Library,
        10,
        "华语电影".to_string(),
        Some("movies".to_string()),
        false,
        Some("gen-tag-1".to_string()),
    );
    assert!(generated.has_primary_image);
    assert!(generated.is_generated_cover);
    assert!(!generated.has_manual_cover);

    let manual = build_target_summary(
        &cfg,
        CoverTargetKind::Library,
        10,
        "华语电影".to_string(),
        Some("movies".to_string()),
        false,
        Some("manual-tag-2".to_string()),
    );
    assert!(manual.has_primary_image);
    assert!(!manual.is_generated_cover);
    assert!(manual.has_manual_cover);

    let empty = build_target_summary(
        &cfg,
        CoverTargetKind::Collection,
        20,
        "星际穿越合集".to_string(),
        None,
        false,
        None,
    );
    assert!(!empty.has_primary_image);
    assert!(!empty.is_generated_cover);
    assert!(!empty.has_manual_cover);
    assert_eq!(empty.default_aspect_ratio, CoverAspectRatio::Portrait2x3);
}

#[tokio::test]
async fn custom_font_storage_rejects_traversal_and_invalid_bytes()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    assert!(
        save_custom_font(dir.path(), "../evil.ttf", b"not-a-font".to_vec())
            .await
            .is_err()
    );
    assert!(
        save_custom_font(dir.path(), "bad.ttf", b"not-a-font".to_vec())
            .await
            .is_err()
    );
    assert!(delete_custom_font(dir.path(), "../evil.ttf").await.is_err());
    assert!(delete_custom_font(dir.path(), "smiley-sans").await.is_err());
    Ok(())
}

#[tokio::test]
async fn per_target_cover_locks_share_canonical_key_and_isolate_distinct_targets() {
    let (k1, id1) = parse_target_key_checked(" library:010 ").unwrap();
    let (k2, id2) = parse_target_key_checked("library:10").unwrap();
    let key_a = format_cover_target_key(k1, id1);
    let key_b = format_cover_target_key(k2, id2);
    assert_eq!(key_a, "library:10");
    assert_eq!(key_a, key_b);

    let lock_a = target_cover_lock(&key_a);
    let lock_b = target_cover_lock(&key_b);
    let lock_other = target_cover_lock("collection:10");

    let _guard_a = lock_a.try_lock().expect("first acquire must succeed");
    assert!(
        lock_b.try_lock().is_err(),
        "same canonical target key must share the per-target async mutex"
    );
    assert!(
        lock_other.try_lock().is_ok(),
        "distinct target keys must not block one another"
    );
}

#[test]
fn font_scale_wires_through_config_patch_and_request_params() {
    let mut cfg = CoverGeneratorConfig::default();
    assert_eq!(cfg.default_font_scale, CoverFontScale::Standard);

    let update_req = UpdateCoverGeneratorConfigRequest {
        default_font_scale: Some(CoverFontScaleDto::Large),
        ..UpdateCoverGeneratorConfigRequest::default()
    };
    apply_global_config_patch(&mut cfg, &update_req).unwrap();
    assert_eq!(cfg.default_font_scale, CoverFontScale::Large);

    let mut target_cfg = CoverTargetConfig::default();
    apply_target_config_patch(
        &mut target_cfg,
        CoverTargetConfigPatchDto {
            font_scale: Some(Some(CoverFontScaleDto::Compact)),
            ..CoverTargetConfigPatchDto::default()
        },
    )
    .unwrap();
    assert_eq!(target_cfg.font_scale, Some(CoverFontScale::Compact));

    apply_target_config_patch(
        &mut target_cfg,
        CoverTargetConfigPatchDto {
            font_scale: Some(None),
            ..CoverTargetConfigPatchDto::default()
        },
    )
    .unwrap();
    assert_eq!(target_cfg.font_scale, None);

    let resp = build_config_response(&cfg, Vec::new(), Vec::new());
    assert_eq!(resp.default_font_scale, CoverFontScaleDto::Large);

    let preview = preview_request_to_params(CoverPreviewRequest {
        target_key: "library:1".to_string(),
        font_scale: Some(CoverFontScaleDto::Compact),
        ..CoverPreviewRequest::default()
    })
    .unwrap();
    assert_eq!(preview.font_scale, Some(CoverFontScale::Compact));

    let generate = generate_request_to_params(CoverGenerateRequest {
        target_key: "collection:2".to_string(),
        font_scale: Some(CoverFontScaleDto::Large),
        ..CoverGenerateRequest::default()
    })
    .unwrap();
    assert_eq!(generate.overrides.font_scale, Some(CoverFontScale::Large));
}

#[test]
fn boxsets_sampling_round_robins_items() {
    let per_col = vec![
        vec![101, 102, 103, 104, 105],
        vec![201, 102, 203],
        vec![301, 302],
    ];
    let excluded: HashSet<i64> = [201].into_iter().collect();
    let sampled = sample_boxset_item_ids(&per_col, &excluded, 6);
    assert_eq!(
        sampled,
        vec![101, 301, 102, 302, 103, 203],
        "round-robin must sample fairly across public collections while skipping excluded and duplicate items"
    );
}

#[test]
fn universal_boxset_scope_intersects_active_non_admin_folders_ratings_and_tags() {
    let now = Utc::now();
    let make_user = |is_disabled: bool, policy: serde_json::Value| emby_db::models::UserRow {
        id: Uuid::new_v4(),
        name: "u".to_string(),
        password_hash: String::new(),
        policy,
        configuration: serde_json::json!({}),
        is_disabled,
        created_at: now,
        last_login_at: None,
        last_activity_at: None,
    };

    // Admin and disabled restricted users do not restrict universal scope.
    let admin = make_user(
        false,
        serde_json::json!({
            "IsAdministrator": true,
            "EnableAllFolders": false,
            "EnabledFolders": ["10"],
            "MaxParentalRating": 1,
            "BlockedTags": ["Secret"]
        }),
    );
    let disabled_row = make_user(
        true,
        serde_json::json!({
            "IsAdministrator": false,
            "EnableAllFolders": false,
            "EnabledFolders": [],
            "MaxParentalRating": 0
        }),
    );
    let disabled_policy = make_user(
        false,
        serde_json::json!({
            "IsAdministrator": false,
            "IsDisabled": true,
            "EnableAllFolders": false,
            "EnabledFolders": []
        }),
    );
    let unrestricted = compute_universal_boxset_scope(
        &[20, 10, 30],
        &[admin.clone(), disabled_row, disabled_policy],
    )
    .expect("all libraries remain accessible");
    assert_eq!(unrestricted.allowed_library_ids, vec![10, 20, 30]);
    assert_eq!(unrestricted.max_parental_rating, None);
    assert!(!unrestricted.exclude_unrated);
    assert!(unrestricted.blocked_tags.is_empty());

    // Active non-admin users intersect EnabledFolders, pick strictest MaxParentalRating,
    // union BlockedTags, and honor BlockUnratedItems.
    let user_a = make_user(
        false,
        serde_json::json!({
            "IsAdministrator": false,
            "EnableAllFolders": false,
            "EnabledFolders": ["10", "20"],
            "MaxParentalRating": 9,
            "BlockedTags": [" NSFW ", "Adult"]
        }),
    );
    let user_b = make_user(
        false,
        serde_json::json!({
            "IsAdministrator": false,
            "EnableAllFolders": false,
            "EnabledFolders": ["20", "30"],
            "MaxParentalRating": 5,
            "BlockUnratedItems": ["Movie", "Series"],
            "BlockedTags": ["adult", "Horror"]
        }),
    );
    let intersected =
        compute_universal_boxset_scope(&[10, 20, 30], &[admin, user_a.clone(), user_b])
            .expect("library 20 is shared");
    assert_eq!(intersected.allowed_library_ids, vec![20]);
    assert_eq!(intersected.max_parental_rating, Some(5));
    assert!(intersected.exclude_unrated);
    assert_eq!(
        intersected.blocked_tags,
        vec![
            "adult".to_string(),
            "horror".to_string(),
            "nsfw".to_string()
        ]
    );

    // Disjoint EnabledFolders yields None so a clean typography cover is rendered.
    let user_c = make_user(
        false,
        serde_json::json!({
            "IsAdministrator": false,
            "EnableAllFolders": false,
            "EnabledFolders": ["30"]
        }),
    );
    assert_eq!(
        compute_universal_boxset_scope(&[10, 20, 30], &[user_a, user_c]),
        None
    );

    // Boolean BlockUnratedItems and negative MaxParentalRating are also respected.
    let user_bool_unrated = make_user(
        false,
        serde_json::json!({
            "IsAdministrator": false,
            "BlockUnratedItems": true
        }),
    );
    let scope_unrated = compute_universal_boxset_scope(&[10], &[user_bool_unrated]).expect("scope");
    assert!(scope_unrated.exclude_unrated);

    let user_neg_rating = make_user(
        false,
        serde_json::json!({
            "IsAdministrator": false,
            "MaxParentalRating": -1
        }),
    );
    assert_eq!(
        compute_universal_boxset_scope(&[10], &[user_neg_rating]),
        None
    );
}

// Keep each test's clock and cache independent of other font loads and sweeps.
type TestFontCache = Mutex<HashMap<FontCacheKey, CachedFontEntry>>;

#[test]
fn evict_expired_cached_fonts_evicts_entries_older_than_60s() {
    static CACHE: LazyLock<TestFontCache> = LazyLock::new(TestFontCache::default);
    static RUNNING: AtomicBool = AtomicBool::new(false);

    assert_eq!(FONT_CACHE_IDLE_TTL, Duration::from_secs(60));
    assert_eq!(FONT_SWEEPER_MIN_SLEEP, Duration::from_millis(250));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("TtlTest.ttf");
    std::fs::write(&path, build_test_ttf_bytes(&[('A', 600)], &[])).unwrap();
    let loaded = load_cached_font_in(
        &path,
        &CACHE,
        &RUNNING,
        FONT_CACHE_IDLE_TTL,
        FONT_SWEEPER_MIN_SLEEP,
    );
    assert!(loaded.is_some());
    let last_used = CACHE.lock().unwrap().values().next().unwrap().last_used;
    evict_expired_cached_fonts(&CACHE, last_used + Duration::from_secs(59));
    assert_eq!(CACHE.lock().unwrap().len(), 1);
    evict_expired_cached_fonts(&CACHE, last_used + Duration::from_secs(60));
    assert!(CACHE.lock().unwrap().is_empty());
}

#[test]
fn fifth_cached_font_evicts_the_least_recently_used_entry() {
    static CACHE: LazyLock<TestFontCache> = LazyLock::new(TestFontCache::default);
    static RUNNING: AtomicBool = AtomicBool::new(false);

    assert_eq!(MAX_CACHED_FONTS, 4);
    let dir = tempfile::tempdir().unwrap();
    let font = build_test_ttf_bytes(&[('A', 600)], &[]);
    let load = |index| {
        let path = dir.path().join(format!("Font{index}.ttf"));
        std::fs::write(&path, &font).unwrap();
        load_cached_font_in(
            &path,
            &CACHE,
            &RUNNING,
            FONT_CACHE_IDLE_TTL,
            FONT_SWEEPER_MIN_SLEEP,
        )
        .unwrap();
        path
    };
    let paths: Vec<_> = (0..4).map(load).collect();
    {
        let mut entries = CACHE.lock().unwrap();
        assert_eq!(entries.len(), 4);
        // Make one entry unambiguously oldest even on a coarse clock.
        for (key, entry) in entries.iter_mut() {
            if key.path == paths[0] {
                entry.last_used -= Duration::from_secs(1);
            }
        }
    }
    let fifth = load(4);
    let entries = CACHE.lock().unwrap();
    assert_eq!(entries.len(), 4);
    assert!(!entries.keys().any(|key| key.path == paths[0]));
    for path in paths[1..].iter().chain([&fifth]) {
        assert!(entries.keys().any(|key| &key.path == path));
    }
}

#[test]
fn list_available_fonts_includes_builtins_and_custom_fonts() {
    let dir = tempfile::tempdir().unwrap();
    let temp_dir = dir.path();
    let fonts_dir = temp_dir.join("fonts");
    std::fs::create_dir_all(&fonts_dir).unwrap();
    let font = build_test_ttf_bytes(&[('A', 600)], &[]);
    std::fs::write(fonts_dir.join("CustomDisplay.ttf"), &font).unwrap();
    std::fs::write(fonts_dir.join("ignored.txt"), &font).unwrap();
    std::fs::write(fonts_dir.join(".hidden.ttf"), &font).unwrap();

    let listed = list_available_fonts(temp_dir);
    let builtins: Vec<&CoverFontInfo> = listed.iter().filter(|f| f.builtin).collect();
    assert_eq!(builtins.len(), 11);
    assert_eq!(builtins.iter().filter(|f| f.supports_cjk).count(), 7);
    assert_eq!(builtins.iter().filter(|f| !f.supports_cjk).count(), 4);

    let ids: Vec<&str> = listed.iter().map(|f| f.id.as_str()).collect();
    for expected_id in [
        "smiley-sans",
        "noto-sans-black",
        "wdxl-lubrifont",
        "zcool-xiaowei",
        "zcool-kuaile",
        "lxgw-wenkai",
        "noto-serif",
        "montserrat",
        "bebas-neue",
        "montserrat-black-italic",
        "cinzel-decorative",
        "custom:CustomDisplay.ttf",
    ] {
        assert!(ids.contains(&expected_id), "missing font id: {expected_id}");
    }
    assert!(!ids.iter().any(|id| id.contains("ignored.txt")));
    assert!(!ids.iter().any(|id| id.contains(".hidden.ttf")));

    let custom = listed
        .iter()
        .find(|f| f.id == "custom:CustomDisplay.ttf")
        .unwrap();
    assert!(!custom.builtin);
    assert!(custom.available);
    assert_eq!(custom.name, "CustomDisplay");
}

#[test]
fn load_cover_fonts_never_panics_when_missing() {
    let missing = PathBuf::from("/nonexistent/linlang/cover/data");
    let loaded = load_cover_fonts("smiley-sans", "montserrat", &missing);
    for chain in [&loaded.title_chain, &loaded.subtitle_chain] {
        assert!(
            chain
                .iter()
                .all(|font| emby_cover_render::validate_font_metrics(font).is_ok())
        );
    }
}

#[test]
fn active_background_sweeper_evicts_idle_fonts_and_stops_when_empty() {
    static CACHE: LazyLock<TestFontCache> = LazyLock::new(TestFontCache::default);
    static RUNNING: AtomicBool = AtomicBool::new(false);
    let ttl = Duration::from_millis(80);
    let min_sleep = Duration::from_millis(15);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ActiveEvict.ttf");
    let bytes = build_test_ttf_bytes(&[('A', 600), ('B', 600)], &[]);
    std::fs::write(&path, bytes).unwrap();
    for _ in 0..2 {
        let loaded = load_cached_font_in(&path, &CACHE, &RUNNING, ttl, min_sleep);
        assert!(loaded.is_some());
        assert_eq!(CACHE.lock().unwrap().len(), 1);
        assert!(RUNNING.load(Ordering::Acquire));

        let deadline = Instant::now() + Duration::from_secs(2);
        while RUNNING.load(Ordering::Acquire) && Instant::now() < deadline {
            std::thread::sleep(min_sleep);
        }
        assert!(CACHE.lock().unwrap().is_empty());
        assert!(!RUNNING.load(Ordering::Acquire));
    }
}

#[tokio::test]
async fn cache_accepts_metrics_only_fonts_but_uploads_require_unicode() {
    static CACHE: LazyLock<TestFontCache> = LazyLock::new(TestFontCache::default);
    static RUNNING: AtomicBool = AtomicBool::new(false);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("NoCmap.ttf");
    let mut bytes = build_test_ttf_bytes(&[('A', 600)], &[]);
    assert_eq!(&bytes[12..16], b"cmap");
    bytes[12..16].copy_from_slice(b"CMAP");
    tokio::fs::write(&path, &bytes).await.unwrap();
    let loaded = tokio::task::spawn_blocking(move || {
        load_cached_font_in(
            &path,
            &CACHE,
            &RUNNING,
            FONT_CACHE_IDLE_TTL,
            FONT_SWEEPER_MIN_SLEEP,
        )
    })
    .await
    .unwrap();
    assert_eq!(loaded.as_deref(), Some(bytes.as_slice()));
    assert!(matches!(
        save_custom_font(dir.path(), "NoCmap.ttf", bytes).await,
        Err(AppError::ValidationError(_))
    ));
}
