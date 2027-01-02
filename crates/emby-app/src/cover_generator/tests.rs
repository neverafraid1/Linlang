use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use super::fonts::{
    FONT_CACHE_IDLE_TTL, FontCacheStore, MAX_CACHED_FONTS, evict_cached_font_in,
    evict_expired_cached_fonts, list_available_fonts, load_cached_font_in, load_cover_fonts,
};
use super::render::run_owned_with_target_guard;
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
        r#"{"Targets":{"library:7":{"LastGeneratedEntityIds":[1]}}}"#,
        r#"{"Targets":{"library:7":{"LastGeneratedTag":"abc","LastGeneratedEntityIds":[0]}}}"#,
        r#"{"Targets":{"library:7":{"LastGeneratedTag":"abc","LastGeneratedEntityIds":[2,2]}}}"#,
        r#"{"Targets":{"library:7":{"PinnedItemIds":[1,-1]}}}"#,
        r#"{"Targets":{"library:7":{"PinnedItemIds":[1],"ExcludedItemIds":[1]}}}"#,
        r#"{"Targets":{"library:7":{"Font":"custom:../bad.ttf"}}}"#,
    ] {
        assert!(matches!(
            parse_persisted_config(Some(raw)),
            Err(AppError::ValidationError(_))
        ));
    }
    Ok(())
}

#[test]
fn generated_tags_preserve_legacy_unknown_and_reject_impossible_evidence() -> AppResult<()> {
    let key = "library:7";
    let raw = r#"{"Targets":{"library:7":{"LastGeneratedTag":"old"}}}"#;
    let mut cfg = parse_persisted_config(Some(raw))?;
    assert_eq!(cfg.targets[key].last_generated_entity_ids, None);
    let live = HashSet::from(["old".into(), "new".into()]);
    cfg.targets
        .entry(key.into())
        .or_default()
        .record_generation("new".into(), vec![], &live);
    let saved = parse_persisted_config(Some(&encode_config(&cfg)?))?;
    assert_eq!(
        saved.generated_evidence(key, "old"),
        Some(GeneratedEvidence::Unknown)
    );
    assert!(!saved.is_manual_cover(key, Some("old")));
    assert_eq!(saved.targets[key].last_generated_entity_ids, Some(vec![]));
    for field in [
        r#""LastGeneratedEntityIds":null"#,
        r#""LastGeneratedEntityIds":[1,2,3,4,5,6,7,8,9,10]"#,
        r#""GeneratedCovers":null"#,
        r#""GeneratedCovers":{"old":null}"#,
        r#""GeneratedCovers":{"old":{"unknown":null}}"#,
        r#""GeneratedCovers":{"old":"unknown","":[]}"#,
        r#""GeneratedCovers":{"old":"unknown","a":[1,2,3,4,5,6,7,8,9,10]}"#,
        r#""GeneratedCovers":{"old":"unknown","a":[],"a":[1]}"#,
        r#""GeneratedCovers":{"old":"unknown","a":[1,1]}"#,
        r#""GeneratedCovers":{"old":"unknown"," a":[1]}"#,
        r#""GeneratedCovers":{"old":"unknown","a":[0]}"#,
        r#""GeneratedCovers":{"old":[]}"#,
    ] {
        let bad = raw.replace(r#""old""#, &format!(r#""old",{field}"#));
        assert!(
            matches!(
                parse_persisted_config(Some(&bad)),
                Err(AppError::ValidationError(_))
            ),
            "{bad}"
        );
    }
    Ok(())
}

#[test]
fn generated_tag_limit_never_evicts_live_evidence() -> AppResult<()> {
    let key = "library:7";
    let mut target = CoverTargetConfig::default();
    let mut live = HashSet::new();
    for i in 1..=64 {
        let tag = format!("tag-{i}");
        live.insert(tag.clone());
        target.record_generation(tag, vec![i], &live);
    }
    assert!(target.valid_evidence());
    target.record_generation("extra".into(), vec![65], &live);
    let mut cfg = CoverGeneratorConfig::default();
    cfg.targets.insert(key.into(), target);
    assert!(encode_config(&cfg).is_err());
    let raw =
        serde_json::to_string(&cfg).map_err(|error| AppError::InternalError(error.to_string()))?;
    assert!(parse_persisted_config(Some(&raw)).is_err());
    live.remove("tag-1");
    live.insert("extra".into());
    cfg.targets
        .entry(key.into())
        .or_default()
        .record_generation("extra".into(), vec![65], &live);
    let saved = parse_persisted_config(Some(&encode_config(&cfg)?))?;
    assert!(saved.is_manual_cover(key, Some("tag-1")));
    assert_eq!(
        saved.generated_evidence(key, "tag-2"),
        Some(GeneratedEvidence::Known(vec![2]))
    );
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
    let state = crate::runtime::tests::test_state().image_store();
    assert!(delete_custom_font(&state, "../evil.ttf").await.is_err());
    assert!(delete_custom_font(&state, "smiley-sans").await.is_err());
    Ok(())
}

#[tokio::test]
async fn repair_budget_outlives_the_renderer() -> anyhow::Result<()> {
    use tokio::sync::oneshot;
    let admission = Arc::new(Semaphore::new(1));
    let cpu = Arc::new(Semaphore::new(1));
    let render = cpu.clone().try_acquire_owned()?;
    let (rendered, wait_render) = oneshot::channel();
    let (release, publication) = oneshot::channel();
    let repair = admitted_repair(Arc::clone(&admission), async move {
        drop(render);
        let _ = rendered.send(());
        publication.await
    })
    .ok_or_else(|| anyhow::anyhow!("repair rejected"))?;
    let task = tokio::spawn(repair);
    wait_render.await?;
    assert_eq!(cpu.available_permits(), 1);
    assert!(admitted_repair(Arc::clone(&admission), async {}).is_none());
    release
        .send(())
        .map_err(|()| anyhow::anyhow!("repair dropped"))?;
    task.await??;
    assert!(admitted_repair(Arc::clone(&admission), async {}).is_some());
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

#[tokio::test]
async fn cancelled_outer_publication_future_retains_target_lock_until_owned_commit_finishes() {
    use tokio::sync::oneshot;

    let state = crate::runtime::tests::test_state();
    let key = "library:999002";
    let target_guard = target_cover_lock(key).lock_owned().await;
    let committed = Arc::new(AtomicBool::new(false));
    let committed_writer = Arc::clone(&committed);
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();

    let mut outer_publication = Box::pin(run_owned_with_target_guard(
        &state.jobs,
        target_guard,
        async move {
            let _ = started_tx.send(());
            let _ = release_rx.await;
            committed_writer.store(true, Ordering::Release);
            Ok(())
        },
    ));
    tokio::select! {
        res = &mut outer_publication => {
            panic!("publication must stay blocked on release_rx: {res:?}");
        }
        started = started_rx => started.unwrap(),
    }

    // Simulate HTTP client timeout / disconnect dropping the outer handler future.
    drop(outer_publication);
    assert!(!committed.load(Ordering::Acquire));
    assert!(
        target_cover_lock(key).try_lock().is_err(),
        "target_cover_lock must stay owned by run_owned after outer future cancellation"
    );
    let mut contender = std::pin::pin!(acquire_target_cover_lock(key, None));
    assert!(futures_util::poll!(&mut contender).is_pending());

    release_tx.send(()).unwrap();
    let next_guard = tokio::time::timeout(Duration::from_secs(5), contender)
        .await
        .unwrap()
        .expect("contender must acquire target_cover_lock once run_owned finishes");
    assert!(
        committed.load(Ordering::Acquire),
        "contender must observe completed inner commit before acquiring target_cover_lock"
    );
    drop(next_guard);
    assert!(
        state
            .jobs
            .wait_for_active_jobs(Duration::from_secs(5))
            .await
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
fn evict_expired_cached_fonts_evicts_entries_older_than_60s() {
    static STORE: LazyLock<FontCacheStore> = LazyLock::new(FontCacheStore::default);

    assert_eq!(FONT_CACHE_IDLE_TTL, Duration::from_secs(60));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("TtlTest.ttf");
    std::fs::write(&path, build_test_ttf_bytes(&[('A', 600)], &[])).unwrap();
    let loaded = load_cached_font_in(&path, &STORE, FONT_CACHE_IDLE_TTL);
    assert!(loaded.is_some());
    assert!(!STORE.is_sweeper_running());
    let last_used = STORE.lock().entries.values().next().unwrap().last_used;
    evict_expired_cached_fonts(&STORE, last_used + Duration::from_secs(59));
    assert_eq!(STORE.lock().entries.len(), 1);
    evict_expired_cached_fonts(&STORE, last_used + Duration::from_secs(60));
    assert!(STORE.lock().entries.is_empty());
}

#[test]
fn fifth_cached_font_evicts_the_least_recently_used_entry() {
    static STORE: LazyLock<FontCacheStore> = LazyLock::new(FontCacheStore::default);

    assert_eq!(MAX_CACHED_FONTS, 4);
    let dir = tempfile::tempdir().unwrap();
    let font = build_test_ttf_bytes(&[('A', 600)], &[]);
    let load = |index| {
        let path = dir.path().join(format!("Font{index}.ttf"));
        std::fs::write(&path, &font).unwrap();
        load_cached_font_in(&path, &STORE, FONT_CACHE_IDLE_TTL).unwrap();
        path
    };
    let paths: Vec<_> = (0..4).map(load).collect();
    {
        let mut state = STORE.lock();
        assert_eq!(state.entries.len(), 4);
        // Make one entry unambiguously oldest even on a coarse clock.
        for (key, entry) in state.entries.iter_mut() {
            if key.path == paths[0] {
                entry.last_used -= Duration::from_secs(1);
            }
        }
    }
    let fifth = load(4);
    let state = STORE.lock();
    assert_eq!(state.entries.len(), 4);
    assert!(!state.entries.keys().any(|key| key.path == paths[0]));
    for path in paths[1..].iter().chain([&fifth]) {
        assert!(state.entries.keys().any(|key| &key.path == path));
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

#[tokio::test(start_paused = true)]
async fn active_background_sweeper_evicts_idle_fonts_and_stops_when_empty() {
    static STORE: LazyLock<FontCacheStore> = LazyLock::new(FontCacheStore::default);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ActiveEvict.ttf");
    let bytes = build_test_ttf_bytes(&[('A', 600), ('B', 600)], &[]);
    std::fs::write(&path, bytes).unwrap();

    // 1. Virtual clock advances to earliest_expiry, evicts the idle entry, and exits.
    let t0 = tokio::time::Instant::now();
    assert!(load_cached_font_in(&path, &STORE, FONT_CACHE_IDLE_TTL).is_some());
    assert!(STORE.is_sweeper_running());
    tokio::time::advance(Duration::from_secs(59)).await;
    assert_eq!(STORE.lock().entries.len(), 1);
    assert!(STORE.is_sweeper_running());
    STORE.wait_for_sweeper_stop().await;
    assert_eq!(tokio::time::Instant::now() - t0, FONT_CACHE_IDLE_TTL);
    assert!(STORE.lock().entries.is_empty());
    assert!(!STORE.is_sweeper_running());

    // 2. Explicit eviction emptying the cache wakes Notify and exits immediately (0s elapsed).
    let t1 = tokio::time::Instant::now();
    assert!(load_cached_font_in(&path, &STORE, FONT_CACHE_IDLE_TTL).is_some());
    assert!(STORE.is_sweeper_running());
    evict_cached_font_in(&STORE, &path, FONT_CACHE_IDLE_TTL);
    STORE.wait_for_sweeper_stop().await;
    assert_eq!(tokio::time::Instant::now(), t1);
    assert!(STORE.lock().entries.is_empty());
    assert!(!STORE.is_sweeper_running());
}

#[tokio::test]
async fn cache_accepts_metrics_only_fonts_but_uploads_require_unicode() {
    static STORE: LazyLock<FontCacheStore> = LazyLock::new(FontCacheStore::default);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("NoCmap.ttf");
    let mut bytes = build_test_ttf_bytes(&[('A', 600)], &[]);
    assert_eq!(&bytes[12..16], b"cmap");
    bytes[12..16].copy_from_slice(b"CMAP");
    tokio::fs::write(&path, &bytes).await.unwrap();
    let load_path = path.clone();
    let loaded = tokio::task::spawn_blocking(move || {
        load_cached_font_in(&load_path, &STORE, FONT_CACHE_IDLE_TTL)
    })
    .await
    .unwrap();
    assert_eq!(loaded.as_deref(), Some(bytes.as_slice()));
    assert!(STORE.is_sweeper_running());
    evict_cached_font_in(&STORE, &path, FONT_CACHE_IDLE_TTL);
    STORE.wait_for_sweeper_stop().await;
    assert!(!STORE.is_sweeper_running());
    assert!(matches!(
        save_custom_font(dir.path(), "NoCmap.ttf", bytes).await,
        Err(AppError::ValidationError(_))
    ));
}

fn empty_cover_override(target_key: &str) -> CoverOverrideParams {
    CoverOverrideParams {
        target_key: target_key.to_string(),
        template: None,
        aspect_ratio: None,
        title: None,
        subtitle: None,
        font: None,
        english_font: None,
        font_scale: None,
        selection_mode: None,
        color_mode: None,
        bg_color: None,
        output_format: None,
        pinned_item_ids: None,
        excluded_item_ids: None,
        random_seed: None,
    }
}

#[test]
fn title_only_edit_save_config_preserves_subtitle_parity() -> AppResult<()> {
    let base_cfg = CoverGeneratorConfig::default();

    // Title-only edit on a default library freezes the original subtitle across
    // Preview, Generate, SaveConfig persistence, and subsequent batch refresh.
    let mut title_only = empty_cover_override("library:42");
    title_only.title = Some("我的片单".to_string());
    let preview = prepare_effective_render_config(
        &base_cfg,
        CoverTargetKind::Library,
        42,
        "华语电影",
        Some(&title_only),
    );
    let generate = prepare_effective_render_config(
        &base_cfg,
        CoverTargetKind::Library,
        42,
        "华语电影",
        Some(&title_only),
    );
    assert_eq!(preview.resolved, generate.resolved);
    assert_eq!(preview.resolved.title, "我的片单");
    assert_eq!(preview.resolved.subtitle, "CHINESE MOVIES");

    let saved_cfg = finalize_generated_cover_config(
        base_cfg,
        "library:42",
        generate.saved_overrides.as_ref(),
        "gen-tag-1".to_string(),
        "2026-12-31T00:00:00Z".to_string(),
        vec![34],
        &HashSet::from(["gen-tag-1".into()]),
    );
    let serialized = encode_config(&saved_cfg)?;
    let reloaded = parse_persisted_config(Some(&serialized))?;
    assert_eq!(
        reloaded.targets["library:42"].title.as_deref(),
        Some("我的片单")
    );
    assert_eq!(
        reloaded.targets["library:42"].subtitle.as_deref(),
        Some("CHINESE MOVIES")
    );
    let batch =
        prepare_effective_render_config(&reloaded, CoverTargetKind::Library, 42, "华语电影", None);
    assert_eq!(batch.resolved.title, preview.resolved.title);
    assert_eq!(batch.resolved.subtitle, preview.resolved.subtitle);

    // Explicitly clearing subtitle while keeping custom title uses the target's
    // default subtitle identically across Preview, Generate, and SaveConfig.
    let mut clear_sub = empty_cover_override("library:42");
    clear_sub.title = Some("独立电影".to_string());
    clear_sub.subtitle = Some("   ".to_string());
    let clear_preview = prepare_effective_render_config(
        &reloaded,
        CoverTargetKind::Library,
        42,
        "华语电影",
        Some(&clear_sub),
    );
    assert_eq!(clear_preview.resolved.title, "独立电影");
    assert_eq!(clear_preview.resolved.subtitle, "CHINESE MOVIES");
    let clear_saved = finalize_generated_cover_config(
        reloaded,
        "library:42",
        clear_preview.saved_overrides.as_ref(),
        "gen-tag-2".to_string(),
        "2026-12-31T00:01:00Z".to_string(),
        vec![],
        &HashSet::from(["gen-tag-2".into()]),
    );
    let clear_reloaded = parse_persisted_config(Some(&encode_config(&clear_saved)?))?;
    let clear_batch = prepare_effective_render_config(
        &clear_reloaded,
        CoverTargetKind::Library,
        42,
        "华语电影",
        None,
    );
    assert_eq!(clear_batch.resolved.title, clear_preview.resolved.title);
    assert_eq!(
        clear_batch.resolved.subtitle,
        clear_preview.resolved.subtitle
    );
    Ok(())
}

#[test]
fn two_step_generate_derives_subtitle_from_bounded_target_name() -> AppResult<()> {
    let kind = CoverTargetKind::Library;
    let key = "library:42";
    for (name, expected) in [
        ("华语电影".to_owned(), "CHINESE MOVIES"),
        (
            format!("{}电影", "甲".repeat(MAX_TITLE_LEN)),
            "MEDIA LIBRARY",
        ),
    ] {
        let mut cfg = CoverGeneratorConfig::default();
        let entry = cfg.targets.entry(key.to_owned()).or_default();
        entry.title = Some("OLD TITLE".into());
        entry.subtitle = Some("FROZEN".into());
        let mut ov = empty_cover_override(key);
        ov.title = Some("ABC".into());
        let resolve = |cfg: &CoverGeneratorConfig, ov: Option<&CoverOverrideParams>| {
            prepare_effective_render_config(cfg, kind, 42, &name, ov).resolved
        };
        assert_eq!(resolve(&cfg, Some(&ov)).subtitle, "FROZEN");
        ov.subtitle = Some(String::new());
        let preview = resolve(&cfg, Some(&ov));
        assert_eq!(preview.subtitle, expected);
        // The actual dialog PATCH clears with null, then generates with
        // SaveConfig=false and an explicit empty string.
        apply_target_config_patch(
            cfg.targets.entry(key.into()).or_default(),
            CoverTargetConfigPatchDto {
                title: Some(ov.title.clone()),
                subtitle: Some(None),
                ..Default::default()
            },
        )?;
        let saved = parse_persisted_config(Some(&encode_config(&cfg)?))?;
        assert_eq!(resolve(&saved, Some(&ov)), preview);
        assert_eq!(resolve(&saved, None), preview);
        assert_eq!(
            build_target_summary(&saved, kind, 42, name.clone(), None, false, None)
                .default_subtitle,
            expected
        );
        ov.title = Some("NEW TITLE".into());
        ov.subtitle = None;
        assert_eq!(resolve(&saved, Some(&ov)).subtitle, expected);
    }
    Ok(())
}

#[test]
fn effective_render_config_truncates_long_text_while_persisted_json_stays_fail_closed() {
    let base_cfg = CoverGeneratorConfig::default();

    // Long default target names and long preview overrides are truncated to
    // MAX_TITLE_LEN / MAX_SUBTITLE_LEN before font measurement, and pinned IDs
    // win over excluded IDs identically in Preview and SaveConfig.
    let long_default = "华".repeat(200);
    let default_resolved = base_cfg.resolve_target(CoverTargetKind::Library, 9, &long_default);
    assert_eq!(default_resolved.title.chars().count(), MAX_TITLE_LEN);
    assert!(default_resolved.subtitle.chars().count() <= MAX_SUBTITLE_LEN);

    let mut long_ov = empty_cover_override("library:9");
    long_ov.title = Some("A".repeat(160));
    long_ov.subtitle = Some("B".repeat(160));
    long_ov.pinned_item_ids = Some(vec![10, 20, 10]);
    long_ov.excluded_item_ids = Some(vec![20, 30]);
    let long_effective = prepare_effective_render_config(
        &base_cfg,
        CoverTargetKind::Library,
        9,
        &long_default,
        Some(&long_ov),
    );
    assert_eq!(long_effective.resolved.title.chars().count(), MAX_TITLE_LEN);
    assert_eq!(
        long_effective.resolved.subtitle.chars().count(),
        MAX_SUBTITLE_LEN
    );
    assert_eq!(long_effective.resolved.pinned_item_ids, vec![10, 20]);
    assert_eq!(long_effective.resolved.excluded_item_ids, vec![30]);

    // Corrupted or unnormalized persisted JSON still fails closed.
    let bad_persisted = format!(
        r#"{{"Targets":{{"library:42":{{"Title":"{}"}}}}}}"#,
        "x".repeat(MAX_TITLE_LEN + 5)
    );
    assert!(matches!(
        parse_persisted_config(Some(&bad_persisted)),
        Err(AppError::ValidationError(_))
    ));
}

#[tokio::test]
async fn bounded_candidate_pagination_caps_page_growth_and_preserves_pins_and_rank() -> AppResult<()>
{
    let requested_pages = Arc::new(Mutex::new(Vec::<(usize, usize)>::new()));
    let budget = CandidatePaginationBudget {
        limit: 4,
        batch_size: 4,
        max_page_size: 8,
        max_scanned_candidates: 20,
        mode: CoverSelectionMode::TopRated,
        shuffle_seed: 0,
    };
    let pages_log = Arc::clone(&requested_pages);
    let empty = collect_posters_paginated(
        Vec::new(),
        budget,
        None,
        |offset, page_limit| {
            let pages_log = Arc::clone(&pages_log);
            async move {
                pages_log.lock().unwrap().push((offset, page_limit));
                let ids = (0..page_limit)
                    .map(|i| Some((offset + i + 1) as i64))
                    .collect();
                Ok((ids, true))
            }
        },
        |_batch, posters| async move { Ok(Some(posters)) },
    )
    .await?
    .unwrap();
    assert!(empty.is_empty());
    let recorded = requested_pages.lock().unwrap().clone();
    assert_eq!(recorded, vec![(0, 4), (4, 8), (12, 8)]);
    assert!(
        recorded
            .iter()
            .all(|&(_, size)| size <= budget.max_page_size)
    );
    assert_eq!(
        recorded.iter().map(|&(_, size)| size).sum::<usize>(),
        budget.max_scanned_candidates
    );

    let readable: HashSet<i64> = [100, 1, 5, 7].into_iter().collect();
    let ranked = collect_posters_paginated(
        vec![100, 101],
        budget,
        None,
        |offset, _page_limit| async move {
            if offset == 0 {
                Ok((vec![Some(1), Some(100), Some(2), Some(3)], true))
            } else {
                Ok((vec![Some(4), Some(5), Some(6), Some(7)], false))
            }
        },
        |batch, mut posters| {
            let readable = readable.clone();
            async move {
                for id in batch {
                    if posters.len() >= 4 {
                        break;
                    }
                    if readable.contains(&id) {
                        posters.push(SelectedPoster {
                            entity_id: id,
                            input: CoverPosterInput {
                                bytes: vec![id as u8],
                                is_backdrop: false,
                            },
                        });
                    }
                }
                Ok(Some(posters))
            }
        },
    )
    .await?
    .unwrap();
    let ranked_ids: Vec<u8> = ranked.iter().map(|p| p.input.bytes[0]).collect();
    assert_eq!(ranked_ids, vec![100, 1, 5, 7]);
    Ok(())
}

#[tokio::test]
async fn bounded_candidate_pagination_preserves_random_seed_and_stops_on_cancel() -> AppResult<()> {
    let mut expected_pool: Vec<Option<i64>> = (1..=30).map(Some).collect();
    expected_pool[5] = None;
    expected_pool[17] = None;
    let raw_pool = expected_pool.clone();
    deterministic_shuffle(&mut expected_pool, 99);
    let expected_first_four: Vec<u8> = expected_pool
        .into_iter()
        .flatten()
        .take(4)
        .map(|id| id as u8)
        .collect();
    let probed_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let probed_counter = Arc::clone(&probed_count);
    let random_budget = CandidatePaginationBudget {
        limit: 4,
        batch_size: 4,
        max_page_size: 8,
        max_scanned_candidates: 12,
        mode: CoverSelectionMode::Random,
        shuffle_seed: 99,
    };
    let random_posters = collect_posters_paginated(
        Vec::new(),
        random_budget,
        None,
        |_offset, _page_limit| {
            let raw_pool = raw_pool.clone();
            async move { Ok((raw_pool, false)) }
        },
        |batch, mut posters| {
            let probed_counter = Arc::clone(&probed_counter);
            async move {
                probed_counter.fetch_add(batch.len(), Ordering::AcqRel);
                for id in batch {
                    if posters.len() >= 4 {
                        break;
                    }
                    posters.push(SelectedPoster {
                        entity_id: id,
                        input: CoverPosterInput {
                            bytes: vec![id as u8],
                            is_backdrop: false,
                        },
                    });
                }
                Ok(Some(posters))
            }
        },
    )
    .await?
    .unwrap();
    assert_eq!(
        random_posters
            .iter()
            .map(|p| p.input.bytes[0])
            .collect::<Vec<_>>(),
        expected_first_four
    );
    assert!(probed_count.load(Ordering::Acquire) <= random_budget.max_scanned_candidates);

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let cancel_tx = Arc::new(cancel_tx);
    let fetch_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let fetch_calls_clone = Arc::clone(&fetch_calls);
    let paged_budget = CandidatePaginationBudget {
        mode: CoverSelectionMode::TopRated,
        ..random_budget
    };
    let cancelled = collect_posters_paginated(
        Vec::new(),
        paged_budget,
        Some(&cancel_rx),
        |offset, page_limit| {
            let fetch_calls_clone = Arc::clone(&fetch_calls_clone);
            async move {
                fetch_calls_clone.fetch_add(1, Ordering::AcqRel);
                let ids = (0..page_limit)
                    .map(|i| Some((offset + i + 1) as i64))
                    .collect();
                Ok((ids, true))
            }
        },
        |_batch, posters| {
            let cancel_tx = Arc::clone(&cancel_tx);
            async move {
                let _ = cancel_tx.send(true);
                Ok(Some(posters))
            }
        },
    )
    .await?;
    assert!(cancelled.is_none());
    assert_eq!(fetch_calls.load(Ordering::Acquire), 1);
    Ok(())
}

#[tokio::test]
async fn concurrent_candidate_prefetch_returns_results_in_original_order() {
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::{Notify, oneshot};

    let entity_ids = [1_i64, 2, 3, 4, 5, 6];
    let paths: HashMap<(i64, bool), String> = entity_ids
        .iter()
        .map(|&id| ((id, false), format!("p{id}")))
        .collect();
    let started = Arc::new(AtomicUsize::new(0));
    let completed_fast = Arc::new(AtomicUsize::new(0));
    let fast_done = Arc::new(Notify::new());
    let (first_started_tx, first_started_rx) = oneshot::channel::<()>();
    let (release_first_tx, release_first_rx) = oneshot::channel::<()>();
    let first_started_slot = Arc::new(Mutex::new(Some(first_started_tx)));
    let release_first_slot = Arc::new(Mutex::new(Some(release_first_rx)));

    let read_image = |path: String| {
        let started = Arc::clone(&started);
        let completed_fast = Arc::clone(&completed_fast);
        let fast_done = Arc::clone(&fast_done);
        let first_started_slot = Arc::clone(&first_started_slot);
        let release_first_slot = Arc::clone(&release_first_slot);
        async move {
            started.fetch_add(1, Ordering::AcqRel);
            if path == "p1" {
                if let Some(tx) = first_started_slot.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let rx = release_first_slot.lock().unwrap().take();
                if let Some(rx) = rx {
                    let _ = rx.await;
                }
            } else {
                completed_fast.fetch_add(1, Ordering::AcqRel);
                fast_done.notify_one();
            }
            Some(path.into_bytes())
        }
    };

    let mut posters = Vec::new();
    let options = PrefetchOptions {
        prefer_backdrop: false,
        limit: 4,
    };
    let (completed, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            prefetch_entity_posters_ordered(
                &entity_ids,
                &paths,
                options,
                &mut posters,
                None,
                &read_image,
            ),
            async {
                first_started_rx.await.unwrap();
                loop {
                    let notified = fast_done.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if completed_fast.load(Ordering::Acquire) >= 3 {
                        break;
                    }
                    notified.await;
                }
                assert_eq!(started.load(Ordering::Acquire), POSTER_PREFETCH_CONCURRENCY);
                release_first_tx.send(()).unwrap();
            }
        )
    })
    .await
    .unwrap();
    assert!(completed);
    let ordered: Vec<_> = posters
        .into_iter()
        .map(|p| (p.entity_id, p.input.bytes))
        .collect();
    assert_eq!(
        ordered,
        [
            (1, b"p1".to_vec()),
            (2, b"p2".to_vec()),
            (3, b"p3".to_vec()),
            (4, b"p4".to_vec())
        ]
    );
}

#[tokio::test]
async fn concurrent_candidate_prefetch_preserves_hero_backdrop_order() {
    use tokio::sync::oneshot;

    let hero_paths: HashMap<(i64, bool), String> = [
        ((1, true), "B1".to_string()),
        ((1, false), "P1".to_string()),
        ((2, true), "B2".to_string()),
        ((2, false), "P2".to_string()),
        ((3, false), "P3".to_string()),
    ]
    .into_iter()
    .collect();
    let (b1_started_tx, b1_started_rx) = oneshot::channel::<()>();
    let (b2_done_tx, b2_done_rx) = oneshot::channel::<()>();
    let (release_b1_tx, release_b1_rx) = oneshot::channel::<()>();
    let b1_started_slot = Arc::new(Mutex::new(Some(b1_started_tx)));
    let b2_done_slot = Arc::new(Mutex::new(Some(b2_done_tx)));
    let release_b1_slot = Arc::new(Mutex::new(Some(release_b1_rx)));
    let read_hero = |path: String| {
        let b1_started_slot = Arc::clone(&b1_started_slot);
        let b2_done_slot = Arc::clone(&b2_done_slot);
        let release_b1_slot = Arc::clone(&release_b1_slot);
        async move {
            if path == "B1" {
                if let Some(tx) = b1_started_slot.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let rx = release_b1_slot.lock().unwrap().take();
                if let Some(rx) = rx {
                    let _ = rx.await;
                }
            } else if path == "B2"
                && let Some(tx) = b2_done_slot.lock().unwrap().take()
            {
                let _ = tx.send(());
            }
            Some(path.into_bytes())
        }
    };
    let mut hero_posters = Vec::new();
    let hero_options = PrefetchOptions {
        prefer_backdrop: true,
        limit: 3,
    };
    let (hero_completed, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            prefetch_entity_posters_ordered(
                &[1, 2, 3],
                &hero_paths,
                hero_options,
                &mut hero_posters,
                None,
                &read_hero,
            ),
            async {
                b1_started_rx.await.unwrap();
                b2_done_rx.await.unwrap();
                release_b1_tx.send(()).unwrap();
            }
        )
    })
    .await
    .unwrap();
    assert!(hero_completed);
    let hero_summary: Vec<_> = hero_posters
        .into_iter()
        .map(|p| (p.entity_id, p.input.bytes, p.input.is_backdrop))
        .collect();
    assert_eq!(
        hero_summary,
        [
            (1, b"B1".to_vec(), true),
            (2, b"P2".to_vec(), false),
            (3, b"P3".to_vec(), false),
        ]
    );
}

#[tokio::test]
async fn concurrent_candidate_prefetch_stops_on_cancellation() {
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::oneshot;

    let entity_ids = [1_i64, 2, 3, 4, 5, 6];
    let paths: HashMap<(i64, bool), String> = entity_ids
        .iter()
        .map(|&id| ((id, false), format!("p{id}")))
        .collect();
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let (cancel_started_tx, cancel_started_rx) = oneshot::channel::<()>();
    let cancel_started_slot = Arc::new(Mutex::new(Some(cancel_started_tx)));
    let cancel_reads = Arc::new(AtomicUsize::new(0));
    let read_until_cancel = |path: String| {
        let cancel_started_slot = Arc::clone(&cancel_started_slot);
        let cancel_reads = Arc::clone(&cancel_reads);
        async move {
            cancel_reads.fetch_add(1, Ordering::AcqRel);
            if path == "p1" {
                if let Some(tx) = cancel_started_slot.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                std::future::pending::<Option<Vec<u8>>>().await
            } else {
                Some(path.into_bytes())
            }
        }
    };
    let mut cancelled_posters = Vec::new();
    let cancel_options = PrefetchOptions {
        prefer_backdrop: false,
        limit: 4,
    };
    let (cancel_completed, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            prefetch_entity_posters_ordered(
                &entity_ids,
                &paths,
                cancel_options,
                &mut cancelled_posters,
                Some(&cancel_rx),
                &read_until_cancel,
            ),
            async {
                cancel_started_rx.await.unwrap();
                cancel_tx.send(true).unwrap();
            }
        )
    })
    .await
    .unwrap();
    assert!(!cancel_completed);
    assert!(cancel_reads.load(Ordering::Acquire) <= POSTER_PREFETCH_CONCURRENCY);
}

#[tokio::test]
async fn early_cancellation_during_lock_and_semaphore_wait_preserves_permits() {
    use tokio::sync::oneshot;

    // 1. Cancelling while waiting on the per-target cover lock leaves the lock intact.
    let key = "library:999001";
    let holder = target_cover_lock(key).lock_owned().await;
    let (lock_cancel_tx, lock_cancel_rx) = watch::channel(false);
    let mut lock_waiter = Box::pin(acquire_target_cover_lock(key, Some(&lock_cancel_rx)));
    assert!(futures_util::poll!(lock_waiter.as_mut()).is_pending());
    lock_cancel_tx.send(true).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), lock_waiter)
            .await
            .unwrap()
            .is_none()
    );
    assert!(target_cover_lock(key).try_lock().is_err());
    drop(holder);
    assert!(target_cover_lock(key).try_lock().is_ok());

    // 2. Cancelling while waiting on the render semaphore leaves permits intact.
    let sem = Arc::new(Semaphore::new(1));
    let held_permit = Arc::clone(&sem).acquire_owned().await.unwrap();
    let (sem_cancel_tx, sem_cancel_rx) = watch::channel(false);
    let mut sem_waiter = Box::pin(acquire_cover_render_permit(&sem, Some(&sem_cancel_rx)));
    assert!(futures_util::poll!(sem_waiter.as_mut()).is_pending());
    sem_cancel_tx.send(true).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), sem_waiter)
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    assert_eq!(sem.available_permits(), 0);
    drop(held_permit);
    assert_eq!(sem.available_permits(), 1);

    // 3. Once submitted, spawn_blocking holds its OwnedSemaphorePermit until completion.
    let permit = acquire_cover_render_permit(&sem, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sem.available_permits(), 0);
    let (started_tx, started_rx) = oneshot::channel::<()>();
    let (finish_tx, finish_rx) = oneshot::channel::<()>();
    let handle = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _ = started_tx.send(());
        let _ = finish_rx.blocking_recv();
    });
    started_rx.await.unwrap();
    drop(handle);
    assert_eq!(sem.available_permits(), 0);
    finish_tx.send(()).unwrap();
    let reacquired = tokio::time::timeout(Duration::from_secs(5), Arc::clone(&sem).acquire_owned())
        .await
        .unwrap()
        .unwrap();
    drop(reacquired);
    assert_eq!(sem.available_permits(), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn read_bounded_local_image_rejects_non_regular_files_after_fd_open_on_unix() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let dir = tempfile::tempdir().unwrap();

    // Regular file and symlink to regular file succeed.
    let regular = dir.path().join("poster.jpg");
    tokio::fs::write(&regular, b"poster-data").await.unwrap();
    assert_eq!(
        read_bounded_local_image(regular.to_str().unwrap()).await,
        Some(b"poster-data".to_vec())
    );
    let valid_link = dir.path().join("poster-link.jpg");
    std::os::unix::fs::symlink(&regular, &valid_link).unwrap();
    assert_eq!(
        read_bounded_local_image(valid_link.to_str().unwrap()).await,
        Some(b"poster-data".to_vec())
    );

    // Empty regular file and remote URLs are rejected.
    let empty = dir.path().join("empty.jpg");
    tokio::fs::write(&empty, b"").await.unwrap();
    assert!(
        read_bounded_local_image(empty.to_str().unwrap())
            .await
            .is_none()
    );
    assert!(
        read_bounded_local_image("http://example.com/a.jpg")
            .await
            .is_none()
    );
    assert!(
        read_bounded_local_image("https://example.com/a.jpg")
            .await
            .is_none()
    );
    assert!(read_bounded_local_image("   ").await.is_none());

    // Named pipe (FIFO) with no writer must never hang (O_NONBLOCK) and must be rejected via fstat.
    let fifo = dir.path().join("hang.fifo");
    let c_fifo = CString::new(fifo.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
    let fifo_link = dir.path().join("link-to-fifo.jpg");
    std::os::unix::fs::symlink(&fifo, &fifo_link).unwrap();

    // Unix domain socket, directory, and /dev/null must all be rejected cleanly.
    let socket = dir.path().join("poster.sock");
    let _listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();

    for non_regular in [
        fifo.as_path(),
        fifo_link.as_path(),
        dir.path(),
        socket.as_path(),
        Path::new("/dev/null"),
    ] {
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            read_bounded_local_image(non_regular.to_str().unwrap()),
        )
        .await
        .expect("O_NONBLOCK + fstat must never hang on non-regular files");
        assert!(
            result.is_none(),
            "expected non-regular file {} to be rejected",
            non_regular.display()
        );
    }
}

#[test]
fn prepare_effective_render_config_resolves_without_mutating_or_dropping_siblings() {
    let mut cfg = CoverGeneratorConfig {
        default_output_format: CoverImageFormat::Jpeg,
        excluded_target_keys: vec!["library:5".into()],
        ..CoverGeneratorConfig::default()
    };
    cfg.targets.insert(
        "library:5".into(),
        CoverTargetConfig {
            template: Some(CoverTemplate::LayeredFan),
            pinned_item_ids: vec![11, 12],
            excluded: true,
            ..CoverTargetConfig::default()
        },
    );

    let no_override =
        prepare_effective_render_config(&cfg, CoverTargetKind::Library, 5, "华语电影", None);
    assert!(no_override.saved_overrides.is_none());
    assert_eq!(no_override.resolved.template, CoverTemplate::LayeredFan);
    assert_eq!(no_override.resolved.subtitle, "CHINESE MOVIES");
    assert_eq!(no_override.resolved.pinned_item_ids, vec![11, 12]);
    assert!(no_override.resolved.excluded);

    let title_only = CoverOverrideParams {
        target_key: "library:5".into(),
        template: None,
        aspect_ratio: None,
        title: Some("自定义标题".into()),
        subtitle: None,
        font: None,
        english_font: None,
        font_scale: None,
        selection_mode: None,
        color_mode: None,
        bg_color: None,
        output_format: Some(CoverImageFormat::Webp),
        pinned_item_ids: None,
        excluded_item_ids: Some(vec![12, 99]),
        random_seed: None,
    };
    let with_override = prepare_effective_render_config(
        &cfg,
        CoverTargetKind::Library,
        5,
        "华语电影",
        Some(&title_only),
    );
    assert_eq!(with_override.resolved.title, "自定义标题");
    // Title-only override freezes the original default subtitle instead of MEDIA LIBRARY.
    assert_eq!(with_override.resolved.subtitle, "CHINESE MOVIES");
    assert_eq!(with_override.resolved.output_format, CoverImageFormat::Webp);
    // Pinned ID 12 wins over excluded ID 12 after normalization.
    assert_eq!(with_override.resolved.pinned_item_ids, vec![11, 12]);
    assert_eq!(with_override.resolved.excluded_item_ids, vec![99]);
    assert!(with_override.resolved.excluded);
    assert_eq!(
        with_override
            .saved_overrides
            .as_ref()
            .and_then(|ov| ov.subtitle.as_deref()),
        Some("CHINESE MOVIES")
    );
}
