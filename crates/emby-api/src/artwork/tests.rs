use super::*;
use crate::state::{CachedRenderedImage, SharedRenderError};
use emby_app::artwork::assets::StoredImage as ImageRow;
use image::GenericImageView;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tokio::time::timeout;

#[test]
fn only_backdrops_expose_an_image_index_in_image_info() {
    assert!(image_info_includes_index("Backdrop"));
    assert!(image_info_includes_index("backdrop"));
    assert!(!image_info_includes_index("Primary"));
    assert!(!image_info_includes_index("Logo"));
}

#[test]
fn missing_item_primary_matches_reference_emby_status() {
    let response = missing_image_response("0", "Primary", true);
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[test]
fn missing_item_backdrop_matches_reference_emby_status() {
    let response = missing_image_response("0", "Backdrop", true);
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[test]
fn missing_library_primary_is_not_treated_as_an_item_error() {
    let response = missing_image_response("0", "Primary", true);
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[test]
fn missing_season_primary_matches_reference_emby_not_found() {
    let response =
        missing_owned_image_response_for_type("Item", Some("Season"), "393913", "Primary", true);
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[test]
fn missing_episode_primary_keeps_reference_emby_null_response() {
    let response =
        missing_owned_image_response_for_type("Item", Some("Episode"), "347977", "Primary", true);
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[test]
fn missing_collection_primary_keeps_reference_emby_null_response() {
    let response = missing_owned_image_response_for_type("Collection", None, "0", "Primary", true);
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

fn test_jpeg(width: u32, height: u32) -> Vec<u8> {
    // Mix smooth gradients, sharp edges and fine grain for the resize workload.
    let mut seed = 12345_u32;
    let image = image::RgbImage::from_fn(width, height, |x, y| {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let grain = (seed >> 27) as u8;
        let light = (x * 180 / width) as u8;
        let shade = (y * 180 / height) as u8;
        let accent = if (x + y / 2) % width < width / 4 {
            80
        } else {
            0
        };
        image::Rgb([light + grain, shade + grain, 64 + accent + grain])
    });
    let mut output = Vec::new();
    image::codecs::jpeg::JpegEncoder::new_with_quality(&mut output, 90)
        .encode_image(&image::DynamicImage::ImageRgb8(image))
        .unwrap();
    output
}

fn render_test_state(path: &FsPath) -> ArtworkRoutes {
    let app = crate::test_state(path);
    ArtworkRoutes::new(app.artwork(app.remote_images()), app.browse())
        .with_rendered_image_memory_cache_budget(64 * 1024 * 1024)
}

fn jpeg_plan(width: u32, height: u32, max_width: u32) -> RenderPlan {
    let query = ImageQuery {
        max_width: Some(max_width),
        ..Default::default()
    };
    plan_render(Some((width, height)), "image/jpeg", &query).unwrap()
}

async fn published_bytes(path: &FsPath) -> Vec<u8> {
    timeout(Duration::from_secs(5), async {
        loop {
            match tokio::fs::read(path).await {
                Ok(data) => return data,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    tokio::task::yield_now().await;
                }
                Err(error) => panic!("Cannot read rendered image: {error}"),
            }
        }
    })
    .await
    .unwrap()
}

async fn cached_jpeg(state: &ArtworkRoutes, key: &str) -> CachedRenderedImage {
    let hit = render_or_fetch_cached_variant(
        state,
        AccessPrincipal::UnboundAdminApiKey,
        key.to_owned(),
        "image/jpeg",
        true,
        None,
        || panic!("cache hit must not start a second render"),
    )
    .await
    .unwrap();
    let CachedVariantHit::Bytes(image) = hit else {
        panic!("GET must return bytes");
    };
    image
}

#[tokio::test]
async fn render_leader_rechecks_memory_before_waiting_for_a_permit() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    state.set_image_render_concurrency(1);
    let _permit = state
        .images
        .remote
        .acquire_image_render_permit()
        .await
        .unwrap();
    let key = canonical_v2_cache_key("published", jpeg_plan(16, 16, 8)).unwrap();
    let request = cached_jpeg(&state, &key);
    tokio::pin!(request);
    // The initial RAM lookup missed. On this single-threaded runtime the
    // spawned leader cannot run until we yield back to the executor.
    assert!(futures_util::poll!(request.as_mut()).is_pending());
    let cached = CachedRenderedImage {
        bytes: test_jpeg(8, 8).into(),
        mime: "image/jpeg",
    };
    assert!(state.insert_cached_rendered_image(key.clone(), cached.clone()));
    let hit = timeout(Duration::from_secs(5), request).await.unwrap();
    assert_eq!(hit.bytes.as_ptr(), cached.bytes.as_ptr());
}

#[cfg(unix)]
#[tokio::test]
async fn rendered_cache_lookup_errors_preserve_the_failure_for_head_and_get() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let key = canonical_v2_cache_key("blocked", jpeg_plan(16, 16, 8)).unwrap();
    tokio::fs::write(root.path().join("images"), b"not a directory")
        .await
        .unwrap();
    for include_body in [false, true] {
        let result = render_or_fetch_cached_variant(
            &state,
            AccessPrincipal::UnboundAdminApiKey,
            key.clone(),
            "image/jpeg",
            include_body,
            None,
            || panic!("a storage failure must not start a render"),
        )
        .await;
        assert!(matches!(
            result,
            Err(SharedRenderError::Unavailable {
                kind: std::io::ErrorKind::NotADirectory,
                ..
            })
        ));
        assert!(state.get_cached_rendered_image(&key).is_none());
    }
}

#[tokio::test]
async fn cancelled_request_keeps_permit_until_blocking_render_finishes() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    state.set_image_render_concurrency(1);
    let plan = jpeg_plan(16, 16, 8);
    let key = canonical_v2_cache_key("permit", plan).unwrap();
    let path = rendered_image_cache_path(&state, &key);
    let (started, entered) = oneshot::channel();
    let (resume, paused) = oneshot::channel();
    let (finished, mut completion) = oneshot::channel();
    let request_state = state.clone();
    let request = tokio::spawn(async move {
        render_or_fetch_cached_variant(
            &request_state,
            AccessPrincipal::UnboundAdminApiKey,
            key,
            "image/jpeg",
            true,
            None,
            move || {
                started.send(()).unwrap();
                paused.blocking_recv().unwrap();
                let result = render_bytes_with_plan(test_jpeg(16, 16), "image/jpeg", plan);
                finished.send(result.is_ok()).unwrap();
                result
            },
        )
        .await
    });
    entered.await.unwrap();
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());

    // Poll the competing request while the blocking worker is still paused.
    let next = state.images.remote.acquire_image_render_permit();
    tokio::pin!(next);
    assert!(futures_util::poll!(next.as_mut()).is_pending());
    resume.send(()).unwrap();
    let _next_permit = timeout(Duration::from_secs(5), next)
        .await
        .unwrap()
        .unwrap();
    assert!(completion.try_recv().unwrap());
    assert!(!published_bytes(&path).await.is_empty());
}

#[tokio::test]
async fn cancelled_render_publishes_to_memory_lru_and_disk_for_returning_scroll() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let source = root.path().join("poster.jpg");
    tokio::fs::write(&source, test_jpeg(200, 300))
        .await
        .unwrap();
    let plan = jpeg_plan(200, 300, 100);
    let key = canonical_v2_cache_key("poster", plan).unwrap();
    assert!(key.starts_with("v2_") && key.ends_with(".jpg"));
    let path = root.path().join("images").join("rendered").join(&key);
    let (started, entered) = oneshot::channel();
    let (resume, paused) = oneshot::channel();
    let request_state = state.clone();
    let request_key = key.clone();
    let poster = source.clone();
    let roots = [root.path().to_owned()];
    let request = tokio::spawn(async move {
        render_or_fetch_cached_variant(
            &request_state,
            AccessPrincipal::UnboundAdminApiKey,
            request_key,
            "image/jpeg",
            true,
            Some(poster.clone()),
            move || {
                started.send(()).unwrap();
                paused.blocking_recv().unwrap();
                let bytes = read_image_source_for_render_blocking(&poster, &roots)?;
                render_bytes_with_plan(bytes, "image/jpeg", plan)
            },
        )
        .await
    });
    entered.await.unwrap();
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    resume.send(()).unwrap();

    let disk = published_bytes(&path).await;
    let cached = state.get_cached_rendered_image(&key).unwrap();
    assert_eq!(cached.bytes, disk);
    assert_eq!(
        image::load_from_memory(&disk).unwrap().dimensions(),
        (100, 150)
    );
    tokio::fs::remove_file(source).await.unwrap();
    tokio::fs::remove_file(path).await.unwrap();
    let returning = cached_jpeg(&state, &key).await;
    assert_eq!(returning, cached);
    assert_eq!(returning.bytes.as_ptr(), cached.bytes.as_ptr());
}

#[tokio::test]
async fn oversized_variant_stays_shared_during_disk_write_and_skips_memory_lru() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let key = canonical_v2_cache_key("backdrop", jpeg_plan(7680, 4320, 3840)).unwrap();
    let path = rendered_image_cache_path(&state, &key);
    // Occupy all eight write slots so the second GET must join the published job.
    let mut permits = Vec::new();
    for _ in 0..8 {
        permits.push(
            state
                .acquire_rendered_image_disk_write_permit()
                .await
                .unwrap(),
        );
    }
    let first = timeout(
        Duration::from_secs(5),
        render_or_fetch_cached_variant(
            &state,
            AccessPrincipal::UnboundAdminApiKey,
            key.clone(),
            "image/jpeg",
            true,
            None,
            || {
                let mut image = test_jpeg(32, 32);
                image.resize(600 * 1024, 42);
                Ok((image, "image/jpeg"))
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let CachedVariantHit::Bytes(first) = first else {
        panic!("GET must return bytes");
    };
    assert!(state.get_cached_rendered_image(&key).is_none());
    assert!(!tokio::fs::try_exists(&path).await.unwrap());
    let second = cached_jpeg(&state, &key).await;
    assert_eq!(second.bytes.as_ptr(), first.bytes.as_ptr());
    drop(permits);
    let disk = published_bytes(&path).await;
    assert_eq!(first.bytes, disk);

    // A fresh state shares only the disk cache with the original owner.
    let fresh = render_test_state(root.path());
    let head = render_or_fetch_cached_variant(
        &fresh,
        AccessPrincipal::UnboundAdminApiKey,
        key.clone(),
        "image/jpeg",
        false,
        None,
        || panic!("HEAD must use metadata"),
    )
    .await
    .unwrap();
    assert!(matches!(
        head,
        CachedVariantHit::HeadOnly {
            content_length,
            mime: "image/jpeg"
        } if content_length == first.bytes.len() as u64
    ));
    assert_eq!(cached_jpeg(&fresh, &key).await, first);
    assert!(fresh.get_cached_rendered_image(&key).is_none());
}

#[tokio::test]
async fn saturated_disk_queue_publishes_the_render_and_releases_the_job() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let key = canonical_v2_cache_key("saturated", jpeg_plan(16, 16, 8)).unwrap();
    let path = rendered_image_cache_path(&state, &key);
    let _permits: Vec<_> = (0..16)
        .map(|_| {
            state
                .try_acquire_rendered_image_disk_write_queue_permit()
                .unwrap()
        })
        .collect();
    assert!(
        state
            .try_acquire_rendered_image_disk_write_queue_permit()
            .is_none()
    );

    let hit = timeout(
        Duration::from_secs(5),
        render_or_fetch_cached_variant(
            &state,
            AccessPrincipal::UnboundAdminApiKey,
            key.clone(),
            "image/jpeg",
            true,
            None,
            || Ok((test_jpeg(8, 8), "image/jpeg")),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let CachedVariantHit::Bytes(rendered) = hit else {
        panic!("GET must return the rendered bytes");
    };
    assert_eq!(state.get_cached_rendered_image(&key), Some(rendered));
    assert_eq!(state.inflight_render_queued_waiters(&key), None);
    assert!(!tokio::fs::try_exists(path).await.unwrap());
}

#[test]
fn remote_person_download_key_coalesces_by_source_identity_not_variant() {
    let remote = RemotePortrait {
        identity_key: Some("actor".into()),
        image_path: None,
        image_url: "https://example.com/actor.jpg".into(),
        primary_image_tag: None,
    };
    let keys = |portrait: &RemotePortrait, query: &str| {
        let q = serde_urlencoded::from_str(query).unwrap();
        let plan = plan_render(Some((1000, 1500)), "image/jpeg", &q).unwrap();
        (
            remote_person_download_key(portrait),
            canonical_v2_cache_key("actor", plan).unwrap(),
        )
    };
    let (source, small) = keys(&remote, "maxWidth=360");
    let mut other = RemotePortrait {
        image_path: Some("missing.jpg".into()),
        primary_image_tag: Some("stale".into()),
        ..remote
    };
    let (same_source, large) = keys(&other, "maxWidth=480");
    assert_ne!(small, large);
    assert_eq!(source, same_source);
    other.identity_key = Some("other".into());
    assert_ne!(remote_person_download_key(&other), source);
    other.identity_key = Some("actor".into());
    other.image_url.push_str("?revision=2");
    assert_ne!(remote_person_download_key(&other), source);
}

#[tokio::test]
async fn poster_wall_100_poster_simd_cold_and_warm_memory_lru_benchmark() {
    use std::hint::black_box;

    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    // `fast_image_resize::Resizer::resize` is generic over `IntoImageView`, so
    // it monomorphizes at the caller crate's `opt-level` (`opt-level = 0` in
    // debug tests vs `opt-level = 3` in release builds), whereas
    // `image::DynamicImage::resize` is non-generic and compiled inside `image`
    // at `opt-level = 3`. Keep debug CI runs fast while verifying full 100x
    // 1000x1500 SIMD vs scalar throughput under `--release`.
    let (src_w, src_h, target_w, cold_iterations) = if cfg!(debug_assertions) {
        (320_u32, 480_u32, 120_u32, 4_u8)
    } else {
        (1000_u32, 1500_u32, 360_u32, 100_u8)
    };
    let mut source = image::load_from_memory(&test_jpeg(src_w, src_h)).unwrap();
    assert_eq!(source.color(), image::ColorType::Rgb8);
    let plan = jpeg_plan(src_w, src_h, target_w);
    let RenderPlan::Resize {
        geometry,
        format,
        jpeg_quality,
    } = plan
    else {
        panic!("poster must need resizing");
    };
    let ResizeGeometry::Fit {
        width: dst_w,
        height: dst_h,
    } = geometry
    else {
        panic!("maxWidth poster plan must use Fit geometry");
    };
    let mut scalar = Duration::ZERO;
    let mut simd = Duration::ZERO;
    let mut posters = Vec::with_capacity(100);
    // Time the two Lanczos3 kernels on identical decoded RGB pixels. Keep
    // cloning, JPEG coding, and cache population outside both timed sections.
    for i in 0..cold_iterations {
        // Give each poster a distinct stripe so a wrong cache hit is detectable.
        let stripe = image::Rgb([i * 2, 32, 220]);
        for pixel in source.as_mut_rgb8().unwrap().pixels_mut().take(16_000) {
            *pixel = stripe;
        }
        let input = source.clone();
        let start = Instant::now();
        let baseline = black_box(input.resize(dst_w, dst_h, image::imageops::FilterType::Lanczos3));
        scalar += start.elapsed();
        let start = Instant::now();
        let resized = black_box(resize_dynamic_image(input, geometry).unwrap());
        simd += start.elapsed();
        assert_eq!(resized.dimensions(), (dst_w, dst_h));
        assert_eq!(baseline.dimensions(), resized.dimensions());

        let key = canonical_v2_cache_key(&format!("poster-{i}"), plan).unwrap();
        let (bytes, mime) = encode_dynamic_image(&resized, format, jpeg_quality).unwrap();
        let cached = CachedRenderedImage {
            bytes: bytes.into(),
            mime,
        };
        assert!(state.insert_cached_rendered_image(key.clone(), cached.clone()));
        posters.push((key, cached));
    }
    for i in cold_iterations..100 {
        let key = canonical_v2_cache_key(&format!("poster-{i}"), plan).unwrap();
        let template = posters[usize::from(i % cold_iterations)].1.clone();
        assert!(state.insert_cached_rendered_image(key.clone(), template.clone()));
        posters.push((key, template));
    }

    let start = Instant::now();
    for (key, expected) in &posters {
        let hit = cached_jpeg(&state, key).await;
        assert_eq!(hit.bytes.as_ptr(), expected.bytes.as_ptr());
        assert_eq!(&hit, expected);
    }
    let warm = start.elapsed();
    eprintln!(
        "{cold_iterations} RGB JPEG posters {src_w}x{src_h} -> {dst_w}x{dst_h}: \
         scalar {scalar:?}, SIMD {simd:?}, 100 warm LRU {warm:?} ({:?}/hit)",
        warm / 100
    );
    #[cfg(not(debug_assertions))]
    assert!(simd < scalar, "SIMD {simd:?}, scalar {scalar:?}");
    assert!(warm / 100 < Duration::from_millis(1));
}

fn stored_poster(path: &FsPath) -> ImageRow {
    ImageRow {
        id: 1,
        item_id: 2,
        owner_type: Some("Entity".into()),
        image_type: "Primary".into(),
        image_index: 0,
        path: path.to_string_lossy().into_owned(),
        tag: "poster".into(),
        width: None,
        height: None,
        size: None,
        format: Some("jpg".into()),
    }
}

#[tokio::test]
async fn missing_render_leader_allows_another_owner_to_retry_its_valid_source() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let bytes = test_jpeg(32, 48);
    let valid_path = root.path().join("valid.jpg");
    tokio::fs::write(&valid_path, &bytes).await.unwrap();
    let missing = ImageRow {
        tag: hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&bytes)),
        width: Some(32),
        height: Some(48),
        ..stored_poster(&root.path().join("missing.jpg"))
    };
    let valid = ImageRow {
        id: 3,
        item_id: 4,
        path: valid_path.to_string_lossy().into_owned(),
        ..missing.clone()
    };
    let q = ImageQuery {
        max_width: Some(16),
        ..Default::default()
    };
    let headers = HeaderMap::new();
    let key = canonical_v2_cache_key(&missing.tag, jpeg_plan(32, 48, 16)).unwrap();

    // Hold the only render slot until the missing owner leads and both
    // requests are waiting on that exact job.
    state.set_image_render_concurrency(1);
    let permit = state
        .images
        .remote
        .acquire_image_render_permit()
        .await
        .unwrap();
    let wait_for = async |count| {
        while state.inflight_render_queued_waiters(&key) != Some(count) {
            tokio::task::yield_now().await;
        }
    };
    let (leader, follower, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            serve_stored_image_row(
                &state,
                AccessPrincipal::UnboundAdminApiKey,
                &missing,
                &q,
                &headers,
                true
            ),
            async {
                wait_for(1).await;
                serve_stored_image_row(
                    &state,
                    AccessPrincipal::UnboundAdminApiKey,
                    &valid,
                    &q,
                    &headers,
                    true,
                )
                .await
            },
            async {
                wait_for(2).await;
                drop(permit);
            }
        )
    })
    .await
    .unwrap();
    assert!(matches!(leader, StoredImageOutcome::Missing));
    let StoredImageOutcome::Served(response) = follower else {
        panic!("the follower's row must be retained");
    };
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(
        image::load_from_memory(&bytes).unwrap().dimensions(),
        (16, 24)
    );
    let disk_path = rendered_image_cache_path(&state, &key);
    assert_eq!(bytes, published_bytes(&disk_path).await);
}

#[cfg(unix)]
#[tokio::test]
async fn non_regular_sources_are_missing_even_with_a_stored_size() -> std::io::Result<()> {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let socket = root.path().join("image.sock");
    let _listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    for path in [root.path(), socket.as_path(), FsPath::new("/dev/null")] {
        let row = ImageRow {
            size: Some(100),
            ..stored_poster(path)
        };
        let outcome = serve_stored_image_row(
            &state,
            AccessPrincipal::UnboundAdminApiKey,
            &row,
            &ImageQuery::default(),
            &HeaderMap::new(),
            true,
        )
        .await;
        assert!(matches!(outcome, StoredImageOutcome::Missing));
        let path = path.to_owned();
        let roots = [root.path().to_owned()];
        let error = tokio::task::spawn_blocking(move || {
            read_image_source_for_render_blocking(&path, &roots)
        })
        .await
        .map_err(std::io::Error::other)?;
        assert!(error.is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound));
    }
    Ok(())
}

#[tokio::test]
async fn stored_image_uses_disk_then_memory_and_original_304_without_source() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let mut row = stored_poster(&root.path().join("absent.jpg"));
    row.width = Some(200);
    row.height = Some(300);
    let q = ImageQuery {
        max_width: Some(100),
        tag: Some(row.tag.clone()),
        ..Default::default()
    };
    let plan = jpeg_plan(200, 300, 100);
    let key = canonical_v2_cache_key(&row.tag, plan).unwrap();
    let path = rendered_image_cache_path(&state, &key);
    tokio::fs::create_dir_all(path.parent().unwrap())
        .await
        .unwrap();
    let encoded = test_jpeg(100, 150);
    tokio::fs::write(&path, &encoded).await.unwrap();
    let mut headers = HeaderMap::new();
    let principal = AccessPrincipal::UnboundAdminApiKey;

    for include_body in [false, true] {
        let outcome =
            serve_stored_image_row(&state, principal, &row, &q, &headers, include_body).await;
        let StoredImageOutcome::Served(response) = outcome else {
            panic!("cached variant must be served without probing the original");
        };
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH].to_str().unwrap(),
            encoded.len().to_string()
        );
        assert_eq!(
            response.headers()[header::ETAG].to_str().unwrap(),
            quoted_etag(&effective_etag_tag(&row.tag, plan))
        );
        let bytes = axum::body::to_bytes(response.into_body(), encoded.len())
            .await
            .unwrap();
        if include_body {
            assert_eq!(bytes, encoded);
            assert_eq!(state.get_cached_rendered_image(&key).unwrap().bytes, bytes);
        } else {
            assert!(bytes.is_empty());
            assert!(state.get_cached_rendered_image(&key).is_none());
        }
    }
    tokio::fs::remove_file(path).await.unwrap();
    assert_eq!(cached_jpeg(&state, &key).await.bytes, encoded);

    headers.insert(header::IF_NONE_MATCH, r#"W/"poster""#.parse().unwrap());
    let original = ImageQuery::default();
    let outcome = serve_stored_image_row(&state, principal, &row, &original, &headers, true).await;
    let StoredImageOutcome::Served(response) = outcome else {
        panic!("a matching validator should skip opening the original");
    };
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        IMAGE_CACHE_CONTROL_REVALIDATE
    );
}

#[tokio::test]
async fn truncated_webp_header_returns_render_failure_and_retains_the_row() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let path = root.path().join("truncated.webp");
    tokio::fs::write(&path, b"RIFF\x20\x00\x00\x00WEBPVP8 ")
        .await
        .unwrap();
    let row = ImageRow {
        format: Some("webp".into()),
        ..stored_poster(&path)
    };
    let q = ImageQuery {
        max_width: Some(100),
        ..Default::default()
    };
    let outcome = serve_stored_image_row(
        &state,
        AccessPrincipal::UnboundAdminApiKey,
        &row,
        &q,
        &HeaderMap::new(),
        true,
    )
    .await;
    let StoredImageOutcome::Served(response) = outcome else {
        panic!("a truncated header must not trigger cleanup");
    };
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = axum::body::to_bytes(response.into_body(), 1024)
        .await
        .unwrap();
    assert_eq!(body, "Failed to render image");
    assert!(state.cached_image_dimensions(&row.tag).is_none());
}

#[tokio::test]
async fn legacy_header_errors_preserve_corrupt_and_unavailable_references() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let file = root.path().join("broken.jpg");
    tokio::fs::write(&file, b"invalid image").await.unwrap();
    let q = ImageQuery {
        max_width: Some(100),
        ..Default::default()
    };
    let headers = HeaderMap::new();
    for path in [root.path().to_owned(), root.path().join("absent.jpg")] {
        let row = stored_poster(&path);
        let outcome = serve_stored_image_row(
            &state,
            AccessPrincipal::UnboundAdminApiKey,
            &row,
            &q,
            &headers,
            true,
        )
        .await;
        assert!(matches!(outcome, StoredImageOutcome::Missing));
    }
    // An invalid path component produces ENOTDIR, a storage error distinct
    // from a missing file. Neither it nor a bad header authorizes cleanup.
    for (path, expected) in [
        (file.join("poster.jpg"), StatusCode::SERVICE_UNAVAILABLE),
        (file, StatusCode::INTERNAL_SERVER_ERROR),
    ] {
        let row = stored_poster(&path);
        let outcome = serve_stored_image_row(
            &state,
            AccessPrincipal::UnboundAdminApiKey,
            &row,
            &q,
            &headers,
            true,
        )
        .await;
        let StoredImageOutcome::Served(response) = outcome else {
            panic!("an unreadable image must retain its row");
        };
        assert_eq!(response.status(), expected);
        assert!(state.cached_image_dimensions(&row.tag).is_none());
    }
}

#[tokio::test]
async fn failed_renders_are_classified_and_never_cached() {
    use std::io::ErrorKind;

    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let key = canonical_v2_cache_key("fault", jpeg_plan(200, 300, 100)).unwrap();
    let source = root.path().join("fault.jpg");
    for kind in [
        ErrorKind::NotFound,
        ErrorKind::InvalidData,
        ErrorKind::UnexpectedEof,
        ErrorKind::Other,
        ErrorKind::PermissionDenied,
    ] {
        let error = render_or_fetch_cached_variant(
            &state,
            AccessPrincipal::UnboundAdminApiKey,
            key.clone(),
            "image/jpeg",
            true,
            Some(source.clone()),
            move || Err(image::ImageError::IoError(kind.into())),
        )
        .await
        .unwrap_err();
        match kind {
            ErrorKind::NotFound => assert!(matches!(
                error,
                SharedRenderError::NotFound { source_path: Some(path) } if path == source
            )),
            ErrorKind::PermissionDenied => {
                assert!(matches!(
                    error,
                    SharedRenderError::Unavailable {
                        kind: ErrorKind::PermissionDenied,
                        ..
                    }
                ));
            }
            _ => assert!(matches!(error, SharedRenderError::InvalidData(_))),
        }
        assert!(state.get_cached_rendered_image(&key).is_none());
        assert!(
            !tokio::fs::try_exists(rendered_image_cache_path(&state, &key))
                .await
                .unwrap()
        );
    }
}

#[test]
fn cancelled_validation_keeps_permit_until_blocking_decode_finishes() {
    use emby_app::image_store::ImageStoreContext;

    let root = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let state = render_test_state(root.path());
        state.set_image_render_concurrency(1);
        let body = test_jpeg(16, 16);
        // Hold the sole blocking thread so the real validation task cannot
        // finish before its caller is cancelled, regardless of image size.
        let (started, entered) = oneshot::channel();
        let (resume, paused) = oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            paused.blocking_recv().unwrap();
        });
        entered.await.unwrap();
        let mut validation = Box::pin(state.assets.validate_image(body.into()));
        assert!(futures_util::poll!(validation.as_mut()).is_pending());
        drop(validation);

        let next = state.images.remote.acquire_image_render_permit();
        tokio::pin!(next);
        assert!(futures_util::poll!(next.as_mut()).is_pending());
        resume.send(()).unwrap();
        worker.await.unwrap();
        let _permit = tokio::time::timeout(Duration::from_secs(5), next)
            .await
            .unwrap()
            .unwrap();
    });
}

#[test]
fn max_width_preserves_image_aspect_ratio() {
    let query = ImageQuery {
        max_width: Some(100),
        ..Default::default()
    };
    let plan = plan_render(Some((640, 360)), "image/jpeg", &query).unwrap();
    let (rendered, mime) = render_bytes_with_plan(test_jpeg(640, 360), "image/jpeg", plan).unwrap();
    let decoded = image::load_from_memory(&rendered).unwrap();
    assert_eq!(mime, "image/jpeg");
    assert_eq!(decoded.dimensions(), (100, 56));
}

#[test]
fn width_and_height_fill_the_requested_output_box() {
    let query = ImageQuery {
        width: Some(100),
        height: Some(50),
        ..Default::default()
    };
    let plan = plan_render(Some((640, 360)), "image/jpeg", &query).unwrap();
    let (rendered, _) = render_bytes_with_plan(test_jpeg(640, 360), "image/jpeg", plan).unwrap();
    assert_eq!(
        image::load_from_memory(&rendered).unwrap().dimensions(),
        (100, 50)
    );
}

#[test]
fn requested_format_controls_image_mime_and_encoding() {
    let query = ImageQuery {
        max_width: Some(100),
        format: Some("png".into()),
        ..Default::default()
    };
    let plan = plan_render(Some((640, 360)), "image/jpeg", &query).unwrap();
    let (rendered, mime) = render_bytes_with_plan(test_jpeg(640, 360), "image/jpeg", plan).unwrap();
    let decoded = image::load_from_memory(&rendered).unwrap();
    assert_eq!(mime, "image/png");
    assert_eq!(decoded.dimensions(), (100, 56));
}

#[test]
fn zero_dimensions_and_unknown_format_leave_the_original_image_untouched() {
    let source = test_jpeg(640, 360);
    let query = ImageQuery {
        max_width: Some(0),
        width: Some(0),
        quality: Some(0),
        format: Some("not-a-format".into()),
        ..Default::default()
    };
    let plan = plan_render(Some((640, 360)), "image/jpeg", &query).unwrap();
    assert_eq!(plan, RenderPlan::Original);
    let (rendered, mime) = render_bytes_with_plan(source.clone(), "image/jpeg", plan).unwrap();
    assert_eq!(rendered, source);
    assert_eq!(mime, "image/jpeg");
}

#[test]
fn if_none_match_uses_emby_style_quoted_etag_and_returns_not_modified() {
    let mut headers = HeaderMap::new();
    headers.insert(header::IF_NONE_MATCH, "\"image-tag\"".parse().unwrap());
    let response = not_modified_image_response_with_cache_control(
        &headers,
        "image-tag",
        IMAGE_CACHE_CONTROL_IMMUTABLE,
    )
    .unwrap();
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        IMAGE_CACHE_CONTROL_IMMUTABLE
    );
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(
        response.headers().get(header::ETAG).unwrap(),
        "\"image-tag\""
    );
}

#[test]
fn image_query_accepts_emby_case_insensitive_parameter_spellings()
-> Result<(), serde_urlencoded::de::Error> {
    for query in [
        "MaxHeight=48&Quality=80",
        "maxHeight=48&quality=80",
        "maxheight=48&QUALITY=80",
    ] {
        let parsed: ImageQuery = serde_urlencoded::from_str(query)?;
        assert_eq!(parsed.max_height, Some(48));
        assert_eq!(parsed.quality, Some(80));
    }

    let mixed: ImageQuery = serde_urlencoded::from_str(
        "MAXWIDTH=320&mAxHeIgHt=180&WiDtH=&hEiGhT=+90+&QuAlItY=85&TaG=+v2tag+&FoRmAt=WebP&api_key=secret&EnableImageEnhancers=true&percentPlayed=42&unknown=%E4%B8%AD%E6%96%87",
    )?;
    assert_eq!(mixed.max_width, Some(320));
    assert_eq!(mixed.max_height, Some(180));
    assert_eq!(mixed.width, None);
    assert_eq!(mixed.height, Some(90));
    assert_eq!(mixed.quality, Some(85));
    assert_eq!(mixed.tag.as_deref(), Some("v2tag"));
    assert_eq!(mixed.format.as_deref(), Some("WebP"));
    assert_eq!(mixed.path_tag, None);

    assert!(serde_urlencoded::from_str::<ImageQuery>("MaxWidth=notanumber").is_err());
    Ok(())
}

#[test]
fn path_and_query_tags_must_all_match_for_immutable_caching() {
    for (path, query, expected) in [
        ("current", "tag=old", IMAGE_CACHE_CONTROL_REVALIDATE),
        ("old", "tag=current", IMAGE_CACHE_CONTROL_REVALIDATE),
        (" current ", "tag=current", IMAGE_CACHE_CONTROL_IMMUTABLE),
        (" current ", "", IMAGE_CACHE_CONTROL_IMMUTABLE),
        ("  ", "tag=current", IMAGE_CACHE_CONTROL_IMMUTABLE),
        ("  ", "", IMAGE_CACHE_CONTROL_REVALIDATE),
    ] {
        let q: ImageQuery = serde_urlencoded::from_str(query).unwrap();
        let query_tag = q.tag.clone();
        let q = q.with_path_options(path.into(), "jpg".into(), "100".into(), "0".into());
        assert_eq!(q.tag, query_tag);
        assert_eq!(
            q.path_tag.as_deref(),
            Some(path.trim()).filter(|s| !s.is_empty())
        );
        assert_eq!(image_cache_control_for_query(&q, "current"), expected);
    }
}

#[test]
fn proxied_remote_image_rejects_svg_html_and_sets_nosniff_for_raster_images() {
    let svg = build_proxied_image_response(b"<svg onload=alert(1)></svg>".to_vec());
    assert_eq!(svg.status(), StatusCode::BAD_REQUEST);

    let html = build_proxied_image_response(b"<html><body>oops</body></html>".to_vec());
    assert_eq!(html.status(), StatusCode::BAD_REQUEST);

    let png_ok = build_proxied_image_response(b"\x89PNG\r\n\x1a\nrest".to_vec());
    assert_eq!(png_ok.status(), StatusCode::OK);
    assert_eq!(
        png_ok.headers()[header::CACHE_CONTROL],
        "private, max-age=0, must-revalidate"
    );
    assert_eq!(
        png_ok.headers().get(header::CONTENT_TYPE).unwrap(),
        "image/png"
    );
    assert_eq!(
        png_ok
            .headers()
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .unwrap(),
        "nosniff"
    );

    assert_eq!(canonical_image_type("primary"), "Primary");
    assert_eq!(canonical_image_type("LOGO"), "Logo");
    assert_eq!(canonical_image_type("backdrop"), "Backdrop");
}

#[tokio::test]
async fn non_admin_upload_image_rejects_with_403_before_buffering_body() {
    use axum::http::Request;
    use tower::ServiceExt;

    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let app = crate::routes::images::router().with_state(state);
    let non_admin = AuthenticatedUser {
        user_id: Uuid::new_v4(),
        user_name: Some("viewer".into()),
        is_admin: false,
        is_api_key: false,
        device_id: "dev-viewer".into(),
        client_name: None,
        token: "tok-viewer".into(),
        session_id: "sess-viewer".into(),
    };

    for uri in ["/Items/1/Images/Primary", "/Items/1/Images/Primary/0"] {
        let body = Body::from_stream(futures_util::stream::poll_fn(
            |_cx| -> std::task::Poll<Option<Result<bytes::Bytes, std::io::Error>>> {
                panic!("non-admin upload request body must not be polled or buffered");
            },
        ));
        let mut req = Request::builder()
            .method(Method::POST)
            .uri(uri)
            .body(body)
            .unwrap();
        req.extensions_mut().insert(non_admin.clone());
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }
}

#[tokio::test]
async fn anonymous_person_image_serves_cached_local_file_and_blocks_remote_fetch() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let headers = HeaderMap::new();
    let query = ImageQuery::default();

    let remote_only = emby_catalog::people::PersonRecord {
        person: emby_dto::base_item::BaseItemPerson {
            name: Some("Actor".into()),
            id: Some("actor-remote".into()),
            public_id: Some("42".into()),
            primary_image_tag: None,
            ..Default::default()
        },
        image_url: Some("http://127.0.0.1:1/should-never-fetch.jpg".into()),
        image_path: None,
        provider_ids: None,
        overview: None,
        external_urls: Vec::new(),
        premiere_date: None,
        production_locations: Vec::new(),
        date_created: None,
        date_modified: None,
    };
    let resp = serve_person_image(
        &state,
        Uuid::nil(),
        AccessPrincipal::AnonymousImage,
        remote_only,
        true,
        &query,
        &headers,
    )
    .await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    let missing_local = emby_catalog::people::PersonRecord {
        person: emby_dto::base_item::BaseItemPerson {
            name: Some("Actor".into()),
            id: Some("actor-missing".into()),
            public_id: Some("43".into()),
            primary_image_tag: Some("stale-tag".into()),
            ..Default::default()
        },
        image_url: None,
        image_path: Some(
            root.path()
                .join("missing.jpg")
                .to_string_lossy()
                .into_owned(),
        ),
        provider_ids: None,
        overview: None,
        external_urls: Vec::new(),
        premiere_date: None,
        production_locations: Vec::new(),
        date_created: None,
        date_modified: None,
    };
    let resp = serve_person_image(
        &state,
        Uuid::nil(),
        AccessPrincipal::AnonymousImage,
        missing_local,
        true,
        &query,
        &headers,
    )
    .await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    let local_bytes = test_jpeg(16, 16);
    let local_path = root.path().join("cached-actor.jpg");
    tokio::fs::write(&local_path, &local_bytes).await.unwrap();
    let cached_local = emby_catalog::people::PersonRecord {
        person: emby_dto::base_item::BaseItemPerson {
            name: Some("Actor".into()),
            id: Some("actor-cached".into()),
            public_id: Some("44".into()),
            primary_image_tag: Some("cached-tag".into()),
            ..Default::default()
        },
        image_url: Some("http://127.0.0.1:1/should-never-fetch.jpg".into()),
        image_path: Some(local_path.to_string_lossy().into_owned()),
        provider_ids: None,
        overview: None,
        external_urls: Vec::new(),
        premiere_date: None,
        production_locations: Vec::new(),
        date_created: None,
        date_modified: None,
    };
    let resp = serve_person_image(
        &state,
        Uuid::nil(),
        AccessPrincipal::AnonymousImage,
        cached_local,
        true,
        &query,
        &headers,
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let served = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(served.as_ref(), local_bytes.as_slice());
}

#[test]
fn prepared_image_variant_rejects_over_budget_fill_early_and_allows_wide_strip_and_original() {
    let mut headers = HeaderMap::new();
    headers.insert(header::IF_NONE_MATCH, "*".parse().unwrap());

    // 8192×80 Fill is within budget (655,360 pixels) and succeeds.
    let wide = ImageQuery {
        width: Some(MAX_RENDER_DIMENSION),
        height: Some(80),
        ..Default::default()
    };
    let ok_variant = PreparedImageVariant::prepare(
        Some((50, 50)),
        "image/png",
        "wide",
        &wide,
        &HeaderMap::new(),
    )
    .expect("8192x80 Fill must fit within output render budget");
    assert!(matches!(
        ok_variant.plan,
        RenderPlan::Resize {
            geometry: ResizeGeometry::Fill {
                width: MAX_RENDER_DIMENSION,
                height: 80
            },
            ..
        }
    ));

    // 8192×8192 Fill exceeds output pixel & working-memory budgets and returns
    // 400 Bad Request even when If-None-Match: * is supplied.
    let huge = ImageQuery {
        width: Some(MAX_RENDER_DIMENSION),
        height: Some(MAX_RENDER_DIMENSION),
        ..Default::default()
    };
    let Err(response) =
        PreparedImageVariant::prepare(Some((50, 50)), "image/jpeg", "huge", &huge, &headers)
    else {
        panic!("8192x8192 Fill must be rejected before ETag/304/render");
    };
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    // Original passthrough is unaffected even for an 8192×8192 source.
    let original = PreparedImageVariant::prepare(
        Some((MAX_RENDER_DIMENSION, MAX_RENDER_DIMENSION)),
        "image/jpeg",
        "orig",
        &ImageQuery::default(),
        &HeaderMap::new(),
    )
    .expect("Original passthrough must not be blocked by resize budget");
    assert_eq!(original.plan, RenderPlan::Original);
    assert!(original.key.is_none());

    // Format-only JPEG conversion (EncodeOnly) for an over-budget 5000×5000 PNG
    // is rejected early with 400 Bad Request, even with If-None-Match: *.
    let encode_only = ImageQuery {
        format: Some("jpeg".into()),
        ..Default::default()
    };
    let Err(response) = PreparedImageVariant::prepare(
        Some((5000, 5000)),
        "image/png",
        "huge-png",
        &encode_only,
        &headers,
    ) else {
        panic!("5000x5000 EncodeOnly must be rejected before ETag/304/render");
    };
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    // EncodeOnly for a legal 8192×80 wide strip remains allowed.
    let wide_encode = PreparedImageVariant::prepare(
        Some((MAX_RENDER_DIMENSION, 80)),
        "image/png",
        "wide-png",
        &encode_only,
        &HeaderMap::new(),
    )
    .expect("8192x80 EncodeOnly must fit within output render budget");
    assert_eq!(
        wide_encode.plan,
        RenderPlan::EncodeOnly {
            format: RenderImageFormat::Jpeg,
            jpeg_quality: Some(DEFAULT_JPEG_QUALITY),
        }
    );
}

#[tokio::test]
async fn encode_only_serving_probes_missing_dimensions_and_rejects_oversized_png_while_preserving_original()
 {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let path = root.path().join("huge-la8.png");
    let mut png = Vec::new();
    image::DynamicImage::new(5000, 5000, image::ColorType::La8)
        .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
        .unwrap();
    tokio::fs::write(&path, &png).await.unwrap();
    let row = ImageRow {
        tag: "huge-la8-tag".into(),
        format: Some("png".into()),
        width: None,
        height: None,
        ..stored_poster(&path)
    };

    // Original passthrough skips header probe and streams raw bytes untouched.
    let StoredImageOutcome::Served(orig_resp) = serve_stored_image_row(
        &state,
        AccessPrincipal::AnonymousImage,
        &row,
        &ImageQuery::default(),
        &HeaderMap::new(),
        true,
    )
    .await
    else {
        panic!("expected original passthrough");
    };
    assert_eq!(orig_resp.status(), StatusCode::OK);
    assert!(state.cached_image_dimensions(&row.tag).is_none());

    // Format-only JPEG request probes header dimensions and rejects with 400
    // before acquiring any render slot or decoding the 50 MB pixel buffer.
    let q = ImageQuery {
        format: Some("jpeg".into()),
        ..Default::default()
    };
    let StoredImageOutcome::Served(resp) = serve_stored_image_row(
        &state,
        AccessPrincipal::AnonymousImage,
        &row,
        &q,
        &HeaderMap::new(),
        true,
    )
    .await
    else {
        panic!("expected 400 Bad Request for over-budget EncodeOnly");
    };
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(state.cached_image_dimensions(&row.tag), Some((5000, 5000)));
}

#[tokio::test]
async fn anonymous_renders_never_write_disk_cache_unless_authenticated_caller_participates() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());

    // 1. Anonymous library placeholder renders 512×288 PNG in memory without
    // writing to images/rendered on disk.
    let placeholder_resp = fallback_library_image_response(
        &state,
        AccessPrincipal::AnonymousImage,
        77,
        true,
        &ImageQuery::default(),
        &HeaderMap::new(),
    )
    .await;
    assert_eq!(placeholder_resp.status(), StatusCode::OK);
    assert_eq!(
        placeholder_resp.headers()[header::CONTENT_TYPE],
        "image/png"
    );
    let png = axum::body::to_bytes(placeholder_resp.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(
        image::load_from_memory(&png).unwrap().dimensions(),
        (512, 288)
    );
    let placeholder_disk = rendered_image_cache_path(
        &state,
        &placeholder_key(&library_fallback_primary_image_tag(77), None),
    );
    assert!(!tokio::fs::try_exists(&placeholder_disk).await.unwrap());

    // 2. Anonymous leader + anonymous follower coalescing still never writes to disk.
    state.set_image_render_concurrency(1);
    let permit = state
        .images
        .remote
        .acquire_image_render_permit()
        .await
        .unwrap();
    let plan = jpeg_plan(64, 64, 32);
    let anon_key = canonical_v2_cache_key("anon-only", plan).unwrap();
    let anon_disk = rendered_image_cache_path(&state, &anon_key);
    let wait_for = |key: String, count: usize| {
        let state = state.clone();
        async move {
            while state.inflight_render_queued_waiters(&key) != Some(count) {
                tokio::task::yield_now().await;
            }
        }
    };
    let (a1, a2, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            render_or_fetch_cached_variant(
                &state,
                AccessPrincipal::AnonymousImage,
                anon_key.clone(),
                "image/jpeg",
                true,
                None,
                || Ok((test_jpeg(32, 32), "image/jpeg")),
            ),
            async {
                wait_for(anon_key.clone(), 1).await;
                render_or_fetch_cached_variant(
                    &state,
                    AccessPrincipal::AnonymousImage,
                    anon_key.clone(),
                    "image/jpeg",
                    true,
                    None,
                    || panic!("follower must coalesce"),
                )
                .await
            },
            async {
                wait_for(anon_key.clone(), 2).await;
                drop(permit);
            }
        )
    })
    .await
    .unwrap();
    assert!(a1.is_ok() && a2.is_ok());
    assert!(!tokio::fs::try_exists(&anon_disk).await.unwrap());

    // 3. Anonymous leader joined by an authenticated follower upgrades disk persistence.
    let permit = state
        .images
        .remote
        .acquire_image_render_permit()
        .await
        .unwrap();
    let upgraded_key = canonical_v2_cache_key("anon-plus-auth", plan).unwrap();
    let upgraded_disk = rendered_image_cache_path(&state, &upgraded_key);
    let (u1, u2, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            render_or_fetch_cached_variant(
                &state,
                AccessPrincipal::AnonymousImage,
                upgraded_key.clone(),
                "image/jpeg",
                true,
                None,
                || Ok((test_jpeg(32, 32), "image/jpeg")),
            ),
            async {
                wait_for(upgraded_key.clone(), 1).await;
                render_or_fetch_cached_variant(
                    &state,
                    AccessPrincipal::User(Uuid::new_v4()),
                    upgraded_key.clone(),
                    "image/jpeg",
                    true,
                    None,
                    || panic!("authenticated follower must coalesce"),
                )
                .await
            },
            async {
                wait_for(upgraded_key.clone(), 2).await;
                drop(permit);
            }
        )
    })
    .await
    .unwrap();
    assert!(u1.is_ok() && u2.is_ok());
    assert!(!published_bytes(&upgraded_disk).await.is_empty());

    // 4. A fresh state with an anonymous caller can read existing valid disk cache.
    let fresh = render_test_state(root.path());
    let hit = render_or_fetch_cached_variant(
        &fresh,
        AccessPrincipal::AnonymousImage,
        upgraded_key,
        "image/jpeg",
        true,
        None,
        || panic!("existing valid disk cache must serve anonymous request without rendering"),
    )
    .await
    .unwrap();
    assert!(matches!(hit, CachedVariantHit::Bytes(_)));
}

#[tokio::test]
async fn disk_cache_budget_skips_oversized_disk_persistence_while_serving_variant() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path()).with_rendered_image_disk_cache_budget(16);
    let key = canonical_v2_cache_key("tiny-budget", jpeg_plan(32, 32, 16)).unwrap();
    let disk_path = rendered_image_cache_path(&state, &key);
    let bytes = test_jpeg(16, 16);
    assert!(bytes.len() > 16);

    let hit = render_or_fetch_cached_variant(
        &state,
        AccessPrincipal::UnboundAdminApiKey,
        key.clone(),
        "image/jpeg",
        true,
        None,
        move || Ok((bytes, "image/jpeg")),
    )
    .await
    .unwrap();
    assert!(matches!(hit, CachedVariantHit::Bytes(_)));
    // Wait until the inflight owner exits after evaluating the disk budget.
    timeout(Duration::from_secs(5), async {
        while state.inflight_render_queued_waiters(&key).is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!tokio::fs::try_exists(&disk_path).await.unwrap());
    assert!(state.get_cached_rendered_image(&key).is_some());
}

#[tokio::test]
async fn inflight_render_owner_cap_rejects_excess_unique_keys_with_503() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path()).with_max_inflight_renders(1);
    state.set_image_render_concurrency(1);
    let permit = state
        .images
        .remote
        .acquire_image_render_permit()
        .await
        .unwrap();
    let key_a = canonical_v2_cache_key("cap-a", jpeg_plan(32, 32, 16)).unwrap();
    let key_b = canonical_v2_cache_key("cap-b", jpeg_plan(32, 32, 16)).unwrap();

    let state_a = state.clone();
    let key_a_clone = key_a.clone();
    let leader = tokio::spawn(async move {
        render_or_fetch_cached_variant(
            &state_a,
            AccessPrincipal::User(Uuid::new_v4()),
            key_a_clone,
            "image/jpeg",
            true,
            None,
            || Ok((test_jpeg(16, 16), "image/jpeg")),
        )
        .await
    });
    while state.inflight_render_queued_waiters(&key_a) != Some(1) {
        tokio::task::yield_now().await;
    }

    // Second distinct key exceeds the 1-owner cap and maps to HTTP 503.
    let err = render_or_fetch_cached_variant(
        &state,
        AccessPrincipal::User(Uuid::new_v4()),
        key_b,
        "image/jpeg",
        true,
        None,
        || panic!("saturated owner cap must reject before starting a second render"),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, SharedRenderError::Overloaded(_)));
    let resp = shared_render_error_response("cap-b", err);
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

    drop(permit);
    assert!(leader.await.unwrap().is_ok());
}

#[tokio::test]
async fn local_original_uses_live_fd_length_and_bounds_concurrent_growth() -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;

    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let path = root.path().join("live-size.jpg");
    let bytes = test_jpeg(48, 32);
    tokio::fs::write(&path, &bytes).await.unwrap();
    let actual_len = bytes.len();

    // Deliberately stale DB row.size (both too large and too small) must be ignored.
    for stale_size in [Some(1_i64), Some(999_999_i64)] {
        let row = ImageRow {
            size: stale_size,
            ..stored_poster(&path)
        };
        for include_body in [false, true] {
            let StoredImageOutcome::Served(resp) = serve_stored_image_row(
                &state,
                AccessPrincipal::AnonymousImage,
                &row,
                &ImageQuery::default(),
                &HeaderMap::new(),
                include_body,
            )
            .await
            else {
                panic!("expected served original image");
            };
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(
                resp.headers()[header::CONTENT_LENGTH].to_str().unwrap(),
                actual_len.to_string()
            );
            let body = axum::body::to_bytes(resp.into_body(), actual_len + 1024)
                .await
                .unwrap();
            if include_body {
                assert_eq!(body.as_ref(), bytes.as_slice());
            } else {
                assert!(body.is_empty());
            }
        }
    }

    // Appending bytes to the file after opening the stream must not exceed
    // the reported live FD length (bounded by AsyncReadExt::take).
    let (body, length) = stream_original(&path, vec![root.path().to_owned()], true).await?;
    assert_eq!(length, actual_len as u64);
    let mut file = tokio::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .await
        .unwrap();
    file.write_all(b"appended-after-open").await.unwrap();
    file.flush().await.unwrap();
    let streamed = axum::body::to_bytes(body, actual_len + 1024).await.unwrap();
    assert_eq!(streamed.len(), actual_len);
    assert_eq!(streamed.as_ref(), bytes.as_slice());
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn originals_and_resizes_reject_links_and_disguised_text() -> std::io::Result<()> {
    let root = tempfile::tempdir()?;
    let other = tempfile::tempdir()?;
    let state = render_test_state(root.path());
    let secret = other.path().join("poster.jpg");
    tokio::fs::write(&secret, test_jpeg(24, 24)).await?;
    let leaf = root.path().join("leaf.jpg");
    let directory = root.path().join("outside");
    tokio::fs::symlink(&secret, &leaf).await?;
    tokio::fs::symlink(other.path(), &directory).await?;
    let fake = root.path().join("fake.jpg");
    tokio::fs::write(&fake, b"private text").await?;
    for path in [leaf, directory.join("poster.jpg"), fake] {
        for max_width in [None, Some(10)] {
            let query = ImageQuery {
                max_width,
                ..Default::default()
            };
            for include_body in [false, true] {
                let result = serve_stored_image_row(
                    &state,
                    AccessPrincipal::AnonymousImage,
                    &stored_poster(&path),
                    &query,
                    &HeaderMap::new(),
                    include_body,
                )
                .await;
                assert!(
                    !matches!(result, StoredImageOutcome::Served(resp) if resp.status().is_success())
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn serve_image_rejects_unknown_image_type_and_negative_index_before_db() {
    let root = tempfile::tempdir().unwrap();
    let app = crate::test_state(root.path());
    app.db.close().await;
    let state = ArtworkRoutes::new(app.artwork(app.remote_images()), app.browse());

    for (image_type, index) in [
        ("UnknownType", 0),
        ("Poster", 0),
        ("../etc/passwd", 0),
        ("Primary", -1),
        ("Backdrop", -42),
    ] {
        let resp = serve_image(
            &state,
            AccessPrincipal::AnonymousImage,
            false,
            ("123", image_type, index),
            ImageQuery::default(),
            &HeaderMap::new(),
            true,
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "type={image_type:?}, index={index} must return 404 before DB"
        );
    }
}

#[tokio::test]
async fn missing_image_targets_cannot_evict_hot_entries_from_target_cache() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path()).with_image_target_cache_limits(2, 2);
    let hot_target = |entity_id: i64| {
        Arc::new(emby_app::artwork::assets::VersionArtwork {
            entity_id,
            library_id: 1,
            item_type: "Movie".into(),
            official_rating: None,
            tags: serde_json::json!([]),
            image: Some(stored_poster(FsPath::new("/cache/poster.jpg"))),
        })
    };
    let missing_target = |entity_id: i64| {
        Arc::new(emby_app::artwork::assets::VersionArtwork {
            entity_id,
            library_id: 1,
            item_type: "Movie".into(),
            official_rating: None,
            tags: serde_json::json!([]),
            image: None,
        })
    };

    state.cache_media_version_image_target(10, "Primary", 0, hot_target(100), 1);
    state.cache_media_version_image_target(20, "Primary", 0, hot_target(200), 1);
    assert_eq!(state.hot_image_target_cache_len(), 2);

    // Flood arbitrary missing Backdrop indexes and Chapter lookups.
    for index in 0..20 {
        state.cache_media_version_image_target(10, "Backdrop", index, missing_target(100), 1);
    }
    state.cache_media_version_image_target(10, "Chapter", 3, missing_target(100), 1);

    assert_eq!(state.hot_image_target_cache_len(), 2);
    assert_eq!(state.missing_image_target_cache_len(), 2);
    assert_eq!(
        state
            .cached_media_version_image_target(10, "Primary", 0, 1)
            .unwrap()
            .entity_id,
        100
    );
    assert_eq!(
        state
            .cached_media_version_image_target(20, "Primary", 0, 1)
            .unwrap()
            .entity_id,
        200
    );
    assert!(
        state
            .cached_media_version_image_target(10, "Chapter", 3, 1)
            .is_some()
    );
}

#[tokio::test]
async fn image_info_dimensions_uses_bounded_header_reader_and_dimension_cache() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path());
    let path = root.path().join("listed.jpg");
    tokio::fs::write(&path, test_jpeg(120, 80)).await.unwrap();
    let row = ImageRow {
        tag: "listed-tag".into(),
        width: None,
        height: None,
        ..stored_poster(&path)
    };

    assert_eq!(
        image_info_dimensions(&state, &row, AccessPrincipal::UnboundAdminApiKey).await,
        Some((120, 80))
    );
    assert_eq!(state.cached_image_dimensions("listed-tag"), Some((120, 80)));
    // Once cached, dimensions resolve without re-opening the file.
    tokio::fs::remove_file(&path).await.unwrap();
    assert_eq!(
        image_info_dimensions(&state, &row, AccessPrincipal::UnboundAdminApiKey).await,
        Some((120, 80))
    );

    // Oversized PNG header (> MAX_RENDER_DIMENSION) returns None without failing or deleting.
    let oversized_path = root.path().join("oversized.png");
    let mut png = Vec::new();
    image::RgbaImage::new(4, 4)
        .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
        .unwrap();
    png[16..20].copy_from_slice(&(MAX_RENDER_DIMENSION + 1).to_be_bytes());
    tokio::fs::write(&oversized_path, &png).await.unwrap();
    let bad_row = ImageRow {
        tag: "oversized-tag".into(),
        width: None,
        height: None,
        ..stored_poster(&oversized_path)
    };
    assert_eq!(
        image_info_dimensions(&state, &bad_row, AccessPrincipal::UnboundAdminApiKey).await,
        None
    );
    assert!(tokio::fs::try_exists(&oversized_path).await.unwrap());
}

#[tokio::test]
async fn bounded_dimension_serving_uses_header_probe_semaphore_before_rendering() {
    let root = tempfile::tempdir().unwrap();
    let state = render_test_state(root.path()).with_image_header_probe_concurrency(1);
    let path = root.path().join("serve-probe.jpg");
    tokio::fs::write(&path, test_jpeg(160, 80)).await.unwrap();
    let row = ImageRow {
        tag: "serve-probe-tag".into(),
        width: None,
        height: None,
        ..stored_poster(&path)
    };
    let q = ImageQuery {
        max_width: Some(80),
        ..Default::default()
    };
    let headers = HeaderMap::new();

    // Hold the sole header-probe permit: bounded-dimension serving must wait
    // on header-probe admission before reading headers or starting a render.
    let permit = state.acquire_image_header_probe_permit().await.unwrap();
    let serving = serve_stored_image_row(
        &state,
        AccessPrincipal::AnonymousImage,
        &row,
        &q,
        &headers,
        true,
    );
    tokio::pin!(serving);
    assert!(futures_util::poll!(serving.as_mut()).is_pending());
    assert!(state.cached_image_dimensions(&row.tag).is_none());

    drop(permit);
    let StoredImageOutcome::Served(resp) = timeout(Duration::from_secs(5), serving).await.unwrap()
    else {
        panic!("serving must succeed once header-probe permit is released");
    };
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(state.cached_image_dimensions(&row.tag), Some((160, 80)));
    assert_eq!(state.available_image_header_probe_permits(), 1);
}

#[test]
fn cancelled_header_probe_keeps_permit_until_blocking_reader_finishes_for_listing_and_serving() {
    let root = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let path = root.path().join("cancel-probe.jpg");
        tokio::fs::write(&path, test_jpeg(120, 80)).await.unwrap();

        for (tag, is_serving) in [("cancel-list", false), ("cancel-serve", true)] {
            let state = render_test_state(root.path()).with_image_header_probe_concurrency(1);
            let row = ImageRow {
                tag: tag.into(),
                width: None,
                height: None,
                ..stored_poster(&path)
            };

            // Pin the sole blocking thread so the spawned header probe cannot
            // complete before its async caller is cancelled.
            let (started, entered) = oneshot::channel();
            let (resume, paused) = oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                paused.blocking_recv().unwrap();
            });
            entered.await.unwrap();

            if is_serving {
                let q = ImageQuery {
                    max_width: Some(60),
                    ..Default::default()
                };
                let headers = HeaderMap::new();
                let mut req = Box::pin(serve_stored_image_row(
                    &state,
                    AccessPrincipal::AnonymousImage,
                    &row,
                    &q,
                    &headers,
                    true,
                ));
                assert!(futures_util::poll!(req.as_mut()).is_pending());
                drop(req);
            } else {
                let mut req = Box::pin(image_info_dimensions(
                    &state,
                    &row,
                    AccessPrincipal::UnboundAdminApiKey,
                ));
                assert!(futures_util::poll!(req.as_mut()).is_pending());
                drop(req);
            }

            // Dropping the cancelled caller must NOT release the header-probe
            // permit while the blocking header-read task is still queued/running.
            assert_eq!(state.available_image_header_probe_permits(), 0);
            let next = state.acquire_image_header_probe_permit();
            tokio::pin!(next);
            assert!(futures_util::poll!(next.as_mut()).is_pending());

            resume.send(()).unwrap();
            blocker.await.unwrap();
            let _next_permit = timeout(Duration::from_secs(5), next)
                .await
                .unwrap()
                .unwrap();
        }
    });
}

#[test]
fn remote_image_proxy_maps_upstream_auth_errors_to_502_and_preserves_404() {
    for upstream in [
        StatusCode::UNAUTHORIZED,
        StatusCode::FORBIDDEN,
        StatusCode::PROXY_AUTHENTICATION_REQUIRED,
    ] {
        let resp = map_upstream_remote_image_error_status(upstream);
        assert_eq!(
            resp.status(),
            StatusCode::BAD_GATEWAY,
            "upstream {upstream} must map to 502 Bad Gateway"
        );
    }
    assert_eq!(
        map_upstream_remote_image_error_status(StatusCode::NOT_FOUND).status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        map_upstream_remote_image_error_status(StatusCode::SERVICE_UNAVAILABLE).status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn streaming_base64_decode_handles_large_chunked_payloads_and_rejects_midstream_padding() {
    // Build a deterministic > 64 KiB base64 payload (valid JPEG signature +
    // payload bytes) to exercise the spawn_blocking offload and multi-chunk
    // 4 KiB streaming path with interspersed whitespace.
    let mut raw = test_jpeg(16, 16);
    raw.resize(52 * 1024, 0x5a);
    let encoded = general_purpose::STANDARD.encode(&raw);
    assert!(encoded.len() > 64 * 1024);
    let mut wrapped = String::from("data:image/jpeg;base64,\r\n");
    for (idx, chunk) in encoded.as_bytes().chunks(76).enumerate() {
        wrapped.push_str(std::str::from_utf8(chunk).unwrap());
        wrapped.push_str(if idx % 2 == 0 { "\r\n" } else { " \t\n" });
    }
    let decoded = decode_uploaded_image_body_async(bytes::Bytes::from(wrapped))
        .await
        .unwrap();
    assert_eq!(decoded.as_ref(), raw.as_slice());

    // Raw binary raster payloads pass through without base64 decoding.
    let passthrough = decode_uploaded_image_body_async(bytes::Bytes::from(raw.clone()))
        .await
        .unwrap();
    assert_eq!(passthrough.as_ref(), raw.as_slice());

    // Mid-stream padding placed exactly at the 4096-byte chunk boundary followed
    // by additional data must be rejected.
    let mut padded_midstream = "AAAA".repeat(1023);
    padded_midstream.push_str("AA==");
    padded_midstream.push_str("AAAA");
    assert!(
        decode_uploaded_image_body_async(bytes::Bytes::from(padded_midstream))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn external_virtual_artwork_cache_dedups_scales_rotates_etag_and_bounds_disk() {
    use axum::{Router, routing::get};
    use emby_app::artwork::remote::{ExternalArtworkCachePolicy, external_artwork_cache_dir};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    let root = tempfile::tempdir().unwrap();
    let img_v1 = Arc::new(test_jpeg(120, 80));
    let mut png = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(160, 80)
        .write_to(&mut png, image::ImageFormat::Png)
        .unwrap();
    let img_v2 = Arc::new(png.into_inner());
    let img_other = Arc::new(test_jpeg(100, 100));
    let fetch_count = Arc::new(AtomicUsize::new(0));
    let version = Arc::new(AtomicUsize::new(1));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let gate_first = Arc::new(std::sync::atomic::AtomicBool::new(true));

    let router = Router::new()
        .route(
            "/posters/shared.jpg",
            get({
                let img_v1 = Arc::clone(&img_v1);
                let img_v2 = Arc::clone(&img_v2);
                let fetch_count = Arc::clone(&fetch_count);
                let version = Arc::clone(&version);
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                let gate_first = Arc::clone(&gate_first);
                move || {
                    let img_v1 = Arc::clone(&img_v1);
                    let img_v2 = Arc::clone(&img_v2);
                    let fetch_count = Arc::clone(&fetch_count);
                    let version = Arc::clone(&version);
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    let gate_first = Arc::clone(&gate_first);
                    async move {
                        fetch_count.fetch_add(1, Ordering::SeqCst);
                        if gate_first.swap(false, Ordering::SeqCst) {
                            entered.notify_one();
                            release.notified().await;
                        }
                        let (mime, body) = if version.load(Ordering::SeqCst) == 1 {
                            ("image/jpeg", (*img_v1).clone())
                        } else {
                            ("image/png", (*img_v2).clone())
                        };
                        (StatusCode::OK, [(header::CONTENT_TYPE, mime)], body)
                    }
                }
            }),
        )
        .route(
            "/posters/other.jpg",
            get({
                let img_other = Arc::clone(&img_other);
                move || {
                    let body = (*img_other).clone();
                    async move { (StatusCode::OK, [(header::CONTENT_TYPE, "image/jpeg")], body) }
                }
            }),
        )
        .route(
            "/posters/evil.svg",
            get(|| async {
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "image/svg+xml")],
                    b"<svg onload=alert(1)></svg>".to_vec(),
                )
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let app = crate::test_state(root.path());
    app.runtime_config.write().await.http_proxy = Some(format!("http://{addr}"));
    let state = ArtworkRoutes::new(app.artwork(app.remote_images()), app.browse())
        .with_rendered_image_memory_cache_budget(64 * 1024 * 1024);

    let principal = AccessPrincipal::User(Uuid::new_v4());
    let shared_url = "http://posters.example.com/posters/shared.jpg";
    let now = std::time::SystemTime::now();
    let policy = ExternalArtworkCachePolicy {
        ttl: Duration::from_secs(3600),
        max_bytes: 16 * 1024 * 1024,
    };

    // 1. Concurrent requests coalesce behind remote_image_download_lock (1 upstream fetch).
    let req1 = {
        let state = state.clone();
        let headers = HeaderMap::new();
        let q = ImageQuery {
            max_width: Some(60),
            ..Default::default()
        };
        tokio::spawn(async move {
            serve_external_artwork_url(
                &state,
                principal,
                shared_url,
                &q,
                &headers,
                true,
                (policy, now),
            )
            .await
        })
    };
    timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let headers = HeaderMap::new();
    let q = ImageQuery {
        max_width: Some(60),
        ..Default::default()
    };
    let req2 = serve_external_artwork_url(
        &state,
        principal,
        shared_url,
        &q,
        &headers,
        true,
        (policy, now),
    );
    tokio::pin!(req2);
    // URL validation and the hot lookup are synchronous. The first suspension
    // registers this waiter on the keyed mutex held by the paused fetch.
    assert!(futures_util::poll!(req2.as_mut()).is_pending());
    release.notify_one();

    let (resp1, resp2) = tokio::join!(req1, req2);
    let resp1 = resp1.unwrap();
    assert_eq!(
        fetch_count.load(Ordering::SeqCst),
        1,
        "single-flight must issue one fetch"
    );
    assert_eq!(resp1.status(), StatusCode::OK);
    assert_eq!(resp2.status(), StatusCode::OK);
    assert_eq!(resp1.headers()[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
    let etag_v1 = resp1.headers()[header::ETAG].to_str().unwrap().to_owned();
    assert_eq!(resp2.headers()[header::ETAG].to_str().unwrap(), etag_v1);
    let body1 = axum::body::to_bytes(resp1.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(
        image::load_from_memory(&body1).unwrap().dimensions(),
        (60, 40)
    );

    // 2. Conditional If-None-Match returns 304 from managed cache with 0 extra fetches.
    let mut cond_headers = HeaderMap::new();
    cond_headers.insert(header::IF_NONE_MATCH, etag_v1.parse().unwrap());
    let q_resize = ImageQuery {
        max_width: Some(60),
        ..Default::default()
    };
    let not_modified = serve_external_artwork_url(
        &state,
        principal,
        shared_url,
        &q_resize,
        &cond_headers,
        true,
        (policy, now),
    )
    .await;
    assert_eq!(not_modified.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(fetch_count.load(Ordering::SeqCst), 1);

    // Pause two readers after lookup, one before open and one with a live FD.
    use emby_app::artwork::remote::{ExternalArtworkFetchOutcome, ExternalArtworkSource};
    let ExternalArtworkFetchOutcome::Ready(ExternalArtworkSource::File(old)) = state
        .images
        .remote
        .load_or_fetch_external_artwork_with_policy(root.path(), shared_url, policy, now)
        .await
        .unwrap()
    else {
        panic!("missing cached original")
    };
    let original = serve_external_artwork_url(
        &state,
        principal,
        shared_url,
        &ImageQuery::default(),
        &HeaderMap::new(),
        true,
        (policy, now),
    )
    .await;
    assert_eq!(original.headers()[header::CONTENT_TYPE], old.mime);

    // 3. TTL expiry re-fetches updated bytes and rotates ETag.
    version.store(2, Ordering::SeqCst);
    let after_ttl = now + Duration::from_secs(7200);
    let refreshed = serve_external_artwork_url(
        &state,
        principal,
        shared_url,
        &q_resize,
        &cond_headers,
        true,
        (policy, after_ttl),
    )
    .await;
    assert_eq!(refreshed.status(), StatusCode::OK);
    assert_eq!(fetch_count.load(Ordering::SeqCst), 2);
    assert_ne!(refreshed.headers()[header::ETAG].to_str().unwrap(), etag_v1);
    let body2 = axum::body::to_bytes(refreshed.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(
        image::load_from_memory(&body2).unwrap().dimensions(),
        (60, 30)
    );

    let original_bytes = axum::body::to_bytes(original.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(original_bytes.as_ref(), img_v1.as_slice());
    match tokio::fs::read(&old.path).await {
        Ok(old_bytes) => assert_eq!(&old_bytes, img_v1.as_ref()),
        Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::NotFound),
    }

    // A new variant must never reopen the replacement PNG with the JPEG tag.
    let stale = serve_local_image_file(
        &state,
        principal,
        &old.path,
        &old.content_tag,
        old.mime,
        true,
        &ImageQuery {
            max_width: Some(48),
            ..Default::default()
        },
        &HeaderMap::new(),
    )
    .await;
    match stale {
        LocalImageOutcome::Missing => {}
        LocalImageOutcome::Served(response) => {
            let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
                .await
                .unwrap();
            assert_eq!(
                image::load_from_memory(&body).unwrap().dimensions(),
                (48, 32)
            );
        }
        LocalImageOutcome::Unavailable(error) => panic!("{error}"),
    }

    // 4. SVG/non-raster upstream payload is rejected with 400 and never cached.
    let svg_resp = serve_external_artwork_url(
        &state,
        principal,
        "http://posters.example.com/posters/evil.svg",
        &ImageQuery::default(),
        &HeaderMap::new(),
        true,
        (policy, after_ttl),
    )
    .await;
    assert_eq!(svg_resp.status(), StatusCode::BAD_REQUEST);

    // 5. SSRF private URL is rejected with 400 before cache lookup.
    let ssrf_resp = serve_external_artwork_url(
        &state,
        principal,
        "http://127.0.0.1/posters/secret.jpg",
        &ImageQuery::default(),
        &HeaderMap::new(),
        true,
        (policy, after_ttl),
    )
    .await;
    assert_eq!(ssrf_resp.status(), StatusCode::BAD_REQUEST);

    // 6. Tight disk budget evicts older fresh cached file and leaves zero .tmp orphans.
    let tight_policy = ExternalArtworkCachePolicy {
        ttl: Duration::from_secs(3600),
        max_bytes: img_other.len() as u64,
    };
    let other_resp = serve_external_artwork_url(
        &state,
        principal,
        "http://posters.example.com/posters/other.jpg",
        &ImageQuery::default(),
        &HeaderMap::new(),
        true,
        (tight_policy, now),
    )
    .await;
    assert_eq!(other_resp.status(), StatusCode::OK);
    let cache_dir = external_artwork_cache_dir(root.path());
    let mut entries = tokio::fs::read_dir(&cache_dir).await.unwrap();
    let mut img_files = 0usize;
    let mut tmp_files = 0usize;
    while let Some(entry) = entries.next_entry().await.unwrap() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".tmp") {
            tmp_files += 1;
        } else if name.ends_with(".img") {
            img_files += 1;
        }
    }
    assert_eq!(
        tmp_files, 0,
        "TempFileGuard must leave zero orphan temp files"
    );
    assert_eq!(img_files, 1, "tight disk budget must evict older entry");

    server.abort();
}
