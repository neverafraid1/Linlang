use emby_db::repo::{items, libraries};
use serde_json::json;
use std::collections::HashSet;
use std::path::Path;

use super::*;
use emby_app::indexing::planner::needs_metadata_or_artwork_with_plan;
use emby_app::indexing::source::*;
use emby_app::indexing::*;
use emby_app::workers::*;
use emby_core::concurrency::wait_for_shutdown;
use emby_core::library_options::library_option_bool;
use emby_library::hierarchy::*;
use emby_library::mount::*;
use emby_library::source::*;
use emby_library::targets::*;
use emby_scanner::naming::*;
use emby_scanner::provider_ids::{movie_release_signature, replace_separator_dots};
use emby_scraping::queue::*;

#[test]
fn redacting_broadcast_writer_redacts_secrets_before_broadcast() -> anyhow::Result<()> {
    use std::io::Write;
    use tracing_subscriber::fmt::MakeWriter;

    let (sender, mut rx) = broadcast::channel(4);
    let tx = Arc::new(sender);
    let make_writer = RedactingMakeWriter::new(BroadcastMakeWriter { tx });
    {
        let mut writer = make_writer.make_writer();
        writer.write_all(b"postgres://u:pa")?;
        writer.write_all(b"ss@host/db X-Emby-Token: sec")?;
        writer.write_all(b"ret123\n")?;
    }

    assert_eq!(
        rx.try_recv()?,
        "postgres://***@host/db X-Emby-Token: [REDACTED]"
    );
    assert!(rx.is_empty());
    Ok(())
}

#[test]
fn tracing_fanout_preserves_other_sinks_on_write_failure() -> anyhow::Result<()> {
    use std::io::Write;
    use tracing_subscriber::fmt::{MakeWriter, writer::MakeWriterExt};

    struct Broken;
    impl Write for Broken {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::BrokenPipe.into())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let (first, mut file) = broadcast::channel(4);
    let (second, mut live) = broadcast::channel(4);
    let sinks = (|| Broken)
        .and(BroadcastMakeWriter {
            tx: Arc::new(first),
        })
        .and(BroadcastMakeWriter {
            tx: Arc::new(second),
        });
    {
        let make = RedactingMakeWriter::new(sinks);
        let mut writer = make.make_writer();
        writer.write_all(b"2026-12-30T12:34:56Z INFO Authoriza")?;
        assert!(writer.write_all(b"tion: Bearer private\n").is_err());
    }
    let expected = "2026-12-30T12:34:56Z INFO Authorization: Bearer [REDACTED]";
    assert_eq!(file.try_recv()?, expected);
    assert_eq!(live.try_recv()?, expected);
    assert!(file.is_empty() && live.is_empty());
    Ok(())
}

#[test]
fn broadcast_line_writer_bounds_oversized_messages() -> anyhow::Result<()> {
    use std::io::Write;
    use tracing_subscriber::fmt::MakeWriter;

    let (sender, mut rx) = broadcast::channel(4);
    let tx = Arc::new(sender);
    let make_writer = RedactingMakeWriter::new(BroadcastMakeWriter { tx });
    {
        let mut writer = make_writer.make_writer();
        writer.write_all(&vec![b'x'; 300 * 1024])?;
        writer.write_all(b" api_key=secret_tail\n")?;
    }

    let line = rx.try_recv()?;
    assert!(!line.contains("secret_tail"));
    assert!(line.len() <= MAX_BROADCAST_LINE_BYTES);
    assert!(line.ends_with(" ... [truncated]"));
    assert_eq!(line.matches("[truncated]").count(), 1);
    assert!(rx.is_empty());
    Ok(())
}

#[test]
fn orphaned_image_prune_keeps_references_and_rendered_variants() {
    let cache_dir = cache_test_path("image-prune");
    let images = cache_dir.join("images");
    let blobs = images.join("blobs").join("aa");
    let rendered = images.join("rendered");
    std::fs::create_dir_all(&blobs).unwrap();
    std::fs::create_dir_all(&rendered).unwrap();
    let referenced = blobs.join("referenced.jpg");
    let orphaned = blobs.join("orphaned.jpg");
    let in_flight = blobs.join(".pending.tmp");
    let rendered_variant = rendered.join("variant.jpg");
    std::fs::write(&referenced, b"keep").unwrap();
    std::fs::write(&orphaned, b"remove").unwrap();
    std::fs::write(&in_flight, b"in flight").unwrap();
    std::fs::write(&rendered_variant, b"separate policy").unwrap();

    let live = HashSet::from([referenced.clone()]);
    let result = prune_orphaned_image_cache(&cache_dir, &live, Duration::ZERO).unwrap();

    assert_eq!(result, (1, 6));
    assert!(referenced.exists());
    assert!(!orphaned.exists());
    assert!(in_flight.exists());
    assert!(rendered_variant.exists());
    std::fs::remove_dir_all(cache_dir).unwrap();
}

fn scheduled_refresh() -> (
    ScheduledRefresh,
    tokio::sync::oneshot::Receiver<Result<(), String>>,
) {
    let (completion, receiver) = tokio::sync::oneshot::channel();
    let refresh = ScheduledRefresh {
        cancel_rx: watch::channel(false).1,
        completion,
    };
    (refresh, receiver)
}

#[tokio::test]
async fn global_scan_request_coalesces_pending_library_scans() {
    let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
    let first = 10_i64;
    let second = 11_i64;

    queue_scan_request(&pending, Some(first), None).await;
    queue_scan_request(&pending, Some(first), None).await;
    queue_scan_request(&pending, Some(second), None).await;
    let (refresh, _receiver) = scheduled_refresh();
    queue_scan_request(&pending, None, Some(refresh)).await;
    queue_scan_request(&pending, None, None).await;
    queue_scan_request(&pending, Some(first), None).await;

    let request = take_scan_request(&pending).await.unwrap();
    assert_eq!(request.library_id, None);
    assert!(request.refresh.is_some());
    assert!(take_scan_request(&pending).await.is_none());
}

#[tokio::test]
async fn global_and_library_scans_keep_the_same_sidecars_in_either_order() {
    for global_first in [true, false] {
        let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
        let (refresh, _receiver) = scheduled_refresh();
        let mut refresh = Some(refresh);
        if global_first {
            queue_scan_request(&pending, None, refresh.take()).await;
        }
        let changed = [
            PathBuf::from("/movies/Film/movie.nfo"),
            PathBuf::from("/series/Show/poster.jpg"),
        ];
        for (id, path) in [10, 11].into_iter().zip(&changed) {
            queue_incremental_scan_request(&pending, id, path.clone()).await;
            queue_scan_request(&pending, Some(id), None).await;
        }
        if !global_first {
            queue_scan_request(&pending, None, refresh).await;
        }
        let request = take_scan_request(&pending).await.unwrap();
        assert_eq!(request.library_id, None);
        assert!(request.refresh.is_some());
        assert!(request.incremental_paths.is_none());
        assert_eq!(request.changed_sidecars, HashSet::from(changed));
        assert!(take_scan_request(&pending).await.is_none());
    }
}

#[tokio::test]
async fn incremental_scan_requests_merge_paths_until_a_full_refresh_arrives() {
    let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
    let library_id = 10_i64;
    let first_path = PathBuf::from("/media/tv/Show/Season 01/Episode 01.mkv");
    let second_path = PathBuf::from("/media/tv/Show/Season 01/poster.jpg");

    queue_incremental_scan_request(&pending, library_id, first_path.clone()).await;
    queue_incremental_scan_request(&pending, library_id, second_path.clone()).await;
    let request = take_scan_request(&pending).await.unwrap();
    assert_eq!(request.library_id, Some(library_id));
    assert_eq!(
        request.incremental_paths.unwrap(),
        std::collections::HashSet::from([first_path, second_path])
    );

    queue_incremental_scan_request(
        &pending,
        library_id,
        PathBuf::from("/media/tv/Show/Season 01/Episode 02.mkv"),
    )
    .await;
    queue_scan_request(&pending, Some(library_id), None).await;
    let request = take_scan_request(&pending).await.unwrap();
    assert_eq!(request.library_id, Some(library_id));
    assert!(request.incremental_paths.is_none());
}

#[tokio::test]
async fn incremental_scan_paths_use_containing_directories_and_collapse_nested_work() {
    let roots = vec![PathBuf::from("/media/tv"), PathBuf::from("/media/movies")];
    let changes = std::collections::HashSet::from([
        PathBuf::from("/media/tv/Example Show/Season 01/Episode 01.mkv"),
        PathBuf::from("/media/tv/Example Show/Season 01/poster.jpg"),
        PathBuf::from("/media/tv/Example Show/Season 02/Episode 01.mkv"),
        PathBuf::from("/media/movies/Example Movie/Example Movie.mkv"),
        PathBuf::from("/elsewhere/ignored.mkv"),
    ]);

    assert_eq!(
        incremental_scan_paths_async(&roots, &changes).await,
        vec![
            PathBuf::from("/media/movies/Example Movie"),
            PathBuf::from("/media/tv/Example Show/Season 01"),
            PathBuf::from("/media/tv/Example Show/Season 02"),
        ]
    );
}

#[tokio::test]
async fn incremental_scan_paths_keeps_existing_directory_instead_of_climbing_to_root() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("Movies");
    let new_movie_dir = root.join("Inception (2010)");
    std::fs::create_dir_all(&new_movie_dir).unwrap();

    let changes = std::collections::HashSet::from([new_movie_dir.clone()]);
    assert_eq!(
        incremental_scan_paths_async(&[root], &changes).await,
        vec![new_movie_dir]
    );
}

#[tokio::test]
async fn bulk_episodes_in_same_season_dir_do_not_overflow_into_full_scan() {
    let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
    let library_id = 10_i64;

    // 25 episodes * 4 files (mkv + nfo + jpg + srt) = 100 files in ONE season directory.
    for ep in 1..=25 {
        for suffix in ["mkv", "nfo", "jpg", "srt"] {
            queue_incremental_scan_request(
                &pending,
                library_id,
                PathBuf::from(format!("/media/tv/ShowA/Season 01/S01E{ep:02}.{suffix}")),
            )
            .await;
        }
    }

    let request = take_scan_request(&pending).await.unwrap();
    assert_eq!(request.library_id, Some(library_id));
    let paths = request
        .incremental_paths
        .expect("100 files in one season dir must NOT degrade to full-library scan");
    assert_eq!(
        paths,
        std::collections::HashSet::from([PathBuf::from("/media/tv/ShowA/Season 01")])
    );
}

#[tokio::test]
async fn root_level_file_resolves_to_shallow_target_and_vanished_subdir_does_not_climb_to_root() {
    use emby_scanner::scanner::ScanTarget;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("Movies");
    let nested_dir = root.join("NestedMovie");
    std::fs::create_dir_all(&nested_dir).unwrap();
    let root_file = root.join("LooseMovie.mkv");
    std::fs::write(&root_file, b"video").unwrap();

    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    // 1. File directly under library root -> ShallowDir (never recursive full-library scan!)
    let targets = incremental_scan_targets_async(
        std::slice::from_ref(&root),
        &std::collections::HashSet::from([root_file]),
        &protection,
    )
    .await;
    assert_eq!(targets, vec![ScanTarget::ShallowDir(root.clone())]);

    // 2. Vanished subdirectory under existing library root -> empty (must NOT climb to root!)
    let vanished_dir = root.join("VanishedDuringDebounce");
    let targets = incremental_scan_targets_async(
        std::slice::from_ref(&root),
        &std::collections::HashSet::from([vanished_dir]),
        &protection,
    )
    .await;
    assert!(
        targets.is_empty(),
        "vanished subdirectory must not climb up to library root: {targets:?}"
    );
}

#[tokio::test]
async fn incremental_targets_keep_healthy_siblings_during_backoff() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let blocked = temp.path().join("blocked");
    let healthy = temp.path().join("healthy");
    let roots = [blocked.clone(), healthy.clone()];
    let mut changes = HashSet::new();
    for root in &roots {
        tokio::fs::create_dir(root).await?;
        let file = root.join("video.mkv");
        tokio::fs::write(&file, b"video").await?;
        changes.insert(file);
    }
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let timeout = async { Err::<(), _>(std::io::Error::from(std::io::ErrorKind::TimedOut)) };
    assert!(
        probe_with_backoff(&protection, &blocked, &blocked, timeout)
            .await
            .is_err()
    );
    let skipped = probe_with_backoff::<()>(&protection, &blocked, &blocked, async {
        panic!("backed-off probe polled")
    })
    .await;
    assert_eq!(skipped.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
    let targets = incremental_scan_targets_async(&roots, &changes, &protection).await;
    assert_eq!(
        targets,
        vec![emby_scanner::scanner::ScanTarget::ShallowDir(healthy)]
    );
    Ok(())
}

#[tokio::test]
async fn overflow_over_64_distinct_dirs_splits_into_incremental_batches_instead_of_full_scan() {
    let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
    let library_id = 10_i64;

    for idx in 0..80 {
        queue_incremental_scan_request(
            &pending,
            library_id,
            PathBuf::from(format!("/media/Movies/Movie{idx:03}/Movie{idx:03}.mkv")),
        )
        .await;
    }

    let mut total_paths = 0usize;
    let mut batches = 0usize;
    while let Some(req) = take_scan_request(&pending).await {
        let paths = req
            .incremental_paths
            .expect("burst of >64 dirs must split into incremental batches, never full scan");
        assert!(paths.len() <= MAX_INCREMENTAL_SCAN_PATHS);
        total_paths += paths.len();
        batches += 1;
    }
    assert!(batches >= 2);
    assert_eq!(total_paths, 80);
}

#[test]
fn incremental_scan_skips_remote_rescrape_of_untouched_existing_items_but_imports_new_local_sidecars()
 {
    // Untouched unmatchable extra (no local NFO) or no-still episode (no local art):
    // incremental scan must NOT re-trigger remote TMDB scraping.
    assert!(!existing_item_needs_metadata_refresh(
        true, true, false, false, false, false
    ));
    assert!(!existing_item_needs_metadata_refresh(
        true, false, true, false, false, false
    ));
    assert!(!existing_item_needs_metadata_refresh(
        true, false, false, true, false, false
    ));

    // Newly dropped local NFO or local artwork sidecar on incremental scan MUST be imported.
    assert!(existing_item_needs_metadata_refresh(
        true, true, false, false, true, false
    ));
    assert!(existing_item_needs_metadata_refresh(
        true, false, true, false, false, true
    ));

    // Full/manual scan still retries remote metadata/images/TVDB crosswalk.
    assert!(existing_item_needs_metadata_refresh(
        false, true, false, false, false, false
    ));
    assert!(existing_item_needs_metadata_refresh(
        false, false, true, false, false, false
    ));
    assert!(existing_item_needs_metadata_refresh(
        false, false, false, true, false, false
    ));
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn incremental_scan_paths_accepts_private_var_watcher_events() {
    let configured_root = PathBuf::from("/var");
    let canonical_root = std::fs::canonicalize(&configured_root).unwrap();
    if canonical_root == configured_root {
        return;
    }
    let changed_path = canonical_root
        .join("linlang-watcher-alias")
        .join("Episode 01.mkv");
    let changes = std::collections::HashSet::from([changed_path]);

    assert_eq!(
        incremental_scan_paths_async(&[configured_root], &changes).await,
        vec![PathBuf::from("/var/linlang-watcher-alias")]
    );
}

#[test]
fn parses_episode_filename_with_year() {
    let parsed = parse_episode_name(
        "DOTA： Dragon's Blood.2021.S01E02.1080p.WEB-DL.DV.HDR.H.264.24fps-PALEALE",
    )
    .expect("episode filename should parse");

    assert_eq!(parsed.series_name, "DOTA： Dragon's Blood");
    assert_eq!(parsed.year, Some(2021));
    assert_eq!(parsed.season_number, Some(1));
    assert_eq!(parsed.episode_number, Some(2));
    assert_eq!(parsed.episode_title, None);
}

#[test]
fn parses_episode_filename_with_title_tail() {
    let parsed = parse_episode_name("Example Show S02E07 The Test").unwrap();

    assert_eq!(parsed.series_name, "Example Show");
    assert_eq!(parsed.year, None);
    assert_eq!(parsed.season_number, Some(2));
    assert_eq!(parsed.episode_number, Some(7));
    assert_eq!(parsed.episode_title.as_deref(), Some("The Test"));
}

#[test]
fn preserves_decimal_dots_in_media_titles_and_release_signatures() {
    let parsed = parse_episode_name("0.5的男人.S01E01.1080p.WEB-DL").unwrap();
    assert_eq!(parsed.series_name, "0.5的男人");
    assert_eq!(parsed.season_number, Some(1));
    assert_eq!(parsed.episode_number, Some(1));

    assert_eq!(normalize_media_title("0.5的男人"), "0.5的男人");
    assert_eq!(
        normalize_media_title("99.9.刑事专业律师"),
        "99.9 刑事专业律师"
    );
    assert_eq!(normalize_media_title("The.Matrix"), "The Matrix");
    assert_eq!(
        movie_release_signature("0.5的男人.2023.1080p.WEB-DL"),
        ("0.5的男人".to_string(), Some(2023))
    );
    assert_eq!(
        replace_separator_dots("1917.2019.2160p.WEB-DL"),
        "1917 2019 2160p WEB-DL"
    );
    assert_eq!(
        movie_release_signature("2.0 (2018) 2160p"),
        ("2.0".to_string(), Some(2018))
    );
}

#[test]
fn parses_episode_filename_with_ep_marker_and_trailing_year() {
    let parsed =
        parse_episode_name("All.Creatures.Great.and.Small.S01EP05.2020.1080p.BluRay.x264.DTS-ADE")
            .expect("SxxEPxx episode filename should parse");

    assert_eq!(parsed.series_name, "All Creatures Great and Small");
    assert_eq!(parsed.year, Some(2020));
    assert_eq!(parsed.season_number, Some(1));
    assert_eq!(parsed.episode_number, Some(5));
    assert_eq!(parsed.episode_title, None);
}

#[test]
fn derives_series_name_from_parent_for_bare_episode_filename() {
    let parsed = parse_episode_name_for_path(
        "S01E02",
        Path::new("/media/tv/Sex Education (2019)/Season 1/S01E02.strm"),
        &[],
    );
    assert_eq!(parsed.series_name, "Sex Education");
    assert_eq!(parsed.year, Some(2019));
    assert_eq!(parsed.season_number, Some(1));
    assert_eq!(parsed.episode_number, Some(2));
}

#[test]
fn season_directory_is_the_stable_series_identity() {
    let parsed = parse_episode_name_for_path(
        "Invincible.S03E01.Youre.Not.Laughing.Now.1080p.WEB-DL",
        Path::new(
            "/media/tv/无敌少侠 (2021)/Season 3/Invincible.S03E01.Youre.Not.Laughing.Now.strm",
        ),
        &[],
    );

    assert_eq!(parsed.series_name, "无敌少侠");
    assert_eq!(parsed.series_search_name, "Invincible");
    assert_eq!(parsed.year, Some(2021));
    assert_eq!(parsed.season_number, Some(3));
    assert_eq!(parsed.episode_number, Some(1));
}

#[test]
fn scan_cache_distinguishes_same_title_series_by_year() {
    let older = parse_episode_name_for_path(
        "Romance.S01E01.1991.WEB-DL",
        Path::new("/media/tv/东京爱情故事 (1991)/Season 1/episode.strm"),
        &[],
    );
    let newer = parse_episode_name_for_path(
        "Romance.S01E01.2020.WEB-DL",
        Path::new("/media/tv/东京爱情故事 (2020)/Season 1/episode.strm"),
        &[],
    );

    assert_ne!(series_scan_key(&older), series_scan_key(&newer));
}

#[test]
fn scan_cache_distinguishes_same_name_folders_with_distinct_provider_tags() {
    let library_paths = [PathBuf::from("/media/tv")];
    let uk = parse_episode_name_for_path(
        "S01E01",
        Path::new("/media/tv/The Office [tmdbid-100]/Season 1/S01E01.mkv"),
        &library_paths,
    );
    let us = parse_episode_name_for_path(
        "S01E01",
        Path::new("/media/tv/The Office [tmdbid-200]/Season 1/S01E01.mkv"),
        &library_paths,
    );

    assert_ne!(series_scan_key(&uk), series_scan_key(&us));
}

#[test]
fn flat_and_release_bundle_layouts_use_the_show_directory() {
    let library_paths = [PathBuf::from("/media/tv")];
    let flat = parse_episode_name_for_path(
        "Breaking.the.Shadows.S01E01.2025.2160p.WEB-DL",
        Path::new("/media/tv/乌云之上 (2025)/Breaking.the.Shadows.S01E01.2025.2160p.strm"),
        &library_paths,
    );
    assert_eq!(flat.series_name, "乌云之上");
    assert_eq!(flat.series_search_name, "Breaking the Shadows");
    assert_eq!(flat.year, Some(2025));

    let bundled = parse_episode_name_for_path(
        "The.Mandalorian.S03E02.2160p.WEB-DL",
        Path::new(
            "/media/tv/曼达洛人 (2019)/The.Mandalorian.S03.2160p.WEB-DL/The.Mandalorian.S03E02.strm",
        ),
        &library_paths,
    );
    assert_eq!(bundled.series_name, "曼达洛人");
    assert_eq!(bundled.series_search_name, "The Mandalorian");
    assert_eq!(bundled.year, Some(2019));
    assert_eq!(bundled.season_number, Some(3));

    let loose = parse_episode_name_for_path(
        "Loose.Show.S01E03.2024.WEB-DL",
        Path::new("/media/tv/Loose.Show.S01E03.2024.WEB-DL.strm"),
        &library_paths,
    );
    assert_eq!(loose.series_name, "Loose Show");
}

#[test]
fn parses_wide_and_separated_episode_coordinates_without_truncation() {
    let high_season = parse_episode_name("百家讲坛：专题集 - S425E01").unwrap();
    assert_eq!(high_season.series_name, "百家讲坛：专题集");
    assert_eq!(high_season.season_number, Some(425));
    assert_eq!(high_season.episode_number, Some(1));

    let high_episode = parse_episode_name("海贼王 One Piece 1999 S22E1091").unwrap();
    assert_eq!(high_episode.season_number, Some(22));
    assert_eq!(high_episode.episode_number, Some(1091));

    let separated =
        parse_episode_name("DOTA.Dragons.Blood.S02.E05.2022.1080p.NF.WEB-DL.x264.DDP5.1-ADWeb")
            .unwrap();
    assert_eq!(separated.series_name, "DOTA Dragons Blood");
    assert_eq!(separated.season_number, Some(2));
    assert_eq!(separated.episode_number, Some(5));
    assert_eq!(separated.year, Some(2022));
}

#[test]
fn derives_episode_coordinates_from_season_directory_conventions() {
    let cases = [
        (
            "S03E08.1080p.VINEnc",
            "/media/tv/DOTA：龙之血 (2021)/Season 3/S03E08.1080p.VINEnc.strm",
            "DOTA：龙之血",
            Some(2021),
            3,
            8,
        ),
        (
            "Pleasant Goat and Big Big Wolf 2005 E044 WEB-DL 720p H264 AAC-Pomelo",
            "/media/tv/喜羊羊与灰太狼 (2005)/Season 1/Pleasant.strm",
            "喜羊羊与灰太狼",
            Some(2005),
            1,
            44,
        ),
        (
            "龙珠Z Dragon Ball Z BDRip 1080P EP053_chs_cht",
            "/media/tv/龙珠Z (1989)/Season 1/Dragon Ball Z.strm",
            "龙珠Z",
            Some(1989),
            1,
            53,
        ),
        (
            "[SubsPlease] One Piece - 1110 (1080p) [B66CAB32]",
            "/media/tv/航海王 (1999)/Season 1/One Piece.strm",
            "航海王",
            Some(1999),
            1,
            1110,
        ),
        (
            "[VCB-Studio] Emiya-san Chi no Kyou no Gohan [01][Ma10p_1080p]",
            "/media/tv/卫宫家今天的饭 (2017)/Season 1/Emiya.strm",
            "卫宫家今天的饭",
            Some(2017),
            1,
            1,
        ),
        (
            "05「人人本着正义之名」",
            "/media/tv/末日时在做什么？有没有空？可以来拯救吗？ (2017)/Season 1/05.strm",
            "末日时在做什么？有没有空？可以来拯救吗？",
            Some(2017),
            1,
            5,
        ),
        (
            "不白吃的食神之旅 第8集 何嬢的毛血旺-帧绮映画 4K",
            "/media/tv/不白吃的食神之旅 (2021)/Season 1/episode.strm",
            "不白吃的食神之旅",
            Some(2021),
            1,
            8,
        ),
        (
            "S06E12.1080p.WEB-DL.H265.AAC",
            "/media/tv/贝肯熊（2006）{tmdb-7011}/Season06/episode.strm",
            "贝肯熊",
            Some(2006),
            6,
            12,
        ),
    ];

    for (stem, path, series, year, season, episode) in cases {
        let parsed = parse_episode_name_for_path(stem, Path::new(path), &[]);
        assert_eq!(parsed.series_name, series, "stem: {stem}");
        assert_eq!(parsed.year, year, "stem: {stem}");
        assert_eq!(parsed.season_number, Some(season), "stem: {stem}");
        assert_eq!(parsed.episode_number, Some(episode), "stem: {stem}");
    }
}

#[test]
fn chinese_season_folder_extracts_season_number_and_enables_contextual_episode_parsing() {
    let lib = [std::path::PathBuf::from("/media/tv")];
    for (stem, path, expected_season, expected_episode) in [
        (
            "第01集",
            "/media/tv/权力的游戏 (2011)/第2季/第01集.mkv",
            2,
            1,
        ),
        (
            "权力的游戏 - 05",
            "/media/tv/权力的游戏 (2011)/第二季/权力的游戏 - 05.mkv",
            2,
            5,
        ),
        (
            "[03]",
            "/media/tv/权力的游戏 (2011)/第十二季/[03].mkv",
            12,
            3,
        ),
    ] {
        let parsed = parse_episode_name_for_path(stem, Path::new(path), &lib);
        assert_eq!(parsed.series_name, "权力的游戏", "path: {path}");
        assert_eq!(parsed.season_number, Some(expected_season), "path: {path}");
        assert_eq!(
            parsed.episode_number,
            Some(expected_episode),
            "path: {path}"
        );
    }
}

#[test]
fn hierarchy_item_queues_artwork_refresh_for_scraped_season_missing_primary() {
    let scraped_season = HierarchyItem {
        id: 100,
        version_path: None,
        catalog_changed: false,
        needs_scrape: false,
        force_title_search: false,
        display_name: Some("Season 1".into()),
        image_tags: serde_json::json!({}),
        backdrop_image_tags: serde_json::json!([]),
        has_provider_ids: true,
    };
    let lib_opts = serde_json::json!({
        "TypeOptions": [{
            "Type": "Season",
            "ImageFetchers": ["TheMovieDb"],
            "ImageFetcherOrder": ["TheMovieDb"]
        }]
    });
    let scrape_plan = emby_scraping::LibraryScrapePlan::from_library_options(&lib_opts).unwrap();
    // Full scan queues missing remote Primary artwork; incremental scan queues
    // when local season poster arrives.
    assert!(needs_metadata_or_artwork_with_plan(
        &scraped_season,
        "Season",
        &scrape_plan,
        &[],
        false
    ));
    assert!(!needs_metadata_or_artwork_with_plan(
        &scraped_season,
        "Season",
        &scrape_plan,
        &[],
        true
    ));
    assert!(needs_metadata_or_artwork_with_plan(
        &scraped_season,
        "Season",
        &scrape_plan,
        &[std::path::PathBuf::from(
            "/media/tv/Show/Season 1/poster.jpg"
        )],
        true,
    ));
}

#[test]
fn date_encoded_episode_does_not_become_a_truncated_index() {
    let stem = "爸爸去哪儿.第3季.Dad.Where.Are.We.Going.S03E20151009.2015.1080p";
    let parsed = parse_episode_name_for_path(
        stem,
        Path::new("/media/tv/爸爸去哪儿 (2013)/Season 3/episode.strm"),
        &[],
    );

    assert_eq!(parsed.series_name, "爸爸去哪儿");
    assert_eq!(parsed.year, Some(2013));
    assert_eq!(parsed.season_number, Some(3));
    assert_eq!(parsed.episode_number, None);
}

#[test]
fn url_escaped_strm_filename_is_decoded_for_title_parsing_only() {
    let raw = "%E6%B3%95%E5%9B%BD%E8%B4%A9%E6%AF%92%E7%BD%91%20%281971%29";

    assert_eq!(strm_display_file_stem(raw, true), "法国贩毒网 (1971)");
    assert_eq!(strm_display_file_stem(raw, false), raw);
    assert_eq!(
        parse_media_name(&strm_display_file_stem(raw, true)),
        ("法国贩毒网".into(), Some(1971))
    );
}

#[test]
fn movie_folder_context_groups_year_named_movie_directories() {
    let library_root = PathBuf::from("/media/movies");
    let movie_path = PathBuf::from("/media/movies/Train to Busan (2016)/Train to Busan 2160p.strm");
    let context = movie_folder_context(
        &movie_path,
        std::slice::from_ref(&library_root),
        "Train to Busan 2160p",
    )
    .expect("year-named movie folder should create a source group");

    assert_eq!(context.name, "Train to Busan");
    assert_eq!(context.year, Some(2016));
    assert_eq!(context.source_group, "/media/movies/Train to Busan (2016)");
    assert!(
        movie_folder_context(
            &library_root.join("Loose Movie (2016).strm"),
            std::slice::from_ref(&library_root),
            "Loose Movie (2016)",
        )
        .is_none()
    );
    assert!(
        movie_folder_context(
            &library_root.join("Unstructured").join("movie.strm"),
            std::slice::from_ref(&library_root),
            "movie",
        )
        .is_none()
    );
}

#[test]
fn malformed_delete_settings_do_not_disable_mount_protection() -> anyhow::Result<()> {
    let paths = json!(["/media"]);
    let policy = LibraryDeletePolicy::parse(&json!({}), &paths)?;
    assert!(!policy.allow_mass_delete && policy.sentinel.is_none());
    for options in [
        json!(null),
        json!({"LinlangAllowMassDelete":"true"}),
        json!({"LinlangMountSentinelFile":false}),
        json!({"LinlangMountSentinelFile":" "}),
        json!({"LinlangMountSentinelFile":"../ready"}),
        json!({"LinlangMountSentinelFile":"ready/"}),
    ] {
        assert!(LibraryDeletePolicy::parse(&options, &paths).is_err());
    }
    assert!(LibraryDeletePolicy::parse(&json!({}), &json!(["/media", null])).is_err());
    Ok(())
}

#[test]
fn loose_versions_require_matching_release_and_directory() {
    let group = |stem| loose_release_group(Path::new("/movies/file.mkv"), stem);
    let first = group("甲.1080p");
    assert!(first.is_some());
    assert_eq!(first, group("甲.2160p"));
    assert_ne!(first, group("乙.2160p"));
    assert_ne!(
        first,
        loose_release_group(Path::new("/other/file.mkv"), "甲.2160p")
    );
    assert_ne!(group("Film.1970.1080p"), group("Film.2020.2160p"));
    assert_ne!(group("Film [tmdb-1]"), group("Film [tmdb-2]"));
    assert_ne!(group("Show.S01E01.1080p"), group("Show.S01E02.1080p"));
    assert_eq!(group("Show.S01E01.1080p"), group("Show.S01E01.4K"));
    assert!(group("Film.CD1.1080p").is_none());
}

#[test]
fn movie_folder_context_rejects_a_different_release_in_the_same_directory() {
    let library_root = PathBuf::from("/media/movies");
    let movie_path = library_root
        .join("Evan Almighty (2007)")
        .join("Bruce.Almighty.2003.BluRay.1080p.mkv");

    assert!(
        movie_folder_context(
            &movie_path,
            std::slice::from_ref(&library_root),
            "Bruce.Almighty.2003.BluRay.1080p",
        )
        .is_none()
    );
}

#[test]
fn movie_folder_context_uses_single_stream_bdmv_package_identity() {
    let library_root = PathBuf::from("/media/movies");
    let movie_path = library_root
        .join("Elemental（2023）{tmdb-976573}")
        .join("BDMV")
        .join("STREAM")
        .join("00800.strm");

    let context = movie_folder_context(&movie_path, std::slice::from_ref(&library_root), "00800")
        .expect("single-stream BDMV should inherit its package identity");

    assert_eq!(context.name, "Elemental");
    assert_eq!(context.year, Some(2023));
    assert_eq!(
        context.source_group,
        "/media/movies/Elemental（2023）{tmdb-976573}"
    );
}

#[test]
fn post_scan_automation_defaults_and_limits_are_stable() {
    let options = serde_json::json!({});
    assert!(!library_option_bool(
        &options,
        "LinlangExtractMediaInfoDuringLibraryScan",
        false,
    ));
    assert!(library_option_bool(
        &options,
        "LinlangRefreshMetadataDuringLibraryScan",
        true,
    ));

    let defaults = emby_core::settings::EnhancementConfig::default();
    assert_eq!(defaults.media_info_concurrency, 2);
    assert_eq!(defaults.metadata_scrape_concurrency, 3);
    assert_eq!(defaults.marker_detection_concurrency, 1);
    assert!(!defaults.extract_remote_strm_media_info);
    assert_eq!(defaults.remote_strm_probe_interval_ms, 1000);
    assert!(defaults.prefer_strm_mediainfo_sidecar);

    let clamped_low = emby_core::settings::EnhancementConfig {
        media_info_concurrency: 0,
        metadata_scrape_concurrency: 0,
        marker_detection_concurrency: 0,
        remote_strm_probe_interval_ms: 999_999,
        ..Default::default()
    }
    .sanitized();
    assert_eq!(clamped_low.media_info_concurrency, 1);
    assert_eq!(clamped_low.metadata_scrape_concurrency, 1);
    assert_eq!(clamped_low.marker_detection_concurrency, 1);
    assert_eq!(clamped_low.remote_strm_probe_interval_ms, 60_000);

    let clamped_high = emby_core::settings::EnhancementConfig {
        media_info_concurrency: 99,
        metadata_scrape_concurrency: 99,
        marker_detection_concurrency: 99,
        ..Default::default()
    }
    .sanitized();
    assert_eq!(clamped_high.media_info_concurrency, 16);
    assert_eq!(clamped_high.metadata_scrape_concurrency, 16);
    assert_eq!(clamped_high.marker_detection_concurrency, 4);
}

#[test]
fn large_library_change_omits_item_ids_but_small_changes_remain_precise() {
    let id = 42_i64;
    assert_eq!(library_changed_item_ids(&[id], 1), vec![id.to_string()]);
    assert!(library_changed_item_ids(&[id], MAX_LIBRARY_CHANGED_ITEM_IDS + 1).is_empty());
}

#[test]
fn empty_local_metadata_order_keeps_emby_nfo_default_enabled() {
    assert!(
        emby_scraping::scraper::ScrapeOptions::from_library_options(
            &serde_json::json!({}),
            "Movie"
        )
        .read_local_metadata
    );
    assert!(
        !emby_scraping::scraper::ScrapeOptions::from_library_options(
            &serde_json::json!({
                "DisabledLocalMetadataReaders": ["Nfo"],
                "LocalMetadataReaderOrder": []
            }),
            "Movie",
        )
        .read_local_metadata
    );
}

#[test]
fn movie_missing_tvdb_id_is_requeued_when_tvdb_is_enabled() {
    let options = serde_json::json!({
        "TypeOptions": [{
            "Type": "Movie",
            "MetadataFetchers": ["TheMovieDb", "TheTvDb"]
        }]
    });
    let plan = LibraryScrapePlan::from_library_options(&options).unwrap();
    assert!(plan.item_needs_tvdb_crosswalk(
        "Movie",
        &serde_json::json!({ "Tmdb": "396535", "Imdb": "tt5700672" }),
        true,
    ));
    assert!(!plan.item_needs_tvdb_crosswalk(
        "Movie",
        &serde_json::json!({ "Tmdb": "396535", "Tvdb": "966" }),
        true,
    ));
    let tmdb_only = LibraryScrapePlan::from_library_options(&serde_json::json!({
        "TypeOptions": [{ "Type": "Movie", "MetadataFetchers": ["TheMovieDb"] }]
    }))
    .unwrap();
    assert!(!tmdb_only.item_needs_tvdb_crosswalk(
        "Movie",
        &serde_json::json!({ "Tmdb": "396535" }),
        true,
    ));
}

#[test]
fn background_probe_requires_an_audio_or_video_stream() {
    let subtitle = serde_json::json!({"Type": "Subtitle", "IsExternal": true});
    assert!(media_streams_are_missing(&serde_json::json!([subtitle])));
    assert!(media_streams_are_missing(&serde_json::json!([
        {"Type": "Attachment"}
    ])));
    for kind in ["Video", "Audio"] {
        let streams = serde_json::json!([subtitle, {"Type": kind}]);
        assert!(!media_streams_are_missing(&streams));
    }
}

#[test]
fn remote_strm_media_info_is_deferred_until_playback() {
    let remote = Some("https://example.invalid/video.mkv");
    let local_strm = Some("/media/video.mkv");
    let empty_streams = serde_json::json!([]);
    let populated_streams = serde_json::json!([{"Type": "Video", "Codec": "h264"}]);

    // Default (remote STRM probe off, no sidecar): deferred until playback
    assert!(!media_info_requires_background_probe(
        &empty_streams,
        remote,
        false,
        false,
    ));
    // Remote STRM probe enabled explicitly: eligible for background probe
    assert!(media_info_requires_background_probe(
        &empty_streams,
        remote,
        true,
        false,
    ));
    // Remote STRM probe off, but a sidecar candidate exists: eligible for free sidecar load
    assert!(media_info_requires_background_probe(
        &empty_streams,
        remote,
        false,
        true,
    ));
    // Local STRM target: always eligible when streams are missing
    assert!(media_info_requires_background_probe(
        &empty_streams,
        local_strm,
        false,
        false,
    ));
    // Already probed: never re-probed
    assert!(!media_info_requires_background_probe(
        &populated_streams,
        remote,
        true,
        true,
    ));
}

#[test]
fn strm_target_content_change_ignores_signed_query_token_rotations() {
    use SourceChange::*;
    for (previous, target, expected) in [
        (None, "https://cdn.example/video.mkv", Updated),
        (Some("/video.mkv"), "/video.mkv", Unchanged),
        (
            Some("https://cdn.example/video.mkv?sign=old&exp=100"),
            "https://cdn.example/video.mkv?sign=new&exp=200",
            Updated,
        ),
        (
            Some("https://cdn.example/video.mkv#part1"),
            "https://cdn.example/video.mkv#part2",
            Updated,
        ),
        (
            Some("https://cdn.example/video_1080p.mkv?sign=old"),
            "https://cdn.example/video_4k.mkv?sign=new",
            Replaced,
        ),
        (Some("/film#1.mkv"), "/film#2.mkv", Replaced),
        (Some("/film?sign=1.mkv"), "/film?sign=2.mkv", Replaced),
        (
            Some("https://cdn.test/file?id=1&token=old"),
            "https://cdn.test/file?token=new&id=1",
            Updated,
        ),
        (
            Some("https://cdn.test/file?id=1&token=old"),
            "https://cdn.test/file?id=2&token=new",
            Replaced,
        ),
        (
            Some("https://cdn.test/file?resolution=hd"),
            "https://cdn.test/file?resolution=4k",
            Replaced,
        ),
    ] {
        assert_eq!(SourceChange::for_strm(previous, target), expected);
    }
}

#[test]
fn library_scan_probe_guard_honors_per_library_option_and_skip_enrichment() {
    let default_opts = serde_json::json!({});
    let explicit_on = serde_json::json!({ "LinlangExtractMediaInfoDuringLibraryScan": true });
    let explicit_off = serde_json::json!({ "LinlangExtractMediaInfoDuringLibraryScan": false });

    assert!(!should_extract_media_info_during_scan(false, &default_opts));
    assert!(should_extract_media_info_during_scan(false, &explicit_on));
    assert!(!should_extract_media_info_during_scan(false, &explicit_off));
    assert!(!should_extract_media_info_during_scan(true, &explicit_on));
}

#[test]
fn reconcile_delete_protection_blocks_detached_empty_mounts_and_mass_deletes() {
    // A small populated root may shrink but must not disappear.
    assert!(evaluate_reconcile_delete_protection(100, 99, 1, 50, 101, false).is_err());
    assert!(evaluate_reconcile_delete_protection(100, 99, 1, 1_000_001, 20, false).is_err());
    assert!(evaluate_reconcile_delete_protection(0, 0, 0, 50, 20, false).is_ok());
    assert!(evaluate_reconcile_delete_protection(1, 0, 1, 50, 20, false).is_err());
    assert!(evaluate_reconcile_delete_protection(10, 0, 10, 50, 20, false).is_err());
    assert!(evaluate_reconcile_delete_protection(10, 1, 9, 50, 20, false).is_ok());
    // Populated library scanning 0 files is blocked immediately.
    assert!(evaluate_reconcile_delete_protection(500, 0, 500, 50, 20, false).is_err());
    // Normal incremental removals within ratio pass.
    assert!(evaluate_reconcile_delete_protection(1000, 950, 50, 50, 20, false).is_ok());
    assert!(evaluate_reconcile_delete_protection(1000, 800, 200, 50, 20, false).is_ok());
    // Removing more than 20% trips the fuse.
    assert!(evaluate_reconcile_delete_protection(1000, 799, 201, 50, 20, false).is_err());
    // Explicit override allows intentional bulk purge.
    assert!(evaluate_reconcile_delete_protection(1000, 0, 1000, 50, 20, true).is_ok());
    assert!(evaluate_reconcile_delete_protection(1000, 100, 900, 50, 100, false).is_ok());
    assert!(evaluate_reconcile_delete_protection(10, 0, 10, 50, 100, false).is_err());
    assert!(evaluate_reconcile_delete_protection(100, 99, 1, 50, 0, false).is_err());
}

#[test]
fn root_inventory_blocks_minority_mount_loss_and_partial_root_overrun() {
    let now = std::time::Instant::now();
    let roots = [PathBuf::from("/movies"), PathBuf::from("/movies/cloud")];
    for (local, remote, lost) in [(90, 10, 10), (50, 50, 11), (50, 50, 10)] {
        let mut indexed = mount_movie_paths(&roots[0], local);
        indexed.extend(mount_movie_paths(&roots[1], remote));
        let discovered: Vec<_> = indexed[..100 - lost]
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        let mut inventory = RootInventory::from_discovery(&roots, &discovered);
        for (i, path) in indexed.iter().enumerate() {
            RootInventory::observe_indexed(&mut inventory, path, i >= discovered.len());
        }
        assert_eq!(inventory[0].existing, 100);
        assert_eq!(inventory[1].existing, remote);
        assert_eq!(inventory[1].discovered, remote - lost);
        let mut breaker = RealtimeDeleteCircuitBreaker::new();
        assert!(
            breaker
                .check_next_delete(1, 100, lost, 50, 20, false, now)
                .is_ok()
        );
        let blocked = breaker.check_roots(1, &inventory, 50, 20, now).is_err();
        assert_eq!(blocked, remote == 10 || lost > 10);
        assert_eq!(breaker.is_tripped(1, now), blocked);
    }
}

#[tokio::test]
async fn nested_mount_requires_its_own_sentinel_and_media() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let parent = temp.path();
    let nested = parent.join("Cloud");
    tokio::fs::create_dir_all(nested.join("empty")).await?;
    let roots = configured_library_root_paths(&json!([nested, parent, nested]));
    assert_eq!(roots, [parent.to_path_buf(), nested.clone()]);
    let sentinel = ".linlang-mount-ok";
    tokio::fs::write(parent.join(sentinel), b"ok").await?;
    let failure = check_library_mount_health(&roots, Some(sentinel))
        .await
        .unwrap_err();
    assert!(failure.contains("Cloud"));
    tokio::fs::write(nested.join(sentinel), b"ok").await?;
    assert!(
        check_library_mount_health(&roots, Some(sentinel))
            .await
            .is_ok()
    );
    let options = discovery_options(&json!({}));
    assert!(!root_contains_media(&nested, &options).await?);
    tokio::fs::write(nested.join("empty/movie.mkv"), b"video").await?;
    assert!(root_contains_media(&nested, &options).await?);
    Ok(())
}

#[tokio::test]
async fn root_probe_only_counts_discoverable_media() -> anyhow::Result<()> {
    let temp = tokio::task::spawn_blocking(tempfile::tempdir).await??;
    let root = temp.path();
    let options = discovery_options(&json!({
        "IgnoreHiddenFiles": true,
        "IgnoreFileExtensions": [" .Mp4 "],
        "SampleIgnoreSize": 8,
    }));
    tokio::fs::create_dir(root.join(".private")).await?;
    tokio::fs::create_dir(root.join("Sample")).await?;
    for name in [
        "ignored.MP4",
        ".hidden.mkv",
        ".private/hidden.mkv",
        "movie-sample.mkv",
        "Sample/clip.mkv",
    ] {
        tokio::fs::write(root.join(name), b"tiny").await?;
    }
    assert!(!root_contains_media(root, &options).await?);
    let clip = root.join("Sample/clip.mkv");
    tokio::fs::write(&clip, b"12345678").await?;
    assert!(root_contains_media(root, &options).await?);
    tokio::fs::remove_file(clip).await?;
    tokio::fs::write(root.join("Sample/clip.strm"), b"url").await?;
    assert!(root_contains_media(root, &options).await?);
    Ok(())
}

#[tokio::test]
async fn mount_health_check_validates_roots_and_optional_sentinel() {
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path().to_path_buf();

    assert!(
        check_library_mount_health(std::slice::from_ref(&root), None)
            .await
            .is_ok()
    );
    assert!(
        check_library_mount_health(std::slice::from_ref(&root), Some(".linlang-mount-ok"))
            .await
            .is_err()
    );
    assert!(
        check_library_mount_health(std::slice::from_ref(&root), Some("../escape"))
            .await
            .is_err()
    );

    let sentinel = root.join(".linlang-mount-ok");
    std::fs::create_dir(&sentinel).unwrap();
    let error = check_library_mount_health(std::slice::from_ref(&root), Some(".linlang-mount-ok"))
        .await
        .unwrap_err();
    assert!(error.contains("not a regular file"), "{error}");
    std::fs::remove_dir(&sentinel).unwrap();
    #[cfg(unix)]
    {
        let other = root.join("unrelated");
        std::fs::write(&other, b"ok").unwrap();
        std::os::unix::fs::symlink(&other, &sentinel).unwrap();
        assert!(
            check_library_mount_health(std::slice::from_ref(&root), Some(".linlang-mount-ok"))
                .await
                .is_err()
        );
        std::fs::remove_file(&sentinel).unwrap();
    }
    std::fs::write(sentinel, b"ok").unwrap();
    assert!(
        check_library_mount_health(std::slice::from_ref(&root), Some(".linlang-mount-ok"))
            .await
            .is_ok()
    );

    let missing = root.join("missing-mount");
    assert!(check_library_mount_health(&[missing], None).await.is_err());
}

#[tokio::test]
async fn scanner_traversal_timeout_helper_fails_closed() {
    let probe = std::future::pending::<std::io::Result<bool>>();
    let traversal = probe_path_exists_with_timeout(Duration::from_millis(20), probe);
    let error = tokio::time::timeout(Duration::from_secs(1), traversal)
        .await
        .expect("the traversal probe did not enforce its timeout")
        .expect_err("a stalled traversal probe must not report a missing path");
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
}

#[tokio::test]
async fn probe_symlink_metadata_times_out_fail_closed() {
    let result = run_mount_probe_with_timeout(
        Duration::from_millis(20),
        "test",
        std::future::pending::<std::io::Result<()>>(),
    )
    .await;
    assert!(matches!(result, Err(e) if e.kind() == std::io::ErrorKind::TimedOut));
}

#[test]
fn mount_probe_backoff_blocks_during_cooldown_and_cannot_be_bypassed() {
    let mut backoff = MountProbeBackoff::new();
    let root = Path::new("/mnt/cd2/movies");
    let child = root.join("Drama/Film/movie.mkv");
    let sibling = Path::new("/mnt/cd2/movies-archive/Film/movie.mkv");
    let t0 = std::time::Instant::now();
    let during = t0 + Duration::from_secs(10);
    let after = t0 + Duration::from_secs(31);

    backoff.record_failure(root, t0);
    // The mass-delete override only permits the ratio check to pass.
    assert!(evaluate_reconcile_delete_protection(100, 0, 100, 50, 20, true).is_ok());
    assert!(backoff.is_backed_off(root, during));
    assert!(backoff.is_path_backed_off(&child, during));
    assert!(!backoff.is_path_backed_off(sibling, during));
    assert!(!backoff.is_backed_off(root, after));
    assert!(!backoff.is_path_backed_off(&child, after));

    backoff.record_failure(root, after);
    assert!(backoff.is_backed_off(root, after));
    backoff.reset_root(root);
    assert!(!backoff.is_backed_off(root, after));
    assert!(!backoff.is_path_backed_off(&child, after));
}

#[test]
fn log_retention_resolution_fails_closed_on_db_or_parse_error() {
    use emby_app::workers::{DEFAULT_LOG_RETENTION_DAYS, resolve_log_retention_days};

    assert_eq!(
        resolve_log_retention_days(Ok::<Option<String>, &str>(None)),
        Some(DEFAULT_LOG_RETENTION_DAYS)
    );
    assert_eq!(
        resolve_log_retention_days(Ok::<Option<String>, &str>(Some("90".into()))),
        Some(90)
    );
    assert_eq!(
        resolve_log_retention_days(Ok::<Option<String>, &str>(Some("not-a-number".into()))),
        None
    );
    assert_eq!(
        resolve_log_retention_days(Err("connection pool timed out")),
        None
    );
}

#[tokio::test(start_paused = true)]
async fn network_settings_recover_after_transient_read_failure() -> anyhow::Result<()> {
    let state = shutdown_test_state()?;
    load_runtime_config(
        &state.runtime_config,
        &state.budget,
        &Default::default(),
        false,
    )
    .await;
    let (_stop, shutdown) = watch::channel(false);
    let mut attempts = 0;
    retry_network_settings(shutdown, || {
        attempts += 1;
        let runtime = state.runtime_config.clone();
        let attempt = attempts;
        async move {
            let mut rt = runtime.write().await;
            assert!(rt.discovery_policy().is_err() && rt.outbound_proxy().is_err());
            if attempt == 1 {
                return Err(emby_db::DbError::test_sqlstate("08006").into());
            }
            rt.load_network_services(&std::collections::HashMap::from([
                ("http_proxy".into(), "http://proxy:8888".into()),
                ("discovery_enabled".into(), "false".into()),
            ]))?;
            Ok(())
        }
    })
    .await;
    assert_eq!(attempts, 2);
    let rt = state.runtime_config.read().await;
    assert_eq!(rt.discovery_policy()?, (false, None));
    assert_eq!(rt.outbound_proxy()?, Some("http://proxy:8888"));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn network_settings_stop_retrying_permanent_failures() {
    let (_stop, shutdown) = watch::channel(false);
    let mut attempts = 0;
    retry_network_settings(shutdown, || {
        attempts += 1;
        assert_eq!(attempts, 1);
        std::future::ready(Err(emby_db::DbError::test_sqlstate("42501").into()))
    })
    .await;
    assert_eq!(attempts, 1);
}

#[tokio::test]
async fn interrupted_restore_prevents_first_identity_write() -> anyhow::Result<()> {
    let temp = tokio::task::spawn_blocking(tempfile::tempdir).await??;
    let mut config = server_test_config(temp.path(), String::new());
    config.server_id.clear();
    let backups = temp.path().join("backups");
    tokio::fs::create_dir(&backups).await?;
    tokio::fs::write(backups.join(".restore-in-progress"), b"interrupted").await?;
    let config_dir = config.config_dir.clone();
    let Err(error) = initialize_identity(config).await else {
        anyhow::bail!("startup accepted an interrupted restore");
    };
    assert!(error.contains("Unfinished restore"));
    assert!(!tokio::fs::try_exists(config_dir).await?);
    Ok(())
}

fn server_test_config(data_dir: &Path, database_url: String) -> AppConfig {
    AppConfig {
        database_url,
        database_max_connections: 8,
        server_host: "127.0.0.1".into(),
        server_port: 0,
        ffmpeg_path: PathBuf::from("/usr/bin/ffmpeg"),
        ffprobe_path: PathBuf::from("/usr/bin/ffprobe"),
        transcode_dir: data_dir.join("transcodes"),
        cache_dir: data_dir.join("cache"),
        config_dir: data_dir.join("config"),
        data_dir: data_dir.to_path_buf(),
        server_id: uuid::Uuid::new_v4().simple().to_string(),
        web_dir: None,
    }
}

/// Fault-injection test: simulate a CloudDrive2/FUSE mount suddenly appearing
/// empty during a full library scan and verify the delete-protection fuse keeps
/// every indexed database item intact.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn mount_loss_during_full_scan_preserves_existing_library_items() {
    let (database_url, pool) = disposable_test_pool().await.unwrap();

    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let temp_dir = tempfile::tempdir().unwrap();
    let media_root = temp_dir.path().join("movies");
    std::fs::create_dir_all(&media_root).unwrap();
    for idx in 0..55 {
        std::fs::write(
            media_root.join(format!("Mount Guard Movie {idx:03} (2024).mkv")),
            b"fake-video",
        )
        .unwrap();
    }

    let config = server_test_config(&temp_dir.path().join("data"), database_url);
    let (fs_event_tx, fs_event_rx) = mpsc::channel(64);
    let watcher_input = fs_event_tx.clone();
    let (state, _activity_rx, _progress_rx) =
        ServiceFactory::new(pool.clone(), config, fs_event_tx);
    state
        .runtime_config
        .reload_network_services(&state.db)
        .await
        .unwrap();

    let library_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("mount-loss-lib-{suffix}"),
        "movies",
        &serde_json::json!([media_root.to_string_lossy()]),
        &serde_json::json!({}),
    )
    .await
    .unwrap();

    // An accepted event must survive shutdown even with both senders alive.
    watcher_input
        .send(emby_core::state::FsEvent {
            library_id: Some(library_id),
            path: media_root.clone(),
            kind: emby_core::state::FsEventKind::Created,
        })
        .await
        .unwrap();
    let (_stopping, shutdown) = watch::channel(true);
    let (workers, _) = start_fs_watcher(
        fs_event_rx,
        state.indexer(),
        Arc::new(std::sync::Mutex::new(MountProtectionState::new())),
        shutdown,
    )
    .await;
    for (_, worker) in workers {
        worker.await.unwrap();
    }
    assert!(watcher_input.is_closed());
    let interrupted = || async {
        let raw = emby_db::repo::settings::get(&pool, "indexing.interrupted_libraries")
            .await
            .unwrap()
            .unwrap();
        serde_json::from_str::<std::collections::HashMap<i64, HashSet<PathBuf>>>(&raw)
            .unwrap()
            .contains_key(&library_id)
    };
    assert!(interrupted().await);

    // 1. Initial scan indexes all 55 movies.
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        true,
        false,
        None,
        None,
    )
    .await
    .unwrap();
    let initial_count = emby_db::repo::items::query_items(
        &pool,
        &emby_db::repo::items::ItemQuery {
            library_id: Some(library_id),
            item_type: Some("Movie".into()),
            limit: Some(0),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .total_count;
    assert_eq!(initial_count, 55);
    assert!(!interrupted().await);

    // 2. Simulate detached/empty cloud mount: remove all files from the root.
    for entry in std::fs::read_dir(&media_root).unwrap() {
        std::fs::remove_file(entry.unwrap().path()).unwrap();
    }

    // 3. Re-run full scan: mount-loss delete protection must preserve all 55 items.
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        true,
        false,
        None,
        None,
    )
    .await
    .unwrap();
    let after_loss_count = emby_db::repo::items::query_items(
        &pool,
        &emby_db::repo::items::ItemQuery {
            library_id: Some(library_id),
            item_type: Some("Movie".into()),
            limit: Some(0),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .total_count;
    assert_eq!(after_loss_count, 55);

    emby_db::repo::libraries::delete(&pool, library_id)
        .await
        .unwrap();
}

fn validate_disposable_test_db_url(url: &str) -> Result<(), String> {
    // Parse the effective database with the same driver used to open the pool.
    let options = url
        .parse::<sqlx::postgres::PgConnectOptions>()
        .map_err(|_| "Invalid PostgreSQL test URL".to_owned())?;
    let name = options
        .get_database()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let shared = matches!(
        name.as_str(),
        "linlang" | "linger" | "postgres" | "linlang_ci_test" | "linger_live_test"
    );
    let disposable = name
        .split(['_', '-'])
        .any(|tag| matches!(tag, "test" | "tmp" | "guard" | "bench"));
    if shared || !disposable {
        return Err("Refusing to migrate a non-disposable database in a server test".into());
    }
    Ok(())
}

#[test]
fn mount_test_database_url_rejects_non_disposable_databases() {
    for url in [
        "postgres://u:p@host/linlang",
        "postgres://u:p@host/linger",
        "postgres://u:p@host/postgres",
        "postgres://u:p@host/linlang_ci_test",
        "postgres://u:p@host/linger_live_test",
        "postgres://u:p@host/media_latest",
        "postgres://test:guard@host/media?application_name=tmp",
    ] {
        assert!(validate_disposable_test_db_url(url).is_err(), "{url}");
    }
    for db in ["linlang_test", "guard-01", "tmp_catalog", "ci-bench-movies"] {
        assert!(validate_disposable_test_db_url(&format!("postgres://u:p@host/{db}")).is_ok());
    }
    assert_eq!(
        validate_disposable_test_db_url("postgres://u:p@host/linlang_guard_test"),
        Ok(())
    );
}

async fn disposable_test_pool() -> anyhow::Result<(String, emby_db::PgPool)> {
    let url = std::env::var("TEST_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .unwrap_or_else(|_| "postgres://linlang:password@localhost:5432/linlang_test".into());
    validate_disposable_test_db_url(&url).map_err(anyhow::Error::msg)?;
    let pool = create_pool(&url, 4).await?;
    run_migrations(&pool).await?;
    Ok((url, pool))
}

pub(super) async fn mount_test_state() -> anyhow::Result<(tempfile::TempDir, ServiceFactory)> {
    let (database_url, pool) = disposable_test_pool().await?;

    let temp = tempfile::tempdir()?;
    let config = server_test_config(&temp.path().join("data"), database_url);
    let (fs_event_tx, _fs_event_rx) = mpsc::channel(64);
    let (state, _activity_rx, _progress_rx) = ServiceFactory::new(pool, config, fs_event_tx);
    state
        .runtime_config
        .reload_network_services(&state.db)
        .await
        .unwrap();
    Ok((temp, state))
}

pub(super) fn mount_movie_paths(dir: &Path, count: usize) -> Vec<PathBuf> {
    (0..count)
        .map(|i| dir.join(format!("Mount Guard Movie {i:03} (2024).mkv")))
        .collect()
}

pub(super) async fn seed_mount_test_library_and_movies(
    pool: &emby_db::PgPool,
    lib_root: &Path,
    options: &serde_json::Value,
    paths: &[PathBuf],
) -> anyhow::Result<i64> {
    let library_id = libraries::insert(
        pool,
        &format!("mount-test-{}", uuid::Uuid::new_v4().simple()),
        "movies",
        &json!([lib_root.to_string_lossy()]),
        options,
    )
    .await?;

    for path in paths {
        tokio::fs::create_dir_all(path.parent().unwrap()).await?;
        tokio::fs::write(path, b"fake-video").await?;
        items::insert(
            pool,
            &items::MediaItemInsert {
                name: path.file_stem().unwrap().to_string_lossy().into_owned(),
                item_type: "Movie".into(),
                library_id,
                path: Some(path.to_string_lossy().into_owned()),
                provider_ids: json!({}),
                genres: json!([]),
                studios: json!([]),
                tags: json!([]),
                people: json!([]),
                media_streams: json!([]),
                media_sources: json!([]),
                chapters: json!([]),
                extra_data: json!({}),
                ..Default::default()
            },
        )
        .await?;
    }
    let seeded = count_library_physical_versions(pool, library_id).await?;
    assert_eq!(seeded, paths.len());
    Ok(library_id)
}

struct SubtitleTestMovie {
    library_id: i64,
    version_id: i64,
    path: PathBuf,
    originals: Vec<serde_json::Value>,
}

impl SubtitleTestMovie {
    async fn seed(state: &ServiceFactory, root: &Path) -> anyhow::Result<Self> {
        let path = root.join("Quiet Lake (2024).mkv");
        let library_id = seed_mount_test_library_and_movies(
            &state.db,
            root,
            &json!({}),
            std::slice::from_ref(&path),
        )
        .await?;
        let version_id = items::get_by_path_projected(
            &state.db,
            Some(library_id),
            &path.to_string_lossy(),
            Default::default(),
        )
        .await?
        .unwrap()
        .id;
        let dir = state
            .config
            .data_dir
            .join("subtitles")
            .join(version_id.to_string());
        tokio::fs::create_dir_all(&dir).await?;
        let mut originals = vec![json!({"Type": "Video", "Index": 0, "Codec": "hevc"})];
        for (index, name) in [(1, "uploaded.srt"), (4, "downloaded.srt")] {
            let file = dir.join(name);
            tokio::fs::write(&file, format!("1\n00:00:01,000 --> 00:00:02,000\n{name}\n")).await?;
            let mut stream = json!({
                "Type": "Subtitle", "Index": index, "IsExternal": true, "Codec": "srt",
                "DisplayTitle": name, "Path": file, "Language": "eng", "IsForced": true,
            });
            if name == "downloaded.srt" {
                stream["LinlangManaged"] = json!(true);
            }
            originals.push(stream);
        }
        let observed = items::get_by_id(&state.db, version_id).await?.unwrap();
        items::edit_media_streams(&state.db, &observed, |streams| -> emby_db::DbResult<_> {
            streams.clone_from(&originals);
            Ok(())
        })
        .await?;
        Ok(Self {
            library_id,
            version_id,
            path,
            originals,
        })
    }

    async fn assert_preserved(
        &self,
        state: &ServiceFactory,
        video: &Path,
        sibling: Option<&Path>,
    ) -> anyhow::Result<()> {
        let row = items::get_by_path_projected(
            &state.db,
            Some(self.library_id),
            &video.to_string_lossy(),
            Default::default(),
        )
        .await?
        .unwrap();
        assert_eq!(row.id, self.version_id);
        let streams = row.media_streams.as_array().unwrap();
        assert_eq!(
            streams.len(),
            self.originals.len() + usize::from(sibling.is_some())
        );
        assert!(streams.starts_with(&self.originals));
        for stream in &self.originals[1..] {
            let path = Path::new(stream["Path"].as_str().unwrap());
            let name = stream["DisplayTitle"].as_str().unwrap();
            assert_eq!(
                tokio::fs::read_to_string(path).await?,
                format!("1\n00:00:01,000 --> 00:00:02,000\n{name}\n")
            );
        }
        if let Some(sibling) = sibling {
            let added = streams.last().unwrap();
            assert_eq!(added["Path"], json!(sibling));
            assert_eq!(added["IsExternal"], true);
            assert_eq!(added["Type"], "Subtitle");
            assert_eq!(added["Language"], "fr");
            assert!(added.get("LinlangManaged").is_none());
        }
        let indices: HashSet<_> = streams
            .iter()
            .map(|s| s["Index"].as_i64().unwrap())
            .collect();
        assert_eq!(indices.len(), streams.len());
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL test database"]
async fn rescan_preserves_uploaded_managed_subtitles_while_syncing_sibling_subtitles()
-> anyhow::Result<()> {
    let (temp, state) = mount_test_state().await?;
    let movie = SubtitleTestMovie::seed(&state, &temp.path().join("Movies")).await?;
    let library = Some(movie.library_id);
    run_library_scan(&state.indexer(), library, None, true, false, None, None).await?;
    movie.assert_preserved(&state, &movie.path, None).await?;

    let sibling = movie.path.with_extension("fr.srt");
    tokio::fs::write(&sibling, b"1\n00:00:01,000 --> 00:00:02,000\nBonjour\n").await?;
    run_library_scan(&state.indexer(), library, None, true, false, None, None).await?;
    movie
        .assert_preserved(&state, &movie.path, Some(&sibling))
        .await?;

    let before = items::get_by_id(&state.db, movie.version_id)
        .await?
        .unwrap();
    run_library_scan(&state.indexer(), library, None, true, false, None, None).await?;
    let after = items::get_by_id(&state.db, movie.version_id)
        .await?
        .unwrap();
    assert_eq!(before.date_modified, after.date_modified);
    assert_eq!(before.media_streams, after.media_streams);

    tokio::fs::remove_file(&sibling).await?;
    run_library_scan(&state.indexer(), library, None, true, false, None, None).await?;
    movie.assert_preserved(&state, &movie.path, None).await?;
    check_source_rescans(&state, movie.library_id, movie.path.parent().unwrap()).await?;
    libraries::delete(&state.db, movie.library_id).await?;
    Ok(())
}

async fn check_source_rescans(
    state: &ServiceFactory,
    library: i64,
    root: &Path,
) -> anyhow::Result<()> {
    let local = root.join("Continental.2023.mkv");
    tokio::fs::write(&local, b"a").await?;
    let hd = root.join("Signal.2021.1080p.strm");
    let uhd = root.join("Signal.2021.2160p.strm");
    let other = root.join("Drift.2021.1080p.strm");
    for (path, id) in [(&hd, 1), (&uhd, 2), (&other, 3)] {
        tokio::fs::write(path, format!("https://cdn.invalid/play?id={id}&sign=old")).await?;
    }
    let scan = async || {
        run_library_scan(
            &state.indexer(),
            Some(library),
            None,
            true,
            false,
            None,
            None,
        )
        .await
    };
    let load = async |path: &Path| -> anyhow::Result<_> {
        Ok(items::get_by_path_projected(
            &state.db,
            Some(library),
            &path.to_string_lossy(),
            Default::default(),
        )
        .await?
        .unwrap())
    };
    scan().await?;
    let original = load(&local).await?;
    let first = load(&hd).await?;
    let second = load(&uhd).await?;
    assert_ne!(first.id, second.id);
    assert_eq!(first.entity_id, second.entity_id);
    assert_ne!(first.entity_id, load(&other).await?.entity_id);
    items::edit_media_streams(&state.db, &first, |streams| -> emby_db::DbResult<_> {
        streams.push(json!({"Type":"Video","Codec":"h264","Index":0}));
        Ok(())
    })
    .await?;
    let renewed = "https://cdn.invalid/play?id=1&sign=new";
    tokio::fs::write(&hd, renewed).await?;
    tokio::fs::write(&local, b"bb").await?;
    scan().await?;
    let intermediate = load(&local).await?;
    let rotated = load(&hd).await?;
    let replaced = "https://cdn.invalid/play?id=4&sign=new";
    tokio::fs::write(&hd, replaced).await?;
    tokio::fs::write(&local, b"ccc").await?;
    scan().await?;
    let changed = load(&hd).await?;
    verify_strm_source_changes(&first, &rotated, &changed, renewed, replaced);
    let sibling = load(&uhd).await?;
    assert_eq!(sibling.strm_target, second.strm_target);
    assert_eq!(sibling.content_revision, second.content_revision);

    let current = load(&local).await?;
    verify_local_replacements(&state.db, &original, &intermediate, &current).await
}

fn verify_strm_source_changes(
    first: &emby_db::models::MediaItemRow,
    rotated: &emby_db::models::MediaItemRow,
    changed: &emby_db::models::MediaItemRow,
    renewed: &str,
    replaced: &str,
) {
    assert_eq!(rotated.id, first.id);
    assert_eq!(rotated.content_revision, first.content_revision);
    assert_eq!(rotated.strm_target.as_deref(), Some(renewed));
    assert_eq!(rotated.media_streams[0]["Codec"], "h264");

    assert_eq!(changed.id, first.id);
    assert_eq!(changed.strm_target.as_deref(), Some(replaced));
    assert_eq!(changed.media_streams, json!([]));
    assert_eq!(changed.content_revision, first.content_revision + 1);
    assert!(changed.size.is_none());
}

async fn verify_local_replacements(
    pool: &emby_db::PgPool,
    original: &emby_db::models::MediaItemRow,
    intermediate: &emby_db::models::MediaItemRow,
    current: &emby_db::models::MediaItemRow,
) -> anyhow::Result<()> {
    // No probe ran between successive local replacements. The second change
    // still invalidates a delayed probe of the intermediate file.
    assert_eq!(intermediate.size, Some(2));
    assert_eq!(intermediate.content_revision, original.content_revision + 1);
    assert_eq!(current.id, original.id);
    assert_eq!(current.size, Some(3));
    assert_eq!(current.content_revision, original.content_revision + 2);
    assert!(media_info_requires_background_probe(
        &current.media_streams,
        None,
        false,
        false
    ));
    let fields = emby_core::media_info::ProbedMediaFields {
        media_sources: json!([]),
        media_streams: json!([{"Type": "Video", "Index": 0}]),
        video_codec: Some("h264".into()),
        audio_codec: None,
        width: None,
        height: None,
        frame_rate: None,
        container: None,
        size: None,
        bitrate: None,
        run_time_ticks: None,
        has_av_stream: true,
    };
    assert!(!items::persist_probed_media(pool, intermediate, &fields).await?);
    assert!(items::persist_probed_media(pool, current, &fields).await?);
    let probed = items::get_by_id(pool, current.id).await?.unwrap();
    assert_eq!(probed.size, Some(3));
    assert_eq!(probed.video_codec.as_deref(), Some("h264"));
    Ok(())
}

async fn watch_movie_rename(movie: &SubtitleTestMovie, to: &Path) -> anyhow::Result<FsEvent> {
    use emby_scanner::watcher::{FsWatcherManager, RootWatchOutcome, run_debounce_loop_until};
    use std::sync::atomic::AtomicBool;

    let (watcher_tx, watcher_rx) = mpsc::channel(32);
    let (tx, mut rx) = mpsc::channel(32);
    let mut watcher = FsWatcherManager::new(watcher_tx);
    let root = movie.path.parent().unwrap().to_owned();
    let outcome = watcher
        .start_watch_root(
            movie.library_id,
            root.clone(),
            std::slice::from_ref(&root),
            Arc::new(AtomicBool::new(false)),
        )
        .await;
    if let RootWatchOutcome::Watched(handle) = outcome {
        watcher.install_watched_root(handle);
    } else {
        anyhow::bail!("Failed to register native watcher for {}", root.display());
    }
    let task = tokio::spawn(run_debounce_loop_until(
        mpsc::channel(1).1,
        watcher_rx,
        tx,
        Duration::from_millis(150),
        Duration::from_secs(1),
        32,
        std::future::pending(),
    ));
    tokio::fs::rename(&movie.path, to).await?;
    let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await?
        .ok_or_else(|| anyhow::anyhow!("Native watcher stopped before delivering the move"))?;
    drop(watcher);
    tokio::time::timeout(Duration::from_secs(5), task).await??;
    assert!(rx.recv().await.is_none(), "unexpected extra native event");
    Ok(event)
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL test database and native filesystem events"]
async fn native_rename_event_preserves_version_id_and_managed_subtitles() -> anyhow::Result<()> {
    let (temp, state) = mount_test_state().await?;
    let root = temp.path().join("Movies");
    let movie = SubtitleTestMovie::seed(&state, &root).await?;
    let to = root.join("Renamed (2024).mkv");
    let event = watch_movie_rename(&movie, &to).await?;
    assert_eq!(event.library_id, Some(movie.library_id));
    assert_eq!(event.path, to);
    let emby_core::state::FsEventKind::Renamed { from } = &event.kind else {
        anyhow::bail!("Expected one atomic rename, got {event:?}");
    };
    assert_eq!(from, &movie.path);

    let pending = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
    let (del_tx, mut del_rx) = mpsc::channel(8);
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let scan_lock = state.indexing.library_scan_lock(movie.library_id);
    let scan = scan_lock.lock().await;
    let notify = Arc::new(tokio::sync::Notify::new());
    let indexer = state.indexer();
    let rename_event = emby_core::state::FsEvent {
        library_id: Some(movie.library_id),
        path: event.path.clone(),
        kind: emby_core::state::FsEventKind::Renamed { from: from.clone() },
    };
    let mut migration = Box::pin(route_single_fs_event_for_test(
        &indexer,
        rename_event,
        Arc::clone(&pending),
        notify,
        del_tx,
        Arc::clone(&protection),
    ));
    assert!(futures_util::poll!(&mut migration).is_pending());
    drop(scan);
    // Tokio's FIFO mutex hands the released permit to the queued migration.
    assert!(scan_lock.try_lock().is_err());
    let retries = migration.await;
    assert!(retries.is_empty() && del_rx.try_recv().is_err());
    movie.assert_preserved(&state, &to, None).await?;
    let request = take_scan_request(&pending).await.unwrap();
    assert_eq!(request.library_id, Some(movie.library_id));
    let paths = request.incremental_paths.unwrap();
    assert!(paths.contains(&to));
    run_library_scan(
        &state.indexer(),
        request.library_id,
        Some(&paths),
        true,
        false,
        None,
        Some(&protection),
    )
    .await?;
    movie.assert_preserved(&state, &to, None).await?;
    let old = items::get_by_path_projected(
        &state.db,
        Some(movie.library_id),
        &movie.path.to_string_lossy(),
        Default::default(),
    )
    .await?;
    assert!(old.is_none());
    libraries::delete(&state.db, movie.library_id).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL test database"]
async fn native_media_to_non_media_rename_uses_filtered_delete_protection() -> anyhow::Result<()> {
    let (temp, state) = mount_test_state().await?;
    let root = temp.path().join("Movies");
    let from = root.join("movie.mkv");
    let to = root.join("movie.mkv.bak");
    let keeper = root.join("keeper.mkv");
    let options = json!({
        "IgnoreHiddenFiles": true,
        "IgnoreFileExtensions": ["mp4"],
        "SampleIgnoreSize": 100,
    });
    // Keep two indexed rows so the independent last-item guard cannot
    // mask a false positive in the root probe.
    let paths = [from.clone(), keeper.clone()];
    let id = seed_mount_test_library_and_movies(&state.db, &root, &options, &paths).await?;
    tokio::fs::rename(&from, &to).await?;
    tokio::fs::remove_file(&keeper).await?;
    for name in ["ignored.mp4", ".hidden.mkv", "sample.mkv"] {
        tokio::fs::write(root.join(name), b"tiny").await?;
    }
    let pending = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let (tx, mut rx) = mpsc::channel(2);
    for populated in [false, true] {
        if populated {
            tokio::fs::write(&keeper, b"video").await?;
        }
        let retries = route_single_fs_event_for_test(
            &state.indexer(),
            emby_core::state::FsEvent {
                library_id: Some(id),
                path: to.clone(),
                kind: emby_core::state::FsEventKind::Renamed { from: from.clone() },
            },
            Arc::clone(&pending),
            Arc::new(tokio::sync::Notify::new()),
            tx.clone(),
            Arc::clone(&protection),
        )
        .await;
        let row = items::get_by_path_projected(
            &state.db,
            Some(id),
            &from.to_string_lossy(),
            Default::default(),
        )
        .await?;
        assert_eq!(row.is_none(), populated);
        assert_eq!(rx.try_recv().is_ok(), populated);
        assert!(retries.is_empty());
        assert!(take_scan_request(&pending).await.is_none());
    }
    libraries::delete(&state.db, id).await?;
    Ok(())
}

// The walker takes one FIFO permit per directory and releases it after the
// listing. Hand the first permit to the waiting walker, then queue directly
// behind it on this single-threaded runtime to hold B until the move is queued.
async fn pause_after_first_directory(
    io: &tokio::sync::Semaphore,
) -> anyhow::Result<tokio::sync::SemaphorePermit<'_>> {
    loop {
        io.add_permits(1);
        match io.try_acquire() {
            Ok(unclaimed) => unclaimed.forget(),
            Err(tokio::sync::TryAcquireError::NoPermits) => break,
            Err(error) => return Err(error.into()),
        }
        tokio::task::yield_now().await;
    }
    Ok(io.acquire().await?)
}

async fn move_during_scan(destination: &str, incremental: bool) -> anyhow::Result<()> {
    let (temp, mut state) = mount_test_state().await?;
    let roots = ["A", "B", "C"].map(|name| temp.path().join(name));
    let movie = SubtitleTestMovie::seed(&state, &roots[1]).await?;
    let id = movie.library_id;
    let to = temp
        .path()
        .join(destination)
        .join(movie.path.file_name().unwrap());
    for (index, root) in roots.iter().enumerate() {
        tokio::fs::create_dir_all(root).await?;
        tokio::fs::write(root.join(format!("Keeper {index}.mkv")), b"video").await?;
    }
    libraries::update(&state.db, id, None, Some(&json!(roots)), None).await?;
    // An unrelated missing row proves a full scan actually reconciled.
    let removed = roots[1].join("Removed (2024).mkv");
    tokio::fs::write(&removed, b"video").await?;
    run_library_scan(&state.indexer(), Some(id), None, true, false, None, None).await?;
    assert_eq!(count_library_physical_versions(&state.db, id).await?, 5);
    tokio::fs::remove_file(&removed).await?;

    state.budget.io_semaphore = Arc::new(tokio::sync::Semaphore::new(0));
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let pending = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
    let changed = incremental.then(|| HashSet::from(roots));
    let indexer = state.indexer();
    let scan = run_library_scan(
        &indexer,
        Some(id),
        changed.as_ref(),
        true,
        false,
        None,
        Some(&protection),
    );
    let rename = async {
        let pause = pause_after_first_directory(&state.budget.io_semaphore).await?;
        assert!(state.indexing.library_scan_lock(id).try_lock().is_err());
        tokio::fs::rename(&movie.path, &to).await?;
        let (tx, mut rx) = mpsc::channel(2);
        let notify = Arc::new(tokio::sync::Notify::new());
        let indexer = state.indexer();
        let rename_event = emby_core::state::FsEvent {
            library_id: Some(id),
            path: to.clone(),
            kind: emby_core::state::FsEventKind::Renamed {
                from: movie.path.clone(),
            },
        };
        let mut migration = Box::pin(route_single_fs_event_for_test(
            &indexer,
            rename_event,
            Arc::clone(&pending),
            notify,
            tx,
            Arc::clone(&protection),
        ));
        assert!(futures_util::poll!(&mut migration).is_pending());
        assert!(protection.lock().unwrap().pending_renames.contains_key(&id));
        drop(pause);
        let retries = migration.await;
        assert!(retries.is_empty() && rx.try_recv().is_err());
        Ok::<_, anyhow::Error>(())
    };
    tokio::time::timeout(Duration::from_secs(20), async {
        tokio::try_join!(scan, rename)
    })
    .await??;
    assert!(protection.lock().unwrap().pending_renames.is_empty());
    movie.assert_preserved(&state, &to, None).await?;
    let original = items::get_by_path_projected(
        &state.db,
        Some(id),
        &movie.path.to_string_lossy(),
        Default::default(),
    )
    .await?;
    assert!(original.is_none());
    let stale = items::get_by_path_projected(
        &state.db,
        Some(id),
        &removed.to_string_lossy(),
        Default::default(),
    )
    .await?;
    assert_eq!(stale.is_some(), incremental);
    let request = take_scan_request(&pending).await.unwrap();
    let paths = request.incremental_paths.unwrap();
    assert!(paths.contains(&to));
    run_library_scan(
        &state.indexer(),
        Some(id),
        Some(&paths),
        true,
        false,
        None,
        Some(&protection),
    )
    .await?;
    movie.assert_preserved(&state, &to, None).await?;
    libraries::delete(&state.db, id).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires a disposable PostgreSQL test database"]
async fn full_scan_preserves_rename_into_already_scanned_directory() -> anyhow::Result<()> {
    move_during_scan("A", false).await
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires a disposable PostgreSQL test database"]
async fn full_and_incremental_scans_defer_pending_rename_destination() -> anyhow::Result<()> {
    move_during_scan("C", false).await?;
    move_during_scan("C", true).await
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL test database"]
async fn empty_minority_mount_blocks_realtime_and_full_library_deletion() -> anyhow::Result<()> {
    let (temp, state) = mount_test_state().await?;
    let local = temp.path().join("Local");
    let cloud = temp.path().join("Cloud");
    let mut paths = mount_movie_paths(&local, 90);
    paths.extend(mount_movie_paths(&cloud, 100).into_iter().skip(90));
    let id = seed_mount_test_library_and_movies(&state.db, &local, &json!({}), &paths).await?;
    libraries::update(&state.db, id, None, Some(&json!([local, cloud])), None).await?;
    for path in &paths[90..] {
        tokio::fs::remove_file(path).await?;
    }
    // Even an otherwise legitimate removal in the healthy root must wait.
    tokio::fs::remove_file(&paths[0]).await?;
    let (tx, mut rx) = mpsc::channel(8);
    let mut retries = std::collections::VecDeque::new();
    for path in [&paths[90], &paths[0]] {
        retries.extend(
            route_single_fs_event_for_test(
                &state.indexer(),
                emby_core::state::FsEvent {
                    library_id: Some(id),
                    path: path.clone(),
                    kind: emby_core::state::FsEventKind::Deleted,
                },
                Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new())),
                Arc::new(tokio::sync::Notify::new()),
                tx.clone(),
                Arc::new(std::sync::Mutex::new(MountProtectionState::new())),
            )
            .await,
        );
    }
    let after_events = count_library_physical_versions(&state.db, id).await?;
    run_library_scan(&state.indexer(), Some(id), None, true, false, None, None).await?;
    let after_scan = count_library_physical_versions(&state.db, id).await?;
    libraries::delete(&state.db, id).await?;
    assert!(retries.is_empty() && rx.try_recv().is_err());
    assert_eq!((after_events, after_scan), (100, 100));
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL test database"]
async fn small_empty_mount_requires_explicit_mass_delete_override() -> anyhow::Result<()> {
    let (temp, state) = mount_test_state().await?;
    let root = temp.path().join("Movies");
    let subdir = root.join("Drama");
    let paths = mount_movie_paths(&subdir, 3);
    let id = seed_mount_test_library_and_movies(&state.db, &root, &json!({}), &paths).await?;
    tokio::fs::remove_dir_all(&subdir).await?;
    let (tx, mut rx) = mpsc::channel(8);
    let retries = route_single_fs_event_for_test(
        &state.indexer(),
        emby_core::state::FsEvent {
            library_id: Some(id),
            path: subdir.clone(),
            kind: emby_core::state::FsEventKind::Deleted,
        },
        Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new())),
        Arc::new(tokio::sync::Notify::new()),
        tx,
        Arc::new(std::sync::Mutex::new(MountProtectionState::new())),
    )
    .await;
    run_library_scan(&state.indexer(), Some(id), None, true, false, None, None).await?;
    let protected = count_library_physical_versions(&state.db, id).await?;
    let options = json!({"LinlangAllowMassDelete": true});
    libraries::update(&state.db, id, None, None, Some(&options)).await?;
    run_library_scan(&state.indexer(), Some(id), None, true, false, None, None).await?;
    let overridden = count_library_physical_versions(&state.db, id).await?;
    libraries::delete(&state.db, id).await?;
    assert!(retries.is_empty() && rx.try_recv().is_err());
    assert_eq!((protected, overridden), (3, 0));
    Ok(())
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn full_scan_blocks_reconcile_when_mount_becomes_empty() -> anyhow::Result<()> {
    let (temp, state) = mount_test_state().await?;
    let lib_root = temp.path().join("Movies");
    let paths = mount_movie_paths(&lib_root, 60);
    let library_id =
        seed_mount_test_library_and_movies(&state.db, &lib_root, &json!({}), &paths).await?;
    for path in paths {
        tokio::fs::remove_file(path).await?;
    }

    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        true,
        false,
        None,
        None,
    )
    .await?;
    let remaining = count_library_physical_versions(&state.db, library_id).await?;
    libraries::delete(&state.db, library_id).await?;
    assert_eq!(remaining, 60);
    Ok(())
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn full_scan_aborts_when_mount_sentinel_file_missing() -> anyhow::Result<()> {
    let (temp, state) = mount_test_state().await?;
    let lib_root = temp.path().join("Movies");
    let paths = mount_movie_paths(&lib_root, 60);
    let sentinel = ".linlang-mount-ok";
    let options = json!({ "LinlangMountSentinelFile": sentinel });
    let library_id =
        seed_mount_test_library_and_movies(&state.db, &lib_root, &options, &paths).await?;
    let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let indexer = state.indexer();
    let scan = || {
        run_library_scan(
            &indexer,
            Some(library_id),
            None,
            true,
            false,
            None,
            Some(&protection),
        )
    };
    let versions = || items::list_scoped_physical_paths_after(&state.db, library_id, &[], None, 62);
    let original = versions().await?;
    let sentinel_path = lib_root.join(sentinel);
    tokio::fs::write(&sentinel_path, b"ok").await?;
    tokio::fs::remove_file(&sentinel_path).await?;
    // Five missing movies alone would be below the 20% deletion threshold.
    for path in &paths[..5] {
        tokio::fs::remove_file(path).await?;
    }
    let added = lib_root.join("New Arrival (2025).mkv");
    tokio::fs::write(&added, b"fake-video").await?;
    let before_probe = std::time::Instant::now();
    let error = scan().await.unwrap_err().to_string();
    let library = libraries::get_by_id(&state.db, library_id).await?.unwrap();
    assert!(
        error.contains(&library.name) && error.contains(sentinel),
        "{error}"
    );
    assert!(library.last_scan_at.is_none());
    assert_eq!(versions().await?, original);

    for path in &paths[..5] {
        tokio::fs::write(path, b"fake-video").await?;
    }
    tokio::fs::write(sentinel_path, b"ok").await?;
    // Advance the shared probe's clock past its cooldown without sleeping
    // or replacing the scanner's protection state.
    with_mount_protection(&protection, |guard| {
        assert!(guard.probe_backoff.is_backed_off(&lib_root, before_probe));
        let expired = std::time::Instant::now() + MOUNT_PROBE_FAILURE_BACKOFF;
        assert!(!guard.probe_backoff.is_backed_off(&lib_root, expired));
    });
    scan().await?;
    let restored = versions().await?;
    assert_eq!(restored.len(), original.len() + 1);
    assert!(restored.starts_with(&original));
    assert_eq!(Path::new(&restored[original.len()].1), added);
    assert!(
        libraries::get_by_id(&state.db, library_id)
            .await?
            .unwrap()
            .last_scan_at
            .is_some()
    );
    let epoch = state.media_cache.media_read_cache_epoch();
    scan().await?;
    assert_eq!(versions().await?, restored);
    assert_eq!(state.media_cache.media_read_cache_epoch(), epoch);
    libraries::delete(&state.db, library_id).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn full_scan_blocks_reconcile_on_partial_submount_loss() -> anyhow::Result<()> {
    let (temp, state) = mount_test_state().await?;
    let lib_root = temp.path().join("Movies");
    let submount = lib_root.join("SubMount");
    let mut paths = mount_movie_paths(&lib_root.join("Surviving"), 20);
    paths.extend(mount_movie_paths(&submount, 80));
    let library_id =
        seed_mount_test_library_and_movies(&state.db, &lib_root, &json!({}), &paths).await?;
    tokio::fs::remove_dir_all(submount).await?;

    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        true,
        false,
        None,
        None,
    )
    .await?;
    let remaining = count_library_physical_versions(&state.db, library_id).await?;
    libraries::delete(&state.db, library_id).await?;
    assert_eq!(remaining, 100);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL test database"]
async fn full_scan_deletions_count_toward_rolling_ceiling_for_subsequent_scan() -> anyhow::Result<()>
{
    let (temp, state) = mount_test_state().await?;
    let lib_root = temp.path().join("Movies");
    let wave1 = lib_root.join("Wave1");
    let wave2 = lib_root.join("Wave2");
    let mut paths = mount_movie_paths(&lib_root.join("Keep"), 1);
    paths.extend(mount_movie_paths(&wave1, 12));
    paths.extend(mount_movie_paths(&wave2, 47));
    let library_id =
        seed_mount_test_library_and_movies(&state.db, &lib_root, &json!({}), &paths).await?;
    let mount_protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));

    let mut outcomes = Vec::new();
    for wave in [wave1, wave2] {
        tokio::fs::remove_dir_all(wave).await?;
        run_library_scan(
            &state.indexer(),
            Some(library_id),
            None,
            true,
            false,
            None,
            Some(&mount_protection),
        )
        .await?;
        let remaining = count_library_physical_versions(&state.db, library_id).await?;
        let tripped = mount_protection
            .lock()
            .unwrap()
            .delete_breaker
            .is_tripped(library_id, std::time::Instant::now());
        outcomes.push((remaining, tripped));
    }
    libraries::delete(&state.db, library_id).await?;

    assert_eq!(outcomes, [(48, false), (48, true)]);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL test database"]
async fn realtime_tv_series_and_season_directory_delete_enforces_descendant_protection()
-> anyhow::Result<()> {
    let (temp, state) = mount_test_state().await?;
    let root = temp.path().join("TV");
    let series = root.join("ShowA");
    let season = series.join("Season 1");
    let mut paths = vec![
        series.to_string_lossy().into_owned(),
        season.to_string_lossy().into_owned(),
    ];
    for (show, episodes) in [("ShowA", 60), ("ShowB", 10)] {
        let dir = root.join(show).join("Season 1");
        tokio::fs::create_dir_all(&dir).await?;
        for number in 1..=episodes {
            let file = dir.join(format!("{show}.S01E{number:02}.mkv"));
            tokio::fs::write(&file, b"fake-video").await?;
            if show == "ShowA" {
                paths.push(file.to_string_lossy().into_owned());
            }
        }
    }
    let library_id = libraries::insert(
        &state.db,
        &format!("mount-tv-{}", uuid::Uuid::new_v4().simple()),
        "tvshows",
        &json!([root]),
        &json!({}),
    )
    .await?;
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        true,
        false,
        None,
        None,
    )
    .await?;
    assert_eq!(
        count_library_physical_versions(&state.db, library_id).await?,
        70
    );
    let before = items::get_scanner_items_by_paths(&state.db, library_id, &paths).await?;
    assert_eq!(before.len(), 62);
    let series_row = before.iter().find(|row| row.path == paths[0]).unwrap();
    let season_row = before.iter().find(|row| row.path == paths[1]).unwrap();
    assert_eq!(series_row.r#type, "Series");
    assert_eq!(season_row.r#type, "Season");
    assert_eq!(season_row.series_id, Some(series_row.id));
    assert_eq!(
        before
            .iter()
            .filter(|row| {
                row.r#type == "Episode"
                    && row.series_id == Some(series_row.id)
                    && row.season_id == Some(season_row.id)
            })
            .count(),
        60
    );

    tokio::fs::remove_dir_all(&series).await?;
    let pending_scans = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
    let scan_notify = Arc::new(tokio::sync::Notify::new());
    let (del_tx, _del_rx) = mpsc::channel(128);
    let mut retries = std::collections::VecDeque::new();
    for path in [&series, &season] {
        // A trip on the series event must not mask a broken season check.
        let mount_protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        retries.extend(
            route_single_fs_event_for_test(
                &state.indexer(),
                emby_core::state::FsEvent {
                    library_id: Some(library_id),
                    path: path.clone(),
                    kind: emby_core::state::FsEventKind::Deleted,
                },
                Arc::clone(&pending_scans),
                Arc::clone(&scan_notify),
                del_tx.clone(),
                mount_protection,
            )
            .await,
        );
    }
    let after = items::get_scanner_items_by_paths(&state.db, library_id, &paths).await?;
    let saved_series =
        items::find_synthetic_series_by_path(&state.db, library_id, &paths[0]).await?;
    let saved_season =
        items::find_synthetic_season_by_number(&state.db, library_id, series_row.id, Some(1))
            .await?;
    libraries::delete(&state.db, library_id).await?;
    assert!(retries.is_empty());
    assert_eq!(saved_series.map(|row| row.id), Some(series_row.id));
    assert_eq!(saved_season.map(|row| row.id), Some(season_row.id));
    assert_eq!(after.len(), 62);
    for original in before {
        let row = after.iter().find(|row| row.id == original.id).unwrap();
        assert_eq!(row.entity_id, original.entity_id);
        assert_eq!(row.path, original.path);
        assert_eq!(row.r#type, original.r#type);
        assert_eq!(row.parent_id, original.parent_id);
        assert_eq!(row.series_id, original.series_id);
        assert_eq!(row.season_id, original.season_id);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn realtime_single_file_delete_burst_trips_circuit_breaker() -> anyhow::Result<()> {
    let (temp, state) = mount_test_state().await?;
    let lib_root = temp.path().join("Movies");
    let burst = lib_root.join("Burst");
    let mut paths = mount_movie_paths(&burst, 80);
    paths.extend(mount_movie_paths(&lib_root.join("Surviving"), 20));
    let library_id =
        seed_mount_test_library_and_movies(&state.db, &lib_root, &json!({}), &paths).await?;
    tokio::fs::remove_dir_all(burst).await?;

    let mount_protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let pending_scans = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
    let scan_notify = Arc::new(tokio::sync::Notify::new());
    let (del_tx, _del_rx) = mpsc::channel(256);
    let mut retries = std::collections::VecDeque::new();
    for path in &paths[..40] {
        retries.extend(
            route_single_fs_event_for_test(
                &state.indexer(),
                emby_core::state::FsEvent {
                    library_id: Some(library_id),
                    path: path.clone(),
                    kind: emby_core::state::FsEventKind::Deleted,
                },
                Arc::clone(&pending_scans),
                Arc::clone(&scan_notify),
                del_tx.clone(),
                Arc::clone(&mount_protection),
            )
            .await,
        );
    }

    let remaining = count_library_physical_versions(&state.db, library_id).await?;
    libraries::delete(&state.db, library_id).await?;
    assert!(retries.is_empty());
    assert_eq!(remaining, 80, "only the first 20 deletes should succeed");
    assert!(
        mount_protection
            .lock()
            .unwrap()
            .delete_breaker
            .is_tripped(library_id, std::time::Instant::now())
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL test database"]
async fn full_scan_respects_tripped_realtime_delete_breaker_below_min_items() -> anyhow::Result<()>
{
    let (temp, state) = mount_test_state().await?;
    let lib_root = temp.path().join("Movies");
    let dropped = lib_root.join("Dropped");
    let mut paths = mount_movie_paths(&dropped, 59);
    paths.push(lib_root.join("Surviving").join("Survivor (2024).mkv"));
    let library_id =
        seed_mount_test_library_and_movies(&state.db, &lib_root, &json!({}), &paths).await?;
    tokio::fs::remove_dir_all(dropped).await?;

    let mount_protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
    let is_tripped = || {
        mount_protection
            .lock()
            .unwrap()
            .delete_breaker
            .is_tripped(library_id, std::time::Instant::now())
    };
    let pending_scans = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
    let scan_notify = Arc::new(tokio::sync::Notify::new());
    let (del_tx, _del_rx) = mpsc::channel(16);
    let mut retries = std::collections::VecDeque::new();
    for (index, path) in paths[..15].iter().enumerate() {
        retries.extend(
            route_single_fs_event_for_test(
                &state.indexer(),
                emby_core::state::FsEvent {
                    library_id: Some(library_id),
                    path: path.clone(),
                    kind: emby_core::state::FsEventKind::Deleted,
                },
                Arc::clone(&pending_scans),
                Arc::clone(&scan_notify),
                del_tx.clone(),
                Arc::clone(&mount_protection),
            )
            .await,
        );
        assert_eq!(is_tripped(), index >= 12, "delete event {}", index + 1);
    }
    assert!(retries.is_empty());
    let before_scan = count_library_physical_versions(&state.db, library_id).await?;
    assert_eq!(before_scan, 48);

    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        true,
        false,
        None,
        Some(&mount_protection),
    )
    .await?;
    let remaining = count_library_physical_versions(&state.db, library_id).await?;
    let still_tripped = is_tripped();
    libraries::delete(&state.db, library_id).await?;
    assert_eq!(remaining, 48);
    assert!(still_tripped);
    Ok(())
}

pub(super) fn shutdown_test_state() -> anyhow::Result<ServiceFactory> {
    let url = "postgres://localhost:1/unused";
    let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy(url)?;
    let config = server_test_config(Path::new("."), url.into());
    let (state, _, _) = ServiceFactory::new(pool, config, mpsc::channel(1).0);
    Ok(state)
}

#[tokio::test]
async fn shutdown_stops_task_admission_before_signalling_producers() -> anyhow::Result<()> {
    let state = shutdown_test_state()?;
    let wiring = linlang_server::wiring::build_task_wiring(state.task_context());
    let service = wiring.service.clone();
    let (task_shutdown_tx, mut task_shutdown_rx) = watch::channel(false);
    let (closed, receiver_closed) = tokio::sync::oneshot::channel();
    let observer = tokio::spawn(async move {
        task_shutdown_rx.changed().await?;
        let stopping = service.is_stopping();
        drop(wiring.commands);
        let _ = closed.send(());
        Ok::<_, watch::error::RecvError>(stopping)
    });
    // Hold the cancellation future until the receiver has closed. Its own
    // stop_accepting call must not be what makes this observation succeed.
    let drain = async {
        let _ = receiver_closed.await;
        wiring.service.begin_shutdown(Duration::ZERO).await
    };
    let shutdown =
        begin_server_shutdown(&wiring.service, &task_shutdown_tx, drain, async {}, async {
        });
    tokio::time::timeout(Duration::from_secs(1), shutdown).await?;
    let observed_stopping = observer.await??;
    assert!(observed_stopping);
    Ok(())
}

#[tokio::test]
async fn begin_server_shutdown_drains_active_websockets_concurrently() -> anyhow::Result<()> {
    let state = shutdown_test_state()?;
    let wiring = linlang_server::wiring::build_task_wiring(state.task_context());
    let (task_shutdown_tx, _task_shutdown_rx) = watch::channel(false);
    let user_id = uuid::Uuid::new_v4();
    let auth = emby_app::authentication::AuthenticatedUser {
        user_id,
        user_name: Some("admin".into()),
        is_admin: true,
        is_api_key: false,
        device_id: "tv-1".into(),
        client_name: Some("Emby".into()),
        token: "tok-1".into(),
        session_id: "sid-1".into(),
    };
    let mut permit = state
        .session_cache
        .try_admit_ws_connection(user_id, emby_app::runtime::WsConnectionKind::Session)
        .expect("ws connection admitted before shutdown");
    let mut rx = permit
        .register(auth.session_id.clone(), &auth, &auth.device_id)
        .expect("ws connection registered before shutdown");
    let socket_task = tokio::spawn(async move {
        let _permit = permit;
        let _ = rx.recv().await;
    });

    let ws_cache = state.session_cache.clone();
    begin_server_shutdown(
        &wiring.service,
        &task_shutdown_tx,
        async {},
        async {},
        async move {
            assert_eq!(
                ws_cache
                    .shutdown_websockets(WS_SHUTDOWN_DRAIN_TIMEOUT)
                    .await,
                0
            );
        },
    )
    .await;
    assert!(state.session_cache.is_ws_shutting_down());
    assert_eq!(state.session_cache.active_ws_count(), 0);
    socket_task.await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn stalled_cancellation_drain_shares_producer_and_total_shutdown_budgets()
-> anyhow::Result<()> {
    use tokio::sync::oneshot;

    assert!(TASK_CANCEL_SHUTDOWN_DRAIN_TIMEOUT <= ACTIVE_JOB_SHUTDOWN_TIMEOUT);
    assert!(WORKER_SHUTDOWN_FLUSH_TIMEOUT - ACTIVE_JOB_SHUTDOWN_TIMEOUT >= Duration::from_secs(2));

    let state = shutdown_test_state()?;
    let wiring = linlang_server::wiring::build_task_wiring(state.task_context());
    let (task_shutdown_tx, _task_shutdown_rx) = watch::channel(false);
    let (worker_shutdown_tx, mut worker_shutdown_rx) = watch::channel(false);
    let (settle, pending) = oneshot::channel();
    let scheduler = tokio::spawn(async move { assert!(pending.await.is_ok()) });
    let supervisor = tokio::spawn(async {});
    let worker = tokio::spawn(std::future::pending());
    let abort_worker = worker.abort_handle();
    let cancel_timeout = Duration::from_millis(150);
    let producer_timeout = Duration::from_millis(450);
    let total_timeout = Duration::from_millis(750);
    let tick = Duration::from_millis(1);
    let (entered_tx, cancel_entered) = oneshot::channel();
    let (release_cancel, release_rx) = oneshot::channel();
    let cancel_drain = async {
        assert!(entered_tx.send(()).is_ok());
        assert!(release_rx.await.is_ok());
    };
    let before = tokio::time::Instant::now();
    let begin = begin_server_shutdown(
        &wiring.service,
        &task_shutdown_tx,
        cancel_drain,
        async {},
        async {},
    );
    let (started, ()) = tokio::join!(begin, async {
        assert!(cancel_entered.await.is_ok());
        tokio::time::advance(cancel_timeout).await;
        assert!(release_cancel.send(()).is_ok());
    });
    assert_eq!(started, before);
    assert_eq!(tokio::time::Instant::now(), before + cancel_timeout);

    let budgets = ShutdownBudgets {
        started,
        producer_timeout,
        total_timeout,
    };
    let (done_tx, mut done_rx) = oneshot::channel();
    let drain = async {
        drain_jobs_and_flush_workers_with_budgets(
            &state.jobs,
            &wiring.service,
            scheduler,
            supervisor,
            worker_shutdown_tx,
            [("stalled", worker)],
            &budgets,
        )
        .await;
        let _ = done_tx.send(tokio::time::Instant::now());
    };
    let drive_clock = async {
        tokio::time::advance(producer_timeout - cancel_timeout - tick).await;
        tokio::task::yield_now().await;
        assert_eq!(
            tokio::time::Instant::now(),
            before + producer_timeout - tick
        );
        assert!(!worker_shutdown_rx.has_changed()?);

        tokio::time::advance(tick).await;
        tokio::task::yield_now().await;
        assert!(!worker_shutdown_rx.has_changed()?);
        assert!(settle.send(()).is_ok());
        worker_shutdown_rx.changed().await?;
        assert!(*worker_shutdown_rx.borrow());
        assert_eq!(tokio::time::Instant::now(), before + producer_timeout);
        assert_eq!(budgets.flush_budget(), total_timeout - producer_timeout);

        tokio::time::advance(total_timeout - producer_timeout - tick).await;
        tokio::task::yield_now().await;
        assert_eq!(tokio::time::Instant::now(), before + total_timeout - tick);
        assert!(matches!(
            done_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        tokio::time::advance(tick).await;
        assert_eq!(done_rx.await?, before + total_timeout);
        Ok::<_, anyhow::Error>(())
    };
    let ((), observed) = tokio::join!(drain, drive_clock);
    abort_worker.abort();
    observed?;
    assert_eq!(tokio::time::Instant::now(), before + total_timeout);
    Ok(())
}

#[tokio::test]
async fn shutdown_waits_for_scheduler_and_final_webhook_before_flushing() -> anyhow::Result<()> {
    use emby_core::webhook::{TaskWebhookKind, WebhookEvent};
    use tokio::sync::oneshot;

    let state = shutdown_test_state()?;
    let (webhooks, mut events) = mpsc::channel(1);
    let state = state.with_webhook_sender(webhooks);
    let (stop, mut stopping) = watch::channel(false);
    let (flushed, observed) = oneshot::channel();
    let worker = tokio::spawn(async move {
        wait_for_shutdown(&mut stopping).await;
        let _ = flushed.send(events.try_recv());
    });

    let producer = state.clone();
    let scheduler = tokio::spawn(async move {
        let guard = producer.jobs.track_active_job();
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            producer
                .library_events()
                .emit_webhook(WebhookEvent::ScheduledTask {
                    kind: TaskWebhookKind::Cancelled,
                    task_id: "test".into(),
                    task_key: "test".into(),
                    task_name: "test".into(),
                    error_message: None,
                });
            drop(guard);
        });
    });
    let wiring = linlang_server::wiring::build_task_wiring(state.task_context());
    let (exited, mut observed_exit) = oneshot::channel();
    let supervisor = tokio::spawn(async move {
        drop(wiring.commands);
        let _ = exited.send(());
    });
    let shutdown = drain_jobs_and_flush_workers(
        &state.jobs,
        &wiring.service,
        scheduler,
        supervisor,
        stop,
        [("webhooks", worker)],
        tokio::time::Instant::now(),
    );
    tokio::time::timeout(Duration::from_secs(1), shutdown).await?;
    observed_exit.try_recv()?;
    assert!(matches!(
        observed.await??,
        WebhookEvent::ScheduledTask { .. }
    ));
    Ok(())
}

// Startup recovery scans all unfinished jobs in the disposable database.
static IMPORT_JOB_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL database"]
async fn import_shutdown_persists_final_snapshot_and_library_errors() -> anyhow::Result<()> {
    use anyhow::Context;
    use emby_db::repo::import_jobs;

    let _guard = IMPORT_JOB_TEST_LOCK.lock().await;
    let (_, pool) = disposable_test_pool().await?;
    let id = uuid::Uuid::new_v4();
    import_jobs::create_with_id(&pool, id, "Libraries", "https://emby.invalid").await?;
    assert!(import_jobs::mark_running(&pool, id).await?);
    let libraries = ["pending", "running", "done"].map(|name| import_jobs::ImportLibrary {
        source_library_id: name,
        name,
        collection_type: "movies",
    });
    import_jobs::register_libraries(&pool, id, &libraries).await?;
    import_jobs::mark_library_running(&pool, id, "running").await?;
    import_jobs::mark_library_completed(&pool, id, "done").await?;
    let summary = json!({"Libraries": {"Imported": 1}});
    let progress = import_jobs::ProgressUpdate {
        phase: "cancelled",
        current_name: None,
        current_type: None,
        processed: 9,
        total: 12,
        imported: 6,
        skipped: 2,
        failed: 1,
        message: "服务关闭导致导入中断",
        done: true,
        cancelled: true,
        error: Some("SERVER_SHUTDOWN: Linlang shutting down"),
        summary_json: Some(&summary),
    };
    assert!(import_jobs::update(&pool, id, &progress).await?);
    assert!(!import_jobs::update(&pool, id, &progress).await?);
    let job = import_jobs::list(&pool)
        .await?
        .into_iter()
        .find(|job| job.id == id)
        .context("missing cancelled import job")?;
    assert_eq!(job.state, "Cancelled");
    assert_eq!(job.phase, progress.phase);
    assert!(job.current_name.is_none() && job.current_type.is_none());
    assert_eq!((job.processed, job.total), (9, 12));
    assert_eq!((job.imported, job.skipped, job.failed), (6, 2, 1));
    assert_eq!(job.message, progress.message);
    assert_eq!(job.error.as_deref(), progress.error);
    assert_eq!(job.summary_json, summary);
    assert!(job.completed_at.is_some());
    let rows = import_jobs::list_libraries(&pool, &[id]).await?;
    assert_eq!(rows.len(), 3);
    for row in rows {
        if row.source_library_id == "done" {
            assert_eq!(row.state, "Completed");
            assert!(row.error.is_none());
        } else {
            assert_eq!(row.state, "Cancelled");
            assert_eq!(row.error, job.error);
        }
    }
    assert!(import_jobs::delete_finished(&pool, id).await?);
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL database"]
async fn import_jobs_cancel_interrupted_marks_cancelled_with_server_shutdown() -> anyhow::Result<()>
{
    use anyhow::Context;
    use emby_db::repo::import_jobs;

    let _guard = IMPORT_JOB_TEST_LOCK.lock().await;
    let (_, pool) = disposable_test_pool().await?;
    let id = uuid::Uuid::new_v4();
    import_jobs::create_with_id(&pool, id, "Libraries", "https://emby.invalid").await?;
    assert!(import_jobs::mark_running(&pool, id).await?);
    let libraries =
        ["running", "pending", "completed"].map(|source_library_id| import_jobs::ImportLibrary {
            source_library_id,
            name: source_library_id,
            collection_type: "movies",
        });
    import_jobs::register_libraries(&pool, id, &libraries).await?;
    import_jobs::mark_library_running(&pool, id, "running").await?;
    import_jobs::mark_library_completed(&pool, id, "completed").await?;

    assert!(import_jobs::cancel_interrupted(&pool).await? >= 1);
    let job = import_jobs::list(&pool)
        .await?
        .into_iter()
        .find(|job| job.id == id)
        .context("missing recovered import job")?;
    assert_eq!(job.state, "Cancelled");
    assert_eq!(job.phase, "cancelled");
    assert_eq!(job.message, "服务重启导致导入中断");
    assert_eq!(
        job.error.as_deref(),
        Some("SERVER_SHUTDOWN: Linlang restarted before this import finished")
    );
    assert!(job.completed_at.is_some());

    // A late completion must not overwrite the shutdown reason.
    import_jobs::mark_library_completed(&pool, id, "running").await?;
    let rows = import_jobs::list_libraries(&pool, &[id]).await?;
    assert_eq!(rows.len(), 3);
    for row in rows {
        if row.source_library_id == "completed" {
            assert_eq!(row.state, "Completed");
            assert!(row.error.is_none());
        } else {
            assert_eq!(row.state, "Cancelled");
            assert_eq!(row.error, job.error);
        }
    }
    assert!(import_jobs::delete_finished(&pool, id).await?);
    Ok(())
}

/// Fault-injection test: queue session activity and playback progress updates
/// and immediately signal graceful shutdown before the periodic flush timers
/// fire, verifying PostgreSQL receives both updates before worker exit.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn graceful_shutdown_flushes_buffered_playback_progress_and_activity() {
    let (database_url, pool) = disposable_test_pool().await.unwrap();

    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let temp_dir = tempfile::tempdir().unwrap();
    let config = server_test_config(&temp_dir.path().join("data"), database_url);
    let (fs_event_tx, _fs_event_rx) = mpsc::channel(64);
    let (state, activity_rx, progress_rx) = ServiceFactory::new(pool.clone(), config, fs_event_tx);

    let user_id = emby_db::repo::users::insert(
        &pool,
        &format!("shutdown-user-{suffix}"),
        "",
        &serde_json::json!({ "IsAdministrator": true }),
        &serde_json::json!({}),
    )
    .await
    .unwrap();
    let library_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("shutdown-lib-{suffix}"),
        "movies",
        &serde_json::json!([]),
        &serde_json::json!({}),
    )
    .await
    .unwrap();
    let item_id = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            name: "Shutdown Flush Movie".into(),
            original_title: None,
            sort_name: Some("shutdown flush movie".into()),
            item_type: "Movie".into(),
            parent_id: None,
            series_id: None,
            season_id: None,
            index_number: None,
            parent_index_number: None,
            production_year: Some(2025),
            community_rating: None,
            official_rating: None,
            date_created: chrono::Utc::now(),
            date_modified: None,
            premiere_date: None,
            end_date: None,
            run_time_ticks: Some(72_000_000_000),
            is_folder: false,
            is_synthetic: false,
            path: Some(format!("/media/shutdown-{suffix}.mkv")),
            source_group: None,
            library_id,
            overview: None,
            tagline: None,
            video_codec: None,
            audio_codec: None,
            width: None,
            height: None,
            average_frame_rate: None,
            container: Some("mkv".into()),
            size: Some(1_000_000),
            media_sources: serde_json::json!([]),
            media_streams: serde_json::json!([]),
            provider_ids: serde_json::json!({}),
            people: serde_json::json!([]),
            genres: serde_json::json!([]),
            studios: serde_json::json!([]),
            tags: serde_json::json!([]),
            chapters: serde_json::json!([]),
            external_urls: serde_json::json!([]),
            remote_trailers: serde_json::json!([]),
            locked_fields: serde_json::json!([]),
            extra_data: serde_json::json!({}),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let session_id = format!("shutdown-sess-{suffix}");
    let token = format!("shutdown-tok-{suffix}");
    let device_id = format!("dev-{suffix}");
    emby_db::repo::api_keys::insert(
        &pool,
        &token,
        "LinlangTest",
        "1.0",
        &device_id,
        1,
        "TestDevice",
        "127.0.0.1",
    )
    .await
    .unwrap();
    let mut api_key = emby_db::repo::api_keys::get_by_key(&pool, &token)
        .await
        .unwrap()
        .unwrap();
    api_key.user_id = Some(user_id);
    emby_db::repo::sessions::upsert_api_key_session(
        &pool,
        &session_id,
        &api_key,
        emby_db::repo::sessions::SessionDevice {
            id: &device_id,
            client: Some("LinlangTest"),
            name: Some("TestDevice"),
            version: Some("1.0"),
            remote: Some("127.0.0.1"),
        },
    )
    .await
    .unwrap();
    emby_db::repo::playstate::commit_report(
        &pool,
        emby_db::repo::playstate::ReportWrite {
            session_id: &session_id,
            item_id,
            now_playing: emby_db::repo::playstate::NowPlaying::Start {
                position: Some(0),
                capabilities: None,
            },
            previous: None,
            history: None,
            activity: None,
            tracks: None,
        },
    )
    .await
    .unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let activity_handle = start_activity_updater(activity_rx, pool.clone(), shutdown_rx.clone());
    let progress_handle = start_playback_progress_updater(
        progress_rx,
        state.db.clone(),
        state.media_cache.clone(),
        shutdown_rx,
    );

    let expected_ticks = 123_456_789_i64;
    state
        .session_cache
        .activity_tx
        .send(session_id.clone())
        .await
        .unwrap();
    state
        .playback_progress_tx
        .send(
            emby_playback::progress::PlaybackProgress {
                write: emby_playback::PlaybackRuntime::default().progress_write(&session_id),
                session_written: false,
                session_id: session_id.clone(),
                user_id,
                item_id,
                version_id: item_id,
                position_ticks: expected_ticks,
                run_time_ticks: Some(72_000_000_000),
                played_to_completion: Some(false),
                reported_at: chrono::Utc::now(),
            }
            .into(),
        )
        .await
        .unwrap();

    // Immediately request shutdown well before the 1s/30s flush intervals.
    shutdown_tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        activity_handle.await.unwrap();
        progress_handle.await.unwrap();
    })
    .await
    .expect("workers should flush and stop cleanly on shutdown");

    let session = emby_db::repo::sessions::get_by_id(&pool, &session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session.now_playing_position_ticks, Some(expected_ticks));

    let playstate = emby_db::repo::playstate::get(&pool, user_id, item_id)
        .await
        .unwrap()
        .expect("resume playstate should be persisted during shutdown flush");
    assert_eq!(playstate.playback_position_ticks, expected_ticks);

    emby_db::repo::libraries::delete(&pool, library_id)
        .await
        .unwrap();
    emby_db::repo::users::delete(&pool, user_id).await.unwrap();
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn realtime_directory_delete_enforces_ratio_protection_and_preserves_index()
-> anyhow::Result<()> {
    let (db_url, pool) = disposable_test_pool().await?;

    let temp = tempfile::tempdir().unwrap();
    let lib_root = temp.path().join("Movies");
    let surviving_dir = lib_root.join("Surviving");
    std::fs::create_dir_all(&surviving_dir).unwrap();
    // 20 files remain on disk so root directory is NOT empty;
    // 80 indexed files under MissingSubMount vanish (80% > 20% safety ceiling!).
    let missing_subdir = lib_root.join("MissingSubMount");
    let small_missing_subdir = lib_root.join("SmallRemoved");

    let library_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("dir-protect-{}", uuid::Uuid::new_v4().simple()),
        "movies",
        &serde_json::json!([lib_root.to_string_lossy()]),
        &serde_json::json!({}),
    )
    .await
    .unwrap();

    let insert_movie = |path: PathBuf, name: String| {
        let pool = pool.clone();
        async move {
            emby_db::repo::items::insert(
                &pool,
                &emby_db::repo::items::MediaItemInsert {
                    name,
                    item_type: "Movie".into(),
                    library_id,
                    path: Some(path.to_string_lossy().into_owned()),
                    provider_ids: serde_json::json!({}),
                    genres: serde_json::json!([]),
                    studios: serde_json::json!([]),
                    tags: serde_json::json!([]),
                    people: serde_json::json!([]),
                    media_streams: serde_json::json!([]),
                    media_sources: serde_json::json!([]),
                    chapters: serde_json::json!([]),
                    extra_data: serde_json::json!({}),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }
    };

    for i in 0..18 {
        let p = surviving_dir.join(format!("Keep{i:02}.mkv"));
        std::fs::write(&p, b"ok").unwrap();
        insert_movie(p, format!("Keep {i}")).await;
    }
    for i in 0..2 {
        let p = small_missing_subdir.join(format!("Small{i:02}.mkv"));
        insert_movie(p, format!("Small {i}")).await;
    }
    for i in 0..80 {
        let p = missing_subdir.join(format!("Drop{i:02}.mkv"));
        insert_movie(p, format!("Drop {i}")).await;
    }

    let config = server_test_config(temp.path(), db_url);
    let (fs_tx, _fs_rx) = mpsc::channel(16);
    let (state, _act_rx, _prog_rx) = ServiceFactory::new(pool.clone(), config, fs_tx);
    state
        .runtime_config
        .reload_network_services(&state.db)
        .await
        .unwrap();
    let (del_tx, mut del_rx) = mpsc::channel(256);

    // 1. 80/100 (80% > 20%) MUST be blocked -> all 100 items preserved!
    let _ = route_single_fs_event_for_test(
        &state.indexer(),
        emby_core::state::FsEvent {
            library_id: Some(library_id),
            path: missing_subdir.clone(),
            kind: emby_core::state::FsEventKind::Deleted,
        },
        Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new())),
        Arc::new(tokio::sync::Notify::new()),
        del_tx.clone(),
        Arc::new(std::sync::Mutex::new(MountProtectionState::new())),
    )
    .await;
    let remaining_after_blocked =
        emby_db::repo::items::count_library_physical_versions(&pool, library_id)
            .await
            .unwrap();
    assert_eq!(
        remaining_after_blocked, 100,
        "directory delete of 80/100 items MUST be blocked by delete-ratio protection"
    );
    assert!(del_rx.try_recv().is_err());

    // Use a fresh breaker for the independent 2/100 case. The 80/100 case tripped cooldown.
    let _ = route_single_fs_event_for_test(
        &state.indexer(),
        emby_core::state::FsEvent {
            library_id: Some(library_id),
            path: small_missing_subdir.clone(),
            kind: emby_core::state::FsEventKind::Deleted,
        },
        Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new())),
        Arc::new(tokio::sync::Notify::new()),
        del_tx,
        Arc::new(std::sync::Mutex::new(MountProtectionState::new())),
    )
    .await;
    let remaining_after_small =
        emby_db::repo::items::count_library_physical_versions(&pool, library_id)
            .await
            .unwrap();
    assert_eq!(
        remaining_after_small, 98,
        "small legitimate directory deletion (2% <= 20%) should proceed cleanly"
    );

    emby_db::repo::libraries::delete(&pool, library_id)
        .await
        .unwrap();
    Ok(())
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn real_scanner_keeps_distinct_provider_same_name_series_separate_and_updates_renamed_season_paths()
 {
    let (db_url, pool) = disposable_test_pool().await.unwrap();

    let temp = tempfile::tempdir().unwrap();
    let tv_root = temp.path().join("TV");
    let show_a_dir = tv_root.join("The Office [tmdbid-100]");
    let show_a_s1 = show_a_dir.join("Season 1");
    let show_b_dir = tv_root.join("The Office [tmdbid-200]");
    let show_b_s1 = show_b_dir.join("Season 1");
    std::fs::create_dir_all(&show_a_s1).unwrap();
    std::fs::create_dir_all(&show_b_s1).unwrap();
    std::fs::write(show_a_s1.join("S01E01.mkv"), b"show-a").unwrap();
    std::fs::write(show_b_s1.join("S01E01.mkv"), b"show-b").unwrap();

    let library_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("tv-distinct-{}", uuid::Uuid::new_v4().simple()),
        "tvshows",
        &serde_json::json!([tv_root.to_string_lossy()]),
        &serde_json::json!({}),
    )
    .await
    .unwrap();

    let config = server_test_config(&temp.path().join("data"), db_url.clone());
    let (fs_tx, _fs_rx) = mpsc::channel(16);
    let (state, _act_rx, _prog_rx) = ServiceFactory::new(pool.clone(), config, fs_tx);
    state
        .runtime_config
        .reload_network_services(&state.db)
        .await
        .unwrap();

    // 1. Real scan with two same-name, no-year Series carrying distinct [tmdbid-...] tags
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        true,
        true,
        None,
        None,
    )
    .await
    .unwrap();

    let series_rows = emby_db::repo::items::query_items(
        &pool,
        &emby_db::repo::items::ItemQuery {
            library_ids: Some(vec![library_id]),
            item_types: Some(vec!["Series".into()]),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .items;
    assert_eq!(
        series_rows.len(),
        2,
        "Same-name Series folders with distinct [tmdbid-100] vs [tmdbid-200] must NOT collide"
    );

    let episode_rows = emby_db::repo::items::query_items(
        &pool,
        &emby_db::repo::items::ItemQuery {
            library_ids: Some(vec![library_id]),
            item_types: Some(vec!["Episode".into()]),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .items;
    assert_eq!(episode_rows.len(), 2);
    assert_ne!(episode_rows[0].series_id, episode_rows[1].series_id);
    assert_ne!(episode_rows[0].entity_id, episode_rows[1].entity_id);
    assert_ne!(
        episode_rows[0].presentation_id,
        episode_rows[1].presentation_id
    );

    // 2. Rename Show A directory on disk and re-scan -> BOTH Series and Season paths update (#17)
    let show_a_id = series_rows
        .iter()
        .find(|row| row.path.as_deref() == Some(&show_a_dir.to_string_lossy()))
        .expect("Show A must exist")
        .id;
    emby_db::repo::items::update_metadata(
        &pool,
        show_a_id,
        &emby_db::repo::items::MediaItemUpdate {
            provider_ids: Some(serde_json::json!({ "Tmdb": "100" })),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let show_a_renamed = tv_root.join("The Office (2001) [tmdbid-100]");
    std::fs::rename(&show_a_dir, &show_a_renamed).unwrap();

    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        true,
        true,
        None,
        None,
    )
    .await
    .unwrap();

    let updated_series = emby_db::repo::items::get_by_id(&pool, show_a_id)
        .await
        .unwrap()
        .expect("Show A must be reused across directory rename");
    assert_eq!(
        updated_series.path.as_deref(),
        Some(show_a_renamed.to_string_lossy().as_ref())
    );
    let updated_season = emby_db::repo::items::find_synthetic_season_by_number(
        &pool,
        library_id,
        show_a_id,
        Some(1),
    )
    .await
    .unwrap()
    .expect("Season 1 must still exist");
    assert_eq!(
        updated_season.path.as_deref(),
        Some(show_a_renamed.join("Season 1").to_string_lossy().as_ref()),
        "Season folder path must update alongside renamed Series directory"
    );

    // 3. Disabled NFO reader (`read_local_metadata = false`) must ignore stale tvshow.nfo (#24)
    let show_c_dir = tv_root.join("Other Show");
    std::fs::create_dir_all(&show_c_dir).unwrap();
    let stale_nfo = show_c_dir.join("tvshow.nfo");
    std::fs::write(&stale_nfo, "<tvshow><tmdbid>100</tmdbid></tvshow>").unwrap();
    let resolve = |search: &'static str| {
        ensure_series_item(
            &pool,
            library_id,
            "Other Show",
            search,
            None,
            Some(&show_c_dir),
            Some(&stale_nfo),
            false,
        )
    };
    let resolved_without_nfo = resolve("Other Show").await.unwrap();
    assert_ne!(
        resolved_without_nfo.id, show_a_id,
        "ensure_series_item must ignore tvshow.nfo when read_local_metadata is false"
    );
    assert!(resolved_without_nfo.catalog_changed);
    assert!(!resolve("Other Show").await.unwrap().catalog_changed);
    let series_id = resolved_without_nfo.id;
    for locked in [false, true] {
        emby_db::repo::items::update_metadata(
            &pool,
            series_id,
            &emby_db::repo::items::MediaItemUpdate {
                is_locked: Some(locked),
                extra_data: Some(json!({"EditorNote":"retain"})),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let updated = resolve(if locked { "Ignored" } else { "New Name" })
            .await
            .unwrap();
        assert_eq!(updated.catalog_changed, !locked);
        let stored = items::get_by_id(&pool, series_id).await.unwrap().unwrap();
        assert_eq!(stored.extra_data["EditorNote"], "retain");
        assert_eq!(stored.extra_data["ParsedSearchName"], "New Name");
    }

    // 4. NFO trusted ID (IMDb) must take priority over conflicting folder [tmdbid-100] (P1-G)
    let show_b_id = series_rows
        .iter()
        .find(|row| row.id != show_a_id)
        .expect("Show B must exist")
        .id;
    emby_db::repo::items::update_metadata(
        &pool,
        show_b_id,
        &emby_db::repo::items::MediaItemUpdate {
            provider_ids: Some(serde_json::json!({ "Imdb": "tt200200" })),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let show_nfo_prio_dir = tv_root.join("Conflict Folder [tmdbid-100]");
    std::fs::create_dir_all(&show_nfo_prio_dir).unwrap();
    let nfo_imdb = show_nfo_prio_dir.join("tvshow.nfo");
    std::fs::write(&nfo_imdb, "<tvshow><imdbid>tt200200</imdbid></tvshow>").unwrap();
    let resolved_nfo_over_folder = ensure_series_item(
        &pool,
        library_id,
        "Conflict Folder",
        "Conflict Folder",
        None,
        Some(&show_nfo_prio_dir),
        Some(&nfo_imdb),
        true,
    )
    .await
    .unwrap();
    assert_eq!(
        resolved_nfo_over_folder.id, show_b_id,
        "tvshow.nfo IMDb ID must take precedence over conflicting folder [tmdbid-100]"
    );

    emby_db::repo::libraries::delete(&pool, library_id)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn scanner_webhooks_emit_new_deleted_respect_multiversion_and_import_silence()
-> anyhow::Result<()> {
    use anyhow::Context;
    use emby_db::repo::tasks;

    let (database_url, pool) = disposable_test_pool().await?;

    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let temp_dir = tempfile::tempdir()?;
    let media_root = temp_dir.path().join("movies");
    let movie_dir = media_root.join("Inception (2010)");
    std::fs::create_dir_all(&movie_dir)?;
    let v1 = movie_dir.join("Inception (2010) - 1080p.mkv");
    let v2 = movie_dir.join("Inception (2010) - 2160p.mkv");
    std::fs::write(&v1, b"fake-video-1080p")?;
    std::fs::write(&v2, b"fake-video-2160p")?;

    let config = server_test_config(&temp_dir.path().join("data"), database_url);
    let (fs_event_tx, _fs_event_rx) = mpsc::channel(64);
    let (webhook_tx, mut webhook_rx) = mpsc::channel(128);
    let (state, _activity_rx, _progress_rx) =
        ServiceFactory::new(pool.clone(), config, fs_event_tx);
    state
        .runtime_config
        .reload_network_services(&state.db)
        .await
        .unwrap();
    let state = state.with_webhook_sender(webhook_tx);
    state.library_events().set_deleted_webhook_subscribers(true);

    let library_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("webhook-scan-lib-{suffix}"),
        "movies",
        &serde_json::json!([media_root.to_string_lossy()]),
        &serde_json::json!({ "LinlangAllowMassDelete": true }),
    )
    .await?;

    // 1. Scan 2 sibling versions in one movie folder -> only 1 library.new event (for the newly created entity).
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        false,
        false,
        None,
        None,
    )
    .await?;

    let mut new_events = Vec::new();
    while let Ok(ev) = webhook_rx.try_recv() {
        if let emby_core::webhook::WebhookEvent::LibraryNew { item_ids, .. } = ev {
            new_events.extend(item_ids);
        }
    }
    assert_eq!(
        new_events.len(),
        1,
        "multi-version movie folder must emit exactly one library.new event, got {new_events:?}"
    );

    // 2. Remove one file and re-scan -> emits library.deleted with summary.
    std::fs::remove_file(&v2)?;
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        true,
        false,
        None,
        None,
    )
    .await?;

    let mut deleted_paths = Vec::new();
    while let Ok(ev) = webhook_rx.try_recv() {
        if let emby_core::webhook::WebhookEvent::LibraryDeleted { items, .. } = ev {
            deleted_paths.extend(items.into_iter().filter_map(|i| i.path));
        }
    }
    assert_eq!(deleted_paths.len(), 1);
    assert_eq!(deleted_paths[0], v2.to_string_lossy());

    // 3. During active Emby library import, both library.new and library.deleted stay silent.
    let _import_guard = state.indexing.begin_library_import(library_id);
    let imported_movie = media_root.join("Interstellar (2014).mkv");
    std::fs::write(&imported_movie, b"fake-video")?;
    std::fs::remove_file(&v1)?;
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        true,
        true,
        None,
        None,
    )
    .await?;
    assert!(
        webhook_rx.try_recv().is_err(),
        "library import must suppress library.new and library.deleted webhooks"
    );
    drop(_import_guard);

    // A flat library can contain several films alongside alternate files.
    for file in ["甲.1080p.mkv", "甲.2160p.mkv", "乙.mkv"] {
        std::fs::write(media_root.join(file), b"video")?;
    }
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        false,
        false,
        None,
        None,
    )
    .await?;
    let mut owners = Vec::new();
    for file in ["甲.1080p.mkv", "甲.2160p.mkv", "乙.mkv"] {
        let movie = items::get_by_path_projected(
            &pool,
            None,
            &media_root.join(file).to_string_lossy(),
            Default::default(),
        )
        .await?
        .context("missing loose movie")?;
        owners.push((movie.entity_id, movie.presentation_id));
    }
    assert_eq!(owners[0], owners[1]);
    assert_ne!(owners[0].0, owners[2].0);

    // Realtime deletions carry the same IDs as scan summaries, but do not
    // enqueue snapshots when no subscriber wants library.deleted.
    while webhook_rx.try_recv().is_ok() {}
    for (file, subscribed) in [("乙.mkv", true), ("甲.2160p.mkv", false)] {
        state
            .library_events()
            .set_deleted_webhook_subscribers(subscribed);
        let path = media_root.join(file);
        let item =
            items::get_by_path_projected(&pool, None, &path.to_string_lossy(), Default::default())
                .await?
                .context("indexed movie")?;
        if subscribed {
            items::update_metadata(
                &pool,
                item.id,
                &items::MediaItemUpdate {
                    provider_ids: Some(json!({"Tmdb": "7654321"})),
                    ..Default::default()
                },
            )
            .await?;
        }
        std::fs::remove_file(&path)?;
        let (tx, mut rx) = mpsc::channel(1);
        let retries = route_single_fs_event_for_test(
            &state.indexer(),
            emby_core::state::FsEvent {
                library_id: subscribed.then_some(library_id),
                path: path.clone(),
                kind: emby_core::state::FsEventKind::Deleted,
            },
            Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new())),
            Arc::new(tokio::sync::Notify::new()),
            tx,
            Arc::new(std::sync::Mutex::new(MountProtectionState::new())),
        )
        .await;
        assert!(retries.is_empty());
        assert!(rx.try_recv().is_ok());
        assert!(items::get_by_id(&pool, item.id).await?.is_none());
        if subscribed {
            let emby_core::webhook::WebhookEvent::LibraryDeleted { items, .. } =
                webhook_rx.try_recv()?
            else {
                anyhow::bail!("missing deletion summary");
            };
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].id, item.id);
            assert_eq!(items[0].provider_ids["Tmdb"], "7654321");
        }
        assert!(webhook_rx.try_recv().is_err());
    }

    // 4. The application completion path must observe a cancellation recorded in the DB.
    emby_app::tasks::ensure_builtin_tasks(&pool).await?;
    let key = emby_app::tasks::REFRESH_LIBRARY_TASK_KEY;
    let task = tasks::get_by_key(&pool, key)
        .await?
        .context("missing library refresh task")?;
    for expected in [
        tasks::TaskCompletionStatus::Completed,
        tasks::TaskCompletionStatus::Cancelled,
    ] {
        assert_eq!(
            tasks::start_returning_key(&pool, &task.id).await?,
            tasks::StartTaskKeyResult::Started(key.into())
        );
        if expected == tasks::TaskCompletionStatus::Cancelled {
            assert!(matches!(
                tasks::request_cancel(&pool, &task.id).await?,
                tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
            ));
        }
        let finished = emby_app::tasks::finish_by_key(&pool, key, None)
            .await?
            .context("missing task completion")?;
        assert_eq!(finished.status, expected);
    }

    emby_db::repo::libraries::delete(&pool, library_id).await?;
    Ok(())
}

async fn with_watcher_database<F>(
    check: impl FnOnce(String, emby_db::PgPool) -> F + Send + 'static,
) -> anyhow::Result<()>
where
    F: Future<Output = anyhow::Result<()>> + Send + 'static,
{
    use sqlx::ConnectOptions;

    // Restart restores a database-wide plan, and the scheduled refresh scans
    // every library. It must never ingest another test's in-progress fixture.
    let (_, admin) = disposable_test_pool().await?;
    let name = format!("linlang_watcher_{}_test", uuid::Uuid::new_v4().simple());
    let options = admin.connect_options().as_ref().clone().database(&name);
    let url = options.to_url_lossy().to_string();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await?;
    let result = tokio::spawn(async move {
        let pool = create_pool(&url, 4).await?;
        run_migrations(&pool).await?;
        check(url, pool).await
    })
    .await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&admin)
    .await?;
    result?
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires a disposable PostgreSQL test database"]
async fn interrupted_library_scan_preserves_old_items_and_resumes_without_duplicates()
-> anyhow::Result<()> {
    with_watcher_database(check_interrupted_scan).await
}

async fn stop_watcher_after_first_insert(
    mut state: ServiceFactory,
    tx: mpsc::Sender<FsEvent>,
    rx: mpsc::Receiver<FsEvent>,
    id: i64,
    root: PathBuf,
) -> anyhow::Result<Vec<(i64, String)>> {
    use emby_core::jobs::CancelReason;
    use std::time::Instant;
    let inventory = || items::list_scoped_physical_paths_after(&state.db, id, &[], None, 4);
    state.budget.io_semaphore = Arc::new(tokio::sync::Semaphore::new(0));
    tx.send(FsEvent {
        library_id: Some(id),
        path: root,
        kind: emby_core::state::FsEventKind::ManualRefresh,
    })
    .await?;
    let (workers, _) = start_fs_watcher(
        rx,
        state.indexer(),
        Arc::new(std::sync::Mutex::new(MountProtectionState::new())),
        state.jobs.subscribe_job_shutdown(),
    )
    .await;
    // The one-slot input frees capacity when the debounce worker takes the event.
    drop(tx.reserve().await?);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(
        emby_core::config::DEFAULT_FS_WATCHER_DEBOUNCE_SECS,
    ))
    .await;
    tokio::time::resume();
    let pause = tokio::time::timeout(
        Duration::from_secs(10),
        pause_after_first_directory(&state.budget.io_semaphore),
    )
    .await??;
    // A directory has been read, but its insert may still be in flight.
    let deadline = Instant::now() + Duration::from_secs(10);
    let partial = loop {
        let rows = inventory().await?;
        if rows.len() > 1 {
            break rows;
        }
        anyhow::ensure!(Instant::now() < deadline, "first directory never committed");
        tokio::task::yield_now().await;
    };
    state.jobs.cancel_all_jobs(CancelReason::ServerShutdown);
    drop(pause);
    for (_, worker) in workers {
        worker.await?;
    }
    Ok(partial)
}

async fn scan_recovery_pending(pool: &emby_db::PgPool, id: i64) -> anyhow::Result<bool> {
    use anyhow::Context;
    let raw = emby_db::repo::settings::get(pool, "indexing.interrupted_libraries")
        .await?
        .context("missing scan recovery plan")?;
    let plan: std::collections::HashMap<i64, HashSet<PathBuf>> = serde_json::from_str(&raw)?;
    Ok(plan.contains_key(&id))
}

async fn wait_for_scan_recovery(pool: &emby_db::PgPool, id: i64) -> anyhow::Result<()> {
    use std::time::Instant;
    let deadline = Instant::now() + Duration::from_secs(10);
    while scan_recovery_pending(pool, id).await? {
        anyhow::ensure!(
            Instant::now() < deadline,
            "scan was not acknowledged on restart"
        );
        tokio::task::yield_now().await;
    }
    Ok(())
}

async fn scan_completed(pool: &emby_db::PgPool, id: i64) -> anyhow::Result<bool> {
    use anyhow::Context;
    Ok(libraries::get_by_id(pool, id)
        .await?
        .context("library")?
        .last_scan_at
        .is_some())
}

async fn check_interrupted_scan(database_url: String, pool: emby_db::PgPool) -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let [a, b] = ["A", "B"].map(|name| temp.path().join(name));
    let previous = b.join("Previous.mkv");
    let first = a.join("First.mkv");
    let last = b.join("Last.mkv");
    let options = json!({
        "LinlangAllowMassDelete": true,
        "LinlangRefreshMetadataDuringLibraryScan": false,
        "LinlangExtractMediaInfoDuringLibraryScan": false,
    });
    let id =
        seed_mount_test_library_and_movies(&pool, &b, &options, std::slice::from_ref(&previous))
            .await?;
    tokio::fs::create_dir_all(&a).await?;
    libraries::update(&pool, id, None, Some(&json!([a, b])), None).await?;
    let inventory = || items::list_scoped_physical_paths_after(&pool, id, &[], None, 4);
    let old = inventory().await?;
    tokio::fs::remove_file(&previous).await?;
    tokio::fs::write(&first, b"first").await?;
    tokio::fs::write(&last, b"last").await?;

    let service = || {
        let config = server_test_config(&temp.path().join("data"), database_url.clone());
        let (tx, rx) = mpsc::channel(1);
        let (state, _, _) = ServiceFactory::new(pool.clone(), config, tx.clone());
        (state, tx, rx)
    };
    let (state, tx, rx) = service();
    state
        .runtime_config
        .reload_network_services(&state.db)
        .await?;
    let partial = stop_watcher_after_first_insert(state, tx, rx, id, a).await?;
    assert_eq!(partial.len(), 2);
    assert!(partial.starts_with(&old));
    assert_eq!(partial[1].1, first.to_string_lossy());
    assert_eq!(inventory().await?, partial);
    assert!(!scan_completed(&pool, id).await?);
    assert!(scan_recovery_pending(&pool, id).await?);

    // The new dispatcher must replay the interrupted scan without another event.
    tokio::fs::write(&previous, b"fake-video").await?;
    let (restarted, _tx, rx) = service();
    restarted
        .runtime_config
        .reload_network_services(&restarted.db)
        .await?;
    check_resumed_library(&restarted, rx, id, &partial, &last).await
}

async fn check_resumed_library(
    restarted: &ServiceFactory,
    rx: mpsc::Receiver<FsEvent>,
    id: i64,
    partial: &[(i64, String)],
    last: &std::path::Path,
) -> anyhow::Result<()> {
    use emby_core::jobs::CancelReason;
    let pool = &restarted.db;
    let inventory = || items::list_scoped_physical_paths_after(pool, id, &[], None, 4);
    let mut events = restarted.ws_broadcast_tx.subscribe();
    let (workers, handle) = start_fs_watcher(
        rx,
        restarted.indexer(),
        Arc::new(std::sync::Mutex::new(MountProtectionState::new())),
        restarted.jobs.subscribe_job_shutdown(),
    )
    .await;
    wait_for_scan_recovery(pool, id).await?;
    let complete = inventory().await?;
    assert_eq!(complete.len(), 3);
    assert!(complete.starts_with(partial));
    assert_eq!(complete[2].1, last.to_string_lossy());
    assert!(scan_completed(pool, id).await?);
    let event: serde_json::Value = serde_json::from_str(&events.try_recv()?)?;
    assert_eq!(
        event["Data"]["ItemsAdded"],
        json!([complete[2].0.to_string()])
    );
    assert_eq!(event["Data"]["ItemsRemoved"], json!([]));

    let (_cancel, cancel_rx) = watch::channel(false);
    emby_app::tasks::ScanHandle::refresh_library(&handle, cancel_rx)
        .await
        .map_err(anyhow::Error::msg)?;
    restarted.jobs.cancel_all_jobs(CancelReason::ServerShutdown);
    for (_, worker) in workers {
        worker.await?;
    }
    assert_eq!(inventory().await?, complete);
    assert!(
        events.is_empty(),
        "unchanged rescan published another change"
    );
    assert!(!scan_recovery_pending(pool, id).await?);
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL via TEST_DATABASE_URL"]
async fn watcher_incremental_sidecar_refresh_updates_changed_slots_and_nfo_only()
-> anyhow::Result<()> {
    with_watcher_database(check_watcher_sidecar_recovery).await
}

async fn check_watcher_sidecar_recovery(
    database_url: String,
    pool: emby_db::PgPool,
) -> anyhow::Result<()> {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let temp_dir = tempfile::tempdir().unwrap();
    let media_root = temp_dir.path().join("movies");
    let movie_dir = media_root.join("Blade Runner (1982)");
    std::fs::create_dir_all(&movie_dir).unwrap();
    let video = movie_dir.join("Blade Runner (1982).mkv");
    let nfo = movie_dir.join("Blade Runner (1982).nfo");
    let poster = movie_dir.join("poster.jpg");
    let logo = movie_dir.join("clearlogo.png");
    let fanart = movie_dir.join("fanart.jpg");
    std::fs::write(&video, b"fake-video").unwrap();
    std::fs::write(
        &nfo,
        "<movie><title>Blade Runner</title><plot>Original plot</plot><tmdbid>78</tmdbid></movie>",
    )
    .unwrap();
    std::fs::write(&poster, b"\xff\xd8\xff\xe0poster-v1").unwrap();
    std::fs::write(&logo, b"\x89PNG\r\n\x1a\nlogo-v1").unwrap();

    let config = server_test_config(&temp_dir.path().join("data"), database_url);
    let (fs_event_tx, _fs_event_rx) = mpsc::channel(64);
    let (state, _activity_rx, _progress_rx) =
        ServiceFactory::new(pool.clone(), config, fs_event_tx);
    state
        .runtime_config
        .reload_network_services(&state.db)
        .await
        .unwrap();

    let library_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("sidecar-refresh-lib-{suffix}"),
        "movies",
        &serde_json::json!([media_root.to_string_lossy()]),
        &serde_json::json!({
            "LinlangAllowMassDelete": true,
            "LinlangRefreshMetadataDuringLibraryScan": true
        }),
    )
    .await
    .unwrap();

    // 1. Initial full scan imports NFO, poster (Primary), and clearlogo (Logo).
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        false,
        false,
        None,
        None,
    )
    .await
    .unwrap();
    let item = emby_db::repo::items::get_by_path_projected(
        &pool,
        None,
        &video.to_string_lossy(),
        Default::default(),
    )
    .await
    .unwrap()
    .expect("movie indexed");
    assert_eq!(item.overview.as_deref(), Some("Original plot"));
    let primary_v1 = item.image_tags["Primary"].as_str().unwrap().to_string();
    let logo_v1 = item.image_tags["Logo"].as_str().unwrap().to_string();
    assert!(
        item.backdrop_image_tags
            .as_array()
            .is_none_or(Vec::is_empty),
        "no fanart yet"
    );

    // 2. Full scan after dropping fanart.jpg backfills the empty Backdrop slot
    // without overwriting Primary or Logo.
    std::fs::write(&fanart, b"\xff\xd8\xff\xe0fanart-v1").unwrap();
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        None,
        false,
        false,
        None,
        None,
    )
    .await
    .unwrap();
    let after_backfill = emby_db::repo::items::get_by_id(&pool, item.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_backfill.image_tags["Primary"], primary_v1);
    assert_eq!(after_backfill.image_tags["Logo"], logo_v1);
    let backdrop_v1 = after_backfill.backdrop_image_tags[0]
        .as_str()
        .unwrap()
        .to_string();

    // 3. Watcher incremental event on poster.jpg with NEW bytes updates ONLY
    // Primary; Logo and Backdrop remain untouched.
    std::fs::write(&poster, b"\xff\xd8\xff\xe0poster-v2-changed").unwrap();
    let poster_change = std::collections::HashSet::from([poster.clone()]);
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        Some(&poster_change),
        false,
        false,
        None,
        None,
    )
    .await
    .unwrap();
    let after_poster = emby_db::repo::items::get_by_id(&pool, item.id)
        .await
        .unwrap()
        .unwrap();
    let primary_v2 = after_poster.image_tags["Primary"]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(
        primary_v2, primary_v1,
        "poster.jpg change must update Primary tag"
    );
    assert_eq!(after_poster.image_tags["Logo"], logo_v1);
    assert_eq!(after_poster.backdrop_image_tags[0], backdrop_v1);

    // 4. Watcher incremental event on fanart.jpg replaces slot 0 in place (no duplicate append).
    std::fs::write(&fanart, b"\xff\xd8\xff\xe0fanart-v2-changed").unwrap();
    let fanart_change = std::collections::HashSet::from([fanart.clone()]);
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        Some(&fanart_change),
        false,
        false,
        None,
        None,
    )
    .await
    .unwrap();
    let after_fanart = emby_db::repo::items::get_by_id(&pool, item.id)
        .await
        .unwrap()
        .unwrap();
    let backdrops = after_fanart.backdrop_image_tags.as_array().unwrap();
    assert_eq!(
        backdrops.len(),
        1,
        "replacing fanart.jpg must replace slot 0, not append"
    );
    assert_ne!(backdrops[0].as_str().unwrap(), backdrop_v1);
    assert_eq!(after_fanart.image_tags["Primary"], primary_v2);

    check_partial_watcher_nfo(&state, library_id, item.id, &movie_dir, &nfo).await;
    replay_watcher_changes_after_restart(&state, library_id, &poster, &nfo).await;
    let restored = items::get_by_id(&pool, item.id).await.unwrap().unwrap();
    assert_eq!(restored.overview.as_deref(), Some("Recovered plot"));
    assert_ne!(restored.image_tags["Primary"], primary_v2);
    assert_eq!(restored.image_tags["Logo"], logo_v1);

    // 6. Locked item ignores Watcher sidecar NFO and image changes.
    emby_db::repo::items::update_metadata(
        &pool,
        item.id,
        &emby_db::repo::items::MediaItemUpdate {
            is_locked: Some(true),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    std::fs::write(&poster, b"\xff\xd8\xff\xe0poster-v3-locked").unwrap();
    std::fs::write(
        &nfo,
        "<movie><title>Blade Runner</title><plot>Should be ignored</plot><tmdbid>78</tmdbid></movie>",
    )
    .unwrap();
    let both = std::collections::HashSet::from([poster.clone(), nfo.clone()]);
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        Some(&both),
        false,
        false,
        None,
        None,
    )
    .await
    .unwrap();
    let after_locked = emby_db::repo::items::get_by_id(&pool, item.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after_locked.image_tags["Primary"],
        restored.image_tags["Primary"]
    );
    assert_eq!(after_locked.overview.as_deref(), Some("Recovered plot"));

    watcher_edits_during_scrape_backoff(&state, library_id, &media_root)
        .await
        .unwrap();

    emby_db::repo::libraries::delete(&pool, library_id).await?;
    Ok(())
}

async fn check_partial_watcher_nfo(
    state: &ServiceFactory,
    library_id: i64,
    item_id: i64,
    movie_dir: &Path,
    nfo: &Path,
) {
    // 5. Watcher incremental event on a partial NFO updates unlocked plot locally
    // without online providers and WITHOUT wiping previously scraped TMDB arrays.
    let seeded_people = serde_json::json!([{"Name": "Harrison Ford", "Type": "Actor"}]);
    let seeded_genres = serde_json::json!(["Sci-Fi"]);
    let seeded_studios = serde_json::json!([{"Name": "Warner Bros."}]);
    let seeded_tags = serde_json::json!(["cyberpunk"]);
    emby_db::repo::items::update_metadata(
        &state.db,
        item_id,
        &emby_db::repo::items::MediaItemUpdate {
            people: Some(seeded_people.clone()),
            genres: Some(seeded_genres.clone()),
            studios: Some(seeded_studios.clone()),
            tags: Some(seeded_tags.clone()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let before_nfo = emby_db::repo::items::get_by_id(&state.db, item_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before_nfo.people[0]["Name"], seeded_people[0]["Name"]);
    // A newly discovered banner schedules backfill. Reusing the existing
    // canonical metadata must not suppress the explicit NFO change.
    std::fs::write(movie_dir.join("banner.jpg"), b"\xff\xd8\xff\xe0banner").unwrap();
    std::fs::write(
        nfo,
        "<movie><title>Blade Runner</title><plot>Updated local plot</plot><tmdbid>78</tmdbid></movie>",
    )
    .unwrap();
    let nfo_change = std::collections::HashSet::from([nfo.to_owned()]);
    run_library_scan(
        &state.indexer(),
        Some(library_id),
        Some(&nfo_change),
        false,
        false,
        None,
        None,
    )
    .await
    .unwrap();
    let after_nfo = emby_db::repo::items::get_by_id(&state.db, item_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_nfo.overview.as_deref(), Some("Updated local plot"));
    assert!(after_nfo.image_tags["Banner"].is_string());
    assert_eq!(after_nfo.people, before_nfo.people);
    assert_eq!(after_nfo.genres, seeded_genres);
    assert_eq!(after_nfo.studios, seeded_studios);
    assert_eq!(after_nfo.tags, seeded_tags);
}

async fn replay_watcher_changes_after_restart(
    state: &ServiceFactory,
    library_id: i64,
    poster: &Path,
    nfo: &Path,
) {
    // Drain accepted edits during shutdown, then run the restored full scan
    // through the real dispatcher. A plain full scan skips these occupied slots.
    std::fs::write(poster, b"\xff\xd8\xff\xe0poster-v3-restart").unwrap();
    std::fs::write(
        nfo,
        "<movie><title>Blade Runner</title><plot>Recovered plot</plot><tmdbid>78</tmdbid></movie>",
    )
    .unwrap();
    let (tx, rx) = mpsc::channel(2);
    for path in [poster, nfo] {
        tx.send(emby_core::state::FsEvent {
            library_id: Some(library_id),
            path: path.to_owned(),
            kind: emby_core::state::FsEventKind::Modified,
        })
        .await
        .unwrap();
    }
    let (_stop, shutdown) = watch::channel(true);
    let (workers, _) = start_fs_watcher(
        rx,
        state.indexer(),
        Arc::new(std::sync::Mutex::new(MountProtectionState::new())),
        shutdown,
    )
    .await;
    for (_, worker) in workers {
        worker.await.unwrap();
    }
    let pending = emby_db::repo::settings::get(&state.db, "indexing.interrupted_libraries")
        .await
        .unwrap()
        .unwrap();
    let plan: std::collections::HashMap<i64, HashSet<PathBuf>> =
        serde_json::from_str(&pending).unwrap();
    assert_eq!(
        plan[&library_id],
        HashSet::from([poster.to_owned(), nfo.to_owned()])
    );

    let (_tx, rx) = mpsc::channel(2);
    let (stop, shutdown) = watch::channel(false);
    let (workers, handle) = start_fs_watcher(
        rx,
        state.indexer(),
        Arc::new(std::sync::Mutex::new(MountProtectionState::new())),
        shutdown,
    )
    .await;
    let (_cancel, cancel_rx) = watch::channel(false);
    emby_app::tasks::ScanHandle::refresh_library(&handle, cancel_rx)
        .await
        .unwrap();
    stop.send(true).unwrap();
    for (_, worker) in workers {
        worker.await.unwrap();
    }
}

async fn seed_delayed_scrape(
    pool: &emby_db::PgPool,
    item: &emby_db::models::MediaItemRow,
) -> anyhow::Result<()> {
    use emby_db::repo::scrape_tracking::{self as tracking, ScrapeResult};
    assert_eq!(item.provider_ids, json!({}));
    items::update_metadata(
        pool,
        item.id,
        &items::MediaItemUpdate {
            name: Some("Edited name".into()),
            locked_fields: Some(json!(["Name"])),
            ..Default::default()
        },
    )
    .await?;
    let job = emby_db::models::ScrapeQueueItem {
        library_id: item.library_id,
        item_id: item.id,
        name: item.name.clone(),
        item_type: item.r#type.clone(),
        media_path: item.path.clone(),
        ..Default::default()
    };
    assert_eq!(tracking::enqueue_scan_scrapes(pool, &[job]).await?.0, 1);
    let queued = tracking::queue_row_snapshot(pool, item.id).await?;
    tracking::settle_scrape_attempt(
        pool,
        item.id,
        ScrapeResult::RetryableFailure("temporary"),
        None,
        &tracking::QueueSettlement::Queued(queued),
    )
    .await?;
    Ok(())
}

async fn watcher_edits_during_scrape_backoff(
    state: &ServiceFactory,
    library_id: i64,
    root: &Path,
) -> anyhow::Result<()> {
    use emby_db::repo::scrape_tracking::{self as tracking, ScrapeResult};
    let pool = &state.db;
    let dir = root.join("Unmatched (1984)");
    std::fs::create_dir_all(&dir)?;
    let video = dir.join("Unmatched (1984).mkv");
    let nfo = video.with_extension("nfo");
    let poster = dir.join("poster.jpg");
    std::fs::write(&video, b"unmatched-video")?;
    let scan = async |path: &Path| {
        let paths = HashSet::from([path.to_owned()]);
        run_library_scan(
            &state.indexer(),
            Some(library_id),
            Some(&paths),
            false,
            false,
            None,
            None,
        )
        .await
    };
    scan(&video).await?;
    let item =
        items::get_by_path_projected(pool, None, &video.to_string_lossy(), Default::default())
            .await?
            .unwrap();
    seed_delayed_scrape(pool, &item).await?;
    let history = async || tracking::get_entity_scrape_states(pool, &[item.entity_id]).await;
    let before = history().await?;
    assert!(before[&item.entity_id].next_retry_at.is_some());

    // The first NFO and missing artwork both qualify for automatic enrichment.
    // Apply only the observed edit, without acknowledging the delayed attempt.
    std::fs::write(
        &nfo,
        "<movie><title>From file</title><plot>First plot</plot></movie>",
    )?;
    std::fs::write(&poster, b"\xff\xd8\xff\xe0first poster")?;
    scan(&nfo).await?;
    let edited = items::get_by_id(pool, item.id).await?.unwrap();
    assert_eq!(edited.name, "Edited name");
    assert_eq!(edited.overview.as_deref(), Some("First plot"));
    assert!(edited.image_tags.get("Primary").is_none());
    assert_eq!(
        tracking::scrape_counts(pool, Some(library_id)).await?,
        (1, 1, 0)
    );
    let after = history().await?;
    assert_eq!(
        after[&item.entity_id].next_retry_at,
        before[&item.entity_id].next_retry_at
    );
    assert_eq!(
        after[&item.entity_id].attempted_at,
        before[&item.entity_id].attempted_at
    );

    // NoMatch has a deadline but no queued job. The poster event must not
    // re-read unrelated NFO fields, even though the movie still has no ID.
    let queued = tracking::queue_row_snapshot(pool, item.id).await?;
    tracking::settle_scrape_attempt(
        pool,
        item.id,
        ScrapeResult::NoMatch,
        None,
        &tracking::QueueSettlement::Manual(queued),
    )
    .await?;
    std::fs::write(&nfo, "<movie><plot>Next plot</plot></movie>")?;
    scan(&poster).await?;
    let illustrated = items::get_by_id(pool, item.id).await?.unwrap();
    assert!(illustrated.image_tags["Primary"].is_string());
    assert_eq!(illustrated.overview.as_deref(), Some("First plot"));
    assert_eq!(
        tracking::scrape_counts(pool, Some(library_id)).await?,
        (0, 0, 1)
    );

    let queued = tracking::queue_row_snapshot(pool, item.id).await?;
    tracking::settle_scrape_attempt(
        pool,
        item.id,
        ScrapeResult::PermanentFailure("terminal"),
        None,
        &tracking::QueueSettlement::Manual(queued),
    )
    .await?;
    scan(&nfo).await?;
    let corrected = items::get_by_id(pool, item.id).await?.unwrap();
    assert_eq!(corrected.overview.as_deref(), Some("Next plot"));
    assert_eq!(corrected.image_tags, illustrated.image_tags);
    assert_eq!(
        tracking::scrape_counts(pool, Some(library_id)).await?,
        (0, 1, 0)
    );
    assert!(history().await?[&item.entity_id].next_retry_at.is_none());
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn disable_transparent_huge_pages_sets_prctl_flag() {
    crate::disable_transparent_huge_pages();
    // SAFETY: `PR_GET_THP_DISABLE` takes no pointers and returns 1 when THP is disabled.
    let status = unsafe { libc::prctl(libc::PR_GET_THP_DISABLE, 0, 0, 0, 0) };
    assert_eq!(
        status, 1,
        "PR_GET_THP_DISABLE should report 1 after opt-out"
    );
}

#[cfg(feature = "native-probe")]
#[tokio::test]
async fn jemalloc_process_probes_real_media_clip_via_libavformat_without_crash() {
    let fixtures_required = std::env::var("LINLANG_REQUIRE_NATIVE_PROBE_FIXTURES")
        .or_else(|_| std::env::var("CI"))
        .is_ok_and(|raw| {
            let value = raw.trim().to_ascii_lowercase();
            !matches!(value.as_str(), "" | "0" | "false" | "no" | "off")
        });
    let ffmpeg_check = std::process::Command::new("ffmpeg")
        .arg("-version")
        .output();
    match ffmpeg_check {
        Ok(out) if out.status.success() => {}
        _ if !fixtures_required => return,
        Ok(out) => panic!(
            "required ffmpeg -version failed (status: {}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        ),
        Err(err) => panic!("could not run required ffmpeg -version: {err}"),
    }

    let dir = std::env::temp_dir().join(format!(
        "linlang-server-jemalloc-probe-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let clip_path = dir.join("smoke.mp4");
    let output = std::process::Command::new("ffmpeg")
        .args([
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=green:s=320x240:r=24:d=1",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000:duration=1",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-ac",
            "2",
            "-ar",
            "48000",
            "-shortest",
        ])
        .arg(&clip_path)
        .output()
        .expect("ffmpeg should run");
    assert!(
        output.status.success(),
        "ffmpeg smoke clip failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let source = emby_media::strm::MediaSource::local(&clip_path);
    let probe_semaphore = Arc::new(tokio::sync::Semaphore::new(2));
    let resolved =
        emby_app::media_probe::resolve_media_probe(emby_app::media_probe::MediaProbeRequest {
            intent: emby_app::media_probe::ProbeIntent::Playback,
            source: &source,
            media_path: Some(&clip_path),
            data_dir: &dir,
            prefer_sidecar: false,
            content: (1, 0),
            persist_mode: emby_core::settings::MediaInfoPersistMode::Off,
            allow_live_probe: true,
            allow_remote_strm_probe: false,
            remote_strm_interval_ms: 0,
            probe_semaphore: &probe_semaphore,
            background_cpu_budget: None,
            background_probe_gate: None,
            remote_strm_throttle: None,
            known_sibling_sidecar: Some(None),
            check_central_sidecar: false,
            known_local_file_size: None,
        })
        .await
        .expect("resolve_media_probe should succeed under jemalloc")
        .expect("live probe should return metadata");

    let db_fields = resolved.to_db_fields().unwrap();
    assert!(db_fields.has_av_stream);
    assert_eq!(db_fields.video_codec.as_deref(), Some("h264"));
    assert_eq!(db_fields.audio_codec.as_deref(), Some("aac"));
    assert_eq!(db_fields.width, Some(320));
    assert_eq!(db_fields.height, Some(240));

    let streams = &resolved.source_info.media_streams;
    let video = streams
        .iter()
        .find(|s| s.width.is_some())
        .expect("video stream should be extracted");
    assert_eq!(video.width, Some(320));
    assert_eq!(video.height, Some(240));
    assert_eq!(video.bit_depth, Some(8));

    let audio = streams
        .iter()
        .find(|s| s.channels.is_some())
        .expect("audio stream should be extracted");
    assert_eq!(audio.channels, Some(2));
    assert_eq!(audio.sample_rate, Some(48_000));
    assert_eq!(audio.channel_layout.as_deref(), Some("stereo"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn startup_distinguishes_missing_config_from_a_failed_read_or_corruption() {
    assert_eq!(
        crate::initial_clouddrive_config(true, None),
        Ok(emby_clouddrive::CloudDriveConfig::default())
    );
    assert!(crate::initial_clouddrive_config(false, None).is_err());
    assert!(crate::initial_clouddrive_config(true, Some("{")).is_err());
    assert_eq!(
        crate::initial_playback_config(true, None).retention_days,
        90
    );
    for (loaded, raw) in [(false, None), (true, Some("{"))] {
        let cfg = crate::initial_playback_config(loaded, raw);
        assert!(!cfg.enabled);
        assert_eq!(cfg.retention_days, 0);
        assert_eq!(cfg.effective_min_duration_secs(), 0);
    }
}

#[cfg(test)]
#[tokio::test]
async fn marker_detection_propagates_cancellation_check_failure() -> anyhow::Result<()> {
    use emby_app::tasks;
    let state = shutdown_test_state()?;
    state.db.close().await;
    let run = emby_db::repo::tasks::ClaimedTaskRun {
        key: tasks::INTRO_MARKERS_TASK_KEY.into(),
        started_at: chrono::Utc::now(),
    };
    let check = emby_db::repo::tasks::is_run_cancelling_or_superseded(&state.db, &run).await;
    let Err(error) = check else {
        anyhow::bail!("closed pool returned a cancellation decision");
    };
    assert!(!error.is_retryable_db_error());
    let adapters = state.background_jobs();
    assert_eq!(
        tasks::BackgroundTaskHooks::detect_markers(&adapters, &run).await,
        Err(error.to_string())
    );
    Ok(())
}

#[tokio::test]
async fn bind_http_listener_reports_invalid_address_and_occupied_port_as_errors()
-> anyhow::Result<()> {
    let mut cfg = AppConfig {
        database_url: "postgres://localhost/unused".into(),
        database_max_connections: 1,
        server_host: "not-a-valid-ip".into(),
        server_port: 8096,
        ffmpeg_path: PathBuf::from("ffmpeg"),
        ffprobe_path: PathBuf::from("ffprobe"),
        transcode_dir: std::env::temp_dir(),
        cache_dir: std::env::temp_dir(),
        config_dir: std::env::temp_dir(),
        data_dir: std::env::temp_dir(),
        server_id: "bind-test".into(),
        web_dir: None,
    };
    assert!(bind_http_listener(&cfg).await.is_err());

    cfg.server_host = "127.0.0.1".into();
    cfg.server_port = 0;
    let first = bind_http_listener(&cfg).await.map_err(anyhow::Error::msg)?;
    let occupied_port = first.local_addr()?.port();

    cfg.server_port = occupied_port;
    assert!(
        bind_http_listener(&cfg).await.is_err(),
        "binding an already-occupied port must fail before workers start"
    );
    drop(first);
    Ok(())
}

#[test]
fn server_exit_returns_failure_for_refused_or_failed_restart_and_server_error() {
    use emby_media::transcode::ShutdownReport;

    let clean = ShutdownReport::default();
    let dirty = ShutdownReport {
        remaining_processes: 1,
        remaining_launches: 0,
    };

    // Refused restart due to dirty backup cleanup -> Failure, restart() never invoked.
    let mut invoked = false;
    assert_eq!(
        resolve_server_exit(ServerControl::Restart, false, false, clean, None, || {
            invoked = true;
            Ok(())
        }),
        ServerExit::Failure
    );
    assert!(!invoked);

    // Refused restart due to incomplete transcode drain -> Failure, restart() never invoked.
    assert_eq!(
        resolve_server_exit(ServerControl::Restart, false, true, dirty, None, || {
            invoked = true;
            Ok(())
        }),
        ServerExit::Failure
    );
    assert!(!invoked);

    // Failed restart_current_process() -> Failure.
    assert_eq!(
        resolve_server_exit(ServerControl::Restart, false, true, clean, None, || {
            Err(std::io::Error::other("exec failed"))
        }),
        ServerExit::Failure
    );

    // Successful restart -> Success.
    assert_eq!(
        resolve_server_exit(ServerControl::Restart, false, true, clean, None, || {
            invoked = true;
            Ok(())
        }),
        ServerExit::Success
    );
    assert!(invoked);

    // Normal shutdown vs server error.
    assert_eq!(
        resolve_server_exit(ServerControl::Shutdown, false, true, clean, None, || Ok(())),
        ServerExit::Success
    );
    assert_eq!(
        resolve_server_exit(ServerControl::Shutdown, true, true, clean, None, || Ok(())),
        ServerExit::Failure
    );
    assert_eq!(
        resolve_server_exit(ServerControl::None, false, true, clean, None, || Ok(())),
        ServerExit::Success
    );
    assert_eq!(
        resolve_server_exit(ServerControl::None, true, true, clean, None, || Ok(())),
        ServerExit::Failure
    );
}

#[tokio::test]
async fn partial_startup_shutdown_drains_already_spawned_workers_before_returning()
-> anyhow::Result<()> {
    let state = shutdown_test_state()?;
    let admission = state.jobs.maintenance.clone();
    let wiring = linlang_server::wiring::build_task_wiring(state.task_context());
    let (task_shutdown_tx, mut task_shutdown_rx) = watch::channel(false);
    let (worker_shutdown_tx, mut worker_shutdown_rx) = watch::channel(false);
    let transcode_manager = Arc::new(TranscodeManager::new(
        state.config.ffmpeg_path.clone(),
        state.config.transcode_dir.clone(),
    ));

    let (admitted_done_tx, admitted_done_rx) = tokio::sync::oneshot::channel();
    let admitted_worker = admission.start_worker(|mut stop| {
        tokio::spawn(async move {
            wait_for_shutdown(&mut stop).await;
            let _ = admitted_done_tx.send(());
        })
    })?;
    let (flush_done_tx, flush_done_rx) = tokio::sync::oneshot::channel();
    let flush_worker = tokio::spawn(async move {
        wait_for_shutdown(&mut worker_shutdown_rx).await;
        let _ = flush_done_tx.send(());
    });
    let mut supervisor_rx = task_shutdown_rx.clone();
    let supervisor = tokio::spawn(async move {
        wait_for_shutdown(&mut supervisor_rx).await;
        drop(wiring.commands);
    });
    let scheduler = tokio::spawn(async move {
        wait_for_shutdown(&mut task_shutdown_rx).await;
    });

    tokio::time::timeout(
        Duration::from_secs(2),
        shutdown_partial_startup(PartialStartupShutdown {
            jobs: &state.jobs,
            admission: &admission,
            task_service: &wiring.service,
            task_shutdown_tx: &task_shutdown_tx,
            transcode_manager: &transcode_manager,
            scheduler,
            supervisor,
            worker_shutdown_tx,
            flush_handles: vec![
                ("admitted_worker", admitted_worker),
                ("flush_worker", flush_worker),
            ],
        }),
    )
    .await?;

    assert!(admitted_done_rx.await.is_ok());
    assert!(flush_done_rx.await.is_ok());
    Ok(())
}
