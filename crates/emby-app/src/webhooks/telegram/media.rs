//! Local artwork selection and bounded JPEG rendering for Telegram sendPhoto.

use std::{
    io::Read,
    path::{Path, PathBuf},
    time::Duration,
};

use emby_metadata::images::{decode_image_with_limits, read_image_dimensions_with_limits};

use super::config::TelegramImageMode;
use crate::{
    artwork::{
        ImageRenderPermit, RenderImageFormat, ResizeGeometry,
        assets::{Artwork, MAX_STORED_IMAGE_BYTES, StoredImage, open_artwork},
        encode_dynamic_image,
        remote::RemoteImages,
        resize_dynamic_image,
    },
    authentication::AccessPrincipal,
    image_store::spawn_image_task,
    runtime::{MaintenanceAdmission, MaintenanceLease},
    webhooks::payload::is_remote_url_path,
};

pub const TELEGRAM_MAX_IMAGE_EDGE: u32 = 1280;
pub const TELEGRAM_JPEG_QUALITY: u8 = 85;
pub const TELEGRAM_MAX_JPEG_BYTES: usize = 9 * 1024 * 1024;
pub const TELEGRAM_IMAGE_READ_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelegramPhotoTarget {
    Movie {
        entity_id: i64,
    },
    SingleEpisode {
        episode_entity_id: i64,
        series_entity_id: Option<i64>,
    },
    SeriesBatch {
        series_entity_id: i64,
    },
}

pub fn candidate_image_specs(
    target: &TelegramPhotoTarget,
    mode: TelegramImageMode,
) -> Vec<(i64, &'static str)> {
    let (owner_id, episode_id) = match *target {
        TelegramPhotoTarget::Movie { entity_id } => (Some(entity_id), None),
        TelegramPhotoTarget::SeriesBatch { series_entity_id } => (Some(series_entity_id), None),
        TelegramPhotoTarget::SingleEpisode {
            episode_entity_id,
            series_entity_id,
        } => (series_entity_id, Some(episode_entity_id)),
    };
    let backdrop = owner_id.map(|id| (id, "Backdrop"));
    let poster = owner_id.map(|id| (id, "Primary"));
    let episode = episode_id
        .filter(|&id| Some(id) != owner_id)
        .map(|id| (id, "Primary"));
    match mode {
        TelegramImageMode::BackdropFirst => [backdrop, episode, poster],
        TelegramImageMode::PosterFirst => [poster, backdrop, episode],
        TelegramImageMode::TextOnly => return Vec::new(),
    }
    .into_iter()
    .flatten()
    .collect()
}

pub fn encode_telegram_jpeg(raw: &[u8]) -> Option<Vec<u8>> {
    if raw.is_empty() || raw.len() as u64 > MAX_STORED_IMAGE_BYTES {
        return None;
    }
    let (width, height) = read_image_dimensions_with_limits(raw).ok()?;
    let decoded = decode_image_with_limits(raw).ok()?;
    if (decoded.width(), decoded.height()) != (width, height) {
        return None;
    }

    let image = if width > TELEGRAM_MAX_IMAGE_EDGE || height > TELEGRAM_MAX_IMAGE_EDGE {
        // Fit takes final pixel dimensions. Round the short edge to the nearest pixel.
        let longest = u64::from(width.max(height));
        let limit = u64::from(TELEGRAM_MAX_IMAGE_EDGE);
        let scale = |edge: u32| ((u64::from(edge) * limit + longest / 2) / longest).clamp(1, limit);
        let width = scale(width) as u32;
        let height = scale(height) as u32;
        resize_dynamic_image(decoded, ResizeGeometry::Fit { width, height }).ok()?
    } else {
        decoded
    };
    let (jpeg, _) =
        encode_dynamic_image(&image, RenderImageFormat::Jpeg, Some(TELEGRAM_JPEG_QUALITY)).ok()?;
    (!jpeg.is_empty() && jpeg.len() <= TELEGRAM_MAX_JPEG_BYTES).then_some(jpeg)
}

// runtime-guard: allow-blocking(spawn_blocking-telegram-artwork-read)
pub fn read_contained_image_bytes(
    path: &Path,
    allowed_roots: &[PathBuf],
    max_bytes: u64,
) -> Result<Vec<u8>, String> {
    let (mut file, length) =
        open_artwork(path, allowed_roots).map_err(|error| error.to_string())?;
    let max_bytes = max_bytes.min(MAX_STORED_IMAGE_BYTES);
    if length == 0 || length > max_bytes {
        return Err(format!(
            "Artwork length {length} is outside 1..={max_bytes}"
        ));
    }
    let mut data = Vec::with_capacity(length as usize);
    // Read one extra byte to detect growth after descriptor verification.
    (&mut file)
        .take(max_bytes.saturating_add(1))
        .read_to_end(&mut data)
        .map_err(|error| error.to_string())?;
    if data.is_empty() || data.len() as u64 > max_bytes {
        return Err("Artwork became empty or exceeded the byte limit during read".into());
    }
    Ok(data)
}

// Both the owner lookup and sidecar root resolution can query PostgreSQL.
// Complete them before starting either the scheduler or the worker timeout.
async fn resolve_local_artwork(
    artwork: &Artwork,
    db: &emby_db::PgPool,
    entity_id: i64,
    image_type: &str,
) -> Option<(PathBuf, Vec<PathBuf>)> {
    let row = emby_db::repo::images::get_owner_image(db, "Entity", entity_id, image_type, 0).await;
    let stored = match row {
        Ok(Some(row)) => StoredImage::from(row),
        Ok(None) => return None,
        Err(error) => {
            tracing::warn!(entity_id, image_type, %error, "Telegram artwork lookup failed");
            return None;
        }
    };
    if stored.path.trim().is_empty() || is_remote_url_path(&stored.path) {
        return None;
    }
    match artwork
        .allowed_image_roots_db_only(Some(&stored), AccessPrincipal::AnonymousImage)
        .await
    {
        Ok(roots) if !roots.is_empty() => Some((PathBuf::from(stored.path), roots)),
        Ok(_) => {
            tracing::warn!(
                entity_id,
                image_type,
                "No authorized Telegram artwork roots"
            );
            None
        }
        Err(error) => {
            tracing::warn!(entity_id, image_type, %error, "Telegram artwork root lookup failed");
            None
        }
    }
}

async fn acquire_render_permit(remote: &RemoteImages) -> Option<ImageRenderPermit> {
    match tokio::time::timeout(
        TELEGRAM_IMAGE_READ_TIMEOUT,
        remote.acquire_image_render_permit(),
    )
    .await
    {
        Ok(Ok(permit)) => Some(permit),
        Ok(Err(error)) => {
            tracing::warn!(%error, "Telegram artwork render permit unavailable");
            None
        }
        Err(_) => {
            tracing::warn!("Timed out waiting for a Telegram artwork render permit");
            None
        }
    }
}

async fn render_candidate(
    lease: Option<MaintenanceLease>,
    permit: ImageRenderPermit,
    path: PathBuf,
    roots: Vec<PathBuf>,
) -> Result<Vec<u8>, String> {
    // A timed-out worker retains both its render slot and maintenance lease
    // until the blocking read finishes and drops the image buffers.
    tokio::time::timeout(
        TELEGRAM_IMAGE_READ_TIMEOUT,
        spawn_image_task(permit, move || {
            let _lease = lease;
            let raw = read_contained_image_bytes(&path, &roots, MAX_STORED_IMAGE_BYTES)?;
            encode_telegram_jpeg(&raw).ok_or_else(|| "Invalid or oversized artwork".to_owned())
        }),
    )
    .await
    .map_err(|_| "Artwork read or encoding timed out")?
    .map_err(|error| format!("Artwork worker failed: {error}"))?
}

pub async fn load_telegram_photo_jpeg(
    artwork: &Artwork,
    remote: &RemoteImages,
    db: &emby_db::PgPool,
    target: TelegramPhotoTarget,
    mode: TelegramImageMode,
) -> Option<Vec<u8>> {
    load_telegram_photo_jpeg_with_abort(artwork, remote, db, target, mode, || async { false }).await
}

pub async fn load_telegram_photo_jpeg_with_abort<F, Fut>(
    artwork: &Artwork,
    remote: &RemoteImages,
    db: &emby_db::PgPool,
    target: TelegramPhotoTarget,
    mode: TelegramImageMode,
    should_abort: F,
) -> Option<Vec<u8>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    load_telegram_photo_jpeg_with_maintenance(None, artwork, remote, db, target, mode, should_abort)
        .await
}

pub async fn load_telegram_photo_jpeg_with_maintenance<F, Fut>(
    maintenance: Option<&MaintenanceAdmission>,
    artwork: &Artwork,
    remote: &RemoteImages,
    db: &emby_db::PgPool,
    target: TelegramPhotoTarget,
    mode: TelegramImageMode,
    mut should_abort: F,
) -> Option<Vec<u8>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for (entity_id, image_type) in candidate_image_specs(&target, mode) {
        if should_abort().await {
            return None;
        }
        let lease = match maintenance {
            Some(admission) => Some(admission.admit().ok()?),
            None => None,
        };
        let Some((path, roots)) = resolve_local_artwork(artwork, db, entity_id, image_type).await
        else {
            continue;
        };
        if should_abort().await {
            return None;
        }
        // Every candidate shares the same scheduler, so saturation ends the search.
        let permit = acquire_render_permit(remote).await?;
        if should_abort().await {
            return None;
        }
        match render_candidate(lease, permit, path, roots).await {
            Ok(jpeg) => return Some(jpeg),
            Err(error) => {
                tracing::warn!(entity_id, image_type, %error, "Telegram artwork render failed");
            }
        }
    }
    if mode != TelegramImageMode::TextOnly {
        tracing::warn!(?target, "No usable local artwork for Telegram notification");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;
    use image::{DynamicImage, ImageFormat, Rgba, RgbaImage};

    fn check_order(
        target: TelegramPhotoTarget,
        backdrop_first: &[(i64, &str)],
        poster_first: &[(i64, &str)],
    ) {
        use TelegramImageMode::{BackdropFirst, PosterFirst, TextOnly};

        assert_eq!(
            candidate_image_specs(&target, BackdropFirst),
            backdrop_first
        );
        assert_eq!(candidate_image_specs(&target, PosterFirst), poster_first);
        assert!(candidate_image_specs(&target, TextOnly).is_empty());
    }

    #[test]
    fn candidate_order_respects_backdrop_first_poster_first_and_text_only() {
        use TelegramPhotoTarget::{Movie, SeriesBatch, SingleEpisode};

        for target in [
            Movie { entity_id: 7 },
            SeriesBatch {
                series_entity_id: 7,
            },
            SingleEpisode {
                episode_entity_id: 7,
                series_entity_id: Some(7),
            },
        ] {
            check_order(
                target,
                &[(7, "Backdrop"), (7, "Primary")],
                &[(7, "Primary"), (7, "Backdrop")],
            );
        }
        check_order(
            SingleEpisode {
                episode_entity_id: 42,
                series_entity_id: Some(7),
            },
            &[(7, "Backdrop"), (42, "Primary"), (7, "Primary")],
            &[(7, "Primary"), (7, "Backdrop"), (42, "Primary")],
        );
        check_order(
            SingleEpisode {
                episode_entity_id: 42,
                series_entity_id: None,
            },
            &[(42, "Primary")],
            &[(42, "Primary")],
        );
    }

    fn check_jpeg(png: &[u8], expected: (u32, u32)) -> anyhow::Result<DynamicImage> {
        let jpeg = encode_telegram_jpeg(png).context("Failed to encode valid PNG")?;
        assert!(!jpeg.is_empty() && jpeg.len() <= TELEGRAM_MAX_JPEG_BYTES);
        assert_eq!(image::guess_format(&jpeg)?, ImageFormat::Jpeg);
        let decoded = decode_image_with_limits(&jpeg)?;
        assert_eq!((decoded.width(), decoded.height()), expected);
        Ok(decoded)
    }

    fn check_contained_reads(png: &[u8]) -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().join("library");
        std::fs::create_dir(&root)?;
        let roots = std::slice::from_ref(&root);
        let path = root.join("poster.png");
        std::fs::write(&path, png)?;
        let limit = png.len() as u64;
        let data = read_contained_image_bytes(&path, roots, limit).map_err(anyhow::Error::msg)?;
        assert_eq!(data, png);
        assert!(read_contained_image_bytes(&path, roots, limit - 1).is_err());
        assert!(read_contained_image_bytes(&path, &[], limit).is_err());
        assert!(read_contained_image_bytes(&path, &[PathBuf::new()], limit).is_err());
        let missing = dir.path().join("missing");
        assert!(read_contained_image_bytes(&path, &[missing], limit).is_err());
        assert!(read_contained_image_bytes(&root, roots, limit).is_err());
        let fake = root.join("fake.png");
        assert!(read_contained_image_bytes(&fake, roots, limit).is_err());
        std::fs::write(&fake, b"")?;
        assert!(read_contained_image_bytes(&fake, roots, limit).is_err());
        std::fs::write(&fake, b"not an image")?;
        assert!(read_contained_image_bytes(&fake, roots, limit).is_err());

        #[cfg(unix)]
        check_symlink_rejection(&root, &dir.path().join("outside"), png)?;
        Ok(())
    }

    #[cfg(unix)]
    fn check_symlink_rejection(root: &Path, outside: &Path, png: &[u8]) -> anyhow::Result<()> {
        use std::os::unix::fs::symlink;

        std::fs::create_dir(outside)?;
        let secret = outside.join("poster.png");
        std::fs::write(&secret, png)?;
        symlink(root.join("poster.png"), root.join("local.png"))?;
        symlink(&secret, root.join("leaf.png"))?;
        symlink(outside, root.join("escape"))?;

        let roots = [root.to_owned()];
        for name in ["local.png", "leaf.png", "escape/poster.png"] {
            let path = root.join(name);
            assert_eq!(std::fs::read(&path)?, png);
            assert!(read_contained_image_bytes(&path, &roots, MAX_STORED_IMAGE_BYTES).is_err());
        }
        Ok(())
    }

    #[test]
    fn encode_telegram_jpeg_resizes_large_image_to_1280_and_rejects_corrupt_bytes()
    -> anyhow::Result<()> {
        for ((width, height), expected) in [
            ((2400, 1350), (1280, 720)),
            ((1350, 2400), (720, 1280)),
            ((800, 450), (800, 450)),
            ((1, 3000), (1, 1280)),
        ] {
            let image = DynamicImage::new_rgb8(width, height);
            let (png, _) = encode_dynamic_image(&image, RenderImageFormat::Png, None)?;
            check_jpeg(&png, expected)?;
        }
        assert!(encode_telegram_jpeg(&[]).is_none());
        assert!(encode_telegram_jpeg(b"not an image").is_none());
        assert!(encode_telegram_jpeg(b"\x89PNG\r\n\x1a\ntruncated").is_none());

        let rgba = RgbaImage::from_fn(48, 16, |x, _| {
            let alpha = [0, 128, 255][(x / 16) as usize];
            Rgba([255, 255, 255, alpha])
        });
        let image = DynamicImage::ImageRgba8(rgba);
        let (png, _) = encode_dynamic_image(&image, RenderImageFormat::Png, None)?;
        let rgb = check_jpeg(&png, (48, 16))?.into_rgb8();
        for (x, expected) in [(8, 0), (24, 128), (40, 255)] {
            let pixel = rgb.get_pixel(x, 8).0;
            assert!(pixel.iter().all(|v| v.abs_diff(expected) <= 5));
        }
        check_contained_reads(&png)
    }

    #[tokio::test]
    async fn closed_maintenance_admission_skips_local_telegram_photo_read_before_db_or_fs() {
        let state = crate::runtime::tests::test_state();
        state.db.close().await;
        let remote = state.remote_images();
        let artwork = state.artwork(remote.clone());
        state.jobs.maintenance.stop_workers();

        let photo = load_telegram_photo_jpeg_with_maintenance(
            Some(&state.jobs.maintenance),
            &artwork,
            &remote,
            &state.db,
            TelegramPhotoTarget::Movie { entity_id: 1 },
            TelegramImageMode::PosterFirst,
            || async { false },
        )
        .await;
        assert!(photo.is_none());
    }
}
