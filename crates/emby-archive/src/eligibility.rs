//! Candidate filtering without filesystem access.

use crate::config::{ArchiveFilterConfig, DiscPolicy};

// Mirrors emby-scanner::formats::VIDEO_EXTENSIONS. The archive domain cannot
// depend on the scanner. Disc images are handled separately below.
const VIDEO_EXTENSIONS: &[&str] = &[
    "mp4", "m4v", "mkv", "avi", "wmv", "mov", "flv", "f4v", "ts", "m2ts", "mts", "mpg", "mpeg",
    "m2v", "vob", "divx", "xvid", "rm", "rmvb", "3gp", "3g2", "ogv", "webm", "asf",
];

fn disc_image(extension: &str) -> bool {
    extension.eq_ignore_ascii_case("iso") || extension.eq_ignore_ascii_case("img")
}

pub(crate) fn video_stem(filename: &str) -> Option<&str> {
    let (stem, extension) = filename.rsplit_once('.')?;
    let known = disc_image(extension)
        || VIDEO_EXTENSIONS
            .iter()
            .any(|ext| extension.eq_ignore_ascii_case(ext));
    (!stem.is_empty() && known).then_some(stem)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileEligibility {
    Video,
    /// Requires confirmation as a single unit. Never recurse into a disc.
    DiscPackage,
    InsideDiscPackage,
    Ignored,
}

pub fn classify_candidate(
    rel_path: &str,
    size_bytes: u64,
    is_dir: bool,
    cfg: &ArchiveFilterConfig,
) -> FileEligibility {
    use FileEligibility::*;
    let path = rel_path.trim_end_matches(['/', '\\']).to_lowercase();
    let mut components = path.rsplit(['/', '\\']);
    let Some(filename) = components.next() else {
        return Ignored;
    };
    if components.any(|part| part == "bdmv") {
        return InsideDiscPackage;
    }
    if cfg
        .ignore_keywords
        .iter()
        .any(|word| path.contains(&word.to_lowercase()))
    {
        return Ignored;
    }
    if !is_dir && size_bytes < u64::from(cfg.min_filesize_mb) * 1024 * 1024 {
        return Ignored;
    }
    let is_disc = if is_dir {
        filename == "bdmv"
    } else {
        filename
            .rsplit_once('.')
            .is_some_and(|(stem, ext)| !stem.is_empty() && disc_image(ext))
    };
    if is_disc {
        return match cfg.disc_policy {
            DiscPolicy::Ignore => Ignored,
            DiscPolicy::NeedsConfirmation => DiscPackage,
        };
    }
    if !is_dir && video_stem(filename).is_some() {
        Video
    } else {
        Ignored
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use FileEligibility::*;

    const MIN: u64 = 50 * 1024 * 1024;

    #[test]
    fn protects_entire_disc_tree_regardless_of_policy() {
        let mut cfg = ArchiveFilterConfig::default();
        assert_eq!(
            classify_candidate("Movie/BDMV/", 0, true, &cfg),
            DiscPackage
        );
        assert_eq!(
            classify_candidate("Film.ISO", MIN, false, &cfg),
            DiscPackage
        );
        for policy in [DiscPolicy::NeedsConfirmation, DiscPolicy::Ignore] {
            cfg.disc_policy = policy;
            for path in ["Movie/BDMV/STREAM/00001.m2ts", r"bdmv\STREAM\file.mkv"] {
                assert_eq!(
                    classify_candidate(path, MIN, false, &cfg),
                    InsideDiscPackage
                );
            }
            assert_eq!(
                classify_candidate("Movie/BDMV/STREAM", 0, true, &cfg),
                InsideDiscPackage
            );
        }
        assert_eq!(classify_candidate("bdmv", 0, true, &cfg), Ignored);
        assert_eq!(classify_candidate("Film.iso", MIN, false, &cfg), Ignored);
        assert_eq!(
            classify_candidate("MyBDMV/film.m2ts", MIN, false, &cfg),
            Video
        );
    }

    #[test]
    fn ignores_keywords_anywhere_and_requires_a_large_enough_video() {
        let cfg = ArchiveFilterConfig::default();
        for path in [
            "Sample/F.mkv",
            "TRAILER.mp4",
            "bonus.avi",
            "movie.tmp.mkv",
            "film.strm",
            "film.srt",
            "film.jpg",
            "film",
            "dir.mkv/file",
        ] {
            assert_eq!(
                classify_candidate(path, MIN, false, &cfg),
                Ignored,
                "{path}"
            );
        }
        assert_eq!(classify_candidate("F.MKV", MIN - 1, false, &cfg), Ignored);
        assert_eq!(classify_candidate("F.MKV", MIN, false, &cfg), Video);
        assert_eq!(classify_candidate("F.MKV", MIN, true, &cfg), Ignored);
    }
}
