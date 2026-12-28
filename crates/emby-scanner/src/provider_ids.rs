//! Provider tag lookup for a discovered media file.
use std::collections::HashMap;
use std::path::Path;

pub use emby_core::media_name::{
    clean_release_title, extract_provider_ids_from_text, is_release_year, matches_movie_folder,
    movie_release_signature, movie_title_without_empty_year, replace_separator_dots,
    strip_provider_id_tags, x_episode_marker,
};

/// Extract provider IDs from a media file or folder path according to item type.
///
/// - `Movie` / `Video`: inspects filename stem first; inherits immediate movie
///   folder tags ONLY for confirmed BDMV packages OR when the file's normalized
///   release title & year match the parent folder (so a misplaced second film
///   dropped inside another movie's folder never inherits the wrong ID).
///   Filename tags always take precedence over folder tags on the same provider.
/// - `Series`: inspects the series directory name.
/// - `Season` / `Episode`: inspects only the filename stem so a parent Series
///   folder's `[tmdbid-1396]` is never mistaken for an episode's own TMDB ID.
pub fn extract_provider_ids_from_path(
    media_path: &Path,
    item_type: &str,
) -> HashMap<String, String> {
    let mut ids = HashMap::new();
    if item_type.eq_ignore_ascii_case("Series") {
        if let Some(name) = media_path.file_name().and_then(|s| s.to_str()) {
            ids.extend(extract_provider_ids_from_text(name));
        }
        return ids;
    }

    let file_stem = media_path.file_stem().and_then(|s| s.to_str());
    if let Some(stem) = file_stem {
        ids.extend(extract_provider_ids_from_text(stem));
    }

    if matches!(item_type, "Movie" | "Video")
        && let Some(direct_parent) = media_path.parent()
    {
        let bdmv_package = crate::scanner::is_bdmv_stream_directory(direct_parent);
        let folder = if bdmv_package {
            direct_parent.parent().and_then(Path::parent)
        } else {
            Some(direct_parent)
        };
        if let Some(folder_name) = folder.and_then(Path::file_name).and_then(|s| s.to_str()) {
            let folder_owns_file = if bdmv_package {
                true
            } else if let Some(stem) = file_stem {
                matches_movie_folder(folder_name, stem)
            } else {
                false
            };
            if folder_owns_file {
                for (provider, value) in extract_provider_ids_from_text(folder_name) {
                    ids.entry(provider).or_insert(value);
                }
            }
        }
    }

    ids
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn release_signatures_keep_numeric_titles_and_ignore_multipart_markers() {
        for (raw, title) in [
            ("2001.A.Space.Odyssey", "2001 a space odyssey"),
            ("Blade.Runner.2049.1080p.x265-GROUP", "blade runner 2049"),
            ("99.9.WEB-DL.Disc2", "99.9"),
            ("0.5的男人 [双语] CD1", "0.5的男人"),
        ] {
            assert_eq!(movie_release_signature(raw), (title.to_owned(), None));
        }
        assert_eq!(
            movie_release_signature("1917.2019.1080p"),
            ("1917".into(), Some(2019))
        );
    }

    #[test]
    fn clean_release_title_preserves_uppercase_hyphenated_titles_without_tech_markers() {
        for raw in ["X-MEN", "THE A-TEAM", "G-FORCE", "SPIDER-MAN"] {
            assert_eq!(clean_release_title(raw), raw);
        }
        assert_eq!(
            clean_release_title("Inception.1080p.x265-SPARKS"),
            "Inception"
        );
        assert_eq!(
            clean_release_title("Inception.WEB-DL.H.264-NTb"),
            "Inception"
        );
    }

    #[test]
    fn extracts_standard_bracket_and_brace_provider_tags() {
        let ids = extract_provider_ids_from_text(
            "Inception (2010) [tmdbid-27205] {imdb-tt1375666} [tvdbid=81189]",
        );
        assert_eq!(ids.get("Tmdb").map(String::as_str), Some("27205"));
        assert_eq!(ids.get("Imdb").map(String::as_str), Some("tt1375666"));
        assert_eq!(ids.get("Tvdb").map(String::as_str), Some("81189"));
    }

    #[test]
    fn normalizes_case_and_rejects_malformed_ids() {
        let ids = extract_provider_ids_from_text(
            "Title [TMDB=12345] {ImdbId-TT0133093} [tmdbid-abc] [imdbid-12345]",
        );
        assert_eq!(ids.get("Tmdb").map(String::as_str), Some("12345"));
        assert_eq!(ids.get("Imdb").map(String::as_str), Some("tt0133093"));
        assert!(!ids.contains_key("Tvdb"));
    }

    #[test]
    fn movie_path_reads_file_and_matching_parent_folder_with_file_precedence() {
        let path = Path::new(
            "/movies/Inception (2010) [tmdbid-27205] [imdbid-tt1375666]/Inception.2160p [tmdbid-99999].mkv",
        );
        let ids = extract_provider_ids_from_path(path, "Movie");
        assert_eq!(ids.get("Tmdb").map(String::as_str), Some("99999"));
        assert_eq!(ids.get("Imdb").map(String::as_str), Some("tt1375666"));
    }

    #[test]
    fn explicit_movie_tags_survive_empty_year_and_release_suffixes() {
        for file in [
            "Dressing Up () - 720p.WEB-DL.H.264.AAC2.0.mp4",
            "Dressing Up （ ） - 1080p.mkv",
            "Dressing Up.mp4",
        ] {
            let path = Path::new("/films/Dressing Up () {tmdb-947819}").join(file);
            assert_eq!(
                extract_provider_ids_from_path(&path, "Movie")["Tmdb"],
                "947819"
            );
        }
        let other =
            Path::new("/films/Dressing Up () {tmdb-947819}/Dressing Up () Special - 720p.mp4");
        assert!(extract_provider_ids_from_path(other, "Movie").is_empty());
        let file =
            Path::new("/films/Dressing Up () {tmdb-947819}/Dressing Up () - 720p {tmdb-42}.mp4");
        assert_eq!(extract_provider_ids_from_path(file, "Movie")["Tmdb"], "42");
        assert!(!matches_movie_folder(
            "Remake (2001) {tmdb-10}",
            "Remake (2024) - 720p"
        ));
        assert_eq!(
            movie_title_without_empty_year("Keep () Together"),
            "Keep () Together"
        );
    }

    #[test]
    fn misplaced_movie_in_folder_does_not_inherit_parent_folder_provider_tag() {
        let misplaced =
            Path::new("/movies/Evan Almighty (2007) [tmdbid-2698]/Bruce.Almighty.2003.1080p.mkv");
        assert!(
            extract_provider_ids_from_path(misplaced, "Movie").is_empty(),
            "Misplaced film must NOT inherit unrelated movie folder [tmdbid-...]"
        );

        let bdmv = Path::new("/movies/Evan Almighty (2007) [tmdbid-2698]/BDMV/STREAM/00001.m2ts");
        assert_eq!(
            extract_provider_ids_from_path(bdmv, "Movie")
                .get("Tmdb")
                .map(String::as_str),
            Some("2698"),
            "Confirmed BDMV package must inherit movie folder [tmdbid-...]"
        );
    }

    #[test]
    fn episode_path_does_not_inherit_series_folder_tmdb_tag() {
        let path = Path::new("/tv/Breaking Bad (2008) [tmdbid-1396]/Season 1/S01E01.mkv");
        let ep_ids = extract_provider_ids_from_path(path, "Episode");
        assert!(ep_ids.is_empty());

        let series_ids = extract_provider_ids_from_path(
            Path::new("/tv/Breaking Bad (2008) [tmdbid-1396]"),
            "Series",
        );
        assert_eq!(series_ids.get("Tmdb").map(String::as_str), Some("1396"));
    }

    #[test]
    fn strips_provider_tags_while_preserving_other_brackets() {
        assert_eq!(
            strip_provider_id_tags("Inception (2010) [tmdbid-27205] [HDR10] {imdb=tt1375666}"),
            "Inception (2010) [HDR10]"
        );
    }

    #[test]
    fn extracts_and_strips_bangumi_provider_tags() {
        for raw in [
            "葬送的芙莉莲 (2023) [bangumiid=400602]",
            "葬送的芙莉莲 (2023) {bgm-400602}",
            "葬送的芙莉莲 (2023) [bangumi:400602]",
            "葬送的芙莉莲 (2023) {BGMID=400602}",
        ] {
            let ids = extract_provider_ids_from_text(raw);
            assert_eq!(
                ids.get("Bangumi").map(String::as_str),
                Some("400602"),
                "failed for {raw}"
            );
            assert_eq!(strip_provider_id_tags(raw), "葬送的芙莉莲 (2023)");
        }

        let malformed = extract_provider_ids_from_text("Title [bangumiid=abc] {bgm-12a}");
        assert!(!malformed.contains_key("Bangumi"));
    }
}
