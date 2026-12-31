//! Movie/episode filename and directory context parsing.

use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use crate::provider_ids::x_episode_marker;

/// 从文件名解析媒体名称和年份
/// "Big Buck Bunny (2008)" -> ("Big Buck Bunny", Some(2008))
pub fn parse_media_name(stem: &str) -> (String, Option<i32>) {
    static PARENTHESIZED_YEAR: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?x)
            ^(?P<name>.*?)
            [\s._-]*[\(（](?P<year>(?:18|19|20)\d{2})[\)）]
            ",
        )
        .ok()
    });

    let cleaned = crate::provider_ids::strip_provider_id_tags(stem);
    let trimmed = cleaned.trim();
    if let Some(captures) = PARENTHESIZED_YEAR
        .as_ref()
        .and_then(|re| re.captures(trimmed))
        && let Some(name) = captures.name("name")
        && let Some(year) = captures
            .name("year")
            .and_then(|value| value.as_str().parse::<i32>().ok())
        && year > 1888
        && year < 2100
    {
        return (name.as_str().trim().to_string(), Some(year));
    }
    (
        crate::provider_ids::movie_title_without_empty_year(trimmed).to_owned(),
        None,
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MovieFolderContext {
    pub name: String,
    pub year: Option<i32>,
    pub source_group: String,
}

/// Loose files share a candidate only within one directory and one release.
/// Keep year, provider tags and episode coordinates in the key. A directory
/// prefix lets the existing directory-rename operation move these keys too.
pub fn loose_release_group(path: &Path, stem: &str) -> Option<String> {
    use emby_core::media_name::{clean_release_title, is_movie_segment};
    if is_movie_segment(stem) {
        return None;
    }
    let title = clean_release_title(stem).to_ascii_lowercase();
    if title.is_empty() || title.contains(['/', '\\']) {
        return None;
    }
    Some(format!(
        "{}/file:{title}",
        path.parent()?.to_str()?.trim_end_matches('/')
    ))
}

/// A year-named or explicitly tagged movie directory is only a candidate package boundary. It
/// groups files whose release title matches the directory, but never lets a
/// misplaced second film inherit the directory movie's presentation.
pub fn movie_folder_context(
    media_path: &Path,
    library_paths: &[PathBuf],
    file_stem: &str,
) -> Option<MovieFolderContext> {
    let direct_parent = media_path.parent()?;
    let bdmv_package = direct_parent
        .file_name()
        .is_some_and(|name| name.eq_ignore_ascii_case("stream"))
        && direct_parent
            .parent()
            .and_then(Path::file_name)
            .is_some_and(|name| name.eq_ignore_ascii_case("bdmv"));
    let folder = if bdmv_package {
        direct_parent.parent()?.parent()?
    } else {
        direct_parent
    };
    if library_paths
        .iter()
        .any(|library_path| library_path == folder)
    {
        return None;
    }
    let folder_name = folder.file_name()?.to_str()?;
    let (name, year) = parse_media_name(folder_name);
    use crate::provider_ids::{extract_provider_ids_from_text, matches_movie_folder};
    let folder_tags = extract_provider_ids_from_text(folder_name);
    if year.is_none() && folder_tags.is_empty() {
        return None;
    }
    if !bdmv_package && !matches_movie_folder(folder_name, file_stem) {
        return None;
    }
    // File-only identity tags cannot be discarded into a folder-wide group.
    if extract_provider_ids_from_text(file_stem)
        .iter()
        .any(|(key, value)| folder_tags.get(key) != Some(value))
    {
        return None;
    }
    (!name.trim().is_empty()).then(|| MovieFolderContext {
        name,
        year,
        source_group: folder.to_string_lossy().to_string(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedEpisodeName {
    pub series_name: String,
    pub series_search_name: String,
    pub year: Option<i32>,
    pub season_number: Option<i32>,
    pub episode_number: Option<i32>,
    pub episode_number_end: Option<i32>,
    pub episode_title: Option<String>,
    pub series_dir: Option<PathBuf>,
    pub season_dir: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SeriesScanKey {
    Directory(PathBuf),
    NameYear(String, Option<i32>),
}

pub fn series_scan_key(parsed: &ParsedEpisodeName) -> SeriesScanKey {
    if let Some(dir) = parsed.series_dir.as_ref() {
        SeriesScanKey::Directory(dir.clone())
    } else {
        SeriesScanKey::NameYear(parsed.series_name.to_lowercase(), parsed.year)
    }
}

impl ParsedEpisodeName {
    fn fallback(stem: &str) -> Self {
        let (name, year) = parse_media_name(stem);
        Self {
            series_name: name.clone(),
            series_search_name: name,
            year,
            season_number: None,
            episode_number: None,
            episode_number_end: None,
            episode_title: None,
            series_dir: None,
            season_dir: None,
        }
    }

    fn resolve_range_end(&mut self, stem: &str) {
        self.episode_number_end = self.episode_number.and_then(|start| {
            emby_core::episode_range::parse_episode_range_end_for_stem(
                stem,
                self.season_number,
                start,
            )
        });
    }
}

pub fn parse_episode_name_for_path(
    stem: &str,
    media_path: &Path,
    library_paths: &[PathBuf],
) -> ParsedEpisodeName {
    let path_context = episode_path_context(media_path, library_paths);
    if let Some(mut parsed) = parse_episode_name(stem) {
        if let Some(context) = path_context {
            // TV layouts use the directory above `Season N`
            // as the stable series identity. Filenames commonly use an
            // English release title (or contain no title at all), so grouping
            // by the filename would split one show into multiple Series rows.
            parsed.series_name = context.series_name;
            parsed.year = context.year.or(parsed.year);
            let season_number = parsed.season_number.or(context.season_number);
            parsed.season_number = season_number;
            parsed.series_dir = context.series_dir;
            parsed.season_dir = context
                .season_dir
                .filter(|_| season_number.is_some() && season_number == context.season_number);
        }
        parsed
    } else {
        let mut parsed = ParsedEpisodeName::fallback_with_context(stem, path_context);
        parsed.resolve_range_end(stem);
        parsed
    }
}

impl ParsedEpisodeName {
    fn fallback_with_context(stem: &str, context: Option<EpisodePathContext>) -> Self {
        let coordinates = parse_episode_coordinates(stem);
        if let Some(context) = context {
            let (explicit_season, explicit_episode) = coordinates
                .map(|(season, episode)| (Some(season), Some(episode)))
                .unwrap_or((None, None));
            let season_number = explicit_season.or(context.season_number);
            let season_dir = context
                .season_dir
                .filter(|_| season_number.is_some() && season_number == context.season_number);
            return Self {
                series_name: context.series_name.clone(),
                series_search_name: context.series_name,
                year: context.year,
                season_number,
                episode_number: explicit_episode
                    .or_else(|| contextual_episode_number(stem, context.season_number.is_some())),
                episode_number_end: None,
                episode_title: None,
                series_dir: context.series_dir,
                season_dir,
            };
        }
        let mut parsed = Self::fallback(stem);
        if let Some((season, episode)) = coordinates {
            parsed.season_number = Some(season);
            parsed.episode_number = Some(episode);
        }
        parsed
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EpisodePathContext {
    pub series_name: String,
    pub year: Option<i32>,
    pub season_number: Option<i32>,
    pub series_dir: Option<PathBuf>,
    pub season_dir: Option<PathBuf>,
}

pub fn parse_season_directory(name: &str) -> Option<i32> {
    static SEASON_DIRECTORY: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?ix)^(?:
            (?:season[\s._-]*|s)(?P<number>[0-9]{1,4})
            |第[\s._-]*(?P<zh>[0-9一二三四五六七八九十百零〇两兩]+)[\s._-]*季
        )(?:[\s._-]+.*|[(（][0-9]+[)）])?$",
        )
        .ok()
    });
    let name = name.trim();
    if name.eq_ignore_ascii_case("special") || name.eq_ignore_ascii_case("specials") {
        return Some(0);
    }
    let captures = SEASON_DIRECTORY.as_ref()?.captures(name)?;
    let number = captures.name("number").or_else(|| captures.name("zh"))?;
    parse_chinese_or_arabic_number(number.as_str())
}

fn episode_path_context(
    media_path: &Path,
    library_paths: &[PathBuf],
) -> Option<EpisodePathContext> {
    for directory in media_path.parent()?.ancestors() {
        if is_library_root(directory, library_paths) {
            break;
        }
        let Some(directory_name) = directory.file_name() else {
            continue;
        };
        let directory_name = directory_name.to_string_lossy();
        let Some(season_number) = parse_season_directory(&directory_name) else {
            continue;
        };
        // Skip enclosing season directories (e.g. `Show/Season 1/Season 2/`)
        // so an outer season folder is never misclassified as the Series dir.
        let mut series_directory = directory.parent()?;
        while !is_library_root(series_directory, library_paths)
            && series_directory
                .file_name()
                .and_then(|name| parse_season_directory(&name.to_string_lossy()))
                .is_some()
        {
            series_directory = series_directory.parent()?;
        }
        if is_library_root(series_directory, library_paths) {
            return None;
        }
        return series_context_from_directory(
            series_directory,
            Some(season_number),
            Some(directory.to_path_buf()),
        );
    }

    parent_series_context(media_path, library_paths)
}

fn season_bundle_number(captures: &regex::Captures<'_>) -> Option<i32> {
    captures
        .name("s_number")
        .or_else(|| captures.name("season_number"))
        .and_then(|value| value.as_str().parse::<i32>().ok())
        .or_else(|| {
            captures
                .name("zh_season")
                .and_then(|value| parse_chinese_or_arabic_number(value.as_str()))
        })
}

fn top_level_season_pack_context(
    direct_parent: &Path,
    direct_name: &str,
    captures: &regex::Captures<'_>,
) -> Option<EpisodePathContext> {
    let token_start = captures.get(0)?.start();
    let prefix = &direct_name[..token_start];
    let (cleaned_name, year) = parse_media_name(prefix);
    let series_name = normalize_media_title(&cleaned_name);
    (!series_name.is_empty()).then(|| EpisodePathContext {
        series_name,
        year,
        season_number: season_bundle_number(captures),
        series_dir: None,
        season_dir: Some(direct_parent.to_path_buf()),
    })
}

fn parent_series_context(
    media_path: &Path,
    library_paths: &[PathBuf],
) -> Option<EpisodePathContext> {
    static SEASON_BUNDLE: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?ix)(?:^|[\s._-])S(?P<s_number>\d{1,4})(?:$|[\s._-])|Season[\s._-]*(?P<season_number>\d{1,4})(?:$|[^a-z0-9])|第[\s._-]*(?P<zh_season>[0-9一二三四五六七八九十百零〇两兩]+)[\s._-]*季",
        )
        .ok()
    });

    let direct_parent = media_path.parent()?;
    let direct_name = direct_parent.file_name()?.to_string_lossy();
    let bdmv_stream = direct_name.eq_ignore_ascii_case("stream")
        && direct_parent
            .parent()
            .and_then(Path::file_name)
            .is_some_and(|name| name.eq_ignore_ascii_case("bdmv"));
    let bundle_captures = SEASON_BUNDLE
        .as_ref()
        .and_then(|re| re.captures(&direct_name));
    let (series_directory, season_dir) = if bdmv_stream {
        (direct_parent.parent()?.parent()?, None)
    } else if bundle_captures.is_some() {
        (direct_parent.parent()?, Some(direct_parent.to_path_buf()))
    } else {
        (direct_parent, None)
    };
    if is_library_root(series_directory, library_paths) {
        if !bdmv_stream && let Some(captures) = bundle_captures.as_ref() {
            return top_level_season_pack_context(direct_parent, &direct_name, captures);
        }
        return None;
    }
    let season_number = bundle_captures.as_ref().and_then(season_bundle_number);
    series_context_from_directory(series_directory, season_number, season_dir)
}

fn parse_chinese_or_arabic_number(raw: &str) -> Option<i32> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(number) = trimmed.parse::<i32>() {
        return Some(number);
    }
    let mut total: i32 = 0;
    let mut current: i32 = 0;
    for ch in trimmed.chars() {
        let digit = match ch {
            '零' | '〇' => Some(0),
            '一' => Some(1),
            '二' | '两' | '兩' => Some(2),
            '三' => Some(3),
            '四' => Some(4),
            '五' => Some(5),
            '六' => Some(6),
            '七' => Some(7),
            '八' => Some(8),
            '九' => Some(9),
            _ => None,
        };
        if let Some(d) = digit {
            current = d;
            continue;
        }
        let unit = match ch {
            '十' => 10,
            '百' => 100,
            _ => return None,
        };
        let factor = if current == 0 { 1 } else { current };
        total = total.checked_add(factor.checked_mul(unit)?)?;
        current = 0;
    }
    total.checked_add(current)
}

fn is_library_root(directory: &Path, library_paths: &[PathBuf]) -> bool {
    library_paths.iter().any(|root| root == directory)
}

fn series_context_from_directory(
    directory: &Path,
    season_number: Option<i32>,
    season_dir: Option<PathBuf>,
) -> Option<EpisodePathContext> {
    let raw_name = directory.file_name()?.to_string_lossy();
    if raw_name.eq_ignore_ascii_case("stream") || raw_name.eq_ignore_ascii_case("bdmv") {
        return None;
    }
    let without_provider = crate::provider_ids::strip_provider_id_tags(&raw_name);
    let (series_name, year) = parse_media_name(without_provider.trim());
    (!series_name.trim().is_empty()).then_some(EpisodePathContext {
        series_name,
        year,
        season_number,
        series_dir: Some(directory.to_path_buf()),
        season_dir,
    })
}

pub fn parse_episode_coordinates(stem: &str) -> Option<(i32, i32)> {
    static COORDINATES: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?ix)(?:^|[\s._-])S(?P<season>\d{1,4})[\s._-]*EP?(?P<episode>\d{1,4})(?:$|[^0-9])",
        )
        .ok()
    });

    let Some(captures) = COORDINATES.as_ref()?.captures(stem) else {
        return x_episode_marker(stem).map(|(_, season, episode)| (season, episode));
    };
    let season = captures.name("season")?.as_str().parse::<i32>().ok()?;
    let episode = captures.name("episode")?.as_str().parse::<i32>().ok()?;
    Some((season, episode))
}

fn contextual_episode_number(stem: &str, has_season_context: bool) -> Option<i32> {
    static EPISODE_ONLY: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(r"(?ix)(?:^|[\s._\-\[])EP?(?P<episode>\d{1,4})(?:$|[\s._\-\]])").ok()
    });
    static CHINESE_EPISODE: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(
            r"第[\s._-]*(?P<episode>\d{1,4})(?:[\s._-]*(?:[-~至到])[\s._-]*\d{1,4})?[\s._-]*(?:集|话|話|期)",
        )
        .ok()
    });
    static DASH_EPISODE: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(r"(?:^|[\s._])-[\s._]*(?P<episode>\d{1,4})(?:$|[\s._\-\[\(（「])").ok()
    });
    static BRACKET_EPISODE: LazyLock<Option<regex::Regex>> =
        LazyLock::new(|| regex::Regex::new(r"\[(?P<episode>\d{1,4})\]").ok());
    static LEADING_EPISODE: LazyLock<Option<regex::Regex>> =
        LazyLock::new(|| regex::Regex::new(r"^(?P<episode>\d{1,4})(?:$|[\s._\-\[\(（「])").ok());

    let parse = |regex: &Option<regex::Regex>| {
        regex.as_ref()?.captures(stem).and_then(|captures| {
            captures
                .name("episode")
                .and_then(|value| value.as_str().parse::<i32>().ok())
        })
    };

    parse(&EPISODE_ONLY).or_else(|| {
        has_season_context
            .then(|| {
                parse(&CHINESE_EPISODE)
                    .or_else(|| parse(&DASH_EPISODE))
                    .or_else(|| parse(&BRACKET_EPISODE))
                    .or_else(|| parse(&LEADING_EPISODE))
            })
            .flatten()
    })
}

pub fn parse_episode_name(stem: &str) -> Option<ParsedEpisodeName> {
    static EPISODE_NAME: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?ix)
        ^(?P<title>.+?)
        (?:[\s._\-]+(?P<year>(?:19|20)\d{2}))?
        [\s._\-]*
        S(?P<season>\d{1,4})[\s._\-]*EP?(?P<episode>\d{1,4})
        (?:[\s._\-]+(?P<tail_year>(?:19|20)\d{2}))?
        (?P<tail>(?:[^0-9].*)?)$
        ",
        )
        .ok()
    });
    let normalized;
    let stem = if let Some((range, season, episode)) = x_episode_marker(stem) {
        normalized = format!(
            "{}S{season}E{episode}{}",
            &stem[..range.start],
            &stem[range.end..]
        );
        &normalized
    } else {
        stem
    };
    let caps = EPISODE_NAME.as_ref()?.captures(stem)?;
    let raw_title = caps.name("title")?.as_str();
    let (cleaned_title, title_year) = parse_media_name(raw_title);
    let series_name = normalize_media_title(&cleaned_title);
    if series_name.is_empty() {
        return None;
    }
    let year = caps
        .name("year")
        .and_then(|m| m.as_str().parse::<i32>().ok())
        .or(title_year)
        .or_else(|| {
            caps.name("tail_year")
                .and_then(|m| m.as_str().parse::<i32>().ok())
        });
    let season_number = caps
        .name("season")
        .and_then(|m| m.as_str().parse::<i32>().ok());
    let episode_number = caps
        .name("episode")
        .and_then(|m| m.as_str().parse::<i32>().ok());
    let raw_tail = caps.name("tail").map(|m| m.as_str()).unwrap_or("");
    let (episode_number_end, title_tail) = match episode_number.and_then(|start| {
        emby_core::episode_range::parse_episode_range_continuation(season_number, start, raw_tail)
    }) {
        Some((end, remaining)) => (Some(end), remaining),
        None => (
            episode_number.and_then(|start| {
                emby_core::episode_range::parse_episode_range_end_for_stem(
                    stem,
                    season_number,
                    start,
                )
            }),
            raw_tail,
        ),
    };
    let episode_title = Some(normalize_episode_tail(title_tail)).filter(|s| !s.is_empty());

    Some(ParsedEpisodeName {
        series_name: series_name.clone(),
        series_search_name: series_name,
        year,
        season_number,
        episode_number,
        episode_number_end,
        episode_title,
        series_dir: None,
        season_dir: None,
    })
}

/// Replace scene-release separator dots with spaces while preserving decimal
/// numbers embedded in titles (for example `0.5的男人`, `2.0`, or `99.9`),
/// without mistaking release boundaries such as `2023.1080p` or `1917.2019`.
pub fn normalize_media_title(raw: &str) -> String {
    let trimmed = raw.trim_matches(|ch: char| ch.is_whitespace() || matches!(ch, '.' | '_' | '-'));
    let normalized = crate::provider_ids::replace_separator_dots(trimmed).replace('_', " ");
    normalized.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn normalize_episode_tail(raw: &str) -> String {
    let mut title = normalize_media_title(raw);
    let technical_tokens = [
        "480p", "576p", "720p", "1080p", "2160p", "web", "web-dl", "webrip", "bluray", "bdrip",
        "hdr", "dv", "h264", "h265", "x264", "x265", "hevc", "avc", "aac",
    ];
    let lower = title.to_ascii_lowercase();
    if technical_tokens
        .iter()
        .any(|token| lower.split_whitespace().any(|part| part == *token))
    {
        title.clear();
    }
    title
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn x_coordinates_work_with_names_and_bare_filenames() {
        for marker in ["1x02", "01x02", "01X02"] {
            let name = format!("Series.2022.{marker}.The.Pilot");
            let parsed = parse_episode_name_for_path(
                &name,
                Path::new("/tv/show.mkv"),
                &[PathBuf::from("/tv")],
            );
            assert_eq!(parsed.series_name, "Series");
            assert_eq!(parsed.year, Some(2022));
            assert_eq!(parsed.episode_title.as_deref(), Some("The Pilot"));
            assert_eq!(parsed.season_number, Some(1));
            assert_eq!(parsed.episode_number, Some(2));
            assert_eq!(parse_episode_coordinates(marker), Some((1, 2)));
            let bare =
                parse_episode_name_for_path(marker, Path::new("/tv/Show/Season 1/01x02.mkv"), &[]);
            assert_eq!(bare.series_name, "Show");
            assert_eq!(bare.episode_number, Some(2));
        }
        for name in [
            "Video.1920x1080",
            "Show 4x3",
            "Movie.1280x720",
            "16x9",
            "Movie.1x0200",
        ] {
            assert!(parse_episode_coordinates(name).is_none(), "{name}");
            assert!(parse_episode_name(name).is_none(), "{name}");
        }
    }

    #[test]
    fn qualified_seasons_survive_intervening_directories() {
        for folder in [
            "Season 1 DV",
            "Season 1 - HDR",
            "Season 1 国语",
            "Season 1 (1)",
            "S01 - Remux",
            "第一季 HDR",
        ] {
            let path = PathBuf::from("/tv/Show").join(folder).join("Disc/02.mkv");
            let parsed = parse_episode_name_for_path("02", &path, &[]);
            assert_eq!(parsed.series_name, "Show", "{folder}");
            assert_eq!(parsed.season_number, Some(1), "{folder}");
            assert_eq!(parsed.episode_number, Some(2));
            assert_eq!(
                parsed.season_dir,
                Some(PathBuf::from("/tv/Show").join(folder))
            );
        }
        assert_eq!(
            parse_season_directory("S-21 The Khmer Rouge Killing Machine (2003)"),
            None
        );
        assert_eq!(parse_season_directory("S01E02"), None);
        assert_eq!(parse_season_directory("Season 12345"), None);
    }

    #[test]
    fn tagged_folder_accepts_missing_year_without_inventing_one() {
        let folder = Path::new("/movies/Dressing Up () {tmdb-947819}");
        let stem = "Dressing Up () - 720p.H.264.AAC";
        let path = folder.join(format!("{stem}.mp4"));
        let context = movie_folder_context(&path, &[], stem).unwrap();
        assert_eq!((context.name, context.year), ("Dressing Up".into(), None));
        assert!(movie_folder_context(&path, &[], "Other () - 720p").is_none());
        assert!(movie_folder_context(&path, &[], "Dressing Up () - 720p {tmdb-42}").is_none());
        assert!(movie_folder_context(&path, &[folder.to_path_buf()], stem).is_none());
    }

    #[test]
    fn multi_episode_range_tokens_are_consumed_before_episode_title() {
        let bare = parse_episode_name("Show.S01E01-E02").unwrap();
        assert_eq!(bare.season_number, Some(1));
        assert_eq!(bare.episode_number, Some(1));
        assert_eq!(bare.episode_number_end, Some(2));
        assert_eq!(bare.episode_title, None);

        let titled = parse_episode_name("Show.S01E01-E02.Pilot.Special").unwrap();
        assert_eq!(titled.episode_number, Some(1));
        assert_eq!(titled.episode_number_end, Some(2));
        assert_eq!(titled.episode_title.as_deref(), Some("Pilot Special"));

        let chained = parse_episode_name("Show.S01E01E02E03").unwrap();
        assert_eq!(chained.episode_number, Some(1));
        assert_eq!(chained.episode_number_end, Some(3));
        assert_eq!(chained.episode_title, None);

        let x_range = parse_episode_name("Show.1x01-1x02.Double.Feature").unwrap();
        assert_eq!(x_range.season_number, Some(1));
        assert_eq!(x_range.episode_number, Some(1));
        assert_eq!(x_range.episode_number_end, Some(2));
        assert_eq!(x_range.episode_title.as_deref(), Some("Double Feature"));

        let x_bare = parse_episode_name("Show.1x01-02").unwrap();
        assert_eq!(x_bare.episode_number, Some(1));
        assert_eq!(x_bare.episode_number_end, Some(2));
        assert_eq!(x_bare.episode_title, None);

        let repeated_s_e = parse_episode_name("Show.S01E01-S01E02.Pilot.Special").unwrap();
        assert_eq!(repeated_s_e.season_number, Some(1));
        assert_eq!(repeated_s_e.episode_number, Some(1));
        assert_eq!(repeated_s_e.episode_number_end, Some(2));
        assert_eq!(repeated_s_e.episode_title.as_deref(), Some("Pilot Special"));

        let repeated_s_e_bare = parse_episode_name("Show.S01E01-S01E02").unwrap();
        assert_eq!(repeated_s_e_bare.episode_number, Some(1));
        assert_eq!(repeated_s_e_bare.episode_number_end, Some(2));
        assert_eq!(repeated_s_e_bare.episode_title, None);
    }

    #[test]
    fn mismatched_season_dir_is_dropped_and_nested_season_dirs_preserve_series() {
        let roots = [PathBuf::from("/tv")];
        // Fallback path: Season 1/S00E01.mkv preserves Specials Some(0) with season_dir = None.
        let special_in_s1 = parse_episode_name_for_path(
            "S00E01",
            Path::new("/tv/Show/Season 1/S00E01.mkv"),
            &roots,
        );
        assert_eq!(special_in_s1.series_name, "Show");
        assert_eq!(special_in_s1.season_number, Some(0));
        assert_eq!(special_in_s1.episode_number, Some(1));
        assert_eq!(special_in_s1.series_dir, Some(PathBuf::from("/tv/Show")));
        assert_eq!(special_in_s1.season_dir, None);

        // Primary path: Season 1/Show.S02E01.mkv drops Season 1's directory.
        let s2_in_s1 = parse_episode_name_for_path(
            "Show.S02E01",
            Path::new("/tv/Show/Season 1/Show.S02E01.mkv"),
            &roots,
        );
        assert_eq!(s2_in_s1.series_name, "Show");
        assert_eq!(s2_in_s1.season_number, Some(2));
        assert_eq!(s2_in_s1.episode_number, Some(1));
        assert_eq!(s2_in_s1.season_dir, None);

        // Matching Specials folder keeps season_dir.
        let special_in_specials = parse_episode_name_for_path(
            "S00E01",
            Path::new("/tv/Show/Specials/S00E01.mkv"),
            &roots,
        );
        assert_eq!(special_in_specials.season_number, Some(0));
        assert_eq!(
            special_in_specials.season_dir,
            Some(PathBuf::from("/tv/Show/Specials"))
        );

        // Nested Season 1/Season 2/ climbs past outer Season 1 to find the real Series dir.
        let nested = parse_episode_name_for_path(
            "01",
            Path::new("/tv/Show/Season 1/Season 2/01.mkv"),
            &roots,
        );
        assert_eq!(nested.series_name, "Show");
        assert_eq!(nested.season_number, Some(2));
        assert_eq!(nested.episode_number, Some(1));
        assert_eq!(nested.series_dir, Some(PathBuf::from("/tv/Show")));
        assert_eq!(
            nested.season_dir,
            Some(PathBuf::from("/tv/Show/Season 1/Season 2"))
        );

        // Top-level nested /tv/Season 1/Season 2/ must not misclassify Season 1 as a Series.
        let orphan_nested = parse_episode_name_for_path(
            "Show.S02E01",
            Path::new("/tv/Season 1/Season 2/Show.S02E01.mkv"),
            &roots,
        );
        assert_eq!(orphan_nested.series_name, "Show");
        assert_eq!(orphan_nested.series_dir, None);
        assert_eq!(orphan_nested.season_dir, None);
    }

    #[test]
    fn parse_episode_name_strips_parenthesized_year_and_provider_tags() {
        let tagged = parse_episode_name("Breaking Bad (2008) [tmdbid=1396] S01E01.Pilot").unwrap();
        assert_eq!(tagged.series_name, "Breaking Bad");
        assert_eq!(tagged.year, Some(2008));
        assert_eq!(tagged.season_number, Some(1));
        assert_eq!(tagged.episode_number, Some(1));
        assert_eq!(tagged.episode_title.as_deref(), Some("Pilot"));

        let braced = parse_episode_name("Show.Name.(2024).{tmdb-999}.S02E03").unwrap();
        assert_eq!(braced.series_name, "Show Name");
        assert_eq!(braced.year, Some(2024));
        assert_eq!(braced.season_number, Some(2));
        assert_eq!(braced.episode_number, Some(3));
    }

    #[test]
    fn top_level_season_pack_folders_extract_series_name_and_season_dir() {
        let roots = [PathBuf::from("/tv")];
        let zh_s1 =
            parse_episode_name_for_path("01", Path::new("/tv/进击的巨人 第一季/01.mkv"), &roots);
        assert_eq!(zh_s1.series_name, "进击的巨人");
        assert_eq!(zh_s1.season_number, Some(1));
        assert_eq!(zh_s1.episode_number, Some(1));
        assert_eq!(zh_s1.series_dir, None);
        assert_eq!(
            zh_s1.season_dir,
            Some(PathBuf::from("/tv/进击的巨人 第一季"))
        );

        let zh_s2 =
            parse_episode_name_for_path("02", Path::new("/tv/进击的巨人 第二季/02.mkv"), &roots);
        assert_eq!(zh_s2.series_name, "进击的巨人");
        assert_eq!(zh_s2.season_number, Some(2));
        assert_eq!(zh_s2.episode_number, Some(2));
        assert_eq!(zh_s2.series_dir, None);
        assert_eq!(
            zh_s2.season_dir,
            Some(PathBuf::from("/tv/进击的巨人 第二季"))
        );
        assert_eq!(series_scan_key(&zh_s1), series_scan_key(&zh_s2));

        let en_s1 = parse_episode_name_for_path(
            "01",
            Path::new("/tv/Show (2020) [tmdbid-123] Season 1/01.mkv"),
            &roots,
        );
        assert_eq!(en_s1.series_name, "Show");
        assert_eq!(en_s1.year, Some(2020));
        assert_eq!(en_s1.season_number, Some(1));
        assert_eq!(en_s1.episode_number, Some(1));
        assert_eq!(en_s1.series_dir, None);
        assert_eq!(
            en_s1.season_dir,
            Some(PathBuf::from("/tv/Show (2020) [tmdbid-123] Season 1"))
        );
    }
}
