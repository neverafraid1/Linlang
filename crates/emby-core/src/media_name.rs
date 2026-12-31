//! Extract and strip provider ID tags from
//! file names and folder paths (e.g. `[tmdbid-27205]`, `{tmdb-27205}`,
//! `[imdbid=tt1375666]`, `[tvdbid-81189]`).

use std::collections::HashMap;
use std::sync::LazyLock;

use chrono::Datelike;

fn parse_provider_tag_inner(inner: &str) -> Option<(&'static str, String)> {
    let trimmed = inner.trim();
    let split_idx = trimmed.find(['-', '=', ':'])?;
    let raw_key = trimmed[..split_idx].trim();
    let raw_val = trimmed[split_idx + 1..].trim();
    if raw_val.is_empty() {
        return None;
    }

    match raw_key.to_ascii_lowercase().as_str() {
        "tmdb" | "tmdbid" => {
            if raw_val.chars().all(|c| c.is_ascii_digit()) {
                Some(("Tmdb", raw_val.to_string()))
            } else {
                None
            }
        }
        "tvdb" | "tvdbid" => {
            if raw_val.chars().all(|c| c.is_ascii_digit()) {
                Some(("Tvdb", raw_val.to_string()))
            } else {
                None
            }
        }
        "imdb" | "imdbid" => {
            let lower = raw_val.to_ascii_lowercase();
            if let Some(digits) = lower.strip_prefix("tt")
                && !digits.is_empty()
                && digits.chars().all(|c| c.is_ascii_digit())
            {
                Some(("Imdb", lower))
            } else {
                None
            }
        }
        "bangumi" | "bangumiid" | "bgm" | "bgmid" => {
            if raw_val.chars().all(|c| c.is_ascii_digit()) {
                Some(("Bangumi", raw_val.to_string()))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn find_bracketed_tags(text: &str) -> Vec<(usize, usize, &'static str, String)> {
    let mut matches = Vec::new();
    let bytes = text.as_bytes();
    let mut idx = 0;
    while idx < bytes.len() {
        let close = match bytes[idx] {
            b'[' => b']',
            b'{' => b'}',
            _ => {
                idx += 1;
                continue;
            }
        };
        let start = idx;
        if let Some(rel_end) = text[start + 1..].find(close as char) {
            let end = start + 1 + rel_end;
            let inner = &text[start + 1..end];
            if let Some((provider, value)) = parse_provider_tag_inner(inner) {
                matches.push((start, end + 1, provider, value));
            }
            idx = end + 1;
        } else {
            idx += 1;
        }
    }
    matches
}

/// Replace scene-release separator dots with spaces while preserving decimal
/// numbers embedded in titles (such as `0.5的男人` or `2.0`).
pub fn replace_separator_dots(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = String::with_capacity(value.len());
    for (idx, ch) in value.char_indices() {
        if ch == '.' && !is_embedded_decimal_dot(bytes, idx) {
            out.push(' ');
        } else {
            out.push(ch);
        }
    }
    out
}

fn is_embedded_decimal_dot(bytes: &[u8], dot_idx: usize) -> bool {
    let mut left = dot_idx;
    while left > 0 && bytes[left - 1].is_ascii_digit() {
        left -= 1;
    }
    let digits_before = dot_idx - left;
    if !(1..=2).contains(&digits_before) {
        return false;
    }

    let mut right = dot_idx + 1;
    while right < bytes.len() && bytes[right].is_ascii_digit() {
        right += 1;
    }
    let digits_after = right - (dot_idx + 1);
    if !(1..=2).contains(&digits_after) {
        return false;
    }

    !bytes.get(right).is_some_and(u8::is_ascii_alphabetic)
}

/// An unbracketed number far in the future is usually part of the title.
pub fn is_release_year(year: i32) -> bool {
    (1900..=chrono::Utc::now().year() + 2).contains(&year)
}

fn strip_release_group(
    title: &str,
    has_technical_marker: bool,
    ends_with_technical_marker: bool,
) -> &str {
    let Some((base, group)) = title.rsplit_once('-') else {
        return title;
    };
    let group = group.trim();
    let loud = has_technical_marker
        && group.len() >= 3
        && group
            .bytes()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit());
    let base_lower = base.to_ascii_lowercase();
    let after_codec = ends_with_technical_marker
        || base_lower.ends_with("h.264")
        || base_lower.ends_with("h.265")
        || base.rsplit([' ', '.', '_']).next().is_some_and(|part| {
            matches!(
                part.to_ascii_lowercase().as_str(),
                "x264"
                    | "x265"
                    | "h264"
                    | "h265"
                    | "hevc"
                    | "avc"
                    | "aac"
                    | "dts"
                    | "flac"
                    | "remux"
                    | "bluray"
                    | "webrip"
                    | "hdr"
                    | "hdr10"
                    | "dv"
                    | "atmos"
                    | "web-dl"
            )
        });
    if (loud || after_codec)
        && group.bytes().all(|c| c.is_ascii_alphanumeric())
        && group.bytes().any(|c| c.is_ascii_alphabetic())
        && !title.to_ascii_lowercase().ends_with("blu-ray")
    {
        base
    } else {
        title
    }
}

/// Strip whole release tokens, keeping title words on both sides and decimal dots.
pub fn clean_release_title(value: &str) -> String {
    static TECHNICAL: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?ix)\b(?:
            [48]k|(?:480|576|720|1080|1440|2160|4320)p|web[-\s]?dl|webrip|blu-?ray|
            bdrip|remux|uhd|hdr(?:10)?|dv|dovi|[hx]\s?26[45]|hevc|avc|10bit|
            truehd(?:[-\s.]+atmos)?(?:[-\s.]*(?:1\.0|2\.[01]|5\.1(?:\.[24])?|6\.1|7\.1(?:\.[24])?))?(?:[-\s.]+atmos)?|
            dts(?:[-\s.]+hd(?:[-\s.]+(?:ma|hr|hra))?|[-\s.]+x)?(?:[-\s.]*(?:1\.0|2\.[01]|5\.1(?:\.[24])?|6\.1|7\.1(?:\.[24])?))?(?:[-\s.]+atmos)?|
            (?:ddp|e-?ac-?3|ac-?3|aac|flac|lpcm)(?:[-\s.]+atmos)?(?:[-\s.]*(?:1\.0|2\.[01]|5\.1(?:\.[24])?|6\.1|7\.1(?:\.[24])?))?(?:[-\s.]+atmos)?|
            dd(?:\+[-\s.]*|[-\s.]*)(?:atmos[-\s.]*)?(?:1\.0|2\.[01]|5\.1(?:\.[24])?|6\.1|7\.1(?:\.[24])?)(?:[-\s.]+atmos)?|
            atmos|proper|repack|中字|国语|双语|繁中|简中|(?:cd|disc|part)\d+
        )\b",
        )
        .ok()
    });
    static EMPTY_BRACKETS: LazyLock<Option<regex::Regex>> =
        LazyLock::new(|| regex::Regex::new(r"\[\s*\]|\(\s*\)|\{\s*\}|【\s*】|（\s*）").ok());
    let raw = value.trim();
    let (has_technical_marker, ends_with_technical_marker) =
        TECHNICAL.as_ref().map_or((false, false), |re| {
            raw.rsplit_once('-').map_or((false, false), |(base, _)| {
                let normalized = replace_separator_dots(base).replace('_', " ");
                let trimmed = normalized.trim_end();
                let mut has_any = false;
                let mut ends_at_tail = false;
                for m in re.find_iter(trimmed) {
                    has_any = true;
                    if m.end() == trimmed.len() {
                        ends_at_tail = true;
                    }
                }
                (has_any, ends_at_tail)
            })
        });
    let mut title = replace_separator_dots(strip_release_group(
        raw,
        has_technical_marker,
        ends_with_technical_marker,
    ))
    .replace('_', " ");
    if let Some(re) = TECHNICAL.as_ref() {
        title = re.replace_all(&title, " ").into_owned();
    }
    if let Some(re) = EMPTY_BRACKETS.as_ref() {
        title = re.replace_all(&title, " ").into_owned();
    }
    title
        .trim_matches(|ch: char| ch.is_whitespace() || ch == '-')
        .split_whitespace()
        .filter(|word| *word != "-")
        .collect::<Vec<_>>()
        .join(" ")
}

/// Only one or two season digits and two or three episode digits are valid
/// here. This excludes common image dimensions and aspect ratios.
pub fn x_episode_marker(stem: &str) -> Option<(std::ops::Range<usize>, i32, i32)> {
    static MARKER: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(r"(?i)(?:^|[\s._-])(([0-9]{1,2})x([0-9]{2,3}))(?:$|[\s._-])").ok()
    });
    let captures = MARKER.as_ref()?.captures(stem)?;
    Some((
        captures.get(1)?.range(),
        captures.get(2)?.as_str().parse().ok()?,
        captures.get(3)?.as_str().parse().ok()?,
    ))
}

/// Empty year placeholders are sometimes followed by an entire release
/// description, including tags like H.264 that are not part of the title.
/// Only cut at a delimited placeholder directly preceding a resolution.
pub fn movie_title_without_empty_year(raw: &str) -> &str {
    static EMPTY_YEAR: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(r"(?i)[\s._-]+(?:\(\s*\)|（\s*）)(?:[\s._-]+(?:480|576|720|1080|1440|2160|4320)p\b|[\s._-]*$)").ok()
    });
    let Some(marker) = EMPTY_YEAR.as_ref().and_then(|re| re.find(raw)) else {
        return raw;
    };
    let title = raw[..marker.start()].trim();
    if title.is_empty() { raw } else { title }
}

/// Folder-level package grouping and provider tag inheritance use the same
/// normalized title and year.
pub fn movie_release_signature(raw: &str) -> (String, Option<i32>) {
    let stripped = strip_provider_id_tags(raw);
    let normalized = clean_release_title(movie_title_without_empty_year(&stripped))
        .replace(['-', '[', ']', '(', ')', '{', '}', '（', '）'], " ");
    let mut title = Vec::new();
    let mut year = None;
    for raw_token in normalized.split_whitespace() {
        let token = raw_token.trim_matches(|ch: char| ch.is_ascii_punctuation());
        if token.is_empty() {
            continue;
        }
        let lower = token.to_ascii_lowercase();
        if matches!(lower.as_str(), "tmdb" | "imdb" | "tvdb" | "bangumi") {
            break;
        }
        if !title.is_empty()
            && let Ok(candidate) = token.parse::<i32>()
            && is_release_year(candidate)
        {
            year = Some(candidate);
            continue;
        }
        if !title.is_empty() && matches!(lower.as_str(), "web" | "ma" | "bit") {
            break;
        }
        title.push(lower);
    }
    (title.join(" "), year)
}

/// Disc and segment markers describe successive parts of a release.
/// They must not turn into alternate versions when the title is cleaned.
pub fn is_movie_segment(stem: &str) -> bool {
    let mut terms = stem
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .peekable();
    while let Some(term) = terms.next() {
        let lower = term.to_ascii_lowercase();
        for prefix in ["cd", "dvd", "disc", "disk", "part", "pt"] {
            if let Some(suffix) = lower.strip_prefix(prefix) {
                let number = if suffix.is_empty() {
                    terms.peek().copied().unwrap_or("")
                } else {
                    suffix
                };
                if (1..=3).contains(&number.len()) && number.bytes().all(|v| v.is_ascii_digit()) {
                    return true;
                }
            }
        }
    }
    false
}

/// Both the scanner and scraper must agree on whether a tagged folder
/// belongs to this release. A known conflicting year always disqualifies it.
pub fn matches_movie_folder(folder: &str, stem: &str) -> bool {
    if is_movie_segment(stem) {
        return false;
    }
    let (title, year) = movie_release_signature(folder);
    let (file_title, file_year) = movie_release_signature(stem);
    !title.is_empty() && title == file_title && year.zip(file_year).is_none_or(|(a, b)| a == b)
}

/// Extract trusted provider IDs (`Tmdb`, `Imdb`, `Tvdb`, `Bangumi`) from
/// bracketed or braced tags within a single text segment (filename stem or
/// folder name).
pub fn extract_provider_ids_from_text(text: &str) -> HashMap<String, String> {
    let mut ids = HashMap::new();
    for (_, _, provider, value) in find_bracketed_tags(text) {
        ids.entry(provider.to_string()).or_insert(value);
    }
    ids
}

/// Strip recognized provider ID bracket/brace tags from a title or filename
/// stem so title search queries are not polluted by `[tmdbid-...]`.
pub fn strip_provider_id_tags(text: &str) -> String {
    let tags = find_bracketed_tags(text);
    if tags.is_empty() {
        return text.to_string();
    }
    let mut stripped = String::with_capacity(text.len());
    let mut cursor = 0;
    for (start, end, _, _) in tags {
        if start > cursor {
            stripped.push_str(&text[cursor..start]);
        }
        cursor = end;
    }
    if cursor < text.len() {
        stripped.push_str(&text[cursor..]);
    }
    stripped.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folder_evidence_excludes_segments_even_with_identical_release_titles() {
        for part in ["CD1", "cd.2", "Part-03", "disc_1", "DVD02", "pt 1"] {
            assert!(!matches_movie_folder(
                "Moon (2009)",
                &format!("Moon (2009) {part}")
            ));
        }
        assert!(matches_movie_folder("Moon (2009)", "Moon.2009.2160p"));
        assert!(matches_movie_folder("Departure", "Departure 1080p"));
    }

    #[test]
    fn clean_release_title_strips_compact_audio_channel_tags_without_stray_tokens() {
        for (raw, expected) in [
            ("Dune.2021.2160p.WEB-DL.DDP5.1.Atmos.H.265-NTb", "Dune 2021"),
            ("Dune.2021.2160p.WEB-DL.DDP.5.1.Atmos-GROUP", "Dune 2021"),
            ("Dune.2021.1080p.WEB-DL.DD5.1-SPARKS", "Dune 2021"),
            ("Dune.2021.1080p.WEB-DL.DD+5.1-MTeam", "Dune 2021"),
            ("Dune.2021.1080p.WEB-DL.AAC2.0-NTb", "Dune 2021"),
            ("Dune.2021.1080p.WEB-DL.AAC.2.0", "Dune 2021"),
            (
                "Dune.2021.2160p.UHD.BluRay.REMUX.HEVC.TrueHD.7.1.Atmos-EPSiLON",
                "Dune 2021",
            ),
            ("Dune.2021.2160p.BluRay.TrueHD7.1-GROUP", "Dune 2021"),
            ("Dune.2021.2160p.BluRay.TrueHD.Atmos.7.1-GROUP", "Dune 2021"),
            ("Dune.2021.1080p.BluRay.DTS-HD.MA.7.1-WiKi", "Dune 2021"),
            ("Dune.2021.1080p.BluRay.DTS-HD.MA7.1-WiKi", "Dune 2021"),
            ("Dune.2021.1080p.WEB-DL.EAC3.5.1-NTb", "Dune 2021"),
            ("Dune.2021.1080p.BluRay.FLAC.2.0-GROUP", "Dune 2021"),
            ("Dune.2021.1080p.BluRay.LPCM.5.1-GROUP", "Dune 2021"),
            ("Dune.2021.1080p.BluRay.Atmos", "Dune 2021"),
        ] {
            assert_eq!(clean_release_title(raw), expected, "raw={raw}");
        }
    }

    #[test]
    fn clean_release_title_preserves_legitimate_decimal_and_ambiguous_movie_titles() {
        for raw in [
            "0.5的男人",
            "99.9",
            "2.0",
            "3.10 to Yuma",
            "8.5",
            "DD Returns",
        ] {
            assert_eq!(clean_release_title(raw), raw, "raw={raw}");
        }
        assert_eq!(
            clean_release_title("0.5的男人.2023.1080p.WEB-DL.DDP5.1-GROUP"),
            "0.5的男人 2023"
        );
        assert_eq!(
            clean_release_title("99.9.2021.1080p.BluRay.DTS-HD.MA.7.1-WiKi"),
            "99.9 2021"
        );
        assert_eq!(
            clean_release_title("2.0.2018.2160p.BluRay.TrueHD.7.1.Atmos-GROUP"),
            "2.0 2018"
        );
        assert_eq!(clean_release_title("2.0.AAC.2.0"), "2.0");
        assert_eq!(
            clean_release_title("3.10.to.Yuma.2007.1080p.BluRay.LPCM.5.1-GROUP"),
            "3.10 to Yuma 2007"
        );
        assert_eq!(
            clean_release_title("8.5.1963.1080p.BluRay.FLAC.2.0-GROUP"),
            "8.5 1963"
        );
    }
}
