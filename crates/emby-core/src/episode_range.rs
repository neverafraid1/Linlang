//! Multi-episode filename range parsing shared across scanner, catalog, and
//! scrobble layers so single-file multi-episode boundaries stay uniform.

/// Maximum inclusive span `(end - start)` accepted as a multi-episode range.
pub const MAX_EPISODE_RANGE_SPAN: i32 = 16;

/// Canonical inclusive episode span for an `Episode` entity: `start` plus an
/// optional strictly greater `end` (`end > start`). Single-episode entities
/// have `end == None`; multi-episode entities have `end == Some(e)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EpisodeSpan {
    start: i32,
    end: Option<i32>,
}

impl EpisodeSpan {
    /// Constructs a normalized span (`end` is retained only when `end > start`).
    pub const fn new(start: i32, raw_end: Option<i32>) -> Self {
        let end = match raw_end {
            Some(end) if end > start => Some(end),
            _ => None,
        };
        Self { start, end }
    }

    /// Normalizes `(item_type, index_number, index_number_end)` into a span
    /// when `item_type == "Episode"` and `index_number` is present.
    pub fn from_options(
        item_type: &str,
        index_number: Option<i32>,
        index_number_end: Option<i32>,
    ) -> Option<Self> {
        if item_type != "Episode" {
            return None;
        }
        Some(Self::new(index_number?, index_number_end))
    }

    /// Normalizes `index_number_end` according to the DB CHECK constraint:
    /// `index_number_end IS NULL OR (type = 'Episode' AND index_number IS NOT NULL AND index_number_end > index_number)`.
    pub fn normalize_end(
        item_type: &str,
        index_number: Option<i32>,
        index_number_end: Option<i32>,
    ) -> Option<i32> {
        Self::from_options(item_type, index_number, index_number_end).and_then(Self::end)
    }

    /// Validates an explicit metadata edit against the DB CHECK constraint so
    /// invalid edits return a typed 400 validation error instead of a DB 500.
    pub fn validate_edit(
        item_type: &str,
        index_number: Option<i32>,
        index_number_end: Option<i32>,
    ) -> Result<(), &'static str> {
        let Some(end) = index_number_end else {
            return Ok(());
        };
        if item_type != "Episode" {
            return Err("IndexNumberEnd is only valid for Episode items");
        }
        let Some(start) = index_number else {
            return Err("IndexNumberEnd requires IndexNumber to be set");
        };
        if end <= start {
            return Err("IndexNumberEnd must be greater than IndexNumber");
        }
        Ok(())
    }

    pub const fn start(self) -> i32 {
        self.start
    }

    pub const fn end(self) -> Option<i32> {
        self.end
    }

    pub const fn effective_end(self) -> i32 {
        match self.end {
            Some(end) => end,
            None => self.start,
        }
    }

    pub const fn is_multi_episode(self) -> bool {
        self.end.is_some()
    }

    /// Canonical segment for single-flight keys and hierarchy identifiers:
    /// `e{start}` for single episodes, `e{start}-e{end}` for multi-episode spans.
    pub fn format_segment(self) -> String {
        match self.end {
            Some(end) => format!("e{}-e{end}", self.start),
            None => format!("e{}", self.start),
        }
    }
}

/// Canonical episode coordinates `(series_id, season, span)` used across
/// scraper dedup, conditional attach verification, and hierarchy locks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EpisodeCoords {
    pub series_id: i64,
    pub season: i32,
    pub span: EpisodeSpan,
}

impl EpisodeCoords {
    pub const fn new(series_id: i64, season: i32, start: i32, raw_end: Option<i32>) -> Self {
        Self {
            series_id,
            season,
            span: EpisodeSpan::new(start, raw_end),
        }
    }
}

/// Returns `true` when `[start, end]` is a valid non-degenerate multi-episode span.
pub fn is_valid_episode_span(start: i32, end: i32) -> bool {
    start >= 0 && end > start && (end - start) <= MAX_EPISODE_RANGE_SPAN
}

/// Consumes an immediately following multi-episode range continuation (such as
/// `-E02`, `-02`, `E02E03`, `-S01E02`, or `-1x02` when `season` matches) from
/// `rest`, returning `(end_episode, remaining_tail)` so callers do not mistake
/// the range token for an episode title.
pub fn parse_episode_range_continuation(
    season: Option<i32>,
    start: i32,
    rest: &str,
) -> Option<(i32, &str)> {
    if start < 0 {
        return None;
    }
    if let Some(season) = season
        && season >= 0
    {
        if let Some(matched) = parse_s_e_range_continuation_with_tail(season, start, rest) {
            return Some(matched);
        }
        if let Some((end_num, tail)) = parse_x_range_step(season, rest)
            && is_valid_episode_span(start, end_num)
            && has_valid_range_tail(tail)
        {
            return Some((end_num, tail));
        }
    }
    parse_ep_range_continuation_with_tail(start, rest)
}

/// Resolves the inclusive ending episode number for a multi-episode file
/// (`start_episode..=end`), checking `explicit_end` (`IndexNumberEnd`) first
/// and falling back to explicit multi-episode filename patterns (`S01E01-E02`,
/// `S01E01E02`, `1x01-02`, `E01-E02`, `第01-02集`) bounded by
/// [`MAX_EPISODE_RANGE_SPAN`].
pub fn resolve_episode_range_end(
    season: i32,
    start_episode: i32,
    explicit_end: Option<i32>,
    media_path: Option<&str>,
) -> i32 {
    if start_episode < 0 || season < 0 {
        return start_episode;
    }
    if let Some(end) = explicit_end {
        return if is_valid_episode_span(start_episode, end) {
            end
        } else {
            start_episode
        };
    }
    let Some(path) = media_path else {
        return start_episode;
    };
    let stem = extract_media_filename_stem(path);
    if stem.is_empty() {
        return start_episode;
    }
    parse_episode_range_from_stem(stem, season, start_episode).unwrap_or(start_episode)
}

/// Parses an optional inclusive ending episode number (`> start`) directly from
/// a filename stem when `season` may or may not be known yet.
pub fn parse_episode_range_end_for_stem(
    stem: &str,
    season: Option<i32>,
    start: i32,
) -> Option<i32> {
    if start < 0 || stem.trim().is_empty() {
        return None;
    }
    if let Some(season) = season {
        if season < 0 {
            return None;
        }
        return parse_episode_range_from_stem(stem, season, start);
    }
    parse_episode_range_without_season(stem, start)
}

fn extract_media_filename_stem(path: &str) -> &str {
    let trimmed = path.trim().trim_end_matches(['/', '\\']);
    let file_name = trimmed.rsplit(['/', '\\']).next().unwrap_or(trimmed);
    let Some((stem, ext)) = file_name.rsplit_once('.') else {
        return file_name;
    };
    if !stem.is_empty() && is_known_media_extension(ext) {
        stem
    } else {
        file_name
    }
}

fn is_known_media_extension(ext: &str) -> bool {
    matches!(
        ext.to_ascii_lowercase().as_str(),
        "mkv"
            | "mp4"
            | "avi"
            | "strm"
            | "ts"
            | "m2ts"
            | "mov"
            | "wmv"
            | "flv"
            | "webm"
            | "iso"
            | "rmvb"
            | "mpg"
            | "mpeg"
            | "m4v"
            | "ogm"
            | "vob"
            | "3gp"
    )
}

fn parse_episode_range_without_season(stem: &str, start: i32) -> Option<i32> {
    let mut prev_ch: Option<char> = None;
    let mut saw_explicit_s_e_tag = false;
    for (idx, ch) in stem.char_indices() {
        let rest = &stem[idx..];
        let at_word_start = prev_ch.is_none_or(|p| !p.is_ascii_alphanumeric());
        if ch == '第'
            && let Some(end) = try_match_cjk_range_at(rest, start)
        {
            return Some(end);
        }
        if at_word_start && matches!(ch, 's' | 'S') && starts_with_season_ep_prefix(rest).is_some()
        {
            saw_explicit_s_e_tag = true;
        }
        prev_ch = Some(ch);
    }
    if saw_explicit_s_e_tag {
        return None;
    }
    prev_ch = None;
    for (idx, ch) in stem.char_indices() {
        let at_word_start = prev_ch.is_none_or(|p| !p.is_ascii_alphanumeric());
        if at_word_start
            && matches!(ch, 'e' | 'E')
            && let Some(end) = try_match_ep_only_range_at(&stem[idx..], start)
        {
            return Some(end);
        }
        prev_ch = Some(ch);
    }
    None
}

/// Parses an inclusive ending episode number (`> start`) from a filename stem
/// for a known `(season, start)` coordinate pair.
pub fn parse_episode_range_from_stem(stem: &str, season: i32, start: i32) -> Option<i32> {
    let mut prev_ch: Option<char> = None;
    let mut saw_explicit_s_e_tag = false;
    for (idx, ch) in stem.char_indices() {
        let rest = &stem[idx..];
        let at_word_start = prev_ch.is_none_or(|p| !p.is_ascii_alphanumeric());
        if ch == '第'
            && let Some(end) = try_match_cjk_range_at(rest, start)
        {
            return Some(end);
        }
        if at_word_start {
            if matches!(ch, 's' | 'S') {
                if starts_with_season_ep_prefix(rest).is_some() {
                    saw_explicit_s_e_tag = true;
                }
                if let Some(end) = try_match_s_e_range_at(rest, season, start) {
                    return Some(end);
                }
            } else if ch.is_ascii_digit()
                && let Some(end) = try_match_x_range_at(rest, season, start)
            {
                return Some(end);
            }
        }
        prev_ch = Some(ch);
    }

    if saw_explicit_s_e_tag {
        return None;
    }

    prev_ch = None;
    for (idx, ch) in stem.char_indices() {
        let at_word_start = prev_ch.is_none_or(|p| !p.is_ascii_alphanumeric());
        if at_word_start
            && matches!(ch, 'e' | 'E')
            && let Some(end) = try_match_ep_only_range_at(&stem[idx..], start)
        {
            return Some(end);
        }
        prev_ch = Some(ch);
    }
    None
}

fn starts_with_season_ep_prefix(s: &str) -> Option<(i32, &str)> {
    let after_s = strip_ascii_ci_char(s, 's')?;
    let (s_num, after_s_digits) = parse_leading_episode_int(after_s, 4)?;
    let after_sep = trim_episode_seps(after_s_digits);
    let after_e = strip_ep_prefix(after_sep)?;
    Some((s_num, after_e))
}

fn try_match_s_e_range_at(s: &str, season: i32, start: i32) -> Option<i32> {
    let (s_num, after_e) = starts_with_season_ep_prefix(s)?;
    if s_num != season {
        return None;
    }
    let (e_start, rest) = parse_leading_episode_int(after_e, 4)?;
    if e_start != start {
        return None;
    }
    parse_s_e_range_continuation_with_tail(season, start, rest)
        .map(|(end, _)| end)
        .or_else(|| parse_ep_range_continuation(start, rest))
}

fn try_match_x_range_at(s: &str, season: i32, start: i32) -> Option<i32> {
    let (s_num, after_s) = parse_leading_episode_int(s, 4)?;
    if s_num != season {
        return None;
    }
    let after_x = strip_ascii_ci_char(after_s, 'x')?;
    let (e_start, after_start) = parse_leading_episode_int(after_x, 4)?;
    if e_start != start {
        return None;
    }
    let after_dash = after_start.strip_prefix(['-', '~'])?;
    let candidate = if let Some((s2, after_s2)) = parse_leading_episode_int(after_dash, 4)
        && s2 == season
        && let Some(after_x2) = strip_ascii_ci_char(after_s2, 'x')
    {
        after_x2
    } else {
        after_dash
    };
    let (end_num, tail) = parse_leading_episode_int(candidate, 4)?;
    (is_valid_episode_span(start, end_num) && has_valid_range_tail(tail)).then_some(end_num)
}

fn try_match_ep_only_range_at(s: &str, start: i32) -> Option<i32> {
    let after_ep = strip_ep_prefix(s)?;
    let (e_start, rest) = parse_leading_episode_int(after_ep, 4)?;
    if e_start != start {
        return None;
    }
    parse_ep_range_continuation(start, rest)
}

fn try_match_cjk_range_at(s: &str, start: i32) -> Option<i32> {
    let after_di = s.strip_prefix('第')?;
    let (e_start, after_start) = parse_leading_episode_int(trim_episode_seps(after_di), 4)?;
    if e_start != start {
        return None;
    }
    let after_sep = after_start
        .trim_start_matches([' ', '.', '_'])
        .strip_prefix(['-', '~', '至', '到'])?;
    let (end_num, after_end) = parse_leading_episode_int(trim_episode_seps(after_sep), 4)?;
    let tail = trim_episode_seps(after_end);
    let has_unit = tail.starts_with(['集', '话', '話', '期']);
    (has_unit && is_valid_episode_span(start, end_num)).then_some(end_num)
}

fn parse_s_e_range_step(season: i32, rest: &str) -> Option<(i32, &str)> {
    let after_dash = rest
        .trim_start_matches(' ')
        .strip_prefix(['-', '~'])?
        .trim_start_matches(' ');
    let (s2, after_e2) = starts_with_season_ep_prefix(after_dash)?;
    if s2 != season {
        return None;
    }
    parse_leading_episode_int(after_e2, 4)
}

fn parse_s_e_range_continuation_with_tail(
    season: i32,
    start: i32,
    rest: &str,
) -> Option<(i32, &str)> {
    let (first_end, mut tail) = parse_s_e_range_step(season, rest)?;
    if !is_valid_episode_span(start, first_end) || !has_valid_range_tail(tail) {
        return None;
    }
    let mut current_end = first_end;
    while let Some((next_end, next_tail)) =
        parse_s_e_range_step(season, tail).or_else(|| parse_chained_explicit_ep(tail))
    {
        if next_end <= current_end
            || !is_valid_episode_span(start, next_end)
            || !has_valid_range_tail(next_tail)
        {
            break;
        }
        current_end = next_end;
        tail = next_tail;
    }
    Some((current_end, tail))
}

fn parse_x_range_step(season: i32, rest: &str) -> Option<(i32, &str)> {
    let after_dash = rest.strip_prefix(['-', '~'])?;
    let (s2, after_s2) = parse_leading_episode_int(after_dash, 4)?;
    if s2 != season {
        return None;
    }
    let after_x2 = strip_ascii_ci_char(after_s2, 'x')?;
    parse_leading_episode_int(after_x2, 4)
}

fn parse_ep_range_continuation(start: i32, rest: &str) -> Option<i32> {
    parse_ep_range_continuation_with_tail(start, rest).map(|(end, _)| end)
}

fn parse_ep_range_continuation_with_tail(start: i32, rest: &str) -> Option<(i32, &str)> {
    let (first_end, mut tail) = if let Some(after_dash) = rest.strip_prefix(['-', '~']) {
        let after_opt_ep = strip_ep_prefix(after_dash).unwrap_or(after_dash);
        parse_leading_episode_int(after_opt_ep, 4)?
    } else {
        let after_sep = trim_episode_seps(rest);
        let after_req_ep = strip_ep_prefix(after_sep)?;
        parse_leading_episode_int(after_req_ep, 4)?
    };
    if !is_valid_episode_span(start, first_end) || !has_valid_range_tail(tail) {
        return None;
    }
    let mut current_end = first_end;
    while let Some((next_end, next_tail)) = parse_chained_explicit_ep(tail) {
        if next_end <= current_end
            || !is_valid_episode_span(start, next_end)
            || !has_valid_range_tail(next_tail)
        {
            break;
        }
        current_end = next_end;
        tail = next_tail;
    }
    Some((current_end, tail))
}

fn parse_chained_explicit_ep(s: &str) -> Option<(i32, &str)> {
    let after_sep = s
        .strip_prefix(['-', '~'])
        .unwrap_or_else(|| trim_episode_seps(s));
    let after_ep = strip_ep_prefix(after_sep)?;
    parse_leading_episode_int(after_ep, 4)
}

fn strip_ep_prefix(s: &str) -> Option<&str> {
    let after_e = strip_ascii_ci_char(s, 'e')?;
    Some(strip_ascii_ci_char(after_e, 'p').unwrap_or(after_e))
}

fn strip_ascii_ci_char(s: &str, expected_lower: char) -> Option<&str> {
    let mut chars = s.chars();
    let first = chars.next()?;
    (first.to_ascii_lowercase() == expected_lower).then_some(chars.as_str())
}

fn trim_episode_seps(s: &str) -> &str {
    s.trim_start_matches([' ', '.', '_', '-'])
}

fn parse_leading_episode_int(s: &str, max_digits: usize) -> Option<(i32, &str)> {
    let digit_len = s.bytes().take_while(u8::is_ascii_digit).count();
    if digit_len == 0 || digit_len > max_digits {
        return None;
    }
    let val = s[..digit_len].parse::<i32>().ok()?;
    Some((val, &s[digit_len..]))
}

fn has_valid_range_tail(tail: &str) -> bool {
    let Some(first) = tail.chars().next() else {
        return true;
    };
    if !first.is_ascii_alphanumeric() {
        return true;
    }
    if matches!(first, 'v' | 'V') {
        let rest = &tail[first.len_utf8()..];
        if let Some((_, after_ver)) = parse_leading_episode_int(rest, 2) {
            return after_ver
                .chars()
                .next()
                .is_none_or(|ch| !ch.is_ascii_alphanumeric());
        }
        return false;
    }
    if matches!(first, 'e' | 'E')
        && let Some(after_ep) = strip_ep_prefix(tail)
    {
        return parse_leading_episode_int(after_ep, 4).is_some();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_common_multi_episode_filename_patterns() {
        assert_eq!(
            parse_episode_range_end_for_stem("Show.S01E01-E02.1080p", Some(1), 1),
            Some(2)
        );
        assert_eq!(
            parse_episode_range_end_for_stem("Show.S01E01E02E03", Some(1), 1),
            Some(3)
        );
        assert_eq!(
            parse_episode_range_end_for_stem("Show.1x01-02", Some(1), 1),
            Some(2)
        );
        assert_eq!(
            parse_episode_range_end_for_stem("第01-02集 特别篇", Some(1), 1),
            Some(2)
        );
        assert_eq!(
            parse_episode_range_end_for_stem("E05-E06", None, 5),
            Some(6)
        );
        assert_eq!(
            parse_episode_range_end_for_stem("Show.S01E01.1080p", Some(1), 1),
            None
        );
    }

    #[test]
    fn episode_span_normalizes_validates_and_consumes_continuations() {
        assert_eq!(
            EpisodeSpan::normalize_end("Episode", Some(1), Some(2)),
            Some(2)
        );
        assert_eq!(
            EpisodeSpan::normalize_end("Episode", Some(2), Some(2)),
            None
        );
        assert_eq!(
            EpisodeSpan::normalize_end("Episode", Some(2), Some(1)),
            None
        );
        assert_eq!(EpisodeSpan::normalize_end("Movie", Some(1), Some(2)), None);

        assert!(EpisodeSpan::validate_edit("Episode", Some(1), Some(2)).is_ok());
        assert!(EpisodeSpan::validate_edit("Episode", Some(1), None).is_ok());
        assert!(EpisodeSpan::validate_edit("Movie", None, None).is_ok());
        assert!(EpisodeSpan::validate_edit("Movie", Some(1), Some(2)).is_err());
        assert!(EpisodeSpan::validate_edit("Episode", None, Some(2)).is_err());
        assert!(EpisodeSpan::validate_edit("Episode", Some(2), Some(2)).is_err());
        assert!(EpisodeSpan::validate_edit("Episode", Some(3), Some(2)).is_err());

        assert_eq!(EpisodeSpan::new(1, None).format_segment(), "e1");
        assert_eq!(EpisodeSpan::new(1, Some(3)).format_segment(), "e1-e3");

        assert_eq!(
            parse_episode_range_continuation(Some(1), 1, "-E02"),
            Some((2, ""))
        );
        assert_eq!(
            parse_episode_range_continuation(Some(1), 1, "-E02.Pilot"),
            Some((2, ".Pilot"))
        );
        assert_eq!(
            parse_episode_range_continuation(Some(1), 1, "E02E03.Triple"),
            Some((3, ".Triple"))
        );
        assert_eq!(
            parse_episode_range_continuation(Some(1), 1, "-1x02.Double"),
            Some((2, ".Double"))
        );
        assert_eq!(
            parse_episode_range_continuation(Some(1), 1, "-S01E02"),
            Some((2, ""))
        );
        assert_eq!(
            parse_episode_range_continuation(Some(1), 1, "-S01E02.Pilot"),
            Some((2, ".Pilot"))
        );
        assert_eq!(
            parse_episode_range_continuation(Some(1), 1, " - S01E02 - Pilot"),
            Some((2, " - Pilot"))
        );
        assert_eq!(
            parse_episode_range_continuation(Some(1), 1, "-S01E02-S01E03v2"),
            Some((3, "v2"))
        );
        assert_eq!(
            parse_episode_range_continuation(Some(1), 1, "-S02E02"),
            None
        );
        assert_eq!(parse_episode_range_continuation(Some(1), 1, ".Pilot"), None);
    }

    #[test]
    fn parses_repeated_season_episode_range_patterns() {
        assert_eq!(
            parse_episode_range_end_for_stem("Show.S01E01-S01E02.1080p", Some(1), 1),
            Some(2)
        );
        assert_eq!(
            parse_episode_range_end_for_stem("Show.S01E01~S01E03v2", Some(1), 1),
            Some(3)
        );
        assert_eq!(
            parse_episode_range_end_for_stem("Show S01E01 - S01E02 - Pilot", Some(1), 1),
            Some(2)
        );
        assert_eq!(
            parse_episode_range_end_for_stem("Show.S01E01-S01E02-S01E03", Some(1), 1),
            Some(3)
        );
        assert_eq!(
            parse_episode_range_end_for_stem("Show.S01E01-S02E02.1080p", Some(1), 1),
            None
        );
        assert_eq!(
            resolve_episode_range_end(1, 1, None, Some("/tv/Show/Show.S01E01-S01E02.mkv")),
            2
        );
    }
}
