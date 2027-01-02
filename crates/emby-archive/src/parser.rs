//! Filename evidence and ordered identification rewrites.

use std::borrow::Cow;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::LazyLock;

use emby_core::episode_range::{EpisodeSpan, parse_episode_range_continuation};
use emby_core::media_name::{
    clean_release_title, extract_provider_ids_from_text, strip_provider_id_tags, x_episode_marker,
};
use regex::Regex;

use crate::config::{ArchiveConfigError, CompiledMatch, RewriteRule, validate_groups};
use crate::eligibility::video_stem;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaKindHint {
    Movie,
    Tv,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpisodeMatch {
    pub season: i32,
    pub span: EpisodeSpan,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedMediaName {
    pub title: String,
    pub year: Option<i32>,
    pub kind_hint: MediaKindHint,
    pub episode: Option<EpisodeMatch>,
    /// Provider names follow the scanner's "Tmdb", "Tvdb", "Imdb" convention.
    /// Empty when explicit identity is ambiguous.
    pub provider_ids: HashMap<String, String>,
    /// Route to needs_confirmation before any ID lookup or title search.
    pub conflicting_provider_ids: bool,
    pub release_group: Option<String>,
    pub edition: Option<String>,
    pub resource_type: Option<String>,
}

type Tags = Vec<(&'static str, Regex)>;

const RESOURCE_TYPES: &[(&str, &str)] = &[
    ("Remux", "remux"),
    ("UHD BluRay", "uhd[ ._-]*blu[ ._-]*ray"),
    ("BluRay", "blu[ ._-]*ray"),
    ("WEB-DL", "web[ ._-]*dl"),
    ("HDTV", "hdtv"),
];

pub(crate) fn resource_type_names() -> impl Iterator<Item = &'static str> {
    RESOURCE_TYPES.iter().map(|&(name, _)| name)
}

struct Patterns {
    bare_provider: Regex,
    provider_tag: Regex,
    episode: Regex,
    season: Regex,
    year: Regex,
    bracket: Regex,
    technical: Regex,
    editions: Tags,
    sources: Tags,
}

fn tags(items: &[(&'static str, &str)]) -> Result<Tags, regex::Error> {
    items
        .iter()
        .map(|&(name, expression)| {
            let pattern = format!(r"(?i)(?:^|[^a-z0-9])({expression})(?:$|[^a-z0-9])");
            Ok((name, Regex::new(&pattern)?))
        })
        .collect()
}

impl Patterns {
    fn new() -> Result<Self, regex::Error> {
        Ok(Self {
            bare_provider: Regex::new(
                r"(?i)(?:(?:tmdb|tvdb)(?:id)?[-=:][0-9]+|imdb(?:id)?[-=:]tt[0-9]+)",
            )?,
            // Match only innermost pairs so a wrapper cannot hide multiple IDs.
            provider_tag: Regex::new(r"\[[^\[\]{}]+\]|\{[^\[\]{}]+\}")?,
            episode: Regex::new(
                r"(?i)(?:^|[^a-z0-9])((?:s(?:eason)?[ ._-]*([0-9]{1,4})[ ._-]*)?e(?:p(?:isode)?)?[ ._-]*([0-9]{1,4}))",
            )?,
            season: Regex::new(r"(?i)^s(?:eason)?[ ._-]*([0-9]{1,4})(?:[ ._-]+specials)?$")?,
            year: Regex::new(r"(?:18[89]|19[0-9]|20[0-9])[0-9]")?,
            bracket: Regex::new(r"\[([^\[\]]+)\]")?,
            technical: Regex::new(
                r"(?i)^(?:[0-9]{3,4}[pi]|[48]k|[hx]\.?26[45]|[0-9]+bit|hevc|avc|hdr.*|dv|dovi|web|dl|ray|hd|uhd|ma|aac|dts|atmos|(?:s[0-9]+)?ep?[0-9]+)$",
            )?,
            editions: tags(&[
                ("IMAX Enhanced", "imax[ ._-]*enhanced"),
                ("3D", "3d版?"),
                ("IMAX", "imax"),
                ("Director's Cut", "director['’]?s?[ ._-]*cut|导演剪辑版"),
                ("Extended", "extended(?:[ ._-]+cut)?|加长版"),
                ("Uncut", "uncut|未删减版"),
                ("Unrated", "unrated|未分级版"),
            ])?,
            sources: tags(RESOURCE_TYPES)?,
        })
    }

    // Give bare tokens the same semantics as bracketed tags in emby-core.
    // This also keeps four-digit IDs out of title and year matching.
    fn provider_tags<'a>(&self, text: &'a str) -> Cow<'a, str> {
        let mut tagged = String::new();
        let mut start = 0;
        for m in self.bare_provider.find_iter(text) {
            if !delimited(text, m.range()) {
                continue;
            }
            // A token can also be the first of several inside one wrapper.
            let before = text[..m.start()].trim_end();
            let after = text[m.end()..].trim_start();
            if (before.ends_with('[') && after.starts_with(']'))
                || (before.ends_with('{') && after.starts_with('}'))
            {
                continue;
            }
            tagged.push_str(&text[start..m.start()]);
            tagged.push('{');
            tagged.push_str(m.as_str());
            tagged.push('}');
            start = m.end();
        }
        if start == 0 {
            return Cow::Borrowed(text);
        }
        tagged.push_str(&text[start..]);
        Cow::Owned(tagged)
    }

    // The core extractor keeps the first value for each key. Feed it one
    // tag at a time to retain duplicates and its provider normalization.
    fn provider_ids<'a>(&'a self, tagged: &'a str) -> impl Iterator<Item = (String, String)> + 'a {
        self.provider_tag
            .find_iter(tagged)
            .flat_map(|tag| extract_provider_ids_from_text(tag.as_str()))
    }

    // Title matching and retargeting must see the same remaining text, even
    // when several provider tags share a wrapper with a release label.
    fn strip_provider_tags<'a>(&self, tagged: &'a str) -> Cow<'a, str> {
        if !tagged.contains(['[', '{', '(']) {
            return Cow::Borrowed(tagged);
        }
        let mut clean = String::with_capacity(tagged.len());
        let mut start = 0;
        for tag in self.provider_tag.find_iter(tagged) {
            if !strip_provider_id_tags(tag.as_str()).is_empty() {
                continue;
            }
            append_words(&mut clean, &tagged[start..tag.start()]);
            let tail = strip_provider_wrappers(&mut clean, &tagged[tag.end()..]);
            start = tagged.len() - tail.len();
        }
        append_words(&mut clean, &tagged[start..]);
        Cow::Owned(clean)
    }

    fn folder_season(&self, directory: &str) -> Option<i32> {
        if directory.eq_ignore_ascii_case("specials") {
            return Some(0);
        }
        self.season
            .captures(directory)?
            .get(1)?
            .as_str()
            .parse()
            .ok()
    }

    fn episode(
        &self,
        stem: &str,
        folder_season: Option<i32>,
    ) -> Option<(EpisodeMatch, Range<usize>)> {
        for caps in self.episode.captures_iter(stem) {
            let marker = caps.get(1)?;
            let tail = &stem[marker.end()..];
            if tail.starts_with(|c: char| c.is_ascii_digit() || matches!(c, 'p' | 'P' | 'i' | 'I'))
            {
                continue;
            }
            let season = caps
                .get(2)
                .and_then(|m| m.as_str().parse().ok())
                .or(folder_season);
            let Some(season) = season else { continue };
            let start = caps.get(3)?.as_str().parse().ok()?;
            return Some(episode_token(stem, marker.range(), season, start));
        }
        let (range, season, start) = x_episode_marker(stem)?;
        Some(episode_token(stem, range, season, start))
    }

    fn possible_group(&self, group: &str) -> bool {
        group.chars().any(char::is_alphabetic)
            && !self.technical.is_match(group)
            && !self
                .sources
                .iter()
                .chain(&self.editions)
                .any(|(_, re)| re.is_match(group))
    }

    fn is_episode_token(&self, token: &str) -> bool {
        // An E-only token is episode syntax even without a season folder.
        self.episode(token, Some(0))
            .is_some_and(|(_, range)| range == (0..token.len()))
    }

    fn release_group(&self, stem: &str, custom: &[String]) -> Option<(String, Range<usize>)> {
        let lower = stem.to_ascii_lowercase();
        for group in custom {
            let name = group.to_ascii_lowercase();
            let bracketed = format!("[{name}]");
            if let Some(start) = lower.find(&bracketed) {
                return Some((group.clone(), start..start + bracketed.len()));
            }
            if let Some(span) = lower
                .rmatch_indices(&name)
                .map(|(i, g)| i..i + g.len())
                .find(|span| delimited(stem, span.clone()))
            {
                return Some((group.clone(), span));
            }
        }
        if let Some((base, group)) = stem.rsplit_once('-')
            && group.len() >= 2
            && group
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '@' | '_'))
            && self.possible_group(group)
            && (group.chars().all(|c| !c.is_ascii_lowercase())
                || group.contains('@')
                || base
                    .rsplit(['.', ' ', '_'])
                    .next()
                    .is_some_and(|s| self.technical.is_match(s))
                || self.sources.iter().any(|(_, re)| re.is_match(base)))
        {
            return Some((group.into(), base.len() + 1..stem.len()));
        }
        self.bracket.captures_iter(stem).find_map(|caps| {
            let group = caps.get(1)?.as_str().trim();
            let span = caps.get(0)?.range();
            (self.possible_group(group) && !self.is_episode_token(group))
                .then(|| (group.to_owned(), span))
        })
    }

    fn title_year(&self, raw: &str) -> (String, Option<i32>) {
        let mut title = raw.trim();
        let year = self
            .year
            .find_iter(title)
            .filter(|m| {
                delimited(title, m.range()) && !trim_separators(&title[..m.start()]).is_empty()
            })
            .min_by_key(|m| !bracketed_year(title, m.range()));
        if let Some(m) = year {
            title = &title[..m.start()];
        }
        let cutoff = self
            .editions
            .iter()
            .chain(&self.sources)
            .filter_map(|(_, re)| re.captures(title).and_then(|c| c.get(1)))
            .map(|m| m.start())
            .filter(|&i| i > 0)
            .min();
        if let Some(end) = cutoff {
            title = &title[..end];
        }
        let year = year.and_then(|m| m.as_str().parse().ok());
        (clean_release_title(trim_separators(title)), year)
    }
}

// Treat removed tokens as word boundaries without padding bracket contents.
fn append_words(out: &mut String, text: &str) {
    for word in text.split_whitespace() {
        if !out.is_empty() && !out.ends_with(['[', '(', '{']) && !word.starts_with([']', ')', '}'])
        {
            out.push(' ');
        }
        out.push_str(word);
    }
}

// Only peel pairs around the tag just removed. A separate [ID] can be a title word.
fn strip_provider_wrappers<'a>(left: &mut String, mut right: &'a str) -> &'a str {
    loop {
        let rest = right.trim_start();
        let open = match rest.chars().next() {
            Some(']') => '[',
            Some(')') => '(',
            Some('}') => '{',
            _ => break,
        };
        let Some((prefix, label)) = left.rsplit_once(open) else {
            break;
        };
        if !label.is_empty()
            && !label.eq_ignore_ascii_case("id")
            && !label.eq_ignore_ascii_case("ids")
        {
            break;
        }
        left.truncate(prefix.trim_end().len());
        right = &rest[1..];
    }
    right
}

fn bracketed_year(title: &str, range: Range<usize>) -> bool {
    let before = title[..range.start].trim_end();
    let after = title[range.end..].trim_start();
    [('(', ')'), ('[', ']'), ('（', '）')]
        .into_iter()
        .any(|(open, close)| before.ends_with(open) && after.starts_with(close))
}

fn trim_separators(text: &str) -> &str {
    text.trim_end_matches([' ', '.', '_', '-', '(', '（', '['])
}

fn delimited(text: &str, range: Range<usize>) -> bool {
    !text[..range.start].ends_with(|c: char| c.is_ascii_alphanumeric())
        && !text[range.end..].starts_with(|c: char| c.is_ascii_alphanumeric())
}

fn episode_token(
    stem: &str,
    mut range: Range<usize>,
    season: i32,
    start: i32,
) -> (EpisodeMatch, Range<usize>) {
    let end = parse_episode_range_continuation(Some(season), start, &stem[range.end..]).map(
        |(end, tail)| {
            range.end = stem.len() - tail.len();
            end
        },
    );
    (
        EpisodeMatch {
            season,
            span: EpisodeSpan::new(start, end),
        },
        range,
    )
}

fn tag(stem: &str, title: &str, tags: &Tags) -> Option<String> {
    tags.iter()
        // A leading title word such as "Uncut" in "Uncut Gems" is not
        // edition evidence. A second occurrence can still be a release tag.
        .find(|(_, re)| {
            re.find_iter(stem)
                .nth(usize::from(re.is_match(title)))
                .is_some()
        })
        .map(|(label, _)| (*label).into())
}

// Match the *whole* inclusive span or leave it outside the rule. Translating
// just one endpoint could silently discard coverage of another episode.
fn in_range(span: EpisodeSpan, range: Option<(i32, i32)>) -> Result<bool, ArchiveConfigError> {
    let Some((lo, hi)) = range else {
        return Ok(true);
    };
    if span.effective_end() < lo || span.start() > hi {
        return Ok(false);
    }
    if span.start() < lo || span.effective_end() > hi {
        return Err(ArchiveConfigError::Episode(
            "range only covers part of the file",
        ));
    }
    Ok(true)
}

fn shifted_marker(
    episode: EpisodeMatch,
    target: i32,
    offset: i32,
) -> Result<String, ArchiveConfigError> {
    let shift = |n: i32| {
        n.checked_add(offset)
            .filter(|n| (0..=9999).contains(n))
            .ok_or(ArchiveConfigError::Episode(
                "offset puts episode outside 0..=9999",
            ))
    };
    let season = if episode.season == 0 { 0 } else { target };
    let start = shift(episode.span.start())?;
    let mut marker = format!("S{season:02}E{start:02}");
    if let Some(end) = episode.span.end() {
        marker.push_str(&format!("-E{:02}", shift(end)?));
    }
    Ok(marker)
}

#[derive(Default)]
struct ProviderEvidence {
    ids: HashMap<String, String>,
    conflicting: bool,
    retargeted: bool,
}

impl ProviderEvidence {
    fn record(&mut self, key: String, id: String) {
        if let Some(known) = self.ids.get(&key) {
            self.conflicting |= known != &id;
        } else {
            self.ids.insert(key, id);
        }
    }

    fn observe_filename<'a>(&mut self, patterns: &Patterns, stem: &'a str) -> Cow<'a, str> {
        let tagged = patterns.provider_tags(stem);
        for (key, id) in patterns.provider_ids(&tagged) {
            self.record(key, id);
        }
        tagged
    }

    fn retarget(&mut self, target: &str) {
        // The old work's aliases and folders no longer apply. Preserve any
        // ambiguity already found in the input.
        self.ids = extract_provider_ids_from_text(target);
        self.retargeted = true;
    }

    // A rejected folder also separates the current work from its ancestors.
    fn inherit(&mut self, patterns: &Patterns, folder: &str) -> bool {
        let mut level = Self::default();
        for (key, id) in patterns.provider_ids(&patterns.provider_tags(folder)) {
            if let Some(nearer) = self.ids.get(&key) {
                if *nearer != id {
                    // This folder describes a different work. Do not borrow
                    // its other IDs or treat the override as ambiguity.
                    return false;
                }
            } else {
                level.record(key, id);
            }
        }
        if level.conflicting {
            self.conflicting = true;
            return false;
        }
        self.ids.extend(level.ids);
        true
    }
}

struct Parser<'a> {
    patterns: &'a Patterns,
    groups: &'a [String],
    folder_season: Option<i32>,
    series_folder: Option<&'a str>,
}

impl Parser<'_> {
    fn parse(&self, stem: &str) -> (ParsedMediaName, Option<Range<usize>>) {
        let (episode, range) = self.patterns.episode(stem, self.folder_season).unzip();
        let untagged = self.patterns.strip_provider_tags(stem);
        let (release_group, group_span) =
            self.patterns.release_group(&untagged, self.groups).unzip();
        let head = range.as_ref().map_or_else(
            || Cow::Borrowed(untagged.as_ref()),
            |r| self.patterns.strip_provider_tags(&stem[..r.start]),
        );
        // Group offsets refer to the provider-stripped stem. Remove only that
        // occurrence, never a title word equal to a group after the episode.
        let mut title_text = head.trim_end();
        if let Some(span) = group_span
            && untagged.starts_with(title_text)
            && span.end <= title_text.len()
        {
            if span.start == 0 && title_text.starts_with('[') {
                title_text = &title_text[span.end..];
            } else if span.end == title_text.len() {
                title_text = trim_separators(&title_text[..span.start]);
            }
        }
        let (mut title, mut year) = self.patterns.title_year(title_text);
        if episode.is_some()
            && title.is_empty()
            && let Some(folder) = self.series_folder
        {
            let tagged = self.patterns.provider_tags(folder);
            (title, year) = self
                .patterns
                .title_year(&self.patterns.strip_provider_tags(&tagged));
        }
        let parsed = ParsedMediaName {
            edition: tag(&untagged, &title, &self.patterns.editions),
            resource_type: tag(&untagged, &title, &self.patterns.sources),
            title,
            year,
            kind_hint: if episode.is_some() {
                MediaKindHint::Tv
            } else {
                MediaKindHint::Movie
            },
            episode,
            provider_ids: HashMap::new(),
            conflicting_provider_ids: false,
            release_group,
        };
        (parsed, range)
    }

    fn rewrite(
        &self,
        stem: &mut String,
        providers: &mut ProviderEvidence,
        rule: &RewriteRule,
    ) -> Result<(), ArchiveConfigError> {
        let matcher = rule.compile()?;
        // Observe every input before a later rule can erase evidence.
        let tagged = providers.observe_filename(self.patterns, stem);
        match rule {
            RewriteRule::FilenameReplace { replacement, .. } => {
                *stem = match matcher {
                    CompiledMatch::Literal(text) => stem.replace(text, replacement),
                    CompiledMatch::Regex(re) => {
                        re.replace_all(stem, replacement.as_str()).into_owned()
                    }
                };
            }
            RewriteRule::SeasonEpisodeOffset {
                from_season,
                episode_range,
                target_provider_id,
                target_season,
                episode_offset,
                ..
            } => {
                let (parsed, range) = self.parse(&tagged);
                let (Some(episode), Some(range)) = (parsed.episode, range) else {
                    return Ok(());
                };
                let matches = match matcher {
                    CompiledMatch::Literal(title) => title.eq_ignore_ascii_case(&parsed.title),
                    CompiledMatch::Regex(re) => re.is_match(&parsed.title),
                };
                if episode.season == *from_season
                    && matches
                    && in_range(episode.span, *episode_range)?
                {
                    let marker = shifted_marker(episode, *target_season, *episode_offset)?;
                    if let Cow::Owned(normalized) = tagged {
                        *stem = normalized;
                    }
                    stem.replace_range(range, &marker);
                    if let Some(id) = target_provider_id {
                        let target = format!("{{{id}}}");
                        *stem = format!("{} {target}", self.patterns.strip_provider_tags(stem));
                        providers.retarget(&target);
                    }
                }
            }
        }
        Ok(())
    }
}

/// Rewrite the filename stem in declaration order. Only a matching structured
/// offset can retarget explicit IDs. Compatible folders fill missing providers
/// nearest first. Release attributes always come from the filename alone.
pub fn parse_media_name(
    rel_path: &str,
    rules: &[RewriteRule],
    custom_groups: &[String],
) -> Result<ParsedMediaName, ArchiveConfigError> {
    static PATTERNS: LazyLock<Result<Patterns, regex::Error>> = LazyLock::new(Patterns::new);
    let patterns = PATTERNS.as_ref().map_err(Clone::clone)?;
    validate_groups(custom_groups)?;
    let mut parts = rel_path.rsplit(['/', '\\']);
    let filename = parts
        .next()
        .filter(|s| !s.trim().is_empty())
        .ok_or(ArchiveConfigError::Invalid("missing filename"))?;
    let mut folders = parts.clone();
    let directory = folders.next();
    let folder_season = directory
        .and_then(|d| patterns.folder_season(&strip_provider_id_tags(&patterns.provider_tags(d))));
    let parser = Parser {
        patterns,
        groups: custom_groups,
        folder_season,
        series_folder: if folder_season.is_some() {
            folders.next()
        } else {
            directory
        },
    };
    let mut stem = video_stem(filename).unwrap_or(filename).to_owned();
    let mut providers = ProviderEvidence::default();
    for rule in rules {
        parser.rewrite(&mut stem, &mut providers, rule)?;
    }
    let tagged = providers.observe_filename(patterns, &stem);
    let (mut parsed, _) = parser.parse(&tagged);
    if !providers.retargeted && !providers.conflicting {
        for folder in parts {
            if !providers.inherit(patterns, folder) {
                break;
            }
        }
    }
    parsed.conflicting_provider_ids = providers.conflicting;
    if !providers.conflicting {
        parsed.provider_ids = providers.ids;
    }
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::TextMatch;

    fn parse(name: &str) -> ParsedMediaName {
        parse_media_name(name, &[], &[]).unwrap()
    }

    fn offset(title: &str, season: i32, delta: i32) -> RewriteRule {
        RewriteRule::SeasonEpisodeOffset {
            match_title_or_pattern: TextMatch::Literal(title.into()),
            from_season: season,
            episode_range: Some((1, 12)),
            target_provider_id: Some("tmdb-123".into()),
            target_season: 1,
            episode_offset: delta,
        }
    }

    #[test]
    fn extracts_movie_title_year_groups_and_trusted_provider_tags() {
        let parsed =
            parse("Other-PFWEB/Big.Fish.(2003).{tmdb-587}.{imdb-tt0319061}.1080p.BluRay-FD.mkv");
        assert_eq!(parsed.kind_hint, MediaKindHint::Movie);
        assert_eq!(parsed.title, "Big Fish");
        assert_eq!(parsed.year, Some(2003));
        assert_eq!(parsed.provider_ids["Tmdb"], "587");
        assert_eq!(parsed.provider_ids["Imdb"], "tt0319061");
        assert_eq!(parsed.release_group.as_deref(), Some("FD"));
        assert_eq!(parse("1917.2019.1080p.mkv").title, "1917");
    }

    #[test]
    fn inherits_relative_provider_tags_but_never_directory_release_attributes() {
        let parsed =
            parse("Show {tmdb-123} [tvdbid=72] {imdb-tt0042}.IMAX-PFWEB/Season 01/Show.S01E02.mkv");
        assert_eq!(parsed.provider_ids["Tmdb"], "123");
        assert_eq!(parsed.provider_ids["Tvdb"], "72");
        assert_eq!(parsed.provider_ids["Imdb"], "tt0042");
        assert_eq!(parsed.release_group, None);
        assert_eq!(parsed.edition, None);
        let parsed = parse(r"Movie [tmdbid=12]-FD\Film.2024.{tmdb-99}.mkv");
        assert_eq!(parsed.provider_ids["Tmdb"], "99");
        assert_eq!(parsed.release_group, None);
    }

    #[test]
    fn filename_cleanup_preserves_explicit_identity_over_directory_tags() {
        let cleanup = RewriteRule::FilenameReplace {
            pattern: TextMatch::Regex(r"\[.*?\]".into()),
            replacement: String::new(),
        };
        let parsed =
            parse_media_name("Movie {tmdb-111}/Film.[tmdbid=222].mkv", &[cleanup], &[]).unwrap();
        assert_eq!(parsed.provider_ids["Tmdb"], "222");
        assert!(!parsed.conflicting_provider_ids);
        assert_eq!(parsed.title, "Film");
    }

    #[test]
    fn inherits_missing_providers_from_more_distant_folders() {
        let parsed = parse("Show {tmdb-123}/Season 01 [tvdbid=72]/E02.mkv");
        assert_eq!(parsed.provider_ids["Tvdb"], "72");
        assert_eq!(parsed.provider_ids["Tmdb"], "123");
        assert!(!parsed.conflicting_provider_ids);
        assert_eq!(parsed.title, "Show");
        assert_eq!(parsed.episode.unwrap().season, 1);
        let parsed = parse(r"Outer {tmdb-111}\Show {tmdb-222}\Season 01\E02.mkv");
        assert_eq!(parsed.provider_ids["Tmdb"], "222");
        assert!(!parsed.conflicting_provider_ids);
    }

    #[test]
    fn conflicting_folder_stops_provider_inheritance() {
        let parsed = parse("Show {tmdb-123}/Season 01 {tmdb-123} [tvdbid=72]/E02.[tvdbid=99].mkv");
        assert!(!parsed.conflicting_provider_ids);
        assert_eq!(
            parsed.provider_ids,
            HashMap::from([("Tvdb".into(), "99".into())])
        );
    }

    #[test]
    fn nested_provider_tags_detect_each_conflicting_id() {
        for name in [
            "Film.[IDs {tmdb-123} {tmdb-456}].mkv",
            "Film.{IDs [TVDBID = 72] [tvdb-99]}.mkv",
            "Film.[imdb-tt001 imdbid:TT002].mkv",
            "Show [IDs [tmdb-123] [tmdb-456]]/Season 01/E02.mkv",
        ] {
            let parsed = parse(name);
            assert!(parsed.conflicting_provider_ids, "{name}");
            assert!(parsed.provider_ids.is_empty(), "{name}");
        }
    }

    #[test]
    fn nested_provider_tags_keep_compatible_ids() {
        let parsed = parse("Film.[IDs {tmdb-123} [TVDBID = 72] imdb:TT0042 {IMDB-tt0042}].mkv");
        assert!(!parsed.conflicting_provider_ids);
        assert_eq!(parsed.provider_ids["Tmdb"], "123");
        assert_eq!(parsed.provider_ids["Tvdb"], "72");
        assert_eq!(parsed.provider_ids["Imdb"], "tt0042");
        assert_eq!(parse("Film.[IDs {tmdb-123} {tvdb-72}].mkv").title, "Film");
    }

    #[test]
    fn nested_provider_tags_are_replaced_when_retargeting() {
        let parsed = parse_media_name(
            "Show.S02E01.[IDs {tmdb-222} {tvdb-72}].mkv",
            &[offset("Show", 2, 52)],
            &[],
        )
        .unwrap();
        assert!(!parsed.conflicting_provider_ids);
        assert_eq!(
            parsed.provider_ids,
            HashMap::from([("Tmdb".into(), "123".into())])
        );
    }

    #[test]
    fn nested_provider_tags_before_episode_leave_no_label_when_retargeting() {
        let parsed = parse_media_name(
            "Show [IDs {tmdb-222} {tvdb-72}] S02E01.mkv",
            &[offset("Show", 2, 52)],
            &[],
        )
        .unwrap();
        assert_eq!(parsed.title, "Show");
        assert_eq!(
            parsed.provider_ids.get("Tmdb").map(String::as_str),
            Some("123")
        );
        assert_eq!(parsed.provider_ids.get("Tvdb"), None);
        let episode = parsed.episode.unwrap();
        assert_eq!(episode.season, 1);
        assert_eq!(episode.span.start(), 53);
        assert!(!parsed.conflicting_provider_ids);
        assert_eq!(parsed.release_group, None);
    }

    #[test]
    fn retargeting_removes_empty_and_label_only_provider_wrappers() {
        for wrapper in [
            "[ {tmdb-222} ]",
            "({tmdb-222})",
            "{ [tmdb-222] }",
            "( IDs {tmdb-222} {tvdb-72} )",
            "{ids [tmdb-222] [tvdb-72]}",
            "[IDs ({tmdb-222})]",
        ] {
            let name = format!("Show {wrapper} S02E01 [ SubGroup ].mkv");
            let parsed = parse_media_name(&name, &[offset("Show", 2, 52)], &[]).unwrap();
            assert_eq!(parsed.title, "Show", "{name}");
            assert_eq!(parsed.episode.unwrap().span.start(), 53, "{name}");
            assert_eq!(parsed.release_group.as_deref(), Some("SubGroup"), "{name}");
        }
    }

    #[test]
    fn retargeting_keeps_bracketed_title_words_and_edition() {
        let parsed = parse_media_name(
            "[ SubGroup ] Show [ The {tmdb-222} Lost ] Years S02E01 [ Director's Cut ].mkv",
            &[offset("Show [The Lost] Years", 2, 52)],
            &[],
        )
        .unwrap();
        assert_eq!(parsed.title, "Show [The Lost] Years");
        assert_eq!(parsed.episode.unwrap().span.start(), 53);
        assert_eq!(parsed.release_group.as_deref(), Some("SubGroup"));
        assert_eq!(parsed.edition.as_deref(), Some("Director's Cut"));
    }

    #[test]
    fn retargeting_only_removes_labels_around_provider_tags() {
        let parsed = parse_media_name(
            "The [ID] File[IDs {tmdb-222}]S02E01.mkv",
            &[offset("The [ID] File", 2, 52)],
            &[],
        )
        .unwrap();
        assert_eq!(parsed.title, "The [ID] File");
        assert_eq!(parsed.episode.unwrap().span.start(), 53);
    }

    #[test]
    fn same_source_conflicts_never_supply_trusted_ids() {
        for name in [
            "Film.{tmdb-123}.[tmdbid=456].mkv",
            "Show {tmdb-123} [tmdbid=456]/E01.mkv",
            "Movie {tmdb-111}/Film.tmdb-123.[TMDBID:456].mkv",
            "Show {tmdb-123}/Season 01 [tvdbid=72] {tvdb-99}/E02.mkv",
            "Film.[imdbid=tt001].{imdb-tt002}.mkv",
        ] {
            let parsed = parse(name);
            assert!(parsed.conflicting_provider_ids, "{name}");
            assert!(parsed.provider_ids.is_empty(), "{name}");
        }
    }

    #[test]
    fn repeated_ids_and_shadowed_directory_ids_are_unambiguous() {
        for name in [
            "Movie {tmdb-111}/Film.{tmdb-222}.mkv",
            "Film.{tmdb-222}.[tmdbid=222].mkv",
            "Movie {tmdb-111} [tmdbid=333]/Film.{tmdb-222}.mkv",
        ] {
            let parsed = parse(name);
            assert!(!parsed.conflicting_provider_ids, "{name}");
            assert_eq!(parsed.provider_ids["Tmdb"], "222", "{name}");
        }
    }

    #[test]
    fn ordinary_rewrites_cannot_retarget_or_hide_conflicts() {
        let change = RewriteRule::FilenameReplace {
            pattern: TextMatch::Literal("tmdb-222".into()),
            replacement: "tmdb-333".into(),
        };
        let cleanup = RewriteRule::FilenameReplace {
            pattern: TextMatch::Regex(r"\{.*?\}".into()),
            replacement: String::new(),
        };
        for rules in [vec![change.clone()], vec![change, cleanup]] {
            let parsed =
                parse_media_name("Movie {tmdb-111}/Film.{tmdb-222}.mkv", &rules, &[]).unwrap();
            assert!(parsed.conflicting_provider_ids);
            assert!(parsed.provider_ids.is_empty());
        }
    }

    #[test]
    fn only_a_matching_offset_can_retarget_explicit_identity() {
        let name = "Show {imdb-tt0123}/Show.S02E01.{tmdb-222}.[tvdbid=72].mkv";
        let cleanup = RewriteRule::FilenameReplace {
            pattern: TextMatch::Regex(r"\{.*?\}".into()),
            replacement: String::new(),
        };
        let parsed = parse_media_name(name, &[offset("Show", 2, 52), cleanup], &[]).unwrap();
        assert!(!parsed.conflicting_provider_ids);
        assert_eq!(parsed.provider_ids["Tmdb"], "123");
        assert_eq!(parsed.provider_ids.len(), 1);
        assert_eq!(parsed.episode.unwrap().span.start(), 53);
        assert_eq!(
            parse_media_name(name, &[offset("Other", 2, 52)], &[]).unwrap(),
            parse(name)
        );
    }

    #[test]
    fn offsets_do_not_mask_conflicts_before_or_after_retargeting() {
        let target = offset("Show", 2, 52);
        let change = RewriteRule::FilenameReplace {
            pattern: TextMatch::Literal("tmdb-123".into()),
            replacement: "tmdb-456".into(),
        };
        for (name, rules) in [
            (
                "Show.S02E01.{tmdb-111}.[tmdbid=222].mkv",
                vec![target.clone()],
            ),
            ("Show.S02E01.mkv", vec![target, change]),
        ] {
            let parsed = parse_media_name(name, &rules, &[]).unwrap();
            assert_eq!(parsed.episode.unwrap().span.start(), 53);
            assert!(parsed.conflicting_provider_ids);
            assert!(parsed.provider_ids.is_empty());
        }
    }

    #[test]
    fn bracketed_episode_markers_are_not_release_groups() {
        for marker in [
            "S01E01-E02",
            "S01E01",
            "E01-E02",
            "EP01",
            "1x01-02",
            "S01E01E02",
        ] {
            let parsed = parse(&format!("Show.[{marker}].[SubGroup].mkv"));
            assert_eq!(
                parsed.release_group.as_deref(),
                Some("SubGroup"),
                "{marker}"
            );
        }
    }

    #[test]
    fn explicit_year_keeps_numeric_title_words() {
        for marker in ["(2017)", "[2017]"] {
            let parsed = parse(&format!("Blade.Runner.2049.{marker}.mkv"));
            assert_eq!(parsed.title, "Blade Runner 2049");
            assert_eq!(parsed.year, Some(2017));
        }
    }

    #[test]
    fn bare_ids_require_token_boundaries_and_do_not_become_years() {
        let parsed = parse("tmdbid-222/Film.tmdbid-1978.2024.WEB-DL-FD.mkv");
        assert_eq!(parsed.provider_ids["Tmdb"], "1978");
        assert_eq!(parsed.year, Some(2024));
        assert_eq!(parsed.title, "Film");
        assert_eq!(parsed.release_group.as_deref(), Some("FD"));
        assert_eq!(
            parse("Movie.tmdbid-123/Film.mkv").provider_ids["Tmdb"],
            "123"
        );
        assert!(
            parse("nottmdbid-333/Film.tmdbid-99abc.mkv")
                .provider_ids
                .is_empty()
        );
    }

    #[test]
    fn bracketed_group_does_not_also_strip_a_title_word() {
        let parsed = parse("This Is Us [US] S02E01.mkv");
        assert_eq!(parsed.title, "This Is Us");
        assert_eq!(parsed.release_group.as_deref(), Some("US"));
    }

    #[test]
    fn group_spans_preserve_matching_title_words_before_the_episode() {
        for name in [
            "This Is Us S02E01 [US].mkv",
            "This Is Us {tmdb-123} S02E01 [US].mkv",
            "This Is Us S02E01.1080p-US.mkv",
            "[US] This Is Us S02E01.mkv",
        ] {
            for groups in [vec![], vec!["US".into()]] {
                let parsed = parse_media_name(name, &[], &groups).unwrap();
                assert_eq!(parsed.title, "This Is Us", "{name} {groups:?}");
                assert_eq!(parsed.release_group.as_deref(), Some("US"));
            }
        }
    }

    #[test]
    fn release_group_is_filename_evidence_only() {
        for (name, group) in [
            ("Show.S01E01.WEB-DL-PFWEB.mkv", "PFWEB"),
            ("Show.S01E01.1080p.H.265-LGNB@ADWeb.mp4", "LGNB@ADWeb"),
            ("[SubGroup] Show S01E01 [1080p].mkv", "SubGroup"),
            ("Show.S01E01.[SubGroup].mkv", "SubGroup"),
        ] {
            let parsed = parse(name);
            assert_eq!(parsed.title, "Show");
            assert_eq!(parsed.release_group.as_deref(), Some(group), "{name}");
        }
        for name in [
            "[SubGroup]/Show.S01E01.WEB-DL.mkv",
            "Movie-FD/Movie.2024.Blu-Ray.mkv",
            r"Parent-PFWEB\Show.S01E01-E02.mkv",
            "Spider-Man.2002.mkv",
        ] {
            assert_eq!(parse(name).release_group, None, "{name}");
        }
        let groups = ["My.Group".into()];
        let parsed = parse_media_name("Show.S01E01.My.Group.mkv", &[], &groups).unwrap();
        assert_eq!(parsed.release_group.as_deref(), Some("My.Group"));
        assert_eq!(
            parse_media_name("My.Group/Show.S01E01.mkv", &[], &groups)
                .unwrap()
                .release_group,
            None
        );
    }

    #[test]
    fn title_words_and_technical_tags_are_not_release_attributes() {
        let film = parse("Uncut.Gems.2019.1080p.WEB-DL.mkv");
        assert_eq!(film.title, "Uncut Gems");
        assert_eq!(film.edition, None);
        let film = parse("WALL-E.2008.1080p.mkv");
        assert_eq!(film.title, "WALL-E");
        assert_eq!(parse("WALL-E.mkv").release_group, None);
        let film = parse_media_name("Film.My.Group.mkv", &[], &["My.Group".into()]).unwrap();
        assert_eq!(film.title, "Film");
        assert_eq!(film.release_group.as_deref(), Some("My.Group"));
    }

    #[test]
    fn specials_and_mixed_separators_preserve_episode_coordinates() {
        let parsed = parse("Show (2020)/Season 0 Specials/Episode 02.mkv");
        assert_eq!(parsed.title, "Show");
        assert_eq!(parsed.year, Some(2020));
        assert_eq!(
            parsed.episode,
            Some(EpisodeMatch {
                season: 0,
                span: EpisodeSpan::new(2, None)
            })
        );
        assert_eq!(parse("Show/Season 0/E2160p.mkv").episode, None);
        assert_eq!(parse("Show.S01E06-E2160.mkv").release_group, None);
        assert_eq!(
            parse("Show.1x01-02.mkv").episode.unwrap().span.end(),
            Some(2)
        );
    }

    #[test]
    fn recognizes_editions_and_prioritizes_specific_sources() {
        for (edition, expected) in [
            ("IMAX.Enhanced", "IMAX Enhanced"),
            ("3D", "3D"),
            ("IMAX", "IMAX"),
            ("Director's.Cut", "Director's Cut"),
            ("Extended", "Extended"),
            ("Uncut", "Uncut"),
            ("Unrated", "Unrated"),
        ] {
            let parsed = parse(&format!("Movie.{edition}.2160p.mkv"));
            assert_eq!(parsed.title, "Movie");
            assert_eq!(parsed.edition.as_deref(), Some(expected));
        }
        for (name, source) in [
            ("UHD.BluRay.REMUX", "Remux"),
            ("UHD.Blu-Ray", "UHD BluRay"),
            ("BluRay", "BluRay"),
            ("WEB-DL", "WEB-DL"),
            ("HDTV", "HDTV"),
        ] {
            assert_eq!(
                parse(&format!("Movie.2020.{name}.mkv"))
                    .resource_type
                    .as_deref(),
                Some(source)
            );
        }
    }

    #[test]
    fn episode_spans_use_core_range_limits() {
        let parsed = parse("Show (2025) {tvdb-42} S01E01-E02.2160p.mkv");
        assert_eq!(parsed.kind_hint, MediaKindHint::Tv);
        assert_eq!(parsed.provider_ids["Tvdb"], "42");
        assert_eq!(parsed.year, Some(2025));
        assert_eq!(parsed.title, "Show");
        assert_eq!(
            parsed.episode,
            Some(EpisodeMatch {
                season: 1,
                span: EpisodeSpan::new(1, Some(2))
            })
        );
        for suffix in ["-E2160", "-2160p", ".2160p"] {
            let episode = parse(&format!("剧名.S01E06{suffix}.mkv")).episode.unwrap();
            assert_eq!(episode.span, EpisodeSpan::new(6, None));
        }
        assert_eq!(parse("Show.S00E01.Specials.mkv").episode.unwrap().season, 0);
        assert_eq!(parse("Show/Season 0/E02.mkv").episode.unwrap().season, 0);
    }

    #[test]
    fn offsets_move_the_entire_span_and_retarget_identity() {
        for (title, season, delta, input, end) in [
            ("一念永恒", 2, 52, "S02E01", None),
            ("租借女友", 3, 24, "S03E01-E02", Some(26)),
        ] {
            let parsed = parse_media_name(
                &format!("{title} {input}.mkv"),
                &[offset(title, season, delta)],
                &[],
            )
            .unwrap();
            assert_eq!(
                parsed.episode,
                Some(EpisodeMatch {
                    season: 1,
                    span: EpisodeSpan::new(1 + delta, end)
                })
            );
            assert_eq!(parsed.provider_ids["Tmdb"], "123");
        }
        let special = parse_media_name("Show.S00E01.mkv", &[offset("Show", 0, 52)], &[]).unwrap();
        assert_eq!(special.episode.unwrap().season, 0);
    }

    #[test]
    fn offsets_are_checked_and_do_not_split_spans() {
        for delta in [-2, i32::MAX] {
            assert!(parse_media_name("Show S02E01-E02", &[offset("Show", 2, delta)], &[]).is_err());
        }
        assert!(parse_media_name("Show S02E12-E13", &[offset("Show", 2, 10)], &[]).is_err());
        for name in ["Other S02E01", "Show S03E01", "Show S02E13"] {
            assert_eq!(
                parse_media_name(name, &[offset("Show", 2, 10)], &[]).unwrap(),
                parse(name)
            );
        }
    }

    #[test]
    fn refuses_invalid_rewrites_even_for_unmatched_titles() {
        for rule in [
            RewriteRule::SeasonEpisodeOffset {
                match_title_or_pattern: TextMatch::Regex("a{100000}".into()),
                from_season: 2,
                episode_range: None,
                target_provider_id: None,
                target_season: 1,
                episode_offset: 0,
            },
            RewriteRule::SeasonEpisodeOffset {
                match_title_or_pattern: TextMatch::Literal("Show".into()),
                from_season: 2,
                episode_range: None,
                target_provider_id: None,
                target_season: 10_000,
                episode_offset: 0,
            },
        ] {
            assert!(parse_media_name("Movie.mkv", &[rule], &[]).is_err());
        }
    }

    #[test]
    fn rewrites_respect_order_literal_metacharacters_and_capture_groups() {
        let rules = [
            RewriteRule::FilenameReplace {
                pattern: TextMatch::Literal("[x]".into()),
                replacement: "Show".into(),
            },
            RewriteRule::FilenameReplace {
                pattern: TextMatch::Regex(r"第([0-9]+)集".into()),
                replacement: "S02E$1".into(),
            },
            offset("Show", 2, 52),
            RewriteRule::FilenameReplace {
                pattern: TextMatch::Literal("Show".into()),
                replacement: "Series".into(),
            },
        ];
        let result = parse_media_name("[x] 第01集.mkv", &rules, &[]).unwrap();
        assert_eq!(result.title, "Series");
        assert_eq!(result.episode.unwrap().span.start(), 53);
        let bad = RewriteRule::FilenameReplace {
            pattern: TextMatch::Regex("a{100000}".into()),
            replacement: "x".into(),
        };
        assert!(parse_media_name("a.mkv", &[bad], &[]).is_err());
    }

    #[test]
    fn chinese_titles_adjacent_to_editions_and_sources_preserve_final_character() {
        for (name, title, edition, resource_type) in [
            ("影3D版.mkv", "影", Some("3D"), None),
            (
                "正义联盟导演剪辑版.2160p.mkv",
                "正义联盟",
                Some("Director's Cut"),
                None,
            ),
            ("阿凡达加长版.mkv", "阿凡达", Some("Extended"), None),
            ("泰坦尼克号3D版.mkv", "泰坦尼克号", Some("3D"), None),
            ("流浪地球IMAX.mkv", "流浪地球", Some("IMAX"), None),
            ("流浪地球BluRay.mkv", "流浪地球", None, Some("BluRay")),
            (
                "让子弹飞未删减版.1080p.WEB-DL.mkv",
                "让子弹飞",
                Some("Uncut"),
                Some("WEB-DL"),
            ),
        ] {
            let parsed = parse(name);
            assert_eq!(parsed.title, title, "{name}");
            assert_eq!(parsed.edition.as_deref(), edition, "{name}");
            assert_eq!(parsed.resource_type.as_deref(), resource_type, "{name}");
        }
        let leading = parse("3D肉蒲团.2011.mkv");
        assert_eq!(leading.title, "3D肉蒲团");
        assert_eq!(leading.year, Some(2011));
        assert_eq!(leading.edition, None);
    }
}
