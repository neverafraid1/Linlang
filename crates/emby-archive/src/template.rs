//! Render a relative library path without interpreting metadata as template syntax.
use crate::config::{SameNamePolicy, TemplateSet};
use crate::eligibility::video_stem;
use crate::parser::EpisodeMatch;
use pinyin::ToPinyin;
use std::collections::HashSet;
use thiserror::Error;

const SEGMENT_LIMIT: usize = 240;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TemplateContext {
    pub category: String,
    pub title: String,
    pub year: Option<i32>,
    pub tmdb_id: Option<String>,
    pub episode: Option<EpisodeMatch>,
    pub edition: String,
    pub video_format: String,
    pub resource_type: String,
    pub dolby_vision: String,
    pub dynamic_range: String,
    pub color_depth: String,
    pub video_codec: String,
    pub audio_codec: String,
    pub frame_rate: String,
    pub subtitle: String,
    pub release_group: String,
    /// Bare original extension. Changing the container by renaming is invalid.
    pub ext: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedPath {
    pub relative_path: String,
    pub disambiguator: Option<usize>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum TemplateError {
    #[error("invalid template syntax or variable")]
    InvalidTemplate,
    #[error("unsafe or empty path component")]
    UnsafeSegment,
    #[error("missing episode coordinates")]
    MissingEpisode,
    #[error("missing, unsupported or changed video extension")]
    InvalidExtension,
    #[error("target path already exists")]
    SameNameCollision,
}

fn initial(title: &str) -> String {
    match title.trim_start().chars().next() {
        Some(ch) if ch.is_ascii_alphabetic() => ch.to_ascii_uppercase().to_string(),
        Some(ch) => ch
            .to_pinyin()
            .map_or_else(|| "#".into(), |py| py.first_letter().to_ascii_uppercase()),
        None => "#".into(),
    }
}

impl TemplateContext {
    fn variable(&self, key: &str) -> Result<String, TemplateError> {
        let value = match key {
            "title" => &self.title,
            "category" => &self.category,
            "first_letter" => return Ok(initial(&self.title)),
            "tmdb_id" => return Ok(self.tmdb_id.clone().unwrap_or_default()),
            "year" => return Ok(self.year.map(|n| n.to_string()).unwrap_or_default()),
            "season" | "season_episode" => {
                let episode = self.episode.ok_or(TemplateError::MissingEpisode)?;
                let season = format!("{:02}", episode.season);
                if key == "season" {
                    return Ok(season);
                }
                let mut span = format!("S{season}E{:02}", episode.span.start());
                if let Some(end) = episode.span.end() {
                    span.push_str(&format!("-E{end:02}"));
                }
                return Ok(span);
            }
            "edition" => &self.edition,
            "video_format" => &self.video_format,
            "resource_type" => &self.resource_type,
            "dolby_vision" => &self.dolby_vision,
            "dynamic_range" => &self.dynamic_range,
            "color_depth" => &self.color_depth,
            "video_codec" => &self.video_codec,
            "audio_codec" => &self.audio_codec,
            "frame_rate" => &self.frame_rate,
            "subtitle" => &self.subtitle,
            "releaseGroup" | "release_group" => &self.release_group,
            "ext" | "file_extension" => &self.ext,
            _ => return Err(TemplateError::InvalidTemplate),
        };
        Ok(value.clone())
    }
}

fn check_part(text: &str) -> Result<(), TemplateError> {
    if text.contains(['/', '\\']) || text.contains("..") || text.chars().any(char::is_control) {
        return Err(TemplateError::UnsafeSegment);
    }
    Ok(())
}

fn separator(c: char) -> bool {
    c.is_whitespace() || matches!(c, '.' | '-' | '_')
}

// Both parts have already passed check_part. Only share a period at the join.
fn append_part(out: &mut String, part: &str) {
    if out.ends_with('.') && part.starts_with('.') {
        out.pop();
    }
    out.push_str(part);
}

// Consume the punctuation belonging to an omitted field. Never rescan the
// substituted text, even when a movie title itself contains braces.
fn omit<'a>(prefix: &str, tail: &'a str, out: &mut String) -> &'a str {
    for (open, close) in [("{tmdb-", "}"), ("(", ")"), ("[", "]"), ("{", "}")] {
        if let Some(before) = prefix.strip_suffix(open)
            && let Some(after) = tail.strip_prefix(close)
        {
            append_part(out, before.trim_end_matches(separator));
            return after;
        }
    }
    append_part(out, prefix.trim_end_matches(separator));
    tail
}

fn render_segment(ctx: &TemplateContext, mut tpl: &str) -> Result<String, TemplateError> {
    check_part(tpl)?;
    let mut out = String::new();
    while let Some((prefix, rest)) = tpl.split_once("{{") {
        if prefix.contains("}}") {
            return Err(TemplateError::InvalidTemplate);
        }
        let (key, tail) = rest
            .split_once("}}")
            .ok_or(TemplateError::InvalidTemplate)?;
        let value = ctx.variable(key.trim())?;
        check_part(&value)?;
        if value.trim().is_empty() {
            tpl = omit(prefix, tail, &mut out);
        } else {
            append_part(&mut out, prefix);
            append_part(&mut out, value.trim());
            tpl = tail;
        }
    }
    if tpl.contains("}}") {
        return Err(TemplateError::InvalidTemplate);
    }
    append_part(&mut out, tpl);
    check_part(&out)?;
    let safe = out
        .trim_matches(separator)
        .replace(['<', '>', ':', '"', '|', '?', '*'], "_");
    if safe.is_empty() {
        return Err(TemplateError::UnsafeSegment);
    }
    Ok(safe)
}

// Shorten the title first to keep the provider tag or episode span intact.
fn shorten(segment: &str, title: &str, limit: usize) -> Result<String, TemplateError> {
    let mut text = segment.to_owned();
    if text.len() > limit
        && let Some(start) = text.find(title)
    {
        let budget = limit.saturating_sub(text.len() - title.len());
        text.replace_range(
            start + title.floor_char_boundary(budget)..start + title.len(),
            "",
        );
    }
    text.truncate(text.floor_char_boundary(limit));
    let text = text.trim_matches(separator);
    if text.is_empty() {
        return Err(TemplateError::UnsafeSegment);
    }
    check_part(text)?;
    Ok(text.to_owned())
}

/// Both the returned path and the collision set are relative to the same root.
/// The move itself must still use the backend's no-overwrite operation.
pub fn render_target_path(
    ctx: &TemplateContext,
    tpl: &TemplateSet,
    existing_paths: &[String],
    same_name_policy: SameNamePolicy,
) -> Result<RenderedPath, TemplateError> {
    tpl.validate().map_err(|_| TemplateError::UnsafeSegment)?;
    check_part(&ctx.title)?;
    if ctx.title.trim().is_empty() {
        return Err(TemplateError::UnsafeSegment);
    }
    let title = ctx
        .title
        .trim()
        .replace(['<', '>', ':', '"', '|', '?', '*'], "_");
    let directory = tpl
        .directory
        .split('/')
        .map(|part| {
            let part = shorten(&render_segment(ctx, part)?, &title, SEGMENT_LIMIT)?;
            // A rendered category or title can also name a disc package.
            if part.eq_ignore_ascii_case("bdmv") {
                return Err(TemplateError::UnsafeSegment);
            }
            Ok(part)
        })
        .collect::<Result<Vec<_>, _>>()?
        .join("/");
    let name = render_segment(ctx, &tpl.filename)?;
    let stem = video_stem(&name).ok_or(TemplateError::InvalidExtension)?;
    let extension = &name[stem.len() + 1..];
    if !extension.eq_ignore_ascii_case(&ctx.ext)
        || matches!(extension.to_ascii_lowercase().as_str(), "iso" | "img")
    {
        return Err(TemplateError::InvalidExtension);
    }
    let occupied: HashSet<_> = existing_paths.iter().map(String::as_str).collect();
    for index in 1..=occupied.len() + 1 {
        let disambiguator = (index > 1).then_some(index);
        let suffix = disambiguator.map(|n| format!(" [{n}]")).unwrap_or_default();
        let short = shorten(
            stem,
            &title,
            SEGMENT_LIMIT - 1 - extension.len() - suffix.len(),
        )?;
        let relative_path = format!("{directory}/{short}{suffix}.{extension}");
        if !occupied.contains(relative_path.as_str()) {
            return Ok(RenderedPath {
                relative_path,
                disambiguator,
            });
        }
        if same_name_policy == SameNamePolicy::NeedsConfirmation {
            break;
        }
    }
    Err(TemplateError::SameNameCollision)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ArchiveNamingRuleConfig;
    use crate::parser::parse_media_name;

    fn movie(title: &str) -> TemplateContext {
        TemplateContext {
            title: title.into(),
            category: "电影".into(),
            year: Some(2024),
            tmdb_id: Some("123".into()),
            video_format: "2160p".into(),
            video_codec: "H.265".into(),
            ext: "mkv".into(),
            ..Default::default()
        }
    }

    #[test]
    fn initial_and_empty_slots_preserve_real_punctuation() {
        let tpl = ArchiveNamingRuleConfig::default().movie_template;
        for (title, key) in [
            ("流浪地球", "L"),
            ("wall-E", "W"),
            ("1917", "#"),
            ("!", "#"),
        ] {
            let path =
                render_target_path(&movie(title), &tpl, &[], SameNamePolicy::Disambiguate).unwrap();
            assert_eq!(
                path.relative_path,
                format!("电影/{key}/{title} (2024) {{tmdb-123}}/{title}.2024.2160p.H.265.mkv")
            );
        }
        let ctx = TemplateContext {
            year: None,
            tmdb_id: None,
            ..movie("片名")
        };
        let path = render_target_path(&ctx, &tpl, &[], SameNamePolicy::Disambiguate).unwrap();
        assert_eq!(path.relative_path, "电影/P/片名/片名.2160p.H.265.mkv");
    }

    #[test]
    fn title_period_shares_the_template_separator_without_allowing_traversal() {
        let mut tpl = ArchiveNamingRuleConfig::default().movie_template;
        let ctx = movie("Monsters, Inc.");
        let render = |ctx: &TemplateContext, tpl: &TemplateSet| {
            render_target_path(ctx, tpl, &[], SameNamePolicy::Disambiguate)
        };
        assert_eq!(
            render(&ctx, &tpl).unwrap().relative_path,
            "电影/M/Monsters, Inc. (2024) {tmdb-123}/Monsters, Inc.2024.2160p.H.265.mkv"
        );
        assert_eq!(
            render(&movie("Monsters..Inc."), &tpl),
            Err(TemplateError::UnsafeSegment)
        );
        tpl.filename = "{{title}}..{{ext}}".into();
        assert_eq!(render(&ctx, &tpl), Err(TemplateError::UnsafeSegment));
    }

    #[test]
    fn tv_span_and_release_group_survive_optional_slots() {
        let tpl = ArchiveNamingRuleConfig::default().tv_template;
        let ctx = TemplateContext {
            episode: parse_media_name("剧.S00E01-E02.mkv", &[], &[])
                .unwrap()
                .episode,
            release_group: "LGNB@ADWeb".into(),
            ..movie("剧")
        };
        let path = render_target_path(&ctx, &tpl, &[], SameNamePolicy::Disambiguate).unwrap();
        assert!(
            path.relative_path
                .ends_with("/Season 00/剧.S00E01-E02.2160p.H.265-LGNB@ADWeb.mkv")
        );
    }

    #[test]
    fn disambiguates_entire_relative_path_after_utf8_truncation() {
        let tpl = ArchiveNamingRuleConfig::default().movie_template;
        let ctx = movie(&"片🎥".repeat(90));
        let mut paths = vec![];
        for suffix in [".mkv", " [2].mkv", " [3].mkv"] {
            let next =
                render_target_path(&ctx, &tpl, &paths, SameNamePolicy::Disambiguate).unwrap();
            assert!(next.relative_path.split('/').all(|part| part.len() <= 240));
            assert!(next.relative_path.ends_with(suffix));
            paths.push(next.relative_path);
        }
        assert_eq!(
            render_target_path(&ctx, &tpl, &paths, SameNamePolicy::NeedsConfirmation),
            Err(TemplateError::SameNameCollision)
        );
    }

    #[test]
    fn exact_collision_never_returns_the_incumbent_path() {
        let tpl = ArchiveNamingRuleConfig::default().movie_template;
        let ctx = movie("Film");
        let base = "电影/F/Film (2024) {tmdb-123}/Film.2024.2160p.H.265";
        let occupied = [format!("{base}.mkv"), format!("{base} [2].mkv")];
        for n in 1..=2 {
            let result =
                render_target_path(&ctx, &tpl, &occupied[..n], SameNamePolicy::Disambiguate)
                    .unwrap();
            assert_eq!(result.disambiguator, Some(n + 1));
            assert_eq!(result.relative_path, format!("{base} [{}].mkv", n + 1));
            assert_eq!(
                render_target_path(
                    &ctx,
                    &tpl,
                    &occupied[..n],
                    SameNamePolicy::NeedsConfirmation
                ),
                Err(TemplateError::SameNameCollision)
            );
        }
    }

    #[test]
    fn default_name_exposes_both_range_components_and_avoids_disc_trees() {
        let mut tpl = ArchiveNamingRuleConfig::default().movie_template;
        let ctx = TemplateContext {
            dolby_vision: "DV".into(),
            dynamic_range: "HDR10".into(),
            ..movie("Film")
        };
        let rendered = render_target_path(&ctx, &tpl, &[], SameNamePolicy::Disambiguate).unwrap();
        assert!(
            rendered
                .relative_path
                .ends_with("Film.2024.2160p.DV.HDR10.H.265.mkv")
        );
        tpl.directory = "movie/BDMV/STREAM".into();
        assert!(render_target_path(&ctx, &tpl, &[], SameNamePolicy::Disambiguate).is_err());
        tpl.directory = "movie/{{title}}/STREAM".into();
        assert_eq!(
            render_target_path(&movie("bDmV"), &tpl, &[], SameNamePolicy::Disambiguate),
            Err(TemplateError::UnsafeSegment)
        );
    }

    #[test]
    fn rejects_unsafe_segments_unknown_tokens_and_invalid_extensions() {
        let mut tpl = ArchiveNamingRuleConfig::default().movie_template;
        let render = |ctx: &TemplateContext, tpl: &TemplateSet| {
            render_target_path(ctx, tpl, &[], SameNamePolicy::Disambiguate)
        };
        for name in ["..", "../escape", r"a\b", "a/b", "b\0x", "a\nx", "a\u{7f}b"] {
            assert!(render(&movie(name), &tpl).is_err(), "{name:?}");
        }
        for path in [
            "/root", "x/../y", "x//y", "foo\\bar", "a\0b", "{{typo}}", "{{title",
        ] {
            tpl.directory = path.into();
            assert!(render(&movie("Film"), &tpl).is_err(), "{path:?}");
        }
        tpl.directory = "{{title}}".into();
        tpl.filename = "{{title}} - {{edition}} - {{releaseGroup}}.{{ext}}".into();
        assert_eq!(
            render(&movie("Film"), &tpl).unwrap().relative_path,
            "Film/Film.mkv"
        );
        assert!(
            render(
                &TemplateContext {
                    ext: "strm".into(),
                    ..movie("Film")
                },
                &tpl
            )
            .is_err()
        );
    }
}
