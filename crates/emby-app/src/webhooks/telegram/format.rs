//! Pure Telegram HTML rendering. Only display metadata and filename-derived release
//! labels cross the boundary into a card. No playback or delivery URLs are used.

use emby_core::webhook::{
    ItemUserDataWebhookKind, PlaybackWebhookKind, TaskWebhookKind, UserWebhookKind, WebhookEvent,
};
use emby_db::models::MediaItemRow;
use serde_json::Value;

use crate::webhooks::payload::is_remote_url_path;

/// Visible UTF-16 code units allowed in a photo caption.
pub const TELEGRAM_CAPTION_UTF16_LIMIT: usize = 1024;
/// Visible UTF-16 code units allowed in a text message.
pub const TELEGRAM_TEXT_UTF16_LIMIT: usize = 4096;
/// Episode range budget, including the overflow marker.
pub const DEFAULT_MAX_EPISODE_SEGMENTS: usize = 6;
/// Maximum number of individual works shown in a digest.
pub const DEFAULT_BULK_DIGEST_PREVIEW_LIMIT: usize = 8;

/// Escape plain text for Telegram's HTML parse mode.
pub fn escape_html(input: &str) -> String {
    let mut escaped = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

fn tag_bytes(input: &str) -> Option<usize> {
    let mut quote = None;
    for (i, ch) in input.char_indices().skip(1) {
        match (quote, ch) {
            (None, '>') => return Some(i + 1),
            (None, '<') => return None,
            (None, '"' | '\'') => quote = Some(ch),
            (Some(delimiter), _) if delimiter == ch => quote = None,
            _ => {}
        }
    }
    None
}

fn entity_width(input: &str) -> Option<(usize, usize)> {
    let body = input.strip_prefix('&')?;
    let end = body.find(|c: char| !c.is_ascii_alphanumeric() && c != '#')?;
    if !body[end..].starts_with(';') {
        return None;
    }
    let units = match &body[..end] {
        "amp" | "lt" | "gt" | "quot" | "apos" => 1,
        name => {
            let digits = name.strip_prefix('#')?;
            let code = match digits.strip_prefix(['x', 'X']) {
                Some(hex) => u32::from_str_radix(hex, 16).ok()?,
                None => digits.parse().ok()?,
            };
            char::from_u32(code)?.len_utf16()
        }
    };
    Some((end + 2, units))
}

// A tag, a complete entity or one Unicode scalar. Offsets always refer to the
// original HTML, so measuring and truncating cannot disagree on a boundary.
fn html_tokens(mut html: &str) -> impl Iterator<Item = (&str, usize)> {
    std::iter::from_fn(move || {
        let ch = html.chars().next()?;
        let (bytes, units) = match ch {
            '<' => tag_bytes(html).map(|bytes| (bytes, 0)),
            '&' => entity_width(html),
            _ => None,
        }
        .unwrap_or((ch.len_utf8(), ch.len_utf16()));
        let (token, rest) = html.split_at(bytes);
        html = rest;
        Some((token, units))
    })
}

/// Count visible UTF-16 units after HTML tags and entity escapes are interpreted.
pub fn utf16_visible_len(html: &str) -> usize {
    html_tokens(html).map(|(_, units)| units).sum()
}

/// Shorten balanced HTML, reserving one visible unit for an ellipsis and
/// closing the surviving tags in reverse order without copying attributes.
pub fn truncate_html_to_utf16_limit(html: &str, max_utf16: usize) -> String {
    if max_utf16 == 0 {
        return String::new();
    }
    if utf16_visible_len(html) <= max_utf16 {
        return html.to_owned();
    }

    let mut open = Vec::new();
    let mut remaining = max_utf16 - 1;
    let mut end = 0;
    let mut last_text_end = 0;
    for (token, units) in html_tokens(html) {
        if units > remaining {
            break;
        }
        if units > 0 {
            remaining -= units;
            last_text_end = end + token.len();
        } else if token.starts_with("</") {
            open.pop();
        } else if !token.ends_with("/>")
            && let Some(name) = token.trim_matches(['<', '>']).split_whitespace().next()
        {
            open.push((name, end));
        }
        end += token.len();
    }
    // Discard wrappers opened only for the first character that did not fit.
    while let Some(&(_, start)) = open.last()
        && start >= last_text_end
    {
        end = start;
        open.pop();
    }
    let mut result = html[..end].to_owned();
    result.push('…');
    for (name, _) in open.into_iter().rev() {
        result.push_str("</");
        result.push_str(name);
        result.push('>');
    }
    result
}

/// Inclusive episode interval within one season.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct EpisodeSpan {
    pub season: i32,
    pub start: i32,
    pub end: i32,
}

/// Merge duplicate, overlapping and consecutive episodes, including multi-episode files.
pub fn compress_episode_spans(entries: &[(i32, i32, Option<i32>)]) -> Vec<EpisodeSpan> {
    let mut spans: Vec<_> = entries
        .iter()
        .map(|&(season, start, end)| EpisodeSpan {
            season,
            start,
            end: end.unwrap_or(start).max(start),
        })
        .collect();
    spans.sort_unstable();
    let mut merged: Vec<EpisodeSpan> = Vec::new();
    for next in spans {
        if let Some(current) = merged.last_mut()
            && current.season == next.season
            && next.start <= current.end.saturating_add(1)
        {
            current.end = current.end.max(next.end);
        } else {
            merged.push(next);
        }
    }
    merged
}

fn episode_numbers(start: i32, end: i32) -> String {
    if end > start {
        format!("E{start:02}–E{end:02}")
    } else {
        format!("E{start:02}")
    }
}

/// Format ordered spans, repeating the season prefix only when the season changes.
pub fn format_episode_spans(spans: &[EpisodeSpan], max_segments: usize) -> String {
    if max_segments == 0 {
        return String::new();
    }
    let folded = spans.len() > max_segments;
    let shown = if folded {
        max_segments.saturating_sub(1).max(1)
    } else {
        spans.len()
    };
    let mut result = String::new();
    let mut previous = None;
    for span in spans.iter().take(shown) {
        if previous == Some(span.season) {
            result.push('、');
        } else {
            if previous.is_some() {
                result.push_str(" · ");
            }
            result.push_str(&format!("S{:02}", span.season));
            previous = Some(span.season);
        }
        result.push_str(&episode_numbers(span.start, span.end));
    }
    if folded {
        result.push_str(" 等");
    }
    result
}

fn local_filename(input: &str) -> Option<&str> {
    if is_remote_url_path(input) {
        return None;
    }
    input.rsplit(['/', '\\']).next().filter(|s| !s.is_empty())
}

fn local_stem(path: &str) -> Option<&str> {
    let file = local_filename(path)?;
    Some(
        file.rsplit_once('.')
            .filter(|(stem, _)| !stem.is_empty())
            .map_or(file, |(stem, _)| stem),
    )
}

fn is_season_episode_tag(token: &str) -> bool {
    let [b's' | b'S', rest @ ..] = token.as_bytes() else {
        return false;
    };
    let season_digits = rest.iter().take_while(|b| b.is_ascii_digit()).count();
    if season_digits == 0 {
        return false;
    }
    let tail = &rest[season_digits..];
    tail.is_empty()
        || matches!(
            tail,
            [b'e' | b'E', ep @ ..] if !ep.is_empty() && ep.iter().all(u8::is_ascii_digit)
        )
}

fn technical_token(token: &str) -> bool {
    const TOKENS: &[&str] = &[
        "1080p",
        "2160p",
        "720p",
        "480p",
        "576p",
        "4320p",
        "4k",
        "8k",
        "uhd",
        "dl",
        "ma",
        "hd",
        "hra",
        "bit",
        "8bit",
        "10bit",
        "12bit",
        "264",
        "265",
        "h",
        "h264",
        "h265",
        "x264",
        "x265",
        "hevc",
        "avc",
        "av1",
        "atmos",
        "truehd",
        "dts",
        "aac",
        "ac3",
        "eac3",
        "ddp",
        "flac",
        "sdr",
        "hdr",
        "hdr10",
        "hdr10plus",
        "hlg",
        "dv",
        "dovi",
        "remux",
        "bluray",
        "ray",
        "rip",
        "webrip",
        "bdrip",
        "hdtv",
        "web",
    ];
    token.is_empty()
        || token.bytes().all(|b| b.is_ascii_digit())
        || is_season_episode_tag(token)
        || TOKENS.iter().any(|tag| token.eq_ignore_ascii_case(tag))
}

/// Return only a trailing release-group identifier from a local filename stem.
/// Both path separators are handled even when the server runs on another OS.
pub fn extract_release_group(file_stem: &str) -> Option<String> {
    let (prefix, group) = local_filename(file_stem)?.rsplit_once('-')?;
    if prefix.is_empty()
        || prefix.ends_with(char::is_whitespace)
        || !(2..=32).contains(&group.len())
        || group.starts_with(['.', '@'])
        || group.ends_with(['.', '@'])
        || !group.bytes().any(|b| b.is_ascii_alphabetic())
        || !group
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'@' | b'.' | b'_'))
    {
        return None;
    }
    // Reject compounds like WEB-DL.1080p.H264 or Spider-Man.2002.1080p.BluRay.x264.
    (!group.split('.').any(technical_token)).then(|| group.to_owned())
}

fn release_source(stem: &str) -> Option<String> {
    let words = stem
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(".")
        .to_ascii_lowercase();
    let tags = format!(".{words}.");
    [
        (".remux.", "Remux"),
        (".bluray.", "BluRay"),
        (".blu.ray.", "BluRay"),
        (".web.dl.", "WEB-DL"),
        (".webdl.", "WEB-DL"),
        (".webrip.", "WEBRip"),
        (".web.rip.", "WEBRip"),
        (".hdtv.", "HDTV"),
    ]
    .into_iter()
    .find(|(tag, _)| tags.contains(*tag))
    .map(|(_, label)| label.to_owned())
}

/// Technical labels for a single file. A batch can reuse the labels with its own size.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MediaSpecSummary {
    pub resolution: Option<String>,
    pub release_source: Option<String>,
    pub dynamic_range: Option<String>,
    pub video_codec: Option<String>,
    pub audio: Option<String>,
    pub size_bytes: Option<u64>,
    pub release_group: Option<String>,
}

fn array(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}

impl MediaSpecSummary {
    /// Read only the probe fields needed for display, borrowing the JSONB arrays
    /// in source order. An unrelated or unknown field cannot hide another track.
    pub fn from_item(row: &MediaItemRow) -> Self {
        let sources = array(&row.media_sources);
        let streams = sources
            .iter()
            .flat_map(|source| array(&source["MediaStreams"]))
            .chain(array(&row.media_streams));
        let mut video = streams.clone().filter(|s| stream_is(s, "Video"));
        let stem = row.path.as_deref().and_then(local_stem);
        let resolution = video
            .clone()
            .find_map(|s| resolution_label(s["Width"].as_i64(), s["Height"].as_i64()))
            .or_else(|| resolution_label(row.width.map(i64::from), row.height.map(i64::from)));
        let video_codec = video
            .clone()
            .find_map(|s| video_label(s["Codec"].as_str()?))
            .or_else(|| video_label(row.video_codec.as_deref()?));
        let audio = streams
            .filter(|s| stream_is(s, "Audio"))
            .filter_map(|s| audio_track(s, row.audio_codec.as_deref()))
            .max_by_key(|(rank, channels, _)| (*rank, *channels))
            .map(|(_, _, label)| label)
            .or_else(|| {
                let (_, label) = audio_format(row.audio_codec.as_deref()?, "")?;
                Some(label.to_owned())
            });
        let size_bytes = row
            .size
            .and_then(|size| u64::try_from(size).ok())
            .filter(|&size| size > 0)
            .or_else(|| {
                sources
                    .iter()
                    .find_map(|source| source["Size"].as_u64().filter(|&size| size > 0))
            });
        Self {
            resolution,
            release_source: stem.and_then(release_source),
            dynamic_range: video.find_map(dynamic_range),
            video_codec,
            audio,
            size_bytes,
            release_group: stem.and_then(extract_release_group),
        }
    }

    /// Render only technical labels, excluding the per-file size and release group.
    pub fn format_spec_capsules_html(&self) -> String {
        [
            self.resolution.as_deref(),
            self.release_source.as_deref(),
            self.dynamic_range.as_deref(),
            self.video_codec.as_deref(),
            self.audio.as_deref(),
        ]
        .into_iter()
        .flatten()
        .filter_map(display_text)
        .map(|text| format!("<code>{}</code>", escape_html(text)))
        .collect::<Vec<_>>()
        .join(" ")
    }

    /// Render technical labels and the file size when available.
    pub fn format_badges_html(&self) -> String {
        with_size(self.format_spec_capsules_html(), self.size_bytes, "")
    }
}

fn stream_is(stream: &Value, kind: &str) -> bool {
    stream["Type"]
        .as_str()
        .is_some_and(|name| name.eq_ignore_ascii_case(kind))
}

fn resolution_label(width: Option<i64>, height: Option<i64>) -> Option<String> {
    let (w, h) = (width.unwrap_or(0), height.unwrap_or(0));
    let label = match (w, h) {
        (3800.., _) | (_, 2100..) => "4K",
        (1900.., _) | (_, 1000..) => "1080p",
        (1200.., _) | (_, 700..) => "720p",
        (_, 540..) => "576p",
        (1.., _) | (_, 1..) => "480p",
        _ => return None,
    };
    Some(label.to_owned())
}

fn normalized(value: &str) -> String {
    value
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '+')
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

fn video_label(codec: &str) -> Option<String> {
    let label = match normalized(codec).as_str() {
        "hevc" | "h265" | "x265" | "hvc1" | "hev1" => "H.265",
        "avc" | "avc1" | "h264" | "x264" => "H.264",
        "av1" | "av01" => "AV1",
        "vp9" | "vp09" => "VP9",
        "vp8" => "VP8",
        "mpeg2" | "mpeg2video" => "MPEG-2",
        "mpeg4" => "MPEG-4",
        "vc1" => "VC-1",
        _ => return None,
    };
    Some(label.to_owned())
}

fn dynamic_range(stream: &Value) -> Option<String> {
    let tags = [
        "VideoRangeType",
        "ExtendedVideoType",
        "ExtendedVideoSubType",
        "ColorTransfer",
        "VideoRange",
    ]
    .into_iter()
    .filter_map(|key| stream[key].as_str())
    .map(normalized)
    .collect::<Vec<_>>()
    .join(" ");
    let has = |keys: &[&str]| keys.iter().any(|key| tags.contains(*key));
    let dv = has(&["dovi", "dolbyvision", "dv"]);
    let range = if has(&["hdr10+", "hdr10plus"]) {
        "HDR10+"
    } else if has(&["hlg", "hyperloggamma", "aribstdb67", "doviprofile84"]) {
        "HLG"
    } else if has(&[
        "hdr10",
        "smpte2084",
        "smpte428",
        "pq",
        "doviprofile76",
        "doviprofile81",
    ]) {
        "HDR10"
    } else if dv {
        return Some("DV".into());
    } else if has(&["hdr"]) {
        "HDR"
    } else {
        return None;
    };
    Some(if dv {
        format!("DV · {range}")
    } else {
        range.to_owned()
    })
}

fn dts_format(metadata: &str) -> (u8, &'static str) {
    if metadata.contains("dtsx") {
        (12, "DTS:X")
    } else if metadata.contains("masteraudio")
        || metadata.contains("dtshdma")
        || metadata.split_whitespace().any(|word| word == "ma")
    {
        (11, "DTS-HD MA")
    } else if metadata.contains("dtshdhra")
        || metadata.contains("highresolution")
        || metadata.split_whitespace().any(|word| word == "hra")
    {
        (8, "DTS-HD HRA")
    } else if metadata.contains("dtshd") {
        (8, "DTS-HD")
    } else {
        (6, "DTS")
    }
}

// Prefer lossless and immersive formats before comparing channel counts.
fn audio_format(codec: &str, metadata: &str) -> Option<(u8, &'static str)> {
    let codec = normalized(codec);
    let atmos = metadata.contains("atmos") || codec.contains("atmos");
    let format = match codec.as_str() {
        "truehd" | "truehdatmos" | "dolbytruehd" | "mlp" => {
            if atmos {
                (13, "TrueHD Atmos")
            } else {
                (11, "TrueHD")
            }
        }
        "dts" | "dca" => dts_format(metadata),
        "dtshd" | "dtshdma" | "dtshdhra" | "dtsx" => dts_format(&format!("{codec}{metadata}")),
        "eac3" | "ddp" | "dd+" | "eac3atmos" => {
            if atmos {
                (9, "DDP Atmos")
            } else {
                (7, "DDP")
            }
        }
        other => basic_audio_format(other)?,
    };
    Some(format)
}

fn basic_audio_format(codec: &str) -> Option<(u8, &'static str)> {
    match codec {
        "flac" => Some((10, "FLAC")),
        "alac" => Some((10, "ALAC")),
        c if c.starts_with("pcm") || c.starts_with("lpcm") => Some((10, "PCM")),
        "ac3" | "dd" => Some((5, "DD")),
        "aac" => Some((4, "AAC")),
        "opus" => Some((4, "Opus")),
        "vorbis" => Some((3, "Vorbis")),
        "mp3" => Some((2, "MP3")),
        _ => None,
    }
}

fn channel_layout(stream: &Value) -> (i64, &'static str) {
    // When only the channel count is present, prefer the first layout for it.
    const LAYOUTS: &[(i64, &str)] = &[
        (1, "1.0"),
        (2, "2.0"),
        (3, "3.0"),
        (3, "2.1"),
        (4, "4.0"),
        (4, "3.1"),
        (5, "5.0"),
        (5, "4.1"),
        (6, "5.1"),
        (7, "6.1"),
        (8, "7.1"),
        (10, "9.1"),
        (10, "7.1.2"),
    ];
    let layout = stream["ChannelLayout"]
        .as_str()
        .and_then(|s| s.split('(').next())
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let label = match layout.as_str() {
        "mono" => "1.0",
        "stereo" => "2.0",
        "quad" => "4.0",
        other => other,
    };
    LAYOUTS
        .iter()
        .find(|(_, name)| *name == label)
        .or_else(|| {
            let count = stream["Channels"].as_i64()?;
            LAYOUTS.iter().find(|(n, _)| *n == count)
        })
        .copied()
        .unwrap_or((0, ""))
}

fn audio_track(stream: &Value, fallback: Option<&str>) -> Option<(u8, i64, String)> {
    let metadata = ["Profile", "Title", "DisplayTitle"]
        .into_iter()
        .filter_map(|key| stream[key].as_str())
        .map(normalized)
        .collect::<Vec<_>>()
        .join(" ");
    let codec = stream["Codec"].as_str().or(fallback)?;
    let (rank, codec) = audio_format(codec, &metadata)?;
    let (channels, layout) = channel_layout(stream);
    let label = if layout.is_empty() {
        codec.to_owned()
    } else {
        format!("{codec} {layout}")
    };
    Some((rank, channels, label))
}

/// Format binary multiples of bytes with up to two fractional digits.
pub fn format_byte_size(bytes: u64) -> String {
    let bytes = u128::from(bytes);
    let mut scale = 1;
    let mut unit = "B";
    for next in ["KB", "MB", "GB", "TB", "PB", "EB"] {
        if bytes < scale * 1024 {
            break;
        }
        scale *= 1024;
        unit = next;
    }
    let hundredths = (bytes * 100 + scale / 2) / scale;
    let rounded = format!("{}.{:02}", hundredths / 100, hundredths % 100);
    let number = rounded.trim_end_matches('0').trim_end_matches('.');
    format!("{number} {unit}")
}

fn with_size(mut badges: String, bytes: Option<u64>, prefix: &str) -> String {
    if let Some(size) = bytes.filter(|&size| size > 0) {
        if !badges.is_empty() {
            badges.push_str(" · ");
        }
        badges.push_str(&format!("{prefix}<code>{}</code>", format_byte_size(size)));
    }
    badges
}

/// Accept only an entire non-empty ASCII decimal identifier, never a URL fragment.
pub fn extract_tmdb_id(provider_ids: &Value) -> Option<String> {
    let (_, value) = provider_ids
        .as_object()?
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("Tmdb"))?;
    let id = value.as_str()?;
    (!id.is_empty() && id.chars().all(|c| c.is_ascii_digit())).then(|| id.to_owned())
}

/// HTML ready for delivery and the visible UTF-16 budget used to render it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedTelegramMessage {
    pub text: String,
    pub caption_limit: usize,
}

impl RenderedTelegramMessage {
    fn new(html: &str, max_utf16: usize) -> Self {
        Self {
            text: truncate_html_to_utf16_limit(html, max_utf16),
            caption_limit: max_utf16,
        }
    }
}

/// A coalesced series update. The totals include episodes beyond the retained spans.
#[derive(Debug, Clone)]
pub struct SeriesBatchCardInput<'a> {
    pub series: &'a MediaItemRow,
    pub spans: &'a [EpisodeSpan],
    pub total_count: usize,
    pub representative_spec: Option<&'a MediaSpecSummary>,
    pub total_bytes: u64,
    pub library_name: Option<&'a str>,
}

/// Plain display fields for one movie or series in a bulk digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BulkDigestEntry {
    pub title: String,
    pub year: Option<i32>,
    pub is_series: bool,
    pub episode_summary: Option<String>,
    pub size_bytes: Option<u64>,
}

/// Resolved display names for events whose payload carries only identifiers.
#[derive(Debug, Clone, Default)]
pub struct GenericEventContext<'a> {
    pub server_name: &'a str,
    pub library_name: Option<&'a str>,
    pub item_title: Option<&'a str>,
    pub user_name: Option<&'a str>,
    pub device_name: Option<&'a str>,
    pub client_name: Option<&'a str>,
}

fn looks_like_unix_path_token(word: &str) -> bool {
    let token = word.trim_matches([
        '\'', '"', '`', '(', ')', '[', ']', '{', '}', '<', '>', ',', ';', ':', '“', '”', '‘', '’',
        '（', '）', '【', '】', '《', '》', '，', '；', '：',
    ]);
    token.starts_with("~/")
        || token
            .strip_prefix('/')
            .is_some_and(|rest| rest.contains('/'))
}

fn has_windows_drive_path(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.windows(3).enumerate().any(|(i, window)| {
        window[0].is_ascii_alphabetic()
            && window[1] == b':'
            && window[2] == b'/'
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric())
    })
}

fn is_path_prefix_boundary(prev: Option<char>) -> bool {
    prev.is_none_or(|ch| {
        ch.is_whitespace()
            || matches!(
                ch,
                '\'' | '"'
                    | '`'
                    | '('
                    | '['
                    | '{'
                    | '<'
                    | ','
                    | ';'
                    | ':'
                    | '“'
                    | '‘'
                    | '（'
                    | '【'
                    | '《'
            )
    })
}

fn has_spaced_unix_path(text: &str) -> bool {
    let mut prev = None;
    for (idx, ch) in text.char_indices() {
        if ch == '/' && is_path_prefix_boundary(prev) {
            let rest = &text[idx + 1..];
            let starts_segment = rest.chars().next().is_some_and(|next| {
                !next.is_whitespace() && !matches!(next, '/' | '\'' | '"' | ')' | ']' | '}')
            });
            if starts_segment && rest.contains('/') {
                return true;
            }
        }
        prev = Some(ch);
    }
    false
}

// Omit the whole field if a title or task error contains a private path.
fn display_text(raw: &str) -> Option<&str> {
    let text = raw.trim();
    if text.is_empty()
        || text.contains('\\')
        || is_remote_url_path(text)
        || has_windows_drive_path(text)
        || has_spaced_unix_path(text)
        || text.split_whitespace().any(looks_like_unix_path_token)
    {
        return None;
    }
    Some(text)
}

fn title_with_year(name: &str, year: Option<i32>) -> String {
    let title = escape_html(display_text(name).unwrap_or("未命名"));
    match year {
        Some(year) => format!("{title} ({year})"),
        None => title,
    }
}

fn header(icon: &str, title: &str, row: &MediaItemRow) -> String {
    let title = title_with_year(title, row.production_year);
    let mut line = format!("{icon} <b>{title}</b>");
    if let Some(rating) = row.community_rating.filter(|r| r.is_finite() && *r > 0.0) {
        line.push_str(&format!(" · ⭐️ {rating:.1}"));
    }
    line
}

fn library_label(name: &str) -> Option<String> {
    Some(format!("📂 {}", escape_html(display_text(name)?)))
}

fn footer(
    library_name: Option<&str>,
    release_group: Option<&str>,
    provider_ids: &Value,
    kind: &str,
) -> String {
    let mut parts = Vec::new();
    if let Some(label) = library_name.and_then(library_label) {
        parts.push(label);
    }
    if let Some(group) = release_group.and_then(display_text) {
        parts.push(format!("组名 <code>{}</code>", escape_html(group)));
    }
    if let Some(id) = extract_tmdb_id(provider_ids) {
        parts.push(format!(
            r#"<a href="https://www.themoviedb.org/{kind}/{id}">TMDB #{id}</a>"#
        ));
    }
    parts.join(" · ")
}

fn card_lines(lines: [String; 3]) -> String {
    lines
        .into_iter()
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

fn media_card(
    title: String,
    detail: String,
    badges: String,
    overview: Option<&str>,
    footer: String,
    max_utf16: usize,
) -> RenderedTelegramMessage {
    let mut html = card_lines([title, detail, badges]);
    // Each optional line costs one newline in addition to its visible text.
    let fixed =
        utf16_visible_len(&html) + utf16_visible_len(&footer) + usize::from(!footer.is_empty());
    let room = max_utf16.saturating_sub(fixed + 1);
    if room > 0
        && let Some(text) = overview.and_then(display_text)
    {
        let synopsis = truncate_html_to_utf16_limit(&escape_html(text), room);
        html.push_str("\n<blockquote expandable>");
        html.push_str(&synopsis);
        html.push_str("</blockquote>");
    }
    if !footer.is_empty() {
        html.push('\n');
        html.push_str(&footer);
    }
    RenderedTelegramMessage::new(&html, max_utf16)
}

fn movie_detail(movie: &MediaItemRow) -> String {
    let genres = array(&movie.genres)
        .iter()
        .filter_map(Value::as_str)
        .filter_map(display_text)
        .take(3)
        .map(escape_html)
        .collect::<Vec<_>>()
        .join("、");
    let mut detail = String::from("电影");
    if !genres.is_empty() {
        detail.push_str(" · ");
        detail.push_str(&genres);
    }
    if let Some(ticks) = movie.run_time_ticks.filter(|&ticks| ticks > 0) {
        let minutes = (ticks / 600_000_000).max(1);
        detail.push_str(&format!(" · {minutes} 分钟"));
    }
    detail
}

/// Render a movie with its probed badges and a validated TMDB movie link.
pub fn render_movie_card(
    movie: &MediaItemRow,
    library_name: Option<&str>,
    max_utf16: usize,
) -> RenderedTelegramMessage {
    let spec = MediaSpecSummary::from_item(movie);
    media_card(
        header("🎬", &movie.name, movie),
        movie_detail(movie),
        spec.format_badges_html(),
        movie.overview.as_deref(),
        footer(
            library_name,
            spec.release_group.as_deref(),
            &movie.provider_ids,
            "movie",
        ),
        max_utf16,
    )
}

fn episode_detail(episode: &MediaItemRow, series_title: &str) -> String {
    let mut detail = String::from("更新");
    if let Some(start) = episode.index_number {
        let season = episode
            .parent_index_number
            .map(|n| format!("S{n:02}"))
            .unwrap_or_default();
        let episodes = episode_numbers(start, episode.index_number_end.unwrap_or(start));
        detail.push_str(&format!(" <b>{season}{episodes}</b>"));
    }
    if let Some(name) = display_text(&episode.name)
        && name != series_title
    {
        detail.push_str(&format!(" · 《{}》", escape_html(name)));
    }
    detail
}

/// Render a single file, preferring the parent series for the heading and TV link.
pub fn render_single_episode_card(
    episode: &MediaItemRow,
    series: Option<&MediaItemRow>,
    library_name: Option<&str>,
    max_utf16: usize,
) -> RenderedTelegramMessage {
    let spec = MediaSpecSummary::from_item(episode);
    let show = series.unwrap_or(episode);
    let title = series
        .and_then(|row| display_text(&row.name))
        .or_else(|| episode.series_name.as_deref().and_then(display_text))
        .unwrap_or(&episode.name);
    let overview = episode
        .overview
        .as_deref()
        .and_then(display_text)
        .or(show.overview.as_deref());
    media_card(
        header("📺", title, show),
        episode_detail(episode, title),
        spec.format_badges_html(),
        overview,
        footer(
            library_name,
            spec.release_group.as_deref(),
            &show.provider_ids,
            "tv",
        ),
        max_utf16,
    )
}

fn batch_detail(spans: &[EpisodeSpan], total_count: usize) -> String {
    let mut detail = format!("本次入库 <b>共 {total_count} 集</b>");
    let mut summary = format_episode_spans(spans, DEFAULT_MAX_EPISODE_SEGMENTS);
    if summary.is_empty() {
        return detail;
    }
    let covered = spans.iter().fold(0_usize, |sum, span| {
        let delta = span.start.abs_diff(span.end.max(span.start));
        sum.saturating_add(usize::try_from(delta).unwrap_or(usize::MAX))
            .saturating_add(1)
    });
    if total_count > covered && !summary.ends_with(" 等") {
        summary.push_str(" 等");
    }
    detail.push_str(&format!("：<b>{summary}</b>"));
    detail
}

/// Render compressed episode ranges and the total batch size, never the sample file size.
pub fn render_series_batch_card(
    input: &SeriesBatchCardInput<'_>,
    max_utf16: usize,
) -> RenderedTelegramMessage {
    let series = input.series;
    let capsules = input
        .representative_spec
        .map(MediaSpecSummary::format_spec_capsules_html)
        .unwrap_or_default();
    let group = input
        .representative_spec
        .and_then(|spec| spec.release_group.as_deref());
    media_card(
        header("📺", &series.name, series),
        batch_detail(input.spans, input.total_count),
        with_size(capsules, Some(input.total_bytes), "共 "),
        series.overview.as_deref(),
        footer(input.library_name, group, &series.provider_ids, "tv"),
        max_utf16,
    )
}

fn digest_entry(entry: &BulkDigestEntry) -> String {
    let icon = if entry.is_series { "📺" } else { "🎬" };
    let title = title_with_year(&entry.title, entry.year);
    let mut line = format!("{icon} {title}");
    if let Some(summary) = entry.episode_summary.as_deref().and_then(display_text) {
        line.push_str(" · ");
        line.push_str(&escape_html(summary));
    }
    with_size(line, entry.size_bytes, "")
}

/// Show a bounded preview, counting both unlisted and overflow units in the remainder.
pub fn render_bulk_digest(
    library_name: Option<&str>,
    entries: &[BulkDigestEntry],
    total_units: usize,
    total_bytes: u64,
    max_utf16: usize,
) -> RenderedTelegramMessage {
    let shown = entries.len().min(DEFAULT_BULK_DIGEST_PREVIEW_LIMIT);
    let title = format!("📦 <b>本次入库共 {total_units} 部</b>");
    let mut lines = vec![with_size(title, Some(total_bytes), "")];
    lines.extend(entries.iter().take(shown).map(digest_entry));
    if total_units > shown {
        lines.push(format!("另有 {} 部", total_units - shown));
    }
    if let Some(label) = library_name.and_then(library_label) {
        lines.push(label);
    }
    RenderedTelegramMessage::new(&lines.join("\n"), max_utf16)
}

fn playback_action(kind: PlaybackWebhookKind) -> &'static str {
    match kind {
        PlaybackWebhookKind::Start => "▶️ 开始播放",
        PlaybackWebhookKind::Pause => "⏸ 暂停播放",
        PlaybackWebhookKind::Unpause => "▶️ 继续播放",
        PlaybackWebhookKind::Stop => "⏹ 停止播放",
    }
}

fn user_action(kind: UserWebhookKind) -> &'static str {
    match kind {
        UserWebhookKind::Authenticated => "👤 登录成功",
        UserWebhookKind::AuthenticationFailed => "⚠️ 登录失败",
        UserWebhookKind::Created => "👤 已创建用户",
        UserWebhookKind::Deleted => "👤 已删除用户",
        UserWebhookKind::PasswordChanged => "🔑 密码已修改",
        UserWebhookKind::PolicyUpdated => "👤 用户权限已更新",
    }
}

fn item_action(kind: ItemUserDataWebhookKind, favorite: Option<bool>) -> &'static str {
    match kind {
        ItemUserDataWebhookKind::MarkPlayed => "✅ 标记为已看",
        ItemUserDataWebhookKind::MarkUnplayed => "◯ 标记为未看",
        ItemUserDataWebhookKind::Rate if favorite == Some(false) => "☆ 取消收藏",
        ItemUserDataWebhookKind::Rate => "⭐️ 添加收藏",
    }
}

fn task_action(kind: TaskWebhookKind) -> &'static str {
    match kind {
        TaskWebhookKind::Completed => "✅ 计划任务已完成",
        TaskWebhookKind::Failed => "⚠️ 计划任务失败",
        TaskWebhookKind::Cancelled => "⏹ 计划任务已取消",
    }
}

fn display_fields<const N: usize>(fields: [Option<&str>; N]) -> String {
    fields
        .into_iter()
        .flatten()
        .filter_map(display_text)
        .map(escape_html)
        .collect::<Vec<_>>()
        .join(" · ")
}

fn event_body(event: &WebhookEvent, ctx: &GenericEventContext<'_>) -> (&'static str, String) {
    match event {
        WebhookEvent::LibraryNew { item_ids, .. } => (
            "📥 新增媒体",
            ctx.item_title
                .and_then(display_text)
                .map(escape_html)
                .unwrap_or_else(|| format!("共 {} 项", item_ids.len())),
        ),
        WebhookEvent::LibraryDeleted { items, .. } => {
            let mut lines: Vec<_> = items
                .iter()
                .take(DEFAULT_BULK_DIGEST_PREVIEW_LIMIT)
                .map(|item| title_with_year(&item.name, item.production_year))
                .collect();
            if items.len() > lines.len() {
                lines.push(format!("另有 {} 项", items.len() - lines.len()));
            }
            ("🗑 已删除媒体", lines.join("\n"))
        }
        WebhookEvent::Playback { kind, .. } => (
            playback_action(*kind),
            display_fields([
                ctx.user_name,
                ctx.item_title,
                ctx.device_name,
                ctx.client_name,
            ]),
        ),
        WebhookEvent::ItemUserData {
            kind, is_favorite, ..
        } => (
            item_action(*kind, *is_favorite),
            display_fields([ctx.user_name, ctx.item_title]),
        ),
        WebhookEvent::User {
            kind,
            user_name,
            device_name,
            client_name,
            ..
        } => (
            user_action(*kind),
            display_fields([
                display_text(user_name).or(ctx.user_name),
                device_name.as_deref().or(ctx.device_name),
                client_name.as_deref().or(ctx.client_name),
            ]),
        ),
        WebhookEvent::ScheduledTask {
            kind,
            task_name,
            error_message,
            ..
        } => (
            task_action(*kind),
            display_fields([Some(task_name), error_message.as_deref()]),
        ),
        WebhookEvent::AdminNotification {
            name, description, ..
        } => (
            "📢 管理员通知",
            display_fields([Some(name), Some(description)]),
        ),
        WebhookEvent::SystemStartup => ("🚀 服务器已启动", String::new()),
    }
}

/// Render a text-only event from display names, without serializing raw webhook data.
pub fn render_generic_event(
    event: &WebhookEvent,
    ctx: &GenericEventContext<'_>,
) -> RenderedTelegramMessage {
    let (action, detail) = event_body(event, ctx);
    let origin = display_fields([Some(ctx.server_name), ctx.library_name]);
    let html = card_lines([format!("<b>{action}</b>"), detail, origin]);
    RenderedTelegramMessage::new(&html, TELEGRAM_TEXT_UTF16_LIMIT)
}

/// Render the notification settings test without disclosing endpoint details.
pub fn render_test_message(server_name: &str) -> String {
    let name = escape_html(display_text(server_name).unwrap_or("Linlang"));
    let html = format!("✅ <b>Telegram 测试通知</b>\n{name} 已成功连接 Telegram。");
    truncate_html_to_utf16_limit(&html, TELEGRAM_TEXT_UTF16_LIMIT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use emby_core::webhook::DeletedItemSummary;
    use emby_dto::enums::{ExtendedVideoSubTypes, ExtendedVideoTypes, MediaStreamType};
    use emby_dto::media_source::{MediaSourceInfo, MediaStream};
    use serde_json::json;

    fn item() -> MediaItemRow {
        MediaItemRow {
            id: 1,
            content_revision: 0,
            content_id: 2,
            entity_id: 3,
            presentation_id: 4,
            guid: None,
            etag: None,
            name: "Scarecrow".into(),
            original_title: None,
            sort_name: None,
            r#type: "Movie".into(),
            parent_id: None,
            series_entity_id: None,
            series_id: None,
            season_id: None,
            series_name: None,
            season_name: None,
            index_number: None,
            index_number_end: None,
            parent_index_number: None,
            production_year: Some(1973),
            community_rating: Some(7.0),
            official_rating: None,
            date_created: Utc::now(),
            date_modified: None,
            premiere_date: None,
            end_date: None,
            run_time_ticks: Some(112 * 600_000_000),
            is_folder: false,
            path: Some("/nas/private/Scarecrow.UHD.BluRay.REMUX.DTS-FD.mkv".into()),
            library_id: 5,
            overview: Some("a < b & c > d".into()),
            tagline: None,
            video_codec: Some("avc".into()),
            audio_codec: Some("aac".into()),
            width: Some(1920),
            height: Some(800),
            average_frame_rate: None,
            container: None,
            size: None,
            media_sources: json!([{"Size": 1073741824, "MediaStreams": [
                {"Type": "Video", "Codec": "hevc", "Width": 3840, "Height": 1600,
                 "VideoRangeType": "DOVIWithHDR10"},
                {"Type": "Audio", "Codec": "aac", "Channels": 2, "IsDefault": true},
                {"Type": "Audio", "Codec": "dts", "ChannelLayout": "stereo"}
            ]}]),
            media_streams: json!([]),
            provider_ids: json!({"tMdB": "31587"}),
            image_tags: json!({}),
            backdrop_image_tags: json!([]),
            people: json!([]),
            genres: json!(["剧情", "喜剧", "冒险", "第四类"]),
            studios: json!([]),
            tags: json!([]),
            chapters: json!([]),
            external_urls: json!([]),
            remote_trailers: json!([]),
            locked_fields: json!([]),
            extra_data: json!({}),
            is_locked: false,
            tmdb_collection_id: None,
            tmdb_collection_name: None,
            strm_target: Some("https://cdn.invalid/video?signature=private".into()),
            intro_start_ticks: None,
            intro_end_ticks: None,
            credits_start_ticks: None,
        }
    }

    #[test]
    fn extract_release_group_only_uses_filename_stem_and_filters_codec_tokens() {
        for (stem, group) in [
            ("Scarecrow (1973) - 2160p.UHD.BluRay.REMUX.DTS-FD", "FD"),
            ("Show.2021.S06E06.1080p.WEB-DL.H.264-PFWEB", "PFWEB"),
            ("Movie.2024.2160p.Remux-LGNB@ADWeb", "LGNB@ADWeb"),
            (r"C:\Private-NAS\Movie-A.B_2", "A.B_2"),
        ] {
            assert_eq!(extract_release_group(stem).as_deref(), Some(group));
        }
        for stem in [
            "Movie.2024.2160p.WEB-DL",
            "Movie.2024.1080p.H-265",
            "Movie.2024.10-bit",
            "Movie.2024.WEB-DL.1080p.H264",
            "Movie.2024.1080p.DTS-HD.MA.5.1",
            "Spider-Man.2002.1080p.BluRay.x264",
            "X-Men.2000.2160p.Remux",
            "Spider-Man.S01E01",
            "Movie-A..B",
            "-FD",
            "Movie-1080p",
            "Movie-1234",
            "Movie -FD",
            "Movie- FD",
            "Movie-X",
            "Movie-@FD",
            "Movie-FD.",
            "Movie-FD!",
            "Movie-abcdefghijklmnopqrstuvwxyz1234567",
            "/private-FD/Movie",
            r"Z:\private-FD\Movie",
            "https://cdn.invalid/video-secret",
        ] {
            assert_eq!(extract_release_group(stem), None, "{stem}");
        }
    }

    #[test]
    fn compress_episode_spans_handles_multi_episode_files_cross_season_and_segment_cap() {
        let spans = compress_episode_spans(&[
            (1, 3, None),
            (1, 1, Some(2)),
            (1, 5, None),
            (2, 1, None),
            (2, 2, None),
        ]);
        assert_eq!(
            format_episode_spans(&spans, 6),
            "S01E01–E03、E05 · S02E01–E02"
        );
        let entries: Vec<_> = (1..=13).step_by(2).map(|n| (1, n, None)).collect();
        let many = compress_episode_spans(&entries);
        assert_eq!(
            format_episode_spans(&many, 6),
            "S01E01、E03、E05、E07、E09 等"
        );
        assert_eq!(format_episode_spans(&many, 1), "S01E01 等");
        assert!(format_episode_spans(&many, 0).is_empty());
        assert_eq!(batch_detail(&many, 512).matches(" 等").count(), 1);
        assert!(!batch_detail(&spans, 6).contains(" 等"));
        let overlap =
            compress_episode_spans(&[(2, 5, Some(1)), (2, 4, Some(i32::MAX)), (2, i32::MAX, None)]);
        assert_eq!(format_episode_spans(&overlap, 6), "S02E04–E2147483647");
    }

    #[test]
    fn movie_card_escapes_html_formats_specs_and_links_tmdb() {
        let mut movie = item();
        movie.name = "<script>&\"".into();
        let card = render_movie_card(&movie, Some("电影 & 纪录片"), TELEGRAM_CAPTION_UTF16_LIMIT);
        assert_eq!(card.caption_limit, 1024);
        assert_eq!(
            card.text,
            concat!(
                "🎬 <b>&lt;script&gt;&amp;&quot; (1973)</b> · ⭐️ 7.0\n",
                "电影 · 剧情、喜剧、冒险 · 112 分钟\n",
                "<code>4K</code> <code>Remux</code> <code>DV · HDR10</code> ",
                "<code>H.265</code> <code>DTS 2.0</code> · <code>1 GB</code>\n",
                "<blockquote expandable>a &lt; b &amp; c &gt; d</blockquote>\n",
                "📂 电影 &amp; 纪录片 · 组名 <code>FD</code> · ",
                "<a href=\"https://www.themoviedb.org/movie/31587\">TMDB #31587</a>"
            )
        );
        for invalid in ["../evil", "", " 31587", "１２", "1\" onclick=\""] {
            movie.provider_ids = json!({"Tmdb": invalid});
            let text = render_movie_card(&movie, None, 1024).text;
            assert!(!text.contains("TMDB") && !text.contains("href"));
            assert!(!text.contains("private") && !text.contains("/nas"));
        }
    }

    #[test]
    fn movie_card_preserves_slashes_in_display_fields() {
        let mut movie = item();
        movie.genres = json!(["Action / Adventure"]);
        movie.overview = Some("评分 9.0 / 10".into());
        for title in ["星际穿越 / Interstellar", "Fate/stay night", "/"] {
            movie.name = title.into();
            let text =
                render_movie_card(&movie, Some("电影 / 4K"), TELEGRAM_CAPTION_UTF16_LIMIT).text;
            assert!(text.contains(&format!("<b>{title} (1973)</b>")));
            assert!(text.contains("电影 · Action / Adventure"));
            assert!(text.contains("<blockquote expandable>评分 9.0 / 10</blockquote>"));
            assert!(text.contains("📂 电影 / 4K"));
        }
    }

    #[test]
    fn movie_card_hides_paths_and_urls_in_display_fields() {
        let mut movie = item();
        movie.name.clear();
        movie.overview = None;
        movie.genres = json!([]);
        let hidden = render_movie_card(&movie, None, TELEGRAM_CAPTION_UTF16_LIMIT);
        for input in [
            "/nas/movies/foo.mkv",
            "Failed to open '/nas/secret/a.mkv'",
            "'/volume1/media/foo.mp4'",
            "/etc/passwd",
            "~/movies/secret.mkv",
            r"C:\Media\movie.mkv",
            "C:/Media/Film.mkv",
            "/Media Library/Movies/Film.mkv",
            "Failed to open /Media Library/Movies/Film.mkv",
            "https://cdn.example/secret",
            "读取失败 【“/nas/电影/秘密.mkv”】，",
            "Failed to open (`~/movies/secret.mkv`);",
        ] {
            movie.name = input.into();
            movie.overview = Some(input.into());
            movie.genres = json!([input]);
            let card = render_movie_card(&movie, Some(input), TELEGRAM_CAPTION_UTF16_LIMIT);
            assert_eq!(card, hidden, "{input}");
        }
    }

    #[test]
    fn specs_prefer_probes_and_ignore_remote_or_parent_tags() -> serde_json::Result<()> {
        let mut movie = item();
        movie.path = Some(r"C:\BluRay-PRIVATE\Movie.WEB-DL.mkv".into());
        movie.size = Some(0);
        movie.media_sources = serde_json::to_value([MediaSourceInfo {
            size: Some(2048),
            media_streams: vec![MediaStream {
                stream_type: Some(MediaStreamType::Video),
                extended_video_type: Some(ExtendedVideoTypes::DolbyVision),
                extended_video_sub_type: Some(ExtendedVideoSubTypes::Hdr10Plus0),
                ..Default::default()
            }],
            ..Default::default()
        }])?;
        movie.media_streams = json!([
            {"Type": "Audio", "Codec": "dts", "Profile": "DTS-HD MA", "ChannelLayout": "5.1(side)"},
            {"Type": "Audio", "Codec": "truehd", "Title": "Dolby Atmos", "Channels": 8}
        ]);
        let spec = MediaSpecSummary::from_item(&movie);
        assert_eq!(spec.release_source.as_deref(), Some("WEB-DL"));
        assert_eq!(spec.release_group, None);
        assert_eq!(spec.resolution.as_deref(), Some("1080p"));
        assert_eq!(spec.video_codec.as_deref(), Some("H.264"));
        assert_eq!(spec.dynamic_range.as_deref(), Some("DV · HDR10+"));
        assert_eq!(spec.audio.as_deref(), Some("TrueHD Atmos 7.1"));
        assert_eq!(spec.size_bytes, Some(2048));
        movie.path = Some("https://cdn.invalid/Remux-PRIVATE.mkv".into());
        movie.media_sources = json!([]);
        movie.media_streams = json!([
            {"Type": "Video", "VideoRange": "SDR", "Codec": "av1"},
            {"Type": "Audio", "Codec": "dts", "Profile": "DTS-HD MA", "ChannelLayout": "5.1(side)"}
        ]);
        let spec = MediaSpecSummary::from_item(&movie);
        assert_eq!(spec.release_source, None);
        assert_eq!(spec.release_group, None);
        assert_eq!(spec.size_bytes, None);
        assert_eq!(spec.dynamic_range, None);
        assert_eq!(spec.video_codec.as_deref(), Some("AV1"));
        assert_eq!(spec.audio.as_deref(), Some("DTS-HD MA 5.1"));
        Ok(())
    }

    #[test]
    fn range_labels_distinguish_dolby_vision_compatibility_and_transfer_functions() {
        for (stream, expected) in [
            (
                json!({"VideoRangeType": "DoviProfile5", "VideoRange": "HDR"}),
                "DV",
            ),
            (
                json!({"VideoRange": "DV", "ColorTransfer": "smpte2084"}),
                "DV · HDR10",
            ),
            (json!({"VideoRangeType": "DOVIWithHLG"}), "DV · HLG"),
            (json!({"ExtendedVideoType": "Hdr10Plus"}), "HDR10+"),
            (json!({"ExtendedVideoSubType": "Hdr10"}), "HDR10"),
            (json!({"ColorTransfer": "arib-std-b67"}), "HLG"),
            (json!({"VideoRange": "HDR"}), "HDR"),
        ] {
            assert_eq!(dynamic_range(&stream).as_deref(), Some(expected));
        }
    }

    #[test]
    fn partial_probes_keep_channel_counts_and_positive_sizes() {
        let mut row = item();
        row.path = Some("/nas/Remux-SECRET/Title.WEBRip.mkv".into());
        row.media_sources = json!([{"Size": 1}]);
        row.media_streams = json!([
            {"Type": "Video", "Width": 1280, "Height": 536},
            {"Type": "Audio", "Channels": 2}
        ]);
        row.size = Some(75_634_000_000);
        let spec = MediaSpecSummary::from_item(&row);
        assert_eq!(spec.resolution.as_deref(), Some("720p"));
        assert_eq!(spec.audio.as_deref(), Some("AAC 2.0"));
        assert_eq!(spec.release_source.as_deref(), Some("WEBRip"));
        assert_eq!(spec.release_group, None);
        assert!(spec.format_badges_html().ends_with("<code>70.44 GB</code>"));
        row.media_streams = json!([
            {"Type": "Audio", "Codec": "eac3", "Channels": 6},
            {"Type": "Audio", "Codec": "eac3", "Channels": 2}
        ]);
        let spec = MediaSpecSummary::from_item(&row);
        assert_eq!(spec.audio.as_deref(), Some("DDP 5.1"));
        assert_eq!(format_byte_size(0), "0 B");
        assert_eq!(format_byte_size(1536), "1.5 KB");
        assert_eq!(format_byte_size(u64::MAX), "16 EB");
    }

    fn assert_balanced(html: &str) {
        let mut stack = Vec::new();
        for (token, width) in html_tokens(html) {
            if width != 0 {
                continue;
            }
            let tag = token.trim_matches(['<', '>']);
            if let Some(name) = tag.strip_prefix('/') {
                assert_eq!(stack.pop(), Some(name), "{html}");
            } else if let Some(name) = tag.split_whitespace().next() {
                stack.push(name);
            }
        }
        assert!(stack.is_empty(), "{html}");
    }

    #[test]
    fn utf16_truncation_preserves_surrogate_pairs_and_closes_html_tags() {
        let mut movie = item();
        movie.overview = Some("中文🎬⭐️🔥 & <简介>".repeat(500));
        let text = render_movie_card(&movie, Some("电影"), 1024).text;
        assert!(utf16_visible_len(&text) <= 1024);
        assert_balanced(&text);
        assert!(text.contains("<blockquote expandable>中文🎬⭐️🔥"));
        assert!(text.contains("…</blockquote>\n📂 电影"));
        assert!(text.ends_with("TMDB #31587</a>"));
        let nested = concat!(
            r#"<blockquote expandable><b><a href="x"><i><code>"#,
            "中🎬🔥</code></i></a></b></blockquote>"
        );
        assert_eq!(
            truncate_html_to_utf16_limit(nested, 4),
            concat!(
                r#"<blockquote expandable><b><a href="x"><i><code>"#,
                "中🎬…</code></i></a></b></blockquote>"
            )
        );
        assert_eq!(truncate_html_to_utf16_limit(nested, 5), nested);
        assert_eq!(truncate_html_to_utf16_limit(nested, 0), "");
        assert_eq!(truncate_html_to_utf16_limit("<b>🎬🔥</b>", 2), "…");
        assert_eq!(truncate_html_to_utf16_limit("a<i><b>🔥</b></i>", 2), "a…");
        assert_eq!(
            truncate_html_to_utf16_limit("<b>A</b><i>&#x1F525;</i>", 2),
            "<b>A</b>…"
        );
        assert_eq!(utf16_visible_len("🎬⭐️🔥"), 6);
        assert_eq!(
            utf16_visible_len("&amp;&lt;&gt;&quot;&apos;&#65;&#x1f525;"),
            8
        );
        assert_eq!(
            truncate_html_to_utf16_limit("<b>&amp;&#x1F525;&#127916;xy</b>", 5),
            "<b>&amp;&#x1F525;…</b>"
        );
    }

    #[test]
    fn short_budgets_still_close_every_tag_and_hide_paths_in_display_fields() {
        let mut movie = item();
        movie.name = "/nas/private/film.mkv".into();
        movie.overview.clone_from(&movie.strm_target);
        let text = render_movie_card(&movie, Some(r"C:\private"), 1024).text;
        assert!(!text.contains("private"));
        for limit in 0..=utf16_visible_len(&text) {
            let truncated = truncate_html_to_utf16_limit(&text, limit);
            assert!(utf16_visible_len(&truncated) <= limit);
            assert_balanced(&truncated);
        }
        let mut slash_title = item();
        slash_title.name = "Fate/stay night".into();
        slash_title.genres = json!(["Sci-Fi/Fantasy"]);
        slash_title.overview = Some("故事发生在 2024/05/01，男/女主相遇".into());
        slash_title.community_rating = Some(0.0);
        let slash_card = render_movie_card(&slash_title, Some("电影"), 1024).text;
        assert!(slash_card.contains("Fate/stay night"));
        assert!(slash_card.contains("Sci-Fi/Fantasy"));
        assert!(slash_card.contains("2024/05/01"));
        assert!(!slash_card.contains("⭐️"));
    }

    #[test]
    fn series_batch_card_renders_overflow_count() {
        let series = item();
        let spec = MediaSpecSummary::from_item(&series);
        let spans = compress_episode_spans(&[(1, 1, Some(500))]);
        let input = SeriesBatchCardInput {
            series: &series,
            spans: &spans,
            total_count: 512,
            representative_spec: Some(&spec),
            total_bytes: 2 * 1024 * 1024 * 1024,
            library_name: Some("剧集"),
        };
        let text = render_series_batch_card(&input, 1024).text;
        assert!(text.contains("本次入库 <b>共 512 集</b>：<b>S01E01–E500 等</b>"));
        assert!(text.contains("共 <code>2 GB</code>"));
        assert!(!text.contains("<code>1 GB</code>"));
        assert!(text.contains("https://www.themoviedb.org/tv/31587"));
    }

    #[test]
    fn single_episode_bulk_digest_generic_events_and_test_message_render_safely() {
        let series = item();
        let mut episode = item();
        episode.name = "开端 <&>".into();
        episode.parent_index_number = Some(6);
        episode.index_number = Some(6);
        episode.index_number_end = Some(7);
        episode.overview = None;
        episode.provider_ids = json!({"Tmdb": "99"});
        let text = render_single_episode_card(&episode, Some(&series), None, 1024).text;
        assert!(text.contains("📺 <b>Scarecrow (1973)</b>"));
        assert!(text.contains("更新 <b>S06E06–E07</b> · 《开端 &lt;&amp;&gt;》"));
        assert!(text.contains("<blockquote expandable>a &lt; b"));
        assert!(text.contains("/tv/31587"));
        let entries: Vec<_> = (1..=10)
            .map(|n| BulkDigestEntry {
                title: format!("作品<{n}>"),
                year: Some(2024),
                is_series: n == 1,
                episode_summary: (n == 1).then(|| "S01E01".into()),
                size_bytes: None,
            })
            .collect();
        let digest = render_bulk_digest(Some("库&"), &entries, 12, 1024, 4096).text;
        assert!(digest.contains("📺") && digest.contains("S01E01"));
        assert!(digest.contains("作品&lt;8&gt;") && !digest.contains("作品&lt;9&gt;"));
        assert!(digest.contains("另有 4 部") && digest.contains("1 KB"));
        assert!(digest.contains("库&amp;"));
        let ctx = GenericEventContext {
            server_name: "Server<&>",
            user_name: Some("甲&乙"),
            item_title: Some("<片名>"),
            device_name: Some("TV&"),
            ..Default::default()
        };
        for (event, expected) in event_cases() {
            let message = render_generic_event(&event, &ctx);
            assert_eq!(message.caption_limit, TELEGRAM_TEXT_UTF16_LIMIT);
            assert!(message.text.contains(expected), "{}", message.text);
            assert!(message.text.contains("Server&lt;&amp;&gt;"));
            assert!(!message.text.contains("private"));
        }
        assert!(render_test_message("Server<&>").contains("Server&lt;&amp;&gt;"));
    }

    fn event_cases() -> Vec<(WebhookEvent, &'static str)> {
        let deleted = DeletedItemSummary {
            id: 1,
            name: "已删<&>".into(),
            item_type: "Movie".into(),
            path: Some("/nas/private/movie.mkv".into()),
            series_id: None,
            season_id: None,
            series_name: None,
            parent_index_number: None,
            index_number: None,
            production_year: None,
            run_time_ticks: None,
            provider_ids: json!({}),
        };
        vec![
            (
                WebhookEvent::LibraryNew {
                    library_id: 1,
                    item_ids: vec![1],
                },
                "&lt;片名&gt;",
            ),
            (
                WebhookEvent::LibraryDeleted {
                    library_id: 1,
                    items: vec![deleted],
                },
                "已删&lt;&amp;&gt;",
            ),
            (
                WebhookEvent::Playback {
                    kind: PlaybackWebhookKind::Start,
                    user_id: None,
                    item_id: 1,
                    library_id: None,
                    session_id: "private".into(),
                    device_id: "private".into(),
                    position_ticks: None,
                    played_to_completion: false,
                    play_session_id: None,
                    media_source_id: None,
                },
                "TV&amp;",
            ),
            (
                WebhookEvent::ItemUserData {
                    kind: ItemUserDataWebhookKind::Rate,
                    user_id: Default::default(),
                    item_id: 1,
                    library_id: None,
                    device_id: "private".into(),
                    is_favorite: Some(true),
                },
                "甲&amp;乙",
            ),
            (
                WebhookEvent::User {
                    kind: UserWebhookKind::AuthenticationFailed,
                    user_id: None,
                    user_name: "<用户>".into(),
                    device_name: None,
                    client_name: None,
                    device_id: None,
                    remote_end_point: Some("private".into()),
                },
                "&lt;用户&gt;",
            ),
            (
                WebhookEvent::ScheduledTask {
                    kind: TaskWebhookKind::Failed,
                    task_id: "private".into(),
                    task_name: "<扫描>".into(),
                    task_key: "private".into(),
                    error_message: Some("无法打开 /nas/private/film.mkv".into()),
                },
                "&lt;扫描&gt;",
            ),
            (
                WebhookEvent::AdminNotification {
                    name: "通知".into(),
                    description: "a < b & c".into(),
                    image_url: None,
                    url: Some("https://private.invalid".into()),
                    level: "Info".into(),
                },
                "a &lt; b &amp; c",
            ),
            (WebhookEvent::SystemStartup, "启动"),
        ]
    }
}
