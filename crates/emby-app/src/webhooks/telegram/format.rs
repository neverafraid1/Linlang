//! Pure Telegram HTML rendering. Only display metadata and filename-derived release
//! labels cross the boundary into a card. No playback or delivery URLs are used.

use emby_core::webhook::{
    ArchiveWashNotification, ItemUserDataWebhookKind, PlaybackWebhookKind, TaskWebhookKind,
    UserWebhookKind, WebhookEvent,
};
use emby_db::models::MediaItemRow;
use serde_json::Value;

use crate::webhooks::payload::{archive_display_text, display_text, is_remote_url_path};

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
    truncate_html(html, max_utf16, usize::MAX)
}

fn truncate_html(html: &str, max_utf16: usize, max_bytes: usize) -> String {
    if max_utf16 == 0 {
        return String::new();
    }
    if html.len() <= max_bytes && utf16_visible_len(html) <= max_utf16 {
        return html.to_owned();
    }
    if max_bytes < '…'.len_utf8() {
        return String::new();
    }

    let mut open = Vec::new();
    let mut closing_bytes = 0;
    let mut remaining = max_utf16 - 1;
    let mut end = 0;
    let mut last_text_end = 0;
    for (token, units) in html_tokens(html) {
        if units > remaining {
            break;
        }
        if units > 0 && end + token.len() + closing_bytes + '…'.len_utf8() > max_bytes {
            break;
        }
        if units > 0 {
            remaining -= units;
            last_text_end = end + token.len();
        } else if token.starts_with("</") {
            if let Some((name, _)) = open.pop() {
                closing_bytes -= str::len(name) + 3;
            }
        } else if !token.ends_with("/>")
            && let Some(name) = token.trim_matches(['<', '>']).split_whitespace().next()
        {
            open.push((name, end));
            closing_bytes += name.len() + 3;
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
    pub fn size_bytes_of(row: &MediaItemRow) -> Option<u64> {
        row.size
            .and_then(|size| u64::try_from(size).ok())
            .filter(|&size| size > 0)
            .or_else(|| {
                array(&row.media_sources)
                    .iter()
                    .find_map(|source| source["Size"].as_u64().filter(|&size| size > 0))
            })
    }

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
        Self {
            resolution,
            release_source: stem.and_then(release_source),
            dynamic_range: video.find_map(dynamic_range),
            video_codec,
            audio,
            size_bytes: Self::size_bytes_of(row),
            release_group: stem.and_then(extract_release_group),
        }
    }

    fn video_labels(&self) -> impl Iterator<Item = &str> {
        [
            self.resolution.as_deref(),
            self.release_source.as_deref(),
            self.dynamic_range.as_deref(),
            self.video_codec.as_deref(),
        ]
        .into_iter()
        .flatten()
        .filter_map(display_text)
    }

    /// Render only technical labels, excluding the per-file size and release group.
    pub fn format_spec_capsules_html(&self) -> String {
        self.video_labels()
            .chain(self.audio.as_deref().and_then(display_text))
            .map(code_html)
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// Render technical labels and the file size when available.
    pub fn format_badges_html(&self) -> String {
        with_size(self.format_spec_capsules_html(), self.size_bytes)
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
        format!("DV/{range}")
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

fn code_html(value: &str) -> String {
    format!("<code>{}</code>", escape_html(value))
}

fn with_size(mut badges: String, bytes: Option<u64>) -> String {
    if let Some(size) = bytes.filter(|&size| size > 0) {
        if !badges.is_empty() {
            badges.push_str(" · ");
        }
        badges.push_str(&format!("<code>{}</code>", format_byte_size(size)));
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

/// Accept IMDb title IDs only, including any leading zeroes in the numeric part.
pub fn extract_imdb_id(provider_ids: &Value) -> Option<String> {
    let (_, value) = provider_ids
        .as_object()?
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("Imdb"))?;
    let id = value.as_str()?;
    let digits = id.strip_prefix("tt")?;
    ((5..=12).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| id.to_owned())
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct InlineButton {
    pub text: String,
    pub url: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelegramEffect {
    Party,
    Fire,
    ThumbsUp,
}

impl TelegramEffect {
    pub fn as_effect_id(self) -> &'static str {
        match self {
            Self::Party => "5046509860389126442",
            Self::Fire => "5104841245755180586",
            Self::ThumbsUp => "5107584321108051014",
        }
    }
}

/// HTML and the accompanying Telegram options, which do not consume caption space.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedTelegramMessage {
    pub text: String,
    pub caption_limit: usize,
    pub buttons: Vec<InlineButton>,
    pub effect: Option<TelegramEffect>,
}

impl RenderedTelegramMessage {
    fn new(html: &str, max_utf16: usize) -> Self {
        Self::with_limits(html, max_utf16, usize::MAX)
    }

    fn with_limits(html: &str, max_utf16: usize, max_bytes: usize) -> Self {
        Self {
            text: truncate_html(html, max_utf16, max_bytes),
            caption_limit: max_utf16,
            buttons: Vec::new(),
            effect: None,
        }
    }
}

#[derive(Clone, Copy)]
enum MediaKind {
    Movie,
    Series,
}

impl MediaKind {
    fn icon(self) -> &'static str {
        match self {
            Self::Movie => "🎬",
            Self::Series => "📺",
        }
    }

    fn buttons(self, provider_ids: &Value) -> Vec<InlineButton> {
        let mut buttons = Vec::new();
        if let Some(id) = extract_tmdb_id(provider_ids) {
            let kind = match self {
                Self::Movie => "movie",
                Self::Series => "tv",
            };
            buttons.push(InlineButton {
                text: format!("{} TMDB", self.icon()),
                url: format!("https://www.themoviedb.org/{kind}/{id}"),
            });
        }
        if let Some(id) = extract_imdb_id(provider_ids) {
            buttons.push(InlineButton {
                text: "⭐️ IMDb".into(),
                url: format!("https://www.imdb.com/title/{id}/"),
            });
        }
        buttons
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

fn title_with_year(name: &str, year: Option<i32>) -> String {
    let title = escape_html(display_text(name).unwrap_or("未命名"));
    match year {
        Some(year) => format!("{title} ({year})"),
        None => title,
    }
}

fn card_title(kind: MediaKind, name: &str, year: Option<i32>) -> String {
    let title = escape_html(display_text(name).unwrap_or("未命名"));
    title_line(kind.icon(), &title, year)
}

fn title_line(icon: &str, title: &str, year: Option<i32>) -> String {
    let mut line = format!("{icon} <b>{title}</b>");
    if let Some(year) = year {
        line.push_str(&format!(" <i>({year})</i>"));
    }
    line
}

fn subtitle(row: &MediaItemRow, run_time_ticks: Option<i64>) -> String {
    let minutes = run_time_ticks
        .filter(|&ticks| ticks > 0)
        .map(|ticks| (ticks / 600_000_000).max(1));
    media_subtitle(
        row.community_rating,
        array(&row.genres)
            .iter()
            .filter_map(Value::as_str)
            .filter_map(display_text),
        minutes,
    )
}

fn media_subtitle<'a>(
    rating: Option<f32>,
    genres: impl Iterator<Item = &'a str>,
    minutes: Option<i64>,
) -> String {
    let mut parts = Vec::new();
    if let Some(rating) = rating.filter(|r| r.is_finite() && *r > 0.0) {
        parts.push(format!("⭐️ <b>{rating:.1}</b> / 10"));
    }
    let genres = genres
        .take(3)
        .map(escape_html)
        .collect::<Vec<_>>()
        .join(" · ");
    if !genres.is_empty() {
        parts.push(genres);
    }
    if let Some(minutes) = minutes.filter(|&m| m > 0) {
        parts.push(format!("{minutes} 分钟"));
    }
    parts.join("  ·  ")
}

fn library_label(name: &str) -> Option<String> {
    Some(format!("📂 {}", escape_html(display_text(name)?)))
}

fn spec_rows(
    detail: Option<String>,
    spec: &MediaSpecSummary,
    size_label: &str,
    size_bytes: Option<u64>,
    library_name: Option<&str>,
) -> Vec<String> {
    let mut rows: Vec<_> = detail.into_iter().collect();
    let video = spec
        .video_labels()
        .map(code_html)
        .collect::<Vec<_>>()
        .join(" · ");
    if !video.is_empty() {
        rows.push(format!("🎞 <b>画质</b>　{video}"));
    }
    if let Some(audio) = spec.audio.as_deref().and_then(display_text) {
        rows.push(format!("🔊 <b>音轨</b>　{}", code_html(audio)));
    }
    if let Some(size) = size_bytes.filter(|&b| b > 0) {
        rows.push(format!(
            "💾 <b>{size_label}</b>　<code>{}</code>",
            format_byte_size(size)
        ));
    }
    if let Some(group) = spec.release_group.as_deref().and_then(display_text) {
        rows.push(format!("👥 <b>组名</b>　{}", code_html(group)));
    }
    if let Some(library) = library_name.and_then(display_text) {
        rows.push(format!("📂 <b>片库</b>　{}", escape_html(library)));
    }
    rows
}

fn append_blockquote(html: &mut String, rows: &[String]) {
    if !rows.is_empty() {
        html.push_str("\n\n<blockquote>");
        html.push_str(&rows.join("\n"));
        html.push_str("</blockquote>");
    }
}

fn append_synopsis(html: &mut String, overview: Option<&str>, max_utf16: usize, max_bytes: usize) {
    let Some(text) = overview.and_then(display_text) else {
        return;
    };
    let prefix = "\n\n<blockquote expandable>📖 ";
    let suffix = "</blockquote>";
    let units = max_utf16.saturating_sub(utf16_visible_len(html) + utf16_visible_len(prefix));
    let bytes = max_bytes.saturating_sub(html.len() + prefix.len() + suffix.len());
    if units == 0 || bytes == 0 {
        return;
    }
    let synopsis = truncate_html(&escape_html(text), units, bytes);
    if !synopsis.is_empty() {
        html.push_str(prefix);
        html.push_str(&synopsis);
        html.push_str(suffix);
    }
}

fn card_lines(lines: [String; 3]) -> String {
    lines
        .into_iter()
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

fn media_effect(rating: Option<f32>) -> TelegramEffect {
    if rating.is_some_and(|r| r.is_finite() && r >= 8.0) {
        TelegramEffect::Fire
    } else {
        TelegramEffect::Party
    }
}

/// Pre-extracted Telegram card template with specs, external buttons and effect
/// resolved once so photo captions (`1024`) and text fallbacks (`4096`) share them.
pub struct PreparedTelegramCard<'a> {
    body: CardTemplate<'a>,
    pub buttons: Vec<InlineButton>,
    pub effect: TelegramEffect,
}

enum CardTemplate<'a> {
    Media {
        base_html: String,
        overview: Option<&'a str>,
    },
    Wash {
        summary: &'a ArchiveWashNotification,
        escaped_title: String,
        subtitle: String,
        comparison: String,
    },
}

impl PreparedTelegramCard<'_> {
    pub fn render_html(&self, limit: usize) -> String {
        match &self.body {
            CardTemplate::Media {
                base_html,
                overview,
            } => {
                let mut html = base_html.clone();
                append_synopsis(&mut html, *overview, limit, usize::MAX);
                truncate_html(&html, limit, usize::MAX)
            }
            CardTemplate::Wash {
                summary,
                escaped_title,
                subtitle,
                comparison,
            } => {
                let heading = " · 洗版升级";
                let fixed =
                    title_line("♻️", "", summary.year).len() + heading.len() + comparison.len();
                let room = limit.saturating_sub(fixed);
                let title = truncate_html(escaped_title, room, room);
                let mut html = title_line("♻️", &title, summary.year);
                html.push_str(heading);
                let room = limit.saturating_sub(html.len() + 1 + comparison.len());
                let sub = truncate_html(subtitle, room, room);
                if !sub.is_empty() {
                    html.push('\n');
                    html.push_str(&sub);
                }
                html.push_str(comparison);
                append_synopsis(
                    &mut html,
                    summary.overview.as_deref().and_then(archive_display_text),
                    limit,
                    limit,
                );
                truncate_html(&html, limit, limit)
            }
        }
    }

    pub fn render_photo_and_text_html(&self) -> (String, String) {
        let text_html = self.render_html(TELEGRAM_TEXT_UTF16_LIMIT);
        let fits_caption = match &self.body {
            CardTemplate::Media { .. } => {
                utf16_visible_len(&text_html) <= TELEGRAM_CAPTION_UTF16_LIMIT
            }
            CardTemplate::Wash { .. } => {
                text_html.len() <= TELEGRAM_CAPTION_UTF16_LIMIT
                    && utf16_visible_len(&text_html) <= TELEGRAM_CAPTION_UTF16_LIMIT
            }
        };
        let caption_html = if fits_caption {
            text_html.clone()
        } else {
            self.render_html(TELEGRAM_CAPTION_UTF16_LIMIT)
        };
        (caption_html, text_html)
    }

    pub fn into_rendered(self, limit: usize) -> RenderedTelegramMessage {
        let text = self.render_html(limit);
        RenderedTelegramMessage {
            text,
            caption_limit: limit,
            buttons: self.buttons,
            effect: Some(self.effect),
        }
    }
}

fn prepare_media_card<'a>(
    kind: MediaKind,
    item: &MediaItemRow,
    title: &str,
    run_time_ticks: Option<i64>,
    rows: &[String],
    overview: Option<&'a str>,
) -> PreparedTelegramCard<'a> {
    let mut base_html = card_title(kind, title, item.production_year);
    let subtitle = subtitle(item, run_time_ticks);
    if !subtitle.is_empty() {
        base_html.push('\n');
        base_html.push_str(&subtitle);
    }
    append_blockquote(&mut base_html, rows);
    PreparedTelegramCard {
        body: CardTemplate::Media {
            base_html,
            overview,
        },
        buttons: kind.buttons(&item.provider_ids),
        effect: media_effect(item.community_rating),
    }
}

pub fn prepare_movie_card<'a>(
    movie: &'a MediaItemRow,
    library_name: Option<&str>,
) -> PreparedTelegramCard<'a> {
    let spec = MediaSpecSummary::from_item(movie);
    let rows = spec_rows(None, &spec, "体积", spec.size_bytes, library_name);
    prepare_media_card(
        MediaKind::Movie,
        movie,
        &movie.name,
        movie.run_time_ticks,
        &rows,
        movie.overview.as_deref(),
    )
}

/// Render a movie with its probed specifications and validated provider links.
pub fn render_movie_card(
    movie: &MediaItemRow,
    library_name: Option<&str>,
    max_utf16: usize,
) -> RenderedTelegramMessage {
    prepare_movie_card(movie, library_name).into_rendered(max_utf16)
}

fn episode_detail(episode: &MediaItemRow, series_title: &str) -> String {
    let mut detail = String::from("✨ <b>单集更新</b>");
    if let Some(start) = episode.index_number {
        let season = episode
            .parent_index_number
            .map(|n| format!("S{n:02}"))
            .unwrap_or_default();
        let episodes = episode_numbers(start, episode.index_number_end.unwrap_or(start));
        detail.push_str(&format!("　<b>{season}{episodes}</b>"));
    }
    if let Some(name) = display_text(&episode.name)
        && name != series_title
    {
        let separator = if episode.index_number.is_some() {
            " · "
        } else {
            "　"
        };
        detail.push_str(&format!("{separator}《{}》", escape_html(name)));
    }
    detail
}

pub fn prepare_single_episode_card_with_spec<'a>(
    episode: &'a MediaItemRow,
    series: Option<&'a MediaItemRow>,
    spec: &MediaSpecSummary,
    library_name: Option<&str>,
) -> PreparedTelegramCard<'a> {
    let show = series.unwrap_or(episode);
    let title = series
        .and_then(|row| display_text(&row.name))
        .or_else(|| episode.series_name.as_deref().and_then(display_text))
        .unwrap_or(episode.name.trim());
    let overview = episode
        .overview
        .as_deref()
        .and_then(display_text)
        .or(show.overview.as_deref());
    let runtime = episode
        .run_time_ticks
        .filter(|&t| t > 0)
        .or_else(|| show.run_time_ticks.filter(|&t| t > 0));
    let rows = spec_rows(
        Some(episode_detail(episode, title)),
        spec,
        "体积",
        spec.size_bytes,
        library_name,
    );
    prepare_media_card(MediaKind::Series, show, title, runtime, &rows, overview)
}

pub fn prepare_single_episode_card<'a>(
    episode: &'a MediaItemRow,
    series: Option<&'a MediaItemRow>,
    library_name: Option<&str>,
) -> PreparedTelegramCard<'a> {
    let spec = MediaSpecSummary::from_item(episode);
    prepare_single_episode_card_with_spec(episode, series, &spec, library_name)
}

/// Render a single file, preferring the parent series for the heading and TV link.
pub fn render_single_episode_card(
    episode: &MediaItemRow,
    series: Option<&MediaItemRow>,
    library_name: Option<&str>,
    max_utf16: usize,
) -> RenderedTelegramMessage {
    prepare_single_episode_card(episode, series, library_name).into_rendered(max_utf16)
}

fn batch_detail(spans: &[EpisodeSpan], total_count: usize) -> String {
    let mut detail = format!("✨ <b>共 {total_count} 集</b>");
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
    detail.push_str(&format!(" · <code>{summary}</code>"));
    detail
}

fn wash_rows(
    summary: &ArchiveWashNotification,
    batch: Option<(&[EpisodeSpan], usize)>,
) -> Vec<String> {
    let mut rows = Vec::new();
    if let Some((spans, total)) = batch {
        rows.push(batch_detail(spans, total));
    } else if let Some(label) = summary
        .season_episode
        .as_deref()
        .and_then(archive_display_text)
    {
        rows.push(format!("📺 <b>剧集</b>　{}", code_html(label)));
    }
    let quality = |label: &str| code_html(archive_display_text(label).unwrap_or("未知"));
    rows.push(format!(
        "⬆️ <b>升级</b>　{} → {}",
        quality(&summary.old_quality_label),
        quality(&summary.new_quality_label)
    ));
    let old = summary.old_score;
    let new = summary.new_score;
    let delta = new - old;
    if delta.is_finite() {
        rows.push(format!(
            "📈 <b>评分</b>　<code>{old:.1}</code> → <code>{new:.1}</code>（<b>{delta:+.1}</b>）"
        ));
    }
    if let Some(audio) = summary
        .audio_label
        .as_deref()
        .and_then(archive_display_text)
    {
        rows.push(format!("🔊 <b>音轨</b>　{}", code_html(audio)));
    }
    let size = |bytes: Option<u64>| bytes.filter(|&n| n > 0).map(format_byte_size);
    let old = size(summary.old_size_bytes);
    let new = size(summary.new_size_bytes);
    if old.is_some() || new.is_some() {
        rows.push(format!(
            "💾 <b>体积</b>　{} → {}",
            code_html(old.as_deref().unwrap_or("未知")),
            code_html(new.as_deref().unwrap_or("未知"))
        ));
    }
    if let Some(group) = summary
        .release_group
        .as_deref()
        .and_then(archive_display_text)
    {
        rows.push(format!("👥 <b>组名</b>　{}", code_html(group)));
    }
    if let Some(library) = archive_display_text(&summary.library_name) {
        let mut line = format!("📂 <b>片库</b>　{}", escape_html(library));
        if let Some(bucket) = summary
            .edition_bucket
            .as_deref()
            .and_then(archive_display_text)
        {
            line.push_str(&format!("（{} 桶）", escape_html(bucket)));
        }
        rows.push(line);
    }
    rows
}

pub fn prepare_wash_card<'a>(
    summary: &'a ArchiveWashNotification,
    batch: Option<(&[EpisodeSpan], usize)>,
) -> PreparedTelegramCard<'a> {
    let title = archive_display_text(&summary.title)
        .or_else(|| {
            summary
                .original_title
                .as_deref()
                .and_then(archive_display_text)
        })
        .unwrap_or("未命名");
    let mut comparison = String::new();
    append_blockquote(&mut comparison, &wash_rows(summary, batch));
    let subtitle = media_subtitle(
        summary.rating,
        summary
            .genres
            .iter()
            .filter_map(|genre| archive_display_text(genre)),
        summary.runtime_minutes,
    );
    let kind = if batch.is_some() || matches!(&*summary.media_type, "Episode" | "Series") {
        MediaKind::Series
    } else {
        MediaKind::Movie
    };
    let ids = serde_json::json!({"Tmdb": summary.tmdb_id, "Imdb": summary.imdb_id});
    PreparedTelegramCard {
        body: CardTemplate::Wash {
            summary,
            escaped_title: escape_html(title),
            subtitle,
            comparison,
        },
        buttons: kind.buttons(&ids),
        effect: media_effect(summary.rating),
    }
}

/// Keep the comparison from the committed plan even if the item is washed
/// again before its queued notification is delivered.
pub fn render_wash_card(
    summary: &ArchiveWashNotification,
    batch: Option<(&[EpisodeSpan], usize)>,
    limit: usize,
) -> RenderedTelegramMessage {
    prepare_wash_card(summary, batch).into_rendered(limit)
}

pub fn prepare_series_batch_card<'a>(
    input: &'a SeriesBatchCardInput<'a>,
) -> PreparedTelegramCard<'a> {
    let series = input.series;
    let empty = MediaSpecSummary::default();
    let rows = spec_rows(
        Some(batch_detail(input.spans, input.total_count)),
        input.representative_spec.unwrap_or(&empty),
        "总计",
        Some(input.total_bytes),
        input.library_name,
    );
    prepare_media_card(
        MediaKind::Series,
        series,
        &series.name,
        series.run_time_ticks,
        &rows,
        series.overview.as_deref(),
    )
}

/// Render compressed episode ranges and the total batch size, never the sample file size.
pub fn render_series_batch_card(
    input: &SeriesBatchCardInput<'_>,
    max_utf16: usize,
) -> RenderedTelegramMessage {
    prepare_series_batch_card(input).into_rendered(max_utf16)
}

fn digest_entry(entry: &BulkDigestEntry) -> String {
    let kind = if entry.is_series {
        MediaKind::Series
    } else {
        MediaKind::Movie
    };
    let mut line = card_title(kind, &entry.title, entry.year);
    if let Some(summary) = entry.episode_summary.as_deref().and_then(display_text) {
        line.push_str(" · ");
        line.push_str(&code_html(summary));
    }
    with_size(line, entry.size_bytes)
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
    let mut html = format!("📦 <b>批量入库汇总</b>  ·  共 <b>{total_units}</b> 部");
    let mut rows: Vec<_> = entries.iter().take(shown).map(digest_entry).collect();
    if total_units > shown {
        rows.push(format!("<i>另有 {} 部已折叠</i>", total_units - shown));
    }
    append_blockquote(&mut html, &rows);
    let mut footer = Vec::new();
    if total_bytes > 0 {
        let size = format_byte_size(total_bytes);
        footer.push(format!("💾 <b>总计</b> <code>{size}</code>"));
    }
    if let Some(label) = library_name.and_then(library_label) {
        footer.push(label);
    }
    if !footer.is_empty() {
        html.push_str("\n\n");
        html.push_str(&footer.join("  ·  "));
    }
    RenderedTelegramMessage::new(&html, max_utf16)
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

fn confirmation_detail(task: &str, count: usize, reasons: &[(String, usize)]) -> String {
    let mut detail = format!("有 <b>{count}</b> 个待整理文件需要人工确认");
    let mut rows = Vec::new();
    // Leave room for all previewed counts and the review-queue instructions.
    let label = |text: &str| truncate_html(&escape_html(text), 256, 256);
    if let Some(name) = archive_display_text(task) {
        rows.push(format!("📋 <b>任务</b>　{}", label(name)));
    }
    let labels = reasons
        .iter()
        .filter(|(_, n)| *n > 0)
        .filter_map(|(reason, n)| Some(format!("{} × {n}", label(archive_display_text(reason)?))))
        .take(DEFAULT_BULK_DIGEST_PREVIEW_LIMIT)
        .collect::<Vec<_>>();
    if !labels.is_empty() {
        rows.push(format!("🔎 <b>原因</b>　{}", labels.join(" / ")));
    }
    append_blockquote(&mut detail, &rows);
    detail.push_str("\n\n请前往 Linlang 管理端「归档与洗版 → 待确认」处理");
    detail
}

fn event_body(event: &WebhookEvent, ctx: &GenericEventContext<'_>) -> (&'static str, String) {
    match event {
        WebhookEvent::ArchiveWashed { summary, .. } => (
            "♻️ 洗版升级",
            display_fields([archive_display_text(&summary.title)]),
        ),
        WebhookEvent::ArchiveNeedsConfirmation {
            task_name,
            pending_count,
            reason_counts,
            ..
        } => (
            "⚠️ 归档待确认",
            confirmation_detail(task_name, *pending_count, reason_counts),
        ),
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
    let (origin, max_bytes) = match event {
        WebhookEvent::ArchiveNeedsConfirmation { .. } | WebhookEvent::ArchiveWashed { .. } => (
            display_fields([
                archive_display_text(ctx.server_name),
                ctx.library_name.and_then(archive_display_text),
            ]),
            TELEGRAM_TEXT_UTF16_LIMIT,
        ),
        _ => (
            display_fields([Some(ctx.server_name), ctx.library_name]),
            usize::MAX,
        ),
    };
    let html = card_lines([format!("<b>{action}</b>"), detail, origin]);
    RenderedTelegramMessage::with_limits(&html, TELEGRAM_TEXT_UTF16_LIMIT, max_bytes)
}

/// Render the notification settings test without disclosing endpoint details.
pub fn render_test_card(server_name: &str) -> RenderedTelegramMessage {
    let name = escape_html(display_text(server_name).unwrap_or("Linlang"));
    let html = format!(
        "✨ <b>Linlang 通知已就绪</b>\n\n\
         <blockquote>📡 <b>渠道</b>　Telegram Bot 原生直连\n\
         🖼 <b>特性</b>　横版剧照卡片 · 防刷屏聚合 · 原地静默更新\n\
         🖥 <b>服务</b>　<code>{name}</code></blockquote>"
    );
    RenderedTelegramMessage {
        effect: Some(TelegramEffect::Party),
        ..RenderedTelegramMessage::new(&html, TELEGRAM_TEXT_UTF16_LIMIT)
    }
}

pub fn render_test_message(server_name: &str) -> String {
    render_test_card(server_name).text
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
            provider_ids: json!({"tMdB": "31587", "IMDb": "tt0070643"}),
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
    fn imdb_ids_require_a_lowercase_title_prefix_and_five_to_twelve_ascii_digits() {
        for key in ["Imdb", "imdb", "IMDb"] {
            for id in ["tt00001", "tt0070643", "tt123456789012"] {
                assert_eq!(extract_imdb_id(&json!({(key): id})).as_deref(), Some(id));
            }
        }
        for invalid in [
            "",
            "tt1234",
            "tt1234567890123",
            "tt12a45",
            "tt１２３４５",
            "TT12345",
            " tt12345",
            "tt12345\n",
            "tt12345/",
            "garbage",
        ] {
            assert_eq!(extract_imdb_id(&json!({"Imdb": invalid})), None);
        }
        assert_eq!(extract_imdb_id(&json!({"Imdb": 12345})), None);
        assert_eq!(extract_imdb_id(&json!({"other": "tt12345"})), None);
        assert_eq!(extract_imdb_id(&Value::Null), None);
    }

    fn expected_buttons(is_movie: bool) -> [InlineButton; 2] {
        let tmdb = if is_movie {
            InlineButton {
                text: "🎬 TMDB".into(),
                url: "https://www.themoviedb.org/movie/31587".into(),
            }
        } else {
            InlineButton {
                text: "📺 TMDB".into(),
                url: "https://www.themoviedb.org/tv/31587".into(),
            }
        };
        let imdb = InlineButton {
            text: "⭐️ IMDb".into(),
            url: "https://www.imdb.com/title/tt0070643/".into(),
        };
        [tmdb, imdb]
    }

    #[test]
    fn wash_card_compares_committed_versions_and_escapes_all_display_fields() {
        let mut summary = ArchiveWashNotification {
            title: "盗梦 <&>".into(),
            year: Some(2010),
            media_type: "Movie".into(),
            rating: Some(8.4),
            genres: vec!["动作".into(), "科幻 & 冒险".into()],
            runtime_minutes: Some(148),
            overview: Some("简介 <b> & \"test\"".into()),
            old_quality_label: "1080p WEB-DL".into(),
            new_quality_label: "4K Remux DV/HDR10".into(),
            old_score: 18.2,
            new_score: 46.8,
            audio_label: Some("DTS-HD MA 5.1".into()),
            old_size_bytes: Some(5_153_960_755),
            new_size_bytes: Some(75_634_307_891),
            release_group: Some("F&D".into()),
            library_name: "外语电影".into(),
            edition_bucket: Some("Best".into()),
            tmdb_id: Some("31587".into()),
            imdb_id: Some("tt0070643".into()),
            ..Default::default()
        };
        let card = render_wash_card(&summary, None, TELEGRAM_CAPTION_UTF16_LIMIT);
        assert_eq!(card.buttons, expected_buttons(true));
        assert_eq!(card.effect, Some(TelegramEffect::Fire));
        assert_eq!(
            card.text,
            concat!(
                "♻️ <b>盗梦 &lt;&amp;&gt;</b> <i>(2010)</i> · 洗版升级\n",
                "⭐️ <b>8.4</b> / 10  ·  动作 · 科幻 &amp; 冒险  ·  148 分钟\n\n",
                "<blockquote>⬆️ <b>升级</b>　<code>1080p WEB-DL</code> → <code>4K Remux DV/HDR10</code>\n",
                "📈 <b>评分</b>　<code>18.2</code> → <code>46.8</code>（<b>+28.6</b>）\n",
                "🔊 <b>音轨</b>　<code>DTS-HD MA 5.1</code>\n",
                "💾 <b>体积</b>　<code>4.8 GB</code> → <code>70.44 GB</code>\n",
                "👥 <b>组名</b>　<code>F&amp;D</code>\n",
                "📂 <b>片库</b>　外语电影（Best 桶）</blockquote>\n\n",
                "<blockquote expandable>📖 简介 &lt;b&gt; &amp; &quot;test&quot;</blockquote>"
            )
        );
        summary.media_type = "Episode".into();
        summary.season_episode = Some("S02E03".into());
        summary.rating = None;
        summary.overview = Some("字🔥&<".repeat(5000).into());
        summary.new_quality_label = "<4K> & HDR".into();
        summary.release_group = Some("/private/secret".into());
        for limit in [TELEGRAM_CAPTION_UTF16_LIMIT, TELEGRAM_TEXT_UTF16_LIMIT] {
            let episode = render_wash_card(&summary, None, limit);
            assert_eq!(episode.buttons, expected_buttons(false));
            assert_eq!(episode.effect, Some(TelegramEffect::Party));
            assert!(episode.text.contains("S02E03"));
            assert!(episode.text.contains("&lt;4K&gt; &amp; HDR"));
            assert!(episode.text.ends_with("…</blockquote>"));
            assert!(!episode.text.contains("本次入库"));
            assert!(!episode.text.contains("secret"));
            assert!(episode.text.len() <= limit && utf16_visible_len(&episode.text) <= limit);
            assert_balanced(&episode.text);
        }
        summary.tmdb_id = Some("22?secret".into());
        summary.imdb_id = Some("https://private".into());
        assert!(render_wash_card(&summary, None, 1024).buttons.is_empty());
    }

    #[test]
    fn oversized_wash_metadata_leaves_room_for_the_comparison() {
        let mut summary = ArchiveWashNotification {
            original_title: Some("&".repeat(250).into()),
            year: Some(2026),
            genres: vec!["<🔥>".repeat(500)],
            overview: Some("&".repeat(2000).into()),
            old_quality_label: "1080p".into(),
            new_quality_label: "4K Remux DV/HDR10".into(),
            old_score: 18.2,
            new_score: 46.8,
            release_group: Some("F&D".into()),
            ..Default::default()
        };
        for title in ["&".repeat(250), String::new(), "Short & sweet".into()] {
            summary.title = title.into();
            let card = render_wash_card(&summary, None, TELEGRAM_CAPTION_UTF16_LIMIT);
            assert!(card.text.contains("&amp;"));
            assert!(card.text.contains("洗版升级"));
            assert!(card.text.contains("<blockquote>⬆️ <b>升级</b>"));
            assert!(
                card.text
                    .contains("<code>1080p</code> → <code>4K Remux DV/HDR10</code>")
            );
            assert!(card.text.contains("<b>+28.6</b>"));
            assert!(
                card.text
                    .contains("<b>组名</b>　<code>F&amp;D</code></blockquote>")
            );
            assert!(card.text.len() <= TELEGRAM_CAPTION_UTF16_LIMIT);
            assert!(utf16_visible_len(&card.text) <= TELEGRAM_CAPTION_UTF16_LIMIT);
            assert_balanced(&card.text);
        }
    }

    #[test]
    fn archive_telegram_redacts_embedded_paths_and_keeps_technical_labels() {
        let summary = ArchiveWashNotification {
            title: "source_path=/mnt/private/movie.mkv".into(),
            original_title: Some("Safe".into()),
            old_quality_label: "DV/HDR10".into(),
            new_quality_label: "4K Remux DV/HDR10".into(),
            overview: Some("8.4 / 10".into()),
            release_group: Some(r"path=C:\private\movie.mkv".into()),
            ..Default::default()
        };
        let card = render_wash_card(&summary, None, TELEGRAM_CAPTION_UTF16_LIMIT);
        assert!(!card.text.contains("private"));
        assert!(card.text.contains("<b>Safe</b>"));
        assert!(
            card.text
                .contains("<code>DV/HDR10</code> → <code>4K Remux DV/HDR10</code>")
        );
        assert!(card.text.contains("8.4 / 10"));
        let review = WebhookEvent::ArchiveNeedsConfirmation {
            library_id: 7,
            task_id: uuid::Uuid::nil(),
            task_name: r"path=C:\private\movie.mkv".into(),
            pending_count: 1,
            reason_counts: vec![("source_path=/mnt/private/movie.mkv".into(), 1)],
        };
        let digest = render_generic_event(
            &review,
            &GenericEventContext {
                server_name: "server=/mnt/private",
                ..Default::default()
            },
        );
        assert!(!digest.text.contains("private"));
    }

    #[test]
    fn confirmation_digest_bounds_the_final_escaped_server_name() {
        let event = WebhookEvent::ArchiveNeedsConfirmation {
            library_id: 7,
            task_id: uuid::Uuid::nil(),
            task_name: "TV".into(),
            pending_count: 1,
            reason_counts: vec![("平局".into(), 1)],
        };
        let ctx = GenericEventContext {
            server_name: &"服务🔥&".repeat(2000),
            ..Default::default()
        };
        let msg = render_generic_event(&event, &ctx);
        assert!(msg.text.contains("归档与洗版 → 待确认"));
        assert!(msg.text.contains("服务🔥&amp;"));
        assert!(msg.text.ends_with('…'));
        assert!(msg.text.len() <= TELEGRAM_TEXT_UTF16_LIMIT);
        assert!(utf16_visible_len(&msg.text) <= TELEGRAM_TEXT_UTF16_LIMIT);
        assert_balanced(&msg.text);
    }

    #[test]
    fn archive_cards_drop_private_labels_and_preserve_html_at_small_budgets() {
        let summary = ArchiveWashNotification {
            title: "https://private.invalid/item".into(),
            original_title: Some("安全 & <标题>".into()),
            media_type: "Movie".into(),
            genres: vec!["/private/user".into(), "动作".into()],
            library_name: "电影 <&>".into(),
            edition_bucket: Some("Best & <1>".into()),
            overview: Some("token=private".into()),
            old_quality_label: "1080p".into(),
            new_quality_label: "4K DV/HDR10".into(),
            audio_label: Some("DTS <&>".into()),
            release_group: Some(r"C:\private\group".into()),
            old_score: f64::NAN,
            ..Default::default()
        };
        let card = render_wash_card(&summary, None, 1024);
        assert!(card.text.contains("安全 &amp; &lt;标题&gt;"));
        assert!(card.text.contains("4K DV/HDR10"));
        assert!(card.text.contains("DTS &lt;&amp;&gt;"));
        assert!(
            card.text
                .contains("电影 &lt;&amp;&gt;（Best &amp; &lt;1&gt; 桶）")
        );
        assert!(!card.text.contains("private"));
        assert!(!card.text.contains("NaN"));
        for limit in 0..card.text.len() {
            let text = truncate_html(&card.text, limit, limit);
            assert!(text.len() <= limit);
            assert_balanced(&text);
        }
    }

    #[test]
    fn confirmation_digest_escapes_labels_and_omits_credentials_and_paths() {
        let event = WebhookEvent::ArchiveNeedsConfirmation {
            library_id: 7,
            task_id: uuid::Uuid::nil(),
            task_name: "TV <&>".into(),
            pending_count: 5,
            reason_counts: vec![
                ("低<置信度> & 平局".into(), 2),
                ("https://host/private".into(), 1),
                ("/nas/private".into(), 1),
                ("password=private".into(), 1),
            ],
        };
        let msg = render_generic_event(&event, &GenericEventContext::default());
        assert!(msg.text.contains("有 <b>5</b> 个待整理文件需要人工确认"));
        assert!(msg.text.contains("TV &lt;&amp;&gt;"));
        assert!(msg.text.contains("低&lt;置信度&gt; &amp; 平局 × 2"));
        assert!(msg.text.contains("归档与洗版 → 待确认"));
        assert!(!msg.text.contains("private"));
        assert!(msg.buttons.is_empty() && msg.effect.is_none());
        assert_balanced(&msg.text);
    }

    #[test]
    fn movie_card_escapes_html_and_separates_specs_synopsis_and_buttons() {
        let mut movie = item();
        movie.name = "<script>&\"".into();
        let card = render_movie_card(&movie, Some("电影 & 纪录片"), TELEGRAM_CAPTION_UTF16_LIMIT);
        assert_eq!(card.caption_limit, 1024);
        assert_eq!(card.buttons, expected_buttons(true));
        assert_eq!(card.effect, Some(TelegramEffect::Party));
        assert_eq!(
            card.text,
            concat!(
                "🎬 <b>&lt;script&gt;&amp;&quot;</b> <i>(1973)</i>\n",
                "⭐️ <b>7.0</b> / 10  ·  剧情 · 喜剧 · 冒险  ·  112 分钟\n\n",
                "<blockquote>🎞 <b>画质</b>　<code>4K</code> · <code>Remux</code> · ",
                "<code>DV/HDR10</code> · <code>H.265</code>\n",
                "🔊 <b>音轨</b>　<code>DTS 2.0</code>\n",
                "💾 <b>体积</b>　<code>1 GB</code>\n",
                "👥 <b>组名</b>　<code>FD</code>\n",
                "📂 <b>片库</b>　电影 &amp; 纪录片</blockquote>\n\n",
                "<blockquote expandable>📖 a &lt; b &amp; c &gt; d</blockquote>"
            )
        );
    }

    #[test]
    fn invalid_provider_ids_omit_only_the_invalid_button() {
        let mut movie = item();
        for invalid in ["../evil", "", " 31587", "１２", "1\" onclick=\""] {
            movie.provider_ids = json!({"Tmdb": invalid, "Imdb": "tt12345?bad"});
            let card = render_movie_card(&movie, None, 1024);
            assert!(card.buttons.is_empty());
            assert!(!card.text.contains("TMDB") && !card.text.contains("href"));
            assert!(!card.text.contains("private") && !card.text.contains("/nas"));
        }
        let [tmdb, imdb] = expected_buttons(true);
        movie.provider_ids = json!({"Tmdb": 31587, "Imdb": "tt0070643"});
        assert_eq!(render_movie_card(&movie, None, 1024).buttons, [imdb]);
        movie.provider_ids = json!({"Tmdb": "31587", "Imdb": "TT0070643"});
        assert_eq!(render_movie_card(&movie, None, 1024).buttons, [tmdb]);
    }

    #[test]
    fn movie_card_omits_empty_sections_and_keeps_partial_storage_rows() {
        let movie = MediaItemRow {
            name: " ".into(),
            production_year: None,
            community_rating: None,
            genres: json!([]),
            run_time_ticks: Some(0),
            overview: None,
            path: None,
            media_sources: json!([]),
            video_codec: None,
            audio_codec: None,
            width: None,
            height: None,
            ..item()
        };
        let card = render_movie_card(&movie, Some("  "), 1024);
        assert_eq!(card.text, "🎬 <b>未命名</b>");
        let empty_spec = MediaSpecSummary::default();
        assert_eq!(
            spec_rows(None, &empty_spec, "体积", Some(1), None),
            vec!["💾 <b>体积</b>　<code>1 B</code>"]
        );
        let group_spec = MediaSpecSummary {
            release_group: Some("A&B".into()),
            ..MediaSpecSummary::default()
        };
        assert_eq!(
            spec_rows(None, &group_spec, "总计", Some(0), None),
            vec!["👥 <b>组名</b>　<code>A&amp;B</code>"]
        );
        assert_eq!(
            spec_rows(None, &group_spec, "体积", Some(1024), None),
            vec![
                "💾 <b>体积</b>　<code>1 KB</code>",
                "👥 <b>组名</b>　<code>A&amp;B</code>",
            ]
        );
    }

    #[test]
    fn only_finite_ratings_of_at_least_eight_trigger_fire() {
        use TelegramEffect::{Fire, Party};

        let mut movie = item();
        for (rating, effect) in [
            (Some(8.0), Fire),
            (Some(9.5), Fire),
            (Some(7.99), Party),
            (None, Party),
            (Some(f32::NAN), Party),
            (Some(f32::INFINITY), Party),
            (Some(f32::NEG_INFINITY), Party),
        ] {
            movie.community_rating = rating;
            let card = render_movie_card(&movie, None, 1024);
            assert_eq!(card.effect, Some(effect));
            assert_eq!(card.text.contains("⭐️"), rating.is_some_and(f32::is_finite));
        }
        assert_eq!(Fire.as_effect_id(), "5104841245755180586");
        assert_eq!(Party.as_effect_id(), "5046509860389126442");
        assert_eq!(
            TelegramEffect::ThumbsUp.as_effect_id(),
            "5107584321108051014"
        );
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
            assert!(text.contains(&format!("<b>{title}</b> <i>(1973)</i>")));
            assert!(text.contains("  ·  Action / Adventure  ·  "));
            assert!(text.contains("<blockquote expandable>📖 评分 9.0 / 10</blockquote>"));
            assert!(text.contains("📂 <b>片库</b>　电影 / 4K"));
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
        assert_eq!(spec.dynamic_range.as_deref(), Some("DV/HDR10+"));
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
                "DV/HDR10",
            ),
            (json!({"VideoRangeType": "DOVIWithHLG"}), "DV/HLG"),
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
        assert!(text.contains("</blockquote>\n\n<blockquote expandable>📖 中文🎬⭐️🔥"));
        assert!(text.ends_with("…</blockquote>"));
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
    fn synopsis_budget_includes_blank_line_book_and_space_before_the_text() {
        let mut movie = item();
        movie.overview = None;
        let base = render_movie_card(&movie, None, 1024).text;
        let fixed = utf16_visible_len(&base) + 5;
        movie.overview = Some("&🎬<>".into());
        for (extra, expected) in [
            (0, ""),
            (1, "…"),
            (2, "&amp;…"),
            (3, "&amp;…"),
            (4, "&amp;🎬…"),
            (5, "&amp;🎬&lt;&gt;"),
        ] {
            let limit = fixed + extra;
            let card = render_movie_card(&movie, None, limit);
            assert!(utf16_visible_len(&card.text) <= limit);
            assert_balanced(&card.text);
            if expected.is_empty() {
                assert_eq!(card.text, base);
            } else {
                assert_eq!(
                    card.text,
                    format!("{base}\n\n<blockquote expandable>📖 {expected}</blockquote>")
                );
            }
        }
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
        let mut series = item();
        series.community_rating = Some(8.5);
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
        let card = render_series_batch_card(&input, 1024);
        assert_eq!(card.buttons, expected_buttons(false));
        assert_eq!(card.effect, Some(TelegramEffect::Fire));
        assert!(card.text.contains("📺 <b>Scarecrow</b> <i>(1973)</i>"));
        assert!(
            card.text.contains(
                "112 分钟\n\n<blockquote>✨ <b>共 512 集</b> · <code>S01E01–E500 等</code>"
            )
        );
        assert!(
            card.text
                .contains("💾 <b>总计</b>　<code>2 GB</code>\n👥 <b>组名</b>　<code>FD</code>")
        );
        assert!(!card.text.contains("<code>1 GB</code>"));
        assert!(!card.text.contains("https://"));
        let empty = SeriesBatchCardInput {
            total_bytes: 0,
            spans: &[],
            ..input
        };
        let text = render_series_batch_card(&empty, 1024).text;
        assert!(!text.contains("💾"));
        assert!(text.contains("👥 <b>组名</b>　<code>FD</code>"));
        assert!(text.contains("共 512 集</b>\n"));
    }

    #[test]
    fn episode_card_uses_show_buttons_rating_and_fallback_overview() {
        let mut series = item();
        series.community_rating = Some(8.0);
        let mut episode = item();
        episode.name = "开端 <&>".into();
        episode.parent_index_number = Some(6);
        episode.index_number = Some(6);
        episode.index_number_end = Some(7);
        episode.overview = None;
        episode.run_time_ticks = Some(1);
        episode.provider_ids = json!({"Tmdb": "99", "Imdb": "tt12345"});
        let card = render_single_episode_card(&episode, Some(&series), None, 1024);
        assert_eq!(card.buttons, expected_buttons(false));
        assert_eq!(card.effect, Some(TelegramEffect::Fire));
        assert!(card.text.contains("📺 <b>Scarecrow</b> <i>(1973)</i>"));
        assert!(card.text.contains("⭐️ <b>8.0</b> / 10"));
        assert!(card.text.contains(concat!(
            "  ·  1 分钟\n\n<blockquote>✨ <b>单集更新</b>　",
            "<b>S06E06–E07</b> · 《开端 &lt;&amp;&gt;》"
        )));
        assert!(card.text.contains("<blockquote expandable>📖 a &lt; b"));
        assert!(!card.text.contains("https://"));

        episode.index_number = None;
        episode.run_time_ticks = Some(-1);
        let text = render_single_episode_card(&episode, Some(&series), None, 1024).text;
        assert!(
            text.contains("112 分钟\n\n<blockquote>✨ <b>单集更新</b>　《开端 &lt;&amp;&gt;》")
        );
        let orphan = render_single_episode_card(&episode, None, None, 1024);
        assert!(orphan.text.contains("<blockquote>✨ <b>单集更新</b>\n"));
        assert_eq!(orphan.buttons[0].url, "https://www.themoviedb.org/tv/99");
        assert_eq!(orphan.effect, Some(TelegramEffect::Party));
    }

    #[test]
    fn digest_groups_the_preview_and_folds_the_remainder_above_the_footer() {
        let entries: Vec<_> = (1..=10)
            .map(|n| BulkDigestEntry {
                title: format!("作品<{n}>"),
                year: Some(2024),
                is_series: n == 1,
                episode_summary: (n == 1).then(|| "S01E01 & S02E01".into()),
                size_bytes: (n == 1).then_some(512),
            })
            .collect();
        let digest = render_bulk_digest(Some("库&"), &entries, 12, 1024, 4096);
        assert!(digest.buttons.is_empty());
        assert_eq!(digest.effect, None);
        assert!(digest.text.starts_with(concat!(
            "📦 <b>批量入库汇总</b>  ·  共 <b>12</b> 部\n\n",
            "<blockquote>📺 <b>作品&lt;1&gt;</b> <i>(2024)</i> · ",
            "<code>S01E01 &amp; S02E01</code> · <code>512 B</code>\n"
        )));
        assert!(digest.text.ends_with(concat!(
            "🎬 <b>作品&lt;8&gt;</b> <i>(2024)</i>\n",
            "<i>另有 4 部已折叠</i></blockquote>\n\n",
            "💾 <b>总计</b> <code>1 KB</code>  ·  📂 库&amp;"
        )));
        assert!(!digest.text.contains("作品&lt;9&gt;"));
        assert_eq!(
            render_bulk_digest(None, &[], 0, 0, 4096).text,
            "📦 <b>批量入库汇总</b>  ·  共 <b>0</b> 部"
        );
    }

    #[test]
    fn test_card_has_a_party_effect_and_keeps_the_text_api() {
        let card = render_test_card("Server<&>");
        assert!(card.buttons.is_empty());
        assert_eq!(card.effect, Some(TelegramEffect::Party));
        assert_eq!(card.caption_limit, TELEGRAM_TEXT_UTF16_LIMIT);
        assert_eq!(render_test_message("Server<&>"), card.text);
        assert_eq!(
            card.text,
            concat!(
                "✨ <b>Linlang 通知已就绪</b>\n\n",
                "<blockquote>📡 <b>渠道</b>　Telegram Bot 原生直连\n",
                "🖼 <b>特性</b>　横版剧照卡片 · 防刷屏聚合 · 原地静默更新\n",
                "🖥 <b>服务</b>　<code>Server&lt;&amp;&gt;</code></blockquote>"
            )
        );
        assert!(render_test_message("/nas/private").contains("<code>Linlang</code>"));
    }

    #[test]
    fn generic_events_are_text_only_and_hide_private_data() {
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
            assert!(message.buttons.is_empty());
            assert_eq!(message.effect, None);
            assert!(message.text.contains(expected), "{}", message.text);
            assert!(message.text.contains("Server&lt;&amp;&gt;"));
            assert!(!message.text.contains("private"));
        }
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
            production_year: Some(2020),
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
                "已删&lt;&amp;&gt; (2020)",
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
                WebhookEvent::ScheduledTask {
                    kind: TaskWebhookKind::Failed,
                    task_id: "private".into(),
                    task_name: "凭证任务".into(),
                    task_key: "private".into(),
                    error_message: Some("Authorization: Bearer private-token".into()),
                },
                "凭证任务",
            ),
            (
                WebhookEvent::ScheduledTask {
                    kind: TaskWebhookKind::Failed,
                    task_id: "private".into(),
                    task_name: "接口任务".into(),
                    task_key: "private".into(),
                    error_message: Some("Upstream failed: api_key=private-key".into()),
                },
                "接口任务",
            ),
            (
                WebhookEvent::AdminNotification {
                    name: "管理员告警".into(),
                    description: "token=private-admin-token".into(),
                    image_url: None,
                    url: None,
                    level: "Warning".into(),
                },
                "管理员告警",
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
