use std::fmt::Write as _;

use super::{format_vtt_timestamp, normalize_lf};

pub use emby_core::timing::SubtitleWindow;
pub fn apply_vtt_timestamp_map(
    data: Vec<u8>,
    requested_format: &str,
    window: SubtitleWindow,
) -> Vec<u8> {
    let Some(mpegts) = window.vtt_time_map_mpegts else {
        return data;
    };
    if !(requested_format.eq_ignore_ascii_case("vtt")
        || requested_format.eq_ignore_ascii_case("webvtt"))
    {
        return data;
    }
    let text = match std::str::from_utf8(&data) {
        Ok(text) => text,
        Err(_) => return data,
    };
    let normalized = normalize_lf(text);
    let local_ms = if window.copy_timestamps {
        window
            .start_ticks
            .filter(|&ticks| ticks > 0)
            .map(|ticks| (ticks / 10_000) as u64)
            .unwrap_or(0)
    } else {
        0
    };
    let map_line = format!(
        "X-TIMESTAMP-MAP=MPEGTS:{mpegts},LOCAL:{}",
        format_vtt_timestamp(local_ms)
    );
    let (header_block, body_opt) = match normalized.split_once("\n\n") {
        Some((header, body)) => (header, Some(body)),
        None => (normalized.trim_end_matches('\n'), None),
    };
    let mut header_lines = header_block.lines();
    let first_line = header_lines
        .next()
        .filter(|line| line.trim_start().starts_with("WEBVTT"))
        .unwrap_or("WEBVTT");
    let mut out = String::with_capacity(normalized.len() + map_line.len() + 4);
    out.push_str(first_line);
    out.push('\n');
    out.push_str(&map_line);
    for extra in header_lines {
        if !extra.trim_start().starts_with("X-TIMESTAMP-MAP=") {
            out.push('\n');
            out.push_str(extra);
        }
    }
    out.push_str("\n\n");
    if let Some(body) = body_opt {
        out.push_str(body);
    }
    out.into_bytes()
}

#[derive(Debug, Clone, Copy)]
struct SubtitleTimestampShape {
    components: usize,
    separator: char,
    fraction_digits: usize,
}

pub fn apply_subtitle_window(
    data: Vec<u8>,
    requested_format: &str,
    window: SubtitleWindow,
) -> Vec<u8> {
    if window.start_ticks.is_none() && window.end_ticks.is_none() {
        return data;
    }
    if !(requested_format.eq_ignore_ascii_case("vtt")
        || requested_format.eq_ignore_ascii_case("webvtt")
        || requested_format.eq_ignore_ascii_case("srt")
        || requested_format.eq_ignore_ascii_case("subrip"))
    {
        return data;
    }
    let text = match std::str::from_utf8(&data) {
        Ok(text) => text,
        Err(_) => return data,
    };

    let normalized = normalize_lf(text);
    let start_ticks = window.start_ticks.unwrap_or(0).max(0);
    let end_ticks = window
        .end_ticks
        .map(|duration| start_ticks.saturating_add(duration.max(0)));
    let mut rendered = String::with_capacity(normalized.len());
    let mut has_output_block = false;

    for block in normalized.split("\n\n") {
        let Some((timestamp_line_index, (start, end, start_shape, end_shape))) =
            block.lines().enumerate().find_map(|(index, line)| {
                parse_subtitle_timestamp_line(line).map(|range| (index, range))
            })
        else {
            if has_output_block {
                rendered.push_str("\n\n");
            }
            has_output_block = true;
            rendered.push_str(block);
            continue;
        };

        if start < start_ticks || end_ticks.is_some_and(|limit| start >= limit) {
            continue;
        }

        if has_output_block {
            rendered.push_str("\n\n");
        }
        has_output_block = true;
        for (idx, line) in block.lines().enumerate() {
            if idx > 0 {
                rendered.push('\n');
            }
            if idx == timestamp_line_index && !window.copy_timestamps {
                write_subtitle_timestamp_line(
                    &mut rendered,
                    line,
                    start.saturating_sub(start_ticks),
                    end.saturating_sub(start_ticks),
                    start_shape,
                    end_shape,
                );
            } else {
                rendered.push_str(line);
            }
        }
    }

    if normalized.ends_with('\n') {
        rendered.push('\n');
    }
    rendered.into_bytes()
}

fn parse_subtitle_timestamp_line(
    line: &str,
) -> Option<(i64, i64, SubtitleTimestampShape, SubtitleTimestampShape)> {
    let (raw_start, raw_end) = line.split_once("-->")?;
    let (start, start_shape) = parse_subtitle_timestamp(raw_start.trim())?;
    let end_token = raw_end.split_whitespace().next()?;
    let (end, end_shape) = parse_subtitle_timestamp(end_token)?;
    Some((start, end, start_shape, end_shape))
}

fn parse_subtitle_timestamp(value: &str) -> Option<(i64, SubtitleTimestampShape)> {
    let value = value.trim();
    let separator = if value.contains('.') { '.' } else { ',' };
    let (whole, fraction) = value.split_once(separator).unwrap_or((value, ""));
    let (first, rest) = whole.split_once(':')?;
    let (components, hours, minutes, seconds) = match rest.split_once(':') {
        None => (
            2,
            0_i64,
            first.parse::<i64>().ok()?,
            rest.parse::<i64>().ok()?,
        ),
        Some((mid, last)) if !last.contains(':') => (
            3,
            first.parse::<i64>().ok()?,
            mid.parse::<i64>().ok()?,
            last.parse::<i64>().ok()?,
        ),
        Some(_) => return None,
    };
    let fraction_digits = fraction.len().clamp(1, 3);
    let mut millis = 0_i64;
    let mut scale = 100_i64;
    for byte in fraction.bytes().take(3) {
        if !byte.is_ascii_digit() {
            return None;
        }
        millis += i64::from(byte - b'0') * scale;
        scale /= 10;
    }
    let total_millis: i64 = (((hours * 60 + minutes) * 60 + seconds) * 1_000) + millis;
    Some((
        total_millis.saturating_mul(10_000),
        SubtitleTimestampShape {
            components,
            separator,
            fraction_digits,
        },
    ))
}

fn write_subtitle_timestamp_line(
    out: &mut String,
    original: &str,
    start_ticks: i64,
    end_ticks: i64,
    start_shape: SubtitleTimestampShape,
    end_shape: SubtitleTimestampShape,
) {
    let Some((raw_start, raw_end)) = original.split_once("-->") else {
        out.push_str(original);
        return;
    };
    let leading = raw_start
        .find(|character: char| !character.is_whitespace())
        .unwrap_or(raw_start.len());
    let trailing = raw_end
        .trim_start()
        .find(char::is_whitespace)
        .map(|index| &raw_end.trim_start()[index..])
        .unwrap_or("");
    out.push_str(&raw_start[..leading]);
    write_subtitle_timestamp(out, start_ticks, start_shape);
    out.push_str(" --> ");
    write_subtitle_timestamp(out, end_ticks, end_shape);
    out.push_str(trailing);
}

fn write_subtitle_timestamp(out: &mut String, ticks: i64, shape: SubtitleTimestampShape) {
    let total_millis = ticks.max(0) / 10_000;
    let hours = total_millis / 3_600_000;
    let minutes = (total_millis / 60_000) % 60;
    let seconds = (total_millis / 1_000) % 60;
    let millis = (total_millis % 1_000) as u32;
    let digits = [
        b'0' + ((millis / 100) % 10) as u8,
        b'0' + ((millis / 10) % 10) as u8,
        b'0' + (millis % 10) as u8,
    ];
    if shape.components == 3 {
        let _ = write!(
            out,
            "{hours:02}:{minutes:02}:{seconds:02}{}",
            shape.separator
        );
    } else {
        let _ = write!(
            out,
            "{:02}:{seconds:02}{}",
            hours * 60 + minutes,
            shape.separator
        );
    }
    for &byte in &digits[..shape.fraction_digits] {
        out.push(char::from(byte));
    }
}
