use std::borrow::Cow;
use std::io::{self, Write};
use std::sync::LazyLock;

use regex::Regex;

macro_rules! pattern {
    ($source:expr) => {{
        static RE: LazyLock<Option<Regex>> = LazyLock::new(|| Regex::new($source).ok());
        RE.as_ref()
    }};
}

fn might_contain_secret(input: &str) -> bool {
    // Regex case folding is Unicode-aware, including /Auth/Keyſ/.
    input.contains([':', '=', '/'])
}

// Never skip a tracing target. A target such as "Authorization" can
// supply the key and separator for a secret in the message body.
fn after_timestamp(input: &str) -> &str {
    if input.as_bytes().get(10) != Some(&b'T') {
        return input;
    }
    let Some((stamp, rest)) = input.split_once(' ') else {
        return input;
    };
    if stamp.is_ascii() && chrono::DateTime::parse_from_rfc3339(stamp).is_ok() {
        rest
    } else {
        input
    }
}

// Keep the raw log matcher and decoded API query keys in sync. Accept compact
// Emby spellings as well as literal and URL-encoded separators.
macro_rules! sensitive_query_keys {
    () => {
        concat!(
            r"(?:api(?:[-_]|%5f|%2d)?key|x(?:[-_]|%5f|%2d)(?:emby|mediabrowser)(?:[-_]|%5f|%2d)token|",
            r"token|(?:access|refresh)(?:[-_]|%5f|%2d)?token|bot(?:[-_]|%5f|%2d)?token|",
            r"(?:current|new)?(?:[-_]|%5f|%2d)?(?:password|pw)|",
            r"pin|secret|client(?:[-_]|%5f|%2d)?secret|sig|sign|signature|auth|key|k|cookie|",
            r"x(?:[-_]|%5f|%2d)(?:amz|goog)(?:[-_]|%5f|%2d)(?:signature|credential|security(?:[-_]|%5f|%2d)token))"
        )
    };
}

pub fn is_sensitive_query_key(key: &str) -> bool {
    pattern!(concat!(r"(?i)\A", sensitive_query_keys!(), r"\z"))
        .is_none_or(|regex| regex.is_match(key))
}

macro_rules! embedded_sensitive_keys {
    () => {
        concat!(
            r"(?:authorization|set[-_]?cookie|tmdb[-_]?api[-_]?key|webhook[-_]?secret|",
            r"[\w-]+[-_](?:token|secret|password|api[-_]?key|key)|",
            sensitive_query_keys!(),
            r")"
        )
    };
}

pub fn is_embedded_sensitive_key(key: &str) -> bool {
    pattern!(concat!(r"(?i)\A", embedded_sensitive_keys!(), r"\z"))
        .is_none_or(|regex| regex.is_match(key))
}

pub fn redact_log_text(input: &str) -> Cow<'_, str> {
    if !might_contain_secret(after_timestamp(input)) {
        return Cow::Borrowed(input);
    }

    mask_secrets(input)
}

/// Also remove a known token from unstructured Telegram error messages.
pub fn redact_telegram_token(text: &str, token: &str) -> String {
    let mut redacted = redact_log_text(text).into_owned();
    let trimmed = token.trim();
    if !trimmed.is_empty() {
        redacted = redacted.replace(trimmed, "[REDACTED]");
        if trimmed.contains(':') {
            for separator in ["%3A", "%3a"] {
                redacted = redacted.replace(&trimmed.replace(':', separator), "[REDACTED]");
            }
        }
    }
    redacted
}

fn mask_secrets(input: &str) -> Cow<'_, str> {
    let mut text = Cow::Borrowed(input);
    macro_rules! mask {
        ($source:expr, $replacement:literal $(,)?) => {
            // Never emit a partially redacted line if a pattern fails to compile.
            let Some(regex) = pattern!($source) else {
                return Cow::Borrowed("[REDACTED]");
            };
            if let Cow::Owned(next) = regex.replace_all(&text, $replacement) {
                text = Cow::Owned(next);
            }
        };
    }

    // Consume complete JSON strings (including Value's String wrapper) before
    // touching escaped credentials inside them.
    mask!(
        concat!(
            r#"(?i)(""#,
            embedded_sensitive_keys!(),
            r#""\s*:\s*(?:String\(\s*)?")(?:\\.|[^"\\])*(")"#
        ),
        "${1}[REDACTED]${2}"
    );
    // A literal backslash becomes four backslashes after two Debug passes.
    // Consume those first so a trailing backslash cannot hide the closing
    // delimiter and the next field's opening quote.
    mask!(
        concat!(
            r#"(?i)(\\+""#,
            embedded_sensitive_keys!(),
            r#"\\+"\s*:\s*(?:String\((?:\s|\\[nrt])*)?\\+")"#,
            r#"(?:\\{4}|\\{3,}"|\\+[^"\\]|[^"\\])*(\\+")"#
        ),
        "${1}[REDACTED]${2}"
    );
    // Userinfo belongs to the URI authority, independent of the transport.
    // Match through the last '@' in case a password contains an unescaped one.
    mask!(
        r#"(?i)([a-z][a-z0-9+.-]*://)(?:[^/\s"?#]*:[^/\s"]*|[^/\s"?#]+)@"#,
        "${1}***@"
    );
    mask!(r#"(?i)(/Auth/Keys/)[^/\s?&#'"]+"#, "${1}[REDACTED]");
    mask!(
        r#"(?i)(/bot)[0-9]{5,20}(?::|%3a)[A-Za-z0-9_%-]{10,}"#,
        "${1}[REDACTED]"
    );
    mask!(
        r"(?i)\b((?:Set[-_])?Cookie\s*:\s*)[^\r\n]+",
        "${1}[REDACTED]"
    );
    mask!(
        r#"(?i)\b(Authorization\s*[:=]\s*(?:\\*")?(?:Bearer|Basic)\s+)[^\s,;'"&\\]+"#,
        "${1}[REDACTED]"
    );
    mask!(
        r#"(?i)\b((?:X-(?:Emby|MediaBrowser)-Token\s*[:=]|Token\s*=)\s*\\+")[^"\r\n]*?(\\+")"#,
        "${1}[REDACTED]${2}"
    );
    mask!(
        r#"(?i)\b((?:X-(?:Emby|MediaBrowser)-Token\s*[:=]|Token\s*=)\s*)(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')"#,
        r#"${1}"[REDACTED]""#
    );
    mask!(
        r#"(?i)\b((?:X-(?:Emby|MediaBrowser)-Token\s*[:=]|Token\s*=)\s*)[^\s,;'"&#<>)\\]+"#,
        "${1}[REDACTED]"
    );
    mask!(
        concat!(
            r"(?i)((?:[?&]|\bquery=)",
            sensitive_query_keys!(),
            r##"=)[^&\s'"#<>]*"##
        ),
        "${1}[REDACTED]"
    );
    mask!(
        r#"((?:^|[\s;,"'])(?:UID|CID|SEID|KID)=)[^;\s,"']+"#,
        "${1}[REDACTED]"
    );
    // Cookie headers have already been masked, so only match cookie= here.
    mask!(
        concat!(
            r"(?i)((?:^|[\s,({\[;])(?:(?:[a-z0-9_-]*[-_])?(?:password|pw|api[-_]?key|",
            r"(?:access|refresh|auth|api)[-_]?token|bot(?:[-_]|%5f|%2d)?token|",
            r#"secret|x_emby_token)\s*[:=]|cookie\s*=)\s*)"#,
            r#"(?:Some\(\s*"(?:\\.|[^"\\])*"(?:,?\s*\))?|Some\(\s*'(?:\\.|[^'\\])*'(?:,?\s*\))?|"#,
            r#""(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[^\s,;'"&})\]]+)"#
        ),
        "${1}[REDACTED]"
    );
    text
}

const MAX_LINE_BUFFER_BYTES: usize = 256 * 1024;
const OVERLAP: usize = 512;

fn safe_prefix(buf: &[u8]) -> Option<usize> {
    // Leave any incomplete UTF-8 character for the next write.
    let text = match std::str::from_utf8(buf) {
        Ok(text) => text,
        Err(e) if e.error_len().is_none() => std::str::from_utf8(&buf[..e.valid_up_to()]).ok()?,
        Err(_) => return None,
    };
    let target = text.len().checked_sub(OVERLAP)?;
    if target == 0 {
        return None;
    }
    let boundaries =
        pattern!(r#"(?i)"(?:\\.|[^"\\])*(?:"|\\?\z)|\s*[:=]\s*(?:(?:bearer|basic)\s+)?|(\s+)"#)?;
    // Match assignments independently of quote parity. A stray inch mark in
    // device=65" must never make a later quoted password look like plain text.
    // Walk each set of protected spans once, even on whitespace-heavy lines.
    let mut headers = pattern!(
        r#"(?i)\b(?:(?:set[-_])?cookie\s*:[^\r\n]*|authorization\s*[:=]\s*(?:\\*")?(?:bearer|basic)\s+)"#
    )?
    .find_iter(text)
    .peekable();
    // Track every opening assignment, including one nested in an earlier
    // malformed field. Escaped quotes never close an assignment prematurely.
    let mut quotes =
        pattern!(r#"[:=]\s*(?:(?:String|Some)\((?:\s|\\[nrt])*)?\\*["']|\\.|["'\r\n]"#)?
            .find_iter(text)
            .peekable();
    let mut assignment_quote = None;
    let mut split = None;
    for space in boundaries.captures_iter(text).filter_map(|c| c.get(1)) {
        let end = space.end();
        if end == text.len() {
            break;
        }
        while let Some(mark) = quotes.next_if(|mark| mark.start() < end) {
            match mark.as_str().as_bytes().first().copied() {
                Some(b':' | b'=') => assignment_quote = mark.as_str().bytes().last(),
                Some(b'\\') => {}
                quote if quote == assignment_quote => assignment_quote = None,
                _ => {}
            }
        }
        if assignment_quote.is_some() || inside_protected_span(&mut headers, end) {
            continue;
        }
        if end > target {
            return split.or(Some(end));
        }
        split = Some(end);
    }
    if split.is_none() && !might_contain_secret(text) && !text.contains(char::is_whitespace) {
        return Some(text.floor_char_boundary(target));
    }
    split
}

fn inside_protected_span<'a>(
    spans: &mut std::iter::Peekable<impl Iterator<Item = regex::Match<'a>>>,
    end: usize,
) -> bool {
    while spans.peek().is_some_and(|span| span.end() < end) {
        spans.next();
    }
    spans.peek().is_some_and(|span| span.start() < end)
}

// Pretty Debug can put the quoted value on the next line. Keep the assignment
// with it so the redactor sees the key even when writes split at the newline.
fn pending_debug_string(buf: &[u8]) -> bool {
    // Inspect only the just-completed line, even across many blank lines.
    let mut lines = buf.rsplit(|&b| b == b'\n');
    let Some(line) = lines.nth(1) else {
        return false;
    };
    let line = line.trim_ascii_end();
    if line.is_empty() {
        return lines.next().is_some();
    }
    line.strip_suffix(b"String(")
        .or_else(|| line.strip_suffix(b"Some("))
        .is_some_and(|prefix| prefix.trim_ascii_end().ends_with(b":"))
}

pub struct RedactingLineWriter<W: Write> {
    inner: W,
    buf: Vec<u8>,
    suppress_tail: bool,
}

impl<W: Write> RedactingLineWriter<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            buf: Vec::new(),
            suppress_tail: false,
        }
    }

    fn emit(&mut self, count: usize) -> io::Result<()> {
        if count > 0 {
            let text = String::from_utf8_lossy(&self.buf[..count]);
            // A tee may have delivered the segment to some sinks even on
            // error. Never replay it to those sinks from flush or Drop.
            let result = self.inner.write_all(redact_log_text(&text).as_bytes());
            self.buf.drain(..count);
            result?;
        }
        Ok(())
    }

    fn append(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() && !self.suppress_tail {
            if self.buf.len() == MAX_LINE_BUFFER_BYTES {
                let Some(n) = safe_prefix(&self.buf) else {
                    // Never forward the unrecognizable suffix of an unbounded secret.
                    self.inner.write_all(b"[REDACTED]")?;
                    self.buf.clear();
                    self.suppress_tail = true;
                    break;
                };
                self.emit(n)?;
            }
            let n = bytes.len().min(MAX_LINE_BUFFER_BYTES - self.buf.len());
            self.buf.extend_from_slice(&bytes[..n]);
            bytes = &bytes[n..];
        }
        Ok(())
    }
}

impl<W: Write> Write for RedactingLineWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        for chunk in buf.split_inclusive(|&b| b == b'\n') {
            self.append(chunk)?;
            if chunk.ends_with(b"\n") {
                if self.suppress_tail {
                    self.inner.write_all(b"\n")?;
                    self.suppress_tail = false;
                } else if !pending_debug_string(&self.buf) {
                    self.emit(self.buf.len())?;
                }
            }
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.emit(self.buf.len())?;
        self.inner.flush()
    }
}

impl<W: Write> Drop for RedactingLineWriter<W> {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_path_matches_full_masking_across_chunk_boundaries() -> io::Result<()> {
        let stamp = "2026-12-30T12:34:56.123+08:00 ";
        assert_eq!(after_timestamp(&format!("{stamp}INFO ok")), "INFO ok");
        for message in [
            "INFO ok",
            "INFO Authorization: Bearer hidden",
            "Cookie: hidden",
            "password: hidden",
            "/auth/Keyſ/hidden",
            "x\u{1b} token=hidden",
            r#"\"password\":\"hidden\""#,
            "ok\nCookie: hidden",
        ] {
            for prefix in ["", stamp, "2026-12-30T12:34:56Zx "] {
                let input = format!("{prefix}{message}\n");
                let expected = mask_secrets(&input);
                assert!(!expected.contains("hidden"));
                assert_eq!(redact_log_text(&input), expected);
                for width in [1, 3, 17, 128] {
                    let mut bytes = Vec::new();
                    let mut out = RedactingLineWriter::new(&mut bytes);
                    for chunk in input.as_bytes().chunks(width) {
                        out.write_all(chunk)?;
                    }
                    drop(out);
                    assert_eq!(bytes, expected.as_bytes());
                }
            }
        }
        let mut bytes = Vec::new();
        RedactingLineWriter::new(&mut bytes).write_all(b"\xff/Auth/Keys/hidden\n")?;
        assert_eq!(bytes, "�/Auth/Keys/[REDACTED]\n".as_bytes());
        Ok(())
    }

    #[test]
    fn redacts_url_credentials_and_sensitive_query_params() {
        assert_eq!(
            redact_log_text("postgres://linger:secret@127.0.0.1:5432/db"),
            "postgres://***@127.0.0.1:5432/db"
        );
        assert_eq!(
            redact_log_text("redis://:pw@127.0.0.1:6379"),
            "redis://***@127.0.0.1:6379"
        );
        let url = concat!(
            "https://user:pass@cdn.example.com/a.mkv?api_key=k1&X-Emby-Token=t2",
            "&api%5Fkey=k3&sign=s4&X-Amz-Signature=amz5&k=v6&page=2"
        );
        assert_eq!(
            redact_log_text(url),
            concat!(
                "https://***@cdn.example.com/a.mkv?api_key=[REDACTED]&X-Emby-Token=[REDACTED]",
                "&api%5Fkey=[REDACTED]&sign=[REDACTED]&X-Amz-Signature=[REDACTED]",
                "&k=[REDACTED]&page=2"
            )
        );
    }

    #[test]
    fn redacts_network_media_url_userinfo_across_schemes() {
        for scheme in [
            "smb", "SMB", "cifs", "nfs", "ftps", "sftp", "dav", "davs", "webdav", "webdavs", "afp",
            "ssh", "s3", "s3+https", "rtsp", "rtsps", "rtmp", "rtmps", "socks5h",
        ] {
            assert_eq!(
                redact_log_text(&format!("{scheme}://user:p@ss@host/share?token=secret")),
                format!("{scheme}://***@host/share?token=[REDACTED]")
            );
        }
        assert_eq!(
            redact_log_text("路径ssh://user@host/share"),
            "路径ssh://***@host/share"
        );
        assert_eq!(
            redact_log_text("smb://user:p#ss@host/share?sig=a&X-Goog-Signature=b"),
            "smb://***@host/share?sig=[REDACTED]&X-Goog-Signature=[REDACTED]"
        );
        assert_eq!(redact_log_text("smb://host/a@b"), "smb://host/a@b");
    }

    #[test]
    fn sensitive_query_keys_match_router_and_log_spellings() {
        for key in [
            "API-KEY",
            "X_Emby_Token",
            "X_MediaBrowser_Token",
            "AccessToken",
            "Refresh-Token",
            "Client_Secret",
            "New_Pw",
            "CurrentPassword",
            "X_Amz_Credential",
            "X-Amz-Security_Token",
            "k",
            "cookie",
        ] {
            assert!(is_sensitive_query_key(key), "{key}");
            let query = format!("query={key}=SAMPLE&limit=10");
            assert_eq!(
                redact_log_text(&query),
                format!("query={key}=[REDACTED]&limit=10")
            );
        }
        assert!(!is_sensitive_query_key("display_key"));
    }

    #[test]
    fn redacts_telegram_bot_tokens_in_urls_json_and_debug() {
        for (separator, method) in [
            (":", "sendPhoto"),
            ("%3A", "sendMessage"),
            ("%3a", "sendMessage"),
        ] {
            let url = format!(
                "https://api.telegram.org/bot123456789{separator}AAH_secret_token_value_123456/{method}"
            );
            assert_eq!(
                redact_log_text(&url),
                format!("https://api.telegram.org/bot[REDACTED]/{method}")
            );
        }
        for input in [
            r#"{"BotToken":"123456:secret_token_1234567890"}"#,
            r#"body="{\"BotToken\":\"123456:secret_token_1234567890\"}""#,
            r#"BotToken: "123456:secret_token_1234567890""#,
            r#"bot_token: "123456:secret_token_1234567890""#,
            "bot_token=123456:secret_token_1234567890",
        ] {
            let redacted = redact_log_text(input);
            assert!(!redacted.contains("secret_token_1234567890"));
            assert!(redacted.contains("[REDACTED]"));
        }
        for key in [
            "BotToken",
            "bot_token",
            "bot-token",
            "bot%5Ftoken",
            "bot%2Dtoken",
            "bottoken",
        ] {
            assert!(is_sensitive_query_key(key));
            assert!(is_embedded_sensitive_key(key));
            let query = format!("?{key}=123456:secret_token_1234567890&limit=1");
            assert_eq!(
                redact_log_text(&query),
                format!("?{key}=[REDACTED]&limit=1")
            );
        }
        assert_eq!(
            redact_telegram_token("error at /bot123:abc/sendPhoto token=123:abc", "123:abc"),
            "error at /bot[REDACTED]/sendPhoto token=[REDACTED]"
        );
        for path in ["/bot123%3Aabc/sendPhoto", "/bot123%3aabc/sendPhoto"] {
            assert_eq!(
                redact_telegram_token(path, " 123:abc "),
                "/bot[REDACTED]/sendPhoto"
            );
        }
        assert_eq!(redact_telegram_token("plain text", " "), "plain text");
    }

    #[test]
    fn redacts_serde_json_value_debug_strings() -> io::Result<()> {
        let value = serde_json::json!({
            "BotToken": "123456789:AAH_secret_value_123456",
            "bot_token": "another secret",
            "api_key": "private-key\\",
            "password": "before \"quoted\" after",
            "ImageMode": "BackdropFirst",
            "ChatId": "12345"
        });
        let mut masked = value.clone();
        for key in ["BotToken", "bot_token", "api_key", "password"] {
            masked[key] = serde_json::json!("[REDACTED]");
        }
        // Some formatters keep the String argument inline even in pretty mode.
        let multiline = |v: &serde_json::Value| format!("{v:#?}").replace("String(", "String(\n  ");
        for (input, expected) in [
            (format!("{value:?}"), format!("{masked:?}")),
            (format!("{value:#?}"), format!("{masked:#?}")),
            (multiline(&value), multiline(&masked)),
        ] {
            assert_eq!(redact_log_text(&input), expected);
            assert_eq!(
                redact_log_text(&format!("{input:?}")),
                format!("{expected:?}")
            );
            let mut output = Vec::new();
            {
                let mut writer = RedactingLineWriter::new(&mut output);
                for chunk in input.as_bytes().chunks(3) {
                    writer.write_all(chunk)?;
                }
                writer.flush()?;
            }
            assert_eq!(output, expected.as_bytes());
        }
        Ok(())
    }

    #[test]
    fn redacting_line_writer_keeps_debug_strings_across_buffer_boundaries() -> io::Result<()> {
        let prefix = "x".repeat(MAX_LINE_BUFFER_BYTES - OVERLAP - 100);
        let tail = "y".repeat(OVERLAP + 200);
        // An unmatched inch mark shifts quote parity before the assignment.
        for (field, quote) in [
            (r#""BotToken": String("#, "\""),
            (r#""api_key": String(   "#, "\""),
            (r#"\"bot_token\": String("#, "\\\""),
        ] {
            let line = format!("{prefix} device=65\" {field}{quote}alpha beta {tail}{quote})\n");
            let mut output = Vec::new();
            RedactingLineWriter::new(&mut output).write_all(line.as_bytes())?;
            let text = String::from_utf8_lossy(&output);
            assert!(text.ends_with(&format!("{field}{quote}[REDACTED]{quote})\n")));
            assert!(!text.contains("alpha") && !text.contains("beta"));
        }
        Ok(())
    }

    #[test]
    fn redacts_tracing_query_fields_without_leading_question_mark() {
        for input in [
            "query=refresh_token=SAMPLE&limit=10",
            "query=X-Amz-Signature=SAMPLE&limit=10",
            "query=client_secret=SAMPLE&limit=10",
        ] {
            let redacted = redact_log_text(input);
            assert!(!redacted.contains("SAMPLE"), "{redacted}");
            assert!(redacted.contains("limit=10"), "{redacted}");
        }
    }

    #[test]
    fn redacts_api_key_paths_auth_headers_cookies_and_json_fields() {
        for (input, expected) in [
            (
                "/Auth/Keys/top-secret/Delete",
                "/Auth/Keys/[REDACTED]/Delete",
            ),
            ("/emby/Auth/Keys/abc123", "/emby/Auth/Keys/[REDACTED]"),
            (
                "Authorization: Bearer eyJ.abc.def",
                "Authorization: Bearer [REDACTED]",
            ),
            (
                "Authorization: Basic dXNlcjpwYXNz",
                "Authorization: Basic [REDACTED]",
            ),
            ("X-Emby-Token: tok123", "X-Emby-Token: [REDACTED]"),
            (
                "Cookie: UID=u1; CID=c2; SEID=s3; KID=k4",
                "Cookie: [REDACTED]",
            ),
            ("UID=u1; SEID=s3", "UID=[REDACTED]; SEID=[REDACTED]"),
            (
                r#"{"password":"p1","api_key":"k1","tmdb_api_key":"t1","webhook_secret":"w1"}"#,
                concat!(
                    r#"{"password":"[REDACTED]","api_key":"[REDACTED]","#,
                    r#""tmdb_api_key":"[REDACTED]","webhook_secret":"[REDACTED]"}"#
                ),
            ),
            (
                "password=p1 api_key=k2",
                "password=[REDACTED] api_key=[REDACTED]",
            ),
        ] {
            assert_eq!(redact_log_text(input), expected, "input: {input}");
        }
    }

    #[test]
    fn redacts_single_quoted_debug_escaped_json_and_paren_query_values() {
        for input in [
            "password='SAMPLE'",
            "Token='SAMPLE'",
            "webhook_secret='SAMPLE'",
            r"api_key='alpha\' SAMPLE'",
            r#"body="{\"auth_token\":\"alpha\\\"SAMPLE\",\"limit\":1}""#,
            r#"body="{\"password\":\"SAMPLE\"}""#,
            r#"body="{\\"password\\":\\"SAMPLE\\"}""#,
        ] {
            let redacted = redact_log_text(input);
            assert!(!redacted.contains("SAMPLE"), "{redacted}");
        }
        assert_eq!(
            redact_log_text("GET /Items?password=demo)SAMPLE&limit=5"),
            "GET /Items?password=[REDACTED]&limit=5"
        );
    }

    #[test]
    fn redacts_escaped_json_quoted_headers_and_set_cookie() {
        let json = r#"{"authorization":"MediaBrowser Client=\"Infuse\", Token=\"SAMPLE\""}"#;
        assert_eq!(redact_log_text(json), r#"{"authorization":"[REDACTED]"}"#);

        let auth = r#"MediaBrowser Client="Infuse", Token="SAMPLE""#;
        let debug_auth = format!("authorization={auth:?}");
        for (input, secret) in [
            (debug_auth.as_str(), "SAMPLE"),
            (
                r#"authorization="MediaBrowser Token=\\"SAMPLE\\"""#,
                "SAMPLE",
            ),
            (r#"Authorization: "Bearer eyJ.abc.def""#, "eyJ.abc.def"),
            (r#"X-Emby-Token: "tok123""#, "tok123"),
            (r#"X-MediaBrowser-Token: "tok456""#, "tok456"),
            (r#"{"set-cookie": "session=abc; HttpOnly"}"#, "session=abc"),
        ] {
            let redacted = redact_log_text(input);
            assert!(!redacted.contains(secret), "{redacted}");
        }

        let bearer = redact_log_text(r#"authorization="Bearer eyJ.abc.def""#);
        assert!(
            matches!(
                bearer.as_ref(),
                r#"authorization="Bearer [REDACTED]""# | r#"authorization="[REDACTED]""#
            ),
            "{bearer}"
        );
    }

    #[test]
    fn redaction_preserves_benign_logs_and_mediabrowser_client_metadata() {
        let benign = concat!(
            "2026-12-23T12:00:00Z INFO emby_server: Scanning /media/电影/千与千寻 (2001)/",
            "item_id=550e8400-e29b-41d4-a716-446655440000 display_key=primary"
        );
        assert!(matches!(redact_log_text(benign), Cow::Borrowed(s) if s == benign));

        let auth =
            r#"Authorization: MediaBrowser Client="Infuse", Device="AppleTV", Token="secret-tok""#;
        assert_eq!(
            redact_log_text(auth),
            r#"Authorization: MediaBrowser Client="Infuse", Device="AppleTV", Token="[REDACTED]""#
        );
    }

    #[test]
    fn redacting_line_writer_does_not_split_quoted_secret_after_unmatched_quote() -> io::Result<()>
    {
        let mut line = "x".repeat(261_544);
        line.push_str(r#" device=65" password="alpha beta" payload="#);
        line.push_str(&"y".repeat(720));
        line.push('\n');

        let mut output = Vec::new();
        {
            let mut writer = RedactingLineWriter::new(&mut output);
            writer.write_all(line.as_bytes())?;
        }
        let output = std::str::from_utf8(&output).map_err(io::Error::other)?;
        assert!(!output.contains("alpha"));
        assert!(!output.contains("beta"));
        Ok(())
    }

    #[test]
    fn unsafe_whitespace_cannot_expose_the_tail_of_a_secret() -> io::Result<()> {
        for prefix in [
            "Cookie: session=alpha; beta",
            "password='alpha beta",
            "Set-Cookie: session=alpha; beta",
            r#"Authorization: "Bearer beta"#,
            r#"authorization="Basic beta"#,
            r#"device="65 password="alpha beta"#,
            r#"device=65" password=\"alpha beta"#,
        ] {
            let line = format!("{prefix}{}\nok\n", "x".repeat(MAX_LINE_BUFFER_BYTES));
            let mut output = Vec::new();
            RedactingLineWriter::new(&mut output).write_all(line.as_bytes())?;
            let text = String::from_utf8_lossy(&output);
            assert!(
                !text.contains("alpha") && !text.contains("beta"),
                "{prefix}"
            );
            assert!(text.ends_with("[REDACTED]\nok\n"), "{prefix}");
        }
        Ok(())
    }

    #[test]
    fn redacting_line_writer_handles_chunk_splits_and_oversized_lines() -> io::Result<()> {
        let mut writer = RedactingLineWriter::new(Vec::new());
        writer.write_all(b"GET /Items?api_")?;
        writer.write_all(b"key=supersecret&limit=10\n")?;
        assert_eq!(
            writer.inner.as_slice(),
            b"GET /Items?api_key=[REDACTED]&limit=10\n"
        );

        // Place the 256 KiB boundary between "huge_" and "secret".
        const LIMIT: usize = 256 * 1024;
        let prefix = "x".repeat(LIMIT - " api_key=huge_".len());
        let line = format!("{prefix} api_key=huge_secret");
        for explicit_flush in [true, false] {
            let mut output = Vec::new();
            {
                let mut writer = RedactingLineWriter::new(&mut output);
                writer.write_all(line.as_bytes())?;
                assert!(
                    writer.inner.len() >= line.len() - LIMIT,
                    "more than 256 KiB retained before flush or drop"
                );
                if explicit_flush {
                    writer.flush()?;
                    assert!(writer.inner.ends_with(b" api_key=[REDACTED]"));
                }
            }
            assert!(output.starts_with(prefix.as_bytes()));
            assert_eq!(&output[prefix.len()..], b" api_key=[REDACTED]");
        }
        Ok(())
    }

    #[test]
    fn redacts_prefixed_keys_and_rust_option_debug_values() -> io::Result<()> {
        for (input, expected) in [
            (
                r#"tvdb_api_key: Some("secret123"), fanart_api_key: Some("fan-456")"#,
                "tvdb_api_key: [REDACTED], fanart_api_key: [REDACTED]",
            ),
            (
                r#"bangumi_access_token: Some("bgm tok"), open_subtitles_api_key: Some("os \"key\"")"#,
                "bangumi_access_token: [REDACTED], open_subtitles_api_key: [REDACTED]",
            ),
            (
                r#"AuthenticateUserByName { username: Some("ada"), pw: Some("p@ss word"), password: Some('s\'ecret') }"#,
                r#"AuthenticateUserByName { username: Some("ada"), pw: [REDACTED], password: [REDACTED] }"#,
            ),
            (
                r#"open_subtitles_password="abc" open_subtitles_username="ada" tmdb_api_key_configured: true"#,
                r#"open_subtitles_password=[REDACTED] open_subtitles_username="ada" tmdb_api_key_configured: true"#,
            ),
            (
                r#"webhook_secret: Some("wh-sec-1"), display_key: Some("primary")"#,
                r#"webhook_secret: [REDACTED], display_key: Some("primary")"#,
            ),
        ] {
            assert_eq!(redact_log_text(input), expected, "input: {input}");
        }

        let multiline = concat!(
            "Settings {\n",
            "    tvdb_api_key: Some(\n",
            "        \"multiline-secret\",\n",
            "    ),\n",
            "    open_subtitles_username: \"ada\",\n",
            "}\n",
        );
        let redacted = redact_log_text(multiline);
        assert!(!redacted.contains("multiline-secret"), "{redacted}");
        assert!(
            redacted.contains("open_subtitles_username: \"ada\""),
            "{redacted}"
        );

        let mut output = Vec::new();
        {
            let mut writer = RedactingLineWriter::new(&mut output);
            for chunk in multiline.as_bytes().chunks(3) {
                writer.write_all(chunk)?;
            }
            writer.flush()?;
        }
        let streamed = String::from_utf8_lossy(&output);
        assert!(!streamed.contains("multiline-secret"), "{streamed}");
        assert!(streamed.contains("[REDACTED]"), "{streamed}");
        Ok(())
    }
}
