//! STRM file handler — parses .strm files and provides a unified MediaSource abstraction.
//!
//! A .strm file is a plain text file containing either:
//! - A local filesystem path (absolute)
//! - A remote HTTP/HTTPS/RTMP/RTSP URL
//!
//! The upper layers (probe, transcode) work with `MediaSource` and never need to
//! distinguish between local and remote sources.

use std::path::{Path, PathBuf};

use crate::error::{MediaError, MediaResult};
use bytes::Bytes;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteProtocol {
    Http,
    Rtmp,
    Rtsp,
}
use futures_util::{Stream, TryStreamExt};
use reqwest::Client;
use tokio::io::AsyncReadExt;

/// STRM files contain one text target. A size limit prevents a malformed file
/// from turning metadata probing or deletion into an unbounded allocation.
pub const MAX_STRM_FILE_BYTES: u64 = 1024 * 1024;

pub async fn read_strm_file(path: &Path) -> MediaResult<String> {
    let file = tokio::fs::File::open(path).await?;
    let mut bytes = Vec::new();
    file.take(MAX_STRM_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() as u64 > MAX_STRM_FILE_BYTES {
        return Err(MediaError::ValidationError(format!(
            "STRM file exceeds the {} KiB limit",
            MAX_STRM_FILE_BYTES / 1024
        )));
    }
    String::from_utf8(bytes)
        .map_err(|_| MediaError::ValidationError("STRM file is not valid UTF-8".into()))
}

/// Unified media source abstraction — hides the difference between local files and remote URLs.
#[derive(Debug, Clone)]
pub enum MediaSource {
    /// A local filesystem path (regular file or .strm pointing to local path).
    Local { path: PathBuf },
    /// A remote media URL (from a .strm file).
    Remote { url: String },
}

impl MediaSource {
    /// Parse the content of a .strm file and return the appropriate MediaSource.
    pub fn from_strm_content(content: &str) -> MediaResult<Self> {
        let line = first_target(content)
            .ok_or_else(|| MediaError::ValidationError("STRM file is empty".into()))?;

        if is_remote_media_url(line) {
            Ok(Self::Remote {
                url: line.to_string(),
            })
        } else if is_local_path(line) {
            validate_local_media(Path::new(line), &[])?;
            Ok(Self::Local {
                path: PathBuf::from(line),
            })
        } else {
            Err(MediaError::ValidationError(format!(
                "Invalid STRM content: '{line}' — expected absolute path or remote media URL"
            )))
        }
    }

    /// Build a MediaSource directly from a local path (non-STRM media file).
    pub fn local(path: impl Into<PathBuf>) -> Self {
        Self::Local { path: path.into() }
    }

    /// Returns the path/URL as a string suitable for passing to FFmpeg.
    pub fn as_ffmpeg_input(&self) -> String {
        match self {
            Self::Local { path } => path.display().to_string(),
            Self::Remote { url } => url.clone(),
        }
    }

    /// Returns true if this source is a remote URL.
    pub fn is_remote(&self) -> bool {
        matches!(self, Self::Remote { .. })
    }

    /// Build a source from a target that has already been resolved relative
    /// to its `.strm` wrapper. Unknown URL schemes stay remote: treating one
    /// as a local path would make the scanner, probe and deletion paths
    /// disagree about the same STRM entry.
    pub fn from_resolved_strm_target(target: impl Into<String>) -> Self {
        let target = target.into();
        if is_remote_target(&target) {
            Self::Remote { url: target }
        } else {
            Self::Local {
                path: PathBuf::from(target),
            }
        }
    }
}

fn first_target(content: &str) -> Option<&str> {
    content
        .trim_start_matches('\u{feff}')
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
}

/// All URL schemes are remote for filesystem and extraction decisions.
/// The smaller set of supported live inputs is checked by `is_remote_media_url`.
pub fn is_remote_target(target: &str) -> bool {
    target.contains("://")
}

/// Resolve relative files against their wrapper, preserving URLs verbatim.
pub fn resolve_strm_target(strm_path: &Path, content: &str) -> Option<MediaSource> {
    let target = first_target(content)?;
    if is_remote_target(target) {
        return Some(MediaSource::from_resolved_strm_target(target));
    }
    let bytes = content.as_bytes();
    validate_local_media(
        Path::new(target),
        &bytes[..bytes.len().min(LOCAL_HEADER_BYTES as usize)],
    )
    .ok()?;
    if is_local_path(target) {
        return Some(MediaSource::from_resolved_strm_target(target));
    }
    Some(MediaSource::local(strm_path.parent()?.join(target)))
}

/// Local inputs authorize a single file. Exclude demuxers that can open
/// secondary resources even if the input changes after header inspection.
pub const LOCAL_MEDIA_FORMATS: &str = concat!(
    "mov,mp4,m4a,3gp,3g2,mj2,matroska,webm,avi,mpeg,mpegts,mpegtsraw,flv,live_flv,",
    "asf,rm,ogg,mxf,m4v,h264,hevc,av1,vp8,vp9,ivf,vc1,mpegvideo,dv,nut,wv,w64,",
    "wav,aiff,mp3,aac,flac,ape,ac3,eac3,dts,dtshd,truehd,mlp,tta,dsf,amr,caf,",
    "au,loas,mpc,mpc8,oma,tak,wavpack,webvtt,srt,ass"
);
pub const LOCAL_HEADER_BYTES: u64 = 8192;

pub fn validate_local_media(path: &Path, header: &[u8]) -> MediaResult<()> {
    let extension = path
        .extension()
        .and_then(|ext| ext.to_str())
        .unwrap_or_default();
    let playlist = [
        "m3u", "m3u8", "pls", "xspf", "asx", "ffconcat", "mpd", "concat",
    ]
    .iter()
    .any(|ext| extension.eq_ignore_ascii_case(ext));
    if playlist || playlist_header(header) {
        return Err(MediaError::Forbidden(
            "Local playlists are unsupported".into(),
        ));
    }
    Ok(())
}

fn playlist_header(header: &[u8]) -> bool {
    let header = header
        .strip_prefix(b"\xef\xbb\xbf")
        .unwrap_or(header)
        .trim_ascii_start();
    if !matches!(header.first(), Some(b'#' | b'f' | b'F' | b'[' | b'<')) {
        return false;
    }
    let lower = header.to_ascii_lowercase();
    let text = String::from_utf8_lossy(&lower);
    text.starts_with("#extm3u")
        || text.starts_with("ffconcat version")
        || text.starts_with("[playlist]")
        || (text.starts_with('<')
            && ["<asx", "<playlist", "<mpd", "<smoothstreamingmedia"]
                .iter()
                .any(|tag| text.contains(*tag)))
}

#[cfg(test)]
#[test]
fn local_playlist_checks_preserve_remote_manifests_and_binary_media() {
    let wrapper = Path::new("/library/input.strm");
    for name in ["a.M3U", "a.m3u8", "a.pls", "a.asx", "a.xspf", "a.ffconcat"] {
        assert!(resolve_strm_target(wrapper, name).is_none());
    }
    for header in [
        "\u{feff} #EXTM3U",
        "ffconcat version 1.0",
        "[Playlist]",
        "<ASX>",
        "<?xml version='1.0'?>\n<playlist>",
    ] {
        assert!(validate_local_media(Path::new("/a.mp4"), header.as_bytes()).is_err());
        assert!(resolve_strm_target(wrapper, header).is_none());
    }
    assert!(validate_local_media(Path::new("/a.ts"), b"\x47\x00").is_ok());
    let url = "https://cdn.example/a.m3u8?key=one";
    assert!(
        matches!(resolve_strm_target(wrapper, url), Some(MediaSource::Remote { url: u }) if u == url)
    );
}

/// Determine if a string looks like a local filesystem path.
///
/// Handles:
/// - Unix absolute paths:    `/media/movie.mkv`
/// - Windows drive paths:    `C:\media\movie.mkv`  or  `C:/media/movie.mkv`
/// - Windows UNC paths:      `\\server\share\movie.mkv`  or  `//server/share/movie.mkv`
/// - Any path `std::path::Path::is_absolute()` considers absolute
fn is_local_path(s: &str) -> bool {
    s.starts_with("\\\\")
        || s.starts_with("//")
        || looks_like_windows_drive_path(s)
        || Path::new(s).is_absolute()
}

fn looks_like_windows_drive_path(target: &str) -> bool {
    let bytes = target.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'\\' | b'/')
}

pub fn is_remote_media_url(s: &str) -> bool {
    remote_media_protocol(s).is_some()
}

/// Protocols accepted for remote playback and probing. The catalog also
/// describes legacy FTP/MMS sources which must not broaden this set.
pub fn remote_media_protocol(input: &str) -> Option<RemoteProtocol> {
    let (scheme, _) = input.split_once("://")?;
    if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") {
        Some(RemoteProtocol::Http)
    } else if scheme.eq_ignore_ascii_case("rtmp") {
        Some(RemoteProtocol::Rtmp)
    } else if scheme.eq_ignore_ascii_case("rtsp") {
        Some(RemoteProtocol::Rtsp)
    } else {
        None
    }
}

/// Validate a remote media URL before invoking FFmpeg, FFprobe, or libavformat.
/// Enforces the explicit protocol allowlist (`http`, `https`, `rtmp`, `rtsp`)
/// and validates HTTP(S) destinations against `emby_core::outbound::validate_http_url`
/// (blocking cloud metadata endpoints and embedded credentials).
pub fn validate_remote_media_input(input: &str) -> Result<RemoteProtocol, String> {
    let Some(protocol) = remote_media_protocol(input) else {
        return Err("Unsupported remote media protocol".into());
    };
    if protocol == RemoteProtocol::Http
        && let Err(reason) = emby_core::outbound::validate_http_url(input)
    {
        return Err(format!("Remote media URL rejected: {reason}"));
    }
    Ok(protocol)
}

/// Strict FFmpeg/libavformat input protocol whitelist for validated remote URLs
/// (never includes `file`, preventing remote playlists from reading local files).
pub fn remote_protocol_whitelist(protocol: RemoteProtocol) -> &'static str {
    match protocol {
        RemoteProtocol::Http => "http,https,tcp,tls,crypto",
        RemoteProtocol::Rtsp => "rtsp,rtp,tcp,udp,tls,crypto",
        RemoteProtocol::Rtmp => "rtmp,rtmps,rtmpt,tcp,tls",
    }
}

/// Validate an FFmpeg/FFprobe input and return the corresponding `-protocol_whitelist`
/// value: `"file,pipe"` for local paths, or a protocol-scoped remote whitelist
/// for validated remote URLs. Rejects non-allowlisted URI schemes (e.g. `file://`,
/// `subfile://`, `concat://`, `data://`, `ftp://`) and blocked HTTP(S) URLs.
pub fn input_protocol_whitelist(input: &str) -> Result<&'static str, String> {
    if is_remote_target(input) {
        validate_remote_media_input(input).map(remote_protocol_whitelist)
    } else {
        validate_local_media(Path::new(input), &[]).map_err(|error| error.to_string())?;
        Ok("file,pipe")
    }
}

/// Remove credentials and query values before a media URL reaches logs.
/// Signed STRM URLs commonly carry long-lived access tokens in either place.
pub fn redact_media_url(url: &str) -> String {
    let Ok(mut parsed) = reqwest::Url::parse(url) else {
        return "<invalid-media-url>".into();
    };
    if !parsed.username().is_empty() || parsed.password().is_some() {
        let _ = parsed.set_username("***");
        let _ = parsed.set_password(None);
    }
    if parsed.query().is_some() {
        parsed.set_query(Some("***"));
    }
    parsed.set_fragment(None);
    parsed.to_string()
}

/// Redact URL credentials embedded in FFmpeg diagnostic output while keeping
/// the surrounding error message useful to administrators.
pub fn redact_media_urls_in_text(text: &str) -> String {
    const SCHEMES: [&str; 4] = ["http://", "https://", "rtmp://", "rtsp://"];
    let mut output = String::with_capacity(text.len());
    let mut remaining = text;

    while let Some(start) = SCHEMES
        .iter()
        .filter_map(|scheme| remaining.to_ascii_lowercase().find(scheme))
        .min()
    {
        output.push_str(&remaining[..start]);
        let url_and_tail = &remaining[start..];
        let end = url_and_tail
            .find(|character: char| {
                character.is_ascii_whitespace() || matches!(character, '\'' | '"' | '<' | '>')
            })
            .unwrap_or(url_and_tail.len());
        output.push_str(&redact_media_url(&url_and_tail[..end]));
        remaining = &url_and_tail[end..];
    }
    output.push_str(remaining);
    output
}

/// Server-side HTTP redirect policy for remote STRM fetches and HEAD probes.
/// Blocks cloud metadata endpoints, embedded credentials, non-HTTP(S) schemes,
/// and excessive redirect chains while preserving authorized LAN origins
/// (Alist/OpenList/CloudDrive2) and signed public CDNs.
pub fn strm_redirect_policy() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        match emby_core::outbound::validate_http_redirect_url(
            attempt.url().as_str(),
            attempt.previous().len(),
        ) {
            Ok(()) => attempt.follow(),
            Err(reason) => attempt.error(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("Redirect target rejected: {reason}"),
            )),
        }
    })
}

/// Filter resolved socket addresses for outbound server-side HTTP fetches.
/// Fails closed with `PermissionDenied` if any resolved address targets a
/// blocked cloud metadata IP, preserving all ordinary LAN, private, CD2, and
/// public CDN addresses.
pub fn filter_resolved_metadata_addrs(
    addrs: impl IntoIterator<Item = std::net::SocketAddr>,
) -> std::io::Result<Vec<std::net::SocketAddr>> {
    let mut allowed = Vec::new();
    for addr in addrs {
        if emby_core::outbound::is_blocked_metadata_ip(addr.ip()) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "DNS resolution targeted a blocked cloud metadata IP address",
            ));
        }
        allowed.push(addr);
    }
    if allowed.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            "DNS resolution returned no addresses",
        ));
    }
    Ok(allowed)
}

/// Custom `reqwest::dns::Resolve` implementation that performs standard OS DNS
/// lookup via `tokio::net::lookup_host` and fails closed whenever a hostname
/// resolves to a cloud metadata endpoint (defeating DNS-based SSRF in
/// `StrmRelayHandler` and remote probe HEAD requests while keeping LAN/CD2/CDN
/// origins intact).
#[derive(Debug, Clone, Copy, Default)]
pub struct MetadataBlockingDnsResolver;

impl reqwest::dns::Resolve for MetadataBlockingDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let resolved = tokio::net::lookup_host((host.as_str(), 0)).await?;
            let allowed = filter_resolved_metadata_addrs(resolved)?;
            let addrs: reqwest::dns::Addrs = Box::new(allowed.into_iter());
            Ok(addrs)
        })
    }
}

/// Shared trait-object handle for attaching [`MetadataBlockingDnsResolver`] to
/// `reqwest::ClientBuilder::dns_resolver`.
pub fn metadata_blocking_dns_resolver() -> std::sync::Arc<dyn reqwest::dns::Resolve> {
    std::sync::Arc::new(MetadataBlockingDnsResolver)
}

/// Handles server-side relay for remote STRM sources.
///
/// STRM media URLs are user-supplied media sources and are always fetched directly.
/// The global HTTP proxy is only for metadata/provider services such as TMDB.
/// Streams the remote content directly to the client without 302 redirects.
#[derive(Clone)]
pub struct StrmRelayHandler {
    client: Result<Client, String>,
}

impl StrmRelayHandler {
    /// Defer any HTTP client initialization error until the first relay request.
    pub fn new() -> Self {
        Self::try_new().unwrap_or_else(|error| Self {
            client: Err(error.to_string()),
        })
    }

    /// Report HTTP client initialization errors immediately.
    pub fn try_new() -> Result<Self, reqwest::Error> {
        let builder = Client::builder()
            .no_proxy()
            .dns_resolver(metadata_blocking_dns_resolver())
            .redirect(strm_redirect_policy())
            .connect_timeout(std::time::Duration::from_secs(10))
            // This is an inactivity timeout for each body read, not a limit on
            // the total movie duration. A dead upstream must not retain two
            // sockets and an Axum task indefinitely.
            .read_timeout(std::time::Duration::from_secs(60));
        Ok(Self {
            client: Ok(builder.build()?),
        })
    }

    /// Relay a remote URL, forwarding an optional Range header.
    /// Returns (status_code, content_type, content_length, byte_stream).
    pub async fn relay(
        &self,
        url: &str,
        range_header: Option<&str>,
        head: bool,
    ) -> MediaResult<RelayResponse> {
        if !matches!(remote_media_protocol(url), Some(RemoteProtocol::Http)) {
            return Err(MediaError::ValidationError(
                "Direct relay requires an HTTP(S) URL".into(),
            ));
        }
        if let Err(reason) = emby_core::outbound::validate_http_url(url) {
            return Err(MediaError::ValidationError(format!(
                "STRM direct relay URL rejected: {reason}"
            )));
        }
        let client = self.client.as_ref().map_err(|error| {
            MediaError::InternalError(format!("Failed to build STRM HTTP client: {error}"))
        })?;
        let safe_url = redact_media_url(url);

        let mut attempt = 1;
        loop {
            let mut req = if head {
                client.head(url)
            } else {
                client.get(url)
            };

            if let Some(range) = range_header {
                req = req.header("Range", range);
            }

            let response = req.send().await;
            let retryable = match &response {
                Ok(resp) => emby_core::outbound::transient_http_status(resp.status().as_u16()),
                Err(error) => {
                    error.is_timeout()
                        || (error.is_connect()
                            && emby_core::outbound::transient_network_cause(error))
                }
            };
            if retryable && attempt < 3 {
                drop(response);
                // Bounded backoff after a classified transient read failure.
                tokio::time::sleep(std::time::Duration::from_millis(120 * attempt)).await;
                attempt += 1;
                continue;
            }

            let resp = response.map_err(|err| {
                MediaError::InternalError(format!(
                    "STRM direct relay request failed for '{safe_url}': {}",
                    err.without_url()
                ))
            })?;
            if !resp.status().is_success()
                && resp.status() != reqwest::StatusCode::RANGE_NOT_SATISFIABLE
            {
                return Err(MediaError::InternalError(format!(
                    "STRM remote returned HTTP {}",
                    resp.status()
                )));
            }

            let status = resp.status().as_u16();
            let content_type = resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/octet-stream")
                .to_string();
            let content_length = resp
                .headers()
                .get("content-length")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok());
            let content_range = resp
                .headers()
                .get("content-range")
                .and_then(|v| v.to_str().ok())
                .map(String::from);

            let stream = resp
                .bytes_stream()
                .map_err(reqwest::Error::without_url)
                .inspect_err(move |err| {
                    tracing::warn!("STRM remote stream failed for {safe_url}: {err}");
                });

            return Ok(RelayResponse {
                status,
                content_type,
                content_length,
                content_range,
                stream: Box::pin(stream),
            });
        }
    }
}

impl Default for StrmRelayHandler {
    fn default() -> Self {
        Self::new()
    }
}

/// Response from a direct relay operation.
pub struct RelayResponse {
    pub status: u16,
    pub content_type: String,
    pub content_length: Option<u64>,
    pub content_range: Option<String>,
    pub stream: std::pin::Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::TryStreamExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    static PROXY_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[test]
    fn parse_https_url() {
        let src = MediaSource::from_strm_content("https://example.com/video.mp4").unwrap();
        assert!(matches!(src, MediaSource::Remote { .. }));
    }

    #[test]
    fn parse_http_url() {
        let src = MediaSource::from_strm_content("http://192.168.1.1/video.mkv").unwrap();
        assert!(matches!(src, MediaSource::Remote { .. }));
    }

    #[test]
    fn parse_rtmp_rtsp_urls() {
        let rtmp = MediaSource::from_strm_content("rtmp://media.example.com/live/movie").unwrap();
        let rtsp = MediaSource::from_strm_content("rtsp://media.example.com/stream/movie").unwrap();
        assert!(matches!(rtmp, MediaSource::Remote { .. }));
        assert!(matches!(rtsp, MediaSource::Remote { .. }));
    }

    #[test]
    fn parse_unix_path() {
        let src = MediaSource::from_strm_content("/mnt/media/movie.mkv").unwrap();
        assert!(matches!(src, MediaSource::Local { .. }));
    }

    #[test]
    fn parse_with_leading_whitespace() {
        let src = MediaSource::from_strm_content("  \nhttps://cdn.example.com/v.mp4\n").unwrap();
        assert!(matches!(src, MediaSource::Remote { .. }));
    }

    #[test]
    fn empty_content_returns_error() {
        let result = MediaSource::from_strm_content("   \n  ");
        assert!(result.is_err());
    }

    #[test]
    fn invalid_content_returns_error() {
        let result = MediaSource::from_strm_content("relative/path/video.mp4");
        assert!(result.is_err());
    }

    #[test]
    fn ffmpeg_input_local() {
        let src = MediaSource::local("/media/movie.mkv");
        assert_eq!(src.as_ffmpeg_input(), "/media/movie.mkv");
    }

    #[test]
    fn ffmpeg_input_remote() {
        let src = MediaSource::Remote {
            url: "https://example.com/v.mp4".into(),
        };
        assert_eq!(src.as_ffmpeg_input(), "https://example.com/v.mp4");
    }

    // ── is_local_path tests ──────────────────────────────────────────

    #[test]
    fn local_path_unix_absolute() {
        assert!(is_local_path("/mnt/media/movie.mkv"));
        assert!(is_local_path("/home/user/video.mp4"));
    }

    #[test]
    fn local_path_windows_drive() {
        assert!(is_local_path("C:\\media\\movie.mkv"));
        assert!(is_local_path("D:/videos/film.mp4"));
    }

    #[test]
    fn local_path_unc() {
        // UNC paths
        assert!(is_local_path("\\\\server\\share\\movie.mkv"));
        assert!(is_local_path("//nas/media/film.mp4"));
    }

    #[test]
    fn local_path_rejects_urls() {
        assert!(!is_local_path("http://example.com/video.mp4"));
        assert!(!is_local_path("https://cdn.example.com/v.mkv"));
        assert!(!is_local_path("rtmp://media.example.com/live/movie"));
        assert!(!is_local_path("rtsp://media.example.com/stream/movie"));
    }

    #[test]
    fn local_path_rejects_relative() {
        assert!(!is_local_path("relative/path/video.mp4"));
        assert!(!is_local_path("movie.mkv"));
    }

    #[test]
    fn parse_windows_drive_path() {
        let src = MediaSource::from_strm_content("C:\\media\\film.mp4").unwrap();
        assert!(matches!(src, MediaSource::Local { .. }));
    }

    #[test]
    fn resolves_relative_local_target_from_the_strm_parent() {
        let target = resolve_strm_target(
            std::path::Path::new("/media/links/movie.strm"),
            "../files/movie.mkv\n",
        )
        .expect("STRM target");

        match target {
            MediaSource::Local { path } => {
                assert_eq!(path, PathBuf::from("/media/links/../files/movie.mkv"));
            }
            MediaSource::Remote { .. } => panic!("expected local source"),
        }
    }

    #[test]
    fn resolves_unknown_url_schemes_as_remote_targets() {
        let target = resolve_strm_target(
            std::path::Path::new("/media/links/movie.strm"),
            "file:///media/files/movie.mkv\n",
        )
        .expect("STRM target");

        assert!(matches!(target, MediaSource::Remote { .. }));
    }

    #[test]
    fn resolves_http_target_without_changing_the_url() {
        let target = resolve_strm_target(
            std::path::Path::new("/media/links/movie.strm"),
            "https://cdn.example.com/movie.mkv?token=abc\n",
        )
        .expect("STRM target");

        assert_eq!(
            target.as_ffmpeg_input(),
            "https://cdn.example.com/movie.mkv?token=abc"
        );
        assert!(target.is_remote());
    }

    #[test]
    fn media_url_redaction_removes_credentials_and_signed_queries() {
        assert_eq!(
            redact_media_url("https://user:secret@example.com/movie.mkv?token=abc#part"),
            "https://***@example.com/movie.mkv?***"
        );
        assert_eq!(
            redact_media_urls_in_text(
                "Opening https://cdn.example.com/movie.mkv?token=abc failed (HTTP 403)"
            ),
            "Opening https://cdn.example.com/movie.mkv?*** failed (HTTP 403)"
        );
        assert!(
            !redact_media_urls_in_text("Opening [HTTPS://[::1]/movie.mkv?token=abc] failed")
                .contains("token=abc")
        );
    }

    #[tokio::test]
    async fn strm_relay_try_new_succeeds_and_error_client_fails_gracefully() {
        let _guard = PROXY_ENV_LOCK.lock().await;
        assert!(StrmRelayHandler::try_new().is_ok());

        let handler = StrmRelayHandler {
            client: Err("simulated HTTP client build failure".to_string()),
        };
        let result = handler
            .relay("http://127.0.0.1/movie.mkv", None, false)
            .await;
        assert!(matches!(result, Err(MediaError::InternalError(_))));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn relay_ignores_environment_proxy_for_strm_media() {
        let _guard = PROXY_ENV_LOCK.lock().await;
        let saved = save_proxy_env();
        set_all_proxy_env("http://127.0.0.1:9");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buffer = [0_u8; 1024];
            let _ = socket.read(&mut buffer).await.unwrap();
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: video/mp4\r\nContent-Length: 4\r\n\r\npong",
                )
                .await
                .unwrap();
        });

        let relay = StrmRelayHandler::new();
        let response = relay
            .relay(&format!("http://{addr}/movie.mkv"), None, false)
            .await
            .unwrap();
        let body = response
            .stream
            .try_fold(Vec::new(), |mut body, chunk| async move {
                body.extend_from_slice(&chunk);
                Ok::<_, reqwest::Error>(body)
            })
            .await
            .unwrap();

        server.await.unwrap();
        restore_proxy_env(saved);

        assert_eq!(response.status, 200);
        assert_eq!(body, b"pong");
    }

    #[tokio::test]
    async fn relay_blocks_metadata_and_credential_urls_on_initial_request_and_redirect_hops() {
        let relay = StrmRelayHandler::new();

        for blocked in [
            "http://169.254.169.254/latest/meta-data/",
            "http://100.100.100.200/latest/meta-data/",
            "http://metadata.google.internal/computeMetadata/v1/",
            "http://user:pass@127.0.0.1:8080/movie.mkv",
        ] {
            let err = relay.relay(blocked, None, false).await.err().unwrap();
            assert!(
                matches!(err, MediaError::ValidationError(_)),
                "expected ValidationError for {blocked}, got {err:?}"
            );
        }

        // Redirect hop to cloud metadata IP must be blocked.
        let redirect_bad = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bad_addr = redirect_bad.local_addr().unwrap();
        let bad_server = tokio::spawn(async move {
            let (mut socket, _) = redirect_bad.accept().await.unwrap();
            let mut buf = [0_u8; 1024];
            let _ = socket.read(&mut buf).await;
            let _ = socket
                .write_all(
                    b"HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/latest/meta-data/\r\nContent-Length: 0\r\n\r\n",
                )
                .await;
        });
        assert!(
            relay
                .relay(&format!("http://{bad_addr}/movie.mkv"), None, false)
                .await
                .is_err(),
            "redirect to IMDS IP must fail"
        );
        bad_server.await.unwrap();

        // Legitimate LAN redirect hop succeeds.
        let target_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_addr = target_listener.local_addr().unwrap();
        let target_server = tokio::spawn(async move {
            let (mut socket, _) = target_listener.accept().await.unwrap();
            let mut buf = [0_u8; 1024];
            let _ = socket.read(&mut buf).await;
            let _ = socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: video/mp4\r\nContent-Length: 2\r\n\r\nok",
                )
                .await;
        });
        let redirect_ok = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ok_addr = redirect_ok.local_addr().unwrap();
        let ok_server = tokio::spawn(async move {
            let (mut socket, _) = redirect_ok.accept().await.unwrap();
            let mut buf = [0_u8; 1024];
            let _ = socket.read(&mut buf).await;
            let resp = format!(
                "HTTP/1.1 302 Found\r\nLocation: http://{target_addr}/signed.mp4\r\nContent-Length: 0\r\n\r\n"
            );
            let _ = socket.write_all(resp.as_bytes()).await;
        });
        let relayed = relay
            .relay(&format!("http://{ok_addr}/movie.mkv"), None, false)
            .await
            .unwrap();
        let bytes = relayed
            .stream
            .try_fold(Vec::new(), |mut acc, chunk| async move {
                acc.extend_from_slice(&chunk);
                Ok::<_, reqwest::Error>(acc)
            })
            .await
            .unwrap();
        ok_server.await.unwrap();
        target_server.await.unwrap();
        assert_eq!(relayed.status, 200);
        assert_eq!(bytes, b"ok");
    }

    #[test]
    fn remote_input_validation_and_protocol_whitelist_block_unsafe_schemes_and_imds() {
        assert_eq!(
            input_protocol_whitelist("/media/movie.mkv").ok(),
            Some("file,pipe")
        );
        assert_eq!(
            input_protocol_whitelist("https://cdn.example.com/movie.mkv?sign=1").ok(),
            Some("http,https,tcp,tls,crypto")
        );
        assert_eq!(
            input_protocol_whitelist("rtsp://camera.local/stream").ok(),
            Some("rtsp,rtp,tcp,udp,tls,crypto")
        );
        assert_eq!(
            input_protocol_whitelist("rtmp://live.example.com/app/key").ok(),
            Some("rtmp,rtmps,rtmpt,tcp,tls")
        );

        for rejected in [
            "file:///etc/passwd",
            "subfile://0,100,/etc/passwd",
            "concat://file:///etc/passwd",
            "data://text/plain;base64,SGVsbG8=",
            "ftp://example.com/movie.mkv",
            "http://169.254.169.254/latest/meta-data/",
            "http://[::ffff:169.254.169.254]/latest/meta-data/",
            "http://100.100.100.200/latest/meta-data/",
            "http://metadata.google.internal/computeMetadata/v1/",
            "https://user:pass@cdn.example.com/movie.mkv",
        ] {
            assert!(
                validate_remote_media_input(rejected).is_err(),
                "expected remote URL to be rejected: {rejected}"
            );
            assert!(
                input_protocol_whitelist(rejected).is_err(),
                "expected protocol whitelist check to reject: {rejected}"
            );
        }
    }

    #[test]
    fn metadata_blocking_dns_filter_rejects_imds_and_allows_lan_and_public_addrs() {
        let lan: std::net::SocketAddr = "192.168.1.50:0".parse().expect("valid addr");
        let public: std::net::SocketAddr = "1.1.1.1:0".parse().expect("valid addr");
        let imds_v4: std::net::SocketAddr = "169.254.169.254:0".parse().expect("valid addr");
        let imds_mapped: std::net::SocketAddr =
            "[::ffff:169.254.169.254]:0".parse().expect("valid addr");
        let imds_v6: std::net::SocketAddr = "[fd00:ec2::254]:0".parse().expect("valid addr");

        let ok = filter_resolved_metadata_addrs([lan, public]).expect("LAN/public allowed");
        assert_eq!(ok, vec![lan, public]);

        for blocked_set in [
            vec![imds_v4],
            vec![imds_mapped],
            vec![imds_v6],
            vec![public, imds_v4],
        ] {
            let err = filter_resolved_metadata_addrs(blocked_set)
                .expect_err("metadata DNS resolution must fail closed");
            assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
        }

        let empty_err = filter_resolved_metadata_addrs(std::iter::empty())
            .expect_err("empty DNS resolution must fail");
        assert_eq!(empty_err.kind(), std::io::ErrorKind::AddrNotAvailable);
    }

    fn save_proxy_env() -> Vec<(&'static str, Option<String>)> {
        crate::process::MEDIA_PROXY_ENV_VARS
            .into_iter()
            .map(|name| (name, std::env::var(name).ok()))
            .collect()
    }

    fn set_all_proxy_env(value: &str) {
        for name in crate::process::MEDIA_PROXY_ENV_VARS {
            // SAFETY: This test holds PROXY_ENV_LOCK and restores the process
            // environment before releasing it. Run this specific test with one
            // test thread when debugging proxy inheritance.
            unsafe {
                std::env::set_var(name, value);
            }
        }
    }

    fn restore_proxy_env(saved: Vec<(&'static str, Option<String>)>) {
        for (name, value) in saved {
            // SAFETY: This test holds PROXY_ENV_LOCK while restoring the proxy
            // environment variables it changed.
            unsafe {
                match value {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        }
    }
}
