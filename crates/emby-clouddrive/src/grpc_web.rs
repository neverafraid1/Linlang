//! gRPC-Web (`application/grpc-web+proto`) unary and streaming transport.

use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use reqwest::{Client, header};
use thiserror::Error;

use crate::proto::{ProtoDecode, ProtoEncode, ProtoError};

pub const DATA_FRAME_FLAG: u8 = 0x00;
pub const TRAILER_FRAME_FLAG: u8 = 0x80;
/// Cap any single gRPC-Web frame to 16 MiB to guard against corrupt/malicious lengths.
pub const MAX_GRPC_WEB_FRAME_BYTES: usize = 16 * 1024 * 1024;
/// Cap total response body bytes consumed by a single finite server-streaming RPC.
pub const MAX_FINITE_STREAM_BYTES: usize = 64 * 1024 * 1024;
/// Cap error response body bytes drained on non-2xx HTTP status responses.
const MAX_ERROR_BODY_PREVIEW_BYTES: usize = 256;
pub const UNARY_TIMEOUT: Duration = Duration::from_secs(30);
pub const STREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub const STREAM_HEADER_TIMEOUT: Duration = Duration::from_secs(15);
pub const TCP_KEEPALIVE: Duration = Duration::from_secs(30);

const GRPC_WEB_CONTENT_TYPE: &str = "application/grpc-web+proto";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum GrpcStatus {
    Ok = 0,
    Cancelled = 1,
    Unknown = 2,
    InvalidArgument = 3,
    DeadlineExceeded = 4,
    NotFound = 5,
    AlreadyExists = 6,
    PermissionDenied = 7,
    ResourceExhausted = 8,
    FailedPrecondition = 9,
    Aborted = 10,
    OutOfRange = 11,
    Unimplemented = 12,
    Internal = 13,
    Unavailable = 14,
    DataLoss = 15,
    Unauthenticated = 16,
}

impl GrpcStatus {
    pub fn from_code(code: i32) -> Self {
        match code {
            0 => Self::Ok,
            1 => Self::Cancelled,
            2 => Self::Unknown,
            3 => Self::InvalidArgument,
            4 => Self::DeadlineExceeded,
            5 => Self::NotFound,
            6 => Self::AlreadyExists,
            7 => Self::PermissionDenied,
            8 => Self::ResourceExhausted,
            9 => Self::FailedPrecondition,
            10 => Self::Aborted,
            11 => Self::OutOfRange,
            12 => Self::Unimplemented,
            13 => Self::Internal,
            14 => Self::Unavailable,
            15 => Self::DataLoss,
            16 => Self::Unauthenticated,
            _ => Self::Unknown,
        }
    }

    pub fn is_auth_failure(self) -> bool {
        matches!(self, Self::Unauthenticated | Self::PermissionDenied)
    }
}

#[derive(Debug, Error)]
pub enum GrpcWebError {
    #[error("invalid CloudDrive2 URL: {0}")]
    InvalidUrl(String),
    #[error("{0}")]
    InvalidMapping(String),
    #[error("HTTP transport error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("request timed out: {0}")]
    Timeout(String),
    #[error("HTTP status {status}: {body}")]
    HttpStatus { status: u16, body: String },
    #[error("gRPC {status:?}: {message}")]
    Grpc {
        status: GrpcStatus,
        message: String,
        /// A terminal error after a message cannot establish rejection
        /// before execution, even if the message itself was empty.
        saw_data_frame: bool,
    },
    #[error("gRPC-Web framing error: {0}")]
    Framing(String),
    #[error("gRPC-Web stream truncated: {0}")]
    StreamTruncated(String),
    #[error("protobuf decode error: {0}")]
    Proto(#[from] ProtoError),
}

impl GrpcWebError {
    /// Only retry failures with a concrete transport or overload signal.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Timeout(_) | Self::StreamTruncated(_) => true,
            Self::HttpStatus { status, .. } => matches!(status, 408 | 429 | 500 | 502 | 503 | 504),
            Self::Grpc { status, .. } => matches!(
                status,
                GrpcStatus::DeadlineExceeded
                    | GrpcStatus::ResourceExhausted
                    | GrpcStatus::Aborted
                    | GrpcStatus::Unavailable
            ),
            Self::Http(error) => transient_transport(error),
            Self::InvalidUrl(_) | Self::InvalidMapping(_) | Self::Framing(_) | Self::Proto(_) => {
                false
            }
        }
    }

    pub fn is_auth_failure(&self) -> bool {
        matches!(self, Self::Grpc { status, .. } if status.is_auth_failure())
    }
}

// This crate has no workspace dependencies. Keep the transport allowlist
// aligned with the shared outbound HTTP policy.
fn transient_transport(error: &reqwest::Error) -> bool {
    if error.is_builder() || error.is_redirect() {
        return false;
    }
    if error.is_timeout() {
        return true;
    }
    // reqwest 0.13.5 wraps chunked/streaming body disconnects from `Response::chunk()`
    // as `is_decode() == true`. Inspect the `source()` chain before rejecting decode
    // errors so transport disconnects classify as transient while TLS, auth, and
    // malformed-body errors stay permanent.
    transient_transport_cause(error)
}

fn is_permanent_tls_or_protocol_marker(lower: &str) -> bool {
    lower.contains("certificate")
        || lower.contains("invalid peer")
        || lower.contains("unknown issuer")
        || lower.contains("tls")
        || lower.contains("ssl")
        || lower.contains("handshake")
        || lower.contains("protocol_error")
        || lower.contains("compression_error")
        || lower.contains("invalid http")
        || lower.contains("header too large")
}

fn is_transient_dns_message(lower: &str) -> bool {
    lower.contains("temporary failure in name resolution")
        || lower.contains("eai_again")
        || lower.contains("lookup timed out")
        || lower.contains("dns error: try again")
        || (lower.contains("failed to lookup address information") && lower.contains("try again"))
}

fn is_transient_io_error(io: &std::io::Error) -> bool {
    use std::io::ErrorKind;
    if matches!(
        io.kind(),
        ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionRefused
            | ErrorKind::BrokenPipe
            | ErrorKind::TimedOut
            | ErrorKind::UnexpectedEof
            | ErrorKind::Interrupted
            | ErrorKind::WouldBlock
            | ErrorKind::NotConnected
    ) {
        return true;
    }
    let lower = io.to_string().to_ascii_lowercase();
    !is_permanent_tls_or_protocol_marker(&lower) && is_transient_dns_message(&lower)
}

fn is_transient_transport_leaf_message(lower: &str) -> bool {
    if is_permanent_tls_or_protocol_marker(lower) {
        return false;
    }
    matches!(
        lower,
        "connection closed before message completed"
            | "connection closed"
            | "channel closed"
            | "error shutting down connection"
    ) || lower.contains("connection closed before message completed")
        || lower.contains("connection reset")
        || lower.contains("broken pipe")
        || lower.contains("unexpected eof")
        || lower.contains("unexpected end of file")
        || lower.contains("goaway")
        || is_transient_dns_message(lower)
}

fn transient_transport_cause(root: &(dyn std::error::Error + 'static)) -> bool {
    let mut saw_transient = false;
    let mut cause = root.source();
    while let Some(source) = cause {
        let lower = source.to_string().to_ascii_lowercase();
        if is_permanent_tls_or_protocol_marker(&lower) {
            return false;
        }
        if let Some(io) = source.downcast_ref::<std::io::Error>() {
            if is_transient_io_error(io) {
                saw_transient = true;
            }
        } else if source.source().is_none() && is_transient_transport_leaf_message(&lower) {
            saw_transient = true;
        }
        cause = source.source();
    }
    saw_transient
}

/// Encode a single protobuf payload into a gRPC-Web 5-byte-prefixed data frame.
pub fn encode_data_frame(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(DATA_FRAME_FLAG);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// Parse all data and trailer frames from a complete gRPC-Web response body,
/// requiring an explicit, valid `grpc-status: 0` trailer frame.
#[cfg(test)]
pub fn parse_frames<T: ProtoDecode>(body: &[u8]) -> Result<Vec<T>, GrpcWebError> {
    let mut decoder = FiniteResponse::new(None);
    let mut messages = Vec::new();
    decoder.push(body, |message| {
        messages.push(message);
        Ok(())
    })?;
    decoder.finish()?;
    Ok(messages)
}

struct FiniteResponse {
    decoder: FrameDecoder,
    header_status: Option<GrpcStatus>,
    trailer: Option<Result<Option<GrpcStatus>, GrpcWebError>>,
}

impl FiniteResponse {
    fn new(status: Option<GrpcStatus>) -> Self {
        Self {
            decoder: FrameDecoder::new(MAX_GRPC_WEB_FRAME_BYTES),
            header_status: status,
            trailer: None,
        }
    }

    fn push<Rep: ProtoDecode>(
        &mut self,
        chunk: &[u8],
        mut on_message: impl FnMut(Rep) -> Result<(), GrpcWebError>,
    ) -> Result<(), GrpcWebError> {
        self.decoder.push(chunk);
        loop {
            let had_trailer = self.trailer.is_some();
            let mut parsed_trailer = None;
            let consumed = self.decoder.consume_next_frame(|frame| {
                if had_trailer {
                    return Err(GrpcWebError::Framing(
                        "unexpected frame after gRPC-Web trailer".into(),
                    ));
                }
                match frame {
                    BorrowedFrame::Data(bytes) => on_message(Rep::decode(bytes)?),
                    // Parse status directly from the borrowed trailer slice without
                    // allocating a String, while still waiting for EOF before returning
                    // a rejection so trailing frames after a trailer fail framing.
                    BorrowedFrame::Trailer {
                        raw,
                        saw_data_frame,
                    } => {
                        parsed_trailer = Some(trailer_status_bytes(raw, saw_data_frame));
                        Ok(())
                    }
                }
            })?;
            if let Some(status_result) = parsed_trailer {
                self.trailer = Some(status_result);
            }
            if consumed.is_none() {
                break;
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<(), GrpcWebError> {
        if self.decoder.has_trailing_bytes() {
            return Err(GrpcWebError::StreamTruncated(
                "truncated gRPC-Web frame".into(),
            ));
        }
        let status = match (self.header_status, self.trailer) {
            (Some(_), Some(_)) => {
                return Err(GrpcWebError::Framing(
                    "unexpected trailer after grpc-status header".into(),
                ));
            }
            (None, Some(trailer_result)) => trailer_result?,
            (header, None) => header,
        };
        if status != Some(GrpcStatus::Ok) {
            return Err(GrpcWebError::Framing(
                "missing gRPC-Web grpc-status trailer".into(),
            ));
        }
        Ok(())
    }
}

/// Parse an HTTP/1-style trailer block (`grpc-status:0\r\ngrpc-message:...`).
pub fn check_trailer_block(block: &str) -> Result<Option<GrpcStatus>, GrpcWebError> {
    trailer_status(block, false)
}

fn trailer_status_bytes(
    raw: &[u8],
    saw_data_frame: bool,
) -> Result<Option<GrpcStatus>, GrpcWebError> {
    match std::str::from_utf8(raw) {
        Ok(block) => trailer_status(block, saw_data_frame),
        Err(_) => trailer_status(&String::from_utf8_lossy(raw), saw_data_frame),
    }
}

fn trailer_status(block: &str, saw_data_frame: bool) -> Result<Option<GrpcStatus>, GrpcWebError> {
    let mut status: Option<&str> = None;
    let mut message: Option<&str> = None;

    for raw_line in block.split('\n') {
        let line = raw_line.trim_matches(|ch| ch == '\r' || ch == ' ');
        if line.is_empty() {
            continue;
        }
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim();
        let value = value.trim();
        if name.eq_ignore_ascii_case("grpc-status") {
            if status.replace(value).is_some() {
                return Err(GrpcWebError::Framing(
                    "duplicate grpc-status trailer".into(),
                ));
            }
        } else if name.eq_ignore_ascii_case("grpc-message") {
            message = Some(value);
        }
    }

    check_grpc_status_headers(status, message, saw_data_frame)
}

fn response_status(headers: &header::HeaderMap) -> Result<Option<GrpcStatus>, GrpcWebError> {
    if headers.get_all("grpc-status").iter().count() > 1 {
        return Err(GrpcWebError::Framing("duplicate grpc-status header".into()));
    }
    check_grpc_status_headers(
        header_str(headers, "grpc-status"),
        header_str(headers, "grpc-message"),
        false,
    )
}

fn check_grpc_status_headers(
    status: Option<&str>,
    message: Option<&str>,
    saw_data_frame: bool,
) -> Result<Option<GrpcStatus>, GrpcWebError> {
    let Some(raw_status) = status.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let Ok(code) = raw_status.parse::<i32>() else {
        return Err(GrpcWebError::Framing(format!(
            "invalid grpc-status header value: {raw_status}"
        )));
    };
    if code == 0 {
        return Ok(Some(GrpcStatus::Ok));
    }
    let decoded_message = match message {
        Some(raw) if !raw.is_empty() => urlencoding::decode(raw)
            .map(|cow| cow.into_owned())
            .unwrap_or_else(|_| raw.to_string()),
        _ => String::new(),
    };
    Err(GrpcWebError::Grpc {
        status: GrpcStatus::from_code(code),
        message: decoded_message,
        saw_data_frame,
    })
}

fn header_str<'a>(headers: &'a header::HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// Incremental gRPC-Web frame decoder for long-lived server-streaming responses.
#[derive(Debug, Default)]
pub struct FrameDecoder {
    buf: BytesMut,
    max_frame_bytes: usize,
    saw_data_frame: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum DecodedFrame {
    Data(Bytes),
    Trailer(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BorrowedFrame<'a> {
    Data(&'a [u8]),
    Trailer { raw: &'a [u8], saw_data_frame: bool },
}

impl FrameDecoder {
    pub fn new(max_frame_bytes: usize) -> Self {
        Self {
            buf: BytesMut::new(),
            max_frame_bytes,
            saw_data_frame: false,
        }
    }

    pub fn push(&mut self, chunk: &[u8]) {
        self.buf.extend_from_slice(chunk);
    }

    fn peek_frame_header(&self) -> Result<Option<(u8, usize)>, GrpcWebError> {
        if self.buf.len() < 5 {
            return Ok(None);
        }
        let flags = self.buf[0];
        if flags != DATA_FRAME_FLAG && flags != TRAILER_FRAME_FLAG {
            return Err(GrpcWebError::Framing(format!(
                "unsupported gRPC-Web frame flags: 0x{flags:02x}"
            )));
        }
        let length =
            u32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]) as usize;
        if length > self.max_frame_bytes {
            return Err(GrpcWebError::Framing(format!(
                "gRPC-Web frame length {length} exceeds maximum {}",
                self.max_frame_bytes
            )));
        }
        if self.buf.len() < 5 + length {
            return Ok(None);
        }
        Ok(Some((flags, length)))
    }

    /// Borrow the next complete frame payload directly from `self.buf` and
    /// advance the cursor in-place after `consume` finishes, keeping `BytesMut`
    /// uniquely owned so capacity is reclaimed without reallocation.
    pub fn consume_next_frame<R>(
        &mut self,
        consume: impl FnOnce(BorrowedFrame<'_>) -> Result<R, GrpcWebError>,
    ) -> Result<Option<R>, GrpcWebError> {
        let Some((flags, length)) = self.peek_frame_header()? else {
            return Ok(None);
        };
        let frame = if (flags & TRAILER_FRAME_FLAG) == TRAILER_FRAME_FLAG {
            BorrowedFrame::Trailer {
                raw: &self.buf[5..5 + length],
                saw_data_frame: self.saw_data_frame,
            }
        } else {
            self.saw_data_frame = true;
            BorrowedFrame::Data(&self.buf[5..5 + length])
        };
        let result = consume(frame);
        self.buf.advance(5 + length);
        result.map(Some)
    }

    pub fn next_frame(&mut self) -> Result<Option<DecodedFrame>, GrpcWebError> {
        self.consume_next_frame(|frame| match frame {
            BorrowedFrame::Data(slice) => Ok(DecodedFrame::Data(Bytes::copy_from_slice(slice))),
            BorrowedFrame::Trailer { raw, .. } => Ok(DecodedFrame::Trailer(
                String::from_utf8_lossy(raw).into_owned(),
            )),
        })
    }

    pub fn has_trailing_bytes(&self) -> bool {
        !self.buf.is_empty()
    }
}

/// An open server-streaming gRPC-Web response whose HTTP headers already
/// succeeded (HTTP 200 and no non-zero `grpc-status` header).
pub struct GrpcWebStream<T> {
    response: reqwest::Response,
    decoder: FrameDecoder,
    finished: bool,
    _marker: std::marker::PhantomData<T>,
}

impl<T: ProtoDecode> GrpcWebStream<T> {
    pub async fn next_message(&mut self) -> Result<Option<T>, GrpcWebError> {
        loop {
            if self.finished {
                return Ok(None);
            }
            let mut saw_trailer = false;
            if let Some(item) = self.decoder.consume_next_frame(|frame| match frame {
                BorrowedFrame::Data(bytes) => Ok(Some(T::decode(bytes)?)),
                BorrowedFrame::Trailer {
                    raw,
                    saw_data_frame,
                } => {
                    saw_trailer = true;
                    trailer_status_bytes(raw, saw_data_frame)?;
                    Ok(None)
                }
            })? {
                if saw_trailer {
                    self.finished = true;
                }
                return Ok(item);
            }
            match self.response.chunk().await? {
                Some(chunk) => self.decoder.push(&chunk),
                None => {
                    self.finished = true;
                    if self.decoder.has_trailing_bytes() {
                        return Err(GrpcWebError::StreamTruncated(
                            "gRPC-Web stream ended mid-frame".into(),
                        ));
                    }
                    return Ok(None);
                }
            }
        }
    }
}

fn filter_resolved_metadata_addrs(
    addrs: impl IntoIterator<Item = std::net::SocketAddr>,
) -> std::io::Result<Vec<std::net::SocketAddr>> {
    let mut allowed = Vec::new();
    for addr in addrs {
        if crate::config::is_blocked_metadata_ip(addr.ip()) {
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

#[derive(Debug, Clone, Copy, Default)]
struct MetadataBlockingDnsResolver;

impl reqwest::dns::Resolve for MetadataBlockingDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let lower_host = host
                .trim_matches(['[', ']'])
                .trim_end_matches('.')
                .to_ascii_lowercase();
            if crate::config::is_blocked_metadata_host(&lower_host) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "DNS resolution targeted a blocked cloud metadata host",
                )
                .into());
            }
            let resolved = tokio::net::lookup_host((host.as_str(), 0)).await?;
            let allowed = filter_resolved_metadata_addrs(resolved)?;
            let addrs: reqwest::dns::Addrs = Box::new(allowed.into_iter());
            Ok(addrs)
        })
    }
}

async fn read_error_body_preview(response: &mut reqwest::Response, limit: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(limit.min(MAX_ERROR_BODY_PREVIEW_BYTES));
    while buf.len() < limit {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let remaining = limit - buf.len();
                buf.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
            }
            Ok(None) | Err(_) => break,
        }
    }
    buf
}

fn non_success_http_status_error(
    service: &str,
    method: &str,
    status: reqwest::StatusCode,
    preview_bytes: usize,
) -> GrpcWebError {
    tracing::debug!(
        service,
        method,
        status = status.as_u16(),
        preview_bytes,
        "CloudDrive2 gRPC-Web request returned non-2xx HTTP status"
    );
    GrpcWebError::HttpStatus {
        status: status.as_u16(),
        body: status
            .canonical_reason()
            .unwrap_or("unexpected HTTP status")
            .to_string(),
    }
}

/// Shared pooled gRPC-Web channel backed by two `reqwest::Client`s:
/// - `unary_client`: bounded request timeout (`UNARY_TIMEOUT`).
/// - `stream_client`: `connect_timeout(STREAM_CONNECT_TIMEOUT)` with no total
///   body timeout so endless `PushMessage` streams stay alive indefinitely.
#[derive(Clone)]
pub struct GrpcWebChannel {
    base_url: String,
    unary_client: Client,
    stream_client: Client,
}

impl GrpcWebChannel {
    pub fn new(base_url: impl Into<String>) -> Result<Self, GrpcWebError> {
        let base_url = crate::config::CloudDriveConfig::normalize_endpoint(&base_url.into())
            .map_err(GrpcWebError::InvalidUrl)?;
        let resolver: Arc<dyn reqwest::dns::Resolve> = Arc::new(MetadataBlockingDnsResolver);
        let unary_client = Client::builder()
            .no_proxy()
            .dns_resolver(Arc::clone(&resolver))
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(STREAM_CONNECT_TIMEOUT)
            .tcp_keepalive(TCP_KEEPALIVE)
            .timeout(UNARY_TIMEOUT)
            .build()?;
        let stream_client = Client::builder()
            .no_proxy()
            .dns_resolver(resolver)
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(STREAM_CONNECT_TIMEOUT)
            .tcp_keepalive(TCP_KEEPALIVE)
            .build()?;

        Ok(Self {
            base_url,
            unary_client,
            stream_client,
        })
    }

    fn build_request<Req: ProtoEncode>(
        &self,
        client: &Client,
        service: &str,
        method: &str,
        request: &Req,
        bearer_token: Option<&str>,
    ) -> reqwest::RequestBuilder {
        let url = format!("{}/{}/{}", self.base_url, service, method);
        let framed = request.encode_framed();
        let mut req = client
            .post(url)
            .header(header::CONTENT_TYPE, GRPC_WEB_CONTENT_TYPE)
            .header(header::ACCEPT, GRPC_WEB_CONTENT_TYPE)
            .header("grpc-accept-encoding", "identity")
            .header("x-grpc-web", "1")
            .body(framed);
        if let Some(token) = bearer_token.filter(|t| !t.is_empty()) {
            req = req.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        req
    }

    pub async fn unary<Req, Rep>(
        &self,
        service: &str,
        method: &str,
        request: &Req,
        bearer_token: Option<&str>,
    ) -> Result<Rep, GrpcWebError>
    where
        Req: ProtoEncode,
        Rep: ProtoDecode,
    {
        let mut reply: Option<Rep> = None;
        self.server_stream_for_each(
            service,
            method,
            request,
            bearer_token,
            MAX_FINITE_STREAM_BYTES,
            |msg: Rep| {
                if reply.is_some() {
                    return Err(GrpcWebError::Framing(format!(
                        "{service}/{method} returned multiple messages for unary RPC."
                    )));
                }
                reply = Some(msg);
                Ok(())
            },
        )
        .await?;
        reply.ok_or_else(|| GrpcWebError::Grpc {
            status: GrpcStatus::Internal,
            message: format!("{service}/{method} returned no message."),
            saw_data_frame: false,
        })
    }

    /// Incrementally stream and decode a finite server-streaming RPC without
    /// buffering the entire HTTP body, enforcing both per-frame and cumulative
    /// response-size caps and requiring an explicit valid final `grpc-status`.
    pub async fn server_stream_for_each<Req, Rep, F>(
        &self,
        service: &str,
        method: &str,
        request: &Req,
        bearer_token: Option<&str>,
        max_total_bytes: usize,
        mut on_message: F,
    ) -> Result<(), GrpcWebError>
    where
        Req: ProtoEncode,
        Rep: ProtoDecode,
        F: FnMut(Rep) -> Result<(), GrpcWebError>,
    {
        let mut response = self
            .build_request(&self.unary_client, service, method, request, bearer_token)
            .send()
            .await?;

        let status = response.status();
        if !status.is_success() {
            let preview =
                read_error_body_preview(&mut response, MAX_ERROR_BODY_PREVIEW_BYTES).await;
            return Err(non_success_http_status_error(
                service,
                method,
                status,
                preview.len(),
            ));
        }

        // A nonzero status in headers is a trailers-only response. A body
        // contradicts that claim and must never authorize a resend.
        let header_status = match response_status(response.headers()) {
            Ok(status) => status,
            Err(error) => {
                if response.chunk().await?.is_some() {
                    return Err(GrpcWebError::Framing(
                        "unexpected body after gRPC error header".into(),
                    ));
                }
                return Err(error);
            }
        };
        let mut decoder = FiniteResponse::new(header_status);
        let mut total_bytes: usize = 0;
        while let Some(chunk) = response.chunk().await? {
            total_bytes = total_bytes.saturating_add(chunk.len());
            if total_bytes > max_total_bytes {
                return Err(GrpcWebError::Framing(format!(
                    "{service}/{method} response exceeded maximum {max_total_bytes} bytes"
                )));
            }
            decoder.push::<Rep>(&chunk, &mut on_message)?;
        }
        decoder.finish()
    }

    /// Open a streaming RPC and return ONLY after HTTP response headers succeed
    /// (`200 OK` and no failed `grpc-status` header) within [`STREAM_HEADER_TIMEOUT`].
    pub async fn open_stream<Req, Rep>(
        &self,
        service: &str,
        method: &str,
        request: &Req,
        bearer_token: Option<&str>,
    ) -> Result<GrpcWebStream<Rep>, GrpcWebError>
    where
        Req: ProtoEncode,
        Rep: ProtoDecode,
    {
        self.open_stream_with_header_timeout(
            service,
            method,
            request,
            bearer_token,
            STREAM_HEADER_TIMEOUT,
        )
        .await
    }

    pub async fn open_stream_with_header_timeout<Req, Rep>(
        &self,
        service: &str,
        method: &str,
        request: &Req,
        bearer_token: Option<&str>,
        header_timeout: Duration,
    ) -> Result<GrpcWebStream<Rep>, GrpcWebError>
    where
        Req: ProtoEncode,
        Rep: ProtoDecode,
    {
        let mut response = tokio::time::timeout(
            header_timeout,
            self.build_request(&self.stream_client, service, method, request, bearer_token)
                .send(),
        )
        .await
        .map_err(|_| {
            GrpcWebError::Timeout(format!(
                "timed out waiting for {service}/{method} response headers"
            ))
        })??;

        let header_status = response_status(response.headers())?;

        let status = response.status();
        if !status.is_success() {
            let preview = tokio::time::timeout(
                header_timeout,
                read_error_body_preview(&mut response, MAX_ERROR_BODY_PREVIEW_BYTES),
            )
            .await
            .unwrap_or_default();
            return Err(non_success_http_status_error(
                service,
                method,
                status,
                preview.len(),
            ));
        }

        Ok(GrpcWebStream {
            response,
            decoder: FrameDecoder::new(MAX_GRPC_WEB_FRAME_BYTES),
            finished: header_status == Some(GrpcStatus::Ok),
            _marker: std::marker::PhantomData,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{CloudDriveSystemInfo, ProtoWriter};

    #[test]
    fn retry_policy_rejects_permission_protocol_and_unknown_errors() {
        for code in 0..=17 {
            let error = GrpcWebError::Grpc {
                status: GrpcStatus::from_code(code),
                message: String::new(),
                saw_data_frame: false,
            };
            assert_eq!(error.is_transient(), matches!(code, 4 | 8 | 10 | 14));
        }
        for status in 400..600 {
            let error = GrpcWebError::HttpStatus {
                status,
                body: String::new(),
            };
            assert_eq!(
                error.is_transient(),
                matches!(status, 408 | 429 | 500 | 502 | 503 | 504)
            );
        }
        assert!(!GrpcWebError::Framing("missing trailer".into()).is_transient());
        assert!(GrpcWebError::StreamTruncated("half frame".into()).is_transient());
        assert!(
            !GrpcWebError::Grpc {
                status: GrpcStatus::Cancelled,
                message: "cancelled".into(),
                saw_data_frame: false,
            }
            .is_transient()
        );
    }

    #[test]
    fn transient_transport_cause_walks_source_chain_and_rejects_tls_and_permanent_errors() {
        use std::fmt;

        #[derive(Debug)]
        struct Wrapper {
            msg: String,
            inner: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
        }
        impl fmt::Display for Wrapper {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.msg)
            }
        }
        impl std::error::Error for Wrapper {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                self.inner
                    .as_deref()
                    .map(|e| e as &(dyn std::error::Error + 'static))
            }
        }

        let wrap = |msg: &str, inner: Option<Box<dyn std::error::Error + Send + Sync>>| Wrapper {
            msg: msg.to_string(),
            inner,
        };

        for kind in [
            std::io::ErrorKind::ConnectionReset,
            std::io::ErrorKind::BrokenPipe,
            std::io::ErrorKind::UnexpectedEof,
            std::io::ErrorKind::ConnectionAborted,
            std::io::ErrorKind::TimedOut,
        ] {
            let err = wrap(
                "error decoding response body",
                Some(Box::new(wrap(
                    "error reading a body from connection",
                    Some(Box::new(std::io::Error::new(kind, "peer disconnect"))),
                ))),
            );
            assert!(
                transient_transport_cause(&err),
                "expected {kind:?} in source chain to classify as transient"
            );
        }

        // hyper::Error(IncompleteMessage) / Closed leaf without underlying io::Error
        for leaf in [
            "connection closed before message completed",
            "connection closed",
            "channel closed",
        ] {
            let err = wrap(
                "error decoding response body",
                Some(Box::new(wrap(
                    "error reading a body from connection",
                    Some(Box::new(wrap(leaf, None))),
                ))),
            );
            assert!(
                transient_transport_cause(&err),
                "expected hyper leaf `{leaf}` to classify as transient"
            );
        }

        // Transient DNS error (`EAI_AGAIN`)
        let temp_dns = wrap(
            "dns error",
            Some(Box::new(std::io::Error::other(
                "failed to lookup address information: Temporary failure in name resolution",
            ))),
        );
        assert!(transient_transport_cause(&temp_dns));

        // Permanent errors must remain non-transient: TLS/cert, NXDOMAIN, permission, malformed HTTP, JSON decode.
        for permanent in [
            wrap(
                "error sending request",
                Some(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "invalid peer certificate: UnknownIssuer",
                ))),
            ),
            wrap(
                "error decoding response body",
                Some(Box::new(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "tls handshake failed",
                ))),
            ),
            wrap(
                "dns error",
                Some(Box::new(std::io::Error::other(
                    "failed to lookup address information: Name or service not known",
                ))),
            ),
            wrap(
                "error decoding response body",
                Some(Box::new(wrap("expected value at line 1 column 1", None))),
            ),
            wrap(
                "error reading a body from connection",
                Some(Box::new(wrap("invalid HTTP header parsed", None))),
            ),
            wrap(
                "io error",
                Some(Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "permission denied",
                ))),
            ),
        ] {
            assert!(
                !transient_transport_cause(&permanent),
                "expected permanent error `{permanent}` to be non-transient"
            );
        }
    }

    #[tokio::test]
    async fn push_stream_premature_chunked_eof_and_half_frame_are_transient_while_bad_flags_are_permanent()
     {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // 1. Abrupt TCP close mid-chunked body (no terminating 0\r\n\r\n chunk):
        //    reqwest 0.13.5 returns an `is_decode()` error wrapping hyper IncompleteMessage.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/grpc-web+proto\r\nTransfer-Encoding: chunked\r\n\r\n",
                    )
                    .await;
                let _ = socket.flush().await;
                drop(socket);
            }
        });

        let channel = GrpcWebChannel::new(format!("http://{addr}")).unwrap();
        let mut stream = channel
            .open_stream::<crate::proto::EmptyRequest, crate::proto::CloudDrivePushMessage>(
                "clouddrive.CloudDriveFileSrv",
                "PushMessage",
                &crate::proto::EmptyRequest,
                None,
            )
            .await
            .unwrap();
        let err = stream.next_message().await.unwrap_err();
        assert!(
            err.is_transient(),
            "abrupt chunked body disconnect must classify as transient: {err:?}"
        );
        server.await.unwrap();

        // 2. Clean chunked EOF mid-gRPC-Web frame -> StreamTruncated (transient).
        let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let server2 = tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener2.accept().await {
                let mut buf = [0u8; 1024];
                let _ = socket.read(&mut buf).await;
                // 3-byte chunk containing only part of a 5-byte frame header, followed by clean chunked terminator.
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/grpc-web+proto\r\nTransfer-Encoding: chunked\r\n\r\n3\r\n\x00\x00\x00\r\n0\r\n\r\n",
                    )
                    .await;
                let _ = socket.flush().await;
            }
        });
        let channel2 = GrpcWebChannel::new(format!("http://{addr2}")).unwrap();
        let mut stream2 = channel2
            .open_stream::<crate::proto::EmptyRequest, crate::proto::CloudDrivePushMessage>(
                "clouddrive.CloudDriveFileSrv",
                "PushMessage",
                &crate::proto::EmptyRequest,
                None,
            )
            .await
            .unwrap();
        let err2 = stream2.next_message().await.unwrap_err();
        assert!(
            matches!(err2, GrpcWebError::StreamTruncated(_)) && err2.is_transient(),
            "mid-frame stream EOF must return transient StreamTruncated: {err2:?}"
        );
        server2.await.unwrap();

        // 3. Malformed frame flags remain permanent Framing error.
        let mut dec = FrameDecoder::new(1024);
        dec.push(&[0x42, 0, 0, 0, 0]);
        let err3 = dec.next_frame().unwrap_err();
        assert!(matches!(err3, GrpcWebError::Framing(_)) && !err3.is_transient());
    }

    fn make_trailer_frame(trailers: &str) -> Vec<u8> {
        let bytes = trailers.as_bytes();
        let mut out = Vec::with_capacity(5 + bytes.len());
        out.push(TRAILER_FRAME_FLAG);
        out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        out.extend_from_slice(bytes);
        out
    }

    #[test]
    fn encodes_and_parses_data_and_ok_trailer_frames() {
        let mut w = ProtoWriter::new();
        w.write_bool(1, true);
        w.write_string(2, "tester");
        w.write_bool(3, true);
        let payload = w.into_bytes();

        let mut body = encode_data_frame(&payload);
        body.extend_from_slice(&make_trailer_frame("grpc-status:0\r\n"));

        let parsed: Vec<CloudDriveSystemInfo> = parse_frames(&body).unwrap();
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].user_name, "tester");
    }

    #[test]
    fn parses_percent_encoded_grpc_error_from_trailer() {
        let mut body = Vec::new();
        body.extend_from_slice(&make_trailer_frame(
            "grpc-status:16\r\ngrpc-message:Invalid%20token%21\r\n",
        ));

        let err = parse_frames::<CloudDriveSystemInfo>(&body).unwrap_err();
        assert!(err.is_auth_failure());
        match err {
            GrpcWebError::Grpc {
                status,
                message,
                saw_data_frame,
            } => {
                assert!(!saw_data_frame);
                assert_eq!(status, GrpcStatus::Unauthenticated);
                assert_eq!(message, "Invalid token!");
            }
            other => panic!("expected Grpc error, got {other:?}"),
        }
    }

    #[test]
    fn empty_message_still_counts_before_unauthenticated_in_a_later_chunk()
    -> Result<(), GrpcWebError> {
        let mut response = FiniteResponse::new(None);
        response.push(&encode_data_frame(&[]), |_: CloudDriveSystemInfo| Ok(()))?;
        response.push(
            &make_trailer_frame("grpc-status:16\r\n"),
            |_: CloudDriveSystemInfo| Ok(()),
        )?;
        assert!(matches!(
            response.finish(),
            Err(GrpcWebError::Grpc {
                status: GrpcStatus::Unauthenticated,
                saw_data_frame: true,
                ..
            })
        ));
        Ok(())
    }

    #[test]
    fn contradictory_statuses_and_frames_after_a_rejection_are_framing_errors() {
        let rejection = make_trailer_frame("grpc-status:16\r\n");
        for body in [
            make_trailer_frame("grpc-status:0\r\ngrpc-status:16\r\n"),
            [make_trailer_frame("grpc-status:0\r\n"), rejection.clone()].concat(),
            [rejection, encode_data_frame(&[])].concat(),
        ] {
            assert!(matches!(
                parse_frames::<CloudDriveSystemInfo>(&body),
                Err(GrpcWebError::Framing(_))
            ));
        }
    }

    #[test]
    fn frame_decoder_handles_arbitrary_chunk_splits_and_enforces_max_size() {
        let frame1 = encode_data_frame(b"hello");
        let frame2 = make_trailer_frame("grpc-status:0\r\n");
        let mut wire = Vec::new();
        wire.extend_from_slice(&frame1);
        wire.extend_from_slice(&frame2);

        let mut dec = FrameDecoder::new(1024);
        let mut frames = Vec::new();
        for chunk in wire.chunks(2) {
            dec.push(chunk);
            while let Some(frame) = dec.next_frame().unwrap() {
                frames.push(frame);
            }
        }
        assert_eq!(
            frames,
            vec![
                DecodedFrame::Data(Bytes::from_static(b"hello")),
                DecodedFrame::Trailer("grpc-status:0\r\n".to_string()),
            ]
        );
        assert!(!dec.has_trailing_bytes());

        // Frame larger than limit is rejected immediately before allocation.
        let mut oversized = FrameDecoder::new(64);
        let mut bad_header = [0u8; 5];
        bad_header[0] = DATA_FRAME_FLAG;
        bad_header[1..5].copy_from_slice(&(65u32).to_be_bytes());
        oversized.push(&bad_header);
        assert!(matches!(
            oversized.next_frame(),
            Err(GrpcWebError::Framing(_))
        ));

        // Borrowed frame consumption keeps BytesMut uniquely owned so capacity
        // is reused in-place across multi-frame chunks without reallocation.
        let multi = [
            encode_data_frame(b"first-frame"),
            encode_data_frame(b"second-frame"),
        ]
        .concat();
        let mut inplace = FrameDecoder::new(1024);
        inplace.push(&multi);
        let cap_before = inplace.buf.capacity();
        let ptr_before = inplace.buf.as_ptr();
        for expected in [&b"first-frame"[..], &b"second-frame"[..]] {
            let got = inplace
                .consume_next_frame(|frame| match frame {
                    BorrowedFrame::Data(slice) => Ok(slice.to_vec()),
                    BorrowedFrame::Trailer { .. } => panic!("expected data frame"),
                })
                .unwrap()
                .unwrap();
            assert_eq!(got, expected);
        }
        assert!(!inplace.has_trailing_bytes());
        inplace.push(&multi);
        assert_eq!(inplace.buf.capacity(), cap_before);
        assert_eq!(inplace.buf.as_ptr(), ptr_before);
    }

    #[test]
    fn parse_frames_rejects_missing_or_malformed_grpc_status() {
        // Empty body without any grpc-status trailer must fail.
        assert!(matches!(
            parse_frames::<CloudDriveSystemInfo>(&[]),
            Err(GrpcWebError::Framing(_))
        ));

        // Data frame without trailing grpc-status must fail.
        let mut w = ProtoWriter::new();
        w.write_bool(1, true);
        let data_only = encode_data_frame(&w.into_bytes());
        assert!(matches!(
            parse_frames::<CloudDriveSystemInfo>(&data_only),
            Err(GrpcWebError::Framing(_))
        ));

        // Non-integer grpc-status must fail.
        let bad_status = make_trailer_frame("grpc-status:not-a-number\r\n");
        assert!(matches!(
            parse_frames::<CloudDriveSystemInfo>(&bad_status),
            Err(GrpcWebError::Framing(_))
        ));
    }

    #[tokio::test]
    async fn open_stream_times_out_when_server_stalls_before_headers() {
        let state = crate::test_mock::MockState::new();
        state.push_header_pause.arm();
        let server = crate::test_mock::MockServer::start(state).await;
        let channel = GrpcWebChannel::new(&server.url).unwrap();
        let err = channel
            .open_stream_with_header_timeout::<crate::proto::EmptyRequest, crate::proto::CloudDrivePushMessage>(
                "clouddrive.CloudDriveFileSrv",
                "PushMessage",
                &crate::proto::EmptyRequest,
                Some("valid-api-token"),
                Duration::from_millis(50),
            )
            .await
            .err()
            .expect("stalled headers must time out");
        assert!(matches!(err, GrpcWebError::Timeout(_)), "got {err:?}");
    }

    #[test]
    fn frame_decoder_rejects_compressed_and_reserved_flag_bits() {
        for raw in [
            vec![0x01, 0x00, 0x00, 0x00, 0x02, 0x1f, 0x8b],
            vec![0x81, 0x00, 0x00, 0x00, 0x02, 0x1f, 0x8b],
            vec![0x42, 0x00, 0x00, 0x00, 0x00],
        ] {
            let mut dec = FrameDecoder::new(1024);
            dec.push(&raw);
            assert!(
                matches!(dec.next_frame(), Err(GrpcWebError::Framing(_))),
                "invalid gRPC-Web flags 0x{:02x} must fail framing validation",
                raw[0]
            );
        }
    }

    #[tokio::test]
    async fn grpc_web_channel_does_not_follow_http_redirects() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let capture_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let capture_addr = capture_listener.local_addr().unwrap();
        let captured = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let captured_flag = std::sync::Arc::clone(&captured);
        let capture_task = tokio::spawn(async move {
            if let Ok((mut stream, _)) = capture_listener.accept().await {
                captured_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                let mut buf = [0u8; 512];
                let _ = stream.read(&mut buf).await;
                let _ = stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        });

        let redirect_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redirect_addr = redirect_listener.local_addr().unwrap();
        let redirect_task = tokio::spawn(async move {
            if let Ok((mut stream, _)) = redirect_listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{capture_addr}/steal\r\nContent-Length: 0\r\n\r\n"
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let channel = GrpcWebChannel::new(format!("http://{redirect_addr}")).unwrap();
        let err = channel
            .unary::<crate::proto::EmptyRequest, crate::proto::CloudDriveSystemInfo>(
                "clouddrive.CloudDriveFileSrv",
                "GetSystemInfo",
                &crate::proto::EmptyRequest,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, GrpcWebError::HttpStatus { status: 307, .. }),
            "redirect must fail immediately with HttpStatus(307), got {err:?}"
        );
        assert!(
            !captured.load(std::sync::atomic::Ordering::SeqCst),
            "gRPC-Web client must NEVER follow redirects or replay POST body cross-origin"
        );
        redirect_task.abort();
        capture_task.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grpc_web_channel_ignores_environment_http_proxy() {
        static PROXY_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        const VARS: [&str; 6] = [
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
        ];

        let _guard = PROXY_LOCK.lock().await;
        let saved: Vec<_> = VARS.iter().map(|&k| (k, std::env::var(k).ok())).collect();
        for key in VARS {
            // SAFETY: serialized by PROXY_LOCK and restored before release.
            unsafe {
                std::env::set_var(key, "http://127.0.0.1:9");
            }
        }

        let state = crate::test_mock::MockState::new();
        let server = crate::test_mock::MockServer::start(state).await;
        let channel = GrpcWebChannel::new(&server.url).unwrap();
        let sys = channel
            .unary::<crate::proto::EmptyRequest, crate::proto::CloudDriveSystemInfo>(
                "clouddrive.CloudDriveFileSrv",
                "GetSystemInfo",
                &crate::proto::EmptyRequest,
                None,
            )
            .await;

        for (key, value) in saved {
            // SAFETY: serialized by PROXY_LOCK.
            unsafe {
                match value {
                    Some(v) => std::env::set_var(key, v),
                    None => std::env::remove_var(key),
                }
            }
        }

        assert!(
            sys.is_ok(),
            "GrpcWebChannel must ignore HTTP_PROXY env vars: {sys:?}"
        );
    }

    #[test]
    fn dns_resolver_blocks_cloud_metadata_ips_and_allows_local_and_public() {
        use std::net::{IpAddr, SocketAddr};

        for blocked in [
            "169.254.169.254",
            "169.254.170.2",
            "169.254.169.253",
            "169.254.169.123",
            "100.100.100.200",
            "fd00:ec2::254",
            "fe80::a9fe:a9fe",
            "::ffff:169.254.169.254",
            "::169.254.169.254",
            "64:ff9b::169.254.169.254",
        ] {
            let addr = SocketAddr::new(blocked.parse::<IpAddr>().unwrap(), 19798);
            let err = filter_resolved_metadata_addrs([addr]).unwrap_err();
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::PermissionDenied,
                "{blocked}"
            );
        }

        // Mixed list containing both safe and metadata IPs must fail closed.
        let mixed = [
            SocketAddr::new("127.0.0.1".parse().unwrap(), 19798),
            SocketAddr::new("169.254.169.254".parse().unwrap(), 19798),
        ];
        assert_eq!(
            filter_resolved_metadata_addrs(mixed).unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            filter_resolved_metadata_addrs(std::iter::empty())
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::AddrNotAvailable
        );

        let allowed = [
            SocketAddr::new("127.0.0.1".parse().unwrap(), 19798),
            SocketAddr::new("::1".parse().unwrap(), 19798),
            SocketAddr::new("192.168.1.50".parse().unwrap(), 19798),
            SocketAddr::new("1.1.1.1".parse().unwrap(), 443),
        ];
        assert_eq!(filter_resolved_metadata_addrs(allowed).unwrap(), allowed);
    }

    #[tokio::test]
    async fn non_2xx_error_reads_bounded_body_without_echoing_sensitive_payload() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = socket.read(&mut buf).await;
                    let secret_body = format!("upstream-secret-token:{}", "x".repeat(512));
                    let resp = format!(
                        "HTTP/1.1 502 Bad Gateway\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{secret_body}\r\n",
                        secret_body.len()
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                    let _ = socket.flush().await;
                    // Intentionally withhold the terminating chunk until the client closes.
                    let _ = socket.read(&mut [0u8; 1]).await;
                });
            }
        });

        let channel = GrpcWebChannel::new(format!("http://{addr}")).unwrap();
        let unary_err = tokio::time::timeout(
            Duration::from_secs(3),
            channel.unary::<crate::proto::EmptyRequest, crate::proto::CloudDriveSystemInfo>(
                "clouddrive.CloudDriveFileSrv",
                "GetSystemInfo",
                &crate::proto::EmptyRequest,
                None,
            ),
        )
        .await
        .expect("unary non-2xx error must stop reading after 256 bytes instead of stalling")
        .unwrap_err();
        assert!(matches!(
            unary_err,
            GrpcWebError::HttpStatus { status: 502, .. }
        ));
        assert!(!unary_err.to_string().contains("upstream-secret-token"));

        let stream_err = tokio::time::timeout(
            Duration::from_secs(3),
            channel.open_stream::<crate::proto::EmptyRequest, crate::proto::CloudDrivePushMessage>(
                "clouddrive.CloudDriveFileSrv",
                "PushMessage",
                &crate::proto::EmptyRequest,
                None,
            ),
        )
        .await
        .expect("stream non-2xx error must stop reading after 256 bytes instead of stalling")
        .err()
        .expect("expected HTTP 502 error");
        assert!(matches!(
            stream_err,
            GrpcWebError::HttpStatus { status: 502, .. }
        ));
        assert!(!stream_err.to_string().contains("upstream-secret-token"));

        server.abort();
    }
}
