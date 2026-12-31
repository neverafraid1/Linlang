//! Common HTTP destination policy for configured services and redirect targets.
use std::{net::IpAddr, str::FromStr};

pub const MAX_HTTP_REDIRECTS: usize = 10;

fn is_blocked_metadata_ipv4(v4: std::net::Ipv4Addr) -> bool {
    matches!(
        v4.octets(),
        [169, 254, 169, 254]
            | [169, 254, 170, 2]
            | [169, 254, 169, 253]
            | [169, 254, 169, 123]
            | [100, 100, 100, 200]
    )
}

fn is_blocked_metadata_ipv6(v6: std::net::Ipv6Addr) -> bool {
    let segs = v6.segments();
    if segs == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254]
        || segs == [0xfe80, 0, 0, 0, 0, 0, 0xa9fe, 0xa9fe]
    {
        return true;
    }
    if v6.to_ipv4_mapped().is_some_and(is_blocked_metadata_ipv4) {
        return true;
    }
    // Deprecated IPv4-compatible IPv6 form (`::a.b.c.d`) can still parse as
    // an IPv6 literal and reach IPv4 metadata services on dual-stack stacks.
    if segs[..6] == [0, 0, 0, 0, 0, 0] && (segs[6] != 0 || segs[7] > 1) {
        let embedded = std::net::Ipv4Addr::from((u32::from(segs[6]) << 16) | u32::from(segs[7]));
        if is_blocked_metadata_ipv4(embedded) {
            return true;
        }
    }
    // NAT64 well-known prefix (`64:ff9b::a.b.c.d`) can also route to IPv4 metadata endpoints.
    if segs[..6] == [0x0064, 0xff9b, 0, 0, 0, 0] {
        let embedded = std::net::Ipv4Addr::from((u32::from(segs[6]) << 16) | u32::from(segs[7]));
        if is_blocked_metadata_ipv4(embedded) {
            return true;
        }
    }
    false
}

/// Returns `true` when `ip` targets a well-known cloud instance metadata
/// endpoint (AWS/GCP/Azure/Alibaba/Tencent IMDS, including IPv4, IPv6,
/// IPv4-mapped IPv6, deprecated IPv4-compatible IPv6, and NAT64 well-known
/// prefix representations). Preserves ordinary LAN, private, CGNAT, and
/// public media origins.
pub fn is_blocked_metadata_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_metadata_ipv4(v4),
        IpAddr::V6(v6) => is_blocked_metadata_ipv6(v6),
    }
}

fn is_blocked_metadata_host(lower_host: &str) -> bool {
    matches!(
        lower_host,
        "metadata.google.internal"
            | "metadata.goog"
            | "instance-data"
            | "instance-data.ec2.internal"
            | "metadata.azure.internal"
            | "metadata.tencentyun.com"
            | "metadata.aliyuncs.com"
    )
}

pub fn validate_http_url(raw: &str) -> Result<url::Url, &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("is required");
    }
    let parsed = url::Url::parse(trimmed).map_err(|_| "must be a valid http:// or https:// URL")?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err("must use http:// or https://");
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("must not contain embedded credentials");
    }
    let Some(host) = parsed.host_str() else {
        return Err("must include a host");
    };
    let lower_host = host
        .trim_matches(['[', ']'])
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if is_blocked_metadata_host(&lower_host) {
        return Err("target host is not allowed");
    }
    if let Ok(ip) = IpAddr::from_str(&lower_host)
        && is_blocked_metadata_ip(ip)
    {
        return Err("target metadata IP is not allowed");
    }
    Ok(parsed)
}

/// Validate a redirect hop for server-side HTTP(S) fetches (STRM relay,
/// remote Content-Length HEAD probes). Blocks cloud metadata endpoints,
/// embedded credentials, non-HTTP(S) schemes, and redirect loops while
/// preserving authorized LAN media origins and signed public CDNs.
pub fn validate_http_redirect(url: &url::Url, previous_len: usize) -> Result<(), &'static str> {
    validate_http_redirect_url(url.as_str(), previous_len)
}

/// String-based redirect validator so callers using `reqwest::Url` do not rely
/// on identical `url` crate types across workspace crates.
pub fn validate_http_redirect_url(raw: &str, previous_len: usize) -> Result<(), &'static str> {
    if previous_len >= MAX_HTTP_REDIRECTS {
        return Err("exceeded maximum redirect count");
    }
    validate_http_url(raw).map(|_| ())
}

/// HTTP responses for which the caller can retry an idempotent operation.
pub fn transient_http_status(status: u16) -> bool {
    matches!(status, 408 | 429 | 500 | 502 | 503 | 504)
}

/// A connection error may also be an invalid certificate. Require a concrete I/O fault.
pub fn transient_network_cause(error: &dyn std::error::Error) -> bool {
    use std::io::ErrorKind;
    let mut cause = std::error::Error::source(error);
    while let Some(source) = cause {
        if let Some(io) = source.downcast_ref::<std::io::Error>() {
            return matches!(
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
            );
        }
        cause = source.source();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_http_url_blocks_cloud_metadata_and_embedded_credentials() {
        for blocked in [
            "http://169.254.169.254/latest/meta-data/",
            "http://169.254.170.2/v2/credentials",
            "http://100.100.100.200/latest/meta-data/",
            "http://[::ffff:169.254.169.254]/latest/meta-data/",
            "http://[::ffff:100.100.100.200]/latest/meta-data/",
            "http://[::169.254.169.254]/latest/meta-data/",
            "http://[fd00:ec2::254]/latest/meta-data/",
            "http://metadata.google.internal/computeMetadata/v1/",
            "http://metadata.google.internal./computeMetadata/v1/",
            "http://metadata.aliyuncs.com/latest/",
            "http://user:pass@192.168.1.10:5244/movie.mkv",
            "https://token@cdn.example.com/movie.mkv",
            "file:///etc/passwd",
            "ftp://example.com/movie.mkv",
        ] {
            assert!(
                validate_http_url(blocked).is_err(),
                "expected URL to be rejected: {blocked}"
            );
        }
    }

    #[test]
    fn validate_http_url_preserves_lan_media_origins_and_signed_cdns() {
        for allowed in [
            "http://127.0.0.1:5244/d/115/movie.mkv",
            "http://192.168.1.50:19798/static/movie.mkv",
            "http://10.0.0.10:5244/d/show.mkv",
            "http://100.64.0.12:5244/d/tailscale.mkv",
            "https://cdn.example.com/path/movie.mkv?sign=abc123&t=999",
        ] {
            let parsed = validate_http_url(allowed).expect("expected URL to be allowed");
            assert!(validate_http_redirect(&parsed, 0).is_ok());
            assert!(validate_http_redirect(&parsed, MAX_HTTP_REDIRECTS - 1).is_ok());
            assert!(validate_http_redirect(&parsed, MAX_HTTP_REDIRECTS).is_err());
        }
    }

    #[test]
    fn is_blocked_metadata_ip_blocks_cloud_imds_and_preserves_lan_and_public_ips() {
        for blocked in [
            "169.254.169.254",
            "169.254.170.2",
            "169.254.169.253",
            "169.254.169.123",
            "100.100.100.200",
            "fd00:ec2::254",
            "fe80::a9fe:a9fe",
            "::ffff:169.254.169.254",
            "::ffff:169.254.170.2",
            "::ffff:100.100.100.200",
            "::169.254.169.254",
            "64:ff9b::169.254.169.254",
        ] {
            let ip: IpAddr = blocked.parse().expect("valid test IP");
            assert!(
                is_blocked_metadata_ip(ip),
                "expected metadata IP to be blocked: {blocked}"
            );
        }

        for allowed in [
            "127.0.0.1",
            "::1",
            "192.168.1.50",
            "10.0.0.10",
            "172.16.0.5",
            "100.64.0.12",
            "169.254.1.1",
            "1.1.1.1",
            "8.8.8.8",
            "2606:4700:4700::1111",
            "::ffff:192.168.1.50",
        ] {
            let ip: IpAddr = allowed.parse().expect("valid test IP");
            assert!(
                !is_blocked_metadata_ip(ip),
                "expected normal LAN/public IP to be allowed: {allowed}"
            );
        }
    }
}
