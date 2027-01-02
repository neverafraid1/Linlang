//! Common HTTP destination policy for configured services and redirect targets.
use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    str::FromStr,
};

pub const MAX_HTTP_REDIRECTS: usize = 10;

/// Destination IP/hostname policy for outbound server-side metadata and artwork
/// HTTP requests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum OutboundPolicy {
    /// Public Internet destinations only (default for all production paths).
    #[default]
    PublicOnly,
    /// Explicit opt-in for local mock HTTP servers in tests: permits loopback
    /// destinations (`127.0.0.1`, `::1`, `localhost`) in addition to public
    /// addresses while still rejecting non-loopback private LAN, link-local,
    /// CGNAT, cloud metadata endpoints, embedded credentials, and non-HTTP(S)
    /// schemes.
    AllowLoopbackForTests,
}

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

fn is_public_ipv4(v4: Ipv4Addr) -> bool {
    let [a, b, c, _] = v4.octets();
    // 198.18.0.0/15 is intentionally preserved because transparent proxy tools
    // (Clash / Mihomo / Surge Fake-IP) map public domains into that range.
    !(a == 0
        || a == 10
        || a == 127
        || (a == 100 && (64..=127).contains(&b))
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 0 && c == 0)
        || (a == 192 && b == 0 && c == 2)
        || (a == 192 && b == 88 && c == 99)
        || (a == 192 && b == 168)
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || a >= 224)
}

fn is_public_ipv6(v6: Ipv6Addr) -> bool {
    if let Some(mapped) = v6.to_ipv4_mapped() {
        return is_public_ipv4(mapped);
    }
    if is_blocked_metadata_ipv6(v6) {
        return false;
    }
    let segs = v6.segments();
    // Reject deprecated IPv4-compatible (`::/96`), NAT64 (`64:ff9b::/96` and
    // `64:ff9b:1::/48`), and any space outside global unicast `2000::/3`.
    if segs[..6] == [0; 6] || (segs[0] == 0x0064 && segs[1] == 0xff9b) {
        return false;
    }
    if (segs[0] & 0xe000) != 0x2000 {
        return false;
    }
    // Exclude special-purpose allocations inside `2000::/3`: Teredo,
    // benchmarking, ORCHID/ORCHIDv2, documentation (`2001:db8::/32`,
    // `3fff::/20`), and deprecated 6to4 (`2002::/16`).
    !(segs[0] == 0x2002
        || (segs[0] == 0x2001
            && (segs[1] == 0x0000
                || segs[1] == 0x0db8
                || (segs[1] == 0x0002 && segs[2] == 0x0000)
                || (segs[1] & 0xfff0) == 0x0010
                || (segs[1] & 0xfff0) == 0x0020))
        || (segs[0] == 0x3fff && (segs[1] & 0xf000) == 0x0000))
}

/// Returns `true` when `ip` is publicly routable (or inside the Clash / Mihomo /
/// Surge Fake-IP `198.18.0.0/15` range), blocking loopback, RFC 1918 private,
/// link-local, CGNAT, cloud IMDS, multicast, reserved, IPv4-mapped private,
/// deprecated IPv4-compatible (`::/96`), and NAT64 (`64:ff9b::/96`) addresses.
pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_ipv4(v4),
        IpAddr::V6(v6) => is_public_ipv6(v6),
    }
}

fn is_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
    }
}

/// Returns `true` when `ip` satisfies `policy`.
pub fn is_allowed_outbound_ip(ip: IpAddr, policy: OutboundPolicy) -> bool {
    match policy {
        OutboundPolicy::PublicOnly => is_public_ip(ip),
        OutboundPolicy::AllowLoopbackForTests => is_public_ip(ip) || is_loopback_ip(ip),
    }
}

fn is_blocked_local_domain(lower_host: &str, allow_loopback: bool) -> bool {
    if lower_host.is_empty() {
        return true;
    }
    if lower_host == "localhost" || lower_host.ends_with(".localhost") {
        return !allow_loopback;
    }
    lower_host == "local"
        || lower_host.ends_with(".local")
        || lower_host == "internal"
        || lower_host.ends_with(".internal")
        || lower_host == "localdomain"
        || lower_host.ends_with(".localdomain")
        || !lower_host.contains('.')
}

/// Validate that `raw` is a safe public `http://` or `https://` URL: blocks
/// non-HTTP(S) schemes, embedded credentials, cloud IMDS endpoints,
/// `.localhost`/`.local`/`.internal`/single-label hostnames, and any non-public
/// literal IPv4/IPv6 address while preserving `198.18.0.0/15` Fake-IPs.
pub fn validate_public_http_url(raw: &str) -> Result<url::Url, &'static str> {
    validate_outbound_http_url(raw, OutboundPolicy::PublicOnly)
}

/// Validate an outbound HTTP(S) URL against `policy`.
pub fn validate_outbound_http_url(
    raw: &str,
    policy: OutboundPolicy,
) -> Result<url::Url, &'static str> {
    let parsed = validate_http_url(raw)?;
    if parsed.port_or_known_default().is_none() {
        return Err("must include a valid port");
    }
    match parsed.host() {
        Some(url::Host::Ipv4(v4)) => {
            if !is_allowed_outbound_ip(IpAddr::V4(v4), policy) {
                return Err("target IP address is not allowed");
            }
        }
        Some(url::Host::Ipv6(v6)) => {
            if !is_allowed_outbound_ip(IpAddr::V6(v6), policy) {
                return Err("target IP address is not allowed");
            }
        }
        Some(url::Host::Domain(domain)) => {
            let lower_host = domain.trim_end_matches('.').to_ascii_lowercase();
            let allow_loopback = policy == OutboundPolicy::AllowLoopbackForTests;
            if let Ok(ip) = IpAddr::from_str(&lower_host) {
                if !is_allowed_outbound_ip(ip, policy) {
                    return Err("target IP address is not allowed");
                }
            } else if is_blocked_local_domain(&lower_host, allow_loopback) {
                return Err("target host is not allowed");
            }
        }
        None => return Err("must include a host"),
    }
    Ok(parsed)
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

/// Filter resolved socket addresses for outbound server-side connections.
/// Fails closed with [`std::io::ErrorKind::PermissionDenied`] if any resolved
/// address targets a blocked cloud metadata IP, preserving ordinary LAN,
/// private, CloudDrive2, and public CDN addresses. Returns
/// [`std::io::ErrorKind::AddrNotAvailable`] if no addresses were resolved.
pub fn filter_non_metadata_addrs(
    addrs: impl IntoIterator<Item = std::net::SocketAddr>,
) -> std::io::Result<Vec<std::net::SocketAddr>> {
    let mut allowed = Vec::new();
    for addr in addrs {
        if is_blocked_metadata_ip(addr.ip()) {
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

/// Resolve `(host, port)` via OS DNS while failing closed with
/// [`std::io::ErrorKind::PermissionDenied`] whenever `host` is a cloud metadata
/// hostname/literal IP or any resolved address targets a cloud metadata IP.
pub async fn resolve_non_metadata_addrs(
    host: &str,
    port: u16,
) -> std::io::Result<Vec<std::net::SocketAddr>> {
    let bare_host = host.trim().trim_matches(['[', ']']);
    let lower_host = bare_host.trim_end_matches('.').to_ascii_lowercase();
    if lower_host.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            "DNS resolution returned no addresses",
        ));
    }
    if is_blocked_metadata_host(&lower_host)
        || IpAddr::from_str(&lower_host).is_ok_and(is_blocked_metadata_ip)
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "Cloud metadata host is not allowed",
        ));
    }
    let resolved = tokio::net::lookup_host((bare_host, port)).await?;
    filter_non_metadata_addrs(resolved)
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

    #[test]
    fn is_public_ip_blocks_private_special_and_transitional_ranges_while_preserving_fake_ip() {
        for blocked in [
            "0.0.0.0",
            "0.1.2.3",
            "10.0.0.1",
            "100.64.0.1",
            "100.100.100.200",
            "100.127.255.254",
            "127.0.0.1",
            "127.1.2.3",
            "169.254.1.1",
            "169.254.169.254",
            "172.16.0.1",
            "172.31.255.254",
            "192.0.0.1",
            "192.0.2.1",
            "192.88.99.1",
            "192.168.1.10",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "240.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::127.0.0.1",
            "::169.254.169.254",
            "::8.8.8.8",
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.1",
            "::ffff:192.168.1.1",
            "::ffff:169.254.169.254",
            "::ffff:100.64.0.1",
            "::ffff:0:1.1.1.1",
            "64:ff9b::169.254.169.254",
            "64:ff9b::1.1.1.1",
            "64:ff9b:1::1",
            "fc00::1",
            "fd00::1",
            "fd00:ec2::254",
            "fe80::1",
            "fe80::a9fe:a9fe",
            "fec0::1",
            "ff02::1",
            "2001:db8::1",
            "2001::1",
            "2001:2::1",
            "2001:10::1",
            "2001:20::1",
            "2002:7f00:1::1",
            "3fff::1",
        ] {
            let ip: IpAddr = blocked.parse().expect("valid test IP");
            assert!(
                !is_public_ip(ip),
                "expected non-public IP to be blocked: {blocked}"
            );
        }

        for allowed in [
            "1.1.1.1",
            "8.8.8.8",
            "100.63.255.254",
            "100.128.0.1",
            "172.15.255.254",
            "172.32.0.1",
            "198.18.0.1",
            "198.19.255.254",
            "::ffff:1.1.1.1",
            "::ffff:198.18.0.1",
            "2606:4700:4700::1111",
            "2001:4860:4860::8888",
            "2a00:1450:4001::64",
        ] {
            let ip: IpAddr = allowed.parse().expect("valid test IP");
            assert!(
                is_public_ip(ip),
                "expected public or Fake-IP address to be allowed: {allowed}"
            );
        }
    }

    #[test]
    fn validate_public_http_url_blocks_internal_hosts_credentials_and_non_public_ips() {
        for blocked in [
            "http://127.0.0.1/poster.jpg",
            "http://2130706433/poster.jpg",
            "http://0x7f000001/poster.jpg",
            "http://[::1]/poster.jpg",
            "http://[::ffff:127.0.0.1]/poster.jpg",
            "http://[::169.254.169.254]/latest/meta-data/",
            "http://[64:ff9b::169.254.169.254]/latest/meta-data/",
            "http://10.0.0.1/poster.jpg",
            "http://172.16.0.1/poster.jpg",
            "http://192.168.1.1/poster.jpg",
            "http://100.64.0.1/poster.jpg",
            "http://169.254.169.254/latest/meta-data/",
            "http://localhost/poster.jpg",
            "http://api.localhost/poster.jpg",
            "http://api.localhost./poster.jpg",
            "http://nas.local/poster.jpg",
            "http://metadata.google.internal/computeMetadata/v1/",
            "http://service.internal/poster.jpg",
            "http://postgres:5432/poster.jpg",
            "https://user:pass@image.tmdb.org/t/p/original/a.jpg",
            "file:///etc/passwd",
            "ftp://image.tmdb.org/a.jpg",
        ] {
            assert!(
                validate_public_http_url(blocked).is_err(),
                "expected public URL validator to reject: {blocked}"
            );
        }

        for allowed in [
            "https://image.tmdb.org/t/p/original/poster.jpg",
            "http://assets.fanart.tv/fanart/movies/1/movieposter/p.jpg",
            "https://1.1.1.1/poster.jpg",
            "http://198.18.0.1/poster.jpg",
            "https://[2606:4700:4700::1111]/poster.jpg",
        ] {
            assert!(
                validate_public_http_url(allowed).is_ok(),
                "expected public URL validator to allow: {allowed}"
            );
        }
    }

    #[test]
    fn allow_loopback_policy_permits_only_loopback_and_still_blocks_lan_and_imds() {
        for allowed in [
            "http://127.0.0.1:8080/poster.jpg",
            "http://[::1]:8080/poster.jpg",
            "http://localhost:8080/poster.jpg",
            "https://image.tmdb.org/poster.jpg",
        ] {
            assert!(
                validate_outbound_http_url(allowed, OutboundPolicy::AllowLoopbackForTests).is_ok(),
                "expected AllowLoopbackForTests to allow: {allowed}"
            );
        }
        for blocked in [
            "http://192.168.1.10/poster.jpg",
            "http://10.0.0.5/poster.jpg",
            "http://169.254.169.254/latest/meta-data/",
            "http://[fd00:ec2::254]/latest/meta-data/",
            "http://metadata.google.internal/",
            "http://nas.local/poster.jpg",
            "http://user:secret@127.0.0.1:8080/poster.jpg",
            "file:///etc/passwd",
        ] {
            assert!(
                validate_outbound_http_url(blocked, OutboundPolicy::AllowLoopbackForTests).is_err(),
                "expected AllowLoopbackForTests to still reject: {blocked}"
            );
        }
    }

    #[test]
    fn filter_non_metadata_addrs_fails_closed_on_metadata_and_empty_sets() {
        use std::io::ErrorKind;
        use std::net::SocketAddr;

        let empty_err = filter_non_metadata_addrs([]).expect_err("empty addr list must fail");
        assert_eq!(empty_err.kind(), ErrorKind::AddrNotAvailable);

        let lan: SocketAddr = "192.168.1.50:5244".parse().expect("valid LAN socket addr");
        let public: SocketAddr = "1.1.1.1:443".parse().expect("valid public socket addr");
        let imds: SocketAddr = "169.254.169.254:80"
            .parse()
            .expect("valid IMDS socket addr");
        let imds_v6: SocketAddr = "[fd00:ec2::254]:80".parse().expect("valid IPv6 IMDS addr");

        let allowed =
            filter_non_metadata_addrs([lan, public]).expect("LAN and public addrs must pass");
        assert_eq!(allowed, vec![lan, public]);

        for mixed in [vec![imds], vec![lan, imds], vec![public, imds_v6]] {
            let err =
                filter_non_metadata_addrs(mixed).expect_err("any metadata IP must fail closed");
            assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        }
    }

    #[tokio::test]
    async fn resolve_non_metadata_addrs_blocks_metadata_hosts_and_allows_non_metadata_literals() {
        use std::io::ErrorKind;

        for blocked_host in [
            "metadata.google.internal",
            "metadata.google.internal.",
            "METADATA.GOOG",
            "instance-data.ec2.internal",
            "metadata.aliyuncs.com",
            "169.254.169.254",
            "100.100.100.200",
            "[fd00:ec2::254]",
            "[::ffff:169.254.169.254]",
            "[64:ff9b::169.254.169.254]",
        ] {
            let err = resolve_non_metadata_addrs(blocked_host, 80)
                .await
                .expect_err("metadata host or IP must be rejected");
            assert_eq!(
                err.kind(),
                ErrorKind::PermissionDenied,
                "unexpected error kind for {blocked_host}: {err}"
            );
        }

        let empty_err = resolve_non_metadata_addrs("   ", 80)
            .await
            .expect_err("empty host must fail");
        assert_eq!(empty_err.kind(), ErrorKind::AddrNotAvailable);

        let v4 = resolve_non_metadata_addrs("127.0.0.1", 8080)
            .await
            .expect("loopback literal must resolve");
        assert_eq!(v4, vec!["127.0.0.1:8080".parse().expect("valid addr")]);

        let v6 = resolve_non_metadata_addrs("[::1]", 8080)
            .await
            .expect("bracketed IPv6 literal must resolve");
        assert_eq!(v6, vec!["[::1]:8080".parse().expect("valid addr")]);
    }
}
