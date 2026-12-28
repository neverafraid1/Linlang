//! Common HTTP destination policy for configured services and redirect targets.
use std::{net::IpAddr, str::FromStr};

fn is_blocked_metadata_ipv4(v4: std::net::Ipv4Addr) -> bool {
    let octets = v4.octets();
    octets == [169, 254, 169, 254] || octets == [169, 254, 170, 2]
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
    if lower_host == "metadata.google.internal" {
        return Err("target host is not allowed");
    }
    if let Ok(ip) = IpAddr::from_str(&lower_host) {
        let blocked = match ip {
            IpAddr::V4(v4) => is_blocked_metadata_ipv4(v4),
            IpAddr::V6(v6) => {
                v6.segments() == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254]
                    || v6.to_ipv4_mapped().is_some_and(is_blocked_metadata_ipv4)
            }
        };
        if blocked {
            return Err("target metadata IP is not allowed");
        }
    }
    Ok(parsed)
}
