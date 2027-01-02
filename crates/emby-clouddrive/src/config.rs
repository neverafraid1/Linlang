//! Persisted CloudDrive2 integration configuration.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use serde::{Deserialize, Serialize};

fn is_blocked_metadata_ipv4(v4: Ipv4Addr) -> bool {
    matches!(
        v4.octets(),
        [169, 254, 169, 254]
            | [169, 254, 170, 2]
            | [169, 254, 169, 253]
            | [169, 254, 169, 123]
            | [100, 100, 100, 200]
    )
}

fn is_blocked_metadata_ipv6(v6: Ipv6Addr) -> bool {
    let segs = v6.segments();
    if segs == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254]
        || segs == [0xfe80, 0, 0, 0, 0, 0, 0xa9fe, 0xa9fe]
    {
        return true;
    }
    if v6.to_ipv4_mapped().is_some_and(is_blocked_metadata_ipv4) {
        return true;
    }
    // Deprecated IPv4-compatible IPv6 form (`::a.b.c.d`).
    if segs[..6] == [0, 0, 0, 0, 0, 0] && (segs[6] != 0 || segs[7] > 1) {
        let embedded = Ipv4Addr::from((u32::from(segs[6]) << 16) | u32::from(segs[7]));
        if is_blocked_metadata_ipv4(embedded) {
            return true;
        }
    }
    // NAT64 well-known prefix (`64:ff9b::a.b.c.d`).
    if segs[..6] == [0x0064, 0xff9b, 0, 0, 0, 0] {
        let embedded = Ipv4Addr::from((u32::from(segs[6]) << 16) | u32::from(segs[7]));
        if is_blocked_metadata_ipv4(embedded) {
            return true;
        }
    }
    false
}

/// Returns `true` when `ip` targets a well-known cloud instance metadata
/// endpoint (AWS/GCP/Azure/Alibaba/Tencent IMDS), preserving ordinary LAN,
/// loopback, CGNAT, and public endpoints.
pub(crate) fn is_blocked_metadata_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_metadata_ipv4(v4),
        IpAddr::V6(v6) => is_blocked_metadata_ipv6(v6),
    }
}

pub(crate) fn is_blocked_metadata_host(lower_host: &str) -> bool {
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

/// Key in PostgreSQL `server_settings` storing the JSON-encoded [`CloudDriveConfig`].
pub const CLOUDDRIVE_SETTING_KEY: &str = "linlang_clouddrive_v1";

pub const DEFAULT_PREFETCH_HEAD_MEGABYTES: i32 = 32;
pub const MIN_PREFETCH_HEAD_MEGABYTES: i32 = 1;
pub const MAX_PREFETCH_HEAD_MEGABYTES: i32 = 256;

/// CloudDrive2 connection, sync, and playback-prefetch settings.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default, deny_unknown_fields)]
pub struct CloudDriveConfig {
    /// CloudDrive2 HTTP/HTTPS base URL, e.g. `http://127.0.0.1:19798`.
    /// Empty disables background monitoring and client calls gracefully.
    pub cloud_drive_url: String,
    /// Preferred CloudDrive2 API token (Bearer token).
    pub api_token: String,
    /// Optional CloudDrive2 account username (fallback when `api_token` is empty).
    pub username: String,
    /// Optional CloudDrive2 account password (fallback when `api_token` is empty).
    pub password: String,
    /// Subscribe to CloudDrive2 file-system change push messages and trigger library updates.
    pub enable_library_refresh: bool,
    /// Warm head/tail on playback start, warm next video at >= 90%, and close reader on stop.
    pub enable_playback_prefetch: bool,
    /// Megabytes prefetched from the start of a file (clamped to `1..=256`, default `32`).
    pub prefetch_head_megabytes: i32,
    /// Multi-line prefix overrides: `<clouddrive_prefix>=><server_prefix>` per line.
    pub path_prefix_overrides: String,
}

impl std::fmt::Debug for CloudDriveConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CloudDriveConfig")
            .field("cloud_drive_url", &self.redacted_url())
            .field(
                "api_token",
                &if self.api_token.is_empty() { "" } else { "***" },
            )
            .field("username", &self.username)
            .field(
                "password",
                &if self.password.is_empty() { "" } else { "***" },
            )
            .field("enable_library_refresh", &self.enable_library_refresh)
            .field("enable_playback_prefetch", &self.enable_playback_prefetch)
            .field("prefetch_head_megabytes", &self.prefetch_head_megabytes)
            .field("path_prefix_overrides", &self.path_prefix_overrides)
            .finish()
    }
}

impl Default for CloudDriveConfig {
    fn default() -> Self {
        Self {
            cloud_drive_url: String::new(),
            api_token: String::new(),
            username: String::new(),
            password: String::new(),
            enable_library_refresh: true,
            enable_playback_prefetch: false,
            prefetch_head_megabytes: DEFAULT_PREFETCH_HEAD_MEGABYTES,
            path_prefix_overrides: String::new(),
        }
    }
}

impl CloudDriveConfig {
    pub fn sanitized(mut self) -> Self {
        self.cloud_drive_url = self
            .cloud_drive_url
            .trim()
            .trim_end_matches('/')
            .to_string();
        self.api_token = self.api_token.trim().to_string();
        self.username = self.username.trim().to_string();
        self.prefetch_head_megabytes = self
            .prefetch_head_megabytes
            .clamp(MIN_PREFETCH_HEAD_MEGABYTES, MAX_PREFETCH_HEAD_MEGABYTES);
        self.path_prefix_overrides = self.path_prefix_overrides.trim().to_string();
        self
    }

    pub fn parse_persisted(raw: Option<&str>) -> serde_json::Result<Self> {
        let Some(raw) = raw else {
            return Ok(Self::default());
        };
        if !raw.trim_start().starts_with('{') {
            return Err(serde::de::Error::custom("Expected a configuration object"));
        }
        // Runtime clients sanitize their own copy. Keep the persisted baseline
        // intact so editing a flag never changes credentials or the endpoint.
        let cfg: Self = serde_json::from_str(raw)?;
        if !(MIN_PREFETCH_HEAD_MEGABYTES..=MAX_PREFETCH_HEAD_MEGABYTES)
            .contains(&cfg.prefetch_head_megabytes)
        {
            return Err(serde::de::Error::custom(
                "CloudDrive prefetch size out of range",
            ));
        }
        if !cfg.cloud_drive_url.is_empty() && cfg.normalized_url().is_err() {
            return Err(serde::de::Error::custom(
                "Invalid persisted CloudDrive endpoint",
            ));
        }
        crate::path::parse_prefix_overrides(&cfg.path_prefix_overrides)
            .map_err(serde::de::Error::custom)?;
        Ok(cfg)
    }

    pub fn is_configured(&self) -> bool {
        !self.cloud_drive_url.trim().is_empty()
    }

    pub fn normalized_url(&self) -> Result<String, String> {
        Self::normalize_endpoint(&self.cloud_drive_url)
    }

    pub(crate) fn normalize_endpoint(url: &str) -> Result<String, String> {
        let trimmed = url.trim().trim_end_matches('/');
        if trimmed.is_empty() {
            return Err("CloudDrive2 URL is not configured.".into());
        }
        // The URL parser repairs missing slashes and strips empty userinfo.
        // Require an explicit authority before it can make those repairs.
        let authority = trimmed
            .split_once("://")
            .and_then(|(_, rest)| rest.split('/').next())
            .unwrap_or_default();
        if authority.is_empty()
            || authority.contains('@')
            || trimmed.contains('\\')
            || trimmed.chars().any(char::is_control)
        {
            return Err("CloudDrive2 URL must contain a host and no userinfo.".into());
        }
        let parsed = reqwest::Url::parse(trimmed)
            .map_err(|error| format!("Invalid CloudDrive2 URL: {error}"))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err("CloudDrive2 URL must use http:// or https://.".into());
        }
        let Some(host) = parsed.host_str() else {
            return Err("CloudDrive2 URL must include a host.".into());
        };
        let lower_host = host
            .trim_matches(['[', ']'])
            .trim_end_matches('.')
            .to_ascii_lowercase();
        if is_blocked_metadata_host(&lower_host) {
            return Err("CloudDrive2 URL target host is not allowed.".into());
        }
        if let Ok(ip) = lower_host.parse::<IpAddr>()
            && is_blocked_metadata_ip(ip)
        {
            return Err("CloudDrive2 URL target metadata IP is not allowed.".into());
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err("CloudDrive2 URL must not contain embedded username or password.".into());
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err("CloudDrive2 URL must not contain query parameters or fragments.".into());
        }
        Ok(trimmed.to_string())
    }

    /// Returns a display/log-safe URL stripped of any userinfo, query, or fragment.
    pub fn redacted_url(&self) -> String {
        let trimmed = self.cloud_drive_url.trim().trim_end_matches('/');
        if trimmed.is_empty() {
            return String::new();
        }
        let Ok(mut parsed) = reqwest::Url::parse(trimmed) else {
            return "<invalid-url>".into();
        };
        let _ = parsed.set_username("");
        let _ = parsed.set_password(None);
        parsed.set_query(None);
        parsed.set_fragment(None);
        parsed.as_str().trim_end_matches('/').to_string()
    }

    /// Normalized `(scheme, host, effective_port)` origin for detecting endpoint switches.
    pub fn url_origin(&self) -> Option<(String, String, Option<u16>)> {
        let parsed = reqwest::Url::parse(self.cloud_drive_url.trim()).ok()?;
        let host = parsed.host_str()?.to_ascii_lowercase();
        Some((
            parsed.scheme().to_ascii_lowercase(),
            host,
            parsed.port_or_known_default(),
        ))
    }

    /// Connection target identity used to decide when prefetch state must be isolated on reload.
    pub fn connection_identity(&self) -> ConnectionIdentity {
        (
            self.url_origin(),
            self.redacted_url(),
            self.path_prefix_overrides.clone(),
        )
    }
}

pub type ConnectionIdentity = (Option<(String, String, Option<u16>)>, String, String);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitized_trims_url_and_clamps_prefetch_mb() {
        let cfg = CloudDriveConfig {
            cloud_drive_url: "  http://127.0.0.1:19798/  ".into(),
            api_token: "  tok_abc  ".into(),
            username: "  alice  ".into(),
            password: "secret".into(),
            enable_library_refresh: true,
            enable_playback_prefetch: true,
            prefetch_head_megabytes: 999,
            path_prefix_overrides: " /CloudNAS => /media \n".into(),
        }
        .sanitized();

        assert_eq!(cfg.cloud_drive_url, "http://127.0.0.1:19798");
        assert_eq!(cfg.api_token, "tok_abc");
        assert_eq!(cfg.username, "alice");
        assert_eq!(cfg.password, "secret");
        assert_eq!(cfg.prefetch_head_megabytes, MAX_PREFETCH_HEAD_MEGABYTES);
        assert!(cfg.is_configured());

        let low = CloudDriveConfig {
            prefetch_head_megabytes: 0,
            ..Default::default()
        }
        .sanitized();
        assert_eq!(low.prefetch_head_megabytes, MIN_PREFETCH_HEAD_MEGABYTES);
        assert!(!low.is_configured());
    }

    #[test]
    fn normalized_url_accepts_http_and_https_and_rejects_other_schemes() {
        let http = CloudDriveConfig {
            cloud_drive_url: "http://127.0.0.1:19798/".into(),
            ..Default::default()
        };
        assert_eq!(http.normalized_url().unwrap(), "http://127.0.0.1:19798");

        let https = CloudDriveConfig {
            cloud_drive_url: "https://cd2.example.com:443///".into(),
            ..Default::default()
        };
        assert_eq!(
            https.normalized_url().unwrap(),
            "https://cd2.example.com:443"
        );

        let bad = CloudDriveConfig {
            cloud_drive_url: "ftp://127.0.0.1:19798".into(),
            ..Default::default()
        };
        assert!(bad.normalized_url().is_err());

        let empty = CloudDriveConfig::default();
        assert!(empty.normalized_url().is_err());
        assert!(!empty.enable_playback_prefetch);
    }

    #[test]
    fn debug_redacts_api_token_and_password() {
        let cfg = CloudDriveConfig {
            cloud_drive_url: "http://127.0.0.1:19798".into(),
            api_token: "super-secret-token".into(),
            username: "alice".into(),
            password: "super-secret-password".into(),
            ..Default::default()
        };
        let rendered = format!("{cfg:?}");
        assert!(!rendered.contains("super-secret-token"));
        assert!(!rendered.contains("super-secret-password"));
    }

    #[test]
    fn persisted_config_distinguishes_missing_valid_and_malformed_input() -> serde_json::Result<()>
    {
        assert_eq!(
            CloudDriveConfig::parse_persisted(None)?,
            CloudDriveConfig::default()
        );
        let cfg = CloudDriveConfig::parse_persisted(Some(
            r#"{"CloudDriveUrl":"http://nas/","ApiToken":" token "}"#,
        ))?;
        assert_eq!(cfg.cloud_drive_url, "http://nas/");
        assert_eq!(cfg.api_token, " token ");
        assert_eq!(cfg.normalized_url().as_deref(), Ok("http://nas"));
        assert_eq!(cfg.clone().sanitized().api_token, "token");
        assert_eq!(cfg.prefetch_head_megabytes, 32);
        assert_eq!(
            CloudDriveConfig::parse_persisted(Some(&serde_json::to_string(&cfg)?))?,
            cfg
        );
        for raw in [
            "",
            " ",
            "[]",
            "null",
            "{not json",
            r#"{"ApiToken":42}"#,
            r#"{"ApiTokn":"secret"}"#,
            r#"{"CloudDriveURL":"http://nas"}"#,
            r#"{"CloudDriveUrl":"///"}"#,
            r#"{"CloudDriveUrl":"https:host"}"#,
            r#"{"CloudDriveUrl":"ftp://host"}"#,
            r#"{"CloudDriveUrl":"https://user:pw@host"}"#,
            r#"{"CloudDriveUrl":"https://@host"}"#,
            r#"{"CloudDriveUrl":"https://host?token=x"}"#,
            r#"{"CloudDriveUrl":"https://host#frag"}"#,
            r#"{"PathPrefixOverrides":"/nas=>/media\nbad"}"#,
            r#"{"PrefetchHeadMegabytes":0}"#,
            r#"{"PrefetchHeadMegabytes":257}"#,
        ] {
            assert!(CloudDriveConfig::parse_persisted(Some(raw)).is_err());
        }
        Ok(())
    }

    #[test]
    fn normalized_url_rejects_userinfo_query_and_fragment() {
        for bad in [
            "http://user:pass@127.0.0.1:19798",
            "http://user@127.0.0.1:19798",
            "http://127.0.0.1:19798?token=secret",
            "http://127.0.0.1:19798#frag",
        ] {
            let cfg = CloudDriveConfig {
                cloud_drive_url: bad.into(),
                ..Default::default()
            };
            assert!(
                cfg.normalized_url().is_err(),
                "expected URL with credentials/query/fragment to be rejected: {bad}"
            );
        }
    }

    #[test]
    fn normalized_url_blocks_cloud_metadata_ips_and_hosts_while_allowing_lan_loopback_and_public() {
        for blocked in [
            "http://169.254.169.254",
            "http://169.254.169.254:19798",
            "http://169.254.170.2/v2/credentials",
            "http://169.254.169.253",
            "http://169.254.169.123",
            "http://100.100.100.200",
            "http://2852039166",
            "http://[fd00:ec2::254]:19798",
            "http://[fe80::a9fe:a9fe]:19798",
            "http://[::ffff:169.254.169.254]:19798",
            "http://[::169.254.169.254]:19798",
            "http://[64:ff9b::169.254.169.254]:19798",
            "http://metadata.google.internal",
            "http://metadata.google.internal.:80",
            "http://metadata.goog",
            "http://instance-data",
            "http://instance-data.ec2.internal",
            "http://metadata.azure.internal",
            "http://metadata.tencentyun.com",
            "http://metadata.aliyuncs.com",
        ] {
            let cfg = CloudDriveConfig {
                cloud_drive_url: blocked.into(),
                ..Default::default()
            };
            assert!(
                cfg.normalized_url().is_err(),
                "expected cloud metadata endpoint to be rejected: {blocked}"
            );
        }

        for allowed in [
            "http://127.0.0.1:19798",
            "http://[::1]:19798",
            "http://localhost:19798",
            "http://192.168.1.50:19798",
            "http://10.0.0.10:19798",
            "http://100.64.0.12:19798",
            "https://cd2.example.com:19798",
        ] {
            let cfg = CloudDriveConfig {
                cloud_drive_url: allowed.into(),
                ..Default::default()
            };
            assert!(
                cfg.normalized_url().is_ok(),
                "expected normal endpoint to be allowed: {allowed}"
            );
        }
    }
}
