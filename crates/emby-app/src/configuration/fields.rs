//! Writable Emby field names, storage keys and persisted decoders.
//! Request coercion stays in the configuration editor.
use emby_core::{DomainError, DomainResult};
use std::collections::HashMap;

type Settings = HashMap<String, String>;

#[derive(Clone, Copy)]
pub(crate) struct Flag {
    pub field: &'static str,
    pub key: &'static str,
    default: bool,
}

impl Flag {
    const fn new(field: &'static str, key: &'static str, default: bool) -> Self {
        Self {
            field,
            key,
            default,
        }
    }

    pub const PROXY: Self = Self::new("IsBehindProxy", "is_behind_proxy", false);
    pub const BLACKLIST: Self = Self::new(
        "IsRemoteIPFilterBlacklist",
        "is_remote_ip_filter_blacklist",
        false,
    );
    pub const REMOTE: Self = Self::new("EnableRemoteAccess", "enable_remote_access", true);
    pub const DISCOVERY: Self = Self::new("EnableLanDiscovery", "discovery_enabled", true);
    pub const FALLBACK: Self = Self::new(
        "AllowHwTranscodeSoftwareFallback",
        "configuration_section_Encoding_AllowHwTranscodeSoftwareFallback",
        false,
    );
    pub const SUBTITLES: Self = Self::new(
        "EnableSubtitleExtraction",
        "configuration_section_Encoding_EnableSubtitleExtraction",
        false,
    );
    pub const ATTACHMENTS: Self = Self::new(
        "EnableOnTheFlyAttachmentExtraction",
        "configuration_section_Encoding_EnableOnTheFlyAttachmentExtraction",
        false,
    );
    pub const ALL: [Self; 8] = [
        Self::PROXY,
        Self::BLACKLIST,
        Self::REMOTE,
        Self::DISCOVERY,
        Self::FALLBACK,
        Self::SUBTITLES,
        Self::ATTACHMENTS,
        Self::new(
            "EnableCaseSensitiveItemIds",
            "enable_case_sensitive_item_ids",
            true,
        ),
    ];

    pub fn decode(self, raw: Option<&str>) -> DomainResult<bool> {
        match raw {
            None => Ok(self.default),
            Some("true") => Ok(true),
            Some("false") => Ok(false),
            Some(_) => Err(DomainError::InvalidConfiguration(format!(
                "Invalid persisted boolean {}",
                self.key
            ))),
        }
    }

    pub fn read(self, settings: &Settings) -> DomainResult<bool> {
        self.decode(settings.get(self.key).map(String::as_str))
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Scalar {
    pub field: &'static str,
    pub key: &'static str,
    pub max: i64,
    default: u64,
}

impl Scalar {
    pub const BITRATE: Self = Self {
        field: "RemoteClientBitrateLimit",
        key: "remote_client_bitrate_limit",
        max: i32::MAX as i64,
        default: 0,
    };
    pub fn plain(port: u16) -> [Self; 3] {
        [
            Self {
                field: "PublicPort",
                key: "public_port",
                max: u16::MAX as i64,
                default: u64::from(port),
            },
            Self {
                field: "LibraryMonitorDelaySeconds",
                key: "library_monitor_delay_seconds",
                max: i32::MAX as i64,
                default: 90,
            },
            Self {
                field: "SimultaneousStreamLimit",
                key: "simultaneous_stream_limit",
                max: i32::MAX as i64,
                default: 0,
            },
        ]
    }

    pub fn decode(self, raw: Option<&str>) -> DomainResult<u64> {
        match raw {
            None => Some(self.default),
            Some(raw) => raw
                .trim()
                .parse::<u64>()
                .ok()
                .filter(|&v| v <= self.max as u64),
        }
        .ok_or_else(|| {
            DomainError::InvalidConfiguration(format!(
                "Invalid persisted {}, expected 0..={}",
                self.key, self.max
            ))
        })
    }

    pub fn read(self, settings: &Settings) -> DomainResult<u64> {
        self.decode(settings.get(self.key).map(String::as_str))
    }
}

#[derive(Clone, Copy)]
pub(crate) struct NetworkList {
    pub field: &'static str,
    pub key: &'static str,
}

impl NetworkList {
    pub const ADDRESSES: Self = Self {
        field: "LocalNetworkAddresses",
        key: "local_network_addresses",
    };
    pub const SUBNETS: Self = Self {
        field: "LocalNetworkSubnets",
        key: "local_network_subnets",
    };
    pub const FILTER: Self = Self {
        field: "RemoteIPFilter",
        key: "remote_ip_filter",
    };
    pub const ALL: [Self; 3] = [Self::ADDRESSES, Self::SUBNETS, Self::FILTER];

    pub fn decode(self, raw: Option<&str>) -> DomainResult<Vec<String>> {
        let Some(raw) = raw.filter(|value| !value.is_empty()) else {
            return Ok(Vec::new());
        };
        raw.split(',')
            .map(str::trim)
            .map(|entry| {
                if crate::runtime::ClientNetworkConfig::valid_network(entry) {
                    Ok(entry.to_owned())
                } else {
                    Err(DomainError::InvalidConfiguration(format!(
                        "Invalid persisted network in {}",
                        self.key
                    )))
                }
            })
            .collect()
    }

    pub fn read(self, settings: &Settings) -> DomainResult<Vec<String>> {
        self.decode(settings.get(self.key).map(String::as_str))
    }

    pub fn read_parsed(
        self,
        settings: &Settings,
    ) -> DomainResult<Vec<crate::runtime::ParsedNetwork>> {
        let Some(raw) = settings
            .get(self.key)
            .map(String::as_str)
            .filter(|value| !value.is_empty())
        else {
            return Ok(Vec::new());
        };
        raw.split(',')
            .map(str::trim)
            .map(|entry| {
                crate::runtime::ParsedNetwork::parse_strict(entry).ok_or_else(|| {
                    DomainError::InvalidConfiguration(format!(
                        "Invalid persisted network in {}",
                        self.key
                    ))
                })
            })
            .collect()
    }
}
