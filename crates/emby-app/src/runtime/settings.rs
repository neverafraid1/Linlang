//! Decode persisted settings identically at startup and after a committed patch.
use super::*;
use crate::configuration::fields::{Flag, NetworkList, Scalar};
use emby_core::error::{DomainError, DomainResult};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::LazyLock;

static EMPTY_PARSED_NETWORKS: LazyLock<Arc<[ParsedNetwork]>> = LazyLock::new(|| Arc::from([]));

fn arc_parsed_networks(entries: &[ParsedNetwork]) -> Arc<[ParsedNetwork]> {
    if entries.is_empty() {
        Arc::clone(&EMPTY_PARSED_NETWORKS)
    } else {
        Arc::from(entries)
    }
}

/// Pre-parsed IPv4/IPv6 host or CIDR prefix range for zero-allocation per-request matching.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ParsedNetwork {
    V4 {
        network_bits: u32,
        prefix: u8,
    },
    V6 {
        network_bits: u128,
        prefix: u8,
        ipv4_mapped: bool,
    },
    Invalid,
}

impl ParsedNetwork {
    pub fn parse_strict(entry: &str) -> Option<Self> {
        let (ip, prefix) = match entry.split_once('/') {
            None => (entry, None),
            Some((ip, bits)) if !bits.is_empty() && bits.bytes().all(|b| b.is_ascii_digit()) => {
                let bits = bits.parse::<u8>().ok()?;
                (ip, Some(bits))
            }
            _ => return None,
        };
        match ip.parse::<IpAddr>().ok()? {
            IpAddr::V4(addr) => {
                let prefix = prefix.unwrap_or(32);
                (prefix <= 32).then_some(Self::V4 {
                    network_bits: addr.to_bits(),
                    prefix,
                })
            }
            IpAddr::V6(addr) => {
                let prefix = prefix.unwrap_or(128);
                (prefix <= 128).then_some(Self::V6 {
                    network_bits: addr.to_bits(),
                    prefix,
                    ipv4_mapped: addr.to_ipv4_mapped().is_some(),
                })
            }
        }
    }

    pub fn matches_same_family(self, ip: IpAddr) -> bool {
        match (self, ip) {
            (
                Self::V4 {
                    network_bits,
                    prefix,
                },
                IpAddr::V4(addr),
            ) => (addr.to_bits() ^ network_bits).leading_zeros() >= u32::from(prefix),
            (
                Self::V6 {
                    network_bits,
                    prefix,
                    ..
                },
                IpAddr::V6(addr),
            ) => (addr.to_bits() ^ network_bits).leading_zeros() >= u32::from(prefix),
            _ => false,
        }
    }

    pub fn matches_allow_mapped_ipv4(self, ip: IpAddr) -> bool {
        match (self, ip) {
            (
                Self::V6 {
                    network_bits,
                    prefix,
                    ipv4_mapped: true,
                },
                IpAddr::V4(addr),
            ) => {
                let mapped = addr.to_ipv6_mapped().to_bits();
                (mapped ^ network_bits).leading_zeros() >= u32::from(prefix)
            }
            _ => self.matches_same_family(ip),
        }
    }
}

impl From<&str> for ParsedNetwork {
    fn from(raw: &str) -> Self {
        let trimmed = raw.trim();
        let normalized = match trimmed.split_once('/') {
            Some((ip, bits)) => {
                let ip_trimmed = ip.trim();
                if ip_trimmed.len() == ip.len() {
                    Self::parse_strict(trimmed)
                } else {
                    Self::parse_strict(&format!("{ip_trimmed}/{bits}"))
                }
            }
            None => Self::parse_strict(trimmed),
        };
        normalized.unwrap_or(Self::Invalid)
    }
}

impl From<String> for ParsedNetwork {
    fn from(raw: String) -> Self {
        Self::from(raw.as_str())
    }
}

impl PartialEq<&str> for ParsedNetwork {
    fn eq(&self, other: &&str) -> bool {
        *self != Self::Invalid && *self == Self::from(*other)
    }
}

/// O(1)-cloneable pre-parsed network policy snapshot shared across hot-path requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientNetworkPolicy {
    pub is_behind_proxy: bool,
    pub local_networks: Arc<[ParsedNetwork]>,
    pub remote_ip_filter: Arc<[ParsedNetwork]>,
    pub is_remote_ip_filter_blacklist: bool,
}

impl Default for ClientNetworkPolicy {
    fn default() -> Self {
        Self {
            is_behind_proxy: false,
            local_networks: Arc::clone(&EMPTY_PARSED_NETWORKS),
            remote_ip_filter: Arc::clone(&EMPTY_PARSED_NETWORKS),
            is_remote_ip_filter_blacklist: false,
        }
    }
}

impl ClientNetworkPolicy {
    pub fn permits_ip(&self, ip: Option<IpAddr>) -> bool {
        permits_remote_ip(
            ip,
            &self.local_networks,
            &self.remote_ip_filter,
            self.is_remote_ip_filter_blacklist,
        )
    }

    pub fn is_local_ip(&self, ip: Option<IpAddr>) -> bool {
        is_local_ip_in_networks(ip, &self.local_networks)
    }

    pub fn is_endpoint_network_ip(&self, ip: Option<IpAddr>) -> bool {
        is_endpoint_ip_in_networks(ip, &self.local_networks)
    }
}

pub(crate) const NETWORK_POLICY_SCOPE: &str = "network_policy";

async fn read_network_policy_setting(
    db: &emby_db::PgPool,
    key: &str,
) -> crate::AppResult<Option<String>> {
    let tx = emby_db::begin_tx(db).await?;
    emby_db::repo::settings::lock_publication_tx(&tx, NETWORK_POLICY_SCOPE).await?;
    let raw = emby_db::repo::settings::get_tx(&tx, key).await?;
    tx.rollback().await?;
    Ok(raw)
}

async fn read_network_policy_values(
    db: &emby_db::PgPool,
    keys: &[&str],
) -> crate::AppResult<HashMap<String, String>> {
    let tx = emby_db::begin_tx(db).await?;
    emby_db::repo::settings::lock_publication_tx(&tx, NETWORK_POLICY_SCOPE).await?;
    let values = emby_db::repo::settings::get_values_tx(&tx, keys).await?;
    tx.rollback().await?;
    Ok(values)
}

/// Serialize read/modify/publish operations separately from access to the live snapshot.
#[derive(Default)]
pub struct RuntimeConfigStore {
    system_config_update_lock: Arc<tokio::sync::Mutex<()>>,
    generation: AtomicU64,
    snapshot: RwLock<RuntimeConfig>,
}

impl RuntimeConfigStore {
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub fn bump_generation(&self) -> u64 {
        self.generation.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Read only these policies on startup recovery, serialized with admin saves.
    pub async fn reload_network_services(&self, db: &emby_db::PgPool) -> crate::AppResult<()> {
        let _owner = self.lock_updates().await;
        let settings = match emby_db::repo::settings::get_values(db, &NETWORK_SERVICES).await {
            Ok(settings) => settings,
            Err(error) => {
                let mut rt = self.write().await;
                self.bump_generation();
                rt.suspend_network_services();
                return Err(error.into());
            }
        };
        let mut rt = self.write().await;
        self.bump_generation();
        rt.load_network_services(&settings)?;
        Ok(())
    }

    pub async fn lock_updates(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.system_config_update_lock.clone().lock_owned().await
    }

    async fn get_or_load_cached<C, S, Fut>(
        &self,
        mut read_slot: impl FnMut(&RuntimeConfig) -> Option<C>,
        mut load: impl FnMut() -> Fut,
        mut write_slot: impl FnMut(&mut RuntimeConfig, S) -> C,
    ) -> crate::AppResult<C>
    where
        Fut: std::future::Future<Output = crate::AppResult<S>>,
    {
        if let Some(cached) = {
            let rt = self.read().await;
            read_slot(&rt)
        } {
            return Ok(cached);
        }
        let _update = self.lock_updates().await;
        loop {
            let expected_gen = {
                let rt = self.read().await;
                if let Some(cached) = read_slot(&rt) {
                    return Ok(cached);
                }
                self.generation()
            };
            let loaded = load().await?;
            let mut rt = self.write().await;
            if let Some(cached) = read_slot(&rt) {
                return Ok(cached);
            }
            if self.generation() == expected_gen {
                return Ok(write_slot(&mut rt, loaded));
            }
        }
    }

    pub(crate) async fn ui_culture(&self, db: &emby_db::PgPool) -> crate::AppResult<String> {
        self.get_or_load_cached(
            |rt| rt.ui_culture.clone(),
            || async {
                let value = emby_db::repo::settings::get(db, "ui_culture").await?;
                Ok(value.unwrap_or_else(|| "zh-CN".to_owned()))
            },
            |rt, culture| {
                rt.ui_culture = Some(culture.clone());
                culture
            },
        )
        .await
    }

    pub async fn client_network(
        &self,
        db: &emby_db::PgPool,
    ) -> crate::AppResult<ClientNetworkPolicy> {
        self.get_or_load_cached(
            |rt| {
                rt.client_network
                    .as_ref()
                    .map(ClientNetworkConfig::to_policy)
            },
            || async {
                let settings = read_network_policy_values(db, &ClientNetworkConfig::KEYS).await?;
                Ok(ClientNetworkConfig::from_settings(&settings)?)
            },
            |rt, config| {
                let policy = config.to_policy();
                rt.client_network = Some(config);
                policy
            },
        )
        .await
    }

    /// Returns the cached valid global remote bitrate limit if already loaded
    /// without error. Returns `None` when unloaded OR when the persisted value
    /// is corrupt so callers fall through to fail-closed loading.
    pub async fn cached_remote_client_bitrate_limit(&self) -> Option<u64> {
        match self.read().await.remote_client_bitrate_limit {
            Some(Ok(limit)) => Some(limit),
            _ => None,
        }
    }

    /// Fail-closed global remote client bitrate limit loader.
    /// - `Some(Ok(limit))`: returns cached validated value (`0` = unlimited)
    /// - `Some(Err(err))`: returns persisted configuration error (never degrades to 0)
    /// - `None`: loads from PostgreSQL under update serialization lock and caches the result
    pub async fn remote_client_bitrate_limit(&self, db: &emby_db::PgPool) -> crate::AppResult<u64> {
        let parsed = self
            .get_or_load_cached(
                |rt| rt.remote_client_bitrate_limit.clone(),
                || async {
                    let raw = read_network_policy_setting(db, Scalar::BITRATE.key).await?;
                    Ok(Scalar::BITRATE.decode(raw.as_deref()))
                },
                |rt, decoded| {
                    rt.remote_client_bitrate_limit = Some(decoded.clone());
                    decoded
                },
            )
            .await?;
        Ok(parsed?)
    }

    /// Returns the cached valid global `enable_remote_access` flag if already
    /// loaded without error. Returns `None` when unloaded OR corrupt so callers
    /// fall through to fail-closed loading.
    pub async fn cached_enable_remote_access(&self) -> Option<bool> {
        match self.read().await.enable_remote_access {
            Some(Ok(enabled)) => Some(enabled),
            _ => None,
        }
    }

    /// Fail-closed global `enable_remote_access` loader.
    /// - `Some(Ok(enabled))`: returns cached validated value (`true` when missing)
    /// - `Some(Err(err))`: returns persisted configuration error (never degrades to `true`)
    /// - `None`: loads from PostgreSQL under update serialization lock and caches the result
    pub async fn enable_remote_access(&self, db: &emby_db::PgPool) -> crate::AppResult<bool> {
        let parsed = self
            .get_or_load_cached(
                |rt| rt.enable_remote_access.clone(),
                || async {
                    let raw = read_network_policy_setting(db, Flag::REMOTE.key).await?;
                    Ok(Flag::REMOTE.decode(raw.as_deref()))
                },
                |rt, decoded| {
                    rt.enable_remote_access = Some(decoded.clone());
                    decoded
                },
            )
            .await?;
        Ok(parsed?)
    }
}

impl std::ops::Deref for RuntimeConfigStore {
    type Target = RwLock<RuntimeConfig>;

    fn deref(&self) -> &Self::Target {
        &self.snapshot
    }
}

const MIN_ITEMS: &str = "scan_delete_protect_min_items";
const MAX_RATIO: &str = "scan_delete_protect_max_ratio_percent";

/// Both thresholds must validate before either one can authorize deletions.
#[derive(Debug, Clone, Copy)]
pub struct ScanDeleteSettings {
    min_items: usize,
    max_ratio_percent: u8,
}

impl ScanDeleteSettings {
    pub const KEYS: [&'static str; 2] = [MIN_ITEMS, MAX_RATIO];
    pub const MIN_ITEMS_LIMIT: usize = emby_core::config::MAX_SCAN_DELETE_PROTECT_MIN_ITEMS;

    pub fn from_settings(settings: &HashMap<String, String>) -> DomainResult<Self> {
        Ok(Self {
            min_items: Self::parse_min_items(settings.get(MIN_ITEMS).map(String::as_str))?,
            max_ratio_percent: Self::parse_ratio(settings.get(MAX_RATIO).map(String::as_str))?,
        })
    }

    fn parse_min_items(raw: Option<&str>) -> DomainResult<usize> {
        let Some(raw) = raw else {
            return Ok(DEFAULT_SCAN_DELETE_PROTECT_MIN_ITEMS);
        };
        raw.parse::<usize>()
            .ok()
            .filter(|&v| v <= Self::MIN_ITEMS_LIMIT)
            .ok_or_else(|| {
                DomainError::InvalidConfiguration(format!(
                    "Invalid persisted {MIN_ITEMS}, expected 0..=1000000"
                ))
            })
    }

    fn parse_ratio(raw: Option<&str>) -> DomainResult<u8> {
        let Some(raw) = raw else {
            return Ok(DEFAULT_SCAN_DELETE_PROTECT_MAX_RATIO_PERCENT);
        };
        raw.parse::<u8>().ok().filter(|&v| v <= 100).ok_or_else(|| {
            DomainError::InvalidConfiguration(format!(
                "Invalid persisted {MAX_RATIO}, expected 0..=100"
            ))
        })
    }

    pub fn min_items(self) -> usize {
        self.min_items
    }

    pub fn max_ratio_percent(self) -> u8 {
        self.max_ratio_percent
    }

    pub fn publish(self, rt: &mut RuntimeConfig) {
        rt.scan_delete_protect_min_items = self.min_items;
        rt.scan_delete_protect_max_ratio_percent = self.max_ratio_percent;
        rt.delete_settings_ready = true;
    }
}

impl ClientNetworkConfig {
    pub(crate) const KEYS: [&'static str; 5] = [
        Flag::PROXY.key,
        NetworkList::ADDRESSES.key,
        NetworkList::SUBNETS.key,
        NetworkList::FILTER.key,
        Flag::BLACKLIST.key,
    ];

    pub(crate) fn valid_network(entry: &str) -> bool {
        ParsedNetwork::parse_strict(entry).is_some()
    }

    pub fn from_settings(settings: &HashMap<String, String>) -> DomainResult<Self> {
        let is_behind_proxy = Flag::PROXY.read(settings)?;
        let mut local_networks = NetworkList::ADDRESSES.read_parsed(settings)?;
        local_networks.extend(NetworkList::SUBNETS.read_parsed(settings)?);
        let remote_ip_filter = NetworkList::FILTER.read_parsed(settings)?;
        let is_remote_ip_filter_blacklist = Flag::BLACKLIST.read(settings)?;
        let policy = ClientNetworkPolicy {
            is_behind_proxy,
            local_networks: arc_parsed_networks(&local_networks),
            remote_ip_filter: arc_parsed_networks(&remote_ip_filter),
            is_remote_ip_filter_blacklist,
        };
        Ok(Self {
            is_behind_proxy,
            local_networks,
            remote_ip_filter,
            is_remote_ip_filter_blacklist,
            cached_policy: Some(policy),
        })
    }

    pub fn to_policy(&self) -> ClientNetworkPolicy {
        if let Some(policy) = &self.cached_policy
            && policy.is_behind_proxy == self.is_behind_proxy
            && policy.is_remote_ip_filter_blacklist == self.is_remote_ip_filter_blacklist
            && policy.local_networks.as_ref() == self.local_networks.as_slice()
            && policy.remote_ip_filter.as_ref() == self.remote_ip_filter.as_slice()
        {
            return policy.clone();
        }
        ClientNetworkPolicy {
            is_behind_proxy: self.is_behind_proxy,
            local_networks: arc_parsed_networks(&self.local_networks),
            remote_ip_filter: arc_parsed_networks(&self.remote_ip_filter),
            is_remote_ip_filter_blacklist: self.is_remote_ip_filter_blacklist,
        }
    }

    /// A nonempty filter requires a resolved address even in blacklist mode.
    /// Invalid forwarding evidence must never allow bypassing a deny rule.
    pub fn permits_ip(&self, ip: Option<IpAddr>) -> bool {
        permits_remote_ip(
            ip,
            &self.local_networks,
            &self.remote_ip_filter,
            self.is_remote_ip_filter_blacklist,
        )
    }

    pub fn is_local_ip(&self, ip: Option<IpAddr>) -> bool {
        is_local_ip_in_networks(ip, &self.local_networks)
    }

    pub fn is_endpoint_network_ip(&self, ip: Option<IpAddr>) -> bool {
        is_endpoint_ip_in_networks(ip, &self.local_networks)
    }
}

fn permits_remote_ip(
    ip: Option<IpAddr>,
    local_networks: &[ParsedNetwork],
    remote_ip_filter: &[ParsedNetwork],
    is_blacklist: bool,
) -> bool {
    if remote_ip_filter.is_empty() || is_local_ip_in_networks(ip, local_networks) {
        return true;
    }
    ip.is_some_and(|ip| {
        let canonical = ip.to_canonical();
        let matched = remote_ip_filter
            .iter()
            .any(|entry| entry.matches_allow_mapped_ipv4(canonical));
        matched != is_blacklist
    })
}

fn is_cgnat_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    octets[0] == 100 && (octets[1] & 0b1100_0000) == 64
}

pub fn is_local_network_address(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip.is_private() || ip.is_loopback() || ip.is_link_local() || is_cgnat_ipv4(ip)
        }
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local() || ip.is_unicast_link_local(),
    }
}

/// Direct links, proxy trust, and LAN/WAN classification canonicalize IPv4-mapped
/// IPv6 peers and match both IPv4 ranges and explicitly mapped IPv6 ranges.
pub fn is_local_ip_in_networks(
    client_ip: Option<IpAddr>,
    local_networks: &[ParsedNetwork],
) -> bool {
    client_ip.is_some_and(|ip| {
        let addr = ip.to_canonical();
        is_local_network_address(addr)
            || local_networks
                .iter()
                .any(|network| network.matches_allow_mapped_ipv4(addr))
    })
}

/// Emby `/System/Endpoint` preserves the socket address family (treating IPv4-mapped
/// IPv6 addresses as IPv6 for both built-in and configured ranges).
pub fn is_endpoint_ip_in_networks(
    client_ip: Option<IpAddr>,
    local_networks: &[ParsedNetwork],
) -> bool {
    client_ip.is_some_and(|addr| {
        is_local_network_address(addr)
            || local_networks
                .iter()
                .any(|network| network.matches_same_family(addr))
    })
}

const NETWORK_SERVICES: [&str; 3] = ["http_proxy", Flag::DISCOVERY.key, "discovery_advertise_url"];

pub(crate) fn network_policy_key(key: &str) -> bool {
    ClientNetworkConfig::KEYS.contains(&key)
        || NETWORK_SERVICES.contains(&key)
        || key == Flag::REMOTE.key
        || key == Scalar::BITRATE.key
}

pub(crate) fn validate_proxy(raw: &str) -> DomainResult<()> {
    let invalid = || DomainError::InvalidConfiguration("Invalid HTTP proxy URL".into());
    let url = reqwest::Url::parse(raw).map_err(|_| invalid())?;
    if !url.has_host()
        || raw.chars().any(char::is_whitespace)
        || raw.contains('\\')
        || raw
            .split_once("://")
            .is_none_or(|(_, host)| host.starts_with('/'))
        || !matches!(url.scheme(), "http" | "https")
    {
        return Err(invalid());
    }
    reqwest::Proxy::all(raw).map_err(|_| invalid())?;
    Ok(())
}

impl RuntimeConfig {
    pub fn suspend_network_services(&mut self) {
        self.proxy_status = None;
        self.http_proxy = None;
        self.discovery_enabled = None;
        self.discovery_advertise_url = None;
    }

    pub fn outbound_proxy(&self) -> DomainResult<Option<&str>> {
        self.proxy_status
            .as_ref()
            .ok_or_else(|| {
                DomainError::InvalidConfiguration("Outbound proxy policy unavailable".into())
            })?
            .as_ref()
            .map_err(Clone::clone)?;
        Ok(self.http_proxy.as_deref())
    }

    pub fn discovery_policy(&self) -> DomainResult<(bool, Option<&str>)> {
        let unavailable =
            || DomainError::InvalidConfiguration("LAN discovery policy unavailable".into());
        let enabled = self
            .discovery_enabled
            .as_ref()
            .ok_or_else(unavailable)?
            .as_ref()
            .map_err(Clone::clone)?;
        let url = self
            .discovery_advertise_url
            .as_ref()
            .ok_or_else(unavailable)?
            .as_ref()
            .map_err(Clone::clone)?;
        Ok((*enabled, url.as_deref()))
    }

    pub fn load_network_services(
        &mut self,
        settings: &HashMap<String, String>,
    ) -> DomainResult<()> {
        let mut invalid = None;
        for key in NETWORK_SERVICES {
            if let Err(error) = self.apply_setting(key, settings.get(key).map(String::as_str)) {
                tracing::error!(%error, "Network service suspended");
                invalid.get_or_insert(error);
            }
        }
        invalid.map_or(Ok(()), Err)
    }

    pub fn load_settings(&mut self, settings: &HashMap<String, String>) -> DomainResult<()> {
        self.ui_culture = Some("zh-CN".to_owned());
        self.delete_settings_ready = false;
        let mut invalid = self.load_network_services(settings).err();
        for (key, value) in settings {
            if key != "hardware_acceleration"
                && !NETWORK_SERVICES.contains(&key.as_str())
                && key != Scalar::BITRATE.key
                && key != Flag::REMOTE.key
                && !ClientNetworkConfig::KEYS.contains(&key.as_str())
                && !ScanDeleteSettings::KEYS.contains(&key.as_str())
                && let Err(error) = self.apply_setting(key, Some(value))
            {
                tracing::error!(%error, "Cannot load persisted runtime setting");
                invalid.get_or_insert(error);
            }
        }
        // Always record `remote_client_bitrate_limit` explicitly so missing
        // becomes `Some(Ok(0))` (unlimited) and corrupt becomes `Some(Err(_))`
        // (fail-closed for WAN callers instead of degrading to unlimited).
        let remote_limit = Scalar::BITRATE.read(settings);
        if let Err(ref error) = remote_limit {
            tracing::error!(%error, "Cannot load persisted remote_client_bitrate_limit");
            invalid.get_or_insert_with(|| error.clone());
        }
        self.remote_client_bitrate_limit = Some(remote_limit);
        let remote_access = Flag::REMOTE.read(settings);
        if let Err(ref error) = remote_access {
            tracing::error!(%error, "Cannot load persisted enable_remote_access");
            invalid.get_or_insert_with(|| error.clone());
        }
        self.enable_remote_access = Some(remote_access);
        // A complete snapshot also resolves the legacy hardware toggle and
        // combines all network keys. A patch may contain only one.
        match emby_core::config::resolved_hardware_acceleration_setting(settings) {
            Ok(backend) => self.hardware_acceleration = backend.to_owned(),
            Err(error) => {
                self.hardware_acceleration = "none".into();
                invalid.get_or_insert(error);
            }
        }
        self.client_network = match ClientNetworkConfig::from_settings(settings) {
            Ok(network) => Some(network),
            Err(error) => {
                tracing::error!(%error, "Cannot load client network settings");
                invalid.get_or_insert(error);
                None
            }
        };
        match ScanDeleteSettings::from_settings(settings) {
            Ok(deletion) => deletion.publish(self),
            Err(error) => {
                tracing::error!(%error, "Cannot load scan deletion policy");
                invalid.get_or_insert(error);
            }
        }
        if let Some(error) = invalid {
            return Err(error);
        }
        Ok(())
    }

    /// Apply one committed key. None removes a setting, omitted keys stay intact.
    pub fn apply_setting(&mut self, key: &str, value: Option<&str>) -> DomainResult<()> {
        let text = || {
            value
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_owned)
        };
        match key {
            "tmdb_api_key" => self.tmdb_api_key = text(),
            "tvdb_api_key" => self.tvdb_api_key = text(),
            "fanart_api_key" => self.fanart_api_key = text(),
            "bangumi_access_token" => self.bangumi_access_token = text(),
            "opensubtitles_api_key" => self.opensubtitles_api_key = text(),
            "opensubtitles_username" => self.opensubtitles_username = text(),
            "opensubtitles_password" => {
                self.opensubtitles_password =
                    value.filter(|v| !v.trim().is_empty()).map(str::to_owned);
            }
            "server_name" => self.server_name = text(),
            "ui_culture" => self.ui_culture = Some(value.unwrap_or("zh-CN").to_owned()),
            "preferred_metadata_language" => {
                self.preferred_metadata_language = value.map(str::to_owned)
            }
            "metadata_country_code" => self.metadata_country_code = value.map(str::to_owned),
            "http_proxy" => {
                let status = value.map_or(Ok(()), validate_proxy);
                self.proxy_status = Some(status.clone());
                self.http_proxy = None;
                status?;
                self.http_proxy = value.map(str::to_owned);
            }
            "hardware_acceleration" => {
                self.hardware_acceleration =
                    emby_core::config::parse_hardware_acceleration(value.unwrap_or("none"))?
                        .to_owned()
            }
            key if key == Flag::FALLBACK.key => {
                self.allow_hw_transcode_software_fallback = Flag::FALLBACK.decode(value)?
            }
            key if key == Flag::SUBTITLES.key => {
                self.enable_subtitle_extraction = Flag::SUBTITLES.decode(value)?
            }
            key if key == Flag::ATTACHMENTS.key => {
                self.enable_on_the_fly_attachment_extraction = Flag::ATTACHMENTS.decode(value)?
            }
            key if ClientNetworkConfig::KEYS.contains(&key) => {
                self.client_network = None;
                if let Some(list) = NetworkList::ALL.into_iter().find(|spec| spec.key == key) {
                    list.decode(value)?;
                } else if let Some(flag) = Flag::ALL.into_iter().find(|spec| spec.key == key) {
                    flag.decode(value)?;
                }
            }
            "remote_client_bitrate_limit" => {
                let parsed = Scalar::BITRATE.decode(value);
                self.remote_client_bitrate_limit = Some(parsed.clone());
                parsed?;
            }
            "enable_remote_access" => {
                let parsed = Flag::REMOTE.decode(value);
                self.enable_remote_access = Some(parsed.clone());
                parsed?;
            }
            "discovery_enabled" => {
                let enabled = Flag::DISCOVERY.decode(value);
                self.discovery_enabled = Some(enabled.clone());
                enabled?;
            }
            "discovery_advertise_url" => {
                let parsed = value
                    .map(crate::discovery::advertise_url)
                    .transpose()
                    .map(|url| url.map(str::to_owned));
                self.discovery_advertise_url = Some(parsed.clone());
                parsed?;
            }
            MIN_ITEMS => {
                self.scan_delete_protect_min_items = ScanDeleteSettings::parse_min_items(value)
                    .inspect_err(|_| self.delete_settings_ready = false)?;
            }
            MAX_RATIO => {
                self.scan_delete_protect_max_ratio_percent = ScanDeleteSettings::parse_ratio(value)
                    .inspect_err(|_| self.delete_settings_ready = false)?;
            }
            ENHANCEMENTS_SETTING_KEY => {
                self.enhancements = EnhancementConfig::parse_persisted(value).map_err(|_| {
                    DomainError::InvalidConfiguration(
                        "Malformed persisted enhancements configuration".into(),
                    )
                })?;
            }
            PLAYBACK_TRACK_PREFERENCES_SETTING_KEY => {
                self.playback_track_preferences = PlaybackTrackPreferences::parse_persisted(value);
                self.playback_track_preferences
                    .as_ref()
                    .map_err(Clone::clone)?;
            }
            _ => {
                if let Some(spec) = Scalar::plain(0).into_iter().find(|spec| spec.key == key) {
                    spec.decode(value)?;
                } else if let Some(spec) = Flag::ALL.into_iter().find(|spec| spec.key == key) {
                    spec.decode(value)?;
                }
            }
        }
        Ok(())
    }
}

impl RuntimeConfig {
    pub fn delete_limits(&self) -> Option<emby_library::mount::DeleteLimits> {
        self.delete_settings_ready
            .then_some(emby_library::mount::DeleteLimits {
                min_items: self.scan_delete_protect_min_items,
                max_ratio_percent: self.scan_delete_protect_max_ratio_percent,
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_persisted_fields_are_rejected_on_patch_and_restart() {
        for key in [
            "is_behind_proxy",
            "is_remote_ip_filter_blacklist",
            "enable_case_sensitive_item_ids",
            "public_port",
            "library_monitor_delay_seconds",
            "simultaneous_stream_limit",
            "remote_client_bitrate_limit",
            "discovery_enabled",
            "configuration_section_Encoding_AllowHwTranscodeSoftwareFallback",
            "configuration_section_Encoding_EnableSubtitleExtraction",
            "configuration_section_Encoding_EnableOnTheFlyAttachmentExtraction",
        ] {
            let mut live = RuntimeConfig::default();
            assert!(live.apply_setting(key, Some("invalid")).is_err(), "{key}");
            let settings = HashMap::from([(key.to_owned(), "invalid".to_owned())]);
            assert!(live.load_settings(&settings).is_err(), "{key}");
        }
    }

    #[test]
    fn invalid_network_does_not_skip_independent_deletion_settings() -> DomainResult<()> {
        for (key, value) in [
            ("is_behind_proxy", "invalid"),
            ("remote_ip_filter", "192.0.2.0/33"),
            ("remote_ip_filter", "192.0.2.1,,::1"),
            ("is_remote_ip_filter_blacklist", "yes"),
            ("local_network_addresses", "192.0.2.1/"),
            ("local_network_subnets", "192.0.2.0/24,,::1"),
        ] {
            let mut rt = RuntimeConfig::default();
            rt.load_settings(&HashMap::new())?;
            let mut settings = HashMap::from([
                (key.to_owned(), value.to_owned()),
                (MIN_ITEMS.to_owned(), "37".to_owned()),
            ]);
            assert!(rt.load_settings(&settings).is_err());
            assert!(rt.client_network.is_none());
            assert!(rt.delete_settings_ready);
            assert_eq!(rt.scan_delete_protect_min_items, 37);
            settings.insert(MAX_RATIO.into(), "101".into());
            assert!(rt.load_settings(&settings).is_err());
            assert!(!rt.delete_settings_ready);
        }
        Ok(())
    }

    #[test]
    fn network_services_require_confirmed_settings_and_recover_independently() -> DomainResult<()> {
        let mut rt = RuntimeConfig::default();
        assert!(rt.outbound_proxy().is_err() && rt.discovery_policy().is_err());
        rt.load_settings(&HashMap::new())?;
        assert_eq!(rt.outbound_proxy()?, None);
        assert_eq!(rt.discovery_policy()?, (true, None));
        rt.suspend_network_services();
        assert!(rt.outbound_proxy().is_err() && rt.discovery_policy().is_err());
        for bad in [
            "",
            "   ",
            "bad proxy",
            "https:///no-host",
            "file:///tmp/ignored",
        ] {
            assert!(
                rt.load_settings(&HashMap::from([("http_proxy".into(), bad.into())]))
                    .is_err()
            );
            assert!(rt.outbound_proxy().is_err());
            assert_eq!(rt.discovery_policy()?, (true, None));
        }
        let mut stored = HashMap::from([
            ("http_proxy".into(), "http://proxy:8080".into()),
            ("discovery_enabled".into(), "bad".into()),
        ]);
        assert!(rt.load_network_services(&stored).is_err());
        assert_eq!(rt.outbound_proxy()?, Some("http://proxy:8080"));
        assert!(rt.discovery_policy().is_err());
        stored.insert("discovery_enabled".into(), "false".into());
        rt.load_network_services(&stored)?;
        assert_eq!(rt.discovery_policy()?, (false, None));
        stored.insert("discovery_advertise_url".into(), "bad".into());
        assert!(rt.load_network_services(&stored).is_err());
        assert!(rt.discovery_policy().is_err());
        rt.load_network_services(&HashMap::new())?;
        assert_eq!(rt.discovery_policy()?, (true, None));
        Ok(())
    }

    #[tokio::test]
    async fn failed_reload_withdraws_previously_loaded_network_services() {
        let state = crate::runtime::tests::test_state();
        let runtime = &state.runtime_config;
        assert!(runtime.read().await.outbound_proxy().is_ok());
        assert!(runtime.read().await.discovery_policy().is_ok());
        state.db.close().await;
        assert!(runtime.reload_network_services(&state.db).await.is_err());
        let rt = runtime.read().await;
        assert!(rt.discovery_policy().is_err());
        assert!(rt.outbound_proxy().is_err());
        assert!(
            rt.scrape_settings(&state.providers)
                .provider_bundle("en", "US")
                .is_err()
        );
    }

    #[test]
    fn unsafe_persisted_discovery_url_cannot_be_published_or_logged() {
        let key = "discovery_advertise_url";
        let url = "https://user:secret@nas";
        let mut live = RuntimeConfig::default();
        let settings = HashMap::from([(key.to_owned(), url.to_owned())]);
        assert!(live.apply_setting(key, Some(url)).is_err());
        let error = live.load_settings(&settings).unwrap_err();
        assert!(!error.to_string().contains("secret"));
        assert!(matches!(live.discovery_advertise_url, Some(Err(_))));
    }

    #[test]
    fn committed_patch_and_restart_agree_on_runtime_values() -> DomainResult<()> {
        let mut live = RuntimeConfig::default();
        let mut stored = HashMap::new();
        for (key, value) in [
            ("tmdb_api_key", Some(" old ")),
            ("tmdb_api_key", None),
            ("opensubtitles_password", Some(" spaced ")),
            ("discovery_advertise_url", Some(" https://nas/ ")),
            (
                "configuration_section_Encoding_EnableSubtitleExtraction",
                Some("true"),
            ),
            ("scan_delete_protect_max_ratio_percent", Some("100")),
            ("hardware_acceleration", Some("qsv")),
        ] {
            live.apply_setting(key, value)?;
            if let Some(value) = value {
                stored.insert(key.to_owned(), value.to_owned());
            } else {
                stored.remove(key);
            }
        }
        let mut restarted = RuntimeConfig::default();
        restarted.load_settings(&stored)?;
        for config in [live, restarted] {
            assert_eq!(config.tmdb_api_key, None);
            assert_eq!(config.opensubtitles_password.as_deref(), Some(" spaced "));
            assert_eq!(
                config
                    .discovery_advertise_url
                    .as_ref()
                    .and_then(|value| value.as_ref().ok())
                    .and_then(Option::as_deref),
                Some("https://nas")
            );
            assert!(config.enable_subtitle_extraction);
            assert_eq!(config.scan_delete_protect_max_ratio_percent, 100);
            assert_eq!(config.hardware_acceleration, "qsv");
        }
        let mut cleared = RuntimeConfig::default();
        cleared.apply_setting("opensubtitles_password", Some("   "))?;
        assert_eq!(cleared.opensubtitles_password, None);
        Ok(())
    }

    #[test]
    fn persisted_track_preferences_must_decode_without_losing_information() {
        let mut live = RuntimeConfig::default();
        for raw in [
            "not json",
            "[]",
            "{}",
            r#"{"SubtitleMode":"Smart"}"#,
            r#"{"SubtitleMode":"Bogus"}"#,
            r#"{"SubtitleMode":"None","SubtitleMode":"Smart"}"#,
            r#"{"Unknown":1}"#,
            r#"{"PreferAssSubtitles":"yes"}"#,
            r#"{"AudioLanguageOrder":["eng","eng"]}"#,
        ] {
            let key = PLAYBACK_TRACK_PREFERENCES_SETTING_KEY;
            assert!(live.apply_setting(key, Some(raw)).is_err(), "{raw}");
            assert!(
                live.load_settings(&HashMap::from([(key.to_owned(), raw.into())]))
                    .is_err()
            );
        }
        let mut canonical = serde_json::to_value(PlaybackTrackPreferences::default()).unwrap();
        canonical["AudioLanguageOrder"] = serde_json::json!(["eng", "eng"]);
        assert!(PlaybackTrackPreferences::parse_persisted(Some(&canonical.to_string())).is_err());
    }

    #[test]
    fn malformed_deletion_thresholds_suspend_the_whole_policy() -> DomainResult<()> {
        for (key, raw) in [
            (MIN_ITEMS, "abc"),
            (MIN_ITEMS, "-5"),
            (MIN_ITEMS, "1000001"),
            (MAX_RATIO, "101"),
            (MAX_RATIO, "999"),
            (MAX_RATIO, ""),
            (MAX_RATIO, "-5"),
        ] {
            let mut rt = RuntimeConfig::default();
            rt.load_settings(&HashMap::new())?;
            assert!(rt.delete_settings_ready);
            assert!(rt.apply_setting(key, Some(raw)).is_err());
            assert!(!rt.delete_settings_ready);
            let stored = HashMap::from([
                (key.to_owned(), raw.to_owned()),
                ("server_name".into(), "NAS".into()),
            ]);
            assert!(rt.load_settings(&stored).is_err());
            assert!(!rt.delete_settings_ready);
            assert_eq!(rt.server_name.as_deref(), Some("NAS"));
        }
        Ok(())
    }

    #[test]
    fn remote_client_bitrate_limit_parses_strictly_and_fails_closed_when_corrupt()
    -> DomainResult<()> {
        let mut rt = RuntimeConfig::default();
        assert!(rt.remote_client_bitrate_limit.is_none());

        rt.load_settings(&HashMap::new())?;
        assert!(matches!(rt.remote_client_bitrate_limit, Some(Ok(0))));

        rt.apply_setting("remote_client_bitrate_limit", Some("4000000"))?;
        assert!(matches!(
            rt.remote_client_bitrate_limit,
            Some(Ok(4_000_000))
        ));
        rt.apply_setting("remote_client_bitrate_limit", None)?;
        assert!(matches!(rt.remote_client_bitrate_limit, Some(Ok(0))));

        for bad in ["-1", "abc", "", "2147483648"] {
            assert!(
                rt.apply_setting("remote_client_bitrate_limit", Some(bad))
                    .is_err(),
                "{bad}"
            );
            assert!(
                matches!(rt.remote_client_bitrate_limit, Some(Err(_))),
                "corrupt patch must preserve Some(Err) instead of degrading to unlimited: {bad}"
            );
            let mut loaded = RuntimeConfig::default();
            let stored = HashMap::from([("remote_client_bitrate_limit".into(), bad.into())]);
            assert!(loaded.load_settings(&stored).is_err(), "{bad}");
            assert!(
                matches!(loaded.remote_client_bitrate_limit, Some(Err(_))),
                "corrupt startup snapshot must preserve Some(Err): {bad}"
            );
        }

        // Saving a valid value recovers cleanly from a corrupt persisted state.
        rt.apply_setting("remote_client_bitrate_limit", Some("2000000"))?;
        assert!(matches!(
            rt.remote_client_bitrate_limit,
            Some(Ok(2_000_000))
        ));
        Ok(())
    }

    #[test]
    fn enable_remote_access_parses_strictly_and_fails_closed_when_corrupt() -> DomainResult<()> {
        let mut rt = RuntimeConfig::default();
        assert!(rt.enable_remote_access.is_none());

        rt.load_settings(&HashMap::new())?;
        assert!(matches!(rt.enable_remote_access, Some(Ok(true))));

        rt.apply_setting("enable_remote_access", Some("false"))?;
        assert!(matches!(rt.enable_remote_access, Some(Ok(false))));
        rt.apply_setting("enable_remote_access", None)?;
        assert!(matches!(rt.enable_remote_access, Some(Ok(true))));

        for bad in ["yes", "0", "1", ""] {
            assert!(rt.apply_setting("enable_remote_access", Some(bad)).is_err());
            assert!(
                matches!(rt.enable_remote_access, Some(Err(_))),
                "corrupt patch must preserve Some(Err) instead of degrading to true: {bad}"
            );
            let mut loaded = RuntimeConfig::default();
            let stored = HashMap::from([("enable_remote_access".into(), bad.into())]);
            assert!(loaded.load_settings(&stored).is_err());
            assert!(
                matches!(loaded.enable_remote_access, Some(Err(_))),
                "corrupt startup snapshot must preserve Some(Err): {bad}"
            );
        }

        rt.apply_setting("enable_remote_access", Some("true"))?;
        assert!(matches!(rt.enable_remote_access, Some(Ok(true))));
        Ok(())
    }

    #[test]
    fn remote_filter_respects_lan_exemptions_and_address_families() -> anyhow::Result<()> {
        for blacklist in [false, true] {
            let mut stored = HashMap::from([
                (
                    "is_remote_ip_filter_blacklist".into(),
                    blacklist.to_string(),
                ),
                ("local_network_subnets".into(), "203.0.113.0/24".into()),
                ("remote_ip_filter".into(), String::new()),
            ]);
            let empty = ClientNetworkConfig::from_settings(&stored)?;
            assert!(empty.permits_ip(Some("198.51.100.3".parse()?)));
            assert!(empty.permits_ip(None));
            stored.insert(
                "remote_ip_filter".into(),
                "127.0.0.1,203.0.113.10,192.0.2.1,198.51.100.0/24,2001:db8::/48".into(),
            );
            let network = ClientNetworkConfig::from_settings(&stored)?;
            for lan in ["127.0.0.1", "10.0.0.1", "203.0.113.10", "203.0.113.11"] {
                assert!(network.permits_ip(Some(lan.parse()?)));
            }
            for matched in ["192.0.2.1", "::ffff:198.51.100.7", "2001:db8::1"] {
                assert_eq!(network.permits_ip(Some(matched.parse()?)), !blacklist);
            }
            for outside in ["192.0.2.2", "2001:db8:1::1"] {
                assert_eq!(network.permits_ip(Some(outside.parse()?)), blacklist);
            }
            assert!(!network.permits_ip(None));
        }
        Ok(())
    }

    #[test]
    fn client_network_is_local_ip_matches_builtin_and_configured_ranges()
    -> Result<(), std::net::AddrParseError> {
        let config = ClientNetworkConfig {
            is_behind_proxy: false,
            local_networks: vec!["203.0.113.0/24".into()],
            ..Default::default()
        };
        assert!(config.is_local_ip(Some("127.0.0.1".parse()?)));
        assert!(config.is_local_ip(Some("::ffff:192.168.1.50".parse()?)));
        assert!(config.is_local_ip(Some("100.64.0.1".parse()?)));
        assert!(config.is_local_ip(Some("203.0.113.42".parse()?)));
        assert!(!config.is_local_ip(Some("198.51.100.7".parse()?)));
        assert!(!config.is_local_ip(None));
        Ok(())
    }

    #[tokio::test]
    async fn loaded_culture_never_needs_an_activity_database_read() -> crate::AppResult<()> {
        let state = crate::runtime::tests::test_state();
        let store = state.runtime_config;
        state.db.close().await;
        store.write().await.load_settings(&HashMap::new())?;
        assert_eq!(store.ui_culture(&state.db).await?, "zh-CN");
        store
            .write()
            .await
            .apply_setting("ui_culture", Some("en-US"))?;
        assert_eq!(store.ui_culture(&state.db).await?, "en-US");
        store.write().await.ui_culture = None;
        assert!(store.ui_culture(&state.db).await.is_err());
        assert!(store.read().await.ui_culture.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn generation_bump_prevents_stale_cold_load_from_overwriting_newer_config()
    -> crate::AppResult<()> {
        let store = Arc::new(RuntimeConfigStore::default());

        // Case 1: Generation advances and a newer value is published while load() is suspended.
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = tokio::sync::oneshot::channel::<String>();
        let store_loader = Arc::clone(&store);
        let mut loader = std::pin::pin!(async move {
            let mut started = Some(started_tx);
            let mut resume = Some(resume_rx);
            store_loader
                .get_or_load_cached(
                    |rt| rt.ui_culture.clone(),
                    || {
                        let started = started.take();
                        let resume = resume.take();
                        async move {
                            if let Some(tx) = started {
                                let _ = tx.send(());
                            }
                            let rx = resume.expect("single suspended load");
                            Ok(rx.await.expect("resume value"))
                        }
                    },
                    |rt, culture| {
                        rt.ui_culture = Some(culture.clone());
                        culture
                    },
                )
                .await
        });
        assert!(futures_util::poll!(&mut loader).is_pending());
        started_rx.await.unwrap();
        {
            let mut rt = store.write().await;
            store.bump_generation();
            rt.ui_culture = Some("ja-JP".into());
        }
        resume_tx.send("stale-zh-CN".into()).unwrap();
        let observed = loader.await?;
        assert_eq!(observed, "ja-JP");
        assert_eq!(store.read().await.ui_culture.as_deref(), Some("ja-JP"));

        // Case 2: Generation advances due to invalidation (slot remains None) while load() is in flight;
        // get_or_load_cached discards the stale snapshot and reloads fresh storage.
        store.write().await.ui_culture = None;
        let attempts = std::sync::atomic::AtomicUsize::new(0);
        let (inv_started_tx, inv_started_rx) = tokio::sync::oneshot::channel();
        let (inv_resume_tx, inv_resume_rx) = tokio::sync::oneshot::channel();
        let mut inv_started = Some(inv_started_tx);
        let mut inv_resume = Some(inv_resume_rx);
        let mut reload = std::pin::pin!(store.get_or_load_cached(
            |rt| rt.ui_culture.clone(),
            || {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                let started = inv_started.take();
                let resume = inv_resume.take();
                async move {
                    if attempt == 0 {
                        let _ = started.unwrap().send(());
                        resume.unwrap().await.unwrap();
                        Ok("stale-before-invalidation".to_owned())
                    } else {
                        Ok("fresh-after-invalidation".to_owned())
                    }
                }
            },
            |rt, culture| {
                rt.ui_culture = Some(culture.clone());
                culture
            },
        ));
        assert!(futures_util::poll!(&mut reload).is_pending());
        inv_started_rx.await.unwrap();
        store.bump_generation();
        inv_resume_tx.send(()).unwrap();
        let reloaded = reload.await?;
        assert_eq!(reloaded, "fresh-after-invalidation");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(
            store.read().await.ui_culture.as_deref(),
            Some("fresh-after-invalidation")
        );
        Ok(())
    }
}
