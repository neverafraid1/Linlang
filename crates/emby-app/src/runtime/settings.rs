//! Decode persisted settings identically at startup and after a committed patch.
use super::*;
use emby_core::error::{DomainError, DomainResult};

/// Serialize read/modify/publish operations separately from access to the live snapshot.
#[derive(Default)]
pub struct RuntimeConfigStore {
    system_config_update_lock: Arc<tokio::sync::Mutex<()>>,
    snapshot: RwLock<RuntimeConfig>,
}

impl RuntimeConfigStore {
    pub async fn lock_updates(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.system_config_update_lock.clone().lock_owned().await
    }

    pub(crate) async fn ui_culture(&self, db: &emby_db::PgPool) -> crate::AppResult<String> {
        if let Some(culture) = self.read().await.ui_culture.clone() {
            return Ok(culture);
        }
        let _update = self.lock_updates().await;
        if let Some(culture) = self.read().await.ui_culture.clone() {
            return Ok(culture);
        }
        let value = emby_db::repo::settings::get(db, "ui_culture").await?;
        let culture = value.unwrap_or_else(|| "zh-CN".to_owned());
        self.write().await.ui_culture = Some(culture.clone());
        Ok(culture)
    }

    pub async fn client_network(
        &self,
        db: &emby_db::PgPool,
    ) -> crate::AppResult<ClientNetworkConfig> {
        if let Some(cached) = self.read().await.client_network.clone() {
            return Ok(cached);
        }
        let _update = self.lock_updates().await;
        if let Some(cached) = self.read().await.client_network.clone() {
            return Ok(cached);
        }
        let settings = emby_db::repo::settings::get_values(db, &ClientNetworkConfig::KEYS).await?;
        let config = ClientNetworkConfig::from_settings(&settings)?;
        self.write().await.client_network = Some(config.clone());
        Ok(config)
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
        if let Some(cached) = self.read().await.remote_client_bitrate_limit.clone() {
            return Ok(cached?);
        }
        let _update = self.lock_updates().await;
        if let Some(cached) = self.read().await.remote_client_bitrate_limit.clone() {
            return Ok(cached?);
        }
        let raw = emby_db::repo::settings::get(db, "remote_client_bitrate_limit").await?;
        let parsed = persisted_remote_bitrate_limit(raw.as_deref());
        self.write().await.remote_client_bitrate_limit = Some(parsed.clone());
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
        if let Some(cached) = self.read().await.enable_remote_access.clone() {
            return Ok(cached?);
        }
        let _update = self.lock_updates().await;
        if let Some(cached) = self.read().await.enable_remote_access.clone() {
            return Ok(cached?);
        }
        let raw = emby_db::repo::settings::get(db, "enable_remote_access").await?;
        let parsed = persisted_flag("enable_remote_access", raw.as_deref(), true);
        self.write().await.enable_remote_access = Some(parsed.clone());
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

fn persisted_flag(key: &str, value: Option<&str>, default: bool) -> DomainResult<bool> {
    match value {
        None => Ok(default),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        Some(_) => Err(DomainError::InvalidConfiguration(format!(
            "Invalid persisted boolean {key}"
        ))),
    }
}

fn persisted_remote_bitrate_limit(value: Option<&str>) -> DomainResult<u64> {
    let Some(raw) = value else {
        return Ok(0);
    };
    raw.trim()
        .parse::<u64>()
        .ok()
        .filter(|&v| v <= i32::MAX as u64)
        .ok_or_else(|| {
            DomainError::InvalidConfiguration(
                "Invalid persisted remote_client_bitrate_limit, expected 0..=2147483647".into(),
            )
        })
}

impl ClientNetworkConfig {
    pub(crate) const KEYS: [&'static str; 3] = [
        "is_behind_proxy",
        "local_network_addresses",
        "local_network_subnets",
    ];

    pub(crate) fn valid_network(entry: &str) -> bool {
        let (ip, prefix) = match entry.split_once('/') {
            None => (entry, None),
            Some((ip, bits)) if bits.bytes().all(|b| b.is_ascii_digit()) => {
                let Ok(bits) = bits.parse::<u8>() else {
                    return false;
                };
                (ip, Some(bits))
            }
            _ => return false,
        };
        ip.parse::<std::net::IpAddr>().is_ok_and(|addr| {
            prefix.is_none_or(|bits| bits <= if addr.is_ipv4() { 32 } else { 128 })
        })
    }

    pub(crate) fn validate_list(key: &str, raw: &str) -> DomainResult<()> {
        if !raw.is_empty() && !raw.split(',').all(|item| Self::valid_network(item.trim())) {
            return Err(DomainError::InvalidConfiguration(format!(
                "Invalid persisted network in {key}"
            )));
        }
        Ok(())
    }

    pub fn from_settings(settings: &HashMap<String, String>) -> DomainResult<Self> {
        let [proxy, addresses, subnets] = Self::KEYS;
        for key in [addresses, subnets] {
            if let Some(raw) = settings.get(key) {
                Self::validate_list(key, raw)?;
            }
        }
        Ok(Self {
            is_behind_proxy: persisted_flag(proxy, settings.get(proxy).map(String::as_str), false)?,
            local_networks: [addresses, subnets]
                .into_iter()
                .filter_map(|key| settings.get(key))
                .flat_map(|value| value.split(','))
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .collect(),
        })
    }

    pub fn is_local_ip(&self, ip: Option<std::net::IpAddr>) -> bool {
        ip.map(|addr| addr.to_canonical()).is_some_and(|addr| {
            is_local_network_address(addr)
                || self
                    .local_networks
                    .iter()
                    .any(|network| ip_matches_local_network(addr, network))
        })
    }
}

fn is_cgnat_ipv4(ip: std::net::Ipv4Addr) -> bool {
    let octets = ip.octets();
    octets[0] == 100 && (octets[1] & 0b1100_0000) == 64
}

fn is_local_network_address(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(ip) => {
            ip.is_private() || ip.is_loopback() || ip.is_link_local() || is_cgnat_ipv4(ip)
        }
        std::net::IpAddr::V6(ip) => {
            ip.is_loopback() || ip.is_unique_local() || ip.is_unicast_link_local()
        }
    }
}

fn ip_matches_local_network(ip: std::net::IpAddr, configured: &str) -> bool {
    use std::net::IpAddr;
    let (network, prefix) = configured.split_once('/').unwrap_or((configured, ""));
    let Ok(network) = network.trim().parse::<IpAddr>() else {
        return false;
    };
    let ip = match (ip, network) {
        (IpAddr::V4(ip), IpAddr::V6(net)) if net.to_ipv4_mapped().is_some() => {
            IpAddr::V6(ip.to_ipv6_mapped())
        }
        _ => ip,
    };
    if prefix.is_empty() {
        return ip == network;
    }
    let Ok(prefix) = prefix.parse::<u32>() else {
        return false;
    };
    let common_bits = match (ip, network) {
        (IpAddr::V4(ip), IpAddr::V4(network)) => (ip.to_bits() ^ network.to_bits()).leading_zeros(),
        (IpAddr::V6(ip), IpAddr::V6(network)) => (ip.to_bits() ^ network.to_bits()).leading_zeros(),
        _ => return false,
    };
    prefix <= common_bits
}

impl RuntimeConfig {
    pub fn load_settings(&mut self, settings: &HashMap<String, String>) -> DomainResult<()> {
        self.ui_culture = Some("zh-CN".to_owned());
        self.delete_settings_ready = false;
        let mut invalid = None;
        for (key, value) in settings {
            if key != "hardware_acceleration"
                && key != "remote_client_bitrate_limit"
                && key != "enable_remote_access"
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
        let remote_limit = persisted_remote_bitrate_limit(
            settings
                .get("remote_client_bitrate_limit")
                .map(String::as_str),
        );
        if let Err(ref error) = remote_limit {
            tracing::error!(%error, "Cannot load persisted remote_client_bitrate_limit");
            invalid.get_or_insert_with(|| error.clone());
        }
        self.remote_client_bitrate_limit = Some(remote_limit);
        let remote_access = persisted_flag(
            "enable_remote_access",
            settings.get("enable_remote_access").map(String::as_str),
            true,
        );
        if let Err(ref error) = remote_access {
            tracing::error!(%error, "Cannot load persisted enable_remote_access");
            invalid.get_or_insert_with(|| error.clone());
        }
        self.enable_remote_access = Some(remote_access);
        // A complete snapshot also resolves the legacy hardware toggle and
        // combines all three network keys. A patch may contain only one.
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
            "http_proxy" => self.http_proxy = text(),
            "hardware_acceleration" => {
                self.hardware_acceleration =
                    emby_core::config::parse_hardware_acceleration(value.unwrap_or("none"))?
                        .to_owned()
            }
            "configuration_section_Encoding_AllowHwTranscodeSoftwareFallback" => {
                self.allow_hw_transcode_software_fallback = persisted_flag(key, value, false)?
            }
            "configuration_section_Encoding_EnableSubtitleExtraction" => {
                self.enable_subtitle_extraction = persisted_flag(key, value, false)?
            }
            "configuration_section_Encoding_EnableOnTheFlyAttachmentExtraction" => {
                self.enable_on_the_fly_attachment_extraction = persisted_flag(key, value, false)?
            }
            "is_behind_proxy" => {
                self.client_network = None;
                persisted_flag(key, value, false)?;
            }
            "local_network_addresses" | "local_network_subnets" => {
                self.client_network = None;
                if let Some(raw) = value {
                    ClientNetworkConfig::validate_list(key, raw)?;
                }
            }
            "remote_client_bitrate_limit" => {
                let parsed = persisted_remote_bitrate_limit(value);
                self.remote_client_bitrate_limit = Some(parsed.clone());
                parsed?;
            }
            "enable_remote_access" => {
                let parsed = persisted_flag(key, value, true);
                self.enable_remote_access = Some(parsed.clone());
                parsed?;
            }
            "discovery_enabled" => self.discovery_enabled = persisted_flag(key, value, true)?,
            "discovery_advertise_url" => {
                self.discovery_advertise_url = value
                    .map(crate::discovery::advertise_url)
                    .transpose()?
                    .map(str::to_owned)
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
            _ => {}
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
    fn invalid_persisted_flags_are_rejected_on_patch_and_restart() {
        for key in [
            "is_behind_proxy",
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
    fn unsafe_persisted_discovery_url_cannot_be_published_or_logged() {
        let key = "discovery_advertise_url";
        let url = "https://user:secret@nas";
        let mut live = RuntimeConfig::default();
        let settings = HashMap::from([(key.to_owned(), url.to_owned())]);
        assert!(live.apply_setting(key, Some(url)).is_err());
        let error = live.load_settings(&settings).unwrap_err();
        assert!(!error.to_string().contains("secret"));
        assert!(live.discovery_advertise_url.is_none());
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
                config.discovery_advertise_url.as_deref(),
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
    fn client_network_is_local_ip_matches_builtin_and_configured_ranges()
    -> Result<(), std::net::AddrParseError> {
        let config = ClientNetworkConfig {
            is_behind_proxy: false,
            local_networks: vec!["203.0.113.0/24".into()],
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
}
