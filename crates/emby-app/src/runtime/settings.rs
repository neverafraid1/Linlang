//! Decode persisted settings identically at startup and after a committed patch.
use super::*;
use emby_core::error::{DomainError, DomainResult};

/// Serialize read/modify/publish operations separately from access to the live snapshot.
#[derive(Default)]
pub struct RuntimeConfigStore {
    system_config_update_lock: tokio::sync::Mutex<()>,
    snapshot: RwLock<RuntimeConfig>,
}

impl RuntimeConfigStore {
    pub async fn lock_updates(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.system_config_update_lock.lock().await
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

    pub fn from_settings(settings: &HashMap<String, String>) -> DomainResult<Self> {
        let [proxy, addresses, subnets] = Self::KEYS;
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
}

impl RuntimeConfig {
    pub fn load_settings(&mut self, settings: &HashMap<String, String>) -> DomainResult<()> {
        self.delete_settings_ready = false;
        let mut invalid = None;
        for (key, value) in settings {
            if key != "hardware_acceleration"
                && key != "remote_client_bitrate_limit"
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
        // A complete snapshot also resolves the legacy hardware toggle and
        // combines all three network keys. A patch may contain only one.
        match emby_core::config::resolved_hardware_acceleration_setting(settings) {
            Ok(backend) => self.hardware_acceleration = backend.to_owned(),
            Err(error) => {
                self.hardware_acceleration = "none".into();
                invalid.get_or_insert(error);
            }
        }
        self.client_network = Some(ClientNetworkConfig::from_settings(settings)?);
        ScanDeleteSettings::from_settings(settings)?.publish(self);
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
            "local_network_addresses" | "local_network_subnets" => self.client_network = None,
            "remote_client_bitrate_limit" => {
                let parsed = persisted_remote_bitrate_limit(value);
                self.remote_client_bitrate_limit = Some(parsed.clone());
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
}
