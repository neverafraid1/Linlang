//! System configuration and live resource controls.
pub(crate) mod fields;
mod health;
use crate::runtime::non_empty_config_value;
use crate::{
    AppError, AppResult,
    runtime::{
        ClientNetworkConfig, JobRuntime, NETWORK_POLICY_SCOPE, RuntimeConfig, RuntimeConfigStore,
        ScanDeleteSettings,
    },
};
use emby_core::config::HARDWARE_TOGGLE;
use emby_core::config::{
    DEFAULT_ITEM_DETAIL_CACHE_LIMIT, DEFAULT_MAX_CONCURRENT_TRANSCODES, DEFAULT_SERVER_NAME,
    MAX_CONCURRENT_TRANSCODES_LIMIT, MAX_DATABASE_MAX_CONNECTIONS, MAX_IMAGE_RENDER_CONCURRENCY,
    MAX_ITEM_DETAIL_CACHE_LIMIT, MAX_ITEM_DTO_CONCURRENCY, MAX_PASSWORD_VERIFICATION_CONCURRENCY,
    MIN_DATABASE_MAX_CONNECTIONS, MIN_ITEM_DETAIL_CACHE_LIMIT,
    database_max_connections_env_override, default_image_render_concurrency,
    default_item_dto_concurrency, default_password_verification_concurrency,
    resolved_hardware_acceleration_setting,
};
use emby_playback::track_selection::PLAYBACK_TRACK_PREFERENCES_SETTING_KEY;
use emby_playback::track_selection::PlaybackTrackPreferences;
use fields::{Flag, NetworkList, Scalar};
use serde_json::{Value, json};
use std::sync::Arc;
use tracing_subscriber::{EnvFilter, Registry, reload};
pub type LogFilterHandle = reload::Handle<EnvFilter, Registry>;

pub fn normalize_log_level(value: &str) -> Result<&'static str, &'static str> {
    match value.trim().to_ascii_uppercase().as_str() {
        "ERROR" => Ok("error"),
        "WARN" | "WARNING" => Ok("warn"),
        "INFO" => Ok("info"),
        "DEBUG" => Ok("debug"),
        "TRACE" => Ok("trace"),
        _ => Err("LogLevel must be ERROR, WARN, INFO, DEBUG, or TRACE"),
    }
}

#[derive(Clone, Default)]
pub struct LogControl(Option<LogFilterHandle>);
impl LogControl {
    pub fn new(filter: LogFilterHandle) -> Self {
        Self(Some(filter))
    }
    pub fn validate_log_level(&self, value: &str) -> Result<&'static str, String> {
        let level = normalize_log_level(value).map_err(str::to_string)?;
        if self.0.is_none() {
            return Err("Runtime log filtering is unavailable".into());
        }
        Ok(level)
    }

    pub fn set_log_level(&self, value: &str) -> Result<&'static str, String> {
        let level = self.validate_log_level(value)?;
        let Some(filter) = &self.0 else {
            return Err("Runtime log filtering is unavailable".into());
        };
        filter
            .reload(EnvFilter::new(level))
            .map_err(|error| format!("Cannot update log level: {error}"))?;
        Ok(level)
    }
}

#[derive(Clone)]
pub struct LiveLimits {
    pub logging: LogControl,
    pub transcode_manager: Arc<emby_media::transcode::TranscodeManager>,
    pub images: crate::artwork::remote::RemoteImages,
    pub item_dto: Arc<emby_core::concurrency::DynamicGate>,
    pub passwords: Arc<emby_core::concurrency::DynamicGate>,
}

#[derive(Clone)]
pub struct Configuration {
    db: emby_db::PgPool,
    config: Arc<emby_core::config::AppConfig>,
    runtime_config: Arc<RuntimeConfigStore>,
    session_cache: crate::runtime::SessionRegistry,
    media_cache: emby_catalog::MediaReadCache,
    branding: crate::branding::Branding,
    jobs: JobRuntime,
    limits: LiveLimits,
}
impl crate::runtime::ServiceFactory {
    pub fn configuration(
        &self,
        branding: crate::branding::Branding,
        limits: LiveLimits,
    ) -> Configuration {
        Configuration {
            db: self.db.clone(),
            config: self.config.clone(),
            runtime_config: self.runtime_config.clone(),
            session_cache: self.session_cache.clone(),
            media_cache: self.media_cache.clone(),
            branding,
            jobs: self.jobs.clone(),
            limits,
        }
    }
}
fn configured_secret(
    settings: &std::collections::HashMap<String, String>,
    key: &str,
) -> Option<String> {
    non_empty_config_value(settings.get(key).cloned())
}

const MASKED_SECRET: &str = "********";

fn masked_secret(secret: &Option<String>) -> Option<&'static str> {
    secret.as_ref().map(|_| MASKED_SECRET)
}

// Keep the proxy write-only whenever its URL can contain credentials or
// other private data. A full-form save may echo the sentinel unchanged.
fn display_proxy(raw: &str) -> &str {
    if raw.is_empty()
        || reqwest::Url::parse(raw).is_ok_and(|url| {
            url.has_host()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && matches!(url.path(), "" | "/")
                && !raw.contains('@')
        })
    {
        raw
    } else {
        MASKED_SECRET
    }
}

fn read_scalar<T: std::str::FromStr>(
    settings: &std::collections::HashMap<String, String>,
    key: &str,
    default: T,
) -> AppResult<T> {
    match settings.get(key) {
        None => Ok(default),
        Some(value) => value.parse().map_err(|_| {
            AppError::InternalError(format!("Invalid stored configuration field {key}"))
        }),
    }
}
impl Configuration {
    pub async fn get_configuration(&self) -> AppResult<Value> {
        let state = self;
        let port = state.config.server_port as i64;

        // Read all editable fields from one snapshot. During publication the
        // live cache may still contain values from the previous admin save.
        let db_settings = emby_db::repo::settings::get_all(&state.db).await?;
        let deletion = ScanDeleteSettings::from_settings(&db_settings)?;
        let hardware = resolved_hardware_acceleration_setting(&db_settings)?;
        let playback_track_preferences = PlaybackTrackPreferences::parse_persisted(
            db_settings
                .get(PLAYBACK_TRACK_PREFERENCES_SETTING_KEY)
                .map(String::as_str),
        )?;

        let bool_setting = |key: &str, default: bool| read_scalar(&db_settings, key, default);
        let num_setting = |key: &str, default: i64| read_scalar(&db_settings, key, default);
        let str_setting = |key: &str, default: &str| {
            db_settings
                .get(key)
                .cloned()
                .unwrap_or_else(|| default.to_string())
        };
        let log_level = db_settings
            .get("log_level")
            .map(|value| {
                normalize_log_level(value)
                    .map_err(|_| AppError::InternalError("Invalid stored log level".into()))
            })
            .transpose()?
            .unwrap_or("info")
            .to_ascii_uppercase();
        let list_setting = |key: &str, default: Vec<&str>| {
            db_settings
                .get(key)
                .map(|v| {
                    v.split(',')
                        .filter(|s| !s.is_empty())
                        .map(String::from)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_else(|| default.into_iter().map(String::from).collect())
        };
        let discovery_url = db_settings
            .get("discovery_advertise_url")
            .map(|raw| crate::discovery::advertise_url(raw))
            .transpose()?;
        let mut result = json!({
            "EnableUPnP": false,
            "PublicHttpsPort": num_setting("public_https_port", 8920)?,
            "HttpServerPortNumber": port,
            "HttpsPortNumber": num_setting("https_port_number", 8920)?,
            "EnableHttps": bool_setting("enable_https", false)?,
            "IsPortAuthorized": true,
            "AutoRunWebApp": bool_setting("auto_run_web_app", true)?,
            "LogAllQueryTimes": bool_setting("log_all_query_times", false)?,
            "DisableOutgoingIPv6": bool_setting("disable_outgoing_ipv6", false)?,
            "PreferredMetadataLanguage": str_setting("preferred_metadata_language", "zh-CN"),
            "MetadataCountryCode": str_setting("metadata_country_code", "US"),
            "SortRemoveWords": list_setting("sort_remove_words", vec!["the", "a", "an", "das", "der", "el", "la"]),
            "EnableDashboardResponseCaching": bool_setting("enable_dashboard_response_caching", true)?,
            "ImageSavingConvention": str_setting("image_saving_convention", "Compatible"),
            "EnableAutomaticRestart": bool_setting("enable_automatic_restart", false)?,
            "ServerName": str_setting("server_name", DEFAULT_SERVER_NAME),
            "PreferredDetectedRemoteAddressFamily": str_setting("preferred_detected_remote_address_family", "InterNetwork"),
            "UICulture": str_setting("ui_culture", "zh-CN"),
            "EnableExternalContentInSuggestions": bool_setting("enable_external_content_in_suggestions", false)?,
            "RequireHttps": bool_setting("require_https", false)?,
            "ImageExtractionTimeoutMs": num_setting("image_extraction_timeout_ms", 0)?,
            "PathSubstitutions": [],
            "UninstalledPlugins": ["MovieDb.dll", "CoverArt.dll", "Lastfm.dll", "EmbyIcons.dll"],
            "CollapseVideoFolders": bool_setting("collapse_video_folders", false)?,
            "EnableOriginalTrackTitles": bool_setting("enable_original_track_titles", false)?,
            "VacuumDatabaseOnStartup": bool_setting("vacuum_database_on_startup", false)?,
            "MaxConcurrentTranscodes": RuntimeLimit::TRANSCODES.read(&db_settings, DEFAULT_MAX_CONCURRENT_TRANSCODES)?,
            "ImageRenderConcurrency": RuntimeLimit::IMAGES.read(&db_settings, default_image_render_concurrency())?,
            "ItemDetailCacheLimit": RuntimeLimit::DETAIL_CACHE.read(&db_settings, DEFAULT_ITEM_DETAIL_CACHE_LIMIT)?,
            "ItemDtoConcurrency": RuntimeLimit::ITEM_DTO.read(&db_settings, default_item_dto_concurrency())?,
            "PasswordVerificationConcurrency": RuntimeLimit::PASSWORDS.read(&db_settings, default_password_verification_concurrency())?,
            "DatabaseMaxConnections": RuntimeLimit::DATABASE.read(&db_settings, state.config.database_max_connections as usize)?,
            "ActiveDatabaseMaxConnections": i64::from(state.config.database_max_connections),
            "DatabaseMaxConnectionsEnvOverride": database_max_connections_env_override().is_some(),
            "HardwareAcceleration": hardware,
            "EnableHardwareEncoding": hardware != "none",
            "LanDiscoveryAdvertiseUrl": discovery_url.unwrap_or(""),
            "ScanDeleteProtectMinItems": deletion.min_items(),
            "ScanDeleteProtectMaxRatioPercent": deletion.max_ratio_percent(),
            "DatabaseCacheSizeMB": num_setting("database_cache_size_mb", 128)?,
            "EnableSqLiteMmio": bool_setting("enable_sqlite_mmio", false)?,
            "PlaylistsUpgradedToM3U": bool_setting("playlists_upgraded_to_m3u", true)?,
            "ImageExtractorUpgraded1": bool_setting("image_extractor_upgraded1", true)?,
            "EnablePeopleLetterSubFolders": bool_setting("enable_people_letter_sub_folders", true)?,
            "OptimizeDatabaseOnShutdown": bool_setting("optimize_database_on_shutdown", true)?,
            "DatabaseAnalysisLimit": num_setting("database_analysis_limit", 400)?,
            "MaxLibraryDatabaseConnections": num_setting("max_library_database_connections", 5)?,
            "MaxAuthDbConnections": num_setting("max_auth_db_connections", 5)?,
            "MaxOtherDbConnections": num_setting("max_other_db_connections", 3)?,
            "DisableAsyncIO": bool_setting("disable_async_io", false)?,
            "MigratedToUserItemShares8": bool_setting("migrated_to_user_item_shares8", true)?,
            "MigratedLibraryOptionsToDb": bool_setting("migrated_library_options_to_db", true)?,
            "AllowLegacyLocalNetworkPassword": bool_setting("allow_legacy_local_network_password", false)?,
            "EnableSavedMetadataForPeople": bool_setting("enable_saved_metadata_for_people", false)?,
            "TvChannelsRefreshed": bool_setting("tv_channels_refreshed", true)?,
            "ProxyHeaderMode": str_setting("proxy_header_mode", "AllAddresses"),
            "IsInMaintenanceMode": bool_setting("is_in_maintenance_mode", false)?,
            "EnableDebugLevelLogging": bool_setting("enable_debug_level_logging", false)?,
            "LogLevel": log_level,
            "EnableAutoUpdate": bool_setting("enable_auto_update", true)?,
            "LogFileRetentionDays": RuntimeLimit::LOG_DAYS.read(&db_settings, crate::workers::DEFAULT_LOG_RETENTION_DAYS as usize)?,
            "RunAtStartup": bool_setting("run_at_startup", true)?,
            "IsStartupWizardCompleted": true,
            "PlaybackTrackPreferences": playback_track_preferences
        });
        for flag in Flag::ALL {
            result[flag.field] = json!(flag.read(&db_settings)?);
        }
        for scalar in Scalar::plain(state.config.server_port)
            .into_iter()
            .chain([Scalar::BITRATE])
        {
            result[scalar.field] = json!(scalar.read(&db_settings)?);
        }
        for list in NetworkList::ALL {
            result[list.field] = json!(list.read(&db_settings)?);
        }
        Ok(result)
    }
}

impl Configuration {
    pub async fn get_metadata_provider_settings(
        &self,
    ) -> AppResult<emby_dto::admin::MetadataProviderSettings> {
        let state = self;
        let settings = emby_db::repo::settings::get_values(
            &state.db,
            &[
                "tmdb_api_key",
                "tvdb_api_key",
                "fanart_api_key",
                "bangumi_access_token",
                "opensubtitles_api_key",
                "opensubtitles_password",
                "opensubtitles_username",
                "http_proxy",
            ],
        )
        .await?;
        if let Some(proxy) = settings.get("http_proxy") {
            crate::runtime::validate_proxy(proxy)?;
        }
        let tmdb = configured_secret(&settings, "tmdb_api_key");
        let tvdb = configured_secret(&settings, "tvdb_api_key");
        let fanart = configured_secret(&settings, "fanart_api_key");
        let bangumi = configured_secret(&settings, "bangumi_access_token");
        let opensubtitles = configured_secret(&settings, "opensubtitles_api_key");
        let opensubtitles_password = configured_secret(&settings, "opensubtitles_password");
        let opensubtitles_username = configured_secret(&settings, "opensubtitles_username");
        let configured_username = opensubtitles_username.is_some();
        Ok(emby_dto::admin::MetadataProviderSettings {
            tmdb_api_key: masked_secret(&tmdb).map(str::to_owned),
            tmdb_api_key_configured: tmdb.is_some(),
            tvdb_api_key: masked_secret(&tvdb).map(str::to_owned),
            tvdb_api_key_configured: tvdb.is_some(),
            fanart_api_key: masked_secret(&fanart).map(str::to_owned),
            fanart_api_key_configured: fanart.is_some(),
            bangumi_access_token: masked_secret(&bangumi).map(str::to_owned),
            bangumi_access_token_configured: bangumi.is_some(),
            open_subtitles_api_key: masked_secret(&opensubtitles).map(str::to_owned),
            open_subtitles_api_key_configured: opensubtitles.is_some(),
            open_subtitles_username: opensubtitles_username.unwrap_or_default(),
            open_subtitles_username_configured: configured_username,
            open_subtitles_password: masked_secret(&opensubtitles_password).map(str::to_owned),
            open_subtitles_password_configured: opensubtitles_password.is_some(),
            http_proxy: settings
                .get("http_proxy")
                .map(|raw| display_proxy(raw).to_owned())
                .unwrap_or_default(),
        })
    }
}

/// Keep the range checked by the settings editor, GET and startup identical.
#[derive(Clone, Copy)]
pub struct RuntimeLimit {
    key: &'static str,
    field: &'static str,
    min: usize,
    max: usize,
}

impl RuntimeLimit {
    pub const TRANSCODES: Self = Self {
        key: "max_concurrent_transcodes",
        field: "MaxConcurrentTranscodes",
        min: 1,
        max: MAX_CONCURRENT_TRANSCODES_LIMIT,
    };
    pub const IMAGES: Self = Self {
        key: "image_render_concurrency",
        field: "ImageRenderConcurrency",
        min: 1,
        max: MAX_IMAGE_RENDER_CONCURRENCY,
    };
    pub const DETAIL_CACHE: Self = Self {
        key: "item_detail_cache_limit",
        field: "ItemDetailCacheLimit",
        min: MIN_ITEM_DETAIL_CACHE_LIMIT,
        max: MAX_ITEM_DETAIL_CACHE_LIMIT,
    };
    pub const ITEM_DTO: Self = Self {
        key: "item_dto_concurrency",
        field: "ItemDtoConcurrency",
        min: 1,
        max: MAX_ITEM_DTO_CONCURRENCY,
    };
    pub const PASSWORDS: Self = Self {
        key: "password_verification_concurrency",
        field: "PasswordVerificationConcurrency",
        min: 1,
        max: MAX_PASSWORD_VERIFICATION_CONCURRENCY,
    };
    pub const DATABASE: Self = Self {
        key: "database_max_connections",
        field: "DatabaseMaxConnections",
        min: MIN_DATABASE_MAX_CONNECTIONS as usize,
        max: MAX_DATABASE_MAX_CONNECTIONS as usize,
    };
    const LOG_DAYS: Self = Self {
        key: "log_file_retention_days",
        field: "LogFileRetentionDays",
        min: 1,
        max: crate::workers::MAX_LOG_RETENTION_DAYS as usize,
    };

    fn stage(
        self,
        body: &Value,
        updates: &mut Vec<(&'static str, Option<String>)>,
    ) -> AppResult<Option<usize>> {
        Ok(stage_bounded_i64(
            body,
            updates,
            self.key,
            self.field,
            self.min as i64,
            self.max as i64,
        )?
        .map(|value| value as usize))
    }

    pub fn read(
        self,
        settings: &std::collections::HashMap<String, String>,
        default: usize,
    ) -> AppResult<usize> {
        let value = read_scalar(settings, self.key, default)?;
        if !(self.min..=self.max).contains(&value) {
            return Err(AppError::InternalError(format!(
                "Invalid stored configuration field {}",
                self.key
            )));
        }
        Ok(value)
    }

    /// Leave the admin API available for repair while limiting the affected
    /// resource to its smallest supported budget until a valid setting is saved.
    pub fn initial(
        self,
        settings: &std::collections::HashMap<String, String>,
        default: usize,
    ) -> usize {
        match self.read(settings, default) {
            Ok(value) => value,
            Err(error) => {
                tracing::error!(%error, minimum = self.min, "Invalid resource limit; restricting capacity");
                self.min
            }
        }
    }
}

fn stage_bounded_i64(
    body: &Value,
    db_updates: &mut Vec<(&'static str, Option<String>)>,
    key: &'static str,
    field: &str,
    min: i64,
    max: i64,
) -> AppResult<Option<i64>> {
    let Some(value) = body.get(field).and_then(Value::as_i64) else {
        return Ok(None);
    };
    if !(min..=max).contains(&value) {
        return Err(AppError::ValidationError(format!(
            "{field} must be between {min} and {max}"
        )));
    }
    db_updates.push((key, Some(value.to_string())));
    Ok(Some(value))
}

fn hardware_preference(
    explicit: Option<&str>,
    toggle: Option<bool>,
    current: &str,
) -> AppResult<Option<&'static str>> {
    use emby_core::config::parse_hardware_acceleration;
    if let Some(raw) = explicit {
        return parse_hardware_acceleration(raw)
            .map(Some)
            .map_err(|_| AppError::ValidationError("Invalid HardwareAcceleration".into()));
    }
    let selected = parse_hardware_acceleration(current)?;
    Ok(toggle.map(|enabled| match (enabled, selected) {
        (false, _) => "none",
        (true, "none") => "auto",
        (true, backend) => backend,
    }))
}

// Called under lock_updates. Decode the merged trust settings before the
// write, including keys omitted from partial requests. A full replacement
// can repair invalid storage but an unrelated edit cannot normalize it away.
async fn staged_network(
    tx: &emby_db::DbTransaction,
    updates: &[(&str, Option<&str>)],
) -> AppResult<Option<ClientNetworkConfig>> {
    let keys = ClientNetworkConfig::KEYS;
    if !updates.iter().any(|(key, _)| keys.contains(key)) {
        return Ok(None);
    }
    let mut values = emby_db::repo::settings::get_values_tx(tx, &keys).await?;
    for &(key, value) in updates {
        if keys.contains(&key) {
            if let Some(raw) = value {
                values.insert(key.to_owned(), raw.to_owned());
            } else {
                values.remove(key);
            }
        }
    }
    Ok(Some(ClientNetworkConfig::from_settings(&values)?))
}

fn same_network(old: &ClientNetworkConfig, next: &ClientNetworkConfig) -> bool {
    fn same_ranges(
        left: &[crate::runtime::ParsedNetwork],
        right: &[crate::runtime::ParsedNetwork],
    ) -> bool {
        use std::collections::BTreeSet;
        left.iter().collect::<BTreeSet<_>>() == right.iter().collect::<BTreeSet<_>>()
    }
    old.is_behind_proxy == next.is_behind_proxy
        && old.is_remote_ip_filter_blacklist == next.is_remote_ip_filter_blacklist
        && same_ranges(&old.remote_ip_filter, &next.remote_ip_filter)
        && same_ranges(&old.local_networks, &next.local_networks)
}

fn changed_credential(updates: &[(&str, Option<&str>)], key: &str, previous: Option<&str>) -> bool {
    fn normalize(value: Option<&str>) -> Option<&str> {
        value.map(str::trim).filter(|token| !token.is_empty())
    }
    updates
        .iter()
        .rev()
        .find(|(name, _)| *name == key)
        .is_some_and(|(_, next)| normalize(*next) != normalize(previous))
}

/// Both Emby configuration endpoints commit the same encoding preferences.
/// Keep all live changes behind the successful batch write.
async fn commit_configuration(
    state: &Configuration,
    mut updates: Vec<(&str, Option<&str>)>,
    explicit: Option<&str>,
    track_preferences: Option<&Value>,
) -> AppResult<()> {
    let toggle = updates
        .iter()
        .find(|(key, _)| *key == HARDWARE_TOGGLE)
        .and_then(|(_, value)| *value)
        .map(|raw| raw == "true");
    let current = if explicit.is_none() && toggle.is_some() {
        let settings = emby_db::repo::settings::get_values(
            &state.db,
            &["hardware_acceleration", HARDWARE_TOGGLE],
        )
        .await?;
        resolved_hardware_acceleration_setting(&settings)?
    } else {
        "none"
    };
    let hardware = hardware_preference(explicit, toggle, current)?;
    if let Some(preference) = hardware {
        updates.retain(|(key, _)| *key != HARDWARE_TOGGLE);
        updates.push(("hardware_acceleration", Some(preference)));
        updates.push((
            HARDWARE_TOGGLE,
            Some(if preference == "none" {
                "false"
            } else {
                "true"
            }),
        ));
    }
    let (network, tracks) = match persist_configuration(state, &updates, track_preferences).await {
        Ok(committed) => committed,
        Err(error) => {
            // A failed acknowledgement may follow a durable commit. Keep
            // the update owner until invalidation and readback have settled.
            if matches!(error, AppError::Db(_) | AppError::IoError(_))
                && let Err(reload) =
                    reconcile_configuration(state, &updates, track_preferences).await
            {
                tracing::error!(%reload, "Configuration readback failed after uncertain commit");
            }
            return Err(error);
        }
    };
    publish_committed_configuration(state, &updates, network, tracks).await?;
    if let Some(preference) = hardware {
        state
            .limits
            .transcode_manager
            .refresh_hardware_acceleration(preference)
            .await;
    }
    Ok(())
}

async fn publish_committed_configuration(
    state: &Configuration,
    updates: &[(&str, Option<&str>)],
    network: Option<ClientNetworkConfig>,
    tracks: Option<PlaybackTrackPreferences>,
) -> AppResult<()> {
    let revoke_sessions = {
        let mut rt = state.runtime_config.write().await;
        state.runtime_config.bump_generation();
        publish_configuration(&mut rt, updates, network, tracks)?
    };
    if revoke_sessions {
        state.session_cache.evict_all_cached_sessions_and_sockets();
    }
    Ok(())
}

// A lost acknowledgement can precede the commit becoming visible. Serialize
// the readback with the writer, including first inserts and cleared settings.
async fn persist_configuration(
    state: &Configuration,
    updates: &[(&str, Option<&str>)],
    track_preferences: Option<&Value>,
) -> AppResult<(
    Option<ClientNetworkConfig>,
    Option<PlaybackTrackPreferences>,
)> {
    use emby_db::repo::{external_lists::recovery, settings};

    let (proxy_changed, tmdb_changed) = {
        let rt = state.runtime_config.read().await;
        (
            changed_credential(updates, "http_proxy", rt.http_proxy.as_deref()),
            changed_credential(updates, "tmdb_api_key", rt.tmdb_api_key.as_deref()),
        )
    };
    let request = track_preferences.filter(|value| !value.is_null());
    let network_policy = updates
        .iter()
        .any(|(key, _)| crate::runtime::network_policy_key(key));
    if request.is_none() && !network_policy && !tmdb_changed {
        settings::apply_batch(&state.db, updates).await?;
        return Ok((None, None));
    }
    let tx = emby_db::begin_tx(&state.db).await?;
    if network_policy {
        settings::lock_publication_tx(&tx, NETWORK_POLICY_SCOPE).await?;
    }
    let network = staged_network(&tx, updates).await?;
    let tracks = if let Some(request) = request {
        let key = PLAYBACK_TRACK_PREFERENCES_SETTING_KEY;
        let stored = settings::get_locked_tx(&tx, key).await?;
        let prefs = PlaybackTrackPreferences::updated(stored.as_deref(), request)?;
        let encoded = serde_json::to_string(&prefs).map_err(|error| {
            AppError::InternalError(format!(
                "Failed to serialize PlaybackTrackPreferences: {error}"
            ))
        })?;
        settings::set_tx(&tx, key, &encoded).await?;
        Some(prefs)
    } else {
        None
    };
    settings::apply_batch_tx(&tx, updates).await?;
    if proxy_changed || tmdb_changed {
        recovery::reset_for_configuration(&tx, proxy_changed).await?;
    }
    tx.commit().await?;
    Ok((network, tracks))
}

fn publish_configuration(
    rt: &mut RuntimeConfig,
    updates: &[(&str, Option<&str>)],
    network: Option<ClientNetworkConfig>,
    tracks: Option<PlaybackTrackPreferences>,
) -> AppResult<bool> {
    // Compare against the published snapshot, including on a replay where
    // the database already contains the requested values.
    let network_changed = network.as_ref().is_some_and(|next| {
        rt.client_network
            .as_ref()
            .is_none_or(|old| !same_network(old, next))
    });
    let previous_access = rt
        .enable_remote_access
        .as_ref()
        .and_then(|v| v.as_ref().ok())
        .copied();
    if let Some(prefs) = tracks {
        rt.playback_track_preferences = Ok(prefs);
    }
    for &(key, value) in updates {
        rt.apply_setting(key, value)?;
    }
    if let Some(next) = network {
        rt.client_network = Some(next);
    }
    let access_changed = updates
        .iter()
        .any(|(key, _)| *key == "enable_remote_access")
        && previous_access
            .is_none_or(|old| !matches!(rt.enable_remote_access, Some(Ok(next)) if old == next));
    Ok(network_changed || access_changed)
}

fn invalidate_configuration(rt: &mut RuntimeConfig, keys: &[&str]) -> bool {
    let network = keys
        .iter()
        .any(|key| ClientNetworkConfig::KEYS.contains(key));
    if network {
        rt.client_network = None;
    }
    for &key in keys {
        match key {
            "http_proxy" => {
                rt.proxy_status = None;
                rt.http_proxy = None;
            }
            "discovery_enabled" => rt.discovery_enabled = None,
            "discovery_advertise_url" => rt.discovery_advertise_url = None,
            "enable_remote_access" => rt.enable_remote_access = None,
            "remote_client_bitrate_limit" => rt.remote_client_bitrate_limit = None,
            "ui_culture" => rt.ui_culture = None,
            PLAYBACK_TRACK_PREFERENCES_SETTING_KEY => {
                rt.playback_track_preferences =
                    Err(emby_core::error::DomainError::InvalidConfiguration(
                        "Playback preferences require reconciliation".into(),
                    ));
            }
            key if ScanDeleteSettings::KEYS.contains(&key) => rt.delete_settings_ready = false,
            _ => {}
        }
    }
    network || keys.contains(&"enable_remote_access")
}

async fn reconcile_configuration(
    state: &Configuration,
    updates: &[(&str, Option<&str>)],
    tracks: Option<&Value>,
) -> AppResult<()> {
    let mut keys: Vec<_> = updates.iter().map(|(key, _)| *key).collect();
    if tracks.is_some_and(|request| !request.is_null()) {
        keys.push(PLAYBACK_TRACK_PREFERENCES_SETTING_KEY);
    }
    let revoke = {
        let mut rt = state.runtime_config.write().await;
        state.runtime_config.bump_generation();
        invalidate_configuration(&mut rt, &keys)
    };
    if revoke {
        state.session_cache.evict_all_cached_sessions_and_sockets();
    }
    let network = keys
        .iter()
        .any(|key| ClientNetworkConfig::KEYS.contains(key));
    let deletion = keys
        .iter()
        .any(|key| ScanDeleteSettings::KEYS.contains(key));
    if network {
        keys.extend(ClientNetworkConfig::KEYS);
    }
    if deletion {
        keys.extend(ScanDeleteSettings::KEYS);
    }
    let stored = if keys
        .iter()
        .any(|key| crate::runtime::network_policy_key(key))
    {
        use emby_db::repo::settings;
        let tx = emby_db::begin_tx(&state.db).await?;
        settings::lock_publication_tx(&tx, NETWORK_POLICY_SCOPE).await?;
        let stored = settings::get_values_tx(&tx, &keys).await?;
        tx.rollback().await?;
        stored
    } else {
        emby_db::repo::settings::get_values(&state.db, &keys).await?
    };
    let values: Vec<_> = keys
        .iter()
        .map(|&key| (key, stored.get(key).map(String::as_str)))
        .collect();
    let next = network
        .then(|| ClientNetworkConfig::from_settings(&stored))
        .transpose()?;
    let policy = deletion
        .then(|| ScanDeleteSettings::from_settings(&stored))
        .transpose()?;
    {
        let mut rt = state.runtime_config.write().await;
        state.runtime_config.bump_generation();
        publish_configuration(&mut rt, &values, next, None)?;
        if let Some(policy) = policy {
            policy.publish(&mut rt);
        }
    }
    if let Some(preference) = stored.get("hardware_acceleration") {
        state
            .limits
            .transcode_manager
            .refresh_hardware_acceleration(preference)
            .await;
    }
    Ok(())
}

// Keep optional Emby fields typed. Omitted or differently typed fields
// leave the stored value intact, including in a partial client update.
fn stage_plain_settings(
    body: &Value,
    updates: &mut Vec<(&'static str, Option<String>)>,
) -> AppResult<()> {
    for (field, key) in [
        ("UICulture", "ui_culture"),
        ("LoginDisclaimer", "login_disclaimer"),
        ("CustomCss", "custom_css"),
        ("CachePath", "cache_path"),
        ("ProxyHeaderMode", "proxy_header_mode"),
        ("PreferredMetadataLanguage", "preferred_metadata_language"),
        ("MetadataCountryCode", "metadata_country_code"),
    ] {
        if let Some(value) = body.get(field).and_then(Value::as_str) {
            updates.push((key, Some(value.to_owned())));
        }
    }
    for (field, key) in Flag::ALL
        .into_iter()
        .map(|spec| (spec.field, spec.key))
        .chain([
            ("EnableHardwareEncoding", HARDWARE_TOGGLE),
            ("DownloadImagesInAdvance", "download_images_in_advance"),
            ("SaveLocalMetadata", "save_local_metadata"),
        ])
    {
        if let Some(value) = body.get(field).and_then(Value::as_bool) {
            updates.push((key, Some(value.to_string())));
        }
    }
    for Scalar {
        field, key, max, ..
    } in Scalar::plain(0)
    {
        if let Some(number) = body.get(field).filter(|v| v.is_number()) {
            let value = number
                .as_i64()
                .filter(|n| (0..=max).contains(n))
                .ok_or_else(|| {
                    AppError::ValidationError(format!(
                        "{field} must be an integer between 0 and {max}"
                    ))
                })?;
            updates.push((key, Some(value.to_string())));
        }
    }
    for (field, key) in NetworkList::ALL
        .into_iter()
        .map(|spec| (spec.field, spec.key))
        .chain([("SortRemoveWords", "sort_remove_words")])
    {
        if let Some(values) = body.get(field).and_then(Value::as_array) {
            let mut entries = Vec::with_capacity(values.len());
            for value in values {
                let Some(entry) = value
                    .as_str()
                    .filter(|v| !v.trim().is_empty() && !v.contains(','))
                else {
                    return Err(AppError::ValidationError(format!(
                        "{field} entries must be nonempty strings without commas"
                    )));
                };
                if field == "SortRemoveWords" {
                    entries.push(entry);
                } else if ClientNetworkConfig::valid_network(entry.trim()) {
                    entries.push(entry.trim());
                } else {
                    return Err(AppError::ValidationError(format!(
                        "{field} requires IP addresses or CIDR networks"
                    )));
                }
            }
            updates.push((key, Some(entries.join(","))));
        }
    }
    Ok(())
}

fn stage_provider_settings(body: &Value, updates: &mut Vec<(&'static str, Option<String>)>) {
    for (field, key) in [
        ("TmdbApiKey", "tmdb_api_key"),
        ("TvdbApiKey", "tvdb_api_key"),
        ("FanartApiKey", "fanart_api_key"),
        ("BangumiAccessToken", "bangumi_access_token"),
        ("OpenSubtitlesApiKey", "opensubtitles_api_key"),
        ("OpenSubtitlesPassword", "opensubtitles_password"),
    ] {
        if let Some(raw) = body.get(field).and_then(Value::as_str)
            && raw != MASKED_SECRET
        {
            let trimmed = raw.trim();
            let value = if field == "OpenSubtitlesPassword" {
                raw
            } else {
                trimmed
            };
            updates.push((key, (!trimmed.is_empty()).then(|| value.to_owned())));
        }
    }
    if let Some(username) = body.get("OpenSubtitlesUsername").and_then(Value::as_str) {
        updates.push(("opensubtitles_username", Some(username.trim().to_owned())));
    }
}

struct StagedConfigurationUpdates {
    db_updates: Vec<(&'static str, Option<String>)>,
    branding_updated: bool,
    log_level: Option<&'static str>,
    max_concurrent_transcodes: Option<usize>,
    image_render_concurrency: Option<usize>,
    item_detail_cache_limit: Option<usize>,
    item_dto_concurrency: Option<usize>,
    password_verification_concurrency: Option<usize>,
}

fn apply_optional_limit(limit: Option<usize>, setting: &'static str, apply: impl FnOnce(usize)) {
    if let Some(limit) = limit {
        apply(limit);
        tracing::info!(setting, limit, "Runtime limit updated live via admin UI");
    }
}

impl StagedConfigurationUpdates {
    fn apply_live_limits(self, state: &Configuration) -> AppResult<()> {
        if let Some(level) = self.log_level {
            state
                .limits
                .logging
                .set_log_level(level)
                .map_err(AppError::ValidationError)?;
            tracing::info!(log_level = level, "Log level updated via admin UI");
        }
        apply_optional_limit(
            self.max_concurrent_transcodes,
            "max_concurrent_transcodes",
            |limit| state.limits.transcode_manager.set_max_concurrent(limit),
        );
        apply_optional_limit(
            self.image_render_concurrency,
            "image_render_concurrency",
            |limit| state.limits.images.set_image_render_concurrency(limit),
        );
        apply_optional_limit(
            self.item_detail_cache_limit,
            "item_detail_cache_limit",
            |limit| state.media_cache.set_item_detail_cache_limit(limit),
        );
        apply_optional_limit(self.item_dto_concurrency, "item_dto_concurrency", |limit| {
            state.limits.item_dto.set_limit(limit)
        });
        apply_optional_limit(
            self.password_verification_concurrency,
            "password_verification_concurrency",
            |limit| state.limits.passwords.set_limit(limit),
        );
        Ok(())
    }
}

fn stage_network_url_settings(
    body: &Value,
    db_updates: &mut Vec<(&'static str, Option<String>)>,
) -> AppResult<()> {
    if let Some(proxy) = body.get("HttpProxy").and_then(Value::as_str).map(str::trim)
        && proxy != MASKED_SECRET
    {
        if !proxy.is_empty() {
            if proxy.contains(MASKED_SECRET) {
                return Err(AppError::ValidationError(
                    "Replace the entire masked proxy URL".into(),
                ));
            }
            crate::runtime::validate_proxy(proxy)
                .map_err(|_| AppError::ValidationError("Invalid HTTP proxy URL".into()))?;
        }
        db_updates.push(("http_proxy", (!proxy.is_empty()).then(|| proxy.to_owned())));
    }
    if let Some(value) = body.get("LanDiscoveryAdvertiseUrl") {
        let raw = value.as_str().ok_or_else(|| {
            AppError::ValidationError("LanDiscoveryAdvertiseUrl must be a string".into())
        })?;
        let url = match raw.trim() {
            "" => None,
            url => Some(
                crate::discovery::advertise_url(url)
                    .map_err(|error| AppError::ValidationError(error.to_string()))?
                    .to_owned(),
            ),
        };
        db_updates.push(("discovery_advertise_url", url));
    }
    Ok(())
}

fn stage_configuration_updates(
    state: &Configuration,
    body: &Value,
) -> AppResult<StagedConfigurationUpdates> {
    if !body.is_object() {
        return Err(AppError::ValidationError(
            "Configuration must be a JSON object".into(),
        ));
    }
    let mut db_updates: Vec<(&'static str, Option<String>)> = Vec::new();

    if let Some(name) = body.get("ServerName").and_then(Value::as_str) {
        let name = name.trim();
        if name.is_empty() {
            return Err(AppError::ValidationError(
                "ServerName cannot be empty".into(),
            ));
        }
        db_updates.push(("server_name", Some(name.to_owned())));
    }

    let log_level = match body.get("LogLevel").and_then(Value::as_str) {
        Some(raw) => {
            let level = state
                .limits
                .logging
                .validate_log_level(raw)
                .map_err(AppError::ValidationError)?;
            db_updates.push(("log_level", Some(level.to_ascii_uppercase())));
            Some(level)
        }
        None => None,
    };

    let max_concurrent_transcodes = RuntimeLimit::TRANSCODES.stage(body, &mut db_updates)?;
    let image_render_concurrency = RuntimeLimit::IMAGES.stage(body, &mut db_updates)?;
    let item_detail_cache_limit = RuntimeLimit::DETAIL_CACHE.stage(body, &mut db_updates)?;
    let item_dto_concurrency = RuntimeLimit::ITEM_DTO.stage(body, &mut db_updates)?;
    let password_verification_concurrency = RuntimeLimit::PASSWORDS.stage(body, &mut db_updates)?;
    RuntimeLimit::DATABASE.stage(body, &mut db_updates)?;
    RuntimeLimit::LOG_DAYS.stage(body, &mut db_updates)?;

    stage_network_url_settings(body, &mut db_updates)?;

    stage_bounded_i64(
        body,
        &mut db_updates,
        Scalar::BITRATE.key,
        Scalar::BITRATE.field,
        0,
        Scalar::BITRATE.max,
    )?;
    stage_bounded_i64(
        body,
        &mut db_updates,
        "scan_delete_protect_min_items",
        "ScanDeleteProtectMinItems",
        0,
        ScanDeleteSettings::MIN_ITEMS_LIMIT as i64,
    )?;
    stage_bounded_i64(
        body,
        &mut db_updates,
        "scan_delete_protect_max_ratio_percent",
        "ScanDeleteProtectMaxRatioPercent",
        0,
        100,
    )?;

    stage_plain_settings(body, &mut db_updates)?;
    stage_provider_settings(body, &mut db_updates);

    let branding_updated = body
        .get("LoginDisclaimer")
        .and_then(Value::as_str)
        .is_some()
        || body.get("CustomCss").and_then(Value::as_str).is_some();

    Ok(StagedConfigurationUpdates {
        db_updates,
        branding_updated,
        log_level,
        max_concurrent_transcodes,
        image_render_concurrency,
        item_detail_cache_limit,
        item_dto_concurrency,
        password_verification_concurrency,
    })
}

impl Configuration {
    pub async fn update_configuration(&self, body: Value) -> AppResult<()> {
        let state = self.clone();
        self.jobs
            .run_owned(async move {
                let _config_guard = state.runtime_config.lock_updates().await;

                let staged = stage_configuration_updates(&state, &body)?;
                let batch_refs: Vec<(&str, Option<&str>)> = staged
                    .db_updates
                    .iter()
                    .map(|(key, value)| (*key, value.as_deref()))
                    .collect();
                commit_configuration(
                    &state,
                    batch_refs,
                    body.get("HardwareAcceleration").and_then(Value::as_str),
                    body.get("PlaybackTrackPreferences"),
                )
                .await?;
                if staged.branding_updated {
                    state.branding.invalidate();
                }

                staged.apply_live_limits(&state)?;

                Ok(())
            })
            .await
    }
}

pub(super) fn config_section_defaults(key: &str) -> Option<Value> {
    match key {
        "Metadata" => Some(json!({
            "UseFileCreationTimeForDateAdded": true
        })),
        "Encoding" => Some(json!({
            "EncodingThreadCount": -1,
            "ExtractionThreadCount": 1,
            "DownMixAudioBoost": 2,
            "EnableThrottling": false,
            "ThrottleBufferSize": 120,
            "ThrottleHysteresis": 8,
            "ThrottlingMethod": "ByStreamBufferSize",
            "H264Crf": 23,
            "EnableHardwareEncoding": false,
            "AllowHwTranscodeSoftwareFallback": false,
            "EnableSubtitleExtraction": false,
            "EnableOnTheFlyAttachmentExtraction": false,
            "CodecConfigurations": [],
            "HardwareAccelerationMode": 1,
            "EnableHardwareToneMapping": false,
            "EnableSoftwareToneMapping": false,
            "TranscodingMaxWidth": 0,
            "EnableHevcEncoding": false
        })),
        _ => None,
    }
}

pub(super) fn config_section_setting_key(section: &str, field: &str) -> String {
    format!("configuration_section_{section}_{field}")
}

pub(super) fn config_value_matches_default(default: &Value, value: &Value) -> bool {
    match default {
        Value::Null => true,
        Value::Bool(_) => value.is_boolean(),
        Value::Number(_) => value.is_number(),
        Value::String(_) => value.is_string(),
        Value::Array(_) => value.is_array(),
        Value::Object(_) => value.is_object(),
    }
}

fn decode_section_value(key: &str, expected: &Value, raw: &str) -> AppResult<Value> {
    let invalid = || AppError::InternalError(format!("Invalid stored configuration field {key}"));
    let stored = serde_json::from_str(raw).map_err(|_| invalid())?;
    if !config_value_matches_default(expected, &stored) {
        return Err(invalid());
    }
    Ok(stored)
}
async fn read_config_section(state: &Configuration, key: &str) -> AppResult<Value> {
    let mut section = config_section_defaults(key).ok_or(AppError::UnknownConfigSection)?;
    let Some(fields) = section.as_object_mut() else {
        return Ok(section);
    };
    let keys: Vec<_> = fields
        .keys()
        .map(|field| config_section_setting_key(key, field))
        .collect();
    let mut requested: Vec<_> = keys.iter().map(String::as_str).collect();
    if key == "Encoding" {
        requested.push("hardware_acceleration");
    }
    let settings = emby_db::repo::settings::get_values(&state.db, &requested).await?;
    for (setting_key, value) in keys.into_iter().zip(fields.values_mut()) {
        let Some(raw) = settings.get(&setting_key) else {
            continue;
        };
        *value = decode_section_value(&setting_key, value, raw)?;
    }
    if key == "Encoding" {
        fields.insert(
            "EnableHardwareEncoding".into(),
            Value::Bool(resolved_hardware_acceleration_setting(&settings)? != "none"),
        );
    }
    Ok(section)
}

impl Configuration {
    pub async fn get_config_section(&self, key: String) -> AppResult<Value> {
        let state = self;
        read_config_section(state, &key).await
    }
}

impl Configuration {
    pub async fn update_config_section(&self, key: String, body: Value) -> AppResult<()> {
        let state = self.clone();
        self.jobs
            .run_owned(async move {
                let _config_guard = state.runtime_config.lock_updates().await;

                let defaults =
                    config_section_defaults(&key).ok_or(AppError::UnknownConfigSection)?;
                let body = body.as_object().ok_or_else(|| {
                    AppError::ValidationError("Configuration section must be a JSON object".into())
                })?;
                let default_fields = defaults.as_object().ok_or_else(|| {
                    AppError::InternalError("Invalid configuration section defaults".into())
                })?;

                let mut updates = Vec::new();
                for (field, value) in body {
                    let Some(default) = default_fields.get(field) else {
                        continue;
                    };
                    if !config_value_matches_default(default, value) {
                        return Err(AppError::ValidationError(format!(
                            "Invalid value for configuration field {field}"
                        )));
                    }
                    let encoded = serde_json::to_string(value)
                        .map_err(|error| AppError::InternalError(error.to_string()))?;
                    updates.push((config_section_setting_key(&key, field), encoded));
                }
                let refs: Vec<(&str, Option<&str>)> = updates
                    .iter()
                    .map(|(setting_key, encoded)| (setting_key.as_str(), Some(encoded.as_str())))
                    .collect();
                commit_configuration(&state, refs, None, None).await?;
                Ok(())
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn live_session_fixture() -> AppResult<(
        crate::runtime::ServiceFactory,
        Configuration,
        crate::authentication::AuthenticatedUser,
    )> {
        let app = crate::runtime::tests::test_state();
        let manager = Arc::new(emby_media::transcode::TranscodeManager::new(
            &app.config.ffmpeg_path,
            &app.config.transcode_dir,
        ));
        let configuration = crate::assembly::ServiceWiring::new(&app, manager)
            .finish()
            .configuration;
        app.runtime_config
            .write()
            .await
            .load_settings(&HashMap::new())?;
        let auth = crate::authentication::AuthenticatedUser {
            user_id: uuid::Uuid::new_v4(),
            user_name: None,
            device_id: "device".into(),
            token: "token".into(),
            is_admin: false,
            is_api_key: false,
            client_name: None,
            session_id: "s".into(),
        };
        Ok((app, configuration, auth))
    }

    #[tokio::test]
    async fn failed_write_and_readback_evict_sockets_and_leave_settings_unloaded() -> AppResult<()>
    {
        let (app, configuration, auth) = live_session_fixture().await?;
        let (_, mut socket) = app
            .session_cache
            .register_ws_connection("s".into(), &auth, "device");
        app.db.close().await;
        let failed = configuration
            .update_configuration(json!({
                "EnableRemoteAccess": false,
                "RemoteClientBitrateLimit": 1000,
                "UICulture": "en-US",
            }))
            .await;
        assert!(failed.is_err());
        let rt = app.runtime_config.read().await;
        assert!(rt.enable_remote_access.is_none());
        assert!(rt.remote_client_bitrate_limit.is_none());
        assert!(rt.ui_culture.is_none());
        assert!(matches!(
            socket.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Closed)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn changing_remote_filter_or_mode_closes_live_sockets() -> AppResult<()> {
        use tokio::sync::broadcast::error::TryRecvError;
        let (app, configuration, auth) = live_session_fixture().await?;
        let mut stored = HashMap::new();
        for (body, changed) in [
            (json!({"RemoteIPFilter": ["192.0.2.1"]}), true),
            (json!({"IsRemoteIPFilterBlacklist": true}), true),
            (json!({"IsRemoteIPFilterBlacklist": true}), false),
        ] {
            let (_, mut socket) =
                app.session_cache
                    .register_ws_connection("s".into(), &auth, "device");
            app.session_cache
                .cache_session(
                    auth.token.clone(),
                    crate::runtime::SessionCache {
                        session_id: auth.session_id.clone(),
                        user_id: auth.user_id,
                        user_name: None,
                        device_id: auth.device_id.clone(),
                        is_admin: false,
                        is_api_key: false,
                        client_name: None,
                        device_name: None,
                    },
                )
                .await;
            let mut patch = Vec::new();
            stage_plain_settings(&body, &mut patch)?;
            let values: Vec<_> = patch
                .iter()
                .map(|(key, value)| (*key, value.as_deref()))
                .collect();
            for &(key, value) in &values {
                stored.insert(key.to_string(), value.unwrap_or_default().to_string());
            }
            publish_committed_configuration(
                &configuration,
                &values,
                Some(ClientNetworkConfig::from_settings(&stored)?),
                None,
            )
            .await?;
            assert_eq!(
                app.session_cache
                    .cached_session(&auth.token)
                    .await
                    .is_none(),
                changed
            );
            assert_eq!(
                socket.try_recv(),
                Err(if changed {
                    TryRecvError::Closed
                } else {
                    TryRecvError::Empty
                })
            );
        }
        Ok(())
    }

    #[test]
    fn replay_checks_published_trust_and_uncertain_writes_unload_affected_settings() -> AppResult<()>
    {
        let mut rt = RuntimeConfig::default();
        rt.load_settings(&HashMap::new())?;
        let settings = HashMap::from([("is_behind_proxy".to_string(), "true".to_string())]);
        let network = || ClientNetworkConfig::from_settings(&settings);
        let patch = [
            ("is_behind_proxy", Some("true")),
            ("ui_culture", Some("en-US")),
        ];
        assert!(publish_configuration(
            &mut rt,
            &patch,
            Some(network()?),
            None
        )?);
        assert!(!publish_configuration(
            &mut rt,
            &patch,
            Some(network()?),
            None
        )?);
        assert_eq!(rt.ui_culture.as_deref(), Some("en-US"));
        assert!(invalidate_configuration(
            &mut rt,
            &[
                "ui_culture",
                "is_behind_proxy",
                "enable_remote_access",
                "remote_client_bitrate_limit"
            ]
        ));
        assert!(rt.ui_culture.is_none() && rt.client_network.is_none());
        assert!(rt.enable_remote_access.is_none() && rt.remote_client_bitrate_limit.is_none());
        assert!(publish_configuration(
            &mut rt,
            &patch,
            Some(network()?),
            None
        )?);
        Ok(())
    }

    #[test]
    fn missing_is_distinct_from_invalid_persisted_configuration() -> AppResult<()> {
        let mut settings = HashMap::new();
        assert!(read_scalar(&settings, "enabled", true)?);
        settings.insert("enabled".into(), "broken".into());
        assert!(read_scalar(&settings, "enabled", true).is_err());
        assert!(read_scalar(&settings, "enabled", 123_i64).is_err());
        assert!(decode_section_value("section", &json!(false), "bad").is_err());
        assert!(decode_section_value("section", &json!(false), "123").is_err());
        assert_eq!(
            decode_section_value("section", &json!(true), "false")?,
            json!(false)
        );
        Ok(())
    }
    use std::collections::HashMap;
    #[test]
    fn hardware_acceleration_setting_resolves_explicit_and_legacy_values() {
        let mut settings = HashMap::new();
        assert_eq!(
            resolved_hardware_acceleration_setting(&settings).unwrap(),
            "none"
        );
        settings.insert(HARDWARE_TOGGLE.into(), "true".into());
        assert_eq!(
            resolved_hardware_acceleration_setting(&settings).unwrap(),
            "auto"
        );
        settings.insert("hardware_acceleration".into(), "vaapi".into());
        settings.insert(HARDWARE_TOGGLE.into(), "false".into());
        assert_eq!(
            resolved_hardware_acceleration_setting(&settings).unwrap(),
            "vaapi"
        );
        settings.insert(HARDWARE_TOGGLE.into(), "broken".into());
        assert!(resolved_hardware_acceleration_setting(&settings).is_err());
        settings.clear();
        settings.insert("hardware_acceleration".into(), "unsupported".into());
        assert!(resolved_hardware_acceleration_setting(&settings).is_err());
    }

    #[test]
    fn credential_changes_require_a_different_effective_value() {
        let updates = [("http_proxy", Some(" old ")), ("tmdb_api_key", Some("  "))];
        assert!(!changed_credential(&updates, "http_proxy", Some("old")));
        assert!(!changed_credential(&updates, "tmdb_api_key", None));
        assert!(!changed_credential(&[], "tmdb_api_key", Some("old")));
        assert!(changed_credential(&updates, "tmdb_api_key", Some("old")));
        assert!(changed_credential(&updates, "http_proxy", Some("other")));
    }

    #[test]
    fn bounded_settings_stage_only_valid_integers() {
        let mut updates = Vec::new();
        for body in [json!({}), json!({"Limit": "10"}), json!({"Limit": 1.5})] {
            assert!(matches!(
                stage_bounded_i64(&body, &mut updates, "limit", "Limit", 1, 90),
                Ok(None)
            ));
        }
        for value in [0, 91] {
            let body = json!({"Limit": value});
            assert!(matches!(
                stage_bounded_i64(&body, &mut updates, "limit", "Limit", 1, 90),
                Err(AppError::ValidationError(message))
                    if message == "Limit must be between 1 and 90"
            ));
        }
        assert!(updates.is_empty());
        for value in [1_i64, 90] {
            let body = json!({"Limit": value});
            assert!(matches!(
                stage_bounded_i64(&body, &mut updates, "limit", "Limit", 1, 90),
                Ok(Some(staged)) if staged == value
            ));
        }
        assert_eq!(
            updates,
            vec![
                ("limit", Some("1".to_string())),
                ("limit", Some("90".to_string())),
            ]
        );
    }

    #[test]
    fn resource_limits_validate_the_same_values_at_save_read_and_restart() {
        for limit in [
            RuntimeLimit::TRANSCODES,
            RuntimeLimit::IMAGES,
            RuntimeLimit::DETAIL_CACHE,
            RuntimeLimit::ITEM_DTO,
            RuntimeLimit::PASSWORDS,
            RuntimeLimit::DATABASE,
            RuntimeLimit::LOG_DAYS,
        ] {
            let mut settings = HashMap::new();
            assert_eq!(limit.read(&settings, limit.max).unwrap(), limit.max);
            for invalid in [limit.min - 1, limit.max + 1] {
                let mut patch = vec![];
                assert!(
                    limit
                        .stage(&json!({(limit.field): invalid}), &mut patch)
                        .is_err()
                );
                assert!(patch.is_empty());
                settings.insert(limit.key.to_owned(), invalid.to_string());
                assert!(limit.read(&settings, limit.max).is_err());
            }
            settings.insert(limit.key.to_owned(), "oops".into());
            assert!(limit.read(&settings, limit.max).is_err());
            assert_eq!(limit.initial(&settings, limit.max), limit.min);
            settings.insert(limit.key.to_owned(), limit.max.to_string());
            assert_eq!(limit.read(&settings, limit.min).unwrap(), limit.max);
        }
    }

    #[test]
    fn configuration_sections_expose_only_known_emby_sections_and_types() {
        let metadata = config_section_defaults("Metadata").unwrap();
        let encoding = config_section_defaults("Encoding").unwrap();

        assert_eq!(metadata["UseFileCreationTimeForDateAdded"], true);
        assert_eq!(encoding["CodecConfigurations"], json!([]));
        assert_eq!(encoding["EnableHardwareEncoding"], false);
        assert!(config_section_defaults("Playback").is_none());
        assert!(config_value_matches_default(
            &encoding["H264Crf"],
            &json!(18)
        ));
        assert!(!config_value_matches_default(
            &encoding["H264Crf"],
            &json!("18")
        ));
        assert_eq!(
            config_section_setting_key("Encoding", "H264Crf"),
            "configuration_section_Encoding_H264Crf"
        );
    }

    #[test]
    fn discovery_base_url_rejects_private_or_malformed_values_before_saving() {
        for invalid in [
            json!("///"),
            json!("http:///missing"),
            json!("http://bad host"),
            json!("http://nas:65536"),
            json!("https://user:secret@nas"),
            json!("https://nas/?api_key=secret"),
            json!("https://nas/#secret"),
            json!(true),
        ] {
            let mut updates = vec![];
            let body = json!({"LanDiscoveryAdvertiseUrl": invalid});
            assert!(stage_network_url_settings(&body, &mut updates).is_err());
            assert!(updates.is_empty());
        }
        for (raw, expected) in [
            (
                " https://[::1]:8096/media/ ",
                Some("https://[::1]:8096/media"),
            ),
            ("", None),
        ] {
            let mut updates = vec![];
            let body = json!({"LanDiscoveryAdvertiseUrl": raw});
            stage_network_url_settings(&body, &mut updates).unwrap();
            assert_eq!(
                updates,
                [("discovery_advertise_url", expected.map(str::to_owned))]
            );
        }
    }

    #[test]
    fn partial_settings_patch_distinguishes_false_zero_and_missing() {
        let mut updates = vec![];
        stage_plain_settings(
            &json!({
                "EnableRemoteAccess": false,
                "PublicPort": 0,
                "SortRemoveWords": ["the", "a"],
                "LocalNetworkAddresses": [],
                "UICulture": null,
                "EnableSubtitleExtraction": "yes"
            }),
            &mut updates,
        )
        .unwrap();
        let stored: std::collections::HashMap<_, _> = updates.into_iter().collect();
        assert_eq!(stored.len(), 4);
        assert_eq!(stored["enable_remote_access"].as_deref(), Some("false"));
        assert_eq!(stored["public_port"].as_deref(), Some("0"));
        assert_eq!(stored["sort_remove_words"].as_deref(), Some("the,a"));
        assert_eq!(stored["local_network_addresses"].as_deref(), Some(""));
    }

    #[test]
    fn network_ranges_and_optional_limits_are_checked() -> AppResult<()> {
        for port in [0, 65535] {
            let mut updates = Vec::new();
            stage_plain_settings(
                &json!({"PublicPort": port, "LibraryMonitorDelaySeconds":0, "SimultaneousStreamLimit":0,
                "LocalNetworkAddresses":["127.0.0.1","::1","2001:db8::/128"],
                "LocalNetworkSubnets":["0.0.0.0/0","203.0.113.1/32","::/0"],"SortRemoveWords":["any"]}),
                &mut updates,
            )?;
            assert_eq!(updates.len(), 6);
        }
        for invalid in [
            "::/129",
            "127.0.0.1/+1",
            "1.2.3.4/-2",
            "192.0.2.1/33",
            "::1/",
            "::/0/0",
            "lan",
        ] {
            assert!(
                stage_plain_settings(&json!({"LocalNetworkSubnets":[invalid]}), &mut Vec::new())
                    .is_err()
            );
        }
        Ok(())
    }

    #[test]
    fn malformed_list_patch_cannot_shrink_or_split_the_saved_filter() {
        for entry in [
            json!(false),
            json!(""),
            json!(" "),
            json!("a,b"),
            Value::Null,
        ] {
            let mut updates = vec![];
            assert!(
                stage_plain_settings(
                    &json!({"RemoteIPFilter": ["127.0.0.1",entry]}),
                    &mut updates
                )
                .is_err()
            );
            assert!(updates.is_empty());
        }
    }

    #[test]
    fn hardware_toggle_preserves_the_selected_backend() {
        for (explicit, toggle, current, expected) in [
            (None, None, "nvenc", None),
            (None, Some(true), "qsv", Some("qsv")),
            (None, Some(true), "none", Some("auto")),
            (None, Some(false), "vaapi", Some("none")),
            (Some(" NVENC "), Some(false), "none", Some("nvenc")),
        ] {
            assert_eq!(
                hardware_preference(explicit, toggle, current).unwrap(),
                expected
            );
        }
        assert!(hardware_preference(Some("bad"), None, "qsv").is_err());
    }

    #[test]
    fn credential_patch_distinguishes_masked_empty_and_literal_secrets() {
        let mut updates = Vec::new();
        stage_provider_settings(
            &json!({
                "TmdbApiKey": "********", "TvdbApiKey": "  ",
                "FanartApiKey": " foo ", "OpenSubtitlesPassword": " se***cret "
            }),
            &mut updates,
        );
        assert_eq!(
            updates,
            vec![
                ("tvdb_api_key", None),
                ("fanart_api_key", Some("foo".into())),
                ("opensubtitles_password", Some(" se***cret ".into())),
            ]
        );

        let mut blank_pw = Vec::new();
        stage_provider_settings(&json!({ "OpenSubtitlesPassword": "   " }), &mut blank_pw);
        assert_eq!(blank_pw, vec![("opensubtitles_password", None)]);
    }
}
