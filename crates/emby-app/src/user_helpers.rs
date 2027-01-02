//! User defaults and password operations shared by account management and imports.

use crate::error::{AppError, AppResult};
use argon2::{Argon2, PasswordHasher, PasswordVerifier};
use emby_db::{DbError, DbResult};
use emby_playback::track_selection::{
    has_explicit_custom_subtitle_mode, resolve_effective_subtitle_mode, sanitize_subtitle_mode,
    validate_user_tracks,
};
use serde_json::{Map, Value, json};
use std::sync::OnceLock;
use uuid::Uuid;

pub fn hash_password(password: &str) -> AppResult<String> {
    Argon2::default()
        .hash_password(password.as_bytes())
        .map(|h| h.to_string())
        .map_err(|e| AppError::InternalError(format!("Password hash failed: {e}")))
}

pub fn verify_password(password: &str, hash: &str) -> bool {
    if hash.is_empty() {
        return password.is_empty();
    }
    Argon2::default()
        .verify_password(password.as_bytes(), hash)
        .is_ok()
}

/// Precomputed valid Argon2 hash used to equalize authentication timing when a
/// requested username does not exist.
pub fn dummy_password_hash() -> &'static str {
    static DUMMY: OnceLock<String> = OnceLock::new();
    DUMMY.get_or_init(|| {
        hash_password("linlang-dummy-timing-sentinel").unwrap_or_else(|_| {
            // Static valid Argon2id PHC string with default parameters as a panic-free fallback.
            "$argon2id$v=19$m=19456,t=2,p=1$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".to_string()
        })
    })
}

pub fn password_hash_for(password: &str) -> AppResult<String> {
    if password.is_empty() {
        Ok(String::new())
    } else {
        hash_password(password)
    }
}

pub fn generate_password_reset_pin() -> String {
    let n = (Uuid::new_v4().as_u128() % 1_000_000) as u32;
    format!("{n:06}")
}

use emby_catalog::user_policy::apply_user_defaults;
pub use emby_catalog::user_policy::{default_user_policy, effective_user_policy};

pub fn default_user_configuration() -> Value {
    json!({
        "PlayDefaultAudioTrack": true,
        "DisplayMissingEpisodes": false,
        "SubtitleMode": "Smart",
        "OrderedViews": [],
        "LatestItemsExcludes": [],
        "MyMediaExcludes": [],
        "HidePlayedInLatest": true,
        "HidePlayedInMoreLikeThis": false,
        "HidePlayedInSuggestions": false,
        "RememberAudioSelections": true,
        "RememberSubtitleSelections": true,
        "EnableNextEpisodeAutoPlay": true,
        "ResumeRewindSeconds": 0,
        "IntroSkipMode": "ShowButton",
        "EnableLocalPassword": false,
    })
}

pub const LINLANG_TRACK_PREFERENCE_CONFIG_KEYS: [&str; 6] = [
    "LinlangAudioLanguageOrder",
    "LinlangSubtitleLanguageOrder",
    "LinlangPreferExternalSubtitles",
    "LinlangPreferAssSubtitles",
    "LinlangPreferTextSubtitles",
    "LinlangCustomSubtitleMode",
];

pub fn effective_user_configuration(configuration: &Value) -> Value {
    apply_user_defaults(
        default_user_configuration(),
        configuration,
        &[
            "AudioLanguagePreference",
            "SubtitleLanguagePreference",
            "EnableDisplayMirroring",
            "LinlangAudioLanguageOrder",
            "LinlangSubtitleLanguageOrder",
            "LinlangPreferExternalSubtitles",
            "LinlangPreferAssSubtitles",
            "LinlangPreferTextSubtitles",
            "LinlangCustomSubtitleMode",
        ],
    )
}

fn invalid_stored_track(field: &str) -> DbError {
    DbError::InternalError(format!("Invalid stored track preference: {field}"))
}

pub(crate) fn validate_stored_configuration(configuration: &Value) -> AppResult<()> {
    if !configuration.is_object() {
        return Err(AppError::InternalError(
            "Invalid stored user configuration".into(),
        ));
    }
    validate_user_tracks(configuration).map_err(invalid_stored_track)?;
    Ok(())
}

pub fn effective_user_configuration_with_global(
    configuration: &Value,
    global_subtitle_mode: &str,
) -> AppResult<Value> {
    validate_stored_configuration(configuration)?;
    let mut effective = effective_user_configuration(configuration);
    let effective_mode = resolve_effective_subtitle_mode(configuration, global_subtitle_mode);
    if let Some(obj) = effective.as_object_mut() {
        obj.insert("SubtitleMode".into(), Value::String(effective_mode));
    }
    Ok(effective)
}

// Dedicated endpoints own these keys, even before the first value is saved.
// A stale configuration from another tab must neither reset nor inject them.
const ACCOUNT_CONFIGURATION_KEYS: &[&str] = &[
    "DisplayPreferences",
    "TypedSettings",
    "ConnectLink",
    "ConnectUserId",
    "ConnectUserName",
];
const LIBRARY_DISPLAY_KEYS: &[&str] = &[
    "OrderedViews",
    "LinlangLibraryDisplayConfigured",
    "LinlangLibraryDisplayOrder",
];

pub const MAX_TYPED_SETTINGS_KEYS: usize = 64;
pub const MAX_TYPED_SETTING_KEY_BYTES: usize = 256;
pub const MAX_TYPED_SETTING_VALUE_BYTES: usize = 4096;
pub const MAX_TYPED_SETTINGS_SUBTREE_BYTES: usize = 64 * 1024;
pub const MAX_TYPED_SETTING_DEPTH: usize = 6;

pub const MAX_USER_CONFIGURATION_KEYS: usize = 128;
pub const MAX_USER_CONFIGURATION_KEY_BYTES: usize = 256;
pub const MAX_USER_CONFIGURATION_DEPTH: usize = 8;
pub const MAX_USER_CONFIGURATION_BYTES: usize = 128 * 1024;

fn validate_key_name(key: &str, max_bytes: usize, label: &str) -> DbResult<()> {
    if key.is_empty() || key.len() > max_bytes || key.chars().any(char::is_control) {
        return Err(DbError::ValidationError(format!(
            "{label} key must be 1..={max_bytes} non-control bytes"
        )));
    }
    Ok(())
}

fn validate_json_depth_and_keys(
    value: &Value,
    max_depth: usize,
    max_key_bytes: usize,
    label: &str,
) -> DbResult<()> {
    let mut stack = vec![(value, 0usize)];
    while let Some((node, depth)) = stack.pop() {
        match node {
            Value::Object(map) => {
                let next_depth = depth + 1;
                if next_depth > max_depth {
                    return Err(DbError::ValidationError(format!(
                        "{label} nesting depth cannot exceed {max_depth}"
                    )));
                }
                for (key, child) in map {
                    validate_key_name(key, max_key_bytes, label)?;
                    stack.push((child, next_depth));
                }
            }
            Value::Array(items) => {
                let next_depth = depth + 1;
                if next_depth > max_depth {
                    return Err(DbError::ValidationError(format!(
                        "{label} nesting depth cannot exceed {max_depth}"
                    )));
                }
                for item in items {
                    stack.push((item, next_depth));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) enum SerializedLenError {
    LimitExceeded,
    Serialize(serde_json::Error),
}

struct BoundedJsonByteCounter {
    written: usize,
    max_bytes: usize,
    exceeded: bool,
}

impl std::io::Write for BoundedJsonByteCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let next = self.written.saturating_add(buf.len());
        if next > self.max_bytes {
            self.exceeded = true;
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "serialized JSON byte limit exceeded",
            ));
        }
        self.written = next;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Counts serialized UTF-8 JSON bytes without heap buffer allocation, aborting
/// immediately once `max_bytes` is exceeded.
pub(crate) fn ensure_serialized_len_within<T: serde::Serialize + ?Sized>(
    value: &T,
    max_bytes: usize,
) -> Result<usize, SerializedLenError> {
    let mut counter = BoundedJsonByteCounter {
        written: 0,
        max_bytes,
        exceeded: false,
    };
    match serde_json::to_writer(&mut counter, value) {
        Ok(()) => Ok(counter.written),
        Err(_) if counter.exceeded => Err(SerializedLenError::LimitExceeded),
        Err(err) => Err(SerializedLenError::Serialize(err)),
    }
}

pub(crate) fn validate_total_configuration_bytes(config: &Value) -> DbResult<()> {
    match ensure_serialized_len_within(config, MAX_USER_CONFIGURATION_BYTES) {
        Ok(_) => Ok(()),
        Err(SerializedLenError::LimitExceeded) => Err(DbError::ValidationError(format!(
            "User configuration exceeds maximum size of {MAX_USER_CONFIGURATION_BYTES} bytes"
        ))),
        Err(SerializedLenError::Serialize(err)) => Err(DbError::InternalError(format!(
            "Failed to serialize configuration: {err}"
        ))),
    }
}

fn validate_typed_setting_entry_db(key: &str, value: &Value) -> DbResult<()> {
    if key.trim().is_empty() {
        return Err(DbError::ValidationError(
            "TypedSetting key cannot be empty".into(),
        ));
    }
    validate_key_name(key, MAX_TYPED_SETTING_KEY_BYTES, "TypedSetting")?;
    validate_json_depth_and_keys(
        value,
        MAX_TYPED_SETTING_DEPTH,
        MAX_TYPED_SETTING_KEY_BYTES,
        "TypedSetting",
    )?;
    match ensure_serialized_len_within(value, MAX_TYPED_SETTING_VALUE_BYTES) {
        Ok(_) => Ok(()),
        Err(SerializedLenError::LimitExceeded) => Err(DbError::ValidationError(format!(
            "TypedSetting value cannot exceed {MAX_TYPED_SETTING_VALUE_BYTES} bytes"
        ))),
        Err(SerializedLenError::Serialize(err)) => Err(DbError::InternalError(format!(
            "Failed to serialize TypedSetting: {err}"
        ))),
    }
}

pub fn validate_typed_setting_entry(key: &str, value: &Value) -> AppResult<()> {
    validate_typed_setting_entry_db(key, value).map_err(Into::into)
}

pub(crate) fn apply_typed_setting(config: &mut Value, key: &str, value: Value) -> DbResult<()> {
    validate_typed_setting_entry_db(key, &value)?;
    let config_obj = config
        .as_object()
        .ok_or_else(|| DbError::InternalError("Invalid user configuration JSON".into()))?;
    let mut candidate = match config_obj.get("TypedSettings") {
        Some(Value::Object(existing)) => existing.clone(),
        Some(_) => {
            return Err(DbError::InternalError(
                "Invalid TypedSettings configuration section".into(),
            ));
        }
        None => Map::new(),
    };
    candidate.insert(key.to_owned(), value);
    if candidate.len() > MAX_TYPED_SETTINGS_KEYS {
        return Err(DbError::ValidationError(format!(
            "TypedSettings cannot exceed {MAX_TYPED_SETTINGS_KEYS} keys"
        )));
    }
    if let Err(err) = ensure_serialized_len_within(&candidate, MAX_TYPED_SETTINGS_SUBTREE_BYTES) {
        return Err(match err {
            SerializedLenError::LimitExceeded => DbError::ValidationError(format!(
                "TypedSettings exceeds maximum size of {MAX_TYPED_SETTINGS_SUBTREE_BYTES} bytes"
            )),
            SerializedLenError::Serialize(err) => {
                DbError::InternalError(format!("Failed to serialize TypedSettings: {err}"))
            }
        });
    }
    let mut next_config = config_obj.clone();
    next_config.insert("TypedSettings".into(), Value::Object(candidate));
    let next_value = Value::Object(next_config);
    validate_total_configuration_bytes(&next_value)?;
    *config = next_value;
    Ok(())
}

fn validate_configuration_input(body: &Value) -> DbResult<()> {
    let map = body.as_object().ok_or_else(|| {
        DbError::ValidationError("User configuration must be a JSON object".into())
    })?;
    if map.len() > MAX_USER_CONFIGURATION_KEYS {
        return Err(DbError::ValidationError(format!(
            "User configuration cannot exceed {MAX_USER_CONFIGURATION_KEYS} keys"
        )));
    }
    validate_json_depth_and_keys(
        body,
        MAX_USER_CONFIGURATION_DEPTH,
        MAX_USER_CONFIGURATION_KEY_BYTES,
        "User configuration",
    )?;
    validate_total_configuration_bytes(body)
}

fn validate_merged_configuration_limits(config: &Value) -> DbResult<()> {
    let map = config
        .as_object()
        .ok_or_else(|| DbError::InternalError("Invalid stored user configuration".into()))?;
    if map.len() > MAX_USER_CONFIGURATION_KEYS {
        return Err(DbError::ValidationError(format!(
            "User configuration cannot exceed {MAX_USER_CONFIGURATION_KEYS} keys"
        )));
    }
    for (key, value) in map {
        if ACCOUNT_CONFIGURATION_KEYS.contains(&key.as_str())
            || LIBRARY_DISPLAY_KEYS.contains(&key.as_str())
        {
            continue;
        }
        validate_key_name(key, MAX_USER_CONFIGURATION_KEY_BYTES, "User configuration")?;
        validate_json_depth_and_keys(
            value,
            MAX_USER_CONFIGURATION_DEPTH - 1,
            MAX_USER_CONFIGURATION_KEY_BYTES,
            "User configuration",
        )?;
    }
    validate_total_configuration_bytes(config)
}

/// UserConfiguration includes view order. Client state and Connect identity
/// belong to the source account even when the administrator copies preferences.
pub(crate) fn copy_user_configuration(mut configuration: Value) -> AppResult<Value> {
    validate_stored_configuration(&configuration)?;
    if let Some(fields) = configuration.as_object_mut() {
        for &key in ACCOUNT_CONFIGURATION_KEYS {
            fields.remove(key);
        }
    }
    Ok(configuration)
}

pub fn preserve_private_user_configuration(existing: &Value, replacement: &Value) -> Value {
    let mut replacement = replacement.as_object().cloned().unwrap_or_default();
    let existing = existing.as_object();
    for &key in ACCOUNT_CONFIGURATION_KEYS
        .iter()
        .chain(LIBRARY_DISPLAY_KEYS)
    {
        match existing.and_then(|config| config.get(key)) {
            Some(stored) => {
                replacement.insert(key.into(), stored.clone());
            }
            None => {
                replacement.remove(key);
            }
        }
    }
    for key in LINLANG_TRACK_PREFERENCE_CONFIG_KEYS {
        match replacement.get(key) {
            None => {
                if let Some(value) = existing.and_then(|obj| obj.get(key))
                    && !value.is_null()
                {
                    replacement.insert(key.to_string(), value.clone());
                }
            }
            Some(Value::Null) => {
                replacement.remove(key);
            }
            Some(_) => {}
        }
    }
    Value::Object(replacement)
}

pub enum ConfigurationUpdate<'a> {
    Replace(&'a Value),
    Patch(&'a Value),
}

// The marker and mode form one preference. Only consult stored defaults
// after validating these two fields, even when repairing a different field.
fn subtitle_override(config: &Value, body: &Value, global_mode: &str) -> Option<String> {
    let current = resolve_effective_subtitle_mode(config, global_mode);
    let incoming = body
        .get("SubtitleMode")
        .and_then(Value::as_str)
        .map(sanitize_subtitle_mode);
    let custom = match body.get("LinlangCustomSubtitleMode") {
        Some(Value::Bool(flag)) => *flag,
        Some(Value::Null) => false,
        _ => {
            has_explicit_custom_subtitle_mode(config)
                || incoming.as_ref().is_some_and(|mode| mode != &current)
        }
    };
    custom.then_some(incoming.unwrap_or(current))
}

fn repair_subtitle_override(
    config: &Value,
    body: &Value,
    global_mode: &str,
) -> DbResult<Option<String>> {
    // Standard Emby booleans would disappear on replacement. Reject any
    // invalid preference the request neither replaces nor explicitly clears.
    let mut unaddressed = config.clone();
    let fields = unaddressed
        .as_object_mut()
        .ok_or_else(|| DbError::InternalError("Invalid stored user configuration".into()))?;
    let mut modes = json!({});
    for key in ["SubtitleMode", "LinlangCustomSubtitleMode"] {
        if let Some(value) = fields.remove(key) {
            modes[key] = value;
        }
    }
    fields.retain(|key, _| body.get(key).is_none());
    validate_user_tracks(&unaddressed).map_err(invalid_stored_track)?;
    let Err(field) = validate_user_tracks(&modes) else {
        return Ok(subtitle_override(&modes, body, global_mode));
    };
    let marker = body.get("LinlangCustomSubtitleMode");
    if matches!(marker, Some(Value::Bool(false) | Value::Null)) {
        return Ok(None);
    }
    let mode = body
        .get("SubtitleMode")
        .and_then(Value::as_str)
        .map(sanitize_subtitle_mode)
        .ok_or_else(|| invalid_stored_track(field))?;
    Ok(
        (marker == Some(&Value::Bool(true)) || mode != sanitize_subtitle_mode(global_mode))
            .then_some(mode),
    )
}

fn patch_configuration(fields: &mut Map<String, Value>, body: &Value) -> DbResult<()> {
    let patch = body
        .as_object()
        .ok_or_else(|| DbError::ValidationError("Invalid user configuration patch".into()))?;
    for (key, value) in patch {
        if ACCOUNT_CONFIGURATION_KEYS.contains(&key.as_str())
            || LIBRARY_DISPLAY_KEYS.contains(&key.as_str())
        {
            continue;
        }
        if value.is_null() && LINLANG_TRACK_PREFERENCE_CONFIG_KEYS.contains(&key.as_str()) {
            fields.remove(key);
        } else {
            fields.insert(key.clone(), value.clone());
        }
    }
    Ok(())
}

impl ConfigurationUpdate<'_> {
    fn apply(self, config: &mut Value, global_mode: &str) -> DbResult<()> {
        if !config.is_object() {
            return Err(DbError::InternalError(
                "Invalid stored user configuration".into(),
            ));
        }
        let (Self::Replace(body) | Self::Patch(body)) = self;
        let mode = match validate_user_tracks(config) {
            Ok(()) => subtitle_override(config, body, global_mode),
            Err(field) if matches!(self, Self::Patch(_)) => {
                return Err(invalid_stored_track(field));
            }
            Err(_) => repair_subtitle_override(config, body, global_mode)?,
        };
        validate_configuration_input(body)?;
        let mut next = match self {
            Self::Replace(body) => preserve_private_user_configuration(config, body),
            Self::Patch(_) => config.clone(),
        };
        let fields = next
            .as_object_mut()
            .ok_or_else(|| DbError::InternalError("Invalid stored user configuration".into()))?;
        if let Self::Patch(body) = self {
            patch_configuration(fields, body)?;
        }
        if let Some(mode) = mode {
            fields.insert("LinlangCustomSubtitleMode".into(), Value::Bool(true));
            fields.insert("SubtitleMode".into(), Value::String(mode));
        } else {
            fields.remove("LinlangCustomSubtitleMode");
            fields.remove("SubtitleMode");
        }
        validate_merged_configuration_limits(&next)?;
        validate_user_tracks(&next).map_err(invalid_stored_track)?;
        *config = next;
        Ok(())
    }
}

pub async fn update_configuration(
    state: &crate::authentication::Accounts,
    uid: Uuid,
    name: Option<&str>,
    update: ConfigurationUpdate<'_>,
) -> AppResult<bool> {
    let (ConfigurationUpdate::Replace(body) | ConfigurationUpdate::Patch(body)) = update;
    validate_configuration_input(body)?;
    validate_user_tracks(body)
        .map_err(|field| AppError::ValidationError(format!("Invalid track preference: {field}")))?;
    let mode = state
        .runtime_config
        .read()
        .await
        .playback_track_preferences
        .as_ref()
        .map_err(Clone::clone)?
        .subtitle_mode
        .clone();
    let updated =
        emby_db::repo::users::update_name_and_configuration_with(&state.db, uid, name, |config| {
            update.apply(config, &mode)
        })
        .await?;
    use emby_db::repo::users::ConfigurationWrite;
    match updated {
        ConfigurationWrite::Missing => return Ok(false),
        ConfigurationWrite::Unchanged => return Ok(true),
        ConfigurationWrite::Changed => {}
    }
    state
        .media_cache
        .invalidate_user_media_read_cache(uid)
        .await;
    if let Some(name) = name {
        state
            .session_cache
            .refresh_cached_user_name(uid, name)
            .await;
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn password_verification_preserves_existing_accounts() -> AppResult<()> {
        // Generated by argon2 0.5.3 using the defaults shipped in Linlang 0.1.0.
        let legacy = "$argon2id$v=19$m=19456,t=2,p=1$bGlubGFuZy1waGMtdGVzdA$Or9Eo52bzIRSYfKyND45yhv/xaRvHHHLawVya6+HRDE";
        assert!(verify_password("legacy-fixture", legacy));
        assert!(!verify_password("wrong", legacy));
        assert!(!verify_password("", "invalid-phc"));
        assert!(verify_password("", &password_hash_for("")?));
        assert!(!verify_password("wrong", ""));

        let fresh = hash_password("new-fixture")?;
        assert!(verify_password("new-fixture", &fresh));
        assert_ne!(fresh, hash_password("new-fixture")?);
        Ok(())
    }

    #[test]
    fn effective_user_configuration_with_global_applies_global_mode_unless_custom() -> AppResult<()>
    {
        let inherited = effective_user_configuration_with_global(&json!({}), "Always")?;
        assert_eq!(inherited["SubtitleMode"], "Always");

        let default_smart_inherits = effective_user_configuration_with_global(
            &json!({ "SubtitleMode": "Smart" }),
            "Always",
        )?;
        assert_eq!(default_smart_inherits["SubtitleMode"], "Always");

        let explicit_false_inherits = effective_user_configuration_with_global(
            &json!({
                "LinlangCustomSubtitleMode": false,
                "SubtitleMode": "None"
            }),
            "Always",
        )?;
        assert_eq!(explicit_false_inherits["SubtitleMode"], "Always");

        // Upgraded or migrated users who had an explicit non-Smart SubtitleMode
        // without LinlangCustomSubtitleMode preserve their override in both User API and PlaybackInfo.
        let upgraded_custom = effective_user_configuration_with_global(
            &json!({ "SubtitleMode": "Always" }),
            "Smart",
        )?;
        assert_eq!(upgraded_custom["SubtitleMode"], "Always");
        assert_eq!(
            resolve_effective_subtitle_mode(&json!({ "SubtitleMode": "Always" }), "Smart"),
            "Always"
        );
        assert!(has_explicit_custom_subtitle_mode(
            &json!({ "SubtitleMode": "Always" })
        ));
        assert!(!has_explicit_custom_subtitle_mode(
            &json!({ "SubtitleMode": "Smart" })
        ));

        let custom = effective_user_configuration_with_global(
            &json!({
                "LinlangCustomSubtitleMode": true,
                "SubtitleMode": "Smart",
                "LinlangAudioLanguageOrder": ["zh-mandarin", "original"],
                "LinlangPreferExternalSubtitles": false
            }),
            "Always",
        )?;
        assert_eq!(custom["SubtitleMode"], "Smart");
        assert_eq!(custom["LinlangCustomSubtitleMode"], true);
        assert_eq!(
            custom["LinlangAudioLanguageOrder"],
            json!(["zh-mandarin", "original"])
        );
        assert_eq!(custom["LinlangPreferExternalSubtitles"], false);
        Ok(())
    }

    #[test]
    fn corrupt_tracks_reject_projection_copy_patch_and_unrelated_replacement() {
        for stored in [
            json!([]),
            json!({"SubtitleMode":"Bogus"}),
            json!({"LinlangCustomSubtitleMode":"true"}),
            json!({"LinlangAudioLanguageOrder":["eng","eng"]}),
            json!({"LinlangPreferAssSubtitles":42}),
            json!({"RememberAudioSelections":"broken"}),
        ] {
            assert!(matches!(
                effective_user_configuration_with_global(&stored, "Always"),
                Err(AppError::InternalError(_))
            ));
            assert!(matches!(
                copy_user_configuration(stored.clone()),
                Err(AppError::InternalError(_))
            ));
            let mut config = stored.clone();
            let patch = json!({"SubtitleMode":"None","LinlangAudioLanguageOrder":null});
            assert!(matches!(
                ConfigurationUpdate::Patch(&patch).apply(&mut config, "Smart"),
                Err(DbError::InternalError(_))
            ));
            for body in [
                json!({"HidePlayedInLatest": false}),
                json!({"LinlangCustomSubtitleMode":true}),
            ] {
                assert!(matches!(
                    ConfigurationUpdate::Replace(&body).apply(&mut config, "Smart"),
                    Err(DbError::InternalError(_))
                ));
            }
            assert_eq!(config, stored);
        }
    }

    #[test]
    fn explicit_subtitle_repair_distinguishes_inheritance_and_custom_modes() -> DbResult<()> {
        for (body, expected) in [
            (json!({"SubtitleMode":"only-forced"}), Some("OnlyForced")),
            (json!({"SubtitleMode":"ALWAYS"}), None),
            (
                json!({"LinlangCustomSubtitleMode":true, "SubtitleMode":"always"}),
                Some("Always"),
            ),
            (
                json!({"LinlangCustomSubtitleMode":false, "SubtitleMode":"None"}),
                None,
            ),
            (json!({"LinlangCustomSubtitleMode":null}), None),
        ] {
            let mut config = json!({
                "SubtitleMode": "Bogus",
                "LinlangCustomSubtitleMode": 42,
                "OrderedViews": ["1"],
                "DisplayPreferences": {"style":"list"},
                "LinlangPreferTextSubtitles": false
            });
            ConfigurationUpdate::Replace(&body).apply(&mut config, "always")?;
            assert_eq!(config.get("SubtitleMode").and_then(Value::as_str), expected);
            assert_eq!(
                config
                    .get("LinlangCustomSubtitleMode")
                    .and_then(Value::as_bool),
                expected.map(|_| true)
            );
            assert_eq!(config["OrderedViews"], json!(["1"]));
            assert_eq!(config["DisplayPreferences"]["style"], "list");
            assert_eq!(config["LinlangPreferTextSubtitles"], false);
        }
        Ok(())
    }

    #[test]
    fn audio_repair_keeps_valid_custom_mode_and_private_fields() -> DbResult<()> {
        for order in [json!(["eng", "original"]), Value::Null] {
            let mut config = json!({
                "SubtitleMode": "None",
                "LinlangAudioLanguageOrder": 42,
                "LinlangSubtitleLanguageOrder": ["jpn"],
                "OrderedViews": ["2"],
                "DisplayPreferences": {"x":1}
            });
            let body = json!({"LinlangAudioLanguageOrder": order, "OrderedViews":[]});
            ConfigurationUpdate::Replace(&body).apply(&mut config, "Smart")?;
            assert_eq!(
                config.get("LinlangAudioLanguageOrder"),
                (!order.is_null()).then_some(&order)
            );
            assert_eq!(config["SubtitleMode"], "None");
            assert_eq!(config["LinlangCustomSubtitleMode"], true);
            assert_eq!(config["LinlangSubtitleLanguageOrder"], json!(["jpn"]));
            assert_eq!(config["OrderedViews"], json!(["2"]));
            assert_eq!(config["DisplayPreferences"]["x"], 1);
        }
        Ok(())
    }

    #[test]
    fn replacing_unrelated_preferences_retains_the_custom_mode_until_explicit_reset()
    -> anyhow::Result<()> {
        for clear in [Value::Bool(false), Value::Null] {
            let mut config = json!({});
            ConfigurationUpdate::Patch(&json!({"SubtitleMode":"None"}))
                .apply(&mut config, "Smart")?;
            ConfigurationUpdate::Replace(&json!({"HidePlayedInLatest":false}))
                .apply(&mut config, "Smart")?;
            assert_eq!(config["LinlangCustomSubtitleMode"], true);
            assert_eq!(config["SubtitleMode"], "None");
            ConfigurationUpdate::Patch(&json!({"LinlangCustomSubtitleMode":clear}))
                .apply(&mut config, "Smart")?;
            assert!(config.get("LinlangCustomSubtitleMode").is_none());
            assert!(config.get("SubtitleMode").is_none());
        }
        Ok(())
    }

    #[test]
    fn default_user_policy_disables_content_downloading_by_default() {
        assert_eq!(default_user_policy()["EnableContentDownloading"], false);
        assert_eq!(
            effective_user_policy(&json!({}))["EnableContentDownloading"],
            false
        );
        assert_eq!(
            effective_user_policy(&json!({ "EnableContentDownloading": true }))["EnableContentDownloading"],
            true
        );
    }

    #[test]
    fn preserve_private_user_configuration_preserves_missing_track_keys_and_allows_clear_or_replace()
     {
        let existing = json!({
            "OrderedViews": ["1"],
            "LinlangAudioLanguageOrder": ["zh-mandarin", "original"],
            "LinlangSubtitleLanguageOrder": ["zh-hans"],
            "LinlangPreferAssSubtitles": false,
            "LinlangCustomSubtitleMode": true
        });
        // Emby client payload omits Linlang* keys -> preserved; Admin UI sends null -> removed; sends value -> replaced
        let replacement = json!({
            "OrderedViews": [],
            "LinlangAudioLanguageOrder": null,
            "LinlangSubtitleLanguageOrder": ["eng"]
        });
        let merged = preserve_private_user_configuration(&existing, &replacement);
        assert_eq!(merged["OrderedViews"], json!(["1"]));
        assert!(merged.get("LinlangAudioLanguageOrder").is_none());
        assert_eq!(merged["LinlangSubtitleLanguageOrder"], json!(["eng"]));
        assert_eq!(merged["LinlangPreferAssSubtitles"], false);
        assert_eq!(merged["LinlangCustomSubtitleMode"], true);
    }

    #[test]
    fn typed_settings_enforces_key_value_count_depth_subtree_and_total_limits() {
        let mut config = json!({});

        // Key length & control characters rejected.
        assert!(matches!(
            apply_typed_setting(
                &mut config,
                &"k".repeat(MAX_TYPED_SETTING_KEY_BYTES + 1),
                json!(1)
            ),
            Err(DbError::ValidationError(_))
        ));
        assert!(matches!(
            apply_typed_setting(&mut config, "bad\nkey", json!(1)),
            Err(DbError::ValidationError(_))
        ));
        assert!(matches!(
            apply_typed_setting(&mut config, "   ", json!(1)),
            Err(DbError::ValidationError(_))
        ));

        // Single value > 4 KiB rejected.
        let oversized_val = json!("v".repeat(MAX_TYPED_SETTING_VALUE_BYTES));
        assert!(matches!(
            apply_typed_setting(&mut config, "big", oversized_val),
            Err(DbError::ValidationError(_))
        ));

        // Excess nesting depth rejected.
        let mut deep = json!(1);
        for _ in 0..=MAX_TYPED_SETTING_DEPTH {
            deep = json!([deep]);
        }
        assert!(matches!(
            apply_typed_setting(&mut config, "deep", deep),
            Err(DbError::ValidationError(_))
        ));

        // Key count limit (64 pass, 65th fails; updating an existing key at 64 succeeds).
        for idx in 0..MAX_TYPED_SETTINGS_KEYS {
            apply_typed_setting(&mut config, &format!("k{idx}"), json!(idx)).unwrap();
        }
        assert!(matches!(
            apply_typed_setting(&mut config, "k_over", json!(1)),
            Err(DbError::ValidationError(_))
        ));
        apply_typed_setting(&mut config, "k0", json!("updated")).unwrap();
        assert_eq!(config["TypedSettings"]["k0"], "updated");

        // Subtree serialized size cap (64 KiB).
        let mut size_cfg = json!({});
        let chunk = json!("x".repeat(MAX_TYPED_SETTING_VALUE_BYTES - 2));
        let mut hit_subtree_cap = false;
        for idx in 0..24 {
            match apply_typed_setting(&mut size_cfg, &format!("c{idx}"), chunk.clone()) {
                Ok(()) => {}
                Err(DbError::ValidationError(_)) => {
                    hit_subtree_cap = true;
                    break;
                }
                Err(other) => panic!("unexpected error: {other}"),
            }
        }
        assert!(hit_subtree_cap, "TypedSettings subtree must cap at 64 KiB");

        // Malformed TypedSettings container fails closed without mutating.
        let mut corrupt = json!({"TypedSettings": "not-an-object"});
        let snapshot = corrupt.clone();
        assert!(matches!(
            apply_typed_setting(&mut corrupt, "k", json!(1)),
            Err(DbError::InternalError(_))
        ));
        assert_eq!(corrupt, snapshot);
    }

    #[test]
    fn user_configuration_replace_and_patch_enforce_size_key_and_depth_caps() {
        // Oversized key name rejected.
        let mut config = json!({});
        let mut long_key_obj = Map::new();
        long_key_obj.insert(
            "k".repeat(MAX_USER_CONFIGURATION_KEY_BYTES + 1),
            json!(true),
        );
        let long_key_body = Value::Object(long_key_obj);
        assert!(matches!(
            ConfigurationUpdate::Patch(&long_key_body).apply(&mut config, "Smart"),
            Err(DbError::ValidationError(_))
        ));
        assert!(matches!(
            ConfigurationUpdate::Replace(&long_key_body).apply(&mut config, "Smart"),
            Err(DbError::ValidationError(_))
        ));

        // Excessive nesting depth rejected (depth == max succeeds, max + 1 fails).
        let mut at_limit = json!(true);
        for _ in 0..MAX_USER_CONFIGURATION_DEPTH {
            at_limit = json!({"n": at_limit});
        }
        assert!(
            ConfigurationUpdate::Patch(&at_limit)
                .apply(&mut config, "Smart")
                .is_ok()
        );
        let too_deep = json!({"n": at_limit});
        assert!(matches!(
            ConfigurationUpdate::Patch(&too_deep).apply(&mut config, "Smart"),
            Err(DbError::ValidationError(_))
        ));

        // Cumulative keys via /Configuration/Partial cap at MAX_USER_CONFIGURATION_KEYS.
        let mut keyed = json!({});
        for idx in 0..MAX_USER_CONFIGURATION_KEYS {
            let patch = json!({ format!("custom_{idx}"): idx });
            ConfigurationUpdate::Patch(&patch)
                .apply(&mut keyed, "Smart")
                .unwrap();
        }
        let extra = json!({ "custom_overflow": 1 });
        assert!(matches!(
            ConfigurationUpdate::Patch(&extra).apply(&mut keyed, "Smart"),
            Err(DbError::ValidationError(_))
        ));

        // Whole users.configuration serialized size cap (128 KiB) across accumulated fields.
        let mut bulky = json!({});
        let big_str = "a".repeat(32 * 1024);
        let mut hit_total_cap = false;
        for idx in 0..6 {
            let patch = json!({ format!("blob_{idx}"): big_str.clone() });
            match ConfigurationUpdate::Patch(&patch).apply(&mut bulky, "Smart") {
                Ok(()) => {}
                Err(DbError::ValidationError(_)) => {
                    hit_total_cap = true;
                    break;
                }
                Err(other) => panic!("unexpected error: {other}"),
            }
        }
        assert!(
            hit_total_cap,
            "merged users.configuration must cap at 128 KiB"
        );
    }

    #[test]
    fn streaming_json_byte_counter_matches_exact_len_and_short_circuits_on_overflow() {
        let payload = json!({
            "alpha": [1, 2, 3],
            "beta": "hello",
        });
        let exact = payload.to_string().len();
        assert_eq!(
            ensure_serialized_len_within(&payload, exact).ok(),
            Some(exact)
        );
        assert!(matches!(
            ensure_serialized_len_within(&payload, exact - 1),
            Err(SerializedLenError::LimitExceeded)
        ));
    }
}
