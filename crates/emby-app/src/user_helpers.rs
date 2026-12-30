//! User defaults and password operations shared by account management and imports.

use crate::error::{AppError, AppResult};
use argon2::{Argon2, PasswordHasher, PasswordVerifier};
use emby_playback::track_selection::{
    has_explicit_custom_subtitle_mode, resolve_effective_subtitle_mode, sanitize_subtitle_mode,
};
use serde_json::{Value, json};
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

pub fn effective_user_configuration_with_global(
    configuration: &Value,
    global_subtitle_mode: &str,
) -> Value {
    let mut effective = effective_user_configuration(configuration);
    let effective_mode = resolve_effective_subtitle_mode(configuration, global_subtitle_mode);
    if let Some(obj) = effective.as_object_mut() {
        obj.insert("SubtitleMode".into(), Value::String(effective_mode));
    }
    effective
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

/// UserConfiguration includes view order. Client state and Connect identity
/// belong to the source account even when the administrator copies preferences.
pub(crate) fn copy_user_configuration(mut configuration: Value) -> Value {
    if let Some(fields) = configuration.as_object_mut() {
        for &key in ACCOUNT_CONFIGURATION_KEYS {
            fields.remove(key);
        }
    }
    configuration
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

impl ConfigurationUpdate<'_> {
    fn apply(self, config: &mut Value, global_mode: &str) -> emby_db::DbResult<()> {
        let (Self::Replace(body) | Self::Patch(body)) = self;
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
        if matches!(self, Self::Replace(_)) {
            *config = preserve_private_user_configuration(config, body);
        }
        let fields = config.as_object_mut().ok_or_else(|| {
            emby_db::DbError::InternalError("Invalid stored user configuration".into())
        })?;
        if let Self::Patch(body) = self {
            let patch = body.as_object().ok_or_else(|| {
                emby_db::DbError::ValidationError("Invalid user configuration patch".into())
            })?;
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
        }
        // The marker and value are one preference. An unrelated save may
        // omit either field and must not turn a custom choice into inheritance.
        if custom {
            fields.insert("LinlangCustomSubtitleMode".into(), Value::Bool(true));
            fields.insert(
                "SubtitleMode".into(),
                Value::String(incoming.unwrap_or(current)),
            );
        } else {
            fields.remove("LinlangCustomSubtitleMode");
            fields.remove("SubtitleMode");
        }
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
    if !body.is_object() {
        return Err(AppError::ValidationError(
            "User configuration must be a JSON object".into(),
        ));
    }
    emby_playback::track_selection::validate_user_tracks(body)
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
            emby_playback::track_selection::validate_user_tracks(config).map_err(|field| {
                emby_db::DbError::InternalError(format!("Invalid stored track preference: {field}"))
            })?;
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
    fn effective_user_configuration_with_global_applies_global_mode_unless_custom() {
        let inherited = effective_user_configuration_with_global(&json!({}), "Always");
        assert_eq!(inherited["SubtitleMode"], "Always");

        let default_smart_inherits =
            effective_user_configuration_with_global(&json!({ "SubtitleMode": "Smart" }), "Always");
        assert_eq!(default_smart_inherits["SubtitleMode"], "Always");

        let explicit_false_inherits = effective_user_configuration_with_global(
            &json!({
                "LinlangCustomSubtitleMode": false,
                "SubtitleMode": "None"
            }),
            "Always",
        );
        assert_eq!(explicit_false_inherits["SubtitleMode"], "Always");

        // Upgraded or migrated users who had an explicit non-Smart SubtitleMode
        // without LinlangCustomSubtitleMode preserve their override in both User API and PlaybackInfo.
        let upgraded_custom =
            effective_user_configuration_with_global(&json!({ "SubtitleMode": "Always" }), "Smart");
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
        );
        assert_eq!(custom["SubtitleMode"], "Smart");
        assert_eq!(custom["LinlangCustomSubtitleMode"], true);
        assert_eq!(
            custom["LinlangAudioLanguageOrder"],
            json!(["zh-mandarin", "original"])
        );
        assert_eq!(custom["LinlangPreferExternalSubtitles"], false);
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
}
