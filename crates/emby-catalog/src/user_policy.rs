//! Defaults, strict Fail-Closed policy parsing, and effective permissions
//! shared by all catalog consumers.
use crate::resource_ids::parse_media_id;
use emby_db::{DbError, DbResult, repo::BlockedUnratedItems};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

const OPTIONAL_FIELDS: &[&str] = &[
    "MaxParentalRating",
    "AuthenticationProviderId",
    "BlockedMediaFolders",
];
const UNSUPPORTED: &[(&str, &str)] = &[
    ("AllowedTags", "BlockedTags with IsTagBlockingModeInclusive"),
    ("EnabledVirtualLibraries", "EnabledFolders"),
];

fn policy_object(policy: &Value) -> DbResult<&serde_json::Map<String, Value>> {
    static KEYS: OnceLock<HashMap<String, String>> = OnceLock::new();
    let obj = policy.as_object().ok_or_else(|| {
        DbError::ValidationError("Invalid user policy: expected JSON object".into())
    })?;
    let keys = KEYS.get_or_init(|| {
        default_user_policy()
            .as_object()
            .into_iter()
            .flat_map(|map| map.keys().map(String::as_str))
            .chain(OPTIONAL_FIELDS.iter().copied())
            .chain(UNSUPPORTED.iter().map(|&(key, _)| key))
            .map(|key| (key.to_ascii_lowercase(), key.to_owned()))
            .collect()
    });
    for key in obj.keys() {
        if let Some(canonical) = keys.get(&key.trim().to_ascii_lowercase())
            && canonical != key
        {
            return Err(DbError::ValidationError(format!(
                "Invalid user policy field {key:?}. Use {canonical}"
            )));
        }
    }
    for &(unsupported, supported) in UNSUPPORTED {
        if obj.contains_key(unsupported) {
            return Err(DbError::ValidationError(format!(
                "Unsupported user policy field {unsupported}. Use {supported}"
            )));
        }
    }
    Ok(obj)
}

/// Missing means unlimited. A malformed limit must never grant unlimited playback.
pub fn stream_limit(policy: &Value) -> DbResult<u32> {
    parse_stream_limit(policy_object(policy)?)
}

fn parse_stream_limit(policy: &serde_json::Map<String, Value>) -> DbResult<u32> {
    let Some(value) = policy.get("SimultaneousStreamLimit") else {
        return Ok(0);
    };
    value
        .as_u64()
        .filter(|&n| n <= i32::MAX as u64)
        .map(|n| n as u32)
        .ok_or_else(|| {
            DbError::ValidationError("SimultaneousStreamLimit 必须为非负的 32 位整数".into())
        })
}

/// Missing means unlimited (`0`). A malformed limit (including explicit `null`,
/// negative values, floats, strings, or > `i32::MAX`) fails closed.
pub fn remote_client_bitrate_limit(policy: &Value) -> DbResult<u64> {
    parse_remote_client_bitrate_limit(policy_object(policy)?)
}

fn parse_remote_client_bitrate_limit(policy: &serde_json::Map<String, Value>) -> DbResult<u64> {
    let Some(value) = policy.get("RemoteClientBitrateLimit") else {
        return Ok(0);
    };
    value
        .as_u64()
        .filter(|&n| n <= i32::MAX as u64)
        .ok_or_else(|| {
            DbError::ValidationError("RemoteClientBitrateLimit 必须为非负的 32 位整数".into())
        })
}

/// Missing means allowed (`true`). A malformed value (including explicit `null`
/// or non-boolean types) fails closed.
pub fn enable_remote_access(policy: &Value) -> DbResult<bool> {
    let obj = policy_object(policy)?;
    parse_optional_bool(obj, "EnableRemoteAccess", true)
}

/// Strictly validated, immutable view of a persisted Emby `UserPolicy` JSONB document.
///
/// Follows Fail-Closed discipline: absent fields take their Emby protocol
/// default (and `MaxParentalRating: null` means unrestricted), while any
/// present security/access field with `null`, an invalid type, an out-of-range
/// value, blank tag/device entry, or unparseable member returns a validation
/// error instead of silently falling back to an unrestricted default.
/// Compatibility keys may be ignored. Unsupported visibility grants are
/// rejected so clients cannot mistake them for effective restrictions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedUserPolicy {
    pub is_administrator: bool,
    pub is_disabled: bool,
    pub is_hidden: bool,
    pub is_hidden_remotely: bool,
    pub enable_remote_access: bool,
    pub enable_all_devices: bool,
    pub enabled_devices: Vec<String>,
    pub enable_all_folders: bool,
    pub enabled_folders: Vec<i64>,
    pub max_parental_rating: Option<i32>,
    pub blocked_tags: Vec<String>,
    pub tag_blocking_mode_inclusive: bool,
    pub block_unrated: BlockedUnratedItems,
    pub simultaneous_stream_limit: u32,
    pub remote_client_bitrate_limit: u64,
    capabilities: HashMap<String, bool>,
}

fn default_boolean_capabilities() -> &'static HashMap<String, bool> {
    static DEFAULTS: OnceLock<HashMap<String, bool>> = OnceLock::new();
    DEFAULTS.get_or_init(|| {
        default_user_policy()
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(k, v)| Some((k.clone(), v.as_bool()?)))
            .collect()
    })
}

fn parse_optional_bool(
    obj: &serde_json::Map<String, Value>,
    key: &str,
    default: bool,
) -> DbResult<bool> {
    match obj.get(key) {
        None => Ok(default),
        Some(Value::Bool(flag)) => Ok(*flag),
        Some(_) => Err(DbError::ValidationError(format!(
            "Invalid user policy field {key}: expected boolean"
        ))),
    }
}

fn parse_enabled_devices(obj: &serde_json::Map<String, Value>) -> DbResult<Vec<String>> {
    let Some(raw) = obj.get("EnabledDevices") else {
        return Ok(Vec::new());
    };
    let Some(items) = raw.as_array() else {
        return Err(DbError::ValidationError(
            "Invalid user policy field EnabledDevices: expected array".into(),
        ));
    };
    let mut devices = Vec::with_capacity(items.len());
    for entry in items {
        let Some(text) = entry.as_str() else {
            return Err(DbError::ValidationError(
                "Invalid user policy field EnabledDevices: entries must be strings".into(),
            ));
        };
        if text.trim().is_empty() {
            return Err(DbError::ValidationError(
                "Invalid user policy field EnabledDevices: entries must not be blank".into(),
            ));
        }
        devices.push(text.to_owned());
    }
    Ok(devices)
}

fn parse_enabled_folders(obj: &serde_json::Map<String, Value>) -> DbResult<Vec<i64>> {
    let Some(raw) = obj.get("EnabledFolders") else {
        return Ok(Vec::new());
    };
    let Some(items) = raw.as_array() else {
        return Err(DbError::ValidationError(
            "Invalid user policy field EnabledFolders: expected array".into(),
        ));
    };
    let mut ids = Vec::with_capacity(items.len());
    for entry in items {
        let parsed = match entry {
            Value::String(s) => parse_media_id(s),
            Value::Number(n) => n.as_i64().filter(|id| *id > 3),
            _ => None,
        };
        let Some(id) = parsed else {
            return Err(DbError::ValidationError(
                "Invalid user policy field EnabledFolders: contains malformed library ID".into(),
            ));
        };
        ids.push(id);
    }
    Ok(ids)
}

fn parse_max_parental_rating(obj: &serde_json::Map<String, Value>) -> DbResult<Option<i32>> {
    match obj.get("MaxParentalRating") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => n
            .as_i64()
            .and_then(|v| i32::try_from(v).ok())
            .map(Some)
            .ok_or_else(|| {
                DbError::ValidationError(
                    "Invalid user policy field MaxParentalRating: expected 32-bit integer".into(),
                )
            }),
        Some(_) => Err(DbError::ValidationError(
            "Invalid user policy field MaxParentalRating: expected integer or null".into(),
        )),
    }
}

fn parse_blocked_tags(obj: &serde_json::Map<String, Value>) -> DbResult<Vec<String>> {
    let Some(raw) = obj.get("BlockedTags") else {
        return Ok(Vec::new());
    };
    let Some(entries) = raw.as_array() else {
        return Err(DbError::ValidationError(
            "Invalid user policy field BlockedTags: expected array".into(),
        ));
    };
    let mut tags = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some(text) = entry.as_str() else {
            return Err(DbError::ValidationError(
                "Invalid user policy field BlockedTags: entries must be strings".into(),
            ));
        };
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return Err(DbError::ValidationError(
                "Invalid user policy field BlockedTags: entries must not be blank".into(),
            ));
        }
        tags.push(trimmed.to_lowercase());
    }
    Ok(tags)
}

fn parse_block_unrated_items(
    obj: &serde_json::Map<String, Value>,
) -> DbResult<BlockedUnratedItems> {
    match obj.get("BlockUnratedItems") {
        None => Ok(BlockedUnratedItems::NONE),
        Some(Value::Bool(false)) => Ok(BlockedUnratedItems::NONE),
        Some(Value::Bool(true)) => Ok(BlockedUnratedItems::ALL),
        Some(Value::Array(entries)) => {
            let mut mask = BlockedUnratedItems::NONE;
            for entry in entries {
                let Some(text) = entry.as_str() else {
                    return Err(DbError::ValidationError(
                        "Invalid user policy field BlockUnratedItems: entries must be strings"
                            .into(),
                    ));
                };
                let Some(flag) = BlockedUnratedItems::from_emby_name(text) else {
                    return Err(DbError::ValidationError(format!(
                        "Invalid user policy field BlockUnratedItems: unknown item category {text:?}"
                    )));
                };
                mask = mask.union(flag);
            }
            Ok(mask)
        }
        Some(_) => Err(DbError::ValidationError(
            "Invalid user policy field BlockUnratedItems: expected array or boolean".into(),
        )),
    }
}

impl ParsedUserPolicy {
    pub fn parse(raw: &Value) -> DbResult<Self> {
        let obj = policy_object(raw)?;
        let is_administrator = parse_optional_bool(obj, "IsAdministrator", false)?;
        let is_disabled = parse_optional_bool(obj, "IsDisabled", false)?;
        let is_hidden = parse_optional_bool(obj, "IsHidden", false)?;
        let is_hidden_remotely = parse_optional_bool(obj, "IsHiddenRemotely", true)?;
        let enable_remote_access = parse_optional_bool(obj, "EnableRemoteAccess", true)?;
        let enable_all_devices = parse_optional_bool(obj, "EnableAllDevices", true)?;
        let enabled_devices = parse_enabled_devices(obj)?;
        let enable_all_folders = parse_optional_bool(obj, "EnableAllFolders", true)?;
        let enabled_folders = parse_enabled_folders(obj)?;
        let max_parental_rating = parse_max_parental_rating(obj)?;
        let blocked_tags = parse_blocked_tags(obj)?;
        let tag_blocking_mode_inclusive =
            parse_optional_bool(obj, "IsTagBlockingModeInclusive", false)?;
        let block_unrated = parse_block_unrated_items(obj)?;
        let simultaneous_stream_limit = parse_stream_limit(obj)?;
        let remote_client_bitrate_limit = parse_remote_client_bitrate_limit(obj)?;

        let mut capabilities = HashMap::new();
        for (flag, &default) in default_boolean_capabilities() {
            let enabled = parse_optional_bool(obj, flag, default)?;
            let effective = if matches!(
                flag.as_str(),
                "EnableLiveTvManagement" | "EnableLiveTvAccess"
            ) {
                false
            } else {
                enabled
            };
            capabilities.insert(flag.clone(), effective);
        }

        Ok(Self {
            is_administrator,
            is_disabled,
            is_hidden,
            is_hidden_remotely,
            enable_remote_access,
            enable_all_devices,
            enabled_devices,
            enable_all_folders,
            enabled_folders,
            max_parental_rating,
            blocked_tags,
            tag_blocking_mode_inclusive,
            block_unrated,
            simultaneous_stream_limit,
            remote_client_bitrate_limit,
            capabilities,
        })
    }

    pub fn allows(&self, flag: &str) -> bool {
        if matches!(flag, "EnableLiveTvManagement" | "EnableLiveTvAccess") {
            return false;
        }
        self.capabilities.get(flag).copied().unwrap_or(false)
    }

    pub fn effective_parental_rating_limit(&self) -> Option<i32> {
        (!self.is_administrator)
            .then_some(self.max_parental_rating)
            .flatten()
    }

    pub fn effective_block_unrated(&self) -> BlockedUnratedItems {
        if self.is_administrator {
            BlockedUnratedItems::NONE
        } else {
            self.block_unrated
        }
    }

    pub fn effective_tag_visibility(&self) -> Option<crate::access::TagVisibilityPolicy> {
        if self.is_administrator || self.blocked_tags.is_empty() {
            return None;
        }
        Some(crate::access::TagVisibilityPolicy {
            tags: self.blocked_tags.clone(),
            inclusive: self.tag_blocking_mode_inclusive,
        })
    }

    pub fn visible_library_ids(&self, rows: &[(i64, bool)]) -> Vec<i64> {
        if !self.is_administrator && !self.enable_all_folders {
            let enabled: HashSet<i64> = self.enabled_folders.iter().copied().collect();
            rows.iter()
                .filter_map(|&(id, is_system_boxsets)| {
                    (enabled.contains(&id) || is_system_boxsets).then_some(id)
                })
                .collect()
        } else {
            rows.iter().map(|&(id, _)| id).collect()
        }
    }
}

pub fn default_user_policy() -> Value {
    json!({
        "IsAdministrator": false,
        "IsHidden": false,
        "IsHiddenRemotely": true,
        "IsHiddenFromUnusedDevices": false,
        "IsDisabled": false,
        "LockedOutDate": 0,
        "AllowTagOrRating": false,
        "BlockedTags": [],
        "IsTagBlockingModeInclusive": false,
        "IncludeTags": [],
        "EnableUserPreferenceAccess": true,
        "AccessSchedules": [],
        "BlockUnratedItems": [],
        "EnableRemoteControlOfOtherUsers": false,
        "EnableSharedDeviceControl": true,
        "EnableRemoteAccess": true,
        "EnableLiveTvManagement": false,
        "EnableLiveTvAccess": false,
        "EnableMediaPlayback": true,
        "EnableAudioPlaybackTranscoding": true,
        "EnableVideoPlaybackTranscoding": true,
        "AutoRemoteQuality": 0,
        "EnablePlaybackRemuxing": true,
        "EnableContentDeletion": false,
        "RestrictedFeatures": [],
        "EnableContentDeletionFromFolders": [],
        "EnableContentDownloading": false,
        "EnableSubtitleDownloading": true,
        "EnableSubtitleManagement": false,
        "EnableSyncTranscoding": true,
        "EnableMediaConversion": true,
        "EnabledChannels": [],
        "EnableAllChannels": true,
        "EnabledFolders": [],
        "EnableAllFolders": true,
        "InvalidLoginAttemptCount": 0,
        "EnablePublicSharing": true,
        "RemoteClientBitrateLimit": 0,
        "ExcludedSubFolders": [],
        "SimultaneousStreamLimit": 0,
        "EnabledDevices": [],
        "EnableAllDevices": true,
        "AllowCameraUpload": true,
        "AllowSharingPersonalItems": false,
    })
}

pub fn apply_user_defaults(defaults: Value, stored: &Value, optional_fields: &[&str]) -> Value {
    let Some(stored) = stored.as_object() else {
        return defaults;
    };
    let mut merged = defaults.as_object().cloned().unwrap_or_default();
    for (key, value) in stored {
        if value.is_null() {
            continue;
        }
        if merged.contains_key(key) || optional_fields.contains(&key.as_str()) {
            merged.insert(key.clone(), value.clone());
        }
    }
    Value::Object(merged)
}

pub fn effective_user_policy(policy: &Value) -> Value {
    let mut effective = apply_user_defaults(default_user_policy(), policy, OPTIONAL_FIELDS);

    // Linlang deliberately excludes Live TV/IPTV/DVR. Existing databases may
    // contain Emby-style defaults with these permissions enabled, so constrain
    // the capability at the response boundary as well as for new users.
    if let Some(policy) = effective.as_object_mut() {
        policy.insert("EnableLiveTvManagement".into(), Value::Bool(false));
        policy.insert("EnableLiveTvAccess".into(), Value::Bool(false));
    }
    effective
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_keys_require_exact_spelling_even_when_a_canonical_value_exists() -> DbResult<()> {
        let mut raw = default_user_policy();
        raw["SyncPlayAccess"] = json!("JoinGroups");
        raw["BlockedChannels"] = json!([]);
        raw["BlockedFolders"] = json!(["legacy"]);
        raw["PasswordResetProviderId"] = json!("default");
        raw["MaxActiveSessions"] = json!(3);
        raw["AuthenticationProviderId"] = json!("provider");
        ParsedUserPolicy::parse(&raw)?;
        for key in default_user_policy()
            .as_object()
            .into_iter()
            .flat_map(|o| o.keys().map(String::as_str))
            .chain(OPTIONAL_FIELDS.iter().copied())
            .chain(["AllowedTags", "EnabledVirtualLibraries"])
        {
            let mut camel = key.to_owned();
            camel[..1].make_ascii_lowercase();
            for alias in [
                camel,
                format!("{key} "),
                format!("\t{}", key.to_ascii_uppercase()),
            ] {
                let mut bad = raw.clone();
                bad[&alias] = json!(false);
                assert!(
                    matches!(
                        ParsedUserPolicy::parse(&bad),
                        Err(DbError::ValidationError(_))
                    ),
                    "{alias}"
                );
            }
        }
        assert!(stream_limit(&json!({"simultaneousStreamLimit":1})).is_err());
        assert!(enable_remote_access(&json!({"enableRemoteAccess":false})).is_err());
        assert!(remote_client_bitrate_limit(&json!({"RemoteClientBitrateLimit ":10})).is_err());
        Ok(())
    }

    #[test]
    fn unsupported_visibility_grants_fail_closed() -> DbResult<()> {
        let mut raw = default_user_policy();
        ParsedUserPolicy::parse(&raw)?;
        for key in ["AllowedTags", "EnabledVirtualLibraries"] {
            for value in [Value::Null, json!([]), json!(["kids"])] {
                raw[key] = value;
                assert!(matches!(
                    ParsedUserPolicy::parse(&raw),
                    Err(DbError::ValidationError(message)) if message.contains(key)
                ));
            }
            raw = default_user_policy();
        }
        Ok(())
    }

    #[test]
    fn stream_limit_rejects_malformed_numbers() {
        assert_eq!(stream_limit(&json!({})).unwrap(), 0);
        for n in [0, 1, i32::MAX] {
            assert_eq!(
                stream_limit(&json!({"SimultaneousStreamLimit": n})).unwrap(),
                n as u32
            );
        }
        for value in [
            json!(null),
            json!(-1),
            json!(1.5),
            json!(2147483648_u64),
            json!("1"),
        ] {
            assert!(stream_limit(&json!({"SimultaneousStreamLimit": value})).is_err());
        }
    }

    #[test]
    fn remote_client_bitrate_limit_rejects_null_and_malformed_numbers() {
        assert_eq!(remote_client_bitrate_limit(&json!({})).unwrap(), 0);
        for n in [0_u64, 4_000_000, i32::MAX as u64] {
            assert_eq!(
                remote_client_bitrate_limit(&json!({"RemoteClientBitrateLimit": n})).unwrap(),
                n
            );
            assert_eq!(
                ParsedUserPolicy::parse(&json!({"RemoteClientBitrateLimit": n}))
                    .unwrap()
                    .remote_client_bitrate_limit,
                n
            );
        }
        for value in [
            json!(null),
            json!(-1),
            json!(1.5),
            json!(2147483648_u64),
            json!("4000000"),
        ] {
            assert!(
                remote_client_bitrate_limit(&json!({"RemoteClientBitrateLimit": value})).is_err()
            );
            assert!(ParsedUserPolicy::parse(&json!({"RemoteClientBitrateLimit": value})).is_err());
        }
    }

    #[test]
    fn parsed_user_policy_fails_closed_on_corrupted_security_fields() {
        // Missing fields get defaults; null MaxParentalRating means unrestricted.
        let empty = ParsedUserPolicy::parse(&json!({})).unwrap();
        assert!(!empty.is_administrator);
        assert!(empty.is_hidden_remotely);
        assert!(empty.enable_remote_access);
        assert!(empty.enable_all_folders);
        assert!(enable_remote_access(&json!({})).unwrap());
        let remote_overrides = ParsedUserPolicy::parse(&json!({
            "IsHiddenRemotely": false,
            "EnableRemoteAccess": false,
        }))
        .unwrap();
        assert!(!remote_overrides.is_hidden_remotely);
        assert!(!remote_overrides.enable_remote_access);
        assert!(!enable_remote_access(&json!({"EnableRemoteAccess": false})).unwrap());
        assert!(enable_remote_access(&json!({"EnableRemoteAccess": null})).is_err());
        assert!(enable_remote_access(&json!({"EnableRemoteAccess": "true"})).is_err());
        assert!(enable_remote_access(&json!([])).is_err());
        assert_eq!(empty.effective_parental_rating_limit(), None);
        assert_eq!(empty.effective_block_unrated(), BlockedUnratedItems::NONE);
        assert!(empty.allows("EnableMediaPlayback"));
        assert!(!empty.allows("EnableContentDownloading"));
        assert!(!empty.allows("EnableLiveTvAccess"));

        // Valid BlockUnratedItems categories parse cleanly.
        let unrated =
            ParsedUserPolicy::parse(&json!({"BlockUnratedItems": ["Movie", "Series"]})).unwrap();
        assert!(unrated.effective_block_unrated().blocks_item_type("Movie"));
        assert!(
            unrated
                .effective_block_unrated()
                .blocks_item_type("Episode")
        );
        assert!(
            !unrated
                .effective_block_unrated()
                .blocks_item_type("Trailer")
        );

        // Corrupted security fields and explicit nulls on non-nullable fields must fail closed.
        for bad in [
            json!([]),
            json!({"IsAdministrator": null}),
            json!({"IsDisabled": null}),
            json!({"IsHidden": null}),
            json!({"IsHiddenRemotely": null}),
            json!({"IsHiddenRemotely": "false"}),
            json!({"EnableRemoteAccess": null}),
            json!({"EnableRemoteAccess": "true"}),
            json!({"EnableAllDevices": null}),
            json!({"EnabledDevices": null}),
            json!({"EnabledDevices": "phone"}),
            json!({"EnabledDevices": ["phone", 1]}),
            json!({"EnabledDevices": [""]}),
            json!({"EnabledDevices": ["   "]}),
            json!({"EnableAllFolders": null}),
            json!({"EnabledFolders": null}),
            json!({"MaxParentalRating": "7"}),
            json!({"MaxParentalRating": 9_999_999_999_i64}),
            json!({"BlockedTags": null}),
            json!({"BlockedTags": "NSFW"}),
            json!({"BlockedTags": ["ok", 42]}),
            json!({"BlockedTags": [""]}),
            json!({"BlockedTags": ["   "]}),
            json!({"IsTagBlockingModeInclusive": null}),
            json!({"IsTagBlockingModeInclusive": "true"}),
            json!({"EnabledFolders": "10"}),
            json!({"EnabledFolders": ["1", "25"]}),
            json!({"EnabledFolders": ["not-an-id"]}),
            json!({"BlockUnratedItems": null}),
            json!({"BlockUnratedItems": ["NotACategory"]}),
            json!({"BlockUnratedItems": [123]}),
            json!({"EnableMediaPlayback": null}),
            json!({"EnableMediaPlayback": "true"}),
            json!({"EnableLiveTvAccess": null}),
            json!({"EnableLiveTvManagement": "false"}),
        ] {
            assert!(
                ParsedUserPolicy::parse(&bad).is_err(),
                "expected fail-closed error for {bad}"
            );
        }

        // Empty arrays and real Emby/Embyboss compatibility keys remain valid.
        let compat = ParsedUserPolicy::parse(&json!({
            "MaxParentalRating": null,
            "BlockedTags": [],
            "EnabledDevices": [],
            "EnabledFolders": [],
            "BlockedFolders": ["legacy-folder"],
            "PasswordResetProviderId": "default",
            "BlockedChannels": [],
            "MaxActiveSessions": 3,
        }))
        .unwrap();
        assert!(compat.blocked_tags.is_empty());
        assert!(compat.enabled_devices.is_empty());
        assert_eq!(compat.effective_parental_rating_limit(), None);
    }
}
