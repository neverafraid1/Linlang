//! Defaults and effective permissions shared by all catalog consumers.
use serde_json::{Value, json};

/// Missing means unlimited. A malformed limit must never grant unlimited playback.
pub fn stream_limit(policy: &Value) -> emby_db::DbResult<u32> {
    let Some(value) = policy.get("SimultaneousStreamLimit") else {
        return Ok(0);
    };
    value
        .as_u64()
        .filter(|&n| n <= i32::MAX as u64)
        .map(|n| n as u32)
        .ok_or_else(|| {
            emby_db::DbError::ValidationError(
                "SimultaneousStreamLimit 必须为非负的 32 位整数".into(),
            )
        })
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
    let mut effective = apply_user_defaults(
        default_user_policy(),
        policy,
        &[
            "MaxParentalRating",
            "AuthenticationProviderId",
            "BlockedMediaFolders",
        ],
    );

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
}
