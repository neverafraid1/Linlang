use serde::Deserialize;
use serde_json::Value;

pub const PLAYBACK_TRACK_PREFERENCES_SETTING_KEY: &str = "playback_track_preferences";

const MAX_TRACK_LANGUAGE_ORDER_LEN: usize = 16;

const KNOWN_TRACK_LANGUAGE_TOKENS: &[&str] = &[
    "original",
    "zh-mandarin",
    "zh-cantonese",
    "zh-hans-bilingual",
    "zh-hans",
    "zh-hant-bilingual",
    "zh-hant",
    "zho",
    "eng",
    "jpn",
    "kor",
    "fra",
    "deu",
    "spa",
    "rus",
    "ita",
    "por",
    "ara",
    "hin",
    "tha",
    "vie",
    "ind",
    "msa",
];

pub fn sanitize_track_language_token(raw: &str) -> Option<String> {
    let normalized = raw.trim().to_ascii_lowercase().replace('_', "-");
    if normalized.is_empty() {
        return None;
    }
    if KNOWN_TRACK_LANGUAGE_TOKENS.contains(&normalized.as_str()) {
        return Some(normalized);
    }
    let is_iso_code =
        (2..=3).contains(&normalized.len()) && normalized.bytes().all(|b| b.is_ascii_lowercase());
    is_iso_code.then_some(normalized)
}

pub fn sanitize_track_language_tokens<I, S>(tokens: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut out = Vec::new();
    for raw in tokens {
        if out.len() >= MAX_TRACK_LANGUAGE_ORDER_LEN {
            break;
        }
        if let Some(token) = sanitize_track_language_token(raw.as_ref())
            && !out.contains(&token)
        {
            out.push(token);
        }
    }
    out
}

pub fn sanitize_subtitle_mode(raw: &str) -> String {
    subtitle_mode(raw).unwrap_or("Smart").to_owned()
}

fn subtitle_mode(raw: &str) -> Option<&'static str> {
    Some(match raw.trim().to_ascii_lowercase().as_str() {
        "smart" => "Smart",
        "always" => "Always",
        "default" => "Default",
        "onlyforced" | "only_forced" | "only-forced" => "OnlyForced",
        "hearingimpaired" | "hearing_impaired" | "hearing-impaired" => "HearingImpaired",
        "none" => "None",
        _ => return None,
    })
}

/// Reject invalid overrides before they can be interpreted as global defaults.
/// Null explicitly clears a Linlang override in an incoming edit.
pub fn validate_user_tracks(config: &Value) -> Result<(), &'static str> {
    for key in [
        "RememberAudioSelections",
        "RememberSubtitleSelections",
        "PlayDefaultAudioTrack",
        "LinlangPreferExternalSubtitles",
        "LinlangPreferAssSubtitles",
        "LinlangPreferTextSubtitles",
        "LinlangCustomSubtitleMode",
    ] {
        if let Some(value) = config.get(key)
            && !value.is_boolean()
            && !(key.starts_with("Linlang") && value.is_null())
        {
            return Err(key);
        }
    }
    if let Some(mode) = config.get("SubtitleMode")
        && mode.as_str().and_then(subtitle_mode).is_none()
    {
        return Err("SubtitleMode");
    }
    for key in ["LinlangAudioLanguageOrder", "LinlangSubtitleLanguageOrder"] {
        if let Some(value) = config.get(key).filter(|v| !v.is_null()) {
            let order = Vec::<String>::deserialize(value).map_err(|_| key)?;
            if sanitize_track_language_tokens(&order) != order {
                return Err(key);
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct PlaybackTrackPreferences {
    pub audio_language_order: Vec<String>,
    pub subtitle_language_order: Vec<String>,
    pub subtitle_mode: String,
    pub prefer_external_subtitles: bool,
    pub prefer_ass_subtitles: bool,
    pub prefer_text_subtitles: bool,
}

impl Default for PlaybackTrackPreferences {
    fn default() -> Self {
        Self {
            audio_language_order: vec!["original".to_string()],
            subtitle_language_order: vec![
                "zh-hans-bilingual".into(),
                "zh-hans".into(),
                "zh-hant-bilingual".into(),
                "zh-hant".into(),
                "zho".into(),
            ],
            subtitle_mode: "Smart".to_string(),
            prefer_external_subtitles: true,
            prefer_ass_subtitles: true,
            prefer_text_subtitles: true,
        }
    }
}

impl PlaybackTrackPreferences {
    pub fn sanitized(mut self) -> Self {
        self.audio_language_order = sanitize_track_language_tokens(self.audio_language_order);
        self.subtitle_language_order = sanitize_track_language_tokens(self.subtitle_language_order);
        self.subtitle_mode = sanitize_subtitle_mode(&self.subtitle_mode);
        self
    }

    /// A persisted value must already be in the lossless form produced by the editor.
    pub fn parse_persisted(raw: Option<&str>) -> emby_core::DomainResult<Self> {
        let Some(raw) = raw else {
            return Ok(Self::default());
        };
        let invalid = || {
            emby_core::DomainError::InvalidConfiguration(
                "Malformed persisted playback track preferences".into(),
            )
        };
        if !raw.trim_start().starts_with('{') {
            return Err(invalid());
        }
        let prefs: Self = serde_json::from_str(raw).map_err(|_| invalid())?;
        if prefs != prefs.clone().sanitized() {
            return Err(invalid());
        }
        Ok(prefs)
    }

    /// A complete request can repair a broken row. A patch must preserve
    /// omitted fields and cannot proceed without a valid stored value.
    pub fn updated(stored: Option<&str>, value: &serde_json::Value) -> crate::PlaybackResult<Self> {
        let fields = value.as_object().ok_or_else(|| {
            crate::PlaybackError::ValidationError(
                "PlaybackTrackPreferences must be a JSON object".into(),
            )
        })?;
        if let Ok(full) = serde_json::from_value::<Self>(value.clone()) {
            return Ok(full.sanitized());
        }
        let merge = |base: Self| {
            let mut merged = serde_json::to_value(base).map_err(|error| {
                crate::PlaybackError::InternalError(format!(
                    "Cannot encode track preferences: {error}"
                ))
            })?;
            for (key, field) in fields {
                merged[key] = field.clone();
            }
            serde_json::from_value::<Self>(merged)
                .map(Self::sanitized)
                .map_err(|_| {
                    crate::PlaybackError::ValidationError(
                        "Malformed PlaybackTrackPreferences".into(),
                    )
                })
        };
        // Reject malformed input independently of the state of the stored row.
        let initial = merge(Self::default())?;
        match stored {
            None => Ok(initial),
            Some(_) => merge(Self::parse_persisted(stored)?),
        }
    }
}

fn non_empty_subtitle_mode(user_config: &Value) -> Option<String> {
    user_config
        .get("SubtitleMode")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|mode| !mode.is_empty())
        .map(sanitize_subtitle_mode)
}

/// Returns whether a stored user configuration carries an explicit per-user
/// `SubtitleMode` override rather than inheriting the server global default.
pub fn has_explicit_custom_subtitle_mode(user_config: &Value) -> bool {
    match user_config
        .get("LinlangCustomSubtitleMode")
        .and_then(Value::as_bool)
    {
        Some(custom) => custom,
        None => non_empty_subtitle_mode(user_config).is_some_and(|mode| mode != "Smart"),
    }
}

/// Resolves the effective `SubtitleMode` consistently for both User API
/// responses and `PlaybackInfo` track selection.
pub fn resolve_effective_subtitle_mode(user_config: &Value, global_mode: &str) -> String {
    let fallback = sanitize_subtitle_mode(global_mode);
    match user_config
        .get("LinlangCustomSubtitleMode")
        .and_then(Value::as_bool)
    {
        Some(true) => non_empty_subtitle_mode(user_config).unwrap_or(fallback),
        Some(false) => fallback,
        None => match non_empty_subtitle_mode(user_config) {
            Some(mode) if mode != "Smart" => mode,
            _ => fallback,
        },
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn playback_track_preferences_defaults_and_sanitization() {
        let defaults = super::PlaybackTrackPreferences::default();
        assert_eq!(defaults.audio_language_order, vec!["original"]);
        assert_eq!(
            defaults.subtitle_language_order,
            vec![
                "zh-hans-bilingual",
                "zh-hans",
                "zh-hant-bilingual",
                "zh-hant",
                "zho"
            ]
        );
        assert_eq!(defaults.subtitle_mode, "Smart");
        assert!(defaults.prefer_external_subtitles);
        assert!(defaults.prefer_ass_subtitles);
        assert!(defaults.prefer_text_subtitles);

        let serialized = serde_json::to_value(&defaults).unwrap();
        assert_eq!(serialized["SubtitleMode"], "Smart");
        assert_eq!(
            serialized["AudioLanguageOrder"],
            serde_json::json!(["original"])
        );

        let dirty = super::PlaybackTrackPreferences {
            audio_language_order: vec![
                "  ZH-Mandarin ".into(),
                "zh-mandarin".into(),
                "bad-token!".into(),
                "EN".into(),
                "jpn".into(),
                "a".into(),
                "abcd".into(),
                "Original".into(),
            ],
            subtitle_language_order: (0_u8..25)
                .map(|i| {
                    let c1 = (b'a' + (i / 26)) as char;
                    let c2 = (b'a' + (i % 26)) as char;
                    format!("{c1}{c2}")
                })
                .collect(),
            subtitle_mode: "onlyforced".into(),
            prefer_external_subtitles: false,
            prefer_ass_subtitles: true,
            prefer_text_subtitles: false,
        }
        .sanitized();

        assert_eq!(
            dirty.audio_language_order,
            vec!["zh-mandarin", "en", "jpn", "original"]
        );
        assert_eq!(dirty.subtitle_language_order.len(), 16);
        assert_eq!(dirty.subtitle_language_order[0], "aa");
        assert_eq!(dirty.subtitle_language_order[15], "ap");
        assert_eq!(dirty.subtitle_mode, "OnlyForced");

        assert_eq!(
            super::PlaybackTrackPreferences::parse_persisted(None).unwrap(),
            defaults
        );
        let raw = serde_json::to_string(&dirty).unwrap();
        assert_eq!(
            super::PlaybackTrackPreferences::parse_persisted(Some(&raw)).unwrap(),
            dirty
        );

        let from_val = super::PlaybackTrackPreferences::updated(
            None,
            &serde_json::json!({
                "SubtitleMode": "hearingimpaired",
                "AudioLanguageOrder": ["ZH_CANTONESE", "invalid_123", "zh-cantonese", "yue"],
                "PreferAssSubtitles": false
            }),
        )
        .unwrap();
        assert_eq!(from_val.subtitle_mode, "HearingImpaired");
        assert_eq!(from_val.audio_language_order, vec!["zh-cantonese", "yue"]);
        assert!(!from_val.prefer_ass_subtitles);
        assert!(from_val.prefer_external_subtitles);
        assert!(
            super::PlaybackTrackPreferences::updated(
                None,
                &serde_json::json!({
                    "AudioLanguageOrder": false
                })
            )
            .is_err()
        );
    }

    #[test]
    fn track_preference_patch_requires_a_valid_base_but_replacement_can_repair_it() {
        use super::PlaybackTrackPreferences;
        use crate::PlaybackError;
        use serde_json::json;

        let patch = json!({"SubtitleMode": "only_forced"});
        let stored = PlaybackTrackPreferences {
            audio_language_order: vec!["jpn".into()],
            prefer_ass_subtitles: false,
            ..Default::default()
        };
        let raw = serde_json::to_string(&stored).unwrap();
        let updated = PlaybackTrackPreferences::updated(Some(&raw), &patch).unwrap();
        assert_eq!(updated.subtitle_mode, "OnlyForced");
        assert_eq!(updated.audio_language_order, stored.audio_language_order);
        assert!(!updated.prefer_ass_subtitles);

        let broken = Some("{}");
        assert!(matches!(
            PlaybackTrackPreferences::updated(broken, &patch),
            Err(PlaybackError::Domain(_))
        ));
        assert!(matches!(
            PlaybackTrackPreferences::updated(broken, &json!({"PreferAssSubtitles": "yes"})),
            Err(PlaybackError::ValidationError(_))
        ));
        let full = serde_json::to_value(&stored).unwrap();
        assert_eq!(
            PlaybackTrackPreferences::updated(broken, &full).unwrap(),
            stored
        );
    }
}
