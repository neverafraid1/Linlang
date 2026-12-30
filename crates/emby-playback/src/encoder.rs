//! Validated software encoder parameters shared by administration and playback.
use crate::{PlaybackError, PlaybackResult};
use emby_db::PgPool;
use serde::{Deserialize, Serialize};
use serde_json::Value;
pub struct CodecParameterDefinition {
    pub codec_id: &'static str,
    pub setting_key: &'static str,
    pub type_name: &'static str,
    pub display_name: &'static str,
    pub defaults: SoftwareEncoderSettings,
    pub supported_presets: &'static [&'static str],
    pub supported_profiles: &'static [&'static str],
}

pub const MIN_CRF: u8 = 1;
pub const MAX_CRF: u8 = 51;
pub const MAX_ENCODER_THREADS: u16 = 16;
pub const AVC_PROFILES: &[&str] = &[
    "AvcProfileBaseline",
    "AvcProfileMain",
    "AvcProfileHigh",
    "AvcProfileHigh10",
    "AvcProfileHigh422",
    "AvcProfileHigh444",
];
pub const X265_PRESETS: &[&str] = &[
    "ultrafast",
    "superfast",
    "veryfast",
    "faster",
    "fast",
    "medium",
    "slow",
    "slower",
    "veryslow",
    "placebo",
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct SoftwareEncoderSettings {
    pub preset: String,
    pub constant_rate_factor: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub use_abr_mode: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_count: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_limit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub x264_options: Option<String>,
}

impl CodecParameterDefinition {
    pub fn resolve_update(
        &self,
        fields: &serde_json::Map<String, Value>,
    ) -> PlaybackResult<SoftwareEncoderSettings> {
        self.patch(self.defaults.clone(), fields)
    }

    fn patch(
        &self,
        mut settings: SoftwareEncoderSettings,
        fields: &serde_json::Map<String, Value>,
    ) -> PlaybackResult<SoftwareEncoderSettings> {
        for (field, value) in fields {
            self.apply_parameter(&mut settings, field, value)?;
        }
        Ok(settings)
    }

    pub fn decode_saved(&self, raw: &str) -> PlaybackResult<SoftwareEncoderSettings> {
        let invalid = || {
            PlaybackError::InternalError(format!(
                "Invalid persisted encoder parameters for {}",
                self.codec_id
            ))
        };
        // A typed decode rejects duplicate and unknown keys. Compare the canonical
        // wire form to reject nulls, unsupported fields and lossy normalization.
        let stored: SoftwareEncoderSettings = serde_json::from_str(raw).map_err(|_| invalid())?;
        let value: Value = serde_json::from_str(raw).map_err(|_| invalid())?;
        let resolved = self
            .resolve_update(value.as_object().ok_or_else(invalid)?)
            .map_err(|_| invalid())?;
        if serde_json::to_value(&resolved).map_err(|_| invalid())? != value {
            return Err(invalid());
        }
        Ok(stored)
    }

    pub async fn load(&self, pool: &PgPool) -> PlaybackResult<SoftwareEncoderSettings> {
        match emby_db::repo::settings::get(pool, self.setting_key).await? {
            Some(raw) => self.decode_saved(&raw),
            None => Ok(self.defaults.clone()),
        }
    }

    pub async fn save(
        &self,
        pool: &PgPool,
        fields: &serde_json::Map<String, Value>,
    ) -> PlaybackResult<()> {
        emby_db::repo::settings::update_locked(pool, self.setting_key, |current| {
            let base = match current {
                Some(raw) => self.decode_saved(raw)?,
                None => self.defaults.clone(),
            };
            let updated = self.patch(base.clone(), fields)?;
            if updated == base {
                return Ok((None, ()));
            }
            let encoded = serde_json::to_string(&updated)
                .map_err(|e| PlaybackError::InternalError(e.to_string()))?;
            Ok((Some(encoded), ()))
        })
        .await
    }

    fn apply_parameter(
        &self,
        settings: &mut SoftwareEncoderSettings,
        field: &str,
        value: &Value,
    ) -> PlaybackResult<()> {
        let invalid =
            || PlaybackError::ValidationError(format!("Invalid codec parameter: {field}"));
        let x264 = self.defaults.x264_options.is_some();
        match field {
            // Nullable editor controls revert to the codec default when cleared.
            "ConstantRateFactor" if value.is_null() => {
                settings.constant_rate_factor = self.defaults.constant_rate_factor;
            }
            "ThreadCount" if value.is_null() => settings.thread_count = self.defaults.thread_count,
            "ProfileLimit" if value.is_null() => settings
                .profile_limit
                .clone_from(&self.defaults.profile_limit),
            "X264Options" if value.is_null() => settings
                .x264_options
                .clone_from(&self.defaults.x264_options),
            "Preset" => {
                let preset = value
                    .as_str()
                    .filter(|name| self.supported_presets.contains(name))
                    .ok_or_else(invalid)?;
                settings.preset = preset.to_owned();
            }
            "ConstantRateFactor" => {
                let crf = value
                    .as_u64()
                    .and_then(|n| u8::try_from(n).ok())
                    .filter(|n| (MIN_CRF..=MAX_CRF).contains(n))
                    .ok_or_else(invalid)?;
                settings.constant_rate_factor = crf;
            }
            "ThreadCount" => {
                let threads = value
                    .as_u64()
                    .and_then(|n| u16::try_from(n).ok())
                    .filter(|n| *n <= MAX_ENCODER_THREADS)
                    .ok_or_else(invalid)?;
                settings.thread_count = Some(threads);
            }
            "ProfileLimit" => {
                let profile = value
                    .as_str()
                    .filter(|name| name.is_empty() || self.supported_profiles.contains(name))
                    .ok_or_else(invalid)?;
                settings.profile_limit = (!profile.is_empty()).then(|| profile.to_owned());
            }
            "UseAbrMode" if x264 => {
                settings.use_abr_mode = Some(value.as_bool().ok_or_else(invalid)?);
            }
            "X264Options" if x264 => {
                let options = value
                    .as_str()
                    .filter(|s| !s.contains('\0'))
                    .ok_or_else(invalid)?;
                settings.x264_options = Some(options.to_owned());
            }
            // Clients post editor metadata alongside the editable fields.
            _ => {}
        }
        Ok(())
    }
}

pub fn codec_parameter_definition(codec_id: &str) -> Option<CodecParameterDefinition> {
    match codec_id {
        "V-E-libx264" => Some(CodecParameterDefinition {
            codec_id: "V-E-libx264",
            setting_key: "encoding_codec_parameters_libx264",
            type_name: "EncoderParametersH264LibX",
            display_name: "x264",
            defaults: SoftwareEncoderSettings {
                preset: "veryfast".into(),
                constant_rate_factor: 23,
                use_abr_mode: Some(false),
                x264_options: Some("subme=0:me_range=4:rc_lookahead=10:partitions=none".into()),
                profile_limit: None,
                thread_count: None,
            },
            supported_presets: &[
                "ultrafast",
                "superfast",
                "veryfast",
                "faster",
                "fast",
                "medium",
                "slow",
                "slower",
                "veryslow",
            ],
            supported_profiles: AVC_PROFILES,
        }),
        "V-E-libx265" => Some(CodecParameterDefinition {
            codec_id: "V-E-libx265",
            setting_key: "encoding_codec_parameters_libx265",
            type_name: "EncoderParametersH265LibX",
            display_name: "x265",
            defaults: SoftwareEncoderSettings {
                preset: "veryfast".into(),
                constant_rate_factor: 28,
                use_abr_mode: None,
                x264_options: None,
                profile_limit: None,
                thread_count: None,
            },
            supported_presets: X265_PRESETS,
            supported_profiles: &["HevcProfileMain", "HevcProfileMain10", "HevcProfileMainSP"],
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn stored_parameters_must_round_trip_without_resetting_any_field() {
        for id in ["V-E-libx264", "V-E-libx265"] {
            let def = codec_parameter_definition(id).unwrap();
            let canonical = serde_json::to_value(&def.defaults).unwrap();
            assert!(def.decode_saved(&canonical.to_string()).is_ok());
            for key in canonical.as_object().unwrap().keys() {
                let mut damaged = canonical.clone();
                damaged.as_object_mut().unwrap().remove(key);
                assert!(
                    def.decode_saved(&damaged.to_string()).is_err(),
                    "{id} {key}"
                );
            }
            for (key, value) in [
                ("Preset", json!("bad")),
                ("ConstantRateFactor", json!(0)),
                ("ThreadCount", json!(17)),
                ("ProfileLimit", json!("")),
                ("ProfileLimit", Value::Null),
                ("Future", json!(true)),
                ("X264Options", json!(null)),
            ] {
                let mut damaged = canonical.clone();
                damaged[key] = value;
                assert!(
                    def.decode_saved(&damaged.to_string()).is_err(),
                    "{id} {key}"
                );
            }
            let duplicate = canonical
                .to_string()
                .replacen('{', r#"{"Preset":"veryfast","#, 1);
            assert!(def.decode_saved(&duplicate).is_err());
        }
    }
}
