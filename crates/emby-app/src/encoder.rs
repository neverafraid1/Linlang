//! Per-codec cache for the HTTP editor and streaming handlers.
use crate::{AppError, AppResult};
use dashmap::DashMap;
use emby_playback::encoder::{AVC_PROFILES, MAX_CRF, MIN_CRF, X265_PRESETS};
use serde_json::{Value, json};
use std::sync::Arc;

use emby_core::concurrency::KeyedAsyncLocks;
use emby_db::PgPool;
use emby_playback::{
    PlaybackResult,
    encoder::{CodecParameterDefinition, SoftwareEncoderSettings, codec_parameter_definition},
};

pub struct EncoderService {
    pub ffmpeg_path: std::path::PathBuf,
    pub ffprobe_path: std::path::PathBuf,
    inventory: tokio::sync::OnceCell<Vec<Value>>,

    pool: PgPool,
    entries: DashMap<&'static str, (u64, SoftwareEncoderSettings)>,
    loads: KeyedAsyncLocks<&'static str>,
}

impl crate::runtime::ServiceFactory {
    pub fn encoder_service(&self) -> Arc<EncoderService> {
        Arc::new(EncoderService::new(
            self.db.clone(),
            self.config.ffmpeg_path.clone(),
            self.config.ffprobe_path.clone(),
        ))
    }
}
impl EncoderService {
    pub async fn video_codec_info(&self) -> AppResult<&[Value]> {
        let codecs = self
            .inventory
            .get_or_try_init(|| async {
                let listing = emby_media::process::video_encoders(&self.ffmpeg_path).await?;
                Ok::<_, AppError>(video_codec_info_from_encoder_listing(&listing))
            })
            .await?;
        Ok(codecs.as_slice())
    }
    pub async fn options(&self, key: &str, defaults: &Value) -> AppResult<Value> {
        let saved = emby_db::repo::settings::get(&self.pool, key).await?;
        let mut effective = defaults.clone();
        load_encoding_fields(&mut effective, defaults, saved.as_deref(), key)?;
        Ok(effective)
    }
    pub async fn save_options(
        &self,
        key: &'static str,
        defaults: &Value,
        fields: &Value,
    ) -> AppResult<()> {
        // Use the same per-key ownership as the codec editor for concurrent first saves.
        let lock = self.loads.lock_for(key);
        let _guard = lock.lock().await;
        emby_db::repo::settings::update_locked(&self.pool, key, |stored| {
            let mut sparse = json!({});
            load_encoding_fields(&mut sparse, defaults, stored, key)?;
            let changed = merge_saved_encoding_options(&mut sparse, defaults, fields)
                .map_err(AppError::ValidationError)?;
            if !changed {
                return Ok((None, ()));
            }
            let encoded = serde_json::to_string(&sparse)
                .map_err(|error| AppError::InternalError(error.to_string()))?;
            Ok((Some(encoded), ()))
        })
        .await
    }

    fn new(
        pool: PgPool,
        ffmpeg_path: std::path::PathBuf,
        ffprobe_path: std::path::PathBuf,
    ) -> Self {
        Self {
            pool,
            ffmpeg_path,
            ffprobe_path,
            inventory: Default::default(),
            entries: DashMap::new(),
            loads: KeyedAsyncLocks::default(),
        }
    }
    pub async fn read(
        &self,
        definition: &CodecParameterDefinition,
    ) -> PlaybackResult<SoftwareEncoderSettings> {
        definition.load(&self.pool).await
    }

    fn cached(&self, id: &str, epoch: u64) -> Option<SoftwareEncoderSettings> {
        let entry = self.entries.get(id)?;
        (entry.0 == epoch).then(|| entry.1.clone())
    }
    pub async fn load(
        &self,
        epoch: u64,
        video_codec: &str,
    ) -> PlaybackResult<Option<SoftwareEncoderSettings>> {
        let id = match video_codec {
            "h264" => "V-E-libx264",
            "hevc" => "V-E-libx265",
            _ => return Ok(None),
        };
        if let Some(value) = self.cached(id, epoch) {
            return Ok(Some(value));
        }
        let lock = self.loads.lock_for(id);
        let _guard = lock.lock().await;
        if let Some(value) = self.cached(id, epoch) {
            return Ok(Some(value));
        }
        let definition = codec_parameter_definition(id).ok_or_else(|| {
            emby_playback::PlaybackError::InternalError(format!(
                "Missing encoder definition for {id}"
            ))
        })?;
        let settings = definition.load(&self.pool).await?;
        self.entries.insert(id, (epoch, settings.clone()));
        Ok(Some(settings))
    }
    pub async fn save(
        &self,
        definition: &CodecParameterDefinition,
        fields: &serde_json::Map<String, serde_json::Value>,
    ) -> PlaybackResult<()> {
        // Serialize cache fills and first inserts for this codec only. Invalidate
        // before I/O so cancellation during commit cannot leave a stale hit.
        let lock = self.loads.lock_for(definition.codec_id);
        let _guard = lock.lock().await;
        self.entries.remove(definition.codec_id);
        definition.save(&self.pool, fields).await
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn seed_defaults(&self, id: &str, epoch: u64) -> Option<SoftwareEncoderSettings> {
        let definition = codec_parameter_definition(id)?;
        let settings = definition.defaults;
        self.entries
            .insert(definition.codec_id, (epoch, settings.clone()));
        Some(settings)
    }
}
pub fn apply_to(
    settings: SoftwareEncoderSettings,
    params: &mut emby_media::command::TranscodeParams,
) {
    params.video_preset = Some(settings.preset);
    params.video_constant_rate_factor = Some(settings.constant_rate_factor);
    params.video_use_abr_mode = settings.use_abr_mode;
    params.video_thread_count = settings.thread_count;
    params.video_profile_limit = settings.profile_limit;
    params.video_x264_options = settings.x264_options;
}

fn load_encoding_fields(
    target: &mut Value,
    defaults: &Value,
    raw: Option<&str>,
    key: &str,
) -> AppResult<()> {
    let Some(raw) = raw else {
        return Ok(());
    };
    let invalid = || AppError::InternalError(format!("Invalid encoding options in {key}"));
    let stored = serde_json::from_str(raw).map_err(|_| invalid())?;
    merge_saved_encoding_options(target, defaults, &stored).map_err(|_| invalid())?;
    Ok(())
}

/// Reads hydrate defaults; edits start from the sparse stored object. In
/// both cases only keys and types present in the current schema are allowed.
/// Report changes to effective values, including inherited nested defaults.
pub fn merge_saved_encoding_options(
    target: &mut Value,
    defaults: &Value,
    saved: &Value,
) -> Result<bool, String> {
    let target = target.as_object_mut().ok_or("Invalid encoding options")?;
    let mut changed = false;
    for (key, field) in saved
        .as_object()
        .ok_or("Expected an encoding options object")?
    {
        let expected = defaults
            .get(key)
            .ok_or_else(|| format!("Unknown encoding option {key}"))?;
        if expected.is_object() {
            let nested = target.entry(key.clone()).or_insert_with(|| json!({}));
            changed |= merge_saved_encoding_options(nested, expected, field)?;
        } else if std::mem::discriminant(expected) == std::mem::discriminant(field) {
            changed |= target.get(key).unwrap_or(expected) != field;
            target.insert(key.clone(), field.clone());
        } else {
            return Err(format!("Invalid type for encoding option {key}"));
        }
    }
    Ok(changed)
}
pub fn editor_object(settings: &SoftwareEncoderSettings) -> Value {
    let mut object = json!(settings);
    object["SupportedPresets"] = json!([]);
    object["SupportedProfiles"] = json!([]);
    object["FeatureRequiresPremiere"] = json!(false);
    object["IsNewItem"] = json!(false);
    object
}

fn video_codec_info_from_encoder_listing(available: &str) -> Vec<Value> {
    [
        ("libx264", x264_codec_info as fn() -> Value),
        ("libx265", x265_codec_info as fn() -> Value),
        ("mpeg4", mpeg4_codec_info as fn() -> Value),
        ("msmpeg4", msmpeg4_codec_info as fn() -> Value),
        ("libvpx", libvpx_codec_info as fn() -> Value),
    ]
    .into_iter()
    .filter_map(|(encoder, build)| {
        emby_media::process::encoder_is_available(available, encoder).then(build)
    })
    .collect()
}

fn software_codec_info(
    framework_codec: &str,
    media_type_name: &str,
    video_media_type: &str,
    name: &str,
    supports_parameters: bool,
) -> Value {
    json!({
        "CodecDeviceInfo": software_codec_device(),
        "CodecKind": "Video",
        "CommandGenerator": {},
        "CompatibleDecoderFrameworks": [],
        "DefaultPriority": 0,
        "Direction": "Encoder",
        "FrameworkCodec": framework_codec,
        "Id": format!("V-E-{framework_codec}"),
        "IsEnabledByDefault": false,
        "IsHardwareCodec": false,
        "MediaTypeName": media_type_name,
        "Name": name,
        "ProfileAndLevelInformation": [],
        "ProfilesWithLevel": [],
        "SecondaryFramework": "None",
        "SupportedColorFormatStrings": [],
        "SupportedColorFormats": [],
        "SupportedLevels": [],
        "SupportedProfiles": [],
        "SupportsParameters": supports_parameters,
        "VideoMediaType": video_media_type,
    })
}

const X264_COLOR_FORMATS: &[&str] = &[
    "yuv420p",
    "yuvj420p",
    "yuv422p",
    "yuvj422p",
    "yuv444p",
    "yuvj444p",
    "nv12",
    "nv16",
    "nv21",
    "yuv420p10",
    "yuv422p10",
    "yuv444p10",
    "nv20",
    "gray",
    "gray10",
];
const X265_COLOR_FORMATS: &[&str] = &[
    "yuv420p",
    "yuvj420p",
    "yuv422p",
    "yuvj422p",
    "yuv444p",
    "yuvj444p",
    "gbrp",
    "yuv420p10",
    "yuv422p10",
    "yuv444p10",
    "gbrp10",
    "yuv420p12",
    "yuv422p12",
    "yuv444p12",
    "gbrp12",
    "gray",
    "gray10",
    "gray12",
];

fn set_color_formats(codec: &mut Value, formats: &[&str]) {
    codec["SupportedColorFormats"] = json!(formats);
    codec["SupportedColorFormatStrings"] = Value::Array(
        formats
            .iter()
            .map(|&format| match format {
                "gray" => Value::String("GRAY8".into()),
                _ => Value::String(format.to_ascii_uppercase()),
            })
            .collect(),
    );
}

fn x264_codec_info() -> Value {
    let mut codec = software_codec_info("libx264", "H.264 (AVC)", "h264", "x264", true);
    let level = avc_level();
    let profiles = AVC_PROFILES;
    codec["MaxBitRate"] = json!("781 Mbit/s");
    codec["MinConstantRateFactor"] = json!(MIN_CRF);
    codec["MaxConstantRateFactor"] = json!(MAX_CRF);
    set_color_formats(&mut codec, X264_COLOR_FORMATS);
    codec["SupportedPresets"] = json!([
        "superfast",
        "veryfast",
        "faster",
        "fast",
        "medium",
        "slow",
        "slower",
        "veryslow"
    ]);
    codec["SupportedProfiles"] = json!(profiles);
    codec["SupportedLevels"] = json!([
        "AvcLevel1b",
        "AvcLevel1",
        "AvcLevel11",
        "AvcLevel12",
        "AvcLevel13",
        "AvcLevel2",
        "AvcLevel21",
        "AvcLevel22",
        "AvcLevel3",
        "AvcLevel31",
        "AvcLevel32",
        "AvcLevel4",
        "AvcLevel41",
        "AvcLevel42",
        "AvcLevel5",
        "AvcLevel51",
        "AvcLevel52",
        "AvcLevel6",
        "AvcLevel61",
        "AvcLevel62"
    ]);
    codec["ProfileAndLevelInformation"] = Value::Array(
        profiles
            .iter()
            .map(|profile| json!({"Level": level.clone(), "Profile": avc_profile(profile)}))
            .collect(),
    );
    codec["ProfilesWithLevel"] = json!(
        profiles
            .iter()
            .map(|profile| json!({"Level": "AvcLevel62", "Profile": profile}))
            .collect::<Vec<_>>()
    );
    codec
}

fn x265_codec_info() -> Value {
    let mut codec = software_codec_info("libx265", "H.265 (HEVC)", "hevc", "x265", true);
    let level = hevc_level();
    let profiles = ["HevcProfileMain", "HevcProfileMain10"];
    codec["MaxBitRate"] = json!("234 Mbit/s");
    codec["MinConstantRateFactor"] = json!(MIN_CRF);
    codec["MaxConstantRateFactor"] = json!(MAX_CRF);
    set_color_formats(&mut codec, X265_COLOR_FORMATS);
    codec["SupportedPresets"] = json!(X265_PRESETS);
    codec["SupportedProfiles"] = json!(profiles);
    codec["SupportedLevels"] = json!([
        "HevcLevel1",
        "HevcLevel2",
        "HevcLevel21",
        "HevcLevel3",
        "HevcLevel31",
        "HevcLevel4",
        "HevcLevel41",
        "HevcLevel5",
        "HevcLevel51",
        "HevcLevel52",
        "HevcLevel6",
        "HevcLevel61",
        "HevcLevel62"
    ]);
    codec["ProfileAndLevelInformation"] = Value::Array(
        profiles
            .iter()
            .map(|profile| json!({"Level": level.clone(), "Profile": hevc_profile(profile)}))
            .collect(),
    );
    codec["ProfilesWithLevel"] = json!(
        profiles
            .iter()
            .map(|profile| json!({"Level": "HevcLevel62", "Profile": profile}))
            .collect::<Vec<_>>()
    );
    codec
}

fn mpeg4_codec_info() -> Value {
    software_codec_info("mpeg4", "MPEG-4", "mpeg4", "MPEG-4 part 2", false)
}

fn msmpeg4_codec_info() -> Value {
    software_codec_info(
        "msmpeg4",
        "MPEG-4 part 2 Microsoft variant version 3",
        "msmpeg4v3",
        "MPEG-4 part 2 (MS Variant 3)",
        false,
    )
}

fn libvpx_codec_info() -> Value {
    let mut codec = software_codec_info("libvpx", "VP8", "vp8", "libvpx VP8", false);
    let level = json!({
        "Description": "Default Level",
        "Id": "Vp8Levels.Vp8levelDefault",
        "Ordinal": 0,
        "ResolutionRateStrings": [],
        "ResolutionRates": [],
        "ResolutionRatesDisplay": "",
        "ShortName": "Vp8levelDefault"
    });
    let profile = json!({
        "BitDepths": [8],
        "Description": "Profile 0",
        "Details": "For non-zero values the encoder increasingly optimizes for reduced complexity playback on low powered devices at the expense of encode quality. For example using 1 tells the encoder only to use only bi-linear sub pixel filtering and a simplified loop filter. In general most users will want to set a value of 0 or ignore this parameter unless they are encoding high resolution content and require playback on very low power devices.",
        "Id": "Vp8Profiles.Vp8Profile0",
        "ShortName": "Vp8Profile0"
    });
    codec["MinConstantRateFactor"] = json!(4);
    codec["MaxConstantRateFactor"] = json!(63);
    codec["SupportedProfiles"] = json!(["Vp8Profile0"]);
    codec["SupportedLevels"] = json!(["Vp8levelDefault"]);
    codec["ProfileAndLevelInformation"] = json!([{"Level": level, "Profile": profile}]);
    codec["ProfilesWithLevel"] = json!([{"Level": "Vp8levelDefault", "Profile": "Vp8Profile0"}]);
    codec
}

fn avc_level() -> Value {
    json!({
        "Description": "Level 6.2",
        "Id": "AvcLevels.AvcLevel62",
        "MaxBitRate": "781 Mbit/s",
        "MaxBitRateDisplay": "781 Mbit/s",
        "Ordinal": 62,
        "ResolutionRateStrings": ["8192x4320@120", "7680x4320@129", "3840x2160@300"],
        "ResolutionRates": ["8192x4320@120", "7680x4320@129", "3840x2160@300"],
        "ResolutionRatesDisplay": "8192x4320@120, 7680x4320@129, 3840x2160@300",
        "ShortName": "AvcLevel62"
    })
}

fn avc_profile(profile: &str) -> Value {
    match profile {
        "AvcProfileBaseline" => json!({
            "BitDepths": [8],
            "Description": "Baseline Profile",
            "Details": "Primarily for low-cost applications that require additional data loss robustness, this profile is used in some videoconferencing and mobile applications. This profile includes all features that are supported in the Constrained Baseline Profile, plus three additional features that can be used for loss robustness (or for other purposes such as low-delay multi-point video stream compositing). The importance of this profile has faded somewhat since the definition of the Constrained Baseline Profile in 2009. All Constrained Baseline Profile bitstreams are also considered to be Baseline Profile bitstreams, as these two profiles share the same profile identifier code value.",
            "Id": "AvcProfiles.AvcProfileBaseline",
            "ShortName": "AvcProfileBaseline"
        }),
        "AvcProfileMain" => json!({
            "BitDepths": [8],
            "Description": "Main Profile",
            "Details": "This profile is used for standard-definition digital TV broadcasts that use the MPEG-4 format as defined in the DVB standard. It is not, however, used for high-definition television broadcasts, as the importance of this profile faded when the High Profile was developed in 2004 for that application.",
            "Id": "AvcProfiles.AvcProfileMain",
            "ShortName": "AvcProfileMain"
        }),
        "AvcProfileHigh" => json!({
            "BitDepths": [8],
            "Description": "High Profile",
            "Details": "The primary profile for broadcast and disc storage applications, particularly for high-definition television applications (for example, this is the profile adopted by the Blu-ray Disc storage format and the DVB HDTV broadcast service).",
            "Id": "AvcProfiles.AvcProfileHigh",
            "ShortName": "AvcProfileHigh"
        }),
        "AvcProfileHigh10" => json!({
            "BitDepths": [10],
            "Description": "High 10 Profile",
            "Details": "Going beyond typical mainstream consumer product capabilities, this profile builds on top of the High Profile, adding support for up to 10 bits per sample of decoded picture precision.",
            "Id": "AvcProfiles.AvcProfileHigh10",
            "ShortName": "AvcProfileHigh10"
        }),
        "AvcProfileHigh422" => json!({
            "BitDepths": [10],
            "Description": "High 4:2:2 Profile",
            "Details": "Primarily targeting professional applications that use interlaced video, this profile builds on top of the High 10 Profile, adding support for the 4:2:2 chroma subsampling format while using up to 10 bits per sample of decoded picture precision.",
            "Id": "AvcProfiles.AvcProfileHigh422",
            "ShortName": "AvcProfileHigh422"
        }),
        "AvcProfileHigh444" => json!({
            "BitDepths": [10, 12, 14],
            "Description": "High 4:4:4 Predictive Profile",
            "Details": "This profile builds on top of the High 4:2:2 Profile, supporting up to 4:4:4 chroma sampling, up to 14 bits per sample, and additionally supporting efficient lossless region coding and the coding of each picture as three separate color planes.",
            "Id": "AvcProfiles.AvcProfileHigh444",
            "ShortName": "AvcProfileHigh444"
        }),
        _ => unreachable!("unsupported AVC profile"),
    }
}

fn hevc_level() -> Value {
    json!({
        "Description": "Level 6.2",
        "Id": "HevcLevels.HevcLevel62",
        "MaxBitRate": "234 Mbit/s",
        "MaxBitRateDisplay": "234 Mbit/s",
        "Ordinal": 62,
        "ResolutionRateStrings": ["8192x8192@60", "8192x4320@120", "7680x4320@128", "3840x2160@300"],
        "ResolutionRates": ["8192x8192@60", "8192x4320@120", "7680x4320@128", "3840x2160@300"],
        "ResolutionRatesDisplay": "8192x8192@60, 8192x4320@120, 7680x4320@128, 3840x2160@300",
        "ShortName": "HevcLevel62"
    })
}

fn hevc_profile(profile: &str) -> Value {
    match profile {
        "HevcProfileMain" => json!({
            "BitDepths": [8],
            "Description": "Main Profile",
            "Details": "The Main profile allows for a bit depth of 8-bits per sample with 4:2:0 chroma sampling, which is the most common type of video used with consumer devices.",
            "Id": "HevcProfiles.HevcProfileMain",
            "ShortName": "HevcProfileMain"
        }),
        "HevcProfileMain10" => json!({
            "BitDepths": [8, 10],
            "Description": "Main 10 Profile",
            "Details": "The Main 10 profile allows for a bit depth of 8-bits to 10-bits per sample with 4:2:0 chroma sampling. allows for improved video quality since it can support video with a higher bit depth than what is supported by the Main profile.[140] Additionally, in the Main 10 profile 8-bit video can be coded with a higher bit depth of 10-bits, which allows improved coding efficiency compared to the Main profile.",
            "Id": "HevcProfiles.HevcProfileMain10",
            "ShortName": "HevcProfileMain10"
        }),
        _ => unreachable!("unsupported HEVC profile"),
    }
}

fn software_codec_device() -> Value {
    json!({
        "Capabilities": {
            "SupportsHwUpload": false,
            "SupportsHwDownload": false,
            "SupportsStandaloneDeviceInit": false,
            "Supports10BitProcessing": false,
            "SupportsNativeToneMapping": false
        },
        "Adapter": 0,
        "Name": "Software Codec",
        "Desription": "Software Codec",
        "DeviceId": 0,
        "HardwareContextFramework": "None",
        "VendorId": 0
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn encoder_editor_and_command_use_the_same_effective_parameters() {
        use emby_media::command::{TranscodeParams, build_stream_args};

        let complete = json!({
            "Preset": "slow", "ConstantRateFactor": 20, "UseAbrMode": false,
            "ThreadCount": 4, "ProfileLimit": "AvcProfileHigh", "X264Options": "aq-mode=3"
        });
        for (id, codec, supplied, preset, crf) in [
            ("V-E-libx264", "h264", json!({}), "veryfast", 23),
            ("V-E-libx265", "hevc", json!({}), "veryfast", 28),
            ("V-E-libx264", "h264", json!({"Preset": "fast"}), "fast", 23),
            (
                "V-E-libx265",
                "hevc",
                json!({"ConstantRateFactor": 18}),
                "veryfast",
                18,
            ),
            ("V-E-libx264", "h264", complete.clone(), "slow", 20),
        ] {
            let definition = codec_parameter_definition(id).unwrap();
            let update = definition
                .resolve_update(supplied.as_object().unwrap())
                .unwrap();
            let stored = serde_json::to_value(&update).unwrap();
            let settings = definition.decode_saved(&stored.to_string()).unwrap();
            let editor = editor_object(&settings);
            assert_eq!(editor["Preset"], preset);
            assert_eq!(editor["ConstantRateFactor"], crf);
            let mut params = TranscodeParams {
                video_codec: Some(codec.into()),
                ..Default::default()
            };
            crate::encoder::apply_to(settings, &mut params);
            let args = build_stream_args(&params);
            assert!(args.windows(2).any(|pair| pair == ["-preset", preset]));
            let crf = crf.to_string();
            assert!(args.windows(2).any(|pair| pair == ["-crf", crf.as_str()]));
            if codec == "h264" {
                let options = editor["X264Options"].as_str().unwrap();
                assert!(
                    args.windows(2)
                        .any(|pair| pair == ["-x264-params", options])
                );
            }
            if supplied == complete {
                assert_eq!(stored, complete);
                assert!(args.windows(2).any(|pair| pair == ["-threads", "4"]));
                assert!(args.windows(2).any(|pair| pair == ["-profile:v", "high"]));
            }
        }
    }

    #[test]
    fn video_codec_information_uses_embys_software_catalog() {
        let encoders = r#"
 V....D libx264              libx264 H.264
 V....D libx265              libx265 H.265
 V.S... mpeg4                MPEG-4 part 2
 V..... msmpeg4              MPEG-4 part 2 Microsoft variant version 3
 V....D libvpx               libvpx VP8
 V....D libvpx-vp9           libvpx VP9
 V....D libaom-av1           libaom AV1
"#;
        let codecs = video_codec_info_from_encoder_listing(encoders);
        assert_eq!(
            codecs
                .iter()
                .map(|codec| codec["Id"].as_str().expect("codec id"))
                .collect::<Vec<_>>(),
            vec![
                "V-E-libx264",
                "V-E-libx265",
                "V-E-mpeg4",
                "V-E-msmpeg4",
                "V-E-libvpx",
            ]
        );
        assert_eq!(codecs[0]["MaxBitRate"], "781 Mbit/s");
        assert_eq!(
            codecs[0]["ProfileAndLevelInformation"]
                .as_array()
                .map(Vec::len),
            Some(6)
        );
        assert_eq!(codecs[1]["MaxBitRate"], "234 Mbit/s");
        for (codec, count, gray_index) in [(&codecs[0], 15, 13usize), (&codecs[1], 18, 15)] {
            let formats = &codec["SupportedColorFormats"];
            let labels = &codec["SupportedColorFormatStrings"];
            assert_eq!(formats.as_array().map(Vec::len), Some(count));
            assert_eq!(labels.as_array().map(Vec::len), Some(count));
            assert_eq!(formats[gray_index], "gray");
            assert_eq!(labels[gray_index], "GRAY8");
            assert_eq!(labels[gray_index + 1], "GRAY10");
        }
        assert_eq!(codecs[0]["SupportedPresets"][0], "superfast");
        assert_eq!(codecs[1]["SupportedPresets"][0], "ultrafast");
        assert_eq!(
            codecs[1]["SupportedProfiles"],
            json!(["HevcProfileMain", "HevcProfileMain10"])
        );
        assert_eq!(codecs[2]["SupportsParameters"], false);
        assert_eq!(codecs[3]["VideoMediaType"], "msmpeg4v3");
        assert_eq!(codecs[4]["MinConstantRateFactor"], 4);
    }

    use super::*;
    #[tokio::test]
    async fn unavailable_settings_fail_only_requests_that_need_the_encoder() {
        let pool = PgPool::connect_lazy("postgres://localhost/unused").unwrap();
        pool.close().await;
        let cache = EncoderService::new(pool, Default::default(), Default::default());
        assert!(cache.load(0, "copy").await.unwrap().is_none());
        assert!(cache.load(0, "h264").await.is_err());
        assert!(cache.entries.is_empty());
        assert!(cache.seed_defaults("V-E-libx264", 0).is_some());
        assert!(cache.load(0, "h264").await.unwrap().is_some());
        assert!(cache.load(1, "h264").await.is_err());
    }
}
