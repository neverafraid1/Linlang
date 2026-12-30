use super::*;

#[test]
fn invalid_codec_updates_and_corrupt_stored_parameters_are_rejected() {
    let definition = codec_parameter_definition("V-E-libx264").unwrap();
    for invalid in [
        json!({"ConstantRateFactor": "23"}),
        json!({"ConstantRateFactor": 0}),
        json!({"ConstantRateFactor": 52}),
        json!({"ConstantRateFactor": 17.5}),
        json!({"ThreadCount": -1}),
        json!({"ThreadCount": 17}),
        json!({"Preset": true}),
        json!({"Preset": "unknown"}),
        json!({"UseAbrMode": "false"}),
        json!({"ProfileLimit": "HevcProfileMain"}),
        json!({"X264Options": []}),
    ] {
        assert!(matches!(
            definition.resolve_update(invalid.as_object().unwrap()),
            Err(emby_playback::PlaybackError::ValidationError(_))
        ));
    }
    let legacy = json!({"Preset":"slow", "ConstantRateFactor":"bad", "ThreadCount":16});
    assert!(definition.decode_saved(&legacy.to_string()).is_err());
}

#[test]
fn encoding_updates_only_keep_root_known_fields() {
    let defaults = tone_map_options_defaults();
    let allowed_keys: Vec<&str> = defaults
        .as_object()
        .expect("defaults object")
        .keys()
        .map(String::as_str)
        .collect();
    let partial = json!({"EnableSoftwareToneMapping": true});
    let partial_fields = partial.as_object().expect("partial object");
    assert_eq!(
        filtered_encoding_fields(allowed_keys.iter().copied(), partial_fields),
        json!({"EnableSoftwareToneMapping": true})
    );

    let editor_container = json!({
        "Object": {"EnableSoftwareToneMapping": true},
        "TypeName": "ToneMapOptions"
    });
    let editor_fields = editor_container.as_object().expect("editor container");
    assert_eq!(
        filtered_encoding_fields(allowed_keys.iter().copied(), editor_fields),
        json!({})
    );
}

#[test]
fn saved_encoding_options_preserve_new_nested_defaults() -> Result<(), String> {
    use emby_app::encoder::merge_saved_encoding_options;
    let defaults = tone_map_options_defaults();
    let mut effective = defaults.clone();
    let legacy_saved = json!({
        "EnableSoftwareToneMapping": true,
        "HardwareToneMapOptions": {},
        "SoftwareToneMapOptions": {"ToneMapSizeLimit": "720p"}
    });
    assert!(merge_saved_encoding_options(
        &mut effective,
        &defaults,
        &legacy_saved
    )?);
    let mut sparse = legacy_saved.clone();
    assert!(!merge_saved_encoding_options(
        &mut sparse,
        &defaults,
        &effective
    )?);

    assert_eq!(effective["EnableSoftwareToneMapping"], true);
    assert_eq!(
        effective["HardwareToneMapOptions"]["NvidiaToneMapOptions"]["NvidiaToneMapAlgorithm"],
        "Hable"
    );
    assert_eq!(
        effective["SoftwareToneMapOptions"]["ToneMapSizeLimit"],
        "720p"
    );
    assert_eq!(
        effective["SoftwareToneMapOptions"]["SoftwareToneMapAlgorithm"],
        "Hable"
    );

    let defaults = subtitle_options_defaults();
    let mut subtitles = defaults.clone();
    assert!(
        merge_saved_encoding_options(
            &mut subtitles,
            &defaults,
            &json!({"CensorCcWarning": false, "SubtitleOptionsAppearance": {}}),
        )
        .is_err()
    );
    assert!(
        merge_saved_encoding_options(&mut subtitles, &defaults, &json!({"unknown":true})).is_err()
    );
    assert!(
        merge_saved_encoding_options(
            &mut subtitles,
            &defaults,
            &json!({"SubtitleOptionsAppearance":{"unknown":true}})
        )
        .is_err()
    );
    assert!(subtitles["CensorCcWarning"]["CensorCcWarning"].is_object());
    assert!(subtitles["SubtitleOptionsAppearance"]["StyleOverrideOptions"].is_object());
    Ok(())
}

#[test]
fn tone_map_options_keep_embys_nested_configuration_shape() {
    let options =
        tone_map_options_with_visibility(tone_map_options_defaults(), &tone_map_visibility());
    assert!(options["OptionsVisibility"].is_object());
    assert!(options["HardwareToneMapOptions"]["OptionsVisibility"].is_object());
    assert!(
        options["HardwareToneMapOptions"]["NvidiaToneMapOptions"]["OptionsVisibility"].is_object()
    );
    assert!(options["HardwareToneMapOptions"]["QuickSyncToneMapOptions"]
        ["QuickSyncOpenClToneMapOptions"]["OptionsVisibility"]
        .is_object());
    assert!(options["HardwareToneMapOptions"]["VaapiToneMapOptions"]
        ["VaapiOpenClToneMapOptions"]["OptionsVisibility"]
        .is_object());
    assert!(options["SoftwareToneMapOptions"]["OptionsVisibility"].is_object());
    assert_eq!(
        options["HardwareToneMapOptions"]["VaapiToneMapOptions"]["SupportedVariants"],
        json!(["None", "ExtraT", "Native"])
    );
}

#[test]
fn subtitle_options_keep_embys_nested_configuration_shape() {
    let options = subtitle_options_with_capabilities(subtitle_options_defaults());
    assert!(options["CensorCcWarning"]["CensorCcWarning"].is_object());
    assert!(options["CensorOcrWarning"]["CensorOcrWarning"].is_object());
    assert_eq!(
        options["OptionsVisibility"]
            .as_object()
            .map(|fields| fields.len()),
        Some(5)
    );
    assert!(options["SubtitleOptionsAppearance"]["StyleOverrideOptions"].is_object());
    assert!(options["SubtitleOptionsClosedCaptions"].is_object());
    assert!(options["SubtitleOptionsContent"]["OptionsCensor"].is_object());
    assert_eq!(
        options["SubtitleOptionsOcr"]["OcrFeatures"]
            .as_array()
            .map(Vec::len),
        Some(9)
    );
    assert_eq!(options["SubtitleOptionsOcr"]["OcrModels"], json!([]));
}
