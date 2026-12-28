use super::*;
#[test]
fn metadata_writer_errors_keep_reference_emby_text_and_statuses() {
    assert!(matches!(parse_metadata_read_resource_id("0"), Ok(None)));
    match parse_metadata_read_resource_id("malformed") {
        Err(ApiError::PlainText { status, message }) => {
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(message, "Unrecognized Guid format.");
        }
        other => panic!("expected plain-text GUID error, got {other:?}"),
    }
    match parse_metadata_apply_resource_id("0") {
        Err(ApiError::PlainText { status, message }) => {
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(
                message,
                "Object reference not set to an instance of an object."
            );
        }
        other => panic!("expected plain-text missing-item error, got {other:?}"),
    }
    match parse_metadata_download_resource_id("0") {
        Err(ApiError::PlainText { status, message }) => {
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert_eq!(message, "找不到所请求的项目。可能已从服务器中删除了。");
        }
        other => panic!("expected plain-text requested-item error, got {other:?}"),
    }
}

#[test]
fn series_external_ids_only_expose_episode_groups_with_a_tmdb_id() {
    let without_tmdb = std::collections::HashMap::new();
    let no_group = external_id_infos_for_item("Series", &without_tmdb);
    assert!(no_group.iter().all(|info| info["Key"] != "TmdbEg"));

    let with_tmdb = std::collections::HashMap::from([("Tmdb".into(), "301175".into())]);
    let group = external_id_infos_for_item("Series", &with_tmdb)
        .into_iter()
        .find(|info| info["Key"] == "TmdbEg")
        .expect("series with a TMDB ID should expose the episode group provider");
    assert_eq!(
        group["UrlFormatString"],
        "https://www.themoviedb.org/tv/301175/episode_group/{0}"
    );
}

#[test]
fn parental_rating_options_match_emby_order_and_values() {
    assert_eq!(
        parental_rating_options(),
        json!([
            { "Name": "TV-Y", "Value": 1 },
            { "Name": "APPROVED", "Value": 1 },
            { "Name": "G", "Value": 1 },
            { "Name": "E", "Value": 1 },
            { "Name": "EC", "Value": 1 },
            { "Name": "TV-G", "Value": 1 },
            { "Name": "TV-Y7", "Value": 3 },
            { "Name": "TV-Y7-FV", "Value": 4 },
            { "Name": "PG", "Value": 5 },
            { "Name": "TV-PG", "Value": 5 },
            { "Name": "PG-13", "Value": 7 },
            { "Name": "T", "Value": 7 },
            { "Name": "TV-14", "Value": 8 },
            { "Name": "R", "Value": 9 },
            { "Name": "M", "Value": 9 },
            { "Name": "TV-MA", "Value": 9 },
            { "Name": "NC-17", "Value": 10 },
            { "Name": "AO", "Value": 15 },
            { "Name": "RP", "Value": 15 },
            { "Name": "UR", "Value": 15 },
            { "Name": "X", "Value": 15 },
            { "Name": "XXX", "Value": 15 },
        ])
    );
}

#[test]
fn external_id_infos_include_bangumi_for_supported_media_types() {
    let empty = std::collections::HashMap::new();
    for (item_type, expected_url) in [
        ("Movie", "https://bgm.tv/subject/{0}"),
        ("Series", "https://bgm.tv/subject/{0}"),
        ("Season", "https://bgm.tv/subject/{0}"),
        ("Episode", "https://bgm.tv/ep/{0}"),
    ] {
        let infos = external_id_infos_for_item(item_type, &empty);
        let bangumi = infos
            .iter()
            .find(|info| info["Key"] == "Bangumi")
            .unwrap_or_else(|| panic!("{item_type} should expose Bangumi external ID info"));
        assert_eq!(bangumi["Name"], "Bangumi");
        assert_eq!(bangumi["Website"], "https://bgm.tv");
        assert_eq!(bangumi["UrlFormatString"], expected_url);
        assert_eq!(bangumi["IsSupportedAsIdentifier"], true);
    }

    for item_type in ["Person", "BoxSet"] {
        let infos = external_id_infos_for_item(item_type, &empty);
        assert!(
            infos.iter().all(|info| info["Key"] != "Bangumi"),
            "{item_type} should not expose Bangumi external ID info"
        );
    }
}
