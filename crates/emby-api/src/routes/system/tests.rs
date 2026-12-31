use super::{
    WakeOnLanCache, available_type_options_for_content_type, default_library_options,
    effective_library_options, endpoint_info, normalize_mac_address,
    resolve_client_ip_with_networks, scan_log_lines_from_reader,
};
use crate::access::resolve_client_ip;
use std::sync::Arc;

use axum::http::{HeaderMap, HeaderValue};
use serde_json::json;

use std::net::{IpAddr, Ipv4Addr};

#[test]
fn effective_library_options_hydrates_legacy_partial_options() {
    let options = effective_library_options(&json!({ "EnableRealtimeMonitor": false }), "movies");

    assert_eq!(options["EnableRealtimeMonitor"], false);
    assert_eq!(options["TypeOptions"][0]["Type"], "Movie");
    assert_eq!(
        options["TypeOptions"][0]["ImageFetchers"],
        json!(["TheMovieDb"])
    );
}

#[test]
fn default_library_options_match_emby_empty_image_rule() {
    let options = default_library_options("tvshows");

    assert_eq!(options["PreferredMetadataLanguage"], json!("zh-CN"));
    assert_eq!(options["TypeOptions"][0]["ImageOptions"], json!([]));
    assert_eq!(
        options["TypeOptions"][2]["ImageFetchers"],
        json!(["TheMovieDb", "Image Capture"])
    );
}

#[test]
fn endpoint_info_uses_exact_emby_shape_and_connection_scope() {
    let loopback = endpoint_info(Some(IpAddr::V4(Ipv4Addr::LOCALHOST)), &[]);
    assert_eq!(loopback, json!({ "IsLocal": true, "IsInNetwork": true }));

    let remote = endpoint_info(Some("8.8.8.8".parse().unwrap()), &[]);
    assert_eq!(remote, json!({ "IsLocal": false, "IsInNetwork": false }));

    let configured = endpoint_info(
        Some("203.0.113.12".parse().unwrap()),
        &["203.0.113.0/24".into()],
    );
    assert_eq!(configured, json!({ "IsLocal": false, "IsInNetwork": true }));
}

#[test]
fn endpoint_info_preserves_address_family() -> Result<(), std::net::AddrParseError> {
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-forwarded-for",
        HeaderValue::from_static("::ffff:127.0.0.1"),
    );
    let peer = Some("::ffff:203.0.113.9".parse()?);
    let mapped_subnet = ["::ffff:203.0.113.0/120".into()];
    assert_eq!(resolve_client_ip(&headers, peer, true), peer);
    let forwarded = resolve_client_ip_with_networks(&headers, peer, true, &mapped_subnet);
    let mapped = resolve_client_ip(&headers, peer, false);
    let ipv4 = Some("203.0.113.9".parse()?);
    let mapped_host = ["::ffff:203.0.113.9".into()];
    let outside = json!({ "IsLocal": false, "IsInNetwork": false });
    let inside = json!({ "IsLocal": false, "IsInNetwork": true });

    assert_eq!(forwarded, Some("::ffff:127.0.0.1".parse()?));
    assert_eq!(endpoint_info(forwarded, &[]), outside);
    assert_eq!(endpoint_info(ipv4, &mapped_subnet), outside);
    assert_eq!(endpoint_info(mapped, &mapped_subnet), inside);
    assert_eq!(endpoint_info(mapped, &["::/0".into()]), inside);
    assert_eq!(endpoint_info(mapped, &["203.0.113.0/24".into()]), outside);
    assert_eq!(endpoint_info(mapped, &mapped_host), inside);
    assert_eq!(endpoint_info(ipv4, &mapped_host), outside);
    Ok(())
}

#[test]
fn server_feature_denial_matches_emby_plain_text_wording() {
    assert_eq!(
        crate::access::server_feature_denied_message("compat-user", "ManageServer"),
        "User compat-user does not have access to ManageServer feature."
    );
}

#[test]
fn wake_on_lan_mac_addresses_match_emby_normalization() {
    assert_eq!(
        normalize_mac_address("a8:5e:45:10:2b:3c"),
        Some("A85E45102B3C".into())
    );
    assert_eq!(
        normalize_mac_address(" A8-5E-45-10-2B-3C\\n"),
        Some("A85E45102B3C".into())
    );
    assert_eq!(normalize_mac_address("00:00:00:00:00:00"), None);
    assert_eq!(normalize_mac_address("not-a-mac"), None);
}

#[test]
fn available_library_options_expose_bangumi_disabled_by_default() {
    let has_disabled_bangumi = |fetchers: &serde_json::Value| {
        fetchers.as_array().is_some_and(|list| {
            list.iter()
                .any(|p| p["Name"] == "Bangumi" && p["DefaultEnabled"] == false)
        })
    };

    let tv_types = available_type_options_for_content_type("tvshows");
    assert_eq!(tv_types.len(), 3);
    for (idx, expect_image) in [(0, true), (1, true), (2, false)] {
        assert!(has_disabled_bangumi(&tv_types[idx]["MetadataFetchers"]));
        assert_eq!(
            has_disabled_bangumi(&tv_types[idx]["ImageFetchers"]),
            expect_image
        );
    }

    let movie_types = available_type_options_for_content_type("movies");
    assert_eq!(movie_types.len(), 1);
    assert!(has_disabled_bangumi(&movie_types[0]["MetadataFetchers"]));
    assert!(has_disabled_bangumi(&movie_types[0]["ImageFetchers"]));

    for content_type in ["movies", "tvshows"] {
        assert!(
            !default_library_options(content_type)
                .to_string()
                .contains("Bangumi")
        );
    }
}

#[test]
fn scan_log_lines_reuses_byte_buffer_and_converts_only_requested_window()
-> Result<(), Box<dyn std::error::Error>> {
    let payload = b"line-0\nline-1\r\nline-2\xff\nline-3";
    let scan = |start, limit, tail| scan_log_lines_from_reader(&payload[..], start, limit, tail);
    assert_eq!(scan(0, 0, false)?, (vec![], 4));
    assert_eq!(scan(0, 0, true)?, (vec![], 4));
    assert_eq!(
        scan(1, 2, false)?,
        (vec!["line-1".into(), "line-2�".into()], 4)
    );
    assert_eq!(scan(3, 10, false)?, (vec!["line-3".into()], 4));
    assert_eq!(
        scan(0, 2, true)?,
        (vec!["line-2�".into(), "line-3".into()], 4)
    );

    let long = format!("{}\r\n{}汉\n\nend\r", "a".repeat(65535), "b".repeat(65535));
    let (lines, total) = scan_log_lines_from_reader(long.as_bytes(), 0, usize::MAX, false)?;
    assert_eq!(total, 4);
    assert_eq!(
        lines,
        [
            "a".repeat(65535),
            "b".repeat(65535),
            String::new(),
            "end\r".into()
        ]
    );
    let escaped = format!("{}\n", "\0".repeat(65536)).repeat(32);
    for tail in [false, true] {
        let (lines, total) = scan_log_lines_from_reader(escaped.as_bytes(), 0, usize::MAX, tail)?;
        assert_eq!(total, 32);
        assert!(!lines.is_empty());
        assert!(serde_json::to_vec(&lines)?.len() < 4 * 1024 * 1024);
    }
    let many = "\n".repeat(10_001);
    let (lines, total) = scan_log_lines_from_reader(many.as_bytes(), 0, usize::MAX, false)?;
    assert_eq!((lines.len(), total), (10_000, 10_001));
    Ok(())
}

#[tokio::test]
async fn wake_refresh_is_single_flight_and_does_not_hold_the_snapshot() {
    let cache = Arc::new(WakeOnLanCache::default());
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let first = cache.get(async move {
        assert!(entered.send(()).is_ok());
        assert!(released.await.is_ok());
        Ok(vec!["AA-BB-CC-DD-EE-FF".to_string()])
    });
    tokio::pin!(first);
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(started.await.is_ok());
    assert!(cache.snapshot.try_read().is_ok());
    let second = cache.get(async { panic!("duplicate discovery") });
    tokio::pin!(second);
    assert!(futures_util::poll!(&mut second).is_pending());
    assert!(release.send(()).is_ok());
    assert_eq!(first.await, second.await);
}

#[test]
fn linux_os_display_name_includes_kernel_distro_and_point_release() {
    use super::format_linux_os_display_name;
    let trixie = r#"
PRETTY_NAME="Debian GNU/Linux 13 (trixie)"
NAME="Debian GNU/Linux"
VERSION_ID="13"
DEBIAN_VERSION_FULL=13.8
ID=debian
"#;
    assert_eq!(
        format_linux_os_display_name(Some(trixie), None, Some("6.18.15\n")),
        "Linux 6.18.15 · Debian GNU/Linux 13.8 (trixie)"
    );

    let ubuntu = r#"
PRETTY_NAME="Ubuntu 24.04.2 LTS"
NAME="Ubuntu"
VERSION_ID="24.04"
"#;
    assert_eq!(
        format_linux_os_display_name(Some(ubuntu), None, Some("6.8.0-51-generic")),
        "Linux 6.8.0-51-generic · Ubuntu 24.04.2 LTS"
    );

    assert_eq!(
        format_linux_os_display_name(None, None, Some("6.12.1")),
        "Linux 6.12.1"
    );
    assert_eq!(format_linux_os_display_name(None, None, None), "Linux");
}

#[tokio::test]
async fn live_operating_system_display_name_is_never_unix() {
    assert!(
        !super::operating_system_display_name()
            .await
            .eq_ignore_ascii_case("Unix")
    );
}

#[tokio::test]
async fn public_router_uses_live_name_and_preserves_head_without_a_global_runtime() {
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode, header},
    };
    use tower::ServiceExt;
    let state = super::PublicSystemState {
        server_id: "server-a".into(),
        runtime_config: Default::default(),
    };
    let router = super::public_router().with_state(state.clone());
    for name in ["Before", "After"] {
        state.runtime_config.write().await.server_name = Some(name.into());
        let response = router
            .clone()
            .oneshot(
                Request::get("/System/Info/Public")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["ServerName"], name);
        assert_eq!(json["Id"], "server-a");
    }
    let head = router
        .clone()
        .oneshot(
            Request::head("/System/Info/Public")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head.status(), StatusCode::NOT_FOUND);
    assert_eq!(head.headers()[header::CONTENT_LENGTH], "38");
    assert!(to_bytes(head.into_body(), 4096).await.unwrap().is_empty());
    let ping = router
        .oneshot(Request::post("/System/Ping").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(ping.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(ping.into_body(), 4096).await.unwrap(),
        "Emby Server"
    );
}
