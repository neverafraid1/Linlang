//! Emby-compatible LAN UDP auto-discovery responder (default UDP port 7359).
//!
//! Emby clients broadcast `who is EmbyServer?` on UDP 7359 and expect a JSON
//! payload containing `Address`, `Id`, `Name`, and `EndpointAddress`.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use crate::runtime::RuntimeConfigStore;
use emby_core::config::{DEFAULT_DISCOVERY_BIND_ADDR, DEFAULT_SERVER_NAME};
use emby_core::error::{DomainError, DomainResult};
use serde_json::json;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use emby_core::concurrency::wait_for_shutdown;

const EMBY_DISCOVERY_REQUEST: &str = "who is embyserver?";
const MAX_DISCOVERY_DATAGRAM_BYTES: usize = 512;

/// This address is returned verbatim to unauthenticated discovery clients.
pub(crate) fn advertise_url(raw: &str) -> DomainResult<&str> {
    let invalid = || {
        DomainError::InvalidConfiguration(
            "LanDiscoveryAdvertiseUrl must be an HTTP(S) base URL without credentials, query or fragment".into(),
        )
    };
    let raw = raw.trim();
    let (scheme, authority) = raw.split_once("://").ok_or_else(invalid)?;
    let url = reqwest::Url::parse(raw).map_err(|_| invalid())?;
    if !matches!(url.scheme(), "http" | "https")
        || !scheme.eq_ignore_ascii_case(url.scheme())
        || authority.starts_with('/')
        || raw.contains('\\')
        || raw.chars().any(char::is_whitespace)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    Ok(raw.trim_end_matches('/'))
}

/// Spawn the UDP LAN discovery listener on UDP port 7359.
///
/// Whether incoming probes are answered (and with which advertise URL) is read
/// dynamically from `RuntimeConfig`, so admin UI changes take effect immediately
/// without restarting the server. Binding failure (for example `EADDRINUSE` when
/// coexisting with another Emby server on host networking) logs a warning and
/// leaves the HTTP server running.
pub async fn start_lan_discovery(
    config: Arc<emby_core::config::AppConfig>,
    runtime: Arc<RuntimeConfigStore>,
    shutdown_rx: watch::Receiver<bool>,
) -> Option<JoinHandle<()>> {
    let bind_addr = DEFAULT_DISCOVERY_BIND_ADDR;

    let socket = match UdpSocket::bind(bind_addr).await {
        Ok(socket) => socket,
        Err(error) => {
            warn!(
                bind_addr,
                %error,
                "Cannot bind LAN UDP discovery socket; continuing without UDP auto-discovery"
            );
            return None;
        }
    };

    if let Err(error) = socket.set_broadcast(true) {
        debug!(%error, "Could not enable SO_BROADCAST on LAN discovery socket");
    }

    let local_addr = socket.local_addr().ok();
    info!(
        bind_addr = %local_addr.map(|a| a.to_string()).unwrap_or_else(|| bind_addr.to_string()),
        "LAN UDP auto-discovery started"
    );

    Some(tokio::spawn(run_discovery_loop(
        socket,
        config,
        runtime,
        shutdown_rx,
    )))
}

async fn run_discovery_loop(
    socket: UdpSocket,
    config: Arc<emby_core::config::AppConfig>,
    runtime: Arc<RuntimeConfigStore>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut buf = [0u8; MAX_DISCOVERY_DATAGRAM_BYTES];
    loop {
        let received = tokio::select! {
            _ = wait_for_shutdown(&mut shutdown_rx) => break,
            result = socket.recv_from(&mut buf) => result,
        };
        let (len, peer) = match received {
            Ok(pair) => pair,
            Err(error) => {
                warn!(%error, "LAN UDP discovery recv_from failed");
                continue;
            }
        };
        let Ok(message) = std::str::from_utf8(&buf[..len]) else {
            continue;
        };
        if !is_emby_discovery_probe(message) {
            continue;
        }

        let Some((server_name, advertise_url)) = ({
            let rt = runtime.read().await;
            authorized_discovery_target(&rt, peer.ip())
        }) else {
            continue;
        };
        let address =
            resolve_advertise_address(advertise_url.as_deref(), peer, config.server_port).await;
        let payload = build_discovery_payload(&address, &config.server_id, &server_name);
        if let Err(error) = socket.send_to(payload.as_bytes(), peer).await {
            debug!(%peer, %error, "Failed to send LAN UDP discovery reply");
        }
    }
}

fn authorized_discovery_target(
    rt: &crate::runtime::RuntimeConfig,
    peer_ip: IpAddr,
) -> Option<(String, Option<String>)> {
    if !rt
        .client_network
        .as_ref()
        .is_some_and(|net| net.is_local_ip(Some(peer_ip)))
    {
        return None;
    }
    let Ok((true, url)) = rt.discovery_policy() else {
        return None;
    };
    Some((
        rt.server_name
            .clone()
            .filter(|name| !name.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_SERVER_NAME.to_string()),
        url.map(str::to_owned),
    ))
}

fn is_emby_discovery_probe(message: &str) -> bool {
    message.trim().eq_ignore_ascii_case(EMBY_DISCOVERY_REQUEST)
}

fn build_discovery_payload(address: &str, server_id: &str, server_name: &str) -> String {
    json!({
        "Address": address,
        "Id": server_id,
        "Name": server_name,
        "EndpointAddress": serde_json::Value::Null,
    })
    .to_string()
}

async fn resolve_advertise_address(
    explicit_url: Option<&str>,
    peer: SocketAddr,
    port: u16,
) -> String {
    if let Some(url) = explicit_url.map(str::trim).filter(|u| !u.is_empty()) {
        return url.trim_end_matches('/').to_string();
    }
    let ip = local_ip_for_peer(peer)
        .await
        .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
    format_http_address(ip, port)
}

fn format_http_address(ip: IpAddr, port: u16) -> String {
    match ip {
        IpAddr::V4(v4) => format!("http://{v4}:{port}"),
        IpAddr::V6(v6) => format!("http://[{v6}]:{port}"),
    }
}

/// Ask the OS routing table which local interface IP reaches `peer` without
/// sending any network packets.
async fn local_ip_for_peer(peer: SocketAddr) -> Option<IpAddr> {
    let unspecified = match peer {
        SocketAddr::V4(_) => SocketAddr::from(([0, 0, 0, 0], 0)),
        SocketAddr::V6(_) => SocketAddr::from(([0u16; 8], 0)),
    };
    let probe = UdpSocket::bind(unspecified).await.ok()?;
    probe.connect(peer).await.ok()?;
    let local_ip = probe.local_addr().ok()?.ip();
    (!local_ip.is_unspecified()).then_some(local_ip)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn recognizes_emby_discovery_probe_case_insensitively() {
        assert!(is_emby_discovery_probe("who is EmbyServer?"));
        assert!(is_emby_discovery_probe("  WHO IS EMBYSERVER?\r\n"));
        assert!(!is_emby_discovery_probe("hello world"));
    }

    #[tokio::test]
    async fn format_advertise_address_handles_explicit_url_ipv4_and_ipv6() {
        let peer: SocketAddr = "192.168.1.50:54321".parse().unwrap();
        assert_eq!(
            resolve_advertise_address(Some("https://media.example.com/"), peer, 8096).await,
            "https://media.example.com"
        );
        assert_eq!(
            format_http_address(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)), 8096),
            "http://192.168.1.10:8096"
        );
        assert_eq!(
            format_http_address(IpAddr::V6("::1".parse().unwrap()), 8096),
            "http://[::1]:8096"
        );
    }

    #[tokio::test]
    async fn udp_discovery_responds_to_emby_probe_and_exits_on_shutdown() {
        let server_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server_socket.local_addr().unwrap();

        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let loop_handle = tokio::spawn(async move {
            let mut buf = [0u8; MAX_DISCOVERY_DATAGRAM_BYTES];
            loop {
                let received = tokio::select! {
                    _ = wait_for_shutdown(&mut shutdown_rx) => break,
                    result = server_socket.recv_from(&mut buf) => result,
                };
                let Ok((len, peer)) = received else { continue };
                let Ok(message) = std::str::from_utf8(&buf[..len]) else {
                    continue;
                };
                if !is_emby_discovery_probe(message) {
                    continue;
                }
                let address = resolve_advertise_address(None, peer, 18096).await;
                let payload = build_discovery_payload(&address, "server123", "Linlang NAS");
                server_socket
                    .send_to(payload.as_bytes(), peer)
                    .await
                    .unwrap();
            }
        });

        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        client
            .send_to(b"unrelated packet", server_addr)
            .await
            .unwrap();
        client
            .send_to(b"who is EmbyServer?", server_addr)
            .await
            .unwrap();

        let mut reply_buf = [0u8; 512];
        let (len, _) =
            tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut reply_buf))
                .await
                .expect("discovery should reply promptly")
                .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&reply_buf[..len]).unwrap();
        assert_eq!(parsed["Id"], json!("server123"));
        assert_eq!(parsed["Name"], json!("Linlang NAS"));
        assert_eq!(parsed["Address"], json!("http://127.0.0.1:18096"));
        assert!(parsed["EndpointAddress"].is_null());

        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), loop_handle)
            .await
            .expect("discovery loop should stop cleanly on shutdown")
            .unwrap();
    }

    #[test]
    fn discovery_authorization_fails_closed_for_public_peers_and_missing_or_corrupt_policy() {
        use crate::runtime::{ClientNetworkConfig, RuntimeConfig};

        let lan: IpAddr = "192.168.1.50".parse().unwrap();
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        let loopback_v6: IpAddr = "::1".parse().unwrap();
        let mapped_lan: IpAddr = "::ffff:192.168.1.50".parse().unwrap();
        let cgnat: IpAddr = "100.64.0.5".parse().unwrap();
        let wan: IpAddr = "203.0.113.10".parse().unwrap();
        let wan_v6: IpAddr = "2001:db8::1".parse().unwrap();

        let mut rt = RuntimeConfig {
            server_name: Some("Linlang NAS".into()),
            discovery_enabled: Some(Ok(true)),
            discovery_advertise_url: Some(Ok(Some("http://192.168.1.2:8096".into()))),
            client_network: None,
            ..Default::default()
        };

        // Missing/corrupt client_network policy must fail closed even for loopback/LAN.
        for peer in [loopback, lan, wan] {
            assert!(authorized_discovery_target(&rt, peer).is_none(), "{peer}");
        }

        // Loaded default network policy allows loopback/LAN/CGNAT and silently drops public peers.
        rt.client_network = Some(ClientNetworkConfig::default());
        for peer in [loopback, loopback_v6, lan, mapped_lan, cgnat] {
            assert_eq!(
                authorized_discovery_target(&rt, peer),
                Some((
                    "Linlang NAS".to_string(),
                    Some("http://192.168.1.2:8096".to_string()),
                )),
                "{peer}"
            );
        }
        for peer in [wan, wan_v6] {
            assert!(authorized_discovery_target(&rt, peer).is_none(), "{peer}");
        }

        // Custom trusted local_networks allows matching subnet while keeping other public peers blocked.
        rt.client_network = Some(ClientNetworkConfig {
            local_networks: vec!["203.0.113.0/24".into()],
            ..Default::default()
        });
        assert!(authorized_discovery_target(&rt, wan).is_some());
        assert!(authorized_discovery_target(&rt, "198.51.100.7".parse().unwrap()).is_none());

        // Disabled or corrupt discovery policy fails closed even for LAN peers.
        rt.discovery_enabled = Some(Ok(false));
        assert!(authorized_discovery_target(&rt, loopback).is_none());
        rt.discovery_enabled = Some(Err(DomainError::InvalidConfiguration("corrupt".into())));
        assert!(authorized_discovery_target(&rt, loopback).is_none());
        rt.discovery_enabled = Some(Ok(true));
        rt.discovery_advertise_url = Some(Err(DomainError::InvalidConfiguration("corrupt".into())));
        assert!(authorized_discovery_target(&rt, loopback).is_none());
    }

    #[tokio::test]
    async fn run_discovery_loop_answers_local_probe_when_network_policy_loaded() {
        use crate::runtime::ClientNetworkConfig;
        use emby_core::config::AppConfig;

        let server_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server_socket.local_addr().unwrap();
        let config = Arc::new(AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            server_host: "127.0.0.1".into(),
            server_port: 18096,
            ffmpeg_path: "ffmpeg".into(),
            ffprobe_path: "ffprobe".into(),
            transcode_dir: std::env::temp_dir(),
            cache_dir: std::env::temp_dir(),
            config_dir: std::env::temp_dir(),
            data_dir: std::env::temp_dir(),
            server_id: "disc-test".into(),
            web_dir: None,
        });
        let runtime = Arc::new(RuntimeConfigStore::default());
        {
            let mut rt = runtime.write().await;
            rt.server_name = Some("Local Linlang".into());
            rt.client_network = Some(ClientNetworkConfig::default());
            rt.discovery_enabled = Some(Ok(true));
            rt.discovery_advertise_url = Some(Ok(None));
        }

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = tokio::spawn(run_discovery_loop(
            server_socket,
            config,
            runtime,
            shutdown_rx,
        ));

        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        client
            .send_to(b"who is EmbyServer?", server_addr)
            .await
            .unwrap();
        let mut reply_buf = [0u8; 512];
        let (len, _) =
            tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut reply_buf))
                .await
                .expect("discovery loop should reply to loopback probe")
                .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&reply_buf[..len]).unwrap();
        assert_eq!(parsed["Id"], json!("disc-test"));
        assert_eq!(parsed["Name"], json!("Local Linlang"));
        assert_eq!(parsed["Address"], json!("http://127.0.0.1:18096"));

        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("discovery loop should exit on shutdown")
            .unwrap();
    }
}
