//! A connection held open over the relay must not pin new connections to the
//! relay while the peer is reachable directly.
#![cfg(feature = "transport-iroh")]
use anyhow::{Context, Result};
use iroh::TransportAddr;
use iroh_relay::server::{RelayConfig, Server, ServerConfig};
use mesh_core::iroh_transport::{Config, MeshTransport};
use std::{net::SocketAddr, time::Duration};
use tokio::{net::UdpSocket, time::timeout};

// The deadline of a named-service call.
const DEADLINE: Duration = Duration::from_secs(3);

/// Forwards one IPv4 peer to an IPv6 target, so that the two endpoints below
/// have no address in common except the one passed as a hint.
async fn forward(outer: UdpSocket, target: SocketAddr) -> Result<()> {
    let inner = UdpSocket::bind("[::1]:0").await?;
    let (mut out, mut back) = (vec![0; 65536], vec![0; 65536]);
    let mut peer = None;
    loop {
        tokio::select! {
            got = outer.recv_from(&mut out) => {
                let (n, from) = got?;
                peer = Some(from);
                inner.send_to(&out[..n], target).await?;
            }
            got = inner.recv_from(&mut back) => {
                let (n, _) = got?;
                if let Some(peer) = peer { outer.send_to(&back[..n], peer).await?; }
            }
        }
    }
}

#[tokio::test]
async fn new_connection_goes_direct_while_an_old_one_is_on_the_relay() -> Result<()> {
    let mut relay = ServerConfig::default();
    relay.relay = Some(RelayConfig::new(([127, 0, 0, 1], 0)));
    let relay = Server::spawn(relay).await?;
    let url: iroh::RelayUrl = format!("http://{}", relay.http_addr().context("relay address")?).parse()?;
    let dir = tempfile::tempdir()?;
    let start = |name: &str, bind: &str| {
        MeshTransport::start(Config {
            key_path: Some(dir.path().join(name)),
            use_n0_public_relays: false,
            relays: vec![url.clone()],
            bind_addr: Some(bind.parse().unwrap()),
            ..Config::default()
        })
    };
    let server = start("server", "[::1]:0").await?;
    let client = start("client", "127.0.0.1:0").await?;

    // Only the relay is known at first; the connection stays open on it.
    let old = client.connect(server.node_id(), &[]).await?;
    assert!(old.paths().iter().all(|p| matches!(p.remote_addr(), TransportAddr::Relay(_))));

    let proxy = UdpSocket::bind("127.0.0.1:0").await?;
    let direct = proxy.local_addr()?;
    let forwarding = tokio::spawn(forward(proxy, server.bound_sockets()[0]));
    // A slow or dead relay is the condition that turned into send_failed.
    relay.shutdown().await?;

    let (_, path) = timeout(DEADLINE, client.ping(server.node_id(), &[direct]))
        .await
        .context("new connection waited for the relay instead of going direct")??;
    assert_eq!(path, Some(TransportAddr::Ip(direct)));

    forwarding.abort();
    drop(old);
    client.close().await;
    server.close().await;
    Ok(())
}

/// The gateway pod restarted: same identity, another address. Its new connection is
/// already open when the old one ends, so the peer never had a moment without one.
#[tokio::test]
async fn new_connection_does_not_follow_a_closed_one_to_the_old_address() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let start = |name: &str| {
        MeshTransport::start(Config {
            key_path: Some(dir.path().join(name)),
            use_n0_public_relays: false,
            bind_addr: Some("127.0.0.1:0".parse().unwrap()),
            ..Config::default()
        })
    };
    let peer = start("peer").await?;
    let before = start("gateway").await?;
    let old = peer.connect(before.node_id(), &before.bound_sockets()).await?;

    let after = start("gateway").await?;
    assert_eq!(after.node_id(), before.node_id());
    let _open = after.connect(peer.node_id(), &peer.bound_sockets()).await?;
    // The peer has accepted the new gateway and still prefers the old address.
    after.ping(peer.node_id(), &peer.bound_sockets()).await?;
    let selected = old.paths().iter().find(|p| p.is_selected()).map(|p| p.remote_addr().clone());
    assert_eq!(selected, Some(TransportAddr::Ip(before.bound_sockets()[0])));
    before.close().await;
    timeout(DEADLINE, old.closed()).await.context("old connection stayed open")?;

    let address = after.bound_sockets();
    let (_, path) = timeout(DEADLINE, peer.ping(after.node_id(), &address))
        .await
        .context("new connection went to the old address")??;
    assert_eq!(path, Some(TransportAddr::Ip(address[0])));
    after.close().await;
    peer.close().await;
    Ok(())
}
