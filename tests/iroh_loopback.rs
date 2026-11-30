#![cfg(feature = "transport-iroh")]
use iroh::TransportAddr;
use mesh_core::iroh_transport::{Config, MeshTransport};
use tempfile::tempdir;

#[tokio::test]
async fn ping_by_public_key_over_loopback() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let config = |name| Config {
        key_path: Some(dir.path().join(name)),
        use_n0_public_relays: false,
        bind_addr: Some("127.0.0.1:0".parse().unwrap()),
        ..Config::default()
    };
    let server = MeshTransport::start(config("server")).await?;
    let client = MeshTransport::start(config("client")).await?;
    let addr = server.bound_sockets()[0];
    assert!(addr.ip().is_loopback());
    let conn = client.connect(server.node_id(), &[addr]).await?;
    assert_eq!(conn.remote_id(), server.node_id());
    let (rtt, path) = client.ping(server.node_id(), &[addr]).await?;
    assert!(!rtt.is_zero());
    assert_eq!(path, Some(TransportAddr::Ip(addr)));
    assert_eq!(client.path_info(server.node_id()).await, path);
    client.close().await;
    server.close().await;
    Ok(())
}
