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

#[tokio::test]
async fn configured_roster_supplies_peer_address_even_when_source_is_offline() -> anyhow::Result<()>
{
    use ed25519_dalek::SigningKey;
    use mesh_core::roster::SignedRoster;
    let dir = tempdir()?;
    let config = |name| Config {
        key_path: Some(dir.path().join(name)),
        bind_addr: Some("127.0.0.1:0".parse().unwrap()),
        use_n0_public_relays: false,
        ..Config::default()
    };
    let server = MeshTransport::start(config("server")).await?;
    let key = SigningKey::from_bytes(&[45; 32]);
    let file = dir.path().join("inbox");
    let addr = server.bound_sockets()[0];
    let signed = SignedRoster::sign(
        serde_json::json!({
            "domain_id":"test","version":1,"issued_at_hlc":{"physical_ms":1,"logical":0},
            "relays":[],"nodes":[{"name":"server","priority":1,"roles":["leaf"],
            "node_id":server.node_id().to_string(),"addrs_hint":[addr]}]
        }),
        &key,
    )?;
    std::fs::write(&file, serde_json::to_vec(&signed)?)?;
    for offline in [false, true] {
        if offline {
            std::fs::remove_file(&file)?;
        }
        let client = MeshTransport::start(Config {
            roster_file: Some(file.clone()),
            roster_cache: Some(dir.path().join("roster.json")),
            domain_pubkey: Some(data_encoding::HEXLOWER.encode(key.verifying_key().as_bytes())),
            ..config("client")
        })
        .await?;
        let (_, path) = client.ping(server.node_id(), &[]).await?;
        assert_eq!(path, Some(TransportAddr::Ip(addr)));
        client.close().await;
    }
    server.close().await;
    Ok(())
}
