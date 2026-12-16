#![cfg(feature = "transport-iroh")]
use iroh::TransportAddr;
use mesh_core::iroh_transport::{Config, MeshTransport};
use tempfile::tempdir;

// Fast Linux integration (~0.3s, budget 3s): a cancelled job must not orphan ffmpeg.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn cancelling_executor_stops_descendants() -> anyhow::Result<()> {
    use std::time::Duration;
    use tokio::time::{sleep, timeout};
    let dir = tempdir()?;
    let marker = dir.path().join("orphan");
    let argv = ["sh".into(), "-c".into(),
        "(sleep 0.3; touch \"$0\") & echo ready > \"$0.started\"; wait".into(),
        marker.display().to_string()];
    assert!(timeout(Duration::from_millis(150), mesh_core::iroh_transport::run_executor(&argv, b"")).await.is_err());
    assert!(marker.with_extension("started").exists());
    sleep(Duration::from_millis(300)).await;
    assert!(!marker.exists(), "child outlived cancelled executor");
    Ok(())
}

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

#[tokio::test]
async fn leader_probes_three_local_candidates_and_promotes_self() -> anyhow::Result<()> {
    use mesh_core::{
        leader::{Liveness, Settings},
        roster::SignedRoster,
    };
    use tokio::time::{timeout, Duration};
    let dir = tempdir()?;
    let local = |name| Config {
        key_path: Some(dir.path().join(name)),
        bind_addr: Some("127.0.0.1:0".parse().unwrap()),
        use_n0_public_relays: false,
        ..Config::default()
    };
    let a = MeshTransport::start(local("a")).await?;
    let c = MeshTransport::start(local("c")).await?;
    let b_key = iroh::SecretKey::generate();
    std::fs::write(dir.path().join("b"), b_key.to_bytes())?;
    let ids = [
        a.node_id().to_string(),
        b_key.public().to_string(),
        c.node_id().to_string(),
    ];
    let hints = [a.bound_sockets(), vec![], c.bound_sockets()];
    let nodes = (0..3).map(|i| serde_json::json!({
        "name":ids[i], "node_id":ids[i], "priority":i, "roles":["candidate"], "addrs_hint":hints[i]
    })).collect::<Vec<_>>();
    let key = ed25519_dalek::SigningKey::from_bytes(&[7; 32]);
    let roster = SignedRoster::sign(
        serde_json::json!({
            "domain_id":"test", "version":1,"issued_at_hlc":{"physical_ms":0,"logical":0},
            "nodes":nodes,"relays":[]
        }),
        &key,
    )?;
    let inbox = dir.path().join("incoming.json");
    std::fs::write(&inbox, serde_json::to_vec(&roster)?)?;
    let b = MeshTransport::start(Config {
        roster_file: Some(inbox),
        roster_cache: Some(dir.path().join("cache")),
        domain_pubkey: Some(data_encoding::HEXLOWER.encode(key.verifying_key().as_bytes())),
        leader: Settings {
            interval_ms: 300.try_into()?,
            ..Settings::default()
        },
        ..local("b")
    })
    .await?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let driver = b.run_leader(|s| {
        let confirmed = s
            .alive_table
            .values()
            .all(|p| p.status == Liveness::Alive && p.misses == 0);
        tx.send((confirmed, s.owner_node_id.clone(), s.epoch))
            .unwrap();
    });
    let scenario = async {
        while let Some((confirmed, owner, _)) = rx.recv().await {
            if confirmed {
                assert_eq!(owner.as_ref(), Some(&ids[0]));
                break;
            }
        }
        a.close().await;
        while let Some((_, owner, epoch)) = rx.recv().await {
            if epoch > 1 {
                assert_eq!(epoch, 2);
                assert_eq!(owner.as_ref(), Some(&ids[1]));
                break;
            }
        }
    };
    tokio::select! {
        result = driver => panic!("driver exited: {result:?}"),
        result = timeout(Duration::from_secs(30),scenario) => result?,
    }
    b.close().await;
    c.close().await;
    Ok(())
}

#[tokio::test]
async fn status_ping_interoperates_with_timestamp_only_peers() -> anyhow::Result<()> {
    use iroh::{endpoint::presets, Endpoint, EndpointAddr, RelayMode};
    use mesh_core::iroh_transport::{ALPN, PING};
    let dir = tempdir()?;
    let modern = MeshTransport::start(Config {
        key_path: Some(dir.path().join("new")),
        bind_addr: Some("127.0.0.1:0".parse()?),
        use_n0_public_relays: false,
        ..Config::default()
    })
    .await?;
    let old = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")?
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await?;
    let conn = old
        .connect(
            EndpointAddr::new(modern.node_id()).with_ip_addr(modern.bound_sockets()[0]),
            ALPN,
        )
        .await?;
    let mut frame = [37; 9];
    frame[0] = PING;
    let (mut out, mut input) = conn.open_bi().await?;
    out.write_all(&frame).await?;
    out.finish()?;
    assert_eq!(input.read_to_end(8).await?, frame[1..]);
    let (mut out, mut input) = conn.open_bi().await?;
    out.write_all(&frame).await?;
    out.write_all(&[1]).await?;
    out.finish()?;
    let bytes = input.read_to_end(4096).await?;
    assert_eq!(bytes[..8], frame[1..]);
    let status: mesh_core::quality::Status = serde_json::from_slice(&bytes[8..])?;
    assert_eq!(status.version, 1);
    let reply = async {
        let inbound = old.accept().await.unwrap().await?;
        let (mut out, mut input) = inbound.accept_bi().await?;
        let mut frame = [0; 9];
        input.read_exact(&mut frame).await?;
        out.write_all(&frame[1..]).await?;
        out.finish()?;
        out.stopped().await?;
        Ok::<_, anyhow::Error>(())
    };
    let hints = old.bound_sockets();
    let (_, (_, path)) = tokio::try_join!(reply, modern.ping(old.id(), &hints))?;
    assert_eq!(path, Some(TransportAddr::Ip(hints[0])));
    old.close().await;
    modern.close().await;
    Ok(())
}

#[tokio::test]
async fn roster_relay_preference_and_volunteer_fallback() -> anyhow::Result<()> {
    use mesh_core::roster::SignedRoster;
    use serde_json::json;
    use tokio::io::AsyncWriteExt;

    // Only substitute the HTTP availability probe. Exercise the actual signed
    // roster startup and endpoint relay-map switch.
    let dir = tempdir()?;
    let volunteer = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let fi = format!("http://{}/", volunteer.local_addr()?);
    let unavailable = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let own = format!("http://{}/", unavailable.local_addr()?);
    drop(unavailable);
    let public = format!("{fi}public/");
    let responder = tokio::spawn(async move {
        while let Ok((mut stream, _)) = volunteer.accept().await {
            tokio::spawn(async move {
                let mut request = [0; 2048];
                use tokio::io::AsyncReadExt;
                if let Ok(n) = stream.read(&mut request).await {
                    let response = if request[..n].starts_with(b"GET /ping ")
                        || request[..n].starts_with(b"GET /public/ping ")
                    {
                        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".as_slice()
                    } else {
                        b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\n\r\n".as_slice()
                    };
                    let _ = stream.write_all(response).await;
                }
            });
        }
    });
    let key = ed25519_dalek::SigningKey::from_bytes(&[9; 32]);
    let file = dir.path().join("signed");
    let signed = SignedRoster::sign(
        json!({
            "domain_id":"test","version":1,"issued_at_hlc":{"physical_ms":0,"logical":0},
            "nodes":[], "relays":[{"url": public,"class":"public","weight":100},
                                  {"url": fi,"class":"volunteer"},{"url": own,"class":"own"}]
        }),
        &key,
    )?;
    std::fs::write(&file, serde_json::to_vec(&signed)?)?;
    let transport = MeshTransport::start(Config {
        roster_file: Some(file),
        roster_cache: Some(dir.path().join("cache")),
        key_path: Some(dir.path().join("key")),
        domain_pubkey: Some(data_encoding::HEXLOWER.encode(key.verifying_key().as_bytes())),
        use_n0_public_relays: false,
        relay_only: true,
        ..Default::default()
    })
    .await?;
    assert_eq!(transport.preferred_relay().unwrap().as_str(), own);
    tokio::time::timeout(std::time::Duration::from_secs(18), async {
        while transport.preferred_relay().unwrap().as_str() != fi {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await?;
    transport.close().await;
    responder.abort();
    Ok(())
}
