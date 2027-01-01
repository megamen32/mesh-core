//! A stream to a peer's local service: no size limit and no RPC deadline.
#![cfg(all(unix, feature = "transport-iroh"))]
use anyhow::Context;
use mesh_core::{iroh_transport::{Config, MeshTransport, Peer}, service_stream::Entry};
use std::{path::Path, sync::Arc, time::{Duration, Instant}};
use tempfile::tempdir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixListener,
    sync::Barrier,
    time::{sleep, timeout},
};

const BUDGET: Duration = Duration::from_secs(3);

fn local(dir: &Path, name: &str) -> Config {
    Config {
        key_path: Some(dir.join(name)),
        use_n0_public_relays: false,
        bind_addr: Some("127.0.0.1:0".parse().unwrap()),
        ..Config::default()
    }
}

fn key(dir: &Path, name: &str) -> iroh::EndpointId {
    let key = iroh::SecretKey::generate();
    std::fs::write(dir.join(name), key.to_bytes()).unwrap();
    key.public()
}

// The service reports the authenticated caller, then echoes every byte. It
// answers a readiness probe with OK.
fn echo(path: &Path) {
    echo_with_probe_gate(path, None);
}

fn echo_with_probe_gate(path: &Path, gate: Option<Arc<Barrier>>) {
    let listener = UnixListener::bind(path).unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let gate = gate.clone();
            tokio::spawn(async move {
                let (rx, mut tx) = stream.into_split();
                let mut rx = BufReader::new(rx);
                let mut preface = String::new();
                rx.read_line(&mut preface).await.unwrap();
                let probe = serde_json::from_str::<serde_json::Value>(&preface).unwrap()["probe"] == true;
                if probe {
                    if let Some(gate) = gate {
                        gate.wait().await;
                    }
                    tx.write_all(b"OK\n").await.unwrap();
                    return;
                }
                tx.write_all(preface.as_bytes()).await.unwrap();
                let _ = tokio::io::copy(&mut rx, &mut tx).await;
            });
        }
    });
}

#[tokio::test]
async fn long_large_stream_carries_the_authenticated_caller() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let caller = key(dir.path(), "client");
    let socket = dir.path().join("hub.sock");
    echo(&socket);
    let server = MeshTransport::start(Config {
        stream_services: [("hub".into(), socket)].into(),
        peers: vec![Peer { node_id: caller, addresses: vec![], relay_url: None }],
        ..local(dir.path(), "server")
    }).await?;
    let client = MeshTransport::start(Config {
        peers: vec![Peer { node_id: server.node_id(), addresses: server.bound_sockets(), relay_url: None }],
        ..local(dir.path(), "client")
    }).await?;

    let stream = client.open_service(server.node_id(), "hub", BUDGET).await?;
    let (rx, mut tx) = tokio::io::split(stream);
    let mut rx = BufReader::new(rx);
    let mut preface = String::new();
    rx.read_line(&mut preface).await?;
    let preface: serde_json::Value = serde_json::from_str(&preface)?;
    assert_eq!(preface["peer"], caller.to_string());
    assert_eq!(preface["service"], "hub");

    // Longer than the three-second RPC deadline and larger than its 128 KiB.
    sleep(Duration::from_millis(3300)).await;
    let sent: Vec<u8> = (0..32_000_000u32).map(|n| (n % 251) as u8).collect();
    let body = sent.clone();
    let writer = tokio::spawn(async move {
        tx.write_all(&body).await?;
        tx.shutdown().await
    });
    let started = Instant::now();
    let mut got = Vec::new();
    timeout(Duration::from_secs(10), rx.read_to_end(&mut got)).await??;
    writer.await??;
    eprintln!("mesh stream transfer: {:.2} MiB/s", got.len() as f64 / 1_048_576.0 / started.elapsed().as_secs_f64());
    assert!(got == sent, "stream changed the bytes: {} of {}", got.len(), sent.len());
    assert_eq!(client.service_path(server.node_id()).unwrap().kind, "direct");
    client.close().await;
    server.close().await;
    Ok(())
}

#[tokio::test]
async fn unknown_service_and_unlisted_caller_are_refused_quickly() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let caller = key(dir.path(), "client");
    let socket = dir.path().join("hub.sock");
    echo(&socket);
    let server = MeshTransport::start(Config {
        stream_services: [("hub".into(), socket), ("gone".into(), dir.path().join("absent.sock"))].into(),
        peers: vec![Peer { node_id: caller, addresses: vec![], relay_url: None }],
        ..local(dir.path(), "server")
    }).await?;
    let peers = || vec![Peer { node_id: server.node_id(), addresses: server.bound_sockets(), relay_url: None }];
    let client = MeshTransport::start(Config { peers: peers(), ..local(dir.path(), "client") }).await?;
    let stranger = MeshTransport::start(Config { peers: peers(), ..local(dir.path(), "stranger") }).await?;
    for service in ["other", "gone"] {
        let refused = timeout(Duration::from_secs(1), client.open_service(server.node_id(), service, BUDGET)).await?;
        assert!(refused.is_err(), "{service} was opened");
    }
    assert!(stranger.open_service(server.node_id(), "hub", Duration::from_secs(1)).await.is_err());
    assert!(client.open_service(stranger.node_id(), "hub", Duration::from_secs(1)).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_restarted_peer_is_reached_again() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let caller = key(dir.path(), "client");
    let server_id = key(dir.path(), "server");
    let socket = dir.path().join("hub.sock");
    echo(&socket);
    // Hold one port so that the restarted peer keeps its address.
    let addr = std::net::UdpSocket::bind("127.0.0.1:0")?.local_addr()?;
    let start = || async {
        for _ in 0..50 {
            let server = MeshTransport::start(Config {
                bind_addr: Some(addr),
                stream_services: [("hub".into(), socket.clone())].into(),
                peers: vec![Peer { node_id: caller, addresses: vec![], relay_url: None }],
                ..local(dir.path(), "server")
            }).await;
            if server.is_ok() { return server; }
            // The closed endpoint releases its port a little later.
            sleep(Duration::from_millis(50)).await;
        }
        anyhow::bail!("port still in use")
    };
    let client = Arc::new(MeshTransport::start(Config {
        peers: vec![Peer { node_id: server_id, addresses: vec![addr], relay_url: None }],
        ..local(dir.path(), "client")
    }).await?);
    let server = start().await?;
    drop(client.open_service(server_id, "hub", BUDGET).await?);
    server.close().await;
    let server = start().await?;
    let mut stream = client.open_service(server_id, "hub", BUDGET).await?;
    let mut first = [0; 1];
    timeout(Duration::from_secs(2), stream.read_exact(&mut first)).await??;
    assert_eq!(&first, b"{");
    server.close().await;
    Ok(())
}

fn restarting_peer(dir: &Path, addr: std::net::SocketAddr, caller: iroh::EndpointId) -> Config {
    Config {
        bind_addr: Some(addr),
        stream_services: [("hub".into(), dir.join("hub.sock"))].into(),
        peers: vec![Peer { node_id: caller, addresses: vec![], relay_url: None }],
        ..local(dir, "server")
    }
}

// Run by the test below in a process of its own, which it then kills.
#[tokio::test]
async fn peer_process_for_the_restart_test() -> anyhow::Result<()> {
    let Ok(dir) = std::env::var("MESH_TEST_PEER_DIR") else { return Ok(()) };
    let dir = Path::new(&dir);
    let addr = std::env::var("MESH_TEST_PEER_ADDR")?.parse()?;
    let caller = std::fs::read_to_string(dir.join("caller"))?.parse()?;
    let _server = MeshTransport::start(restarting_peer(dir, addr, caller)).await?;
    println!("\nMESH_TEST_PEER_READY");
    std::future::pending::<()>().await;
    Ok(())
}

#[tokio::test]
async fn a_silently_restarted_peer_is_reached_again_within_the_budget() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let caller = key(dir.path(), "client");
    std::fs::write(dir.path().join("caller"), caller.to_string())?;
    let server_id = key(dir.path(), "server");
    echo(&dir.path().join("hub.sock"));
    let addr = std::net::UdpSocket::bind("127.0.0.1:0")?.local_addr()?;
    let client = MeshTransport::start(Config {
        peers: vec![Peer { node_id: server_id, addresses: vec![addr], relay_url: None }],
        ..local(dir.path(), "client")
    }).await?;
    let mut peer = tokio::process::Command::new(std::env::current_exe()?)
        .args(["--exact", "peer_process_for_the_restart_test", "--nocapture"])
        .env("MESH_TEST_PEER_DIR", dir.path())
        .env("MESH_TEST_PEER_ADDR", addr.to_string())
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut ready = BufReader::new(peer.stdout.take().unwrap()).lines();
    timeout(Duration::from_secs(10), async {
        while ready.next_line().await?.context("peer process ended before readiness")? != "MESH_TEST_PEER_READY" {}
        Ok::<(), anyhow::Error>(())
    }).await.context("peer process did not become ready")??;
    drop(client.open_service(server_id, "hub", BUDGET).await?);
    // Killed, the peer says no goodbye; it comes back on the same port.
    peer.kill().await?;
    let server = MeshTransport::start(restarting_peer(dir.path(), addr, caller)).await?;

    let started = Instant::now();
    let mut stream = client.open_service(server_id, "hub", BUDGET).await?;
    assert!(started.elapsed() < BUDGET);
    let mut first = [0; 1];
    timeout(Duration::from_secs(2), stream.read_exact(&mut first)).await??;
    assert_eq!(&first, b"{");
    server.close().await;
    Ok(())
}

#[tokio::test]
async fn a_node_with_every_slot_taken_answers_a_full_round_of_probes() -> anyhow::Result<()> {
    const LIMIT: usize = 4;
    const PROBES: usize = 64;
    let dir = tempdir()?;
    let caller = key(dir.path(), "client");
    let socket = dir.path().join("hub.sock");
    // Do not release any probe until all of them have reached the application.
    echo_with_probe_gate(&socket, Some(Arc::new(Barrier::new(PROBES))));
    let server = MeshTransport::start(Config {
        max_streams: LIMIT,
        stream_services: [("hub".into(), socket)].into(),
        peers: vec![Peer { node_id: caller, addresses: vec![], relay_url: None }],
        ..local(dir.path(), "server")
    }).await?;
    let client = Arc::new(MeshTransport::start(Config {
        peers: vec![Peer { node_id: server.node_id(), addresses: server.bound_sockets(), relay_url: None }],
        ..local(dir.path(), "client")
    }).await?);
    let peer = server.node_id();
    let mut held = vec![];
    for _ in 0..LIMIT {
        held.push(client.open_service(peer, "hub", BUDGET).await?);
    }
    assert!(client.open_service(peer, "hub", BUDGET).await.is_err(), "stream above the limit");
    // Probe the same cached connection that is carrying all the held streams.
    let probes = (0..PROBES).map(|_| {
        let client = client.clone();
        async move {
            let probe = Entry { site: "probe.test".into(), client: None };
            client.open_with_entry(peer, "hub", BUDGET, Some(&probe)).await.map(drop)
        }
    });
    futures::future::try_join_all(probes).await.context("full probe round")?;
    Ok(())
}

#[tokio::test]
async fn all_peers_share_the_receivers_stream_limit() -> anyhow::Result<()> {
    const LIMIT: usize = 128;
    let dir = tempdir()?;
    let callers = [key(dir.path(), "first"), key(dir.path(), "second")];
    let socket = dir.path().join("hub.sock");
    echo(&socket);
    let server = MeshTransport::start(Config {
        max_streams: LIMIT,
        stream_services: [("hub".into(), socket)].into(),
        peers: callers.map(|node_id| Peer { node_id, addresses: vec![], relay_url: None }).into(),
        ..local(dir.path(), "server")
    }).await?;
    let mut clients = vec![];
    for name in ["first", "second"] {
        clients.push(MeshTransport::start(Config {
            peers: vec![Peer { node_id: server.node_id(), addresses: server.bound_sockets(), relay_url: None }],
            ..local(dir.path(), name)
        }).await?);
    }
    let mut open = vec![];
    for n in 0..LIMIT {
        open.push(clients[n % 2].open_service(server.node_id(), "hub", BUDGET).await?);
    }
    for client in &clients {
        assert!(client.open_service(server.node_id(), "hub", BUDGET).await.is_err(), "stream above the limit");
    }
    // Ending one stream gives its slot to any peer.
    let mut ended = open.pop().unwrap();
    ended.shutdown().await?;
    timeout(BUDGET, ended.read_to_end(&mut vec![])).await??;
    sleep(Duration::from_millis(200)).await;
    clients[0].open_service(server.node_id(), "hub", BUDGET).await?;
    Ok(())
}
