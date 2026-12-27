//! A peer that crashed says no goodbye. Its connection must end before three
//! missed probes (15 s) count the peer as lost: until then every new connection
//! goes to the address the peer had, not to the one it came back on.
#![cfg(feature = "transport-iroh")]
use anyhow::Result;
use mesh_core::iroh_transport::{Config, MeshTransport};
use std::time::Duration;
use tokio::time::{sleep, timeout};

fn config(key: std::path::PathBuf) -> Config {
    Config {
        key_path: Some(key),
        use_n0_public_relays: false,
        bind_addr: Some("127.0.0.1:0".parse().unwrap()),
        ..Config::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_crashed_peers_connection_ends_before_the_peer_counts_as_lost() -> Result<()> {
    let dir = tempfile::tempdir()?;
    // A runtime of its own can vanish at once, like a killed process.
    let crashing = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build()?;
    let server_config = config(dir.path().join("server"));
    let server = crashing.spawn(MeshTransport::start(server_config)).await??;
    let client = MeshTransport::start(config(dir.path().join("client"))).await?;
    let connection = client.connect(server.node_id(), &server.bound_sockets()).await?;

    // Idle but alive: the keep-alive holds it well past the limit.
    sleep(Duration::from_secs(12)).await;
    assert!(connection.close_reason().is_none(), "an idle connection was dropped");

    std::mem::forget(server);
    crashing.shutdown_background();
    timeout(Duration::from_secs(13), connection.closed()).await.expect("the dead connection is still open");
    Ok(())
}
