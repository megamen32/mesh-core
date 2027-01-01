//! The connections this node keeps to its roster peers, so that a call or a
//! command stream costs a stream and not another TLS handshake.
//!
//! Named calls have a connection of their own: votes of a domain must pass
//! while commands fill the other one or use up its streams.
use crate::iroh_transport::{echo, MeshTransport};
use anyhow::{ensure, Result};
use iroh::{endpoint::Connection, EndpointId};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{timeout, timeout_at, Instant};

/// A peer that answered this recently needs no proof that it is still there.
const FRESH: Duration = Duration::from_secs(1);
/// How long a quiet connection may take to prove that its peer still answers.
const PROOF: Duration = Duration::from_millis(500);

/// The latest connection to each peer. Streams keep their own handle, so a
/// replaced connection closes when its last stream ends.
#[derive(Default)]
pub(crate) struct Connections {
    latest: Mutex<BTreeMap<EndpointId, (Connection, Instant)>>,
    /// One dial at a time per peer: simultaneous streams wait and share it.
    dialing: Mutex<BTreeMap<EndpointId, Arc<tokio::sync::Mutex<()>>>>,
    #[cfg(test)]
    pub(crate) dialed: std::sync::atomic::AtomicUsize,
}

impl Connections {
    fn latest(&self, peer: EndpointId) -> Option<(Connection, Instant)> {
        self.latest.lock().unwrap().get(&peer).filter(|(c, _)| c.close_reason().is_none()).cloned()
    }
    pub(crate) fn get(&self, peer: EndpointId) -> Option<Connection> {
        Some(self.latest(peer)?.0)
    }
    /// The peer has just answered over this connection.
    pub(crate) fn heard(&self, peer: EndpointId, conn: &Connection) {
        if let Some((latest, at)) = self.latest.lock().unwrap().get_mut(&peer) {
            if latest.stable_id() == conn.stable_id() {
                *at = Instant::now();
            }
        }
    }
    pub(crate) fn forget(&self, peer: EndpointId, conn: &Connection) {
        let mut latest = self.latest.lock().unwrap();
        if latest.get(&peer).is_some_and(|(c, _)| c.stable_id() == conn.stable_id()) {
            latest.remove(&peer);
        }
    }
}

impl MeshTransport {
    /// A new connection to a roster peer in place of `old`, or the one another
    /// caller has opened meanwhile.
    pub(crate) async fn redial(&self, kept: &Connections, peer: EndpointId, old: Option<&Connection>, deadline: Instant) -> Result<Connection> {
        let dial = kept.dialing.lock().unwrap().entry(peer).or_default().clone();
        let _dialing = timeout_at(deadline, dial.lock()).await?;
        let replaced = kept.get(peer)
            .filter(|conn| old.is_none_or(|old| old.stable_id() != conn.stable_id()));
        if let Some(conn) = replaced {
            return Ok(conn);
        }
        let conn = timeout_at(deadline, self.connect(peer, &[])).await??;
        kept.latest.lock().unwrap().insert(peer, (conn.clone(), Instant::now()));
        #[cfg(test)]
        kept.dialed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(conn)
    }

    /// A connection for a named call, whose peer is known to answer. A named call is never sent
    /// twice, so a quiet connection proves itself before it gets one: its peer
    /// may have crashed and come back.
    pub(crate) async fn answering(&self, peer: EndpointId, deadline: Instant) -> Result<Connection> {
        ensure!(peer != self.node_id() && self.peer_ids().contains(&peer), "unlisted peer");
        let cached = self.calls.latest(peer);
        if let Some((conn, at)) = &cached {
            if at.elapsed() < FRESH {
                return Ok(conn.clone());
            }
            let proof = PROOF.min(deadline.saturating_duration_since(Instant::now()));
            if matches!(timeout(proof, echo(conn)).await, Ok(Ok(_))) {
                self.calls.heard(peer, conn);
                return Ok(conn.clone());
            }
        }
        self.redial(&self.calls, peer, cached.as_ref().map(|(conn, _)| conn), deadline).await
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::iroh_transport::{Config, Peer};
    use crate::named_service::{send, Request};
    use std::{path::Path, sync::atomic::{AtomicUsize, Ordering}};
    use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::UnixListener};

    fn node(dir: &Path, name: &str, bind: &str, peer: EndpointId, addresses: Vec<std::net::SocketAddr>) -> Config {
        Config { key_path: Some(dir.join(name)), use_n0_public_relays: false, bind_addr: Some(bind.parse().unwrap()),
            services: [("hub".into(), dir.join("hub.sock"))].into(),
            peers: vec![Peer { node_id: peer, addresses, relay_url: None }], ..Config::default() }
    }

    /// The service answers with the number of calls it has run.
    fn counting(listener: UnixListener, calls: Arc<AtomicUsize>) {
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = vec![];
                stream.read_to_end(&mut request).await.unwrap();
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                let _ = stream.write_all(n.to_string().as_bytes()).await;
            }
        });
    }

    fn call(n: usize) -> Request {
        Request { service: "hub".into(), task_id: format!("call-{n}"), body: serde_json::json!(n) }
    }

    fn dialed(mesh: &MeshTransport) -> usize {
        mesh.calls.dialed.load(Ordering::Relaxed)
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
    }

    #[tokio::test]
    async fn twenty_calls_share_one_connection() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let key = iroh::SecretKey::generate();
        std::fs::write(dir.path().join("client"), key.to_bytes())?;
        let calls = Arc::new(AtomicUsize::new(0));
        counting(UnixListener::bind(dir.path().join("hub.sock"))?, calls.clone());
        let server = MeshTransport::start(node(dir.path(), "server", "127.0.0.1:0", key.public(), vec![])).await?;
        let client = MeshTransport::start(node(dir.path(), "client", "127.0.0.1:0", server.node_id(), server.bound_sockets())).await?;
        for n in 0..19 {
            assert_eq!(send(&client, server.node_id(), call(n)).await?, n + 1);
        }
        // A quiet connection proves that the peer is there and stays.
        tokio::time::sleep(FRESH + Duration::from_millis(100)).await;
        assert_eq!(send(&client, server.node_id(), call(19)).await?, 20);
        assert_eq!((calls.load(Ordering::SeqCst), dialed(&client)), (20, 1));
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_call_leaves_no_connection_behind() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let key = iroh::SecretKey::generate();
        std::fs::write(dir.path().join("client"), key.to_bytes())?;
        let server = MeshTransport::start(node(dir.path(), "server", "127.0.0.1:0", key.public(), vec![])).await?;
        let client = MeshTransport::start(node(dir.path(), "client", "127.0.0.1:0", server.node_id(), server.bound_sockets())).await?;
        assert!(send(&client, server.node_id(), call(0)).await.is_err(), "nothing listens yet");
        assert!(client.calls.get(server.node_id()).is_none());
        counting(UnixListener::bind(dir.path().join("hub.sock"))?, Default::default());
        assert_eq!(send(&client, server.node_id(), call(1)).await?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn calls_pass_while_command_streams_fill_their_connection() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let key = iroh::SecretKey::generate();
        std::fs::write(dir.path().join("client"), key.to_bytes())?;
        counting(UnixListener::bind(dir.path().join("hub.sock"))?, Default::default());
        let commands = UnixListener::bind(dir.path().join("commands.sock"))?;
        let server = MeshTransport::start(Config { max_streams: 1, stream_services: [("commands".into(), dir.path().join("commands.sock"))].into(),
            ..node(dir.path(), "server", "127.0.0.1:0", key.public(), vec![]) }).await?;
        let client = MeshTransport::start(node(dir.path(), "client", "127.0.0.1:0", server.node_id(), server.bound_sockets())).await?;
        let peer = server.node_id();
        let _command = client.open_service(peer, "commands", FRESH).await?;
        let _local = commands.accept().await?;
        // Everything the peer lets this connection open.
        let busy = client.streams.get(peer).unwrap();
        let mut held = vec![];
        while let Ok(stream) = timeout(PROOF, busy.open_bi()).await { held.push(stream?); }
        assert!(held.len() > 30);
        assert_eq!(send(&client, peer, call(0)).await?, 1);
        Ok(())
    }

    /// A node taken off the roster is neither asked nor answered over the
    /// connection that was open before.
    #[tokio::test]
    async fn a_removed_member_loses_the_open_connection() -> Result<()> {
        use crate::roster::SignedRoster;
        let dir = tempfile::tempdir()?;
        let ids = ["client", "server"].map(|name| {
            let key = iroh::SecretKey::generate();
            std::fs::write(dir.path().join(name), key.to_bytes()).unwrap();
            key.public()
        });
        counting(UnixListener::bind(dir.path().join("hub.sock"))?, Default::default());
        let domain = ed25519_dalek::SigningKey::from_bytes(&[7; 32]);
        let publish = |name: &str, serial: u64, members: &[EndpointId], addresses: &[std::net::SocketAddr]| -> Result<()> {
            let nodes: Vec<_> = members.iter().map(|id| serde_json::json!({"name": id, "node_id": id, "priority": 1,
                "roles": ["candidate"], "addrs_hint": if *id == ids[1] { addresses } else { &[] }})).collect();
            let now = crate::roster::unix_seconds();
            let signed = SignedRoster::sign(serde_json::json!({"format": crate::roster::FORMAT, "domain_id": "test",
                "serial": serial, "issued_at": now, "expires_at": now + 3600, "max_staleness": 3600,
                "revoked_nodes": [], "relays": [], "nodes": nodes}), &domain)?;
            let next = dir.path().join("next");
            std::fs::write(&next, serde_json::to_vec(&signed)?)?;
            Ok(std::fs::rename(next, dir.path().join(format!("{name}.roster")))?)
        };
        let member = |name: &str| Config {
            domain_pubkey: Some(data_encoding::HEXLOWER.encode(domain.verifying_key().as_bytes())),
            roster_file: Some(dir.path().join(format!("{name}.roster"))),
            roster_cache: Some(dir.path().join(format!("{name}.cache"))),
            peers: vec![],
            ..node(dir.path(), name, "127.0.0.1:0", ids[0], vec![])
        };
        publish("server", 1, &ids, &[])?;
        let server = MeshTransport::start(member("server")).await?;
        publish("client", 1, &ids, &server.bound_sockets())?;
        let client = MeshTransport::start(member("client")).await?;
        assert_eq!(send(&client, ids[1], call(0)).await?, 1);
        let conn = client.calls.get(ids[1]).unwrap();
        publish("server", 2, &ids[1..], &[])?;
        timeout(Duration::from_secs(5), conn.closed()).await?;
        assert!(send(&client, ids[1], call(1)).await.is_err(), "the server no longer knows the caller");
        publish("client", 2, &ids[..1], &[])?;
        timeout(Duration::from_secs(5), async { while client.peer_ids().contains(&ids[1]) { tokio::time::sleep(PROOF / 10).await } }).await?;
        assert!(client.answering(ids[1], Instant::now() + FRESH).await.is_err());
        Ok(())
    }

    /// The peer dies without a goodbye and is back on the same port: the old
    /// connection looks open and answers nothing. The call runs once.
    #[test]
    fn a_call_reaches_a_peer_that_restarted_silently() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (here, first, second) = (runtime(), runtime(), runtime());
        let key = iroh::SecretKey::generate();
        std::fs::write(dir.path().join("client"), key.to_bytes())?;
        let calls = Arc::new(AtomicUsize::new(0));
        {
            let _in = here.enter();
            counting(UnixListener::bind(dir.path().join("hub.sock"))?, calls.clone());
        }
        let server = first.block_on(MeshTransport::start(node(dir.path(), "server", "127.0.0.1:0", key.public(), vec![])))?;
        let (peer, addresses) = (server.node_id(), server.bound_sockets());
        let client = here.block_on(MeshTransport::start(node(dir.path(), "client", "127.0.0.1:0", peer, addresses.clone())))?;
        here.block_on(send(&client, peer, call(0)))?;
        first.shutdown_timeout(Duration::from_secs(5)); // kills its tasks before any goodbye
        drop(server);
        let _back = second.block_on(MeshTransport::start(node(dir.path(), "server", &addresses[0].to_string(), key.public(), vec![])))?;
        std::thread::sleep(FRESH);
        assert!(client.calls.get(peer).is_some(), "the old connection is still cached");
        let asked = Instant::now();
        assert_eq!(here.block_on(send(&client, peer, call(1)))?, 2);
        assert!(asked.elapsed() < Duration::from_secs(2), "took {:?}", asked.elapsed());
        assert_eq!((calls.load(Ordering::SeqCst), dialed(&client)), (2, 2));
        Ok(())
    }
}
