//! Byte streams (kind 7) to a named local service of a roster peer.
//!
//! One iroh connection per peer carries every stream, so iroh can move them
//! between the direct path and the relay. The opener learns before its first
//! byte whether the peer accepted the stream; nothing here is ever retried
//! after that point.
use crate::iroh_transport::{MeshTransport, SERVICE_STREAM};
use anyhow::{ensure, Context, Result};
use iroh::{
    endpoint::{Connection, RecvStream, SendStream},
    EndpointId, TransportAddr,
};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{copy_bidirectional_with_sizes, AsyncReadExt, AsyncWriteExt, Join},
    net::UnixStream,
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{timeout_at, Instant},
};

pub const BUFFER: usize = 32 * 1024;
const NAME_LIMIT: usize = 128;
const ACCEPTED: u8 = 1;
const ADMISSION: Duration = Duration::from_secs(3);
/// Streams a daemon carries at once, counted separately for each direction.
pub const MAX_STREAMS: usize = 512;

#[derive(serde::Serialize, serde::Deserialize)]
pub struct Entry {
    pub site: String,
    pub client: Option<std::net::SocketAddr>,
}
/// How long an idle connection may take to prove that its peer still answers.
const REUSE: Duration = Duration::from_millis(1200);
/// Readiness probes a daemon answers at once, as many as one entry may send.
/// They have slots of their own: a node full of clients is still ready.
pub(crate) const MAX_PROBES: usize = 64;

pub type ServiceStream = Join<RecvStream, SendStream>;

/// The path iroh currently selects for service streams to one peer.
#[derive(Clone, Debug, serde::Serialize)]
pub struct ServicePath {
    pub kind: &'static str,
    pub remote: String,
    pub rtt_ms: u64,
}

/// The latest connection to each peer. Streams keep their own handle, so a
/// replaced connection closes when its last stream ends.
#[derive(Default)]
pub(crate) struct Connections {
    latest: Mutex<BTreeMap<EndpointId, Connection>>,
    /// One dial at a time per peer: simultaneous streams wait and share it.
    dialing: Mutex<BTreeMap<EndpointId, Arc<tokio::sync::Mutex<()>>>>,
    #[cfg(test)]
    dialed: std::sync::atomic::AtomicUsize,
}

impl Connections {
    fn get(&self, peer: EndpointId) -> Option<Connection> {
        self.latest.lock().unwrap().get(&peer).filter(|c| c.close_reason().is_none()).cloned()
    }
    fn put(&self, peer: EndpointId, conn: Connection) {
        self.latest.lock().unwrap().insert(peer, conn);
        #[cfg(test)]
        self.dialed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    fn forget(&self, peer: EndpointId, conn: &Connection) {
        let mut latest = self.latest.lock().unwrap();
        if latest.get(&peer).is_some_and(|c| c.stable_id() == conn.stable_id()) {
            latest.remove(&peer);
        }
    }
    fn dial(&self, peer: EndpointId) -> Arc<tokio::sync::Mutex<()>> {
        self.dialing.lock().unwrap().entry(peer).or_default().clone()
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= NAME_LIMIT && name.bytes().all(|c| c.is_ascii_graphic() && c != b'"' && c != b'\\')
}

fn describe(conn: &Connection) -> Option<ServicePath> {
    let paths = conn.paths();
    let path = paths.iter().find(|p| p.is_selected())?;
    let kind = match path.remote_addr() {
        TransportAddr::Relay(_) => "relay",
        TransportAddr::Ip(_) => "direct",
        _ => "other",
    };
    let remote = match path.remote_addr() {
        TransportAddr::Relay(url) => url.to_string(),
        TransportAddr::Ip(addr) => addr.to_string(),
        _ => String::new(),
    };
    Some(ServicePath { kind, remote, rtt_ms: path.rtt().as_millis() as u64 })
}

async fn offer(conn: &Connection, service: &str, entry: Option<&Entry>) -> Result<Option<ServiceStream>> {
    let (mut send, mut recv) = conn.open_bi().await?;
    send.write_u8(if entry.is_some() { crate::iroh_transport::ENTRY_STREAM } else { SERVICE_STREAM }).await?;
    send.write_u8(service.len() as u8).await?;
    send.write_all(service.as_bytes()).await?;
    if let Some(entry) = entry {
        let data = serde_json::to_vec(entry)?;
        ensure!(data.len() <= 512, "entry metadata too long");
        send.write_u16(data.len() as u16).await?;
        send.write_all(&data).await?;
    }
    // An older daemon drops an unknown kind; a refusal is an explicit byte.
    Ok((recv.read_u8().await? == ACCEPTED).then(|| tokio::io::join(recv, send)))
}

impl MeshTransport {
    /// Opens a stream within `budget`. An error means that no byte of the
    /// caller's data was sent, so the caller may use another route.
    pub async fn open_service(&self, peer: EndpointId, service: &str, budget: Duration) -> Result<ServiceStream> {
        self.open_with_entry(peer, service, budget, None).await
    }

    pub async fn open_with_entry(&self, peer: EndpointId, service: &str, budget: Duration, entry: Option<&Entry>) -> Result<ServiceStream> {
        ensure!(valid_name(service), "invalid service name");
        ensure!(peer != self.node_id() && self.peer_ids().contains(&peer), "unlisted service peer");
        ensure!(self.writer_allowed(self.node_id()), "new service caller in limited mode");
        let deadline = Instant::now() + budget;
        let cached = self.service_connections.get(peer);
        if let Some(conn) = &cached {
            // A quiet connection may belong to a peer that has restarted.
            // A probe waits for the application too, so it gets the whole budget;
            // the next one dials if this connection turns out to be dead.
            let probe = entry.is_some_and(|e| e.client.is_none());
            let until = if probe { deadline } else { deadline.min(Instant::now() + REUSE) };
            match timeout_at(until, offer(conn, service, entry)).await {
                Ok(Ok(Some(stream))) => return Ok(stream),
                Ok(Ok(None)) => anyhow::bail!("peer refused the service"),
                _ if probe => self.service_connections.forget(peer, conn),
                _ => {}
            }
        }
        let dial = self.service_connections.dial(peer);
        let dialing = timeout_at(deadline, dial.lock()).await?;
        // Another request may have replaced the connection during the wait.
        let replaced = self.service_connections.get(peer)
            .filter(|conn| cached.as_ref().is_none_or(|old| old.stable_id() != conn.stable_id()));
        let conn = match replaced {
            Some(conn) => conn,
            None => {
                let conn = timeout_at(deadline, self.connect(peer, &[])).await??;
                self.service_connections.put(peer, conn.clone());
                conn
            }
        };
        drop(dialing);
        timeout_at(deadline, offer(&conn, service, entry)).await??.context("peer refused the service")
    }

    /// Reports the selected path without opening anything.
    pub fn service_path(&self, peer: EndpointId) -> Option<ServicePath> {
        describe(&self.service_connections.get(peer)?)
    }
}

async fn admit(peer: EndpointId, offered: &Offered, recv: &mut RecvStream, entry: bool) -> Result<(UnixStream, OwnedSemaphorePermit)> {
    let mut name = vec![0; recv.read_u8().await? as usize];
    recv.read_exact(&mut name).await?;
    let name = std::str::from_utf8(&name)?;
    ensure!(valid_name(name), "invalid service name");
    let path: &Path = offered.services.get(name).context("unknown stream service")?;
    let mut header = serde_json::json!({"peer": peer, "service": name});
    if entry {
        let size = recv.read_u16().await? as usize;
        ensure!(size <= 512, "entry metadata too long");
        let mut data = vec![0; size];
        recv.read_exact(&mut data).await?;
        let meta: Entry = serde_json::from_slice(&data)?;
        header["site"] = meta.site.into();
        header["client"] = serde_json::json!(meta.client);
        header["probe"] = meta.client.is_none().into();
    }
    let slots = if header["probe"] == true { &offered.probes } else { &offered.slots };
    let slot = slots.clone().try_acquire_owned()?;
    let mut local = UnixStream::connect(path).await?;
    let mut preface = serde_json::to_vec(&header)?;
    preface.push(b'\n');
    local.write_all(&preface).await?;
    if header["probe"] == true {
        let mut ack = [0; 3];
        local.read_exact(&mut ack).await?;
        ensure!(&ack == b"OK\n", "application unavailable");
    }
    Ok((local, slot))
}

/// Services offered to roster peers and the slots their streams share.
#[derive(Clone)]
pub(crate) struct Offered {
    services: Arc<BTreeMap<String, PathBuf>>,
    slots: Arc<Semaphore>,
    probes: Arc<Semaphore>,
}

impl Offered {
    pub(crate) fn new(services: BTreeMap<String, PathBuf>, limit: usize) -> Self {
        Self { services: Arc::new(services), slots: Arc::new(Semaphore::new(limit)), probes: Arc::new(Semaphore::new(MAX_PROBES)) }
    }
}

pub(crate) async fn serve(peer: EndpointId, offered: Offered, mut send: SendStream, mut recv: RecvStream, entry: bool) -> Result<()> {
    // The slot is held until the stream ends, so peers together cannot exhaust sockets.
    let admitted = timeout_at(Instant::now() + ADMISSION, admit(peer, &offered, &mut recv, entry)).await.ok().and_then(Result::ok);
    let Some((local, _slot)) = admitted else {
        send.write_u8(0).await?;
        send.finish()?;
        return Ok(());
    };
    send.write_u8(ACCEPTED).await?;
    relay(local, tokio::io::join(recv, send)).await
}

/// Copies both directions with half-close until each side has finished.
pub async fn relay(mut local: UnixStream, mut remote: ServiceStream) -> Result<()> {
    copy_bidirectional_with_sizes(&mut local, &mut remote, BUFFER, BUFFER).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iroh_transport::{Config, Peer};

    fn local(dir: &Path, name: &str) -> Config {
        Config { key_path: Some(dir.join(name)), use_n0_public_relays: false,
            bind_addr: Some("127.0.0.1:0".parse().unwrap()), ..Config::default() }
    }

    #[tokio::test]
    async fn simultaneous_first_streams_share_one_connection() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let key = iroh::SecretKey::generate();
        std::fs::write(dir.path().join("client"), key.to_bytes())?;
        let socket = dir.path().join("hub.sock");
        let _listener = tokio::net::UnixListener::bind(&socket)?;
        let server = MeshTransport::start(Config {
            stream_services: [("hub".into(), socket)].into(),
            peers: vec![Peer { node_id: key.public(), addresses: vec![], relay_url: None }],
            ..local(dir.path(), "server")
        }).await?;
        let client = Arc::new(MeshTransport::start(Config {
            peers: vec![Peer { node_id: server.node_id(), addresses: server.bound_sockets(), relay_url: None }],
            ..local(dir.path(), "client")
        }).await?);
        let peer = server.node_id();
        let opening: Vec<_> = (0..8).map(|_| {
            let client = client.clone();
            tokio::spawn(async move { client.open_service(peer, "hub", Duration::from_secs(3)).await })
        }).collect();
        let mut streams = vec![];
        for stream in opening { streams.push(stream.await??); }
        assert_eq!(client.service_connections.dialed.load(std::sync::atomic::Ordering::Relaxed), 1);
        Ok(())
    }

    /// A client that knows the server, and the socket the server's service listens on.
    async fn pair(dir: &Path) -> Result<(MeshTransport, MeshTransport, tokio::net::UnixListener)> {
        let key = iroh::SecretKey::generate();
        std::fs::write(dir.join("client"), key.to_bytes())?;
        let listener = tokio::net::UnixListener::bind(dir.join("hub.sock"))?;
        let server = MeshTransport::start(served(dir, key.public(), "127.0.0.1:0")).await?;
        let client = MeshTransport::start(Config {
            peers: vec![Peer { node_id: server.node_id(), addresses: server.bound_sockets(), relay_url: None }],
            ..local(dir, "client")
        }).await?;
        Ok((client, server, listener))
    }

    fn served(dir: &Path, client: EndpointId, bind: &str) -> Config {
        Config { stream_services: [("hub".into(), dir.join("hub.sock"))].into(), max_streams: 4,
            peers: vec![Peer { node_id: client, addresses: vec![], relay_url: None }],
            bind_addr: Some(bind.parse().unwrap()), ..local(dir, "server") }
    }

    #[tokio::test]
    async fn a_probe_waits_for_the_application_on_a_reused_connection() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (client, server, listener) = pair(dir.path()).await?;
        client.open_service(server.node_id(), "hub", Duration::from_secs(3)).await?;
        drop(listener.accept().await?);
        let application = tokio::spawn(async move {
            let (mut local, _) = listener.accept().await?;
            tokio::time::sleep(Duration::from_millis(1500)).await;
            local.write_all(b"OK\n").await
        });
        let entry = Entry { site: "probe.test".into(), client: None };
        client.open_with_entry(server.node_id(), "hub", Duration::from_secs(2), Some(&entry)).await?;
        application.await??;
        assert_eq!(client.service_connections.dialed.load(std::sync::atomic::Ordering::Relaxed), 1);
        Ok(())
    }

    #[tokio::test]
    async fn a_node_full_of_clients_still_answers_probes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (client, server, listener) = pair(dir.path()).await?;
        let peer = server.node_id();
        let mut held = vec![];
        for _ in 0..4 { held.push(client.open_service(peer, "hub", Duration::from_secs(3)).await?); }
        assert!(client.open_service(peer, "hub", Duration::from_secs(3)).await.is_err());
        for _ in &held { std::mem::forget(listener.accept().await?); }
        let application = tokio::spawn(async move { listener.accept().await?.0.write_all(b"OK\n").await });
        let entry = Entry { site: "probe.test".into(), client: None };
        client.open_with_entry(peer, "hub", Duration::from_secs(3), Some(&entry)).await?;
        application.await??;
        Ok(())
    }

    /// The peer dies without a goodbye and is back on the same port, so the old
    /// connection stays open here and answers nothing.
    #[test]
    fn a_stream_reaches_a_peer_that_restarted_silently() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let runtime = || tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build();
        let (here, first, second) = (runtime()?, runtime()?, runtime()?);
        let key = iroh::SecretKey::generate();
        std::fs::write(dir.path().join("client"), key.to_bytes())?;
        let _listener = { let _in = here.enter(); tokio::net::UnixListener::bind(dir.path().join("hub.sock"))? };
        let server = first.block_on(MeshTransport::start(served(dir.path(), key.public(), "127.0.0.1:0")))?;
        let (peer, addresses) = (server.node_id(), server.bound_sockets());
        let client = here.block_on(MeshTransport::start(Config {
            peers: vec![Peer { node_id: peer, addresses: addresses.clone(), relay_url: None }],
            ..local(dir.path(), "client")
        }))?;
        here.block_on(client.open_service(peer, "hub", Duration::from_secs(3)))?;
        first.shutdown_timeout(Duration::from_secs(5)); // kills its tasks before any goodbye
        drop(server);
        let _back = second.block_on(MeshTransport::start(served(dir.path(), key.public(), &addresses[0].to_string())))?;
        assert!(client.service_connections.get(peer).is_some(), "the old connection is still cached");
        here.block_on(client.open_service(peer, "hub", Duration::from_secs(3)))?;
        assert_eq!(client.service_connections.dialed.load(std::sync::atomic::Ordering::Relaxed), 2);
        Ok(())
    }
}
