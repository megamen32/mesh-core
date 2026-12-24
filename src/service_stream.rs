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
    sync::Semaphore,
    time::{timeout_at, Instant},
};

const BUFFER: usize = 32 * 1024;
const NAME_LIMIT: usize = 128;
const ACCEPTED: u8 = 1;
const ADMISSION: Duration = Duration::from_secs(3);
/// Streams a daemon carries at once, counted separately for each direction.
pub const MAX_STREAMS: usize = 128;
/// How long an idle connection may take to prove that its peer still answers.
const REUSE: Duration = Duration::from_millis(1200);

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
pub(crate) struct Connections(Mutex<BTreeMap<EndpointId, Connection>>);

impl Connections {
    fn get(&self, peer: EndpointId) -> Option<Connection> {
        self.0.lock().unwrap().get(&peer).filter(|c| c.close_reason().is_none()).cloned()
    }
    fn put(&self, peer: EndpointId, conn: Connection) {
        self.0.lock().unwrap().insert(peer, conn);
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

async fn offer(conn: &Connection, service: &str) -> Result<Option<ServiceStream>> {
    let (mut send, mut recv) = conn.open_bi().await?;
    send.write_u8(SERVICE_STREAM).await?;
    send.write_u8(service.len() as u8).await?;
    send.write_all(service.as_bytes()).await?;
    // An older daemon drops an unknown kind; a refusal is an explicit byte.
    Ok((recv.read_u8().await? == ACCEPTED).then(|| tokio::io::join(recv, send)))
}

impl MeshTransport {
    /// Opens a stream within `budget`. An error means that no byte of the
    /// caller's data was sent, so the caller may use another route.
    pub async fn open_service(&self, peer: EndpointId, service: &str, budget: Duration) -> Result<ServiceStream> {
        ensure!(valid_name(service), "invalid service name");
        ensure!(peer != self.node_id() && self.peer_ids().contains(&peer), "unlisted service peer");
        ensure!(self.writer_allowed(self.node_id()), "new service caller in limited mode");
        let deadline = Instant::now() + budget;
        if let Some(conn) = self.service_connections.get(peer) {
            // A quiet connection may belong to a peer that has restarted.
            match timeout_at(deadline.min(Instant::now() + REUSE), offer(&conn, service)).await {
                Ok(Ok(Some(stream))) => return Ok(stream),
                Ok(Ok(None)) => anyhow::bail!("peer refused the service"),
                _ => {}
            }
        }
        let conn = timeout_at(deadline, self.connect(peer, &[])).await??;
        self.service_connections.put(peer, conn.clone());
        timeout_at(deadline, offer(&conn, service)).await??.context("peer refused the service")
    }

    /// Reports the selected path without opening anything.
    pub fn service_path(&self, peer: EndpointId) -> Option<ServicePath> {
        describe(&self.service_connections.get(peer)?)
    }
}

async fn admit(peer: EndpointId, services: &BTreeMap<String, PathBuf>, recv: &mut RecvStream) -> Result<UnixStream> {
    let mut name = vec![0; recv.read_u8().await? as usize];
    recv.read_exact(&mut name).await?;
    let name = std::str::from_utf8(&name)?;
    ensure!(valid_name(name), "invalid service name");
    let path: &Path = services.get(name).context("unknown stream service")?;
    let mut local = UnixStream::connect(path).await?;
    let mut preface = serde_json::to_vec(&serde_json::json!({"peer": peer, "service": name}))?;
    preface.push(b'\n');
    local.write_all(&preface).await?;
    Ok(local)
}

/// Services offered to roster peers and the slots their streams share.
#[derive(Clone)]
pub(crate) struct Offered {
    services: Arc<BTreeMap<String, PathBuf>>,
    slots: Arc<Semaphore>,
}

impl Offered {
    pub(crate) fn new(services: BTreeMap<String, PathBuf>) -> Self {
        Self { services: Arc::new(services), slots: Arc::new(Semaphore::new(MAX_STREAMS)) }
    }
}

pub(crate) async fn serve(peer: EndpointId, offered: Offered, mut send: SendStream, mut recv: RecvStream) -> Result<()> {
    // Held until the stream ends, so peers together cannot exhaust sockets.
    let slot = offered.slots.try_acquire();
    let admitted = match &slot {
        Ok(_) => timeout_at(Instant::now() + ADMISSION, admit(peer, &offered.services, &mut recv)).await.ok().and_then(Result::ok),
        Err(_) => None,
    };
    let Some(local) = admitted else {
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
