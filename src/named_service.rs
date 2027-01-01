//! RPC stream kind 2. Applications own their durable idempotency receipts.
use crate::iroh_transport::{MeshTransport, RPC};
use crate::pairing::{Direction, Pairs, HANDSHAKE};
use anyhow::{ensure, Context, Result};
use iroh::EndpointId;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub const LIMIT: usize = 128 * 1024;
pub const DEADLINE: Duration = Duration::from_secs(3);

#[derive(Serialize, Deserialize)]
pub struct Request {
    pub service: String,
    #[serde(default)]
    pub task_id: String,
    pub body: Value,
}

impl Request {
    /// Whether the call may stop when nobody waits for its answer. A pairing
    /// ticket is spent once claimed, so that exchange runs to its end.
    pub fn abandonable(&self) -> bool {
        self.service != HANDSHAKE
    }
}

pub struct Services {
    paths: BTreeMap<String, PathBuf>,
    live: BTreeSet<String>,
    pairs: Arc<Pairs>,
    receipts: Mutex<VecDeque<Receipt>>,
}

// One slot per sender, service and key. Pending calls share the same response.
struct Receipt {
    sender: EndpointId,
    service: String,
    task_id: String,
    digest: [u8; 32],
    reply: Arc<tokio::sync::OnceCell<Vec<u8>>>,
}

impl Services {
    pub(crate) fn new(paths: BTreeMap<String, PathBuf>, live: BTreeSet<String>, pairs: Arc<Pairs>) -> Self {
        Self {
            paths,
            live,
            pairs,
            receipts: Default::default(),
        }
    }

    pub(crate) fn admits_external(&self, peer: EndpointId) -> bool {
        self.pairs.admits(peer)
    }

    pub(crate) async fn serve_external(self: Arc<Self>, conn: iroh::endpoint::Connection) -> Result<()> {
        let peer = conn.remote_id();
        ensure!(self.pairs.admits(peer), "unlisted peer");
        while let Ok((mut tx, mut rx)) = conn.accept_bi().await {
            ensure!(self.pairs.admits(peer), "unlisted stream");
            let services = self.clone();
            tokio::spawn(async move {
                tokio::time::timeout(DEADLINE, async {
                    ensure!(rx.read_u8().await? == RPC, "expected named RPC");
                    let bytes = rx.read_to_end(LIMIT).await?;
                    let reply = services.call(peer, true, &bytes).await?;
                    services.pairs.check(peer)?;
                    tx.write_all(&reply).await?;
                    tx.finish()?;
                    Ok::<_, anyhow::Error>(())
                }).await?
            });
        }
        Ok(())
    }

    pub(crate) async fn call(&self, sender: EndpointId, external: bool, bytes: &[u8]) -> Result<Vec<u8>> {
        let request: Request = serde_json::from_slice(bytes)?;
        ensure!(
            !request.task_id.is_empty() && request.task_id.len() <= 256,
            "invalid task_id"
        );
        if external && request.service != HANDSHAKE {
            self.pairs.route(sender, &request.service, Direction::Inbound)?;
        }
        let path = self
            .paths
            .get(&request.service)
            .context("unknown service")?;
        // Pairing has its own durable one-use reservation. Never cache a ticket
        // or let a prior RPC receipt stand in for the live pairing listener.
        if request.service == HANDSHAKE {
            let matched = self.pairs.claim(sender, &request.body, Direction::Inbound)?;
            let reply = forward(path, sender, &request).await?;
            self.pairs.finish(matched, &serde_json::from_slice(&reply)?)?;
            return Ok(reply);
        }
        // Only the receiver can reauthorize a retry and compare decrypted commands.
        if self.live.contains(&request.service) || path.ends_with("direct-mcp/service.sock") {
            let reply = forward(path, sender, &request).await?;
            if external {
                self.pairs.route(sender, &request.service, Direction::Inbound)?;
            }
            return Ok(reply);
        }
        use sha2::{Digest, Sha256};
        let digest: [u8; 32] = Sha256::digest(serde_json::to_vec(&request.body)?).into();
        let cell = {
            let mut receipts = self.receipts.lock().unwrap();
            if let Some(i) = receipts.iter().position(|r| {
                (r.sender, &r.service, &r.task_id) == (sender, &request.service, &request.task_id)
            }) {
                ensure!(receipts[i].digest == digest, "task_id collision");
                let receipt = receipts.remove(i).unwrap();
                let cell = receipt.reply.clone();
                receipts.push_back(receipt);
                cell
            } else {
                if receipts.len() == 32 {
                    let i = receipts
                        .iter()
                        .position(|r| Arc::strong_count(&r.reply) == 1)
                        .context("services busy")?;
                    receipts.remove(i);
                }
                let cell = Arc::new(tokio::sync::OnceCell::new());
                receipts.push_back(Receipt {
                    sender,
                    service: request.service.clone(),
                    task_id: request.task_id.clone(),
                    digest,
                    reply: cell.clone(),
                });
                cell
            }
        };
        let reply = cell.get_or_try_init(|| forward(path, sender, &request)).await?;
        if external {
            self.pairs.route(sender, &request.service, Direction::Inbound)?;
        }
        Ok(reply.clone())
    }
}

#[cfg(unix)]
async fn forward(path: &std::path::Path, sender: EndpointId, request: &Request) -> Result<Vec<u8>> {
    let mut stream = tokio::net::UnixStream::connect(path).await?;
    let envelope = serde_json::json!({"peer":sender,"task_id":request.task_id,"body":request.body});
    stream.write_all(&serde_json::to_vec(&envelope)?).await?;
    stream.shutdown().await?;
    let mut reply = Vec::new();
    stream
        .take(LIMIT as u64 + 1)
        .read_to_end(&mut reply)
        .await?;
    ensure!(reply.len() <= LIMIT, "reply too large");
    serde_json::from_slice::<Value>(&reply)?;
    Ok(reply)
}

#[cfg(not(unix))]
async fn forward(_: &std::path::Path, _: EndpointId, _: &Request) -> Result<Vec<u8>> {
    anyhow::bail!("Unix service socket unavailable")
}

pub async fn send(mesh: &MeshTransport, peer: EndpointId, mut req: Request) -> Result<Value> {
    ensure!(mesh.writer_allowed(mesh.node_id()), "new RPC caller in limited mode");
    if req.task_id.is_empty() {
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(serde_json::to_vec(&req.body)?);
        req.task_id = format!("body-{}", data_encoding::HEXLOWER.encode(&digest));
    }
    let bytes = serde_json::to_vec(&req)?;
    ensure!(bytes.len() <= LIMIT, "request too large");
    let matched = if req.service == HANDSHAKE {
        Some(mesh.pairs.claim(peer, &req.body, Direction::Outbound)?)
    } else { None };
    let external = !mesh.peer_ids().contains(&peer);
    let deadline = tokio::time::Instant::now() + DEADLINE;
    if matched.is_none() && !external {
        let conn = mesh.answering(peer, deadline).await?;
        let reply = async {
            let stream = conn.open_bi().await?;
            ask(stream, &bytes).await
        };
        let reply = tokio::time::timeout_at(deadline, reply).await.map_err(Into::into).and_then(|r| r);
        match &reply {
            Ok(_) => mesh.calls.heard(peer, &conn),
            // The peer may have accepted it before its roster named this node,
            // and it treats a connection for good as it did at the start.
            Err(_) => mesh.calls.forget(peer, &conn),
        }
        return reply;
    }
    tokio::time::timeout_at(deadline, async {
        let Some(pair) = matched else {
            let route = mesh.pairs.route(peer, &req.service, Direction::Outbound)?;
            let conn = mesh.connect_pair(peer, &route.addrs_hint).await?;
            let stream = conn.open_bi().await?;
            mesh.pairs.route(peer, &req.service, Direction::Outbound)?;
            let reply = ask(stream, &bytes).await?;
            mesh.pairs.route(peer, &req.service, Direction::Outbound)?;
            return Ok(reply);
        };
        let conn = mesh.connect_pair(peer, &pair.route.addrs_hint).await?;
        let stream = conn.open_bi().await?;
        mesh.pairs.active(&pair)?;
        let reply = ask(stream, &bytes).await?;
        mesh.pairs.finish(pair, &reply)?;
        Ok(reply)
    })
    .await?
}

/// One call over a stream of its own. An error leaves its outcome unknown.
async fn ask((mut tx, mut rx): (iroh::endpoint::SendStream, iroh::endpoint::RecvStream), request: &[u8]) -> Result<Value> {
    tx.write_u8(RPC).await?;
    tx.write_all(request).await?;
    tx.finish()?;
    Ok(serde_json::from_slice(&rx.read_to_end(LIMIT).await?)?)
}
