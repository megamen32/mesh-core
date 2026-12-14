//! Bounded streaming to operator-declared local workload sockets.
use crate::iroh_transport::{MeshTransport, WORKLOAD_STREAM};
use anyhow::{ensure, Context, Result};
use iroh::{endpoint::{Connection, RecvStream, SendStream}, EndpointId};
use serde::{Deserialize, Serialize};
use std::{collections::{BTreeMap, BTreeSet}, path::PathBuf, time::Duration};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::UnixStream, time::{timeout, timeout_at, Instant}};

const MAX_REQUEST: usize = 8 * 1024 * 1024;
const MAX_RESPONSE: usize = 32 * 1024 * 1024;
const LIMIT: Duration = Duration::from_secs(60);

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Service { pub socket: PathBuf, pub bindings: Vec<Binding> }

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding { pub method: String, pub path: String }

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request { pub class: String, pub method: String, pub path: String, pub content_type: String, pub body: Vec<u8> }

fn validate(r: &Request) -> Result<()> {
    ensure!(!r.class.is_empty() && r.class.len() <= 256, "invalid class");
    ensure!(matches!(r.method.as_str(), "GET" | "POST" | "PUT" | "DELETE" | "PATCH"), "invalid method");
    ensure!(r.path.starts_with('/') && !r.path.starts_with("//") && r.path.len() <= 1024 && !r.path.bytes().any(|c| c.is_ascii_control() || c == b' ' || c == b'\\'), "invalid path");
    ensure!(r.content_type.len() <= 1024 && !r.content_type.bytes().any(|c| c.is_ascii_control()), "invalid content type");
    ensure!(r.body.len() <= MAX_REQUEST / 4, "request too large");
    Ok(())
}

pub struct Response { _connection: Connection, recv: RecvStream, total: usize, deadline: Instant }
impl Response {
    /// Once the request has been sent, any error is ambiguous; no retry is attempted.
    pub async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>> {
        let mut bytes = vec![0; 8192];
        let Some(n) = timeout_at(self.deadline, self.recv.read(&mut bytes)).await?? else { return Ok(None); };
        self.total = self.total.checked_add(n).context("response overflow")?;
        ensure!(self.total <= MAX_RESPONSE, "response too large");
        bytes.truncate(n);
        Ok(Some(bytes))
    }
}

pub async fn open(mesh: &MeshTransport, node: EndpointId, request: Request) -> Result<Response> {
    validate(&request)?;
    ensure!(mesh.peer_ids().contains(&node), "unlisted workload peer");
    let bytes = serde_json::to_vec(&request)?;
    ensure!(bytes.len() <= MAX_REQUEST, "request too large");
    let deadline = Instant::now() + LIMIT;
    let (connection, recv) = timeout_at(deadline, async {
        let connection = mesh.connect(node, &[]).await?;
        let (mut send, recv) = connection.open_bi().await?;
        send.write_u8(WORKLOAD_STREAM).await?;
        send.write_all(&bytes).await?;
        send.finish()?;
        Ok::<_, anyhow::Error>((connection, recv))
    }).await??;
    Ok(Response { _connection: connection, recv, total: 0, deadline })
}

pub(crate) async fn serve(peer: EndpointId, peers: &BTreeSet<EndpointId>, services: &BTreeMap<String, Service>, mut send: SendStream, mut recv: RecvStream) -> Result<()> {
    ensure!(peers.contains(&peer), "unlisted workload caller");
    timeout(LIMIT, async {
        let bytes = recv.read_to_end(MAX_REQUEST).await?;
        let request: Request = serde_json::from_slice(&bytes)?;
        validate(&request)?;
        let service = services.get(&request.class).context("unconfigured workload")?;
        ensure!(service.bindings.iter().any(|b| b.method == request.method && b.path == request.path), "undeclared operation");
        let mut socket = UnixStream::connect(&service.socket).await?;
        let head = format!("{} {} HTTP/1.1\r\nHost: workload\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", request.method, request.path, request.content_type, request.body.len());
        socket.write_all(head.as_bytes()).await?;
        socket.write_all(&request.body).await?;
        let mut total = 0usize;
        let mut chunk = [0; 8192];
        loop {
            let n = socket.read(&mut chunk).await?;
            if n == 0 { break; }
            total = total.checked_add(n).context("response overflow")?;
            ensure!(total <= MAX_RESPONSE, "response too large");
            send.write_all(&chunk[..n]).await?;
        }
        send.finish()?;
        Ok::<_, anyhow::Error>(())
    }).await?
}
