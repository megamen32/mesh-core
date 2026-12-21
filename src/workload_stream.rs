//! Bounded streaming to operator-declared local workload sockets.
use crate::iroh_transport::{MeshTransport, WORKLOAD_STREAM};
use anyhow::{ensure, Context, Result};
use iroh::{endpoint::{Connection, RecvStream, SendStream}, EndpointId};
use serde::{Deserialize, Serialize};
use std::{collections::{BTreeMap, BTreeSet}, path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::UnixStream, time::{timeout, timeout_at, Instant}};

const MAX_REQUEST: usize = 8 * 1024 * 1024;
const MAX_RESPONSE: usize = 32 * 1024 * 1024;
const LIMIT: Duration = Duration::from_secs(60);

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Service {
    pub socket: PathBuf,
    pub bindings: Vec<Binding>,
    #[serde(default)]
    pub cache: Option<CacheConfig>,
    /// Trusted operator setting; never copied from a client request.
    #[serde(default)]
    pub external_authority: Option<String>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheConfig {
    pub manifest_json: String,
    pub trusted_images: BTreeSet<String>,
    pub tenants: BTreeMap<String, String>,
    pub root: PathBuf,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding { pub method: String, pub path: String }

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request { pub class: String, pub method: String, pub path: String, pub content_type: String, pub body: Vec<u8> }

fn validate(r: &Request) -> Result<()> {
    ensure!(!r.class.is_empty() && r.class.len() <= 256, "invalid class");
    ensure!(matches!(r.method.as_str(), "GET" | "POST" | "PUT" | "DELETE" | "PATCH"), "invalid method");
    ensure!(r.path.starts_with('/') && !r.path.starts_with("//") && !r.path.contains('#') && r.path.len() <= 1024 && !r.path.bytes().any(|c| c.is_ascii_control() || c == b' ' || c == b'\\'), "invalid path");
    ensure!(r.content_type.len() <= 1024 && !r.content_type.bytes().any(|c| c.is_ascii_control()), "invalid content type");
    ensure!(r.body.len() <= MAX_REQUEST / 4, "request too large");
    Ok(())
}

#[derive(Clone)]
struct CacheRequest {
    config: CacheConfig,
    manifest: crate::workload::Manifest,
    access: crate::workload::CacheAccess,
    tenant: String,
    input: serde_json::Value,
}

fn cache_request(config: &CacheConfig, peer: EndpointId, request: &Request) -> Option<CacheRequest> {
    if !request.content_type.to_ascii_lowercase().starts_with("application/json") { return None; }
    let tenant = config.tenants.get(&peer.to_string())?.clone();
    let manifest = crate::workload::parse_manifest(config.manifest_json.as_bytes(), &crate::workload::Policy { trusted_images:config.trusted_images.clone() }).ok()?;
    if manifest.class != request.class { return None; }
    let binding = manifest.api.bindings.iter().find(|b| b.method == request.method && crate::workload::binding_matches(&b.path, &request.path))?;
    let operation_id = binding.operation_id.clone()?;
    let input: serde_json::Value = serde_json::from_slice(&request.body).ok()?;
    let streaming = match input.get("stream") { None | Some(serde_json::Value::Bool(false)) => false, _ => true };
    let access = crate::workload::CacheAccess { method:request.method.clone(), path:request.path.clone(), operation_id, authorized:true, streaming, state_dependent:binding.state_dependent, complete:true };
    Some(CacheRequest { config:config.clone(), manifest, access, tenant, input })
}

fn now_ms() -> u64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis().min(u64::MAX as u128) as u64 }

fn complete_cacheable_response(bytes: &[u8]) -> bool {
    let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") else { return false; };
    let Ok(header) = std::str::from_utf8(&bytes[..end]) else { return false; };
    let mut lines = header.split("\r\n");
    if !matches!(lines.next().and_then(|line| line.split_whitespace().nth(1)), Some("200")) { return false; }
    let mut length = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else { return false; };
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim().to_ascii_lowercase();
        if name == "transfer-encoding" || name == "set-cookie" || (name == "content-type" && value.starts_with("text/event-stream")) || (name == "cache-control" && (value.contains("no-store") || value.contains("private"))) { return false; }
        if name == "content-length" {
            if length.is_some() { return false; }
            length = value.parse::<usize>().ok();
            if length.is_none() { return false; }
        }
    }
    length == Some(bytes.len().saturating_sub(end + 4))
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
    ensure!(request.method == "GET" || mesh.writer_allowed(mesh.node_id()), "new writer in limited mode");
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

pub(crate) async fn serve(peer: EndpointId, peers: &BTreeSet<EndpointId>, writers: &BTreeSet<EndpointId>, services: &BTreeMap<String, Service>, mut send: SendStream, mut recv: RecvStream) -> Result<()> {
    ensure!(peers.contains(&peer), "unlisted workload caller");
    timeout(LIMIT, async {
        let bytes = recv.read_to_end(MAX_REQUEST).await?;
        let request: Request = serde_json::from_slice(&bytes)?;
        validate(&request)?;
        let service = services.get(&request.class).context("unconfigured workload")?;
        ensure!(request.method == "GET" || writers.contains(&peer), "new writer in limited mode");
        ensure!(service.bindings.iter().any(|b| b.method == request.method && crate::workload::binding_matches(&b.path, &request.path)), "undeclared operation");
        let forwarded = if let Some(authority) = &service.external_authority {
            ensure!(authority.len() <= 255 && !authority.contains('@') && authority.is_ascii(), "invalid configured authority");
            let parsed: http::uri::Authority = authority.parse()?;
            ensure!(!parsed.host().is_empty(), "invalid configured authority");
            format!("X-Forwarded-Host: {authority}\r\n")
        } else { String::new() };
        let cache = service.cache.as_ref().and_then(|config| cache_request(config, peer, &request));
        if let Some(cache) = cache.clone() {
            let hit = tokio::task::spawn_blocking(move || {
                crate::workload_cache::Cache::open(&cache.config.root)?.get(&cache.manifest, &cache.access, &cache.tenant, &cache.input, &serde_json::json!({}), now_ms())
            }).await.ok().and_then(Result::ok).flatten();
            if let Some(bytes) = hit { send.write_all(&bytes).await?; send.finish()?; return Ok(()); }
        }
        let mut socket = UnixStream::connect(&service.socket).await?;
        let head = format!("{} {} HTTP/1.1\r\nHost: workload\r\n{forwarded}Content-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", request.method, request.path, request.content_type, request.body.len());
        socket.write_all(head.as_bytes()).await?;
        socket.write_all(&request.body).await?;
        let mut total = 0usize;
        let mut cache_bytes = cache.as_ref().map(|_| Vec::new());
        let mut chunk = [0; 8192];
        loop {
            let n = socket.read(&mut chunk).await?;
            if n == 0 { break; }
            total = total.checked_add(n).context("response overflow")?;
            ensure!(total <= MAX_RESPONSE, "response too large");
            send.write_all(&chunk[..n]).await?;
            if let Some(bytes) = &mut cache_bytes {
                if bytes.len() + n <= 4 * 1024 * 1024 { bytes.extend_from_slice(&chunk[..n]); } else { cache_bytes = None; }
            }
        }
        if let (Some(cache), Some(bytes)) = (cache, cache_bytes) {
            if complete_cacheable_response(&bytes) {
                let _ = tokio::task::spawn_blocking(move || {
                    crate::workload_cache::Cache::open(&cache.config.root)?.put(&cache.manifest, &cache.access, &cache.tenant, &cache.input, &serde_json::json!({}), &bytes, now_ms())
                }).await;
            }
        }
        send.finish()?;
        Ok::<_, anyhow::Error>(())
    }).await?
}
