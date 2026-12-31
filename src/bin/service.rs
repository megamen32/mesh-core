//! One local Rust process for non-Rust consumers. No stdio workers.
//! The authenticated product edge supplies already-authorized topology per call.
//! This endpoint retains no profiles, tokens, session data or request IDs.
use anyhow::{anyhow, Context, Result};
use mesh_core::{request::{normalize_request, HostsInput}, task::{plan_with_health, update_health, AttemptLog, Mode, NodeAttempt, NodeCaps, NodeHealth, Step, TaskSpec as RunTaskSpec}, topology::Topology, topology_cache::TopologySnapshot};
use mesh_core::placement::{place, retry_plan, HopInfo, PlacementNode, TaskSpec};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt}, path::PathBuf, sync::{Arc, Mutex}, time::{Duration, Instant}};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{UnixListener, UnixStream}, sync::{Semaphore, watch}, time::{timeout, timeout_at}};
use mesh_core::iroh_transport::{run_executor, MeshTransport, TaskDispatchError};
use mesh_core::jobs::{order_candidates, Candidate};

const MAX_TASK_RESULT: usize = 32 * 1024 * 1024;
fn default_request_bytes() -> usize { 100 << 20 }

#[derive(Clone, Deserialize, Serialize)]
struct TaskRunRequest { task: RunTaskSpec, input_base64: String, mode: Mode, #[serde(default)] warm_only:bool, #[serde(default)] allowed_nodes:Option<Vec<String>> }
#[derive(Serialize)]
struct TaskRunResponse { status: &'static str, result_base64: String, served_by: String }
#[path = "entry/mod.rs"]
mod entry;
#[path = "service_watch/mod.rs"]
mod service_watch;

#[derive(Deserialize)]
struct ExecutorConfig {
    https_entry: Option<entry::Config>,
    #[serde(skip)]
    entry_status: entry::Status,
    #[serde(default = "default_request_bytes")]
    max_request_bytes: usize,
    #[serde(default)]
    executors: std::collections::BTreeMap<String, Vec<String>>,
    #[serde(default = "default_first_response_ms")]
    task_first_response_ms: u32,
    #[serde(default = "default_cooldown_ms")]
    task_cooldown_ms: u32,
    /// Upper bound for a task's `deadline_s` (speech and LLM jobs need minutes).
    #[serde(default = "default_max_deadline_s")]
    task_max_deadline_s: u64,
    #[serde(default)]
    job_state_dir: Option<PathBuf>,
    #[serde(default)]
    job_policies: std::collections::BTreeMap<String, mesh_core::lazy_jobs::Policy>,
    #[serde(default)]
    job_speculation: std::collections::BTreeMap<String, u32>,
    #[serde(default)]
    catalog_manifests: Vec<PathBuf>,
    #[serde(default)]
    catalog_trusted_images: std::collections::BTreeSet<String>,
    #[serde(skip)]
    catalog: Vec<mesh_core::workload::Manifest>,
    #[serde(skip)]
    lazy: Option<Arc<LazyRuntime>>,
}

struct LazyRuntime { store: Arc<mesh_core::lazy_jobs::Store>, slots: Arc<Semaphore>, attempts: Arc<Semaphore>, changed: watch::Sender<u64> }

#[derive(Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
enum JobResponseMode { Async, Hybrid { wait_ms:u64 } }
impl Default for JobResponseMode { fn default() -> Self { Self::Async } }

#[derive(Deserialize)]
struct JobSubmit { task: RunTaskSpec, input_base64:String, mode:Mode, #[serde(default)] response:JobResponseMode, #[serde(default)] warm_only:bool, #[serde(default)] allowed_nodes:Option<Vec<String>>, #[serde(default)] latency_budget_ms:Option<u64> }

fn default_max_deadline_s() -> u64 { 300 }
/// Node that last completed each class: repeats stay there while it serves.
type Sticky = Mutex<std::collections::HashMap<String, String>>;

fn default_first_response_ms() -> u32 { 1500 }
fn default_cooldown_ms() -> u32 { 30_000 }

impl Default for ExecutorConfig {
    fn default() -> Self {
        Self {
            max_request_bytes: default_request_bytes(),
            https_entry: None,
            entry_status: Default::default(),
            executors: Default::default(),
            task_first_response_ms: default_first_response_ms(),
            task_cooldown_ms: default_cooldown_ms(),
            task_max_deadline_s: default_max_deadline_s(),
            job_state_dir: None,
            job_policies: Default::default(),
            job_speculation: Default::default(),
            catalog_manifests: vec![],
            catalog_trusted_images: Default::default(),
            catalog: vec![],
            lazy: None,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Normalize {
    local_host_id: String,
    known_hosts: Vec<String>,
    hosts: Option<HostsInput>,
    request_id: Option<String>,
    origin_host: Option<String>,
    hop_count: Option<u8>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot { snapshot: TopologySnapshot, now_ms: u64 }

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlaceRequest {
    task: TaskSpec,
    nodes: Vec<PlacementNode>,
    hop_info: HopInfo,
    #[serde(default)]
    failed_nodes: Vec<String>,
}

struct OwnedSocket { path: PathBuf, dev: u64, inode: u64, uid: u32 }
#[derive(Debug, PartialEq, Eq)]
enum ExistingSocket {
    Live,
    Remove,
    Keep,
}

fn existing_socket(probe: Result<(), std::io::ErrorKind>, same_socket: bool) -> ExistingSocket {
    match probe {
        Ok(()) => ExistingSocket::Live,
        Err(std::io::ErrorKind::ConnectionRefused) if same_socket => ExistingSocket::Remove,
        Err(_) => ExistingSocket::Keep,
    }
}

fn bind_core_socket(path: &std::path::Path, parent: &std::path::Path) -> Result<UnixListener> {
    use std::{io::ErrorKind, os::fd::AsRawFd};

    // Serialize the probe, unlink and bind among starters without leaving a lock
    // file behind. Drop the claim once a connect can see our new listener.
    let directory = std::fs::File::open(parent)?;
    if unsafe { libc::flock(directory.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(std::io::Error::last_os_error()).context("claim core socket directory");
    }
    match std::fs::symlink_metadata(path) {
        Ok(old) => {
            anyhow::ensure!(old.file_type().is_socket(), "socket already exists: not a Unix socket");
            let probe = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
            // A full accept backlog must neither block startup nor authorize unlink.
            probe.set_nonblocking(true)?;
            let address = socket2::SockAddr::unix(path)?;
            let connected = probe.connect(&address);
            let same_socket = match std::fs::symlink_metadata(path) {
                Ok(now) => now.file_type().is_socket()
                    && (now.dev(), now.ino(), now.uid()) == (old.dev(), old.ino(), old.uid()),
                Err(error) if error.kind() == ErrorKind::NotFound => false,
                Err(error) => return Err(error).context("recheck core socket"),
            };
            match existing_socket(connected.as_ref().map_err(|error| error.kind()).copied(), same_socket) {
                ExistingSocket::Live => anyhow::bail!("socket already exists: another daemon is serving this socket"),
                ExistingSocket::Remove => std::fs::remove_file(path).context("remove stale core socket")?,
                ExistingSocket::Keep => anyhow::bail!(
                    "socket already exists: refusing to remove core socket ({})",
                    connected.unwrap_err()
                ),
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error).context("inspect core socket"),
    }
    UnixListener::bind(path).context("bind private core socket")
}

fn allowed_peer(owner: u32, peer: u32) -> bool { peer == owner || peer == 0 }
impl Drop for OwnedSocket {
    fn drop(&mut self) {
        if let Ok(metadata) = std::fs::symlink_metadata(&self.path) {
            if metadata.file_type().is_socket() && metadata.dev() == self.dev && metadata.ino() == self.inode && metadata.uid() == self.uid {
                let _ = std::fs::remove_file(&self.path);
            }
        }
    }
}

fn dispatch(path: &str, body: &[u8]) -> Result<Value> {
    match path {
        "/v1/normalize" => {
            let input: Normalize = serde_json::from_slice(body)?;
            if input.local_host_id.is_empty() || input.local_host_id.len() > 512 || input.known_hosts.len() > 100 {
                return Err(anyhow!("invalid bounded topology"));
            }
            if input.known_hosts.iter().any(|s| s.is_empty() || s.len() > 512) {
                return Err(anyhow!("invalid host identity"));
            }
            serde_json::to_value(normalize_request(&input.local_host_id, input.known_hosts, input.hosts, input.request_id, input.origin_host, input.hop_count)?).map_err(Into::into)
        }
        "/v1/place" => {
            let input: PlaceRequest = serde_json::from_slice(body)?;
            let ranked = place(&input.task, &input.nodes, &input.hop_info)?;
            let next = retry_plan(&input.task, &ranked, &input.failed_nodes);
            Ok(json!({"ranked": ranked, "next": next}))
        }
        "/v1/topology" => {
            let input: Snapshot = serde_json::from_slice(body)?;
            if input.snapshot.peers.len() > 100 { return Err(anyhow!("too many peers")); }
            let topology = Topology::from_snapshot(input.snapshot, input.now_ms)?;
            Ok(json!({"status":topology.status(), "local_host_id":topology.local_host_id, "peers":topology.peers}))
        }
        _ => Err(anyhow!("unsupported core operation")),
    }
}

/// A request that waits for a peer. It runs after its request slot is free:
/// a slow peer must not block status.
enum Remote { Stream(Upgrade), Send(Forward) }

#[derive(Deserialize)]
struct Send { peer: iroh::EndpointId, #[serde(flatten)] request: mesh_core::named_service::Request }

struct Forward { local: UnixStream, send: Send }

/// A local client that asked for a byte stream to a peer's service.
struct Upgrade { local: UnixStream, peer: iroh::EndpointId, service: String, budget: Duration }

const STREAM_BUDGET: Duration = Duration::from_secs(3);
const MAX_STREAM_BUDGET_MS: u64 = 15_000;
const ACCEPT_RETRY: Duration = Duration::from_millis(50);
/// Calls to peers under way at once. A silent peer holds each for the RPC deadline.
const MAX_SENDS: usize = 32;
/// The share of one peer: a silent one leaves room for calls to the others, and
/// one caller cannot fill the 32 pending receipts that a receiver keeps.
const MAX_PEER_SENDS: usize = MAX_SENDS / 2;
const CALLER_CHECK: Duration = Duration::from_millis(50);
/// How long a stopping daemon spends on closing its connections.
const FAREWELL: Duration = Duration::from_millis(500);

fn stream_request(query: &str) -> Option<(iroh::EndpointId, String, Duration)> {
    let mut fields = std::collections::BTreeMap::new();
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        if fields.insert(key.into_owned(), value.into_owned()).is_some() { return None; }
    }
    let peer = fields.remove("peer")?.parse().ok()?;
    let service = fields.remove("service")?;
    let budget = match fields.remove("budget_ms") {
        Some(ms) => Duration::from_millis(ms.parse::<u64>().ok().filter(|ms| (1..=MAX_STREAM_BUDGET_MS).contains(ms))?),
        None => STREAM_BUDGET,
    };
    fields.is_empty().then_some((peer, service, budget))
}

/// A withdrawal always ends by itself, so a caller that dies cannot leave the
/// node out of the succession forever.
const MAX_WITHDRAWAL_MS: u64 = 600_000;

fn withdrawal(body: &[u8]) -> Option<Duration> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Withdraw { for_ms: u64 }
    let Withdraw { for_ms } = serde_json::from_slice(body).ok()?;
    (for_ms <= MAX_WITHDRAWAL_MS).then_some(Duration::from_millis(for_ms))
}

async fn run_stream(mut up: Upgrade, transport: Arc<Option<Arc<MeshTransport>>>, streams: Arc<Semaphore>) -> Result<()> {
    let Ok(_permit) = streams.try_acquire_owned() else {
        return response(&mut up.local, "503 Service Unavailable", json!({"error":"streams_busy"})).await;
    };
    let mesh = transport.as_ref().as_ref().context("mesh unavailable")?;
    let Ok(remote) = mesh.open_service(up.peer, &up.service, up.budget).await else {
        return response(&mut up.local, "502 Bad Gateway", json!({"error":"stream_unavailable"})).await;
    };
    up.local.write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: mesh-stream\r\n\r\n").await?;
    mesh_core::service_stream::relay(up.local, remote).await
}

/// Calls under way for each peer.
type Sends = Arc<Mutex<std::collections::HashMap<iroh::EndpointId, usize>>>;

struct SendSlot { sends: Sends, peer: iroh::EndpointId }

impl SendSlot {
    fn take(sends: &Sends, peer: iroh::EndpointId) -> Option<Self> {
        let mut busy = sends.lock().unwrap_or_else(|e| e.into_inner());
        if busy.values().sum::<usize>() >= MAX_SENDS || busy.get(&peer).is_some_and(|n| *n >= MAX_PEER_SENDS) { return None; }
        *busy.entry(peer).or_default() += 1;
        Some(Self { sends: sends.clone(), peer })
    }
}

impl Drop for SendSlot {
    fn drop(&mut self) {
        let mut busy = self.sends.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(n) = busy.get_mut(&self.peer) { *n -= 1; }
        busy.retain(|_, n| *n > 0);
    }
}

async fn run_send(mut forward: Forward, transport: Arc<Option<Arc<MeshTransport>>>, sends: Sends) -> Result<()> {
    let Some(_slot) = SendSlot::take(&sends, forward.send.peer) else {
        return response(&mut forward.local, "503 Service Unavailable", json!({"error":"sends_busy"})).await;
    };
    let Send { peer, request } = forward.send;
    let abandonable = request.abandonable();
    let reply = async {
        let mesh = transport.as_ref().as_ref().context("mesh unavailable")?;
        mesh_core::named_service::send(mesh, peer, request).await
    };
    let result = tokio::select! {
        result = reply => result,
        _ = caller_left(&forward.local), if abandonable => return Ok(()),
    };
    match result {
        Ok(value) => response(&mut forward.local, "200 OK", value).await,
        Err(_) => response(&mut forward.local, "502 Bad Gateway", json!({"error":"send_failed"})).await,
    }
}

/// Returns once the caller has closed its socket. A caller that only finished
/// writing still waits for the answer.
async fn caller_left(local: &UnixStream) {
    loop {
        match local.ready(tokio::io::Interest::WRITABLE).await {
            Ok(ready) if !ready.is_write_closed() => tokio::time::sleep(CALLER_CHECK).await,
            _ => return,
        }
    }
}

async fn handle(stream: UnixStream, uid: u32, config: Arc<ExecutorConfig>, local_id: Arc<String>, transport: Arc<Option<Arc<MeshTransport>>>, health: Arc<Mutex<NodeHealth>>, view: Arc<Mutex<Value>>, sticky: Arc<Sticky>) -> Result<Option<Remote>> {
    let mut remote = None;
    handle_request(stream, uid, config, local_id, transport, health, view, sticky, &mut remote).await?;
    Ok(remote)
}

#[allow(clippy::too_many_arguments)]
async fn handle_request(mut stream: UnixStream, uid: u32, config: Arc<ExecutorConfig>, local_id: Arc<String>, transport: Arc<Option<Arc<MeshTransport>>>, health: Arc<Mutex<NodeHealth>>, view: Arc<Mutex<Value>>, sticky: Arc<Sticky>, remote: &mut Option<Remote>) -> Result<()> {
    // The root-owned GPTAdmin service already has privileged access to this
    // private directory/socket. Other users remain outside the product edge.
    let peer_uid = stream.peer_cred()?.uid();
    if !allowed_peer(uid, peer_uid) { return Err(anyhow!("foreign Unix peer")); }
    let mut header = Vec::new();
    loop {
        if header.len() >= 8192 { return Err(anyhow!("headers too large")); }
        let mut byte = [0]; stream.read_exact(&mut byte).await?; header.push(byte[0]);
        if header.ends_with(b"\r\n\r\n") { break; }
    }
    let header = std::str::from_utf8(&header)?;
    let mut lines = header.split("\r\n");
    let first = lines.next().ok_or_else(|| anyhow!("missing request line"))?;
    let mut parts = first.split_whitespace();
    let method = parts.next().context("method required")?;
    let path = parts.next().ok_or_else(|| anyhow!("missing operation"))?;
    if parts.next() != Some("HTTP/1.1") || parts.next().is_some() { return Err(anyhow!("invalid request line")); }
    let mut length = None;
    let mut content_type = None;
    let mut last_event_id = None;
    for line in lines.filter(|s| !s.is_empty()) {
        let (name, value) = line.split_once(':').ok_or_else(|| anyhow!("invalid header"))?;
        match name.to_ascii_lowercase().as_str() {
            "content-length" => {
                if length.is_some() { return Err(anyhow!("duplicate content length")); }
                length = Some(value.trim().parse::<usize>()?);
            }
            "content-type" => {
                if content_type.is_some() { return Err(anyhow!("duplicate content type")); }
                content_type = Some(value.trim());
            }
            "transfer-encoding" => return Err(anyhow!("chunked request unsupported")),
            "last-event-id" => {
                if last_event_id.is_some() { return Err(anyhow!("duplicate event cursor")); }
                last_event_id = Some(value.trim());
            }
            _ => (),
        }
    }
    if method == "GET" {
        anyhow::ensure!(length.unwrap_or(0) == 0, "unexpected GET body");
        if path == "/v1/models" {
            let mut names=std::collections::BTreeSet::new();
            for manifest in &config.catalog {
                if config.job_policies.contains_key(&manifest.class) { names.extend(manifest.api.models.iter().cloned()); }
            }
            let data:Vec<_>=names.into_iter().map(|id|json!({"id":id,"object":"model","created":0,"owned_by":"mesh"})).collect();
            return response(&mut stream,"200 OK",json!({"object":"list","data":data})).await;
        }
        if let Some(query) = path.strip_prefix("/v1/priors?") {
            let Some(lazy)=&config.lazy else { return response(&mut stream,"503 Service Unavailable",json!({"error":"jobs_unavailable"})).await; };
            let mut fields=std::collections::BTreeMap::new();
            for (key,value) in url::form_urlencoded::parse(query.as_bytes()) {
                if fields.insert(key.into_owned(),value.into_owned()).is_some() { return response(&mut stream,"400 Bad Request",json!({"error":"invalid_prior_query"})).await; }
            }
            if fields.len()!=4 || ["node","class","revision","stage"].iter().any(|key|fields.get(*key).is_none_or(|v|v.is_empty() || v.len()>256)) { return response(&mut stream,"400 Bad Request",json!({"error":"invalid_prior_query"})).await; }
            if !config.job_policies.contains_key(&fields["class"]) { return response(&mut stream,"403 Forbidden",json!({"error":"operation_not_allowed"})).await; }
            let key=mesh_core::progress_priors::Key { node:fields["node"].clone(),class:fields["class"].clone(),revision:fields["revision"].clone(),stage:fields["stage"].clone() };
            let estimate=lazy.store.history()?.estimate(&key);
            let value=estimate.map_or(json!({"estimate":null}),|e|json!({"kind":"observed_estimate","samples":e.samples,"mean_ms":e.mean_ms}));
            return response(&mut stream,"200 OK",value).await;
        }
        if let Some(id) = path.strip_prefix("/v1/jobs/") {
            let Some(lazy) = &config.lazy else { return response(&mut stream,"503 Service Unavailable",json!({"error":"jobs_unavailable"})).await; };
            let owner = format!("uid:{peer_uid}");
            let (id, query) = id.split_once('?').map_or((id,""), |(id,q)|(id,q));
            if let Some(id) = id.strip_suffix("/events") {
                let query_cursor = url::form_urlencoded::parse(query.as_bytes()).find(|(k,_)| k == "cursor").map(|(_,v)|v.into_owned());
                let raw = last_event_id.or(query_cursor.as_deref()).unwrap_or("0");
                if last_event_id.is_some() && query_cursor.as_deref().is_some_and(|q| q != raw) { return response(&mut stream,"400 Bad Request",json!({"error":"cursor_conflict"})).await; }
                let Ok(cursor) = raw.parse::<u64>() else { return response(&mut stream,"400 Bad Request",json!({"error":"invalid_cursor"})).await; };
                return job_events(&mut stream,lazy,&owner,id,cursor).await;
            }
            if !query.is_empty() { return response(&mut stream,"400 Bad Request",json!({"error":"invalid_job_query"})).await; }
            return match lazy.store.load(&owner, id) {
                Ok(job) => response(&mut stream,"200 OK",job_view(&job)).await,
                Err(_) => response(&mut stream,"404 Not Found",json!({"error":"job_not_found"})).await,
            };
        }
        let Some(mesh) = transport.as_ref().as_ref() else {
            return response(&mut stream, "503 Service Unavailable", json!({"error":"mesh_unavailable"})).await;
        };
        if let Some(query) = path.strip_prefix("/v1/stream?") {
            let Some((peer, service, budget)) = stream_request(query) else {
                return response(&mut stream, "400 Bad Request", json!({"error":"invalid_stream_request"})).await;
            };
            *remote = Some(Remote::Stream(Upgrade { local: stream, peer, service, budget }));
            return Ok(());
        }
        if let Some(query) = path.strip_prefix("/v1/path?") {
            let peer = url::form_urlencoded::parse(query.as_bytes()).find(|(key,_)| key == "peer").and_then(|(_,id)| id.parse().ok());
            let Some(peer) = peer else {
                return response(&mut stream, "400 Bad Request", json!({"error":"peer_required"})).await;
            };
            return response(&mut stream, "200 OK", json!({"path":mesh.service_path(peer)})).await;
        }
        let peers = || mesh.peer_ids().into_iter()
            .filter(|id| *id != mesh.node_id()).collect::<Vec<_>>();
        let result = match path {
            "/v1/peers" => json!({"peers":peers()}),
            "/v1/loads" => {
                let gossip = &mesh.load_gossip;
                let rows = gossip.local.snapshot().into_iter().chain(gossip.table.snapshot());
                let loads: Vec<_> = rows.map(|(load, age, stale)| {
                    json!({"load":load, "age_ms":age.as_millis(), "stale":stale})
                }).collect();
                json!({"loads":loads})
            }
            "/v1/status" => {
                let state = current_owners(mesh, &view.lock().unwrap());
                let roster = mesh.roster();
                json!({
                    "node_id": mesh.node_id(), "roster": roster, "peers": peers(),
                    "https_entry": config.entry_status.snapshot(),
                    "limited":mesh.limited(), "last_confirmed_at":roster.as_ref().and_then(|r| r.revision.as_ref()).map(|v| v.issued_at),
                    "owners": state["roles"], "child_owners": state["child_owners"],
                    "epoch": state["epoch"], "since_ms": state["since_ms"],
                    "owner_node_id": state["owner_node_id"], "alive_table": state["alive_table"],
                    "relay": mesh.connected_relay(), "preferred_relay": mesh.preferred_relay(),
                })
            }
            _ if path.starts_with("/v1/owner?") => {
                let query = path.trim_start_matches("/v1/owner?");
                let role = url::form_urlencoded::parse(query.as_bytes()).find(|(key,_)| key == "role");
                let Some((_,role)) = role else {
                    return response(&mut stream,"400 Bad Request", json!({"error":"role_required"})).await;
                };
                let state = current_owners(mesh, &view.lock().unwrap());
                json!({"role":role, "owner":state["roles"][role.as_ref()], "limited":mesh.limited()})
            }
            _ => return response(&mut stream,"404 Not Found",json!({"error":"unknown_operation"})).await,
        };
        return response(&mut stream,"200 OK",result).await;
    }
    anyhow::ensure!(method == "POST", "unsupported method");
    let length = length.ok_or_else(|| anyhow!("content length required"))?;
    let limit = if path == "/v1/task/run" || path == "/v1/jobs" { config.max_request_bytes.div_ceil(3) * 4 + 64 * 1024 } else { 128 * 1024 };
    if length > limit || content_type != Some("application/json") { return Err(anyhow!("invalid bounded JSON request")); }
    let mut body = vec![0; length]; stream.read_exact(&mut body).await?;
    if path == "/v1/jobs" {
        return submit_job(&mut stream, peer_uid, &body, config.clone(), local_id.clone(), transport.clone(), health.clone(), sticky.clone()).await;
    }
    // Never include input, credentials, URLs or parser messages in a public error.
    if matches!(path, "/v1/pair/prepare" | "/v1/pair/revoke") {
        let result = transport.as_ref().as_ref().context("mesh unavailable").and_then(|mesh| {
            if path == "/v1/pair/prepare" { mesh.prepare_pair(&body) } else { mesh.revoke_pair(&body) }
        });
        return match result {
            Ok(()) => response(&mut stream,"200 OK",json!({"ok":true})).await,
            Err(_) => response(&mut stream,"400 Bad Request",json!({"error":"pair_rejected"})).await,
        };
    }
    if path == "/v1/withdraw" {
        return match (transport.as_ref(), withdrawal(&body)) {
            (None, _) => response(&mut stream,"503 Service Unavailable",json!({"error":"mesh_unavailable"})).await,
            (_, None) => response(&mut stream,"400 Bad Request",json!({"error":"invalid_withdrawal"})).await,
            (Some(mesh), Some(period)) => { mesh.withdraw(period); response(&mut stream,"200 OK",json!({"ok":true})).await }
        };
    }
    if path == "/v1/ready" {
        return match (transport.as_ref(), service_watch::request(&body)) {
            (None, _) => response(&mut stream,"503 Service Unavailable",json!({"error":"mesh_unavailable"})).await,
            (_, None) => response(&mut stream,"400 Bad Request",json!({"error":"invalid_period"})).await,
            (Some(mesh), Some((period, restart_after))) => {
                mesh.ready(period);
                let restarts = service_watch::watch(stream.peer_cred()?.pid(), restart_after);
                response(&mut stream,"200 OK",json!({"ok":true, "restarts":restarts})).await
            }
        };
    }
    if path == "/v1/send" {
        return match serde_json::from_slice(&body) {
            Ok(send) => { *remote = Some(Remote::Send(Forward { local: stream, send })); Ok(()) }
            Err(_) => response(&mut stream,"502 Bad Gateway",json!({"error":"send_failed"})).await,
        };
    }
    let task_value = if path == "/v1/task/run" {
        run_task(&body, &config, &local_id, transport.as_ref().as_deref(), &health, &sticky).await
    } else { None };
    let (status, value) = match task_value {
        Some(Ok(value)) => ("200 OK", value),
        Some(Err(error)) => ("200 OK", json!({"status":"failed","error":error.to_string()})),
        None => match dispatch(path, &body) {
        Ok(value) => ("200 OK", value),
        Err(_) => ("400 Bad Request", json!({"error":"core_request_rejected"})),
        }
    };
    response(&mut stream,status,value).await
}

// A membership change may arrive before the leader's next probe completes.
fn current_owners(mesh: &MeshTransport, view: &Value) -> Value {
    let mut state = view.clone();
    let clear = |owner: &mut Value| {
        if owner.as_str().is_some_and(|id| !id.parse().is_ok_and(|id| mesh.writer_allowed(id))) {
            *owner = Value::Null;
        }
    };
    if let Some(primary) = state.get_mut("owner_node_id") { clear(primary); }
    if let Some(roles) = state.get_mut("roles").and_then(Value::as_object_mut) {
        for role in roles.values_mut() { clear(&mut role["owner_node_id"]); }
    }
    if let Some(children) = state.get_mut("child_owners").and_then(Value::as_object_mut) {
        for owner in children.values_mut() { clear(owner); }
    }
    state
}

async fn job_events(stream:&mut UnixStream, lazy:&LazyRuntime, owner:&str, id:&str, mut cursor:u64) -> Result<()> {
    let mut changed=lazy.changed.subscribe();
    let initial=match lazy.store.load(owner,id) { Ok(job)=>job, Err(_)=>return response(stream,"404 Not Found",json!({"error":"job_not_found"})).await };
    if initial.events_after(cursor).is_err() { return response(stream,"409 Conflict",json!({"error":"cursor_unavailable"})).await; }
    stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n").await?;
    loop {
        let job=lazy.store.load(owner,id)?;
        let events=match job.events_after(cursor) {
            Ok(events)=>events,
            Err(_)=> { stream.write_all(b"event: error\ndata: {\"code\":\"cursor_unavailable\"}\n\n").await?; break; }
        };
        for event in events {
            cursor=event.cursor;
            let kind=match event.phase.as_str() { "done"=>"done", "error"|"unknown"=>"error", "cancelled"=>"cancelled", _=>"progress" };
            let data=serde_json::to_string(&event)?;
            stream.write_all(format!("id: {}\nevent: {kind}\ndata: {data}\n\n",event.cursor).as_bytes()).await?;
        }
        if matches!(job.status,mesh_core::lazy_jobs::Status::Succeeded|mesh_core::lazy_jobs::Status::Failed|mesh_core::lazy_jobs::Status::Cancelled|mesh_core::lazy_jobs::Status::Unknown) { break; }
        if timeout(Duration::from_secs(15),changed.changed()).await.is_err() { stream.write_all(b": heartbeat\n\n").await?; }
    }
    stream.shutdown().await?;
    Ok(())
}

fn job_now_ms() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis().min(u64::MAX as u128) as u64 }

fn job_view(job: &mesh_core::lazy_jobs::Job) -> Value {
    let result = job.result.as_deref().and_then(|bytes| serde_json::from_slice::<Value>(bytes).ok());
    json!({"id":job.id,"type":job.operation,"status":job.status,"progress":job.events.last(),"result":result,"error":if job.status == mesh_core::lazy_jobs::Status::Unknown { Some("outcome_unknown") } else { None },"created_at":job.created_ms,"updated_at":job.events.last().map_or(job.created_ms,|e|e.at_ms)})
}

async fn job_response(stream: &mut UnixStream, job: &mesh_core::lazy_jobs::Job) -> Result<()> {
    let status = if matches!(job.status, mesh_core::lazy_jobs::Status::Queued | mesh_core::lazy_jobs::Status::Running) { "202 Accepted" } else { "200 OK" };
    let body = serde_json::to_vec(&job_view(job))?;
    let header = format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nLocation: /v1/jobs/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", job.id, body.len());
    stream.write_all(header.as_bytes()).await?; stream.write_all(&body).await?; stream.shutdown().await?;
    Ok(())
}

async fn submit_job(stream: &mut UnixStream, uid:u32, body:&[u8], config:Arc<ExecutorConfig>, local_id:Arc<String>, transport:Arc<Option<Arc<MeshTransport>>>, health:Arc<Mutex<NodeHealth>>, sticky:Arc<Sticky>) -> Result<()> {
    use mesh_core::lazy_jobs::{Event, Job, Mode as ReplyMode, Reply};
    use sha2::{Digest, Sha256};
    let Some(lazy) = config.lazy.clone() else { return response(stream,"503 Service Unavailable",json!({"error":"jobs_unavailable"})).await; };
    let submit:JobSubmit = match serde_json::from_slice(body) { Ok(v) => v, Err(_) => return response(stream,"400 Bad Request",json!({"error":"invalid_job"})).await };
    let Some(policy) = config.job_policies.get(&submit.task.class).cloned() else { return response(stream,"403 Forbidden",json!({"error":"operation_not_allowed"})).await; };
    if submit.task.task_id.is_empty() || submit.task.task_id.len() > 512 || submit.task.deadline_s == 0 || data_encoding::BASE64.decode(submit.input_base64.as_bytes()).map_or(true,|v| v.len()>config.max_request_bytes) {
        return response(stream,"400 Bad Request",json!({"error":"invalid_job"})).await;
    }
    if submit.latency_budget_ms==Some(0) || submit.allowed_nodes.as_ref().is_some_and(|ids|ids.len()>128 || ids.iter().any(|id|id.parse::<iroh::EndpointId>().is_err())) || (submit.allowed_nodes.is_some() && submit.mode!=Mode::Mesh) {return response(stream,"400 Bad Request",json!({"error":"invalid_job_constraints"})).await;}
    let request = TaskRunRequest { task:submit.task, input_base64:submit.input_base64, mode:submit.mode, warm_only:submit.warm_only, allowed_nodes:submit.allowed_nodes };
    let serialized = serde_json::to_vec(&request)?;
    let digest_bytes=if submit.latency_budget_ms.is_none() && !request.warm_only && request.allowed_nodes.is_none() {serialized.clone()} else {serde_json::to_vec(&(&request,submit.latency_budget_ms))?};
    let digest = data_encoding::HEXLOWER.encode(&Sha256::digest(digest_bytes));
    let owner = format!("uid:{uid}");
    let mut hash=Sha256::new(); hash.update(owner.as_bytes()); hash.update([0]); hash.update(request.task.task_id.as_bytes());
    let id = data_encoding::HEXLOWER.encode(&hash.finalize());
    let mut job = Job::new(&id,&owner,&request.task.class,job_now_ms(),policy)?;
    job.request_digest=Some(digest.clone());
    let deadline_at_ms=match submit.latency_budget_ms {Some(ms)=>Some(job.created_ms.checked_add(ms.min(config.task_max_deadline_s.saturating_mul(1000))).ok_or_else(||anyhow!("deadline overflow"))?),None=>None};
    job.constraints=Some(mesh_core::lazy_jobs::Constraints {warm_only:request.warm_only,allowed_nodes:request.allowed_nodes.clone(),latency_budget_ms:submit.latency_budget_ms,deadline_at_ms});
    let mut changed=lazy.changed.subscribe();
    let existing = lazy.store.load(&owner,&id).ok();
    if let Some(found) = existing {
        if found.request_digest.as_deref()!=Some(&digest) { return response(stream,"409 Conflict",json!({"error":"idempotency_conflict"})).await; }
        job=found;
    } else {
        let permit=match lazy.slots.clone().try_acquire_owned() { Ok(p)=>p, Err(_)=>return response(stream,"503 Service Unavailable",json!({"error":"jobs_busy"})).await };
        if lazy.store.create(&job).is_err() {
            drop(permit);
            match lazy.store.load(&owner,&id) {
                Ok(found) if found.request_digest.as_deref()==Some(&digest) => job=found,
                _ => return response(stream,"409 Conflict",json!({"error":"idempotency_conflict"})).await,
            }
        } else {
            let work=lazy.clone(); let owner=owner.clone(); let id=id.clone(); let worker_config=config.clone(); let deadline_at_ms=job.constraints.as_ref().and_then(|c|c.deadline_at_ms);
            let input=data_encoding::BASE64.decode(request.input_base64.as_bytes()).unwrap_or_default();
            let width=mesh_core::lazy_jobs::speculation_width(&job.policy,config.job_speculation.get(&request.task.class).copied().unwrap_or(1),request.task.max_attempts,&input);
            let revisions:std::collections::BTreeSet<_>=config.catalog.iter().filter(|m|m.class==request.task.class).map(|m|m.revision.clone()).collect();
            let revision=if revisions.len()==1 { revisions.into_iter().next() } else { None };
            tokio::spawn(async move {
                let _permit=permit;
                let mut permits=Vec::new();
                for _ in 0..width { if let Ok(p)=work.attempts.clone().try_acquire_owned() { permits.push(p); } else { break; } }
                if permits.is_empty() {
                    let acquire=work.attempts.clone().acquire_owned();
                    let permit=if let Some(deadline)=deadline_at_ms {
                        let remaining=deadline.saturating_sub(job_now_ms());
                        tokio::time::timeout(Duration::from_millis(remaining),acquire).await.ok().and_then(Result::ok)
                    } else {acquire.await.ok()};
                    if let Some(p)=permit {permits.push(p);} else if deadline_at_ms.is_some() {
                        let _=work.store.update(&owner,&id,Event::Expired {at_ms:job_now_ms()});work.changed.send_modify(|n|*n=n.wrapping_add(1));return;
                    }
                }
                let count=permits.len();
                if deadline_at_ms.is_some_and(|deadline|job_now_ms()>=deadline) {let _=work.store.update(&owner,&id,Event::Expired {at_ms:job_now_ms()});work.changed.send_modify(|n|*n=n.wrapping_add(1));return;}
                for attempt in 1..=count as u32 {
                    if work.store.update(&owner,&id,Event::Started { attempt, at_ms:job_now_ms() }).is_err() { return; }
                }
                work.changed.send_modify(|n| *n=n.wrapping_add(1));
                let (tx,mut rx)=tokio::sync::mpsc::channel(count.max(1));
                for (index,attempt_permit) in permits.into_iter().enumerate() {
                    let tx=tx.clone(); let config=worker_config.clone(); let local_id=local_id.clone(); let transport=transport.clone(); let health=health.clone(); let sticky=sticky.clone();
                    let mut request:serde_json::Value=match serde_json::from_slice(&serialized) { Ok(v)=>v, Err(_)=>return };
                    if count>1 { request["task"]["task_id"]=format!("{id}-{}",index+1).into(); request["task"]["max_attempts"]=1.into(); }
                    let body=match serde_json::to_vec(&request) { Ok(v)=>v, Err(_)=>return };
                    tokio::spawn(async move {
                        let _permit=attempt_permit;
                        let result=if let Some(deadline)=deadline_at_ms {
                            let remaining=deadline.saturating_sub(job_now_ms());
                            if remaining==0 {None} else {tokio::time::timeout(Duration::from_millis(remaining),run_task(&body,&config,&local_id,transport.as_ref().as_deref(),&health,&sticky)).await.unwrap_or(None)}
                        } else {run_task(&body,&config,&local_id,transport.as_ref().as_deref(),&health,&sticky).await};
                        let _=tx.send((index as u32+1,result)).await;
                    });
                }
                drop(tx);
                while let Some((attempt,result))=rx.recv().await {
                    let mut observed_node=None;
                    let event=match result {
                        Some(Ok(value)) => {
                            observed_node=value.get("served_by").and_then(Value::as_str).filter(|node|*node!="local").map(str::to_owned);
                            match serde_json::to_vec(&value) { Ok(result)=>Event::Completed { attempt, at_ms:job_now_ms(), result }, Err(_)=>Event::OutcomeUnknown { attempt, at_ms:job_now_ms() } }
                        },
                        _ => Event::OutcomeUnknown { attempt, at_ms:job_now_ms() },
                    };
                    if work.store.update(&owner,&id,event).is_ok() {
                        if let (Some(node),Some(revision))=(observed_node,revision.as_ref()) { let _=work.store.record_execution(&owner,&id,&node,revision); }
                    }
                    work.changed.send_modify(|n| *n=n.wrapping_add(1));
                }
            });
        }
    }
    let reply_mode=match submit.response { JobResponseMode::Async=>ReplyMode::Async, JobResponseMode::Hybrid { wait_ms } => ReplyMode::Hybrid { wait_ms:wait_ms.min(config.task_max_deadline_s.saturating_mul(1000)) } };
    if let ReplyMode::Hybrid { wait_ms } = reply_mode {
        let until=tokio::time::Instant::now()+Duration::from_millis(wait_ms);
        loop {
            if let Ok(found)=lazy.store.load(&owner,&id) { job=found; }
            if !matches!(mesh_core::lazy_jobs::respond(&job,reply_mode,job_now_ms()),Reply::Wait) { break; }
            if timeout_at(until,changed.changed()).await.is_err() { break; }
        }
        if let Ok(found)=lazy.store.load(&owner,&id) { job=found; }
    }
    job_response(stream,&job).await
}

async fn response(stream: &mut UnixStream, status:&str, value:Value) -> Result<()> {
    let mut body = serde_json::to_vec(&value)?;
    let mut status = status;
    // Result limits are independent of operator-configured input limits.
    if body.len() > MAX_TASK_RESULT / 3 * 4 + 64 * 1024 || (body.len() > 1024 * 1024 && value.get("result_base64").is_none() && value.get("result").is_none()) {
        status = "200 OK";
        body = serde_json::to_vec(&json!({"status":"failed","error":"result too large"}))?;
    }
    let header = format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
    stream.write_all(header.as_bytes()).await?; stream.write_all(&body).await?;
    stream.shutdown().await?;
    Ok(())
}

async fn run_task(
    body: &[u8],
    config: &ExecutorConfig,
    local_id: &str,
    transport: Option<&MeshTransport>,
    health: &Mutex<NodeHealth>,
    sticky: &Sticky,
) -> Option<Result<Value>> {
    let request: TaskRunRequest = serde_json::from_slice(body).ok()?;
    let task = request.task;
    // Bounded metadata keeps every admitted task inside the TASK wire limit.
    if task.task_id.is_empty() || task.class.is_empty() || task.deadline_s == 0
        || task.task_id.len() > 512 || task.class.len() > 256 {
        return None;
    }
    if request.allowed_nodes.as_ref().is_some_and(|nodes|nodes.len()>128 || nodes.iter().any(|id|id.parse::<iroh::EndpointId>().is_err())) { return None; }
    if request.allowed_nodes.is_some() && request.mode!=Mode::Mesh { return None; }
    let input = data_encoding::BASE64.decode(request.input_base64.as_bytes()).ok()?;
    if input.len() > config.max_request_bytes { return Some(Err(anyhow!("task input too large"))); }
    let deadline = tokio::time::Instant::now()
        + Duration::from_secs(task.deadline_s.min(config.task_max_deadline_s));
    let cooldown = Duration::from_millis(config.task_cooldown_ms.into());
    let first_response_cap = Duration::from_millis(config.task_first_response_ms.into());
    let mut nodes = Vec::new();
    if let Some(transport) = transport.filter(|_| request.mode != Mode::Embedded) {
        let local = transport.node_id();
        let capable: Vec<Candidate> = transport.load_gossip.table.snapshot()
            .into_iter()
            .filter(|(load, _, stale)| !stale && load.classes_supported.contains(&task.class))
            .filter(|(load, _, _)| !request.warm_only || (load.warm_only_supported && load.warm_classes.contains(&task.class)))
            .filter(|(load, _, _)| request.allowed_nodes.as_ref().is_none_or(|ids|ids.contains(&load.node_id)))
            .filter(|(load, _, _)| load.node_id != local.to_string())
            .filter(|(load, _, _)| mesh_core::jobs::node_accepts_task(load))
            .map(|(load, _, _)| Candidate {
                warm: load.warm_classes.contains(&task.class),
                queue_len: load.queue_len,
                node_id: load.node_id,
            })
            .collect();
        let preferred = sticky.lock().unwrap().get(&task.class).cloned();
        let candidates: Vec<iroh::EndpointId> = order_candidates(&capable, preferred.as_deref())
            .into_iter()
            .filter_map(|node| node.parse().ok())
            .collect();
        nodes = candidates.into_iter().map(|node| NodeCaps {
            node_id: node.to_string(),
            classes: vec![task.class.clone()],
        }).collect();
    }

    let mut log = AttemptLog::default();
    let mut last_error = None;
    let execution = async {
        loop {
            let step = plan_with_health(
                request.mode, &task, &nodes, &log, &health.lock().unwrap(), Instant::now(),
            );
            match step {
                Step::RunLocal => {
                    let result = match transport {
                        Some(mesh) => mesh.executors.run_with_warm_only(&task.class, &input,request.warm_only).await,
                        None => {
                            anyhow::ensure!(!request.warm_only,"no ready warm slot");
                            let argv = config.executors.get(&task.class).context("no local executor")?;
                            run_executor(argv, &input).await
                        }
                    };
                    let result = result.map_err(|e| anyhow!("executor failed: {e}"))?;
                    return task_response(&result, local_id);
                }
                Step::Fail { reason } => return Err(anyhow!(last_error.unwrap_or(reason))),
                Step::Dispatch { node } => {
                    let transport = transport.context("mesh unavailable")?;
                    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                    let budget = first_response_cap.min(remaining / 4);
                    let result = transport.run_task_with_warm_only(node.parse()?, &task.task_id, &task.class, &input, budget, remaining,request.warm_only).await;
                    let observed = Instant::now();
                    let (outcome, error) = match &result {
                        Ok(_) => (Some(NodeAttempt::Success), ""),
                        Err(TaskDispatchError::Unreachable) => (
                            Some(NodeAttempt::Unreachable), "mesh task unreachable",
                        ),
                        Err(TaskDispatchError::FirstResponseTimeout) => (
                            Some(NodeAttempt::FirstResponseTimeout), "mesh task first response timeout",
                        ),
                        Err(TaskDispatchError::InvalidResponse | TaskDispatchError::Unknown) => return Err(anyhow!("mesh task outcome unknown; not retried")),
                    };
                    if let Some(outcome) = outcome {
                        let mut health = health.lock().unwrap();
                        *health = update_health(&health, &[(node.clone(), observed, outcome)], observed, cooldown);
                    }
                    if let Ok(result) = result {
                        sticky.lock().unwrap().insert(task.class.clone(), node.clone());
                        return task_response(&result, &node);
                    }
                    last_error = Some(error.to_owned());
                    log.attempted_nodes.push(node);
                }
            }
        }
    };
    Some(timeout_at(deadline, execution).await.unwrap_or_else(|_| Err(anyhow!("task deadline exceeded"))))
}

fn task_response(result: &[u8], served_by: &str) -> Result<Value> {
    Ok(serde_json::to_value(TaskRunResponse {
        status: "completed",
        result_base64: data_encoding::BASE64.encode(result),
        served_by: served_by.to_owned(),
    })?)
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let mode=args.next();
    #[cfg(unix)]
    if mode.as_deref()==Some("--ollama") {
        let path=args.next().context("Ollama config required")?;
        anyhow::ensure!(args.next().is_none(),"unexpected Ollama argument");
        return mesh_core::ollama::run(std::path::Path::new(&path));
    }
    if mode.as_deref()==Some("--ocr-worker") {
        let endpoint=args.next().context("OCR endpoint required")?.parse()?;
        anyhow::ensure!(args.next().is_none(),"unexpected OCR argument");
        return mesh_core::ocr_worker::run(endpoint);
    }
    if mode.as_deref()==Some("--gateway") {
        let path=args.next().context("gateway config required")?;
        anyhow::ensure!(args.next().is_none(),"unexpected gateway argument");
        return mesh_core::gateway::run(std::path::Path::new(&path));
    }
    if mode.as_deref() != Some("--socket") { return Err(anyhow!("usage: mesh-core-service --socket PRIVATE_PATH")); }
    let socket = PathBuf::from(args.next().ok_or_else(|| anyhow!("socket path required"))?);
    let config_path = match args.next() { Some(flag) if flag == "--config" => Some(PathBuf::from(args.next().ok_or_else(|| anyhow!("config path required"))?)), Some(_) => return Err(anyhow!("unknown argument")), None => None };
    let mesh_config_path = match args.next() { Some(flag) if flag == "--mesh-config" => Some(PathBuf::from(args.next().ok_or_else(|| anyhow!("mesh config path required"))?)), Some(_) => return Err(anyhow!("unknown argument")), None => None };
    let mesh = mesh_config_path.map(|path| mesh_core::iroh_transport::Config::from_file(&path)).transpose()?;
    let config = match config_path {
        Some(path) => serde_json::from_slice(&std::fs::read(path)?)?,
        None => ExecutorConfig::default(),
    };
    serve(socket, config, mesh, false)
}

pub fn meshd() -> Result<()> {
    let args:Vec<_> = std::env::args_os().skip(1).collect();
    anyhow::ensure!(args.len()==2 && args[0]=="--config", "usage: meshd --config FILE");
    let data = std::fs::read_to_string(&args[1])?;
    #[derive(Deserialize)]
    struct Local { socket_path: PathBuf }
    let local:Local = toml::from_str(&data)?;
    let mesh:mesh_core::iroh_transport::Config = toml::from_str(&data)?;
    anyhow::ensure!(mesh.domain_pubkey.is_some(), "signed roster required");
    let executor: ExecutorConfig = toml::from_str(&data)?;
    serve(local.socket_path, executor, Some(mesh), true)
}

fn serve(socket:PathBuf, mut config:ExecutorConfig, mesh:Option<mesh_core::iroh_transport::Config>, leader:bool) -> Result<()> {
    anyhow::ensure!(config.max_request_bytes > 0 && config.max_request_bytes <= (usize::MAX-65536)/4 && config.task_max_deadline_s > 0 && config.task_max_deadline_s.checked_mul(1000).is_some(), "invalid task limits");
    if !socket.is_absolute() { return Err(anyhow!("exact absolute socket required")); }
    let catalog_policy=mesh_core::workload::Policy { trusted_images:config.catalog_trusted_images.clone() };
    for path in &config.catalog_manifests {
        anyhow::ensure!(path.is_absolute(), "absolute manifest path required");
        config.catalog.push(mesh_core::workload::parse_manifest(&std::fs::read(path)?,&catalog_policy)?);
    }
    for (class,width) in &config.job_speculation {
        let policy=config.job_policies.get(class).context("speculation requires an operation policy")?;
        anyhow::ensure!(*width >= 1 && *width <= policy.max_attempts && *width <= 8 && policy.side_effect_free && !policy.streaming, "invalid speculation policy");
    }
    if let Some(root) = &config.job_state_dir {
        anyhow::ensure!(root.is_absolute(), "absolute job state directory required");
        let store = Arc::new(mesh_core::lazy_jobs::Store::open(root)?);
        store.recover_unreconciled(job_now_ms())?;
        let (changed, _) = watch::channel(0);
        config.lazy = Some(Arc::new(LazyRuntime { store, slots:Arc::new(Semaphore::new(8)), attempts:Arc::new(Semaphore::new(8)), changed }));
    }
    let config = Arc::new(config);
    if config.task_first_response_ms == 0 {
        return Err(anyhow!("task_first_response_ms must be positive"));
    }
    let health = Arc::new(Mutex::new(NodeHealth::new()));
    let sticky: Arc<Sticky> = Arc::default();
    let request_budget = Duration::from_secs(config.task_max_deadline_s.max(25) + 5);
    let local_id = Arc::new(std::env::var("MESH_NODE_ID").unwrap_or_else(|_| "local".into()));
    let parent = socket.parent().ok_or_else(|| anyhow!("private parent required"))?;
    let metadata = std::fs::symlink_metadata(parent)?;
    if !metadata.is_dir() || metadata.permissions().mode() & 0o777 != 0o700 || parent.canonicalize()? != parent {
        return Err(anyhow!("canonical private directory required"));
    }
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(async {
        let listener = bind_core_socket(&socket, parent)?;
        let owned = std::fs::symlink_metadata(&socket)?;
        let generation = OwnedSocket { path: socket.clone(), dev: owned.dev(), inode: owned.ino(), uid: owned.uid() };
        std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))?;
        if owned.uid() != metadata.uid() { return Err(anyhow!("private directory owner mismatch")); }
        let view = Arc::new(Mutex::new(Value::Null));
        let limit = mesh.as_ref().map_or(mesh_core::service_stream::MAX_STREAMS, |m| m.max_streams);
        anyhow::ensure!((1..=mesh_core::service_stream::MAX_STREAMS).contains(&limit), "invalid max_streams");
        let streams = Arc::new(Semaphore::new(limit));
        let transport = Arc::new(match mesh {
            Some(mut mesh_config) => {
                mesh_config.max_request_bytes = config.max_request_bytes;
                mesh_config.executors = config.executors.clone();
                let transport = Arc::new(MeshTransport::start(mesh_config).await?);
                eprintln!("node_id={}", transport.node_id());
                for address in transport.bound_sockets() { eprintln!("listen={address}"); }
                if leader {
                    if let Some(entry) = config.https_entry.clone() {
                        entry.start(transport.clone(), view.clone(), streams.clone(), &config.entry_status)?;
                    }
                    let mesh = transport.clone();
                    let view = view.clone();
                    tokio::spawn(async move {
                        mesh.run_leader(|state| *view.lock().unwrap() = json!(state)).await
                    });
                }
                let publisher = transport.clone();
                tokio::spawn(async move { let _ = publisher.load_gossip.publish(&publisher).await; });
                Some(transport)
            }
            None => None,
        });
        service_watch::remember_restarts_beside(&socket);
        let slots = Arc::new(Semaphore::new(8));
        let sends = Sends::default();
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        let serving = async {
            loop {
                let permit = slots.clone().acquire_owned().await?;
                // Out of descriptors, the daemon keeps its streams and tries again.
                let stream = match listener.accept().await {
                    Ok((stream, _)) => stream,
                    Err(_) => { tokio::time::sleep(ACCEPT_RETRY).await; continue; }
                };
                let uid = owned.uid();
                let config = config.clone();
                let local_id = local_id.clone();
                let transport = transport.clone();
                let health = health.clone();
                let view = view.clone();
                let sticky = sticky.clone();
                let streams = streams.clone();
                let sends = sends.clone();
                tokio::spawn(async move {
                    let handled = timeout(request_budget, handle(stream, uid, config, local_id, transport.clone(), health, view, sticky)).await;
                    drop(permit);
                    let _ = match handled {
                        Ok(Ok(Some(Remote::Stream(up)))) => run_stream(up, transport, streams).await,
                        // A caller that stays but does not read its answer must not keep the slot.
                        Ok(Ok(Some(Remote::Send(forward)))) => timeout(request_budget, run_send(forward, transport, sends)).await.unwrap_or(Ok(())),
                        _ => Ok(()),
                    };
                });
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        let result = tokio::select! {
            result = serving => result,
            _ = terminate.recv() => Ok(()),
            _ = interrupt.recv() => Ok(()),
        };
        drop(listener);
        if let Some(transport) = &*transport {
            let _ = timeout(FAREWELL, transport.shutdown()).await;
        }
        // The socket goes last: a missing one tells a supervisor that this daemon is done.
        drop(generation);
        result
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_a_refused_connection_to_the_same_socket_authorizes_removal() {
        use std::io::ErrorKind::*;
        for (probe, same, expected) in [
            (Ok(()), true, ExistingSocket::Live),
            (Err(ConnectionRefused), true, ExistingSocket::Remove),
            (Err(ConnectionRefused), false, ExistingSocket::Keep),
            (Err(PermissionDenied), true, ExistingSocket::Keep),
            (Err(NotFound), true, ExistingSocket::Keep),
            (Err(WouldBlock), true, ExistingSocket::Keep),
        ] {
            assert_eq!(existing_socket(probe, same), expected, "{probe:?}, same={same}");
        }
    }
    #[tokio::test]
    async fn scheduler_requires_fresh_capability_for_embeddings() -> anyhow::Result<()> {
        use mesh_core::iroh_transport::{Config, MeshTransport, Peer};
        let dir = tempfile::tempdir()?;
        let client_key = iroh::SecretKey::generate();
        std::fs::write(dir.path().join("client"), client_key.to_bytes())?;
        let worker = Arc::new(MeshTransport::start(Config {
            key_path: Some(dir.path().join("worker")),
            bind_addr: Some("127.0.0.1:0".parse()?),
            executors: [("embeddings".into(), vec!["/bin/cat".into()])].into(),
            peers: vec![Peer { node_id: client_key.public(), addresses: vec![], relay_url: None }],
            ..Config::default()
        }).await?);
        let second = Arc::new(MeshTransport::start(Config {
            key_path: Some(dir.path().join("second")),
            bind_addr: Some("127.0.0.1:0".parse()?),
            executors: [("embeddings".into(), vec!["/bin/cat".into()])].into(),
            peers: vec![Peer { node_id: client_key.public(), addresses: vec![], relay_url: None }],
            ..Config::default()
        }).await?);
        let client = MeshTransport::start(Config {
            key_path: Some(dir.path().join("client")),
            bind_addr: Some("127.0.0.1:0".parse()?),
            peers: vec![Peer { node_id: worker.node_id(), addresses: worker.bound_sockets(), relay_url: None }, Peer { node_id: second.node_id(), addresses: second.bound_sockets(), relay_url: None }],
            ..Config::default()
        }).await?;
        assert_eq!(client.run_task(worker.node_id(), "direct", "embeddings", b"hello", Duration::from_secs(3), Duration::from_secs(3)).await.unwrap(), b"hello");
        assert_eq!(client.run_task(second.node_id(), "direct", "embeddings", b"hello", Duration::from_secs(3), Duration::from_secs(3)).await.unwrap(), b"hello");
        let body = serde_json::to_vec(&json!({"task":{"task_id":"synthetic","class":"embeddings","deadline_s":5,"max_attempts":1},"input_base64":"aGVsbG8=","mode":"mesh"}))?;
        let result = run_task(&body, &ExecutorConfig::default(), "local", Some(&client), &Mutex::default(), &Sticky::default()).await.unwrap();
        assert!(result.is_err(), "unadvertised worker was selected: {result:?}");
        // Actual authenticated gossip; the second eligible resource has a longer queue.
        worker.load_gossip.set_queue_len(0);
        second.load_gossip.set_queue_len(5);
        let w = worker.clone();
        let s = second.clone();
        let publish1 = tokio::spawn(async move { w.load_gossip.publish(&w).await });
        let publish2 = tokio::spawn(async move { s.load_gossip.publish(&s).await });
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if client.load_gossip.table.snapshot().iter().filter(|(x, _, stale)| !stale && x.classes_supported.contains(&"embeddings".to_owned())).count() == 2 { break; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await?;
        let result = run_task(&body, &ExecutorConfig::default(), "local", Some(&client), &Mutex::default(), &Sticky::default()).await.unwrap()?;
        assert_eq!(result["served_by"], worker.node_id().to_string());
        assert_eq!(data_encoding::BASE64.decode(result["result_base64"].as_str().unwrap().as_bytes())?, b"hello");
        let unavailable = Mutex::new([(worker.node_id().to_string(), Instant::now() + Duration::from_secs(30))].into());
        let result = run_task(&body, &ExecutorConfig::default(), "local", Some(&client), &unavailable, &Sticky::default()).await.unwrap()?;
        assert_eq!(result["served_by"], second.node_id().to_string());
        assert_eq!(data_encoding::BASE64.decode(result["result_base64"].as_str().unwrap().as_bytes())?, b"hello");
        let mut restricted:Value=serde_json::from_slice(&body)?;
        restricted["allowed_nodes"]=json!([second.node_id().to_string()]);
        let result=run_task(&serde_json::to_vec(&restricted)?,&ExecutorConfig::default(),"local",Some(&client),&Mutex::default(),&Sticky::default()).await.unwrap()?;
        assert_eq!(result["served_by"],second.node_id().to_string());
        restricted["allowed_nodes"]=json!([]);
        assert!(run_task(&serde_json::to_vec(&restricted)?,&ExecutorConfig::default(),"local",Some(&client),&Mutex::default(),&Sticky::default()).await.unwrap().is_err());
        for (mut load,_,_) in client.load_gossip.table.snapshot() {
            load.hlc.physical_ms+=1_000_000; load.warm_classes=vec!["embeddings".into()]; load.warm_only_supported=false;
            client.load_gossip.table.observe(load);
        }
        restricted["allowed_nodes"]=json!([worker.node_id().to_string(),second.node_id().to_string()]);
        restricted["warm_only"]=true.into();
        assert!(run_task(&serde_json::to_vec(&restricted)?,&ExecutorConfig::default(),"local",Some(&client),&Mutex::default(),&Sticky::default()).await.unwrap().is_err(),"old peer without warm-only enforcement must be excluded");
        for (mut load,_,_) in client.load_gossip.table.snapshot() {
            load.hlc.physical_ms+=1_000_000; load.warm_only_supported=true;
            client.load_gossip.table.observe(load);
        }
        assert!(run_task(&serde_json::to_vec(&restricted)?,&ExecutorConfig::default(),"local",Some(&client),&Mutex::default(),&Sticky::default()).await.unwrap().is_err(),"stale warm hint must not let argv worker start");
        publish1.abort(); publish2.abort();
        let _ = publish1.await; let _ = publish2.await;
        client.close().await;
        Arc::try_unwrap(second).ok().unwrap().close().await;
        Arc::try_unwrap(worker).ok().unwrap().close().await;
        Ok(())
    }
    #[test]
    fn only_owner_and_privileged_local_product_can_use_private_socket() {
        assert!(allowed_peer(1000,1000));
        assert!(allowed_peer(1000,0));
        assert!(!allowed_peer(1000,1001));
    }
    #[tokio::test]
    async fn foreign_socket_credential_rejected_before_reading_headers() {
        let (stream, _client) = UnixStream::pair().unwrap();
        let caller = stream.peer_cred().unwrap().uid();
        if caller == 0 { return; } // Root is explicitly allowed for every owner.
        let result = handle(stream, caller ^ 1, Arc::default(), Arc::default(),
            Arc::new(None), Arc::default(), Arc::default(), Arc::default()).await;
        assert_eq!(result.err().unwrap().to_string(), "foreign Unix peer");
    }
    #[test]
    fn stateless_call_keeps_ids_and_does_not_learn_other_call_topology() {
        let result = dispatch("/v1/normalize", br#"{"local_host_id":"a","known_hosts":["b"],"hosts":"b","request_id":"keep","origin_host":"a","hop_count":0}"#).unwrap();
        assert_eq!(result["hosts"], json!(["b"])); assert_eq!(result["request_id"], "keep");
        assert!(dispatch("/v1/normalize", br#"{"local_host_id":"c","known_hosts":[],"hosts":"b"}"#).is_err());
    }
    #[test]
    fn forwarded_wildcard_and_overflow_are_rejected() {
        assert!(dispatch("/v1/normalize", br#"{"local_host_id":"a","known_hosts":["b"],"hosts":"*","hop_count":1}"#).is_err());
        let peers:Vec<_>=(0..101).map(|n| n.to_string()).collect();
        assert!(dispatch("/v1/normalize", &serde_json::to_vec(&json!({"local_host_id":"a","known_hosts":peers})).unwrap()).is_err());
    }
}
