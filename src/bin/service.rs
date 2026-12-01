//! One local Rust process for non-Rust consumers. No stdio workers.
//! The authenticated product edge supplies already-authorized topology per call.
//! This endpoint retains no profiles, tokens, session data or request IDs.
use anyhow::{anyhow, Context, Result};
use mesh_core::{request::{normalize_request, HostsInput}, task::{plan_with_health, update_health, AttemptLog, Mode, NodeAttempt, NodeCaps, NodeHealth, Step, TaskSpec as RunTaskSpec}, topology::Topology, topology_cache::TopologySnapshot};
use mesh_core::placement::{place, retry_plan, HopInfo, PlacementNode, TaskSpec};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt}, path::PathBuf, sync::{Arc, Mutex}, time::{Duration, Instant}};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{UnixListener, UnixStream}, sync::Semaphore, time::{timeout, timeout_at}};
use mesh_core::iroh_transport::{run_executor, task_wire_limit, ExecutorSpec, MeshTransport, TaskDispatchError};

const DEFAULT_TASK_MAX_INPUT_BYTES: usize = 512 * 1024 * 1024;

fn accepts_http_body(length: usize, max_input_bytes: usize) -> bool {
    length <= task_wire_limit(max_input_bytes)
}

fn validate_task_input(input: &[u8], max_input_bytes: usize) -> Result<()> {
    if input.len() > max_input_bytes {
        return Err(anyhow!("task input exceeds task_max_input_bytes={max_input_bytes}"));
    }
    Ok(())
}

#[derive(Deserialize)]
struct TaskRunRequest { task: RunTaskSpec, input_base64: String, mode: Mode }
#[derive(Serialize)]
struct TaskRunResponse { status: &'static str, result_base64: String, served_by: String }
#[derive(Deserialize)]
struct ExecutorConfig {
    executors: std::collections::BTreeMap<String, ExecutorSpec>,
    #[serde(default = "default_task_max_input_bytes")]
    task_max_input_bytes: usize,
    #[serde(default = "default_first_response_ms")]
    task_first_response_ms: u32,
    #[serde(default = "default_cooldown_ms")]
    task_cooldown_ms: u32,
}

fn default_first_response_ms() -> u32 { 1500 }
fn default_cooldown_ms() -> u32 { 30_000 }
fn default_task_max_input_bytes() -> usize { DEFAULT_TASK_MAX_INPUT_BYTES }

impl Default for ExecutorConfig {
    fn default() -> Self {
        Self {
            executors: Default::default(),
            task_max_input_bytes: default_task_max_input_bytes(),
            task_first_response_ms: default_first_response_ms(),
            task_cooldown_ms: default_cooldown_ms(),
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

async fn handle(mut stream: UnixStream, uid: u32, config: Arc<ExecutorConfig>, local_id: Arc<String>, transport: Arc<Option<Arc<MeshTransport>>>, health: Arc<Mutex<NodeHealth>>) -> Result<()> {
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
    if parts.next() != Some("POST") { return Err(anyhow!("POST required")); }
    let path = parts.next().ok_or_else(|| anyhow!("missing operation"))?;
    if parts.next() != Some("HTTP/1.1") || parts.next().is_some() { return Err(anyhow!("invalid request line")); }
    let mut length = None;
    let mut content_type = None;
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
            _ => (),
        }
    }
    let length = length.ok_or_else(|| anyhow!("content length required"))?;
    let max_http_body = task_wire_limit(config.task_max_input_bytes);
    if !accepts_http_body(length, config.task_max_input_bytes)
        || content_type != Some("application/json")
    {
        return Err(anyhow!("invalid bounded JSON request: body exceeds task_max_input_bytes={} overhead cap={max_http_body}", config.task_max_input_bytes));
    }
    let mut body = vec![0; length]; stream.read_exact(&mut body).await?;
    // Never include input, credentials, URLs or parser messages in a public error.
    let task_value = if path == "/v1/task/run" {
        run_task(&body, &config, &local_id, transport.as_ref().as_deref(), &health).await
    } else { None };
    let (status, value) = match task_value {
        Some(Ok(value)) => ("200 OK", value),
        Some(Err(error)) => ("200 OK", json!({"status":"failed","error":error.to_string()})),
        None => match dispatch(path, &body) {
        Ok(value) => ("200 OK", value),
        Err(_) => ("400 Bad Request", json!({"error":"core_request_rejected"})),
        }
    };
    let body = serde_json::to_vec(&value)?;
    if body.len() > 1024 * 1024 { return Err(anyhow!("response too large")); }
    let header = format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
    stream.write_all(header.as_bytes()).await?; stream.write_all(&body).await?;
    stream.shutdown().await?;
    Ok(())
}

#[cfg(test)]
mod body_limit_tests {
    use super::{accepts_http_body, default_task_max_input_bytes, validate_task_input, ExecutorConfig};

    #[test]
    fn accepts_json_envelope_over_one_megabyte_but_keeps_finite_cap() {
        assert!(accepts_http_body(1024 * 1024 + 1, default_task_max_input_bytes()));
        assert!(!accepts_http_body(512 * 1024 * 1024 + 1, 1024));
    }

    #[test]
    fn task_input_limit_override_is_loaded_from_config() {
        let config: ExecutorConfig = serde_json::from_str(
            r#"{"executors":{},"task_max_input_bytes":12345}"#,
        ).unwrap();
        assert_eq!(config.task_max_input_bytes, 12345);
    }

    #[test]
    fn over_limit_error_names_value_and_config_key() {
        let error = validate_task_input(&[0; 11], 10).unwrap_err().to_string();
        assert!(error.contains("task_max_input_bytes=10"));
    }
}

async fn run_task(
    body: &[u8],
    config: &ExecutorConfig,
    local_id: &str,
    transport: Option<&MeshTransport>,
    health: &Mutex<NodeHealth>,
) -> Option<Result<Value>> {
    let request: TaskRunRequest = serde_json::from_slice(body).ok()?;
    let task = request.task;
    if task.task_id.is_empty() || task.class.is_empty() || task.deadline_s == 0 {
        return None;
    }
    let input = data_encoding::BASE64.decode(request.input_base64.as_bytes()).ok()?;
    if let Err(error) = validate_task_input(&input, config.task_max_input_bytes) {
        return Some(Err(error));
    }
    let deadline = tokio::time::Instant::now()
        + Duration::from_secs(task.deadline_s);
    let cooldown = Duration::from_millis(config.task_cooldown_ms.into());
    let first_response_cap = Duration::from_millis(config.task_first_response_ms.into());
    let mut nodes = Vec::new();
    if let Some(transport) = transport.filter(|_| request.mode != Mode::Embedded) {
        let local = transport.node_id();
        let mut candidates: Vec<iroh::EndpointId> = transport.load_gossip.table.snapshot()
            .into_iter()
            .filter(|(load, _, stale)| !stale && load.classes_supported.contains(&task.class))
            .filter_map(|(load, _, _)| load.node_id.parse().ok())
            .filter(|node| *node != local)
            .collect();
        for peer in transport.peer_ids() {
            if peer != local && !candidates.contains(&peer) {
                candidates.push(peer);
            }
        }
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
                    let executor = config.executors.get(&task.class).context("no local executor")?;
                    let result = tokio::time::timeout(
                        Duration::from_secs(executor.deadline_s(&task.class)),
                        run_executor(executor.command(), &input),
                    ).await.context("executor deadline exceeded")?.map_err(|_| anyhow!("executor failed"))?;
                    return task_response(&result, local_id);
                }
                Step::Fail { reason } => return Err(anyhow!(last_error.unwrap_or(reason))),
                Step::Dispatch { node } => {
                    let transport = transport.context("mesh unavailable")?;
                    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                    let budget = first_response_cap.min(remaining / 4);
                    let result = transport.run_task(node.parse()?, &task.task_id, &task.class, &input, budget).await;
                    let observed = Instant::now();
                    let (outcome, error) = match &result {
                        Ok(_) => (Some(NodeAttempt::Success), ""),
                        Err(TaskDispatchError::Unreachable) => (
                            Some(NodeAttempt::Unreachable), "mesh task unreachable",
                        ),
                        Err(TaskDispatchError::FirstResponseTimeout) => (
                            Some(NodeAttempt::FirstResponseTimeout), "mesh task first response timeout",
                        ),
                        Err(TaskDispatchError::InvalidResponse) => (None, "mesh task response failed"),
                    };
                    if let Some(outcome) = outcome {
                        let mut health = health.lock().unwrap();
                        *health = update_health(&health, &[(node.clone(), observed, outcome)], observed, cooldown);
                    }
                    if let Ok(result) = result {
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
    if args.next().as_deref() != Some("--socket") { return Err(anyhow!("usage: mesh-core-service --socket PRIVATE_PATH")); }
    let socket = PathBuf::from(args.next().ok_or_else(|| anyhow!("socket path required"))?);
    let config_path = match args.next() { Some(flag) if flag == "--config" => Some(PathBuf::from(args.next().ok_or_else(|| anyhow!("config path required"))?)), Some(_) => return Err(anyhow!("unknown argument")), None => None };
    let mesh_config_path = match args.next() { Some(flag) if flag == "--mesh-config" => Some(PathBuf::from(args.next().ok_or_else(|| anyhow!("mesh config path required"))?)), Some(_) => return Err(anyhow!("unknown argument")), None => None };
    if !socket.is_absolute() { return Err(anyhow!("exact absolute socket required")); }
    let config = Arc::new(match config_path { Some(path) => serde_json::from_slice::<ExecutorConfig>(&std::fs::read(path)?)?, None => ExecutorConfig::default() });
    if config.task_first_response_ms == 0 {
        return Err(anyhow!("task_first_response_ms must be positive"));
    }
    let health = Arc::new(Mutex::new(NodeHealth::new()));
    let local_id = Arc::new(std::env::var("MESH_NODE_ID").unwrap_or_else(|_| "local".into()));
    let parent = socket.parent().ok_or_else(|| anyhow!("private parent required"))?;
    let metadata = std::fs::symlink_metadata(parent)?;
    if !metadata.is_dir() || metadata.permissions().mode() & 0o777 != 0o700 || parent.canonicalize()? != parent {
        return Err(anyhow!("canonical private directory required"));
    }
    // Refuse any existing socket/file; never adopt or unlink another generation.
    if std::fs::symlink_metadata(&socket).is_ok() { return Err(anyhow!("socket already exists")); }
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(async {
        let transport = Arc::new(match mesh_config_path {
            Some(path) => {
                let mut mesh_config = mesh_core::iroh_transport::Config::from_file(&path)?;
                mesh_config.executors = config.executors.clone();
                let transport = Arc::new(MeshTransport::start(mesh_config).await?);
                eprintln!("node_id={}", transport.node_id());
                for address in transport.bound_sockets() { eprintln!("listen={address}"); }
                let publisher = transport.clone();
                tokio::spawn(async move { let _ = publisher.load_gossip.publish(&publisher).await; });
                Some(transport)
            }
            None => None,
        });
        let listener = UnixListener::bind(&socket).context("bind private core socket")?;
        let owned = std::fs::symlink_metadata(&socket)?;
        let _generation = OwnedSocket { path: socket.clone(), dev: owned.dev(), inode: owned.ino(), uid: owned.uid() };
        std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))?;
        if owned.uid() != metadata.uid() { return Err(anyhow!("private directory owner mismatch")); }
        let slots = Arc::new(Semaphore::new(8));
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        let serving = async {
            loop {
                let permit = slots.clone().acquire_owned().await?;
                let (stream, _) = listener.accept().await?;
                let uid = owned.uid();
                let config = config.clone();
                let local_id = local_id.clone();
                let transport = transport.clone();
                let health = health.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let _ = timeout(Duration::from_secs(30), handle(stream, uid, config, local_id, transport, health)).await;
                });
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        tokio::select! {
            result = serving => result,
            _ = terminate.recv() => Ok(()),
            _ = interrupt.recv() => Ok(()),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_owner_and_privileged_local_product_can_use_private_socket() {
        assert!(allowed_peer(1000,1000));
        assert!(allowed_peer(1000,0));
        assert!(!allowed_peer(1000,1001));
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
