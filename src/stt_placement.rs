#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn real_broker_status_rounds_conservatively_and_skips_busy_nodes() {
        let status: Status = serde_json::from_str(r#"{"gpu":{"total_mb":12288.0,"free_mb":10899.9,"ts":1797503328.932585},"active_leases":[{"model_id":"mesh-whisper-large-v3","client_id":"stt","state":"loaded_idle","footprint_mb":1024.1},{"model_id":"other","client_id":"x","state":"loaded_idle","footprint_mb":null}],"queue":[]}"#).unwrap();
        let probe = Probe {
            idle: true,
            reclaimable_mb: 0,
            free_mb: 12000,
            uuid: "gpu".into(),
        };
        let candidate = candidate_for(0, &probe, &status).unwrap();
        assert_eq!(candidate.free_mb, 10899);
        assert!(candidate.warm);
        let mut status = status;
        status.gpu.free_mb = 12000.0;
        assert_eq!(candidate_for(0, &probe, &status).unwrap().free_mb, 11263);
        status.queue = serde_json::json!([{}]);
        assert!(candidate_for(0, &probe, &status).is_err());
        status.queue = serde_json::json!([]);
        assert!(candidate_for(
            0,
            &Probe {
                idle: false,
                ..probe
            },
            &status
        )
        .is_err());
        status.active_leases[1].state = "running".into();
        assert!(candidate_for(
            0,
            &Probe {
                idle: true,
                reclaimable_mb: 0,
                free_mb: 12000,
                uuid: "gpu".into()
            },
            &status
        )
        .is_err());
    }
    #[test]
    fn hold_must_report_enough_memory() {
        assert!(!hold_sufficient(
            &HoldReply {
                ok: true,
                free_mb: 2047
            },
            2048
        ));
        assert!(!hold_sufficient(
            &HoldReply {
                ok: false,
                free_mb: 2048
            },
            2048
        ));
        assert!(hold_sufficient(
            &HoldReply {
                ok: true,
                free_mb: 2048
            },
            2048
        ));
    }
    #[tokio::test]
    async fn unhealthy_provider_is_not_a_candidate() {
        use tokio::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let n = socket.read(&mut request).await.unwrap();
            assert!(std::str::from_utf8(&request[..n])
                .unwrap()
                .starts_with("GET /health "));
            socket.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
        });
        let node = Node {
            endpoint,
            broker: "127.0.0.1:1".parse().unwrap(),
            guard: "127.0.0.1:1".parse().unwrap(),
            local: true,
        };
        assert!(inspect(0, &node).await.is_err());
        server.await.unwrap();
    }
    /// A provider whose CPU standby may answer after this many milliseconds.
    async fn provider(standby_ms: u64) -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 1024];
                let _ = socket.read(&mut request).await.unwrap();
                let body = format!(r#"{{"status":"ok","standby_ms":{{"large-v3":{standby_ms}}}}}"#);
                let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n", body.len());
                let _ = socket
                    .write_all(format!("{head}Connection: close\r\n\r\n{body}").as_bytes())
                    .await;
            }
        });
        endpoint
    }

    #[tokio::test]
    async fn a_loaded_standby_answers_when_no_card_is_free() {
        // Nobody listens on the broker and guard ports: no card can be placed.
        let node = |endpoint, local| Node {
            endpoint,
            broker: "127.0.0.1:1".parse().unwrap(),
            guard: "127.0.0.1:1".parse().unwrap(),
            local,
        };
        let (slow, quick) = (provider(60_000).await, provider(50).await);
        let nodes = [node(slow, true), node(quick, false)];
        let group = "0123456789abcdef0123456789abcdef";
        let soon = || Instant::now() + Duration::from_secs(1);
        let state = Arc::new(Mutex::new(State::default()));
        let (target, hold) = acquire(&nodes, state.clone(), group, Stage::Asr, soon())
            .await
            .unwrap();
        assert_eq!(target, quick);
        assert!(hold.is_none());
        // Splitting a recording by speakers has no CPU standby.
        assert!(acquire(&nodes, state, group, Stage::Diarization, soon())
            .await
            .is_err());
    }
    #[test]
    fn stage_and_group_are_strict() {
        assert!(request_stage("0123456789abcdef0123456789abcdef", "asr").is_some());
        assert!(request_stage("0123456789abcdef0123456789abcdeF", "asr").is_none());
        assert!(request_stage("0123456789abcdef0123456789abcdef", "other").is_none());
    }

    #[test]
    fn policy_prefers_distinct_then_reclaim_and_accounts_pending() {
        let a = Candidate {
            index: 0,
            uuid: "a".into(),
            free_mb: 7000,
            reclaimable_mb: 0,
            idle: true,
            warm: false,
        };
        let b = Candidate {
            index: 1,
            uuid: "b".into(),
            free_mb: 3000,
            reclaimable_mb: 5000,
            idle: true,
            warm: false,
        };
        let mut state = State::default();
        state.reservations.push(Reservation {
            id: 1,
            group: "0123456789abcdef0123456789abcdef".into(),
            uuid: "a".into(),
            need_mb: 0,
        });
        let choice = choose(
            &[a.clone(), b.clone()],
            &state,
            "0123456789abcdef0123456789abcdef",
            Stage::Diarization,
        )
        .unwrap();
        assert_eq!(choice.0, 1);
        assert!(!choice.2);
        state.reservations.push(Reservation {
            id: 2,
            group: "other".into(),
            uuid: "b".into(),
            need_mb: 2000,
        });
        let choice = choose(
            &[a, b],
            &state,
            "0123456789abcdef0123456789abcdef",
            Stage::Diarization,
        )
        .unwrap();
        assert_eq!(choice.0, 0);
    }
    #[test]
    fn warm_asr_and_active_reclaim_rules() {
        let mut c = Candidate {
            index: 0,
            uuid: "a".into(),
            free_mb: 0,
            reclaimable_mb: 9000,
            idle: false,
            warm: true,
        };
        assert!(choose(&[c.clone()], &State::default(), "group", Stage::Asr).is_none());
        c.idle = true;
        assert_eq!(
            choose(&[c.clone()], &State::default(), "group", Stage::Asr),
            Some((0, 0, false))
        );
        c.idle = false;
        c.warm = false;
        assert!(choose(&[c.clone()], &State::default(), "group", Stage::Asr).is_none());
        c.idle = true;
        assert_eq!(
            choose(&[c], &State::default(), "group", Stage::Asr),
            Some((0, 5712, true))
        );
    }
    #[tokio::test]
    async fn hold_protocol_keeps_socket_until_drop() {
        use tokio::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(socket);
            let mut request = String::new();
            reader.read_line(&mut request).await.unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&request).unwrap(),
                serde_json::json!({"op":"hold", "need_mb":2048, "reclaim":false})
            );
            reader
                .get_mut()
                .write_all(b"{\"ok\":true,\"free_mb\":4096}\n")
                .await
                .unwrap();
            let mut tail = Vec::new();
            reader.read_to_end(&mut tail).await.unwrap();
            assert!(tail.is_empty());
        });
        let mut socket = TcpStream::connect(addr).await.unwrap();
        let reply: HoldReply = line(
            &mut socket,
            serde_json::json!({"op":"hold", "need_mb":2048, "reclaim":false}),
        )
        .await
        .unwrap();
        assert!(reply.ok);
        let state = Arc::new(Mutex::new(State {
            reservations: vec![Reservation {
                id: 1,
                group: "g".into(),
                uuid: "u".into(),
                need_mb: 2048,
            }],
            next_id: 1,
        }));
        let hold = Hold {
            socket: Some(socket),
            state: state.clone(),
            id: 1,
        };
        assert!(!peer.is_finished());
        drop(hold);
        peer.await.unwrap();
        assert!(state.lock().await.reservations.is_empty());
    }

    #[test]
    fn validates_loopback_nodes_and_single_local() {
        let node: Node = serde_json::from_str(r#"{"endpoint":"127.0.0.1:1","broker":"127.0.0.1:2","guard":"127.0.0.1:3","local":true}"#).unwrap();
        assert!(validate_nodes(&[]));
        assert!(validate_nodes(std::slice::from_ref(&node)));
        let mut other = node.clone();
        other.local = false;
        assert!(validate_nodes(&[node.clone(), other.clone()]));
        assert!(!validate_nodes(&[other.clone()]));
        assert!(!validate_nodes(&[node.clone(), node.clone()]));
        other.guard = "192.0.2.1:3".parse().unwrap();
        assert!(!validate_nodes(&[node.clone(), other]));
        other = node.clone();
        other.endpoint = "127.0.0.1:0".parse().unwrap();
        assert!(!validate_nodes(&[other]));
    }
}
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Bytes, Request};
use serde::Deserialize;
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::Mutex,
    time::{timeout, Instant},
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Node {
    endpoint: SocketAddr,
    broker: SocketAddr,
    guard: SocketAddr,
    local: bool,
}

const ASR_MODEL: &str = "large-v3";
const ASR_LEASE: &str = "mesh-whisper-large-v3";

#[derive(Clone, Copy, Debug)]
pub(super) enum Stage {
    Asr,
    Diarization,
    DiarizationLocal,
}

pub(super) fn request_stage(group: &str, stage: &str) -> Option<Stage> {
    if group.len() != 32
        || !group
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    match stage {
        "asr" => Some(Stage::Asr),
        "diarization" => Some(Stage::Diarization),
        "diarization-local" => Some(Stage::DiarizationLocal),
        _ => None,
    }
}

#[derive(Default)]
pub(super) struct State {
    reservations: Vec<Reservation>,
    next_id: u64,
}
struct Reservation {
    id: u64,
    group: String,
    uuid: String,
    need_mb: u64,
}
#[derive(Clone)]
struct Candidate {
    index: usize,
    uuid: String,
    free_mb: u64,
    reclaimable_mb: u64,
    idle: bool,
    warm: bool,
}

fn choose(
    candidates: &[Candidate],
    state: &State,
    group: &str,
    stage: Stage,
) -> Option<(usize, u64, bool)> {
    candidates
        .iter()
        .filter_map(|c| {
            if !c.idle {
                return None;
            }
            let need = match stage {
                Stage::Asr if c.warm => 0,
                Stage::Asr => 5712,
                _ => 2048,
            };
            let reserved = state
                .reservations
                .iter()
                .filter(|r| r.uuid == c.uuid)
                .fold(0u64, |sum, r| sum.saturating_add(r.need_mb));
            let free = c.free_mb.saturating_sub(reserved);
            let reclaim = free < need;
            if reclaim && (!c.idle || reserved != 0 || free.saturating_add(c.reclaimable_mb) < need)
            {
                return None;
            }
            let sibling = state
                .reservations
                .iter()
                .any(|r| r.uuid == c.uuid && r.group == group);
            Some((
                (reclaim, sibling, !c.warm, c.index),
                (c.index, need, reclaim),
            ))
        })
        .min_by_key(|entry| entry.0)
        .map(|entry| entry.1)
}

#[derive(Deserialize)]
struct Probe {
    idle: bool,
    reclaimable_mb: u64,
    free_mb: u64,
    uuid: String,
}
#[derive(Deserialize)]
struct HoldReply {
    ok: bool,
    free_mb: u64,
}
fn hold_sufficient(reply: &HoldReply, need: u64) -> bool {
    reply.ok && reply.free_mb >= need
}
#[derive(Deserialize)]
struct Status {
    gpu: Gpu,
    active_leases: Vec<Lease>,
    queue: serde_json::Value,
}
#[derive(Deserialize)]
struct Gpu {
    free_mb: f64,
    total_mb: f64,
}
#[derive(Deserialize)]
struct Lease {
    model_id: String,
    state: String,
    footprint_mb: Option<f64>,
}
fn floor_mb(value: f64) -> anyhow::Result<u64> {
    anyhow::ensure!(
        value.is_finite() && value >= 0.0 && value < u64::MAX as f64,
        "invalid GPU memory"
    );
    Ok(value.floor() as u64)
}
fn ceil_mb(value: f64) -> anyhow::Result<u64> {
    anyhow::ensure!(
        value.is_finite() && value >= 0.0 && value < u64::MAX as f64,
        "invalid lease memory"
    );
    Ok(value.ceil() as u64)
}
fn candidate_for(index: usize, probe: &Probe, status: &Status) -> anyhow::Result<Candidate> {
    anyhow::ensure!(
        probe.idle && status.queue.as_array().is_some_and(Vec::is_empty),
        "GPU busy"
    );
    let total = floor_mb(status.gpu.total_mb)?;
    let broker_free = floor_mb(status.gpu.free_mb)?;
    anyhow::ensure!(
        status.gpu.free_mb <= status.gpu.total_mb,
        "invalid broker status"
    );
    let mut reserved = 0u64;
    for lease in &status.active_leases {
        if let Some(footprint) = lease.footprint_mb {
            reserved = reserved.saturating_add(ceil_mb(footprint)?);
        } else {
            anyhow::ensure!(
                lease.state == "loaded_idle",
                "unknown active lease footprint"
            );
        }
    }
    let warm = status
        .active_leases
        .iter()
        .any(|l| l.model_id == ASR_LEASE && l.state == "loaded_idle");
    Ok(Candidate {
        index,
        uuid: probe.uuid.clone(),
        free_mb: probe
            .free_mb
            .min(broker_free)
            .min(total.saturating_sub(reserved)),
        reclaimable_mb: probe.reclaimable_mb,
        idle: probe.idle,
        warm,
    })
}

async fn line<T: serde::de::DeserializeOwned>(
    socket: &mut TcpStream,
    value: serde_json::Value,
) -> anyhow::Result<T> {
    let mut bytes = serde_json::to_vec(&value)?;
    bytes.push(b'\n');
    socket.write_all(&bytes).await?;
    let mut reader = BufReader::new(socket.take(8193));
    let mut response = Vec::new();
    reader.read_until(b'\n', &mut response).await?;
    anyhow::ensure!(
        response.len() <= 8192 && response.last() == Some(&b'\n'),
        "invalid guard response"
    );
    Ok(serde_json::from_slice(&response)?)
}

async fn inspect(index: usize, node: &Node) -> anyhow::Result<Candidate> {
    health(node).await?;
    let mut guard = TcpStream::connect(node.guard).await?;
    let probe: Probe = line(&mut guard, serde_json::json!({"op":"probe"})).await?;
    anyhow::ensure!(
        !probe.uuid.is_empty()
            && probe.uuid.len() <= 128
            && probe
                .uuid
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
        "invalid GPU UUID"
    );
    let request = Request::builder()
        .method("GET")
        .uri("/v1/status")
        .header("host", "localhost")
        .header("connection", "close")
        .body(Full::new(Bytes::new()))?;
    let response = super::send(
        TcpStream::connect(node.broker).await?,
        request,
        Duration::from_secs(2),
    )
    .await?;
    anyhow::ensure!(response.status().is_success(), "broker unavailable");
    let data = Limited::new(response.into_body(), 1024 * 1024)
        .collect()
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?
        .to_bytes();
    let status: Status = serde_json::from_slice(&data)?;
    candidate_for(index, &probe, &status)
}

/// How long to wait for a card before the CPU standby of a provider may answer.
/// The provider names it in /health: {"standby_ms": {"large-v3": 1000}}, only
/// while a standby for the model is loaded.
#[derive(Deserialize, Default)]
struct Health {
    #[serde(default)]
    standby_ms: std::collections::BTreeMap<String, u64>,
}

async fn health(node: &Node) -> anyhow::Result<Health> {
    let request = Request::builder()
        .method("GET")
        .uri("/health")
        .header("host", "localhost")
        .header("connection", "close")
        .body(Full::new(Bytes::new()))?;
    let response = super::send(
        TcpStream::connect(node.endpoint).await?,
        request,
        Duration::from_secs(2),
    )
    .await?;
    anyhow::ensure!(response.status().is_success(), "provider unavailable");
    let data = Limited::new(response.into_body(), 64 * 1024)
        .collect()
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?
        .to_bytes();
    // An older provider may answer anything: it then simply has no standby.
    Ok(serde_json::from_slice(&data).unwrap_or_default())
}

/// The provider whose standby may answer soonest.
async fn standby(nodes: &[Node]) -> Option<(SocketAddr, Duration)> {
    let mut lookups = tokio::task::JoinSet::new();
    for node in nodes.iter().cloned() {
        lookups.spawn(async move {
            let health = timeout(Duration::from_secs(2), health(&node))
                .await
                .ok()?
                .ok()?;
            let wait = *health.standby_ms.get(ASR_MODEL)?;
            Some((node.endpoint, Duration::from_millis(wait)))
        });
    }
    let mut best: Option<(SocketAddr, Duration)> = None;
    while let Some(answer) = lookups.join_next().await {
        if let Ok(Some(found)) = answer {
            if best.is_none_or(|best| found.1 < best.1) {
                best = Some(found);
            }
        }
    }
    best
}

pub(super) struct Hold {
    socket: Option<TcpStream>,
    state: Arc<Mutex<State>>,
    id: u64,
}
fn release(state: Arc<Mutex<State>>, id: u64) {
    if let Ok(mut locked) = state.try_lock() {
        locked.reservations.retain(|r| r.id != id);
        return;
    }
    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        runtime.spawn(async move {
            state.lock().await.reservations.retain(|r| r.id != id);
        });
    }
}
impl Drop for Hold {
    fn drop(&mut self) {
        drop(self.socket.take());
        release(self.state.clone(), self.id);
    }
}

struct Pending {
    state: Arc<Mutex<State>>,
    id: u64,
    armed: bool,
}
impl Drop for Pending {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        release(self.state.clone(), self.id);
    }
}

/// Picks the card for a request. When no card is free in time and a provider has
/// a CPU standby loaded, the request goes there without a hold on the card.
pub(super) async fn acquire(
    nodes: &[Node],
    state: Arc<Mutex<State>>,
    group: &str,
    stage: Stage,
    deadline: Instant,
) -> anyhow::Result<(SocketAddr, Option<Hold>)> {
    let card = place(nodes, state, group, stage, deadline);
    tokio::pin!(card);
    if !matches!(stage, Stage::Asr) {
        return card.await.map(|(endpoint, hold)| (endpoint, Some(hold)));
    }
    let started = Instant::now();
    let bypass = async {
        loop {
            if let Some((endpoint, wait)) = standby(nodes).await {
                tokio::time::sleep_until(started + wait).await;
                return endpoint;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    };
    tokio::select! {
        biased;
        placed = &mut card => placed.map(|(endpoint, hold)| (endpoint, Some(hold))),
        endpoint = bypass => {
            eprintln!("STT standby: no free card after {} ms", started.elapsed().as_millis());
            Ok((endpoint, None))
        }
    }
}

async fn place(
    nodes: &[Node],
    state: Arc<Mutex<State>>,
    group: &str,
    stage: Stage,
    deadline: Instant,
) -> anyhow::Result<(SocketAddr, Hold)> {
    let mut excluded = Vec::new();
    loop {
        anyhow::ensure!(Instant::now() < deadline, "placement deadline");
        let mut candidates = Vec::new();
        for (index, node) in nodes.iter().enumerate() {
            if matches!(stage, Stage::DiarizationLocal) && !node.local {
                continue;
            }
            if excluded.contains(&index) {
                continue;
            }
            if let Ok(Ok(candidate)) = timeout(Duration::from_secs(3), inspect(index, node)).await {
                candidates.push(candidate);
            }
        }
        let selected = {
            let mut locked = state.lock().await;
            choose(&candidates, &locked, group, stage).map(|(index, need, reclaim)| {
                let c = candidates.iter().find(|c| c.index == index).unwrap();
                locked.next_id = locked.next_id.wrapping_add(1);
                let id = locked.next_id;
                locked.reservations.push(Reservation {
                    id,
                    group: group.to_owned(),
                    uuid: c.uuid.clone(),
                    need_mb: need,
                });
                (index, need, reclaim, id, c.uuid.clone())
            })
        };
        if let Some((index, need, reclaim, id, uuid)) = selected {
            let mut pending = Pending {
                state: state.clone(),
                id,
                armed: true,
            };
            let attempt = async {
                let mut socket = TcpStream::connect(nodes[index].guard).await?;
                let response: HoldReply = line(
                    &mut socket,
                    serde_json::json!({"op":"hold", "need_mb":need, "reclaim":reclaim}),
                )
                .await?;
                anyhow::ensure!(
                    hold_sufficient(&response, need),
                    "guard declined hold or insufficient memory"
                );
                Ok::<_, anyhow::Error>(socket)
            };
            if let Ok(Ok(socket)) = timeout(Duration::from_secs(20), attempt).await {
                pending.armed = false;
                eprintln!(
                    "STT placement GPU={} stage={:?} policy={}",
                    uuid,
                    stage,
                    if reclaim { "idle-reclaim" } else { "free" }
                );
                return Ok((
                    nodes[index].endpoint,
                    Hold {
                        socket: Some(socket),
                        state,
                        id,
                    },
                ));
            }
            excluded.push(index);
        } else {
            excluded.clear();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub(super) fn validate_nodes(nodes: &[Node]) -> bool {
    nodes.is_empty()
        || (nodes.iter().filter(|node| node.local).count() == 1
            && nodes.iter().all(|node| {
                [node.endpoint, node.broker, node.guard]
                    .iter()
                    .all(|addr| addr.ip().is_loopback() && addr.port() != 0)
            }))
}
