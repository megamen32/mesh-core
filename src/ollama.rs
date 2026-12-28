//! Native Ollama HTTP on the edge; one authenticated QUIC stream per remote call.
#[path = "ollama_guard.rs"]
mod ollama_guard;
use crate::{
    gateway::send,
    iroh_transport::{Config, MeshTransport, OLLAMA},
    load::Accelerator,
    placement::{rank_workers, WorkerRating},
};
use anyhow::{ensure, Context, Result};
use http::{header, Request, Response};
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    convert::Infallible,
    net::SocketAddr,
    path::Path,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{oneshot, Semaphore},
    time::{sleep, timeout},
};

#[derive(Clone)]
pub struct Slot {
    pub id: String,
    pub free: u64,
    pub busy: u32,
    pub warm: bool,
    pub matching: bool,
}

pub fn choose_peer(slots: &[Slot], need: u64) -> Option<usize> {
    let ratings: Vec<_> = slots
        .iter()
        .map(|s| WorkerRating {
            host_id: s.id.clone(),
            available: s.matching && (s.warm || s.free >= need),
            performance: (s.free as f64 + if s.warm { need as f64 } else { 0.0 })
                / (1.0 + s.busy as f64),
            utilization_percent: 0.0,
            observed_at: 0,
        })
        .collect();
    rank_workers(&ratings, 0, 0).first().copied()
}

/// Operator-defined host I/O pressure boundary. Missing or invalid samples fail closed.
pub fn io_pressure_allows(sample: Option<&str>, max_full_avg60: f64) -> bool {
    if !max_full_avg60.is_finite() || !(0.0..=100.0).contains(&max_full_avg60) { return false; }
    let Some(line) = sample.and_then(|text| text.lines().find(|line| line.starts_with("full "))) else { return false; };
    let mut values = line.split_whitespace().filter_map(|field| field.strip_prefix("avg60="));
    let Some(value) = values.next().and_then(|v| v.parse::<f64>().ok()) else { return false; };
    values.next().is_none() && value.is_finite() && (0.0..=max_full_avg60).contains(&value)
}

/// The peer to ask while every matching GPU looks full. Its own broker decides:
/// it can evict an idle model, which free VRAM alone does not show. `own` is the
/// asking node, which has no peer to ask on itself.
pub fn choose_busy_peer(slots: &[Slot], own: &str) -> Option<usize> {
    slots
        .iter()
        .enumerate()
        .filter(|(_, s)| s.matching && s.id != own)
        .min_by(|(_, a), (_, b)| a.busy.cmp(&b.busy).then(b.free.cmp(&a.free)))
        .map(|(i, _)| i)
}

pub fn inference(path: &str) -> bool {
    matches!(
        path,
        "/api/generate"
            | "/api/chat"
            | "/api/embed"
            | "/api/embeddings"
            | "/v1/completions"
            | "/v1/chat/completions"
            | "/v1/embeddings"
            | "/v1/responses"
    )
}

#[derive(Deserialize)]
struct Model {
    digest: String,
    /// Not needed for a CPU model.
    #[serde(default)]
    vram_mb: u64,
    #[serde(default)]
    device: Device,
    /// CPU model: threads for requests to `/api/...`.
    #[serde(default)]
    threads: Option<u32>,
}
#[derive(Clone, Copy, Default, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Device {
    #[default]
    Gpu,
    /// Runs in `cpu_upstream`, stays in RAM and takes no lease on the card.
    Cpu,
}
#[derive(Deserialize)]
struct Settings {
    listen: Option<SocketAddr>,
    stt_guard: Option<SocketAddr>,
    upstream: SocketAddr,
    /// A second Ollama that sees no GPU, for models with `"device":"cpu"`.
    #[serde(default)]
    cpu_upstream: Option<SocketAddr>,
    broker: Option<SocketAddr>,
    models: BTreeMap<String, Model>,
    timeout_s: u64,
    max_request_bytes: usize,
    probe_s: u64,
    keep_alive_s: u64,
    #[serde(default)]
    max_io_full_avg60: Option<f64>,
    /// Edge: how long a request may wait for a busy GPU. 0 answers 503 at once.
    #[serde(default)]
    queue_wait_s: u64,
    /// Peer: how long a model stays loaded, idle and evictable, after a request.
    /// A year in practice means: until another model needs the room.
    #[serde(default)]
    idle_hold_s: u64,
}
/// Ten years: larger values would overflow the clock.
const MAX_IDLE_HOLD_S: u64 = 10 * 365 * 24 * 3600;
/// How often a waiting request looks for a free GPU.
const QUEUE_POLL: Duration = Duration::from_millis(250);
/// How long a waiting request tolerates that no live peer has its model.
const UNSUPPORTED_GRACE: Duration = Duration::from_secs(6);
/// The broker asks for an idle GPU back in a heartbeat reply.
const IDLE_BEAT: Duration = Duration::from_secs(1);

/// A lease kept between requests with its model still loaded.
struct Idle {
    name: String,
    /// true hands the lease over, false (or a drop) unloads the model.
    claim: oneshot::Sender<bool>,
    outcome: oneshot::Receiver<Option<String>>,
}
enum Pick {
    Remote(iroh::EndpointId),
    Local,
    /// Has the model, but no room for it right now.
    Busy(iroh::EndpointId),
    /// Only this node has the model, and it is full.
    Full,
    Unsupported,
}
pub struct Runtime {
    cfg: Settings,
    client: reqwest::Client,
    busy: AtomicU32,
    lane: Arc<Semaphore>,
    gate: Arc<ollama_guard::Gate>,
    idle: std::sync::Mutex<Option<Idle>>,
}
type Body = UnsyncBoxBody<Bytes, hyper::Error>;
fn error(code: u16, reason: &str) -> Response<Body> {
    Response::builder()
        .status(code)
        .header(header::CONTENT_TYPE, "application/json")
        .body(
            Full::new(Bytes::from(json!({"error":reason}).to_string()))
                .map_err(|e| match e {})
                .boxed_unsync(),
        )
        .unwrap()
}
fn rejected() -> Response<Body> {
    let mut res = error(503, "GPU unavailable");
    res.headers_mut()
        .insert("x-mesh-not-started", "1".parse().unwrap());
    res
}
fn canonical(name: &str) -> String {
    if name.rsplit('/').next().unwrap_or_default().contains(':') {
        name.to_owned()
    } else {
        format!("{name}:latest")
    }
}
fn class(name: &str, m: &Model) -> String {
    format!("ollama:{name}@{}", m.digest)
}

impl Runtime {
    fn pressure_allows(&self) -> bool {
        self.cfg.max_io_full_avg60.is_none_or(|limit| {
            let sample = std::fs::read_to_string("/proc/pressure/io").ok();
            io_pressure_allows(sample.as_deref(), limit)
        })
    }
    async fn get(&self, addr: SocketAddr, path: &str) -> Result<Value> {
        Ok(self
            .client
            .get(format!("http://{addr}{path}"))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
    async fn post(&self, addr: SocketAddr, path: &str, data: Value) -> Result<Value> {
        Ok(self
            .client
            .post(format!("http://{addr}{path}"))
            .json(&data)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
    fn upstream(&self, model: &Model) -> SocketAddr {
        match (model.device, self.cfg.cpu_upstream) {
            (Device::Cpu, Some(addr)) => addr,
            _ => self.cfg.upstream,
        }
    }
    async fn observe(&self, mesh: &MeshTransport) {
        let mut supported = vec![];
        let mut warm = vec![];
        // A busy GPU still supports its models: the edge has to tell "wait" from
        // "nobody has it", and an explicit pre-admission 503 settles the race.
        let calm = self.pressure_allows();
        let card = calm
            && match self.cfg.broker {
                Some(b) => self.get(b, "/v1/status").await.is_ok(),
                None => true,
            };
        let upstreams = [
            (Device::Gpu, card.then_some(self.cfg.upstream)),
            (Device::Cpu, self.cfg.cpu_upstream.filter(|_| calm)),
        ];
        for (device, upstream) in upstreams {
            let Some(upstream) = upstream else { continue };
            for (path, classes) in [("/api/tags", &mut supported), ("/api/ps", &mut warm)] {
                if let Ok(data) = self.get(upstream, path).await {
                    for row in data["models"].as_array().into_iter().flatten() {
                        let name = row["name"].as_str().unwrap_or_default();
                        if let Some(model) = self.cfg.models.get(name) {
                            if model.device == device && row["digest"] == model.digest {
                                classes.push(class(name, model));
                            }
                        }
                    }
                }
            }
        }
        mesh.load_gossip.set_classes_supported(supported);
        mesh.load_gossip.set_warm_classes(warm);
        let lane = u32::from(self.cfg.broker.is_some() && self.lane.available_permits() == 0);
        mesh.load_gossip
            .set_queue_len(self.busy.load(Ordering::Relaxed) + lane);
    }
    fn select(
        &self,
        mesh: &MeshTransport,
        name: &str,
        m: &Model,
        refused: &[iroh::EndpointId],
    ) -> (Pick, bool) {
        let key = class(name, m);
        let mut slots = vec![];
        for (load, _, stale) in mesh
            .load_gossip
            .local
            .snapshot()
            .into_iter()
            .chain(mesh.load_gossip.table.snapshot())
        {
            if stale || refused.iter().any(|id| id.to_string() == load.node_id) {
                continue;
            }
            let Some(free) = load
                .accelerators
                .iter()
                .filter(|d| d.accelerator == Accelerator::Cuda)
                .filter_map(|d| d.vram_free_mb)
                .max()
                .or((m.device == Device::Cpu).then_some(0))
            else {
                continue;
            };
            let local = load.node_id == mesh.node_id().to_string();
            slots.push(Slot {
                id: load.node_id,
                free,
                busy: if local {
                    self.busy.load(Ordering::Relaxed)
                } else {
                    load.queue_len
                },
                warm: load.warm_classes.contains(&key),
                matching: load.classes_supported.contains(&key),
            });
        }
        let local = slots.iter().any(|s| {
            s.id == mesh.node_id().to_string() && s.matching && (s.warm || s.free >= m.vram_mb)
        });
        let parsed = |i: usize| slots[i].id.parse::<iroh::EndpointId>().ok();
        let pick = match choose_peer(&slots, m.vram_mb).and_then(parsed) {
            Some(id) if id != mesh.node_id() => Pick::Remote(id),
            Some(_) => Pick::Local,
            None => match choose_busy_peer(&slots, &mesh.node_id().to_string()).and_then(parsed) {
                Some(id) => Pick::Busy(id),
                None if slots.iter().any(|s| s.matching) => Pick::Full,
                None => Pick::Unsupported,
            },
        };
        (pick, local)
    }

    /// One request to a peer. None means that it certainly did not start there.
    async fn ask_peer(
        &self,
        mesh: &MeshTransport,
        id: iroh::EndpointId,
        parts: &http::request::Parts,
        bytes: &Bytes,
        name: &str,
    ) -> Result<Option<Response<Body>>> {
        // Fail over only before dispatch, or on an explicit pre-admission rejection.
        let open = async {
            let conn = mesh.connect(id, &[]).await?;
            let (mut tx, rx) = conn.open_bi().await?;
            tx.write_u8(OLLAMA).await?;
            Ok::<_, anyhow::Error>((conn, tokio::io::join(rx, tx)))
        };
        let Ok(Ok((conn, stream))) = timeout(Duration::from_secs(self.cfg.probe_s), open).await
        else {
            return Ok(None);
        };
        let mut request =
            Request::post(parts.uri.path_and_query().context("missing path")?.as_str())
                .header(header::HOST, "localhost")
                .body(Full::new(bytes.clone()))?;
        for h in [header::CONTENT_TYPE, header::ACCEPT, header::USER_AGENT] {
            if let Some(v) = parts.headers.get(&h) {
                request.headers_mut().insert(h, v.clone());
            }
        }
        let response = send(stream, request, Duration::from_secs(self.cfg.timeout_s)).await?;
        if response.status() == 503 && response.headers().contains_key("x-mesh-not-started") {
            return Ok(None);
        }
        eprintln!("ollama model={name} peer={id} status={}", response.status());
        Ok(Some(response.map(|body| {
            body.map_frame(move |frame| {
                let _ = &conn;
                frame
            })
            .boxed_unsync()
        })))
    }

    /// The lease of the model that stayed loaded after the last request, if it is
    /// this one. Another model is unloaded first.
    async fn claim_idle(&self, name: &str) -> Option<String> {
        let idle = self.idle.lock().unwrap().take()?;
        let _ = idle.claim.send(idle.name == name);
        idle.outcome.await.ok().flatten()
    }

    async fn beat(&self, broker: SocketAddr, lease: &str, active: bool) -> Result<bool> {
        let body = json!({"lease_id":lease,"active":active});
        Ok(self.post(broker, "/v1/heartbeat", body).await?["status"] == "active")
    }

    async fn unload(&self, broker: SocketAddr, name: &str, lease: &str) {
        let body = json!({"model":name,"keep_alive":0,"stream":false});
        if self
            .post(self.cfg.upstream, "/api/generate", body)
            .await
            .is_err()
        {
            eprintln!("Ollama unload failed; leaving reservation to expire");
            return;
        }
        if self
            .post(broker, "/v1/release", json!({"lease_id":lease}))
            .await
            .is_err()
        {
            eprintln!("GPU release failed");
        }
    }

    /// Keeps the model loaded and evictable until the next request, an eviction
    /// or the time limit. A lease that nobody took over ends with an unload.
    async fn hold_idle(
        &self,
        broker: SocketAddr,
        name: String,
        lease: String,
        lane: tokio::sync::OwnedSemaphorePermit,
    ) {
        let (claim, mut claimed) = oneshot::channel();
        let (tell, outcome) = oneshot::channel();
        *self.idle.lock().unwrap() = Some(Idle {
            name: name.clone(),
            claim,
            outcome,
        });
        drop(lane);
        let until = Instant::now() + Duration::from_secs(self.cfg.idle_hold_s);
        let keep = loop {
            // A broker that does not answer keeps the lease until its own timeout.
            if Instant::now() >= until
                || matches!(self.beat(broker, &lease, false).await, Ok(false))
            {
                break false;
            }
            tokio::select! {
                keep = &mut claimed => break keep.unwrap_or(false),
                _ = sleep(IDLE_BEAT) => {}
            }
        };
        // From here on the broker sees an active request and does not evict.
        let lease = if keep && matches!(self.beat(broker, &lease, true).await, Ok(true)) {
            match tell.send(Some(lease)) {
                Ok(()) => return,
                // The request is gone.
                Err(lease) => lease.unwrap(),
            }
        } else {
            self.unload(broker, &name, &lease).await;
            let _ = tell.send(None);
            return;
        };
        self.unload(broker, &name, &lease).await;
    }

    // Holding the sender through the final HTTP frame also covers disconnects.
    async fn reserve(
        self: &Arc<Self>,
        name: String,
        need: u64,
        lost: Arc<tokio::sync::Notify>,
        admission: ollama_guard::Ticket,
    ) -> Result<oneshot::Sender<()>> {
        let lane = self.lane.clone().try_acquire_owned()?;
        ensure!(self.pressure_allows(), "host I/O pressure admission denied");
        let broker = self.cfg.broker.context("missing GPU broker")?;
        let lease = if let Some(lease) = self.claim_idle(&name).await {
            lease
        } else {
            let reply=self.post(broker,"/v1/acquire",json!({"model_id":format!("ollama:{name}"),"client_id":"mesh-ollama","vram_mb":need,"wait_seconds":0})).await?;
            let lease = reply["lease_id"]
                .as_str()
                .context("missing lease")?
                .to_owned();
            if reply["status"] != "granted" {
                self.post(broker, "/v1/release", json!({"lease_id":lease}))
                    .await?;
                anyhow::bail!("GPU busy")
            }
            lease
        };
        let (end, mut closed) = oneshot::channel();
        let rt = self.clone();
        tokio::spawn(async move {
            let interrupted = loop {
                let beat = match rt.beat(broker, &lease, true).await {
                    Err(_) => rt.beat(broker, &lease, true).await,
                    reply => reply,
                };
                if !matches!(beat, Ok(true)) {
                    eprintln!("GPU lease interrupted: {beat:?}");
                    lost.notify_one();
                    break true;
                }
                tokio::select! { _=&mut closed=>break false, _=sleep(Duration::from_secs(5))=>() }
            };
            if interrupted || rt.cfg.idle_hold_s == 0 {
                rt.unload(broker, &name, &lease).await;
                drop((admission, lane));
            } else {
                drop(admission);
                rt.hold_idle(broker, name, lease, lane).await;
            }
        });
        Ok(end)
    }

    async fn handle(
        self: Arc<Self>,
        req: Request<Incoming>,
        mesh: Option<Arc<MeshTransport>>,
        lost: Arc<tokio::sync::Notify>,
    ) -> Result<Response<Body>> {
        let (mut parts, body) = req.into_parts();
        let path = parts.uri.path().to_owned();
        let infer = parts.method == http::Method::POST && inference(&path);
        if mesh.is_none() && !infer {
            return Ok(error(403, "inference only"));
        }
        let budget = Duration::from_secs(self.cfg.timeout_s);
        let mut bytes = match Limited::new(body, self.cfg.max_request_bytes)
            .collect()
            .await
        {
            Ok(data) => data.to_bytes(),
            Err(_) => return Ok(error(413, "request too large")),
        };
        let mut input = if infer {
            serde_json::from_slice::<Value>(&bytes).unwrap_or_default()
        } else {
            Value::Null
        };
        let name = canonical(input["model"].as_str().unwrap_or_default());
        let model = self.cfg.models.get(&name);
        let mut lease = None;
        let mut admission = None;
        let upstream = model.map_or(self.cfg.upstream, |m| self.upstream(m));
        let cpu = model.is_some_and(|m| m.device == Device::Cpu);
        let mut count = false;
        if let Some(mesh) = mesh {
            if let Some(model) = model {
                let unload = input
                    .get("keep_alive")
                    .is_some_and(|v| v == 0 || v == "0" || v == "0s");
                let started = Instant::now();
                let wait = Duration::from_secs(if unload { 0 } else { self.cfg.queue_wait_s });
                // Peers that turned this request down in the current round.
                let mut refused = vec![];
                // Since when no live peer has the model.
                let mut absent: Option<Instant> = None;
                loop {
                    let (pick, local) = self.select(&mesh, &name, model, &refused);
                    if matches!(pick, Pick::Unsupported) && refused.is_empty() {
                        absent.get_or_insert_with(Instant::now);
                    } else {
                        absent = None;
                    }
                    let peer = match pick {
                        Pick::Remote(id) => Some(id),
                        Pick::Busy(id) if !wait.is_zero() => Some(id),
                        _ => None,
                    };
                    let late = !wait.is_zero() && started.elapsed() >= wait;
                    if let Some(id) =
                        peer.filter(|_| !unload && !late && mesh.writer_allowed(mesh.node_id()))
                    {
                        if let Some(response) =
                            self.ask_peer(&mesh, id, &parts, &bytes, &name).await?
                        {
                            return Ok(response);
                        }
                        refused.push(id);
                        continue;
                    }
                    if local || unload {
                        break;
                    }
                    if started.elapsed() + QUEUE_POLL > wait
                        || absent.is_some_and(|t| t.elapsed() + QUEUE_POLL > UNSUPPORTED_GRACE)
                    {
                        if !wait.is_zero() {
                            eprintln!("ollama model={name} gave up after {:?}", started.elapsed());
                        }
                        return Ok(rejected());
                    }
                    refused.clear();
                    sleep(QUEUE_POLL).await;
                }
                count = true;
                if path.starts_with("/api/") && input.get("keep_alive").is_none() {
                    input["keep_alive"] = json!(format!("{}s", self.cfg.keep_alive_s));
                    bytes = serde_json::to_vec(&input)?.into();
                }
                eprintln!("ollama model={name} local");
            }
        } else {
            let Some(m) = model else {
                return Ok(rejected());
            };
            let tags = self.get(upstream, "/api/tags").await?;
            if !tags["models"].as_array().is_some_and(|rows| {
                rows.iter()
                    .any(|r| r["name"] == name && r["digest"] == m.digest)
            }) {
                return Ok(rejected());
            }
            if !cpu {
                let active = self.gate.enter().await;
                let Ok(ticket) = self.reserve(name.clone(), m.vram_mb, lost, active).await else {
                    return Ok(rejected());
                };
                lease = Some(ticket);
            }
            if path.starts_with("/api/") && cpu {
                input["keep_alive"] = json!(-1);
                if let Some(threads) = m.threads {
                    if !input["options"].is_object() {
                        input["options"] = json!({});
                    }
                    input["options"]["num_thread"] = json!(threads);
                }
                bytes = serde_json::to_vec(&input)?.into();
            } else if path.starts_with("/api/") {
                // Outlives the hold: the end of the lease unloads the model.
                input["keep_alive"] = json!(match self.cfg.idle_hold_s {
                    0 => "0s".to_owned(),
                    hold => format!("{}s", hold + 60),
                });
                bytes = serde_json::to_vec(&input)?.into();
            }
            eprintln!("ollama accepted model={name}");
        }
        for h in [
            header::HOST,
            header::CONNECTION,
            header::CONTENT_LENGTH,
            header::TRANSFER_ENCODING,
            header::EXPECT,
            "x-mesh-not-started".parse()?,
        ] {
            parts.headers.remove(h);
        }
        parts.headers.insert(header::HOST, "localhost".parse()?);
        parts.headers.insert(header::CONNECTION, "close".parse()?);
        parts
            .headers
            .insert(header::CONTENT_LENGTH, bytes.len().into());
        if infer && !cpu && lease.is_none() {
            admission = Some(self.gate.enter().await);
        }
        let socket = TcpStream::connect(upstream).await?;
        let guard = if count {
            self.busy.fetch_add(1, Ordering::Relaxed);
            Some(Active(self.clone()))
        } else {
            None
        };
        let mut response =
            send(socket, Request::from_parts(parts, Full::new(bytes)), budget).await?;
        response.headers_mut().remove("x-mesh-not-started");
        Ok(response.map(|body| {
            body.map_frame(move |frame| {
                let _ = (&guard, &lease, &admission);
                frame
            })
            .boxed_unsync()
        }))
    }
    pub(crate) async fn serve<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        self: Arc<Self>,
        io: S,
        mesh: Option<Arc<MeshTransport>>,
    ) -> Result<()> {
        let budget = Duration::from_secs(self.cfg.timeout_s);
        let guarded = self.cfg.stt_guard.is_some();
        let cancel = Arc::new(tokio::sync::Notify::new());
        let signal = cancel.clone();
        let service = service_fn(move |req| {
            let lost = signal.clone();
            let rt = self.clone();
            let mesh = mesh.clone();
            async move {
                let result = if guarded {
                    Ok(rt.handle(req, mesh, lost).await)
                } else {
                    timeout(budget, rt.handle(req, mesh, lost)).await
                };
                Ok::<_, Infallible>(match result {
                    Ok(Ok(r)) => r,
                    Ok(Err(e)) => {
                        eprintln!("Ollama upstream: {e:#}");
                        error(502, "Ollama upstream unavailable")
                    }
                    Err(_) => error(504, "Ollama timeout"),
                })
            }
        });
        let mut builder = hyper::server::conn::http1::Builder::new();
        let connection = builder
            .keep_alive(false)
            .serve_connection(TokioIo::new(io), service);
        tokio::select! {
            _=cancel.notified()=>anyhow::bail!("GPU lease lost"),
            result=async {
                if guarded { connection.await?; } else { timeout(budget+Duration::from_secs(1),connection).await??; }
                Ok::<(), anyhow::Error>(())
            } => result?,
        }
        Ok(())
    }
}
struct Active(Arc<Runtime>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.busy.fetch_sub(1, Ordering::Relaxed);
    }
}

pub fn run(path: &Path) -> Result<()> {
    let cfg: Settings = serde_json::from_slice(&std::fs::read(path)?)?;
    let mut config = Config::from_file(path)?;
    ensure!(
        cfg.upstream.ip().is_loopback()
            && cfg.cpu_upstream.is_none_or(|addr| addr.ip().is_loopback())
            && cfg.stt_guard.is_none_or(|addr| addr.ip().is_loopback())
            && cfg.timeout_s > 0
            && cfg.probe_s > 0
            && cfg.max_request_bytes > 0
            && cfg.idle_hold_s <= MAX_IDLE_HOLD_S
            && cfg.max_io_full_avg60.is_none_or(|value| value.is_finite() && (0.0..=100.0).contains(&value))
            && cfg
                .models
                .values()
                .all(|m| m.digest.len() == 64
                    && match m.device {
                        Device::Gpu => m.vram_mb > 0,
                        // Only a peer runs the model itself.
                        Device::Cpu => cfg.cpu_upstream.is_some() || cfg.broker.is_none(),
                    }),
        "invalid inference settings"
    );
    let listen = cfg.listen;
    let period = Duration::from_secs(cfg.probe_s);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async move {
            let rt = Arc::new(Runtime {
                cfg,
                client: reqwest::Client::builder()
                    .no_proxy()
                    .pool_max_idle_per_host(0)
                    .timeout(period)
                    .build()?,
                busy: AtomicU32::new(0),
                lane: Arc::new(Semaphore::new(1)),
                gate: Arc::new(ollama_guard::Gate::default()),
                idle: Default::default(),
            });
            if let Some(addr) = rt.cfg.stt_guard {
                let listener = TcpListener::bind(addr).await?;
                let guard = rt.clone();
                tokio::spawn(async move {
                    if let Err(e) = ollama_guard::serve(guard, listener).await {
                        eprintln!("STT guard: {e:#}");
                    }
                });
            }
            if listen.is_none() {
                ensure!(
                    rt.cfg.broker.is_some_and(|addr| addr.ip().is_loopback()),
                    "peer requires local GPU broker"
                );
                config.ollama = Some(rt.clone());
            }
            let mesh = Arc::new(MeshTransport::start(config).await?);
            eprintln!("ollama node={}", mesh.node_id());
            let bg = mesh.clone();
            let state = rt.clone();
            tokio::spawn(async move {
                loop {
                    state.observe(&bg).await;
                    sleep(period).await;
                }
            });
            let Some(addr) = listen else {
                return mesh.load_gossip.publish(&mesh).await;
            };
            let bg = mesh.clone();
            tokio::spawn(async move { bg.load_gossip.publish(&bg).await });
            let listener = TcpListener::bind(addr).await?;
            loop {
                let (socket, _) = listener.accept().await?;
                let app = rt.clone();
                let edge = mesh.clone();
                tokio::spawn(async move {
                    let _ = app.serve(socket, Some(edge)).await;
                });
            }
        })
}
