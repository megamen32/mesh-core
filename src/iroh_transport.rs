//! Optional embedded public-key transport. A stream carries one operation.
use crate::quality::{Load, Reply, Status};
use crate::live_roster::Live;
use anyhow::{ensure, Context, Result};
use iroh::{
    endpoint::{presets, Connection, QuicTransportConfig, TransportAddrUsage},
    Endpoint, EndpointAddr, EndpointId, RelayMap, RelayMode, RelayUrl, SecretKey, TransportAddr,
    Watcher,
};
use serde::Deserialize;
use std::{
    fs,
    io::{ErrorKind, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;
#[cfg(all(unix,feature="service"))]
use std::sync::Arc;
use tokio::{
    io::AsyncWriteExt,
    task::JoinHandle,
    time::{sleep, timeout},
};

pub const ALPN: &[u8] = b"mesh-core/1";
pub const PING: u8 = 0;
pub const GOSSIP: u8 = 1;
pub const RPC: u8 = 2;
pub const BULK: u8 = 3;
pub const TASK: u8 = 4;
#[cfg(unix)]
pub const WORKLOAD_STREAM: u8 = 5;
#[cfg(all(unix,feature="service"))]
pub const OLLAMA: u8 = 6;
#[cfg(unix)]
pub const SERVICE_STREAM: u8 = 7;
#[cfg(unix)]
pub const ENTRY_STREAM: u8 = 8;
const ATTEMPT: Duration = Duration::from_secs(10);
/// A silent path is given up after this long, and the connection moves to
/// another one. Three missed probes declare a peer dead after 15 seconds, so a
/// path must be replaced well before that, not at the same moment.
const PATH_IDLE: Duration = Duration::from_secs(5);
const PATH_KEEP_ALIVE: Duration = Duration::from_secs(2);
/// A connection whose last path is silent is given up after this long. Until
/// then new connections to that peer use its path alone, so a member that
/// crashed and came back on another port stays unreachable. It must end before
/// three missed probes declare the peer dead.
const CONNECTION_IDLE: Duration = Duration::from_secs(10);

#[cfg(target_os = "android")]
pub use iroh::dns::install_android_jni_context;

#[derive(Deserialize)]
pub struct Peer {
    pub node_id: EndpointId,
    #[serde(default)]
    pub addresses: Vec<SocketAddr>,
    pub relay_url: Option<RelayUrl>,
}

#[derive(Deserialize)]
#[serde(default)]
pub struct Config {
    #[cfg(all(unix,feature="service"))]
    #[serde(skip)]
    pub ollama: Option<Arc<crate::ollama::Runtime>>,
    pub max_request_bytes: usize,
    pub relay_policy: Option<Vec<crate::roster::Relay>>,
    pub services: std::collections::BTreeMap<String, PathBuf>,
    pub live_services: std::collections::BTreeSet<String>,
    /// Long-lived byte streams: service name to an absolute local socket.
    #[cfg(unix)]
    pub stream_services: std::collections::BTreeMap<String, PathBuf>,
    #[cfg(unix)]
    pub max_streams: usize,
    #[cfg(unix)]
    pub workload_services: std::collections::BTreeMap<String, crate::workload_stream::Service>,
    pub status_file: Option<PathBuf>,
    pub relays: Vec<RelayUrl>,
    pub use_n0_public_relays: bool,
    pub peers: Vec<Peer>,
    pub relay_only: bool,
    pub bind_addr: Option<SocketAddr>,
    pub key_path: Option<PathBuf>,
    pub roster_file: Option<PathBuf>,
    pub roster_cache: Option<PathBuf>,
    pub domain_pubkey: Option<String>,
    pub load_interval_secs: std::num::NonZeroU64,
    pub leader: crate::leader::Settings,
    #[serde(default)]
    pub executors: std::collections::BTreeMap<String, Vec<String>>,
    /// Containerized job classes this host serves (see `jobs`).
    #[serde(default)]
    pub jobs: std::collections::BTreeMap<String, crate::jobs::JobClass>,
    /// Share of this host given to job containers.
    #[serde(default)]
    pub job_budget: JobBudget,
    pub physical_admission_min_free_mb: Option<u64>,
    pub pressure_guard: Option<crate::container::PressureGuard>,
}

#[derive(Clone, Copy, Debug, serde::Deserialize)]
#[serde(default)]
pub struct JobBudget { pub vram_mb: u64, pub ram_mb: u64 }
impl Default for JobBudget {
    fn default() -> Self { Self { vram_mb: 0, ram_mb: 16 * 1024 } }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            relay_policy: None,
            #[cfg(all(unix,feature="service"))]
            ollama: None,
            max_request_bytes: 100 << 20,
            services: Default::default(),
            live_services: Default::default(),
            #[cfg(unix)]
            stream_services: Default::default(),
            #[cfg(unix)]
            max_streams: crate::service_stream::MAX_STREAMS,
            #[cfg(unix)]
            workload_services: Default::default(),
            status_file: None,
            relays: vec![],
            use_n0_public_relays: true,
            peers: vec![],
            relay_only: false,
            bind_addr: None,
            key_path: None,
            roster_file: None,
            roster_cache: None,
            domain_pubkey: None,
            load_interval_secs: 5.try_into().unwrap(),
            leader: Default::default(),
            executors: std::collections::BTreeMap::new(),
            jobs: std::collections::BTreeMap::new(),
            job_budget: JobBudget::default(),
            physical_admission_min_free_mb: None,
            pressure_guard: None,
        }
    }
}

fn mesh_path(name: &str) -> Result<PathBuf> {
    Ok(
        PathBuf::from(std::env::var_os("HOME").context("HOME is unset")?)
            .join(".mesh")
            .join(name),
    )
}

fn domain_tag(id: &str) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(id.as_bytes()).into()
}

impl Config {
    fn apply_roster(&mut self) -> Result<Option<(crate::roster::Cache, crate::roster::Roster)>> {
        if self.domain_pubkey.is_none() && self.roster_file.is_none() && self.roster_cache.is_none()
        {
            return Ok(None);
        }
        let key = crate::roster::public_key(
            self.domain_pubkey
                .as_deref()
                .context("roster requires domain_pubkey")?,
        )?;
        let path = match &self.roster_cache {
            Some(path) => path.clone(),
            None => mesh_path("roster.json")?,
        };
        let cache = crate::roster::Cache { path, key };
        let roster = cache.startup(self.roster_file.as_deref())?;
        let mut relays = self.relay_policy.take().unwrap_or_else(|| roster.relays.clone());
        relays.sort_by_key(|r| (r.class, std::cmp::Reverse(r.weight.unwrap_or(1))));
        self.relays = relays
            .into_iter()
            .filter_map(|relay| parse_hint(&relay.url, "relay URL"))
            .collect();
        self.peers = roster
            .nodes
            .iter()
            .filter_map(|node| {
                let node_id = parse_hint(&node.node_id, "peer ID")?;
                Some(Peer {
                    node_id,
                    addresses: node.addrs_hint.clone(),
                    relay_url: node
                        .relay_url
                        .as_deref()
                        .and_then(|url| parse_hint(url, "peer relay URL")),
                })
            })
            .collect();
        Ok(Some((cache, roster)))
    }

    pub fn from_file(path: &Path) -> Result<Self> {
        Ok(serde_json::from_slice(
            &fs::read(path).with_context(|| format!("read {}", path.display()))?,
        )?)
    }

    pub fn load() -> Result<Self> {
        let path = mesh_path("config.json")?;
        match fs::read(&path) {
            Ok(bytes) => Ok(serde_json::from_slice(&bytes).context("parse mesh config")?),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e).with_context(|| format!("read {}", path.display())),
        }
    }
}

fn parse_hint<T: std::str::FromStr>(value: &str, kind: &str) -> Option<T> {
    match value.parse() {
        Ok(hint) => Some(hint),
        Err(_) => {
            eprintln!("Ignoring unusable roster {kind}");
            None
        }
    }
}

fn load_key(path: &Path) -> Result<SecretKey> {
    fn read(path: &Path) -> Result<SecretKey> {
        let bytes = fs::read(path)?;
        Ok(SecretKey::from_bytes(
            bytes
                .as_slice()
                .try_into()
                .context("invalid node key length")?,
        ))
    }
    match read(path) {
        Err(e)
            if e.downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == ErrorKind::NotFound) =>
        {
            ()
        }
        result => return result,
    }
    let parent = path.parent().context("missing node key directory")?;
    fs::create_dir_all(parent)?;
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    let key = SecretKey::generate();
    file.write_all(&key.to_bytes())?;
    file.as_file().sync_all()?;
    match file.persist_noclobber(path) {
        Ok(_) => Ok(key),
        Err(e) if e.error.kind() == ErrorKind::AlreadyExists => read(path),
        Err(e) => Err(e.error.into()),
    }
}

/// Until when this node asks not to hold a role, and until when the service
/// behind it vouched for itself.
#[derive(Default)]
struct Duty { withdrawn_until: std::sync::Mutex<Option<Instant>>, ready_until: std::sync::Mutex<Option<Instant>> }

impl Duty {
    fn withdrawn(&self) -> bool {
        let now = Instant::now();
        self.withdrawn_until.lock().unwrap().is_some_and(|until| now < until)
            || self.ready_until.lock().unwrap().is_some_and(|until| now >= until)
    }
}

pub struct MeshTransport {
    pub relay_usage: crate::relay_usage::RelayUsageSink,
    endpoint: Endpoint,
    config: Config,
    live: Live,
    pub(crate) pairs: std::sync::Arc<crate::pairing::Pairs>,
    #[cfg(unix)]
    pub(crate) streams: crate::connections::Connections,
    pub(crate) calls: crate::connections::Connections,
    status: watch::Sender<Status>,
    duty: std::sync::Arc<Duty>,
    started: Instant,
    pub load_gossip: std::sync::Arc<crate::load_gossip::LoadGossip>,
    pub executors: std::sync::Arc<crate::container::Executors>,
    active_relay: Option<watch::Receiver<RelayUrl>>,
    accept: JoinHandle<()>,
    policy: Option<JoinHandle<()>>,
}

#[derive(Clone, Copy, Debug, Default)]
struct ProbeBudget {
    last_rtt_ms: Option<f64>,
    jitter_ms: f64,
}

impl ProbeBudget {
    fn timeout(self, interval: Duration) -> Duration {
        let measured_ms = self.last_rtt_ms.unwrap_or(0.0) + self.jitter_ms * 4.0;
        let adaptive_ms = (measured_ms * 2.0).ceil() as u64;
        let floor_ms = interval.as_millis().max(5_000) as u64;
        Duration::from_millis(adaptive_ms.max(floor_ms).min(12_000))
    }

    fn record(&mut self, rtt_ms: f64) {
        if let Some(previous) = self.last_rtt_ms {
            let delta = (rtt_ms - previous).abs();
            self.jitter_ms = self.jitter_ms * 0.75 + delta * 0.25;
            self.last_rtt_ms = Some(previous * 0.75 + rtt_ms * 0.25);
        } else {
            self.last_rtt_ms = Some(rtt_ms);
        }
    }
}

impl MeshTransport {
    pub async fn start(mut config: Config) -> Result<Self> {
        let candidates = config.apply_roster()?;
        let key_path = match &config.key_path {
            Some(path) => path.clone(),
            None => mesh_path("node.key")?,
        };
        let key = load_key(&key_path)?;
        let ranked = candidates.is_some() && !config.relays.is_empty();
        let public_only = config.relays.is_empty() && config.use_n0_public_relays;
        let mut builder = if public_only {
            Endpoint::builder(presets::N0)
        } else {
            let mode = if config.relays.is_empty() {
                RelayMode::Disabled
            } else if ranked {
                RelayMode::Custom(RelayMap::from(config.relays[0].clone()))
            } else {
                RelayMode::Custom(RelayMap::from_iter(config.relays.iter().cloned()))
            };
            Endpoint::builder(presets::Minimal).relay_mode(mode)
        };
        #[cfg(target_os = "macos")]
        {
            builder = builder.dns_resolver(crate::system_dns::resolver());
        }
        if config.relay_only {
            builder = builder.clear_ip_transports();
        } else if let Some(addr) = config.bind_addr {
            builder = builder.clear_ip_transports().bind_addr(addr)?;
        }
        let relay_usage = crate::relay_usage::RelayUsageSink::default();
        let transport = QuicTransportConfig::builder();
        #[cfg(unix)]
        let transport = {
            ensure!((1..=crate::service_stream::MAX_STREAMS).contains(&config.max_streams), "max_streams outside 1..=512");
            transport.max_concurrent_bidi_streams((config.max_streams as u32 + crate::service_stream::MAX_PROBES as u32 + 32).into())
        };
        let transport = transport
            .default_path_keep_alive_interval(PATH_KEEP_ALIVE)
            .default_path_max_idle_timeout(PATH_IDLE)
            .max_idle_timeout(Some(CONNECTION_IDLE.try_into()?))
            .build();
        let endpoint = builder
            .hooks(relay_usage.clone())
            .transport_config(transport)
            .secret_key(key)
            .alpns(vec![ALPN.to_vec()])
            .bind()
            .await?;
        let (policy, active_relay) = if ranked {
            let mut ordered = config.relays.clone();
            if config.use_n0_public_relays {
                ordered.extend(iroh::defaults::prod::default_relay_map().urls::<Vec<_>>());
            }
            let mut seen = std::collections::BTreeSet::new();
            ordered.retain(|url| seen.insert(url.clone()));
            let (tx, rx) = watch::channel(ordered[0].clone());
            (
                Some(tokio::spawn(ranked_relay_policy(
                    endpoint.clone(),
                    ordered,
                    tx,
                    config.use_n0_public_relays,
                ))),
                Some(rx),
            )
        } else {
            let policy = (!config.relays.is_empty() && config.use_n0_public_relays)
                .then(|| tokio::spawn(relay_policy(endpoint.clone(), config.relays.clone())));
            (policy, None)
        };
        let live = candidates.map(|(cache, roster)| {
            Live::start(cache, config.roster_file.clone(), roster, endpoint.id())
        }).unwrap_or_default();
        let pairs = std::sync::Arc::new(crate::pairing::Pairs::open(&key_path, endpoint.id(), live.clone())?);
        let started = Instant::now();
        let (status, rx) = watch::channel(Status {
            owned_domain: None,
            version: 1,
            reachable_count: None,
            withdrawn: Some(false),
            uptime_s: 0,
            load: Load::default(),
        });
        let executors = std::sync::Arc::new(crate::container::Executors::new(
            config.executors.clone(),
            config.jobs.clone(),
            crate::jobs::Budget { vram_mb: config.job_budget.vram_mb, ram_mb: config.job_budget.ram_mb },
            config.physical_admission_min_free_mb,
            config.pressure_guard,
        )?);
        let load_gossip = std::sync::Arc::new(crate::load_gossip::LoadGossip::new(
            endpoint.id(),
            config.peers.iter().map(|p| p.node_id).filter(|id| {
                live.current().is_none_or(|m| !m.roster.nodes.iter().any(|n|
                    n.child_domain_id.is_some() && n.node_id.parse::<EndpointId>().ok() == Some(*id)))
            }),
            Duration::from_secs(config.load_interval_secs.get()),
        ));
        if let Some(pool)=&executors.pool { pool.verify_local_images().await; }
        load_gossip.set_classes_supported(executors.provisionable_classes());
        if let Some(pool) = executors.pool.clone() {
            pool.cleanup_orphans().await;
            tokio::spawn(pool.clone().reap_loop());
            tokio::spawn(pool.clone().pressure_loop());
            let gossip = load_gossip.clone();
            let executors = executors.clone();
            let period = Duration::from_secs(config.load_interval_secs.get());
            tokio::spawn(async move {
                loop {
                    gossip.set_queue_len(pool.queue_len());
                    gossip.set_warm_classes(pool.warm_classes());
                    gossip.set_classes_supported(executors.provisionable_classes());
                    tokio::time::sleep(period).await;
                }
            });
        }
        ensure!(config.max_request_bytes > 0 && config.max_request_bytes <= (usize::MAX-65536)/4, "invalid request limit");
        let duty = std::sync::Arc::<Duty>::default();
        let accept = tokio::spawn(accept_loop(
            endpoint.clone(),
            live.clone(),
            #[cfg(all(unix,feature="service"))]
            config.ollama.clone(),
            config.max_request_bytes,
            load_gossip.clone(),
            rx,
            duty.clone(),
            started,
            executors.clone(),
            std::sync::Arc::new(crate::named_service::Services::new(
                config.services.clone(), config.live_services.clone(), pairs.clone(),
            )),
            #[cfg(unix)]
            std::sync::Arc::new(config.workload_services.clone()),
            #[cfg(unix)]
            crate::service_stream::Offered::new(config.stream_services.clone(), config.max_streams),
            std::sync::Arc::new(config.peers.iter().map(|p| p.node_id).collect()),
        ));
        Ok(Self {
            relay_usage,
            endpoint,
            config,
            live,
            pairs,
            #[cfg(unix)]
            streams: Default::default(),
            calls: Default::default(),
            status,
            duty,
            started,
            policy,
            active_relay,
            load_gossip,
            executors,
            accept,
        })
    }

    /// Publishes the initial view and each completed round. Drop the future to stop probing.
    pub async fn run_leader(
        &self,
        mut publish: impl FnMut(&crate::leader::Snapshot),
    ) -> Result<()> {
        let start = Instant::now();
        let mut previous = None;
        loop {
            let membership = self.live.current().context("mesh-node requires a verified roster")?;
            previous = Some(self.drive_revision(membership, previous, start, &mut publish).await);
        }
    }

    async fn drive_revision(
        &self,
        membership: std::sync::Arc<crate::live_roster::Membership>,
        previous: Option<crate::leader::Leader>,
        start: Instant,
        publish: &mut impl FnMut(&crate::leader::Snapshot),
    ) -> crate::leader::Leader {
        use crate::leader::Leader;
        use std::collections::BTreeMap;
        use tokio::time::{interval, MissedTickBehavior};

        let settings = self.config.leader;
        let roster = &membership.roster;
        let mut children = BTreeMap::new();
        let nodes: Vec<_> = roster.nodes.iter().filter_map(|n| {
            let id = n.node_id.parse::<EndpointId>().ok()?;
            if !membership.permits(id) { return None; }
            if let Some(child) = &n.child_domain_id {
                children.insert(id, child.clone());
                return None;
            }
            n.candidate().then_some((id, n.priority))
        }).collect();
        let mut state = Leader::new(
            self.node_id().to_string(),
            nodes
                .iter()
                .map(|(id, priority)| (id.to_string(), *priority)),
            settings,
            start.elapsed().as_millis() as u64,
        )
        .with_policy(roster.owner_policy.clone())
        .with_ordered_roles(&roster.ordered_roles);
        state.resume_grants(previous.as_ref(), membership.limited(), &children);
        let mut peers: BTreeMap<_, Option<Connection>> = nodes
            .iter()
            .filter(|(id, _)| *id != self.node_id())
            .map(|(id, _)| *id)
            .chain(children.keys().copied())
            .map(|id| (id, None))
            .collect();
        let mut budgets: BTreeMap<_, ProbeBudget> = peers
            .keys()
            .copied()
            .map(|id| (id, ProbeBudget { last_rtt_ms: None, jitter_ms: 0.0 }))
            .collect();
        let period = Duration::from_millis(settings.interval_ms.get());
        // Direct-only domains can complete a missed round within their probe interval.
        let relay_paths = self.config.use_n0_public_relays
            || !self.config.relays.is_empty()
            || self.config.peers.iter().any(|peer| peer.relay_url.is_some());
        let mut ticks = interval(period);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let drop_file = std::env::var_os("MESH_TEST_DROP_PING_TO_FILE").map(PathBuf::from);
        let mut sampler = crate::load_sample::Sampler::default();
        self.status.send_modify(|s| {
            s.owned_domain = (state.snapshot().owner_node_id.as_deref() == Some(&self.node_id().to_string()))
                .then(|| domain_tag(&roster.domain_id));
        });
        publish(state.snapshot());
        loop {
            tokio::select! {
                _ = self.live.changed(&membership) => return state,
                _ = ticks.tick() => {}
            }
            let drop_id = drop_file
                .as_ref()
                .and_then(|p| fs::read_to_string(p).ok())
                .and_then(|s| s.trim().parse::<EndpointId>().ok());
            let probes = peers.iter_mut().map(|(&id, connection)| {
                let budget = budgets.get(&id).copied().unwrap_or(ProbeBudget {
                    last_rtt_ms: None,
                    jitter_ms: 0.0,
                });
                let timeout_budget = if relay_paths { budget.timeout(period) } else { period };
                async move {
                let reply = if Some(id) == drop_id {
                    None
                } else {
                    timeout(timeout_budget, self.probe(id, connection, timeout_budget / 3))
                        .await
                        .ok()
                        .and_then(Result::ok)
                };
                (id, reply)
            }});
            let results = tokio::select! {
                _ = self.live.changed(&membership) => return state,
                results = futures::future::join_all(probes) => results,
            };
            for (id, reply) in &results {
                if let Some(reply) = reply {
                    budgets.entry(*id).or_default().record(reply.rtt_ms);
                }
            }
            let local = Status {
                owned_domain: None,
                version: 1,
                uptime_s: self.started.elapsed().as_secs(),
                reachable_count: None,
                withdrawn: Some(self.duty.withdrawn()),
                load: sampler.sample(),
            };
            let mut owners = BTreeMap::new();
            let mut members = Vec::new();
            for (id, reply) in results {
                if let Some(domain) = children.get(&id) {
                    let owner = owners.entry(domain.clone()).or_insert(None);
                    if owner.is_none()
                        && reply.and_then(|r| r.status).and_then(|s| s.owned_domain)
                            == Some(domain_tag(domain))
                    {
                        *owner = Some(id.to_string());
                    }
                } else {
                    members.push((id.to_string(), reply));
                }
            }
            if !std::sync::Arc::ptr_eq(&membership, &self.live.current().unwrap()) {
                return state;
            }
            let mut status = if membership.limited() {
                local
            } else {
                state.set_child_owners(owners);
                state.observe_round(start.elapsed().as_millis() as u64, &members, local)
            };
            if state.snapshot().owner_node_id.as_deref() == Some(&self.node_id().to_string()) {
                status.owned_domain = Some(domain_tag(&roster.domain_id));
            }
            self.status.send_replace(status);
            publish(state.snapshot());
        }
    }

    /// Ask the peer over the connection in use. When it stays silent for `patience`,
    /// ask over a new connection as well and keep whichever answers: a lost path
    /// moves to the relay inside the old connection, a restarted peer only
    /// answers a new one.
    async fn probe(&self, id: EndpointId, cached: &mut Option<Connection>, patience: Duration) -> Result<Reply> {
        let current = cached.clone();
        let failed = tokio::sync::Notify::new();
        let known = async {
            let reply = match &current {
                Some(conn) => echo(conn).await,
                None => Err(anyhow::anyhow!("no connection yet")),
            };
            if reply.is_err() {
                failed.notify_one();
            }
            reply
        };
        let fresh = async {
            // A connection that fails outright leaves nothing to wait for.
            tokio::select! {
                _ = sleep(patience) => {}
                _ = failed.notified() => {}
            }
            let conn = self.connect(id, &[]).await?;
            let reply = echo(&conn).await?;
            Ok::<_, anyhow::Error>((conn, reply))
        };
        tokio::select! {
            Ok(reply) = known => Ok(reply),
            Ok((conn, reply)) = fresh => {
                *cached = Some(conn);
                Ok(reply)
            }
            else => anyhow::bail!("peer did not answer"),
        }
    }

    pub fn node_id(&self) -> EndpointId {
        self.endpoint.id()
    }

    pub fn bound_sockets(&self) -> Vec<SocketAddr> {
        self.endpoint.bound_sockets()
    }

    pub fn roster(&self) -> Option<crate::roster::Roster> {
        self.live.current().map(|m| m.roster.clone())
    }

    pub fn limited(&self) -> bool {
        self.live.current().is_some_and(|m| m.limited())
    }

    /// Ask the domain not to give this node a role for `period`, because the
    /// service behind it cannot do the work. Peers learn it from their next
    /// probe. A later call replaces the period; zero ends it.
    pub fn withdraw(&self, period: Duration) {
        *self.duty.withdrawn_until.lock().unwrap() = Instant::now().checked_add(period);
    }

    /// The service behind this node vouches for itself for `period`. A service
    /// that hangs cannot call `withdraw`, so its silence counts as one, until it
    /// calls again. A node whose service never called is not watched.
    pub fn ready(&self, period: Duration) {
        *self.duty.ready_until.lock().unwrap() = Instant::now().checked_add(period);
    }

    pub fn writer_allowed(&self, peer: EndpointId) -> bool {
        self.live.current().is_none_or(|m| m.roster.revision.is_none() ||
            (m.permits(peer) && m.writers().contains(&peer)))
    }

    pub fn connected_relay(&self) -> Option<RelayUrl> {
        self.endpoint.home_relay_status().get().iter().find(|s| s.is_connected()).map(|s| s.url().clone())
    }

    pub fn peer_ids(&self) -> Vec<EndpointId> {
        if let Some(m) = self.live.current() {
            return m.roster.nodes.iter().filter_map(|n| n.node_id.parse().ok())
                .filter(|id| m.permits(*id)).collect();
        }
        self.config.peers.iter().map(|peer| peer.node_id).collect()
    }

    /// Current signed-roster home relay preference. The data path is reported by ping.
    pub fn preferred_relay(&self) -> Option<RelayUrl> {
        self.active_relay
            .as_ref()
            .map(|active| active.borrow().clone())
    }

    pub async fn connect(&self, node_id: EndpointId, hints: &[SocketAddr]) -> Result<Connection> {
        self.connect_with_routes(node_id, hints, true).await
    }

    pub fn prepare_pair(&self, body: &[u8]) -> Result<()> {
        self.pairs.prepare(body)
    }

    pub fn revoke_pair(&self, body: &[u8]) -> Result<()> {
        self.pairs.revoke(body)
    }

    pub(crate) async fn connect_pair(&self, peer: EndpointId, hints: &[SocketAddr]) -> Result<Connection> {
        self.pairs.check(peer)?;
        if self.peer_ids().contains(&peer) {
            return self.connect(peer, hints).await;
        }
        let mut addr = EndpointAddr::new(peer);
        for ip in hints { addr = addr.with_ip_addr(*ip); }
        for relay in &self.config.relays { addr = addr.with_relay_url(relay.clone()); }
        if self.config.use_n0_public_relays && !self.config.relays.is_empty() {
            for relay in iroh::defaults::prod::default_relay_map().urls::<Vec<_>>() {
                addr = addr.with_relay_url(relay);
            }
        }
        let conn = self.endpoint.connect(addr, ALPN).await?;
        ensure!(conn.remote_id() == peer, "wrong pairing peer");
        self.pairs.check(peer)?;
        Ok(conn)
    }

    async fn connect_with_routes(
        &self,
        node_id: EndpointId,
        hints: &[SocketAddr],
        retry_routes: bool,
    ) -> Result<Connection> {
        ensure!(self.live.permits(node_id), "not a roster member");
        let mut addr = EndpointAddr::new(node_id);
        for ip in hints {
            addr = addr.with_ip_addr(*ip);
        }
        let mut relay_hints = Vec::new();
        if let Some(m) = self.live.current() {
            for node in m.roster.nodes.iter().filter(|n| n.node_id.parse::<EndpointId>().ok() == Some(node_id)) {
                for ip in &node.addrs_hint { addr = addr.with_ip_addr(*ip); }
                if let Some(url) = node.relay_url.as_deref().and_then(|s| s.parse::<RelayUrl>().ok()) {
                    relay_hints.push(url);
                }
            }
        } else {
            for peer in self.config.peers.iter().filter(|p| p.node_id == node_id) {
                for ip in &peer.addresses {
                    addr = addr.with_ip_addr(*ip);
                }
                if let Some(url) = &peer.relay_url {
                    relay_hints.push(url.clone());
                }
            }
        }
        let dial = |addr| async {
            let conn = timeout(ATTEMPT, self.endpoint.connect(addr, ALPN)).await??;
            self.live.guard(&conn)?;
            Ok::<_, anyhow::Error>(conn)
        };
        if !retry_routes {
            for url in self.preferred_relay().iter().chain(&self.config.relays).chain(&relay_hints) {
                addr = addr.with_relay_url(url.clone());
            }
            if self.config.use_n0_public_relays {
                for url in iroh::defaults::prod::default_relay_map().urls::<Vec<_>>() {
                    addr = addr.with_relay_url(url);
                }
            }
            return dial(addr).await.context("iroh task connection");
        }
        if let Some(current) = self.preferred_relay() {
            if let Ok(conn) = dial(addr.clone().with_relay_url(current.clone())).await {
                return Ok(conn);
            }
            // The peer may have a different reachable home relay.
            for url in self.config.relays.iter().filter(|url| **url != current) {
                if let Ok(conn) = dial(addr.clone().with_relay_url(url.clone())).await {
                    return Ok(conn);
                }
            }
        }
        for url in self.config.relays.iter().chain(&relay_hints) {
            addr = addr.with_relay_url(url.clone());
        }
        if self.active_relay.is_none() || !relay_hints.is_empty() {
            if let Ok(conn) = dial(addr.clone()).await {
                return Ok(conn);
            }
        }
        // Try the peer's public home relays only after its private/direct routes failed.
        if self.config.use_n0_public_relays {
            if !self.config.relays.is_empty() {
                let lookup = self
                    .endpoint
                    .dns_resolver()?
                    .lookup_endpoint_by_id(&node_id, iroh::dns::N0_DNS_ENDPOINT_ORIGIN_PROD);
                if let Ok(Ok(info)) = timeout(Duration::from_secs(2), lookup).await {
                    addr.addrs.extend(info.into_endpoint_addr().addrs);
                }
            }
            for url in iroh::defaults::prod::default_relay_map().urls::<Vec<_>>() {
                addr = addr.with_relay_url(url);
            }
        }
        dial(addr).await.context("retry iroh connection")
    }

    pub async fn path_info(&self, id: EndpointId) -> Option<TransportAddr> {
        let remote = self.endpoint.remote_info(id).await?;
        remote
            .into_addrs()
            .find(|addr| matches!(addr.usage(), TransportAddrUsage::Active))
            .map(|addr| addr.into_addr())
    }

    pub async fn ping(
        &self,
        id: EndpointId,
        hints: &[SocketAddr],
    ) -> Result<(Duration, Option<TransportAddr>)> {
        let mut conn = self.connect(id, hints).await?;
        let rtt = match timeout(ATTEMPT, echo(&conn)).await {
            Ok(Ok(rtt)) => rtt,
            _ => {
                conn = self.connect(id, hints).await?;
                timeout(ATTEMPT, echo(&conn))
                    .await
                    .context("ping retry timed out")??
            }
        };
        let path = conn
            .paths()
            .iter()
            .find(|p| p.is_selected())
            .map(|p| p.remote_addr().clone());
        Ok((Duration::from_secs_f64(rtt.rtt_ms / 1000.), path))
    }

    #[cfg(target_os = "android")]
    pub async fn network_change(&self) {
        self.endpoint.network_change().await;
    }

    pub async fn close(self) {
        self.shutdown().await;
    }

    /// Tell every peer that this endpoint is leaving. Without it they keep
    /// asking over the old path until it times out, although the restarted
    /// daemon is already there under another port.
    pub async fn shutdown(&self) {
        self.endpoint.close().await;
    }
}

impl Drop for MeshTransport {
    fn drop(&mut self) {
        self.accept.abort();
        if let Some(task) = &self.policy {
            task.abort();
        }
    }
}

async fn reachable_relay(client: &reqwest::Client, ordered: &[RelayUrl]) -> Option<usize> {
    let probes = ordered.iter().map(|url| async {
        let probe = url.join("ping").ok()?;
        let reply = client.get(probe).send().await.ok()?;
        reply.status().is_success().then_some(())
    });
    futures::future::join_all(probes)
        .await
        .iter()
        .position(Option::is_some)
}

async fn ranked_relay_policy(
    ep: Endpoint,
    ordered: Vec<RelayUrl>,
    active: watch::Sender<RelayUrl>,
    use_n0: bool,
) {
    let Ok(client) = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
    else {
        return;
    };
    let mut index = 0;
    loop {
        sleep(ATTEMPT).await;
        if ep.is_closed() {
            break;
        }
        let connected = ep
            .home_relay_status()
            .get()
            .iter()
            .any(|s| *s.url() == ordered[index] && s.is_connected());
        let preferred = reachable_relay(&client, &ordered[..index]).await;
        let next = if let Some(higher) = preferred {
            higher
        } else if connected {
            index
        } else {
            // A responsive probe alone cannot prove the current relay accepted a session.
            reachable_relay(&client, &ordered[index + 1..])
                .await
                .map(|i| index + 1 + i)
                .unwrap_or((index + 1) % ordered.len())
        };
        if next != index {
            let url = ordered[next].clone();
            ep.insert_relay(url.clone(), std::sync::Arc::new(url.clone().into()))
                .await;
            ep.remove_relay(&ordered[index]).await;
            active.send_replace(url);
            index = next;
            if use_n0 {
                let public = iroh::defaults::prod::default_relay_map();
                set_public_lookup(&ep, public.contains(&ordered[index]));
            }
        }
    }
}

async fn relay_policy(ep: Endpoint, own: Vec<RelayUrl>) {
    let public = iroh::defaults::prod::default_relay_map().relays::<Vec<_>>();
    let mut reports = ep.net_report();
    let mut fallback = false;
    loop {
        sleep(ATTEMPT).await;
        if ep.is_closed() {
            break;
        }
        let connected = ep
            .home_relay_status()
            .get()
            .iter()
            .any(|s| own.contains(s.url()) && s.is_connected());
        let recovered = reports.update()
            && fallback
            && reports.peek().as_ref().is_some_and(|report| {
                report
                    .relay_latency
                    .iter()
                    .any(|(_, url, _)| own.contains(url))
            });
        if fallback && (connected || recovered) {
            for relay in &public {
                if !own.contains(&relay.url) {
                    ep.remove_relay(&relay.url).await;
                }
            }
            if let Ok(lookup) = ep.address_lookup() {
                lookup.clear();
            }
            fallback = false;
        } else if !fallback && !connected {
            for relay in &public {
                if !own.contains(&relay.url) {
                    ep.insert_relay(relay.url.clone(), relay.clone()).await;
                }
            }
            set_public_lookup(&ep, true);
            fallback = true;
        }
    }
}

fn set_public_lookup(ep: &Endpoint, enabled: bool) {
    use iroh::address_lookup::{
        AddressLookupBuilder, DnsAddressLookup, PkarrPublisher, PkarrResolver,
    };
    if let Ok(lookup) = ep.address_lookup() {
        lookup.clear();
        if !enabled {
            return;
        }
        if let Ok(s) = PkarrPublisher::n0_dns().into_address_lookup(&ep) {
            lookup.add(s);
        }
        if let Ok(s) = PkarrResolver::n0_dns().into_address_lookup(&ep) {
            lookup.add(s);
        }
        if let Ok(s) = DnsAddressLookup::n0_dns().into_address_lookup(&ep) {
            lookup.add(s);
        }
    }
}

async fn accept_loop(
    ep: Endpoint,
    live: Live,
    #[cfg(all(unix,feature="service"))]
    ollama: Option<Arc<crate::ollama::Runtime>>,
    max_request_bytes: usize,
    gossip: std::sync::Arc<crate::load_gossip::LoadGossip>,
    status: watch::Receiver<Status>,
    duty: std::sync::Arc<Duty>,
    started: Instant,
    executors: std::sync::Arc<crate::container::Executors>,
    services: std::sync::Arc<crate::named_service::Services>,
    #[cfg(unix)]
    workload_services: std::sync::Arc<std::collections::BTreeMap<String, crate::workload_stream::Service>>,
    #[cfg(unix)]
    stream_services: crate::service_stream::Offered,
    task_peers: std::sync::Arc<std::collections::BTreeSet<EndpointId>>,
) {
    while let Some(incoming) = ep.accept().await {
        let live = live.clone();
        #[cfg(all(unix,feature="service"))]
        let ollama = ollama.clone();
        let task_peers = task_peers.clone();
        let gossip = gossip.clone();
        let status = status.clone();
        let duty = duty.clone();
        let services = services.clone();
        let executors = executors.clone();
        #[cfg(unix)]
        let workload_services = workload_services.clone();
        #[cfg(unix)]
        let stream_services = stream_services.clone();
        tokio::spawn(async move {
            let conn = incoming.await?;
            let remote = conn.remote_id();
            let known = live.current().map_or_else(|| task_peers.contains(&remote), |m| m.members.contains(&remote));
            // Standalone and v1 nested domains allow public probes; v2 requires membership.
            let ping_only = !known && live.permits(remote) && !services.admits_external(remote);
            if !known && !ping_only {
                // Never promote this connection into the administrative dispatcher,
                // even if a later roster includes the remote key.
                return services.serve_external(conn).await;
            }
            live.guard(&conn)?;
            while let Ok((mut send, mut recv)) = conn.accept_bi().await {
                let live = live.clone();
                let peer = conn.remote_id();
                ensure!(live.permits(peer), "revoked stream");
                #[cfg(all(unix,feature="service"))]
                let ollama = ollama.clone();
                let gossip = gossip.clone();
                let conn = conn.clone();
                let services = services.clone();
                let executors = executors.clone();
                let task_peers = task_peers.clone();
                let admission = live.clone();
                #[cfg(unix)]
                let workload_services = workload_services.clone();
                #[cfg(unix)]
                let stream_services = stream_services.clone();
                let mut snapshot = *status.borrow();
                snapshot.uptime_s = started.elapsed().as_secs();
                // Both periods end without a call, also on a node that runs no elections.
                snapshot.withdrawn = Some(duty.withdrawn());
                tokio::spawn(async move {
                    let operation = async move {
                    let mut frame = [0; 9];
                    recv.read_exact(&mut frame[..1]).await?;
                    ensure!(!ping_only || frame[0] == PING, "unlisted stream");
                    let membership = admission.current();
                    ensure!(admission.permits(peer), "revoked stream");
                    ensure!(ping_only || membership.as_ref().is_none_or(|m| m.members.contains(&peer)), "unlisted stream");
                    let task_peers = membership.as_ref().map_or(task_peers.as_ref(), |m| m.writers());
                    #[cfg(all(unix,feature="service"))]
                    if frame[0] == OLLAMA {
                        ensure!(task_peers.contains(&conn.remote_id()), "unlisted inference peer");
                        return ollama.context("inference disabled")?.serve(tokio::io::join(recv, send), None).await;
                    }
                    #[cfg(unix)]
                    if frame[0] == WORKLOAD_STREAM {
                        let readers = membership.as_ref().map_or(task_peers, |m| &m.members);
                        crate::workload_stream::serve(peer, readers, task_peers, &workload_services, send, recv).await?;
                        return Ok::<_, anyhow::Error>(());
                    }
                    #[cfg(unix)]
                    if matches!(frame[0], SERVICE_STREAM | ENTRY_STREAM) {
                        ensure!(task_peers.contains(&peer), "unlisted stream caller");
                        return crate::service_stream::serve(peer, stream_services, send, recv, frame[0] == ENTRY_STREAM).await;
                    }
                    if frame[0] == RPC {
                        timeout(crate::named_service::DEADLINE, async {
                            let bytes = recv.read_to_end(crate::named_service::LIMIT).await?;
                            ensure!(task_peers.contains(&peer), "unlisted RPC caller");
                            let reply = services.call(peer, false, &bytes).await?;
                            send.write_all(&reply).await?;
                            send.finish()?;
                            Ok::<_, anyhow::Error>(())
                        }).await??;
                    }
                    if frame[0] == GOSSIP {
                        ensure!(task_peers.contains(&peer), "new load publisher in limited mode");
                        gossip.receive(&conn, &mut recv, membership.as_deref()).await?;
                        send.finish()?;
                    }
                    if frame[0] == PING {
                        recv.read_exact(&mut frame[1..]).await?;
                        send.write_all(&frame[1..]).await?;
                        if recv.read_to_end(1).await?.as_slice() == [1] {
                            send.write_all(&serde_json::to_vec(&snapshot)?).await?;
                        }
                        send.finish()?;
                    }
                    if frame[0] == TASK {
                        ensure!(task_peers.contains(&conn.remote_id()), "unlisted task caller");
                        // A JSON byte array takes at most four bytes per input byte.
                        let request = recv.read_to_end(4 * max_request_bytes + 65536).await?;
                        let request: TaskWire = serde_json::from_slice(&request)?;
                        ensure!(request.input.len() <= max_request_bytes, "task input too large");
                        // JSON whitespace acknowledges receipt without changing the reply format.
                        send.write_all(b" ").await?;
                        // Stop waiting (and give up the queue position) once the caller
                        // cannot use the result any more.
                        let run = timeout(worker_deadline(request.deadline_ms), executors.run_with_warm_only(&request.class, &request.input, request.warm_only));
                        let result = tokio::select! {
                            result = run => result.map_err(|_| anyhow::anyhow!("task deadline exceeded"))??,
                            _ = send.stopped() => anyhow::bail!("task caller left"),
                        };
                        let reply = TaskWireReply { task_id: request.task_id, result };
                        send.write_all(&serde_json::to_vec(&reply)?).await?;
                        send.finish()?;
                    }
                    Ok::<_, anyhow::Error>(())
                    };
                    tokio::select! {
                        biased;
                        _ = live.revoked(peer) => anyhow::bail!("roster membership revoked"),
                        result = operation => result,
                    }
                });
            }
            Ok::<_, anyhow::Error>(())
        });
    }
}

#[derive(serde::Deserialize, serde::Serialize)]
struct TaskWire {
    task_id: String,
    class: String,
    input: Vec<u8>,
    /// Caller's remaining budget; older callers omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deadline_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    warm_only: bool,
}

/// Task bytes travel as a JSON number array: up to four bytes per input byte.
/// The 64 KiB headroom covers metadata even fully escaped (task_id 512 and
/// class 256 bytes at up to 6 bytes each as `\uXXXX`).
const TASK_WIRE_LIMIT: usize = 4 * 32 * 1024 * 1024 + 64 * 1024;
const DEFAULT_WORKER_DEADLINE: Duration = Duration::from_secs(30);
const MAX_WORKER_DEADLINE: Duration = Duration::from_secs(3600);

fn worker_deadline(deadline_ms: Option<u64>) -> Duration {
    deadline_ms.map_or(DEFAULT_WORKER_DEADLINE, Duration::from_millis).min(MAX_WORKER_DEADLINE)
}
#[derive(serde::Deserialize, serde::Serialize)]
struct TaskWireReply { task_id: String, result: Vec<u8> }

// Cancelling wait_with_output must also stop descendants holding the output pipe.
#[cfg(unix)]
struct ExecutorGroup(i32);

#[cfg(unix)]
impl Drop for ExecutorGroup {
    fn drop(&mut self) {
        if self.0 > 1 {
            // SAFETY: process_group(0) below gives this child its own group.
            unsafe { libc::killpg(self.0, libc::SIGKILL); }
        }
    }
}

pub async fn run_executor(argv: &[String], input: &[u8]) -> Result<Vec<u8>> {
    let command = argv.first().context("empty executor")?;
    let mut process = tokio::process::Command::new(command);
    #[cfg(unix)]
    process.process_group(0);
    let mut child = process
        .args(&argv[1..])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    #[cfg(unix)]
    let mut group = ExecutorGroup(child.id().context("missing executor pid")? as i32);
    let mut stdin = child.stdin.take().context("executor stdin")?;
    let (_, output) = tokio::try_join!(
        async move { stdin.write_all(input).await },
        child.wait_with_output(),
    )?;
    anyhow::ensure!(output.status.success(), "executor failed");
    #[cfg(unix)]
    { group.0 = 0; }
    Ok(output.stdout)
}

#[derive(Debug)]
pub enum TaskDispatchError {
    Unreachable,
    FirstResponseTimeout,
    InvalidResponse,
    Unknown,
}

impl MeshTransport {
    pub async fn run_task(
        &self,
        node_id: EndpointId,
        task_id: &str,
        class: &str,
        input: &[u8],
        first_response_budget: Duration,
        deadline: Duration,
    ) -> std::result::Result<Vec<u8>, TaskDispatchError> {
        self.run_task_with_warm_only(node_id,task_id,class,input,first_response_budget,deadline,false).await
    }

    pub async fn run_task_with_warm_only(
        &self, node_id:EndpointId, task_id:&str, class:&str, input:&[u8], first_response_budget:Duration, deadline:Duration, warm_only:bool,
    ) -> std::result::Result<Vec<u8>, TaskDispatchError> {
        let started = Instant::now();
        let preflight = async {
            ensure!(self.writer_allowed(self.node_id()), "new task caller in limited mode");
            let conn = self.connect_with_routes(node_id, &[], false).await?;
            let (send, recv) = conn.open_bi().await?;
            Ok::<_, anyhow::Error>((conn, send, recv))
        };
        let (conn, mut send, mut recv) = timeout(first_response_budget, preflight)
            .await
            .map_err(|_| TaskDispatchError::FirstResponseTimeout)?
            .map_err(|_| TaskDispatchError::Unreachable)?;
        let send_and_ack = async {
            send.write_u8(TASK).await?;
            send.write_all(&serde_json::to_vec(&TaskWire {
                task_id: task_id.into(),
                class: class.into(),
                input: input.to_vec(),
                deadline_ms: Some(deadline.as_millis() as u64),
                warm_only,
            })?).await?;
            send.finish()?;
            let mut first = [0];
            recv.read_exact(&mut first).await?;
            Ok::<_, anyhow::Error>(first[0])
        };
        let first = timeout(first_response_budget.saturating_sub(started.elapsed()), send_and_ack)
            .await
            .map_err(|_| TaskDispatchError::Unknown)?
            .map_err(|_| TaskDispatchError::Unknown)?;
        let _conn = conn;
        let mut bytes = recv.read_to_end(TASK_WIRE_LIMIT).await
            .map_err(|_| TaskDispatchError::Unknown)?;
        // Older workers start their response with the JSON body.
        if first != b' ' {
            bytes.insert(0, first);
        }
        let reply: TaskWireReply = serde_json::from_slice(&bytes)
            .map_err(|_| TaskDispatchError::Unknown)?;
        if reply.task_id != task_id {
            return Err(TaskDispatchError::Unknown);
        }
        Ok(reply.result)
    }
}

pub(crate) async fn echo(conn: &Connection) -> Result<Reply> {
    let stamp = (SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros() as u64).to_be_bytes();
    let start = Instant::now();
    let (mut send, mut recv) = conn.open_bi().await?;
    let mut frame = [PING; 10];
    frame[1..9].copy_from_slice(&stamp);
    frame[9] = 1;
    send.write_all(&frame).await?;
    send.finish()?;
    let bytes = recv.read_to_end(4096).await?;
    ensure!(bytes.starts_with(&stamp), "timestamp echo mismatch");
    let status = serde_json::from_slice::<Status>(&bytes[8..])
        .ok()
        .filter(|s| s.version == 1);
    Ok(Reply {
        rtt_ms: start.elapsed().as_secs_f64() * 1000.,
        status,
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn probe_budget_has_relay_floor_and_tracks_jitter() {
        let interval = Duration::from_secs(2);
        let mut budget = ProbeBudget::default();
        assert_eq!(budget.timeout(interval), Duration::from_millis(5000));
        budget.record(2200.);
        assert_eq!(budget.timeout(interval), Duration::from_millis(5000));
        budget.record(2800.);
        assert!(budget.timeout(interval) > Duration::from_millis(5000));
    }

    #[test]
    fn node_key_is_private_and_stable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".mesh/node.key");
        let first = load_key(&path).unwrap();
        assert_eq!(first.public(), load_key(&path).unwrap().public());
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[tokio::test]
    async fn silence_shows_in_replies_of_a_node_without_elections() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = |name: &str, peers| Config {
            key_path: Some(dir.path().join(name)), bind_addr: Some("127.0.0.1:0".parse().unwrap()),
            use_n0_public_relays: false, peers, ..Default::default()
        };
        let asker = load_key(&dir.path().join("asker"))?;
        let node = MeshTransport::start(config("node", vec![Peer { node_id: asker.public(), addresses: vec![], relay_url: None }])).await?;
        let peer = MeshTransport::start(config("asker", vec![Peer { node_id: node.node_id(), addresses: node.bound_sockets(), relay_url: None }])).await?;
        let conn = peer.connect(node.node_id(), &[]).await?;
        let withdrawn = async || Ok::<_, anyhow::Error>(echo(&conn).await?.status.context("no status")?.withdrawn);
        assert_eq!(withdrawn().await?, Some(false));
        node.ready(Duration::from_millis(300));
        assert_eq!(withdrawn().await?, Some(false));
        sleep(Duration::from_millis(400)).await;
        assert_eq!(withdrawn().await?, Some(true));
        node.ready(Duration::from_secs(60));
        assert_eq!(withdrawn().await?, Some(false));
        Ok(())
    }
}
