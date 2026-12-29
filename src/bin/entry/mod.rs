//! The ingress never owns a server certificate or constructs a TLS session.
use anyhow::{ensure, Context, Result};
use futures::{stream, StreamExt};
use iroh::EndpointId;
use mesh_core::{iroh_transport::MeshTransport, roster::Role, service_stream::Entry};
use serde_json::{json, Value};
use socket2::{SockRef, TcpKeepalive};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{copy_bidirectional_with_sizes, AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{watch, Semaphore},
    time::{timeout, Instant},
};
use tokio_rustls::{
    rustls::{self, pki_types::ServerName},
    TlsConnector,
};

const HELLO: usize = 16 * 1024;
const PARSERS: usize = 64;
const BUDGET: Duration = Duration::from_secs(2);
const EXTERNAL_BUDGET: Duration = Duration::from_secs(6);
const ENTRY_BUFFER: usize = 8 * 1024;
type Shared = Arc<Mutex<Value>>;
type Routes = Vec<(String, EndpointId)>;

#[derive(Default)]
pub(super) struct Status {
    report: Shared,
    slots: std::sync::OnceLock<(Arc<Semaphore>, usize)>,
}

impl Status {
    pub(super) fn snapshot(&self) -> Value {
        let mut report = self.report.lock().unwrap().clone();
        if let Some((slots, limit)) = self.slots.get() {
            report["outgoing_buffer_bytes"] =
                json!((limit - slots.available_permits()) * 2 * ENTRY_BUFFER);
        }
        report
    }
}

#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    listen: Option<SocketAddr>,
    sites: Vec<String>,
    #[serde(default)]
    nodes: Vec<EndpointId>,
    service: String,
    #[serde(default)]
    addresses: Vec<SocketAddr>,
}

impl Config {
    pub(super) fn start(
        mut self,
        mesh: Arc<MeshTransport>,
        view: Shared,
        slots: Arc<Semaphore>,
        state: &Status,
    ) -> Result<()> {
        ensure!(
            !self.sites.is_empty()
                && (self.listen.is_none()
                    || (!self.nodes.is_empty() && !self.nodes.contains(&mesh.node_id()))),
            "entry sites required; listening needs remote entry nodes"
        );
        ensure!(
            self.sites
                .len()
                .checked_mul(self.nodes.len())
                .is_some_and(|n| n <= 64)
                && self
                    .sites
                    .len()
                    .checked_mul(self.addresses.len())
                    .is_some_and(|n| n <= 64),
            "too many entry targets"
        );
        for site in &mut self.sites {
            site.make_ascii_lowercase();
            ensure!(
                matches!(
                    ServerName::try_from(site.as_str()),
                    Ok(ServerName::DnsName(_))
                ),
                "invalid entry site"
            );
        }
        let config = Arc::new(self);
        let status = state.report.clone();
        let _ = state.slots.set((slots.clone(), slots.available_permits()));
        *status.lock().unwrap() = json!({"listening":false, "healthy":[], "external":[],
            "buffer_limit_bytes": slots.available_permits() * 4 * ENTRY_BUFFER + PARSERS * HELLO});
        let (tx, rx) = watch::channel(Routes::new());
        if config.listen.is_some() {
            tokio::spawn(config.clone().health(mesh.clone(), tx, status.clone()));
            tokio::spawn(config.clone().listen(mesh, view, slots, rx, status.clone()));
        }
        tokio::spawn(config.clone().external(status.clone()));
        Ok(())
    }

    // Re-read the signed membership for each decision, even between probe rounds.
    fn order(&self, mesh: &MeshTransport, leader: Option<&str>) -> Vec<EndpointId> {
        let Some(roster) = mesh.roster() else {
            return vec![];
        };
        let mut peers = roster
            .nodes
            .iter()
            .filter_map(|node| {
                let id = node.node_id.parse::<EndpointId>().ok()?;
                if node.child_domain_id.is_some() || !self.nodes.contains(&id) {
                    return None;
                }
                let standby = node.roles.iter().any(|r| matches!(r, Role::Standby));
                if !node.candidate() && !standby {
                    return None;
                }
                Some((standby, leader_differs(id, leader), node.priority, id))
            })
            .collect::<Vec<_>>();
        peers.sort_unstable();
        peers.into_iter().map(|p| p.3).collect()
    }

    async fn health(
        self: Arc<Self>,
        mesh: Arc<MeshTransport>,
        tx: watch::Sender<Routes>,
        status: Shared,
    ) {
        let mut ticks = tokio::time::interval(Duration::from_secs(3));
        loop {
            ticks.tick().await;
            let peers = self.order(&mesh, None);
            let mut probes = Vec::new();
            for site in &self.sites {
                for &peer in &peers {
                    let mesh = mesh.clone();
                    let service = &self.service;
                    let entry = Entry {
                        site: site.clone(),
                        client: None,
                    };
                    probes.push(async move {
                        let ok = mesh
                            .open_with_entry(peer, service, BUDGET, Some(&entry))
                            .await
                            .is_ok();
                        (entry.site, peer, ok)
                    });
                }
            }
            let checks = futures::future::join_all(probes).await;
            let routes: Routes = checks
                .iter()
                .filter(|c| c.2)
                .map(|c| (c.0.clone(), c.1))
                .collect();
            {
                let mut s = status.lock().unwrap();
                s["healthy"] = json!(routes);
                s["checks"] = json!(checks);
            }
            if tx.send(routes).is_err() {
                return;
            }
        }
    }

    async fn listen(
        self: Arc<Self>,
        mesh: Arc<MeshTransport>,
        view: Shared,
        slots: Arc<Semaphore>,
        mut rx: watch::Receiver<Routes>,
        status: Shared,
    ) {
        let parsers = Arc::new(Semaphore::new(PARSERS));
        let mut listener = None;
        loop {
            if rx.borrow_and_update().is_empty() {
                listener = None;
                status.lock().unwrap()["listening"] = false.into();
            } else if listener.is_none() {
                match TcpListener::bind(self.listen.expect("listener is configured")).await {
                    Ok(socket) => {
                        listener = Some(socket);
                        status.lock().unwrap()["listening"] = true.into();
                        status.lock().unwrap()["bind_error"] = Value::Null;
                    }
                    Err(e) => status.lock().unwrap()["bind_error"] = json!(e.to_string()),
                }
            }
            let Some(socket) = &listener else {
                if rx.changed().await.is_err() {
                    return;
                }
                continue;
            };
            tokio::select! {
                changed = rx.changed() => if changed.is_err() { return; },
                accepted = async {
                    let parser = parsers.clone().acquire_owned().await.unwrap();
                    (parser, socket.accept().await)
                } => {
                    let (parser, Ok((mut tcp, client))) = accepted else {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    };
                    if enable_keepalive(&tcp).is_err() {
                        continue;
                    }
                    let Ok(slot) = slots.clone().try_acquire_owned() else { continue; };
                    let (config,mesh,view,rx) = (self.clone(),mesh.clone(),view.clone(),rx.clone());
                    tokio::spawn(async move {
                        let _slot = slot;
                        let Ok(Ok((site,bytes))) = timeout(Duration::from_secs(5), hello(&mut tcp)).await else { return; };
                        let peers = config.order(&mesh, view.lock().unwrap()["owner_node_id"].as_str());
                        let entry = Entry { site, client: Some(client) };
                        for peer in peers {
                            if !rx.borrow().iter().any(|r| r.0 == entry.site && r.1 == peer) { continue; }
                            if let Ok(mut remote) = mesh.open_with_entry(peer, &config.service, BUDGET, Some(&entry)).await {
                                // No retry once any client bytes could have reached the application.
                                if remote.write_all(&bytes).await.is_err() { return; }
                                drop(bytes);
                                drop(parser);
                                let _ = copy_bidirectional_with_sizes(&mut tcp, &mut remote, ENTRY_BUFFER, ENTRY_BUFFER).await;
                                return;
                            }
                        }
                    });
                }
            }
        }
    }

    async fn external(self: Arc<Self>, status: Shared) {
        if self.addresses.is_empty() {
            return;
        }
        let roots =
            rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("ring supports TLS")
        .with_root_certificates(roots)
        .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(tls));
        let mut ticks = tokio::time::interval(Duration::from_secs(20));
        loop {
            ticks.tick().await;
            let mut probes = Vec::new();
            for site in &self.sites {
                for &address in &self.addresses {
                    let tls = connector.clone();
                    let name = ServerName::try_from(site.clone()).unwrap();
                    probes.push(async move {
                        let start = Instant::now();
                        let result = timeout(EXTERNAL_BUDGET, async {
                            let tcp = TcpStream::connect(address).await?;
                            tls.connect(name, tcp).await.map(|_| ())
                        }).await;
                        json!({"site":site,"address":address,"ok":matches!(result, Ok(Ok(()))),"elapsed_ms":start.elapsed().as_millis()})
                    });
                }
            }
            let results = stream::iter(probes).buffered(8).collect::<Vec<_>>().await;
            status.lock().unwrap()["external"] = json!(results);
        }
    }
}

fn leader_differs(id: EndpointId, leader: Option<&str>) -> bool {
    leader.and_then(|value| value.parse::<EndpointId>().ok()) != Some(id)
}

fn enable_keepalive(tcp: &TcpStream) -> std::io::Result<()> {
    SockRef::from(tcp).set_tcp_keepalive(
        &TcpKeepalive::new()
            .with_time(Duration::from_secs(60))
            .with_retries(3),
    )
}

async fn hello(tcp: &mut TcpStream) -> Result<(String, Vec<u8>)> {
    let mut parser = rustls::server::Acceptor::default();
    let mut bytes = vec![0; HELLO];
    let mut used = 0;
    loop {
        let n = tcp.read(&mut bytes[used..]).await?;
        ensure!(n > 0, "incomplete ClientHello");
        let mut chunk = &bytes[used..used + n];
        used += n;
        while !chunk.is_empty() {
            ensure!(parser.read_tls(&mut chunk)? > 0, "invalid TLS record");
            if let Some(accepted) = parser.accept().ok().context("invalid hello")? {
                let site = accepted
                    .client_hello()
                    .server_name()
                    .context("missing SNI")?
                    .to_ascii_lowercase();
                bytes.truncate(used);
                return Ok((site, bytes));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leader_matches_an_alternate_endpoint_id_encoding() {
        let id = iroh::SecretKey::generate().public();
        let alternate = data_encoding::BASE32_NOPAD.encode(id.as_bytes());
        assert_ne!(alternate, id.to_string());
        assert!(!leader_differs(id, Some(&alternate)));
    }

    #[tokio::test]
    async fn accepted_sockets_use_sixty_second_three_probe_keepalive() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        enable_keepalive(&server).unwrap();
        let socket = SockRef::from(&server);
        assert!(socket.keepalive().unwrap());
        assert_eq!(
            socket.tcp_keepalive_time().unwrap(),
            Duration::from_secs(60)
        );
        assert_eq!(socket.tcp_keepalive_retries().unwrap(), 3);
        drop((client, server));
    }
}
