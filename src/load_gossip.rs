//! One authenticated load observation per stream. Empty FIN acknowledges receipt.
use crate::{
    iroh_transport::{MeshTransport, GOSSIP},
    load::{Collector, LoadTable, NodeLoad, ReachableVia},
};
use anyhow::{ensure, Result};
use iroh::{
    endpoint::{Connection, RecvStream},
    EndpointId, TransportAddr,
};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::timeout;

pub struct LoadGossip {
    pub table: LoadTable,
    pub local: LoadTable,
    peers: BTreeSet<EndpointId>,
    collector: Arc<Mutex<Collector>>,
    period: Duration,
}
impl LoadGossip {
    pub(crate) fn new(
        id: EndpointId,
        peers: impl Iterator<Item = EndpointId>,
        period: Duration,
    ) -> Self {
        Self {
            table: LoadTable::new(period),
            local: LoadTable::new(period),
            peers: peers.filter(|p| *p != id).collect(),
            collector: Arc::new(Mutex::new(Collector::new(id.to_string(), period))),
            period,
        }
    }
    pub fn set_queue_len(&self, len: u32) {
        self.collector.lock().unwrap().set_queue_len(len);
    }
    pub fn set_warm_classes(&self, classes: Vec<String>) {
        self.collector.lock().unwrap().set_warm_classes(classes);
    }
    pub fn set_classes_supported(&self, classes: Vec<String>) {
        self.collector
            .lock()
            .unwrap()
            .set_classes_supported(classes);
    }
    pub(crate) async fn receive(&self, conn: &Connection, recv: &mut RecvStream,
        membership: Option<&crate::live_roster::Membership>) -> Result<()> {
        let id = conn.remote_id();
        let listed = membership.map_or_else(|| self.peers.contains(&id), |m| {
            m.roster.nodes.iter().any(|n| n.child_domain_id.is_none() && n.node_id.parse::<EndpointId>().ok() == Some(id))
        });
        ensure!(listed, "unlisted load publisher");
        let bytes = timeout(self.period, recv.read_to_end(1024 * 1024)).await??;
        let mut load: NodeLoad = serde_json::from_slice(&bytes)?;
        ensure!(load.node_id == id.to_string(), "load identity mismatch");
        load.reachable_via =
            conn.paths()
                .iter()
                .find(|p| p.is_selected())
                .and_then(|p| match p.remote_addr() {
                    TransportAddr::Ip(_) => Some(ReachableVia::Direct),
                    TransportAddr::Relay(_) => Some(ReachableVia::Relay),
                    _ => None,
                });
        self.table.observe(load);
        Ok(())
    }
    pub async fn publish(&self, transport: &MeshTransport) -> Result<()> {
        let mut peers: Vec<_> = self.peers.iter().map(|&id| (id, None)).collect();
        loop {
            if let Some(roster) = transport.roster() {
                let ids: BTreeSet<EndpointId> = roster.nodes.iter().filter(|n| n.child_domain_id.is_none())
                    .filter_map(|n| n.node_id.parse().ok()).filter(|id| *id != transport.node_id()).collect();
                peers.retain(|(id, _)| ids.contains(id));
                for id in ids {
                    if !peers.iter().any(|(peer, _)| *peer == id) { peers.push((id, None)); }
                }
            }
            let next = tokio::time::Instant::now() + self.period;
            let collector = self.collector.clone();
            let load =
                tokio::task::spawn_blocking(move || collector.lock().unwrap().collect()).await?;
            self.local.observe(load.clone());
            if !transport.writer_allowed(transport.node_id()) {
                tokio::time::sleep_until(next).await;
                continue;
            }
            let mut frame = vec![GOSSIP];
            serde_json::to_writer(&mut frame, &load)?;
            let frame = &frame;
            futures::future::join_all(peers.iter_mut().map(|(id, cached)| async move {
                let result = timeout(self.period, async {
                    if cached.is_none() {
                        *cached = Some(transport.connect(*id, &[]).await?);
                    }
                    let (mut send, mut recv) = cached.as_ref().unwrap().open_bi().await?;
                    send.write_all(frame).await?;
                    send.finish()?;
                    recv.read_to_end(0).await?;
                    Ok::<_, anyhow::Error>(())
                })
                .await;
                if !matches!(result, Ok(Ok(()))) {
                    *cached = None;
                }
            }))
            .await;
            tokio::time::sleep_until(next).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iroh_transport::{Config, Peer};
    #[tokio::test]
    async fn authenticated_loopback_load() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let client_key = iroh::SecretKey::generate();
        std::fs::write(dir.path().join("client"), client_key.to_bytes())?;
        let config = |name: &str, id, addresses| Config {
            key_path: Some(dir.path().join(name)),
            use_n0_public_relays: false,
            bind_addr: Some("127.0.0.1:0".parse().unwrap()),
            peers: vec![Peer {
                node_id: id,
                addresses,
                relay_url: None,
            }],
            ..Config::default()
        };
        let server = MeshTransport::start(config("server", client_key.public(), vec![])).await?;
        let client =
            MeshTransport::start(config("client", server.node_id(), server.bound_sockets()))
                .await?;
        client.load_gossip.set_queue_len(3);
        client.load_gossip.set_classes_supported(vec!["ocr".into()]);
        let check = async {
            loop {
                if let Some((load, _, stale)) = server.load_gossip.table.snapshot().pop() {
                    assert!(!stale);
                    assert_eq!(load.node_id, client.node_id().to_string());
                    assert_eq!(load.queue_len, 3);
                    assert_eq!(load.classes_supported, ["ocr"]);
                    assert_eq!(load.reachable_via, Some(ReachableVia::Direct));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            result=client.load_gossip.publish(&client)=>result?,
            result=timeout(Duration::from_secs(10),check)=>result?,
        }
        client.close().await;
        server.close().await;
        Ok(())
    }
}
