//! Signed membership is rechecked independently of leader probes and idle streams.
use crate::roster::{unix_seconds, Cache, Roster, SignedRoster};
use anyhow::Result;
use iroh::{endpoint::Connection, EndpointId};
use std::{collections::BTreeSet, path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::watch;

pub(crate) struct Membership {
    pub roster: Roster,
    pub members: BTreeSet<EndpointId>,
    pub granted: BTreeSet<EndpointId>,
    local: EndpointId,
}

impl Membership {
    fn new(roster: Roster, local: EndpointId) -> Self {
        let members = roster.nodes.iter().filter_map(|n| n.node_id.parse().ok()).collect();
        let granted = roster.grants.iter().filter_map(|id| id.parse().ok()).collect();
        Self { roster, members, granted, local }
    }

    pub fn permits(&self, peer: EndpointId) -> bool {
        self.roster.revision.is_none() ||
            (self.members.contains(&self.local) && self.members.contains(&peer))
    }

    pub fn limited(&self) -> bool {
        !self.permits(self.local) || self.roster.limited(unix_seconds())
    }

    pub fn writers(&self) -> &BTreeSet<EndpointId> {
        if self.limited() { &self.granted } else { &self.members }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Live(Option<watch::Receiver<Arc<Membership>>>);

fn read_next(cache: &Cache, source: Option<&std::path::Path>, old: &Roster) -> Result<Option<Roster>> {
    // The inbox and the managed cache can each advance (e.g. via `join`).
    let candidate = source.and_then(|path| SignedRoster::read(path).ok()).filter(|s| {
        s.verify(&cache.key).and_then(|next| next.advances(old)).unwrap_or(false)
    });
    if let Some(signed) = candidate {
        if let Ok((accepted, _)) = cache.accept(&signed) {
            return Ok(accepted.advances(old)?.then_some(accepted));
        }
    }
    let next = cache.load()?;
    Ok(next.advances(old)?.then_some(next))
}

impl Live {
    pub fn start(cache: Cache, source: Option<PathBuf>, roster: Roster, local: EndpointId) -> Self {
        let (tx, rx) = watch::channel(Arc::new(Membership::new(roster, local)));
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tx.closed() => break,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
                let current = tx.borrow().clone();
                let cache = cache.clone();
                let source = source.clone();
                let update = tokio::task::spawn_blocking(move || {
                    read_next(&cache, source.as_deref(), &current.roster)
                }).await;
                match update {
                    Ok(Ok(Some(next))) => { tx.send_replace(Arc::new(Membership::new(next, local))); }
                    Ok(Ok(None)) => {}
                    Ok(Err(e)) => eprintln!("roster refresh: {e:#}"),
                    Err(e) => eprintln!("roster reader: {e}"),
                }
            }
        });
        Self(Some(rx))
    }

    pub fn current(&self) -> Option<Arc<Membership>> {
        self.0.as_ref().map(|rx| rx.borrow().clone())
    }

    pub fn permits(&self, peer: EndpointId) -> bool {
        self.current().is_none_or(|m| m.permits(peer))
    }

    pub async fn changed(&self, current: &Arc<Membership>) {
        let Some(mut rx) = self.0.clone() else { return std::future::pending().await };
        let unchanged = Arc::ptr_eq(&rx.borrow_and_update(), current);
        if unchanged {
            let _ = rx.changed().await;
        }
    }

    pub async fn revoked(&self, peer: EndpointId) {
        let Some(mut rx) = self.0.clone() else { return std::future::pending().await };
        loop {
            if !rx.borrow_and_update().permits(peer) { break; }
            if rx.changed().await.is_err() { break; }
        }
    }

    pub fn guard(&self, conn: &Connection) -> Result<()> {
        if self.0.is_none() { return Ok(()); }
        let peer = conn.remote_id();
        if !self.permits(peer) {
            conn.close(0u32.into(), b"not a roster member");
            anyhow::bail!("not a roster member");
        }
        // A strong handle here would keep every short-lived RPC connection alive.
        let weak = conn.weak_handle();
        let closed = weak.closed();
        let live = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = closed => {}
                _ = live.revoked(peer) => {
                    if let Some(conn) = weak.upgrade() {
                        conn.close(0u32.into(), b"roster membership revoked");
                    }
                }
            }
        });
        Ok(())
    }
}
