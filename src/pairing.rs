//! Private, directional named-RPC routes. Never a source of roster members.
use crate::live_roster::Live;
use anyhow::{ensure, Context, Result};
use data_encoding::{BASE64URL_NOPAD, HEXLOWER};
use iroh::EndpointId;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

pub(crate) const HANDSHAKE: &str = "bezhands-pair";

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Prepare {
    peer: EndpointId,
    service: String,
    ticket_sha256: String,
    expires_ms: u64,
    #[serde(default)]
    addrs_hint: Vec<SocketAddr>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Revoke {
    peer: EndpointId,
    service: String,
}

#[derive(Deserialize)]
struct Invitation {
    version: u8,
    host: String,
    guest: String,
    target: String,
    nonce: String,
    expires_ms: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Direction {
    Inbound,
    Outbound,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Route {
    peer: EndpointId,
    service: String,
    direction: Direction,
    pub(crate) addrs_hint: Vec<SocketAddr>,
}

pub(crate) struct Match {
    pub(crate) route: Route,
    digest: String,
    words: [String; 3],
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Ledger {
    routes: Vec<Route>,
    spent: BTreeMap<String, u64>,
    // An invitation is live only while the local application is listening.
    #[serde(skip)]
    pending: BTreeMap<String, Prepare>,
}

pub(crate) struct Pairs {
    local: EndpointId,
    live: Live,
    path: PathBuf,
    state: Mutex<Ledger>,
}

fn now_ms() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis().try_into()?)
}

fn component(s: &str) -> bool {
    let valid = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    s.len() <= 128 && s.bytes().next().is_some_and(valid)
        && s.bytes().all(|b| valid(b) || matches!(b, b'.' | b'-'))
}

fn hex32(s: &str) -> bool {
    s.len() == 64 && HEXLOWER.decode(s.as_bytes()).is_ok()
}

// Same transcript as sdk/mesh/v1/pair.go. A null or unrelated listener reply
// must not turn a consumed invitation into a route.
fn words(ticket: &str) -> [String; 3] {
    let first = "sun moon rain oak pine red blue gold sea star sand snow rock lake bird wind ice mist fire sky dawn hill moss wave fern ash rose clay pearl fox elm dusk";
    let last = "light stone bloom leaf wood bank crest bell shore gate field point peak trail fall brook bird heart land tree wing cloud shell bridge mill horn spring path house port sail hill";
    let sum = Sha256::digest(format!("bezhands/pair/v1\0{ticket}"));
    let word = |list: &'static str, i: usize| list.split_whitespace().nth((sum[i] & 31) as usize).unwrap();
    std::array::from_fn(|i| format!("{}{}", word(first, i * 2), word(last, i * 2 + 1)))
}

fn validate(ticket: &str, p: &Prepare, local: EndpointId, direction: Direction, now: u64) -> Result<()> {
    let inv: Invitation = serde_json::from_slice(&BASE64URL_NOPAD.decode(ticket.as_bytes())?)?;
    let (host, guest) = match direction {
        Direction::Inbound => (local, p.peer),
        Direction::Outbound => (p.peer, local),
    };
    let (prefix, service) = inv.target.split_once('/').context("missing service")?;
    ensure!(inv.version == 1 && hex32(&inv.nonce) && component(prefix)
        && service == p.service && inv.host == host.to_string() && inv.guest == guest.to_string()
        && inv.expires_ms == p.expires_ms && now < inv.expires_ms, "invitation mismatch");
    Ok(())
}

impl Pairs {
    pub(crate) fn open(key: &Path, local: EndpointId, live: Live) -> Result<Self> {
        let path = key.with_file_name(format!("{local}.pairs.json"));
        let state = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ledger::default(),
            Err(e) => return Err(e.into()),
        };
        Ok(Self { local, live, path, state: Mutex::new(state) })
    }

    fn update<T>(&self, change: impl FnOnce(&mut Ledger, u64) -> Result<T>) -> Result<T> {
        let mut current = self.state.lock().unwrap();
        let mut next = current.clone();
        let now = now_ms()?;
        next.spent.retain(|_, expiry| *expiry > now);
        next.pending.retain(|_, p| p.expires_ms > now);
        let result = change(&mut next, now)?;
        let parent = self.path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        serde_json::to_writer(&mut tmp, &next)?;
        tmp.as_file().sync_all()?;
        tmp.persist(&self.path)?;
        *current = next;
        #[cfg(unix)]
        std::fs::File::open(parent)?.sync_all()?;
        Ok(result)
    }

    pub(crate) fn check(&self, peer: EndpointId) -> Result<()> {
        ensure!(peer != self.local, "self pairing");
        if let Some(m) = self.live.current() {
            if let Some(revision) = &m.roster.revision {
                let remote = peer.to_string();
                let local = self.local.to_string();
                ensure!(!revision.revoked_nodes.iter().any(|id| id == &remote || id == &local), "revoked pairing");
            }
        }
        Ok(())
    }

    pub(crate) fn prepare(&self, body: &[u8]) -> Result<()> {
        let p: Prepare = serde_json::from_slice(body)?;
        self.check(p.peer)?;
        ensure!(component(&p.service) && p.service != HANDSHAKE && hex32(&p.ticket_sha256), "invalid scope");
        let mut state = self.state.lock().unwrap();
        let now = now_ms()?;
        ensure!(p.expires_ms > now && p.expires_ms - now <= 86_400_000, "invalid expiry");
        ensure!(!state.spent.contains_key(&p.ticket_sha256), "spent invitation");
        state.pending.retain(|_, old| old.expires_ms > now);
        state.pending.insert(p.ticket_sha256.clone(), p);
        Ok(())
    }

    pub(crate) fn revoke(&self, body: &[u8]) -> Result<()> {
        let Revoke { peer, service } = serde_json::from_slice(body)?;
        ensure!(component(&service) && service != HANDSHAKE, "invalid scope");
        self.update(|state, _| {
            state.routes.retain(|r| r.peer != peer || r.service != service);
            for (hash, p) in &state.pending {
                if p.peer == peer && p.service == service {
                    state.spent.insert(hash.clone(), p.expires_ms);
                }
            }
            state.pending.retain(|_, p| p.peer != peer || p.service != service);
            Ok(())
        })
    }

    pub(crate) fn admits(&self, peer: EndpointId) -> bool {
        if self.check(peer).is_err() { return false; }
        let state = self.state.lock().unwrap();
        let Ok(now) = now_ms() else { return false };
        state.routes.iter().any(|r| r.peer == peer && r.direction == Direction::Inbound)
            || state.pending.iter().any(|(hash, p)| p.peer == peer && p.expires_ms > now && !state.spent.contains_key(hash))
    }

    pub(crate) fn route(&self, peer: EndpointId, service: &str, direction: Direction) -> Result<Route> {
        self.check(peer)?;
        self.state.lock().unwrap().routes.iter().find(|r| {
            r.peer == peer && r.service == service && r.direction == direction
        }).cloned().context("no paired route")
    }

    pub(crate) fn claim(&self, peer: EndpointId, body: &Value, direction: Direction) -> Result<Match> {
        self.check(peer)?;
        let ticket = body.as_str().filter(|s| s.len() <= 2048).context("invalid ticket")?;
        let digest = HEXLOWER.encode(&Sha256::digest(ticket.as_bytes()));
        self.update(|state, now| {
            let p = state.pending.get(&digest).context("unprepared ticket")?;
            ensure!(peer == p.peer && !state.spent.contains_key(&digest), "invalid ticket");
            validate(ticket, p, self.local, direction, now)?;
            // Reserve durably before contacting the listener. Cancellation and
            // restart cannot make a partially delivered ticket reusable.
            state.spent.insert(digest.clone(), p.expires_ms);
            let route = Route { peer, service: p.service.clone(), direction,
                addrs_hint: if direction == Direction::Outbound { p.addrs_hint.clone() } else { vec![] } };
            Ok(Match { route, digest, words: words(ticket) })
        })
    }

    pub(crate) fn active(&self, matched: &Match) -> Result<()> {
        self.check(matched.route.peer)?;
        let state = self.state.lock().unwrap();
        let p = state.pending.get(&matched.digest).context("revoked invitation")?;
        ensure!(p.expires_ms > now_ms()?, "expired invitation");
        Ok(())
    }

    pub(crate) fn finish(&self, matched: Match, reply: &Value) -> Result<()> {
        ensure!(reply == &serde_json::to_value(matched.words)?, "pairing rejected");
        self.update(|state, _| {
            let route = matched.route;
            self.check(route.peer)?;
            state.pending.remove(&matched.digest).context("expired or revoked pairing")?;
            state.routes.retain(|r| r.peer != route.peer || r.service != route.service || r.direction != route.direction);
            state.routes.push(route);
            Ok(())
        })
    }
}
