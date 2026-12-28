//! Owner-signed domain roster and monotonic, crash-safe local cache.
use anyhow::{anyhow, ensure, Context, Result};
use data_encoding::HEXLOWER_PERMISSIVE;
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs::{self, File},
    io::{ErrorKind, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

pub const FORMAT: &str = "mesh-roster/2";

pub fn unix_seconds() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default().as_secs()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Revision {
    pub format: String,
    pub serial: u64,
    pub issued_at: u64,
    pub expires_at: u64,
    pub max_staleness: u64,
    pub revoked_nodes: Vec<String>,
    pub successor_root_pk: Option<String>,
    pub successor_sig: Option<String>,
}

impl Revision {
    pub fn limited(&self, now: u64) -> bool {
        now < self.issued_at || now >= self.expires_at
            || now.saturating_sub(self.issued_at) >= self.max_staleness
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Hlc {
    pub physical_ms: u64,
    pub logical: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Candidate,
    Standby,
    Relay,
    Leaf,
    #[serde(other)]
    Unknown,
}

impl Node {
    pub fn candidate(&self) -> bool {
        self.roles.iter().any(|r| matches!(r, Role::Candidate)) &&
            !self.roles.iter().any(|r| matches!(r, Role::Standby | Role::Unknown))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Node {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub child_domain_id: Option<String>,
    pub node_id: String,
    pub name: String,
    pub priority: u32,
    pub roles: Vec<Role>,
    pub relay_url: Option<String>,
    #[serde(default)]
    pub addrs_hint: Vec<SocketAddr>,
    pub limits: Option<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RelayClass {
    Own,
    Volunteer,
    Public,
}

impl Default for RelayClass {
    fn default() -> Self {
        Self::Own
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RelayLimits {
    pub max_connections: Option<u64>,
    pub max_bytes_per_day: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Relay {
    pub url: String,
    pub node_id: Option<String>,
    #[serde(default)]
    pub class: RelayClass,
    pub weight: Option<u32>,
    pub limits: Option<RelayLimits>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Parent {
    pub domain_id: String,
    pub signature: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Roster {
    // Local cache evidence, never read from a signed payload.
    #[serde(skip)]
    pub(crate) grants: Vec<String>,
    #[serde(flatten)]
    pub revision: Option<Revision>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ordered_roles: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_policy: Option<crate::quality::Policy>,
    pub domain_id: String,
    pub version: u64,
    pub issued_at_hlc: Hlc,
    pub nodes: Vec<Node>,
    #[serde(default)]
    pub relays: Vec<Relay>,
    pub parent: Option<Parent>,
}

impl Roster {
    pub fn limited(&self, now: u64) -> bool {
        self.revision.as_ref().is_some_and(|v| v.limited(now))
    }

    fn bridge(&self) -> Result<Option<(VerifyingKey, Signature)>> {
        let Some(v) = &self.revision else { return Ok(None) };
        match (&v.successor_root_pk, &v.successor_sig) {
            (None, None) => Ok(None),
            (Some(pk), Some(sig)) => Ok(Some((public_key(pk)?, signature(sig)?))),
            _ => anyhow::bail!("incomplete root bridge"),
        }
    }

    pub fn advances(&self, old: &Self) -> Result<bool> {
        ensure!(self.domain_id == old.domain_id, "different roster domain");
        match (&self.revision, &old.revision) {
            (None, None) => Ok((self.version, self.issued_at_hlc) > (old.version, old.issued_at_hlc)),
            (None, Some(_)) => Ok(false),
            (Some(v), None) => Ok(v.serial > old.version),
            (Some(v), Some(prev)) => {
                if v.serial <= prev.serial { return Ok(false); }
                ensure!(v.issued_at >= prev.issued_at, "roster time rollback");
                ensure!(prev.revoked_nodes.iter().all(|id| v.revoked_nodes.contains(id)),
                    "roster drops a revocation");
                ensure!(prev.successor_root_pk.is_none() ||
                    (prev.successor_root_pk == v.successor_root_pk && prev.successor_sig == v.successor_sig),
                    "missing or changed root bridge");
                Ok(true)
            }
        }
    }
}

fn supported(payload: &Value) -> Result<()> {
    if let Some(format) = payload.get("format") {
        ensure!(format == FORMAT || format == "mesh-roster/1",
            "unsupported roster format {format}; upgrade mesh-core");
    }
    Ok(())
}

fn decode_roster(payload: &Value) -> Result<Roster> {
    supported(payload)?;
    let mut value = payload.clone();
    if payload["format"] == FORMAT {
        let v: Revision = serde_json::from_value(payload.clone()).context("invalid mesh-roster/2")?;
        ensure!(v.serial > 0 && v.expires_at > v.issued_at && v.max_staleness > 0,
            "invalid roster serial, validity or max_staleness");
        // Do not emit the v1 version on the wire: old readers must fail closed.
        ensure!(payload.get("version").is_none() && payload.get("issued_at_hlc").is_none(),
            "mesh-roster/2 uses serial and issued_at instead of version and issued_at_hlc");
        value["version"] = v.serial.into();
        let ms = v.issued_at.checked_mul(1000).context("issued_at overflow")?;
        value["issued_at_hlc"] = serde_json::json!({"physical_ms":ms,"logical":0});
    } else {
        for field in ["serial", "issued_at", "expires_at", "max_staleness", "revoked_nodes", "successor_root_pk", "successor_sig"] {
            ensure!(payload.get(field).is_none(), "upgrade to mesh-roster/2 for {field}");
        }
    }
    let roster: Roster = serde_json::from_value(value).context("invalid roster")?;
    if payload["format"] == FORMAT {
        let v = roster.revision.as_ref().context("missing mesh-roster/2 revision")?;
        let mut seen = std::collections::BTreeSet::new();
        for id in v.revoked_nodes.iter().chain(roster.nodes.iter().map(|n| &n.node_id)) {
            ensure!(data_encoding::HEXLOWER.encode(public_key(id)?.as_bytes()) == *id,
                "expected canonical lowercase node key");
            ensure!(seen.insert(id), "duplicate or revoked node: {id}");
        }
        for relay in &roster.relays {
            if let Some(id) = &relay.node_id {
                ensure!(!v.revoked_nodes.iter().any(|r| r.eq_ignore_ascii_case(id.trim())), "revoked relay");
            }
        }
    }
    Ok(roster)
}

fn signature(hex: &str) -> Result<Signature> {
    let bytes = HEXLOWER_PERMISSIVE.decode(hex.as_bytes()).context("invalid signature hex")?;
    Signature::from_slice(&bytes).map_err(|_| anyhow!("expected 64-byte signature"))
}

/// Keep the original JSON value: absent optional fields and extensions are signed too.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SignedRoster {
    pub roster: Value,
    pub signature: String,
}

pub fn canonical_bytes(value: &Value) -> Result<Vec<u8>> {
    let mut sorted = value.clone();
    sorted.sort_all_objects();
    Ok(serde_json::to_vec(&sorted)?)
}

pub fn public_key(hex: &str) -> Result<VerifyingKey> {
    let bytes = HEXLOWER_PERMISSIVE
        .decode(hex.trim().as_bytes())
        .context("invalid public key hex")?;
    VerifyingKey::from_bytes(
        bytes
            .as_slice()
            .try_into()
            .context("expected 32-byte public key")?,
    )
    .map_err(|e| anyhow!("invalid Ed25519 public key: {e}"))
}

impl SignedRoster {
    pub fn sign(roster: Value, key: &SigningKey) -> Result<Self> {
        let parsed = decode_roster(&roster)?;
        if let Some((successor, _)) = parsed.bridge()? {
            ensure!(successor == key.verifying_key(), "sign with successor key");
        }
        let signature = key.sign(&canonical_bytes(&roster)?);
        Ok(Self {
            roster,
            signature: data_encoding::HEXLOWER.encode(&signature.to_bytes()),
        })
    }

    pub fn verify(&self, key: &VerifyingKey) -> Result<Roster> {
        let roster = decode_roster(&self.roster)?;
        let signer = if let Some((next, bridge)) = roster.bridge()? {
            if &next != key {
                key.verify_strict(next.as_bytes(), &bridge).map_err(|_| anyhow!("invalid root bridge"))?;
            }
            next
        } else { *key };
        signer.verify_strict(&canonical_bytes(&self.roster)?, &signature(&self.signature)?)
            .map_err(|_| anyhow!("roster signature verification failed"))?;
        Ok(roster)
    }

    pub fn read(path: &Path) -> Result<Self> {
        Ok(serde_json::from_reader(
            File::open(path).with_context(|| format!("read {}", path.display()))?,
        )?)
    }
}

#[derive(Clone)]
pub struct Cache {
    pub path: PathBuf,
    pub key: VerifyingKey,
}

// A stale update can remove grants but cannot create them. Keep the evidence
// beside the signed payload in the same atomic rename, never in the invitation.
#[derive(Deserialize, Serialize)]
struct Cached {
    #[serde(flatten)]
    envelope: SignedRoster,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    granted_nodes: Option<Vec<String>>,
}

impl Cached {
    fn read(file: File, key: &VerifyingKey, now: u64) -> Result<Roster> {
        let record: Self = serde_json::from_reader(file)?;
        let mut roster = record.envelope.verify(key)?;
        roster.grants = grants(&roster, now, record.granted_nodes.as_deref().unwrap_or_default());
        Ok(roster)
    }
}

fn grants(roster: &Roster, now: u64, previous: &[String]) -> Vec<String> {
    let limited = roster.limited(now);
    roster.nodes.iter().filter(|n| !limited || previous.contains(&n.node_id))
        .map(|n| n.node_id.clone()).collect()
}

impl Cache {
    pub fn load(&self) -> Result<Roster> {
        Cached::read(File::open(&self.path)?, &self.key, unix_seconds())
    }

    /// Returns the effective roster and whether this candidate replaced the cache.
    pub fn accept(&self, candidate: &SignedRoster) -> Result<(Roster, bool)> {
        let mut next = candidate.verify(&self.key)?;
        let dir = self
            .path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(dir)?;
        // The lock inode must survive cache renames. All writers re-read under this lock.
        let mut lockname = self.path.as_os_str().to_owned();
        lockname.push(".lock");
        let lock = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lockname)?;
        lock.lock()?;
        let now = unix_seconds();
        let previous = match File::open(&self.path) {
            Ok(file) => {
                let old = Cached::read(file, &self.key, now).context("cannot verify cached revocations")?;
                if !next.advances(&old)? { return Ok((old, false)); }
                old.grants
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e.into()),
        };
        next.grants = grants(&next, now, &previous);
        let mut tmp = NamedTempFile::new_in(dir)?;
        serde_json::to_writer(&mut tmp, &Cached {
            envelope: candidate.clone(),
            granted_nodes: next.revision.as_ref().map(|_| next.grants.clone()),
        })?;
        tmp.write_all(b"\n")?;
        tmp.as_file().sync_all()?;
        tmp.persist(&self.path)?;
        #[cfg(unix)]
        File::open(dir)?.sync_all()?;
        Ok((next, true))
    }

    pub fn startup(&self, source: Option<&Path>) -> Result<Roster> {
        let Some(path) = source else {
            return self.load();
        };
        let incoming = SignedRoster::read(path);
        if let Ok(signed) = &incoming { supported(&signed.roster)?; }
        match incoming.and_then(|s| self.accept(&s)) {
            Ok((roster, _)) => Ok(roster),
            Err(e) => {
                let cached = self
                    .load()
                    .with_context(|| format!("incoming roster: {e:#}; no verified cache"))?;
                eprintln!("Using cached roster v{}: {e:#}", cached.version);
                Ok(cached)
            }
        }
    }
}

pub fn read_signing_key(path: &Path) -> Result<SigningKey> {
    let bytes = fs::read(path).context("read private signing key")?;
    ensure!(
        bytes.len() == 32,
        "expected raw 32-byte Ed25519 signing key"
    );
    Ok(SigningKey::from_bytes(bytes.as_slice().try_into()?))
}
