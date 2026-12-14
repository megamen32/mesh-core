//! Immutable workload definitions. Machine observations remain in `sticky`.
use anyhow::{ensure, Result};
use serde::Deserialize;
use std::collections::BTreeSet;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub version: u8,
    pub class: String,
    pub revision: String,
    pub image: String,
    pub api: Api,
    pub lifecycle: Lifecycle,
    #[serde(default)]
    pub state: Option<State>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct State { pub durable: Option<Durable>, pub cache: Option<Cache> }

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Durable { pub format: String, pub version: u32 }

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cache { pub deterministic: bool }

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Api {
    pub profile: String,
    pub port: u16,
    pub readiness_path: String,
    pub bindings: Vec<Binding>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub method: String,
    pub path: String,
    #[serde(default)]
    pub operation_id: Option<String>,
    #[serde(default)]
    pub deterministic_cache: bool,
    #[serde(default)]
    pub state_dependent: bool,
}

/// Authorization and response status are observations from the trusted edge.
#[derive(Clone, Debug)]
pub struct CacheAccess {
    pub method: String,
    pub path: String,
    pub operation_id: String,
    pub authorized: bool,
    pub streaming: bool,
    pub state_dependent: bool,
    pub complete: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lifecycle { pub idle_ttl_ms: u64, pub cache_ttl_ms: u64 }

#[derive(Default)]
pub struct Policy { pub trusted_images: BTreeSet<String> }

fn valid_name(s: &str) -> bool {
    !s.is_empty() && s.len() <= 256 && s.bytes().all(|c| c.is_ascii_alphanumeric() || b":._-/".contains(&c))
}
fn valid_path(s: &str) -> bool {
    s.starts_with('/') && !s.starts_with("//") && s.len() <= 1024 && !s.bytes().any(|c| c.is_ascii_control() || c == b' ' || c == b'\\')
}

pub fn parse_manifest(bytes: &[u8], policy: &Policy) -> Result<Manifest> {
    ensure!(bytes.len() <= 64 * 1024, "manifest too large");
    let m: Manifest = serde_json::from_slice(bytes)?;
    ensure!(m.version == 1 && valid_name(&m.class) && valid_name(&m.revision) && valid_name(&m.api.profile), "invalid workload identity");
    let digest = if let Some(digest) = m.image.strip_prefix("sha256:") { digest } else {
        let (image, digest) = m.image.rsplit_once("@sha256:").ok_or_else(|| anyhow::anyhow!("image must be digest pinned"))?;
        ensure!(!image.is_empty(), "invalid image");
        digest
    };
    ensure!(digest.len() == 64 && digest.bytes().all(|c| c.is_ascii_hexdigit()) && policy.trusted_images.contains(&m.image), "untrusted image");
    ensure!(m.api.port != 0 && valid_path(&m.api.readiness_path) && !m.api.bindings.is_empty() && m.api.bindings.len() <= 64, "invalid API contract");
    ensure!(m.api.bindings.iter().all(|b| matches!(b.method.as_str(), "GET" | "POST" | "PUT" | "DELETE" | "PATCH") && valid_path(&b.path)), "invalid binding");
    let mut routes = BTreeSet::new();
    let mut operations = BTreeSet::new();
    for binding in &m.api.bindings {
        ensure!(routes.insert((&binding.method, &binding.path)), "duplicate route");
        if let Some(id) = &binding.operation_id { ensure!(valid_name(id) && operations.insert(id), "invalid or duplicate operation id"); }
        ensure!(!binding.deterministic_cache || binding.operation_id.is_some(), "cacheable operation requires an id");
    }
    ensure!(m.lifecycle.idle_ttl_ms > 0 && m.lifecycle.cache_ttl_ms > 0, "invalid lifecycle");
    if let Some(state) = &m.state {
        ensure!(state.durable.is_some() || state.cache.is_some(), "empty state declaration");
        if let Some(d) = &state.durable { ensure!(valid_name(&d.format) && d.version > 0, "invalid durable state format"); }
        if let Some(c) = &state.cache { ensure!(c.deterministic, "cache requires deterministic opt-in"); }
    }
    Ok(m)
}

/// Deterministic cache identities never cross tenant, revision, input or options.
pub fn cache_key(manifest: &Manifest, access: &CacheAccess, tenant: &str, input: &serde_json::Value, options: &serde_json::Value) -> Result<Option<String>> {
    use sha2::{Digest, Sha256};
    ensure!(access.authorized, "workload access denied");
    ensure!(valid_name(tenant), "invalid tenant");
    let binding = manifest.api.bindings.iter().find(|b| b.method == access.method && b.path == access.path && b.operation_id.as_deref() == Some(&access.operation_id));
    if !binding.is_some_and(|b| b.deterministic_cache && !b.state_dependent)
        || !manifest.state.as_ref().and_then(|s| s.cache.as_ref()).is_some_and(|c| c.deterministic)
        || manifest.state.as_ref().and_then(|s| s.durable.as_ref()).is_some()
        || access.streaming || access.state_dependent || !access.complete { return Ok(None); }
    let input = serde_json::to_vec(input)?;
    let options = serde_json::to_vec(options)?;
    let mut hash = Sha256::new();
    for part in [tenant.as_bytes(), manifest.class.as_bytes(), manifest.revision.as_bytes(), manifest.image.as_bytes(), access.method.as_bytes(), access.path.as_bytes(), access.operation_id.as_bytes(), input.as_slice(), options.as_slice()] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    Ok(Some(data_encoding::HEXLOWER.encode(&hash.finalize())))
}
