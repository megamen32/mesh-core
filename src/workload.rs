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
pub struct Binding { pub method: String, pub path: String }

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
    ensure!(m.lifecycle.idle_ttl_ms > 0 && m.lifecycle.cache_ttl_ms > 0, "invalid lifecycle");
    if let Some(state) = &m.state {
        ensure!(state.durable.is_some() || state.cache.is_some(), "empty state declaration");
        if let Some(d) = &state.durable { ensure!(valid_name(&d.format) && d.version > 0, "invalid durable state format"); }
        if let Some(c) = &state.cache { ensure!(c.deterministic, "cache requires deterministic opt-in"); }
    }
    Ok(m)
}

/// Deterministic cache identities never cross tenant, revision, input or options.
pub fn cache_key(manifest: &Manifest, tenant: &str, input: &serde_json::Value, options: &serde_json::Value) -> Result<String> {
    use sha2::{Digest, Sha256};
    ensure!(valid_name(tenant), "invalid tenant");
    ensure!(manifest.state.as_ref().and_then(|s| s.cache.as_ref()).is_some_and(|c| c.deterministic), "cache is not enabled");
    let input = serde_json::to_vec(input)?;
    let options = serde_json::to_vec(options)?;
    let mut hash = Sha256::new();
    for part in [tenant.as_bytes(), manifest.class.as_bytes(), manifest.revision.as_bytes(), input.as_slice(), options.as_slice()] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    Ok(data_encoding::HEXLOWER.encode(&hash.finalize()))
}
