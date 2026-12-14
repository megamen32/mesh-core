//! Portable snapshot envelope. Quiescence and writer fencing are caller-owned.
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity { pub tenant: String, pub class: String, pub revision: String, pub format: String, pub version: u32 }

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope { envelope_version: u32, identity: Identity, digest: String, data: String }

fn validate(id: &Identity) -> Result<()> {
    ensure!(id.version > 0 && [&id.tenant, &id.class, &id.revision, &id.format].iter().all(|s| !s.is_empty() && s.len() <= 256 && !s.bytes().any(|b| b.is_ascii_control())), "invalid snapshot identity");
    Ok(())
}

fn checksum(id: &Identity, bytes: &[u8]) -> Result<String> {
    let identity = serde_json::to_vec(id)?;
    let mut hash = Sha256::new();
    hash.update((identity.len() as u64).to_be_bytes());
    hash.update(identity);
    hash.update(bytes);
    Ok(data_encoding::HEXLOWER.encode(&hash.finalize()))
}

/// Deterministic identity for an operator-managed Docker volume, never a host path.
pub fn managed_volume_name(id: &Identity, instance: &str) -> Result<String> {
    validate(id)?;
    ensure!(!instance.is_empty() && instance.len() <= 256 && !instance.bytes().any(|b| b.is_ascii_control()), "invalid instance");
    let hash = checksum(id, instance.as_bytes())?;
    Ok(format!("mesh-state-{}", &hash[..32]))
}

/// Seal bytes already captured consistently while an external writer fence is held.
pub fn seal(id: &Identity, bytes: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    validate(id)?;
    ensure!(!bytes.is_empty() && bytes.len() <= max_bytes, "invalid snapshot size");
    Ok(serde_json::to_vec(&Envelope { envelope_version:1, identity:id.clone(), digest:checksum(id, bytes)?, data:data_encoding::BASE64.encode(bytes) })?)
}

/// Validation never creates an empty replacement on missing or corrupt input.
pub fn verify(id: &Identity, encoded: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    validate(id)?;
    ensure!(!encoded.is_empty() && encoded.len() <= max_bytes.saturating_mul(2).saturating_add(8192), "invalid snapshot envelope size");
    let envelope: Envelope = serde_json::from_slice(encoded)?;
    ensure!(envelope.envelope_version == 1 && envelope.identity == *id, "snapshot identity mismatch");
    let bytes = data_encoding::BASE64.decode(envelope.data.as_bytes())?;
    ensure!(!bytes.is_empty() && bytes.len() <= max_bytes && checksum(id, &bytes)? == envelope.digest, "snapshot corrupt or oversized");
    Ok(bytes)
}
