//! Operator-owned persistent result cache; container lifetime is unrelated.
use crate::workload::{cache_key, CacheAccess, Manifest};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{fs::{self, DirBuilder, OpenOptions}, io::Write, os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt}, path::{Path, PathBuf}};

const MAX_RESULT: usize = 4 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry { expires_ms: u64, digest: String, data: String }

pub struct Cache { root: PathBuf }
impl Cache {
    /// The operator supplies a private root, not a path from a request or manifest.
    pub fn open(root: &Path) -> Result<Self> {
        let parent = fs::symlink_metadata(root)?;
        ensure!(parent.is_dir() && parent.mode() & 0o077 == 0, "cache root must be private");
        let root = root.join("mesh-result-v1");
        match DirBuilder::new().mode(0o700).create(&root) { Ok(()) => (), Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (), Err(e) => return Err(e.into()) }
        let meta = fs::symlink_metadata(&root)?;
        ensure!(meta.is_dir() && meta.mode() & 0o077 == 0, "cache directory must be private");
        Ok(Self { root })
    }

    pub fn get(&self, manifest: &Manifest, access: &CacheAccess, tenant: &str, input: &serde_json::Value, options: &serde_json::Value, now: u64) -> Result<Option<Vec<u8>>> {
        let Some(key) = cache_key(manifest, access, tenant, input, options)? else { return Ok(None); };
        let path = self.root.join(format!("{key}.json"));
        let meta = match fs::symlink_metadata(&path) { Ok(m) => m, Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None), Err(e) => return Err(e.into()) };
        ensure!(meta.is_file() && meta.len() <= (MAX_RESULT * 2) as u64, "invalid cache entry");
        let entry: Entry = serde_json::from_slice(&fs::read(path)?)?;
        if now >= entry.expires_ms { return Ok(None); }
        let value = data_encoding::BASE64.decode(entry.data.as_bytes())?;
        ensure!(value.len() <= MAX_RESULT && entry.digest == data_encoding::HEXLOWER.encode(&Sha256::digest(&value)), "corrupt cache entry");
        Ok(Some(value))
    }

    pub fn put(&self, manifest: &Manifest, access: &CacheAccess, tenant: &str, input: &serde_json::Value, options: &serde_json::Value, value: &[u8], now: u64) -> Result<()> {
        let Some(key) = cache_key(manifest, access, tenant, input, options)? else { return Ok(()); };
        ensure!(value.len() <= MAX_RESULT, "cache result too large");
        let entry = Entry { expires_ms:now.saturating_add(manifest.lifecycle.cache_ttl_ms), digest:data_encoding::HEXLOWER.encode(&Sha256::digest(value)), data:data_encoding::BASE64.encode(value) };
        let mut random = [0;16]; getrandom::fill(&mut random)?;
        let temporary = self.root.join(format!(".{}.tmp", data_encoding::HEXLOWER.encode(&random)));
        let result = (|| -> Result<()> {
            let mut file = OpenOptions::new().write(true).create_new(true).mode(0o600).open(&temporary)?;
            file.write_all(&serde_json::to_vec(&entry)?)?;
            file.sync_all()?;
            fs::rename(&temporary, self.root.join(format!("{key}.json")))?;
            fs::File::open(&self.root)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() { let _ = fs::remove_file(temporary); }
        result
    }
}
