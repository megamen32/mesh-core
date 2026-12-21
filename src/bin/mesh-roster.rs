use anyhow::{bail, ensure, Context, Result};
use ed25519_dalek::Signer;
use mesh_core::roster::{public_key, read_signing_key, unix_seconds, Revision, SignedRoster, FORMAT};
use std::{
    fs,
    io::{ErrorKind, Write},
    path::Path,
};
use tempfile::NamedTempFile;

fn write_once(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut tmp = NamedTempFile::new_in(parent)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    match tmp.persist_noclobber(path) {
        Ok(_) => (),
        Err(e) if e.error.kind() == ErrorKind::AlreadyExists => (),
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

fn ensure_key(path: &Path) -> Result<String> {
    if !path.try_exists()? {
        let mut seed = [0u8; 32];
        getrandom::fill(&mut seed).map_err(|e| anyhow::anyhow!("OS randomness: {e}"))?;
        write_once(path, &seed)?;
    }
    let pubhex = data_encoding::HEXLOWER.encode(read_signing_key(path)?.verifying_key().as_bytes());
    let mut name = path.as_os_str().to_owned();
    name.push(".pub");
    let public = Path::new(&name);
    write_once(public, format!("{pubhex}\n").as_bytes())?;
    ensure!(
        fs::read_to_string(public)?.trim() == pubhex,
        "existing .pub file differs"
    );
    Ok(pubhex)
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Invitation {
    domain_pubkey: String,
    envelope: SignedRoster,
}

fn publish(dir: &Path, domain: &str, members: &Path, mut options: &[&str]) -> Result<()> {
    let (mut ttl, mut stale, mut rotate) = (None, None, false);
    let mut revoked = std::collections::BTreeSet::new();
    while !options.is_empty() {
        options = match options {
            ["--ttl", n, tail @ ..] => { ttl = Some(n.parse::<u64>()?); tail }
            ["--max-staleness", n, tail @ ..] => { stale = Some(n.parse::<u64>()?); tail }
            ["--rotate", tail @ ..] => { rotate = true; tail }
            ["--revoke", id, tail @ ..] => { revoked.insert((*id).to_owned()); tail }
            _ => bail!("expected --ttl SECONDS, --max-staleness SECONDS, --revoke NODE_HEX or --rotate"),
        };
    }
    fs::create_dir_all(dir)?;
    let key = dir.join("domain.key");
    let path = dir.join("roster.json");
    // Once rotated, publication only needs the original pin and successor seed.
    let pin = if path.try_exists()? {
        fs::read_to_string(dir.join("domain.key.pub"))?.trim().to_owned()
    } else { ensure_key(&key)? };
    let cache = mesh_core::roster::Cache {
        path: path.clone(),
        key: public_key(&pin)?,
    };
    let mut nodes: Vec<serde_json::Value> = serde_json::from_reader(fs::File::open(members)?)?;
    let previous = path.try_exists()?.then(|| cache.load()).transpose()?;
    let last = previous.as_ref().and_then(|old| old.revision.as_ref());
    if let Some(old) = &previous {
        ensure!(old.domain_id == domain, "different domain");
    }
    if let Some(v) = last {
        revoked.extend(v.revoked_nodes.iter().cloned());
    }
    nodes.retain(|node| !node["node_id"].as_str().is_some_and(|id| revoked.contains(id)));
    ensure!(!nodes.is_empty() || !revoked.is_empty(), "ordered node list is empty");
    for (priority, node) in nodes.iter_mut().enumerate() {
        let row = node
            .as_object_mut()
            .ok_or_else(|| anyhow::anyhow!("expected node object"))?;
        row.insert("priority".into(), priority.into());
        row.insert("roles".into(), serde_json::json!(["candidate"]));
    }
    let serial = previous.as_ref().map_or(0, |r| r.version).checked_add(1).context("serial exhausted")?;
    let issued_at = unix_seconds();
    let ttl = ttl.or_else(|| last.map(|v| v.expires_at - v.issued_at)).unwrap_or(86400);
    let mut revision = Revision {
        format: FORMAT.into(), serial, issued_at,
        expires_at: issued_at.checked_add(ttl).context("expiry overflow")?,
        max_staleness: stale.or_else(|| last.map(|v| v.max_staleness)).unwrap_or(ttl),
        revoked_nodes: revoked.into_iter().collect(),
        successor_root_pk: last.and_then(|v| v.successor_root_pk.clone()),
        successor_sig: last.and_then(|v| v.successor_sig.clone()),
    };
    let successor = dir.join("successor.key");
    if rotate {
        ensure!(revision.successor_root_pk.is_none(), "root already rotated");
        let pk = ensure_key(&successor)?;
        ensure!(pk != pin, "successor equals current key");
        let sig = read_signing_key(&key)?.sign(public_key(&pk)?.as_bytes());
        revision.successor_root_pk = Some(pk);
        revision.successor_sig = Some(data_encoding::HEXLOWER.encode(&sig.to_bytes()));
    }
    let signing = if revision.successor_root_pk.is_some() { &successor } else { &key };
    let mut payload = serde_json::to_value(&revision)?;
    payload["domain_id"] = domain.into();
    payload["nodes"] = nodes.into();
    let envelope = SignedRoster::sign(payload, &read_signing_key(signing)?)?;
    ensure!(
        cache.accept(&envelope)?.1,
        "concurrent roster update; retry"
    );
    let invite = Invitation {
        domain_pubkey: pin,
        envelope,
    };
    serde_json::to_writer(std::io::stdout().lock(), &invite)?;
    Ok(())
}

fn join(dir: &Path) -> Result<()> {
    let invite: Invitation = serde_json::from_reader(std::io::stdin().lock())?;
    let key = public_key(&invite.domain_pubkey)?;
    invite.envelope.verify(&key)?;
    fs::create_dir_all(dir)?;
    let pin = dir.join("domain.key.pub");
    write_once(&pin, format!("{}\n", invite.domain_pubkey).as_bytes())?;
    let key = public_key(&fs::read_to_string(pin)?)?;
    mesh_core::roster::Cache {
        path: dir.join("roster.json"),
        key,
    }
    .accept(&invite.envelope)?;
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["publish", dir, domain, nodes, options @ ..] => publish(Path::new(dir), domain, Path::new(nodes), options)?,
        ["join", dir] => join(Path::new(dir))?,
        ["template", mode] => {
            let draft = match *mode {
                "peer" => include_str!("../../examples/rosters/peer.json"),
                "central" => include_str!("../../examples/rosters/central.json"),
                "nested" => include_str!("../../examples/rosters/nested.json"),
                _ => bail!("expected peer, central or nested"),
            };
            print!("{draft}");
        }
        ["keygen", "--key", path] => {
            let pubhex = ensure_key(Path::new(path))?;
            println!("{pubhex}");
        }
        ["sign", path, "--key", key] => {
            let payload = serde_json::from_reader(fs::File::open(path)?)?;
            let key = read_signing_key(Path::new(key))?;
            println!("{}", serde_json::to_string(&SignedRoster::sign(payload, &key)?)?);
        }
        ["verify", path, "--pubkey", key] => {
            let envelope = SignedRoster::read(Path::new(path))?;
            envelope.verify(&public_key(key)?)?;
            println!("{}", envelope.roster);
        }
        _ => bail!("usage: mesh-roster publish DIR DOMAIN NODES [--ttl SECONDS] [--max-staleness SECONDS] [--revoke NODE_HEX]... [--rotate] | join DIR | template peer|central|nested | keygen --key FILE | sign ROSTER --key FILE | verify SIGNED --pubkey HEX"),
    }
    Ok(())
}
