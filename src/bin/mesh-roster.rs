use anyhow::{bail, ensure, Result};
use mesh_core::roster::{public_key, read_signing_key, SignedRoster};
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

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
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
            let path = Path::new(path);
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
            ensure!(fs::read_to_string(public)?.trim() == pubhex, "existing .pub file differs");
            println!("{pubhex}");
        }
        ["sign", path, "--key", key] => {
            let payload = serde_json::from_reader(fs::File::open(path)?)?;
            let key = read_signing_key(Path::new(key))?;
            println!("{}", serde_json::to_string(&SignedRoster::sign(payload, &key)?)?);
        }
        ["verify", path, "--pubkey", key] => {
            let roster = SignedRoster::read(Path::new(path))?.verify(&public_key(key)?)?;
            println!("verified domain={} version={}", roster.domain_id, roster.version);
        }
        _ => bail!("usage: mesh-roster template peer|central|nested | keygen --key FILE | sign ROSTER --key FILE | verify SIGNED --pubkey HEX"),
    }
    Ok(())
}
