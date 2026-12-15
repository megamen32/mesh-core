#![cfg(unix)]
use anyhow::{ensure, Result};
use ed25519_dalek::{SigningKey, VerifyingKey};
use mesh_core::{workload_handover::Store, workload_snapshot::Identity};
use std::{
    env, fs,
    io::Write,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::PathBuf,
    process::Command,
};

// Each invocation is a new process. Only public keys and signed packets travel.
#[test]
#[ignore = "operator-run two-host synthetic SQLite proof"]
fn host_step() -> Result<()> {
    let dir = PathBuf::from(env::var("MESH_QA_ROOT")?);
    ensure!(dir.is_absolute() && dir.metadata()?.mode() & 0o077 == 0);
    let step = env::var("MESH_QA_STEP")?;
    if step == "key" {
        let mut seed = [0; 32];
        getrandom::fill(&mut seed)?;
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(dir.join("key"))?;
        f.write_all(&seed)?;
        f.sync_all()?;
        fs::write(
            dir.join("node.pub"),
            SigningKey::from_bytes(&seed).verifying_key().as_bytes(),
        )?;
        return Ok(());
    }
    let key = SigningKey::from_bytes(fs::read(dir.join("key"))?.as_slice().try_into()?);
    let peer = VerifyingKey::from_bytes(fs::read(dir.join("peer.pub"))?.as_slice().try_into()?)?;
    let id = Identity {
        tenant: "qa".into(),
        class: "fixture:db".into(),
        revision: "v1".into(),
        format: "sqlite".into(),
        version: 1,
    };
    let mut store = Store::open(&dir, id, "physical-qa", key.verifying_key())?;
    match step.as_str() {
        "seed" => {
            let db = dir.join("seed.db");
            ensure!(!db.exists());
            let status = Command::new("sqlite3").args(["-init", "/dev/null"]).arg(&db)
                .arg("BEGIN; CREATE TABLE item(v TEXT); INSERT INTO item VALUES(hex(randomblob(16))); COMMIT;").status()?;
            ensure!(status.success());
            store.initialize(&fs::read(db)?)?;
        }
        "export" => fs::write(dir.join("out.packet"), store.export(&key, peer)?)?,
        "fenced" => {
            ensure!(store.read().is_err());
            ensure!(store.export(&key, peer)? == fs::read(dir.join("out.packet"))?);
        }
        "receive" | "return" | "duplicate" | "stale" => {
            let packet = fs::read(dir.join("in.packet"))?;
            let epoch = if step == "return" { 3 } else { 2 };
            let result = store.consume(&packet, peer, epoch);
            match step.as_str() {
                "stale" => ensure!(result.is_err() && store.read().is_err()),
                "duplicate" => ensure!(!result?),
                _ => ensure!(result?),
            }
        }
        "read" => {
            let mut db = tempfile::NamedTempFile::new_in(&dir)?;
            db.write_all(&store.read()?)?;
            let out = Command::new("sqlite3")
                .args(["-readonly", "-init", "/dev/null"])
                .arg(db.path())
                .arg("SELECT v FROM item;")
                .output()?;
            ensure!(out.status.success());
            let value = String::from_utf8(out.stdout)?;
            ensure!(
                value.trim().len() == 32 && value.trim().bytes().all(|b| b.is_ascii_hexdigit())
            );
            println!("consumer={}", value.trim());
        }
        _ => anyhow::bail!("unknown step"),
    }
    Ok(())
}
