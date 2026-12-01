// Both executables use the same listener, access check and legacy dispatch.
#[allow(dead_code)]
#[path = "service.rs"]
mod service;

use anyhow::{bail, Context, Result};
use mesh_core::roster::{public_key, SignedRoster};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Serialize, Deserialize)]
#[serde(default)]
struct Limits {
    cpu_percent: u32,
    memory_high_mib: u32,
    memory_max_mib: u32,
    tasks_max: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            cpu_percent: 25,
            memory_high_mib: 32,
            memory_max_mib: 64,
            tasks_max: 16,
        }
    }
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["--config", _] => service::meshd(),
        ["unit-limits", path] => {
            #[derive(Deserialize)]
            struct Config { #[serde(default)] limits: Limits }
            let l = toml::from_str::<Config>(&std::fs::read_to_string(path)?)?.limits;
            println!("[Service]\nCPUQuota={}%\nMemoryHigh={}M\nMemoryMax={}M\nTasksMax={}", l.cpu_percent,l.memory_high_mib,l.memory_max_mib,l.tasks_max);
            Ok(())
        }
        ["init-config", roster, pubkey, socket, state] => {
            // Verify before generating a configuration pinned to this domain.
            let roster_path = Path::new(roster).canonicalize()?;
            SignedRoster::read(&roster_path)?.verify(&public_key(pubkey)?)?;
            let state = Path::new(state);
            let string = |p:&Path| -> Result<String> {
                Ok(toml::Value::String(p.to_str().context("expected UTF-8 path")?.into()).to_string())
            };
            println!("socket_path = {}\nroster_file = {}\ndomain_pubkey = {:?}\nroster_cache = {}\nkey_path = {}\nuse_n0_public_relays = true\n# relay_policy defaults to the signed roster relay list.\n\n[limits]\n{}",string(Path::new(socket))?,string(&roster_path)?,pubkey,string(&state.join("roster.json"))?,string(&state.join("node.key"))?,toml::to_string(&Limits::default())?);
            Ok(())
        }
        _ => bail!("usage: meshd --config FILE | init-config SIGNED_ROSTER PUBLIC_HEX SOCKET STATE_DIR | unit-limits FILE"),
    }
}
