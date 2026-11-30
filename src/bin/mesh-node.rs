use anyhow::{bail, Result};
use mesh_core::leader::Snapshot;
use mesh_core::{
    iroh_transport::{Config, MeshTransport},
    leader::Liveness,
};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

fn write_status(path: &Path, view: &Snapshot) -> Result<()> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(dir)?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    serde_json::to_writer(file.as_file_mut(), view)?;
    file.persist(path)?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let config = match args.as_slice() {
        [] => Config::load()?,
        [flag, path] if flag == "--config" => Config::from_file(Path::new(path))?,
        _ => bail!("usage: mesh-node [--config FILE]"),
    };
    let status_file = config
        .status_file
        .clone()
        .or_else(|| {
            config
                .key_path
                .as_ref()
                .map(|p| p.with_file_name("owner-status.json"))
        })
        .or_else(|| {
            std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".mesh/owner-status.json"))
        });
    let transport = MeshTransport::start(config).await?;
    let mut last = None;
    let driver = transport.run_leader(|s| {
        if let Some(path) = &status_file {
            if let Err(e) = write_status(path, s) {
                eprintln!("write owner status: {e:#}");
            }
        }
        let epochs: Vec<_> = s.roles.values().map(|r| r.epoch).collect();
        if last.as_ref() == Some(&epochs) {
            return;
        }
        last = Some(epochs);
        let owner = s.owner_node_id.as_deref().unwrap_or("none");
        let alive: Vec<_> = s
            .alive_table
            .iter()
            .filter(|(_, p)| p.status != Liveness::Dead)
            .map(|(id, _)| id.as_str())
            .collect();
        let recovered = s.alive_table.get(owner).and_then(|p| p.recovered_at_ms);
        let scores: BTreeMap<_, _> = s.alive_table.iter().map(|(id, c)| (id, c.score)).collect();
        println!(
            "owner={owner} epoch={} alive=[{}] since_ms={} recovered_at_ms={} scores={} roles={}",
            s.epoch,
            alive.join(","),
            s.since_ms,
            recovered.map_or_else(|| "-".into(), |ms| ms.to_string()),
            serde_json::json!(scores),
            serde_json::json!(s.roles)
        );
    });
    let result = tokio::select! {
        result = driver => result,
        result = tokio::signal::ctrl_c() => result.map_err(Into::into),
    };
    transport.close().await;
    result
}
