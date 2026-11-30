use anyhow::{bail, Result};
use mesh_core::{
    iroh_transport::{Config, MeshTransport},
    leader::Liveness,
};
use std::path::Path;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let config = match args.as_slice() {
        [] => Config::load()?,
        [flag, path] if flag == "--config" => Config::from_file(Path::new(path))?,
        _ => bail!("usage: mesh-node [--config FILE]"),
    };
    let transport = MeshTransport::start(config).await?;
    let mut last = None;
    let driver = transport.run_leader(|s| {
        if last == Some(s.epoch) {
            return;
        }
        last = Some(s.epoch);
        let owner = s.owner_node_id.as_deref().unwrap_or("none");
        let alive: Vec<_> = s
            .alive_table
            .iter()
            .filter(|(_, p)| p.status != Liveness::Dead)
            .map(|(id, _)| id.as_str())
            .collect();
        let recovered = s.alive_table.get(owner).and_then(|p| p.recovered_at_ms);
        println!(
            "owner={owner} epoch={} alive=[{}] since_ms={} recovered_at_ms={}",
            s.epoch,
            alive.join(","),
            s.since_ms,
            recovered.map_or_else(|| "-".into(), |ms| ms.to_string())
        );
    });
    let result = tokio::select! {
        result = driver => result,
        result = tokio::signal::ctrl_c() => result.map_err(Into::into),
    };
    transport.close().await;
    result
}
