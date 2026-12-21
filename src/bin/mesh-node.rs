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

fn write_status(path: &Path, view: &Snapshot, transport: &MeshTransport) -> Result<()> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(dir)?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    let mut snapshot = serde_json::to_value(view)?;
    snapshot["limited"] = transport.limited().into();
    if let Some(v) = transport.roster().and_then(|r| r.revision) {
        snapshot["serial"] = v.serial.into();
        snapshot["last_confirmed_at"] = v.issued_at.into();
    }
    if let Some(preferred) = transport.preferred_relay() {
        snapshot["preferred_relay"] = serde_json::to_value(preferred)?;
    }
    snapshot["relay_usage"] = serde_json::to_value(transport.relay_usage.snapshot())?;
    serde_json::to_writer(file.as_file_mut(), &snapshot)?;
    file.persist(path)?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let mut config_path = None;
    let mut summary = false;
    let mut json_period = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" => {
                config_path = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("missing config path"))?,
                )
            }
            "--load-table" => summary = true,
            "--load-table-json" => {
                json_period = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("missing JSON interval in seconds"))?
                        .parse::<std::num::NonZeroU64>()?
                        .get(),
                )
            }
            _ => {
                bail!("usage: mesh-node [--config FILE] [--load-table] [--load-table-json SECONDS]")
            }
        }
    }
    let config = match config_path {
        Some(p) => Config::from_file(Path::new(&p))?,
        None => Config::load()?,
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
    let report_secs = json_period.unwrap_or(config.load_interval_secs.get());
    let transport = MeshTransport::start(config).await?;
    let report = async {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(report_secs)).await;
            let rows = transport.load_gossip.table.snapshot();
            if summary {
                let peers = rows
                    .iter()
                    .map(|(l, _, stale)| {
                        if *stale {
                            format!("{} stale", l.node_id)
                        } else {
                            format!(
                                "{} idle={} ram_mb={} queue={}",
                                l.node_id,
                                l.cpu_idle.map_or_else(|| "?".into(), |v| format!("{v:.2}")),
                                l.ram_free_mb.map_or_else(|| "?".into(), |v| v.to_string()),
                                l.queue_len
                            )
                        }
                    })
                    .collect::<Vec<_>>();
                println!("load_table [{}]", peers.join(", "));
            }
            if json_period.is_some() {
                let json:Vec<_>=rows.iter().map(|(load,age,stale)|serde_json::json!({"load":load,"age_ms":age.as_millis(),"stale":stale})).collect();
                println!("{}", serde_json::json!({"load_table":json}));
            }
        }
    };
    let mut last = None;
    let driver = transport.run_leader(|s| {
        if let Some(path) = &status_file {
            if let Err(e) = write_status(path, s, &transport) {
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
        result = transport.load_gossip.publish(&transport) => result,
        () = report, if summary || json_period.is_some() => Ok(()),
        result = tokio::signal::ctrl_c() => result.map_err(Into::into),
    };
    transport.close().await;
    result
}
