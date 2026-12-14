//! Operator-configured container I/O. Scheduling remains in `sticky`.
use crate::workload::{parse_manifest, Policy as ManifestPolicy};
use anyhow::{bail, ensure, Context, Result};
use std::{collections::{BTreeMap, BTreeSet}, time::Duration};
use tokio::{process::Command, time::{sleep, timeout, Instant}};

pub struct Policy {
    pub trusted_images: BTreeSet<String>,
    pub environment: BTreeMap<String, String>,
    pub memory_mb: u32,
    pub cpus: u32,
    pub pids: u32,
    pub tmpfs_mb: u32,
}

pub(crate) fn validate_policy(policy:&Policy)->Result<()> {
    ensure!((128..=65536).contains(&policy.memory_mb) && (1..=64).contains(&policy.cpus) && (16..=4096).contains(&policy.pids) && (1..=4096).contains(&policy.tmpfs_mb), "invalid resource policy");
    for (name, value) in &policy.environment {
        ensure!(!name.is_empty() && name.len() <= 128 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') && value.len() <= 4096 && !value.contains('\0'), "invalid environment");
    }
    Ok(())
}
pub struct Container { id: String, endpoint: String, durable: bool }
impl Container {
    pub fn id(&self) -> &str { &self.id }
    pub fn endpoint(&self) -> &str { &self.endpoint }
    /// Only a stop effect produced for this instance authorizes removal.
    pub async fn stop(&self, effect: &crate::sticky::Action) -> Result<()> {
        ensure!(!self.durable,"durable writer must be stopped through its store");
        ensure!(matches!(effect, crate::sticky::Action::Stop { instance } if instance == &self.id), "scheduler stop effect required");
        let output = timeout(Duration::from_secs(30), Command::new("docker").args(["rm", "-f", &self.id]).kill_on_drop(true).output()).await??;
        ensure!(output.status.success(), "container stop failed; reconcile {}", self.id);
        Ok(())
    }
}

/// A timeout has an unknown outcome: reconcile the returned unique name before retrying.
pub async fn start(manifest_json: &[u8], policy: &Policy) -> Result<Container> {
    launch(manifest_json,policy,None).await
}

pub(crate) async fn launch(manifest_json:&[u8],policy:&Policy,writer:Option<(&str,&std::path::Path)>)->Result<Container>{
    let manifest = parse_manifest(manifest_json, &ManifestPolicy { trusted_images: policy.trusted_images.clone() })?;
    ensure!(manifest.state.as_ref().and_then(|s| s.durable.as_ref()).is_some()==writer.is_some(), "durable workloads require a fenced state runtime");
    validate_policy(policy)?;
    let mut random = [0; 16]; if writer.is_none() {getrandom::fill(&mut random)?;}
    let name = writer.map_or_else(||format!("mesh-workload-{}", data_encoding::HEXLOWER.encode(&random)),|(name,_)|name.to_owned());
    let mut command = Command::new("docker");
    command.args(["run", "--pull=never", "-d", "--name", &name, "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges"]);
    if let Some((_,dir))=writer {
        use std::os::unix::fs::MetadataExt;
        let owner=std::fs::metadata(dir)?;
        ensure!(owner.uid()!=0,"durable writer requires unprivileged storage owner");
        command.arg("--user").arg(format!("{}:{}",owner.uid(),owner.gid()));
        let path=dir.to_str().context("invalid writer path")?;
        ensure!(!path.contains([',','"']),"invalid writer mount");
        command.arg("--mount").arg(format!("type=bind,source={path},target=/data"));
    }
    command.arg(format!("--memory={}m", policy.memory_mb)).arg(format!("--memory-swap={}m", policy.memory_mb)).arg(format!("--cpus={}", policy.cpus)).arg(format!("--pids-limit={}", policy.pids)).arg("--tmpfs").arg(format!("/tmp:rw,size={}m", policy.tmpfs_mb));
    command.arg("-p").arg(format!("127.0.0.1::{}", manifest.api.port));
    for (key, value) in &policy.environment { command.arg("-e").arg(key).env(key, value); }
    command.arg(&manifest.image).kill_on_drop(true);
    let output = match timeout(Duration::from_secs(30), command.output()).await {
        Ok(result) => result?,
        Err(_) => bail!("container start outcome unknown; reconcile {name}"),
    };
    ensure!(output.status.success(), "container start failed; reconcile {name}");
    let id = String::from_utf8(output.stdout)?.trim().to_owned();
    ensure!(id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()), "invalid container identity; reconcile {name}");
    let setup = async {
        let output = timeout(Duration::from_secs(10), Command::new("docker").args(["port", &id, &format!("{}/tcp", manifest.api.port)]).kill_on_drop(true).output()).await??;
        ensure!(output.status.success(), "container port unavailable");
        let address = String::from_utf8(output.stdout)?.trim().to_owned();
        let port: u16 = address.strip_prefix("127.0.0.1:").context("non-loopback container port")?.parse()?;
        let endpoint = format!("http://127.0.0.1:{port}");
        let client = reqwest::Client::builder().timeout(Duration::from_secs(2)).build()?;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if client.get(format!("{endpoint}{}", manifest.api.readiness_path)).send().await.is_ok_and(|r| r.status().is_success()) { return Ok::<_, anyhow::Error>(endpoint); }
            ensure!(Instant::now() < deadline, "container readiness timeout");
            sleep(Duration::from_millis(100)).await;
        }
    }.await;
    match setup {
        // The scheduler must address the same durable claim after a restart.
        Ok(endpoint) => Ok(Container { id:if writer.is_some(){name}else{id}, endpoint, durable:writer.is_some() }),
        Err(error) if writer.is_some()=>bail!("{error}; reconcile durable writer {name}"),
        Err(error) => {
            let cleanup = timeout(Duration::from_secs(30), Command::new("docker").args(["rm", "-f", &id]).kill_on_drop(true).output()).await;
            if !matches!(cleanup, Ok(Ok(ref output)) if output.status.success()) { bail!("{error}; cleanup outcome unknown; reconcile {name}"); }
            Err(error)
        }
    }
}
