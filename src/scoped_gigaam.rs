//! Pure planning for the narrowly scoped GigaAM job broker.
//!
//! This module does not grant GPU eligibility, launch an executable, publish a
//! class, mount files, or change the existing CPU-only physical admission.
//! The effects edge must independently verify all evidence and retain the slot
//! until Docker removal and broker reconciliation are confirmed.
use crate::jobs::{docker_run_argv, Invoke, JobClass};
use anyhow::{ensure, Result};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::path::{Component, Path, PathBuf};

pub const CLASS: &str = "stt:gigaam-v3";
pub const VRAM_MB: u64 = 2000;
const WORKER_SOCKET: &str = "/run/mesh-gigaam.sock";
const WORKER_CACHE: &str = "/run/mesh-gigaam-model-cache";

/// Exact operator-owned launcher artifact, not caller-controlled command args.
/// The effects edge must check its digest, ownership, canonical path, and
/// installed sealed CudaBroker dependency at launch, not just at config load.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub launcher: PathBuf,
    pub launcher_sha256: String,
    pub state_root: PathBuf,
    pub broker_port: u16,
    pub model_cache: PathBuf,
    pub cpu_limit: u8,
}

/// Pure inputs from independent effects-edge verification. These booleans are
/// not capabilities: task payloads and remote peers must never supply them.
#[derive(Clone, Copy, Debug)]
pub struct Evidence {
    pub verified_local_image: bool,
    pub trusted_launcher: bool,
    pub scope_root_private: bool,
    pub physical_admission: bool,
    pub pressure_ok: bool,
    pub broker_admission: bool,
    pub orphan_inventory_complete: bool,
    pub unresolved_orphans: usize,
}

impl Evidence {
    pub fn allows(self) -> bool {
        self.verified_local_image && self.trusted_launcher && self.scope_root_private
            && self.physical_admission && self.pressure_ok && self.broker_admission
            && self.orphan_inventory_complete && self.unresolved_orphans == 0
    }
}

fn hex_digest(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn safe_absolute(path: &Path) -> Result<&str> {
    ensure!(path.is_absolute() && path.components().all(|p| matches!(p, Component::RootDir | Component::Normal(_))),
        "scope path must be a normalized absolute path");
    let text = path.to_str().ok_or_else(|| anyhow::anyhow!("scope path must be UTF-8"))?;
    ensure!(!text.contains([',', '\0', '\r', '\n']) && text != "/", "invalid scope mount path");
    Ok(text)
}

pub(crate) fn validate_class(name: &str, class: &JobClass) -> Result<()> {
    ensure!(name == CLASS, "only the exact GigaAM class can use a scoped broker");
    ensure!(class.image.strip_prefix("sha256:").is_some_and(hex_digest), "GigaAM image must be pinned by local digest");
    ensure!(matches!(&class.invoke, Invoke::Http { port:9000, path, content_type, health_path:Some(health), args }
        if path == "/mesh/gigaam" && content_type == "application/json" && health == "/health"
            && args == &["mesh-provider", "--port", "9000"]),
        "unexpected GigaAM worker invocation");
    ensure!(class.vram_mb == VRAM_MB && (4096..=10240).contains(&class.ram_mb) && class.concurrency == 1,
        "GigaAM resource scope mismatch");
    ensure!((1..=120).contains(&class.idle_unload_s) && (1..=300).contains(&class.startup_s)
        && (1..=64).contains(&class.max_queue), "GigaAM lifecycle bounds");
    // Worker flags are derived below; this opt-in class cannot inherit
    // arbitrary host networking, privileges, additional mounts or env.
    ensure!(class.docker_args.is_empty() && class.env.is_empty(), "GigaAM class overrides are not allowed");
    Ok(())
}

impl Config {
    pub fn validate(&self) -> Result<()> {
        safe_absolute(&self.launcher)?;
        safe_absolute(&self.state_root)?;
        safe_absolute(&self.model_cache)?;
        ensure!(self.launcher.file_name().and_then(|s| s.to_str()) == Some("gigaam-scope")
            && hex_digest(&self.launcher_sha256), "expected the pinned GigaAM scope launcher");
        ensure!(self.model_cache.file_name().and_then(|s| s.to_str())
            .is_some_and(|s| matches!(s, "gigaam-cache" | "huggingface")),
            "only an explicitly approved model-cache directory is eligible");
        ensure!(!self.model_cache.starts_with(&self.state_root) && !self.state_root.starts_with(&self.model_cache),
            "scope directory and model cache must be disjoint");
        ensure!(self.broker_port > 0 && (1..=6).contains(&self.cpu_limit), "invalid scope limits");
        Ok(())
    }

    /// A content check alone is insufficient; the effects edge must also
    /// prevent path replacement/TOCTOU and verify the sealed interpreter.
    pub fn launcher_matches(&self, bytes: &[u8]) -> bool {
        self.validate().is_ok() && data_encoding::HEXLOWER.encode(&Sha256::digest(bytes)) == self.launcher_sha256
    }
}

fn uuid_v4(mut randomness: [u8; 16]) -> String {
    randomness[6] = (randomness[6] & 0x0f) | 0x40;
    randomness[8] = (randomness[8] & 0x3f) | 0x80;
    let h = data_encoding::HEXLOWER.encode(&randomness);
    format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..])
}

#[derive(Debug)]
pub struct Plan {
    profile: String,
    private_dir: PathBuf,
    socket: PathBuf,
    launcher: PathBuf,
    launcher_sha256: String,
    launcher_args: Vec<String>,
    broker_port: u16,
    worker: JobClass,
}

impl Plan {
    pub fn profile(&self) -> &str { &self.profile }
    pub fn private_dir(&self) -> &Path { &self.private_dir }
    pub fn socket(&self) -> &Path { &self.socket }
    pub fn launcher(&self) -> &Path { &self.launcher }
    pub fn launcher_sha256(&self) -> &str { &self.launcher_sha256 }
    pub fn launcher_args(&self) -> &[String] { &self.launcher_args }
    pub fn broker_port(&self) -> u16 { self.broker_port }
    pub fn ram_mb(&self) -> u64 { self.worker.ram_mb }
    /// The supervisor must supply fresh OS randomness and exclusively create
    /// private_dir (0700); it must never reuse a generation or follow a stale
    /// socket. This function plans paths only; it makes no filesystem changes.
    pub fn new(config: &Config, class_name: &str, class: &JobClass, randomness: [u8;16],
               evidence: Evidence) -> Result<Self> {
        config.validate()?;
        validate_class(class_name, class)?;
        ensure!(evidence.allows(), "independent GigaAM admission or orphan check unavailable");
        let profile = uuid_v4(randomness);
        let private_dir = config.state_root.join(&profile);
        let socket = private_dir.join("gigaam.sock");
        let dir = safe_absolute(&private_dir)?;
        let sock = safe_absolute(&socket)?;
        ensure!(sock.len() <= 100, "Unix socket path exceeds portable length");
        let cache = safe_absolute(&config.model_cache)?;
        let launcher_args = vec!["--private-dir".into(), dir.into(), "--profile-id".into(),
            profile.clone(), "--broker-port".into(), config.broker_port.to_string()];
        let mut worker = class.clone();
        worker.env.extend([
            ("CUDABROKER_UNIX_SOCKET".into(), WORKER_SOCKET.into()),
            ("CUDABROKER_REQUIRED".into(), "1".into()),
            ("WHISPER_MESH_GIGAAM_WORKER".into(), "1".into()),
            ("GIGAAM_PROVIDER_TTL_SECONDS".into(), "120".into()),
            ("HF_HUB_OFFLINE".into(), "1".into()),
            ("HF_HOME".into(), WORKER_CACHE.into()),
            ("NVIDIA_DRIVER_CAPABILITIES".into(), "compute,utility".into()),
        ]);
        worker.docker_args.extend([
            "--pull=never".into(), "--cap-drop".into(), "ALL".into(),
            "--security-opt".into(), "no-new-privileges".into(),
            "--cpus".into(), config.cpu_limit.to_string(),
            "--memory-swap".into(), format!("{}m", class.ram_mb),
            "--label".into(), format!("mesh-core.gigaam-profile={profile}"),
            "--mount".into(), format!("type=bind,source={sock},target={WORKER_SOCKET},readonly"),
            "--mount".into(), format!("type=bind,source={cache},target={WORKER_CACHE},readonly"),
        ]);
        Ok(Self {profile, private_dir, socket, launcher: config.launcher.clone(),
            launcher_sha256: config.launcher_sha256.clone(), launcher_args,
            broker_port: config.broker_port, worker})
    }

    /// Call only after socket identity is verified and independently admitted.
    pub fn docker_argv(&self, slot_name: &str) -> Vec<String> {
        docker_run_argv(&self.worker, slot_name)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Planned,
    StartingScope,
    Ready,
    StartingDocker,
    Idle,
    Busy,
    Quarantined,
    Removing,
    ContainerGone,
    Reconciled,
    Retired,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartOutcome { Started, ConfirmedAbsent, Unknown }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal { Confirmed, Unknown }

/// Monotonic lifecycle per generation. A scope must outlive any possible
/// container, including uncertain starts and incomplete responses. Retiring
/// the resource reservation also requires actual broker reconciliation.
#[derive(Debug)]
pub struct Generation { phase: Phase }
impl Generation {
    pub fn new() -> Self { Self { phase: Phase::Planned } }
    pub fn phase(&self) -> Phase { self.phase }
    pub fn holds_reservation(&self) -> bool { self.phase != Phase::Retired }
    fn transition(&mut self, expected: Phase, next: Phase) -> Result<()> {
        ensure!(self.phase == expected, "invalid scoped job transition {:?} -> {:?}", self.phase, next);
        self.phase = next;
        Ok(())
    }
    pub fn begin_scope(&mut self) -> Result<()> { self.transition(Phase::Planned, Phase::StartingScope) }
    /// Only after matching live launcher and private socket are observed.
    pub fn scope_ready(&mut self) -> Result<()> { self.transition(Phase::StartingScope, Phase::Ready) }
    pub fn begin_docker(&mut self) -> Result<()> { self.transition(Phase::Ready, Phase::StartingDocker) }
    pub fn docker_started(&mut self, outcome: StartOutcome) -> Result<()> {
        self.transition(Phase::StartingDocker, match outcome {
            StartOutcome::Started => Phase::Idle,
            StartOutcome::ConfirmedAbsent => Phase::ContainerGone,
            StartOutcome::Unknown => Phase::Quarantined,
        })
    }
    pub fn begin_task(&mut self) -> Result<()> { self.transition(Phase::Idle, Phase::Busy) }
    pub fn finish_task(&mut self, complete: bool) -> Result<()> {
        self.transition(Phase::Busy, if complete { Phase::Idle } else { Phase::Quarantined })
    }
    pub fn begin_removal(&mut self) -> Result<()> { self.transition(Phase::Idle, Phase::Removing) }
    /// An unexpected supervisor/socket exit never authorizes a new instance.
    pub fn scope_lost(&mut self) -> Result<()> {
        ensure!(matches!(self.phase, Phase::StartingScope | Phase::Ready | Phase::StartingDocker |
            Phase::Idle | Phase::Busy | Phase::Quarantined), "scope loss outside running generation");
        self.phase = Phase::Quarantined;
        Ok(())
    }
    /// Keep the existing host pressure-trip safety action possible. Unlike
    /// ordinary idle reaping, it may explicitly stop a busy/unknown worker;
    /// scope and reservation still cannot be discarded before observed Docker
    /// removal and broker reconciliation. Only the actual pressure guard may
    /// supply this input (never a remote task).
    pub fn begin_pressure_removal(&mut self, guard_tripped: bool) -> Result<()> {
        ensure!(guard_tripped && matches!(self.phase, Phase::Idle | Phase::Busy | Phase::Quarantined),
            "pressure-removal requires a tripped host guard");
        self.phase = Phase::Removing;
        Ok(())
    }
    pub fn docker_removed(&mut self, outcome: Removal) -> Result<()> {
        self.transition(Phase::Removing, match outcome {
            Removal::Confirmed => Phase::ContainerGone,
            Removal::Unknown => Phase::Removing,
        })
    }
    pub fn broker_reconciled(&mut self) -> Result<()> { self.transition(Phase::ContainerGone, Phase::Reconciled) }
    /// Call only when the already-authorized supervisor confirmed its process
    /// stopped. Keep the generation's marker for future orphan reconciliation.
    pub fn stop_scope(&mut self) -> Result<()> { self.transition(Phase::Reconciled, Phase::Retired) }
}
impl Default for Generation { fn default() -> Self { Self::new() } }
