//! Stateless placement over a caller-authorized snapshot.
use super::TaskDescriptor;
use crate::request::{normalize_request, HostsInput};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Accelerator {
    Cuda,
    Metal,
    Rocm,
    Cpu,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Resources {
    pub cpu_cores: Option<u32>,
    pub ram_mb: Option<u64>,
    pub gpu_vram_mb: Option<u64>,
    pub accelerators_allowed: Option<Vec<Accelerator>>,
    pub disk_mb: Option<u64>,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Limits {
    pub deadline_s: u64,
    pub max_attempts: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TaskSpec {
    pub task_id: String,
    pub class: String,
    #[serde(default)]
    pub resources: Resources,
    pub limits: Limits,
    pub input_ref: Option<String>,
    pub origin_domain_id: Option<String>,
    pub input_bytes: Option<u64>,
    pub ocr: Option<TaskDescriptor>,
}

impl TaskDescriptor {
    pub fn into_task_spec(self, task_id: String, limits: Limits) -> Option<TaskSpec> {
        Some(TaskSpec {
            class: self.task_class()?,
            input_bytes: Some(self.input_bytes),
            ocr: Some(self),
            task_id,
            limits,
            resources: Resources::default(),
            origin_domain_id: None,
            input_ref: None,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct DeviceLoad {
    pub accelerator: Accelerator,
    pub model: Option<String>,
    pub vram_free_mb: Option<u64>,
    pub util: Option<f64>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Path {
    Direct,
    Relay,
    #[default]
    Unknown,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PlacementNode {
    pub node_id: String,
    #[serde(default)]
    pub name: String,
    pub cpu_idle: Option<f64>,
    pub ram_free_mb: Option<u64>,
    #[serde(default)]
    pub accelerators: Vec<DeviceLoad>,
    #[serde(default)]
    pub queue_len: u32,
    #[serde(default)]
    pub classes_supported: Vec<String>,
    #[serde(default)]
    pub path: Path,
    #[serde(default)]
    pub stale: bool,
    /// Observed native jobs/s on this node for each exact class.
    #[serde(default)]
    pub jobs_per_second: BTreeMap<String, f64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HopInfo {
    pub local_host_id: String,
    #[serde(default)]
    pub hop_count: u8,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Ranked {
    pub node_id: String,
    pub score: f64,
    pub reasons: Vec<String>,
}

fn percent(value: Option<f64>) -> Option<f64> {
    value.filter(|v| (0.0..=100.0).contains(v))
}

fn sufficient(free: Option<u64>, required: Option<u64>, stale: bool) -> bool {
    stale
        || free
            .zip(required)
            .is_none_or(|(free, required)| free >= required)
}

fn rank_node(task: &TaskSpec, node: &PlacementNode) -> Option<Ranked> {
    let resources = &task.resources;
    if !node.classes_supported.is_empty() && !node.classes_supported.contains(&task.class)
        || !sufficient(node.ram_free_mb, resources.ram_mb, node.stale)
    {
        return None;
    }
    let cpu = percent(node.cpu_idle);
    let mut best = None;
    for device in &node.accelerators {
        if resources
            .accelerators_allowed
            .as_ref()
            .is_some_and(|a| !a.contains(&device.accelerator))
        {
            continue;
        }
        let metal = device.accelerator == Accelerator::Metal;
        let vram = if metal {
            device.vram_free_mb.or(node.ram_free_mb)
        } else {
            device.vram_free_mb
        };
        if !sufficient(vram, resources.gpu_vram_mb, node.stale) {
            continue;
        }
        if metal
            && resources.gpu_vram_mb.is_some()
            && !sufficient(
                node.ram_free_mb,
                Some(
                    resources
                        .ram_mb
                        .unwrap_or(0)
                        .saturating_add(resources.gpu_vram_mb.unwrap_or(0)),
                ),
                node.stale,
            )
        {
            continue;
        }
        let idle = percent(device.util).map(|u| 100.0 - u).or_else(|| {
            (device.accelerator == Accelerator::Cpu)
                .then_some(cpu)
                .flatten()
        });
        let fit = idle.unwrap_or(49.0)
            + if vram.is_some() && resources.gpu_vram_mb.is_some() {
                1.0
            } else {
                0.0
            };
        if best.as_ref().is_none_or(|(score, _, _, _)| fit > *score) {
            best = Some((fit, device, idle, vram));
        }
    }
    if best.is_none() && !node.accelerators.is_empty() {
        return None;
    }
    let mut reasons = Vec::new();
    let (device_score, idle) = if let Some((fit, device, idle, vram)) = best {
        reasons.push(format!("{:?} accelerator", device.accelerator));
        if let Some(idle) = idle {
            reasons.push(format!("{idle:.0}% accelerator idle"));
        }
        if let Some(mb) = vram {
            let pool = if device.accelerator == Accelerator::Metal {
                "unified"
            } else {
                "device"
            };
            reasons.push(format!("{mb} MB free {pool} memory"));
        }
        (fit, idle)
    } else {
        reasons.push("accelerator unknown".into());
        (49.0, None)
    };
    let mut score = device_score + cpu.unwrap_or(49.0) * 0.25;
    if resources.ram_mb.is_some() && node.ram_free_mb.is_some() {
        score += 1.0;
    }
    score += 20.0 / (1.0 + f64::from(node.queue_len));
    let bytes = task
        .input_bytes
        .or_else(|| task.ocr.as_ref().map(|o| o.input_bytes))
        .unwrap_or(0);
    score += match node.path {
        Path::Direct if bytes >= 4 * 1024 * 1024 => 12.0,
        Path::Direct => 4.0,
        Path::Unknown => 1.0,
        Path::Relay => 0.0,
    };
    reasons.push(format!("queue {}, {:?} path", node.queue_len, node.path));
    if let Some(rate) = node
        .jobs_per_second
        .get(&task.class)
        .filter(|r| r.is_finite() && **r > 0.0)
    {
        let effective = super::available_rate(*rate, 100.0 - idle.or(cpu).unwrap_or(49.0));
        score += effective.ln_1p();
        reasons.push(format!(
            "{effective:.2} effective jobs/s for {}",
            task.class
        ));
    }
    if node.stale {
        score -= 2.0;
        reasons.push("stale load".into());
    }
    Some(Ranked {
        node_id: node.node_id.clone(),
        score,
        reasons,
    })
}

pub fn place(
    task: &TaskSpec,
    nodes: &[PlacementNode],
    hop: &HopInfo,
) -> anyhow::Result<Vec<Ranked>> {
    anyhow::ensure!(!task.task_id.is_empty(), "task_id required");
    let target = if hop.hop_count == 0 { "*" } else { "local" };
    let scope = normalize_request(
        &hop.local_host_id,
        nodes.iter().map(|n| n.node_id.clone()),
        Some(HostsInput::One(target.into())),
        Some(task.task_id.clone()),
        None,
        Some(hop.hop_count),
    )?;
    let hosts: BTreeSet<_> = scope.hosts.into_iter().collect();
    let mut ranked: Vec<_> = nodes
        .iter()
        .filter(|n| hosts.contains(&n.node_id))
        .filter_map(|n| rank_node(task, n))
        .collect();
    ranked.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.node_id.cmp(&b.node_id))
    });
    Ok(ranked)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NextAttempt {
    pub task_id: String,
    pub node_id: String,
}

/// One entry per unsuccessful or UNKNOWN attempt, including repeats.
pub fn retry_plan(
    task: &TaskSpec,
    ranked: &[Ranked],
    failed_nodes: &[String],
) -> Option<NextAttempt> {
    if failed_nodes.len() >= task.limits.max_attempts as usize {
        return None;
    }
    let mut attempts = BTreeMap::new();
    for id in failed_nodes {
        *attempts.entry(id).or_insert(0usize) += 1;
    }
    let next = ranked
        .iter()
        .min_by_key(|n| attempts.get(&n.node_id).copied().unwrap_or(0))?;
    Some(NextAttempt {
        task_id: task.task_id.clone(),
        node_id: next.node_id.clone(),
    })
}
