//! Containerized job classes: pure planning only.
//!
//! A job class names a container image and its resource needs. A host keeps a
//! small set of warm containers ("slots"). These functions decide which slot
//! serves a task, which idle slots to evict so a new one fits in VRAM/RAM, which
//! idle slots to reap, the exact `docker` argv, and the order in which a caller
//! tries remote nodes (sticky first). Effects (docker, HTTP, clocks) live in
//! `container` and in the service.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// How the container receives one task.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Invoke {
    /// `docker run --rm -i`: input on stdin, result on stdout. Cold per task.
    Stdin {
        #[serde(default)]
        args: Vec<String>,
    },
    /// Warm container exposing HTTP on `port`; each task is one POST to `path`.
    Http {
        port: u16,
        #[serde(default = "default_path")]
        path: String,
        #[serde(default = "default_content_type")]
        content_type: String,
        /// GET path polled until it answers 2xx after start.
        #[serde(default)]
        health_path: Option<String>,
        #[serde(default)]
        args: Vec<String>,
    },
}

fn default_path() -> String { "/".into() }
fn default_content_type() -> String { "application/octet-stream".into() }
fn default_idle_unload_s() -> u64 { 600 }
fn default_concurrency() -> u32 { 1 }
fn default_max_queue() -> u32 { 16 }
fn default_startup_s() -> u64 { 300 }

/// Published description of one job class. Immutable data.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct JobClass {
    pub image: String,
    pub invoke: Invoke,
    /// GPU memory the container needs; 0 means CPU only.
    #[serde(default)]
    pub vram_mb: u64,
    #[serde(default)]
    pub ram_mb: u64,
    /// Seconds a warm container may stay idle before it is unloaded.
    #[serde(default = "default_idle_unload_s")]
    pub idle_unload_s: u64,
    /// Tasks served at once by one container.
    #[serde(default = "default_concurrency")]
    pub concurrency: u32,
    /// Tasks waiting for this class on this host before new ones are refused.
    #[serde(default = "default_max_queue")]
    pub max_queue: u32,
    #[serde(default = "default_startup_s")]
    pub startup_s: u64,
    /// Extra `docker run` flags, e.g. volume mounts. No shell is involved.
    #[serde(default)]
    pub docker_args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

/// A container this host started for a class.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Slot {
    pub class: String,
    pub name: String,
    pub vram_mb: u64,
    pub ram_mb: u64,
    pub busy: u32,
    pub last_used_ms: u64,
    /// Host port for HTTP slots once known.
    pub port: Option<u16>,
    /// Being removed: still holds its resources until docker confirms.
    pub removing: bool,
}

/// What the host may hand out to job containers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Budget {
    pub vram_mb: u64,
    pub ram_mb: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admit {
    /// A warm slot has spare concurrency.
    Use { name: String },
    /// Start a new container after removing these idle slots.
    Start { evict: Vec<String> },
    /// Everything that would have to go is busy; wait for a release.
    Wait,
    /// The class can never fit this host's budget.
    Never,
}

fn used(slots: &[Slot]) -> Budget {
    slots.iter().fold(Budget::default(), |b, s| Budget {
        vram_mb: b.vram_mb + s.vram_mb,
        ram_mb: b.ram_mb + s.ram_mb,
    })
}

fn fits(budget: Budget, used: Budget, class: &JobClass) -> bool {
    used.vram_mb + class.vram_mb <= budget.vram_mb && used.ram_mb + class.ram_mb <= budget.ram_mb
}

/// Decide how to serve one task of `class_name`. Pure.
///
/// Busy slots are never evicted. Idle slots go least recently used first, and
/// slots of the same class are kept when another idle slot can make room.
pub fn plan_admit(class_name: &str, class: &JobClass, slots: &[Slot], budget: Budget) -> Admit {
    if class.vram_mb > budget.vram_mb || class.ram_mb > budget.ram_mb {
        return Admit::Never;
    }
    if let Some(slot) = slots
        .iter()
        .filter(|s| s.class == class_name && s.port.is_some() && !s.removing && s.busy < class.concurrency.max(1))
        .filter(|_| matches!(class.invoke, Invoke::Http { .. }))
        .min_by_key(|s| (s.busy, s.name.clone()))
    {
        return Admit::Use { name: slot.name.clone() };
    }
    let mut idle: Vec<&Slot> = slots.iter().filter(|s| s.busy == 0 && !s.removing).collect();
    idle.sort_by_key(|s| (s.class == class_name, s.last_used_ms, s.name.clone()));
    let (taken, evict) = idle.into_iter().fold((used(slots), Vec::new()), |(taken, mut evict), victim| {
        if fits(budget, taken, class) { return (taken, evict); }
        evict.push(victim.name.clone());
        (Budget { vram_mb: taken.vram_mb - victim.vram_mb, ram_mb: taken.ram_mb - victim.ram_mb }, evict)
    });
    if fits(budget, taken, class) { Admit::Start { evict } } else { Admit::Wait }
}

/// Idle slots whose class idle limit has passed. Pure.
pub fn plan_reap(slots: &[Slot], classes: &BTreeMap<String, JobClass>, now_ms: u64) -> Vec<String> {
    slots
        .iter()
        .filter(|s| s.busy == 0 && !s.removing)
        .filter(|s| {
            let limit = classes.get(&s.class).map_or(0, |c| c.idle_unload_s);
            now_ms.saturating_sub(s.last_used_ms) >= limit * 1000
        })
        .map(|s| s.name.clone())
        .collect()
}

/// Container name for a class; only [a-z0-9_.-] survives.
pub fn container_name(class_name: &str, serial: u64) -> String {
    let clean: String = class_name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || "_.-".contains(c) { c.to_ascii_lowercase() } else { '-' })
        .collect();
    format!("meshjob-{clean}-{serial}")
}

/// Exact `docker` argv for starting a slot. Pure; never goes through a shell.
pub fn docker_run_argv(class: &JobClass, name: &str) -> Vec<String> {
    let mut argv: Vec<String> = vec!["run".into(), "--name".into(), name.into(), "--label".into(), "mesh-core.job=1".into()];
    match &class.invoke {
        Invoke::Stdin { .. } => argv.extend(["--rm".into(), "-i".into(), "--network".into(), "none".into()]),
        Invoke::Http { port, .. } => argv.extend(["-d".into(), "-p".into(), format!("127.0.0.1::{port}")]),
    }
    if class.vram_mb > 0 {
        argv.extend(["--gpus".into(), "all".into()]);
    }
    if class.ram_mb > 0 {
        argv.extend(["--memory".into(), format!("{}m", class.ram_mb)]);
    }
    for (k, v) in &class.env {
        argv.extend(["-e".into(), format!("{k}={v}")]);
    }
    argv.extend(class.docker_args.iter().cloned());
    argv.push(class.image.clone());
    match &class.invoke {
        Invoke::Stdin { args } | Invoke::Http { args, .. } => argv.extend(args.iter().cloned()),
    }
    argv
}

/// A remote node as the caller sees it in load gossip.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub node_id: String,
    pub warm: bool,
    pub queue_len: u32,
}

/// Order in which to try nodes for one class. Pure.
///
/// The node that served this class last stays first while it is still a
/// candidate (sticky), then nodes with a warm container, then shorter queues.
pub fn order_candidates(candidates: &[Candidate], sticky: Option<&str>) -> Vec<String> {
    let mut ordered: Vec<&Candidate> = candidates.iter().collect();
    ordered.sort_by_key(|c| (Some(c.node_id.as_str()) != sticky, !c.warm, c.queue_len, c.node_id.clone()));
    ordered.into_iter().map(|c| c.node_id.clone()).collect()
}

/// The scheduler must not hand a task to a node whose latest published load
/// sample shows it is already saturated. Missing samples stay eligible so
/// older peers keep working; busy nodes return when their load drops.
pub fn node_accepts_task(load: &crate::load::NodeLoad) -> bool {
    const MIN_CPU_IDLE: f64 = 0.15;
    const MIN_RAM_FREE_MB: u64 = 1024;
    load.cpu_idle.is_none_or(|idle| idle.is_finite() && idle >= MIN_CPU_IDLE)
        && load.ram_free_mb.is_none_or(|mb| mb >= MIN_RAM_FREE_MB)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn http(vram: u64) -> JobClass {
        JobClass {
            image: "img".into(),
            invoke: Invoke::Http { port: 8000, path: "/run".into(), content_type: default_content_type(), health_path: None, args: vec![] },
            vram_mb: vram, ram_mb: 0, idle_unload_s: 60, concurrency: 1, max_queue: 4, startup_s: 60,
            docker_args: vec![], env: BTreeMap::new(),
        }
    }
    fn slot(class: &str, name: &str, vram: u64, busy: u32, last: u64) -> Slot {
        Slot { class: class.into(), name: name.into(), vram_mb: vram, ram_mb: 0, busy, last_used_ms: last, port: Some(1), removing: false }
    }
    const GPU: Budget = Budget { vram_mb: 12_000, ram_mb: 64_000 };

    #[test]
    fn warm_slot_is_reused() {
        let slots = [slot("stt", "a", 6000, 0, 1)];
        assert_eq!(plan_admit("stt", &http(6000), &slots, GPU), Admit::Use { name: "a".into() });
    }

    #[test]
    fn idle_other_model_is_swapped_out_to_fit() {
        // 44: gemma and embeddings do not fit together.
        let slots = [slot("gemma", "g", 9000, 0, 5)];
        assert_eq!(plan_admit("embed", &http(5000), &slots, GPU), Admit::Start { evict: vec!["g".into()] });
    }

    #[test]
    fn busy_model_is_never_evicted() {
        let slots = [slot("diar", "d", 9000, 1, 5)];
        assert_eq!(plan_admit("stt", &http(5000), &slots, GPU), Admit::Wait);
    }

    #[test]
    fn least_recently_used_goes_first_and_only_as_needed() {
        let slots = [slot("a", "old", 4000, 0, 1), slot("b", "new", 4000, 0, 9), slot("c", "busy", 3000, 1, 0)];
        assert_eq!(plan_admit("x", &http(4000), &slots, GPU), Admit::Start { evict: vec!["old".into()] });
    }

    #[test]
    fn removing_slot_still_holds_its_memory() {
        let gone = Slot { removing: true, ..slot("gemma", "g", 9000, 0, 5) };
        assert_eq!(plan_admit("embed", &http(5000), &[gone.clone()], GPU), Admit::Wait);
        assert_eq!(plan_admit("gemma", &http(9000), &[gone.clone()], GPU), Admit::Wait);
        assert!(plan_reap(&[gone], &BTreeMap::from([("gemma".to_string(), http(1))]), u64::MAX).is_empty());
    }

    #[test]
    fn too_big_never_fits() {
        assert_eq!(plan_admit("x", &http(20_000), &[], GPU), Admit::Never);
    }

    #[test]
    fn full_slot_of_same_class_starts_second_copy_when_room() {
        let slots = [slot("stt", "a", 4000, 1, 1)];
        assert_eq!(plan_admit("stt", &http(4000), &slots, GPU), Admit::Start { evict: vec![] });
    }

    #[test]
    fn reap_only_idle_past_limit() {
        let classes = BTreeMap::from([("stt".to_string(), http(1))]);
        let slots = [slot("stt", "idle", 1, 0, 0), slot("stt", "busy", 1, 1, 0), slot("stt", "fresh", 1, 0, 59_000)];
        assert_eq!(plan_reap(&slots, &classes, 60_000), vec!["idle".to_string()]);
    }

    #[test]
    fn docker_argv_is_exact() {
        let mut class = http(1000);
        class.ram_mb = 2048;
        class.env.insert("MODEL".into(), "large-v3".into());
        assert_eq!(docker_run_argv(&class, "meshjob-stt-1"), [
            "run", "--name", "meshjob-stt-1", "--label", "mesh-core.job=1", "-d", "-p", "127.0.0.1::8000",
            "--gpus", "all", "--memory", "2048m", "-e", "MODEL=large-v3", "img",
        ]);
        assert_eq!(container_name("ocr:image", 3), "meshjob-ocr-image-3");
    }

    #[test]
    fn sticky_then_warm_then_queue() {
        let c = |id: &str, warm, q| Candidate { node_id: id.into(), warm, queue_len: q };
        let nodes = [c("a", false, 0), c("b", true, 5), c("c", true, 1), c("d", false, 9)];
        assert_eq!(order_candidates(&nodes, None), ["c", "b", "a", "d"]);
        assert_eq!(order_candidates(&nodes, Some("d")), ["d", "c", "b", "a"]);
        assert_eq!(order_candidates(&nodes, Some("gone")), ["c", "b", "a", "d"]);
    }

    #[test]
    fn class_parses_from_toml() {
        let class: JobClass = toml_like();
        assert_eq!(class.idle_unload_s, 600);
        assert!(matches!(class.invoke, Invoke::Http { port: 9000, .. }));
    }
    fn toml_like() -> JobClass {
        serde_json::from_str(r#"{"image":"whisper:gpu","vram_mb":6000,"invoke":{"kind":"http","port":9000,"path":"/asr"}}"#).unwrap()
    }
    #[test]
    fn cheap_and_busy_nodes() {
        use crate::load::NodeLoad;
        let mut load = NodeLoad {
            node_id: "n".into(),
            hlc: crate::roster::Hlc { physical_ms: 1, logical: 0 },
            cpu_idle: Some(0.9),
            ram_free_mb: Some(8192),
            accelerators: vec![],
            queue_len: 0,
            classes_supported: vec![],
            reachable_via: None,
            warm_classes: vec![],
            warm_only_supported: true,
        };
        assert!(node_accepts_task(&load));
        load.cpu_idle = Some(0.10);
        assert!(!node_accepts_task(&load), "90% CPU must be skipped");
        load.cpu_idle = Some(0.15);
        assert!(node_accepts_task(&load), "85% utilization is the boundary");
        load.ram_free_mb = Some(512);
        assert!(!node_accepts_task(&load), "exhausted memory must be skipped");
        load.ram_free_mb = None;
        assert!(node_accepts_task(&load), "older peers without memory report stay eligible");
        load.cpu_idle = None;
        assert!(node_accepts_task(&load), "older peers without cpu report stay eligible");
    }
}
