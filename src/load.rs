//! Resource observations. Memory is in MiB and utilization is a fraction.
use crate::roster::Hlc;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{Read, Seek},
    process::{Command, Stdio},
    sync::Mutex,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Accelerator {
    Cuda,
    Metal,
    Rocm,
    Cpu,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Device {
    pub accelerator: Accelerator,
    pub model: Option<String>,
    pub vram_free_mb: Option<u64>,
    pub util: Option<f64>,
}
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReachableVia {
    Direct,
    Relay,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeLoad {
    pub node_id: String,
    pub hlc: Hlc,
    pub cpu_idle: Option<f64>,
    pub ram_free_mb: Option<u64>,
    pub accelerators: Vec<Device>,
    pub queue_len: u32,
    pub classes_supported: Vec<String>,
    pub reachable_via: Option<ReachableVia>,
    /// Job classes with a running container here; older nodes omit it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warm_classes: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub warm_only_supported: bool,
}

pub struct LoadTable {
    rows: Mutex<BTreeMap<String, (NodeLoad, Instant)>>,
    period: Duration,
    now: Box<dyn Fn() -> Instant + Send + Sync>,
}
impl LoadTable {
    pub fn new(period: Duration) -> Self {
        Self::with_clock(period, Instant::now)
    }
    pub fn with_clock(period: Duration, now: impl Fn() -> Instant + Send + Sync + 'static) -> Self {
        Self {
            rows: Default::default(),
            period,
            now: Box::new(now),
        }
    }
    pub fn observe(&self, load: NodeLoad) {
        let mut rows = self.rows.lock().unwrap();
        if rows
            .get(&load.node_id)
            .is_some_and(|(prev, _)| prev.hlc >= load.hlc)
        {
            return;
        }
        rows.insert(load.node_id.clone(), (load, (self.now)()));
    }
    pub fn snapshot(&self) -> Vec<(NodeLoad, Duration, bool)> {
        let rows = self.rows.lock().unwrap();
        let now = (self.now)();
        rows.values()
            .map(|(load, time)| {
                let age = now.saturating_duration_since(*time);
                (load.clone(), age, age > self.period.saturating_mul(3))
            })
            .collect()
    }
}

// A file keeps the child from blocking on a full stdout pipe before it exits.
pub(crate) fn output(program: &str, args: &[&str]) -> Option<String> {
    let mut file = tempfile::tempfile().ok()?;
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(file.try_clone().ok()?)
        .spawn()
        .ok()?;
    let start = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(status)) if status.success() => break,
            Ok(Some(_)) => return None,
            Ok(None) if start.elapsed() < Duration::from_secs(2) => {
                std::thread::sleep(Duration::from_millis(10))
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
    file.rewind().ok()?;
    let mut s = String::new();
    file.take(1024 * 1024).read_to_string(&mut s).ok()?;
    Some(s)
}
#[cfg(any(target_os = "linux", test))]
fn proc_cpu(s: &str) -> Option<(u64, u64)> {
    let mut parts = s
        .lines()
        .find(|l| l.starts_with("cpu "))?
        .split_whitespace()
        .skip(1);
    let ticks: Vec<u64> = parts
        .by_ref()
        .take(8)
        .map(str::parse)
        .collect::<Result<_, _>>()
        .ok()?;
    Some((
        *ticks.get(3)? + ticks.get(4).unwrap_or(&0),
        ticks.iter().sum(),
    ))
}
#[cfg(any(target_os = "linux", test))]
fn meminfo(s: &str) -> Option<u64> {
    s.lines()
        .find_map(|l| l.strip_prefix("MemAvailable:"))?
        .split_whitespace()
        .next()?
        .parse::<u64>()
        .ok()
        .map(|kb| kb / 1024)
}
#[cfg(any(target_os = "macos", test))]
fn vm_free(s: &str) -> Option<u64> {
    let page_size: u64 = s
        .lines()
        .next()?
        .split_once("page size of ")?
        .1
        .split_whitespace()
        .next()?
        .parse()
        .ok()?;
    let pages = |key: &str| {
        s.lines()
            .find_map(|l| l.strip_prefix(key))?
            .trim()
            .trim_end_matches('.')
            .parse::<u64>()
            .ok()
    };
    Some((pages("Pages free:")? + pages("Pages inactive:")?) * page_size / (1 << 20))
}
fn fraction(s: &str) -> Option<f64> {
    s.trim()
        .parse::<f64>()
        .ok()
        .filter(|n| (0.0..=100.0).contains(n))
        .map(|n| n / 100.0)
}
fn nvidia(s: &str) -> Vec<Device> {
    s.lines()
        .filter_map(|line| {
            let mut fields = line.rsplitn(3, ',');
            let util = fraction(fields.next()?);
            let vram_free_mb = fields.next()?.trim().parse().ok();
            let model = Some(fields.next()?.trim().trim_matches('"').to_owned());
            Some(Device {
                accelerator: Accelerator::Cuda,
                model,
                vram_free_mb,
                util,
            })
        })
        .collect()
}
fn rocm(s: &str) -> Vec<Device> {
    let Ok(serde_json::Value::Object(cards)) = serde_json::from_str(s) else {
        return vec![];
    };
    cards
        .iter()
        .filter(|(k, _)| k.starts_with("card"))
        .map(|(_, v)| {
            let number = |k: &str| v[k].as_u64().or_else(|| v[k].as_str()?.parse().ok());
            let free = number("VRAM Total Memory (B)")
                .zip(number("VRAM Total Used Memory (B)"))
                .and_then(|(total, used)| total.checked_sub(used));
            Device {
                accelerator: Accelerator::Rocm,
                model: v["Card series"].as_str().map(str::to_owned),
                vram_free_mb: free.map(|b| b / (1 << 20)),
                util: number("GPU use (%)")
                    .filter(|n| *n <= 100)
                    .map(|n| n as f64 / 100.0),
            }
        })
        .collect()
}
#[cfg(target_os = "macos")]
fn mac_cpu() -> Option<(u64, u64)> {
    // HOST_CPU_LOAD_INFO returns user, system, idle, nice tick counters.
    extern "C" {
        fn mach_host_self() -> u32;
        fn host_statistics(host: u32, flavor: i32, info: *mut i32, count: *mut u32) -> i32;
        static mach_task_self_: u32;
        fn mach_port_deallocate(task: u32, name: u32) -> i32;
    }
    let mut ticks = [0u32; 4];
    let mut count = 4;
    unsafe {
        let host = mach_host_self();
        let status = host_statistics(host, 3, ticks.as_mut_ptr().cast(), &mut count);
        mach_port_deallocate(mach_task_self_, host);
        (status == 0 && count == 4)
            .then(|| (ticks[2] as u64, ticks.into_iter().map(u64::from).sum()))
    }
}
pub(crate) fn cpu() -> Option<(u64, u64)> {
    #[cfg(target_os = "linux")]
    {
        proc_cpu(&std::fs::read_to_string("/proc/stat").ok()?)
    }
    #[cfg(target_os = "macos")]
    {
        mac_cpu()
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        None
    }
}
pub(crate) fn ram() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        meminfo(&std::fs::read_to_string("/proc/meminfo").ok()?)
    }
    #[cfg(target_os = "macos")]
    {
        vm_free(&output("vm_stat", &[])?)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        None
    }
}
fn devices(_ram: Option<u64>) -> Vec<Device> {
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    {
        let sysctl = |key| output("sysctl", &["-n", key]).map(|s| s.trim().to_owned());
        let total = sysctl("hw.memsize").and_then(|s| s.parse::<u64>().ok());
        return vec![Device {
            accelerator: Accelerator::Metal,
            model: sysctl("machdep.cpu.brand_string"),
            vram_free_mb: _ram.map(|n| total.map_or(n, |t| n.min(t / (1 << 20)))),
            util: None,
        }];
    }
    #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
    {
        let mut d = output(
            "nvidia-smi",
            &[
                "--query-gpu=name,memory.free,utilization.gpu",
                "--format=csv,noheader,nounits",
            ],
        )
        .map(|s| nvidia(&s))
        .unwrap_or_default();
        if let Some(s) = output(
            "rocm-smi",
            &[
                "--showproductname",
                "--showmeminfo",
                "vram",
                "--showuse",
                "--json",
            ],
        ) {
            d.extend(rocm(&s));
        }
        if d.is_empty() {
            d.push(Device {
                accelerator: Accelerator::Cpu,
                model: None,
                vram_free_mb: None,
                util: None,
            })
        }
        d
    }
}
pub struct Collector {
    node_id: String,
    period: Duration,
    previous: Option<(u64, u64)>,
    cached: Option<(Instant, NodeLoad)>,
    queue_len: u32,
    classes_supported: Vec<String>,
    warm_classes: Vec<String>,
}
impl Collector {
    pub fn new(node_id: String, period: Duration) -> Self {
        Self {
            node_id,
            period,
            previous: cpu(),
            cached: None,
            queue_len: 0,
            classes_supported: vec![],
            warm_classes: vec![],
        }
    }
    pub fn set_queue_len(&mut self, len: u32) {
        self.queue_len = len;
    }
    pub fn set_classes_supported(&mut self, classes: Vec<String>) {
        self.classes_supported = classes;
    }
    pub fn set_warm_classes(&mut self, classes: Vec<String>) {
        self.warm_classes = classes;
    }
    pub fn collect(&mut self) -> NodeLoad {
        let now = Instant::now();
        if let Some((time, load)) = &self.cached {
            if now.duration_since(*time) < self.period {
                return load.clone();
            }
        }
        let current = cpu();
        let cpu_idle = current
            .zip(self.previous)
            .and_then(|((idle, total), (i, t))| {
                let dt = total.checked_sub(t)?;
                let di = idle.checked_sub(i)?;
                (dt > 0 && di <= dt).then(|| di as f64 / dt as f64)
            });
        self.previous = current;
        let physical_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let mut hlc = Hlc {
            physical_ms,
            logical: 0,
        };
        if let Some((_, last)) = &self.cached {
            if hlc <= last.hlc {
                hlc = last.hlc;
                hlc.logical += 1;
            }
        }
        let ram_free_mb = ram();
        let load = NodeLoad {
            node_id: self.node_id.clone(),
            hlc,
            cpu_idle,
            ram_free_mb,
            accelerators: devices(ram_free_mb),
            queue_len: self.queue_len,
            classes_supported: self.classes_supported.clone(),
            reachable_via: None,
            warm_classes: self.warm_classes.clone(),
            warm_only_supported: true,
        };
        self.cached = Some((now, load.clone()));
        load
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parsers() {
        assert_eq!(
            proc_cpu("cpu  3 2 1 11 2 0 1 0 6 0\ncpu0 1"),
            Some((13, 20))
        );
        assert_eq!(meminfo("MemFree: 512 kB\nMemAvailable: 4096 kB"), Some(4));
        assert_eq!(vm_free("Mach Virtual Memory Statistics: (page size of 16384 bytes)\nPages free: 16.\nPages inactive: 48."),Some(1));
        let gpu = nvidia("RTX A6000, 4080, 50\nA100, [N/A], [N/A]");
        assert_eq!((gpu[0].vram_free_mb, gpu[0].util), (Some(4080), Some(0.5)));
        assert_eq!((gpu[1].vram_free_mb, gpu[1].util), (None, None));
        let amd = rocm(
            r#"{"card0":{"Card series":"MI","VRAM Total Memory (B)":"3145728","VRAM Total Used Memory (B)":"1048576","GPU use (%)":"70"}}"#,
        );
        assert_eq!((amd[0].vram_free_mb, amd[0].util), (Some(2), Some(0.7)));
    }
    #[test]
    fn snapshot_age_and_round_trip() {
        use std::sync::{
            atomic::{AtomicU64, Ordering},
            Arc,
        };
        let elapsed = Arc::new(AtomicU64::new(0));
        let clock = elapsed.clone();
        let start = Instant::now();
        let table = LoadTable::with_clock(Duration::from_secs(5), move || {
            start + Duration::from_secs(clock.load(Ordering::Relaxed))
        });
        let load = NodeLoad {
            node_id: "peer".into(),
            hlc: Hlc {
                physical_ms: 100,
                logical: 1,
            },
            cpu_idle: None,
            ram_free_mb: Some(1),
            accelerators: vec![],
            queue_len: 2,
            classes_supported: vec!["ocr".into()],
            reachable_via: Some(ReachableVia::Relay),
            warm_classes: vec![],
            warm_only_supported: false,
        };
        let decoded = serde_json::from_slice(&serde_json::to_vec(&load).unwrap()).unwrap();
        assert_eq!(load, decoded);
        table.observe(decoded);
        elapsed.store(15, Ordering::Relaxed);
        table.observe(load.clone());
        assert_eq!(
            table.snapshot(),
            vec![(load.clone(), Duration::from_secs(15), false)]
        );
        elapsed.store(16, Ordering::Relaxed);
        assert!(table.snapshot()[0].2);
    }
}
