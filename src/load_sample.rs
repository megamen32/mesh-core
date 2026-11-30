//! Best-effort Linux host measurements for ping snapshots.
use crate::quality::Load;

#[derive(Default)]
pub(crate) struct Sampler {
    #[cfg(target_os = "linux")]
    previous: Option<(u64, u64)>,
}
impl Sampler {
    #[cfg(target_os = "linux")]
    pub fn sample(&mut self) -> Load {
        let counters = std::fs::read_to_string("/proc/stat").ok().and_then(|s| {
            let mut fields = s.lines().next()?.split_whitespace();
            if fields.next()? != "cpu" {
                return None;
            }
            let ticks: Vec<u64> = fields
                .take(8)
                .map(str::parse)
                .collect::<Result<_, _>>()
                .ok()?;
            Some((
                ticks.iter().sum::<u64>(),
                *ticks.get(3)? + ticks.get(4).copied().unwrap_or(0),
            ))
        });
        let idle =
            counters
                .zip(self.previous)
                .and_then(|((total, idle), (old_total, old_idle))| {
                    let elapsed = total.checked_sub(old_total)?;
                    (elapsed > 0).then_some(idle.checked_sub(old_idle)? as f64 / elapsed as f64)
                });
        self.previous = counters;
        let ram = std::fs::read_to_string("/proc/meminfo").ok().and_then(|s| {
            s.lines()
                .find_map(|line| line.strip_prefix("MemAvailable:"))?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        });
        Load {
            cpu_idle: idle.map(|v| v.clamp(0., 1.)),
            ram_free_mb: ram.map(|kb| kb / 1024),
        }
    }
    #[cfg(not(target_os = "linux"))]
    pub fn sample(&mut self) -> Load {
        Load::default()
    }
}
