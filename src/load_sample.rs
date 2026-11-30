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
        let current = crate::load::cpu();
        let idle = current
            .zip(self.previous)
            .and_then(|((idle, total), (old_idle, old_total))| {
                let dt = total.checked_sub(old_total)?;
                let di = idle.checked_sub(old_idle)?;
                (dt > 0 && di <= dt).then(|| di as f64 / dt as f64)
            });
        self.previous = current;
        Load {
            cpu_idle: idle,
            ram_free_mb: crate::load::ram(),
        }
    }
    #[cfg(not(target_os = "linux"))]
    pub fn sample(&mut self) -> Load {
        Load::default()
    }
}
