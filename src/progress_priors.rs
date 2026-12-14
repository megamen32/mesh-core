//! Deterministic estimates from measured, machine-specific stage durations.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Key { pub node:String, pub class:String, pub revision:String, pub stage:String }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Estimate { pub samples:u64, pub mean_ms:u64 }

#[derive(Clone, Default)]
pub struct History { samples:BTreeMap<Key,(u64,u64)> }

impl History {
    pub fn estimate(&self, key:&Key) -> Option<Estimate> {
        self.samples.get(key).map(|(samples,total)|Estimate { samples:*samples, mean_ms:total / samples })
    }
}

/// Input must be an observed completed stage, not a prior or prediction.
pub fn observe(mut history:History, key:Key, duration_ms:u64) -> Result<History> {
    ensure!([&key.node,&key.class,&key.revision,&key.stage].iter().all(|s| !s.is_empty() && s.len() <= 256), "invalid observation key");
    let (samples,total)=history.samples.entry(key).or_default();
    *samples=samples.checked_add(1).context("observation count overflow")?;
    *total=total.checked_add(duration_ms).context("observation duration overflow")?;
    Ok(history)
}

/// Multiple observers share one in-flight poll; no observers means no poll.
pub fn should_poll(observers:usize, in_flight:bool, now_ms:u64, next_due_ms:u64) -> bool {
    observers > 0 && !in_flight && now_ms >= next_due_ms
}
