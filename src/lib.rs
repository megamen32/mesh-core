//! Common mesh implementation extracted from GrepMesh.
//! Consumers retain authorization, their tool names and local business state.
pub mod topology;
pub mod topology_cache;
pub mod request;
pub mod placement;
pub mod task;
pub mod jobs;
pub mod progress_priors;
#[cfg(unix)]
pub mod lazy_jobs;
#[cfg(all(unix, feature = "service"))]
pub mod gateway;
#[cfg(all(unix, feature = "service"))]
pub mod ollama;
#[cfg(feature = "service")]
pub mod ocr_worker;
#[cfg(feature = "transport-iroh")]
pub mod container;
pub mod sticky;
pub mod workload;
#[cfg(unix)]
pub mod workload_cache;
pub mod workload_snapshot;
#[cfg(unix)]
pub mod workload_handover;
#[cfg(all(unix, feature = "transport-iroh"))]
pub mod workload_stream;
#[cfg(all(unix, feature = "transport-iroh"))]
pub mod workload_runtime;

#[cfg(feature = "transport")]
pub mod transport;

#[cfg(feature = "transport-iroh")]
pub mod iroh_transport;
// Built in tests everywhere, used on macOS only.
#[cfg(all(any(target_os = "macos", test), feature = "transport-iroh"))]
mod system_dns;
#[cfg(feature = "transport-iroh")]
mod live_roster;
pub mod roster;
pub mod leader;
pub mod quality;

#[cfg(feature = "transport-iroh")]
mod load_sample;

pub mod load;
#[cfg(feature = "transport-iroh")]
pub mod load_gossip;

#[cfg(feature = "transport-iroh")]
pub mod relay_usage;

#[cfg(feature = "transport-iroh")]
pub mod named_service;
#[cfg(all(unix, feature = "transport-iroh"))]
pub mod service_stream;

#[cfg(feature = "transport-iroh")]
mod connections;
#[cfg(feature = "transport-iroh")]
mod pairing;
