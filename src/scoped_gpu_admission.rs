//! Pure exact-class GPU admission for the scoped GigaAM worker.
//!
//! Inputs must come from trusted host-local effect collectors: current
//! CudaBroker loopback status, one physical CUDA GPU probe, Linux pressure/RAM
//! samples, verified local artifacts and reconciled scope inventory. This
//! module does not publish a job or grant a GPU lease. The worker still
//! obtains its official cancellable CudaBroker lease before loading weights.
use crate::{
    jobs::{Budget,JobClass},
    scoped_gigaam::{self as scope,VRAM_MB},
};
use anyhow::{ensure,Context,Result};
use serde::Deserialize;
use std::collections::{BTreeMap,BTreeSet};

const MAX_SAMPLE_AGE_MS:u64=5_000;
const MAX_INVENTORY_AGE_MS:u64=30_000;
const MAX_STATUS_BYTES:usize=1024*1024;
const MIN_BROKER_HEADROOM_MB:u64=512;
const MAX_TOTAL_MISMATCH_MB:u64=64;
const BROKER_MODEL:&str="mesh-job-gigaam-v3";

#[derive(Clone,Debug,Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub expected_gpu_uuid:String,
    pub min_ram_free_mb:u64,
    /// Must be at least the actual trusted broker headroom (default 512 MiB).
    pub gpu_headroom_mb:u64,
    pub max_gpu_util_pct:f64,
    pub max_memory_psi_avg10:f64,
    pub max_io_psi_avg10:f64,
    pub max_swap_used_mb:u64,
}

fn valid_pct(value:f64)->bool { value.is_finite() && (0.0..=100.0).contains(&value) }
fn gpu_uuid(value:&str)->bool {
    value.starts_with("GPU-") && (5..=128).contains(&value.len())
        && value.bytes().all(|b|b.is_ascii_alphanumeric() || b==b'-' || b==b'_')
}
impl Config {
    pub fn valid(&self)->bool {
        gpu_uuid(&self.expected_gpu_uuid) && self.min_ram_free_mb>0
            && self.gpu_headroom_mb>=MIN_BROKER_HEADROOM_MB
            && valid_pct(self.max_gpu_util_pct) && valid_pct(self.max_memory_psi_avg10)
            && valid_pct(self.max_io_psi_avg10)
    }
}

#[derive(Clone,Debug)]
pub struct PhysicalGpu {pub uuid:String,pub total_mb:u64,pub free_mb:u64,pub util_pct:f64}
#[derive(Clone,Debug)]
pub struct HostSample {
    pub sampled_at_ms:u64,
    pub gpu:PhysicalGpu,
    pub ram_available_mb:u64,
    pub swap_used_mb:u64,
    pub memory_psi_avg10:f64,
    pub io_psi_avg10:f64,
}
#[derive(Clone,Copy,Debug)]
pub struct PoolReservations {
    pub budget:Budget,
    pub reserved_vram_mb:u64,
    pub reserved_ram_mb:u64,
    /// Subset of already-reserved slots whose broker lease is not yet proven.
    /// Deduct these from actual free GPU headroom as well. Never assume a
    /// starting container reflects its planned reservation in device memory.
    pub unleased_vram_mb:u64,
}
#[derive(Clone,Copy,Debug)]
pub struct InventoryProof {
    pub observed_at_ms:u64,
    pub complete:bool,
    pub unresolved_generations:usize,
    pub unresolved_containers:usize,
}
#[derive(Clone,Debug)]
pub struct Proof {
    pub verified_image:String,
    pub verified_launcher_sha256:String,
    pub root_private:bool,
    pub model_cache_verified:bool,
    pub broker_config_verified:bool,
    pub verified_broker_headroom_mb:u64,
    /// Preserve the existing host pressure guard, never replace it with this
    /// narrower class policy. Its real state must independently allow work.
    pub existing_pressure_guard_ok:bool,
    pub inventory:InventoryProof,
}

#[derive(Debug)]
pub struct Admission {
    gpu_uuid:String,
    available_vram_mb:u64,
    reserve_ram_mb:u64,
    valid_until_ms:u64,
}
impl Admission {
    pub fn gpu_uuid(&self)->&str {&self.gpu_uuid}
    pub fn reserve_vram_mb(&self)->u64 {VRAM_MB}
    pub fn reserve_ram_mb(&self)->u64 {self.reserve_ram_mb}
    pub fn available_vram_mb(&self)->u64 {self.available_vram_mb}
    pub fn valid_until_ms(&self)->u64 {self.valid_until_ms}
}

fn fresh(now:u64, observed:u64, max_age:u64)->Result<u64> {
    ensure!(observed>0 && observed<=now && now-observed<max_age,"missing, stale or future observation");
    observed.checked_add(max_age).context("observation deadline overflow")
}

fn mem_metric(text:&str,name:&str)->Result<u64> {
    let mut values=text.lines().filter_map(|line|line.split_once(':'))
        .filter(|(key,_)|*key==name).map(|(_,value)|value.split_whitespace());
    let mut value=values.next().context("missing RAM/swap metric")?;
    ensure!(values.next().is_none(),"duplicate RAM/swap metric");
    let kb=value.next().context("missing RAM/swap metric value")?.parse::<u64>()?;
    ensure!(value.next()==Some("kB") && value.next().is_none(),"invalid RAM/swap units");
    Ok(kb)
}
fn pressure(text:&str)->Result<f64>{
    let mut rows=text.lines().filter_map(|line|line.strip_prefix("full "));
    let row=rows.next().context("missing full pressure sample")?;
    ensure!(rows.next().is_none(),"duplicate pressure sample");
    let mut fields=row.split_whitespace().filter_map(|v|v.strip_prefix("avg10="));
    let n=fields.next().context("missing pressure avg10")?.parse::<f64>()?;
    ensure!(fields.next().is_none() && valid_pct(n),"invalid pressure sample");
    Ok(n)
}

/// Parse only the existing Linux physical sources and a single NVIDIA device
/// query (uuid,memory.total,memory.free,utilization.gpu). No live calls here;
/// the host collector must timestamp before the first read (oldest data),
/// ensure the sampling sequence is itself bounded and verify the mapping to
/// the loopback broker's device. Multi-GPU aggregate status is ambiguous.
pub fn parse_host_sample(sampled_at_ms:u64,meminfo:&str,memory_psi:&str,io_psi:&str,gpu_csv:&str)
    -> Result<HostSample> {
    let mut rows=gpu_csv.lines().filter(|line|!line.trim().is_empty());
    let row=rows.next().context("missing physical CUDA GPU")?;
    ensure!(rows.next().is_none(),"expected exactly one physical CUDA GPU");
    let fields:Vec<_>=row.split(',').map(str::trim).collect();
    ensure!(fields.len()==4 && gpu_uuid(fields[0]),"invalid physical GPU sample");
    let gpu=PhysicalGpu{uuid:fields[0].into(),total_mb:fields[1].parse()?,
        free_mb:fields[2].parse()?,util_pct:fields[3].parse()?};
    ensure!(gpu.total_mb>0 && gpu.free_mb<=gpu.total_mb && valid_pct(gpu.util_pct),"invalid physical GPU metrics");
    let ram_available_mb=mem_metric(meminfo,"MemAvailable")?/1024;
    // Round used swap up so partial MiB never evades the configured cap.
    let swap_kb=mem_metric(meminfo,"SwapTotal")?.checked_sub(mem_metric(meminfo,"SwapFree")?)
        .context("invalid swap sample")?;
    let swap_used_mb=swap_kb/1024+u64::from(swap_kb%1024!=0);
    Ok(HostSample{sampled_at_ms,gpu,ram_available_mb,swap_used_mb,
        memory_psi_avg10:pressure(memory_psi)?,io_psi_avg10:pressure(io_psi)?})
}

#[derive(Deserialize)]
struct Status {
    gpu:BrokerGpu,active_leases:Vec<Lease>,queue:Vec<serde_json::Value>,
    models:BTreeMap<String,serde_json::Value>,
}
#[derive(Deserialize)]
struct ScopedModel {
    model_id:String,client_id:String,declared_vram_mb:Option<f64>,
    gpu_priority:i32,cpu_capable:bool,ttl_seconds:f64,
}
fn scoped_client(value:&str)->bool {
    value.strip_prefix("mesh-gigaam:").is_some_and(|h|h.len()==32 &&
        h.bytes().all(|b|b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
}
fn registered_scope_model(models:&BTreeMap<String,serde_json::Value>)->Result<bool> {
    let Some(value)=models.get(BROKER_MODEL) else{return Ok(false)};
    let model:ScopedModel=serde_json::from_value(value.clone())?;
    // The broker's ensure_model does not replace an existing registration.
    // Never trust a stale/conflicting registration for this dedicated class.
    ensure!(model.model_id==BROKER_MODEL && scoped_client(&model.client_id)
        && model.declared_vram_mb==Some(VRAM_MB as f64) && model.gpu_priority==10
        && !model.cpu_capable && model.ttl_seconds==120.0,"conflicting scoped broker model registration");
    Ok(true)
}
#[derive(Deserialize)]
struct BrokerGpu {total_mb:f64,free_mb:f64,ts:f64}
#[derive(Deserialize)]
struct Lease {
    lease_id:String,
    model_id:String,
    client_id:String,
    worker_id:Option<String>,
    state:String,
    status:String,
    footprint_mb:Option<f64>,
}

fn number_floor(value:f64)->Result<u64>{
    ensure!(value.is_finite() && value>=0.0 && value<u64::MAX as f64,"invalid broker memory/sample time");
    Ok(value.floor() as u64)
}
fn footprint(value:Option<f64>)->Result<u64>{
    let value=value.context("unknown broker lease footprint")?;
    ensure!(value.is_finite() && value>0.0 && value<u64::MAX as f64,"invalid broker lease footprint");
    Ok(value.ceil() as u64)
}

/// Independent pure class-specific eligibility; not a capability returned to a
/// task. The trusted effects edge must revalidate freshness and reserve the
/// exact slot atomically against current Pool state before launching its
/// pinned scope. The actual GPU lease is granted ONLY by CudaBroker inside
/// the worker, never by this evaluator or a second competing host acquire.
#[allow(clippy::too_many_arguments)]
pub fn evaluate(config:&Config,scope_config:&scope::Config,class_name:&str,class:&JobClass,
    now_ms:u64,host:&HostSample,broker_status:&[u8],broker_received_at_ms:u64,pool:PoolReservations,
    proof:&Proof)->Result<Admission>{
    evaluate_inner(config,scope_config,class_name,class,now_ms,host,broker_status,broker_received_at_ms,pool,proof,None)
}

/// Revalidate an already reserved idle scope. Pool inputs exclude this exact
/// slot (its existing 2000MiB claim is not a second reservation).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_warm(config:&Config,scope_config:&scope::Config,class_name:&str,class:&JobClass,
    now_ms:u64,host:&HostSample,broker_status:&[u8],broker_received_at_ms:u64,pool:PoolReservations,
    proof:&Proof,profile:&str)->Result<Admission>{
    evaluate_inner(config,scope_config,class_name,class,now_ms,host,broker_status,broker_received_at_ms,pool,proof,Some(profile))
}

#[allow(clippy::too_many_arguments)]
fn evaluate_inner(config:&Config,scope_config:&scope::Config,class_name:&str,class:&JobClass,
    now_ms:u64,host:&HostSample,broker_status:&[u8],broker_received_at_ms:u64,pool:PoolReservations,
    proof:&Proof,warm_profile:Option<&str>)->Result<Admission>{
    ensure!(config.valid(),"invalid scoped GPU admission configuration");
    scope_config.validate()?;
    scope::validate_class(class_name,class)?;
    ensure!(proof.verified_image==class.image && proof.verified_launcher_sha256==scope_config.launcher_sha256
        && proof.root_private && proof.model_cache_verified && proof.broker_config_verified
        && proof.verified_broker_headroom_mb>=MIN_BROKER_HEADROOM_MB
        && config.gpu_headroom_mb>=proof.verified_broker_headroom_mb
        && proof.existing_pressure_guard_ok,"missing trusted artifact, broker or pressure proof");
    ensure!(proof.inventory.complete && proof.inventory.unresolved_generations==0
        && proof.inventory.unresolved_containers==0,"unreconciled scoped startup inventory");
    let inventory_until=fresh(now_ms,proof.inventory.observed_at_ms,MAX_INVENTORY_AGE_MS)?;
    let host_until=fresh(now_ms,host.sampled_at_ms,MAX_SAMPLE_AGE_MS)?;
    let received_until=fresh(now_ms,broker_received_at_ms,MAX_SAMPLE_AGE_MS)?;
    ensure!(host.gpu.uuid==config.expected_gpu_uuid && host.gpu.total_mb>0
        && host.gpu.free_mb<=host.gpu.total_mb && valid_pct(host.gpu.util_pct)
        && host.gpu.util_pct<=config.max_gpu_util_pct,"physical CUDA mapping/headroom unavailable");
    ensure!(valid_pct(host.memory_psi_avg10) && host.memory_psi_avg10<=config.max_memory_psi_avg10
        && valid_pct(host.io_psi_avg10) && host.io_psi_avg10<=config.max_io_psi_avg10
        && host.swap_used_mb<=config.max_swap_used_mb,"host pressure exceeds scoped limits");
    ensure!(!broker_status.is_empty() && broker_status.len()<=MAX_STATUS_BYTES,"invalid broker status size");
    let broker:Status=serde_json::from_slice(broker_status)?;
    ensure!(broker.queue.is_empty(),"broker already has queued work");
    let scoped_registered=registered_scope_model(&broker.models)?;
    let total=number_floor(broker.gpu.total_mb)?;
    let broker_free=number_floor(broker.gpu.free_mb)?;
    ensure!(total>0 && broker.gpu.free_mb<=broker.gpu.total_mb
        && total.abs_diff(host.gpu.total_mb)<=MAX_TOTAL_MISMATCH_MB
        && total.abs_diff(host.gpu.total_mb)<=host.gpu.total_mb/100,
        "broker GPU total does not match the single observed device");
    let broker_sample=number_floor(broker.gpu.ts*1000.0)?;
    ensure!(broker_sample<=broker_received_at_ms,"broker sample after status receipt");
    let broker_until=fresh(now_ms,broker_sample,MAX_SAMPLE_AGE_MS)?;
    let mut seen=BTreeSet::new();
    let mut reserved=0u64;
    let warm_client=warm_profile.map(|p|format!("mesh-gigaam:{}",p.replace('-', "")));
    let warm_worker=warm_profile.map(|p|format!("mesh-job:{}",p.replace('-', "")));
    let mut resident=false;
    for lease in broker.active_leases {
        ensure!(!lease.lease_id.is_empty() && seen.insert(lease.lease_id)
            && !lease.model_id.is_empty() && !lease.client_id.is_empty()
            && matches!(lease.status.as_str(),"active"|"evicting")
            && matches!(lease.state.as_str(),"loading"|"loaded_idle"|"inference_active"|"unloading"),
            "invalid/duplicate or unknown broker reservation");
        let need=footprint(lease.footprint_mb)?;
        if lease.model_id==BROKER_MODEL {
            ensure!(scoped_registered && scoped_client(&lease.client_id) && need<=VRAM_MB,
                "scoped broker reservation exceeds or conflicts with exact model policy");
        }
        if warm_profile.is_some() && (warm_client.as_deref()==Some(lease.client_id.as_str())
            ||warm_worker.as_deref()==lease.worker_id.as_deref() && lease.worker_id.is_some()) {
            ensure!(!resident && warm_client.as_deref()==Some(lease.client_id.as_str())
                && warm_worker.as_deref()==lease.worker_id.as_deref()
                && lease.model_id==BROKER_MODEL && lease.status=="active" && lease.state=="loaded_idle",
                "warm scope broker lease not verified idle");
            resident=true;
        }
        reserved=reserved.checked_add(need).context("broker reservation overflow")?;
    }
    let broker_unreserved=total.min(host.gpu.total_mb).checked_sub(reserved)
        .context("broker reservations exceed physical GPU")?;
    ensure!(pool.unleased_vram_mb<=pool.reserved_vram_mb,"invalid pending Pool reservations");
    let mesh_free=pool.budget.vram_mb.checked_sub(pool.reserved_vram_mb).context("Mesh GPU budget exhausted")?;
    let actual_free=host.gpu.free_mb.min(broker_free).min(broker_unreserved)
        .checked_sub(pool.unleased_vram_mb).context("pending GPU reservations exceed headroom")?;
    let required=(if resident{0}else{VRAM_MB}).checked_add(config.gpu_headroom_mb).context("GPU headroom overflow")?;
    ensure!(mesh_free>=VRAM_MB && actual_free>=required,"insufficient scoped GigaAM VRAM");
    let mesh_ram=pool.budget.ram_mb.checked_sub(pool.reserved_ram_mb).context("Mesh RAM budget exhausted")?;
    let physical_ram=pool.reserved_ram_mb.checked_add(class.ram_mb)
        .and_then(|need|need.checked_add(config.min_ram_free_mb)).context("RAM headroom overflow")?;
    ensure!(mesh_ram>=class.ram_mb && host.ram_available_mb>=physical_ram,"insufficient scoped GigaAM RAM");
    Ok(Admission{gpu_uuid:host.gpu.uuid.clone(),available_vram_mb:actual_free.min(mesh_free),
        reserve_ram_mb:class.ram_mb,valid_until_ms:host_until.min(received_until).min(broker_until).min(inventory_until)})
}
