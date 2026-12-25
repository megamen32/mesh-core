//! Trusted host collector and atomic scoped Pool reservation.
//!
//! Not advertised or called from remote task handling. A real host-profile
//! source and the admitted-task/idle/pressure lifecycle attachment still need
//! integration. These boundaries are exercised with fake physical/Docker
//! runners and a private test broker, never with a live host.
use super::{now_ms,read_capped,Pool,Slot,container_name,scoped_receipts};
use crate::{scoped_gigaam as scope,scoped_gpu_admission as gpu,
    scoped_gigaam_supervisor::{unresolved_generation_count,verify_launcher_artifact,HostEffects,Supervisor}};
use anyhow::{ensure,Context,Result};
use std::{path::{Path,PathBuf},sync::Arc,time::Duration};
use tokio::runtime::Handle;

const MODEL_REVISION:&str="7655ad717f8122257385bb4b2f373db3697e8680";

/// Verified by the future trusted host provisioner, not deserializable from
/// task/peer data. The pinned broker status omits its config/physical UUID;
/// a runtime profile must separately attest those bindings and the approved
/// prepopulated model artifact. No default or self-attestation in config.
#[derive(Clone)]
struct RuntimeBinding {
    broker_port:u16,
    gpu_uuid:String,
    broker_headroom_mb:u64,
    cache_root:PathBuf,
    reviewed_model_revision:String,
}

#[derive(Clone)]
struct Profile {
    scope:scope::Config,
    gpu:gpu::Config,
    binding:RuntimeBinding,
}

impl Profile {
    fn verify_binding(&self)->Result<()> {
        self.scope.validate()?;
        ensure!(self.gpu.valid() && self.binding.broker_port==self.scope.broker_port
            && self.binding.gpu_uuid==self.gpu.expected_gpu_uuid
            && self.binding.broker_headroom_mb>=512
            && self.gpu.gpu_headroom_mb>=self.binding.broker_headroom_mb,
            "trusted broker binding differs from scope");
        ensure!(self.binding.reviewed_model_revision==MODEL_REVISION
            && self.binding.cache_root==self.scope.model_cache
            && self.scope.model_cache.canonicalize()?==self.scope.model_cache
            && self.scope.model_cache.is_dir(),"verified model cache binding missing");
        // Check only the metadata of the pinned revision/config entry. The
        // trusted provisioner must separately verify the full artifact, sealed
        // code cache and offline cold load; never scan model/user content.
        let snapshot=self.scope.model_cache.join("hub/models--ai-sage--GigaAM-v3/snapshots").join(MODEL_REVISION);
        let config=snapshot.join("config.json").canonicalize()?;
        ensure!(config.starts_with(&self.scope.model_cache) && config.is_file()
            && config.metadata()?.len()>0,"pinned model artifact unavailable");
        Ok(())
    }
}

/// Only the host effect implementation or isolated fixtures may supply this.
trait PhysicalRunner:Send+Sync {
    fn sample(&self)->Result<gpu::HostSample>;
    fn pressure_ok(&self,pool:&Pool)->bool;
}
struct LinuxRunner;
impl PhysicalRunner for LinuxRunner {
    fn sample(&self)->Result<gpu::HostSample>{
        use std::io::Read;
        ensure!(cfg!(target_os="linux"),"Linux CUDA physical data required");
        fn read(path:&Path)->Result<String>{
            let mut text=String::new();
            std::fs::File::open(path)?.take(64*1024+1).read_to_string(&mut text)?;
            ensure!(text.len()<=64*1024,"physical sample too large");
            Ok(text)
        }
        let timestamp=now_ms(); // oldest data, not collection completion
        let mem=read(Path::new("/proc/meminfo"))?;
        let memory=read(Path::new("/proc/pressure/memory"))?;
        let io=read(Path::new("/proc/pressure/io"))?;
        let nvidia=crate::load::output("/usr/bin/nvidia-smi",&[
            "--query-gpu=uuid,memory.total,memory.free,utilization.gpu",
            "--format=csv,noheader,nounits"]).context("physical single-CUDA probe unavailable")?;
        ensure!(now_ms().checked_sub(timestamp).is_some_and(|age|age<5000),"physical collection stale");
        gpu::parse_host_sample(timestamp,&mem,&memory,&io,&nvidia)
    }
    fn pressure_ok(&self,pool:&Pool)->bool {pool.pressure_guard.is_some() && pool.pressure_ok()}
}

fn guard_present<R:PhysicalRunner>(pool:&Pool,profile:&Profile,runner:&R)->Result<()>{
    let floor=pool.physical_admission_min_free_mb.context("existing physical admission must be configured")?;
    let guard=pool.pressure_guard.context("existing pressure guard must be configured")?;
    ensure!(guard.valid() && profile.gpu.min_ram_free_mb>=floor && profile.gpu.min_ram_free_mb>=guard.min_available_mb
        && runner.pressure_ok(pool),"existing pressure guard or RAM floor unavailable");
    Ok(())
}

/// Immutable one-shot observation captured through the host boundary.
struct Collected {
    profile:Profile,
    host:gpu::HostSample,
    broker:Vec<u8>,
    broker_received:u64,
    inventory_root_identity:(u64,u64),
    proof:gpu::Proof,
}

async fn collect<R:PhysicalRunner>(pool:&Arc<Pool>,profile:Profile,runner:Arc<R>)->Result<Collected>
where R:'static {
    profile.verify_binding()?;
    guard_present(pool,&profile,runner.as_ref())?;
    let class=pool.classes.get(scope::CLASS).context("exact scoped class absent")?;
    scope::validate_class(scope::CLASS,class)?;
    verify_launcher_artifact(&profile.scope.launcher,&profile.scope.launcher_sha256)?;
    // Existing local Docker inspect only, no pull/build/permission changes.
    let inspected=tokio::time::timeout(Duration::from_secs(5),tokio::process::Command::new(&pool.docker)
        .args(["image","inspect","--format","{{.Id}}",&class.image]).kill_on_drop(true).output()).await??;
    ensure!(inspected.status.success() && inspected.stdout.len()<=256
        && std::str::from_utf8(&inspected.stdout)?.trim()==class.image,"pinned local worker image not verified");
    let inventory_start=now_ms();
    let inventory=scoped_receipts::startup_inventory(pool,&profile.scope.state_root).await?;
    ensure!(inventory.clear(),"unreconciled scope startup inventory");
    let host=tokio::task::spawn_blocking(move||runner.sample()).await??;
    let response=pool.http.get(format!("http://127.0.0.1:{}/v1/status",profile.scope.broker_port))
        .timeout(Duration::from_secs(3)).send().await?;
    ensure!(response.status().is_success(),"loopback broker status unavailable");
    let broker=read_capped(response,1024*1024).await?;
    let broker_received=now_ms();
    let proof=gpu::Proof{verified_image:class.image.clone(),
        verified_launcher_sha256:profile.scope.launcher_sha256.clone(),
        root_private:true,model_cache_verified:true,broker_config_verified:true,
        verified_broker_headroom_mb:profile.binding.broker_headroom_mb,
        existing_pressure_guard_ok:true,
        inventory:gpu::InventoryProof{observed_at_ms:inventory_start,complete:true,
            unresolved_generations:inventory.generations,unresolved_containers:inventory.containers}};
    Ok(Collected{profile,host,broker,broker_received,inventory_root_identity:inventory.root_identity,proof})
}

pub(super) struct Reserved {
    plan:scope::Plan,
    name:String,
    receipts:scoped_receipts::Adapter,
}

impl Reserved {
    pub(super) fn into_runtime(self,pool:&Arc<Pool>)->Result<Arc<super::scoped_runtime::Runtime>>{
        let (supervisor,effects)=self.into_supervisor()?;
        super::scoped_runtime::Runtime::attach(pool,supervisor,effects)
    }

    #[cfg(test)]
    pub(super) fn fixture(plan:scope::Plan,name:String,receipts:scoped_receipts::Adapter)->Self{
        Self{plan,name,receipts}
    }

    /// Transfer to the existing scoped supervisor. Future admitted-task
    /// integration must retain these until successful ordered retirement.
    fn into_supervisor(self)->Result<(Supervisor<HostEffects<scoped_receipts::Adapter>>,HostEffects<scoped_receipts::Adapter>)>{
        let supervisor=Supervisor::new(self.plan,self.name)?;
        let effects=HostEffects::new(self.receipts,Duration::from_secs(30),Duration::from_secs(5))?;
        Ok((supervisor,effects))
    }
}

/// Admission consumes the observation, rechecks the host pressure guard and
/// latest local Pool reservations under its one mutex, creates exactly one
/// reserved busy slot AND binds the scope-profile receipt atomically.
/// No remote request data and no generic CPU admission changes.
fn reserve<R:PhysicalRunner>(pool:&Arc<Pool>,observed:Collected,runner:&R,runtime:Handle)->Result<Reserved>{
    let mut state=pool.state.lock().unwrap();
    guard_present(pool,&observed.profile,runner)?;
    ensure!(state.scoped.is_empty() && !state.slots.iter().any(|s|s.class==scope::CLASS),
        "GigaAM scoped generation already reserved or unresolved");
    let (root_identity,unresolved)=unresolved_generation_count(&observed.profile.scope.state_root)?;
    ensure!(root_identity==observed.inventory_root_identity && unresolved==0,
        "scope generation inventory changed since collection");
    let class=pool.classes.get(scope::CLASS).context("exact scoped class absent")?;
    let (reserved_vram_mb,reserved_ram_mb)=state.slots.iter().try_fold((0u64,0u64),|(v,r),slot|
        Some((v.checked_add(slot.vram_mb)?,r.checked_add(slot.ram_mb)?)))
        .context("Pool reservation accounting overflow")?;
    // Conservatively count all other GPU slots as unleased until a trusted
    // broker ownership receipt is available; never assume overlap.
    let usage=gpu::PoolReservations{budget:pool.budget,reserved_vram_mb,reserved_ram_mb,
        unleased_vram_mb:reserved_vram_mb};
    let now=now_ms();
    let admission=gpu::evaluate(&observed.profile.gpu,&observed.profile.scope,scope::CLASS,class,now,
        &observed.host,&observed.broker,observed.broker_received,usage,&observed.proof)?;
    ensure!(admission.valid_until_ms()>now,"GPU admission expired");
    let mut random=[0u8;16];getrandom::fill(&mut random)?;
    let plan=scope::Plan::new(&observed.profile.scope,scope::CLASS,class,random,scope::Evidence{
        verified_local_image:true,trusted_launcher:true,scope_root_private:true,physical_admission:true,
        pressure_ok:true,broker_admission:true,orphan_inventory_complete:true,unresolved_orphans:0})?;
    state.serial=state.serial.checked_add(1).context("slot serial exhausted")?;
    let name=container_name(scope::CLASS,state.serial);
    ensure!(!state.slots.iter().any(|s|s.name==name) && !state.scoped.contains_key(&name),
        "scoped slot name collision");
    ensure!(admission.valid_until_ms()>now_ms(),"GPU admission expired before reservation");
    let profile=plan.profile().to_owned();
    state.slots.push(Slot{class:scope::CLASS.into(),name:name.clone(),vram_mb:admission.reserve_vram_mb(),
        ram_mb:admission.reserve_ram_mb(),busy:1,last_used_ms:now,port:None,removing:false});
    state.scoped.insert(name.clone(),scoped_receipts::Record::new(&profile));
    drop(state);
    // If transfer fails, do not drop an ambiguously owned reservation.
    let receipts=scoped_receipts::Adapter::for_reserved(pool.clone(),runtime,name.clone(),&plan)?;
    Ok(Reserved{plan,name,receipts})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::container::{Budget,Invoke,JobClass,PressureGuard};
    use sha2::{Digest,Sha256};
    use std::{collections::BTreeMap,fs,os::unix::fs::PermissionsExt,
        sync::atomic::{AtomicBool,Ordering}};
    use tokio::{io::{AsyncReadExt,AsyncWriteExt},net::TcpListener};

    struct FixtureRunner { healthy:AtomicBool }
    impl PhysicalRunner for FixtureRunner {
        fn sample(&self)->Result<gpu::HostSample>{
            gpu::parse_host_sample(now_ms(),"MemAvailable: 16777216 kB\nSwapTotal: 8388608 kB\nSwapFree: 8388608 kB\n",
                "full avg10=0.2 avg60=0.3 avg300=0.4 total=10\n",
                "full avg10=0.2 avg60=0.3 avg300=0.4 total=10\n","GPU-fixture, 12288, 9500, 5\n")
        }
        fn pressure_ok(&self,_:&Pool)->bool {self.healthy.load(Ordering::SeqCst)}
    }
    fn fixture_class()->JobClass{
        JobClass{image:format!("sha256:{}","b".repeat(64)),invoke:Invoke::Http{port:9000,path:"/mesh/gigaam".into(),
            content_type:"application/json".into(),health_path:Some("/health".into()),args:vec!["mesh-provider".into(),"--port".into(),"9000".into()]},
            vram_mb:2000,ram_mb:4096,idle_unload_s:120,concurrency:1,max_queue:16,startup_s:300,
            docker_args:vec![],env:BTreeMap::new()}
    }
    struct Fixture {
        _dir:tempfile::TempDir,pool:Arc<Pool>,profile:Profile,runner:Arc<FixtureRunner>,
        stale:Arc<AtomicBool>,broker:tokio::task::JoinHandle<()>,called:PathBuf,
    }
    impl Drop for Fixture { fn drop(&mut self){self.broker.abort();} }
    async fn fixture()->Fixture {
        let dir=tempfile::Builder::new().prefix("mg-admit-").tempdir_in("/tmp").unwrap();
        let root=dir.path().canonicalize().unwrap();
        let scope_root=root.join("scope");fs::create_dir(&scope_root).unwrap();
        fs::set_permissions(&scope_root,fs::Permissions::from_mode(0o700)).unwrap();
        let launcher=root.join("gigaam-scope");
        let bytes=b"#!/bin/sh\nexit 1\n";
        fs::write(&launcher,bytes).unwrap();
        fs::set_permissions(&launcher,fs::Permissions::from_mode(0o700)).unwrap();
        let cache=root.join("gigaam-cache");
        let snapshot=cache.join("hub/models--ai-sage--GigaAM-v3/snapshots").join(MODEL_REVISION);
        fs::create_dir_all(&snapshot).unwrap();fs::write(snapshot.join("config.json"),"{}").unwrap();
        let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();
        let broker_port=listener.local_addr().unwrap().port();
        let stale=Arc::new(AtomicBool::new(false));
        let stale_in=stale.clone();
        let broker=tokio::spawn(async move {
            loop {
                let (mut stream,_)=listener.accept().await.unwrap();
                let mut bytes=vec![];let mut chunk=[0;256];
                while !bytes.windows(4).any(|w|w==b"\r\n\r\n") {
                    let n=stream.read(&mut chunk).await.unwrap();if n==0{break}
                    bytes.extend_from_slice(&chunk[..n]);assert!(bytes.len()<8192);
                }
                assert!(bytes.starts_with(b"GET /v1/status "));
                let ts=(now_ms()-if stale_in.load(Ordering::SeqCst){10_000}else{5}) as f64/1000.0;
                let body=serde_json::to_vec(&serde_json::json!({"gpu":{"total_mb":12288,"free_mb":9000,"ts":ts},
                    "active_leases":[],"queue":[],"models":{}})).unwrap();
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await.unwrap();
                stream.write_all(&body).await.unwrap();
            }
        });
        let class=fixture_class();
        let docker=root.join("docker");
        let called=root.join("unexpected-docker");
        fs::write(&docker,format!("#!/bin/sh\ncase \"$1\" in image) echo {};; ps) exit 0;; *) touch '{}'; exit 1;; esac\n",class.image,called.display())).unwrap();
        fs::set_permissions(&docker,fs::Permissions::from_mode(0o700)).unwrap();
        let mut pool=Pool::with_physical_admission(BTreeMap::from([(scope::CLASS.into(),class)]),
            Budget{vram_mb:8000,ram_mb:16384},docker.to_str().unwrap().into(),2048);
        Pool::set_pressure_guard(&mut pool,PressureGuard{min_available_mb:2048,max_swap_used_mb:8192,
            max_memory_psi_avg10:2.0,interval_ms:100,max_io_psi_avg10:Some(2.0),max_swapout_pages_per_interval:None}).unwrap();
        let profile=Profile{scope:scope::Config{launcher,launcher_sha256:data_encoding::HEXLOWER.encode(&Sha256::digest(bytes)),
            state_root:scope_root,broker_port,model_cache:cache.clone(),cpu_limit:3},
            gpu:gpu::Config{expected_gpu_uuid:"GPU-fixture".into(),min_ram_free_mb:2048,gpu_headroom_mb:512,
                max_gpu_util_pct:80.,max_memory_psi_avg10:2.,max_io_psi_avg10:2.,max_swap_used_mb:8192},
            binding:RuntimeBinding{broker_port,gpu_uuid:"GPU-fixture".into(),broker_headroom_mb:512,
                cache_root:cache,reviewed_model_revision:MODEL_REVISION.into()}};
        Fixture{_dir:dir,pool,profile,runner:Arc::new(FixtureRunner{healthy:AtomicBool::new(true)}),
            stale,broker,called}
    }

    #[tokio::test]
    async fn independently_collected_observations_reserve_only_one_scope_atomically() {
        let f=fixture().await;
        let (one,two)=tokio::join!(
            collect(&f.pool,f.profile.clone(),f.runner.clone()),
            collect(&f.pool,f.profile.clone(),f.runner.clone()));
        let runtime=Handle::current();
        let (one,two)=std::thread::scope(|s|{
            let h=runtime.clone(); let p=f.pool.clone();let r=f.runner.clone();
            let first=s.spawn(move||reserve(&p,one.unwrap(),r.as_ref(),h));
            let h=runtime.clone(); let p=f.pool.clone();let r=f.runner.clone();
            let second=s.spawn(move||reserve(&p,two.unwrap(),r.as_ref(),h));
            (first.join().unwrap(),second.join().unwrap())
        });
        let reserved=match(one,two){(Ok(a),Err(_))|(Err(_),Ok(a))=>a,_=>panic!("expected one scope reservation")};
        {
            let state=f.pool.state.lock().unwrap();
            assert_eq!(state.slots.len(),1);assert_eq!(state.scoped.len(),1);
            assert_eq!(state.slots[0].vram_mb,2000);assert_eq!(state.slots[0].ram_mb,4096);
            assert!(state.slots[0].busy==1 && state.slots[0].port.is_none());
        }
        let _runtime=reserved.into_runtime(&f.pool).unwrap();
        assert_eq!(f.pool.state.lock().unwrap().scoped_runtimes.len(),1);
        // No live class advertisement nor a bypassing run/Docker startup.
        assert!(!f.pool.provisionable_classes().contains(&scope::CLASS.into()));
        assert!(f.pool.run(scope::CLASS,b"not executed").await.is_err());
        assert!(!f.called.exists());
    }

    #[tokio::test]
    async fn stale_broker_or_changed_pressure_cannot_reserve() {
        let f=fixture().await;
        f.stale.store(true,Ordering::SeqCst);
        let stale=collect(&f.pool,f.profile.clone(),f.runner.clone()).await.unwrap();
        assert!(reserve(&f.pool,stale,f.runner.as_ref(),Handle::current()).is_err());
        assert!(f.pool.state.lock().unwrap().slots.is_empty());
        f.stale.store(false,Ordering::SeqCst);
        let observed=collect(&f.pool,f.profile.clone(),f.runner.clone()).await.unwrap();
        f.runner.healthy.store(false,Ordering::SeqCst);
        assert!(reserve(&f.pool,observed,f.runner.as_ref(),Handle::current()).is_err());
        assert!(f.pool.state.lock().unwrap().slots.is_empty() && !f.called.exists());
    }

    #[tokio::test]
    async fn mismatched_broker_binding_or_stale_scope_prevents_collection() {
        let f=fixture().await;
        let mut wrong=f.profile.clone();wrong.binding.gpu_uuid="GPU-foreign".into();
        assert!(collect(&f.pool,wrong,f.runner.clone()).await.is_err());
        let stale=f.profile.scope.state_root.join("old-generation");fs::create_dir(&stale).unwrap();
        assert!(collect(&f.pool,f.profile.clone(),f.runner.clone()).await.is_err());
        assert!(stale.exists() && f.pool.state.lock().unwrap().slots.is_empty());
        assert!(!f.called.exists());
    }
    #[tokio::test]
    async fn scope_artifact_appearing_after_collection_blocks_atomic_reservation() {
        let f=fixture().await;
        let observed=collect(&f.pool,f.profile.clone(),f.runner.clone()).await.unwrap();
        let stale=f.profile.scope.state_root.join("unreconciled-generation");
        fs::create_dir(&stale).unwrap();
        assert!(reserve(&f.pool,observed,f.runner.as_ref(),Handle::current()).is_err());
        assert!(stale.exists() && f.pool.state.lock().unwrap().slots.is_empty());
    }
    #[tokio::test]
    async fn pool_capacity_changes_after_collection_are_rechecked_atomically() {
        let f=fixture().await;
        let observed=collect(&f.pool,f.profile.clone(),f.runner.clone()).await.unwrap();
        f.pool.state.lock().unwrap().slots.push(Slot{class:"other".into(),name:"other-slot".into(),
            vram_mb:0,ram_mb:14000,busy:1,last_used_ms:now_ms(),port:None,removing:false});
        assert!(reserve(&f.pool,observed,f.runner.as_ref(),Handle::current()).is_err());
        let state=f.pool.state.lock().unwrap();
        assert_eq!(state.slots.len(),1);assert!(state.scoped.is_empty());
    }

    #[tokio::test]
    async fn wrong_local_image_digest_prevents_scope_collection() {
        let f=fixture().await;
        fs::write(&f.pool.docker,format!("#!/bin/sh\ncase \"$1\" in image) echo sha256:{};; ps) exit 0;; *) exit 1;; esac\n","c".repeat(64))).unwrap();
        assert!(collect(&f.pool,f.profile.clone(),f.runner.clone()).await.is_err());
        assert!(f.pool.state.lock().unwrap().slots.is_empty());
    }
}
