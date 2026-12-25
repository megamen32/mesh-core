//! Trusted host collector and atomic scoped Pool reservation.
//!
//! Opt-in operator profile, fresh exact eligibility, and scheduler dispatch.
//! These boundaries are exercised with fake physical/Docker runners and
//! a private test broker, never with a live host.
use super::{now_ms,read_capped,Pool,Slot,container_name,scoped_receipts};
use crate::{scoped_gigaam as scope,scoped_gpu_admission as gpu,
    scoped_gigaam_supervisor::{unresolved_generation_count_except,verify_launcher_artifact,HostEffects,Supervisor}};
use anyhow::{ensure,Context,Result};
use serde::Deserialize;
use sha2::{Digest,Sha256};
use std::{path::{Path,PathBuf},sync::{Arc,Mutex},time::Duration};
use tokio::runtime::Handle;

const MODEL_REVISION:&str="7655ad717f8122257385bb4b2f373db3697e8680";

/// Verified by the trusted host provisioner, not deserializable from
/// task/peer data. The pinned broker status omits its config/physical UUID;
/// a runtime profile must separately attest those bindings and the approved
/// prepopulated model artifact. No default or self-attestation in config.
#[derive(Clone,Deserialize)]
#[serde(deny_unknown_fields)]
struct RuntimeBinding {
    broker_port:u16,
    gpu_uuid:String,
    broker_headroom_mb:u64,
    cache_root:PathBuf,
    reviewed_model_revision:String,
    #[serde(default)]
    cache_manifest_sha256:Option<String>,
}

#[derive(Clone)]
struct Profile {
    scope:scope::Config,
    gpu:gpu::Config,
    binding:RuntimeBinding,
    image:String,
    source:Option<ProfileRef>,
}

#[derive(Clone,Debug)]
struct ProfileRef { path:PathBuf, sha256:String }

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OperatorProfile {
    schema:u8,class:String,model:String,broker_model:String,image:String,
    scope:scope::Config,gpu:gpu::Config,binding:RuntimeBinding,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CacheManifest { model_id:String,revision:String,config_sha256:String,verified_offline:bool }

fn digest_ok(bytes:&[u8],expected:&str)->bool{
    expected.len()==64 && data_encoding::HEXLOWER.encode(&Sha256::digest(bytes))==expected
}
fn read_small(path:&Path,max:usize)->Result<Vec<u8>>{
    use std::{io::Read,os::unix::fs::OpenOptionsExt};
    let mut f=std::fs::OpenOptions::new().read(true).custom_flags(libc::O_NOFOLLOW).open(path)?;
    let mut data=vec![];(&mut f).take(max as u64+1).read_to_end(&mut data)?;
    ensure!(data.len()<=max,"scoped artifact too large");
    Ok(data)
}
impl ProfileRef {
    fn from_env()->Result<Option<Self>>{
        match (std::env::var_os("MESH_GIGAAM_PROFILE"),std::env::var("MESH_GIGAAM_PROFILE_SHA256").ok()){
            (None,None)=>Ok(None),
            (Some(path),Some(sha256))=>Ok(Some(Self{path:PathBuf::from(path),sha256})),
            _=>anyhow::bail!("incomplete scoped operator profile reference"),
        }
    }
    fn verified_bytes(&self)->Result<Vec<u8>>{
        use std::os::unix::fs::MetadataExt;
        let uid=unsafe{libc::geteuid()};
        ensure!(self.path.is_absolute() && self.path.canonicalize()?==self.path,"operator profile path untrusted");
        let meta=std::fs::symlink_metadata(&self.path)?;
        ensure!(meta.is_file() && (meta.uid()==uid || meta.uid()==0) && meta.mode()&0o7777==0o600,
            "operator profile must be owner-private");
        for dir in self.path.ancestors().skip(1){
            let m=std::fs::symlink_metadata(dir)?;
            ensure!(m.is_dir() && (m.uid()==uid || m.uid()==0)
                && (m.mode()&0o022==0 || (m.uid()==0 && m.mode()&0o1000!=0)),
                "operator profile parent untrusted");
        }
        let data=read_small(&self.path,64*1024)?;
        ensure!(digest_ok(&data,&self.sha256),"operator profile digest mismatch");
        Ok(data)
    }
    fn load(&self,class:&super::JobClass)->Result<Profile>{
        let data=self.verified_bytes()?;
        let file:OperatorProfile=serde_json::from_slice(&data)?;
        ensure!(file.schema==1 && file.class==scope::CLASS && file.model=="gigaam-v3"
            && file.broker_model=="mesh-job-gigaam-v3" && file.image==class.image,
            "operator profile class/model/image mismatch");
        scope::validate_class(scope::CLASS,class)?;
        let profile=Profile{scope:file.scope,gpu:file.gpu,binding:file.binding,image:file.image,source:Some(self.clone())};
        profile.verify_binding()?;
        Ok(profile)
    }
}

impl Profile {
    fn verify_binding(&self)->Result<()> {
        self.scope.validate()?;
        if let Some(source)=&self.source{source.verified_bytes()?;}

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
        if self.source.is_some(){
            let path=self.scope.model_cache.join("mesh-gigaam-reviewed.json");
            let manifest=read_small(&path,64*1024)?;
            ensure!(self.binding.cache_manifest_sha256.as_deref().is_some_and(|hash|digest_ok(&manifest,hash)),
                "reviewed offline cache manifest missing or changed");
            let manifest:CacheManifest=serde_json::from_slice(&manifest)?;
            ensure!(manifest.model_id=="ai-sage/GigaAM-v3" && manifest.revision==MODEL_REVISION
                && manifest.verified_offline && digest_ok(&read_small(&config,1024*1024)?,&manifest.config_sha256),
                "reviewed model config attestation mismatch");
        }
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

fn guard_present<R:PhysicalRunner+?Sized>(pool:&Pool,profile:&Profile,runner:&R)->Result<()>{
    let floor=pool.physical_admission_min_free_mb.context("existing physical admission must be configured")?;
    let guard=pool.pressure_guard.context("existing pressure guard must be configured")?;
    ensure!(guard.valid() && profile.gpu.min_ram_free_mb>=floor && profile.gpu.min_ram_free_mb>=guard.min_available_mb
        && runner.pressure_ok(pool),"existing pressure guard or RAM floor unavailable");
    Ok(())
}

/// Immutable one-shot observation captured through the host boundary.
#[derive(Clone,Debug,PartialEq,Eq)]
enum Choice{Cold,Warm{name:String,profile:String}}
struct Collected {
    profile:Profile,
    choice:Choice,
    host:gpu::HostSample,
    broker:Vec<u8>,
    broker_received:u64,
    inventory_root_identity:(u64,u64),
    proof:gpu::Proof,
}

async fn collect<R:PhysicalRunner+?Sized>(pool:&Arc<Pool>,profile:Profile,runner:Arc<R>)->Result<Collected>
where R:'static {
    collect_choice(pool,profile,runner,Choice::Cold).await
}
async fn collect_choice<R:PhysicalRunner+?Sized>(pool:&Arc<Pool>,profile:Profile,runner:Arc<R>,choice:Choice)->Result<Collected>
where R:'static {
    profile.verify_binding()?;
    guard_present(pool,&profile,runner.as_ref())?;
    let class=pool.classes.get(scope::CLASS).context("exact scoped class absent")?;
    ensure!(class.image==profile.image,"operator image differs from exact class");
    scope::validate_class(scope::CLASS,class)?;
    verify_launcher_artifact(&profile.scope.launcher,&profile.scope.launcher_sha256)?;
    // Existing local Docker inspect only, no pull/build/permission changes.
    let inspected=tokio::time::timeout(Duration::from_secs(5),tokio::process::Command::new(&pool.docker)
        .args(["image","inspect","--format","{{.Id}}",&class.image]).kill_on_drop(true).output()).await??;
    ensure!(inspected.status.success() && inspected.stdout.len()<=256
        && std::str::from_utf8(&inspected.stdout)?.trim()==class.image,"pinned local worker image not verified");
    let inventory_start=now_ms();
    let inventory=match &choice{
        Choice::Cold=>scoped_receipts::startup_inventory(pool,&profile.scope.state_root).await?,
        Choice::Warm{name,profile:id}=>{
            let runtime=pool.state.lock().unwrap().scoped_runtimes.get(name).cloned().context("warm runtime absent")?;
            runtime.verify_idle().await?;
            scoped_receipts::warm_inventory(pool,&profile.scope.state_root,name,id).await?
        },
    };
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
    Ok(Collected{profile,choice,host,broker,broker_received,inventory_root_identity:inventory.root_identity,proof})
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
fn evaluate_current<R:PhysicalRunner+?Sized>(pool:&Pool,state:&super::State,observed:&Collected,runner:&R)->Result<gpu::Admission>{
    guard_present(pool,&observed.profile,runner)?;
    let class=pool.classes.get(scope::CLASS).context("exact scoped class absent")?;
    let excluded=match &observed.choice{
        Choice::Cold=>{
            ensure!(state.scoped.is_empty() && !state.slots.iter().any(|s|s.class==scope::CLASS),
                "GigaAM scoped generation already reserved or unresolved");
            None
        }
        Choice::Warm{name,profile}=>{
            let slot=state.slots.iter().find(|s|s.name==*name).context("warm scope slot missing")?;
            let record=state.scoped.get(name).context("warm scope receipt missing")?;
            ensure!(state.scoped.len()==1 && record.profile==*profile && !record.docker_gone
                && slot.class==scope::CLASS && slot.busy==0 && !slot.removing && slot.port.is_some()
                && state.scoped_runtimes.get(name).and_then(|r|r.idle_profile()).as_ref()==Some(&(name.clone(),profile.clone()))
                && !state.live.contains(name),"warm scope no longer verified idle");
            Some((name.as_str(),profile.as_str()))
        }
    };
    let (root_identity,unresolved)=unresolved_generation_count_except(&observed.profile.scope.state_root,excluded.map(|(_,p)|p))?;
    ensure!(root_identity==observed.inventory_root_identity && unresolved==0,
        "scope generation inventory changed since collection");
    let (reserved_vram_mb,reserved_ram_mb)=state.slots.iter().filter(|s|excluded.is_none_or(|(name,_)|s.name!=name))
        .try_fold((0u64,0u64),|(v,r),slot|Some((v.checked_add(slot.vram_mb)?,r.checked_add(slot.ram_mb)?)))
        .context("Pool reservation accounting overflow")?;
    let usage=gpu::PoolReservations{budget:pool.budget,reserved_vram_mb,reserved_ram_mb,unleased_vram_mb:reserved_vram_mb};
    let now=now_ms();
    let result=if let Some((_,profile))=excluded{
        gpu::evaluate_warm(&observed.profile.gpu,&observed.profile.scope,scope::CLASS,class,now,
            &observed.host,&observed.broker,observed.broker_received,usage,&observed.proof,profile)?
    }else{
        gpu::evaluate(&observed.profile.gpu,&observed.profile.scope,scope::CLASS,class,now,
            &observed.host,&observed.broker,observed.broker_received,usage,&observed.proof)?
    };
    ensure!(result.valid_until_ms()>now,"GPU admission expired");
    Ok(result)
}

fn reserve<R:PhysicalRunner+?Sized>(pool:&Arc<Pool>,observed:Collected,runner:&R,runtime:Handle)->Result<Reserved>{
    ensure!(observed.choice==Choice::Cold,"not a cold scoped admission");
    let mut state=pool.state.lock().unwrap();
    let admission=evaluate_current(pool,&state,&observed,runner)?;
    let class=pool.classes.get(scope::CLASS).context("exact scoped class absent")?;
    let now=now_ms();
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
    let receipts=scoped_receipts::Adapter::from_atomic_reservation(pool.clone(),runtime,name.clone(),&plan);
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
    pub(super) fn fixture_class()->JobClass{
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
                cache_root:cache,reviewed_model_revision:MODEL_REVISION.into(),cache_manifest_sha256:None},
            image:fixture_class().image,source:None};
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

/// Explicit scoped pre-admission rejection: no worker task or reservation
/// was admitted by this call. Legacy transport may conservatively report
/// unknown; never classify an error after slot claim as retryable.
#[derive(Debug)]
pub(super) struct Unavailable;
impl std::fmt::Display for Unavailable{
    fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result{write!(f,"scoped GigaAM pre-admission unavailable")}
}
impl std::error::Error for Unavailable{}

#[derive(Clone)]
struct Eligibility {
    choice:Choice,
    valid_until:u64,
    slots:Vec<Slot>,
    live:std::collections::BTreeSet<String>,
    scoped_count:usize,
    runtime_count:usize,
}

pub(super) struct Controller {
    profile:Profile,
    runner:Arc<dyn PhysicalRunner>,
    eligible:Mutex<Option<Eligibility>>,
    refreshing:tokio::sync::Mutex<()>,
}

fn choose(pool:&Pool)->Result<Choice>{
    let state=pool.state.lock().unwrap();
    if state.scoped.is_empty() && !state.slots.iter().any(|s|s.class==scope::CLASS) {
        return Ok(Choice::Cold)
    }
    ensure!(state.scoped.len()==1 && state.scoped_runtimes.len()==1,"unresolved scoped reservation");
    let (name,runtime)=state.scoped_runtimes.iter().next().context("scope runtime missing")?;
    let (owned,profile)=runtime.idle_profile().context("scope runtime unavailable")?;
    let slot=state.slots.iter().find(|s|s.name==*name).context("scope slot missing")?;
    let record=state.scoped.get(name).context("scope receipt missing")?;
    ensure!(&owned==name && record.profile==profile && !record.docker_gone && slot.class==scope::CLASS
        && slot.busy==0 && slot.port.is_some() && !slot.removing && !state.live.contains(name),
        "scope not idle and owned");
    Ok(Choice::Warm{name:name.clone(),profile})
}

impl Controller{
    /// Actual startup opt-in reads only the pinned private operator reference.
    /// Invalid or incomplete references leave the exact class unavailable.
    pub(super) fn from_operator_env(pool:&Pool)->Result<Option<Arc<Self>>>{
        let Some(reference)=ProfileRef::from_env()? else{return Ok(None)};
        let class=pool.classes.get(scope::CLASS).context("operator scoped class absent")?;
        let profile=reference.load(class)?;
        ensure!(pool.physical_admission_min_free_mb.is_some() && pool.pressure_guard.is_some(),
            "scoped operator profile requires existing physical pressure guard");
        Ok(Some(Arc::new(Self{profile,runner:Arc::new(LinuxRunner),eligible:Mutex::new(None),
            refreshing:tokio::sync::Mutex::new(())})))
    }

    /// The existing gossip loop remains synchronous and sees only a fresh
    /// cached host proof whose exact Pool state has not changed.
    pub(super) fn eligible_now(&self,pool:&Pool,warm_only:bool)->bool{
        let Some(e)=self.eligible.lock().unwrap().clone() else{return false};
        if e.valid_until<=now_ms() || !self.runner.pressure_ok(pool) || warm_only && e.choice==Choice::Cold{return false}
        // Revoking the pinned private operator profile immediately suppresses
        // advertisement, even inside the resource sample's short lifetime.
        if self.profile.source.as_ref().is_some_and(|source|source.verified_bytes().is_err()){return false}
        let state=pool.state.lock().unwrap();
        state.slots==e.slots && state.live==e.live && state.scoped.len()==e.scoped_count
            && state.scoped_runtimes.len()==e.runtime_count
    }

    async fn refresh(&self,pool:&Arc<Pool>)->Result<()>{
        let Ok(_guard)=self.refreshing.try_lock() else{return Ok(())};
        let result:Result<Eligibility>=async{
            let choice=choose(pool)?;
            let observed=collect_choice(pool,self.profile.clone(),self.runner.clone(),choice.clone()).await?;
            let state=pool.state.lock().unwrap();
            let admission=evaluate_current(pool,&state,&observed,self.runner.as_ref())?;
            Ok(Eligibility{choice,valid_until:admission.valid_until_ms(),slots:state.slots.clone(),
                live:state.live.clone(),scoped_count:state.scoped.len(),runtime_count:state.scoped_runtimes.len()})
        }.await;
        // Do not flicker off a still-fresh previous proof merely because a
        // bounded refresh is in flight. Failure clears it, expiry and exact
        // Pool state are still checked on each read.
        match result{
            Ok(snapshot)=>{*self.eligible.lock().unwrap()=Some(snapshot);Ok(())}
            Err(error)=>{*self.eligible.lock().unwrap()=None;Err(error)}
        }
    }

    /// Exact host-local background proof refresh; no job/lease/container is
    /// created by discovery. Weak Pool ownership prevents a service cycle.
    pub(super) fn start_refresh_loop(pool:&Arc<Pool>,controller:&Arc<Self>){
        let Ok(runtime)=Handle::try_current() else{return};
        let pool=Arc::downgrade(pool);let controller=Arc::downgrade(controller);
        runtime.spawn(async move{
            loop{
                let Some(pool)=pool.upgrade() else{break};
                let Some(controller)=controller.upgrade() else{break};
                let _=controller.refresh(&pool).await;
                drop(controller);drop(pool);
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });
    }

    pub(super) async fn dispatch(&self,pool:&Arc<Pool>,input:&[u8],warm_only:bool)->Result<Vec<u8>>{
        self.dispatch_with_budget(pool,input,warm_only,Duration::from_secs(115)).await
    }

    async fn dispatch_with_budget(&self,pool:&Arc<Pool>,input:&[u8],warm_only:bool,budget:Duration)->Result<Vec<u8>>{
        let started=tokio::time::Instant::now();
        // Existing outer worker deadline still bounds caller waiting. Once
        // admitted, the owned runtime must retain an uncertain request even
        // if that caller leaves. Exact cross-node pre-admission rejection and
        // deadline negotiation are deferred until coordinator wire rebase.
        let choice=choose(pool).map_err(|_|Unavailable)?;
        if warm_only && choice==Choice::Cold{return Err(Unavailable.into())}
        let observed=collect_choice(pool,self.profile.clone(),self.runner.clone(),choice.clone()).await
            .map_err(|_|Unavailable)?;
        let remaining=budget.saturating_sub(started.elapsed());
        if remaining.is_zero(){return Err(Unavailable.into())}
        let warm=choice!=Choice::Cold;
        let runtime=match choice {
            Choice::Cold=>{
                // Reservation errors are pre-admission only; the function
                // never returns Err after inserting the slot and receipt.
                let reserved=reserve(pool,observed,self.runner.as_ref(),Handle::current()).map_err(|_|Unavailable)?;
                reserved.into_runtime(pool)?
            }
            Choice::Warm{..}=>claim_warm(pool,observed,self.runner.as_ref()).map_err(|_|Unavailable)?,
        };
        *self.eligible.lock().unwrap()=None;
        // From this point errors are uncertain, not safe cross-node retries.
        runtime.run_claimed(input.to_vec(),remaining,warm).await
    }
}

fn claim_warm<R:PhysicalRunner+?Sized>(pool:&Arc<Pool>,observed:Collected,runner:&R)->Result<Arc<super::scoped_runtime::Runtime>>{
    let Choice::Warm{name,..}=&observed.choice else{anyhow::bail!("not a warm scoped observation")};
    let mut state=pool.state.lock().unwrap();
    let admission=evaluate_current(pool,&state,&observed,runner)?;
    ensure!(admission.valid_until_ms()>now_ms(),"warm admission expired");
    let runtime=state.scoped_runtimes.get(name).context("warm runtime missing")?.clone();
    let slot=state.slots.iter_mut().find(|s|s.name==*name).context("warm slot missing")?;
    ensure!(slot.busy==0 && !slot.removing && slot.port.is_some(),"warm slot claim unavailable");
    slot.busy=1;
    Ok(runtime)
}

#[cfg(test)]
mod scheduler_tests {
    use super::*;
    use crate::container::{Budget,PressureGuard};
    use std::{collections::BTreeMap,fs,os::unix::fs::PermissionsExt,
        sync::atomic::{AtomicBool,AtomicUsize,Ordering}};
    use tokio::{io::{AsyncReadExt,AsyncWriteExt},net::{TcpListener,TcpStream}};
    const LAUNCHER:&str=include_str!("../../tests/fixtures/gigaam_scope_fake.py");
    const CONTAINER_ID:&str="1111111111111111111111111111111111111111111111111111111111111111";

    struct Runner;
    impl PhysicalRunner for Runner{
        fn sample(&self)->Result<gpu::HostSample>{
            gpu::parse_host_sample(now_ms(),"MemAvailable: 16777216 kB\nSwapTotal: 8388608 kB\nSwapFree: 8388608 kB\n",
                "full avg10=0.2 avg60=0.3 avg300=0.4 total=10\n","full avg10=0.2 avg60=0.3 avg300=0.4 total=10\n",
                "GPU-fixture, 12288, 9500, 5\n")
        }
        fn pressure_ok(&self,pool:&Pool)->bool{pool.pressure_ok()}
    }
    async fn request(stream:&mut TcpStream)->(String,Vec<u8>){
        let mut data=vec![];let mut chunk=[0;1024];
        let end=loop{
            let n=stream.read(&mut chunk).await.unwrap();assert!(n>0);
            data.extend_from_slice(&chunk[..n]);assert!(data.len()<8192);
            if let Some(n)=data.windows(4).position(|w|w==b"\r\n\r\n"){break n+4}
        };
        let header=std::str::from_utf8(&data[..end]).unwrap();
        let line=header.lines().next().unwrap().to_owned();
        let len=header.lines().find_map(|line|line.to_ascii_lowercase().strip_prefix("content-length:").map(|s|s.trim().parse::<usize>().unwrap())).unwrap_or(0);
        while data.len()<end+len{let n=stream.read(&mut chunk).await.unwrap();assert!(n>0);data.extend_from_slice(&chunk[..n]);}
        (line,data[end..end+len].to_vec())
    }
    async fn reply(stream:&mut TcpStream,body:&[u8]){
        stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await.unwrap();
        stream.write_all(body).await.unwrap();
    }

    struct Fixture{
        _dir:tempfile::TempDir,
        pool:Arc<Pool>,controller:Arc<Controller>,reference:ProfileRef,
        worker:tokio::task::JoinHandle<()>,broker:tokio::task::JoinHandle<()>,
        active:PathBuf,log:PathBuf,requests:Arc<AtomicUsize>,hang:Arc<AtomicBool>,
    }
    impl Drop for Fixture{fn drop(&mut self){self.worker.abort();self.broker.abort();}}
    async fn fixture()->Fixture{
        let dir=tempfile::Builder::new().prefix("mg-sched-").tempdir_in("/tmp").unwrap();
        let root=dir.path().canonicalize().unwrap();
        let scope_root=root.join("scope");fs::create_dir(&scope_root).unwrap();
        fs::set_permissions(&scope_root,fs::Permissions::from_mode(0o700)).unwrap();
        let launcher=root.join("gigaam-scope");
        let launcher_bytes=crate::scoped_gigaam_supervisor::fixture_launcher_bytes(LAUNCHER);
        fs::write(&launcher,&launcher_bytes).unwrap();fs::set_permissions(&launcher,fs::Permissions::from_mode(0o700)).unwrap();
        let cache=root.join("gigaam-cache");
        let snapshot=cache.join("hub/models--ai-sage--GigaAM-v3/snapshots").join(MODEL_REVISION);
        fs::create_dir_all(&snapshot).unwrap();fs::write(snapshot.join("config.json"),"{}").unwrap();
        let manifest=serde_json::to_vec(&serde_json::json!({"model_id":"ai-sage/GigaAM-v3","revision":MODEL_REVISION,
            "config_sha256":data_encoding::HEXLOWER.encode(&Sha256::digest(b"{}")),"verified_offline":true})).unwrap();
        fs::write(cache.join("mesh-gigaam-reviewed.json"),&manifest).unwrap();
        let job_listener=TcpListener::bind("127.0.0.1:0").await.unwrap();
        let job_port=job_listener.local_addr().unwrap().port();
        let requests=Arc::new(AtomicUsize::new(0));let seen=requests.clone();
        let hang=Arc::new(AtomicBool::new(false));let wait=hang.clone();
        let worker=tokio::spawn(async move{
            loop{
                let(mut stream,_)=job_listener.accept().await.unwrap();
                let(line,body)=request(&mut stream).await;
                if line.starts_with("GET /health "){reply(&mut stream,b"{}").await;continue}
                assert!(line.starts_with("POST /mesh/gigaam "));assert_eq!(body,b"{}");
                seen.fetch_add(1,Ordering::SeqCst);
                if wait.load(Ordering::SeqCst){tokio::time::sleep(Duration::from_secs(5)).await;continue}
                reply(&mut stream,b"{\"text\":\"fixture\"}").await;
            }
        });
        let broker_listener=TcpListener::bind("127.0.0.1:0").await.unwrap();
        let broker_port=broker_listener.local_addr().unwrap().port();
        let active=root.join("active");
        let active_in=active.clone();
        let broker=tokio::spawn(async move{
            loop{
                let(mut stream,_)=broker_listener.accept().await.unwrap();
                let(line,_)=request(&mut stream).await;assert!(line.starts_with("GET /v1/status "));
                let profile=fs::read_to_string(&active_in).ok();
                let (free,leases,models)=if let Some(profile)=profile{
                    let compact=profile.trim().replace('-', "");
                    let client=format!("mesh-gigaam:{compact}");let worker=format!("mesh-job:{compact}");
                    (2000,serde_json::json!([{"lease_id":"owned","model_id":"mesh-job-gigaam-v3","client_id":client,
                        "worker_id":worker,"status":"active","state":"loaded_idle","footprint_mb":2000}]),
                     serde_json::json!({"mesh-job-gigaam-v3":{"model_id":"mesh-job-gigaam-v3","client_id":client,
                        "declared_vram_mb":2000,"gpu_priority":10,"cpu_capable":false,"ttl_seconds":120}}))
                }else{(9000,serde_json::json!([]),serde_json::json!({}))};
                let body=serde_json::to_vec(&serde_json::json!({"gpu":{"total_mb":12288,"free_mb":free,"ts":now_ms() as f64/1000.0},
                    "active_leases":leases,"queue":[],"models":models})).unwrap();
                reply(&mut stream,&body).await;
            }
        });
        let class=super::tests::fixture_class();
        let docker=root.join("docker");let log=root.join("docker-log");
        fs::write(&docker,format!(r#"#!/bin/sh
echo "$1" >> "{}"
case "$1" in
image) echo {};;
ps) if test -f "{}"; then echo 111111111111; fi;;
inspect) echo "{} $(cat '{}')";;
run) for arg in "$@"; do case "$arg" in mesh-core.gigaam-profile=*) echo "${{arg#mesh-core.gigaam-profile=}}" > "{}";; esac; done; echo fixture-id;;
port) echo 127.0.0.1:{};;
rm) rm -f "{}";;
*) exit 1;;
esac
"#,log.display(),class.image,active.display(),CONTAINER_ID,active.display(),active.display(),job_port,active.display())).unwrap();
        fs::set_permissions(&docker,fs::Permissions::from_mode(0o700)).unwrap();
        let mut pool=Pool::with_physical_admission(BTreeMap::from([(scope::CLASS.into(),class.clone())]),
            Budget{vram_mb:8000,ram_mb:16384},docker.to_str().unwrap().into(),2048);
        Pool::set_pressure_guard(&mut pool,PressureGuard{min_available_mb:2048,max_swap_used_mb:8192,max_memory_psi_avg10:2.,
            interval_ms:100,max_io_psi_avg10:Some(2.),max_swapout_pages_per_interval:None}).unwrap();
        Arc::get_mut(&mut pool).unwrap().pressure_fixture_override=Some(true);
        let bytes=serde_json::to_vec(&serde_json::json!({"schema":1,"class":scope::CLASS,"model":"gigaam-v3",
            "broker_model":"mesh-job-gigaam-v3","image":class.image,
            "scope":{"launcher":launcher,"launcher_sha256":data_encoding::HEXLOWER.encode(&Sha256::digest(launcher_bytes.as_bytes())),
                "state_root":scope_root,"broker_port":broker_port,"model_cache":cache,"cpu_limit":3},
            "gpu":{"expected_gpu_uuid":"GPU-fixture","min_ram_free_mb":2048,"gpu_headroom_mb":512,
                "max_gpu_util_pct":80,"max_memory_psi_avg10":2,"max_io_psi_avg10":2,"max_swap_used_mb":8192},
            "binding":{"broker_port":broker_port,"gpu_uuid":"GPU-fixture","broker_headroom_mb":512,"cache_root":cache,
                "reviewed_model_revision":MODEL_REVISION,"cache_manifest_sha256":data_encoding::HEXLOWER.encode(&Sha256::digest(&manifest))}})).unwrap();
        let path=root.join("operator-profile.json");fs::write(&path,&bytes).unwrap();
        fs::set_permissions(&path,fs::Permissions::from_mode(0o600)).unwrap();
        let reference=ProfileRef{path,sha256:data_encoding::HEXLOWER.encode(&Sha256::digest(&bytes))};
        let profile=reference.load(&class).unwrap();
        let controller=Arc::new(Controller{profile,runner:Arc::new(Runner),eligible:Mutex::new(None),refreshing:tokio::sync::Mutex::new(())});
        Arc::get_mut(&mut pool).unwrap().scoped_controller=Some(controller.clone());
        Fixture{_dir:dir,pool,controller,reference,worker,broker,active,log,requests,hang}
    }

    async fn wait_clear(pool:&Pool){tokio::time::timeout(Duration::from_secs(10),async{
        while !pool.state.lock().unwrap().slots.is_empty(){tokio::time::sleep(Duration::from_millis(20)).await;}
    }).await.unwrap();}
    async fn reap(f:&Fixture){
        f.pool.state.lock().unwrap().slots[0].last_used_ms=now_ms().saturating_sub(121000);
        f.pool.reap_once().await;wait_clear(&f.pool).await;
    }

    #[tokio::test]
    async fn full_scheduler_verified_cold_warm_idle_then_new_generation(){
        let _serial=crate::scoped_gigaam_supervisor::TEST_SCOPE_LOCK.lock().await;
        let f=fixture().await;
        assert!(!f.pool.provisionable_classes().contains(&scope::CLASS.into()));
        f.controller.refresh(&f.pool).await.unwrap();
        assert!(f.pool.provisionable_classes().contains(&scope::CLASS.into()));
        assert_eq!(f.pool.run(scope::CLASS,b"{}").await.unwrap(),b"{\"text\":\"fixture\"}");
        let first=fs::read_to_string(&f.active).unwrap();
        f.controller.refresh(&f.pool).await.unwrap();
        assert!(f.pool.warm_classes().contains(&scope::CLASS.into()));
        assert_eq!(f.pool.run_with_warm_only(scope::CLASS,b"{}",true).await.unwrap(),b"{\"text\":\"fixture\"}");
        assert_eq!(fs::read_to_string(&f.active).unwrap(),first);
        reap(&f).await;
        assert!(!f.active.exists());
        f.controller.refresh(&f.pool).await.unwrap();
        assert!(f.pool.provisionable_classes().contains(&scope::CLASS.into()));
        assert_eq!(f.pool.run(scope::CLASS,b"{}").await.unwrap(),b"{\"text\":\"fixture\"}");
        assert_ne!(fs::read_to_string(&f.active).unwrap(),first);
        reap(&f).await;
        assert_eq!(f.requests.load(Ordering::SeqCst),3);
        assert_eq!(fs::read_to_string(&f.log).unwrap().lines().filter(|s|*s=="run").count(),2);
    }

    #[tokio::test]
    async fn safe_unavailable_before_reservation_and_unknown_after_warm_timeout(){
        let _serial=crate::scoped_gigaam_supervisor::TEST_SCOPE_LOCK.lock().await;
        let f=fixture().await;
        let pre=f.pool.run_with_warm_only(scope::CLASS,b"{}",true).await.unwrap_err();
        assert!(pre.downcast_ref::<Unavailable>().is_some());
        assert!(f.pool.state.lock().unwrap().slots.is_empty());
        f.pool.run(scope::CLASS,b"{}").await.unwrap();
        f.hang.store(true,Ordering::SeqCst);
        let unknown=f.controller.dispatch_with_budget(&f.pool,b"{}",true,Duration::from_secs(2)).await.unwrap_err();
        assert!(unknown.downcast_ref::<Unavailable>().is_none());
        assert_eq!(f.requests.load(Ordering::SeqCst),2);
        assert!(f.pool.state.lock().unwrap().slots[0].busy==1);
        assert!(f.controller.refresh(&f.pool).await.is_err());
        assert!(!f.pool.provisionable_classes().contains(&scope::CLASS.into()));
        assert!(f.pool.run(scope::CLASS,b"{}").await.unwrap_err().downcast_ref::<Unavailable>().is_some());
        assert_eq!(f.requests.load(Ordering::SeqCst),2);
        f.worker.abort();f.pool.trip_pressure().await;wait_clear(&f.pool).await;
    }

    #[tokio::test]
    async fn operator_reference_must_remain_private_and_exact(){
        let f=fixture().await;
        f.controller.refresh(&f.pool).await.unwrap();
        fs::set_permissions(&f.reference.path,fs::Permissions::from_mode(0o644)).unwrap();
        assert!(f.controller.refresh(&f.pool).await.is_err());
        assert!(!f.pool.provisionable_classes().contains(&scope::CLASS.into()));
        assert!(f.pool.run(scope::CLASS,b"{}").await.unwrap_err().downcast_ref::<Unavailable>().is_some());
        assert!(f.pool.state.lock().unwrap().slots.is_empty());
    }
    #[tokio::test]
    async fn eligibility_expires_and_manifest_revocation_is_fail_closed(){
        let f=fixture().await;
        f.controller.refresh(&f.pool).await.unwrap();
        f.controller.eligible.lock().unwrap().as_mut().unwrap().valid_until=now_ms()-1;
        assert!(!f.pool.provisionable_classes().contains(&scope::CLASS.into()));
        f.controller.refresh(&f.pool).await.unwrap();
        fs::write(f.controller.profile.scope.model_cache.join("mesh-gigaam-reviewed.json"),"{}").unwrap();
        assert!(f.controller.refresh(&f.pool).await.is_err());
        assert!(!f.pool.provisionable_classes().contains(&scope::CLASS.into()));
        assert!(f.pool.run(scope::CLASS,b"{}").await.unwrap_err().downcast_ref::<Unavailable>().is_some());
        assert!(f.pool.state.lock().unwrap().slots.is_empty());
    }

    #[tokio::test]
    async fn full_scheduler_caller_drop_does_not_replay_admitted_unknown(){
        let _serial=crate::scoped_gigaam_supervisor::TEST_SCOPE_LOCK.lock().await;
        let f=fixture().await;
        f.pool.run(scope::CLASS,b"{}").await.unwrap();
        f.hang.store(true,Ordering::SeqCst);
        let controller=f.controller.clone();let pool=f.pool.clone();
        let call=tokio::spawn(async move{controller.dispatch_with_budget(&pool,b"{}",true,Duration::from_secs(2)).await});
        tokio::time::timeout(Duration::from_secs(4),async{
            while f.requests.load(Ordering::SeqCst)<2{tokio::time::sleep(Duration::from_millis(10)).await;}
        }).await.unwrap();
        call.abort();
        assert_eq!(f.pool.state.lock().unwrap().slots[0].busy,1);
        tokio::time::timeout(Duration::from_secs(4),async{
            loop{
                let runtime=f.pool.state.lock().unwrap().scoped_runtimes.values().next().unwrap().clone();
                if runtime.idle_profile().is_none() && choose(&f.pool).is_err() {break}
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.unwrap();
        assert!(f.pool.run(scope::CLASS,b"{}").await.unwrap_err().downcast_ref::<Unavailable>().is_some());
        assert_eq!(f.requests.load(Ordering::SeqCst),2);
        f.worker.abort();f.pool.trip_pressure().await;wait_clear(&f.pool).await;
    }
}
