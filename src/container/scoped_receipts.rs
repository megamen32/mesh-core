//! Trusted scoped slot receipt adapter to the existing Pool Docker edge.
//!
//! No public constructor and no advertisement/activation: the current Pool
//! deliberately rejects GigaAM until an independently verified GPU admission
//! path can reserve the slot and invoke this adapter. Tests use isolated slots.
use super::{now_ms, read_capped, Pool};
use crate::scoped_gigaam_supervisor::unresolved_generation_count;
use crate::scoped_gigaam::{Plan, Removal, StartOutcome, CLASS, VRAM_MB, Phase};
use crate::scoped_gigaam_supervisor::{ContainerReceipts, HostEffects, Supervisor};
use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use std::{sync::{Arc,Weak},time::Duration};
use tokio::runtime::Handle;

#[derive(Debug)]
pub(super) struct Record {
    pub(super) profile: String,
    started: bool,
    pub(super) docker_gone: bool,
    broker_clear: bool,
}
impl Record {
    pub(super) fn new(profile:&str)->Self { Self{profile:profile.to_owned(),started:false,docker_gone:false,broker_clear:false} }
}

/// Calls existing asynchronous Pool receipt edges from a dedicated blocking
/// scoped supervisor. Never use on an async scheduler/reactor thread.
pub(super) struct Adapter {
    pool: Weak<Pool>,
    runtime: Handle,
    name: String,
    profile: String,
}

impl Adapter {
    /// Called only after the future independently verified scoped GPU
    /// admission has reserved this exact slot. No runtime call site yet.
    pub(super) fn attach(pool: Arc<Pool>, runtime: Handle, name: String, plan: &Plan) -> Result<Self> {
        {
            let mut state=pool.state.lock().unwrap();
            let slot=state.slots.iter().find(|s|s.name==name).context("scoped slot must be reserved first")?;
            ensure!(slot.class==CLASS && slot.vram_mb==VRAM_MB && slot.ram_mb==plan.ram_mb()
                && slot.busy==1 && slot.port.is_none() && !slot.removing && !state.live.contains(&name)
                && !state.scoped.contains_key(&name),"wrong or already assigned scoped reservation");
            ensure!(!state.scoped.values().any(|r|r.profile==plan.profile()),"scope profile already assigned");
            state.scoped.insert(name.clone(),Record::new(plan.profile()));
        }
        Ok(Self{pool:Arc::downgrade(&pool),runtime,name,profile:plan.profile().to_owned()})
    }

    /// Construct the receipt handle after the atomic admission already
    /// reserved and bound the generation under the Pool lock.
    pub(super) fn for_reserved(pool:Arc<Pool>,runtime:Handle,name:String,plan:&Plan)->Result<Self>{
        let adapter=Self{pool:Arc::downgrade(&pool),runtime,name,profile:plan.profile().to_owned()};
        adapter.verify(plan)?;
        Ok(adapter)
    }

    pub(super) fn from_atomic_reservation(pool:Arc<Pool>,runtime:Handle,name:String,plan:&Plan)->Self{
        Self{pool:Arc::downgrade(&pool),runtime,name,profile:plan.profile().to_owned()}
    }

    fn pool(&self)->Result<Arc<Pool>>{self.pool.upgrade().context("scoped Pool unavailable")}
    fn verify(&self, plan:&Plan)->Result<()> {
        ensure!(plan.profile()==self.profile,"profile mismatch");
        let pool=self.pool()?;
        let state=pool.state.lock().unwrap();
        let record=state.scoped.get(&self.name).context("scoped reservation missing")?;
        ensure!(record.profile==self.profile && state.slots.iter().any(|s|s.name==self.name && s.class==CLASS),
            "scoped slot ownership mismatch");
        Ok(())
    }

    /// Only a retired actual Supervisor proof may free the existing budget.
    /// The regular reaper never calls this, even after Docker is absent.
    pub(super) fn finalize(&self, supervisor:&Supervisor<HostEffects<Self>>) -> Result<()> {
        ensure!(supervisor.profile()==self.profile && supervisor.slot_name()==self.name
            && supervisor.phase()==Phase::Retired && !supervisor.holds_scope()
            && !supervisor.holds_reservation(),"scope shutdown proof missing");
        let pool=self.pool()?;
        let mut state=pool.state.lock().unwrap();
        let record=state.scoped.get(&self.name).context("scoped reservation already missing")?;
        let slot=state.slots.iter().find(|s|s.name==self.name).context("scope slot missing")?;
        ensure!(record.profile==self.profile && record.docker_gone && record.broker_clear
            && !state.live.contains(&self.name) && (slot.busy==0 || (slot.removing && !pool.pressure_ok())),
            "Docker, broker or busy-state reconciliation missing");
        crate::scoped_gigaam_supervisor::record_retired_generation(supervisor.private_dir(),&self.profile)?;
        state.scoped.remove(&self.name);
        state.scoped_runtimes.remove(&self.name);
        state.slots.retain(|s|s.name!=self.name);
        drop(state);
        pool.changed.notify_waiters();
        Ok(())
    }
}

impl ContainerReceipts for Adapter {
    fn start(&mut self,plan:&Plan,argv:&[String])->Result<StartOutcome> {
        self.verify(plan)?;
        let pool=self.pool()?;
        ensure!(argv==plan.docker_argv(&self.name),"unexpected scoped Docker invocation");
        {
            let mut state=pool.state.lock().unwrap();
            let record=state.scoped.get_mut(&self.name).context("scope reservation missing")?;
            ensure!(!record.started && !record.docker_gone,"scope Docker start already attempted");
            record.started=true; // never repeat a possibly admitted start
        }
        // Existing Docker edge handles live-run receipts and caller loss.
        match self.runtime.block_on(pool.docker_run(&self.name,argv.to_vec(),None)) {
            Ok(output) if output.status.success()=>Ok(StartOutcome::Started),
            _=>Ok(StartOutcome::Unknown),
        }
    }

    fn remove(&mut self,plan:&Plan,name:&str)->Result<Removal> {
        self.verify(plan)?;
        let pool=self.pool()?;
        ensure!(self.name==name,"foreign scoped slot");
        {
            let mut state=pool.state.lock().unwrap();
            let slot=state.slots.iter_mut().find(|s|s.name==name).context("scope slot missing")?;
            ensure!(slot.busy==0 || (slot.removing && !pool.pressure_ok()),"scoped slot still busy");
            slot.removing=true;
        }
        if !pool.state.lock().unwrap().scoped.get(name).context("scope lost")?.docker_gone {
            // This exact command path never drops a scoped slot budget.
            self.runtime.block_on(pool.remove_confirmed(&[name.to_owned()]));
        }
        let state=pool.state.lock().unwrap();
        let record=state.scoped.get(name).context("scope lost")?;
        Ok(if record.docker_gone && !state.live.contains(name) {Removal::Confirmed} else {Removal::Unknown})
    }

    fn broker_reconciled(&mut self,plan:&Plan)->Result<bool> {
        self.verify(plan)?;
        let pool=self.pool()?;
        {
            let state=pool.state.lock().unwrap();
            ensure!(state.scoped.get(&self.name).context("scope lost")?.docker_gone
                && !state.live.contains(&self.name),"Docker removal not confirmed");
        }
        // Existing broker remains on its authorized host loopback interface.
        // No status route is exposed to worker or peer, no proxy/redirect.
        let cleared=self.runtime.block_on(async {
            let response=pool.http
                .get(format!("http://127.0.0.1:{}/v1/status",plan.broker_port()))
                .timeout(Duration::from_secs(3)).send().await?;
            ensure!(response.status().is_success(),"broker status unavailable");
            let bytes=read_capped(response,1024*1024).await?;
            broker_profile_clear(&bytes,&self.profile,now_ms())
        })?;
        if cleared {
            let mut state=pool.state.lock().unwrap();
            let record=state.scoped.get_mut(&self.name).context("scope lost")?;
            ensure!(record.profile==self.profile && record.docker_gone,"scope changed during broker inspection");
            record.broker_clear=true;
        }
        Ok(cleared)
    }
}

/// Startup audit only. Neither directory contents nor Docker labels prove
/// ownership or idleness; any remnant blocks until reconciled. The real GPU
/// admission integration must require this fresh proof, not a config flag.
#[derive(Debug,PartialEq,Eq)]
pub(super) struct OrphanInventory {
    pub generations:usize,
    pub containers:usize,
    pub root_identity:(u64,u64),
}
impl OrphanInventory { pub fn clear(&self)->bool {self.generations==0 && self.containers==0} }

pub(super) async fn startup_inventory(pool:&Pool, root:&std::path::Path)->Result<OrphanInventory> {
    {
        let state=pool.state.lock().unwrap();
        ensure!(state.scoped.is_empty() && state.live.is_empty(),"scoped startup inventory requires no live generation");
    }
    let before=unresolved_generation_count(root)?;
    let output=tokio::time::timeout(Duration::from_secs(5),
        tokio::process::Command::new(&pool.docker).args(["ps","-aq","--filter","label=mesh-core.gigaam-profile"])
            .kill_on_drop(true).output()).await??;
    ensure!(output.status.success() && output.stdout.len()<=1024*1024,"scoped Docker inventory unavailable");
    let instances=std::str::from_utf8(&output.stdout)?;
    let mut ids=std::collections::BTreeSet::new();
    for id in instances.split_whitespace() {
        ensure!((12..=64).contains(&id.len()) && id.bytes().all(|b|b.is_ascii_hexdigit()),
            "invalid scoped Docker inventory");
        ids.insert(id);
    }
    let after=unresolved_generation_count(root)?;
    ensure!(before==after,"scope inventory changed during startup");
    {
        let state=pool.state.lock().unwrap();
        ensure!(state.scoped.is_empty() && state.live.is_empty(),"scoped generation started during inventory");
    }
    Ok(OrphanInventory{generations:after.1,containers:ids.len(),root_identity:after.0})
}

/// Exact currently-owned warm profile; every other label or unresolved
/// directory is still an orphan blocker. No process or container is removed.
pub(super) async fn warm_inventory(pool:&Pool,root:&std::path::Path,name:&str,profile:&str)->Result<OrphanInventory>{
    use crate::scoped_gigaam_supervisor::unresolved_generation_count_except;
    {
        let state=pool.state.lock().unwrap();
        let scope=state.scoped.get(name).context("warm scope missing")?;
        let slot=state.slots.iter().find(|s|s.name==name).context("warm slot missing")?;
        ensure!(scope.profile==profile && !scope.docker_gone && slot.class==CLASS && slot.busy==0
            && slot.port.is_some() && !slot.removing && !state.live.contains(name)
            && state.scoped.len()==1 && state.scoped_runtimes.contains_key(name),"warm scope not owned idle");
    }
    let before=unresolved_generation_count_except(root,Some(profile))?;
    let listed=tokio::time::timeout(Duration::from_secs(5),tokio::process::Command::new(&pool.docker)
        .args(["ps","-aq","--filter","label=mesh-core.gigaam-profile"]).kill_on_drop(true).output()).await??;
    ensure!(listed.status.success() && listed.stdout.len()<=1024*1024,"warm Docker inventory unavailable");
    let mut ids=std::collections::BTreeSet::new();
    for id in std::str::from_utf8(&listed.stdout)?.split_whitespace(){
        ensure!((12..=64).contains(&id.len()) && id.bytes().all(|b|b.is_ascii_hexdigit()),"invalid warm Docker inventory");
        ids.insert(id);
    }
    let inspect=tokio::time::timeout(Duration::from_secs(5),tokio::process::Command::new(&pool.docker)
        .args(["inspect","--format","{{.Id}} {{index .Config.Labels \"mesh-core.gigaam-profile\"}}",name])
        .kill_on_drop(true).output()).await??;
    ensure!(inspect.status.success() && inspect.stdout.len()<=256,"warm Docker identity unavailable");
    let fields:Vec<_>=std::str::from_utf8(&inspect.stdout)?.split_whitespace().collect();
    ensure!(fields.len()==2 && fields[1]==profile && fields[0].len()==64
        && fields[0].bytes().all(|b|b.is_ascii_hexdigit()),"warm Docker identity mismatch");
    ensure!(ids.len()==1 && ids.iter().any(|id|fields[0].starts_with(*id)),"unreconciled other Docker scope");
    let after=unresolved_generation_count_except(root,Some(profile))?;
    ensure!(before==after,"warm scope inventory changed");
    Ok(OrphanInventory{generations:after.1,containers:0,root_identity:after.0})
}

#[derive(Deserialize)]
struct Status { gpu:Gpu, active_leases:Vec<Lease>, queue:Vec<Lease> }
#[derive(Deserialize)]
struct Gpu { total_mb:f64, free_mb:f64, ts:f64 }
#[derive(Deserialize)]
struct Lease { lease_id:String, model_id:String, client_id:String, worker_id:Option<String> }

fn broker_profile_clear(bytes:&[u8],profile:&str,now:u64)->Result<bool> {
    let status:Status=serde_json::from_slice(bytes)?;
    let gpu=status.gpu;
    let now=now as f64/1000.0;
    ensure!(gpu.total_mb.is_finite() && gpu.total_mb>0.0 && gpu.free_mb.is_finite()
        && gpu.free_mb>=0.0 && gpu.free_mb<=gpu.total_mb && gpu.ts.is_finite()
        && gpu.ts>0.0 && gpu.ts<=now+5.0 && now-gpu.ts<=30.0,
        "broker GPU status absent or stale");
    let compact=profile.replace('-', "");
    let client=format!("mesh-gigaam:{compact}");
    let worker=format!("mesh-job:{compact}");
    for lease in status.active_leases.iter().chain(status.queue.iter()) {
        ensure!(!lease.lease_id.is_empty() && !lease.model_id.is_empty() && !lease.client_id.is_empty(),
            "invalid broker lease receipt");
        if lease.client_id==client || lease.worker_id.as_deref()==Some(&worker) {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::container::{Budget, JobClass, Slot, Invoke};
    use crate::scoped_gigaam::{Config,Evidence};
    use crate::scoped_gigaam_supervisor::HostEffects;
    use sha2::{Digest,Sha256};
    use std::{collections::BTreeMap,fs,os::unix::fs::PermissionsExt,
        sync::atomic::{AtomicBool,Ordering}};
    use tokio::{io::{AsyncReadExt,AsyncWriteExt},net::TcpListener};

    const LAUNCHER:&str=include_str!("../../tests/fixtures/gigaam_scope_fake.py");

    fn status(profile:&str, active:bool, queued:bool, stamp:f64)->Vec<u8>{
        let compact=profile.replace('-', "");
        let owned=serde_json::json!({"lease_id":"fixture-lease","model_id":"mesh-job-gigaam-v3",
            "client_id":format!("mesh-gigaam:{compact}"),"worker_id":format!("mesh-job:{compact}")});
        serde_json::to_vec(&serde_json::json!({"gpu":{"total_mb":12000,"free_mb":8000,"ts":stamp},
            "active_leases":if active {vec![owned.clone()]} else {vec![]},
            "queue":if queued {vec![owned]} else {vec![]}})).unwrap()
    }

    #[test]
    fn broker_absence_requires_fresh_status_and_no_owned_active_or_queue() {
        let p="11111111-1111-4111-8111-111111111111";
        assert!(broker_profile_clear(&status(p,false,false,100.0),p,100000).unwrap());
        assert!(!broker_profile_clear(&status(p,true,false,100.0),p,100000).unwrap());
        assert!(!broker_profile_clear(&status(p,false,true,100.0),p,100000).unwrap());
        assert!(broker_profile_clear(&status(p,false,false,60.0),p,100000).is_err());
        assert!(broker_profile_clear(b"{}",p,100000).is_err());
    }

    #[tokio::test]
    async fn startup_inventory_reports_stale_scope_and_container_without_removal() {
        let dir=tempfile::Builder::new().prefix("mg-audit-").tempdir_in("/tmp").unwrap();
        let root=dir.path().canonicalize().unwrap();
        let scopes=root.join("scope-root");
        fs::create_dir(&scopes).unwrap();
        fs::set_permissions(&scopes,fs::Permissions::from_mode(0o700)).unwrap();
        let stale=scopes.join("old-generation");
        fs::create_dir(&stale).unwrap();
        fs::write(stale.join("generation"),"prior job").unwrap();
        let docker=root.join("docker");
        fs::write(&docker,r#"#!/bin/sh
[ "$1" = ps ] && [ "$4" = 'label=mesh-core.gigaam-profile' ] || exit 1
echo 012345abcdef
"#).unwrap();
        fs::set_permissions(&docker,fs::Permissions::from_mode(0o700)).unwrap();
        let pool=Pool::with_docker(BTreeMap::new(),Budget::default(),docker.to_str().unwrap().into());
        let found=startup_inventory(&pool,&scopes).await.unwrap();
        assert_eq!((found.generations,found.containers),(1,1));
        assert!(!found.clear() && stale.join("generation").exists());
        // No deletion in the scanner; only this isolated test fixture is cleaned.
        fs::remove_dir_all(&stale).unwrap();
        fs::write(&docker,"#!/bin/sh\nexit 0\n").unwrap();
        assert!(startup_inventory(&pool,&scopes).await.unwrap().clear());
        fs::write(&docker,"#!/bin/sh\nexit 1\n").unwrap();
        assert!(startup_inventory(&pool,&scopes).await.is_err());
    }

    #[tokio::test]
    async fn actual_scoped_receipts_retain_pool_budget_until_supervisor_retired() {
        let _serial=crate::scoped_gigaam_supervisor::TEST_SCOPE_LOCK.lock().await;
        let launcher_bytes=crate::scoped_gigaam_supervisor::fixture_launcher_bytes(LAUNCHER);
        let dir=tempfile::Builder::new().prefix("mg-").tempdir_in("/tmp").unwrap();
        let root=dir.path().canonicalize().unwrap();
        let scope_root=root.join("scope");
        fs::create_dir(&scope_root).unwrap();
        fs::set_permissions(&scope_root,fs::Permissions::from_mode(0o700)).unwrap();
        let launcher=root.join("gigaam-scope");
        fs::write(&launcher,&launcher_bytes).unwrap();
        fs::set_permissions(&launcher,fs::Permissions::from_mode(0o700)).unwrap();
        let model_cache=root.join("gigaam-cache");
        fs::create_dir(&model_cache).unwrap();
        let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();
        let broker_port=listener.local_addr().unwrap().port();
        let class=JobClass {image:format!("sha256:{}","b".repeat(64)),invoke:Invoke::Http{port:9000,
            path:"/mesh/gigaam".into(),content_type:"application/json".into(),health_path:Some("/health".into()),
            args:vec!["mesh-provider".into(),"--port".into(),"9000".into()]},vram_mb:2000,ram_mb:4096,
            idle_unload_s:120,concurrency:1,max_queue:16,startup_s:300,docker_args:vec![],env:BTreeMap::new()};
        let config=Config{launcher,launcher_sha256:data_encoding::HEXLOWER.encode(&Sha256::digest(launcher_bytes.as_bytes())),
            state_root:scope_root,broker_port,model_cache,cpu_limit:3};
        let plan=Plan::new(&config,CLASS,&class,[5;16],Evidence{verified_local_image:true,trusted_launcher:true,
            scope_root_private:true,physical_admission:true,pressure_ok:true,broker_admission:true,
            orphan_inventory_complete:true,unresolved_orphans:0}).unwrap();
        let socket=plan.socket().to_owned();
        let profile=plan.profile().to_owned();
        let owned=Arc::new(AtomicBool::new(true));
        let broker_owned=owned.clone();
        let broker=tokio::spawn(async move {
            loop {
                let (mut stream,_)=listener.accept().await.unwrap();
                let mut bytes=vec![]; let mut chunk=[0;256];
                while !bytes.windows(4).any(|x|x==b"\r\n\r\n") {
                    let n=stream.read(&mut chunk).await.unwrap();
                    if n==0 {break;} bytes.extend_from_slice(&chunk[..n]);
                    assert!(bytes.len()<8192);
                }
                assert!(bytes.starts_with(b"GET /v1/status "));
                let body=status(&profile,broker_owned.load(Ordering::SeqCst),false,now_ms() as f64/1000.0);
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await.unwrap();
                stream.write_all(&body).await.unwrap();
            }
        });
        // Fake Docker executable: no real Docker daemon is contacted.
        let docker=root.join("docker");
        let permit=root.join("permit-remove");
        fs::write(&docker, r#"#!/bin/sh
case "$1" in
  run) echo fixture-id; exit 0;;
  rm) test -f "$(dirname "$0")/permit-remove"; exit $?;;
  *) exit 1;;
esac
"#).unwrap();
        fs::set_permissions(&docker,fs::Permissions::from_mode(0o700)).unwrap();
        let pool=Pool::with_docker(BTreeMap::from([(CLASS.into(),class)]),Budget{vram_mb:4000,ram_mb:8192},docker.to_str().unwrap().into());
        let name="meshjob-stt-gigaam-v3-1".to_owned();
        pool.state.lock().unwrap().slots.push(Slot{class:CLASS.into(),name:name.clone(),vram_mb:2000,ram_mb:4096,
            busy:1,last_used_ms:0,port:None,removing:false});
        let runtime=Handle::current();
        let pool_for_test=pool.clone();
        tokio::task::spawn_blocking(move||{
            let adapter=Adapter::attach(pool_for_test.clone(),runtime,name.clone(),&plan).unwrap();
            let mut effects=HostEffects::new(adapter,Duration::from_secs(10),Duration::from_secs(5)).unwrap();
            let mut scope=Supervisor::new(plan,name.clone()).unwrap();
            scope.start(&mut effects).unwrap();
            assert!(socket.exists());
            assert!(effects.receipts.finalize(&scope).is_err());
            scope.begin_task(&mut effects).unwrap(); scope.finish_task(true).unwrap();
            // Mimic the existing Pool's completed task ownership release.
            pool_for_test.state.lock().unwrap().slots[0].busy=0;
            assert!(!scope.retire(&mut effects).unwrap()); // CLI rm failed
            assert!(socket.exists() && scope.holds_reservation());
            fs::write(&permit,b"ok").unwrap();
            // Confirmed rm is not final while a Docker run receipt is live.
            pool_for_test.state.lock().unwrap().live.insert(name.clone());
            assert!(!scope.retire(&mut effects).unwrap());
            assert!(!pool_for_test.state.lock().unwrap().scoped[&name].docker_gone);
            pool_for_test.state.lock().unwrap().live.remove(&name);
            assert!(!scope.retire(&mut effects).unwrap()); // Docker gone, broker owns lease
            assert!(socket.exists() && pool_for_test.state.lock().unwrap().slots.len()==1);
            owned.store(false,Ordering::SeqCst);
            assert!(scope.retire(&mut effects).unwrap());
            assert!(!socket.exists());
            assert_eq!(pool_for_test.state.lock().unwrap().slots.len(),1);
            effects.receipts.finalize(&scope).unwrap();
            assert!(pool_for_test.state.lock().unwrap().slots.is_empty());
        }).await.unwrap();
        broker.abort();
    }
}
