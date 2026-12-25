//! Exact opt-in admitted-task lifecycle, reachable only after verified
//! operator binding and scheduler reservation.
//! It consumes a reserved profile and keeps its supervisor attached to Pool
//! until Docker absence, broker reconciliation and facade shutdown are proven.
use super::{now_ms,HttpCompletion,JobClass,Pool,scoped_receipts};
use crate::{jobs::Invoke,scoped_gigaam::{self as scope,Phase},
    scoped_gigaam_supervisor::{HostEffects,Supervisor}};
use anyhow::{anyhow,ensure,Context,Result};
use std::{sync::{Arc,Mutex,Weak,atomic::{AtomicBool,Ordering}},time::Duration};

type Effects=HostEffects<scoped_receipts::Adapter>;
type ScopeSupervisor=Supervisor<Effects>;
struct Bundle{supervisor:ScopeSupervisor,effects:Effects}

pub(super) struct Runtime {
    pool:Weak<Pool>,
    name:String,
    class:JobClass,
    bundle:Mutex<Bundle>,
    // Existing one-concurrency class/slot reservation is still authoritative;
    // this lock only orders local supervisor effects and teardown.
    operation:tokio::sync::Mutex<()>,
    retire_scheduled:AtomicBool,
}

impl Runtime {
    pub(super) fn attach(pool:&Arc<Pool>,supervisor:ScopeSupervisor,effects:Effects)->Result<Arc<Self>>{
        let name=supervisor.slot_name().to_owned();
        let class=pool.classes.get(scope::CLASS).context("scoped class missing")?.clone();
        scope::validate_class(scope::CLASS,&class)?;
        let runtime=Arc::new(Self{pool:Arc::downgrade(pool),name:name.clone(),class,
            bundle:Mutex::new(Bundle{supervisor,effects}),operation:tokio::sync::Mutex::new(()),
            retire_scheduled:AtomicBool::new(false)});
        let profile=runtime.bundle.lock().unwrap().supervisor.profile().to_owned();
        let mut state=pool.state.lock().unwrap();
        let record=state.scoped.get(&name).context("reserved scope receipt missing")?;
        let slot=state.slots.iter().find(|s|s.name==name).context("reserved scope slot missing")?;
        ensure!(record.profile==profile && !record.docker_gone && slot.class==scope::CLASS
            && slot.busy==1 && slot.port.is_none() && !slot.removing
            && !state.scoped_runtimes.contains_key(&name),"scoped runtime ownership mismatch");
        state.scoped_runtimes.insert(name,runtime.clone());
        Ok(runtime)
    }
    fn pool(&self)->Result<Arc<Pool>>{self.pool.upgrade().context("scoped Pool unavailable")}
    fn phase(&self)->Phase{self.bundle.lock().unwrap().supervisor.phase()}
    pub(super) fn idle_profile(&self)->Option<(String,String)>{
        let b=self.bundle.try_lock().ok()?;
        (b.supervisor.phase()==Phase::Idle).then(||(self.name.clone(),b.supervisor.profile().to_owned()))
    }

    pub(super) async fn verify_idle(self:&Arc<Self>)->Result<()>{
        let _op=self.operation.try_lock().map_err(|_|anyhow!("scope is not idle"))?;
        let runtime=self.clone();
        tokio::task::spawn_blocking(move||{
            let mut bundle=runtime.bundle.try_lock().map_err(|_|anyhow!("scope outcome unresolved"))?;
            let Bundle{supervisor,effects}=&mut *bundle;
            supervisor.verify_idle(effects)
        }).await?
    }

    async fn start_scope(self:&Arc<Self>)->Result<()>{
        let runtime=self.clone();
        tokio::task::spawn_blocking(move||{
            let mut bundle=runtime.bundle.lock().unwrap();
            let Bundle{supervisor,effects}=&mut *bundle;
            supervisor.start(effects)
        }).await?
    }
    async fn begin_task(self:&Arc<Self>)->Result<()>{
        let runtime=self.clone();
        tokio::task::spawn_blocking(move||{
            let mut bundle=runtime.bundle.lock().unwrap();
            let Bundle{supervisor,effects}=&mut *bundle;
            supervisor.begin_task(effects)
        }).await?
    }
    fn finish_task(&self,complete:bool)->Result<()>{
        self.bundle.lock().unwrap().supervisor.finish_task(complete)
    }
    fn complete_slot(&self,retire:bool)->Result<()>{
        let pool=self.pool()?;
        let mut state=pool.state.lock().unwrap();
        let slot=state.slots.iter_mut().find(|s|s.name==self.name).context("scope slot lost")?;
        ensure!(slot.busy==1,"scoped slot claim missing");
        slot.busy=0;
        slot.last_used_ms=now_ms();
        slot.removing|=retire;
        drop(state);
        pool.changed.notify_waiters();
        Ok(())
    }

    /// Admit only the already-reserved cold slot or claim its idle warm slot.
    /// Detach the admitted task from the caller: dropping the outer waiter is
    /// not evidence of worker completion, so the slot remains owned.
    pub(super) async fn run(self:&Arc<Self>,input:Vec<u8>,deadline:Duration)->Result<Vec<u8>>{
        ensure!(!deadline.is_zero() && deadline<=Duration::from_secs(3600),"invalid scoped task deadline");
        let runtime=self.clone();
        tokio::spawn(async move{runtime.run_owned(input,deadline,false).await}).await?
    }

    /// The exact scheduler atomically claimed this already-owned warm slot
    /// using fresh host evidence, or reserved the cold slot. Start the owned
    /// task immediately, with no await between claim and detached execution.
    pub(super) async fn run_claimed(self:&Arc<Self>,input:Vec<u8>,deadline:Duration,warm:bool)->Result<Vec<u8>>{
        ensure!(!deadline.is_zero() && deadline<=Duration::from_secs(3600),"invalid scoped task deadline");
        let runtime=self.clone();
        tokio::spawn(async move{runtime.run_owned(input,deadline,warm).await}).await?
    }

    async fn run_owned(self:&Arc<Self>,input:Vec<u8>,deadline:Duration,warm_claimed:bool)->Result<Vec<u8>>{
        let _op=self.operation.lock().await;
        let pool=self.pool()?;
        ensure!(pool.pressure_ok(),"pressure guard unavailable");
        let (port,path,content_type,health)=match &self.class.invoke {
            Invoke::Http{port,path,content_type,health_path,..}=>(*port,path,content_type,health_path.as_deref()),
            _=>return Err(anyhow!("invalid scoped worker invocation")),
        };
        // A timed-out detached startup may still hold the blocking
        // supervisor. Never wait on its std mutex from the async reactor.
        let phase=self.bundle.try_lock().map_err(|_|anyhow!("scoped supervisor outcome unresolved"))?.supervisor.phase();
        let started=tokio::time::Instant::now();
        let host_port=if phase==Phase::Planned{
            ensure!(!warm_claimed,"claimed warm slot is not warm");
            {
                let state=pool.state.lock().unwrap();
                let slot=state.slots.iter().find(|s|s.name==self.name).context("scope slot lost")?;
                ensure!(slot.busy==1 && !slot.removing && slot.port.is_none(),"cold scope reservation revoked");
            }
            // Socket verification and existing Docker live-run receipt precede
            // port/health readiness. A failed/unknown launch retains the slot.
            match tokio::time::timeout(Duration::from_secs(self.class.startup_s).min(deadline),self.start_scope()).await {
                Ok(Ok(()))=>{},
                Ok(Err(err))=>{
                    if self.phase()==Phase::ContainerGone {
                        self.complete_slot(true)?;
                        let _=self.retire_owned(false).await;
                    }
                    return Err(err)
                }
                Err(_)=>{
                    // The detached blocking start and any live Docker-run
                    // receipt may still finish. Never drop this reservation.
                    return Err(anyhow!("scoped startup outcome unknown after deadline"))
                }
            }
            let readiness=tokio::time::timeout(deadline.saturating_sub(started.elapsed()),
                pool.wait_http_port(&self.class,&self.name,port,health,true)).await;
            let host_port=match readiness{
                Ok(Ok(p)) if p!=0=>p,
                result=>{
                    // No task was sent; ordinary retirement is safe only via
                    // confirmed Docker removal and broker reconciliation.
                    self.complete_slot(true)?;
                    let _=self.retire_owned(false).await;
                    let _=result;
                    return Err(anyhow!("scoped worker readiness unavailable"));
                }
            };
            let ready={
                let mut state=pool.state.lock().unwrap();
                let slot=state.slots.iter_mut().find(|s|s.name==self.name).context("scope slot lost")?;
                if slot.removing || !pool.pressure_ok(){false}
                else {slot.port=Some(host_port);true}
            };
            if !ready {
                self.complete_slot(true)?;
                let _=self.retire_owned(false).await;
                return Err(anyhow!("scoped reservation revoked before task"))
            }
            host_port
        }else if phase==Phase::Idle{
            let mut state=pool.state.lock().unwrap();
            let slot=state.slots.iter_mut().find(|s|s.name==self.name).context("scope slot lost")?;
            ensure!(!slot.removing && pool.pressure_ok()
                && slot.busy==if warm_claimed{1}else{0},"warm scope busy or revoked");
            let port=slot.port.context("warm scoped worker port missing")?;
            if !warm_claimed{slot.busy=1;}
            port
        }else{return Err(anyhow!("scoped execution unresolved or unavailable"))};
        // If scope liveness is uncertain, keep the reservation busy and
        // quarantined; never start work by an unscoped alternative.
        self.begin_task().await?;
        let completion=match tokio::time::timeout(deadline.saturating_sub(started.elapsed()),pool.invoke_http(host_port,path,content_type,input)).await{
            Ok(result)=>result,
            Err(_)=>HttpCompletion::Unknown(anyhow!("scoped task outcome unknown after deadline")),
        };
        match completion{
            HttpCompletion::Complete{result,retire}=>{
                self.finish_task(true)?;
                self.complete_slot(retire)?;
                if retire{let _=self.retire_owned(false).await;}
                result
            }
            HttpCompletion::Unknown(err)=>{
                self.finish_task(false)?;
                // Keep busy=1, runtime, facade child and broker reservation.
                Err(err)
            }
        }
    }

    async fn retire_owned(self:&Arc<Self>,pressure:bool)->Result<bool>{
        let runtime=self.clone();
        tokio::task::spawn_blocking(move||{
            let pool=runtime.pool()?;
            let mut bundle=runtime.bundle.lock().unwrap();
            let Bundle{supervisor,effects}=&mut *bundle;
            if supervisor.phase()==Phase::Retired{
                // A repeated caller after successful finalization is safe;
                // it must not attempt Docker removal or stop another child.
                let exists=pool.state.lock().unwrap().scoped.contains_key(&runtime.name);
                if exists {effects.receipts.finalize(supervisor)?;}
                return Ok(true)
            }
            let done=if pressure && matches!(supervisor.phase(),Phase::Idle|Phase::Busy|Phase::Quarantined){
                supervisor.pressure_retire(effects,pool.pressure_tripped.load(std::sync::atomic::Ordering::SeqCst))?
            }else{supervisor.retire(effects)?};
            if done{effects.receipts.finalize(supervisor)?;}
            Ok(done)
        }).await?
    }

    /// A stalled scope/broker reconciliation must not block the ordinary
    /// CPU-job reaper. At most one scoped retirement waiter per generation;
    /// retain the actual slot until the scheduled operation confirms cleanup.
    pub(super) fn schedule_retirement(self:&Arc<Self>) {
        if self.retire_scheduled.compare_exchange(false,true,Ordering::SeqCst,Ordering::SeqCst).is_err(){return}
        let runtime=self.clone();
        tokio::spawn(async move{
            if runtime.pool().is_ok_and(|pool|pool.pressure_tripped.load(Ordering::SeqCst)){
                let _=runtime.retire_pressure().await;
            }else{let _=runtime.retire_idle().await;}
            runtime.retire_scheduled.store(false,Ordering::SeqCst);
        });
    }

    pub(super) async fn retire_idle(self:&Arc<Self>)->Result<bool>{
        let _op=self.operation.lock().await;
        self.retire_owned(false).await
    }
    /// The existing host pressure trip may already have attempted Docker
    /// removal. The retained receipt prevents scope stop before that
    /// confirmation and broker reconciliation. Never pretend caller timeout
    /// is a pressure trip.
    pub(super) async fn retire_pressure(self:&Arc<Self>)->Result<bool>{
        let _op=self.operation.lock().await;
        ensure!(self.pool()?.pressure_tripped.load(std::sync::atomic::Ordering::SeqCst),
            "host pressure guard has not tripped");
        self.retire_owned(true).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::container::{Budget,Slot,scoped_admission::Reserved};
    use sha2::{Digest,Sha256};
    use std::{collections::BTreeMap,fs,os::unix::fs::PermissionsExt,path::PathBuf,
        sync::atomic::{AtomicBool,AtomicUsize,Ordering}};
    use tokio::{io::{AsyncReadExt,AsyncWriteExt},net::{TcpListener,TcpStream},runtime::Handle};
    const LAUNCHER:&str=include_str!("../../tests/fixtures/gigaam_scope_fake.py");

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
        _dir:tempfile::TempDir,pool:Arc<Pool>,runtime:Arc<Runtime>,socket:PathBuf,
        docker_log:PathBuf,requests:Arc<AtomicUsize>,hang:Arc<AtomicBool>,delay_ms:Arc<AtomicUsize>,
        worker:tokio::task::JoinHandle<()>,broker:tokio::task::JoinHandle<()>,
    }
    impl Drop for Fixture{fn drop(&mut self){self.worker.abort();self.broker.abort();}}
    async fn fixture()->Fixture{
        let dir=tempfile::Builder::new().prefix("mg-runtime-").tempdir_in("/tmp").unwrap();
        let root=dir.path().canonicalize().unwrap();
        let scope_root=root.join("scope");fs::create_dir(&scope_root).unwrap();
        fs::set_permissions(&scope_root,fs::Permissions::from_mode(0o700)).unwrap();
        let launcher=root.join("gigaam-scope");
        let launcher_bytes=crate::scoped_gigaam_supervisor::fixture_launcher_bytes(LAUNCHER);
        fs::write(&launcher,&launcher_bytes).unwrap();
        fs::set_permissions(&launcher,fs::Permissions::from_mode(0o700)).unwrap();
        let cache=root.join("gigaam-cache");fs::create_dir(&cache).unwrap();
        let job_listener=TcpListener::bind("127.0.0.1:0").await.unwrap();
        let job_port=job_listener.local_addr().unwrap().port();
        let requests=Arc::new(AtomicUsize::new(0));let seen=requests.clone();
        let hang=Arc::new(AtomicBool::new(false));let wait=hang.clone();
        let delay_ms=Arc::new(AtomicUsize::new(0));let delay=delay_ms.clone();
        let worker=tokio::spawn(async move{
            loop{
                let(mut stream,_)=job_listener.accept().await.unwrap();
                let(line,body)=request(&mut stream).await;
                if line.starts_with("GET /health "){reply(&mut stream,b"{}").await;continue}
                assert!(line.starts_with("POST /mesh/gigaam "));
                assert_eq!(body,b"{\"model\":\"gigaam-v3\",\"audio_base64\":\"fixture\"}");
                seen.fetch_add(1,Ordering::SeqCst);
                if wait.load(Ordering::SeqCst){tokio::time::sleep(Duration::from_secs(5)).await;continue}
                let ms=delay.load(Ordering::SeqCst);
                if ms>0{tokio::time::sleep(Duration::from_millis(ms as u64)).await;}
                reply(&mut stream,b"{\"text\":\"fixture\"}").await;
            }
        });
        let broker_listener=TcpListener::bind("127.0.0.1:0").await.unwrap();
        let broker_port=broker_listener.local_addr().unwrap().port();
        let broker=tokio::spawn(async move{
            loop{
                let(mut stream,_)=broker_listener.accept().await.unwrap();
                let(line,_)=request(&mut stream).await;assert!(line.starts_with("GET /v1/status "));
                let body=serde_json::to_vec(&serde_json::json!({"gpu":{"total_mb":12288,"free_mb":9000,"ts":now_ms() as f64/1000.0},
                    "active_leases":[],"queue":[],"models":{}})).unwrap();
                reply(&mut stream,&body).await;
            }
        });
        let class=JobClass{image:format!("sha256:{}","b".repeat(64)),invoke:Invoke::Http{port:9000,path:"/mesh/gigaam".into(),
            content_type:"application/json".into(),health_path:Some("/health".into()),args:vec!["mesh-provider".into(),"--port".into(),"9000".into()]},
            vram_mb:2000,ram_mb:4096,idle_unload_s:120,concurrency:1,max_queue:16,startup_s:10,docker_args:vec![],env:BTreeMap::new()};
        let config=scope::Config{launcher,launcher_sha256:data_encoding::HEXLOWER.encode(&Sha256::digest(launcher_bytes.as_bytes())),
            state_root:scope_root,broker_port,model_cache:cache,cpu_limit:3};
        let plan=scope::Plan::new(&config,scope::CLASS,&class,[5;16],scope::Evidence{
            verified_local_image:true,trusted_launcher:true,scope_root_private:true,physical_admission:true,
            pressure_ok:true,broker_admission:true,orphan_inventory_complete:true,unresolved_orphans:0}).unwrap();
        let socket=plan.socket().to_owned();
        let docker=root.join("docker");let docker_log=root.join("docker-log");
        fs::write(&docker,format!(r#"#!/bin/sh
echo "$1" >> "{}"
case "$1" in run) echo fixture-container;; port) echo 127.0.0.1:{};; rm) exit 0;; *) exit 1;; esac
"#,docker_log.display(),job_port)).unwrap();
        fs::set_permissions(&docker,fs::Permissions::from_mode(0o700)).unwrap();
        let pool=Pool::with_docker(BTreeMap::from([(scope::CLASS.into(),class)]),Budget{vram_mb:4000,ram_mb:8192},
            docker.to_str().unwrap().into());
        // Isolated already-admitted fixture slot. The actual admission
        // collector's atomic reservation tests run separately and use a fake
        // Linux physical runner; this fixture tests only admitted lifecycle.
        let name="meshjob-stt-gigaam-v3-99".to_owned();
        pool.state.lock().unwrap().slots.push(Slot{class:scope::CLASS.into(),name:name.clone(),vram_mb:2000,
            ram_mb:4096,busy:1,last_used_ms:0,port:None,removing:false});
        let receipts=scoped_receipts::Adapter::attach(pool.clone(),Handle::current(),name.clone(),&plan).unwrap();
        let runtime=Reserved::fixture(plan,name,receipts).into_runtime(&pool).unwrap();
        Fixture{_dir:dir,pool,runtime,socket,docker_log,requests,hang,delay_ms,worker,broker}
    }
    fn input()->Vec<u8>{b"{\"model\":\"gigaam-v3\",\"audio_base64\":\"fixture\"}".to_vec()}

    async fn wait_retired(pool:&Pool){
        tokio::time::timeout(Duration::from_secs(10),async{
            while !pool.state.lock().unwrap().slots.is_empty(){tokio::time::sleep(Duration::from_millis(20)).await;}
        }).await.unwrap();
    }
    #[tokio::test]
    async fn cold_result_warm_reuse_then_actual_idle_reaper_stops_scope(){
        let _serial=crate::scoped_gigaam_supervisor::TEST_SCOPE_LOCK.lock().await;
        let f=fixture().await;
        assert!(!f.pool.provisionable_classes().contains(&scope::CLASS.into()));
        let result=f.runtime.run(input(),Duration::from_secs(10)).await.unwrap();
        assert_eq!(result,b"{\"text\":\"fixture\"}");
        assert!(f.socket.exists());
        assert_eq!(f.pool.state.lock().unwrap().slots[0].busy,0);
        assert_eq!(f.runtime.run(input(),Duration::from_secs(1)).await.unwrap(),result);
        assert_eq!(f.requests.load(Ordering::SeqCst),2);
        let log=fs::read_to_string(&f.docker_log).unwrap();
        assert_eq!(log.lines().filter(|line|*line=="run").count(),1);
        f.pool.state.lock().unwrap().slots[0].last_used_ms=now_ms().saturating_sub(121000);
        f.pool.reap_once().await;
        wait_retired(&f.pool).await;
        assert!(f.pool.state.lock().unwrap().slots.is_empty());
        assert!(f.pool.state.lock().unwrap().scoped_runtimes.is_empty());
        assert!(!f.socket.exists());
        assert_eq!(crate::scoped_gigaam_supervisor::unresolved_generation_count(
            f.socket.parent().unwrap().parent().unwrap()).unwrap().1,0);
    }

    #[tokio::test]
    async fn timed_out_task_keeps_reservation_and_scope_until_real_pressure_cleanup(){
        let _serial=crate::scoped_gigaam_supervisor::TEST_SCOPE_LOCK.lock().await;
        let f=fixture().await;
        // Start and health-check the isolated worker before measuring the
        // deliberately hung task; process startup scheduling is not the test.
        f.runtime.run(input(),Duration::from_secs(10)).await.unwrap();
        f.hang.store(true,Ordering::SeqCst);
        assert!(f.runtime.run(input(),Duration::from_millis(500)).await.is_err());
        assert_eq!(f.requests.load(Ordering::SeqCst),2);
        assert_eq!(f.runtime.phase(),Phase::Quarantined);
        assert!(f.socket.exists());
        assert_eq!(f.pool.state.lock().unwrap().slots[0].busy,1);
        assert!(f.runtime.retire_idle().await.is_err());
        f.pool.reap_once().await;
        assert!(f.socket.exists());
        assert_eq!(fs::read_to_string(&f.docker_log).unwrap().lines().filter(|line|*line=="rm").count(),0);
        assert!(f.runtime.run(input(),Duration::from_millis(500)).await.is_err());
        assert_eq!(f.requests.load(Ordering::SeqCst),2);
        // Test fixture only: simulate worker gone, then genuine host pressure
        // guard transition and existing Docker/broker receipt cleanup.
        f.worker.abort();
        f.pool.trip_pressure().await;
        tokio::time::timeout(Duration::from_secs(10),async{
            while !f.pool.state.lock().unwrap().slots.is_empty(){
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.unwrap();
        assert!(!f.socket.exists());
    }
    #[tokio::test]
    async fn dropping_caller_does_not_drop_admitted_work_or_scope() {
        let _serial=crate::scoped_gigaam_supervisor::TEST_SCOPE_LOCK.lock().await;
        let f=fixture().await;
        f.delay_ms.store(200,Ordering::SeqCst);
        let runtime=f.runtime.clone();
        let caller=tokio::spawn(async move{runtime.run(input(),Duration::from_secs(10)).await});
        tokio::time::timeout(Duration::from_secs(10),async{
            while f.requests.load(Ordering::SeqCst)==0{tokio::time::sleep(Duration::from_millis(10)).await;}
        }).await.unwrap();
        caller.abort();
        assert!(f.socket.exists());
        assert_eq!(f.pool.state.lock().unwrap().slots[0].busy,1);
        tokio::time::timeout(Duration::from_secs(10),async{
            while f.pool.state.lock().unwrap().slots[0].busy>0{tokio::time::sleep(Duration::from_millis(10)).await;}
        }).await.unwrap();
        assert!(f.socket.exists() && f.runtime.phase()==Phase::Idle);
        f.pool.state.lock().unwrap().slots[0].last_used_ms=now_ms().saturating_sub(121000);
        f.pool.reap_once().await;
        wait_retired(&f.pool).await;
        assert!(f.pool.state.lock().unwrap().slots.is_empty() && !f.socket.exists());
    }
}
