//! Effects edge for containerized job classes: docker CLI, HTTP, clocks.
//! Every decision comes from the pure planner in `jobs`.
use crate::jobs::{container_name, docker_run_argv, plan_admit, plan_reap, Admit, Budget, Invoke, JobClass, Slot};
use anyhow::{anyhow, bail, Context, Result};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{io::AsyncWriteExt, process::Command, sync::Notify};
#[cfg(unix)]
#[allow(dead_code)] // staged trusted adapter; activation intentionally disabled
mod scoped_receipts;
#[cfg(unix)]
#[allow(dead_code)] // staged trusted collector; live admission remains disabled
mod scoped_admission;
#[cfg(unix)]
#[allow(dead_code)] // no production host binding/activation yet
mod scoped_runtime;

fn unverified_scoped_class(name: &str) -> bool {
    // Exact GigaAM remains disabled until the separately verified GPU
    // admission and per-slot scope creation are wired into the Pool.
    name == crate::scoped_gigaam::CLASS
}

#[derive(Clone, Copy, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PressureGuard { pub min_available_mb:u64, pub max_swap_used_mb:u64, pub max_memory_psi_avg10:f64, pub interval_ms:u64, #[serde(default)] pub max_io_psi_avg10:Option<f64>, #[serde(default)] pub max_swapout_pages_per_interval:Option<u64> }
#[derive(Clone, Copy)]
pub struct PressureSample { pub available_mb:u64, pub swap_used_mb:u64, pub memory_psi_avg10:f64, pub io_psi_avg10:Option<f64>, pub swapout_pages:Option<u64> }
impl PressureGuard {
    pub fn valid(&self)->bool { self.min_available_mb>0 && (100..=10_000).contains(&self.interval_ms) && self.max_memory_psi_avg10.is_finite() && (0.0..=100.0).contains(&self.max_memory_psi_avg10) && self.max_io_psi_avg10.is_none_or(|x|x.is_finite() && (0.0..=100.0).contains(&x)) }
    pub fn allows(&self,sample:Option<PressureSample>)->bool {
        self.valid() && sample.is_some_and(|s|s.available_mb>=self.min_available_mb && s.swap_used_mb<=self.max_swap_used_mb && s.memory_psi_avg10.is_finite() && s.memory_psi_avg10<=self.max_memory_psi_avg10 && self.max_io_psi_avg10.is_none_or(|max|s.io_psi_avg10.is_some_and(|x|x.is_finite() && x<=max)) && (self.max_swapout_pages_per_interval.is_none() || s.swapout_pages.is_some()))
    }
    pub fn allows_transition(&self,previous:Option<PressureSample>,current:Option<PressureSample>)->bool {
        if !self.allows(current) { return false; }
        self.max_swapout_pages_per_interval.is_none_or(|max|previous.and_then(|s|s.swapout_pages).zip(current.and_then(|s|s.swapout_pages)).and_then(|(a,b)|b.checked_sub(a)).is_some_and(|delta|delta<=max))
    }
}
fn pressure_sample()->Option<PressureSample> {
    let mem=std::fs::read_to_string("/proc/meminfo").ok()?;
    let metric=|name:&str|mem.lines().find_map(|line|line.strip_prefix(name))?.split_whitespace().next()?.parse::<u64>().ok().map(|n|n/1024);
    let total=metric("SwapTotal:")?; let free=metric("SwapFree:")?;
    let psi=std::fs::read_to_string("/proc/pressure/memory").ok()?;
    let avg=psi.lines().find(|line|line.starts_with("full "))?.split_whitespace().find_map(|v|v.strip_prefix("avg10="))?.parse().ok()?;
    let io=std::fs::read_to_string("/proc/pressure/io").ok().and_then(|p|p.lines().find(|l|l.starts_with("full ")).and_then(|l|l.split_whitespace().find_map(|v|v.strip_prefix("avg10=")).and_then(|v|v.parse().ok())));
    let swapout=std::fs::read_to_string("/proc/vmstat").ok().and_then(|p|p.lines().find_map(|l|l.strip_prefix("pswpout ")).and_then(|v|v.parse().ok()));
    Some(PressureSample { available_mb:metric("MemAvailable:")?,swap_used_mb:total.checked_sub(free)?,memory_psi_avg10:avg,io_psi_avg10:io,swapout_pages:swapout })
}

#[derive(Default)]
struct State {
    slots: Vec<Slot>,
    serial: u64,
    waiting: BTreeMap<String, u32>,
    /// Names with a `docker run` still in flight: the daemon may yet create
    /// them, so "No such container" is not final for these.
    live: std::collections::BTreeSet<String>,
    #[cfg(unix)]
    scoped: BTreeMap<String, scoped_receipts::Record>,
    #[cfg(unix)]
    scoped_runtimes: BTreeMap<String, Arc<scoped_runtime::Runtime>>,
}

pub struct Pool {
    classes: BTreeMap<String, JobClass>,
    budget: Budget,
    physical_admission_min_free_mb: Option<u64>,
    verified_images: Mutex<std::collections::BTreeSet<String>>,
    pressure_guard: Option<PressureGuard>,
    pressure_tripped: std::sync::atomic::AtomicBool,
    pressure_armed: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    pressure_fixture_override:Option<bool>,
    #[cfg(unix)]
    scoped_controller:Option<Arc<scoped_admission::Controller>>,
    docker: String,
    state: Mutex<State>,
    changed: Notify,
    http: reqwest::Client,
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

/// Holds one task's claim on a slot. Dropping it (task done, failed, or its
/// future cancelled at a deadline) either frees the claim or retires the
/// container, so no path leaks a reservation.
struct Lease {
    pool: Arc<Pool>,
    name: String,
    /// Retire the container on drop: not yet started, cold, or possibly
    /// still working on a request nobody waits for.
    remove: bool,
    /// An incomplete response has unknown execution state; retain the slot.
    hold_unknown: bool,
}
impl Drop for Lease {
    fn drop(&mut self) {
        if self.hold_unknown { return; }
        // One lock: no other request can pick the slot between release and retirement.
        let drained = {
            let mut state = self.pool.state.lock().unwrap();
            state.slots.iter_mut().find(|s| s.name == self.name).is_some_and(|slot| {
                slot.busy = slot.busy.saturating_sub(1);
                slot.last_used_ms = now_ms();
                slot.removing |= self.remove;
                slot.removing && slot.busy == 0
            })
        };
        if drained {
            self.pool.retire(vec![self.name.clone()]);
        }
        self.pool.changed.notify_waiters();
    }
}

struct Waiting(Arc<Pool>, String);
impl Drop for Waiting {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        if let Some(n) = state.waiting.get_mut(&self.1) { *n = n.saturating_sub(1); }
    }
}

impl Pool {
    pub fn new(classes: BTreeMap<String, JobClass>, budget: Budget) -> Arc<Self> {
        let pool = Self::with_docker(classes, budget, std::env::var("MESH_DOCKER").unwrap_or_else(|_| "docker".into()));
        // Names never repeat across restarts, so a pool cannot remove a container it did not create.
        pool.state.lock().unwrap().serial = now_ms().saturating_mul(1000);
        pool
    }

    pub fn with_docker(classes: BTreeMap<String, JobClass>, budget: Budget, docker: String) -> Arc<Self> {
        Arc::new(Self {
            classes,
            budget,
            physical_admission_min_free_mb: None,
            verified_images: Mutex::default(),
            pressure_guard: None,
            pressure_tripped: std::sync::atomic::AtomicBool::new(false),
            pressure_armed: std::sync::atomic::AtomicBool::new(true),
            #[cfg(test)]
            pressure_fixture_override:None,
            #[cfg(unix)]
            scoped_controller:None,
            docker,
            state: Mutex::default(),
            changed: Notify::new(),
            http: reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none()).build().expect("http client"),
        })
    }

    pub fn set_pressure_guard(pool:&mut Arc<Self>,guard:PressureGuard)->Result<()> {
        anyhow::ensure!(guard.valid() && pool.physical_admission_min_free_mb.is_some_and(|floor|guard.min_available_mb>=floor),"invalid pressure guard");
        let pool=Arc::get_mut(pool).context("pool already shared")?;
        if guard.max_swapout_pages_per_interval.is_some() { pool.pressure_armed.store(false,std::sync::atomic::Ordering::SeqCst); }
        pool.pressure_guard=Some(guard);
        Ok(())
    }

    fn pressure_ok(&self)->bool {
        #[cfg(test)]
        if let Some(allowed)=self.pressure_fixture_override{
            return allowed && self.pressure_armed.load(std::sync::atomic::Ordering::SeqCst)
                && !self.pressure_tripped.load(std::sync::atomic::Ordering::SeqCst);
        }
        self.pressure_armed.load(std::sync::atomic::Ordering::SeqCst) && !self.pressure_tripped.load(std::sync::atomic::Ordering::SeqCst)
            && self.pressure_guard.is_none_or(|g|g.allows(pressure_sample()))
    }

    async fn trip_pressure(&self) {
        self.pressure_tripped.store(true,std::sync::atomic::Ordering::SeqCst);
        let names={ let mut state=self.state.lock().unwrap(); state.slots.iter_mut().map(|slot| {slot.removing=true; slot.name.clone()}).collect::<Vec<_>>() };
        self.changed.notify_waiters();
        self.remove_confirmed(&names).await;
        #[cfg(unix)]
        {
            // Preserve immediate existing pressure removal, then reconcile
            // scoped workers through their retained supervisor. It waits for
            // the admitted task to observe the removal/complete; the receipt
            // still holds the resource reservation and facade meantime.
            let scopes:Vec<_>=self.state.lock().unwrap().scoped_runtimes.values().cloned().collect();
            for runtime in scopes {runtime.schedule_retirement();}
        }
    }

    pub async fn pressure_loop(self:Arc<Self>) {
        let Some(guard)=self.pressure_guard else { return; };
        let mut previous=pressure_sample();
        if !guard.allows(previous) { self.trip_pressure().await; return; }
        loop {
            tokio::time::sleep(Duration::from_millis(guard.interval_ms)).await;
            let current=pressure_sample();
            if !guard.allows_transition(previous,current) { self.trip_pressure().await; return; }
            self.pressure_armed.store(true,std::sync::atomic::Ordering::SeqCst);
            previous=current;
        }
    }

    pub fn with_physical_admission(classes: BTreeMap<String, JobClass>, budget: Budget, docker: String, min_free_mb: u64) -> Arc<Self> {
        let mut pool=Self::with_docker(classes,budget,docker);
        Arc::get_mut(&mut pool).unwrap().physical_admission_min_free_mb=Some(min_free_mb);
        pool.state.lock().unwrap().serial=now_ms().saturating_mul(1000);
        pool
    }

    fn has_headroom(&self, class: &JobClass, slots: &[Slot]) -> bool {
        let Some(floor)=self.physical_admission_min_free_mb else { return true; };
        if !bounded_cpu(class) { return false; }
        let reserved=slots.iter().try_fold(0u64,|sum,slot|sum.checked_add(slot.ram_mb));
        let required=reserved.and_then(|n|n.checked_add(class.ram_mb)).and_then(|n|n.checked_add(floor));
        required.zip(crate::load::ram()).is_some_and(|(needed,available)|available>=needed)
    }

    pub async fn verify_local_images(&self) {
        if self.physical_admission_min_free_mb.is_none() { return; }
        let mut verified=std::collections::BTreeSet::new();
        for class in self.classes.values() {
            let digest=class.image.strip_prefix("sha256:").unwrap_or("");
            if digest.len()!=64 || !digest.bytes().all(|b|b.is_ascii_hexdigit()) { continue; }
            let result=tokio::time::timeout(Duration::from_secs(5),Command::new(&self.docker).args(["image","inspect","--format","{{.Id}}",&class.image]).kill_on_drop(true).output()).await;
            if result.is_ok_and(|r|r.is_ok_and(|out|out.status.success() && String::from_utf8_lossy(&out.stdout).trim()==class.image)) { verified.insert(class.image.clone()); }
        }
        *self.verified_images.lock().unwrap()=verified;
    }

    pub fn classes(&self) -> Vec<String> {
        let mut classes:Vec<_>=self.classes.keys().filter(|name| !unverified_scoped_class(name)).cloned().collect();
        #[cfg(unix)]
        if self.scoped_controller.as_ref().is_some_and(|c|c.eligible_now(self,false)) {
            classes.push(crate::scoped_gigaam::CLASS.into());
        }
        classes
    }

    pub fn provisionable_classes(&self) -> Vec<String> {
        if self.physical_admission_min_free_mb.is_none() { return self.classes(); }
        if !self.pressure_ok() { return vec![]; }
        #[cfg(unix)]
        let scoped=self.scoped_controller.as_ref().is_some_and(|c|c.eligible_now(self,false));
        let state=self.state.lock().unwrap();
        let mut classes:Vec<String>=self.classes.iter().filter_map(|(name,class)| {
            if unverified_scoped_class(name) { return None; }
            if !self.verified_images.lock().unwrap().contains(&class.image) { return None; }
            let eligible=match plan_admit(name,class,&state.slots,self.budget) {
                Admit::Use { .. } => true,
                Admit::Start { evict } => evict.is_empty() && self.has_headroom(class,&state.slots),
                _ => false,
            };
            eligible.then(||name.clone())
        }).collect();
        #[cfg(unix)]
        if scoped{classes.push(crate::scoped_gigaam::CLASS.into());}
        classes
    }

    /// Classes with a running container on this host, advertised for stickiness.
    pub fn warm_classes(&self) -> Vec<String> {
        #[cfg(unix)]
        let scoped=self.scoped_controller.as_ref().is_some_and(|c|c.eligible_now(self,true));
        let state = self.state.lock().unwrap();
        let mut warm: Vec<String> = state.slots.iter()
            .filter(|s| s.port.is_some() && !s.removing && !unverified_scoped_class(&s.class)).map(|s| s.class.clone()).collect();
        #[cfg(unix)]
        if scoped{warm.push(crate::scoped_gigaam::CLASS.into());}
        warm.sort();
        warm.dedup();
        warm
    }

    pub fn queue_len(&self) -> u32 {
        let state = self.state.lock().unwrap();
        state.waiting.values().sum::<u32>() + state.slots.iter().map(|s| s.busy).sum::<u32>()
    }

    /// Discover old labels, but do not assume their owner or busy state.
    pub async fn cleanup_orphans(&self) {
        let out = Command::new(&self.docker)
            .args(["ps", "-aq", "--filter", "label=mesh-core.job=1"])
            .output().await;
        if let Ok(out) = out {
            let count = String::from_utf8_lossy(&out.stdout).split_whitespace().count();
            if count > 0 { eprintln!("mesh-core: {count} previously labelled containers left untouched for reconciliation"); }
        }
    }

    /// Unload idle containers past their class limit, forever.
    pub async fn reap_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            self.reap_once().await;
        }
    }

    async fn reap_once(&self){
        let victims = {
            let mut state = self.state.lock().unwrap();
            let mut victims = plan_reap(&state.slots, &self.classes, now_ms());
            victims.extend(state.slots.iter().filter(|s| s.removing && s.busy == 0).map(|s| s.name.clone()));
            #[cfg(unix)]
            if self.pressure_tripped.load(std::sync::atomic::Ordering::SeqCst) {
                // Retain uncertain scoped work, but keep retrying actual
                // pressure-triggered Docker/lease reconciliation.
                victims.extend(state.scoped_runtimes.keys().cloned());
            }
            let mut seen=std::collections::BTreeSet::new();
            victims.retain(|name|seen.insert(name.clone()));
            for slot in state.slots.iter_mut().filter(|s| victims.contains(&s.name)) { slot.removing = true; }
            victims
        };
        #[cfg(unix)]
        let victims={
            let (scopes,ordinary)={
                let state=self.state.lock().unwrap();
                let scopes:Vec<_>=victims.iter().filter_map(|name|state.scoped_runtimes.get(name).cloned()).collect();
                let ordinary:Vec<_>=victims.into_iter().filter(|name|!state.scoped_runtimes.contains_key(name)).collect();
                (scopes,ordinary)
            };
            for runtime in scopes{runtime.schedule_retirement();}
            ordinary
        };
        self.remove_confirmed(&victims).await;
    }

    /// Mark slots as removing (they keep their resources) and remove them in
    /// the background; the reaper retries failures.
    /// Slots with tasks still running are only marked; the last lease to
    /// drain removes them.
    fn retire(self: &Arc<Self>, names: Vec<String>) {
        let names: Vec<String> = {
            let mut state = self.state.lock().unwrap();
            for slot in state.slots.iter_mut().filter(|s| names.contains(&s.name)) { slot.removing = true; }
            state.slots.iter().filter(|s| names.contains(&s.name) && s.busy == 0).map(|s| s.name.clone()).collect()
        };
        if names.is_empty() { return; }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let pool = self.clone();
            runtime.spawn(async move { pool.remove_confirmed(&names).await });
        }
    }

    /// Remove containers one by one; forget a slot only once docker confirms
    /// its own container is gone and no `docker run` for it is still running.
    async fn remove_confirmed(&self, names: &[String]) -> bool {
        let mut all = true;
        for name in names {
            #[cfg(unix)]
            if self.state.lock().unwrap().scoped.get(name).is_some_and(|scope|scope.docker_gone) {
                // The ordinary reaper cannot free a scoped reservation or
                // stop its facade. Broker reconciliation and scope shutdown
                // are still pending, and the confirmed absence is retained.
                all=false;
                continue;
            }
            // Only a removal that starts after `docker run` exited is final;
            // the run's own exit path removes a retired slot again.
            let started_live = self.state.lock().unwrap().live.contains(name);
            let out = Command::new(&self.docker).args(["rm", "-f", name]).output().await;
            let gone = out.is_ok_and(|o| o.status.success() || String::from_utf8_lossy(&o.stderr).contains("No such container"));
            let mut state = self.state.lock().unwrap();
            if gone && !started_live && !state.live.contains(name) {
                #[cfg(unix)]
                if let Some(scope)=state.scoped.get_mut(name) {
                    scope.docker_gone=true;
                    all=false;
                    continue;
                }
                state.slots.retain(|s| &s.name != name);
            } else {
                all = false;
            }
        }
        self.changed.notify_waiters();
        all
    }

    /// Run `docker run` in a task of its own so a cancelled caller cannot
    /// orphan a container: the name stays live until the CLI exits, and a
    /// slot retired meanwhile is removed right after.
    async fn docker_run(self: &Arc<Self>, name: &str, argv: Vec<String>, input: Option<Vec<u8>>) -> Result<std::process::Output> {
        {
            let mut state=self.state.lock().unwrap();
            anyhow::ensure!(self.pressure_ok() && state.slots.iter().any(|slot|slot.name==name && !slot.removing),"job reservation revoked");
            state.live.insert(name.to_owned());
        }
        let pool = self.clone();
        let name = name.to_owned();
        tokio::spawn(async move {
            let output = async {
                let mut child = Command::new(&pool.docker)
                    .args(&argv)
                    .stdin(if input.is_some() { std::process::Stdio::piped() } else { std::process::Stdio::null() })
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::null())
                    .spawn()?;
                let stdin = child.stdin.take();
                let feed = async move {
                    if let (Some(mut stdin), Some(input)) = (stdin, input) {
                        stdin.write_all(&input).await?;
                    }
                    Ok::<_, std::io::Error>(())
                };
                // Wait for the CLI even if feeding stdin fails: it may still create the container.
                let (fed, output) = tokio::join!(feed, child.wait_with_output());
                let output = output?;
                fed?;
                Ok::<_, anyhow::Error>(output)
            }.await;
            let retired = {
                let mut state = pool.state.lock().unwrap();
                state.live.remove(&name);
                state.slots.iter().any(|s| s.name == name && s.removing)
            };
            if retired { pool.remove_confirmed(&[name]).await; }
            output
        }).await?
    }

    /// Once admitted, work keeps its reservation even if the caller disconnects.
    pub async fn run(self: &Arc<Self>, class_name: &str, input: &[u8]) -> Result<Vec<u8>> {
        self.run_with_warm_only(class_name,input,false).await
    }

    pub async fn run_with_warm_only(self: &Arc<Self>, class_name: &str, input: &[u8], warm_only:bool) -> Result<Vec<u8>> {
        if unverified_scoped_class(class_name) {
            #[cfg(unix)]
            {
                let controller=self.scoped_controller.as_ref().ok_or(scoped_admission::Unavailable)?;
                return controller.dispatch(self,input,warm_only).await;
            }
            #[cfg(not(unix))]
            bail!("GigaAM scoped GPU admission unavailable");
        }
        anyhow::ensure!(self.pressure_ok(),"pressure guard unavailable");
        let mut class = self.classes.get(class_name).context("unsupported task class")?.clone();
        if self.physical_admission_min_free_mb.is_some() {
            anyhow::ensure!(bounded_cpu(&class),"physical admission requires bounded CPU and no swap");
            let digest=class.image.strip_prefix("sha256:").unwrap_or("");
            anyhow::ensure!(digest.len()==64 && digest.bytes().all(|b|b.is_ascii_hexdigit()),"physical admission requires pinned image");
            anyhow::ensure!(self.verified_images.lock().unwrap().contains(&class.image),"pinned image not verified locally");
            class.docker_args.push("--pull=never".into());
        }
        {
            let mut state = self.state.lock().unwrap();
            let waiting = state.waiting.entry(class_name.to_owned()).or_default();
            if *waiting >= class.max_queue { bail!("job queue full"); }
            *waiting += 1;
        }
        let waiting = Waiting(self.clone(), class_name.to_owned());
        let (lease, evict, start) = loop {
            let notified = self.changed.notified();
            let decision = {
                let mut state = self.state.lock().unwrap();
                anyhow::ensure!(self.pressure_ok(),"pressure guard unavailable");
                match plan_admit(class_name, &class, &state.slots, self.budget) {
                    Admit::Use { name } => {
                        let slot = state.slots.iter_mut().find(|s| s.name == name).expect("planned slot");
                        slot.busy += 1;
                        Some((name, Vec::new(), false))
                    }
                    Admit::Start { evict } => {
                        if warm_only { bail!("no ready warm slot"); }
                        if self.physical_admission_min_free_mb.is_some() && (!evict.is_empty() || !self.has_headroom(&class,&state.slots)) {
                            bail!("physical admission unavailable");
                        }
                        for slot in state.slots.iter_mut().filter(|s| evict.contains(&s.name)) { slot.removing = true; }
                        state.serial += 1;
                        let name = container_name(class_name, state.serial);
                        state.slots.push(Slot {
                            class: class_name.to_owned(), name: name.clone(), vram_mb: class.vram_mb,
                            ram_mb: class.ram_mb, busy: 1, last_used_ms: now_ms(), port: None, removing: false,
                        });
                        Some((name, evict, true))
                    }
                    Admit::Wait if warm_only => bail!("no ready warm slot"),
                    Admit::Wait => None,
                    Admit::Never => bail!("job class does not fit this host"),
                }
            };
            match decision {
                // The guard exists before any await, so cancellation releases it.
                Some((name, evict, start)) => break (Lease { pool: self.clone(), name, remove: start, hold_unknown:false }, evict, start),
                None => notified.await,
            }
        };
        drop(waiting);
        let pool = self.clone();
        let input = input.to_vec();
        let result=tokio::spawn(async move { pool.run_admitted(class, input, lease, evict, start).await }).await?;
        anyhow::ensure!(self.pressure_ok(),"pressure guard tripped");
        result
    }

    async fn run_admitted(self: &Arc<Self>, class: JobClass, input: Vec<u8>, mut lease: Lease, evict: Vec<String>, start: bool) -> Result<Vec<u8>> {
        anyhow::ensure!(self.remove_confirmed(&evict).await, "could not unload idle job container");
        match &class.invoke {
            Invoke::Stdin { .. } => {
                lease.remove = true; // Cold: the container never outlives its task.
                self.run_stdin(&class, &lease.name, &input).await
            }
            Invoke::Http { port, path, content_type, health_path, .. } => {
                if start {
                    let host_port = self.start_http(&class, &lease.name, *port, health_path.as_deref()).await?;
                    if let Some(slot) = self.state.lock().unwrap().slots.iter_mut().find(|s| s.name == lease.name) {
                        slot.port = Some(host_port);
                    }
                }
                let host_port = self.state.lock().unwrap().slots.iter()
                    .find(|s| s.name == lease.name).and_then(|s| s.port).context("job slot lost")?;
                // A failed or truncated response does not prove execution stopped.
                lease.remove = false;
                lease.hold_unknown = true;
                match self.invoke_http(host_port,path,content_type,input).await {
                    HttpCompletion::Complete {result,retire}=> {
                        lease.hold_unknown=false; lease.remove=retire; result
                    }
                    HttpCompletion::Unknown(error)=>Err(error),
                }
            }
        }
    }

    async fn invoke_http(&self,host_port:u16,path:&str,content_type:&str,input:Vec<u8>)->HttpCompletion {
        let reply=match self.http.post(format!("http://127.0.0.1:{host_port}{path}"))
            .header("content-type",content_type).body(input).send().await {
            Ok(reply)=>reply,Err(_)=>return HttpCompletion::Unknown(anyhow!("job container unreachable")),
        };
        if !reply.status().is_success() {
            let code=reply.status().as_u16();
            let error=anyhow!("job container answered {code}");
            let complete=tokio::time::timeout(Duration::from_secs(5),drain(reply)).await.unwrap_or(false);
            if complete {return HttpCompletion::Complete{result:Err(error),retire:!(400..500).contains(&code)};}
            return HttpCompletion::Unknown(error);
        }
        match read_capped(reply,MAX_RESULT).await {
            Ok(body)=>HttpCompletion::Complete{result:Ok(body),retire:false},
            Err(error)=>HttpCompletion::Unknown(error),
        }
    }

    async fn run_stdin(self: &Arc<Self>, class: &JobClass, name: &str, input: &[u8]) -> Result<Vec<u8>> {
        let output = self.docker_run(name, docker_run_argv(class, name), Some(input.to_vec())).await?;
        anyhow::ensure!(output.status.success(), "job container failed");
        Ok(output.stdout)
    }

    async fn start_http(self: &Arc<Self>, class: &JobClass, name: &str, port: u16, health: Option<&str>) -> Result<u16> {
        let out = self.docker_run(name, docker_run_argv(class, name), None).await?;
        anyhow::ensure!(out.status.success(), "job container did not start");
        self.wait_http_port(class,name,port,health,false).await
    }

    async fn wait_http_port(&self,class:&JobClass,name:&str,port:u16,health:Option<&str>,scoped:bool)->Result<u16>{
        let mut command=Command::new(&self.docker);
        command.args(["port",name,&format!("{port}/tcp")]);
        let out=if scoped{
            tokio::time::timeout(Duration::from_secs(5),command.kill_on_drop(true).output()).await??
        }else{command.output().await?};
        let mapped = String::from_utf8_lossy(&out.stdout);
        let host_port: u16 = if scoped {
            anyhow::ensure!(out.status.success() && mapped.lines().count()==1,
                "scoped worker port not exclusively loopback");
            mapped.lines().next().and_then(|line|line.strip_prefix("127.0.0.1:"))
                .and_then(|port|port.trim().parse::<u16>().ok()).filter(|p|*p!=0)
                .context("scoped worker port not exclusively loopback")?
        }else{
            mapped.lines().next().and_then(|l|l.rsplit(':').next())
                .and_then(|p|p.trim().parse().ok()).context("job container port unknown")?
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(class.startup_s);
        loop {
            let ready = match health {
                Some(path) => self.http.get(format!("http://127.0.0.1:{host_port}{path}"))
                    .timeout(Duration::from_secs(2)).send().await
                    .is_ok_and(|r| r.status().is_success()),
                // docker-proxy accepts TCP before the app listens, so require an HTTP answer.
                None => self.http.get(format!("http://127.0.0.1:{host_port}/"))
                    .timeout(Duration::from_secs(2)).send().await.is_ok(),
            };
            if ready { return Ok(host_port); }
            if tokio::time::Instant::now() >= deadline { bail!("job container not ready"); }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}

enum HttpCompletion {
    Complete { result:Result<Vec<u8>>, retire:bool },
    Unknown(anyhow::Error),
}

fn bounded_cpu(class:&JobClass)->bool {
    if class.vram_mb!=0 || class.ram_mb==0 { return false; }
    let args=&class.docker_args;
    let cpus:Vec<_>=args.windows(2).filter(|w|w[0]=="--cpus").map(|w|w[1].parse::<f64>()).collect();
    let swaps:Vec<_>=args.windows(2).filter(|w|w[0]=="--memory-swap").map(|w|w[1].as_str()).collect();
    cpus.len()==1 && cpus[0].as_ref().is_ok_and(|n|n.is_finite() && *n>0.0 && *n<=64.0)
        && swaps==[format!("{}m",class.ram_mb)]
        && !args.iter().any(|a|a=="--memory" || a.starts_with("--memory=") || a.starts_with("--cpus=") || a.starts_with("--memory-swap=") || a=="--gpus" || a.starts_with("--gpus="))
}

/// Every way this host can serve a task class.
pub struct Executors {
    pub argv: BTreeMap<String, Vec<String>>,
    pub pool: Option<Arc<Pool>>,
}

impl Executors {
    pub fn new(argv: BTreeMap<String, Vec<String>>, jobs: BTreeMap<String, JobClass>, budget: Budget, min_free_mb: Option<u64>, guard: Option<PressureGuard>) -> Result<Self> {
        let mut pool = (!jobs.is_empty()).then(|| match min_free_mb {
            Some(floor)=>Pool::with_physical_admission(jobs,budget,std::env::var("MESH_DOCKER").unwrap_or_else(|_|"docker".into()),floor),
            None=>Pool::new(jobs,budget),
        });
        if let Some(guard)=guard { Pool::set_pressure_guard(pool.as_mut().context("pressure guard requires job pool")?,guard)?; }
        #[cfg(unix)]
        if let Some(pool)=pool.as_mut(){
            match scoped_admission::Controller::from_operator_env(pool){
                Ok(Some(controller))=>{
                    Arc::get_mut(pool).context("Pool already shared before scoped startup")?.scoped_controller=Some(controller.clone());
                    scoped_admission::Controller::start_refresh_loop(pool,&controller);
                }
                Ok(None)=>{},
                Err(_)=>eprintln!("mesh-core: scoped GigaAM operator profile not verified; class disabled"),
            }
        }
        Ok(Self { argv, pool })
    }

    pub fn classes(&self) -> Vec<String> {
        let mut classes: Vec<String> = self.argv.keys().filter(|name| !unverified_scoped_class(name)).cloned()
            .chain(self.pool.iter().flat_map(|p| p.classes()))
            .collect();
        classes.sort();
        classes.dedup();
        classes
    }

    pub fn provisionable_classes(&self) -> Vec<String> {
        let mut classes:Vec<_>=self.argv.keys().filter(|name| !unverified_scoped_class(name)).cloned().chain(self.pool.iter().flat_map(|p|p.provisionable_classes())).collect();
        classes.sort(); classes.dedup(); classes
    }

    pub async fn run(&self, class: &str, input: &[u8]) -> Result<Vec<u8>> {
        self.run_with_warm_only(class,input,false).await
    }

    pub async fn run_with_warm_only(&self, class: &str, input: &[u8], warm_only:bool) -> Result<Vec<u8>> {
        if unverified_scoped_class(class) {
            #[cfg(unix)]
            {
                let pool=self.pool.as_ref().filter(|p|p.classes.contains_key(class)).ok_or(scoped_admission::Unavailable)?;
                return pool.run_with_warm_only(class,input,warm_only).await;
            }
            #[cfg(not(unix))]
            bail!("GigaAM scoped GPU admission unavailable");
        }
        if let Some(pool) = self.pool.as_ref().filter(|p| p.classes.contains_key(class)) {
            return pool.run_with_warm_only(class, input, warm_only).await;
        }
        anyhow::ensure!(!warm_only,"no ready warm slot");
        let argv = self.argv.get(class).context("unsupported task class")?;
        crate::iroh_transport::run_executor(argv, input).await
    }
}

/// Largest result a job may return; matches the task input limit.
const MAX_RESULT: usize = 32 << 20;

/// Reads a reply into memory, failing (and so retiring the container) past `cap` bytes.
async fn read_capped(mut reply: reqwest::Response, cap: usize) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(c) = reply.chunk().await? {
        anyhow::ensure!(body.len() + c.len() <= cap, "job result larger than {cap} bytes");
        body.extend_from_slice(&c);
    }
    Ok(body)
}

/// Reads and discards an error reply, up to 1 MiB (callers also bound it to 5 s); true only when it ended cleanly.
async fn drain(mut reply: reqwest::Response) -> bool {
    let mut left: usize = 1 << 20;
    loop {
        match reply.chunk().await {
            Ok(None) => return true,
            Ok(Some(c)) if c.len() <= left => left -= c.len(),
            _ => return false,
        }
    }
}

#[cfg(test)]
mod pressure_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    #[tokio::test]
    async fn unverified_gigaam_class_is_not_advertised_or_executed() {
        let dir=tempfile::tempdir().unwrap();
        let docker=dir.path().join("docker");
        let hit=dir.path().join("docker-called");
        std::fs::write(&docker,format!("#!/bin/sh\ntouch '{}'\nexit 1\n",hit.display())).unwrap();
        std::fs::set_permissions(&docker,std::fs::Permissions::from_mode(0o755)).unwrap();
        let class=JobClass {image:format!("sha256:{}","a".repeat(64)),invoke:Invoke::Http {port:9000,path:"/mesh/gigaam".into(),content_type:"application/json".into(),health_path:Some("/health".into()),args:vec!["mesh-provider".into(),"--port".into(),"9000".into()]},vram_mb:2000,ram_mb:4096,idle_unload_s:120,concurrency:1,max_queue:1,startup_s:1,docker_args:vec![],env:BTreeMap::new()};
        let pool=Pool::with_docker(BTreeMap::from([(crate::scoped_gigaam::CLASS.into(),class)]),Budget{vram_mb:4000,ram_mb:8192},docker.to_str().unwrap().into());
        assert!(!pool.provisionable_classes().contains(&crate::scoped_gigaam::CLASS.to_owned()));
        assert!(pool.run(crate::scoped_gigaam::CLASS,b"x").await.is_err());
        assert!(!hit.exists());
    }
    #[tokio::test]
    async fn direct_executor_cannot_advertise_or_bypass_gigaam_scope() {
        let dir=tempfile::tempdir().unwrap();
        let hit=dir.path().join("executor-called");
        let executor=Executors::new(BTreeMap::from([(crate::scoped_gigaam::CLASS.into(),
            vec!["/bin/sh".into(),"-c".into(),format!("touch '{}'",hit.display())])]),
            BTreeMap::new(),Budget::default(),None,None).unwrap();
        assert!(!executor.classes().contains(&crate::scoped_gigaam::CLASS.into()));
        assert!(!executor.provisionable_classes().contains(&crate::scoped_gigaam::CLASS.into()));
        assert!(executor.run(crate::scoped_gigaam::CLASS,b"x").await.is_err());
        assert!(!hit.exists());
    }
    #[tokio::test]
    async fn pressure_trip_keeps_reservation_until_removal_is_confirmed() {
        let dir=tempfile::tempdir().unwrap();
        let docker=dir.path().join("docker");
        std::fs::write(&docker,"#!/bin/sh\nexit 1\n").unwrap();
        std::fs::set_permissions(&docker,std::fs::Permissions::from_mode(0o755)).unwrap();
        let pool=Pool::with_physical_admission(BTreeMap::new(),Budget::default(),docker.to_str().unwrap().into(),1);
        pool.state.lock().unwrap().slots.push(Slot {class:"fixture".into(),name:"owned".into(),vram_mb:0,ram_mb:10,busy:1,last_used_ms:0,port:Some(1),removing:false});
        pool.trip_pressure().await;
        { let state=pool.state.lock().unwrap(); assert_eq!(state.slots.len(),1); assert!(state.slots[0].removing); }
        assert!(!pool.pressure_ok());
        std::fs::write(&docker,"#!/bin/sh\nexit 0\n").unwrap();
        assert!(pool.remove_confirmed(&["owned".into()]).await);
        assert!(pool.state.lock().unwrap().slots.is_empty());
        assert!(!pool.pressure_ok());
    }

    #[tokio::test]
    async fn pressure_trip_during_launch_retains_and_then_releases_reservation() {
        let dir=tempfile::tempdir().unwrap(); let docker=dir.path().join("docker");
        std::fs::write(&docker,format!("#!/bin/sh\ncase \"$1\" in image) echo sha256:{};; run) sleep 0.3; echo result;; rm) exit 0;; esac\n","a".repeat(64))).unwrap();
        std::fs::set_permissions(&docker,std::fs::Permissions::from_mode(0o755)).unwrap();
        let class=JobClass { image:format!("sha256:{}","a".repeat(64)),invoke:Invoke::Stdin {args:vec![]},vram_mb:0,ram_mb:1,idle_unload_s:1,concurrency:1,max_queue:1,startup_s:1,docker_args:vec!["--cpus".into(),"1".into(),"--memory-swap".into(),"1m".into()],env:BTreeMap::new() };
        let mut pool=Pool::with_physical_admission(BTreeMap::from([("fixture".into(),class)]),Budget {vram_mb:0,ram_mb:2},docker.to_str().unwrap().into(),0);
        Pool::set_pressure_guard(&mut pool,PressureGuard {min_available_mb:1,max_swap_used_mb:u64::MAX,max_memory_psi_avg10:100.0,interval_ms:100,max_io_psi_avg10:None,max_swapout_pages_per_interval:None}).unwrap();
        pool.verify_local_images().await;
        let worker=pool.clone(); let call=tokio::spawn(async move {worker.run("fixture",b"x").await});
        tokio::time::timeout(Duration::from_secs(3),async { while pool.state.lock().unwrap().live.is_empty() { tokio::time::sleep(Duration::from_millis(10)).await; } }).await.unwrap();
        pool.trip_pressure().await;
        { let state=pool.state.lock().unwrap(); assert_eq!(state.slots.len(),1); assert!(state.slots[0].removing); }
        assert!(call.await.unwrap().is_err());
        tokio::time::timeout(Duration::from_secs(3),async { while !pool.state.lock().unwrap().slots.is_empty() { tokio::time::sleep(Duration::from_millis(10)).await; } }).await.unwrap();
    }
}
