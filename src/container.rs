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

#[derive(Default)]
struct State {
    slots: Vec<Slot>,
    serial: u64,
    waiting: BTreeMap<String, u32>,
}

pub struct Pool {
    classes: BTreeMap<String, JobClass>,
    budget: Budget,
    docker: String,
    state: Mutex<State>,
    changed: Notify,
    http: reqwest::Client,
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

/// Releases a slot reservation even when the task future is dropped at its deadline.
struct Lease<'a> {
    pool: &'a Pool,
    name: String,
    remove: bool,
}
impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut state = self.pool.state.lock().unwrap();
        if self.remove {
            state.slots.retain(|s| s.name != self.name);
            // Best effort: a cold or failed container must not outlive its task.
            let _ = std::process::Command::new(&self.pool.docker)
                .args(["rm", "-f", &self.name])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn();
        } else if let Some(slot) = state.slots.iter_mut().find(|s| s.name == self.name) {
            slot.busy = slot.busy.saturating_sub(1);
            slot.last_used_ms = now_ms();
        }
        drop(state);
        self.pool.changed.notify_waiters();
    }
}

struct Waiting<'a>(&'a Pool, String);
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        if let Some(n) = state.waiting.get_mut(&self.1) { *n = n.saturating_sub(1); }
    }
}

impl Pool {
    pub fn new(classes: BTreeMap<String, JobClass>, budget: Budget) -> Arc<Self> {
        Self::with_docker(classes, budget, std::env::var("MESH_DOCKER").unwrap_or_else(|_| "docker".into()))
    }

    pub fn with_docker(classes: BTreeMap<String, JobClass>, budget: Budget, docker: String) -> Arc<Self> {
        Arc::new(Self {
            classes,
            budget,
            docker,
            state: Mutex::default(),
            changed: Notify::new(),
            http: reqwest::Client::builder().no_proxy().build().expect("http client"),
        })
    }

    pub fn classes(&self) -> Vec<String> { self.classes.keys().cloned().collect() }

    /// Classes with a running container on this host, advertised for stickiness.
    pub fn warm_classes(&self) -> Vec<String> {
        let state = self.state.lock().unwrap();
        let mut warm: Vec<String> = state.slots.iter().filter(|s| s.port.is_some()).map(|s| s.class.clone()).collect();
        warm.sort();
        warm.dedup();
        warm
    }

    pub fn queue_len(&self) -> u32 {
        let state = self.state.lock().unwrap();
        state.waiting.values().sum::<u32>() + state.slots.iter().map(|s| s.busy).sum::<u32>()
    }

    /// Remove leftovers of an earlier process before serving.
    pub async fn cleanup_orphans(&self) {
        let out = Command::new(&self.docker)
            .args(["ps", "-aq", "--filter", "label=mesh-core.job=1"])
            .output().await;
        if let Ok(out) = out {
            let ids: Vec<String> = String::from_utf8_lossy(&out.stdout).split_whitespace().map(str::to_owned).collect();
            if !ids.is_empty() {
                let _ = Command::new(&self.docker).arg("rm").arg("-f").args(&ids).output().await;
            }
        }
    }

    /// Unload idle containers past their class limit, forever.
    pub async fn reap_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let victims = {
                let mut state = self.state.lock().unwrap();
                let victims = plan_reap(&state.slots, &self.classes, now_ms());
                state.slots.retain(|s| !victims.contains(&s.name));
                victims
            };
            if !victims.is_empty() {
                self.remove(&victims).await;
                self.changed.notify_waiters();
            }
        }
    }

    async fn remove(&self, names: &[String]) {
        if names.is_empty() { return; }
        let _ = Command::new(&self.docker).arg("rm").arg("-f").args(names).output().await;
    }

    /// Run one task. The caller bounds it with its deadline; dropping the
    /// future releases the reservation and removes a cold container.
    pub async fn run(&self, class_name: &str, input: &[u8]) -> Result<Vec<u8>> {
        let class = self.classes.get(class_name).context("unsupported task class")?;
        {
            let mut state = self.state.lock().unwrap();
            let waiting = state.waiting.entry(class_name.to_owned()).or_default();
            if *waiting >= class.max_queue { bail!("job queue full"); }
            *waiting += 1;
        }
        let waiting = Waiting(self, class_name.to_owned());
        let (lease, start) = loop {
            let notified = self.changed.notified();
            let decision = {
                let mut state = self.state.lock().unwrap();
                match plan_admit(class_name, class, &state.slots, self.budget) {
                    Admit::Use { name } => {
                        let slot = state.slots.iter_mut().find(|s| s.name == name).expect("planned slot");
                        slot.busy += 1;
                        Some((name, Vec::new(), false))
                    }
                    Admit::Start { evict } => {
                        state.slots.retain(|s| !evict.contains(&s.name));
                        state.serial += 1;
                        let name = container_name(class_name, state.serial);
                        state.slots.push(Slot {
                            class: class_name.to_owned(), name: name.clone(), vram_mb: class.vram_mb,
                            ram_mb: class.ram_mb, busy: 1, last_used_ms: now_ms(), port: None,
                        });
                        Some((name, evict, true))
                    }
                    Admit::Wait => None,
                    Admit::Never => bail!("job class does not fit this host"),
                }
            };
            match decision {
                Some((name, evict, start)) => {
                    self.remove(&evict).await;
                    let cold = matches!(class.invoke, Invoke::Stdin { .. });
                    break (Lease { pool: self, name, remove: cold }, start);
                }
                None => notified.await,
            }
        };
        drop(waiting);
        match &class.invoke {
            Invoke::Stdin { .. } => self.run_stdin(class, &lease.name, input).await,
            Invoke::Http { port, path, content_type, health_path, .. } => {
                let mut lease = lease;
                if start {
                    lease.remove = true; // A failed start must not leave a slot behind.
                    let host_port = self.start_http(class, &lease.name, *port, health_path.as_deref()).await?;
                    if let Some(slot) = self.state.lock().unwrap().slots.iter_mut().find(|s| s.name == lease.name) {
                        slot.port = Some(host_port);
                    }
                    lease.remove = false;
                }
                let host_port = self.state.lock().unwrap().slots.iter()
                    .find(|s| s.name == lease.name).and_then(|s| s.port).context("job slot lost")?;
                let reply = self.http
                    .post(format!("http://127.0.0.1:{host_port}{path}"))
                    .header("content-type", content_type.as_str())
                    .body(input.to_vec())
                    .send().await.map_err(|_| anyhow!("job container unreachable"))?;
                if !reply.status().is_success() {
                    bail!("job container answered {}", reply.status().as_u16());
                }
                Ok(reply.bytes().await?.to_vec())
            }
        }
    }

    async fn run_stdin(&self, class: &JobClass, name: &str, input: &[u8]) -> Result<Vec<u8>> {
        let mut child = Command::new(&self.docker)
            .args(docker_run_argv(class, name))
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let mut stdin = child.stdin.take().context("job stdin")?;
        let (_, output) = tokio::try_join!(
            async move { let r = stdin.write_all(input).await; drop(stdin); r },
            child.wait_with_output(),
        )?;
        anyhow::ensure!(output.status.success(), "job container failed");
        Ok(output.stdout)
    }

    async fn start_http(&self, class: &JobClass, name: &str, port: u16, health: Option<&str>) -> Result<u16> {
        let out = Command::new(&self.docker).args(docker_run_argv(class, name)).output().await?;
        anyhow::ensure!(out.status.success(), "job container did not start");
        let out = Command::new(&self.docker).args(["port", name, &format!("{port}/tcp")]).output().await?;
        let mapped = String::from_utf8_lossy(&out.stdout);
        let host_port: u16 = mapped.lines().next()
            .and_then(|l| l.rsplit(':').next()).and_then(|p| p.trim().parse().ok())
            .context("job container port unknown")?;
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

/// Every way this host can serve a task class.
pub struct Executors {
    pub argv: BTreeMap<String, Vec<String>>,
    pub pool: Option<Arc<Pool>>,
}

impl Executors {
    pub fn new(argv: BTreeMap<String, Vec<String>>, jobs: BTreeMap<String, JobClass>, budget: Budget) -> Self {
        let pool = (!jobs.is_empty()).then(|| Pool::new(jobs, budget));
        Self { argv, pool }
    }

    pub fn classes(&self) -> Vec<String> {
        let mut classes: Vec<String> = self.argv.keys().cloned()
            .chain(self.pool.iter().flat_map(|p| p.classes()))
            .collect();
        classes.sort();
        classes.dedup();
        classes
    }

    pub async fn run(&self, class: &str, input: &[u8]) -> Result<Vec<u8>> {
        if let Some(pool) = self.pool.as_ref().filter(|p| p.classes.contains_key(class)) {
            return pool.run(class, input).await;
        }
        let argv = self.argv.get(class).context("unsupported task class")?;
        crate::iroh_transport::run_executor(argv, input).await
    }
}
