//! Isolated effects orchestration for one exact GigaAM generation.
//!
//! No Pool wiring or automatic activation. The existing Pool remains
//! responsible for real physical/GPU admission and Docker operation receipts.
//! An adapter must never declare confirmed removal while a Docker run is live.
use crate::scoped_gigaam::{Generation, Phase, Plan, Removal, StartOutcome};
use anyhow::{bail, ensure, Context, Result};

/// Trusted, host-local effects only. A remote task must not implement or
/// configure these. Return Unknown for ambiguous Docker outcomes. Reconcile
/// with the actual broker only after Docker confirmed no container or live run.
pub trait Effects {
    type Child;
    fn launch_scope(&mut self, plan: &Plan) -> Result<Self::Child>;
    fn scope_ready(&mut self, plan: &Plan, child: &mut Self::Child) -> Result<()>;
    fn scope_alive(&mut self, plan: &Plan, child: &mut Self::Child) -> Result<bool>;
    fn start_container(&mut self, plan: &Plan, argv: &[String]) -> Result<StartOutcome>;
    fn remove_container(&mut self, plan: &Plan, owned_name: &str) -> Result<Removal>;
    fn broker_reconciled(&mut self, plan: &Plan) -> Result<bool>;
    fn stop_scope(&mut self, plan: &Plan, child: &mut Self::Child) -> Result<bool>;
}

/// Retains the launcher handle until the ordered removal and reconciliation
/// steps are proven. Drop must not kill the facade or release a GPU lease:
/// process loss means its generation must be discovered by orphan inventory.
pub struct Supervisor<E: Effects> {
    plan: Plan,
    name: String,
    generation: Generation,
    child: Option<E::Child>,
}

impl<E: Effects> Supervisor<E> {
    pub fn new(plan: Plan, name: String) -> Result<Self> {
        let serial = name.strip_prefix("meshjob-stt-gigaam-v3-").unwrap_or("");
        ensure!(!serial.is_empty() && serial.len() <= 20 && serial.bytes().all(|b|b.is_ascii_digit()),
                "expected the owned exact GigaAM slot name");
        Ok(Self {plan,name,generation:Generation::new(),child:None})
    }

    pub fn phase(&self) -> Phase { self.generation.phase() }
    pub fn profile(&self) -> &str { self.plan.profile() }
    pub fn slot_name(&self) -> &str { &self.name }
    pub(crate) fn private_dir(&self)->&std::path::Path{self.plan.private_dir()}
    pub fn holds_scope(&self) -> bool { self.child.is_some() }
    pub fn holds_reservation(&self) -> bool { self.generation.holds_reservation() }

    pub fn start(&mut self, effects: &mut E) -> Result<()> {
        self.generation.begin_scope()?;
        match effects.launch_scope(&self.plan) {
            Ok(child) => self.child = Some(child),
            Err(err) => {
                self.generation.scope_lost()?;
                return Err(err.context("scope launch outcome unresolved"));
            }
        }
        if let Err(err) = effects.scope_ready(&self.plan, self.child.as_mut().context("scope handle lost")?) {
            self.generation.scope_lost()?;
            return Err(err.context("scope socket unverified"));
        }
        self.generation.scope_ready()?;
        self.generation.begin_docker()?;
        match effects.start_container(&self.plan, &self.plan.docker_argv(&self.name)) {
            Ok(outcome) => {
                self.generation.docker_started(outcome)?;
                ensure!(outcome == StartOutcome::Started, "scoped Docker start not confirmed");
                Ok(())
            }
            Err(err) => {
                self.generation.docker_started(StartOutcome::Unknown)?;
                Err(err.context("scoped Docker start outcome unresolved"))
            }
        }
    }

    pub fn verify_idle(&mut self, effects: &mut E) -> Result<()> {
        ensure!(self.phase() == Phase::Idle, "scoped job is not idle");
        match effects.scope_alive(&self.plan, self.child.as_mut().context("scope handle lost")?) {
            Ok(true) => Ok(()),
            Ok(false) => {
                self.generation.scope_lost()?;
                bail!("scoped broker unavailable")
            }
            Err(err) => {
                self.generation.scope_lost()?;
                Err(err.context("scoped broker liveness unresolved"))
            }
        }
    }

    pub fn begin_task(&mut self, effects: &mut E) -> Result<()> {
        self.verify_idle(effects)?;
        self.generation.begin_task()
    }

    /// Only a complete result confirms the end of a task.
    pub fn finish_task(&mut self, complete: bool) -> Result<()> {
        self.generation.finish_task(complete)
    }

    pub fn pressure_retire(&mut self, effects: &mut E, guard_tripped: bool) -> Result<bool> {
        self.generation.begin_pressure_removal(guard_tripped)?;
        self.retire(effects)
    }

    pub fn retire(&mut self, effects: &mut E) -> Result<bool> {
        if self.phase() == Phase::Idle { self.generation.begin_removal()?; }
        ensure!(matches!(self.phase(), Phase::Removing | Phase::ContainerGone | Phase::Reconciled | Phase::Retired),
                "scope retirement is not yet safe");
        if self.phase() == Phase::Removing {
            // On an error or uncertain result remain Removing and retain both
            // child and resource reservation. The normal reaper may retry.
            let outcome = effects.remove_container(&self.plan, &self.name)?;
            self.generation.docker_removed(outcome)?;
            if outcome != Removal::Confirmed { return Ok(false); }
        }
        if self.phase() == Phase::ContainerGone {
            if !effects.broker_reconciled(&self.plan)? { return Ok(false); }
            self.generation.broker_reconciled()?;
        }
        if self.phase() == Phase::Reconciled {
            if !effects.stop_scope(&self.plan, self.child.as_mut().context("scope handle unresolved")?)? {
                return Ok(false);
            }
            self.generation.stop_scope()?;
            self.child = None;
        }
        Ok(self.phase() == Phase::Retired)
    }
}

use sha2::{Digest, Sha256};
use std::{
    fs::{self, Metadata, OpenOptions},
    io::Read,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    os::unix::process::CommandExt,
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

fn uid() -> u32 { unsafe { libc::geteuid() } }
fn identity(meta: &Metadata) -> (u64, u64) { (meta.dev(), meta.ino()) }
fn mode(meta: &Metadata) -> u32 { meta.mode() & 0o7777 }
fn private_dir(path: &Path) -> Result<Metadata> {
    let meta=fs::symlink_metadata(path)?;
    ensure!(path.canonicalize()? == path && meta.is_dir() && meta.uid()==uid() && mode(&meta)==0o700,
        "scope generation directory is not owner-private/canonical");
    Ok(meta)
}

/// Read-only count of prior generation artifacts in a verified private
/// root. Any entry, including a retained marker from a clean exit, requires
/// trusted reconciliation before the next supervisor can admit jobs. Never
/// infer safety from a missing socket or automatically unlink old artifacts.
#[cfg(feature = "transport-iroh")]
pub(crate) fn unresolved_generation_count(root: &Path) -> Result<((u64,u64),usize)> {
    unresolved_generation_count_except(root,None)
}
#[cfg(feature = "transport-iroh")]
pub(crate) fn unresolved_generation_count_except(root:&Path,current:Option<&str>)->Result<((u64,u64),usize)> {
    use std::os::unix::fs::FileTypeExt;
    let expected=identity(&private_dir(root)?);
    let mut count=0usize;
    let mut observed_current=false;
    for entry in fs::read_dir(root)? {
        let entry=entry?;
        if current.is_some_and(|p|entry.file_name().to_str()==Some(p)){
            let dir=entry.path();private_dir(&dir)?;
            let p=current.unwrap();
            ensure!(private_text(&dir.join("generation"),&format!("{p}\n"))?
                && matches!(fs::symlink_metadata(dir.join("retired")),Err(e) if e.kind()==std::io::ErrorKind::NotFound),
                "current scope marker changed or already retired");
            let socket=fs::symlink_metadata(dir.join("gigaam.sock"))?;
            ensure!(socket.file_type().is_socket() && socket.uid()==uid() && mode(&socket)==0o600,
                "current scope socket unverified");
            observed_current=true;
            continue;
        }
        if !retired_generation(&entry.path()).unwrap_or(false) {
            count=count.checked_add(1).context("scope generation inventory overflow")?;
        }
    }
    ensure!(current.is_none()||observed_current,"current scope generation missing");
    ensure!(identity(&private_dir(root)?)==expected,"scope root changed during inventory");
    Ok((expected,count))
}

fn profile_name(value:&str)->bool {
    value.len()==36 && value.bytes().enumerate().all(|(i,b)|
        if matches!(i,8|13|18|23){b==b'-'}else{b.is_ascii_digit()||(b'a'..=b'f').contains(&b)})
}
fn private_text(path:&Path,expected:&str)->Result<bool>{
    let before=match fs::symlink_metadata(path){
        Ok(m)=>m,Err(e) if e.kind()==std::io::ErrorKind::NotFound=>return Ok(false),Err(e)=>return Err(e.into()),
    };
    ensure!(before.is_file() && before.uid()==uid() && mode(&before)==0o600 && before.len()==expected.len() as u64,
        "invalid scope receipt file");
    let mut f=OpenOptions::new().read(true).custom_flags(libc::O_NOFOLLOW).open(path)?;
    ensure!(identity(&f.metadata()?)==identity(&before),"scope receipt file replaced");
    let mut value=String::new();
    (&mut f).take(expected.len() as u64+1).read_to_string(&mut value)?;
    Ok(value==expected)
}
fn retired_generation(directory:&Path)->Result<bool>{
    private_dir(directory)?;
    let profile=directory.file_name().and_then(|n|n.to_str()).context("invalid scope generation name")?;
    ensure!(profile_name(profile),"invalid scope generation name");
    if fs::symlink_metadata(directory.join("gigaam.sock")).is_ok(){return Ok(false)}
    ensure!(matches!(fs::symlink_metadata(directory.join("gigaam.sock")),Err(e) if e.kind()==std::io::ErrorKind::NotFound),
        "unverified retired socket");
    Ok(private_text(&directory.join("generation"),&format!("{profile}\n"))?
        && private_text(&directory.join("retired"),&format!("retired-v1:{profile}\n"))?)
}

/// Only the actual receipt adapter calls this after confirmed Docker absence,
/// broker absence and an owned stopped facade. A durable marker distinguishes
/// a reconciled prior generation from an unresolved startup orphan. Never
/// remove a previous generation or reuse its UUID/socket.
pub(crate) fn record_retired_generation(directory:&Path,profile:&str)->Result<()>{
    use std::io::Write;
    private_dir(directory)?;
    ensure!(directory.file_name().and_then(|n|n.to_str())==Some(profile) && profile_name(profile)
        && private_text(&directory.join("generation"),&format!("{profile}\n"))?,
        "scope generation mismatch before retirement");
    ensure!(matches!(fs::symlink_metadata(directory.join("gigaam.sock")),Err(e) if e.kind()==std::io::ErrorKind::NotFound),
        "scope socket still exists");
    let marker=directory.join("retired");
    let text=format!("retired-v1:{profile}\n");
    match OpenOptions::new().write(true).create_new(true).mode(0o600)
        .custom_flags(libc::O_NOFOLLOW).open(&marker){
        Ok(mut f)=>{f.write_all(text.as_bytes())?;f.sync_all()?;}
        Err(e) if e.kind()==std::io::ErrorKind::AlreadyExists=>{
            ensure!(private_text(&marker,&text)?,"conflicting scoped retirement receipt");
        }
        Err(e)=>return Err(e.into()),
    }
    std::fs::File::open(directory)?.sync_all()?;
    Ok(())
}

/// Verify the exact installed launcher immediately before execution. Parent
/// chain and executable cannot be writable by an untrusted UID; host root
/// and the supervisor's own UID are the trusted operator boundary. A
/// root-owned sticky directory (e.g. /tmp) cannot replace another user's
/// protected child. The sealed wrapper/interpreter installation itself is
/// still a prerequisite of the independently verified Plan.
fn verify_launcher(plan: &Plan) -> Result<()> {
    verify_launcher_artifact(plan.launcher(),plan.launcher_sha256())
}

#[cfg_attr(not(feature = "transport-iroh"), allow(dead_code))]
pub(crate) fn verify_launcher_artifact(path: &Path,sha256:&str) -> Result<()> {
    ensure!(path.is_absolute() && path.canonicalize()?==path,
        "launcher path is not canonical");
    for parent in path.ancestors().skip(1) {
        let m=fs::symlink_metadata(parent)?;
        ensure!(m.is_dir() && (m.uid()==0 || m.uid()==uid()) &&
            (mode(&m)&0o022==0 || (m.uid()==0 && mode(&m)&0o1000!=0)),
            "launcher parent is untrusted/writable");
    }
    let before=fs::symlink_metadata(path)?;
    ensure!(before.is_file() && (before.uid()==0 || before.uid()==uid()) &&
        mode(&before)&0o022==0 && mode(&before)&0o111!=0 && before.len()<=1024*1024,
        "launcher is not a pinned executable");
    let mut file=OpenOptions::new().read(true).custom_flags(libc::O_NOFOLLOW).open(path)?;
    let opened=file.metadata()?;
    ensure!(identity(&before)==identity(&opened), "launcher replaced before verification");
    let mut bytes=Vec::new();
    (&mut file).take(1024*1024+1).read_to_end(&mut bytes)?;
    ensure!(bytes.len()<=1024*1024 &&
        data_encoding::HEXLOWER.encode(&Sha256::digest(&bytes))==sha256,
        "launcher checksum mismatch");
    let after=fs::symlink_metadata(path)?;
    ensure!(identity(&after)==identity(&opened) && after.mode()==opened.mode() && after.len()==opened.len(),
        "launcher replaced during verification");
    Ok(())
}

fn marker_matches(plan: &Plan) -> Result<bool> {
    let marker=plan.private_dir().join("generation");
    let meta=match fs::symlink_metadata(&marker) {
        Ok(m)=>m,
        Err(e) if e.kind()==std::io::ErrorKind::NotFound=>return Ok(false),
        Err(e)=>return Err(e.into()),
    };
    ensure!(meta.is_file() && meta.uid()==uid() && mode(&meta)==0o600 && meta.len()==37,
        "scope generation marker is invalid");
    let mut f=OpenOptions::new().read(true).custom_flags(libc::O_NOFOLLOW).open(marker)?;
    ensure!(identity(&f.metadata()?)==identity(&meta), "generation marker replaced");
    let mut text=String::new();
    (&mut f).take(38).read_to_string(&mut text)?;
    ensure!(text==format!("{}\n",plan.profile()), "scope generation mismatch");
    Ok(true)
}

/// Actual local subprocess boundary. Intentionally has no kill-on-drop:
/// callers must retain the handle, and startup/shutdown failures leave the
/// generation directory for trusted orphan inventory and reconciliation.
pub struct LocalFacade {
    child: Child,
    dir_identity: (u64,u64),
    socket_identity: Option<(u64,u64)>,
    sent_term: bool,
}

impl LocalFacade {
    /// Creates only the fresh private directory and starts the pinned local
    /// facade. This is not invoked until a verified Plan and slot exist.
    pub fn launch(plan: &Plan) -> Result<Self> {
        let root=plan.private_dir().parent().context("missing scope root")?;
        private_dir(root)?;
        verify_launcher(plan)?;
        // create_dir is exclusive even if the old path is a stale symlink.
        let mut dir=fs::DirBuilder::new();
        dir.mode(0o700).create(plan.private_dir())?;
        let created=private_dir(plan.private_dir())?;
        // Recheck after directory preparation; launch exact argv without shell.
        verify_launcher(plan)?;
        let mut command=Command::new(plan.launcher());
        command.args(plan.launcher_args()).env_clear()
            .env("PATH", "/usr/bin:/bin").env("LANG", "C")
            .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
        // Reduce, never broaden, the child filesystem creation mask. This
        // async-signal-safe call is effective only in the spawned child.
        unsafe { command.pre_exec(|| { libc::umask(0o077); Ok(()) }); }
        let child=command.spawn()?;
        Ok(Self {child,dir_identity:identity(&created),socket_identity:None,sent_term:false})
    }

    fn check_socket(&mut self, plan: &Plan) -> Result<bool> {
        use std::os::unix::fs::FileTypeExt;
        ensure!(identity(&private_dir(plan.private_dir())?)==self.dir_identity,
            "scope directory replaced");
        if self.child.try_wait()?.is_some() { return Ok(false); }
        if !marker_matches(plan)? { return Ok(false); }
        let socket=match fs::symlink_metadata(plan.socket()) {
            Ok(m)=>m,
            Err(e) if e.kind()==std::io::ErrorKind::NotFound=>return Ok(false),
            Err(e)=>return Err(e.into()),
        };
        ensure!(socket.file_type().is_socket() && socket.uid()==uid() && mode(&socket)&0o077==0,
            "scope socket is not a private owned socket");
        ensure!(self.socket_identity.is_none_or(|expected|expected==identity(&socket)),
            "scope socket replaced");
        // The facade binds/listens then sets 0600. Owner-only mode during
        // this short startup window is not ready yet; never probe with a
        // real broker request or block trying to connect to a full backlog.
        if mode(&socket)!=0o600 { return Ok(false); }
        self.socket_identity=Some(identity(&socket));
        Ok(true)
    }

    /// Run from a blocking supervisor task, not the async scheduler thread.
    pub fn wait_ready(&mut self, plan: &Plan, timeout: Duration) -> Result<()> {
        let deadline=Instant::now()+timeout;
        loop {
            if self.check_socket(plan)? { return Ok(()); }
            ensure!(self.child.try_wait()?.is_none(), "scoped launcher exited before readiness");
            ensure!(Instant::now()<deadline, "scoped socket readiness timed out");
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    pub fn alive(&mut self, plan: &Plan) -> Result<bool> {
        ensure!(self.socket_identity.is_some(), "scope was never verified");
        self.check_socket(plan)
    }

    /// Call only from the Supervisor after confirmed Docker removal and
    /// trusted broker reconciliation. Do not SIGKILL, unlink or remove
    /// stale paths; an uncertain child stays retained for operator recovery.
    pub fn stop_confirmed(&mut self, plan: &Plan, timeout: Duration) -> Result<bool> {
        ensure!(identity(&private_dir(plan.private_dir())?)==self.dir_identity, "scope directory replaced");
        if self.child.try_wait()?.is_none() && !self.sent_term {
            let pid=i32::try_from(self.child.id()).context("invalid scoped child pid")?;
            // The owned child has not been reaped; its pid cannot be reused
            // by another process while it exits. Never target a pid read
            // from a marker, job payload or arbitrary process search.
            let rc=unsafe { libc::kill(pid, libc::SIGTERM) };
            if rc!=0 && self.child.try_wait()?.is_none() {
                return Err(std::io::Error::last_os_error().into());
            }
            self.sent_term=true;
        }
        let deadline=Instant::now()+timeout;
        while self.child.try_wait()?.is_none() {
            if Instant::now()>=deadline { return Ok(false); }
            std::thread::sleep(Duration::from_millis(25));
        }
        match fs::symlink_metadata(plan.socket()) {
            Err(e) if e.kind()==std::io::ErrorKind::NotFound=>marker_matches(plan),
            Ok(_)=>Ok(false),
            Err(e)=>Err(e.into()),
        }
    }
}

/// Adapter boundary to the existing Docker slot and trusted broker receipt
/// checks. The runtime, not a task, implements this and must retain any live
/// docker-run receipt so absence cannot be claimed while it may create a slot.
pub trait ContainerReceipts {
    fn start(&mut self, plan: &Plan, argv: &[String]) -> Result<StartOutcome>;
    fn remove(&mut self, plan: &Plan, owned_name: &str) -> Result<Removal>;
    fn broker_reconciled(&mut self, plan: &Plan) -> Result<bool>;
}

/// Host-local effect implementation for the facade; Docker and broker
/// reconciliation remain the existing runtime's explicit receipt boundaries.
/// Invoke in a dedicated blocking supervisor, never on the async reactor.
pub struct HostEffects<C: ContainerReceipts> {
    pub receipts: C,
    ready_timeout: Duration,
    stop_timeout: Duration,
}

impl<C: ContainerReceipts> HostEffects<C> {
    pub fn new(receipts: C, ready_timeout: Duration, stop_timeout: Duration) -> Result<Self> {
        ensure!(!ready_timeout.is_zero() && ready_timeout<=Duration::from_secs(300)
            && !stop_timeout.is_zero() && stop_timeout<=Duration::from_secs(30),
            "invalid scoped supervisor timeout");
        Ok(Self {receipts,ready_timeout,stop_timeout})
    }
}

impl<C: ContainerReceipts> Effects for HostEffects<C> {
    type Child=LocalFacade;
    fn launch_scope(&mut self, plan: &Plan) -> Result<Self::Child> { LocalFacade::launch(plan) }
    fn scope_ready(&mut self, plan: &Plan, child: &mut Self::Child) -> Result<()> {
        child.wait_ready(plan,self.ready_timeout)
    }
    fn scope_alive(&mut self, plan: &Plan, child: &mut Self::Child) -> Result<bool> { child.alive(plan) }
    fn start_container(&mut self, plan: &Plan, argv: &[String]) -> Result<StartOutcome> {
        self.receipts.start(plan,argv)
    }
    fn remove_container(&mut self, plan: &Plan, owned_name: &str) -> Result<Removal> {
        self.receipts.remove(plan,owned_name)
    }
    fn broker_reconciled(&mut self, plan: &Plan) -> Result<bool> {
        self.receipts.broker_reconciled(plan)
    }
    fn stop_scope(&mut self, plan: &Plan, child: &mut Self::Child) -> Result<bool> {
        child.stop_confirmed(plan,self.stop_timeout)
    }
}


#[cfg(all(test,feature="transport-iroh"))]
pub(crate) static TEST_SCOPE_LOCK:tokio::sync::Mutex<()>=tokio::sync::Mutex::const_new(());

// Preserve the production launcher's cleared env. Fixture-only scripts use
// the test runner's actual Python interpreter rather than an OS shim, which
// can serialize startup under a parallel test suite.
#[cfg(all(test,feature="transport-iroh"))]
pub(crate) fn fixture_launcher_bytes(source:&str)->String {
    let python=std::env::var_os("PATH").and_then(|path|std::env::split_paths(&path)
        .map(|dir|dir.join("python3")).find(|path|path.is_file()))
        .and_then(|path|path.canonicalize().ok())
        .expect("Python 3 fixture interpreter");
    format!("#!{}\n{}",python.display(),source.lines().skip(1).collect::<Vec<_>>().join("\n"))
}
