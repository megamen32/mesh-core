#![cfg(unix)]
use anyhow::{bail, Result};
use mesh_core::jobs::{Invoke, JobClass};
use mesh_core::scoped_gigaam::{Config, Evidence, Phase, Plan, Removal, StartOutcome, CLASS};
use mesh_core::scoped_gigaam_supervisor::{Effects, Supervisor};
use std::path::PathBuf;

fn plan() -> Plan {
    let config = Config {
        launcher: PathBuf::from("/opt/mesh/bin/gigaam-scope"),
        launcher_sha256: "a".repeat(64), state_root: PathBuf::from("/run/mesh/gigaam"),
        broker_port: 17777, model_cache: PathBuf::from("/srv/gigaam-cache"), cpu_limit: 3,
    };
    let class = JobClass { image: format!("sha256:{}", "b".repeat(64)),
        invoke: Invoke::Http {port: 9000, path: "/mesh/gigaam".into(), content_type: "application/json".into(),
            health_path: Some("/health".into()), args: vec!["mesh-provider".into(), "--port".into(), "9000".into()]},
        vram_mb:2000, ram_mb:4096,idle_unload_s:120,concurrency:1,max_queue:16,startup_s:300,
        docker_args:vec![],env:Default::default() };
    Plan::new(&config, CLASS, &class, [11;16], Evidence {
        verified_local_image:true,trusted_launcher:true,scope_root_private:true,physical_admission:true,
        pressure_ok:true,broker_admission:true,orphan_inventory_complete:true,unresolved_orphans:0,
    }).unwrap()
}

struct Fake {
    events: Vec<&'static str>,
    ready: bool,
    start: StartOutcome,
    remove: Removal,
    reconciled: bool,
    alive: bool,
    stopped: bool,
}
impl Default for Fake {
    fn default() -> Self { Self {events:vec![], ready:true, start:StartOutcome::Started,
        remove:Removal::Confirmed, reconciled:true, alive:true, stopped:true} }
}
impl Effects for Fake {
    type Child = &'static str;
    fn launch_scope(&mut self, _: &Plan) -> Result<Self::Child> {
        self.events.push("scope"); Ok("scoped-child")
    }
    fn scope_ready(&mut self, _: &Plan, child: &mut Self::Child) -> Result<()> {
        assert_eq!(*child, "scoped-child"); self.events.push("ready");
        if !self.ready { bail!("socket not ready"); } Ok(())
    }
    fn scope_alive(&mut self, _: &Plan, _: &mut Self::Child) -> Result<bool> {
        self.events.push("alive"); Ok(self.alive)
    }
    fn start_container(&mut self, _: &Plan, argv: &[String]) -> Result<StartOutcome> {
        self.events.push("docker-start");
        assert!(argv.iter().any(|a| a=="CUDABROKER_UNIX_SOCKET=/run/mesh-gigaam.sock"));
        assert!(!argv.iter().any(|a| a=="--privileged" || a=="--network"));
        Ok(self.start)
    }
    fn remove_container(&mut self, _: &Plan, _: &str) -> Result<Removal> {
        self.events.push("docker-remove"); Ok(self.remove)
    }
    fn broker_reconciled(&mut self, _: &Plan) -> Result<bool> {
        self.events.push("broker-reconcile"); Ok(self.reconciled)
    }
    fn stop_scope(&mut self, _: &Plan, _: &mut Self::Child) -> Result<bool> {
        self.events.push("scope-stop"); Ok(self.stopped)
    }
}

#[test]
fn no_container_before_verified_socket() {
    let mut fake=Fake {ready:false,..Default::default()};
    let mut supervisor=Supervisor::new(plan(), "meshjob-stt-gigaam-v3-1".into()).unwrap();
    assert!(supervisor.start(&mut fake).is_err());
    assert_eq!(fake.events, ["scope","ready"]);
    assert_eq!(supervisor.phase(), Phase::Quarantined);
    assert!(supervisor.holds_scope());
    assert!(supervisor.holds_reservation());
}

#[test]
fn failed_remove_holds_scope_and_reconciles_then_stops() {
    let mut fake=Fake::default();
    let mut supervisor=Supervisor::new(plan(), "meshjob-stt-gigaam-v3-1".into()).unwrap();
    supervisor.start(&mut fake).unwrap();
    assert_eq!(fake.events, ["scope","ready","docker-start"]);
    supervisor.begin_task(&mut fake).unwrap();
    supervisor.finish_task(true).unwrap();

    fake.remove=Removal::Unknown;
    assert!(!supervisor.retire(&mut fake).unwrap());
    assert!(supervisor.holds_scope());
    assert!(supervisor.holds_reservation());
    assert!(!fake.events.contains(&"scope-stop"));
    fake.remove=Removal::Confirmed; fake.reconciled=false;
    assert!(!supervisor.retire(&mut fake).unwrap());
    assert!(supervisor.holds_scope());
    assert!(supervisor.holds_reservation());
    assert!(!fake.events.contains(&"scope-stop"));
    fake.reconciled=true; fake.stopped=false;
    assert!(!supervisor.retire(&mut fake).unwrap());
    assert!(supervisor.holds_scope());
    assert!(supervisor.holds_reservation());
    fake.stopped=true;
    assert!(supervisor.retire(&mut fake).unwrap());
    assert!(!supervisor.holds_scope());
    assert!(!supervisor.holds_reservation());
    assert_eq!(fake.events, ["scope","ready","docker-start","alive","docker-remove","docker-remove",
        "broker-reconcile","broker-reconcile","scope-stop","scope-stop"]);
}

#[test]
fn unknown_task_or_start_never_reaped_or_replaced() {
    let mut fake=Fake::default();
    let mut s=Supervisor::new(plan(), "meshjob-stt-gigaam-v3-1".into()).unwrap();
    s.start(&mut fake).unwrap(); s.begin_task(&mut fake).unwrap(); s.finish_task(false).unwrap();
    assert!(s.retire(&mut fake).is_err());
    assert!(s.start(&mut fake).is_err());
    assert!(s.begin_task(&mut fake).is_err());
    assert!(s.holds_scope());
    assert!(!fake.events.contains(&"docker-remove"));

    let mut fake=Fake {start:StartOutcome::Unknown,..Default::default()};
    let mut s=Supervisor::new(plan(), "meshjob-stt-gigaam-v3-2".into()).unwrap();
    assert!(s.start(&mut fake).is_err());
    assert_eq!(s.phase(),Phase::Quarantined);
    assert!(s.retire(&mut fake).is_err());
    assert!(s.holds_scope());
    assert!(!fake.events.contains(&"scope-stop"));
}

#[test]
fn confirmed_absent_docker_start_reconciles_before_stop() {
    let mut fake=Fake {start:StartOutcome::ConfirmedAbsent,..Default::default()};
    let mut s=Supervisor::new(plan(), "meshjob-stt-gigaam-v3-1".into()).unwrap();
    assert!(s.start(&mut fake).is_err());
    assert_eq!(s.phase(),Phase::ContainerGone);
    assert!(s.retire(&mut fake).unwrap());
    assert_eq!(fake.events, ["scope","ready","docker-start","broker-reconcile","scope-stop"]);
}

#[test]
fn facade_death_and_wrong_slot_name_fail_closed() {
    assert!(Supervisor::<Fake>::new(plan(), "foreign-container".into()).is_err());
    let mut fake=Fake::default();
    let mut s=Supervisor::new(plan(), "meshjob-stt-gigaam-v3-1".into()).unwrap();
    s.start(&mut fake).unwrap(); fake.alive=false;
    assert!(s.begin_task(&mut fake).is_err());
    assert_eq!(s.phase(),Phase::Quarantined);
    assert!(s.holds_reservation());
    assert!(!fake.events.contains(&"docker-remove"));
}

use mesh_core::scoped_gigaam_supervisor::{ContainerReceipts, HostEffects};
use sha2::{Digest, Sha256};
use std::{fs, os::unix::fs::{FileTypeExt, PermissionsExt}, time::Duration};

const FAKE_LAUNCHER: &str = include_str!("fixtures/gigaam_scope_fake.py");

fn fixture_plan(mismatch: bool) -> (tempfile::TempDir, Plan) {
    let dir=tempfile::Builder::new().prefix("mg-").tempdir_in("/tmp").unwrap();
    let root=dir.path().canonicalize().unwrap();
    let scope_root=root.join("scope");
    fs::create_dir(&scope_root).unwrap();
    fs::set_permissions(&scope_root,fs::Permissions::from_mode(0o700)).unwrap();
    let launcher=root.join("gigaam-scope");
    fs::write(&launcher,FAKE_LAUNCHER).unwrap();
    fs::set_permissions(&launcher,fs::Permissions::from_mode(0o700)).unwrap();
    let model_cache=root.join("gigaam-cache");
    fs::create_dir(&model_cache).unwrap();
    let cfg=Config{launcher,launcher_sha256:if mismatch { "a".repeat(64) }
        else {data_encoding::HEXLOWER.encode(&Sha256::digest(FAKE_LAUNCHER.as_bytes()))},
        state_root:scope_root,broker_port:1,model_cache,cpu_limit:3};
    let class=JobClass{image:format!("sha256:{}", "b".repeat(64)),invoke:Invoke::Http{port:9000,
        path:"/mesh/gigaam".into(),content_type:"application/json".into(),health_path:Some("/health".into()),
        args:vec!["mesh-provider".into(),"--port".into(),"9000".into()]},
        vram_mb:2000,ram_mb:4096,idle_unload_s:120,concurrency:1,max_queue:16,startup_s:300,
        docker_args:vec![],env:Default::default()};
    let plan=Plan::new(&cfg,CLASS,&class,[12;16],Evidence{
        verified_local_image:true,trusted_launcher:true,scope_root_private:true,physical_admission:true,
        pressure_ok:true,broker_admission:true,orphan_inventory_complete:true,unresolved_orphans:0}).unwrap();
    (dir,plan)
}

struct FakeDocker { events:Vec<&'static str>, removed:bool, reconciled:bool }
impl ContainerReceipts for FakeDocker {
    fn start(&mut self,plan:&Plan,argv:&[String])->Result<StartOutcome>{
        assert!(fs::symlink_metadata(plan.socket())?.file_type().is_socket());
        assert!(argv.iter().any(|a|a=="CUDABROKER_UNIX_SOCKET=/run/mesh-gigaam.sock"));
        self.events.push("docker-start"); Ok(StartOutcome::Started)
    }
    fn remove(&mut self,plan:&Plan,_:&str)->Result<Removal>{
        assert!(plan.socket().exists()); self.events.push("docker-remove");
        Ok(if self.removed {Removal::Confirmed} else {Removal::Unknown})
    }
    fn broker_reconciled(&mut self,plan:&Plan)->Result<bool>{
        assert!(plan.socket().exists()); self.events.push("reconcile"); Ok(self.reconciled)
    }
}

#[test]
fn actual_pinned_local_facade_waits_for_docker_and_broker_receipts() {
    let (_dir,plan)=fixture_plan(false);
    let socket=plan.socket().to_owned();
    let marker=plan.private_dir().join("generation");
    let mut e=HostEffects::new(FakeDocker{events:vec![],removed:false,reconciled:false},
        Duration::from_secs(3),Duration::from_secs(2)).unwrap();
    let mut s=Supervisor::new(plan,"meshjob-stt-gigaam-v3-3".into()).unwrap();
    s.start(&mut e).unwrap();
    assert!(socket.exists() && marker.exists());
    assert!(!s.retire(&mut e).unwrap());
    assert!(socket.exists());
    e.receipts.removed=true;
    assert!(!s.retire(&mut e).unwrap());
    assert!(socket.exists() && s.holds_scope());
    e.receipts.reconciled=true;
    assert!(s.retire(&mut e).unwrap());
    assert!(!socket.exists() && marker.exists() && !s.holds_scope());
    assert_eq!(e.receipts.events,["docker-start","docker-remove","docker-remove","reconcile","reconcile"]);
}

#[test]
fn checksum_mismatch_or_stale_generation_never_start_docker() {
    let (_dir,plan)=fixture_plan(true);
    let generation=plan.private_dir().to_owned();
    let mut e=HostEffects::new(FakeDocker{events:vec![],removed:true,reconciled:true},
        Duration::from_secs(1),Duration::from_secs(1)).unwrap();
    let mut s=Supervisor::new(plan,"meshjob-stt-gigaam-v3-4".into()).unwrap();
    assert!(s.start(&mut e).is_err());
    assert!(e.receipts.events.is_empty() && !generation.exists());
    let (_dir,plan)=fixture_plan(false);
    fs::create_dir(plan.private_dir()).unwrap();
    let generation=plan.private_dir().to_owned();
    let mut s=Supervisor::new(plan,"meshjob-stt-gigaam-v3-5".into()).unwrap();
    assert!(s.start(&mut e).is_err());
    assert!(e.receipts.events.is_empty() && generation.exists());
}
