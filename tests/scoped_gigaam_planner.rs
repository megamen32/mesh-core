use mesh_core::jobs::{Invoke, JobClass};
use mesh_core::scoped_gigaam::{Config, Evidence, Generation, Phase, Plan, Removal, StartOutcome, CLASS};
use std::{collections::BTreeMap, path::PathBuf};

fn config() -> Config {
    Config {
        launcher: PathBuf::from("/opt/mesh/bin/gigaam-scope"),
        launcher_sha256: "a".repeat(64),
        state_root: PathBuf::from("/run/mesh/gigaam"),
        broker_port: 17777,
        model_cache: PathBuf::from("/srv/verified/gigaam-cache"),
        cpu_limit: 3,
    }
}

fn class() -> JobClass {
    JobClass {
        image: format!("sha256:{}", "b".repeat(64)),
        invoke: Invoke::Http { port: 9000, path: "/mesh/gigaam".into(),
            content_type: "application/json".into(), health_path: Some("/health".into()),
            args: vec!["mesh-provider".into(), "--port".into(), "9000".into()] },
        vram_mb: 2000, ram_mb: 4096, idle_unload_s: 120, concurrency: 1,
        max_queue: 16, startup_s: 300, docker_args: vec![], env: BTreeMap::new(),
    }
}

fn eligible() -> Evidence {
    Evidence { verified_local_image: true, trusted_launcher: true, scope_root_private: true,
        physical_admission: true, pressure_ok: true, broker_admission: true, orphan_inventory_complete: true,
        unresolved_orphans: 0 }
}

#[test]
fn exact_plan_only_mounts_one_scope_socket_and_fixed_cache() {
    let plan = Plan::new(&config(), CLASS, &class(), [7;16], eligible()).unwrap();
    assert_eq!(plan.profile(), "07070707-0707-4707-8707-070707070707");
    assert_eq!(plan.launcher(), PathBuf::from("/opt/mesh/bin/gigaam-scope"));
    assert_eq!(plan.launcher_args(), vec![
        "--private-dir", "/run/mesh/gigaam/07070707-0707-4707-8707-070707070707",
        "--profile-id", "07070707-0707-4707-8707-070707070707",
        "--broker-port", "17777",
    ]);
    let argv = plan.docker_argv("meshjob-stt-gigaam-v3-1");
    assert!(argv.iter().any(|a| a == "CUDABROKER_UNIX_SOCKET=/run/mesh-gigaam.sock"));
    assert!(argv.iter().any(|a| a == "HF_HOME=/run/mesh-gigaam-model-cache"));
    let mounts: Vec<_> = argv.windows(2).filter(|p|p[0]=="--mount").map(|p|p[1].as_str()).collect();
    assert_eq!(mounts, vec![
        "type=bind,source=/run/mesh/gigaam/07070707-0707-4707-8707-070707070707/gigaam.sock,target=/run/mesh-gigaam.sock,readonly",
        "type=bind,source=/srv/verified/gigaam-cache,target=/run/mesh-gigaam-model-cache,readonly",
    ]);
    assert!(!argv.iter().any(|a| a=="--network" || a=="--privileged"));
    assert!(argv.iter().any(|a|a=="--pull=never"));
}

#[test]
fn rejects_overrides_and_incomplete_admission() {
    let mut changed = class();
    changed.docker_args = vec!["--network".into(), "host".into()];
    assert!(Plan::new(&config(), CLASS, &changed, [7;16], eligible()).is_err());
    changed = class();
    changed.env.insert("CUDABROKER_URL".into(), "http://untrusted".into());
    assert!(Plan::new(&config(), CLASS, &changed, [7;16], eligible()).is_err());
    assert!(Plan::new(&config(), "other", &class(), [7;16], eligible()).is_err());
    changed = class();
    changed.vram_mb = 2001;
    assert!(Plan::new(&config(), CLASS, &changed, [7;16], eligible()).is_err());
    let mut evidence = eligible();
    evidence.physical_admission = false;
    assert!(Plan::new(&config(), CLASS, &class(), [7;16], evidence).is_err());
    evidence = eligible(); evidence.unresolved_orphans = 1;
    assert!(Plan::new(&config(), CLASS, &class(), [7;16], evidence).is_err());
    evidence = eligible(); evidence.pressure_ok = false;
    assert!(Plan::new(&config(), CLASS, &class(), [7;16], evidence).is_err());
    evidence = eligible(); evidence.broker_admission = false;
    assert!(Plan::new(&config(), CLASS, &class(), [7;16], evidence).is_err());
}

#[test]
fn ready_socket_before_docker_and_confirmed_docker_removal_before_scope_stop() {
    let mut state = Generation::new();
    assert_eq!(state.phase(), Phase::Planned);
    assert!(state.begin_docker().is_err());
    state.begin_scope().unwrap();
    assert!(state.begin_docker().is_err());
    state.scope_ready().unwrap();
    state.begin_docker().unwrap();
    state.docker_started(StartOutcome::Started).unwrap();
    state.begin_task().unwrap();
    assert!(state.begin_removal().is_err());
    state.finish_task(true).unwrap();
    state.begin_removal().unwrap();
    assert!(state.stop_scope().is_err());
    state.docker_removed(Removal::Unknown).unwrap();
    assert!(state.stop_scope().is_err());
    assert!(state.broker_reconciled().is_err());
    state.docker_removed(Removal::Confirmed).unwrap();
    assert!(state.stop_scope().is_err());
    state.broker_reconciled().unwrap();
    state.stop_scope().unwrap();
    assert_eq!(state.phase(), Phase::Retired);
    assert!(state.begin_scope().is_err());
}

#[test]
fn unknown_execution_and_unknown_start_hold_scope_and_reservation() {
    let mut state = Generation::new();
    state.begin_scope().unwrap(); state.scope_ready().unwrap(); state.begin_docker().unwrap();
    state.docker_started(StartOutcome::Unknown).unwrap();
    assert_eq!(state.phase(), Phase::Quarantined);
    assert!(state.stop_scope().is_err());
    assert!(state.begin_removal().is_err());
    assert!(state.begin_task().is_err());
    assert!(state.holds_reservation());

    let mut state=Generation::new();
    state.begin_scope().unwrap(); state.scope_ready().unwrap(); state.begin_docker().unwrap();
    state.docker_started(StartOutcome::Started).unwrap();
    state.begin_task().unwrap();
    state.finish_task(false).unwrap();
    assert_eq!(state.phase(), Phase::Quarantined);
    assert!(state.begin_removal().is_err());
    assert!(state.stop_scope().is_err());
    assert!(state.holds_reservation());
    assert!(state.docker_removed(Removal::Confirmed).is_err());
}

#[test]
fn confirmed_absent_start_reconciles_before_scope_stop() {
    let mut state=Generation::new();
    state.begin_scope().unwrap(); state.scope_ready().unwrap(); state.begin_docker().unwrap();
    state.docker_started(StartOutcome::ConfirmedAbsent).unwrap();
    assert!(state.holds_reservation());
    assert!(state.stop_scope().is_err());
    state.broker_reconciled().unwrap();
    state.stop_scope().unwrap();
    assert!(!state.holds_reservation());
}


#[test]
fn pressure_trip_can_stop_worker_but_never_drop_unresolved_scope() {
    let mut state = Generation::new();
    state.begin_scope().unwrap(); state.scope_ready().unwrap(); state.begin_docker().unwrap();
    state.docker_started(StartOutcome::Started).unwrap(); state.begin_task().unwrap();
    assert!(state.begin_pressure_removal(false).is_err());
    state.begin_pressure_removal(true).unwrap();
    assert!(state.holds_reservation());
    state.docker_removed(Removal::Unknown).unwrap();
    assert!(state.stop_scope().is_err());
    state.docker_removed(Removal::Confirmed).unwrap();
    assert!(state.stop_scope().is_err());
    state.broker_reconciled().unwrap();
    state.stop_scope().unwrap();
}

#[test]
fn facade_loss_does_not_allow_restart_or_ordinary_reap() {
    let mut state=Generation::new();
    state.begin_scope().unwrap(); state.scope_ready().unwrap();
    state.begin_docker().unwrap(); state.docker_started(StartOutcome::Started).unwrap();
    state.scope_lost().unwrap();
    assert!(state.begin_scope().is_err());
    assert!(state.begin_task().is_err());
    assert!(state.begin_removal().is_err());
    assert!(state.holds_reservation());
}

#[test]
fn scope_config_rejects_path_injection_and_unpinned_launcher() {
    let mut cfg = config();
    cfg.state_root = PathBuf::from("/run/scope,readonly=false");
    assert!(Plan::new(&cfg, CLASS, &class(), [1;16], eligible()).is_err());
    cfg = config(); cfg.launcher = PathBuf::from("/bin/sh");
    assert!(Plan::new(&cfg, CLASS, &class(), [1;16], eligible()).is_err());
    cfg = config(); cfg.model_cache = PathBuf::from("/");
    assert!(Plan::new(&cfg, CLASS, &class(), [1;16], eligible()).is_err());
    cfg = config(); cfg.launcher_sha256 = "invalid".into();
    assert!(!cfg.launcher_matches(b"fake"));
    use sha2::{Digest, Sha256};
    cfg = config(); cfg.launcher_sha256 = data_encoding::HEXLOWER.encode(&Sha256::digest(b"pinned fixture"));
    assert!(cfg.launcher_matches(b"pinned fixture"));
    assert!(!cfg.launcher_matches(b"replaced launcher"));
}
