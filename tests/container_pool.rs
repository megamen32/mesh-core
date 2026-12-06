//! Pool against a fake `docker` (MESH_DOCKER): stdin jobs, queue limit, eviction.
#![cfg(feature = "transport-iroh")]
use mesh_core::{container::Pool, jobs::{Budget, Invoke, JobClass}};
use std::{collections::BTreeMap, os::unix::fs::PermissionsExt};

fn class(vram: u64) -> JobClass {
    JobClass {
        image: "img".into(), invoke: Invoke::Stdin { args: vec![] }, vram_mb: vram, ram_mb: 0,
        idle_unload_s: 60, concurrency: 1, max_queue: 4, startup_s: 5,
        docker_args: vec![], env: BTreeMap::new(),
    }
}

#[tokio::test]
async fn stdin_jobs_run_through_docker_and_respect_vram() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("log");
    let fake = dir.path().join("docker");
    std::fs::write(&fake, format!(
        "#!/bin/sh\necho \"$@\" >> {}\ncase \"$1\" in run) sleep 0.2; tr a-z A-Z;; esac\n",
        log.display()
    )).unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::env::set_var("MESH_DOCKER", &fake);
    let classes = BTreeMap::from([("up".to_string(), class(6000)), ("big".to_string(), class(20_000))]);
    let pool = Pool::new(classes, Budget { vram_mb: 8000, ram_mb: 1000 });

    assert_eq!(pool.run("up", b"abc").await.unwrap(), b"ABC");
    // Two 6 GB jobs on an 8 GB budget run one after the other, never together.
    let start = std::time::Instant::now();
    let (a, b) = tokio::join!(pool.run("up", b"x"), pool.run("up", b"y"));
    assert_eq!((a.unwrap(), b.unwrap()), (b"X".to_vec(), b"Y".to_vec()));
    assert!(start.elapsed() >= std::time::Duration::from_millis(400));
    assert_eq!(pool.run("big", b"x").await.unwrap_err().to_string(), "job class does not fit this host");
    assert_eq!(pool.queue_len(), 0);
    let calls = std::fs::read_to_string(&log).unwrap();
    assert!(calls.lines().all(|l| !l.starts_with("run") || l.contains("--rm -i --network none --gpus all img")), "{calls}");
}
