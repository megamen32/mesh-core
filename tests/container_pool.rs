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
    let classes = BTreeMap::from([("up".to_string(), class(6000)), ("big".to_string(), class(20_000))]);
    let pool = Pool::with_docker(classes, Budget { vram_mb: 8000, ram_mb: 1000 }, fake.to_str().unwrap().into());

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

fn http_class(vram: u64, port: u16) -> JobClass {
    JobClass { invoke: Invoke::Http { port, path: "/run".into(), content_type: "text/plain".into(), health_path: None, args: vec![] }, ..class(vram) }
}

#[tokio::test]
async fn http_slots_stay_warm_and_swap_when_vram_is_short() {
    // One local HTTP server stands in for every container: `docker port` prints its port.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        loop {
            let (mut s, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = vec![0; 4096];
                let n = s.read(&mut buf).await.unwrap_or(0);
                let body = if buf[..n].starts_with(b"POST") { "served" } else { "up" };
                let _ = s.write_all(format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
            });
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("log");
    let fake = dir.path().join("docker");
    std::fs::write(&fake, format!(
        "#!/bin/sh\necho \"$1 $3\" >> {}\ncase \"$1\" in port) echo 127.0.0.1:{port};; esac\n",
        log.display()
    )).unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let classes = BTreeMap::from([("a".to_string(), http_class(6000, 80)), ("b".to_string(), http_class(6000, 80))]);
    let pool = Pool::with_docker(classes, Budget { vram_mb: 8000, ram_mb: 1000 }, fake.to_str().unwrap().into());

    assert_eq!(pool.run("a", b"1").await.unwrap(), b"served");
    assert_eq!(pool.run("a", b"2").await.unwrap(), b"served");
    assert_eq!(pool.warm_classes(), ["a"]);
    assert_eq!(pool.run("b", b"3").await.unwrap(), b"served");
    assert_eq!(pool.warm_classes(), ["b"]);
    let calls = std::fs::read_to_string(&log).unwrap();
    let runs: Vec<&str> = calls.lines().filter(|l| l.starts_with("run ")).collect();
    assert_eq!(runs, ["run meshjob-a-1", "run meshjob-b-2"], "{calls}");
    assert!(calls.lines().any(|l| l == "rm meshjob-a-1"), "{calls}");
}

#[tokio::test]
async fn cancelled_task_frees_its_reservation_and_removes_the_container() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("log");
    let fake = dir.path().join("docker");
    std::fs::write(&fake, format!(
        // `rm -f` kills the running "container", which ends its `docker run`.
        "#!/bin/sh\necho \"$1 $3\" >> {log}\ncase \"$1\" in run) sleep 5 & echo $! > {log}.pid; wait;; rm) kill $(cat {log}.pid) 2>/dev/null; true;; esac\n",
        log = log.display()
    )).unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let pool = Pool::with_docker(BTreeMap::from([("slow".to_string(), class(6000))]),
        Budget { vram_mb: 8000, ram_mb: 1000 }, fake.to_str().unwrap().into());
    let cut = tokio::time::timeout(std::time::Duration::from_millis(300), pool.run("slow", b"x")).await;
    assert!(cut.is_err());
    assert_eq!(pool.queue_len(), 0);
    // The budget comes back once removal is confirmed, so the next task is admitted.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let second = tokio::time::timeout(std::time::Duration::from_millis(300), pool.run("slow", b"y")).await;
    assert!(second.is_err(), "admitted and running, not refused");
    let calls = std::fs::read_to_string(&log).unwrap();
    assert!(calls.lines().any(|l| l == "rm meshjob-slow-1"), "{calls}");
    assert!(calls.lines().any(|l| l == "run meshjob-slow-2"), "{calls}");
}

#[tokio::test]
async fn stdin_failure_still_waits_for_docker_run_to_exit() {
    // The CLI closes stdin at once (the write fails), then "creates" the container later.
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("log");
    let fake = dir.path().join("docker");
    std::fs::write(&fake, format!(
        "#!/bin/sh\ncase \"$1\" in run) exec 0<&-; sleep 0.3; echo created >> {log};; rm) echo rm >> {log};; esac\n",
        log = log.display()
    )).unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let pool = Pool::with_docker(BTreeMap::from([("up".to_string(), class(1))]),
        Budget { vram_mb: 8000, ram_mb: 1000 }, fake.to_str().unwrap().into());
    let result = pool.run("up", &vec![b'x'; 4 * 1024 * 1024]).await;
    assert!(result.is_err());
    let calls = std::fs::read_to_string(&log).unwrap();
    let created = calls.lines().position(|l| l == "created").expect("docker run finished");
    // The slot is retired only after the run exited, so removal follows creation.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let calls = std::fs::read_to_string(&log).unwrap();
    assert!(calls.lines().skip(created + 1).any(|l| l == "rm"), "{calls}");
    assert_eq!(pool.queue_len(), 0);
}
