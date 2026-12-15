//! Pool against a fake `docker` (MESH_DOCKER): stdin jobs, queue limit, eviction.
#![cfg(feature = "transport-iroh")]
use mesh_core::{container::Pool, jobs::{Budget, Invoke, JobClass}};
use std::{collections::BTreeMap, os::unix::fs::PermissionsExt};

#[test]
fn pressure_guard_fails_closed_on_missing_or_exceeded_metrics() {
    use mesh_core::container::{PressureGuard,PressureSample};
    let guard=PressureGuard { min_available_mb:100, max_swap_used_mb:50, max_memory_psi_avg10:1.0, interval_ms:1000, max_io_psi_avg10:None, max_swapout_pages_per_interval:None };
    let sample=PressureSample {available_mb:101,swap_used_mb:50,memory_psi_avg10:0.1,io_psi_avg10:None,swapout_pages:None};
    assert!(guard.allows(Some(sample)));
    assert!(!guard.allows(Some(PressureSample { available_mb:99,..sample })));
    assert!(!guard.allows(Some(PressureSample { swap_used_mb:51,..sample })));
    assert!(!guard.allows(Some(PressureSample { memory_psi_avg10:1.1,..sample })));
    assert!(!guard.allows(None));
}

#[test]
fn pressure_guard_checks_io_and_swapout_growth() {
    use mesh_core::container::{PressureGuard,PressureSample};
    let guard=PressureGuard {min_available_mb:100,max_swap_used_mb:50,max_memory_psi_avg10:1.0,interval_ms:1000,max_io_psi_avg10:Some(1.0),max_swapout_pages_per_interval:Some(0)};
    let base=PressureSample {available_mb:101,swap_used_mb:10,memory_psi_avg10:0.0,io_psi_avg10:Some(0.5),swapout_pages:Some(100)};
    assert!(guard.allows_transition(Some(base),Some(base)));
    assert!(!guard.allows_transition(Some(base),Some(PressureSample {io_psi_avg10:Some(1.1),..base})));
    assert!(!guard.allows_transition(Some(base),Some(PressureSample {swapout_pages:Some(101),..base})));
    assert!(!guard.allows_transition(None,Some(base)));
    assert!(!guard.allows_transition(Some(base),Some(PressureSample {swapout_pages:None,..base})));
}

fn class(vram: u64) -> JobClass {
    JobClass {
        image: "img".into(), invoke: Invoke::Stdin { args: vec![] }, vram_mb: vram, ram_mb: 0,
        idle_unload_s: 60, concurrency: 1, max_queue: 4, startup_s: 5,
        docker_args: vec![], env: BTreeMap::new(),
    }
}

#[tokio::test]
async fn physical_admission_denies_launch_without_host_headroom() {
    let dir=tempfile::tempdir().unwrap();
    let log=dir.path().join("log");
    let fake=dir.path().join("docker");
    std::fs::write(&fake,format!("#!/bin/sh\necho \"$1\" >> {}\ncase \"$1\" in image) echo sha256:{};; esac\n",log.display(),"a".repeat(64))).unwrap();
    std::fs::set_permissions(&fake,std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut job=class(0); job.ram_mb=1; job.image=format!("sha256:{}","a".repeat(64)); job.docker_args=vec!["--cpus".into(),"1".into(),"--memory-swap".into(),"1m".into()];
    let pool=Pool::with_physical_admission(BTreeMap::from([("embed".into(),job)]),Budget { vram_mb:0,ram_mb:10 },fake.to_str().unwrap().into(),u64::MAX);
    pool.verify_local_images().await;
    assert!(pool.provisionable_classes().is_empty());
    assert!(pool.run("embed",b"test").await.is_err());
    assert!(!std::fs::read_to_string(log).unwrap().lines().any(|line|line=="run"),"unadmitted job launched");
}

#[tokio::test]
async fn physical_admission_reserves_and_runs_an_eligible_job() {
    let dir=tempfile::tempdir().unwrap();
    let fake=dir.path().join("docker");
    std::fs::write(&fake,format!("#!/bin/sh\ncase \"$1\" in image) echo sha256:{};; run) cat;; rm) exit 0;; esac\n","a".repeat(64))).unwrap();
    std::fs::set_permissions(&fake,std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut job=class(0); job.ram_mb=1; job.image=format!("sha256:{}","a".repeat(64)); job.docker_args=vec!["--cpus".into(),"1".into(),"--memory-swap".into(),"1m".into()];
    let pool=Pool::with_physical_admission(BTreeMap::from([("embed".into(),job)]),Budget { vram_mb:0,ram_mb:10 },fake.to_str().unwrap().into(),0);
    pool.verify_local_images().await;
    assert_eq!(pool.provisionable_classes(),["embed"]);
    assert_eq!(pool.run("embed",b"synthetic").await.unwrap(),b"synthetic");
}

#[tokio::test]
async fn physical_admission_rejects_missing_resource_limits() {
    let dir=tempfile::tempdir().unwrap(); let fake=dir.path().join("docker");
    std::fs::write(&fake,format!("#!/bin/sh\necho sha256:{}\n","a".repeat(64))).unwrap();
    std::fs::set_permissions(&fake,std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut job=class(0); job.ram_mb=1; job.image=format!("sha256:{}","a".repeat(64));
    let pool=Pool::with_physical_admission(BTreeMap::from([("embed".into(),job)]),Budget {vram_mb:0,ram_mb:10},fake.to_str().unwrap().into(),0);
    pool.verify_local_images().await;
    assert!(pool.provisionable_classes().is_empty());
    assert!(pool.run("embed",b"x").await.is_err());
}

#[tokio::test]
async fn startup_reconciliation_does_not_remove_unowned_containers() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("log");
    let fake = dir.path().join("docker");
    std::fs::write(&fake, format!("#!/bin/sh\necho \"$1\" >> {}\ncase \"$1\" in ps) echo foreign;; esac\n", log.display())).unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let pool = Pool::with_docker(BTreeMap::new(), Budget::default(), fake.to_str().unwrap().into());
    pool.cleanup_orphans().await;
    assert!(!std::fs::read_to_string(&log).unwrap().lines().any(|line| line == "rm"));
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
async fn cancelled_caller_does_not_stop_a_busy_container() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("log");
    let fake = dir.path().join("docker");
    std::fs::write(&fake, format!("#!/bin/sh\necho \"$1\" >> {0}\ncase \"$1\" in run) sleep 0.6; echo finished >> {0};; esac\n", log.display())).unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let pool = Pool::with_docker(BTreeMap::from([("slow".to_string(), class(1))]), Budget { vram_mb:100, ram_mb:1000 }, fake.to_str().unwrap().into());
    assert!(tokio::time::timeout(std::time::Duration::from_millis(100), pool.run("slow", b"x")).await.is_err());
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(pool.queue_len(), 1, "running work must retain its reservation");
    assert!(!std::fs::read_to_string(&log).unwrap().lines().any(|line| line == "rm"));
    tokio::time::sleep(std::time::Duration::from_millis(700)).await;
    assert_eq!(pool.queue_len(), 0);
    let calls = std::fs::read_to_string(&log).unwrap();
    let finished = calls.lines().position(|line| line == "finished").unwrap();
    if let Some(removed) = calls.lines().position(|line| line == "rm") { assert!(removed > finished); }
}

#[tokio::test]
async fn truncated_response_quarantines_instance_without_stopping_or_replaying() {
    use tokio::io::AsyncWriteExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let request = read_request(&mut socket).await;
                if request.starts_with("GET") { let _ = socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n").await; }
                else { let _ = socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\npartial").await; }
            });
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("log");
    let fake = dir.path().join("docker");
    std::fs::write(&fake, format!("#!/bin/sh\necho \"$1 $3\" >> {}\ncase \"$1\" in port) echo 127.0.0.1:{port};; esac\n", log.display())).unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let pool = Pool::with_docker(BTreeMap::from([("a".to_string(), http_class(1, 80))]), Budget { vram_mb:100, ram_mb:1000 }, fake.to_str().unwrap().into());
    assert!(pool.run("a", b"x").await.is_err());
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(pool.queue_len(), 1);
    assert!(!std::fs::read_to_string(&log).unwrap().lines().any(|line| line.starts_with("rm ")));
    server.abort();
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
async fn physical_admission_never_evicts_an_idle_workload() {
    let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port=listener.local_addr().unwrap().port();
    let server=tokio::spawn(async move {
        use tokio::io::{AsyncReadExt,AsyncWriteExt};
        loop { let (mut s,_)=listener.accept().await.unwrap(); tokio::spawn(async move { let mut buf=[0;4096]; let _=s.read(&mut buf).await; let _=s.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok").await; }); }
    });
    let dir=tempfile::tempdir().unwrap(); let log=dir.path().join("log"); let fake=dir.path().join("docker");
    std::fs::write(&fake,format!("#!/bin/sh\necho \"$1\" >> {}\ncase \"$1\" in image) echo sha256:{};; port) echo 127.0.0.1:{port};; esac\n",log.display(),"a".repeat(64))).unwrap();
    std::fs::set_permissions(&fake,std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut a=http_class(0,80); a.ram_mb=1; a.image=format!("sha256:{}","a".repeat(64)); a.docker_args=vec!["--cpus".into(),"1".into(),"--memory-swap".into(),"1m".into()];
    let pool=Pool::with_physical_admission(BTreeMap::from([("a".into(),a.clone()),("b".into(),a)]),Budget {vram_mb:0,ram_mb:1},fake.to_str().unwrap().into(),0);
    pool.verify_local_images().await;
    assert!(pool.run_with_warm_only("a",b"cold",true).await.is_err());
    assert!(!std::fs::read_to_string(&log).unwrap().lines().any(|line|line=="run"));
    assert_eq!(pool.run("a",b"a").await.unwrap(),b"ok");
    assert_eq!(pool.run_with_warm_only("a",b"warm",true).await.unwrap(),b"ok");
    assert!(pool.run_with_warm_only("b",b"cold",true).await.is_err());
    assert_eq!(std::fs::read_to_string(&log).unwrap().lines().filter(|line|*line=="run").count(),1);
    assert!(!pool.provisionable_classes().contains(&"b".to_owned()));
    assert!(pool.run("b",b"b").await.is_err());
    assert!(!std::fs::read_to_string(log).unwrap().lines().any(|line|line=="rm"));
    server.abort();
}

#[tokio::test]
async fn cancelled_queued_task_does_not_run_later() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("log");
    let fake = dir.path().join("docker");
    std::fs::write(&fake, format!(
        "#!/bin/sh\necho \"$1 $3\" >> {log}\ncase \"$1\" in run) sleep 0.6;; esac\n",
        log = log.display()
    )).unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let pool = Pool::with_docker(BTreeMap::from([("slow".to_string(), class(6000))]),
        Budget { vram_mb: 8000, ram_mb: 1000 }, fake.to_str().unwrap().into());
    let first_pool = pool.clone();
    let first = tokio::spawn(async move { first_pool.run("slow", b"x").await });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(tokio::time::timeout(std::time::Duration::from_millis(100), pool.run("slow", b"y")).await.is_err());
    first.await.unwrap().unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(pool.queue_len(), 0);
    let calls = std::fs::read_to_string(&log).unwrap();
    assert_eq!(calls.lines().filter(|l| l.starts_with("run ")).count(), 1, "{calls}");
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

#[tokio::test]
async fn http_errors_keep_the_container_only_for_a_complete_4xx() {
    // POST body picks the reply: "400" complete, "302" complete, "slow" a 400 whose body never ends.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let partial_sent = std::sync::Arc::new(tokio::sync::Notify::new());
    let signal = partial_sent.clone();
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        loop {
            let (mut s, _) = listener.accept().await.unwrap();
            let signal = signal.clone();
            tokio::spawn(async move {
                let req = read_request(&mut s).await;
                let reply = if req.ends_with("slow") {
                    "HTTP/1.1 400 Bad Request\r\ncontent-length: 100\r\n\r\npartial"
                } else if req.ends_with("302") {
                    "HTTP/1.1 302 Found\r\nlocation: /x\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                } else {
                    "HTTP/1.1 400 Bad Request\r\ncontent-length: 3\r\nconnection: close\r\n\r\nbad"
                };
                let _ = s.write_all(reply.as_bytes()).await;
                let _ = s.flush().await;
                if req.ends_with("slow") { signal.notify_one(); }
                tokio::time::sleep(std::time::Duration::from_secs(30)).await;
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
    let classes = BTreeMap::from([("a".to_string(), http_class(1000, 80))]);
    let pool = Pool::with_docker(classes, Budget { vram_mb: 8000, ram_mb: 1000 }, fake.to_str().unwrap().into());
    let removed = |name: &str| std::fs::read_to_string(&log).unwrap().lines().any(|l| l == format!("rm {name}"));
    let settle = || tokio::time::sleep(std::time::Duration::from_millis(300));

    // Complete 4xx: the input was bad, the container stays warm.
    assert!(pool.run("a", b"400").await.is_err());
    settle().await;
    assert_eq!(pool.warm_classes(), ["a"]);
    assert!(!removed("meshjob-a-1"));

    // Complete 3xx is a failure, but the reply has finished so retirement is safe.
    assert!(pool.run("a", b"302").await.is_err());
    settle().await;
    assert!(removed("meshjob-a-1"), "{}", std::fs::read_to_string(&log).unwrap());

    // A caller leaving during an incomplete reply must not stop potentially busy work.
    tokio::select! {
        _ = pool.run("a", b"slow") => panic!("a body that never ends cannot complete"),
        _ = async { partial_sent.notified().await; settle().await } => {}
    }
    tokio::time::sleep(std::time::Duration::from_secs(6)).await;
    assert!(!removed("meshjob-a-2"), "{}", std::fs::read_to_string(&log).unwrap());
    assert_eq!(pool.queue_len(), 1, "unknown work retains its reservation");
}

/// Reads one HTTP request (head plus content-length body) and returns it as text.
async fn read_request(s: &mut tokio::net::TcpStream) -> String {
    use tokio::io::AsyncReadExt;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let text = String::from_utf8_lossy(&buf).to_string();
        if let Some(end) = text.find("\r\n\r\n") {
            let len = text[..end].lines()
                .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse::<usize>().unwrap_or(0)))
                .unwrap_or(0);
            if buf.len() >= end + 4 + len { return text; }
        }
        match s.read(&mut chunk).await { Ok(0) | Err(_) => return text, Ok(n) => buf.extend_from_slice(&chunk[..n]) }
    }
}
