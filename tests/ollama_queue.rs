//! Edge and GPU peer as real processes; only Ollama, the broker and nvidia-smi are fakes.
//! Expected 15 s, limit 60 s.
#![cfg(all(target_os = "linux", feature = "service"))]
use anyhow::{Context, Result};
use serde_json::{json, Value};
use std::{
    net::{SocketAddr, UdpSocket},
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};

const DIGEST: &str = "c6eb396dbd5992bbe3f5cdb947e8bbc0ee413d7c17e2beaae69f5d569cf982eb";
const LOAD: Duration = Duration::from_millis(1500);
const GPU_ROW: &str = "Test card, 12000, 0";

#[derive(Default)]
struct Gpu {
    /// Name of the model in memory.
    loaded: Option<String>,
    loads: usize,
    running: usize,
    most: usize,
    /// (id, active) of the only lease the card has room for.
    lease: Option<(String, bool)>,
    leases: usize,
    /// Ollama lists no models.
    hidden: bool,
    /// Another program owns the card.
    taken: bool,
    /// The broker wants an idle lease back.
    evict: bool,
    /// The last request of a CPU model.
    cpu: Value,
}
type Shared = Arc<Mutex<Gpu>>;

async fn read_http(io: &mut BufReader<TcpStream>) -> Result<(String, Value)> {
    let mut line = String::new();
    io.read_line(&mut line).await?;
    let path = line.split(' ').nth(1).context("path")?.to_owned();
    let mut size = 0;
    loop {
        line.clear();
        io.read_line(&mut line).await?;
        if line.trim().is_empty() {
            break;
        }
        if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            size = v.trim().parse()?;
        }
    }
    let mut body = vec![0; size];
    io.read_exact(&mut body).await?;
    Ok((path, serde_json::from_slice(&body).unwrap_or_default()))
}

async fn ollama(gpu: Shared, path: &str, body: Value) -> Value {
    let row = |name: &str| json!({"name":name,"digest":DIGEST,"size_vram":1});
    match path {
        "/api/tags" if gpu.lock().unwrap().hidden => json!({"models":[]}),
        "/api/tags" => json!({"models":[row("one:latest"), row("two:latest")]}),
        "/api/ps" => {
            json!({"models":gpu.lock().unwrap().loaded.iter().map(|n| row(n)).collect::<Vec<_>>()})
        }
        "/api/generate" => {
            gpu.lock().unwrap().loaded = None;
            json!({"done":true,"done_reason":"unload"})
        }
        _ => {
            let name = body["model"].as_str().unwrap().to_owned();
            let cold = {
                let mut g = gpu.lock().unwrap();
                assert!(matches!(g.lease, Some((_, true))), "inference without a lease");
                g.running += 1;
                g.most = g.most.max(g.running);
                let cold = g.loaded.as_ref() != Some(&name);
                g.loads += usize::from(cold);
                g.loaded = Some(name);
                cold
            };
            sleep(if cold { LOAD } else { Duration::from_millis(50) }).await;
            gpu.lock().unwrap().running -= 1;
            json!({"choices":[{"message":{"content":"ok"}}]})
        }
    }
}

async fn broker(gpu: Shared, path: &str, body: Value) -> Value {
    let mut g = gpu.lock().unwrap();
    let ours = |g: &Gpu| g.lease.as_ref().is_some_and(|(id, _)| body["lease_id"] == *id);
    match path {
        "/v1/acquire" => {
            g.leases += 1;
            let id = format!("lease-{}", g.leases);
            let granted = !g.taken && g.lease.is_none();
            if granted {
                g.lease = Some((id.clone(), true));
            }
            json!({"lease_id":id,"status":if granted {"granted"} else {"queued"}})
        }
        "/v1/heartbeat" if ours(&g) => {
            if g.evict && body["active"] == false {
                return json!({"status":"evicted"});
            }
            g.lease.as_mut().unwrap().1 = body["active"] == true;
            json!({"status":"active"})
        }
        "/v1/heartbeat" => json!({"status":"unknown"}),
        "/v1/release" => {
            if ours(&g) {
                assert_eq!(g.loaded, None, "released with the model in memory");
                g.lease = None;
            }
            json!({"ok":true})
        }
        _ => json!({"queue":[],"active_leases":[]}),
    }
}

/// An Ollama without a card. Remembers the last request.
async fn cpu_ollama(gpu: Shared) -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let gpu = gpu.clone();
            tokio::spawn(async move {
                let mut io = BufReader::new(socket);
                let (path, body) = read_http(&mut io).await?;
                let rows = json!({"models":[{"name":"text:latest","digest":DIGEST}]});
                let reply = match path.as_str() {
                    "/api/tags" => rows,
                    "/api/ps" => json!({"models":[]}),
                    _ => {
                        gpu.lock().unwrap().cpu = body;
                        json!({"embeddings":[[1.0]]})
                    }
                };
                answer(io, reply).await
            });
        }
    });
    Ok(addr)
}

async fn answer(mut io: BufReader<TcpStream>, reply: Value) -> Result<()> {
    let reply = reply.to_string();
    let head = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n", reply.len());
    io.write_all((head + &reply).as_bytes()).await?;
    Ok(())
}

async fn fake(gpu: Shared, is_broker: bool) -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let gpu = gpu.clone();
            tokio::spawn(async move {
                let mut io = BufReader::new(socket);
                let (path, body) = read_http(&mut io).await?;
                let reply = if is_broker {
                    broker(gpu, &path, body).await
                } else {
                    ollama(gpu, &path, body).await
                };
                answer(io, reply).await
            });
        }
    });
    Ok(addr)
}

struct Node(Child);
impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Mesh {
    gpu: Shared,
    /// Card of the second GPU peer, when there is one.
    other: Option<Shared>,
    edge: SocketAddr,
    _nodes: Vec<Node>,
    _dir: tempfile::TempDir,
}

fn free_udp() -> SocketAddr {
    UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
}

async fn mesh(wait: u64, hold: u64) -> Result<Mesh> {
    start_mesh(wait, hold, &[GPU_ROW]).await
}

/// An edge without a card and one GPU peer for each `nvidia-smi` row.
async fn start_mesh(wait: u64, hold: u64, cards: &[&str]) -> Result<Mesh> {
    let dir = tempfile::tempdir()?;
    let edge = TcpListener::bind("127.0.0.1:0").await?.local_addr()?;
    let smi = dir.path().join("nvidia-smi");
    std::fs::write(&smi, "#!/bin/sh\necho \"${FAKE_GPU}\"\n")?;
    std::fs::set_permissions(&smi, PermissionsExt::from_mode(0o755))?;
    let models = json!({
        "one:latest":{"digest":DIGEST,"vram_mb":1000},
        "two:latest":{"digest":DIGEST,"vram_mb":1000},
        "nobody:latest":{"digest":"0".repeat(64),"vram_mb":1000},
        "text:latest":{"digest":DIGEST,"device":"cpu","threads":4},
    });
    let mut gpus = vec![];
    let mut extra = vec![(json!({"listen":edge,"upstream":"127.0.0.1:1","queue_wait_s":wait}), "")];
    for card in cards {
        let gpu = Shared::default();
        let upstream = fake(gpu.clone(), false).await?;
        let broker = fake(gpu.clone(), true).await?;
        let cpu = cpu_ollama(gpu.clone()).await?;
        extra.push((json!({"upstream":upstream,"broker":broker,"cpu_upstream":cpu,"idle_hold_s":hold}), *card));
        gpus.push(gpu);
    }
    let ids: Vec<_> = extra
        .iter()
        .map(|_| (iroh::SecretKey::generate(), free_udp()))
        .collect();
    let peer = |i: usize| json!({"node_id":ids[i].0.public(),"addresses":[ids[i].1]});
    let mut nodes = vec![];
    for (i, (extra, card)) in extra.into_iter().enumerate() {
        let key = dir.path().join(format!("{i}.key"));
        std::fs::write(&key, ids[i].0.to_bytes())?;
        std::fs::set_permissions(&key, PermissionsExt::from_mode(0o600))?;
        let peers: Vec<_> = (0..ids.len()).filter(|n| *n != i).map(peer).collect();
        let mut cfg = json!({
            "key_path":key,"bind_addr":ids[i].1,"use_n0_public_relays":false,
            "peers":peers,
            "load_interval_secs":1,"probe_s":1,"timeout_s":30,
            "max_request_bytes":1048576,"keep_alive_s":60,"models":models,
        });
        cfg.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        nodes.push(start(dir.path(), i, card, &cfg)?);
    }
    let mut gpus = gpus.into_iter();
    let gpu = gpus.next().context("no card")?;
    let mesh = Mesh { gpu, other: gpus.next(), edge, _nodes: nodes, _dir: dir };
    // Gossip has arrived once a request passes.
    timeout(Duration::from_secs(10), async {
        while mesh.ask("one").await.unwrap_or(0) != 200 {
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .context("mesh did not start")?;
    Ok(mesh)
}

fn start(dir: &Path, i: usize, card: &str, cfg: &Value) -> Result<Node> {
    let path = dir.join(format!("{i}.json"));
    std::fs::write(&path, cfg.to_string())?;
    let search = format!("{}:{}", dir.display(), std::env::var("PATH")?);
    Ok(Node(
        Command::new(env!("CARGO_BIN_EXE_mesh-core-service"))
            .arg("--ollama")
            .arg(path)
            .env("PATH", search)
            .env("FAKE_GPU", card)
            .stdout(Stdio::null())
            .spawn()?,
    ))
}

impl Mesh {
    async fn ask(&self, model: &str) -> Result<u16> {
        self.post("/v1/chat/completions", json!({"model":model,"messages":[]})).await
    }
    async fn post(&self, path: &str, body: Value) -> Result<u16> {
        let body = body.to_string();
        let mut io = TcpStream::connect(self.edge).await?;
        io.write_all(format!("POST {path} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes()).await?;
        let mut reply = String::new();
        io.read_to_string(&mut reply).await?;
        Ok(reply.split(' ').nth(1).context("status")?.parse()?)
    }
    fn gpu<T>(&self, f: impl FnOnce(&mut Gpu) -> T) -> T {
        f(&mut self.gpu.lock().unwrap())
    }
    async fn until(&self, f: impl Fn(&Gpu) -> bool) {
        timeout(Duration::from_secs(5), async {
            while !f(&self.gpu.lock().unwrap()) {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("GPU state did not change")
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_that_arrive_together_all_get_an_answer() -> Result<()> {
    let mesh = mesh(20, 0).await?;
    let replies = futures::future::join_all((0..5).map(|_| mesh.ask("one"))).await;
    let replies: Result<Vec<_>> = replies.into_iter().collect();
    assert_eq!(replies?, [200; 5]);
    assert_eq!(mesh.gpu(|g| g.most), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_card_is_waited_for_and_an_unknown_model_is_not() -> Result<()> {
    let mesh = mesh(20, 0).await?;
    mesh.until(|g| g.lease.is_none()).await;
    mesh.gpu(|g| g.taken = true);
    let (status, _) = tokio::join!(mesh.ask("one"), async {
        sleep(Duration::from_secs(2)).await;
        mesh.gpu(|g| g.taken = false);
    });
    assert_eq!(status?, 200);
    let start = Instant::now();
    assert_eq!(mesh.ask("nobody").await?, 503);
    assert!(start.elapsed() < Duration::from_secs(9), "{:?}", start.elapsed());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_wait_survives_a_short_absence_of_the_model() -> Result<()> {
    let mesh = mesh(30, 0).await?;
    mesh.until(|g| g.lease.is_none()).await;
    mesh.gpu(|g| g.taken = true);
    let (status, _) = tokio::join!(mesh.ask("one"), async {
        // Longer than the whole grace for a model that nobody has.
        sleep(Duration::from_secs(7)).await;
        mesh.gpu(|g| g.hidden = true);
        sleep(Duration::from_secs(3)).await;
        mesh.gpu(|g| (g.hidden, g.taken) = (false, false));
    });
    assert_eq!(status?, 200);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_queue_a_busy_card_is_refused_at_once() -> Result<()> {
    let mesh = mesh(0, 0).await?;
    mesh.until(|g| g.lease.is_none()).await;
    mesh.gpu(|g| g.taken = true);
    let start = Instant::now();
    assert_eq!(mesh.ask("one").await?, 503);
    assert!(start.elapsed() < Duration::from_millis(1500));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_model_stays_loaded_between_requests_until_it_is_needed_elsewhere() -> Result<()> {
    let mesh = mesh(20, 3).await?;
    let (loads, leases) = mesh.gpu(|g| (g.loads, g.leases));
    for _ in 0..4 {
        assert_eq!(mesh.ask("one").await?, 200);
    }
    assert_eq!(mesh.gpu(|g| (g.loads, g.leases)), (loads, leases), "loaded again");

    // Another model unloads this one first.
    assert_eq!(mesh.ask("two").await?, 200);
    assert_eq!(mesh.gpu(|g| g.loaded.clone()).as_deref(), Some("two"));

    // The broker takes an idle lease back.
    mesh.until(|g| matches!(g.lease, Some((_, false)))).await;
    mesh.gpu(|g| g.evict = true);
    mesh.until(|g| g.lease.is_none()).await;
    mesh.gpu(|g| g.evict = false);

    // Nobody asks: unloaded after the hold.
    assert_eq!(mesh.ask("one").await?, 200);
    mesh.until(|g| matches!(g.lease, Some((_, false)))).await;
    mesh.until(|g| g.lease.is_none()).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_free_card_answers_when_the_bigger_one_refuses() -> Result<()> {
    // Without a queue there is no second round: both peers are asked in the first.
    let mesh = start_mesh(0, 0, &["Big card, 24000, 0", "Small card, 12000, 0"]).await?;
    let small = mesh.other.clone().context("second card")?;
    timeout(Duration::from_secs(10), async {
        // Both peers are known once each of them has answered.
        for (busy, free) in [(&mesh.gpu, &small), (&small, &mesh.gpu)] {
            busy.lock().unwrap().taken = true;
            let before = free.lock().unwrap().leases;
            while mesh.ask("one").await? != 200 || free.lock().unwrap().leases == before {
                sleep(Duration::from_millis(200)).await;
            }
            busy.lock().unwrap().taken = false;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("one of the peers never answered")??;
    mesh.until(|g| g.lease.is_none()).await;
    mesh.gpu(|g| g.taken = true);
    for _ in 0..3 {
        assert_eq!(mesh.ask("one").await?, 200);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cpu_model_answers_while_the_card_is_busy() -> Result<()> {
    let mesh = mesh(0, 60).await?;
    mesh.until(|g| matches!(g.lease, Some((_, false)))).await;
    let before = mesh.gpu(|g| {
        g.taken = true;
        (g.loaded.clone(), g.leases)
    });
    let ask = json!({"model":"text","input":"hi","dimensions":2048});
    assert_eq!(mesh.post("/api/embed", ask).await?, 200);
    let sent = mesh.gpu(|g| g.cpu.clone());
    assert_eq!((&sent["input"], &sent["dimensions"]), (&json!("hi"), &json!(2048)));
    assert_eq!((&sent["keep_alive"], &sent["options"]["num_thread"]), (&json!(-1), &json!(4)));
    assert_eq!(mesh.post("/v1/embeddings", json!({"model":"text","input":"hi"})).await?, 200);
    // The model on the card was not touched.
    assert_eq!(mesh.gpu(|g| (g.loaded.clone(), g.leases)), before);
    Ok(())
}
