#![cfg(all(unix, feature = "transport-iroh"))]

use mesh_core::iroh_transport::{Config, MeshTransport, Peer};
use mesh_core::workload_stream::{open, Binding, Request, Service};
use mesh_core::workload_runtime::{start, Policy};
use mesh_core::sticky::{transition, Action, Event, Scheduler, Task};
use std::{collections::BTreeMap, process::Command, sync::{Arc, atomic::{AtomicU64, Ordering}}};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpStream, UnixListener}, sync::Mutex, time::{timeout, Duration}};

#[tokio::test]
async fn ocr_openai_sdk_through_two_mesh_nodes() -> anyhow::Result<()> {
    if std::env::var_os("MESH_OCR_MESH_TEST").is_none() { return Ok(()); }
    struct Container(String);
    impl Drop for Container { fn drop(&mut self) { let _ = Command::new("docker").args(["rm", "-f", &self.0]).output(); } }
    let image = "sha256:4b00e779b3dba079b90bfad322685878d5aea1754c1b4a3980810e91e3408c11";
    let revision = "tesseract-5-eng-rus-v1";
    let manifest = std::fs::read("src/providers/manifests/ocr.json")?;
    let policy = Policy { trusted_images:[image.to_owned()].into(), environment:[("WORKLOAD".into(), "ocr".into())].into(), memory_mb:1024, cpus:2, pids:512, tmpfs_mb:128 };
    let task = Task { id:"bootstrap".into(), class:"ocr".into(), revision:revision.into(), payload:vec![], deadline_ms:1_000_000 };
    let (scheduler, actions) = transition(Scheduler::new([("ocr".into(), 30_000)].into()), Event::Submit { task, node:"local".into(), now:0 });
    assert!(matches!(actions.as_slice(), [Action::Start { .. }]));
    let runtime = start(&manifest, &policy).await?;
    let container = Container(runtime.id().into());
    let provider_addr = runtime.endpoint().strip_prefix("http://").unwrap().to_owned();
    let (scheduler, actions) = transition(scheduler, Event::Ready { class:"ocr".into(), revision:revision.into(), node:"local".into(), instance:container.0.clone(), capacity:1, now:1 });
    assert!(matches!(actions.as_slice(), [Action::Dispatch { .. }]));
    let (scheduler, _) = transition(scheduler, Event::Completed { instance:container.0.clone(), task_id:"bootstrap".into(), now:2 });
    let scheduler = Arc::new(Mutex::new(Some(scheduler)));
    let sequence = Arc::new(AtomicU64::new(3));
    let dir = tempfile::tempdir()?;
    let key = iroh::SecretKey::generate();
    std::fs::write(dir.path().join("client.key"), key.to_bytes())?;
    let socket_path = dir.path().join("provider.sock");
    let listener = UnixListener::bind(&socket_path)?;
    let bridge = tokio::spawn(async move {
        while let Ok((mut unix, _)) = listener.accept().await {
            let address = provider_addr.clone();
            tokio::spawn(async move {
                if let Ok(mut tcp) = TcpStream::connect(address).await { let _ = tokio::io::copy_bidirectional(&mut unix, &mut tcp).await; }
            });
        }
    });
    let bindings = [("GET", "/v1/models"), ("POST", "/v1/chat/completions"), ("POST", "/v1/ocr")].into_iter().map(|(method,path)| Binding { method:method.into(), path:path.into() }).collect();
    let server = MeshTransport::start(Config { key_path:Some(dir.path().join("server.key")), bind_addr:Some("127.0.0.1:0".parse()?), use_n0_public_relays:false, peers:vec![Peer { node_id:key.public(), addresses:vec![], relay_url:None }], workload_services:BTreeMap::from([("ocr".into(), Service { socket:socket_path, bindings, cache:None, external_authority:None })]), ..Default::default() }).await?;
    let client = Arc::new(MeshTransport::start(Config { key_path:Some(dir.path().join("client.key")), bind_addr:Some("127.0.0.1:0".parse()?), use_n0_public_relays:false, peers:vec![Peer { node_id:server.node_id(), addresses:server.bound_sockets(), relay_url:None }], ..Default::default() }).await?);
    let edge = TcpListener::bind("127.0.0.1:0").await?;
    let edge_address = edge.local_addr()?;
    let peer = server.node_id();
    let mesh = client.clone();
    let scheduler_for_gateway = scheduler.clone();
    let sequence_for_gateway = sequence.clone();
    let instance_for_gateway = container.0.clone();
    let gateway = tokio::spawn(async move {
        while let Ok((mut stream, _)) = edge.accept().await {
            let mesh = mesh.clone();
            let scheduler = scheduler_for_gateway.clone();
            let sequence = sequence_for_gateway.clone();
            let instance = instance_for_gateway.clone();
            tokio::spawn(async move {
                let result = async {
                    let mut head = Vec::new();
                    while !head.ends_with(b"\r\n\r\n") && head.len() < 16384 { let mut b=[0]; stream.read_exact(&mut b).await?; head.push(b[0]); }
                    let header = std::str::from_utf8(&head)?;
                    let mut lines = header.split("\r\n");
                    let mut first = lines.next().unwrap_or("").split_whitespace();
                    let method = first.next().unwrap_or("").to_owned();
                    let path = first.next().unwrap_or("").to_owned();
                    let mut length = 0usize; let mut content_type = String::new();
                    for line in lines { if let Some((name, value)) = line.split_once(':') {
                        if name.eq_ignore_ascii_case("content-length") { length = value.trim().parse()?; }
                        if name.eq_ignore_ascii_case("content-type") { content_type = value.trim().into(); }
                    }}
                    anyhow::ensure!(length <= 2 * 1024 * 1024, "request too large");
                    let mut body = vec![0;length]; stream.read_exact(&mut body).await?;
                    let now = sequence.fetch_add(1, Ordering::SeqCst);
                    let id = format!("sdk-{now}");
                    let task = Task { id:id.clone(), class:"ocr".into(), revision:"tesseract-5-eng-rus-v1".into(), payload:vec![], deadline_ms:1_000_000 };
                    let mut guard = scheduler.lock().await;
                    let (next, actions) = transition(guard.take().unwrap(), Event::Submit { task, node:"local".into(), now });
                    *guard = Some(next); drop(guard);
                    anyhow::ensure!(matches!(actions.as_slice(), [Action::Dispatch { instance: selected, .. }] if selected == &instance), "request was not dispatched to warm instance");
                    let mut response = open(&mesh, peer, Request { class:"ocr".into(), method, path, content_type, body }).await?;
                    while let Some(bytes) = response.next_chunk().await? { stream.write_all(&bytes).await?; }
                    let now = sequence.fetch_add(1, Ordering::SeqCst);
                    let mut guard = scheduler.lock().await;
                    let (next, _) = transition(guard.take().unwrap(), Event::Completed { instance, task_id:id, now });
                    *guard = Some(next);
                    Ok::<_, anyhow::Error>(())
                }.await;
                if let Err(error) = result { eprintln!("test gateway: {error:#}"); }
            });
        }
    });
    let status = timeout(Duration::from_secs(300), tokio::process::Command::new("uv").args(["run", "--no-project", "--with", "mistralai<2", "--with", "openai", "--with", "pillow", "--with", "reportlab", "python", "src/providers/sdk.py", &format!("http://{edge_address}/v1"), "ocr", "mistral"]).status()).await??;
    anyhow::ensure!(status.success(), "SDK canary failed");
    gateway.abort(); let _ = gateway.await; bridge.abort();
    let now = sequence.load(Ordering::SeqCst);
    anyhow::ensure!(now > 8, "SDK did not reuse the workload");
    let mut guard = scheduler.lock().await;
    let (_, actions) = transition(guard.take().unwrap(), Event::Tick { now:now + 30_000 });
    assert_eq!(actions, vec![Action::Stop { instance:container.0.clone() }]);
    drop(guard);
    runtime.stop(&actions[0]).await?;
    if let Ok(client) = Arc::try_unwrap(client) { client.close().await; }
    server.close().await;
    Ok(())
}
