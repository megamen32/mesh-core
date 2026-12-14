#![cfg(all(unix, feature = "transport-iroh"))]

use mesh_core::iroh_transport::{Config, MeshTransport, Peer};
use mesh_core::workload_stream::{open, Binding, Request, Service};
use std::{collections::BTreeMap, process::Command, sync::Arc};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpStream, UnixListener}, time::{sleep, timeout, Duration}};

#[tokio::test]
async fn ocr_openai_sdk_through_two_mesh_nodes() -> anyhow::Result<()> {
    if std::env::var_os("MESH_OCR_MESH_TEST").is_none() { return Ok(()); }
    struct Container(String);
    impl Drop for Container { fn drop(&mut self) { let _ = Command::new("docker").args(["rm", "-f", &self.0]).output(); } }
    let image = "sha256:4b00e779b3dba079b90bfad322685878d5aea1754c1b4a3980810e91e3408c11";
    let output = Command::new("docker").args(["run", "-d", "--pull=never", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges", "--tmpfs", "/tmp:rw,size=128m", "--cpus=2", "--pids-limit=512", "--memory=1g", "--memory-swap=1g", "-e", "WORKLOAD=ocr", "-p", "127.0.0.1::8080", image]).output()?;
    anyhow::ensure!(output.status.success(), "container start: {}", String::from_utf8_lossy(&output.stderr));
    let container = Container(String::from_utf8(output.stdout)?.trim().to_owned());
    let port = Command::new("docker").args(["port", &container.0, "8080/tcp"]).output()?;
    let provider_addr = String::from_utf8(port.stdout)?.trim().to_owned();
    let mut ready = false;
    for _ in 0..50 {
        if let Ok(mut s) = TcpStream::connect(&provider_addr).await {
            let _ = s.write_all(b"GET /readyz HTTP/1.0\r\n\r\n").await;
            let mut answer = [0; 128];
            if let Ok(Ok(n)) = timeout(Duration::from_secs(2), s.read(&mut answer)).await {
                if answer[..n].starts_with(b"HTTP/1.1 200") || answer[..n].starts_with(b"HTTP/1.0 200") { ready = true; break; }
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    anyhow::ensure!(ready, "provider did not become ready at {provider_addr}");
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
    let server = MeshTransport::start(Config { key_path:Some(dir.path().join("server.key")), bind_addr:Some("127.0.0.1:0".parse()?), use_n0_public_relays:false, peers:vec![Peer { node_id:key.public(), addresses:vec![], relay_url:None }], workload_services:BTreeMap::from([("ocr".into(), Service { socket:socket_path, bindings })]), ..Default::default() }).await?;
    let client = Arc::new(MeshTransport::start(Config { key_path:Some(dir.path().join("client.key")), bind_addr:Some("127.0.0.1:0".parse()?), use_n0_public_relays:false, peers:vec![Peer { node_id:server.node_id(), addresses:server.bound_sockets(), relay_url:None }], ..Default::default() }).await?);
    let edge = TcpListener::bind("127.0.0.1:0").await?;
    let edge_address = edge.local_addr()?;
    let peer = server.node_id();
    let mesh = client.clone();
    let gateway = tokio::spawn(async move {
        while let Ok((mut stream, _)) = edge.accept().await {
            let mesh = mesh.clone();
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
                    let mut response = open(&mesh, peer, Request { class:"ocr".into(), method, path, content_type, body }).await?;
                    while let Some(bytes) = response.next_chunk().await? { stream.write_all(&bytes).await?; }
                    Ok::<_, anyhow::Error>(())
                }.await;
                if let Err(error) = result { eprintln!("test gateway: {error:#}"); }
            });
        }
    });
    let status = timeout(Duration::from_secs(300), tokio::process::Command::new("uv").args(["run", "--no-project", "--with", "mistralai<2", "--with", "openai", "--with", "pillow", "--with", "reportlab", "python", "src/providers/sdk.py", &format!("http://{edge_address}/v1"), "ocr", "mistral"]).status()).await??;
    anyhow::ensure!(status.success(), "SDK canary failed");
    gateway.abort(); let _ = gateway.await; bridge.abort();
    if let Ok(client) = Arc::try_unwrap(client) { client.close().await; }
    server.close().await;
    Ok(())
}
