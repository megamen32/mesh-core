#![cfg(all(unix, feature = "transport-iroh"))]

use mesh_core::iroh_transport::{Config, MeshTransport, Peer, TaskDispatchError};
use mesh_core::workload_stream::{open, Binding, CacheConfig, Request, Service};
use std::{collections::BTreeMap, sync::{Arc, atomic::{AtomicUsize, Ordering}}};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::UnixListener, sync::oneshot, time::{timeout, Duration}};

#[tokio::test]
async fn declared_authorized_stream_is_incremental_and_never_replayed() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let client_key = iroh::SecretKey::generate();
    std::fs::write(dir.path().join("client.key"), client_key.to_bytes())?;
    let socket = dir.path().join("provider.sock");
    let listener = UnixListener::bind(&socket)?;
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let (release, wait) = oneshot::channel();
    let provider = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\r\n\r\n") { let mut byte = [0]; stream.read_exact(&mut byte).await.unwrap(); bytes.push(byte[0]); }
        let mut body = [0; 2]; stream.read_exact(&mut body).await.unwrap();
        assert!(bytes.starts_with(b"POST /v1/chat/completions HTTP/1.1\r\n"));
        counter.fetch_add(1, Ordering::SeqCst);
        stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\ndata: first\n\n").await.unwrap();
        let _ = wait.await;
        let _ = stream.write_all(b"data: last\n\n").await;
    });
    let service = Service { socket, bindings: vec![Binding { method: "POST".into(), path: "/v1/chat/completions".into() }], cache:None, external_authority:None };
    let server = MeshTransport::start(Config { key_path: Some(dir.path().join("server.key")), bind_addr:Some("127.0.0.1:0".parse()?), use_n0_public_relays:false, peers: vec![Peer { node_id:client_key.public(), addresses:vec![], relay_url:None }], workload_services:BTreeMap::from([("vision".into(), service)]), ..Default::default() }).await?;
    let client = MeshTransport::start(Config { key_path:Some(dir.path().join("client.key")), bind_addr:Some("127.0.0.1:0".parse()?), use_n0_public_relays:false, peers:vec![Peer { node_id:server.node_id(), addresses:server.bound_sockets(), relay_url:None }], ..Default::default() }).await?;
    let outsider = MeshTransport::start(Config { key_path:Some(dir.path().join("outsider.key")), bind_addr:Some("127.0.0.1:0".parse()?), use_n0_public_relays:false, peers:vec![Peer { node_id:server.node_id(), addresses:server.bound_sockets(), relay_url:None }], ..Default::default() }).await?;
    let denied = Request { class:"vision".into(), method:"POST".into(), path:"/v1/chat/completions".into(), content_type:"application/json".into(), body:vec![] };
    let mut denied = open(&outsider, server.node_id(), denied).await?;
    assert!(!matches!(timeout(Duration::from_secs(5), denied.next_chunk()).await?, Ok(Some(_))));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    outsider.close().await;
    let undeclared = Request { class:"vision".into(), method:"POST".into(), path:"/other".into(), content_type:"application/json".into(), body:vec![] };
    let mut rejected = open(&client, server.node_id(), undeclared).await?;
    assert!(!matches!(timeout(Duration::from_secs(5), rejected.next_chunk()).await?, Ok(Some(_))));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let request = Request { class:"vision".into(), method:"POST".into(), path:"/v1/chat/completions".into(), content_type:"application/json".into(), body:b"{}".to_vec() };
    let mut response = open(&client, server.node_id(), request).await?;
    let first = timeout(Duration::from_secs(5), response.next_chunk()).await??.unwrap();
    assert!(String::from_utf8_lossy(&first).contains("data: first"));
    assert!(!provider.is_finished());
    drop(response);
    let _ = release.send(());
    provider.await?;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    client.close().await; server.close().await;
    Ok(())
}

#[tokio::test]
async fn authorized_mesh_cache_skips_only_opted_in_operation() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir()?;
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))?;
    let client_key = iroh::SecretKey::generate();
    std::fs::write(dir.path().join("client.key"), client_key.to_bytes())?;
    let socket = dir.path().join("cache-provider.sock");
    let listener = UnixListener::bind(&socket)?;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let provider = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let count = count.clone();
            tokio::spawn(async move {
                let mut header=Vec::new();
                while !header.ends_with(b"\r\n\r\n") { let mut b=[0]; if stream.read_exact(&mut b).await.is_err() { return; } header.push(b[0]); }
                let head = String::from_utf8_lossy(&header);
                let len = head.lines().find_map(|line| line.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse::<usize>().ok())).unwrap_or(0);
                let mut body=vec![0;len]; if stream.read_exact(&mut body).await.is_err() { return; }
                count.fetch_add(1, Ordering::SeqCst);
                let reply: &[u8] = if head.starts_with("POST /partial ") { b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 3\r\nConnection: close\r\n\r\n{}" } else { b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}" };
                let _ = stream.write_all(reply).await;
            });
        }
    });
    let image = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let manifest = format!(r#"{{"version":1,"class":"fixture","revision":"v1","image":"{image}","api":{{"profile":"generic-http","port":8080,"readiness_path":"/readyz","bindings":[{{"method":"POST","path":"/cached","operation_id":"cached","deterministic_cache":true}},{{"method":"POST","path":"/live","operation_id":"live"}},{{"method":"POST","path":"/partial","operation_id":"partial","deterministic_cache":true}}]}},"lifecycle":{{"idle_ttl_ms":10,"cache_ttl_ms":10000}},"state":{{"cache":{{"deterministic":true}}}}}}"#);
    let cache = CacheConfig { manifest_json:manifest, trusted_images:[image.into()].into(), tenants:BTreeMap::from([(client_key.public().to_string(), "tenant-a".into())]), root:dir.path().to_owned() };
    let service = Service { socket, bindings:vec![Binding { method:"POST".into(),path:"/cached".into() }, Binding { method:"POST".into(),path:"/live".into() }, Binding { method:"POST".into(),path:"/partial".into() }], cache:Some(cache), external_authority:None };
    let server = MeshTransport::start(Config { key_path:Some(dir.path().join("server.key")), bind_addr:Some("127.0.0.1:0".parse()?), use_n0_public_relays:false, peers:vec![Peer { node_id:client_key.public(),addresses:vec![],relay_url:None }], workload_services:BTreeMap::from([("fixture".into(),service)]), ..Default::default() }).await?;
    let client = MeshTransport::start(Config { key_path:Some(dir.path().join("client.key")), bind_addr:Some("127.0.0.1:0".parse()?), use_n0_public_relays:false, peers:vec![Peer { node_id:server.node_id(),addresses:server.bound_sockets(),relay_url:None }], ..Default::default() }).await?;
    for (path, body) in [("/cached", "{}"), ("/cached", "{}"), ("/live", "{}"), ("/live", "{}"), ("/partial", "{}"), ("/partial", "{}"), ("/cached", "{\"stream\":true}"), ("/cached", "{\"stream\":true}")] {
        let mut response = open(&client, server.node_id(), Request { class:"fixture".into(), method:"POST".into(), path:path.into(), content_type:"application/json".into(), body:body.as_bytes().to_vec() }).await?;
        let mut bytes=Vec::new(); while let Some(chunk)=response.next_chunk().await? { bytes.extend(chunk); }
        assert!(bytes.ends_with(b"{}"));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 7);
    provider.abort(); client.close().await; server.close().await;
    Ok(())
}

#[tokio::test]
async fn accepted_task_disconnect_reports_unknown_not_unreachable() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir()?;
    let client_key = iroh::SecretKey::generate();
    std::fs::write(dir.path().join("client.key"), client_key.to_bytes())?;
    let marker = dir.path().join("started");
    let script = dir.path().join("slow");
    std::fs::write(&script, format!("#!/bin/sh\nprintf started > '{}'; sleep 2\n", marker.display()))?;
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700))?;
    let server = MeshTransport::start(Config { key_path:Some(dir.path().join("server.key")), bind_addr:Some("127.0.0.1:0".parse()?), use_n0_public_relays:false, peers:vec![Peer { node_id:client_key.public(),addresses:vec![],relay_url:None }], executors:BTreeMap::from([("slow".into(), vec![script.to_string_lossy().into_owned()])]), ..Default::default() }).await?;
    let client = Arc::new(MeshTransport::start(Config { key_path:Some(dir.path().join("client.key")), bind_addr:Some("127.0.0.1:0".parse()?), use_n0_public_relays:false, peers:vec![Peer { node_id:server.node_id(),addresses:server.bound_sockets(),relay_url:None }], ..Default::default() }).await?);
    let peer = server.node_id();
    let worker = client.clone();
    let call = tokio::spawn(async move { worker.run_task(peer,"once","slow",b"",Duration::from_secs(10),Duration::from_secs(10)).await });
    timeout(Duration::from_secs(5), async { while !marker.exists() { tokio::time::sleep(Duration::from_millis(10)).await; } }).await?;
    server.close().await;
    assert!(matches!(timeout(Duration::from_secs(5), call).await??, Err(TaskDispatchError::Unknown)));
    if let Ok(client) = Arc::try_unwrap(client) { client.close().await; }
    Ok(())
}

#[tokio::test]
async fn declared_downloader_routes_and_transcription_stream_cross_mesh() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let key = iroh::SecretKey::generate();
    std::fs::write(dir.path().join("client.key"), key.to_bytes())?;
    let socket = dir.path().join("dynamic.sock");
    let listener = UnixListener::bind(&socket)?;
    let (observed, mut requests) = tokio::sync::mpsc::unbounded_channel::<String>();
    let backend = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let observed = observed.clone();
            tokio::spawn(async move {
                let mut header=Vec::new();
                while !header.ends_with(b"\r\n\r\n") { let mut b=[0]; if stream.read_exact(&mut b).await.is_err() { return; } header.push(b[0]); }
                let head = String::from_utf8_lossy(&header).to_string();
                let len = head.lines().find_map(|line| line.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse::<usize>().ok())).unwrap_or(0);
                let mut body=vec![0;len]; if stream.read_exact(&mut body).await.is_err() { return; }
                let _ = observed.send(head);
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: ready\n\ndata: done\n\n").await;
            });
        }
    });
    let bindings = [("GET","/api/v1/jobs/{id}"),("GET","/api/v1/jobs/{id}/events"),("GET","/api/v1/artifacts/{id}/content"),("GET","/api/v1/artifacts/{id}/content/{filename}"),("POST","/api/v1/jobs/download"),("POST","/v1/audio/transcriptions")].into_iter().map(|(method,path)| Binding { method:method.into(),path:path.into() }).collect();
    let server = MeshTransport::start(Config { key_path:Some(dir.path().join("server.key")),bind_addr:Some("127.0.0.1:0".parse()?),use_n0_public_relays:false,peers:vec![Peer { node_id:key.public(),addresses:vec![],relay_url:None }],workload_services:BTreeMap::from([("media".into(),Service { socket,bindings,cache:None,external_authority:Some("127.0.0.1:18434".into()) })]),..Default::default() }).await?;
    let client = MeshTransport::start(Config { key_path:Some(dir.path().join("client.key")),bind_addr:Some("127.0.0.1:0".parse()?),use_n0_public_relays:false,peers:vec![Peer { node_id:server.node_id(),addresses:server.bound_sockets(),relay_url:None }],..Default::default() }).await?;
    for (method,path) in [("GET","/api/v1/jobs/job-1"),("GET","/api/v1/jobs/job-1/events?cursor=4"),("GET","/api/v1/artifacts/art-1/content"),("GET","/api/v1/artifacts/art-1/content/clip.mp4"),("POST","/api/v1/jobs/download"),("POST","/v1/audio/transcriptions")] {
        let mut response=open(&client,server.node_id(),Request { class:"media".into(),method:method.into(),path:path.into(),content_type:"application/octet-stream".into(),body:vec![] }).await?;
        let mut bytes=Vec::new(); while let Some(chunk)=response.next_chunk().await? { bytes.extend(chunk); }
        assert!(bytes.windows(b"data: done".len()).any(|w| w == b"data: done"));
        let header=requests.recv().await.unwrap();
        assert_eq!(header.lines().next().unwrap(),format!("{method} {path} HTTP/1.1"));
        assert!(header.contains("X-Forwarded-Host: 127.0.0.1:18434\r\n"));
    }
    let mut rejected=open(&client,server.node_id(),Request { class:"media".into(),method:"GET".into(),path:"/api/v1/jobs/a%2fb".into(),content_type:"".into(),body:vec![] }).await?;
    assert!(!matches!(timeout(Duration::from_secs(5),rejected.next_chunk()).await?,Ok(Some(_))));
    backend.abort(); client.close().await; server.close().await;
    Ok(())
}
