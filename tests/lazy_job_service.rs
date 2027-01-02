#![cfg(all(unix, feature = "service"))]

use std::{io::{BufRead, BufReader, Read, Write}, net::TcpStream, os::unix::fs::PermissionsExt, process::{Child, Command, Stdio}, time::{Duration, Instant}};

struct Daemon(Child);

#[test]
fn durable_preferences_do_not_block_other_jobs_or_retrieval() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?; let socket=dir.path().join("scheduler.sock");
    let listener=std::os::unix::net::UnixListener::bind(&socket)?;listener.set_nonblocking(true)?;
    let config=dir.path().join("gateway.json");let local=iroh::SecretKey::generate().public().to_string();
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"embedding_task":{"class":"embed:test","deadline_s":10,"durable_preferences":true,"preference_policy":{"allow_cold_start":false,"allow_cloud":false,"local_nodes":[local]}}}))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(config).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new();BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    let caps=http(port,"GET","/v1/compute/preferences/jobs",b"");assert!(caps.starts_with("HTTP/1.1 200") && caps.contains("embed:test"),"{caps}");
    let submission=serde_json::to_vec(&serde_json::json!({"task":{"task_id":"job","class":"embed:test","deadline_s":8,"max_attempts":1},"input_base64":"e30=","mode":"mesh"}))?;
    let denied=request(port,"POST","/v1/jobs",&submission,"Authorization: Bearer fixture\r\nX-Mesh-Preferences: {\"cloud\":true}\r\n");
    assert!(denied.starts_with("HTTP/1.1 403") && denied.contains("preference_forbidden"),"{denied}");
    assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);
    listener.set_nonblocking(false)?;
    let worker=std::thread::spawn(move || -> anyhow::Result<()> {
        for (index,expected) in ["/v1/jobs","/v1/jobs/id","/v1/priors","/v1/jobs","/v1/jobs"].iter().enumerate() {
            let (mut stream,_)=listener.accept()?;let mut reader=BufReader::new(stream.try_clone()?);let mut first=String::new();reader.read_line(&mut first)?;assert!(first.contains(expected),"{first}");let mut length=0;
            loop {let mut l=String::new();reader.read_line(&mut l)?;if l=="\r\n" {break} if let Some(v)=l.to_ascii_lowercase().strip_prefix("content-length: ") {length=v.trim().parse()?;}}
            let mut b=vec![0;length];reader.read_exact(&mut b)?;
            if index==0 {let v:serde_json::Value=serde_json::from_slice(&b)?;assert_eq!(v["warm_only"],true);assert_eq!(v["allowed_nodes"],serde_json::json!([local]));assert_eq!(v["latency_budget_ms"],1500);}
            if index==3 {let v:serde_json::Value=serde_json::from_slice(&b)?;assert!(v.get("allowed_nodes").is_none() && v.get("warm_only").is_none());}
            if index==4 {let v:serde_json::Value=serde_json::from_slice(&b)?;assert_eq!(v["warm_only"],true);assert_eq!(v["allowed_nodes"],serde_json::json!([local]));}
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")?;
        } Ok(())
    });
    let accepted=request(port,"POST","/v1/jobs",&submission,"Authorization: Bearer fixture\r\nX-Mesh-Preferences: {\"cold_start\":false,\"cloud\":false,\"latency_budget_ms\":1500}\r\n");assert!(accepted.starts_with("HTTP/1.1 200"),"{accepted}");
    assert!(http(port,"GET","/v1/jobs/id",b"").starts_with("HTTP/1.1 200"));
    assert!(http(port,"GET","/v1/priors",b"").starts_with("HTTP/1.1 200"));
    let other=serde_json::to_vec(&serde_json::json!({"task":{"task_id":"other","class":"other:test","deadline_s":8,"max_attempts":1},"input_base64":"e30=","mode":"mesh"}))?;
    assert!(http(port,"POST","/v1/jobs",&other).starts_with("HTTP/1.1 200"));
    assert!(http(port,"POST","/v1/jobs",&submission).starts_with("HTTP/1.1 200"));
    worker.join().unwrap()?;Ok(())
}

#[test]
fn durable_policy_without_compatibility_assertion_fails_closed() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?;let socket=dir.path().join("scheduler.sock");
    let listener=std::os::unix::net::UnixListener::bind(&socket)?;listener.set_nonblocking(true)?;
    let config=dir.path().join("gateway.json");let local=iroh::SecretKey::generate().public().to_string();
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"embedding_task":{"class":"embed:test","deadline_s":10,"preference_policy":{"allow_cold_start":false,"allow_cloud":false,"local_nodes":[local]}}}))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(config).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new();BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    let caps=http(port,"GET","/v1/compute/preferences/jobs",b"");assert!(caps.starts_with("HTTP/1.1 403"),"{caps}");
    let submission=serde_json::to_vec(&serde_json::json!({"task":{"task_id":"job","class":"embed:test","deadline_s":8,"max_attempts":1},"input_base64":"e30=","mode":"mesh"}))?;
    let denied=http(port,"POST","/v1/jobs",&submission);assert!(denied.starts_with("HTTP/1.1 503") && denied.contains("durable_policy_unavailable"),"{denied}");
    assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);Ok(())
}

#[test]
fn durable_preferences_persist_without_replay_across_restart() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?;std::fs::set_permissions(dir.path(),std::fs::Permissions::from_mode(0o700))?;let root=dir.path().canonicalize()?;
    let socket=root.join("core.sock");let config=root.join("core.json");let log=root.join("runs");
    let command=format!("echo run >> '{}'; sleep 0.5; cat",log.display());
    let rule=serde_json::json!({"side_effect_free":false,"streaming":false,"cacheable":false,"max_attempts":1});
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"executors":{"embed:test":["/bin/sh","-c",command],"other:test":["/bin/cat"]},"job_state_dir":root,"job_policies":{"embed:test":rule,"other:test":rule}}))?)?;
    let start=||->anyhow::Result<Daemon>{Ok(Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).args(["--socket",socket.to_str().unwrap(),"--config",config.to_str().unwrap()]).stderr(Stdio::null()).spawn()?))};
    let daemon=start()?;let until=Instant::now()+Duration::from_secs(10);while !socket.exists() {anyhow::ensure!(Instant::now()<until,"no socket");std::thread::sleep(Duration::from_millis(10));}
    let local=iroh::SecretKey::generate().public().to_string();let gw=root.join("gw.json");
    std::fs::write(&gw,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"embedding_task":{"class":"embed:test","deadline_s":10,"durable_preferences":true,"preference_policy":{"allow_cold_start":true,"allow_cloud":true,"local_nodes":[local]}}}))?)?;
    let make_gateway=||->anyhow::Result<(Daemon,u16)>{let mut p=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(&gw).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);let mut line=String::new();BufReader::new(p.0.stdout.take().unwrap()).read_line(&mut line)?;let port=line.trim().parse::<std::net::SocketAddr>()?.port();Ok((p,port))};
    let (gateway,port)=make_gateway()?;
    let job=serde_json::to_vec(&serde_json::json!({"task":{"task_id":"durable","class":"embed:test","deadline_s":5,"max_attempts":1},"input_base64":"aGVsbG8=","mode":"embedded"}))?;
    let auth="Authorization: Bearer fixture\r\nX-Mesh-Preferences: {\"cold_start\":true,\"cloud\":true,\"latency_budget_ms\":4000}\r\n";
    let accepted=request(port,"POST","/v1/jobs",&job,auth);assert!(accepted.starts_with("HTTP/1.1 202"),"{accepted}");
    let location=accepted.split_once("\r\n\r\n").unwrap().0.lines().find_map(|l|l.strip_prefix("location: ")).unwrap().to_owned();
    let deadline=Instant::now()+Duration::from_secs(8);loop{let r=http(port,"GET",&location,b"");if r.contains("\"status\":\"succeeded\""){break}anyhow::ensure!(Instant::now()<deadline,"job did not complete: {r}");std::thread::sleep(Duration::from_millis(20));}
    assert_eq!(std::fs::read_to_string(&log)?.lines().count(),1);
    let changed=request(port,"POST","/v1/jobs",&job,"Authorization: Bearer fixture\r\nX-Mesh-Preferences: {\"latency_budget_ms\":3000}\r\n");assert!(changed.starts_with("HTTP/1.1 409"),"{changed}");
    drop(gateway);drop(daemon);
    if socket.exists(){std::fs::remove_file(&socket)?;}
    let restarted=start()?;let deadline=Instant::now()+Duration::from_secs(8);while !socket.exists(){anyhow::ensure!(Instant::now()<deadline,"restart socket missing");std::thread::sleep(Duration::from_millis(10));}
    let (_gateway,port)=make_gateway()?;let repeat=request(port,"POST","/v1/jobs",&job,auth);assert!(repeat.starts_with("HTTP/1.1 200"),"{repeat}");
    let read=http(port,"GET",&location,b"");assert!(read.contains("\"status\":\"succeeded\"") && read.contains("aGVsbG8="),"{read}");
    let id=location.rsplit('/').next().unwrap();let persisted:serde_json::Value=serde_json::from_slice(&std::fs::read(root.join("mesh-jobs-v1").join(format!("{id}.json")))?)?;
    assert_eq!(persisted["constraints"]["latency_budget_ms"],4000);assert_eq!(persisted["constraints"]["warm_only"],false);
    assert_eq!(persisted["constraints"]["deadline_at_ms"].as_u64().unwrap(),persisted["created_ms"].as_u64().unwrap()+4000);
    assert_eq!(std::fs::read_to_string(&log)?.lines().count(),1);drop(restarted);Ok(())
}

#[test]
fn durable_deadline_after_dispatch_is_unknown_not_replayed() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?;std::fs::set_permissions(dir.path(),std::fs::Permissions::from_mode(0o700))?;let root=dir.path().canonicalize()?;
    let socket=root.join("core.sock");let config=root.join("core.json");let log=root.join("runs");
    let command=format!("echo run >> '{}'; sleep 1; cat",log.display());
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"executors":{"embed:test":["/bin/sh","-c",command]},"job_state_dir":root,"job_policies":{"embed:test":{"side_effect_free":false,"streaming":false,"cacheable":false,"max_attempts":1}}}))?)?;
    let start=||->anyhow::Result<Daemon>{Ok(Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).args(["--socket",socket.to_str().unwrap(),"--config",config.to_str().unwrap()]).stderr(Stdio::null()).spawn()?))};
    let daemon=start()?;let until=Instant::now()+Duration::from_secs(10);while !socket.exists(){anyhow::ensure!(Instant::now()<until,"no socket");std::thread::sleep(Duration::from_millis(10));}
    let gw=root.join("gw.json");std::fs::write(&gw,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"embedding_task":{"class":"embed:test","deadline_s":10,"durable_preferences":true}}))?)?;
    let make_gateway=||->anyhow::Result<(Daemon,u16)>{let mut p=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(&gw).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);let mut line=String::new();BufReader::new(p.0.stdout.take().unwrap()).read_line(&mut line)?;let port=line.trim().parse::<std::net::SocketAddr>()?.port();Ok((p,port))};
    let (gateway,port)=make_gateway()?;let job=serde_json::to_vec(&serde_json::json!({"task":{"task_id":"timeout","class":"embed:test","deadline_s":5,"max_attempts":1},"input_base64":"aGVsbG8=","mode":"embedded"}))?;
    let auth="Authorization: Bearer fixture\r\nX-Mesh-Preferences: {\"latency_budget_ms\":300}\r\n";
    let accepted=request(port,"POST","/v1/jobs",&job,auth);assert!(accepted.starts_with("HTTP/1.1 202"),"{accepted}");
    let location=accepted.split_once("\r\n\r\n").unwrap().0.lines().find_map(|l|l.strip_prefix("location: ")).unwrap().to_owned();
    let deadline=Instant::now()+Duration::from_secs(8);loop{let r=http(port,"GET",&location,b"");if r.contains("\"status\":\"unknown\""){break}anyhow::ensure!(Instant::now()<deadline,"job did not become unknown: {r}");std::thread::sleep(Duration::from_millis(20));}
    assert_eq!(std::fs::read_to_string(&log)?.lines().count(),1);drop(gateway);drop(daemon);if socket.exists(){std::fs::remove_file(&socket)?;}
    let _daemon=start()?;let until=Instant::now()+Duration::from_secs(8);while !socket.exists(){anyhow::ensure!(Instant::now()<until,"no restart");std::thread::sleep(Duration::from_millis(10));}
    let (_gateway,port)=make_gateway()?;let repeat=request(port,"POST","/v1/jobs",&job,auth);assert!(repeat.contains("\"status\":\"unknown\""),"{repeat}");
    assert_eq!(std::fs::read_to_string(&log)?.lines().count(),1);Ok(())
}

#[test]
fn durable_deadline_expires_in_queue_without_dispatch() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?;std::fs::set_permissions(dir.path(),std::fs::Permissions::from_mode(0o700))?;let root=dir.path().canonicalize()?;
    let socket=root.join("core.sock");let config=root.join("core.json");let log=root.join("runs");
    let command=format!("echo run >> '{}'; sleep 2; cat",log.display());
    let policy=serde_json::json!({"side_effect_free":true,"streaming":false,"cacheable":false,"max_attempts":2});
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"executors":{"race:test":["/bin/sh","-c",command],"embed:test":["/bin/sh","-c",command]},"job_state_dir":root,"job_policies":{"race:test":policy,"embed:test":policy},"job_speculation":{"race:test":2}}))?)?;
    let _daemon=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).args(["--socket",socket.to_str().unwrap(),"--config",config.to_str().unwrap()]).stderr(Stdio::null()).spawn()?);
    let until=Instant::now()+Duration::from_secs(10);while !socket.exists(){anyhow::ensure!(Instant::now()<until,"no socket");std::thread::sleep(Duration::from_millis(10));}
    let gw=root.join("gw.json");std::fs::write(&gw,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"embedding_task":{"class":"embed:test","deadline_s":10,"durable_preferences":true}}))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(gw).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);let mut line=String::new();BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    for n in 0..4 {let data=serde_json::to_vec(&serde_json::json!({"task":{"task_id":format!("busy{n}"),"class":"race:test","deadline_s":5,"max_attempts":2},"input_base64":"e30=","mode":"embedded"}))?;let r=http(port,"POST","/v1/jobs",&data);assert!(r.starts_with("HTTP/1.1 202"),"{r}");}
    let until=Instant::now()+Duration::from_secs(5);while std::fs::read_to_string(&log).map_or(0,|x|x.lines().count())<8 {anyhow::ensure!(Instant::now()<until,"workers not occupied");std::thread::sleep(Duration::from_millis(10));}
    let job=serde_json::to_vec(&serde_json::json!({"task":{"task_id":"queued","class":"embed:test","deadline_s":5,"max_attempts":1},"input_base64":"e30=","mode":"embedded"}))?;
    let response=request(port,"POST","/v1/jobs",&job,"Authorization: Bearer fixture\r\nX-Mesh-Preferences: {\"latency_budget_ms\":150}\r\n");assert!(response.starts_with("HTTP/1.1 202"),"{response}");
    let location=response.split_once("\r\n\r\n").unwrap().0.lines().find_map(|l|l.strip_prefix("location: ")).unwrap();let until=Instant::now()+Duration::from_secs(1);
    loop{let r=http(port,"GET",location,b"");if r.contains("\"status\":\"failed\""){break}anyhow::ensure!(Instant::now()<until,"queue expiry was not timely: {r}");std::thread::sleep(Duration::from_millis(10));}
    assert_eq!(std::fs::read_to_string(&log)?.lines().count(),8);
    std::thread::sleep(Duration::from_millis(2200));assert_eq!(std::fs::read_to_string(&log)?.lines().count(),8);Ok(())
}

#[test]
fn unsupported_embedding_preferences_are_rejected_before_dispatch() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?;
    let socket=dir.path().join("scheduler.sock");
    let listener=std::os::unix::net::UnixListener::bind(&socket)?;
    listener.set_nonblocking(true)?;
    let config=dir.path().join("gateway.json");
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"embedding_task":{"class":"synthetic:embedding","deadline_s":10}}))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(config).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new(); BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;
    let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    assert!(request(port,"GET","/v1/compute/preferences",b"","").starts_with("HTTP/1.1 401"));
    assert!(request(port,"POST","/v1/embeddings",b"{}","X-Mesh-Preferences: nope\r\n").starts_with("HTTP/1.1 401"));
    assert!(request(port,"GET","/v1/jobs/id",b"","Authorization: Bearer fixture\r\nX-Mesh-Preferences: {}\r\n").starts_with("HTTP/1.1 403"));
    let caps=http(port,"GET","/v1/compute/preferences",b"");
    assert!(caps.starts_with("HTTP/1.1 200") && caps.contains("\"latency_budget_ms\"") && caps.contains("10000"),"{caps}");
    for (header,status) in [
        ("X-Mesh-Preferences: {\"cold_start\":\"deny\"}\r\n",422),
        ("X-Mesh-Preferences: {\"cloud\":\"deny\"}\r\n",422),
        ("X-Mesh-Preferences: {\"latency_budget_ms\":100,\"cloud\":\"deny\"}\r\n",422),
        ("X-Mesh-Preferences: nope\r\n",400),
        ("X-Mesh-Preferences: []\r\n",400),
        ("X-Mesh-Preferences: {}\r\nX-Mesh-Preferences: {}\r\n",400),
    ] {
        let auth=format!("Authorization: Bearer fixture\r\n{header}");
        let response=request(port,"POST","/v1/embeddings",br#"{"model":"synthetic","input":["hello"]}"#,&auth);
        assert!(response.starts_with(&format!("HTTP/1.1 {status}")),"{response}");
        assert!(response.contains(if status==400 {"\"invalid_preferences\""} else {"\"unsupported_preferences\""}),"{response}");
        assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock,"rejected request reached scheduler");
    }
    let oversized=format!("Authorization: Bearer fixture\r\nX-Mesh-Preferences: {{\"x\":\"{}\"}}\r\n","x".repeat(1024));
    let response=request(port,"POST","/v1/embeddings",b"{}",&oversized);
    assert!(response.starts_with("HTTP/1.1 400") && response.contains("invalid_preferences"),"{response}");
    assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);
    Ok(())
}

#[test]
fn latency_budget_is_negotiated_and_propagated_to_scheduler() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?; let socket=dir.path().join("scheduler.sock");
    let listener=std::os::unix::net::UnixListener::bind(&socket)?; listener.set_nonblocking(true)?;
    let config=dir.path().join("gateway.json");
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"embedding_task":{"class":"synthetic:embedding","deadline_s":10}}))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(config).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new(); BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;
    let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    let caps=http(port,"GET","/v1/compute/preferences",b"");
    assert!(caps.contains("\"latency_budget_ms\"") && caps.contains("10000"),"{caps}");
    for value in ["0","-1","1.5","\"100\"","10001"] {
        let header=format!("Authorization: Bearer fixture\r\nX-Mesh-Preferences: {{\"latency_budget_ms\":{value}}}\r\n");
        let response=request(port,"POST","/v1/embeddings",b"{}",&header);
        assert!(response.starts_with("HTTP/1.1 422") && response.contains("invalid_latency_budget"),"{response}");
        assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);
    }
    listener.set_nonblocking(false)?;
    let worker=std::thread::spawn(move || -> anyhow::Result<()> {
        let (mut stream,_)=listener.accept()?; let mut reader=BufReader::new(stream.try_clone()?);
        let mut length=0; loop {let mut line=String::new();reader.read_line(&mut line)?;if line=="\r\n" {break} if let Some(v)=line.to_ascii_lowercase().strip_prefix("content-length: ") {length=v.trim().parse()?;}}
        let mut body=vec![0;length];reader.read_exact(&mut body)?;
        let value:serde_json::Value=serde_json::from_slice(&body)?;
        assert_eq!(value["task"]["deadline_s"],2); assert_eq!(value["task"]["max_attempts"],1);
        let result=serde_json::to_vec(&serde_json::json!({"status":"completed","served_by":"node","result_base64":data_encoding::BASE64.encode(br#"{"data":[]}"#)}))?;
        write!(stream,"HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",result.len())?;stream.write_all(&result)?;Ok(())
    });
    let response=request(port,"POST","/v1/embeddings",b"{}","Authorization: Bearer fixture\r\nX-Mesh-Preferences: {\"latency_budget_ms\":1500}\r\n");
    assert!(response.starts_with("HTTP/1.1 200"),"{response}");
    worker.join().unwrap()?; Ok(())
}

#[test]
fn latency_budget_bounds_body_and_unknown_scheduler_result() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?; let socket=dir.path().join("scheduler.sock");
    let listener=std::os::unix::net::UnixListener::bind(&socket)?; listener.set_nonblocking(true)?;
    let config=dir.path().join("gateway.json");
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"embedding_task":{"class":"synthetic:embedding","deadline_s":10}}))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(config).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new();BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;
    let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    let mut slow=TcpStream::connect(("127.0.0.1",port))?;slow.set_read_timeout(Some(Duration::from_secs(3)))?;
    slow.write_all(b"POST /v1/embeddings HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer fixture\r\nX-Mesh-Preferences: {\"latency_budget_ms\":100}\r\nContent-Length: 100\r\nConnection: close\r\n\r\n")?;
    let started=Instant::now();let mut response=String::new();slow.read_to_string(&mut response)?;
    assert!(response.starts_with("HTTP/1.1 504") && response.contains("deadline_exceeded_outcome_unknown"),"{response}");
    assert!(started.elapsed()<Duration::from_secs(2));
    assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);
    listener.set_nonblocking(false)?;
    let worker=std::thread::spawn(move || -> anyhow::Result<()> {
        let (_stream,_)=listener.accept()?;
        std::thread::sleep(Duration::from_millis(350));
        listener.set_nonblocking(true)?;
        assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock,"timeout must not retry");
        Ok(())
    });
    let started=Instant::now();
    let response=request(port,"POST","/v1/embeddings",b"{}","Authorization: Bearer fixture\r\nX-Mesh-Preferences: {\"latency_budget_ms\":100}\r\n");
    assert!(response.starts_with("HTTP/1.1 504") && response.contains("deadline_exceeded_outcome_unknown"),"{response}");
    assert!(started.elapsed()<Duration::from_secs(2)); worker.join().unwrap()?;
    Ok(())
}

#[test]
fn cold_and_cloud_preferences_obey_operator_policy_before_dispatch() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?; let socket=dir.path().join("scheduler.sock");
    let listener=std::os::unix::net::UnixListener::bind(&socket)?; listener.set_nonblocking(true)?;
    let local=iroh::SecretKey::generate().public().to_string();
    let config=dir.path().join("gateway.json");
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"embedding_task":{"class":"synthetic:embedding","deadline_s":10,"preference_policy":{"allow_cold_start":false,"allow_cloud":false,"local_nodes":[local]}}}))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(config).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new();BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    let caps=http(port,"GET","/v1/compute/preferences",b"");
    assert!(caps.contains("\"cold_start\":{\"values\":[false]}") && caps.contains("\"cloud\":{\"values\":[false]}"),"{caps}");
    assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);
    for pref in ["{\"cold_start\":true}","{\"cloud\":true}"] {
        let auth=format!("Authorization: Bearer fixture\r\nX-Mesh-Preferences: {pref}\r\n");
        let response=request(port,"POST","/v1/embeddings",b"{}",&auth);
        assert!(response.starts_with("HTTP/1.1 403") && response.contains("preference_forbidden"),"{response}");
        assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);
    }
    let invalid=request(port,"POST","/v1/embeddings",b"{}","Authorization: Bearer fixture\r\nX-Mesh-Preferences: {\"cold_start\":\"false\"}\r\n");
    assert!(invalid.starts_with("HTTP/1.1 422") && invalid.contains("invalid_preferences"),"{invalid}");
    assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);
    listener.set_nonblocking(false)?;
    let worker=std::thread::spawn(move || -> anyhow::Result<()> {
        for n in 0..2 {
            let (mut stream,_)=listener.accept()?;let mut reader=BufReader::new(stream.try_clone()?);let mut length=0;
            loop {let mut line=String::new();reader.read_line(&mut line)?;if line=="\r\n" {break} if let Some(v)=line.to_ascii_lowercase().strip_prefix("content-length: ") {length=v.trim().parse()?;}}
            let mut body=vec![0;length];reader.read_exact(&mut body)?;let value:serde_json::Value=serde_json::from_slice(&body)?;
            assert_eq!(value["warm_only"],true);assert_eq!(value["allowed_nodes"],serde_json::json!([local]));assert_eq!(value["task"]["deadline_s"],if n==0 {2} else {10});
            let result=serde_json::to_vec(&serde_json::json!({"status":"completed","served_by":"node","result_base64":data_encoding::BASE64.encode(br#"{"data":[]}"#)}))?;
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",result.len())?;stream.write_all(&result)?;
        } Ok(())
    });
    let response=request(port,"POST","/v1/embeddings",b"{}","Authorization: Bearer fixture\r\nX-Mesh-Preferences: {\"cold_start\":false,\"cloud\":false,\"latency_budget_ms\":1500}\r\n");
    assert!(response.starts_with("HTTP/1.1 200"),"{response}");
    let response=http(port,"POST","/v1/embeddings",b"{}");assert!(response.starts_with("HTTP/1.1 200"),"{response}");
    worker.join().unwrap()?;Ok(())
}

#[test]
fn cloud_deny_without_operator_allowlist_never_dispatches() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?; let socket=dir.path().join("scheduler.sock");let listener=std::os::unix::net::UnixListener::bind(&socket)?;listener.set_nonblocking(true)?;
    let config=dir.path().join("gateway.json");
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"embedding_task":{"class":"x","deadline_s":10,"preference_policy":{"allow_cold_start":true,"allow_cloud":false}}}))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(config).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new();BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    let explicit=request(port,"POST","/v1/embeddings",b"{}","Authorization: Bearer fixture\r\nX-Mesh-Preferences: {\"cloud\":false}\r\n");
    assert!(explicit.starts_with("HTTP/1.1 403") && explicit.contains("preference_forbidden"),"{explicit}");
    let ordinary=http(port,"POST","/v1/embeddings",b"{}");assert!(ordinary.starts_with("HTTP/1.1 503"),"{ordinary}");
    assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);Ok(())
}

#[test]
fn preferences_are_not_forwarded_to_static_providers() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?;
    let provider=std::net::TcpListener::bind("127.0.0.1:0")?;
    let addr=provider.local_addr()?;
    provider.set_nonblocking(true)?;
    let config=dir.path().join("gateway.json");
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"adapters":[{"endpoint":addr,"bindings":[{"method":"POST","path":"/v1/embeddings"}]}]}))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(config).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new(); BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;
    let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    let caps=http(port,"GET","/v1/compute/preferences",b"");
    assert!(caps.starts_with("HTTP/1.1 403") && caps.contains("preferences_not_enabled"),"{caps}");
    let refused=request(port,"POST","/v1/embeddings",b"{}","Authorization: Bearer fixture\r\nX-Mesh-Preferences: {}\r\n");
    assert!(refused.starts_with("HTTP/1.1 403") && refused.contains("preferences_not_enabled"),"{refused}");
    assert_eq!(provider.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);
    provider.set_nonblocking(false)?;
    let worker=std::thread::spawn(move || -> anyhow::Result<()> {
        let (mut stream,_)=provider.accept()?;
        let mut reader=BufReader::new(stream.try_clone()?); let mut header=String::new();
        loop {let mut line=String::new();reader.read_line(&mut line)?;if line=="\r\n" {break} header.push_str(&line);}
        assert!(!header.to_ascii_lowercase().contains("x-mesh-preferences"));
        stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")?;Ok(())
    });
    let ordinary=http(port,"POST","/v1/embeddings",b"{}");
    assert!(ordinary.starts_with("HTTP/1.1 200"),"{ordinary}");
    worker.join().unwrap()?;
    let conflict=dir.path().join("conflict.json");
    std::fs::write(&conflict,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":dir.path().join("unused.sock"),"embedding_task":{"class":"x","deadline_s":10},"adapters":[{"endpoint":addr,"bindings":[{"method":"POST","path":"/v1/embeddings"}]}]}))?)?;
    let mut other=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(conflict).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new(); BufReader::new(other.0.stdout.take().unwrap()).read_line(&mut line)?;
    let conflict_port=line.trim().parse::<std::net::SocketAddr>()?.port();
    assert!(http(conflict_port,"GET","/v1/compute/preferences",b"").starts_with("HTTP/1.1 409"));
    assert!(http(conflict_port,"POST","/v1/embeddings",b"{}").starts_with("HTTP/1.1 409"));
    Ok(())
}

#[test]
fn embedding_gateway_uses_explicit_mesh_task_route() -> anyhow::Result<()> {
    use std::os::unix::net::UnixListener;
    let dir=tempfile::tempdir()?;
    let socket=dir.path().join("scheduler.sock");
    let listener=UnixListener::bind(&socket)?;
    let worker=std::thread::spawn(move || -> anyhow::Result<()> {
        let (mut stream,_)=listener.accept()?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let mut reader=BufReader::new(stream.try_clone()?);
        let mut line=String::new(); reader.read_line(&mut line)?;
        assert_eq!(line,"POST /v1/task/run HTTP/1.1\r\n");
        let mut length=0;
        loop { line.clear(); reader.read_line(&mut line)?; if line=="\r\n" { break; } if let Some(v)=line.to_ascii_lowercase().strip_prefix("content-length: ") { length=v.trim().parse()?; } }
        let mut body=vec![0;length]; reader.read_exact(&mut body)?;
        let value:serde_json::Value=serde_json::from_slice(&body)?;
        assert_eq!(value["mode"],"mesh"); assert_eq!(value["task"]["class"],"synthetic:embedding");
        let input=data_encoding::BASE64.decode(value["input_base64"].as_str().unwrap().as_bytes())?;
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&input)?["model"],"synthetic");
        let result=br#"{"model":"synthetic","data":[{"index":0,"embedding":[1,0]}]}"#;
        let result=serde_json::to_vec(&serde_json::json!({"status":"completed","served_by":"node","result_base64":data_encoding::BASE64.encode(result)}))?;
        write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",result.len())?; stream.write_all(&result)?; Ok(())
    });
    let path=dir.path().join("gateway.json");
    std::fs::write(&path,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"embedding_task":{"class":"synthetic:embedding","deadline_s":10}}))?)?;
    let mut child=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(path).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new(); BufReader::new(child.0.stdout.take().unwrap()).read_line(&mut line)?;
    let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    let response=request(port,"POST","/v1/embeddings",br#"{"model":"synthetic","input":["hello"]}"#, "Authorization: Bearer fixture\r\nX-Mesh-Preferences: {}\r\n");
    assert!(response.starts_with("HTTP/1.1 200") && response.contains("\"embedding\":[1,0]"),"{response}");
    worker.join().unwrap()?; Ok(())
}

#[tokio::test]
async fn embedding_http_reaches_selected_mesh_worker() -> anyhow::Result<()> {
    use mesh_core::iroh_transport::{Config, MeshTransport, Peer};
    let dir=tempfile::tempdir()?;
    std::fs::set_permissions(dir.path(),std::fs::Permissions::from_mode(0o700))?;
    let root=dir.path().canonicalize()?;
    let key=iroh::SecretKey::generate();
    std::fs::write(dir.path().join("client.key"),key.to_bytes())?;
    let address=std::net::UdpSocket::bind("127.0.0.1:0")?.local_addr()?;
    let worker=std::sync::Arc::new(MeshTransport::start(Config {
        bind_addr:Some("127.0.0.1:0".parse()?),
        key_path:Some(dir.path().join("worker.key")),
        peers:vec![Peer { node_id:key.public(), addresses:vec![address], relay_url:None }],
        executors:[("synthetic:embedding".into(),vec!["/bin/sh".into(),"-c".into(),"cat >/dev/null; printf '%s' '{\"model\":\"synthetic\",\"data\":[{\"index\":0,\"embedding\":[1,0]}]}'".into()])].into(),
        ..Config::default()
    }).await?);
    let mesh=dir.path().join("mesh.json");
    std::fs::write(&mesh,serde_json::to_vec(&serde_json::json!({"key_path":dir.path().join("client.key"),"bind_addr":address,"load_interval_secs":1,"peers":[{"node_id":worker.node_id().to_string(),"addresses":worker.bound_sockets()}]}))?)?;
    let socket=root.join("scheduler.sock");
    let executor=dir.path().join("executor.json");
    std::fs::write(&executor,b"{}")?;
    let mut daemon=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).args(["--socket",socket.to_str().unwrap(),"--config",executor.to_str().unwrap(),"--mesh-config",mesh.to_str().unwrap()]).spawn()?);
    let until=tokio::time::Instant::now()+Duration::from_secs(10);
    while !socket.exists() { anyhow::ensure!(daemon.0.try_wait()?.is_none() && tokio::time::Instant::now()<until,"scheduler socket unavailable"); tokio::time::sleep(Duration::from_millis(25)).await; }
    let path=dir.path().join("gateway.json");
    std::fs::write(&path,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"embedding_task":{"class":"synthetic:embedding","deadline_s":10}}))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(path).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new(); BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;
    let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    let denied=tokio::task::spawn_blocking(move ||http(port,"POST","/v1/embeddings",br#"{"model":"synthetic","input":["hello"]}"#)).await?;
    assert!(denied.starts_with("HTTP/1.1 503"),"unadvertised worker must not be selected: {denied}");
    let publisher=worker.clone();
    let publishing=tokio::spawn(async move { publisher.load_gossip.publish(&publisher).await });
    let result=tokio::time::timeout(Duration::from_secs(15),async {
        loop {
            let socket=socket.clone();
            let loads=tokio::task::spawn_blocking(move || -> anyhow::Result<String> {
                let mut stream=std::os::unix::net::UnixStream::connect(socket)?;
                stream.write_all(b"GET /v1/loads HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
                let mut out=String::new(); stream.read_to_string(&mut out)?; Ok(out)
            }).await??;
            if loads.contains("synthetic:embedding") { break Ok::<_,anyhow::Error>(()); }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await?;
    result?;
    let response=tokio::task::spawn_blocking(move ||http(port,"POST","/v1/embeddings",br#"{"model":"synthetic","input":["hello"]}"#)).await?;
    assert!(response.starts_with("HTTP/1.1 200") && response.contains("\"embedding\":[1,0]"),"{response}");
    publishing.abort(); let _=publishing.await;
    std::sync::Arc::try_unwrap(worker).ok().unwrap().close().await;
    Ok(())
}

#[test]
fn embedding_scheduler_admits_and_reserves_selected_worker() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?;
    std::fs::set_permissions(dir.path(),std::fs::Permissions::from_mode(0o700))?;
    let root=dir.path().canonicalize()?;
    let keys:Vec<_>=(0..3).map(|_|iroh::SecretKey::generate()).collect();
    let addrs:Vec<_>=(0..3).map(|_|std::net::UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap()).collect();
    let mut daemons=Vec::new();
    let fake=root.join("docker");
    let log=root.join("runs");
    std::fs::write(&fake,format!("#!/bin/sh\ncase \"$1\" in image) echo sha256:{};; run) echo run >> {}; cat >/dev/null; printf '%s' '{{\"model\":\"synthetic\",\"data\":[{{\"index\":0,\"embedding\":[1,0]}}]}}';; rm) exit 0;; esac\n","a".repeat(64),log.display()))?;
    std::fs::set_permissions(&fake,std::fs::Permissions::from_mode(0o755))?;
    let executor=root.join("executor.json"); std::fs::write(&executor,b"{}")?;
    for i in 0..3 {
        let key=root.join(format!("key{i}")); std::fs::write(&key,keys[i].to_bytes())?;
        let peers:Vec<_>=if i==0 { (1..3).map(|n|serde_json::json!({"node_id":keys[n].public().to_string(),"addresses":[addrs[n]]})).collect() } else { vec![serde_json::json!({"node_id":keys[0].public().to_string(),"addresses":[addrs[0]]})] };
        let mut mesh=serde_json::json!({"key_path":key,"bind_addr":addrs[i],"load_interval_secs":1,"use_n0_public_relays":false,"peers":peers});
        if i>0 {
            mesh["job_budget"]=serde_json::json!({"ram_mb":16,"vram_mb":0});
            mesh["physical_admission_min_free_mb"]=if i==1 {0u64.into()} else {u64::MAX.into()};
            if i==1 { mesh["pressure_guard"]=serde_json::json!({"min_available_mb":1,"max_swap_used_mb":u64::MAX,"max_memory_psi_avg10":100.0,"interval_ms":100,"max_io_psi_avg10":100.0,"max_swapout_pages_per_interval":u64::MAX}); }
            mesh["jobs"]=serde_json::json!({"synthetic:embedding":{"image":format!("sha256:{}","a".repeat(64)),"ram_mb":1,"docker_args":["--cpus","1","--memory-swap","1m"],"invoke":{"kind":"stdin"}}});
        }
        let config=root.join(format!("mesh{i}.json")); std::fs::write(&config,serde_json::to_vec(&mesh)?)?;
        let socket=root.join(format!("node{i}.sock"));
        daemons.push(Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).args(["--socket",socket.to_str().unwrap(),"--config",executor.to_str().unwrap(),"--mesh-config",config.to_str().unwrap()]).env("MESH_DOCKER",&fake).spawn()?));
    }
    let scheduler=root.join("node0.sock");
    let until=Instant::now()+Duration::from_secs(15);
    loop {
        for (i, daemon) in daemons.iter_mut().enumerate() {
            if let Some(status) = daemon.0.try_wait()? {
                anyhow::bail!("isolated scheduler fixture node{i} exited with {status}");
            }
        }
        anyhow::ensure!(Instant::now()<until,"isolated scheduler gossip did not converge");
        if let Ok(mut stream)=std::os::unix::net::UnixStream::connect(&scheduler) {
            stream.set_read_timeout(Some(Duration::from_secs(2)))?;
            stream.write_all(b"GET /v1/loads HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
            let mut text=String::new(); stream.read_to_string(&mut text)?;
            if let Some((_,body))=text.split_once("\r\n\r\n") {
                let data:serde_json::Value=serde_json::from_str(body)?;
                let loads=data["loads"].as_array().unwrap();
                let row=|i:usize|loads.iter().find(|r|r["load"]["node_id"]==keys[i].public().to_string());
                if let (Some(good),Some(denied))=(row(1),row(2)) {
                    if good["load"]["classes_supported"].as_array().unwrap().iter().any(|c|c=="synthetic:embedding") {
                        assert!(!denied["load"]["classes_supported"].as_array().unwrap().iter().any(|c|c=="synthetic:embedding"));
                        break;
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let config=root.join("gateway.json");
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":scheduler,"embedding_task":{"class":"synthetic:embedding","deadline_s":10}}))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(config).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new(); BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;
    let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    let reply=http(port,"POST","/v1/embeddings",br#"{"model":"synthetic","input":["hello"]}"#);
    assert!(reply.starts_with("HTTP/1.1 200") && reply.contains("\"embedding\":[1,0]"),"{reply}");
    assert_eq!(std::fs::read_to_string(log)?.lines().count(),1);
    Ok(())
}

#[test]
fn external_adapter_only_forwards_declared_paths() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?;
    let path=dir.path().join("gateway.json");
    let config=serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"adapters":[{"endpoint":"127.0.0.1:1","bindings":[{"method":"GET","path":"/api/v1/jobs/{id}"}]}]});
    std::fs::write(&path,serde_json::to_vec(&config)?)?;
    let mut child=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(path).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new(); BufReader::new(child.0.stdout.take().unwrap()).read_line(&mut line)?;
    let addr:std::net::SocketAddr=line.trim().parse()?;
    assert!(http(addr.port(),"GET","/api/v1/jobs/sample",b"").starts_with("HTTP/1.1 502"));
    assert!(http(addr.port(),"POST","/api/v1/jobs/sample",b"").starts_with("HTTP/1.1 403"));
    Ok(())
}

#[test]
fn ocr_worker_translates_raw_input_and_returns_only_text() -> anyhow::Result<()> {
    let listener=std::net::TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let mut child=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--ocr-worker").arg(listener.local_addr()?.to_string()).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()?);
    child.0.stdin.take().unwrap().write_all(b"%PDF-test")?;
    let until=Instant::now()+Duration::from_secs(3);
    let mut socket=loop {
        if let Ok((s,_))=listener.accept(){break s;}
        anyhow::ensure!(child.0.try_wait()?.is_none() && Instant::now()<until,"worker did not contact OCR provider");
        std::thread::sleep(Duration::from_millis(10));
    };
    socket.set_read_timeout(Some(Duration::from_secs(3)))?;
    let mut reader=BufReader::new(&socket);
    let mut lines=reader.by_ref().lines();
    assert_eq!(lines.next().unwrap()?,"POST /v1/ocr HTTP/1.1");
    let mut len=0;
    for line in lines { let line=line?; if line.is_empty(){break;} if let Some(v)=line.to_lowercase().strip_prefix("content-length: "){len=v.parse()?;} }
    let mut body=vec![0;len];reader.read_exact(&mut body)?;
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&body)?["document"]["document_url"],"data:application/pdf;base64,JVBERi10ZXN0");
    let reply=r#"{"model":"ocr","pages":[{"index":0,"markdown":"first"},{"index":1,"markdown":"second"}]}"#;
    write!(socket,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",reply.len())?;
    let mut text=String::new(); child.0.stdout.take().unwrap().read_to_string(&mut text)?;
    assert!(child.0.wait()?.success()); assert_eq!(text,"first\nsecond"); Ok(())
}

#[test]
fn standalone_gateway_catalog_requires_authorization() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?;
    let config=dir.path().join("gateway.json");
    let manifest=std::fs::canonicalize("src/providers/manifests/stt.json")?;
    let m:serde_json::Value=serde_json::from_slice(&std::fs::read(&manifest)?)?;
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[m["image"]],"routes":[{"manifest":manifest,"endpoint":"127.0.0.1:1"}]}))?)?;
    let mut child=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(config).env("MESH_GATEWAY_TOKEN","fixture-only").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new(); BufReader::new(child.0.stdout.take().unwrap()).read_line(&mut line)?;
    let addr:std::net::SocketAddr=line.trim().parse()?;
    assert!(request(addr.port(),"GET","/v1/models",b"","").starts_with("HTTP/1.1 401"));
    let mut s=TcpStream::connect(addr)?;
    s.write_all(b"GET /v1/models HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer fixture-only\r\nConnection: close\r\n\r\n")?;
    let mut response=String::new(); s.read_to_string(&mut response)?;
    assert!(response.starts_with("HTTP/1.1 200") && response.contains("whisper-1"),"{response}");
    Ok(())
}
impl Drop for Daemon { fn drop(&mut self) { let _=self.0.kill(); let _=self.0.wait(); } }

fn gateway(socket:&std::path::Path) -> (Daemon,u16) {
    let dir=socket.parent().unwrap();
    let path=dir.join("gateway.json");
    let config=serde_json::json!({"listen":"127.0.0.1:0","job_socket":socket,"trusted_images":[format!("sha256:{}","a".repeat(64))],"routes":[{"manifest":dir.join("catalog.json"),"endpoint":"127.0.0.1:1"},{"manifest":dir.join("vision.json"),"endpoint":"127.0.0.1:1"}]});
    std::fs::write(&path,serde_json::to_vec(&config).unwrap()).unwrap();
    let mut child=Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(path).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn().unwrap();
    let mut line=String::new(); BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
    (Daemon(child),line.trim().parse::<std::net::SocketAddr>().unwrap().port())
}

fn http(port:u16,method:&str,path:&str,body:&[u8])->String {
    request(port,method,path,body,"Authorization: Bearer fixture\r\n")
}
fn request(port:u16,method:&str,path:&str,body:&[u8],auth:&str)->String {
    let mut stream=TcpStream::connect(("127.0.0.1",port)).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write!(stream,"{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).unwrap();
    stream.write_all(body).unwrap(); let mut response=String::new(); stream.read_to_string(&mut response).unwrap(); response
}

#[test]
fn detached_job_survives_client_disconnect_and_exposes_durable_result() -> anyhow::Result<()> {
    let dir=tempfile::tempdir()?;
    std::fs::set_permissions(dir.path(),std::fs::Permissions::from_mode(0o700))?;
    let socket=dir.path().join("core.sock");
    let config=dir.path().join("config.json");
    let executions=dir.path().join("executions");
    let race_first=dir.path().join("race-first");
    let race_done=dir.path().join("race-done");
    let catalog=dir.path().join("catalog.json");
    let vision_catalog=dir.path().join("vision.json");
    let image="sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    std::fs::write(&catalog,serde_json::to_vec(&serde_json::json!({"version":1,"class":"echo:test","revision":"v1","image":image,"api":{"profile":"openai","models":["echo-model"],"port":8080,"readiness_path":"/readyz","bindings":[{"method":"POST","path":"/v1/chat/completions"}]},"lifecycle":{"idle_ttl_ms":100,"cache_ttl_ms":100}}))?)?;
    let mut vision:serde_json::Value=serde_json::from_slice(&std::fs::read(&catalog)?)?;
    vision["class"]="vision:test".into();
    std::fs::write(&vision_catalog,serde_json::to_vec(&vision)?)?;
    let command=format!("echo x >> '{}'; sleep 1; cat",executions.display());
    let race_command=format!("if mkdir '{}' 2>/dev/null; then sleep 0.8; printf slow; else sleep 0.1; printf fast; fi; echo done >> '{}'",race_first.display(),race_done.display());
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({
        "executors":{"echo:test":["/bin/sh","-c",command],"race:test":["/bin/sh","-c",race_command]},
        "job_state_dir":dir.path(),
        "job_policies":{"echo:test":{"side_effect_free":true,"streaming":false,"cacheable":false,"max_attempts":2},"vision:test":{"side_effect_free":true,"streaming":false,"cacheable":false,"max_attempts":2},"race:test":{"side_effect_free":true,"streaming":false,"cacheable":false,"max_attempts":2}},
        "job_speculation":{"race:test":2},
        "catalog_manifests":[catalog,vision_catalog], "catalog_trusted_images":[image]
    }))?)?;
    let daemon=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).args(["--socket",socket.to_str().unwrap(),"--config",config.to_str().unwrap()]).env("MESH_NODE_ID","fixture-node").stdout(Stdio::null()).stderr(Stdio::null()).spawn()?);
    let deadline=Instant::now()+Duration::from_secs(10);
    while !socket.exists() && Instant::now()<deadline { std::thread::sleep(Duration::from_millis(10)); }
    assert!(socket.exists());
    let input=serde_json::json!({"task":{"task_id":"opaque-request","class":"echo:test","deadline_s":5,"max_attempts":1},"input_base64":"aGVsbG8=","mode":"embedded","response":{"mode":"async"}});
    let (first_gateway, first_port)=gateway(&socket);
    let models=http(first_port,"GET","/v1/models",b"");
    let models:serde_json::Value=serde_json::from_str(models.split_once("\r\n\r\n").unwrap().1)?;
    assert_eq!(models["data"][0]["id"],"echo-model");
    assert_eq!(models["data"].as_array().unwrap().len(),1);
    if std::env::var_os("MESH_OPENAI_SDK_TEST").is_some() {
        let script="from openai import OpenAI; import sys; c=OpenAI(base_url=sys.argv[1],api_key='fixture'); assert [m.id for m in c.models.list()] == ['echo-model']";
        let status=Command::new("python3").args(["-c",script,&format!("http://127.0.0.1:{first_port}/v1")]).status()?;
        assert!(status.success(),"OpenAI SDK catalog failed");
    }
    let response=http(first_port,"POST","/v1/jobs",&serde_json::to_vec(&input)?);
    assert!(response.starts_with("HTTP/1.1 202"),"{response}");
    let (header,body)=response.split_once("\r\n\r\n").unwrap();
    let location=header.lines().find_map(|line| line.strip_prefix("location: ")).unwrap();
    let job:serde_json::Value=serde_json::from_str(body)?;
    assert_eq!(job["status"],"queued");
    assert!(location.starts_with("/v1/jobs/"));
    drop(first_gateway);
    let (second_gateway, second_port)=gateway(&socket);
    let repeated=http(second_port,"POST","/v1/jobs",&serde_json::to_vec(&input)?);
    assert!(repeated.contains(location));
    let deadline=Instant::now()+Duration::from_secs(10);
    loop {
        let response=http(second_port,"GET",location,b"");
        let body=response.split_once("\r\n\r\n").unwrap().1;
        let job:serde_json::Value=serde_json::from_str(body)?;
        if job["status"] == "succeeded" { assert_eq!(job["result"]["result_base64"],"aGVsbG8="); break; }
        assert!(Instant::now()<deadline,"job did not finish: {job}");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(std::fs::read_to_string(executions)?.lines().count(),1);
    let mut hybrid=input.clone();
    hybrid["task"]["task_id"]="hybrid-request".into();
    hybrid["response"]=serde_json::json!({"mode":"hybrid","wait_ms":2000});
    let hybrid_response=http(second_port,"POST","/v1/jobs",&serde_json::to_vec(&hybrid)?);
    assert!(hybrid_response.starts_with("HTTP/1.1 200"),"{hybrid_response}");
    let hybrid_job:serde_json::Value=serde_json::from_str(hybrid_response.split_once("\r\n\r\n").unwrap().1)?;
    assert_eq!(hybrid_job["status"],"succeeded");
    let mut denied=input.clone(); denied["task"]["class"]="not-allowed".into();
    let denied=http(second_port,"POST","/v1/jobs",&serde_json::to_vec(&denied)?);
    assert!(denied.starts_with("HTTP/1.1 403"),"{denied}");
    let mut race=input.clone(); race["task"]["class"]="race:test".into(); race["task"]["task_id"]="race-request".into(); race["task"]["max_attempts"]=2.into(); race["input_base64"]="e30=".into();
    let race_response=http(second_port,"POST","/v1/jobs",&serde_json::to_vec(&race)?);
    let race_location=race_response.split_once("\r\n\r\n").unwrap().0.lines().find_map(|line|line.strip_prefix("location: ")).unwrap();
    let deadline=Instant::now()+Duration::from_secs(10);
    loop {
        let response=http(second_port,"GET",race_location,b"");
        let job:serde_json::Value=serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1)?;
        if job["status"]=="succeeded" { assert_eq!(job["result"]["result_base64"],"ZmFzdA=="); break; }
        assert!(Instant::now()<deadline,"race did not finish: {job}");
        std::thread::sleep(Duration::from_millis(20));
    }
    let deadline=Instant::now()+Duration::from_secs(5);
    while std::fs::read_to_string(&race_done).map_or(0,|v|v.lines().count()) < 2 && Instant::now()<deadline { std::thread::sleep(Duration::from_millis(20)); }
    assert_eq!(std::fs::read_to_string(&race_done)?.lines().count(),2);
    let prior=http(second_port,"GET","/v1/priors?node=fixture-node&class=echo%3Atest&revision=v1&stage=execution",b"");
    let prior:serde_json::Value=serde_json::from_str(prior.split_once("\r\n\r\n").unwrap().1)?;
    assert!(prior["samples"].as_u64().unwrap_or(0) >= 1,"{prior}");
    let events=http(second_port,"GET",&format!("{location}/events?cursor=0"),b"");
    assert!(events.contains("content-type: text/event-stream"),"{events}");
    assert!(events.contains("id: 1\n") && events.contains("event: done\n"),"{events}");
    let resumed=http(second_port,"GET",&format!("{location}/events?cursor=1"),b"");
    assert!(!resumed.contains("id: 1\n") && resumed.contains("event: done\n"),"{resumed}");
    let mut resume_stream=TcpStream::connect(("127.0.0.1",second_port))?;
    resume_stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    write!(resume_stream,"GET {location}/events HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer fixture\r\nLast-Event-ID: 1\r\nConnection: close\r\n\r\n")?;
    let mut resumed_header=String::new(); resume_stream.read_to_string(&mut resumed_header)?;
    assert!(!resumed_header.contains("id: 1\n") && resumed_header.contains("event: done\n"),"{resumed_header}");
    drop(second_gateway); drop(daemon);
    std::fs::remove_file(&socket)?;
    let _restarted=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).args(["--socket",socket.to_str().unwrap(),"--config",config.to_str().unwrap()]).env("MESH_NODE_ID","fixture-node").stdout(Stdio::null()).stderr(Stdio::null()).spawn()?);
    let deadline=Instant::now()+Duration::from_secs(10);
    while !socket.exists() && Instant::now()<deadline { std::thread::sleep(Duration::from_millis(10)); }
    let (_gateway,port)=gateway(&socket);
    let after_restart=http(port,"GET",location,b"");
    let job:serde_json::Value=serde_json::from_str(after_restart.split_once("\r\n\r\n").unwrap().1)?;
    assert_eq!(job["status"],"succeeded");
    assert_eq!(job["result"]["result_base64"],"aGVsbG8=");
    let prior=http(port,"GET","/v1/priors?node=fixture-node&class=echo%3Atest&revision=v1&stage=execution",b"");
    let prior:serde_json::Value=serde_json::from_str(prior.split_once("\r\n\r\n").unwrap().1)?;
    assert!(prior["samples"].as_u64().unwrap_or(0) >= 1,"{prior}");
    Ok(())
}

#[test]
fn chat_gateway_dispatches_one_local_mesh_task_without_fallback() -> anyhow::Result<()> {
    use std::os::unix::net::UnixListener;
    let dir = tempfile::tempdir()?;
    let socket = dir.path().join("scheduler.sock");
    let listener = UnixListener::bind(&socket)?;
    listener.set_nonblocking(true)?;
    let nodes = vec![iroh::SecretKey::generate().public().to_string(), iroh::SecretKey::generate().public().to_string()];
    let config = dir.path().join("gateway.json");
    std::fs::write(&config, serde_json::to_vec(&serde_json::json!({
        "listen":"127.0.0.1:0", "trusted_images":[], "routes":[], "job_socket":socket,
        "chat_task":{"class":"gemma4:text","model":"gemma4:latest","deadline_s":10,"local_nodes":nodes}
    }))?)?;
    let mut gateway = Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(config).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line = String::new();
    BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;
    let port = line.trim().parse::<std::net::SocketAddr>()?.port();
    assert!(http(port,"GET","/v1/models",b"").contains("gemma4:latest"));
    let body = br#"{"model":"gemma4:latest","messages":[{"role":"user","content":"synthetic"}]}"#;
    let unauth = request(port,"POST","/v1/chat/completions",body, "");
    assert!(unauth.starts_with("HTTP/1.1 401"),"{unauth}");
    for (bad,status) in [(br#"{"model":"cloud","messages":[]}"#.as_slice(),422), (br#"{"model":"gemma4:latest","stream":true,"messages":[]}"#.as_slice(),422), (b"not json".as_slice(),400)] {
        let response=http(port,"POST","/v1/chat/completions",bad);
        assert!(response.starts_with(&format!("HTTP/1.1 {status}")),"{response}");
        assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);
    }
    let job=br#"{"task":{"task_id":"test","class":"gemma4:text","deadline_s":10,"max_attempts":1},"input_base64":"e30=","mode":"mesh"}"#;
    assert!(http(port,"POST","/v1/jobs",job).starts_with("HTTP/1.1 403"));
    assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);
    listener.set_nonblocking(false)?;
    let worker=std::thread::spawn(move || -> anyhow::Result<()> {
        for available in [true,false] {
            let (mut stream,_)=listener.accept()?;
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            let mut reader=BufReader::new(stream.try_clone()?);
            let mut first=String::new();reader.read_line(&mut first)?;
            assert_eq!(first,"POST /v1/task/run HTTP/1.1\r\n");
            let mut length=0;
            loop {let mut l=String::new();reader.read_line(&mut l)?;if l=="\r\n" {break} if let Some(v)=l.to_ascii_lowercase().strip_prefix("content-length: ") {length=v.trim().parse()?;}}
            let mut bytes=vec![0;length];reader.read_exact(&mut bytes)?;
            let v:serde_json::Value=serde_json::from_slice(&bytes)?;
            assert_eq!(v["mode"],"mesh");assert_eq!(v["task"]["class"],"gemma4:text");assert_eq!(v["task"]["max_attempts"],1);
            assert_eq!(v["allowed_nodes"],serde_json::json!(nodes));
            assert_eq!(data_encoding::BASE64.decode(v["input_base64"].as_str().unwrap().as_bytes())?,body);
            let response=if available {serde_json::json!({"status":"completed","served_by":"node","result_base64":data_encoding::BASE64.encode(br#"{"choices":[{"message":{"content":"ok"}}]}"#)})} else {serde_json::json!({"status":"failed","error":"no capable node"})};
            let result=serde_json::to_vec(&response)?;
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",result.len())?;stream.write_all(&result)?;
        }
        listener.set_nonblocking(true)?;
        assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);
        Ok(())
    });
    let response=http(port,"POST","/v1/chat/completions",body);
    assert!(response.starts_with("HTTP/1.1 200") && response.contains("\"content\":\"ok\""),"{response}");
    let unavailable=http(port,"POST","/v1/chat/completions",body);
    assert!(unavailable.starts_with("HTTP/1.1 503") && unavailable.contains("no_available_executor"),"{unavailable}");
    worker.join().unwrap()?;
    Ok(())
}

#[tokio::test]
async fn chat_gateway_reselects_when_a_mesh_worker_loses_capacity() -> anyhow::Result<()> {
    use mesh_core::iroh_transport::{Config, MeshTransport, Peer};
    use std::{sync::Arc, num::NonZeroU64};
    let dir = tempfile::tempdir()?;
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))?;
    let root = dir.path().canonicalize()?;
    let key = iroh::SecretKey::generate();
    let address = std::net::UdpSocket::bind("127.0.0.1:0")?.local_addr()?;
    std::fs::write(root.join("scheduler.key"),key.to_bytes())?;
    let mut workers = Vec::new();
    for (index,marker) in ["worker-a","worker-b"].iter().enumerate() {
        let output = serde_json::json!({"choices":[{"message":{"content":marker}}]}).to_string();
        let command = format!("cat >/dev/null; printf '%s' '{output}'");
        let worker=Arc::new(MeshTransport::start(Config{
            key_path:Some(root.join(format!("worker-{index}.key"))), bind_addr:Some("127.0.0.1:0".parse()?),
            use_n0_public_relays:false, load_interval_secs:NonZeroU64::new(1).unwrap(),
            peers:vec![Peer{node_id:key.public(),addresses:vec![address],relay_url:None}],
            executors:[("gemma4:text".into(),vec!["/bin/sh".into(),"-c".into(),command])].into(),
            ..Config::default()
        }).await?);
        workers.push(worker);
    }
    let nodes=workers.iter().map(|w|w.node_id().to_string()).collect::<Vec<_>>();
    workers[1].load_gossip.set_classes_supported(vec![]);
    let peers=workers.iter().map(|w|serde_json::json!({"node_id":w.node_id().to_string(),"addresses":w.bound_sockets()})).collect::<Vec<_>>();
    let mesh=root.join("mesh.json");
    std::fs::write(&mesh,serde_json::to_vec(&serde_json::json!({"key_path":root.join("scheduler.key"),"bind_addr":address,"load_interval_secs":1,"use_n0_public_relays":false,"peers":peers}))?)?;
    let socket=root.join("scheduler.sock");let executor=root.join("executor.json");std::fs::write(&executor,b"{}")?;
    let mut daemon=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).args(["--socket",socket.to_str().unwrap(),"--config",executor.to_str().unwrap(),"--mesh-config",mesh.to_str().unwrap()]).spawn()?);
    let until=tokio::time::Instant::now()+Duration::from_secs(10);
    while !socket.exists() { anyhow::ensure!(daemon.0.try_wait()?.is_none() && tokio::time::Instant::now()<until,"scheduler socket unavailable");tokio::time::sleep(Duration::from_millis(25)).await; }
    let publishers=workers.iter().map(|worker|{let worker=worker.clone();tokio::spawn(async move{worker.load_gossip.publish(&worker).await})}).collect::<Vec<_>>();
    let path=root.join("gateway.json");
    std::fs::write(&path,serde_json::to_vec(&serde_json::json!({"listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,"chat_task":{"class":"gemma4:text","model":"gemma4:latest","deadline_s":10,"local_nodes":nodes}}))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(path).env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new();BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    for (expected,marker) in [(Some(0usize),"worker-a"),(Some(1),"worker-b"),(None,"")] {
        if expected==Some(1) {workers[0].load_gossip.set_classes_supported(vec![]);workers[1].load_gossip.set_classes_supported(vec!["gemma4:text".into()]);}
        if expected.is_none() {workers[1].load_gossip.set_classes_supported(vec![]);}
        tokio::time::timeout(Duration::from_secs(15),async {
            loop {
                let socket=socket.clone();
                let loads=tokio::task::spawn_blocking(move || -> anyhow::Result<serde_json::Value> {
                    let mut stream=std::os::unix::net::UnixStream::connect(socket)?;stream.set_read_timeout(Some(Duration::from_secs(2)))?;
                    stream.write_all(b"GET /v1/loads HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
                    let mut out=String::new();stream.read_to_string(&mut out)?;
                    Ok(serde_json::from_str(out.split_once("\r\n\r\n").unwrap().1)?)
                }).await??;
                let rows=loads["loads"].as_array().unwrap();
                let capability=|index:usize|rows.iter().find(|r|r["load"]["node_id"]==nodes[index]).map(|r|r["load"]["classes_supported"].as_array().unwrap().iter().any(|c|c=="gemma4:text"));
                if (0..2).all(|i|capability(i)==Some(expected==Some(i))) {break Ok::<(),anyhow::Error>(());}
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await??;
        let result=tokio::task::spawn_blocking(move ||http(port,"POST","/v1/chat/completions",br#"{"model":"gemma4:latest","messages":[{"role":"user","content":"synthetic"}]}"#)).await?;
        if expected.is_some() {assert!(result.starts_with("HTTP/1.1 200") && result.contains(marker),"{result}");}
        else {assert!(result.starts_with("HTTP/1.1 503") && result.contains("no_available_executor"),"{result}");}
    }
    for publisher in publishers {publisher.abort();let _=publisher.await;}
    for worker in workers {Arc::try_unwrap(worker).ok().unwrap().close().await;}
    Ok(())
}

#[test]
fn gigaam_gateway_dispatches_one_local_cold_eligible_task() -> anyhow::Result<()> {
    use std::os::unix::net::UnixListener;
    let dir=tempfile::tempdir()?;
    let socket=dir.path().join("scheduler.sock");
    let listener=UnixListener::bind(&socket)?;
    listener.set_nonblocking(true)?;
    let nodes=vec![iroh::SecretKey::generate().public().to_string(),iroh::SecretKey::generate().public().to_string()];
    let config=dir.path().join("gateway.json");
    std::fs::write(&config,serde_json::to_vec(&serde_json::json!({
        "listen":"127.0.0.1:0","trusted_images":[],"routes":[],"job_socket":socket,
        "stt_task":{"class":"stt:gigaam-v3","model":"gigaam-v3","deadline_s":10,"local_nodes":nodes}
    }))?)?;
    let mut gateway=Daemon(Command::new(env!("CARGO_BIN_EXE_mesh-core-service")).arg("--gateway").arg(config)
        .env("MESH_GATEWAY_TOKEN","fixture").stdout(Stdio::piped()).spawn()?);
    let mut line=String::new();BufReader::new(gateway.0.stdout.take().unwrap()).read_line(&mut line)?;
    let port=line.trim().parse::<std::net::SocketAddr>()?.port();
    assert!(http(port,"GET","/v1/models",b"").contains("gigaam-v3"));
    let audio=b"RIFF\x24\0\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\x80>\0\0\0}\0\0\x02\0\x10\0data\0\0\0\0";
    fn form(model:&str,stream:&str,audio:&[u8])->Vec<u8>{
        let mut out=format!("--fixture\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{model}\r\n--fixture\r\nContent-Disposition: form-data; name=\"stream\"\r\n\r\n{stream}\r\n--fixture\r\nContent-Disposition: form-data; name=\"file\"; filename=\"chunk.wav\"\r\nContent-Type: audio/wav\r\n\r\n").into_bytes();
        out.extend(audio);out.extend(b"\r\n--fixture--\r\n");out
    }
    fn post(port:u16,body:&[u8],auth:bool)->String{
        let mut stream=TcpStream::connect(("127.0.0.1",port)).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        write!(stream,"POST /v1/audio/transcriptions HTTP/1.1\r\nHost: localhost\r\n{}Content-Type: multipart/form-data; boundary=fixture\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",if auth{"Authorization: Bearer fixture\r\n"}else{""},body.len()).unwrap();
        stream.write_all(body).unwrap();let mut response=String::new();stream.read_to_string(&mut response).unwrap();response
    }
    let good=form("gigaam-v3","false",audio);
    assert!(post(port,&good,false).starts_with("HTTP/1.1 401"));
    assert!(post(port,&form("other","false",audio),true).starts_with("HTTP/1.1 422"));
    assert!(post(port,&form("gigaam-v3","true",audio),true).starts_with("HTTP/1.1 422"));
    assert!(post(port,b"invalid multipart",true).starts_with("HTTP/1.1 400"));
    assert_eq!(listener.accept().unwrap_err().kind(),std::io::ErrorKind::WouldBlock);
    let direct=br#"{"task":{"task_id":"x","class":"stt:gigaam-v3","deadline_s":10,"max_attempts":1},"input_base64":"e30=","mode":"mesh"}"#;
    assert!(http(port,"POST","/v1/jobs",direct).starts_with("HTTP/1.1 403"));
    listener.set_nonblocking(false)?;
    let worker=std::thread::spawn(move || -> anyhow::Result<()> {
        for available in [true,false] {
            let (mut stream,_)=listener.accept()?;
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            let mut reader=BufReader::new(stream.try_clone()?);let mut first=String::new();reader.read_line(&mut first)?;
            assert_eq!(first,"POST /v1/task/run HTTP/1.1\r\n");
            let mut length=0;loop{let mut l=String::new();reader.read_line(&mut l)?;if l=="\r\n"{break}if let Some(v)=l.to_ascii_lowercase().strip_prefix("content-length: "){length=v.trim().parse()?;}}
            let mut bytes=vec![0;length];reader.read_exact(&mut bytes)?;
            let q:serde_json::Value=serde_json::from_slice(&bytes)?;
            assert_eq!(q["task"]["class"],"stt:gigaam-v3");assert_eq!(q["mode"],"mesh");assert_eq!(q["task"]["max_attempts"],1);
            assert_eq!(q["allowed_nodes"],serde_json::json!(nodes));assert_ne!(q.get("warm_only"),Some(&serde_json::Value::Bool(true)));
            let decoded=data_encoding::BASE64.decode(q["input_base64"].as_str().unwrap().as_bytes())?;
            let work:serde_json::Value=serde_json::from_slice(&decoded)?;
            assert_eq!(work["model"],"gigaam-v3");assert_eq!(data_encoding::BASE64.decode(work["audio_base64"].as_str().unwrap().as_bytes())?,audio);
            let r=if available{serde_json::json!({"status":"completed","served_by":"worker","result_base64":data_encoding::BASE64.encode(br#"{"text":"test"}"#)})}else{serde_json::json!({"status":"failed","error":"no capable node"})};
            let r=serde_json::to_vec(&r)?;
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",r.len())?;stream.write_all(&r)?;
        }
        Ok(())
    });
    let ok=post(port,&good,true);assert!(ok.starts_with("HTTP/1.1 200")&&ok.contains("\"text\":\"test\""),"{ok}");
    let no=post(port,&good,true);assert!(no.starts_with("HTTP/1.1 503")&&no.contains("no_available_executor"),"{no}");
    worker.join().unwrap()?;
    Ok(())
}
