#![cfg(all(unix, feature = "service"))]

use std::{io::{BufRead, BufReader, Read, Write}, net::TcpStream, os::unix::fs::PermissionsExt, process::{Child, Command, Stdio}, time::{Duration, Instant}};

struct Daemon(Child);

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
