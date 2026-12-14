use mesh_core::workload::{cache_key, parse_manifest, Policy};

const FIXTURE: &str = r#"{
  "version": 1,
  "class": "fixture:echo",
  "revision": "v1",
  "image": "example/echo@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "api": {"profile": "generic-http", "port": 8080, "readiness_path": "/readyz", "bindings": [{"method": "POST", "path": "/echo"}]},
  "lifecycle": {"idle_ttl_ms": 1000, "cache_ttl_ms": 2000}
}"#;

#[test]
fn sixth_workload_is_declared_without_scheduler_code() {
    let policy = Policy { trusted_images: ["example/echo@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()].into() };
    let spec = parse_manifest(FIXTURE.as_bytes(), &policy).unwrap();
    assert_eq!(spec.class, "fixture:echo");
    assert_eq!(spec.api.bindings[0].path, "/echo");
    assert_eq!(spec.lifecycle.idle_ttl_ms, 1000);
}

#[test]
fn manifest_rejects_untrusted_images_and_host_commands() {
    let policy = Policy::default();
    assert!(parse_manifest(FIXTURE.as_bytes(), &policy).is_err());
    let policy = Policy { trusted_images: ["example/echo@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()].into() };
    assert!(parse_manifest(FIXTURE.replace("\"version\": 1,", "\"version\": 1, \"host_command\": \"sh\",").as_bytes(), &policy).is_err());
    assert!(parse_manifest(FIXTURE.replace("/echo", "http://example.org/").as_bytes(), &policy).is_err());
}

#[test]
fn operator_can_trust_a_local_content_addressed_image() {
    let image = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let policy = Policy { trusted_images: [image.into()].into() };
    let json = FIXTURE.replace("example/echo@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", image);
    assert_eq!(parse_manifest(json.as_bytes(), &policy).unwrap().image, image);
}

#[test]
fn optional_state_separates_required_durable_data_from_deterministic_cache() {
    let policy = Policy { trusted_images: ["example/echo@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()].into() };
    let json = FIXTURE.replace("\"version\": 1,", "\"version\": 1, \"state\": {\"durable\": {\"format\": \"sqlite\", \"version\": 1}, \"cache\": {\"deterministic\": true}},");
    let manifest = parse_manifest(json.as_bytes(), &policy).unwrap();
    assert_eq!(manifest.state.unwrap().durable.unwrap().format, "sqlite");
    assert!(parse_manifest(json.replace("\"deterministic\": true", "\"deterministic\": false").as_bytes(), &policy).is_err());
    assert!(parse_manifest(FIXTURE.as_bytes(), &policy).unwrap().state.is_none());
}

#[test]
fn deterministic_cache_key_is_tenant_revision_input_and_options_scoped() {
    let policy = Policy { trusted_images: ["example/echo@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()].into() };
    let json = FIXTURE.replace("\"version\": 1,", "\"version\": 1, \"state\": {\"cache\": {\"deterministic\": true}},");
    let m = parse_manifest(json.as_bytes(), &policy).unwrap();
    let input = serde_json::json!({"b":2,"a":1});
    let options = serde_json::json!({"quality":1});
    let key = cache_key(&m, "tenant-a", &input, &options).unwrap();
    assert_eq!(key, cache_key(&m, "tenant-a", &serde_json::json!({"a":1,"b":2}), &options).unwrap());
    assert_ne!(key, cache_key(&m, "tenant-b", &input, &options).unwrap());
    assert_ne!(key, cache_key(&m, "tenant-a", &input, &serde_json::json!({"quality":2})).unwrap());
    let mut revision = m.clone(); revision.revision = "v2".into();
    assert_ne!(key, cache_key(&revision, "tenant-a", &input, &options).unwrap());
    assert!(cache_key(&parse_manifest(FIXTURE.as_bytes(), &policy).unwrap(), "tenant-a", &input, &options).is_err());
}

#[test]
fn sixth_http_container_runs_from_manifest_and_reuses_warm_instance() {
    if std::env::var_os("MESH_STICKY_DOCKER_TEST").is_none() { return; }
    use mesh_core::sticky::{transition, Action, Event, Scheduler, Task};
    use std::{io::{Read, Write}, net::TcpStream, process::Command, thread, time::Duration};
    struct Cleanup { image: String, container: String }
    impl Drop for Cleanup { fn drop(&mut self) {
        if !self.container.is_empty() { let _ = Command::new("docker").args(["rm", "-f", &self.container]).output(); }
        if !self.image.is_empty() { let _ = Command::new("docker").args(["image", "rm", &self.image]).output(); }
    } }
    let output = Command::new("docker").args(["build", "--network=none", "--pull=false", "-q", "tests/fixtures/echo"]).output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let mut owned = Cleanup { image: String::from_utf8(output.stdout).unwrap().trim().into(), container: String::new() };
    let manifest = FIXTURE.replace("example/echo@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", &owned.image);
    let policy = Policy { trusted_images: [owned.image.clone()].into() };
    let spec = parse_manifest(manifest.as_bytes(), &policy).unwrap();
    let mut scheduler = Scheduler::new([(spec.class.clone(), spec.lifecycle.idle_ttl_ms)].into());
    let make_task = |id: &str| Task { id:id.into(), class:spec.class.clone(), revision:spec.revision.clone(), payload:vec![], deadline_ms:10000 };
    let (next, actions) = transition(scheduler, Event::Submit { task:make_task("one"), node:"local".into(), now:0 }); scheduler = next;
    assert!(matches!(actions.as_slice(), [Action::Start { .. }]));
    let output = Command::new("docker").args(["run", "--pull=never", "-d", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges", "--network=bridge", "-p", "127.0.0.1::8080", &spec.image]).output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    owned.container = String::from_utf8(output.stdout).unwrap().trim().into();
    let output = Command::new("docker").args(["port", &owned.container, "8080/tcp"]).output().unwrap();
    let address = String::from_utf8(output.stdout).unwrap().trim().to_owned();
    let request = || {
        let mut stream = TcpStream::connect(&address).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        stream.write_all(b"POST /echo HTTP/1.0\r\nContent-Length: 4\r\n\r\nping").unwrap();
        let mut response = String::new(); stream.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.0 200")); assert!(response.ends_with("ping"));
    };
    let mut ready = false;
    for _ in 0..50 {
        if let Ok(mut stream) = TcpStream::connect(&address) {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            if stream.write_all(b"GET /readyz HTTP/1.0\r\n\r\n").is_ok() {
                let mut head = [0; 128];
                if let Ok(n) = stream.read(&mut head) { if head[..n].starts_with(b"HTTP/1.0 200") { ready = true; break; } }
            }
        }
        thread::sleep(Duration::from_millis(100));
    }
    assert!(ready, "fixture did not become ready");
    let (next, actions) = transition(scheduler, Event::Ready { class:spec.class.clone(), revision:spec.revision.clone(), node:"local".into(), instance:owned.container.clone(), capacity:1, now:1 }); scheduler = next;
    assert!(matches!(actions.as_slice(), [Action::Dispatch { instance, .. }] if instance == &owned.container)); request();
    let (next, _) = transition(scheduler, Event::Completed { instance:owned.container.clone(), task_id:"one".into(), now:2 }); scheduler = next;
    let (next, actions) = transition(scheduler, Event::Submit { task:make_task("two"), node:"local".into(), now:3 }); scheduler = next;
    assert!(matches!(actions.as_slice(), [Action::Dispatch { instance, .. }] if instance == &owned.container)); request();
    let (next, _) = transition(scheduler, Event::Completed { instance:owned.container.clone(), task_id:"two".into(), now:4 }); scheduler = next;
    let (_, actions) = transition(scheduler, Event::Tick { now:1004 });
    assert_eq!(actions, vec![Action::Stop { instance:owned.container.clone() }]);
}
