#![cfg(all(unix, feature = "service"))]

use std::io::{self, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn cli(binary: &str, args: &[&str]) -> String {
    let output = Command::new(binary).args(args).output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn configure(root: &Path) {
    let roster = env!("CARGO_BIN_EXE_mesh-roster");
    let domain = root.join("domain.key");
    let node = root.join("node.key");
    let draft = root.join("draft.json");
    let signed = root.join("signed.json");
    let public = cli(roster, &["keygen", "--key", domain.to_str().unwrap()]);
    let node_id = cli(roster, &["keygen", "--key", node.to_str().unwrap()]);
    let contents = serde_json::json!({
        "domain_id": "local-test",
        "version": 1,
        "issued_at_hlc": {"physical_ms": 1, "logical": 0},
        "ordered_roles": ["control plane"],
        "nodes": [{"node_id": node_id, "name": "local", "priority": 0, "roles": ["candidate"]}]
    });
    std::fs::write(&draft, contents.to_string()).unwrap();
    std::fs::write(
        &signed,
        cli(roster, &["sign", draft.to_str().unwrap(), "--key", domain.to_str().unwrap()]),
    )
    .unwrap();
    let socket = root.join("core.sock");
    let config = cli(
        env!("CARGO_BIN_EXE_meshd"),
        &[
            "init-config",
            signed.to_str().unwrap(),
            &public,
            socket.to_str().unwrap(),
            root.to_str().unwrap(),
        ],
    );
    std::fs::write(
        root.join("meshd.toml"),
        format!(
            "bind_addr = \"127.0.0.1:0\"\n{}\n",
            config.replace("use_n0_public_relays = true", "use_n0_public_relays = false")
        ),
    )
    .unwrap();
}

fn start(root: &Path) -> Daemon {
    Daemon(
        Command::new(env!("CARGO_BIN_EXE_meshd"))
            .arg("--config")
            .arg(root.join("meshd.toml"))
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    )
}

fn peers(socket: &Path) -> io::Result<String> {
    let mut stream = UnixStream::connect(socket)?;
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.write_all(b"GET /v1/peers HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer)?;
    Ok(answer)
}

fn exited_stderr(child: &mut Child) -> String {
    let mut stderr = String::new();
    child.stderr.take().unwrap().read_to_string(&mut stderr).unwrap();
    stderr
}

fn assert_serving(answer: &str) {
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(answer.contains(r#""peers":[]"#), "{answer}");
}

#[test]
fn meshd_recovers_a_leftover_socket_and_refuses_a_second_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    std::fs::set_permissions(&root, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
    configure(&root);
    let socket = root.join("core.sock");
    drop(UnixListener::bind(&socket).unwrap());
    assert_eq!(
        UnixStream::connect(&socket).unwrap_err().kind(),
        io::ErrorKind::ConnectionRefused
    );

    let mut first = start(&root);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = first.0.try_wait().unwrap() {
            panic!("meshd exited with {status}: {}", exited_stderr(&mut first.0));
        }
        if let Ok(answer) = peers(&socket) {
            assert_serving(&answer);
            break;
        }
        assert!(Instant::now() < deadline, "meshd never served {socket:?}");
        std::thread::sleep(Duration::from_millis(20));
    }

    let mut second = start(&root);
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = second.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "second meshd ignored the live socket");
        std::thread::sleep(Duration::from_millis(20));
    };
    let stderr = exited_stderr(&mut second.0);
    assert!(!status.success(), "second meshd started: {stderr}");
    assert!(stderr.contains("another daemon is serving"), "{stderr}");
    assert_serving(&peers(&socket).unwrap());
}
