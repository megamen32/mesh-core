#![cfg(all(unix, feature = "service"))]

//! A socket left behind by an unclean stop must not wedge the daemon in a
//! restart loop: startup removes a socket nobody answers and refuses beside a
//! daemon that answers. Covers the startup path shared by `meshd` and
//! `mesh-core-service`.

use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A socket file with no listener behind it, as a `kill -9` of meshd leaves.
fn leftover(socket: &Path) {
    drop(std::os::unix::net::UnixListener::bind(socket).unwrap());
    let refused = UnixStream::connect(socket).unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::ConnectionRefused);
}

fn private_root() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let root = dir.path().canonicalize().unwrap();
    (dir, root)
}

fn start(root: &Path) -> (Daemon, PathBuf) {
    let socket = root.join("core.sock");
    let config = root.join("core.json");
    std::fs::write(&config, b"{}").unwrap();
    let daemon = Daemon(
        Command::new(env!("CARGO_BIN_EXE_mesh-core-service"))
            .args(["--socket", socket.to_str().unwrap(), "--config", config.to_str().unwrap()])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    (daemon, socket)
}

/// Plain HTTP/1.1 over the private socket, the way local clients ask meshd.
fn get(socket: &Path, path: &str) -> Option<String> {
    let mut stream = UnixStream::connect(socket).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(3))).ok()?;
    let head = format!("GET {path} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n");
    stream.write_all(head.as_bytes()).ok()?;
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).ok()?;
    Some(String::from_utf8_lossy(&answer).into_owned())
}

/// The daemon's stderr once it has exited, for naming the failure.
fn last_words(daemon: &mut Child) -> String {
    let _ = daemon.wait();
    let mut stderr = String::new();
    if let Some(pipe) = daemon.stderr.take() {
        let _ = std::io::Read::read_to_string(&mut std::io::BufReader::new(pipe), &mut stderr);
    }
    stderr
}

fn wait_until_serving(socket: &Path, daemon: &mut Child) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if let Some(answer) = get(socket, "/v1/peers") {
            if answer.starts_with("HTTP/1.1 200") {
                return;
            }
        } else if let Ok(None) = daemon.try_wait() {
            // Still starting up.
        } else {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let stderr = last_words(daemon);
    panic!("daemon never served {socket:?}: {stderr}");
}

#[test]
fn a_leftover_socket_is_removed_and_a_fresh_daemon_serves() {
    let (_dir, root) = private_root();
    let socket = root.join("core.sock");
    leftover(&socket);
    let (mut daemon, socket) = start(&root);
    wait_until_serving(&socket, &mut daemon.0);
    let answer = get(&socket, "/v1/peers").unwrap();
    assert!(answer.contains("\"peers\""), "{answer}");
}

#[test]
fn a_second_daemon_beside_a_running_one_still_refuses() {
    let (_dir, root) = private_root();
    let (mut first, socket) = start(&root);
    wait_until_serving(&socket, &mut first.0);
    let (mut second, _) = start(&root);
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        match second.0.try_wait().unwrap() {
            Some(status) => break status,
            None => {
                assert!(Instant::now() < deadline, "second daemon ignored the live socket");
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    };
    let stderr = last_words(&mut second.0);
    assert!(!status.success(), "second daemon started beside the first: {stderr}");
    assert!(stderr.contains("socket already exists"), "{stderr}");
    let answer = get(&socket, "/v1/peers").unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "first daemon lost its socket: {answer}");
}
