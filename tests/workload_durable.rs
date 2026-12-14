#![cfg(unix)]

use mesh_core::workload_snapshot::{managed_volume_name, Identity};
use std::process::Command;

#[test]
fn instance_data_survives_container_removal_and_recreation() {
    if std::env::var_os("MESH_DURABLE_DOCKER_TEST").is_none() { return; }
    let mut random = [0;16]; getrandom::fill(&mut random).unwrap();
    let instance = data_encoding::HEXLOWER.encode(&random);
    let identity = Identity { tenant:"test".into(), class:"fixture:db".into(), revision:"v1".into(), format:"sqlite".into(), version:1 };
    let volume = managed_volume_name(&identity, &instance).unwrap();
    struct OwnedVolume(String);
    impl Drop for OwnedVolume { fn drop(&mut self) { let _ = Command::new("docker").args(["volume", "rm", &self.0]).output(); } }
    let created = Command::new("docker").args(["volume", "create", "--label", "mesh-core-test=durable", &volume]).output().unwrap();
    assert!(created.status.success(), "{}", String::from_utf8_lossy(&created.stderr));
    let owned = OwnedVolume(volume);
    let mount = format!("type=volume,source={},target=/data", owned.0);
    let run = |program: &str| Command::new("docker").args(["run", "--rm", "--pull=never", "--network=none", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges", "--mount", &mount, "python:3.12-slim", "python", "-c", program]).output().unwrap();
    let write = run("import sqlite3; c=sqlite3.connect('/data/state.db'); c.execute('create table item (v text)'); c.execute('insert into item values (?)', ('persisted',)); c.commit(); c.close()");
    assert!(write.status.success(), "{}", String::from_utf8_lossy(&write.stderr));
    let read = run("import sqlite3; c=sqlite3.connect('/data/state.db'); print(c.execute('select v from item').fetchone()[0]); c.close()");
    assert!(read.status.success(), "{}", String::from_utf8_lossy(&read.stderr));
    assert_eq!(read.stdout, b"persisted\n");
    assert_eq!(managed_volume_name(&identity, &instance).unwrap(), owned.0);
}
