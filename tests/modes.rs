#![cfg(feature = "transport-iroh")]
use mesh_core::{
    leader::{Leader, Settings},
    quality::Status,
    roster::{Role, Roster, SignedRoster},
};
use std::process::Command;

fn roster(mode: &str) -> Roster {
    let out = Command::new(env!("CARGO_BIN_EXE_mesh-roster"))
        .args(["template", mode])
        .output()
        .unwrap();
    assert!(out.status.success());
    serde_json::from_slice(&out.stdout).unwrap()
}

fn leader(r: &Roster, local: &str) -> Leader {
    Leader::new(
        local.into(),
        r.nodes
            .iter()
            .filter(|n| n.roles.iter().any(|v| matches!(v, Role::Candidate)))
            .map(|n| (n.name.clone(), n.priority)),
        Settings::default(),
        0,
    )
    .with_policy(r.owner_policy.clone())
    .with_ordered_roles(&r.ordered_roles)
}

fn round(l: &mut Leader, ms: u64, down: &str, names: &[&str]) {
    let replies = names
        .iter()
        .map(|&n| {
            (
                n.into(),
                (n != down).then_some(mesh_core::quality::Reply {
                    rtt_ms: 1.,
                    status: None,
                }),
            )
        })
        .collect::<Vec<_>>();
    l.observe_round(
        ms,
        &replies,
        Status {
            version: 1,
            uptime_s: 0,
            reachable_count: None,
            withdrawn: Some(false),
            load: Default::default(),
            owned_domain: None,
        },
    );
}

#[test]
fn peer_roles_survive_loss_of_each_member() {
    let r = roster("peer");
    for down in ["a", "b", "c"] {
        let local = if down == "a" { "b" } else { "a" };
        let mut l = leader(&r, local);
        let peers: Vec<_> = ["a", "b", "c"]
            .into_iter()
            .filter(|id| *id != local)
            .collect();
        for ms in (0..=12000).step_by(2000) {
            round(&mut l, ms, "", &peers);
        }
        for ms in [14000, 16000, 18000] {
            round(&mut l, ms, down, &peers);
        }
        assert_eq!(l.snapshot().roles.len(), 2);
        for role in l.snapshot().roles.values() {
            assert_ne!(role.owner_node_id.as_deref().unwrap(), down);
        }
    }
}

#[test]
fn central_succeeds_on_third_miss_and_returns_after_hold() {
    let mut l = leader(&roster("central"), "client");
    let owners = |l: &Leader, expected: &str| {
        assert_eq!(l.snapshot().roles.len(), 2);
        assert!(l
            .snapshot()
            .roles
            .values()
            .all(|r| r.owner_node_id.as_deref() == Some(expected)));
    };
    for (ms, down, expected) in [
        (0, "", "hub"),
        (2000, "hub", "hub"),
        (4000, "hub", "hub"),
        (6000, "hub", "backup"),
        (8000, "", "backup"),
        (17999, "", "backup"),
        (18000, "", "hub"),
    ] {
        round(&mut l, ms, down, &["hub", "backup"]);
        owners(&l, expected);
    }
}

#[test]
fn signed_legacy_roster_preserves_ordered_default() {
    let payload = serde_json::json!({"domain_id":"old","nodes":[{"name":"old","node_id":"old","roles":["candidate"],"priority":1}],"version":1,"issued_at_hlc":{"physical_ms":1,"logical":0},"relays":[]});
    let key = ed25519_dalek::SigningKey::from_bytes(&[12; 32]);
    let signed = SignedRoster::sign(payload.clone(), &key).unwrap();
    let r = signed.verify(&key.verifying_key()).unwrap();
    assert_eq!(signed.roster, payload);
    assert!(r.nodes[0].child_domain_id.is_none());
    assert_eq!(
        leader(&r, "old").snapshot().roles["coordinator"]
            .owner_node_id
            .as_deref(),
        Some("old")
    );
}

#[test]
fn nested_loopback() {
    assert!(Command::new("python3")
        .args([
            "tests/nested_modes.py",
            env!("CARGO_BIN_EXE_mesh-node"),
            env!("CARGO_BIN_EXE_mesh-roster")
        ])
        .status()
        .unwrap()
        .success());
}
