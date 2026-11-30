use ed25519_dalek::SigningKey;
use mesh_core::roster::{canonical_bytes, Cache, SignedRoster};
use serde_json::{json, Value};
use std::{fs, path::Path};

fn payload(version: u64, ms: u64, logical: u32) -> Value {
    json!({"domain_id":"fleet","version":version,"issued_at_hlc":{"physical_ms":ms,"logical":logical},
           "nodes":[],"relays":[],"extension":{"z":1,"a":"é"}})
}
fn key() -> SigningKey {
    SigningKey::from_bytes(&[37; 32])
}
fn signed(version: u64, ms: u64, logical: u32) -> SignedRoster {
    SignedRoster::sign(payload(version, ms, logical), &key()).unwrap()
}
fn cache(dir: &Path) -> Cache {
    Cache {
        path: dir.join("roster.json"),
        key: key().verifying_key(),
    }
}

#[test]
fn canonical_roundtrip_includes_extensions_and_exact_u64() {
    let data = payload(u64::MAX, 101, 9);
    let bytes = canonical_bytes(&data).unwrap();
    assert_eq!(
        std::str::from_utf8(&bytes).unwrap(),
        r#"{"domain_id":"fleet","extension":{"a":"é","z":1},"issued_at_hlc":{"logical":9,"physical_ms":101},"nodes":[],"relays":[],"version":18446744073709551615}"#
    );
    let envelope = SignedRoster::sign(data, &key()).unwrap();
    let copy: SignedRoster =
        serde_json::from_str(&serde_json::to_string_pretty(&envelope).unwrap()).unwrap();
    assert_eq!(
        copy.verify(&key().verifying_key()).unwrap().version,
        u64::MAX
    );
}

#[test]
fn tampering_or_another_key_cannot_replace_verified_state() {
    let tmp = tempfile::tempdir().unwrap();
    let c = cache(tmp.path());
    c.accept(&signed(1, 0, 0)).unwrap();
    let mut altered = signed(2, 0, 0);
    altered.roster["extension"]["z"] = json!(2);
    assert!(c.accept(&altered).is_err());
    let foreign = SignedRoster::sign(payload(3, 0, 0), &SigningKey::from_bytes(&[38; 32])).unwrap();
    assert!(c.accept(&foreign).is_err());
    assert_eq!(c.load().unwrap().version, 1);
}

#[test]
fn version_precedes_hlc_and_replay_keeps_last_roster() {
    let tmp = tempfile::tempdir().unwrap();
    let c = cache(tmp.path());
    for (v, ms, logical, accept) in [
        (5, 9, 5, true),
        (4, 99, 99, false),
        (5, 9, 4, false),
        (5, 9, 5, false),
        (5, 9, 6, true),
        (5, 10, 0, true),
        (6, 1, 0, true),
    ] {
        assert_eq!(c.accept(&signed(v, ms, logical)).unwrap().1, accept);
    }
    assert_eq!(c.load().unwrap().version, 6);
}

#[test]
fn cache_replacement_is_atomic_and_private() {
    let tmp = tempfile::tempdir().unwrap();
    let c = cache(tmp.path());
    c.accept(&signed(1, 1, 0)).unwrap();
    let first = fs::File::open(&c.path).unwrap();
    c.accept(&signed(2, 1, 0)).unwrap();
    let previous: SignedRoster = serde_json::from_reader(first).unwrap();
    assert_eq!(previous.verify(&c.key).unwrap().version, 1);
    assert_eq!(c.load().unwrap().version, 2);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&c.path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[test]
fn offline_startup_reverifies_the_last_accepted_copy() {
    let tmp = tempfile::tempdir().unwrap();
    let c = cache(tmp.path());
    let inbox = tmp.path().join("incoming.json");
    fs::write(&inbox, serde_json::to_vec(&signed(1, 1, 0)).unwrap()).unwrap();
    c.startup(Some(&inbox)).unwrap();
    fs::remove_file(&inbox).unwrap();
    assert_eq!(cache(tmp.path()).startup(Some(&inbox)).unwrap().version, 1);
    assert_eq!(c.startup(None).unwrap().version, 1);
    let mut bad = signed(2, 1, 0);
    bad.roster["version"] = json!(3);
    fs::write(&c.path, serde_json::to_vec(&bad).unwrap()).unwrap();
    assert!(c.startup(None).is_err());
}

#[test]
fn concurrent_writers_keep_the_greatest_revision() {
    let tmp = tempfile::tempdir().unwrap();
    let c = cache(tmp.path());
    std::thread::scope(|scope| {
        for i in (1..=12).rev() {
            let cache = &c;
            scope.spawn(move || cache.accept(&signed(i, 0, 0)).unwrap());
        }
    });
    assert_eq!(c.load().unwrap().version, 12);
}

#[test]
fn signed_roster_without_policy_still_verifies() {
    let envelope:SignedRoster=serde_json::from_value(json!({
        "roster":{"domain_id":"old","issued_at_hlc":{"logical":0,"physical_ms":1},"nodes":[],"relays":[],"version":1},
        "signature":"a14ee62a1b2b68d91e898921c2edc545f3da126136cfc1dcbcbabb7851a15d182a608ef820132f0107dc5aa5018a2a4d168ebccee78dd15140840926ebfb740d"
    })).unwrap();
    assert!(envelope
        .verify(&key().verifying_key())
        .unwrap()
        .owner_policy
        .is_none());
    let mut edited = envelope;
    edited.roster["owner_policy"] = json!({});
    assert!(edited.verify(&key().verifying_key()).is_err());
}

#[test]
fn signed_roster_without_relay_section() {
    let mut draft = payload(1, 0, 0);
    draft.as_object_mut().unwrap().remove("relays");
    let verified = SignedRoster::sign(draft, &key())
        .unwrap()
        .verify(&key().verifying_key())
        .unwrap();
    assert!(verified.relays.is_empty());
}

#[test]
fn signed_legacy_relay_is_own() {
    let mut draft = payload(1, 0, 0);
    draft["relays"] = json!([{"url":"https://old.example","node_id":"legacy"}]);
    let roster = SignedRoster::sign(draft, &key())
        .unwrap()
        .verify(&key().verifying_key())
        .unwrap();
    assert!(matches!(
        roster.relays[0].class,
        mesh_core::roster::RelayClass::Own
    ));
    assert_eq!(roster.relays[0].node_id.as_deref(), Some("legacy"));
}
