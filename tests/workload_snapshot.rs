use mesh_core::workload_snapshot::{seal, verify, Identity};

fn identity() -> Identity { Identity { tenant:"tenant-a".into(), class:"fixture:db".into(), revision:"v1".into(), format:"sqlite".into(), version:1 } }

#[test]
fn portable_snapshot_roundtrip_rejects_missing_corrupt_or_other_owner() {
    let id = identity();
    let bytes = b"SQLite format 3\0fixture data";
    let saved = seal(&id, bytes, 4096).unwrap();
    assert_eq!(verify(&id, &saved, 4096).unwrap(), bytes);
    assert!(verify(&id, b"", 4096).is_err());
    let mut broken = saved.clone(); let n = broken.len(); broken[n / 2] ^= 1;
    assert!(verify(&id, &broken, 4096).is_err());
    let mut wrong = id.clone(); wrong.tenant = "tenant-b".into();
    assert!(verify(&wrong, &saved, 4096).is_err());
    wrong = id.clone(); wrong.version = 2;
    assert!(verify(&wrong, &saved, 4096).is_err());
    assert!(seal(&id, bytes, 4).is_err());
}
