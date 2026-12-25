#![cfg(all(unix, feature = "service"))]
use mesh_core::ollama::{choose_busy_peer, choose_peer, inference, Slot};

// Fast unit checks: never send management calls or a mismatched model to a peer.
#[test]
fn inference_only() {
    assert!(inference("/api/chat"));
    assert!(inference("/v1/chat/completions"));
    assert!(!inference("/api/pull"));
    assert!(!inference("/api/chat/../delete"));
}

#[test]
fn pick_matching_gpu_before_dispatch() {
    let remote = Slot {
        id: "remote".into(),
        free: 10500,
        busy: 0,
        warm: false,
        matching: true,
    };
    let mut local = Slot {
        id: "local".into(),
        free: 6600,
        ..remote.clone()
    };
    assert_eq!(choose_peer(&[local.clone(), remote.clone()], 5500), Some(1));
    local.warm = true;
    assert_eq!(choose_peer(&[local.clone(), remote.clone()], 5500), Some(0));
    local.busy = 1;
    assert_eq!(choose_peer(&[local.clone(), remote.clone()], 5500), Some(1));
    assert_eq!(
        choose_peer(
            &[
                local.clone(),
                Slot {
                    matching: false,
                    ..remote.clone()
                }
            ],
            5500
        ),
        Some(0)
    );
    assert_eq!(choose_peer(&[Slot { free: 1, ..remote }], 5500), None);
}

#[test]
fn a_full_node_asks_a_busy_peer_and_not_itself() {
    let peer = Slot { id: "peer".into(), free: 0, busy: 1, warm: false, matching: true };
    let own = Slot { id: "own".into(), busy: 0, ..peer.clone() };
    assert_eq!(choose_busy_peer(&[own.clone(), peer], "own"), Some(1));
    assert_eq!(choose_busy_peer(&[own], "own"), None);
}

#[test]
fn reject_busy_or_unobservable_disk_before_model_admission() {
    use mesh_core::ollama::io_pressure_allows;
    assert!(io_pressure_allows(Some("some avg10=20.0 avg60=10.0 avg300=4.0 total=1\nfull avg10=2.0 avg60=5.0 avg300=2.0 total=1"),5.0));
    assert!(!io_pressure_allows(Some("full avg10=3.0 avg60=62.55 avg300=20.0 total=1"),5.0));
    assert!(!io_pressure_allows(Some("some avg60=0.1"),5.0));
    assert!(!io_pressure_allows(Some("full avg60=NaN"),5.0));
    assert!(!io_pressure_allows(None,5.0));
    assert!(!io_pressure_allows(Some("full avg60=0.1"),f64::NAN));
}
