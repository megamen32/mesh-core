#![cfg(all(unix, feature = "service"))]
use mesh_core::ollama::{choose_peer, inference, Slot};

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
