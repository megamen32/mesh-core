use mesh_core::workload::{parse_manifest, Policy};
use std::{collections::BTreeSet, fs};

#[test]
fn provider_examples_require_explicit_trust_and_declare_sdk_routes() {
    let mut classes = BTreeSet::new();
    for (name, route) in [
        ("ocr", "/v1/ocr"),
        ("stt", "/v1/audio/transcriptions"),
        ("embeddings", "/v1/embeddings"),
        ("gemma-text", "/v1/chat/completions"),
        ("gemma-vision", "/v1/chat/completions"),
    ] {
        let bytes = fs::read(format!("src/providers/manifests/{name}.json")).unwrap();
        assert!(parse_manifest(&bytes, &Policy::default()).is_err());
        let raw: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let mut policy = Policy::default();
        policy
            .trusted_images
            .insert(raw["image"].as_str().unwrap().into());
        let m = parse_manifest(&bytes, &policy).unwrap();
        assert!(classes.insert(m.class));
        assert_eq!(m.api.readiness_path, "/readyz");
        assert!(m
            .api
            .bindings
            .iter()
            .any(|b| b.method == "GET" && b.path == "/v1/models"));
        assert!(m
            .api
            .bindings
            .iter()
            .any(|b| b.method == "POST" && b.path == route));
    }
}
