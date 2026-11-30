use mesh_core::placement::*;
use serde_json::{from_value, json, to_value, Value};

fn task() -> TaskSpec {
    from_value(json!({"task_id":"stable", "class":"whisper:large-v3",
        "resources":{"gpu_vram_mb":6000,"ram_mb":1000,"accelerators_allowed":["cuda","metal"]},
        "limits":{"deadline_s":30,"max_attempts":3}}))
    .unwrap()
}

fn rank(task: &TaskSpec, nodes: Value, hop_count: u8) -> anyhow::Result<Vec<Ranked>> {
    let nodes: Vec<PlacementNode> = from_value(nodes)?;
    place(
        task,
        &nodes,
        &HopInfo {
            local_host_id: "local-id".into(),
            hop_count,
        },
    )
}

#[test]
fn ocr_conversion_preserves_original_descriptor_and_wire_roundtrip() {
    let original = json!({"input_type":"JPG","input_bytes":1234567,"width":2345,"height":1000});
    let descriptor: TaskDescriptor = from_value(original.clone()).unwrap();
    let spec = descriptor
        .into_task_spec("stable".into(), task().limits)
        .unwrap();
    let spec: TaskSpec = from_value(to_value(spec).unwrap()).unwrap();
    assert_eq!(spec.class, "ocr:image:jpeg:pixels:4mp");
    assert_eq!(spec.input_bytes, Some(1234567));
    assert_eq!(to_value(spec.ocr).unwrap(), original);
}

#[test]
fn only_known_incompatibilities_exclude_nodes() {
    let nodes = json!([
        {"node_id":"unknown"}, {"node_id":"allowed","classes_supported":["whisper:large-v3"]},
        {"node_id":"wrong-class","classes_supported":["ocr"]},
        {"node_id":"cpu","accelerators":[{"accelerator":"cpu"}]},
        {"node_id":"ram","ram_free_mb":999},
        {"node_id":"vram","accelerators":[{"accelerator":"cuda","vram_free_mb":5999}]},
        {"node_id":"stale","ram_free_mb":0,"stale":true,"accelerators":[{"accelerator":"cuda","vram_free_mb":0}]}
    ]);
    let mut ids: Vec<_> = rank(&task(), nodes, 0)
        .unwrap()
        .into_iter()
        .map(|n| n.node_id)
        .collect();
    ids.sort();
    assert_eq!(ids, ["allowed", "stale", "unknown"]);
}

#[test]
fn metal_checks_shared_pool_once_for_both_requirements() {
    let nodes = json!([
        {"node_id":"fits","ram_free_mb":7000,"accelerators":[{"accelerator":"metal"}]},
        {"node_id":"short","ram_free_mb":6999,"accelerators":[{"accelerator":"metal"}]},
        {"node_id":"short-device","ram_free_mb":8000,"accelerators":[{"accelerator":"metal","vram_free_mb":1000}]}
    ]);
    let r = rank(&task(), nodes, 0).unwrap();
    assert_eq!(r.len(), 1);
    assert_eq!(r[0].node_id, "fits");
    assert!(r[0]
        .reasons
        .iter()
        .any(|s| s.contains("7000 MB free unified")));
}

#[test]
fn unknown_load_is_near_neutral_and_stale_costs_a_small_penalty() {
    let r = rank(
        &task(),
        json!([
        {"node_id":"unknown"},
        {"node_id":"mid","cpu_idle":50,"accelerators":[{"accelerator":"cuda","util":50}]},
        {"node_id":"old","stale":true}]),
        0,
    )
    .unwrap();
    assert_eq!(
        r.iter().map(|n| n.node_id.as_str()).collect::<Vec<_>>(),
        ["mid", "unknown", "old"]
    );
    assert!(r[0].score - r[2].score < 5.0);
}

#[test]
fn path_size_queue_and_exact_class_measurements_affect_ranking() {
    let paths = json!([{"node_id":"a","path":"relay"},{"node_id":"b","path":"direct"}]);
    let mut t = task();
    let small = rank(&t, paths.clone(), 0).unwrap();
    t.input_bytes = Some(8 * 1024 * 1024);
    let large = rank(&t, paths, 0).unwrap();
    assert_eq!(small[0].node_id, "b");
    assert!(large[0].score > small[0].score);
    let r = rank(
        &t,
        json!([{"node_id":"a","jobs_per_second":{"ocr":1000}},
        {"node_id":"b","jobs_per_second":{"whisper:large-v3":2}},{"node_id":"c","queue_len":1}]),
        0,
    )
    .unwrap();
    assert_eq!(
        r.iter().map(|n| n.node_id.as_str()).collect::<Vec<_>>(),
        ["b", "a", "c"]
    );
}

#[test]
fn tie_fence_and_unknown_retries_preserve_identity_and_budget() {
    let nodes = json!([{"node_id":"other"},{"node_id":"local-id"}]);
    let t = task();
    let r = rank(&t, nodes.clone(), 0).unwrap();
    assert_eq!(r[0].node_id, "local-id");
    let mut attempts = vec!["local-id".into()];
    let next = retry_plan(&t, &r, &attempts).unwrap();
    assert_eq!(next.task_id, t.task_id);
    assert_eq!(next.node_id, "other");
    attempts.push(next.node_id);
    attempts.push(retry_plan(&t, &r, &attempts).unwrap().node_id);
    assert_eq!(attempts[2], "local-id");
    assert!(retry_plan(&t, &r, &attempts).is_none());
    let local = rank(&t, nodes.clone(), 1).unwrap();
    assert_eq!(local.len(), 1);
    assert_eq!(local[0].node_id, "local-id");
    assert!(rank(&t, nodes, 2).is_err());
}
