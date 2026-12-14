use mesh_core::workload::{parse_manifest, CacheAccess, Policy};
use mesh_core::workload_cache::Cache;

const SPEC: &str = r#"{"version":1,"class":"fixture:echo","revision":"v1","image":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","api":{"profile":"generic-http","port":8080,"readiness_path":"/readyz","bindings":[{"method":"POST","path":"/echo","operation_id":"echo","deterministic_cache":true},{"method":"POST","path":"/live","operation_id":"live"}]},"lifecycle":{"idle_ttl_ms":10,"cache_ttl_ms":100},"state":{"cache":{"deterministic":true}}}"#;

#[test]
fn cached_result_survives_runtime_removal_and_is_tenant_revision_scoped() -> anyhow::Result<()> {
    let policy = Policy { trusted_images:["sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()].into() };
    let mut spec = parse_manifest(SPEC.as_bytes(), &policy)?;
    let root = tempfile::tempdir()?;
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700))?;
    let input = serde_json::json!({"text":"hello"});
    let options = serde_json::json!({"model":"test"});
    let cache = Cache::open(root.path())?;
    let access = CacheAccess { method:"POST".into(), path:"/echo".into(), operation_id:"echo".into(), authorized:true, streaming:false, state_dependent:false, complete:true };
    let mut executions = 0;
    for now in [1, 2] {
        if cache.get(&spec, &access, "tenant-a", &input, &options, now)?.is_none() {
            executions += 1;
            cache.put(&spec, &access, "tenant-a", &input, &options, b"answer", now)?;
        }
    }
    assert_eq!(executions, 1);
    drop(cache);
    let reopened = Cache::open(root.path())?;
    assert_eq!(reopened.get(&spec, &access, "tenant-a", &input, &options, 3)?, Some(b"answer".to_vec()));
    assert!(reopened.get(&spec, &access, "tenant-b", &input, &options, 3)?.is_none());
    spec.revision = "v2".into();
    assert!(reopened.get(&spec, &access, "tenant-a", &input, &options, 3)?.is_none());
    spec.revision = "v1".into();
    assert!(reopened.get(&spec, &access, "tenant-a", &input, &options, 101)?.is_none());
    let mut live = access.clone(); live.path = "/live".into(); live.operation_id = "live".into();
    let mut live_executions = 0;
    for now in [3, 4] {
        if reopened.get(&spec, &live, "tenant-a", &input, &options, now)?.is_none() {
            live_executions += 1;
            reopened.put(&spec, &live, "tenant-a", &input, &options, b"ignored", now)?;
        }
    }
    assert_eq!(live_executions, 2);
    assert_eq!(reopened.get(&spec, &access, "tenant-a", &input, &options, 4)?, Some(b"answer".to_vec()));
    let mut unauthorized = access.clone(); unauthorized.authorized = false;
    assert!(reopened.get(&spec, &unauthorized, "tenant-a", &input, &options, 3).is_err());
    let mut streaming = access.clone(); streaming.streaming = true;
    let mut stateful = access.clone(); stateful.state_dependent = true;
    let mut incomplete = access.clone(); incomplete.complete = false;
    for bypass in [streaming, stateful, incomplete] {
        assert!(reopened.get(&spec, &bypass, "tenant-a", &input, &options, 3)?.is_none());
    }
    Ok(())
}
