use mesh_core::scoped_gigaam as scope;
use mesh_core::scoped_gpu_admission::{self as gpu, Config, HostSample, InventoryProof, PoolReservations, Proof};
use mesh_core::jobs::{JobClass,Invoke,Budget};
use std::path::PathBuf;

const NOW:u64=100_000;
const BUUID:&str="GPU-fixture-1";

fn scope_config()->scope::Config {
    scope::Config{launcher:PathBuf::from("/opt/mesh/bin/gigaam-scope"),launcher_sha256:"a".repeat(64),
        state_root:PathBuf::from("/run/mesh/gigaam"),broker_port:17777,
        model_cache:PathBuf::from("/srv/gigaam-cache"),cpu_limit:3}
}
fn config()->Config { Config{expected_gpu_uuid:BUUID.into(), min_ram_free_mb:2048, gpu_headroom_mb:512,
    max_gpu_util_pct:80.0,max_memory_psi_avg10:2.0,max_io_psi_avg10:2.0,max_swap_used_mb:8192} }
fn class()->JobClass {
    JobClass{image:format!("sha256:{}","b".repeat(64)),invoke:Invoke::Http{port:9000,path:"/mesh/gigaam".into(),
        content_type:"application/json".into(),health_path:Some("/health".into()),args:vec!["mesh-provider".into(),"--port".into(),"9000".into()]},
        vram_mb:2000,ram_mb:4096,idle_unload_s:120,concurrency:1,max_queue:16,startup_s:300,docker_args:vec![],env:Default::default()}
}
fn host()->HostSample { gpu::parse_host_sample(NOW-10,
    "MemAvailable: 16777216 kB\nSwapTotal: 8388608 kB\nSwapFree: 8388608 kB\n",
    "full avg10=0.2 avg60=0.3 avg300=0.4 total=10\n",
    "full avg10=0.2 avg60=0.3 avg300=0.4 total=10\n",
    "GPU-fixture-1, 12288, 9500, 5\n").unwrap() }
fn proof(class:&JobClass)->Proof { Proof{
    verified_image:class.image.clone(), verified_launcher_sha256:"a".repeat(64),
    root_private:true,model_cache_verified:true,broker_config_verified:true,verified_broker_headroom_mb:512,
    existing_pressure_guard_ok:true,
    inventory:InventoryProof{observed_at_ms:NOW-20,complete:true,unresolved_generations:0,unresolved_containers:0}
}}
fn pool()->PoolReservations { PoolReservations{budget:Budget{vram_mb:8000,ram_mb:16384},
    reserved_vram_mb:0,reserved_ram_mb:0,unleased_vram_mb:0} }
fn snapshot(free:f64,stamp:f64,leases:serde_json::Value,queue:serde_json::Value)->Vec<u8>{
    serde_json::to_vec(&serde_json::json!({"gpu":{"total_mb":12288.0,"free_mb":free,"ts":stamp},
        "active_leases":leases,"queue":queue,"models":{}})).unwrap()
}
fn status()->Vec<u8>{snapshot(9000.0,99.9,serde_json::json!([]),serde_json::json!([]))}
fn admit(host:&HostSample,data:&[u8],pool:PoolReservations,proof:&Proof)->anyhow::Result<gpu::Admission>{
    gpu::evaluate(&config(), &scope_config(), scope::CLASS, &class(), NOW, host, data, NOW-5, pool, proof)
}

#[test]
fn exact_fresh_admission_reserves_two_gib_budget_without_double_broker_acquire(){
    let c=class();
    let admission=admit(&host(),&status(),pool(),&proof(&c)).unwrap();
    assert_eq!(admission.reserve_vram_mb(),2000);
    assert_eq!(admission.reserve_ram_mb(),4096);
    assert_eq!(admission.gpu_uuid(),BUUID);
    assert_eq!(admission.available_vram_mb(),8000); // bounded by Mesh budget
    assert!(admission.valid_until_ms() > NOW);
}
#[test]
fn missing_stale_or_future_broker_and_queue_are_rejected(){
    let c=class(); let h=host(); let p=proof(&c);
    for data in [b"{}".to_vec(),snapshot(9000.,94.,serde_json::json!([]),serde_json::json!([])),
        snapshot(9000.,101.,serde_json::json!([]),serde_json::json!([])),
        snapshot(9000.,99.9,serde_json::json!([]),serde_json::json!([{}]))] {
        assert!(admit(&h,&data,pool(),&p).is_err());
    }
    assert!(gpu::evaluate(&config(),&scope_config(),scope::CLASS,&c,NOW,&h,&status(),NOW-6000,pool(),&p).is_err());
}
#[test]
fn physical_or_broker_or_reserved_vram_shortfall_rejects(){
    let c=class();let p=proof(&c);
    let mut h=host(); h.gpu.free_mb=2300;
    assert!(admit(&h,&status(),pool(),&p).is_err());
    let data=snapshot(2300.,99.9,serde_json::json!([]),serde_json::json!([]));
    assert!(admit(&host(),&data,pool(),&p).is_err());
    let lease=serde_json::json!({"lease_id":"x","model_id":"other","client_id":"other",
        "state":"loaded_idle","status":"active","footprint_mb":10000.0});
    assert!(admit(&host(),&snapshot(9000.,99.9,serde_json::json!([lease]),serde_json::json!([])),pool(),&p).is_err());
    let mut q=pool();q.budget.vram_mb=10000;q.reserved_vram_mb=6500;q.unleased_vram_mb=6500;
    assert!(admit(&host(),&status(),q,&p).is_err());
}
#[test]
fn gpu_mapping_and_actual_resource_pressure_fail_closed(){
    let c=class();let p=proof(&c);
    let mut h=host(); h.gpu.uuid="GPU-other".into();
    assert!(admit(&h,&status(),pool(),&p).is_err());
    h=host();h.io_psi_avg10=2.1; assert!(admit(&h,&status(),pool(),&p).is_err());
    h=host();h.memory_psi_avg10=2.1; assert!(admit(&h,&status(),pool(),&p).is_err());
    h=host();h.ram_available_mb=6000; assert!(admit(&h,&status(),pool(),&p).is_err());
    h=host();h.sampled_at_ms=NOW-6000; assert!(admit(&h,&status(),pool(),&p).is_err());
    assert!(gpu::parse_host_sample(NOW,"MemAvailable: 100 kB\n","","","GPU-x,100,90,1\nGPU-y,100,90,1\n").is_err());
}
#[test]
fn verified_image_launcher_pressure_and_reconciled_inventory_are_required(){
    let c=class();let mut p=proof(&c);
    p.inventory.unresolved_generations=1;assert!(admit(&host(),&status(),pool(),&p).is_err());
    p=proof(&c);p.inventory.complete=false;assert!(admit(&host(),&status(),pool(),&p).is_err());
    p=proof(&c);p.verified_image="other".into();assert!(admit(&host(),&status(),pool(),&p).is_err());
    p=proof(&c);p.broker_config_verified=false;assert!(admit(&host(),&status(),pool(),&p).is_err());
    p=proof(&c);p.existing_pressure_guard_ok=false;assert!(admit(&host(),&status(),pool(),&p).is_err());
    p=proof(&c);p.verified_launcher_sha256="0".repeat(64);assert!(admit(&host(),&status(),pool(),&p).is_err());
}


#[test]
fn exact_mesh_budget_is_valid_if_physical_headroom_is_independent(){
    let c=class(); let mut q=pool(); q.budget.vram_mb=2000;
    assert_eq!(admit(&host(),&status(),q,&proof(&c)).unwrap().reserve_vram_mb(),2000);
}

#[test]
fn unknown_or_duplicate_broker_leases_and_eviction_reservation_reject(){
    let p=proof(&class());
    let unknown=serde_json::json!({"lease_id":"x","model_id":"other","client_id":"other",
        "state":"loaded_idle","status":"active","footprint_mb":null});
    assert!(admit(&host(),&snapshot(9000.,99.9,serde_json::json!([unknown]),serde_json::json!([])),pool(),&p).is_err());
    let known=serde_json::json!({"lease_id":"x","model_id":"other","client_id":"other",
        "state":"loaded_idle","status":"active","footprint_mb":1000.0});
    assert!(admit(&host(),&snapshot(9000.,99.9,serde_json::json!([known.clone(),known]),serde_json::json!([])),pool(),&p).is_err());
    let evicting=serde_json::json!({"lease_id":"y","model_id":"other","client_id":"other",
        "state":"unloading","status":"evicting","footprint_mb":10000.1});
    assert!(admit(&host(),&snapshot(9000.,99.9,serde_json::json!([evicting]),serde_json::json!([])),pool(),&p).is_err());
}

#[test]
fn parser_requires_exact_single_gpu_and_full_pressure(){
    let mem="MemAvailable: 16777216 kB\nSwapTotal: 8388608 kB\nSwapFree: 8388608 kB\n";
    let psi="full avg10=0.2 avg60=0.3 avg300=0.4 total=10\n";
    assert!(gpu::parse_host_sample(NOW,mem,psi,psi,"GPU-one,12288,10000,1\nGPU-two,12288,10000,1\n").is_err());
    assert!(gpu::parse_host_sample(NOW,mem,psi,"some avg10=0.1","GPU-one,12288,10000,1\n").is_err());
    assert!(gpu::parse_host_sample(NOW,mem,psi,psi,"GPU-one,12288,N/A,1\n").is_err());
    assert!(gpu::parse_host_sample(NOW,mem,psi,psi,"GPU-one,12288,10000,NaN\n").is_err());
    assert!(gpu::parse_host_sample(NOW,"MemAvailable: 100 kB\n",psi,psi,"GPU-one,12288,10000,1\n").is_err());
}

#[test]
fn actual_broker_headroom_and_gpu_total_and_inventory_must_match(){
    let mut p=proof(&class());p.verified_broker_headroom_mb=1024;
    assert!(admit(&host(),&status(),pool(),&p).is_err());
    p=proof(&class());p.inventory.observed_at_ms=NOW-31_000;
    assert!(admit(&host(),&status(),pool(),&p).is_err());
    p=proof(&class());let mut h=host();h.gpu.total_mb=24576;
    assert!(admit(&h,&status(),pool(),&p).is_err());
}

#[test]
fn dedicated_broker_registration_must_match_fixed_worker_policy(){
    let mut registered:serde_json::Value=serde_json::from_slice(&status()).unwrap();
    registered["models"]["mesh-job-gigaam-v3"]=serde_json::json!({
        "model_id":"mesh-job-gigaam-v3","client_id":"mesh-gigaam:0123456789abcdef0123456789abcdef",
        "declared_vram_mb":2000.0,"gpu_priority":10,"cpu_capable":false,"ttl_seconds":120.0});
    let p=proof(&class());
    assert!(admit(&host(),&serde_json::to_vec(&registered).unwrap(),pool(),&p).is_ok());
    registered["models"]["mesh-job-gigaam-v3"]["declared_vram_mb"]=serde_json::json!(3000);
    assert!(admit(&host(),&serde_json::to_vec(&registered).unwrap(),pool(),&p).is_err());
    registered["models"]["mesh-job-gigaam-v3"]["declared_vram_mb"]=serde_json::json!(2000);
    registered["models"]["mesh-job-gigaam-v3"]["cpu_capable"]=serde_json::json!(true);
    assert!(admit(&host(),&serde_json::to_vec(&registered).unwrap(),pool(),&p).is_err());
    registered["models"]["mesh-job-gigaam-v3"]["cpu_capable"]=serde_json::json!(false);
    registered["active_leases"]=serde_json::json!([{"lease_id":"scope","model_id":"mesh-job-gigaam-v3",
          "client_id":"mesh-gigaam:0123456789abcdef0123456789abcdef","state":"loading",
          "status":"active","footprint_mb":2000.1}]);
    assert!(admit(&host(),&serde_json::to_vec(&registered).unwrap(),pool(),&p).is_err());
    registered.as_object_mut().unwrap().remove("models");
    assert!(admit(&host(),&serde_json::to_vec(&registered).unwrap(),pool(),&p).is_err());
}


#[test]
fn warm_scope_only_reuses_its_exact_owned_idle_lease(){
    let profile="01234567-89ab-4def-8123-456789abcdef";
    let compact=profile.replace('-', "");
    let client=format!("mesh-gigaam:{compact}");let worker=format!("mesh-job:{compact}");
    let status=serde_json::json!({"gpu":{"total_mb":12288,"free_mb":1000,"ts":99.9},
        "queue":[],"active_leases":[{"lease_id":"own","model_id":"mesh-job-gigaam-v3","client_id":client,
            "worker_id":worker,"state":"loaded_idle","status":"active","footprint_mb":2000}],
        "models":{"mesh-job-gigaam-v3":{"model_id":"mesh-job-gigaam-v3","client_id":client,
            "declared_vram_mb":2000,"gpu_priority":10,"cpu_capable":false,"ttl_seconds":120}}});
    let c=class();let p=proof(&c);
    let bytes=serde_json::to_vec(&status).unwrap();
    assert!(admit(&host(),&bytes,pool(),&p).is_err());
    assert!(gpu::evaluate_warm(&config(),&scope_config(),scope::CLASS,&c,NOW,&host(),&bytes,NOW-5,pool(),&p,profile).is_ok());
    let mut foreign=status.clone();foreign["active_leases"][0]["worker_id"]=serde_json::json!("foreign-worker");
    assert!(gpu::evaluate_warm(&config(),&scope_config(),scope::CLASS,&c,NOW,&host(),&serde_json::to_vec(&foreign).unwrap(),NOW-5,pool(),&p,profile).is_err());
    let mut loading=status;loading["active_leases"][0]["state"]=serde_json::json!("loading");
    assert!(gpu::evaluate_warm(&config(),&scope_config(),scope::CLASS,&c,NOW,&host(),&serde_json::to_vec(&loading).unwrap(),NOW-5,pool(),&p,profile).is_err());
}
