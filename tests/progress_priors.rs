use mesh_core::progress_priors::{observe, should_poll, Estimate, History, Key};

#[test]
fn priors_are_machine_revision_stage_specific_and_only_from_observations() {
    let a=Key { node:"machine-a".into(), class:"stt".into(), revision:"v1".into(), stage:"decode".into() };
    let mut b=a.clone(); b.node="machine-b".into();
    let initial=History::default();
    assert_eq!(initial.estimate(&a),None);
    let next=observe(initial,a.clone(),100).unwrap();
    let next=observe(next,a.clone(),300).unwrap();
    assert_eq!(next.estimate(&a),Some(Estimate { samples:2, mean_ms:200 }));
    assert_eq!(next.estimate(&b),None);
    let next=observe(next,b.clone(),50).unwrap();
    assert_eq!(next.estimate(&b),Some(Estimate { samples:1, mean_ms:50 }));
}

#[test]
fn upstream_poll_requires_demand_and_is_coalesced() {
    assert!(!should_poll(0,false,100,100));
    assert!(should_poll(2,false,100,100));
    assert!(!should_poll(2,true,100,100));
    assert!(!should_poll(2,false,99,100));
}
