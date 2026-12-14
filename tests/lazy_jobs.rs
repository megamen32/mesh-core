#![cfg(unix)]

use mesh_core::lazy_jobs::{apply, respond, retry_allowed, speculation_width, Event, Job, Mode, Policy, Reply, Status, Store};

#[test]
fn durable_job_reopens_with_owner_scoped_resumable_progress() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir()?;
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700))?;
    let job = Job::new("job-1", "owner-a", "transcribe", 100, Policy { side_effect_free:true, streaming:false, cacheable:false, max_attempts:2 })?;
    let store = Store::open(root.path())?;
    store.create(&job)?;
    store.update("owner-a", "job-1", Event::Started { attempt:1, at_ms:110 })?;
    store.update("owner-a", "job-1", Event::Progress { attempt:1, at_ms:120, phase:"transcribing".into(), processed:2, total:10 })?;
    drop(store);
    let reopened = Store::open(root.path())?;
    let job = reopened.load("owner-a", "job-1")?;
    assert_eq!(job.status, Status::Running);
    assert_eq!(job.events_after(1)?[0].phase, "transcribing");
    assert!(reopened.load("owner-b", "job-1").is_err());
    assert_eq!(respond(&job, Mode::Async, 120), Reply::Accepted { location:"/v1/jobs/job-1".into() });
    assert_eq!(respond(&job, Mode::Hybrid { wait_ms:250 }, 349), Reply::Wait);
    assert_eq!(respond(&job, Mode::Hybrid { wait_ms:250 }, 350), Reply::Accepted { location:"/v1/jobs/job-1".into() });
    reopened.update("owner-a", "job-1", Event::Completed { attempt:1, at_ms:360, result:b"ok".to_vec() })?;
    let done = reopened.load("owner-a", "job-1")?;
    assert_eq!(done.status, Status::Succeeded);
    assert_eq!(respond(&done, Mode::Async, 361), Reply::Completed(b"ok".to_vec()));
    assert!(apply(done, Event::Completed { attempt:1, at_ms:362, result:b"other".to_vec() }).is_err());
    Ok(())
}

#[test]
fn ambiguous_retry_is_explicit_bounded_and_independent_of_cache() -> anyhow::Result<()> {
    let pure = Policy { side_effect_free:true, streaming:false, cacheable:false, max_attempts:2 };
    assert!(retry_allowed(&pure, 1));
    assert!(!retry_allowed(&pure, 2));
    assert!(!retry_allowed(&Policy { side_effect_free:false, ..pure.clone() }, 1));
    assert!(!retry_allowed(&Policy { streaming:true, ..pure.clone() }, 1));
    assert!(retry_allowed(&Policy { cacheable:true, ..pure }, 1));
    let p=Policy { side_effect_free:true, streaming:false, cacheable:false, max_attempts:2 };
    assert_eq!(speculation_width(&p,2,2,b"{}"),2);
    assert_eq!(speculation_width(&p,2,2,b"{\"stream\":true}"),1);
    assert_eq!(speculation_width(&p,2,2,b"opaque"),1);
    assert_eq!(speculation_width(&Policy { side_effect_free:false, ..p.clone() },2,2,b"{}"),1);
    Ok(())
}

#[test]
fn speculative_first_valid_result_wins_and_streams_never_mix() -> anyhow::Result<()> {
    let policy = Policy { side_effect_free:true, streaming:false, cacheable:false, max_attempts:2 };
    let job = Job::new("race", "owner-a", "text", 0, policy)?;
    let job = apply(job, Event::Started { attempt:1, at_ms:1 })?;
    let job = apply(job, Event::Started { attempt:2, at_ms:2 })?;
    let won = apply(job, Event::Completed { attempt:2, at_ms:3, result:b"winner".to_vec() })?;
    assert_eq!(won.winner, Some(2));
    assert!(apply(won.clone(), Event::Completed { attempt:1, at_ms:4, result:b"winner".to_vec() }).is_err());
    assert_eq!(won.result.as_deref(), Some(b"winner".as_slice()));
    assert!(!retry_allowed(&Policy { side_effect_free:true, streaming:true, cacheable:false, max_attempts:2 }, 1));
    Ok(())
}

#[test]
fn one_speculative_attempt_unknown_is_not_a_terminal_event_while_other_runs() -> anyhow::Result<()> {
    let policy=Policy { side_effect_free:true, streaming:false, cacheable:false, max_attempts:2 };
    let job=apply(Job::new("race-unknown","owner-a","read",0,policy)?,Event::Started { attempt:1, at_ms:1 })?;
    let job=apply(job,Event::Started { attempt:2, at_ms:2 })?;
    let job=apply(job,Event::OutcomeUnknown { attempt:1, at_ms:3 })?;
    assert_eq!(job.status,Status::Running);
    assert_eq!(job.events.last().unwrap().phase,"attempt_unknown");
    let job=apply(job,Event::Completed { attempt:2, at_ms:4, result:b"winner".to_vec() })?;
    assert_eq!(job.status,Status::Succeeded);
    Ok(())
}

#[test]
fn one_speculative_attempt_failure_is_not_terminal_while_other_runs() -> anyhow::Result<()> {
    let policy=Policy { side_effect_free:true, streaming:false, cacheable:false, max_attempts:2 };
    let job=apply(Job::new("race-failure","owner-a","read",0,policy)?,Event::Started { attempt:1, at_ms:1 })?;
    let job=apply(job,Event::Started { attempt:2, at_ms:2 })?;
    let job=apply(job,Event::Failed { attempt:1, at_ms:3, reason:"failed".into() })?;
    assert_eq!(job.status,Status::Running);
    assert_eq!(job.events.last().unwrap().phase,"attempt_error");
    assert_eq!(apply(job,Event::Completed { attempt:2, at_ms:4, result:b"winner".to_vec() })?.status,Status::Succeeded);
    Ok(())
}

#[test]
fn ambiguous_mutation_stays_unknown_but_explicit_read_may_retry() -> anyhow::Result<()> {
    let policy = Policy { side_effect_free:false, streaming:false, cacheable:false, max_attempts:2 };
    let job = apply(Job::new("mutate", "owner-a", "download", 0, policy.clone())?, Event::Started { attempt:1, at_ms:1 })?;
    let unknown = apply(job, Event::OutcomeUnknown { attempt:1, at_ms:2 })?;
    assert_eq!(unknown.status, Status::Unknown);
    assert!(apply(unknown, Event::Started { attempt:2, at_ms:3 }).is_err());
    let job = apply(Job::new("read", "owner-a", "lookup", 0, Policy { side_effect_free:true, ..policy })?, Event::Started { attempt:1, at_ms:1 })?;
    let unknown = apply(job, Event::OutcomeUnknown { attempt:1, at_ms:2 })?;
    let retried = apply(unknown, Event::Started { attempt:2, at_ms:3 })?;
    assert_eq!(retried.status, Status::Running);
    Ok(())
}

#[test]
fn one_daemon_owns_job_store_across_restarts() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir()?;
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700))?;
    let first = Store::open(root.path())?;
    assert!(Store::open(root.path()).is_err());
    drop(first);
    let _next = Store::open(root.path())?;
    Ok(())
}

#[test]
fn daemon_restart_marks_unreconciled_work_unknown_without_replay() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let root=tempfile::tempdir()?;
    std::fs::set_permissions(root.path(),std::fs::Permissions::from_mode(0o700))?;
    let policy=Policy { side_effect_free:false, streaming:false, cacheable:false, max_attempts:1 };
    let store=Store::open(root.path())?;
    store.create(&Job::new("pending","owner-a","mutation",1,policy)?)?;
    store.update("owner-a","pending",Event::Started { attempt:1, at_ms:2 })?;
    drop(store);
    let store=Store::open(root.path())?;
    assert_eq!(store.recover_unreconciled(3)?,1);
    let job=store.load("owner-a","pending")?;
    assert_eq!(job.status,Status::Unknown);
    assert!(apply(job,Event::Started { attempt:2, at_ms:4 }).is_err());
    Ok(())
}

#[test]
fn upstream_progress_rejects_stale_epoch_and_attempt() -> anyhow::Result<()> {
    let policy=Policy { side_effect_free:true, streaming:false, cacheable:false, max_attempts:2 };
    let job=apply(Job::new("epoch","owner-a","transcribe",0,policy)?,Event::Started { attempt:1, at_ms:1 })?;
    let job=apply(job,Event::OutcomeUnknown { attempt:1, at_ms:2 })?;
    let mut job=job; job.epoch=2;
    let job=apply(job,Event::Started { attempt:2, at_ms:3 })?;
    assert!(apply(job.clone(),Event::Upstream { attempt:2, epoch:1, at_ms:4, version:1, details:serde_json::json!({"phase":"old"}) }).is_err());
    assert!(apply(job.clone(),Event::Upstream { attempt:1, epoch:2, at_ms:4, version:1, details:serde_json::json!({"phase":"old"}) }).is_err());
    let next=apply(job,Event::Upstream { attempt:2, epoch:2, at_ms:4, version:1, details:serde_json::json!({"phase":"running"}) })?;
    assert_eq!(next.events.last().unwrap().epoch,2);
    Ok(())
}

#[test]
fn completed_job_records_measured_node_stage_prior_once_across_restart() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    use mesh_core::progress_priors::{Estimate, Key};
    let root=tempfile::tempdir()?;
    std::fs::set_permissions(root.path(),std::fs::Permissions::from_mode(0o700))?;
    let store=Store::open(root.path())?;
    let policy=Policy { side_effect_free:true, streaming:false, cacheable:false, max_attempts:1 };
    store.create(&Job::new("observed","owner-a","stt",0,policy)?)?;
    store.update("owner-a","observed",Event::Started { attempt:1, at_ms:100 })?;
    store.update("owner-a","observed",Event::Completed { attempt:1, at_ms:250, result:b"ok".to_vec() })?;
    store.record_execution("owner-a","observed","node-a","model-v1")?;
    store.record_execution("owner-a","observed","node-a","model-v1")?;
    drop(store);
    let store=Store::open(root.path())?;
    let key=Key { node:"node-a".into(), class:"stt".into(), revision:"model-v1".into(), stage:"execution".into() };
    assert_eq!(store.history()?.estimate(&key),Some(Estimate { samples:1, mean_ms:150 }));
    Ok(())
}
