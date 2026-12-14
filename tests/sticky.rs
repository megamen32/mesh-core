use mesh_core::sticky::{registry_transition, transition, Action, Diagnostics, Event, Failure, Registry as CoreRegistry, RegistryEvent, Scheduler as CoreScheduler, Task, WorkloadState};

#[derive(Default)]
struct Registry(CoreRegistry);
impl std::ops::Deref for Registry { type Target = CoreRegistry; fn deref(&self) -> &CoreRegistry { &self.0 } }
impl Registry {
    fn apply(&mut self, event: RegistryEvent) { self.0 = registry_transition(std::mem::take(&mut self.0), event); }
    fn prepared(&mut self, n: &str, c: &str, r: &str, reasons: Vec<String>) { self.apply(RegistryEvent::Prepared { node:n.into(), class:c.into(), revision:r.into(), reasons }); }
    fn active(&mut self, n: &str, c: &str, r: &str, capacity: usize) { self.apply(RegistryEvent::Active { node:n.into(), class:c.into(), revision:r.into(), capacity }); }
    fn busy(&mut self, n: &str, c: &str, r: &str, busy: usize) { self.apply(RegistryEvent::Busy { node:n.into(), class:c.into(), revision:r.into(), busy }); }
    fn stopped(&mut self, n: &str, c: &str, r: &str) { self.apply(RegistryEvent::Stopped { node:n.into(), class:c.into(), revision:r.into() }); }
    fn evict(&mut self, n: &str, c: &str, r: &str) { self.apply(RegistryEvent::Evicted { node:n.into(), class:c.into(), revision:r.into() }); }
    fn cache_idle(&mut self, n: &str, c: &str, r: &str, now: u64, owned: bool, shared: bool) { self.apply(RegistryEvent::CacheIdle { node:n.into(), class:c.into(), revision:r.into(), now, owned, shared }); }
    fn update_diagnostics(&mut self, n: &str, c: &str, r: &str, diagnostics: Diagnostics) { self.apply(RegistryEvent::Diagnostics { node:n.into(), class:c.into(), revision:r.into(), diagnostics }); }
}

struct Scheduler(Option<CoreScheduler>);
impl Scheduler {
    fn new(ttl: std::collections::BTreeMap<String, u64>) -> Self { Self(Some(CoreScheduler::new(ttl))) }
    fn apply(&mut self, event: Event) -> Vec<Action> { let (next, actions) = transition(self.0.take().unwrap(), event); self.0 = Some(next); actions }
    fn submit(&mut self, task: Task, node: &str, now: u64) -> Vec<Action> { self.apply(Event::Submit { task, node:node.into(), now }) }
    fn submit_preferred(&mut self, task: Task, registry: &Registry, allowed: &[&str], now: u64) -> Vec<Action> { self.apply(Event::SubmitPreferred { task, registry: registry.0.clone(), allowed: allowed.iter().map(|s| (*s).into()).collect(), now }) }
    fn ready(&mut self, class: &str, node: &str, id: &str, capacity: usize, now: u64) -> Vec<Action> { self.ready_revision(class, "", node, id, capacity, now) }
    fn ready_revision(&mut self, class: &str, revision: &str, node: &str, instance: &str, capacity: usize, now: u64) -> Vec<Action> { self.apply(Event::Ready { class:class.into(), revision:revision.into(), node:node.into(), instance:instance.into(), capacity, now }) }
    fn completed(&mut self, instance: &str, task_id: &str, now: u64) -> Vec<Action> { self.apply(Event::Completed { instance:instance.into(), task_id:task_id.into(), now }) }
    fn failed_start(&mut self, class: &str, node: &str) -> Vec<Action> { self.apply(Event::StartFailed { class:class.into(), revision:"".into(), node:node.into() }) }
    fn failed_instance(&mut self, instance: &str) -> Vec<Action> { self.apply(Event::InstanceFailed { instance:instance.into() }) }
    fn stopped(&mut self, instance: &str) { self.apply(Event::Stopped { instance:instance.into() }); }
    fn stop_failed(&mut self, instance: &str) { self.apply(Event::StopFailed { instance:instance.into() }); }
    fn expire(&mut self, now: u64) -> Vec<Action> { self.apply(Event::Tick { now }) }
}

fn task(id: &str) -> Task {
    Task { id: id.into(), class: "ocr".into(), revision: "".into(), payload: vec![1], deadline_ms: 1000 }
}

#[test]
fn transition_does_not_mutate_input_state() {
    let initial = CoreScheduler::new([("ocr".into(), 10)].into());
    let event = Event::Submit { task: task("a"), node: "node".into(), now: 0 };
    let (_, first) = transition(initial.clone(), event.clone());
    let (_, second) = transition(initial, event);
    assert_eq!(first, second);
    assert!(matches!(first.as_slice(), [Action::Start { .. }]));
}

#[test]
fn coalesces_start_reuses_ready_capacity_and_expires_after_completion() {
    let mut s = Scheduler::new([("ocr".into(), 50)].into());
    assert_eq!(s.submit(task("a"), "node", 0), vec![Action::Start { class: "ocr".into(), revision: "".into(), node: "node".into() }]);
    assert!(s.submit(task("b"), "node", 1).is_empty());
    assert_eq!(s.ready("ocr", "node", "container", 1, 2), vec![Action::Dispatch { instance: "container".into(), task: task("a") }]);
    assert!(s.expire(100).is_empty());
    assert_eq!(s.completed("container", "a", 101), vec![Action::Dispatch { instance: "container".into(), task: task("b") }]);
    assert!(s.expire(200).is_empty());
    assert!(s.completed("container", "b", 201).is_empty());
    assert!(s.expire(250).is_empty());
    assert_eq!(s.expire(251), vec![Action::Stop { instance: "container".into() }]);
    assert!(s.expire(252).is_empty());
}

#[test]
fn failed_start_and_container_do_not_dispatch_or_stick() {
    let mut s = Scheduler::new([("ocr".into(), 10)].into());
    s.submit(task("a"), "node", 0);
    assert_eq!(s.failed_start("ocr", "node"), vec![Action::Failed { task_id: "a".into(), reason: Failure::Start }]);
    assert_eq!(s.submit(task("b"), "node", 1), vec![Action::Start { class: "ocr".into(), revision: "".into(), node: "node".into() }]);
    assert_eq!(s.failed_start("ocr", "node"), vec![Action::Failed { task_id: "b".into(), reason: Failure::Start }]);
}

#[test]
fn failed_stop_keeps_instance_running_until_stop_is_acknowledged() {
    let mut s = Scheduler::new([("ocr".into(), 10)].into());
    s.submit(task("a"), "node", 0);
    s.ready("ocr", "node", "container", 1, 1);
    s.completed("container", "a", 2);
    assert_eq!(s.expire(12), vec![Action::Stop { instance: "container".into() }]);
    s.stop_failed("container");
    assert_eq!(s.submit(task("b"), "node", 13), vec![Action::Dispatch { instance: "container".into(), task: task("b") }]);
}

#[test]
fn failed_instance_restarts_for_queued_work_but_never_replays_inflight() {
    let mut s = Scheduler::new([("ocr".into(), 10)].into());
    s.submit(task("a"), "node", 0);
    s.ready("ocr", "node", "container", 1, 1);
    s.submit(task("b"), "node", 2);
    assert_eq!(s.failed_instance("container"), vec![Action::Failed { task_id: "a".into(), reason: Failure::Unknown }, Action::Start { class: "ocr".into(), revision: "".into(), node: "node".into() }]);
    assert_eq!(s.ready("ocr", "node", "replacement", 1, 3), vec![Action::Dispatch { instance: "replacement".into(), task: task("b") }]);
}

#[test]
fn rejects_unknown_or_expired_work_explicitly() {
    let mut s = Scheduler::new([("ocr".into(), 10)].into());
    let mut unsupported = task("a");
    unsupported.class = "unknown".into();
    assert_eq!(s.submit(unsupported, "node", 0), vec![Action::Failed { task_id: "a".into(), reason: Failure::Unsupported }]);
    assert_eq!(s.submit(task("b"), "node", 1000), vec![Action::Failed { task_id: "b".into(), reason: Failure::Deadline }]);
}

#[test]
fn duplicate_active_task_is_rejected_without_discarding_original() {
    let mut s = Scheduler::new([("ocr".into(), 10)].into());
    s.submit(task("a"), "node", 0);
    assert_eq!(s.submit(task("a"), "node", 1), vec![Action::Failed { task_id: "a".into(), reason: Failure::Duplicate }]);
    assert_eq!(s.ready("ocr", "node", "container", 1, 2), vec![Action::Dispatch { instance: "container".into(), task: task("a") }]);
}

#[test]
fn node_revision_states_require_preparation_and_prefer_active_then_loaded() {
    let mut r = Registry::default();
    r.prepared("a", "ocr", "v1", vec!["missing model".into()]);
    assert_eq!(r.state("a", "ocr", "v1"), WorkloadState::NotLoaded);
    assert_eq!(r.reasons("a", "ocr", "v1"), &["missing model"]);
    r.prepared("a", "ocr", "v1", vec![]);
    r.prepared("b", "ocr", "v1", vec![]);
    r.active("b", "ocr", "v1", 1);
    assert_eq!(r.select("ocr", "v1", &["a", "b"]), Some("b".into()));
    r.busy("b", "ocr", "v1", 1);
    assert_eq!(r.select("ocr", "v1", &["a", "b"]), Some("a".into()));
    r.stopped("b", "ocr", "v1");
    assert_eq!(r.state("b", "ocr", "v1"), WorkloadState::Loaded);
    assert_eq!(r.state("a", "ocr", "v2"), WorkloadState::NotLoaded);
    r.prepared("b", "ocr", "v1", vec![]);
    assert_eq!(r.state("b", "ocr", "v1"), WorkloadState::Loaded);
    r.cache_idle("b", "ocr", "v1", 0, true, false);
    r.evict("b", "ocr", "v1");
    assert_eq!(r.state("b", "ocr", "v1"), WorkloadState::NotLoaded);
}

#[test]
fn partial_downloads_and_missing_dependencies_have_distinct_reasons() {
    let mut r = Registry::default();
    let diagnostics = Diagnostics { partial_downloads: vec!["weights".into()], missing_dependencies: vec!["runtime".into()], readiness_reason: Some("not ready".into()) };
    r.update_diagnostics("a", "ocr", "v1", diagnostics.clone());
    assert_eq!(r.diagnostics("a", "ocr", "v1"), Some(&diagnostics));
    assert_eq!(r.state("a", "ocr", "v1"), WorkloadState::NotLoaded);
    r.prepared("a", "ocr", "v1", vec![]);
    assert_eq!(r.state("a", "ocr", "v1"), WorkloadState::NotLoaded);
    r.active("a", "ocr", "v1", 1);
    assert_eq!(r.state("a", "ocr", "v1"), WorkloadState::NotLoaded);
}

#[test]
fn not_ready_instance_is_not_routed_but_verified_assets_remain_loaded() {
    let mut r = Registry::default();
    r.prepared("a", "ocr", "v1", vec![]);
    r.update_diagnostics("a", "ocr", "v1", Diagnostics { readiness_reason: Some("starting".into()), ..Default::default() });
    r.active("a", "ocr", "v1", 1);
    assert_eq!(r.state("a", "ocr", "v1"), WorkloadState::Loaded);
    assert_eq!(r.select("ocr", "v1", &["a"]), None);
    let mut scheduler = Scheduler::new([("ocr".into(), 10)].into());
    let mut pending = task("pending"); pending.revision = "v1".into();
    assert_eq!(scheduler.submit_preferred(pending, &r, &["a"], 1), vec![Action::Failed { task_id:"pending".into(), reason:Failure::Unavailable }]);
}

#[test]
fn cache_expiry_excludes_shared_and_active_assets() {
    let mut r = Registry::default();
    for node in ["owned", "shared", "busy"] { r.prepared(node, "ocr", "v1", vec![]); }
    r.cache_idle("owned", "ocr", "v1", 10, true, false);
    r.cache_idle("shared", "ocr", "v1", 10, true, true);
    r.cache_idle("busy", "ocr", "v1", 10, true, false);
    r.active("busy", "ocr", "v1", 1);
    assert!(r.expired_cache(19, &[("ocr".into(), 10)].into()).is_empty());
    assert_eq!(r.expired_cache(20, &[("ocr".into(), 10)].into()), vec![("owned".into(), "ocr".into(), "v1".into())]);
    r.evict("shared", "ocr", "v1");
    assert_eq!(r.state("shared", "ocr", "v1"), WorkloadState::Loaded);
}

#[test]
fn different_model_revisions_do_not_share_a_warm_instance() {
    let mut s = Scheduler::new([("ocr".into(), 10)].into());
    let mut v1 = task("a");
    v1.revision = "v1".into();
    s.submit(v1, "node", 0);
    s.ready_revision("ocr", "v1", "node", "container", 1, 1);
    s.completed("container", "a", 2);
    let mut v2 = task("b");
    v2.revision = "v2".into();
    assert_eq!(s.submit(v2, "node", 3), vec![Action::Start { class: "ocr".into(), revision: "v2".into(), node: "node".into() }]);
}

#[test]
fn submit_prefers_authorized_warm_instance_over_prepared_node() {
    let mut registry = Registry::default();
    registry.prepared("a", "ocr", "v1", vec![]);
    registry.prepared("b", "ocr", "v1", vec![]);
    registry.active("b", "ocr", "v1", 1);
    let mut s = Scheduler::new([("ocr".into(), 10)].into());
    let mut first = task("first"); first.revision = "v1".into();
    s.submit(first, "b", 0);
    s.ready_revision("ocr", "v1", "b", "container", 1, 1);
    s.completed("container", "first", 2);
    let mut second = task("second"); second.revision = "v1".into();
    assert_eq!(s.submit_preferred(second.clone(), &registry, &["a", "b"], 3), vec![Action::Dispatch { instance: "container".into(), task: second }]);
}

#[test]
fn queued_deadline_is_reported_without_waiting_for_running_work() {
    let mut s = Scheduler::new([("ocr".into(), 10)].into());
    s.submit(task("a"), "node", 0);
    s.ready("ocr", "node", "container", 1, 1);
    let mut b = task("b"); b.deadline_ms = 5;
    s.submit(b, "node", 2);
    assert_eq!(s.expire(5), vec![Action::Failed { task_id: "b".into(), reason: Failure::Deadline }]);
    assert!(s.expire(100).is_empty());
}

#[test]
fn zero_capacity_start_fails_waiters_without_leaving_a_stuck_start() {
    let mut s = Scheduler::new([("ocr".into(), 10)].into());
    s.submit(task("a"), "node", 0);
    assert_eq!(s.ready("ocr", "node", "bad", 0, 1), vec![Action::Failed { task_id: "a".into(), reason: Failure::Start }]);
    assert!(matches!(s.submit(task("b"), "node", 2).as_slice(), [Action::Start { .. }]));
}

#[test]
fn isolated_container_is_reused_and_expires() {
    if std::env::var_os("MESH_STICKY_DOCKER_TEST").is_none() { return; }
    use std::process::Command;
    struct Container(String);
    impl Drop for Container {
        fn drop(&mut self) { let _ = Command::new("docker").args(["rm", "-f", &self.0]).output(); }
    }
    let mut s = Scheduler::new([("ocr".into(), 10)].into());
    assert!(matches!(s.submit(task("a"), "local", 0).as_slice(), [Action::Start { .. }]));
    let output = Command::new("docker").args(["run", "--pull=never", "-d", "--network=none", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges", "python:3.12-slim", "sleep", "60"]).output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let container = Container(String::from_utf8(output.stdout).unwrap().trim().to_owned());
    for (index, id) in ["a", "b"].into_iter().enumerate() {
        let actions = if index == 0 { s.ready("ocr", "local", &container.0, 1, 1) } else { s.submit(task(id), "local", 3) };
        assert!(matches!(actions.as_slice(), [Action::Dispatch { instance, .. }] if instance == &container.0));
        let result = Command::new("docker").args(["exec", &container.0, "python", "-c", "print('ok')"]).output().unwrap();
        assert!(result.status.success());
        assert_eq!(result.stdout, b"ok\n");
        s.completed(&container.0, id, 4 + index as u64);
    }
    assert!(s.expire(14).is_empty());
    assert_eq!(s.expire(15), vec![Action::Stop { instance: container.0.clone() }]);
    let stopped = Command::new("docker").args(["stop", "-t", "1", &container.0]).output().unwrap();
    assert!(stopped.status.success());
    s.stopped(&container.0);
    let inspect = Command::new("docker").args(["inspect", "--format", "{{.State.Running}}", &container.0]).output().unwrap();
    assert_eq!(inspect.stdout, b"false\n");
}
