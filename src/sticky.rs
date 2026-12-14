//! Deterministic sticky placement. The caller owns authorization and effects.
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WorkloadState { #[default] NotLoaded, Loaded, Active }

#[derive(Clone, Default)]
struct Workload {
    state: WorkloadState,
    reasons: Vec<String>,
    capacity: usize,
    busy: usize,
    diagnostics: Diagnostics,
    cache: Option<(u64, bool, bool)>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Diagnostics {
    pub partial_downloads: Vec<String>,
    pub missing_dependencies: Vec<String>,
    pub readiness_reason: Option<String>,
}

#[derive(Clone, Default)]
pub struct Registry { workloads: BTreeMap<(String, String, String), Workload> }

pub enum RegistryEvent {
    Prepared { node: String, class: String, revision: String, reasons: Vec<String> },
    Diagnostics { node: String, class: String, revision: String, diagnostics: Diagnostics },
    Active { node: String, class: String, revision: String, capacity: usize },
    Busy { node: String, class: String, revision: String, busy: usize },
    Stopped { node: String, class: String, revision: String },
    CacheIdle { node: String, class: String, revision: String, now: u64, owned: bool, shared: bool },
    Evicted { node: String, class: String, revision: String },
}

pub fn registry_transition(mut state: Registry, event: RegistryEvent) -> Registry {
    match event {
        RegistryEvent::Prepared { node, class, revision, reasons } => state.prepared(&node, &class, &revision, reasons),
        RegistryEvent::Diagnostics { node, class, revision, diagnostics } => state.update_diagnostics(&node, &class, &revision, diagnostics),
        RegistryEvent::Active { node, class, revision, capacity } => state.active(&node, &class, &revision, capacity),
        RegistryEvent::Busy { node, class, revision, busy } => state.busy(&node, &class, &revision, busy),
        RegistryEvent::Stopped { node, class, revision } => state.stopped(&node, &class, &revision),
        RegistryEvent::CacheIdle { node, class, revision, now, owned, shared } => state.cache_idle(&node, &class, &revision, now, owned, shared),
        RegistryEvent::Evicted { node, class, revision } => state.evict(&node, &class, &revision),
    }
    state
}

fn workload_key(node: &str, class: &str, revision: &str) -> (String, String, String) {
    (node.into(), class.into(), revision.into())
}

impl Registry {
    /// Record cache ownership and last use from trusted operator configuration.
    fn cache_idle(&mut self, node: &str, class: &str, revision: &str, now: u64, owned: bool, shared: bool) {
        if let Some(w) = self.workloads.get_mut(&workload_key(node, class, revision)) { w.cache = Some((now, owned, shared)); }
    }
    pub fn expired_cache(&self, now: u64, ttl: &BTreeMap<String, u64>) -> Vec<(String, String, String)> {
        self.workloads.iter().filter_map(|(key, w)| {
            let (since, owned, shared) = w.cache?;
            let duration = ttl.get(&key.1)?;
            (w.state == WorkloadState::Loaded && w.busy == 0 && owned && !shared && now.saturating_sub(since) >= *duration).then(|| key.clone())
        }).collect()
    }
    pub fn diagnostics(&self, node: &str, class: &str, revision: &str) -> Option<&Diagnostics> {
        self.workloads.get(&workload_key(node, class, revision)).map(|w| &w.diagnostics)
    }
    fn update_diagnostics(&mut self, node: &str, class: &str, revision: &str, diagnostics: Diagnostics) {
        let w = self.workloads.entry(workload_key(node, class, revision)).or_default();
        if !diagnostics.partial_downloads.is_empty() || !diagnostics.missing_dependencies.is_empty() {
            w.state = WorkloadState::NotLoaded;
        } else if diagnostics.readiness_reason.is_some() && w.state == WorkloadState::Active {
            w.state = WorkloadState::Loaded;
        }
        w.diagnostics = diagnostics;
    }
    pub fn state(&self, node: &str, class: &str, revision: &str) -> WorkloadState {
        self.workloads.get(&workload_key(node, class, revision)).map_or(WorkloadState::NotLoaded, |w| w.state)
    }
    pub fn reasons(&self, node: &str, class: &str, revision: &str) -> &[String] {
        self.workloads.get(&workload_key(node, class, revision)).map_or(&[], |w| w.reasons.as_slice())
    }
    fn prepared(&mut self, node: &str, class: &str, revision: &str, reasons: Vec<String>) {
        let w = self.workloads.entry(workload_key(node, class, revision)).or_default();
        if w.state == WorkloadState::Active { return; }
        w.state = if reasons.is_empty() && w.diagnostics.partial_downloads.is_empty() && w.diagnostics.missing_dependencies.is_empty() { WorkloadState::Loaded } else { WorkloadState::NotLoaded };
        w.reasons = reasons;
    }
    fn active(&mut self, node: &str, class: &str, revision: &str, capacity: usize) {
        let w = self.workloads.entry(workload_key(node, class, revision)).or_default();
        if w.state == WorkloadState::Loaded && w.diagnostics.readiness_reason.is_none() && capacity > 0 {
            w.state = WorkloadState::Active;
            w.capacity = capacity;
        }
    }
    fn busy(&mut self, node: &str, class: &str, revision: &str, busy: usize) {
        if let Some(w) = self.workloads.get_mut(&workload_key(node, class, revision)) { w.busy = busy; }
    }
    fn stopped(&mut self, node: &str, class: &str, revision: &str) {
        if let Some(w) = self.workloads.get_mut(&workload_key(node, class, revision)) {
            w.state = if w.reasons.is_empty() && w.diagnostics.partial_downloads.is_empty() && w.diagnostics.missing_dependencies.is_empty() { WorkloadState::Loaded } else { WorkloadState::NotLoaded };
            w.capacity = 0;
            w.busy = 0;
        }
    }
    /// Record a confirmed eviction; the caller must protect busy and shared assets.
    fn evict(&mut self, node: &str, class: &str, revision: &str) {
        if let Some(w) = self.workloads.get_mut(&workload_key(node, class, revision)) {
            if w.state == WorkloadState::Loaded && w.busy == 0 && matches!(w.cache, Some((_, true, false))) { w.state = WorkloadState::NotLoaded; w.cache = None; }
        }
    }
    /// `allowed` contains only authorized, compatible nodes with fresh observations.
    pub fn select(&self, class: &str, revision: &str, allowed: &[&str]) -> Option<String> {
        for state in [WorkloadState::Active, WorkloadState::Loaded] {
            for node in allowed {
                if let Some(w) = self.workloads.get(&workload_key(node, class, revision)) {
                    if w.state == state && w.diagnostics.readiness_reason.is_none() && (state != WorkloadState::Active || w.busy < w.capacity) { return Some((*node).into()); }
                }
            }
        }
        None
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Task {
    pub id: String,
    pub class: String,
    pub revision: String,
    pub payload: Vec<u8>,
    pub deadline_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure { Unsupported, Deadline, Unknown, Duplicate, Start, Unavailable }

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Start { class: String, revision: String, node: String },
    Dispatch { instance: String, task: Task },
    Stop { instance: String },
    Failed { task_id: String, reason: Failure },
}

#[derive(Clone)]
struct Instance {
    class: String,
    revision: String,
    node: String,
    capacity: usize,
    busy: BTreeSet<String>,
    idle_since: u64,
    stopping: bool,
}

#[derive(Clone)]
pub struct Scheduler {
    ttl: BTreeMap<String, u64>,
    pending: BTreeMap<(String, String, String), VecDeque<Task>>,
    starting: BTreeSet<(String, String, String)>,
    instances: BTreeMap<String, Instance>,
}

#[derive(Clone)]
pub enum Event {
    Submit { task: Task, node: String, now: u64 },
    SubmitPreferred { task: Task, registry: Registry, allowed: Vec<String>, now: u64 },
    Ready { class: String, revision: String, node: String, instance: String, capacity: usize, now: u64 },
    Completed { instance: String, task_id: String, now: u64 },
    StartFailed { class: String, revision: String, node: String },
    InstanceFailed { instance: String },
    Stopped { instance: String },
    StopFailed { instance: String },
    Tick { now: u64 },
}

pub fn transition(mut state: Scheduler, event: Event) -> (Scheduler, Vec<Action>) {
    let actions = match event {
        Event::Submit { task, node, now } => state.submit(task, &node, now),
        Event::SubmitPreferred { task, registry, allowed, now } => state.submit_preferred(task, &registry, &allowed.iter().map(String::as_str).collect::<Vec<_>>(), now),
        Event::Ready { class, revision, node, instance, capacity, now } => state.ready_revision(&class, &revision, &node, &instance, capacity, now),
        Event::Completed { instance, task_id, now } => state.completed(&instance, &task_id, now),
        Event::StartFailed { class, revision, node } => state.failed_start_revision(&class, &revision, &node),
        Event::InstanceFailed { instance } => state.failed_instance(&instance),
        Event::Stopped { instance } => { state.stopped(&instance); vec![] },
        Event::StopFailed { instance } => { state.stop_failed(&instance); vec![] },
        Event::Tick { now } => state.expire(now),
    };
    (state, actions)
}

impl Scheduler {
    pub fn new(ttl: BTreeMap<String, u64>) -> Self {
        Self { ttl, pending: BTreeMap::new(), starting: BTreeSet::new(), instances: BTreeMap::new() }
    }

    fn submit_preferred(&mut self, task: Task, registry: &Registry, allowed: &[&str], now: u64) -> Vec<Action> {
        let warm = allowed.iter().find(|node| {
            registry.state(node, &task.class, &task.revision) == WorkloadState::Active
                && registry.diagnostics(node, &task.class, &task.revision).is_some_and(|d| d.readiness_reason.is_none())
                && self.instances.values().any(|i| i.node == **node && i.class == task.class && i.revision == task.revision && !i.stopping && i.busy.len() < i.capacity)
        });
        let loaded = || allowed.iter().find(|node| registry.state(node, &task.class, &task.revision) == WorkloadState::Loaded && registry.diagnostics(node, &task.class, &task.revision).is_some_and(|d| d.readiness_reason.is_none()));
        match warm.or_else(loaded) {
            Some(node) => self.submit(task, node, now),
            None => vec![Action::Failed { task_id: task.id, reason: Failure::Unavailable }],
        }
    }

    /// `node` must already be authorized and compatible with the task.
    fn submit(&mut self, task: Task, node: &str, now: u64) -> Vec<Action> {
        if !self.ttl.contains_key(&task.class) { return vec![Action::Failed { task_id: task.id, reason: Failure::Unsupported }]; }
        if task.deadline_ms <= now { return vec![Action::Failed { task_id: task.id, reason: Failure::Deadline }]; }
        if self.pending.values().any(|q| q.iter().any(|t| t.id == task.id)) || self.instances.values().any(|i| i.busy.contains(&task.id)) {
            return vec![Action::Failed { task_id: task.id, reason: Failure::Duplicate }];
        }
        let key = (task.class.clone(), task.revision.clone(), node.to_owned());
        self.pending.entry(key.clone()).or_default().push_back(task);
        let actions = self.dispatch(&key, now);
        if !actions.is_empty() || self.starting.contains(&key) || self.instances.values().any(|i| i.class == key.0 && i.revision == key.1 && i.node == key.2 && !i.stopping) {
            return actions;
        }
        self.starting.insert(key.clone());
        vec![Action::Start { class: key.0, revision: key.1, node: key.2 }]
    }

    fn ready_revision(&mut self, class: &str, revision: &str, node: &str, id: &str, capacity: usize, now: u64) -> Vec<Action> {
        let key = (class.to_owned(), revision.to_owned(), node.to_owned());
        if !self.starting.contains(&key) || self.instances.contains_key(id) { return vec![]; }
        if capacity == 0 { return self.failed_start_revision(class, revision, node); }
        self.starting.remove(&key);
        self.instances.insert(id.to_owned(), Instance { class: key.0.clone(), revision: key.1.clone(), node: key.2.clone(), capacity, busy: BTreeSet::new(), idle_since: now, stopping: false });
        self.dispatch(&key, now)
    }

    fn completed(&mut self, id: &str, task_id: &str, now: u64) -> Vec<Action> {
        let Some(instance) = self.instances.get_mut(id) else { return vec![]; };
        if !instance.busy.remove(task_id) { return vec![]; }
        if instance.busy.is_empty() { instance.idle_since = now; }
        let key = (instance.class.clone(), instance.revision.clone(), instance.node.clone());
        self.dispatch(&key, now)
    }

    fn failed_start_revision(&mut self, class: &str, revision: &str, node: &str) -> Vec<Action> {
        let key = (class.to_owned(), revision.to_owned(), node.to_owned());
        if !self.starting.remove(&key) { return vec![]; }
        self.pending.remove(&key).unwrap_or_default().into_iter().map(|task| Action::Failed { task_id: task.id, reason: Failure::Start }).collect()
    }

    /// On failure, in-flight work is UNKNOWN and is never replayed.
    fn failed_instance(&mut self, id: &str) -> Vec<Action> {
        let Some(instance) = self.instances.remove(id) else { return vec![]; };
        let key = (instance.class, instance.revision, instance.node);
        let mut actions: Vec<_> = instance.busy.into_iter().map(|task_id| Action::Failed { task_id, reason: Failure::Unknown }).collect();
        if self.pending.get(&key).is_some_and(|queue| !queue.is_empty())
            && !self.starting.contains(&key)
            && !self.instances.values().any(|i| i.class == key.0 && i.revision == key.1 && i.node == key.2 && !i.stopping)
        {
            self.starting.insert(key.clone());
            actions.push(Action::Start { class: key.0, revision: key.1, node: key.2 });
        }
        actions
    }

    fn stopped(&mut self, id: &str) { self.instances.remove(id); }

    fn stop_failed(&mut self, id: &str) {
        if let Some(instance) = self.instances.get_mut(id) { instance.stopping = false; }
    }

    fn expire(&mut self, now: u64) -> Vec<Action> {
        let mut actions = Vec::new();
        for queue in self.pending.values_mut() {
            queue.retain(|task| {
                if task.deadline_ms <= now {
                    actions.push(Action::Failed { task_id: task.id.clone(), reason: Failure::Deadline });
                    false
                } else { true }
            });
        }
        for (id, instance) in &mut self.instances {
            let Some(ttl) = self.ttl.get(&instance.class) else { continue; };
            if !instance.stopping && instance.busy.is_empty() && now.saturating_sub(instance.idle_since) >= *ttl {
                instance.stopping = true;
                actions.push(Action::Stop { instance: id.clone() });
            }
        }
        actions
    }

    fn dispatch(&mut self, key: &(String, String, String), now: u64) -> Vec<Action> {
        let mut actions = Vec::new();
        let Some(queue) = self.pending.get_mut(key) else { return actions; };
        for (id, instance) in &mut self.instances {
            if instance.class != key.0 || instance.revision != key.1 || instance.node != key.2 || instance.stopping { continue; }
            while instance.busy.len() < instance.capacity {
                let Some(task) = queue.pop_front() else { break; };
                if task.deadline_ms <= now {
                    actions.push(Action::Failed { task_id: task.id, reason: Failure::Deadline });
                    continue;
                }
                if !instance.busy.insert(task.id.clone()) { continue; }
                actions.push(Action::Dispatch { instance: id.clone(), task });
            }
        }
        actions
    }
}
