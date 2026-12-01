//! Pure task planning and reconciliation. Effects belong to the executor edge.
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct TaskSpec {
    pub task_id: String,
    pub class: String,
    pub deadline_s: u64,
    pub max_attempts: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct NodeCaps {
    pub node_id: String,
    pub classes: Vec<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Mode { Embedded, Mesh, Auto }

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum Outcome {
    Completed { task_id: String, result: Vec<u8>, served_by: String },
    Unknown { task_id: String, detail: String },
    Failed { task_id: String, detail: String },
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct AttemptLog {
    pub attempted_nodes: Vec<String>,
    pub completed: Option<Vec<u8>>,
    pub served_by: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Step { RunLocal, Dispatch { node: String }, Fail { reason: String } }

pub fn plan(mode: Mode, task: &TaskSpec, nodes: &[NodeCaps], log: &AttemptLog) -> Step {
    if log.completed.is_some() { return Step::Fail { reason: "task already completed".into() }; }
    if log.attempted_nodes.len() >= task.max_attempts as usize { return Step::RunLocal; }
    if mode == Mode::Embedded { return Step::RunLocal; }
    let node = nodes.iter().find(|node| {
        node.classes.iter().any(|class| class == &task.class)
            && !log.attempted_nodes.iter().any(|id| id == &node.node_id)
    });
    match node {
        Some(node) => Step::Dispatch { node: node.node_id.clone() },
        None if mode == Mode::Auto => Step::RunLocal,
        None => Step::Fail { reason: "no capable node".into() },
    }
}

pub fn reconcile(log: &AttemptLog, outcome: Outcome) -> AttemptLog {
    if log.completed.is_some() { return log.clone(); }
    let mut next = log.clone();
    match outcome {
        Outcome::Completed { result, served_by, .. } => {
            next.completed = Some(result);
            next.served_by = Some(served_by);
        }
        Outcome::Unknown { task_id: _, detail: _ } => {}
        Outcome::Failed { .. } => {}
    }
    next
}

#[cfg(test)]
mod tests {
    use super::*;
    fn task() -> TaskSpec { TaskSpec { task_id: "t".into(), class: "echo:test".into(), deadline_s: 5, max_attempts: 3 } }
    fn node(id: &str) -> NodeCaps { NodeCaps { node_id: id.into(), classes: vec!["echo:test".into()] } }

    #[test]
    fn mesh_unreachable_falls_back_to_local_in_auto() {
        assert_eq!(plan(Mode::Auto, &task(), &[], &AttemptLog::default()), Step::RunLocal);
    }

    #[test]
    fn timeout_retries_other_node_then_local() {
        let first = plan(Mode::Mesh, &task(), &[node("a"), node("b")], &AttemptLog::default());
        assert_eq!(first, Step::Dispatch { node: "a".into() });
        let log = AttemptLog { attempted_nodes: vec!["a".into()], ..Default::default() };
        assert_eq!(plan(Mode::Mesh, &task(), &[node("a"), node("b")], &log), Step::Dispatch { node: "b".into() });
        let log = AttemptLog { attempted_nodes: vec!["a".into(), "b".into(), "local".into()], ..Default::default() };
        assert_eq!(plan(Mode::Auto, &task(), &[node("a"), node("b")], &log), Step::RunLocal);
    }

    #[test]
    fn duplicate_result_for_task_is_ignored() {
        let log = reconcile(&AttemptLog::default(), Outcome::Completed { task_id: "t".into(), result: b"ok".to_vec(), served_by: "a".into() });
        let duplicate = reconcile(&log, Outcome::Completed { task_id: "t".into(), result: b"bad".to_vec(), served_by: "b".into() });
        assert_eq!(duplicate, log);
    }
}
