//! Quality terms and per-role selection, independent of transport and wall clock.
use crate::leader::{electable, Candidate};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Load {
    pub cpu_idle: Option<f64>,
    pub ram_free_mb: Option<u64>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Status {
    /// SHA-256 of the domain ID while this endpoint owns its primary role.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned_domain: Option<[u8; 32]>,
    pub version: u8,
    pub uptime_s: u64,
    pub reachable_count: Option<usize>,
    pub load: Load,
    /// The node answers, but its service asked not to hold a role for now.
    /// `None` comes from a version that cannot tell and ignores such a request.
    #[serde(default)]
    pub withdrawn: Option<bool>,
}

#[derive(Clone, Copy, Debug)]
pub struct Reply {
    pub rtt_ms: f64,
    pub status: Option<Status>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Weights {
    pub connectivity: f64,
    pub latency: f64,
    pub free_resources: f64,
    pub uptime: f64,
    pub priority_bias: f64,
}
impl Default for Weights {
    fn default() -> Self {
        Self {
            connectivity: 0.5,
            latency: 0.15,
            free_resources: 0.10,
            uptime: 0.05,
            priority_bias: 0.20,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Policy {
    pub roles: Vec<String>,
    pub weights: Weights,
    pub window: usize,
    pub margin: f64,
    pub stability_ms: u64,
    pub quality_fraction: f64,
    pub latency_scale_ms: f64,
    pub ram_scale_mb: u64,
    pub uptime_scale_s: u64,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            roles: vec!["coordinator".into()],
            weights: Weights::default(),
            window: 8,
            margin: 0.2,
            stability_ms: 10000,
            quality_fraction: 0.5,
            latency_scale_ms: 200.,
            ram_scale_mb: 4096,
            uptime_scale_s: 3600,
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct Window(VecDeque<Option<Reply>>);
impl Window {
    pub fn record(&mut self, reply: Option<Reply>, length: usize) {
        self.0.push_back(reply);
        while self.0.len() > length.max(1) {
            self.0.pop_front();
        }
    }
    fn observations(&self) -> (f64, Option<f64>, Option<Status>) {
        let mut rtts: Vec<_> = self.0.iter().flatten().map(|r| r.rtt_ms).collect();
        let ratio = if self.0.is_empty() {
            0.5
        } else {
            rtts.len() as f64 / self.0.len() as f64
        };
        rtts.sort_by(f64::total_cmp);
        let n = rtts.len();
        let median = (n > 0).then(|| (rtts[(n - 1) / 2] + rtts[n / 2]) / 2.);
        let status = self.0.iter().rev().flatten().find_map(|r| r.status);
        (ratio, median, status)
    }
}

impl Policy {
    pub(crate) fn score(
        &self,
        history: &Window,
        local: Option<Status>,
        count: usize,
        bias: f64,
    ) -> f64 {
        let (ratio, rtt, status) = if let Some(s) = local {
            (1., None, Some(s))
        } else {
            history.observations()
        };
        let reach = status
            .and_then(|s| s.reachable_count)
            .map_or(0.5, |n| n.min(count) as f64 / count.max(1) as f64);
        let latency = rtt.map_or(0.5, |ms| 1. / (1. + ms / self.latency_scale_ms.max(1.)));
        let load = status.map(|s| s.load).unwrap_or_default();
        let ram = load.ram_free_mb.map_or(0.5, |mb| {
            (mb as f64 / self.ram_scale_mb.max(1) as f64).min(1.)
        });
        let resources = (load.cpu_idle.unwrap_or(0.5).clamp(0., 1.) + ram) / 2.;
        let uptime = status.map_or(0.5, |s| {
            (s.uptime_s as f64 / self.uptime_scale_s.max(1) as f64).min(1.)
        });
        let w = &self.weights;
        let terms = [
            (w.connectivity, reach * ratio),
            (w.latency, latency),
            (w.free_resources, resources),
            (w.uptime, uptime),
            (w.priority_bias, bias),
        ];
        let sum: f64 = terms.iter().map(|(w, _)| w.max(0.)).sum();
        if sum > 0. {
            terms.iter().map(|(w, v)| w.max(0.) / sum * v).sum()
        } else {
            bias
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct RoleOwner {
    pub owner_node_id: Option<String>,
    pub epoch: u64,
    pub since_ms: u64,
    #[serde(skip)]
    pending: Option<(String, u64)>,
}
impl RoleOwner {
    pub(crate) fn initial(owner: Option<String>, epoch: u64, since_ms: u64) -> Self {
        Self {
            owner_node_id: owner,
            epoch,
            since_ms,
            pending: None,
        }
    }
    pub(crate) fn select(
        &mut self,
        role: &str,
        multi: bool,
        table: &BTreeMap<String, Candidate>,
        policy: &Policy,
        now: u64,
    ) {
        let electable = electable(table);
        let alive = || table.iter().filter(|(_, p)| electable(p));
        let best = alive().max_by(|(a, x), (b, y)| {
            x.score
                .unwrap()
                .total_cmp(&y.score.unwrap())
                .then_with(|| y.priority.cmp(&x.priority))
                .then_with(|| b.cmp(a))
        });
        let winner = if multi {
            let floor = best.map_or(0., |(_, p)| {
                p.score.unwrap() * policy.quality_fraction.clamp(0., 1.)
            });
            alive()
                .filter(|(_, p)| p.score.unwrap() >= floor)
                .max_by_key(|(id, _)| rendezvous(role, id))
        } else {
            best
        };
        let id = winner.map(|(id, _)| id);
        let incumbent = self
            .owner_node_id
            .as_ref()
            .and_then(|id| table.get(id))
            .filter(|p| electable(p));
        if self.owner_node_id.as_ref() == id {
            self.pending = None;
            return;
        }
        if let (Some(current), Some((id, next))) = (incumbent, winner) {
            if !multi
                && next.score.unwrap() <= current.score.unwrap() * (1. + policy.margin.max(0.))
            {
                self.pending = None;
                return;
            }
            if self.pending.as_ref().is_none_or(|(p, _)| p != id) {
                self.pending = Some((id.clone(), now));
            }
            if now.saturating_sub(self.pending.as_ref().unwrap().1) < policy.stability_ms {
                return;
            }
        }
        self.owner_node_id = id.cloned();
        self.epoch += 1;
        self.since_ms = now;
        self.pending = None;
    }
}

fn rendezvous(role: &str, id: &str) -> [u8; 32] {
    Sha256::new()
        .chain_update((role.len() as u64).to_be_bytes())
        .chain_update(role.as_bytes())
        .chain_update(id.as_bytes())
        .finalize()
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::leader::{Leader, Liveness, Settings};
    fn reach(n: usize) -> Status {
        Status {
            owned_domain: None,
            version: 1,
            reachable_count: Some(n),
            load: Load::default(),
            uptime_s: 1,
            withdrawn: Some(false),
        }
    }
    fn reply(n: usize) -> Option<Reply> {
        Some(Reply {
            rtt_ms: 100.,
            status: Some(reach(n)),
        })
    }
    fn policy() -> Policy {
        Policy {
            weights: Weights {
                connectivity: 1.,
                latency: 0.,
                uptime: 0.,
                free_resources: 0.,
                priority_bias: 0.,
            },
            window: 1,
            ..Policy::default()
        }
    }
    fn state(p: Option<Policy>) -> Leader {
        Leader::new(
            "observer".into(),
            [("A".into(), 1), ("B".into(), 2), ("C".into(), 3)],
            Settings::default(),
            0,
        )
        .with_policy(p)
    }
    fn round(s: &mut Leader, t: u64, a: Option<Reply>, b: Option<Reply>, c: Option<Reply>) {
        s.observe_round(
            t,
            &[("A".into(), a), ("B".into(), b), ("C".into(), c)],
            reach(0),
        );
    }

    #[test]
    fn poor_live_candidate_loses_after_continuous_margin_and_dead_owner_changes_immediately() {
        let mut s = state(Some(policy()));
        assert_eq!(s.snapshot().owner_node_id.as_deref(), Some("A"));
        for t in [0, 9999] {
            round(&mut s, t, reply(1), reply(3), reply(1));
            assert_eq!(s.snapshot().epoch, 1);
        }
        round(&mut s, 10000, reply(1), reply(3), reply(1));
        assert_eq!(s.snapshot().owner_node_id.as_deref(), Some("B"));
        assert_eq!(s.snapshot().alive_table["A"].status, Liveness::Alive);
        for t in [11000, 12000, 13000] {
            round(&mut s, t, reply(3), None, reply(1));
        }
        assert_eq!(s.snapshot().owner_node_id.as_deref(), Some("A"));
        assert_eq!(s.snapshot().since_ms, 13000);
    }

    #[test]
    fn relative_margin_and_interrupted_challenge() {
        let mut p = policy();
        p.weights = Weights {
            connectivity: 0.,
            latency: 1.,
            free_resources: 0.,
            uptime: 0.,
            priority_bias: 0.,
        };
        let mut s = state(Some(p));
        let rtt = |ms| {
            Some(Reply {
                rtt_ms: ms,
                status: None,
            })
        };
        // A scores .5. B must strictly exceed .6 for ten continuous seconds.
        for (t, ms) in [
            (0, 100.),
            (9000, 150.),
            (19000, 150.),
            (20000, 100.),
            (29999, 100.),
        ] {
            round(&mut s, t, rtt(200.), rtt(ms), rtt(600.));
            assert_eq!(s.snapshot().owner_node_id.as_deref(), Some("A"));
        }
        round(&mut s, 30000, rtt(200.), rtt(100.), rtt(600.));
        assert_eq!(s.snapshot().owner_node_id.as_deref(), Some("B"));
    }

    #[test]
    fn unknown_resources_are_neutral_and_history_expires() {
        let mut p = policy();
        p.weights = Weights {
            free_resources: 1.,
            connectivity: 0.,
            latency: 0.,
            priority_bias: 0.,
            uptime: 0.,
        };
        let mut w = Window::default();
        assert_eq!(p.score(&w, None, 3, 0.), 0.5);
        for ms in [12., 8., 3., 5.] {
            w.record(
                Some(Reply {
                    rtt_ms: ms,
                    status: Some(reach(3)),
                }),
                3,
            );
        }
        w.record(None, 3);
        assert_eq!(w.observations().0, 2. / 3.);
        assert_eq!(w.observations().1, Some(4.));
        for _ in 0..2 {
            w.record(None, 3);
        }
        assert!(w.observations().2.is_none());
    }

    #[test]
    fn hrw_only_moves_departed_winners_and_excludes_low_scores() {
        let mut p = policy();
        p.stability_ms = 0;
        p.roles = (0..32).map(|i| format!("role-{i}")).collect();
        let mut s = state(Some(p));
        round(&mut s, 1, reply(3), reply(3), reply(3));
        let before = s.snapshot().roles.clone();
        assert!(before
            .values()
            .any(|r| r.owner_node_id.as_deref() == Some("A")));
        assert!(before
            .values()
            .any(|r| r.owner_node_id.as_deref() == Some("B")));
        for t in 2..=4 {
            round(&mut s, t, None, reply(3), reply(3));
        }
        for (role, old) in before {
            let new = &s.snapshot().roles[&role];
            assert_ne!(new.owner_node_id.as_deref(), Some("A"));
            if old.owner_node_id.as_deref() != Some("A") {
                assert_eq!(new.owner_node_id, old.owner_node_id);
            }
        }
        round(&mut s, 5, reply(1), reply(3), reply(3));
        assert!(s
            .snapshot()
            .roles
            .values()
            .all(|r| r.owner_node_id.as_deref() != Some("A")));
    }

    #[test]
    fn absent_policy_keeps_ordered_owner_despite_observations() {
        let mut s = state(None);
        for t in [1, 20000] {
            round(&mut s, t, reply(0), reply(3), reply(3));
        }
        assert_eq!(
            s.snapshot().roles["coordinator"].owner_node_id.as_deref(),
            Some("A")
        );
        assert!(s.snapshot().alive_table["A"].score.is_none());
    }
}
