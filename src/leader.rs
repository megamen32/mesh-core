//! Local succession. Callers supply monotonic milliseconds and completed ping rounds.
use crate::quality::{Policy, Reply, RoleOwner, Status, Window};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    num::{NonZeroU32, NonZeroU64},
};

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub interval_ms: NonZeroU64,
    pub missed_pings: NonZeroU32,
    pub return_delay_ms: u64,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            interval_ms: NonZeroU64::new(2000).unwrap(),
            missed_pings: NonZeroU32::new(3).unwrap(),
            return_delay_ms: 10000,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Liveness {
    Unknown,
    Alive,
    Dead,
}

#[derive(Debug, Serialize)]
pub struct Candidate {
    pub score: Option<f64>,
    pub last_rtt_ms: Option<f64>,
    pub miss_limit: u32,
    #[serde(skip)]
    history: Window,
    confirmed: bool,
    pub priority: u32,
    pub status: Liveness,
    pub misses: u32,
    pub recovered_at_ms: Option<u64>,
    pub withdrawn: Option<bool>,
}

/// Who may hold a role: a live node that did not withdraw. When every live node
/// withdrew, all of them stay eligible, so a role never moves without a gain.
/// A live node of an older version keeps naming the withdrawn owner, and two
/// names would leave the domain without any; until it is updated nobody moves.
pub(crate) fn electable(table: &BTreeMap<String, Candidate>) -> impl Fn(&Candidate) -> bool {
    let live = |p: &Candidate| p.status != Liveness::Dead;
    let understood = table.values().all(|p| !live(p) || p.withdrawn.is_some());
    let relieved = table.values().any(|p| live(p) && p.withdrawn == Some(false));
    move |p| live(p) && !(understood && relieved && p.withdrawn == Some(true))
}

#[derive(Debug, Serialize)]
pub struct Snapshot {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub child_owners: BTreeMap<String, Option<String>>,
    pub roles: BTreeMap<String, RoleOwner>,
    pub owner_node_id: Option<String>,
    pub epoch: u64,
    pub since_ms: u64,
    pub alive_table: BTreeMap<String, Candidate>,
}

pub struct Leader {
    local: String,
    settings: Settings,
    snapshot: Snapshot,
    policy: Option<Policy>,
}

impl Leader {
    pub fn new(
        local: String,
        candidates: impl IntoIterator<Item = (String, u32)>,
        settings: Settings,
        now_ms: u64,
    ) -> Self {
        let mut table = BTreeMap::new();
        for (id, priority) in candidates {
            let status = if id == local {
                Liveness::Alive
            } else {
                Liveness::Unknown
            };
            let entry = table.entry(id).or_insert(Candidate {
                score: None,
                last_rtt_ms: None,
                miss_limit: settings.missed_pings.get(),
                history: Window::default(),
                confirmed: status == Liveness::Alive,
                priority,
                status,
                misses: 0,
                recovered_at_ms: None,
                withdrawn: None,
            });
            entry.priority = entry.priority.min(priority);
        }
        let mut state = Self {
            local,
            settings,
            policy: None,
            snapshot: Snapshot {
                child_owners: BTreeMap::new(),
                roles: BTreeMap::new(),
                owner_node_id: None,
                epoch: 0,
                since_ms: now_ms,
                alive_table: table,
            },
        };
        state.select(now_ms);
        state.with_policy(None)
    }

    pub fn with_policy(mut self, policy: Option<Policy>) -> Self {
        self.snapshot.roles.clear();
        if let Some(p) = &policy {
            for role in &p.roles {
                self.snapshot
                    .roles
                    .insert(role.clone(), RoleOwner::default());
            }
        }
        if self.snapshot.roles.is_empty() {
            self.snapshot
                .roles
                .insert("coordinator".into(), RoleOwner::default());
        }
        self.policy = policy;
        self.sync_ordered();
        self
    }

    pub fn with_ordered_roles(mut self, roles: &[String]) -> Self {
        if self.policy.is_none() && !roles.is_empty() {
            self.snapshot.roles = roles
                .iter()
                .map(|r| (r.clone(), RoleOwner::default()))
                .collect();
            self.sync_ordered();
        }
        self
    }

    pub(crate) fn set_child_owners(&mut self, owners: BTreeMap<String, Option<String>>) {
        self.snapshot.child_owners = owners;
    }

    #[cfg(feature = "transport-iroh")]
    pub(crate) fn resume_grants(&mut self, previous: Option<&Self>, limited: bool,
        children: &BTreeMap<iroh::EndpointId, String>) {
        let s = &mut self.snapshot;
        let old = previous.map(Self::snapshot);
        if !limited && old.is_none() { return; }
        if let Some(o) = old {
            for (id, peer) in &mut s.alive_table {
                peer.withdrawn = o.alive_table.get(id).and_then(|p| p.withdrawn);
            }
        }
        // On a cold stale start there is no evidence of an earlier grant.
        // A refresh must not reset epochs or promote a replacement while stale.
        let retain = |id: &String| s.alive_table.contains_key(id);
        s.owner_node_id = old.and_then(|o| o.owner_node_id.as_ref()).filter(|id| retain(id)).cloned();
        s.epoch = old.map_or(0, |o| o.epoch + u64::from(o.owner_node_id != s.owner_node_id));
        if let Some(o) = old {
            s.since_ms = o.since_ms;
            for (domain, owner) in &o.child_owners {
                if let Some(id) = owner.as_ref().filter(|id| id.parse::<iroh::EndpointId>().ok()
                    .and_then(|key| children.get(&key)) == Some(domain)) {
                    s.child_owners.insert(domain.clone(), Some(id.clone()));
                }
            }
        }
        for (name, role) in &mut s.roles {
            *role = old.and_then(|o| o.roles.get(name)).map(|prior| {
                let owner = prior.owner_node_id.as_ref().filter(|id| retain(id)).cloned();
                let epoch = prior.epoch + u64::from(owner != prior.owner_node_id);
                RoleOwner::initial(owner, epoch, prior.since_ms)
            }).unwrap_or_default();
        }
    }

    fn sync_ordered(&mut self) {
        let s = &mut self.snapshot;
        for role in s.roles.values_mut() {
            *role = RoleOwner::initial(s.owner_node_id.clone(), s.epoch, s.since_ms);
        }
    }

    pub fn observe_round(
        &mut self,
        now: u64,
        replies: &[(String, Option<Reply>)],
        mut local: Status,
    ) -> Status {
        for (id, reply) in replies {
            if let Some(rtt_ms) = reply.map(|r| r.rtt_ms) {
                if let Some(peer) = self.snapshot.alive_table.get_mut(id) {
                    peer.last_rtt_ms = Some(rtt_ms);
                    let rounds = ((rtt_ms / self.settings.interval_ms.get() as f64).ceil() as u32)
                        .saturating_sub(1);
                    peer.miss_limit = self
                        .settings
                        .missed_pings
                        .get()
                        .saturating_add(rounds.min(5));
                }
            }
        }
        let answers = replies
            .iter()
            .filter_map(|(id, reply)| Some((id.as_str(), reply.as_ref()?.status)))
            .chain([(self.local.as_str(), Some(local))]);
        for (id, status) in answers {
            if let Some(peer) = self.snapshot.alive_table.get_mut(id) {
                let withdrawn = status.and_then(|s| s.withdrawn);
                if peer.withdrawn == Some(true) && withdrawn != Some(true) {
                    peer.recovered_at_ms = Some(now);
                }
                peer.withdrawn = withdrawn;
            }
        }
        self.update_liveness(
            now,
            replies.iter().map(|(id, r)| (id.as_str(), r.is_some())),
        );
        let s = &mut self.snapshot;
        local.reachable_count = Some(s.alive_table.values().filter(|p| p.confirmed).count());
        let Some(p) = &self.policy else {
            self.select(now);
            self.sync_ordered();
            return local;
        };
        if replies.is_empty() {
            self.select(now);
            self.sync_ordered();
            return local;
        }
        for (id, reply) in replies {
            if let Some(peer) = s.alive_table.get_mut(id) {
                peer.history.record(*reply, p.window);
            }
        }
        let min = s
            .alive_table
            .values()
            .map(|x| x.priority)
            .min()
            .unwrap_or(0);
        let max = s
            .alive_table
            .values()
            .map(|x| x.priority)
            .max()
            .unwrap_or(0);
        let count = s.alive_table.len();
        for (id, c) in &mut s.alive_table {
            let bias = if min == max {
                1.
            } else {
                (max - c.priority) as f64 / (max - min) as f64
            };
            c.score = Some(p.score(
                &c.history,
                (id == &self.local).then_some(local),
                count,
                bias,
            ));
        }
        let multi = s.roles.len() > 1;
        for (name, role) in &mut s.roles {
            role.select(name, multi, &s.alive_table, p, now);
        }
        let primary = s
            .roles
            .get("coordinator")
            .unwrap_or_else(|| s.roles.first_key_value().unwrap().1);
        s.owner_node_id = primary.owner_node_id.clone();
        s.epoch = primary.epoch;
        s.since_ms = primary.since_ms;
        local
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    /// Apply at most one observation per remote candidate from this round.
    pub fn observe<'a>(&mut self, now_ms: u64, results: impl IntoIterator<Item = (&'a str, bool)>) {
        self.update_liveness(now_ms, results);
        self.select(now_ms);
        self.sync_ordered();
    }

    fn update_liveness<'a>(
        &mut self,
        now_ms: u64,
        results: impl IntoIterator<Item = (&'a str, bool)>,
    ) {
        for (id, success) in results {
            if id == self.local {
                continue;
            }
            let Some(peer) = self.snapshot.alive_table.get_mut(id) else {
                continue;
            };
            if success {
                peer.confirmed = true;
                if peer.status == Liveness::Dead {
                    peer.recovered_at_ms = Some(now_ms);
                }
                peer.status = Liveness::Alive;
                peer.misses = 0;
            } else {
                peer.misses = peer.misses.saturating_add(1);
                peer.status = if peer.misses >= peer.miss_limit {
                    peer.confirmed = false;
                    Liveness::Dead
                } else {
                    Liveness::Alive
                };
            }
        }
    }

    fn select(&mut self, now_ms: u64) {
        let state = &mut self.snapshot;
        let electable = electable(&state.alive_table);
        let incumbent = state
            .owner_node_id
            .as_ref()
            .filter(|id| electable(&state.alive_table[*id]));
        let best = state
            .alive_table
            .iter()
            .filter(|(id, peer)| {
                electable(peer)
                    && (incumbent.is_none()
                        || incumbent == Some(*id)
                        || peer.recovered_at_ms.is_none_or(|since| {
                            now_ms.saturating_sub(since) >= self.settings.return_delay_ms
                        }))
            })
            .min_by_key(|(id, peer)| (peer.priority, *id))
            .map(|(id, _)| id);
        if best != state.owner_node_id.as_ref() {
            state.owner_node_id = best.cloned();
            state.epoch += 1;
            state.since_ms = now_ms;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn nodes(local: &str) -> Leader {
        Leader::new(
            local.into(),
            [("B".into(), 2), ("A".into(), 1), ("C".into(), 3)],
            Settings::default(),
            0,
        )
    }
    fn owner(state: &Leader) -> (Option<&str>, u64, u64) {
        let s = state.snapshot();
        (s.owner_node_id.as_deref(), s.epoch, s.since_ms)
    }
    #[test]
    fn unknown_then_three_misses_then_stable_recovery() {
        let mut s = nodes("B");
        assert_eq!(owner(&s), (Some("A"), 1, 0));
        assert_eq!(s.snapshot().alive_table["A"].status, Liveness::Unknown);
        for t in [2000, 4000] {
            s.observe(t, [("A", false)]);
            assert_eq!(owner(&s), (Some("A"), 1, 0));
        }
        s.observe(6000, [("A", false), ("B", false)]);
        assert_eq!(owner(&s), (Some("B"), 2, 6000));
        s.observe(8000, [("A", true)]);
        assert_eq!(s.snapshot().alive_table["A"].status, Liveness::Alive);
        s.observe(17999, [("A", true)]);
        assert_eq!(owner(&s), (Some("B"), 2, 6000));
        s.observe(18000, [("A", true)]);
        assert_eq!(owner(&s), (Some("A"), 3, 18000));
    }
    #[test]
    fn another_death_restarts_hold_and_loss_of_incumbent_fails_open() {
        let mut s = nodes("leaf");
        for t in 1..=3 {
            s.observe(t, [("A", false)]);
        }
        s.observe(4, [("A", true)]);
        for t in 5..=7 {
            s.observe(t, [("A", false)]);
        }
        s.observe(20000, [("A", true)]);
        assert_eq!(owner(&s), (Some("B"), 2, 3));
        for t in 20001..=20003 {
            s.observe(t, [("B", false)]);
        }
        assert_eq!(owner(&s), (Some("A"), 3, 20003));
    }
    fn load(withdrawn: Option<bool>) -> Status {
        Status {
            owned_domain: None,
            version: 1,
            uptime_s: 1,
            reachable_count: None,
            load: Default::default(),
            withdrawn,
        }
    }
    /// One round as `local` sees it: every other node answers and says whether it withdrew.
    fn round(s: &mut Leader, now: u64, withdrawn: &[&str]) {
        let local = s.local.clone();
        let replies: Vec<_> = ["A", "B", "C"]
            .into_iter()
            .filter(|id| *id != local)
            .map(|id| {
                let status = Some(load(Some(withdrawn.contains(&id))));
                (id.to_string(), Some(Reply { rtt_ms: 1., status }))
            })
            .collect();
        s.observe_round(now, &replies, load(Some(withdrawn.contains(&local.as_str()))));
    }
    #[test]
    fn withdrawn_owner_hands_over_on_every_node_and_returns_after_the_delay() {
        for local in ["A", "B", "C"] {
            let mut s = nodes(local);
            round(&mut s, 2000, &[]);
            assert_eq!(owner(&s), (Some("A"), 1, 0), "{local}");
            for t in [4000, 60000] {
                round(&mut s, t, &["A"]);
                assert_eq!(owner(&s), (Some("B"), 2, 4000), "{local}");
                assert_eq!(s.snapshot().alive_table["A"].status, Liveness::Alive);
            }
            for t in [62000, 71999] {
                round(&mut s, t, &[]);
                assert_eq!(owner(&s), (Some("B"), 2, 4000), "{local}");
            }
            round(&mut s, 72000, &[]);
            assert_eq!(owner(&s), (Some("A"), 3, 72000), "{local}");
        }
    }
    #[test]
    fn withdrawn_owner_is_replaced_under_an_owner_policy() {
        for local in ["A", "B", "C"] {
            let mut s = nodes(local).with_policy(Some(Policy::default()));
            round(&mut s, 2000, &[]);
            assert_eq!(owner(&s), (Some("A"), 1, 0), "{local}");
            round(&mut s, 4000, &["A"]);
            assert_ne!(owner(&s).0, Some("A"), "{local}");
            assert_eq!(owner(&s).1, 2, "{local}");
        }
    }
    #[test]
    fn withdrawal_waits_until_every_live_node_understands_it() {
        let mut s = nodes("A");
        let answer = |id: &str, withdrawn| {
            let status = Some(load(withdrawn));
            (id.to_string(), Some(Reply { rtt_ms: 1., status }))
        };
        // B runs an older version and would keep naming A.
        let older = [answer("B", None), answer("C", Some(false))];
        for t in [2000, 4000] {
            s.observe_round(t, &older, load(Some(true)));
            assert_eq!(owner(&s), (Some("A"), 1, 0));
        }
        // Once it is gone or updated the role moves.
        let gone = [("B".to_string(), None), answer("C", Some(false))];
        for t in [6000, 8000, 10000] {
            s.observe_round(t, &gone, load(Some(true)));
        }
        assert_eq!(owner(&s), (Some("C"), 2, 10000));
    }
    #[test]
    fn withdrawal_of_every_live_node_changes_nothing() {
        let mut s = nodes("B");
        round(&mut s, 2000, &["A", "B", "C"]);
        assert_eq!(owner(&s), (Some("A"), 1, 0));
        // A node that can serve takes over, a dead one does not count as one.
        round(&mut s, 4000, &["A", "B"]);
        assert_eq!(owner(&s), (Some("C"), 2, 4000));
        for t in [6000, 8000, 10000] {
            let status = Some(load(Some(true)));
            let a = ("A".to_string(), Some(Reply { rtt_ms: 1., status }));
            s.observe_round(t, &[a, ("C".into(), None)], load(Some(true)));
        }
        assert_eq!(owner(&s), (Some("A"), 3, 10000));
    }
    #[test]
    fn self_stays_alive_and_ties_use_node_id() {
        let mut s = Leader::new(
            "A".into(),
            [("B".into(), 1), ("A".into(), 1)],
            Settings::default(),
            0,
        );
        for t in 1..=5 {
            s.observe(t, [("A", false), ("B", true)]);
        }
        assert_eq!(owner(&s), (Some("A"), 1, 0));
        assert_eq!(s.snapshot().alive_table["A"].misses, 0);
    }
    #[test]
    fn empty_and_last_candidate_transitions() {
        let empty = Leader::new("x".into(), [], Settings::default(), 5);
        assert_eq!(owner(&empty), (None, 0, 5));
        let mut s = Leader::new("x".into(), [("A".into(), 0)], Settings::default(), 0);
        for t in 1..=3 {
            s.observe(t, [("A", false)]);
        }
        assert_eq!(owner(&s), (None, 2, 3));
        s.observe(4, [("A", true)]);
        assert_eq!(owner(&s), (Some("A"), 3, 4));
    }
}
